#include "sync_http.hpp"

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
using SocketHandle = SOCKET;
constexpr SocketHandle k_invalid_socket = INVALID_SOCKET;
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
using SocketHandle = int;
constexpr SocketHandle k_invalid_socket = -1;
#endif

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <thread>

namespace pm::database::cli {

namespace {

using json = nlohmann::json;

constexpr std::size_t k_max_http_body_bytes = 32U * 1024U * 1024U; // 32 MiB cap

void ensure_sockets_init() {
#ifdef _WIN32
    static struct WsaInit {
        WsaInit() {
            WSADATA wsa{};
            (void)WSAStartup(MAKEWORD(2, 2), &wsa);
        }
        ~WsaInit() { WSACleanup(); }
    } s_wsa;
    (void)s_wsa;
#endif
}

void close_socket(SocketHandle s) noexcept {
    if (s == k_invalid_socket)
        return;
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

struct ScopedSocket {
    SocketHandle fd = k_invalid_socket;
    explicit ScopedSocket(SocketHandle s = k_invalid_socket) noexcept : fd(s) {}
    ~ScopedSocket() { close_socket(fd); }
    ScopedSocket(const ScopedSocket&) = delete;
    ScopedSocket& operator=(const ScopedSocket&) = delete;
    ScopedSocket(ScopedSocket&& o) noexcept : fd(o.fd) { o.fd = k_invalid_socket; }
    ScopedSocket& operator=(ScopedSocket&& o) noexcept {
        if (this != &o) {
            close_socket(fd);
            fd = o.fd;
            o.fd = k_invalid_socket;
        }
        return *this;
    }
};

bool send_all(SocketHandle s, const char* data, std::size_t len) {
    std::size_t sent = 0;
    while (sent < len) {
        const std::size_t chunk = std::min<std::size_t>(len - sent, 1U << 20);
#ifdef _WIN32
        const int n = ::send(s, data + sent, static_cast<int>(chunk), 0);
#else
        const ssize_t n = ::send(s, data + sent, chunk, 0);
#endif
        if (n <= 0)
            return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

std::string to_lower_ascii(std::string_view s) {
    std::string out(s);
    for (char& c : out)
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return out;
}

struct ParsedHttpMessage {
    std::string start_line;
    std::string authorization;
    std::string body;
    std::size_t content_length = 0;
};

bool read_http_message(SocketHandle s, ParsedHttpMessage& out) {
    out = {};
    std::string buf;
    buf.reserve(4096);
    char tmp[8192];
    std::size_t header_end = std::string::npos;

    while (header_end == std::string::npos) {
#ifdef _WIN32
        const int n = ::recv(s, tmp, static_cast<int>(sizeof(tmp)), 0);
#else
        const ssize_t n = ::recv(s, tmp, sizeof(tmp), 0);
#endif
        if (n <= 0)
            return false;
        buf.append(tmp, static_cast<std::size_t>(n));
        if (buf.size() > 64U * 1024U && buf.find("\r\n\r\n") == std::string::npos)
            return false;
        header_end = buf.find("\r\n\r\n");
    }

    const std::string headers = buf.substr(0, header_end);
    const std::size_t first_crlf = headers.find("\r\n");
    out.start_line = (first_crlf == std::string::npos) ? headers : headers.substr(0, first_crlf);

    bool has_content_length = false;
    std::size_t pos = (first_crlf == std::string::npos) ? headers.size() : (first_crlf + 2);
    while (pos < headers.size()) {
        std::size_t next = headers.find("\r\n", pos);
        if (next == std::string::npos)
            next = headers.size();
        const std::string_view line(headers.data() + pos, next - pos);
        const std::size_t colon = line.find(':');
        if (colon != std::string_view::npos) {
            const std::string key = to_lower_ascii(line.substr(0, colon));
            std::size_t vpos = colon + 1;
            while (vpos < line.size() && (line[vpos] == ' ' || line[vpos] == '\t'))
                ++vpos;
            const std::string_view val = line.substr(vpos);
            if (key == "content-length") {
                out.content_length = static_cast<std::size_t>(
                    std::strtoull(std::string(val).c_str(), nullptr, 10));
                has_content_length = true;
            } else if (key == "authorization") {
                out.authorization = std::string(val);
            }
        }
        pos = (next == headers.size()) ? next : (next + 2);
    }

    if (out.content_length > k_max_http_body_bytes)
        return false;

    out.body = buf.substr(header_end + 4);
    if (has_content_length) {
        out.body.reserve(out.content_length);
        while (out.body.size() < out.content_length) {
            const std::size_t want = std::min<std::size_t>(sizeof(tmp), out.content_length - out.body.size());
#ifdef _WIN32
            const int n = ::recv(s, tmp, static_cast<int>(want), 0);
#else
            const ssize_t n = ::recv(s, tmp, want, 0);
#endif
            if (n <= 0)
                return false;
            out.body.append(tmp, static_cast<std::size_t>(n));
        }
        if (out.body.size() > out.content_length)
            out.body.resize(out.content_length);
    }
    return true;
}

const char* http_reason(int status) noexcept {
    switch (status) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 409: return "Conflict";
    case 500: return "Internal Server Error";
    default:  return "OK";
    }
}

std::string extract_bearer_token(std::string_view auth_header) {
    if (auth_header.size() <= 7)
        return {};
    if (to_lower_ascii(auth_header.substr(0, 7)) != "bearer ")
        return {};
    std::size_t pos = 7;
    while (pos < auth_header.size() && (auth_header[pos] == ' ' || auth_header[pos] == '\t'))
        ++pos;
    return std::string(auth_header.substr(pos));
}

json remote_change_to_json(const RemoteChange& c) {
    return json{
        {"account_id", c.account_id},
        {"vault_id", c.vault_id},
        {"collection", c.collection},
        {"record_id", c.record_id},
        {"parent_id", c.parent_id},
        {"sort_key", c.sort_key},
        {"operation_id", c.operation_id},
        {"server_revision", c.server_revision},
        {"cursor", c.cursor},
        {"key_epoch", c.key_epoch},
        {"action", static_cast<int>(c.action)},
        {"encoding", static_cast<int>(c.encoding)},
        {"payload_is_json", c.payload_is_json},
        {"summary_json", c.summary_json},
        {"wire_payload_b64", base64_encode(c.wire_payload)},
        {"updated_ms", c.updated_ms},
    };
}

bool json_to_remote_change(const json& j, RemoteChange& out) {
    out = RemoteChange{
        .account_id = j.value("account_id", std::string{}),
        .vault_id = j.value("vault_id", std::string{}),
        .collection = j.value("collection", std::string{}),
        .record_id = j.value("record_id", std::string{}),
        .parent_id = j.value("parent_id", std::string{}),
        .sort_key = j.value("sort_key", std::int64_t{0}),
        .operation_id = j.value("operation_id", std::string{}),
        .server_revision = j.value("server_revision", std::uint64_t{0}),
        .cursor = j.value("cursor", std::uint64_t{0}),
        .key_epoch = j.value("key_epoch", std::uint32_t{0}),
        .action = static_cast<RecordAction>(j.value("action", 1)),
        .encoding = static_cast<RecordEncoding>(j.value("encoding", 0)),
        .payload_is_json = j.value("payload_is_json", true),
        .summary_json = j.value("summary_json", std::string{}),
        .updated_ms = j.value("updated_ms", std::int64_t{0}),
    };
    const std::string b64 = j.value("wire_payload_b64", std::string{});
    return base64_decode(b64, out.wire_payload);
}

} // namespace

std::string base64_encode(std::span<const std::uint8_t> data) {
    static constexpr char k_tbl[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((data.size() + 2) / 3) * 4);
    std::size_t i = 0;
    while (i + 3 <= data.size()) {
        const std::uint32_t n = (static_cast<std::uint32_t>(data[i]) << 16) |
                                (static_cast<std::uint32_t>(data[i + 1]) << 8) |
                                static_cast<std::uint32_t>(data[i + 2]);
        out.push_back(k_tbl[(n >> 18) & 0x3F]);
        out.push_back(k_tbl[(n >> 12) & 0x3F]);
        out.push_back(k_tbl[(n >> 6) & 0x3F]);
        out.push_back(k_tbl[n & 0x3F]);
        i += 3;
    }
    const std::size_t rem = data.size() - i;
    if (rem == 1) {
        const std::uint32_t n = static_cast<std::uint32_t>(data[i]) << 16;
        out.push_back(k_tbl[(n >> 18) & 0x3F]);
        out.push_back(k_tbl[(n >> 12) & 0x3F]);
        out.push_back('=');
        out.push_back('=');
    } else if (rem == 2) {
        const std::uint32_t n = (static_cast<std::uint32_t>(data[i]) << 16) |
                                (static_cast<std::uint32_t>(data[i + 1]) << 8);
        out.push_back(k_tbl[(n >> 18) & 0x3F]);
        out.push_back(k_tbl[(n >> 12) & 0x3F]);
        out.push_back(k_tbl[(n >> 6) & 0x3F]);
        out.push_back('=');
    }
    return out;
}

bool base64_decode(std::string_view b64, std::vector<std::uint8_t>& out) {
    out.clear();
    if (b64.empty())
        return true;
    if (b64.size() % 4 != 0)
        return false;
    auto dec = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };
    out.reserve((b64.size() / 4) * 3);
    for (std::size_t i = 0; i < b64.size(); i += 4) {
        const int a = dec(b64[i]);
        const int b = dec(b64[i + 1]);
        const bool pad_c = (b64[i + 2] == '=');
        const bool pad_d = (b64[i + 3] == '=');
        const int c = pad_c ? 0 : dec(b64[i + 2]);
        const int d = pad_d ? 0 : dec(b64[i + 3]);
        if (a < 0 || b < 0 || c < 0 || d < 0)
            return false;
        const std::uint32_t n = (static_cast<std::uint32_t>(a) << 18) |
                                (static_cast<std::uint32_t>(b) << 12) |
                                (static_cast<std::uint32_t>(c) << 6) |
                                static_cast<std::uint32_t>(d);
        out.push_back(static_cast<std::uint8_t>((n >> 16) & 0xFF));
        if (!pad_c)
            out.push_back(static_cast<std::uint8_t>((n >> 8) & 0xFF));
        if (!pad_d)
            out.push_back(static_cast<std::uint8_t>(n & 0xFF));
    }
    return true;
}

bool parse_http_url(std::string_view url, HttpEndpoint& out, std::string& err_msg) {
    out = {};
    if (url.rfind("http://", 0) == 0)
        url.remove_prefix(7);
    const std::size_t slash = url.find('/');
    if (slash != std::string_view::npos)
        url = url.substr(0, slash);
    if (url.empty()) {
        err_msg = "empty HTTP server URL";
        return false;
    }
    const std::size_t colon = url.rfind(':');
    if (colon == std::string_view::npos) {
        out.host = std::string(url);
        out.port = 80;
        return true;
    }
    out.host = std::string(url.substr(0, colon));
    const unsigned long p = std::strtoul(std::string(url.substr(colon + 1)).c_str(), nullptr, 10);
    if (p == 0 || p > 65535) {
        err_msg = "invalid port in HTTP server URL";
        return false;
    }
    out.port = static_cast<std::uint16_t>(p);
    return true;
}

// ---------------------------------------------------------------------------
// HttpSyncClient
// ---------------------------------------------------------------------------

HttpSyncClient::HttpSyncClient(HttpEndpoint endpoint) : endpoint_(std::move(endpoint)) {}

Error HttpSyncClient::request_json(std::string_view method,
                                   std::string_view path,
                                   const json* body,
                                   int& status_out,
                                   json& resp_out,
                                   const SyncCall* call) {
    ensure_sockets_init();
    status_out = 0;
    resp_out = json::object();
    if (call) {
        if (auto e = call->check())
            return e;
    }

    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    const std::string port_s = std::to_string(endpoint_.port);
    addrinfo* res = nullptr;
    if (getaddrinfo(endpoint_.host.c_str(), port_s.c_str(), &hints, &res) != 0 || !res) {
        return Error::make(ErrorCode::IoError,
                           "unable to resolve sync server host: " + endpoint_.host);
    }

    ScopedSocket sock(::socket(res->ai_family, res->ai_socktype, res->ai_protocol));
    if (sock.fd == k_invalid_socket) {
        freeaddrinfo(res);
        return Error::make(ErrorCode::IoError, "failed to create client socket");
    }
    if (call) {
        const std::uint32_t timeout_ms = call->remaining_timeout_ms();
        if (timeout_ms > 0) {
#ifdef _WIN32
            const DWORD tv = timeout_ms;
            (void)setsockopt(sock.fd, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));
            (void)setsockopt(sock.fd, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));
#else
            timeval tv{};
            tv.tv_sec = static_cast<time_t>(timeout_ms / 1000);
            tv.tv_usec = static_cast<suseconds_t>((timeout_ms % 1000) * 1000);
            (void)setsockopt(sock.fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            (void)setsockopt(sock.fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
#endif
        }
        if (auto e = call->check()) {
            freeaddrinfo(res);
            return e;
        }
    }
    if (::connect(sock.fd, res->ai_addr, static_cast<int>(res->ai_addrlen)) != 0) {
        freeaddrinfo(res);
        return Error::make(ErrorCode::IoError,
                           "unable to connect to sync server " + endpoint_.host + ":" + port_s);
    }
    freeaddrinfo(res);

    const std::string payload = body ? body->dump() : std::string{};
    std::ostringstream req;
    req << method << " " << path << " HTTP/1.1\r\n"
        << "Host: " << endpoint_.host << ":" << endpoint_.port << "\r\n";
    if (!endpoint_.bearer_token.empty())
        req << "Authorization: Bearer " << endpoint_.bearer_token << "\r\n";
    req << "Content-Type: application/json\r\n"
        << "Content-Length: " << payload.size() << "\r\n"
        << "Connection: close\r\n\r\n";
    const std::string head = req.str();
    if (!send_all(sock.fd, head.data(), head.size()) ||
        (!payload.empty() && !send_all(sock.fd, payload.data(), payload.size()))) {
        return Error::make(ErrorCode::IoError, "failed sending HTTP request to sync server");
    }

    ParsedHttpMessage msg{};
    if (!read_http_message(sock.fd, msg))
        return Error::make(ErrorCode::IoError, "failed reading HTTP response from sync server");

    // Parse "HTTP/1.1 200 OK"
    const std::size_t sp1 = msg.start_line.find(' ');
    if (sp1 != std::string::npos)
        status_out = std::atoi(msg.start_line.c_str() + sp1 + 1);

    if (!msg.body.empty()) {
        try {
            resp_out = json::parse(msg.body);
        } catch (const std::exception& ex) {
            return Error::make(ErrorCode::MalformedJson,
                               std::string("invalid JSON response from sync server: ") + ex.what());
        }
    }
    return Error::ok();
}

Error HttpSyncClient::health(SyncServerHealth& out) {
    out = {};
    int status = 0;
    json resp;
    if (auto e = request_json("GET", "/v1/health", nullptr, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("health check failed")));
    out.backend = resp.value("backend", std::string{});
    out.server_version = resp.value("server_version", std::string{});
    out.schema_version = resp.value("schema_version", std::uint32_t{0});
    out.vault_count = resp.value("vault_count", std::uint64_t{0});
    out.device_count = resp.value("device_count", std::uint64_t{0});
    out.record_count = resp.value("record_count", std::uint64_t{0});
    out.change_count = resp.value("change_count", std::uint64_t{0});
    return Error::ok();
}

Error HttpSyncClient::create_vault(std::string_view owner_account,
                                   std::string_view vault_id,
                                   std::string_view initial_device_id) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(initial_device_id)},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("create_vault failed")));
    return Error::ok();
}

Error HttpSyncClient::approve_device(std::string_view owner_account,
                                     std::string_view vault_id,
                                     std::string_view device_id) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(device_id)},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/devices/approve", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("approve_device failed")));
    return Error::ok();
}

Error HttpSyncClient::revoke_device(std::string_view owner_account,
                                    std::string_view vault_id,
                                    std::string_view device_id,
                                    std::uint32_t new_epoch) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(device_id)},
        {"new_epoch", new_epoch},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/devices/revoke", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("revoke_device failed")));
    return Error::ok();
}

Error HttpSyncClient::advance_retention_floor(std::string_view owner_account,
                                              std::string_view vault_id,
                                              std::uint64_t new_floor) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"retention_floor", new_floor},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/retention", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("advance_retention_floor failed")));
    return Error::ok();
}

Error HttpSyncClient::issue_device_token(std::string_view owner_account,
                                         std::string_view vault_id,
                                         std::string_view device_id,
                                         std::string_view raw_token,
                                         std::int64_t expires_ms) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(device_id)},
        {"token", std::string(raw_token)},
        {"expires_ms", expires_ms},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/tokens", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("issue_device_token failed")));
    return Error::ok();
}

Error HttpSyncClient::put_recovery_package(std::string_view owner_account,
                                           std::string_view vault_id,
                                           std::span<const std::uint8_t> pkg) {
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
        {"recovery_package_b64", base64_encode(pkg)},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/recovery", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("put_recovery_package failed")));
    return Error::ok();
}

Error HttpSyncClient::get_recovery_package(std::string_view owner_account,
                                           std::string_view vault_id,
                                           std::vector<std::uint8_t>& out) {
    out.clear();
    json body{
        {"account_id", std::string(owner_account)},
        {"vault_id", std::string(vault_id)},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/vaults/recovery/get", &body, status, resp))
        return e;
    if (status != 200 || !resp.value("ok", false))
        return Error::make(ErrorCode::IoError, resp.value("error", std::string("get_recovery_package failed")));
    if (!base64_decode(resp.value("recovery_package_b64", std::string{}), out))
        return Error::make(ErrorCode::MalformedJson, "invalid recovery_package_b64");
    return Error::ok();
}

Error HttpSyncClient::push_op(const SyncPushRequest& req, const SyncCall& call, SyncPushResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    json body{
        {"account_id", req.account_id},
        {"vault_id", req.vault_id},
        {"device_id", req.device_id},
        {"operation_id", req.operation_id},
        {"record_id", req.record_id},
        {"collection", req.collection},
        {"parent_id", req.parent_id},
        {"sort_key", req.sort_key},
        {"base_revision", req.base_revision},
        {"key_epoch", req.key_epoch},
        {"action", static_cast<int>(req.action)},
        {"encoding", static_cast<int>(req.encoding)},
        {"payload_is_json", req.payload_is_json},
        {"summary_json", req.summary_json},
        {"wire_payload_b64", base64_encode(req.wire_payload)},
        {"updated_ms", req.updated_ms},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/sync/push", &body, status, resp, &call))
        return e;
    out.ok = resp.value("ok", false);
    out.error_code = resp.value("error_code", out.ok ? std::string("ok") : std::string("error"));
    out.error_message = resp.value("error", std::string{});
    out.server_revision = resp.value("server_revision", std::uint64_t{0});
    out.change_cursor = resp.value("change_cursor", std::uint64_t{0});
    out.deduplicated = resp.value("deduplicated", false);
    normalize_sync_push_result(out);
    return Error::ok();
}

Error HttpSyncClient::pull_since(std::string_view account_id,
                                 std::string_view vault_id,
                                 std::string_view device_id,
                                 std::uint64_t after_cursor,
                                 std::size_t limit,
                                 const SyncCall& call,
                                 SyncPullResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    json body{
        {"account_id", std::string(account_id)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(device_id)},
        {"after_cursor", after_cursor},
        {"limit", limit},
        {"max_bytes", call.max_bytes},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/sync/pull", &body, status, resp, &call))
        return e;
    out.ok = resp.value("ok", false);
    out.error_code = resp.value("error_code", out.ok ? std::string("ok") : std::string("error"));
    out.error_message = resp.value("error", std::string{});
    out.next_cursor = resp.value("next_cursor", after_cursor);
    out.has_more = resp.value("has_more", false);
    out.is_snapshot = resp.value("is_snapshot", false);
    if (resp.contains("changes") && resp["changes"].is_array()) {
        for (const auto& item : resp["changes"]) {
            RemoteChange ch{};
            if (!json_to_remote_change(item, ch))
                return Error::make(ErrorCode::MalformedJson, "invalid base64 wire_payload in pull response");
            out.changes.push_back(std::move(ch));
        }
    }
    normalize_sync_pull_result(out);
    return Error::ok();
}

Error HttpSyncClient::pull_snapshot(std::string_view account_id,
                                    std::string_view vault_id,
                                    std::string_view device_id,
                                    std::size_t limit,
                                    SnapshotCursor& cursor,
                                    const SyncCall& call,
                                    SyncPullResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    json body{
        {"account_id", std::string(account_id)},
        {"vault_id", std::string(vault_id)},
        {"device_id", std::string(device_id)},
        {"limit", limit},
        {"after_record_id", cursor.after_record_id},
        {"watermark", cursor.watermark},
        {"snapshot_id", cursor.snapshot_id},
        {"max_bytes", call.max_bytes},
    };
    int status = 0;
    json resp;
    if (auto e = request_json("POST", "/v1/sync/snapshot", &body, status, resp, &call))
        return e;
    out.ok = resp.value("ok", false);
    out.error_code = resp.value("error_code", out.ok ? std::string("ok") : std::string("error"));
    out.error_message = resp.value("error", std::string{});
    out.next_cursor = resp.value("next_cursor", std::uint64_t{0});
    out.has_more = resp.value("has_more", false);
    out.is_snapshot = true;
    cursor.watermark = resp.value("watermark", out.next_cursor);
    cursor.snapshot_id = resp.value("snapshot_id", cursor.snapshot_id);
    cursor.after_record_id = resp.value("after_record_id", cursor.after_record_id);
    out.snapshot = cursor;
    if (resp.contains("changes") && resp["changes"].is_array()) {
        for (const auto& item : resp["changes"]) {
            RemoteChange ch{};
            if (!json_to_remote_change(item, ch))
                return Error::make(ErrorCode::MalformedJson, "invalid base64 wire_payload in snapshot response");
            out.changes.push_back(std::move(ch));
        }
    }
    normalize_sync_pull_result(out);
    return Error::ok();
}

// ---------------------------------------------------------------------------
// PgHttpServer
// ---------------------------------------------------------------------------

#if PM_DATABASE_HAS_POSTGRES

struct PgHttpServer::Impl {
    std::shared_ptr<PgSyncStore> store;
    HttpServerAuthConfig auth;
    std::atomic<bool> running{false};
    SocketHandle listen_fd = k_invalid_socket;
    std::uint16_t bound_port = 0;
    std::thread accept_thread;

    bool check_admin_auth(const ParsedHttpMessage& msg, int& status, json& resp) const {
        if (!auth.require_bearer_auth)
            return true;
        const std::string bearer = extract_bearer_token(msg.authorization);
        if (bearer.empty() || auth.admin_token.empty() || bearer != auth.admin_token) {
            status = 401;
            resp = {{"ok", false}, {"error_code", "unauthorized"}, {"error", "valid admin bearer token required"}};
            return false;
        }
        return true;
    }

    bool check_device_auth(const ParsedHttpMessage& msg,
                           const json& body,
                           int& status,
                           json& resp) const {
        if (!auth.require_bearer_auth)
            return true;
        const std::string bearer = extract_bearer_token(msg.authorization);
        if (bearer.empty()) {
            status = 401;
            resp = {{"ok", false}, {"error_code", "unauthorized"}, {"error", "missing Authorization: Bearer token"}};
            return false;
        }
        SyncAuthPrincipal principal{};
        std::string auth_err;
        if (auth.custom_verifier) {
            if (!auth.custom_verifier(bearer, principal, auth_err)) {
                if (auth_err.empty())
                    auth_err = "unauthorized";
                status = (auth_err == "revoked" || auth_err == "forbidden") ? 403 : 401;
                resp = {{"ok", false}, {"error_code", auth_err}, {"error", "bearer authentication failed"}};
                return false;
            }
        } else {
            if (auto e = store->verify_device_token(bearer, principal, auth_err)) {
                status = 500;
                resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                return false;
            }
            if (!auth_err.empty()) {
                status = (auth_err == "revoked") ? 403 : 401;
                resp = {{"ok", false}, {"error_code", auth_err}, {"error", "device token " + auth_err}};
                return false;
            }
        }

        const std::string req_acct = body.value("account_id", std::string{});
        const std::string req_vault = body.value("vault_id", std::string{});
        const std::string req_dev = body.value("device_id", std::string{});
        if (principal.account_id != req_acct ||
            (!principal.vault_id.empty() && principal.vault_id != req_vault) ||
            principal.device_id != req_dev) {
            status = 403;
            resp = {{"ok", false}, {"error_code", "forbidden"},
                    {"error", "bearer token principal does not match request scope"}};
            return false;
        }
        return true;
    }

    void handle_connection(SocketHandle raw_fd) {
        ScopedSocket client(raw_fd);
        ParsedHttpMessage msg{};
        if (!read_http_message(client.fd, msg))
            return;

        std::string method;
        std::string path;
        {
            std::istringstream iss(msg.start_line);
            iss >> method >> path;
        }
        const std::size_t qpos = path.find('?');
        if (qpos != std::string::npos)
            path.resize(qpos);

        int status = 200;
        json resp;
        json body = json::object();
        if (!msg.body.empty()) {
            try {
                body = json::parse(msg.body);
            } catch (const std::exception& ex) {
                status = 400;
                resp = {{"ok", false}, {"error_code", "bad_json"}, {"error", ex.what()}};
            }
        }

        if (resp.is_null()) {
            if (method == "GET" && path == "/v1/health") {
                SyncServerHealth h{};
                if (auto e = store->health(h)) {
                    status = 500;
                    resp = {{"ok", false}, {"error", e.message}};
                } else {
                    resp = {
                        {"ok", true},
                        {"backend", h.backend},
                        {"server_version", h.server_version},
                        {"schema_version", h.schema_version},
                        {"vault_count", h.vault_count},
                        {"device_count", h.device_count},
                        {"record_count", h.record_count},
                        {"change_count", h.change_count},
                    };
                }
            } else if (method == "POST" && path == "/v1/vaults") {
                if (check_admin_auth(msg, status, resp)) {
                    auto e = store->create_vault(body.value("account_id", std::string{}),
                                                 body.value("vault_id", std::string{}),
                                                 body.value("device_id", std::string{}));
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}};
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/devices/approve") {
                if (check_admin_auth(msg, status, resp)) {
                    auto e = store->approve_device(body.value("account_id", std::string{}),
                                                   body.value("vault_id", std::string{}),
                                                   body.value("device_id", std::string{}));
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}};
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/devices/revoke") {
                if (check_admin_auth(msg, status, resp)) {
                    auto e = store->revoke_device(body.value("account_id", std::string{}),
                                                  body.value("vault_id", std::string{}),
                                                  body.value("device_id", std::string{}),
                                                  body.value("new_epoch", std::uint32_t{0}));
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}};
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/retention") {
                if (check_admin_auth(msg, status, resp)) {
                    auto e = store->advance_retention_floor(body.value("account_id", std::string{}),
                                                            body.value("vault_id", std::string{}),
                                                            body.value("retention_floor", std::uint64_t{0}));
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}};
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/tokens") {
                if (check_admin_auth(msg, status, resp)) {
                    auto e = store->issue_device_token(body.value("account_id", std::string{}),
                                                       body.value("vault_id", std::string{}),
                                                       body.value("device_id", std::string{}),
                                                       body.value("token", std::string{}),
                                                       body.value("expires_ms", std::int64_t{0}));
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}};
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/recovery") {
                if (check_admin_auth(msg, status, resp)) {
                    std::vector<std::uint8_t> pkg;
                    if (!base64_decode(body.value("recovery_package_b64", std::string{}), pkg)) {
                        status = 400;
                        resp = {{"ok", false}, {"error_code", "bad_base64"}, {"error", "invalid recovery_package_b64"}};
                    } else {
                        auto e = store->put_recovery_package(body.value("account_id", std::string{}),
                                                             body.value("vault_id", std::string{}),
                                                             pkg);
                        if (e) {
                            status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 400;
                            resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                        } else {
                            resp = {{"ok", true}};
                        }
                    }
                }
            } else if (method == "POST" && path == "/v1/vaults/recovery/get") {
                if (check_admin_auth(msg, status, resp)) {
                    std::vector<std::uint8_t> pkg;
                    auto e = store->get_recovery_package(body.value("account_id", std::string{}),
                                                         body.value("vault_id", std::string{}),
                                                         pkg);
                    if (e) {
                        status = (e.code == ErrorCode::AccountScopeMismatch) ? 403 : 404;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        resp = {{"ok", true}, {"recovery_package_b64", base64_encode(pkg)}};
                    }
                }
            } else if (method == "POST" && path == "/v1/sync/push") {
                if (check_device_auth(msg, body, status, resp)) {
                    SyncPushRequest req{
                        .account_id = body.value("account_id", std::string{}),
                        .vault_id = body.value("vault_id", std::string{}),
                        .device_id = body.value("device_id", std::string{}),
                        .operation_id = body.value("operation_id", std::string{}),
                        .record_id = body.value("record_id", std::string{}),
                        .collection = body.value("collection", std::string{}),
                        .parent_id = body.value("parent_id", std::string{}),
                        .sort_key = body.value("sort_key", std::int64_t{0}),
                        .base_revision = body.value("base_revision", std::uint64_t{0}),
                        .key_epoch = body.value("key_epoch", std::uint32_t{0}),
                        .action = static_cast<RecordAction>(body.value("action", 1)),
                        .encoding = static_cast<RecordEncoding>(body.value("encoding", 0)),
                        .payload_is_json = body.value("payload_is_json", true),
                        .summary_json = body.value("summary_json", std::string{}),
                        .updated_ms = body.value("updated_ms", std::int64_t{0}),
                    };
                    if (!base64_decode(body.value("wire_payload_b64", std::string{}), req.wire_payload)) {
                        status = 400;
                        resp = {{"ok", false}, {"error_code", "bad_base64"}, {"error", "invalid wire_payload_b64"}};
                    } else {
                        SyncPushResult pres{};
                        if (auto e = store->push_op(req, pres)) {
                            status = 500;
                            resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                        } else {
                            if (!pres.ok) {
                                if (pres.error_code == "forbidden" || pres.error_code == "revoked")
                                    status = 403;
                                else if (pres.error_code == "conflict" || pres.error_code == "tombstoned" ||
                                         pres.error_code == "operation_mismatch")
                                    status = 409;
                            }
                            resp = {
                                {"ok", pres.ok},
                                {"error_code", pres.error_code},
                                {"error", pres.error_message},
                                {"server_revision", pres.server_revision},
                                {"change_cursor", pres.change_cursor},
                                {"deduplicated", pres.deduplicated},
                            };
                        }
                    }
                }
            } else if (method == "POST" && path == "/v1/sync/pull") {
                if (check_device_auth(msg, body, status, resp)) {
                    SyncPullResult pr{};
                    SyncCall call{.max_bytes = body.value("max_bytes", std::size_t{0})};
                    if (auto e = store->pull_since(body.value("account_id", std::string{}),
                                                   body.value("vault_id", std::string{}),
                                                   body.value("device_id", std::string{}),
                                                   body.value("after_cursor", std::uint64_t{0}),
                                                   body.value("limit", std::size_t{200}),
                                                   call,
                                                   pr)) {
                        status = 500;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        if (!pr.ok && (pr.error_code == "forbidden" || pr.error_code == "revoked"))
                            status = 403;
                        json changes = json::array();
                        for (const auto& ch : pr.changes)
                            changes.push_back(remote_change_to_json(ch));
                        resp = {
                            {"ok", pr.ok},
                            {"error_code", pr.error_code},
                            {"error", pr.error_message},
                            {"next_cursor", pr.next_cursor},
                            {"has_more", pr.has_more},
                            {"is_snapshot", pr.is_snapshot},
                            {"changes", std::move(changes)},
                        };
                    }
                }
            } else if (method == "POST" && path == "/v1/sync/snapshot") {
                if (check_device_auth(msg, body, status, resp)) {
                    SyncPullResult pr{};
                    SnapshotCursor cursor{
                        .watermark = body.value("watermark", std::uint64_t{0}),
                        .after_record_id = body.value("after_record_id", std::string{}),
                        .snapshot_id = body.value("snapshot_id", std::string{}),
                    };
                    SyncCall call{.max_bytes = body.value("max_bytes", std::size_t{0})};
                    if (auto e = store->pull_snapshot(body.value("account_id", std::string{}),
                                                      body.value("vault_id", std::string{}),
                                                      body.value("device_id", std::string{}),
                                                      body.value("limit", std::size_t{200}),
                                                      cursor,
                                                      call,
                                                      pr)) {
                        status = 500;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        if (!pr.ok && (pr.error_code == "forbidden" || pr.error_code == "revoked"))
                            status = 403;
                        json changes = json::array();
                        for (const auto& ch : pr.changes)
                            changes.push_back(remote_change_to_json(ch));
                        resp = {
                            {"ok", pr.ok},
                            {"error_code", pr.error_code},
                            {"error", pr.error_message},
                            {"next_cursor", pr.next_cursor},
                            {"has_more", pr.has_more},
                            {"is_snapshot", true},
                            {"watermark", cursor.watermark},
                            {"snapshot_id", cursor.snapshot_id},
                            {"after_record_id", cursor.after_record_id},
                            {"changes", std::move(changes)},
                        };
                    }
                }
            } else if (method == "POST" && path == "/v1/sync/query") {
                if (check_admin_auth(msg, status, resp)) {
                    std::vector<PgStoredRecordView> rows;
                    if (auto e = store->query_records(body.value("account_id", std::string{}),
                                                      body.value("vault_id", std::string{}),
                                                      body.value("collection", std::string{}),
                                                      body.value("limit", std::size_t{100}),
                                                      body.value("include_payload", false),
                                                      rows)) {
                        status = 400;
                        resp = {{"ok", false}, {"error_code", error_code_name(e.code)}, {"error", e.message}};
                    } else {
                        json arr = json::array();
                        for (const auto& r : rows) {
                            json item{
                                {"account_id", r.account_id},
                                {"vault_id", r.vault_id},
                                {"collection", r.collection},
                                {"record_id", r.record_id},
                                {"parent_id", r.parent_id},
                                {"sort_key", r.sort_key},
                                {"server_revision", r.server_revision},
                                {"key_epoch", r.key_epoch},
                                {"action", record_action_name(r.action)},
                                {"encoding", record_encoding_name(r.encoding)},
                                {"operation_id", r.operation_id},
                                {"summary_json", r.summary_json},
                                {"updated_ms", r.updated_ms},
                            };
                            if (body.value("include_payload", false))
                                item["wire_payload_b64"] = base64_encode(r.wire_payload);
                            arr.push_back(std::move(item));
                        }
                        resp = {{"ok", true}, {"count", rows.size()}, {"records", std::move(arr)}};
                    }
                }
            } else {
                status = 404;
                resp = {{"ok", false}, {"error_code", "not_found"}, {"error", "unknown route: " + path}};
            }
        }

        const std::string out_body = resp.dump();
        std::ostringstream hdr;
        hdr << "HTTP/1.1 " << status << " " << http_reason(status) << "\r\n"
            << "Content-Type: application/json\r\n"
            << "Content-Length: " << out_body.size() << "\r\n"
            << "Connection: close\r\n\r\n";
        const std::string head = hdr.str();
        (void)send_all(client.fd, head.data(), head.size());
        (void)send_all(client.fd, out_body.data(), out_body.size());
    }
};

PgHttpServer::PgHttpServer(std::shared_ptr<PgSyncStore> store, HttpServerAuthConfig auth)
    : impl_(std::make_unique<Impl>()) {
    impl_->store = std::move(store);
    impl_->auth = std::move(auth);
}

PgHttpServer::~PgHttpServer() { stop(); }

Error PgHttpServer::start(const std::string& bind_host, std::uint16_t port) {
    ensure_sockets_init();
    if (impl_->running.load())
        return Error::make(ErrorCode::InvalidArgument, "HTTP sync server is already running");

    SocketHandle fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd == k_invalid_socket)
        return Error::make(ErrorCode::IoError, "failed to create listen socket");

    int yes = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&yes), sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (bind_host.empty() || bind_host == "0.0.0.0") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else if (inet_pton(AF_INET, bind_host.c_str(), &addr.sin_addr) != 1) {
        close_socket(fd);
        return Error::make(ErrorCode::InvalidArgument, "invalid IPv4 bind address: " + bind_host);
    }

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close_socket(fd);
        return Error::make(ErrorCode::IoError,
                           "failed to bind HTTP sync server on " + bind_host + ":" + std::to_string(port));
    }
    if (::listen(fd, 64) != 0) {
        close_socket(fd);
        return Error::make(ErrorCode::IoError, "failed to listen on HTTP sync server socket");
    }

    sockaddr_in actual{};
#ifdef _WIN32
    int alen = sizeof(actual);
#else
    socklen_t alen = sizeof(actual);
#endif
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&actual), &alen) == 0)
        impl_->bound_port = ntohs(actual.sin_port);
    else
        impl_->bound_port = port;

    impl_->listen_fd = fd;
    impl_->running.store(true);

    impl_->accept_thread = std::thread([self = impl_.get()]() {
        while (self->running.load()) {
            sockaddr_in peer{};
#ifdef _WIN32
            int plen = sizeof(peer);
#else
            socklen_t plen = sizeof(peer);
#endif
            SocketHandle cfd = ::accept(self->listen_fd, reinterpret_cast<sockaddr*>(&peer), &plen);
            if (cfd == k_invalid_socket) {
                if (!self->running.load())
                    break;
                continue;
            }
            // Handle each connection on a short-lived worker thread so slow 2 MiB
            // transfers do not stall other concurrent devices.
            std::thread([self, cfd]() { self->handle_connection(cfd); }).detach();
        }
    });

    return Error::ok();
}

std::uint16_t PgHttpServer::bound_port() const noexcept {
    return impl_->bound_port;
}

void PgHttpServer::stop() noexcept {
    if (!impl_)
        return;
    impl_->running.store(false);
    if (impl_->listen_fd != k_invalid_socket) {
        close_socket(impl_->listen_fd);
        impl_->listen_fd = k_invalid_socket;
    }
    if (impl_->accept_thread.joinable())
        impl_->accept_thread.join();
}

#endif // PM_DATABASE_HAS_POSTGRES

} // namespace pm::database::cli
