#pragma once

#include "pm/database/error.hpp"
#include "pm/database/sync_protocol.hpp"

#if PM_DATABASE_HAS_POSTGRES
#include "pm/database/pg_sync_store.hpp"
#endif

#include <nlohmann/json.hpp>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace pm::database::cli {

std::string base64_encode(std::span<const std::uint8_t> data);
bool base64_decode(std::string_view b64, std::vector<std::uint8_t>& out);

struct HttpEndpoint {
    std::string host = "127.0.0.1";
    std::uint16_t port = 8787;
};

bool parse_http_url(std::string_view url, HttpEndpoint& out, std::string& err_msg);

/**
 * Minimal HTTP/1.1 JSON SyncTransport client talking to `pm-database pg serve`.
 * Compiles with zero libpq dependency so desktop/Android/CLI clients can sync
 * over HTTP without linking PostgreSQL directly.
 */
class HttpSyncClient final : public SyncTransport {
public:
    explicit HttpSyncClient(HttpEndpoint endpoint);

    Error health(SyncServerHealth& out);
    Error create_vault(std::string_view owner_account,
                       std::string_view vault_id,
                       std::string_view initial_device_id);
    Error approve_device(std::string_view owner_account,
                         std::string_view vault_id,
                         std::string_view device_id);
    Error revoke_device(std::string_view owner_account,
                        std::string_view vault_id,
                        std::string_view device_id,
                        std::uint32_t new_epoch);
    Error advance_retention_floor(std::string_view owner_account,
                                  std::string_view vault_id,
                                  std::uint64_t new_floor);

    Error push_op(const SyncPushRequest& req, SyncPushResult& out) override;

    Error pull_since(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view device_id,
                     std::uint64_t after_cursor,
                     std::size_t limit,
                     SyncPullResult& out) override;

    Error pull_snapshot(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view device_id,
                        std::size_t limit,
                        std::string_view after_record_id,
                        SyncPullResult& out) override;

    Error request_json(std::string_view method,
                       std::string_view path,
                       const nlohmann::json* body,
                       int& status_out,
                       nlohmann::json& resp_out);

private:
    HttpEndpoint endpoint_;
};

#if PM_DATABASE_HAS_POSTGRES
/**
 * Standalone multi-threaded HTTP/1.1 JSON sync server backed by PgSyncStore.
 * Supports port=0 (ephemeral port) for deterministic in-process emulation tests
 * and explicit bind/port for standalone `pm-database pg serve`.
 */
class PgHttpServer {
public:
    explicit PgHttpServer(std::shared_ptr<PgSyncStore> store);
    ~PgHttpServer();

    PgHttpServer(const PgHttpServer&) = delete;
    PgHttpServer& operator=(const PgHttpServer&) = delete;

    Error start(const std::string& bind_host, std::uint16_t port);
    std::uint16_t bound_port() const noexcept;
    void stop() noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
#endif

} // namespace pm::database::cli
