#include "pm/database/pg_sync_store.hpp"

#include <libpq-fe.h>

#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <utility>

namespace pm::database {

namespace {

std::int64_t now_unix_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

struct PgResDeleter {
    void operator()(PGresult* r) const noexcept {
        if (r)
            PQclear(r);
    }
};
using PgRes = std::unique_ptr<PGresult, PgResDeleter>;

std::size_t change_bytes(const RemoteChange& ch) {
    return ch.wire_payload.size() + ch.summary_json.size();
}

void trim_pull_bytes(SyncPullResult& out, std::size_t max_bytes, std::uint64_t fallback_cursor) {
    if (max_bytes == 0 || out.changes.empty())
        return;
    std::size_t used = 0;
    std::size_t keep = 0;
    for (; keep < out.changes.size(); ++keep) {
        const std::size_t n = change_bytes(out.changes[keep]);
        if (keep > 0 && used + n > max_bytes)
            break;
        used += n;
    }
    if (keep < out.changes.size()) {
        out.has_more = true;
        out.changes.resize(keep);
        if (!out.is_snapshot)
            out.next_cursor = out.changes.empty() ? fallback_cursor : out.changes.back().cursor;
    }
}

struct PgConnDeleter {
    void operator()(PGconn* c) const noexcept {
        if (c)
            PQfinish(c);
    }
};
using PgConn = std::unique_ptr<PGconn, PgConnDeleter>;

std::string trim_pg_error(const char* raw) {
    if (!raw)
        return "unknown PostgreSQL error";
    std::string s(raw);
    while (!s.empty() && (s.back() == '\n' || s.back() == '\r' || s.back() == ' '))
        s.pop_back();
    return s;
}

std::vector<std::uint8_t> decode_bytea_cell(const PGresult* res, int row, int col) {
    if (PQgetisnull(res, row, col))
        return {};
    const char* val = PQgetvalue(res, row, col);
    if (!val)
        return {};
    if (PQfformat(res, col) == 1) {
        const int len = PQgetlength(res, row, col);
        if (len <= 0)
            return {};
        const auto* p = reinterpret_cast<const std::uint8_t*>(val);
        return std::vector<std::uint8_t>(p, p + len);
    }
    std::size_t out_len = 0;
    unsigned char* unesc = PQunescapeBytea(reinterpret_cast<const unsigned char*>(val), &out_len);
    if (!unesc)
        return {};
    std::vector<std::uint8_t> out(unesc, unesc + out_len);
    PQfreemem(unesc);
    return out;
}

std::string cell_text(const PGresult* res, int row, int col) {
    if (PQgetisnull(res, row, col))
        return {};
    const char* v = PQgetvalue(res, row, col);
    return v ? std::string(v) : std::string{};
}

std::int64_t cell_int64(const PGresult* res, int row, int col) {
    if (PQgetisnull(res, row, col))
        return 0;
    const char* v = PQgetvalue(res, row, col);
    return v ? std::strtoll(v, nullptr, 10) : 0;
}

std::uint64_t cell_uint64(const PGresult* res, int row, int col) {
    const auto v = cell_int64(res, row, col);
    return v > 0 ? static_cast<std::uint64_t>(v) : 0;
}

bool cell_bool(const PGresult* res, int row, int col) {
    if (PQgetisnull(res, row, col))
        return false;
    const char* v = PQgetvalue(res, row, col);
    return v && (v[0] == 't' || v[0] == 'T' || v[0] == '1');
}

struct PgMigration {
    std::uint32_t version;
    const char* name;
    const char* sql;
};

constexpr std::array<PgMigration, 3> k_pg_migrations = {{
    {
        1,
        "initial_sync_schema",
        R"SQL(
        CREATE TABLE IF NOT EXISTS pm_sync_vaults (
            vault_id          TEXT    PRIMARY KEY,
            owner_account     TEXT    NOT NULL,
            current_epoch     INTEGER NOT NULL DEFAULT 1,
            change_counter    BIGINT  NOT NULL DEFAULT 0,
            retention_floor   BIGINT  NOT NULL DEFAULT 0,
            recovery_package  BYTEA   NOT NULL DEFAULT ''::bytea,
            created_ms        BIGINT  NOT NULL DEFAULT 0,
            updated_ms        BIGINT  NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_pm_sync_vaults_owner
            ON pm_sync_vaults (owner_account, vault_id);

        CREATE TABLE IF NOT EXISTS pm_sync_devices (
            vault_id          TEXT    NOT NULL REFERENCES pm_sync_vaults(vault_id) ON DELETE CASCADE,
            device_id         TEXT    NOT NULL,
            approved          BOOLEAN NOT NULL DEFAULT TRUE,
            created_ms        BIGINT  NOT NULL DEFAULT 0,
            revoked_ms        BIGINT  NOT NULL DEFAULT 0,
            PRIMARY KEY (vault_id, device_id)
        );

        CREATE TABLE IF NOT EXISTS pm_sync_records (
            account_id        TEXT     NOT NULL,
            vault_id          TEXT     NOT NULL REFERENCES pm_sync_vaults(vault_id) ON DELETE CASCADE,
            record_id         TEXT     NOT NULL,
            collection        TEXT     NOT NULL,
            parent_id         TEXT     NOT NULL DEFAULT '',
            sort_key          BIGINT   NOT NULL DEFAULT 0,
            server_revision   BIGINT   NOT NULL DEFAULT 1,
            key_epoch         INTEGER  NOT NULL DEFAULT 0,
            action            SMALLINT NOT NULL DEFAULT 1,
            encoding          SMALLINT NOT NULL DEFAULT 0,
            payload_is_json   BOOLEAN  NOT NULL DEFAULT TRUE,
            operation_id      TEXT     NOT NULL,
            summary_json      TEXT     NOT NULL DEFAULT '',
            wire_payload      BYTEA    NOT NULL DEFAULT ''::bytea,
            updated_ms        BIGINT   NOT NULL DEFAULT 0,
            PRIMARY KEY (account_id, vault_id, record_id)
        );

        CREATE INDEX IF NOT EXISTS idx_pm_sync_records_collection_sort
            ON pm_sync_records (account_id, vault_id, collection, sort_key DESC, record_id DESC);

        CREATE TABLE IF NOT EXISTS pm_sync_changes (
            vault_id          TEXT     NOT NULL REFERENCES pm_sync_vaults(vault_id) ON DELETE CASCADE,
            cursor            BIGINT   NOT NULL,
            account_id        TEXT     NOT NULL,
            record_id         TEXT     NOT NULL,
            collection        TEXT     NOT NULL,
            parent_id         TEXT     NOT NULL DEFAULT '',
            sort_key          BIGINT   NOT NULL DEFAULT 0,
            server_revision   BIGINT   NOT NULL,
            key_epoch         INTEGER  NOT NULL DEFAULT 0,
            action            SMALLINT NOT NULL DEFAULT 1,
            encoding          SMALLINT NOT NULL DEFAULT 0,
            payload_is_json   BOOLEAN  NOT NULL DEFAULT TRUE,
            operation_id      TEXT     NOT NULL,
            summary_json      TEXT     NOT NULL DEFAULT '',
            wire_payload      BYTEA    NOT NULL DEFAULT ''::bytea,
            updated_ms        BIGINT   NOT NULL DEFAULT 0,
            PRIMARY KEY (vault_id, cursor)
        );

        CREATE TABLE IF NOT EXISTS pm_sync_operations (
            vault_id          TEXT   NOT NULL REFERENCES pm_sync_vaults(vault_id) ON DELETE CASCADE,
            operation_id      TEXT   NOT NULL,
            payload_sha256    BYTEA  NOT NULL,
            server_revision   BIGINT NOT NULL,
            change_cursor     BIGINT NOT NULL,
            created_ms        BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (vault_id, operation_id)
        );
        )SQL",
    },
    {
        2,
        "device_bearer_tokens",
        R"SQL(
        CREATE TABLE IF NOT EXISTS pm_sync_device_tokens (
            token_sha256      BYTEA  PRIMARY KEY,
            account_id        TEXT   NOT NULL,
            vault_id          TEXT   NOT NULL REFERENCES pm_sync_vaults(vault_id) ON DELETE CASCADE,
            device_id         TEXT   NOT NULL,
            expires_ms        BIGINT NOT NULL DEFAULT 0,
            revoked_ms        BIGINT NOT NULL DEFAULT 0,
            created_ms        BIGINT NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_pm_sync_device_tokens_scope
            ON pm_sync_device_tokens (vault_id, device_id);
        )SQL",
    },
    {
        3,
        "vault_require_encryption",
        R"SQL(
        ALTER TABLE pm_sync_vaults
            ADD COLUMN IF NOT EXISTS require_encryption BOOLEAN NOT NULL DEFAULT FALSE;
        )SQL",
    },
}};

class PgTx {
public:
    PgTx(PGconn* conn, Error& err) : conn_(conn) {
        PgRes r(PQexec(conn_, "BEGIN"));
        if (!r || PQresultStatus(r.get()) != PGRES_COMMAND_OK) {
            err = Error::make(ErrorCode::IoError, "PG BEGIN failed: " + trim_pg_error(PQerrorMessage(conn_)));
            conn_ = nullptr;
            return;
        }
        active_ = true;
    }

    ~PgTx() { rollback(); }

    Error commit() {
        if (!active_ || !conn_)
            return Error::ok();
        PgRes r(PQexec(conn_, "COMMIT"));
        active_ = false;
        if (!r || PQresultStatus(r.get()) != PGRES_COMMAND_OK)
            return Error::make(ErrorCode::IoError, "PG COMMIT failed: " + trim_pg_error(PQerrorMessage(conn_)));
        return Error::ok();
    }

    void rollback() noexcept {
        if (!active_ || !conn_)
            return;
        PgRes r(PQexec(conn_, "ROLLBACK"));
        active_ = false;
    }

private:
    PGconn* conn_ = nullptr;
    bool active_ = false;
};

} // namespace

struct PgSyncStore::Impl {
    PgSyncOptions opts;
    PgConn conn;
    mutable std::mutex mutex;
    bool drop_next_ack = false;

    Error ensure_connected_locked() {
        if (conn && PQstatus(conn.get()) == CONNECTION_OK)
            return Error::ok();
        if (conn) {
            PQreset(conn.get());
            if (PQstatus(conn.get()) == CONNECTION_OK)
                return Error::ok();
        }
        std::string uri = opts.conninfo;
        if (uri.find("connect_timeout") == std::string::npos && opts.connect_timeout_sec > 0) {
            if (uri.rfind("postgres://", 0) == 0 || uri.rfind("postgresql://", 0) == 0) {
                uri += (uri.find('?') == std::string::npos) ? "?" : "&";
                uri += "connect_timeout=" + std::to_string(opts.connect_timeout_sec);
            } else {
                if (!uri.empty())
                    uri += " ";
                uri += "connect_timeout=" + std::to_string(opts.connect_timeout_sec);
            }
        }
        PgConn next(PQconnectdb(uri.c_str()));
        if (!next || PQstatus(next.get()) != CONNECTION_OK) {
            return Error::make(ErrorCode::IoError,
                               "PostgreSQL connect failed: " +
                                   trim_pg_error(next ? PQerrorMessage(next.get()) : "null PGconn"));
        }
        conn = std::move(next);
        return Error::ok();
    }

    PgRes exec_params_locked(const char* sql,
                             int n_params,
                             const char* const* values,
                             const int* lengths,
                             const int* formats,
                             ExecStatusType expected,
                             Error& err) {
        PgRes res(PQexecParams(conn.get(), sql, n_params, nullptr, values, lengths, formats, 0));
        if (!res) {
            err = Error::make(ErrorCode::IoError, "PGexecParams null: " + trim_pg_error(PQerrorMessage(conn.get())));
            return {};
        }
        if (PQresultStatus(res.get()) != expected) {
            err = Error::make(ErrorCode::IoError,
                              "PostgreSQL query error: " + trim_pg_error(PQresultErrorMessage(res.get())));
            return {};
        }
        return res;
    }

    // Authorize (account, vault, device). Sets out_code ("forbidden"|"revoked") on auth failure.
    Error check_device_auth_locked(std::string_view account_id,
                                   std::string_view vault_id,
                                   std::string_view device_id,
                                   bool for_update,
                                   std::uint64_t& change_counter_out,
                                   std::uint64_t& retention_floor_out,
                                   std::string& auth_err_code_out) {
        auth_err_code_out.clear();
        change_counter_out = 0;
        retention_floor_out = 0;

        const std::string vid(vault_id);
        const std::string dev(device_id);
        const char* v_params[1] = {vid.c_str()};
        const char* sql = for_update
            ? "SELECT owner_account, change_counter, retention_floor "
              "FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;"
            : "SELECT owner_account, change_counter, retention_floor "
              "FROM pm_sync_vaults WHERE vault_id=$1;";
        Error err;
        auto vres = exec_params_locked(sql, 1, v_params, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(vres.get()) == 0) {
            auth_err_code_out = "forbidden";
            return Error::ok();
        }
        const std::string owner = cell_text(vres.get(), 0, 0);
        if (owner != account_id) {
            auth_err_code_out = "forbidden";
            return Error::ok();
        }
        change_counter_out = cell_uint64(vres.get(), 0, 1);
        retention_floor_out = cell_uint64(vres.get(), 0, 2);

        const char* d_params[2] = {vid.c_str(), dev.c_str()};
        auto dres = exec_params_locked(
            "SELECT approved FROM pm_sync_devices WHERE vault_id=$1 AND device_id=$2;",
            2, d_params, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(dres.get()) == 0) {
            auth_err_code_out = "forbidden";
            return Error::ok();
        }
        if (!cell_bool(dres.get(), 0, 0)) {
            auth_err_code_out = "revoked";
            return Error::ok();
        }
        return Error::ok();
    }
};

std::string resolve_pg_uri(std::string_view explicit_uri) {
    if (!explicit_uri.empty())
        return std::string(explicit_uri);
    if (const char* e = std::getenv("PM_PG_URI"); e && e[0])
        return std::string(e);
    if (const char* e = std::getenv("DATABASE_URL"); e && e[0])
        return std::string(e);
    return {};
}

PgSyncStore::PgSyncStore(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
PgSyncStore::~PgSyncStore() = default;

std::unique_ptr<PgSyncStore> PgSyncStore::open(const PgSyncOptions& opts, Error& err) {
    err = Error::ok();
    if (opts.conninfo.empty()) {
        err = Error::make(ErrorCode::InvalidArgument, "PostgreSQL connection URI is empty");
        return nullptr;
    }
    auto impl = std::make_unique<Impl>();
    impl->opts = opts;
    err = impl->ensure_connected_locked();
    if (err)
        return nullptr;

    std::unique_ptr<PgSyncStore> store(new PgSyncStore(std::move(impl)));
    if (opts.auto_migrate) {
        err = store->migrate();
        if (err)
            return nullptr;
    }
    return store;
}

Error PgSyncStore::migrate() {
    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    {
        PgRes r(PQexec(impl_->conn.get(),
                       "CREATE TABLE IF NOT EXISTS pm_sync_schema_migrations ("
                       "  version INTEGER PRIMARY KEY,"
                       "  name TEXT NOT NULL,"
                       "  applied_ms BIGINT NOT NULL"
                       ");"));
        if (!r || PQresultStatus(r.get()) != PGRES_COMMAND_OK)
            return Error::make(ErrorCode::IoError,
                               "PG migration table failed: " + trim_pg_error(PQerrorMessage(impl_->conn.get())));
    }

    std::uint32_t current = 0;
    {
        auto r = impl_->exec_params_locked(
            "SELECT COALESCE(MAX(version), 0) FROM pm_sync_schema_migrations;",
            0, nullptr, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(r.get()) > 0)
            current = static_cast<std::uint32_t>(cell_int64(r.get(), 0, 0));
    }

    const std::int64_t ts = now_unix_ms();
    for (const auto& m : k_pg_migrations) {
        if (m.version <= current)
            continue;
        PgRes r(PQexec(impl_->conn.get(), m.sql));
        if (!r || PQresultStatus(r.get()) != PGRES_COMMAND_OK) {
            return Error::make(ErrorCode::IoError,
                               std::string("PG migration ") + m.name + " failed: " +
                                   trim_pg_error(PQerrorMessage(impl_->conn.get())));
        }
        const std::string ver_s = std::to_string(m.version);
        const std::string ts_s = std::to_string(ts);
        const char* params[3] = {ver_s.c_str(), m.name, ts_s.c_str()};
        (void)impl_->exec_params_locked(
            "INSERT INTO pm_sync_schema_migrations(version, name, applied_ms) VALUES($1, $2, $3);",
            3, params, nullptr, nullptr, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    return tx.commit();
}

Error PgSyncStore::health(SyncServerHealth& out) {
    out = {};
    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    out.backend = "postgres";
    Error err;
    {
        auto r = impl_->exec_params_locked("SHOW server_version;", 0, nullptr, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(r.get()) > 0)
            out.server_version = cell_text(r.get(), 0, 0);
    }
    {
        auto r = impl_->exec_params_locked(
            "SELECT COALESCE(MAX(version), 0) FROM pm_sync_schema_migrations;",
            0, nullptr, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (!err && PQntuples(r.get()) > 0)
            out.schema_version = static_cast<std::uint32_t>(cell_int64(r.get(), 0, 0));
        err = Error::ok();
    }
    if (out.schema_version >= 1) {
        auto r = impl_->exec_params_locked(
            "SELECT "
            "  (SELECT COUNT(*) FROM pm_sync_vaults),"
            "  (SELECT COUNT(*) FROM pm_sync_devices),"
            "  (SELECT COUNT(*) FROM pm_sync_records),"
            "  (SELECT COUNT(*) FROM pm_sync_changes);",
            0, nullptr, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(r.get()) > 0) {
            out.vault_count = cell_uint64(r.get(), 0, 0);
            out.device_count = cell_uint64(r.get(), 0, 1);
            out.record_count = cell_uint64(r.get(), 0, 2);
            out.change_count = cell_uint64(r.get(), 0, 3);
        }
    }
    return Error::ok();
}

Error PgSyncStore::create_vault(std::string_view owner_account,
                                std::string_view vault_id,
                                std::string_view initial_device_id) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(initial_device_id, "device_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string acct(owner_account);
    const std::string vid(vault_id);
    const std::string dev(initial_device_id);
    const std::string ts_s = std::to_string(now_unix_ms());

    {
        const char* p[1] = {vid.c_str()};
        auto existing = impl_->exec_params_locked(
            "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
            1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(existing.get()) > 0) {
            if (cell_text(existing.get(), 0, 0) != owner_account)
                return Error::make(ErrorCode::AccountScopeMismatch, "vault belongs to another account");
        } else {
            const char* vp[4] = {vid.c_str(), acct.c_str(), ts_s.c_str(), ts_s.c_str()};
            (void)impl_->exec_params_locked(
                "INSERT INTO pm_sync_vaults(vault_id, owner_account, created_ms, updated_ms) "
                "VALUES($1, $2, $3, $4);",
                4, vp, nullptr, nullptr, PGRES_COMMAND_OK, err);
            if (err)
                return err;
        }
    }

    {
        const char* dp[3] = {vid.c_str(), dev.c_str(), ts_s.c_str()};
        (void)impl_->exec_params_locked(
            "INSERT INTO pm_sync_devices(vault_id, device_id, approved, created_ms) "
            "VALUES($1, $2, TRUE, $3) "
            "ON CONFLICT (vault_id, device_id) DO UPDATE SET approved = TRUE, revoked_ms = 0;",
            3, dp, nullptr, nullptr, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    return tx.commit();
}

Error PgSyncStore::set_vault_require_encryption(std::string_view owner_account,
                                                std::string_view vault_id,
                                                bool require_encryption) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string vid(vault_id);
    const char* p[1] = {vid.c_str()};
    auto vres = impl_->exec_params_locked(
        "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
        1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(vres.get()) == 0 || cell_text(vres.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");

    const std::string flag = require_encryption ? "true" : "false";
    const std::string ts_s = std::to_string(now_unix_ms());
    const char* up[3] = {flag.c_str(), ts_s.c_str(), vid.c_str()};
    (void)impl_->exec_params_locked(
        "UPDATE pm_sync_vaults SET require_encryption = $1::boolean, updated_ms = $2 WHERE vault_id = $3;",
        3, up, nullptr, nullptr, PGRES_COMMAND_OK, err);
    if (err)
        return err;
    return tx.commit();
}

Error PgSyncStore::approve_device(std::string_view owner_account,
                                  std::string_view vault_id,
                                  std::string_view device_id) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(device_id, "device_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string vid(vault_id);
    const std::string dev(device_id);
    const std::string ts_s = std::to_string(now_unix_ms());

    const char* vp[1] = {vid.c_str()};
    auto vres = impl_->exec_params_locked(
        "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
        1, vp, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(vres.get()) == 0 || cell_text(vres.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");

    const char* dp[3] = {vid.c_str(), dev.c_str(), ts_s.c_str()};
    (void)impl_->exec_params_locked(
        "INSERT INTO pm_sync_devices(vault_id, device_id, approved, created_ms) "
        "VALUES($1, $2, TRUE, $3) "
        "ON CONFLICT (vault_id, device_id) DO UPDATE SET approved = TRUE, revoked_ms = 0;",
        3, dp, nullptr, nullptr, PGRES_COMMAND_OK, err);
    if (err)
        return err;

    return tx.commit();
}

Error PgSyncStore::revoke_device(std::string_view owner_account,
                                 std::string_view vault_id,
                                 std::string_view device_id,
                                 std::uint32_t new_epoch) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(device_id, "device_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string vid(vault_id);
    const std::string dev(device_id);
    const std::string ts_s = std::to_string(now_unix_ms());
    const std::string epoch_s = std::to_string(new_epoch);

    const char* vp[1] = {vid.c_str()};
    auto vres = impl_->exec_params_locked(
        "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
        1, vp, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(vres.get()) == 0 || cell_text(vres.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");

    const char* dp[3] = {vid.c_str(), dev.c_str(), ts_s.c_str()};
    (void)impl_->exec_params_locked(
        "INSERT INTO pm_sync_devices(vault_id, device_id, approved, created_ms, revoked_ms) "
        "VALUES($1, $2, FALSE, $3, $3) "
        "ON CONFLICT (vault_id, device_id) DO UPDATE SET approved = FALSE, revoked_ms = $3;",
        3, dp, nullptr, nullptr, PGRES_COMMAND_OK, err);
    if (err)
        return err;

    if (new_epoch > 0) {
        const char* ep[3] = {epoch_s.c_str(), ts_s.c_str(), vid.c_str()};
        (void)impl_->exec_params_locked(
            "UPDATE pm_sync_vaults SET current_epoch = GREATEST(current_epoch, $1::int), updated_ms = $2 "
            "WHERE vault_id = $3;",
            3, ep, nullptr, nullptr, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    return tx.commit();
}

Error PgSyncStore::advance_retention_floor(std::string_view owner_account,
                                           std::string_view vault_id,
                                           std::uint64_t new_floor) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string vid(vault_id);
    const std::string fl_s = std::to_string(new_floor);
    const std::string ts_s = std::to_string(now_unix_ms());
    const char* vp[1] = {vid.c_str()};
    auto vres = impl_->exec_params_locked(
        "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
        1, vp, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(vres.get()) == 0 || cell_text(vres.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");

    const char* up[3] = {fl_s.c_str(), ts_s.c_str(), vid.c_str()};
    (void)impl_->exec_params_locked(
        "UPDATE pm_sync_vaults SET retention_floor = $1::bigint, updated_ms = $2 WHERE vault_id = $3;",
        3, up, nullptr, nullptr, PGRES_COMMAND_OK, err);
    if (err)
        return err;
    return tx.commit();
}

Error PgSyncStore::issue_device_token(std::string_view owner_account,
                                      std::string_view vault_id,
                                      std::string_view device_id,
                                      std::string_view raw_token,
                                      std::int64_t expires_ms) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(device_id, "device_id", 128))
        return e;
    if (raw_token.size() < 8)
        return Error::make(ErrorCode::InvalidArgument, "device bearer token must be at least 8 bytes");

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    std::uint64_t cc = 0;
    std::uint64_t rf = 0;
    std::string auth_err;
    if (auto e = impl_->check_device_auth_locked(owner_account, vault_id, device_id,
                                                 /*for_update=*/true, cc, rf, auth_err)) {
        return e;
    }
    if (!auth_err.empty()) {
        return Error::make(ErrorCode::AccountScopeMismatch,
                           "cannot issue token: device is " + auth_err);
    }

    const std::string acct(owner_account);
    const std::string vid(vault_id);
    const std::string dev(device_id);
    const std::string exp_s = std::to_string(expires_ms);
    const std::string ts_s = std::to_string(now_unix_ms());
    const char* p[6] = {raw_token.data(), acct.c_str(), vid.c_str(), dev.c_str(), exp_s.c_str(), ts_s.c_str()};
    const int l[6] = {static_cast<int>(raw_token.size()), 0, 0, 0, 0, 0};
    const int f[6] = {1, 0, 0, 0, 0, 0};
    (void)impl_->exec_params_locked(
        "INSERT INTO pm_sync_device_tokens("
        "  token_sha256, account_id, vault_id, device_id, expires_ms, revoked_ms, created_ms"
        ") VALUES(sha256($1::bytea), $2, $3, $4, $5::bigint, 0, $6::bigint) "
        "ON CONFLICT (token_sha256) DO UPDATE SET "
        "  account_id=EXCLUDED.account_id, vault_id=EXCLUDED.vault_id, device_id=EXCLUDED.device_id,"
        "  expires_ms=EXCLUDED.expires_ms, revoked_ms=0;",
        6, p, l, f, PGRES_COMMAND_OK, err);
    if (err)
        return err;
    return tx.commit();
}

Error PgSyncStore::verify_device_token(std::string_view raw_token,
                                       SyncAuthPrincipal& principal_out,
                                       std::string& auth_err_code_out) {
    principal_out = {};
    auth_err_code_out.clear();
    if (raw_token.empty()) {
        auth_err_code_out = "unauthorized";
        return Error::ok();
    }

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    const char* p[1] = {raw_token.data()};
    const int l[1] = {static_cast<int>(raw_token.size())};
    const int f[1] = {1};
    Error err;
    auto res = impl_->exec_params_locked(
        "SELECT t.account_id, t.vault_id, t.device_id, t.expires_ms, t.revoked_ms, d.approved "
        "FROM pm_sync_device_tokens t "
        "JOIN pm_sync_devices d ON d.vault_id = t.vault_id AND d.device_id = t.device_id "
        "WHERE t.token_sha256 = sha256($1::bytea);",
        1, p, l, f, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(res.get()) == 0) {
        auth_err_code_out = "unauthorized";
        return Error::ok();
    }
    const std::int64_t expires_ms = cell_int64(res.get(), 0, 3);
    const std::int64_t revoked_ms = cell_int64(res.get(), 0, 4);
    const bool approved = cell_bool(res.get(), 0, 5);
    if (revoked_ms > 0 || !approved) {
        auth_err_code_out = "revoked";
        return Error::ok();
    }
    if (expires_ms > 0 && now_unix_ms() >= expires_ms) {
        auth_err_code_out = "token_expired";
        return Error::ok();
    }
    principal_out = SyncAuthPrincipal{
        .account_id = cell_text(res.get(), 0, 0),
        .vault_id = cell_text(res.get(), 0, 1),
        .device_id = cell_text(res.get(), 0, 2),
    };
    return Error::ok();
}

Error PgSyncStore::put_recovery_package(std::string_view owner_account,
                                        std::string_view vault_id,
                                        std::span<const std::uint8_t> pkg) {
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    const std::string vid(vault_id);
    const std::string ts_s = std::to_string(now_unix_ms());
    const char* vp[1] = {vid.c_str()};
    auto vres = impl_->exec_params_locked(
        "SELECT owner_account FROM pm_sync_vaults WHERE vault_id=$1 FOR UPDATE;",
        1, vp, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(vres.get()) == 0 || cell_text(vres.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");

    const char* ptr = pkg.empty() ? "" : reinterpret_cast<const char*>(pkg.data());
    const int len = static_cast<int>(pkg.size());
    const char* up[3] = {ptr, ts_s.c_str(), vid.c_str()};
    const int ul[3] = {len, 0, 0};
    const int uf[3] = {1, 0, 0};
    (void)impl_->exec_params_locked(
        "UPDATE pm_sync_vaults SET recovery_package = $1::bytea, updated_ms = $2 WHERE vault_id = $3;",
        3, up, ul, uf, PGRES_COMMAND_OK, err);
    if (err)
        return err;
    return tx.commit();
}

Error PgSyncStore::get_recovery_package(std::string_view owner_account,
                                        std::string_view vault_id,
                                        std::vector<std::uint8_t>& out) {
    out.clear();
    if (auto e = validate_identifier(owner_account, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    const std::string vid(vault_id);
    const char* p[1] = {vid.c_str()};
    Error err;
    auto res = impl_->exec_params_locked(
        "SELECT owner_account, recovery_package FROM pm_sync_vaults WHERE vault_id=$1;",
        1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    if (PQntuples(res.get()) == 0 || cell_text(res.get(), 0, 0) != owner_account)
        return Error::make(ErrorCode::AccountScopeMismatch, "vault not found or not owned by account");
    out = decode_bytea_cell(res.get(), 0, 1);
    if (out.empty())
        return Error::make(ErrorCode::NotFound, "no recovery package stored");
    return Error::ok();
}

Error PgSyncStore::dump_vault_wire_bytes(std::string_view vault_id, std::vector<std::uint8_t>& out) {
    out.clear();
    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    const std::string vid(vault_id);
    const char* p[1] = {vid.c_str()};
    Error err;

    auto append_str = [&](const std::string& s) {
        out.insert(out.end(), s.begin(), s.end());
    };
    auto append_vec = [&](const std::vector<std::uint8_t>& v) {
        out.insert(out.end(), v.begin(), v.end());
    };

    auto vr = impl_->exec_params_locked(
        "SELECT owner_account, recovery_package FROM pm_sync_vaults WHERE vault_id=$1;",
        1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    for (int i = 0; i < PQntuples(vr.get()); ++i) {
        append_str(cell_text(vr.get(), i, 0));
        append_vec(decode_bytea_cell(vr.get(), i, 1));
    }

    auto rr = impl_->exec_params_locked(
        "SELECT record_id, collection, operation_id, summary_json, wire_payload "
        "FROM pm_sync_records WHERE vault_id=$1;",
        1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    for (int i = 0; i < PQntuples(rr.get()); ++i) {
        append_str(cell_text(rr.get(), i, 0));
        append_str(cell_text(rr.get(), i, 1));
        append_str(cell_text(rr.get(), i, 2));
        append_str(cell_text(rr.get(), i, 3));
        append_vec(decode_bytea_cell(rr.get(), i, 4));
    }

    auto cr = impl_->exec_params_locked(
        "SELECT summary_json, wire_payload FROM pm_sync_changes WHERE vault_id=$1;",
        1, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;
    for (int i = 0; i < PQntuples(cr.get()); ++i) {
        append_str(cell_text(cr.get(), i, 0));
        append_vec(decode_bytea_cell(cr.get(), i, 1));
    }
    return Error::ok();
}

void PgSyncStore::drop_next_ack() noexcept {
    std::lock_guard lock(impl_->mutex);
    impl_->drop_next_ack = true;
}

Error PgSyncStore::push_op(const SyncPushRequest& req, const SyncCall& call, SyncPushResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    if (auto e = validate_identifier(req.account_id, "account_id", 128))
        return e;
    if (auto e = validate_identifier(req.vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(req.device_id, "device_id", 128))
        return e;
    if (auto e = validate_identifier(req.operation_id, "operation_id", 128))
        return e;
    if (auto e = validate_identifier(req.record_id, "record_id", 128))
        return e;
    if (auto e = validate_identifier(req.collection, "collection", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    Error err;
    PgTx tx(impl_->conn.get(), err);
    if (err)
        return err;

    std::uint64_t change_counter = 0;
    std::uint64_t retention_floor = 0;
    std::string auth_err;
    if (auto e = impl_->check_device_auth_locked(req.account_id, req.vault_id, req.device_id,
                                                 /*for_update=*/true, change_counter, retention_floor, auth_err)) {
        return e;
    }
    if (!auth_err.empty()) {
        out.ok = false;
        out.error_code = auth_err;
        out.error_message = (auth_err == "revoked") ? "device has been revoked" : "account or device not authorized";
        normalize_sync_push_result(out);
        return Error::ok();
    }

    {
        const char* vp[1] = {req.vault_id.c_str()};
        auto vres = impl_->exec_params_locked(
            "SELECT require_encryption FROM pm_sync_vaults WHERE vault_id=$1;",
            1, vp, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(vres.get()) > 0 && cell_bool(vres.get(), 0, 0) &&
            req.encoding != RecordEncoding::Encrypted) {
            out.ok = false;
            out.error_code = "encryption_required";
            out.error_message = "vault requires encrypted payloads";
            normalize_sync_push_result(out);
            return Error::ok();
        }
    }

    SyncPushRequest sealed_req = req;
    if (sealed_req.encoding == RecordEncoding::Encrypted)
        sealed_req.summary_json.clear();

    const char* payload_ptr = sealed_req.wire_payload.empty()
        ? ""
        : reinterpret_cast<const char*>(sealed_req.wire_payload.data());
    const int payload_len = static_cast<int>(sealed_req.wire_payload.size());

    // 1. Check idempotency / tamper detection using native PG sha256(bytea).
    {
        const char* p[3] = {req.vault_id.c_str(), req.operation_id.c_str(), payload_ptr};
        const int l[3] = {0, 0, payload_len};
        const int f[3] = {0, 0, 1};
        auto ores = impl_->exec_params_locked(
            "SELECT server_revision, change_cursor, (payload_sha256 = sha256($3::bytea)) AS matches "
            "FROM pm_sync_operations WHERE vault_id = $1 AND operation_id = $2;",
            3, p, l, f, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(ores.get()) > 0) {
            const bool matches = cell_bool(ores.get(), 0, 2);
            if (!matches) {
                out.ok = false;
                out.error_code = "operation_mismatch";
                out.error_message = "operation_id reused with different wire payload digest";
                normalize_sync_push_result(out);
                return Error::ok();
            }
            out.ok = true;
            out.error_code = "ok";
            out.server_revision = cell_uint64(ores.get(), 0, 0);
            out.change_cursor = cell_uint64(ores.get(), 0, 1);
            out.deduplicated = true;
            normalize_sync_push_result(out);
            return Error::ok();
        }
    }

    // 2. Check current record state for tombstone non-resurrection and optimistic base_revision.
    std::uint64_t current_rev = 0;
    {
        const char* p[3] = {req.account_id.c_str(), req.vault_id.c_str(), req.record_id.c_str()};
        auto rres = impl_->exec_params_locked(
            "SELECT server_revision, action FROM pm_sync_records "
            "WHERE account_id = $1 AND vault_id = $2 AND record_id = $3;",
            3, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
        if (err)
            return err;
        if (PQntuples(rres.get()) > 0) {
            current_rev = cell_uint64(rres.get(), 0, 0);
            const auto cur_action = static_cast<RecordAction>(cell_int64(rres.get(), 0, 1));
            if (cur_action == RecordAction::Tombstone && req.action == RecordAction::Upsert) {
                out.ok = false;
                out.error_code = "tombstoned";
                out.error_message = "cannot resurrect tombstoned record";
                out.server_revision = current_rev;
                normalize_sync_push_result(out);
                return Error::ok();
            }
            if (req.base_revision != current_rev) {
                out.ok = false;
                out.error_code = "conflict";
                out.error_message = "base_revision does not match server_revision";
                out.server_revision = current_rev;
                normalize_sync_push_result(out);
                return Error::ok();
            }
        } else if (req.base_revision != 0) {
            out.ok = false;
            out.error_code = "conflict";
            out.error_message = "base_revision must be 0 for new record";
            out.server_revision = 0;
            normalize_sync_push_result(out);
            return Error::ok();
        }
    }

    const std::uint64_t next_rev = current_rev + 1;
    const std::uint64_t next_cursor = change_counter + 1;
    const std::int64_t ts = req.updated_ms > 0 ? req.updated_ms : now_unix_ms();

    const std::string sort_s = std::to_string(req.sort_key);
    const std::string rev_s = std::to_string(next_rev);
    const std::string cur_s = std::to_string(next_cursor);
    const std::string epoch_s = std::to_string(req.key_epoch);
    const std::string act_s = std::to_string(static_cast<int>(req.action));
    const std::string enc_s = std::to_string(static_cast<int>(req.encoding));
    const std::string json_s = req.payload_is_json ? "true" : "false";
    const std::string ts_s = std::to_string(ts);

    // 3. Upsert pm_sync_records
    {
        const char* p[15] = {
            req.account_id.c_str(), req.vault_id.c_str(), req.record_id.c_str(),
            req.collection.c_str(), req.parent_id.c_str(), sort_s.c_str(),
            rev_s.c_str(), epoch_s.c_str(), act_s.c_str(), enc_s.c_str(),
            json_s.c_str(), req.operation_id.c_str(), sealed_req.summary_json.c_str(),
            payload_ptr, ts_s.c_str(),
        };
        const int l[15] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, payload_len, 0};
        const int f[15] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0};
        (void)impl_->exec_params_locked(
            "INSERT INTO pm_sync_records("
            "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
            "  server_revision, key_epoch, action, encoding, payload_is_json,"
            "  operation_id, summary_json, wire_payload, updated_ms"
            ") VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) "
            "ON CONFLICT (account_id, vault_id, record_id) DO UPDATE SET "
            "  collection=EXCLUDED.collection, parent_id=EXCLUDED.parent_id, sort_key=EXCLUDED.sort_key,"
            "  server_revision=EXCLUDED.server_revision, key_epoch=EXCLUDED.key_epoch,"
            "  action=EXCLUDED.action, encoding=EXCLUDED.encoding, payload_is_json=EXCLUDED.payload_is_json,"
            "  operation_id=EXCLUDED.operation_id, summary_json=EXCLUDED.summary_json,"
            "  wire_payload=EXCLUDED.wire_payload, updated_ms=EXCLUDED.updated_ms;",
            15, p, l, f, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    // 4. Append pm_sync_changes
    {
        const char* p[16] = {
            req.vault_id.c_str(), cur_s.c_str(), req.account_id.c_str(), req.record_id.c_str(),
            req.collection.c_str(), req.parent_id.c_str(), sort_s.c_str(),
            rev_s.c_str(), epoch_s.c_str(), act_s.c_str(), enc_s.c_str(),
            json_s.c_str(), req.operation_id.c_str(), sealed_req.summary_json.c_str(),
            payload_ptr, ts_s.c_str(),
        };
        const int l[16] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, payload_len, 0};
        const int f[16] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0};
        (void)impl_->exec_params_locked(
            "INSERT INTO pm_sync_changes("
            "  vault_id, cursor, account_id, record_id, collection, parent_id, sort_key,"
            "  server_revision, key_epoch, action, encoding, payload_is_json,"
            "  operation_id, summary_json, wire_payload, updated_ms"
            ") VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16);",
            16, p, l, f, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    // 5. Record operation receipt with native PG sha256(bytea)
    {
        const char* p[6] = {
            req.vault_id.c_str(), req.operation_id.c_str(), payload_ptr,
            rev_s.c_str(), cur_s.c_str(), ts_s.c_str(),
        };
        const int l[6] = {0, 0, payload_len, 0, 0, 0};
        const int f[6] = {0, 0, 1, 0, 0, 0};
        (void)impl_->exec_params_locked(
            "INSERT INTO pm_sync_operations("
            "  vault_id, operation_id, payload_sha256, server_revision, change_cursor, created_ms"
            ") VALUES($1, $2, sha256($3::bytea), $4, $5, $6);",
            6, p, l, f, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    // 6. Advance vault change_counter
    {
        const char* p[3] = {cur_s.c_str(), ts_s.c_str(), req.vault_id.c_str()};
        (void)impl_->exec_params_locked(
            "UPDATE pm_sync_vaults SET change_counter = $1::bigint, updated_ms = $2 WHERE vault_id = $3;",
            3, p, nullptr, nullptr, PGRES_COMMAND_OK, err);
        if (err)
            return err;
    }

    if (auto e = tx.commit())
        return e;

    if (impl_->drop_next_ack) {
        impl_->drop_next_ack = false;
        out.ok = false;
        out.error_code = "dropped_ack";
        out.error_message = "injected dropped ack after server commit";
        normalize_sync_push_result(out);
        return Error::ok();
    }

    out.ok = true;
    out.error_code = "ok";
    out.server_revision = next_rev;
    out.change_cursor = next_cursor;
    out.deduplicated = false;
    normalize_sync_push_result(out);
    return Error::ok();
}

Error PgSyncStore::pull_since(std::string_view account_id,
                              std::string_view vault_id,
                              std::string_view device_id,
                              std::uint64_t after_cursor,
                              std::size_t limit,
                              const SyncCall& call,
                              SyncPullResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    if (auto e = validate_identifier(account_id, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(device_id, "device_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    std::uint64_t change_counter = 0;
    std::uint64_t retention_floor = 0;
    std::string auth_err;
    if (auto e = impl_->check_device_auth_locked(account_id, vault_id, device_id,
                                                 /*for_update=*/false, change_counter, retention_floor, auth_err)) {
        return e;
    }
    if (!auth_err.empty()) {
        out.ok = false;
        out.error_code = auth_err;
        out.error_message = (auth_err == "revoked") ? "device has been revoked" : "account or device not authorized";
        normalize_sync_pull_result(out);
        return Error::ok();
    }

    if (after_cursor < retention_floor) {
        out.ok = false;
        out.error_code = "cursor_expired";
        out.error_message = "cursor below server retention_floor; snapshot bootstrap required";
        normalize_sync_pull_result(out);
        return Error::ok();
    }

    const std::size_t page_lim = (limit == 0) ? 200 : limit;
    const std::string vid(vault_id);
    const std::string after_s = std::to_string(after_cursor);
    const std::string fetch_s = std::to_string(page_lim + 1);
    const char* p[3] = {vid.c_str(), after_s.c_str(), fetch_s.c_str()};

    Error err;
    auto res = impl_->exec_params_locked(
        "SELECT cursor, account_id, record_id, collection, parent_id, sort_key,"
        "       server_revision, key_epoch, action, encoding, payload_is_json,"
        "       operation_id, summary_json, wire_payload, updated_ms "
        "FROM pm_sync_changes "
        "WHERE vault_id = $1 AND cursor > $2::bigint "
        "ORDER BY cursor ASC LIMIT $3::bigint;",
        3, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;

    const int n = PQntuples(res.get());
    const bool has_more = static_cast<std::size_t>(n) > page_lim;
    const int emit = has_more ? static_cast<int>(page_lim) : n;

    out.ok = true;
    out.error_code = "ok";
    out.next_cursor = after_cursor;
    out.has_more = has_more;
    out.changes.reserve(static_cast<std::size_t>(emit));

    for (int i = 0; i < emit; ++i) {
        const std::uint64_t cur = cell_uint64(res.get(), i, 0);
        out.changes.push_back(RemoteChange{
            .account_id = cell_text(res.get(), i, 1),
            .vault_id = vid,
            .collection = cell_text(res.get(), i, 3),
            .record_id = cell_text(res.get(), i, 2),
            .parent_id = cell_text(res.get(), i, 4),
            .sort_key = cell_int64(res.get(), i, 5),
            .operation_id = cell_text(res.get(), i, 11),
            .server_revision = cell_uint64(res.get(), i, 6),
            .cursor = cur,
            .key_epoch = static_cast<std::uint32_t>(cell_int64(res.get(), i, 7)),
            .action = static_cast<RecordAction>(cell_int64(res.get(), i, 8)),
            .encoding = static_cast<RecordEncoding>(cell_int64(res.get(), i, 9)),
            .payload_is_json = cell_bool(res.get(), i, 10),
            .summary_json = cell_text(res.get(), i, 12),
            .wire_payload = decode_bytea_cell(res.get(), i, 13),
            .updated_ms = cell_int64(res.get(), i, 14),
        });
        out.next_cursor = cur;
    }
    trim_pull_bytes(out, call.max_bytes, after_cursor);
    normalize_sync_pull_result(out);
    return Error::ok();
}

Error PgSyncStore::pull_snapshot(std::string_view account_id,
                                 std::string_view vault_id,
                                 std::string_view device_id,
                                 std::size_t limit,
                                 SnapshotCursor& cursor,
                                 const SyncCall& call,
                                 SyncPullResult& out) {
    out = {};
    if (auto e = call.check())
        return e;
    if (auto e = validate_identifier(account_id, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(device_id, "device_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    std::uint64_t change_counter = 0;
    std::uint64_t retention_floor = 0;
    std::string auth_err;
    if (auto e = impl_->check_device_auth_locked(account_id, vault_id, device_id,
                                                 /*for_update=*/false, change_counter, retention_floor, auth_err)) {
        return e;
    }
    if (!auth_err.empty()) {
        out.ok = false;
        out.error_code = auth_err;
        out.error_message = (auth_err == "revoked") ? "device has been revoked" : "account or device not authorized";
        normalize_sync_pull_result(out);
        return Error::ok();
    }

    const std::size_t page_lim = (limit == 0) ? 200 : limit;
    const std::string acct(account_id);
    const std::string vid(vault_id);
    const std::string after_id(cursor.after_record_id);
    const std::string fetch_s = std::to_string(page_lim + 1);
    const char* p[4] = {acct.c_str(), vid.c_str(), after_id.c_str(), fetch_s.c_str()};

    Error err;
    auto res = impl_->exec_params_locked(
        "SELECT record_id, collection, parent_id, sort_key, server_revision, key_epoch,"
        "       action, encoding, payload_is_json, operation_id, summary_json, wire_payload, updated_ms "
        "FROM pm_sync_records "
        "WHERE account_id = $1 AND vault_id = $2 AND record_id > $3 "
        "ORDER BY record_id ASC LIMIT $4::bigint;",
        4, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    if (err)
        return err;

    const int n = PQntuples(res.get());
    const bool has_more = static_cast<std::size_t>(n) > page_lim;
    const int emit = has_more ? static_cast<int>(page_lim) : n;

    if (cursor.watermark != 0 && cursor.watermark > change_counter) {
        out.ok = false;
        out.error_code = "error";
        out.error_message = "snapshot watermark is ahead of vault change_counter";
        normalize_sync_pull_result(out);
        return Error::ok();
    }
    const std::uint64_t frozen = (cursor.watermark == 0) ? change_counter : cursor.watermark;
    const std::string expected_id = make_snapshot_id(vault_id, frozen);
    if (!cursor.snapshot_id.empty() && cursor.snapshot_id != expected_id) {
        out.ok = false;
        out.error_code = "snapshot_mismatch";
        out.error_message = "snapshot_id does not match the frozen watermark";
        normalize_sync_pull_result(out);
        return Error::ok();
    }
    cursor.watermark = frozen;
    cursor.snapshot_id = expected_id;

    out.ok = true;
    out.error_code = "ok";
    out.next_cursor = frozen;
    out.has_more = has_more;
    out.is_snapshot = true;
    out.snapshot = cursor;
    out.changes.reserve(static_cast<std::size_t>(emit));

    for (int i = 0; i < emit; ++i) {
        out.changes.push_back(RemoteChange{
            .account_id = acct,
            .vault_id = vid,
            .collection = cell_text(res.get(), i, 1),
            .record_id = cell_text(res.get(), i, 0),
            .parent_id = cell_text(res.get(), i, 2),
            .sort_key = cell_int64(res.get(), i, 3),
            .operation_id = cell_text(res.get(), i, 9),
            .server_revision = cell_uint64(res.get(), i, 4),
            .cursor = frozen,
            .key_epoch = static_cast<std::uint32_t>(cell_int64(res.get(), i, 5)),
            .action = static_cast<RecordAction>(cell_int64(res.get(), i, 6)),
            .encoding = static_cast<RecordEncoding>(cell_int64(res.get(), i, 7)),
            .payload_is_json = cell_bool(res.get(), i, 8),
            .summary_json = cell_text(res.get(), i, 10),
            .wire_payload = decode_bytea_cell(res.get(), i, 11),
            .updated_ms = cell_int64(res.get(), i, 12),
        });
    }
    trim_pull_bytes(out, call.max_bytes, frozen);
    if (!out.changes.empty())
        cursor.after_record_id = out.changes.back().record_id;
    out.snapshot = cursor;
    normalize_sync_pull_result(out);
    return Error::ok();
}

Error PgSyncStore::query_records(std::string_view account_id,
                                 std::string_view vault_id,
                                 std::string_view collection,
                                 std::size_t limit,
                                 bool include_payload,
                                 std::vector<PgStoredRecordView>& out) {
    out.clear();
    if (auto e = validate_identifier(account_id, "account_id", 128))
        return e;
    if (auto e = validate_identifier(vault_id, "vault_id", 128))
        return e;

    std::lock_guard lock(impl_->mutex);
    if (auto e = impl_->ensure_connected_locked())
        return e;

    const std::string acct(account_id);
    const std::string vid(vault_id);
    const std::string col(collection);
    const std::string lim_s = std::to_string(limit == 0 ? 100 : limit);

    Error err;
    PgRes res;
    if (col.empty()) {
        const char* p[3] = {acct.c_str(), vid.c_str(), lim_s.c_str()};
        const char* sql = include_payload
            ? "SELECT record_id, collection, parent_id, sort_key, server_revision, key_epoch,"
              "       action, encoding, payload_is_json, operation_id, summary_json, wire_payload, updated_ms "
              "FROM pm_sync_records WHERE account_id=$1 AND vault_id=$2 "
              "ORDER BY sort_key DESC, record_id DESC LIMIT $3::bigint;"
            : "SELECT record_id, collection, parent_id, sort_key, server_revision, key_epoch,"
              "       action, encoding, payload_is_json, operation_id, summary_json, ''::bytea, updated_ms "
              "FROM pm_sync_records WHERE account_id=$1 AND vault_id=$2 "
              "ORDER BY sort_key DESC, record_id DESC LIMIT $3::bigint;";
        res = impl_->exec_params_locked(sql, 3, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    } else {
        const char* p[4] = {acct.c_str(), vid.c_str(), col.c_str(), lim_s.c_str()};
        const char* sql = include_payload
            ? "SELECT record_id, collection, parent_id, sort_key, server_revision, key_epoch,"
              "       action, encoding, payload_is_json, operation_id, summary_json, wire_payload, updated_ms "
              "FROM pm_sync_records WHERE account_id=$1 AND vault_id=$2 AND collection=$3 "
              "ORDER BY sort_key DESC, record_id DESC LIMIT $4::bigint;"
            : "SELECT record_id, collection, parent_id, sort_key, server_revision, key_epoch,"
              "       action, encoding, payload_is_json, operation_id, summary_json, ''::bytea, updated_ms "
              "FROM pm_sync_records WHERE account_id=$1 AND vault_id=$2 AND collection=$3 "
              "ORDER BY sort_key DESC, record_id DESC LIMIT $4::bigint;";
        res = impl_->exec_params_locked(sql, 4, p, nullptr, nullptr, PGRES_TUPLES_OK, err);
    }
    if (err)
        return err;

    const int n = PQntuples(res.get());
    out.reserve(static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) {
        out.push_back(PgStoredRecordView{
            .account_id = acct,
            .vault_id = vid,
            .collection = cell_text(res.get(), i, 1),
            .record_id = cell_text(res.get(), i, 0),
            .parent_id = cell_text(res.get(), i, 2),
            .sort_key = cell_int64(res.get(), i, 3),
            .server_revision = cell_uint64(res.get(), i, 4),
            .key_epoch = static_cast<std::uint32_t>(cell_int64(res.get(), i, 5)),
            .action = static_cast<RecordAction>(cell_int64(res.get(), i, 6)),
            .encoding = static_cast<RecordEncoding>(cell_int64(res.get(), i, 7)),
            .payload_is_json = cell_bool(res.get(), i, 8),
            .operation_id = cell_text(res.get(), i, 9),
            .summary_json = cell_text(res.get(), i, 10),
            .wire_payload = include_payload ? decode_bytea_cell(res.get(), i, 11) : std::vector<std::uint8_t>{},
            .updated_ms = cell_int64(res.get(), i, 12),
        });
    }
    return Error::ok();
}

} // namespace pm::database
