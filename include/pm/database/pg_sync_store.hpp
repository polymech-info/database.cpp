#pragma once

#include "pm/database/error.hpp"
#include "pm/database/store.hpp"
#include "pm/database/sync/transport.hpp"
#include "pm/database/types.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace pm::database {

struct PgSyncOptions {
    /// libpq connection URI or keyword/value string (e.g. "postgresql://postgres@127.0.0.1:5432/pm_sync").
    std::string conninfo;
    /// Apply versioned pm_sync_* migrations automatically on open.
    bool auto_migrate = true;
    /// Connection timeout in seconds (appended if connect_timeout is absent from conninfo).
    std::uint32_t connect_timeout_sec = 5;
};

struct PgStoredRecordView {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string record_id;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::uint64_t server_revision = 0;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    RecordEncoding encoding = RecordEncoding::Plaintext;
    bool payload_is_json = true;
    std::string operation_id;
    std::string summary_json;
    std::vector<std::uint8_t> wire_payload;
    std::int64_t updated_ms = 0;
};

/**
 * Thread-safe PostgreSQL sync-server store backed by libpq.
 *
 * Acts as the central sync source & target for local SQLite replicas
 * (desktop / Android) over either direct CLI commands or the HTTP sync server.
 * All writes run inside ACID transactions with vault-level FOR UPDATE locks
 * for strictly monotonic per-vault cursors, optimistic revision checks,
 * SHA-256 operation idempotency, tombstone non-resurrection, and account/device
 * authorization.
 */
class PgSyncStore final : public SyncTransport {
public:
    static std::unique_ptr<PgSyncStore> open(const PgSyncOptions& opts, Error& err);

    ~PgSyncStore() override;
    PgSyncStore(const PgSyncStore&) = delete;
    PgSyncStore& operator=(const PgSyncStore&) = delete;

    Error migrate();
    Error health(SyncServerHealth& out);

    Error create_vault(std::string_view owner_account,
                       std::string_view vault_id,
                       std::string_view initial_device_id);

    /// When true, `push_op` rejects plaintext encodings for this vault.
    Error set_vault_require_encryption(std::string_view owner_account,
                                       std::string_view vault_id,
                                       bool require_encryption);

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

    /// Register a device bearer token (stored only as PG sha256(token::bytea)).
    /// `expires_ms == 0` means no expiration.
    Error issue_device_token(std::string_view owner_account,
                             std::string_view vault_id,
                             std::string_view device_id,
                             std::string_view raw_token,
                             std::int64_t expires_ms = 0);

    /// Verify a bearer token against pm_sync_device_tokens + pm_sync_devices.approved.
    /// Sets `auth_err_code_out` to "" on success, else "unauthorized" | "token_expired" | "revoked".
    Error verify_device_token(std::string_view raw_token,
                              SyncAuthPrincipal& principal_out,
                              std::string& auth_err_code_out);

    Error put_recovery_package(std::string_view owner_account,
                               std::string_view vault_id,
                               std::span<const std::uint8_t> pkg);

    Error get_recovery_package(std::string_view owner_account,
                               std::string_view vault_id,
                               std::vector<std::uint8_t>& out);

    /// Dump raw wire bytes of all synced records and changes for a vault (for zero-knowledge leak tests).
    Error dump_vault_wire_bytes(std::string_view vault_id, std::vector<std::uint8_t>& out);

    Error query_records(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view collection,
                        std::size_t limit,
                        bool include_payload,
                        std::vector<PgStoredRecordView>& out);

    /// Fault-injection hook for tests: next push commits in PG but returns "dropped_ack".
    void drop_next_ack() noexcept;

    using SyncTransport::push_op;
    using SyncTransport::pull_since;
    using SyncTransport::pull_snapshot;

    Error push_op(const SyncPushRequest& req, const SyncCall& call, SyncPushResult& out) override;

    Error pull_since(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view device_id,
                     std::uint64_t after_cursor,
                     std::size_t limit,
                     const SyncCall& call,
                     SyncPullResult& out) override;

    Error pull_snapshot(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view device_id,
                        std::size_t limit,
                        SnapshotCursor& cursor,
                        const SyncCall& call,
                        SyncPullResult& out) override;

private:
    struct Impl;
    explicit PgSyncStore(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

/// Resolve default PG URI from explicit arg, else PM_PG_URI, else DATABASE_URL.
std::string resolve_pg_uri(std::string_view explicit_uri);

} // namespace pm::database
