#pragma once

#include "pm/database/error.hpp"
#include "pm/database/store.hpp"
#include "pm/database/types.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace pm::database {

struct SyncPushRequest {
    std::string account_id;
    std::string vault_id;
    std::string device_id;
    std::string operation_id;
    std::string record_id;
    std::string collection;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::uint64_t base_revision = 0;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    RecordEncoding encoding = RecordEncoding::Plaintext;
    bool payload_is_json = true;
    std::string summary_json;
    std::vector<std::uint8_t> wire_payload;
    std::int64_t updated_ms = 0;
};

struct SyncPushResult {
    bool ok = false;
    /// "ok" | "forbidden" | "revoked" | "conflict" | "tombstoned" | "operation_mismatch" | "error"
    std::string error_code;
    std::string error_message;
    std::uint64_t server_revision = 0;
    std::uint64_t change_cursor = 0;
    bool deduplicated = false;
};

struct SyncPullResult {
    bool ok = false;
    /// "ok" | "forbidden" | "revoked" | "cursor_expired" | "error"
    std::string error_code;
    std::string error_message;
    std::vector<RemoteChange> changes;
    std::uint64_t next_cursor = 0;
    bool has_more = false;
    bool is_snapshot = false;
};

struct SyncServerHealth {
    std::string backend;
    std::string server_version;
    std::uint32_t schema_version = 0;
    std::uint64_t vault_count = 0;
    std::uint64_t device_count = 0;
    std::uint64_t record_count = 0;
    std::uint64_t change_count = 0;
};

/**
 * Transport-agnostic remote sync server contract.
 * Implemented both directly over PostgreSQL (`PgSyncStore`) and over HTTP
 * (`HttpSyncClient`) so desktop/Android clients and server tests share one driver.
 */
class SyncTransport {
public:
    virtual ~SyncTransport() = default;

    virtual Error push_op(const SyncPushRequest& req, SyncPushResult& out) = 0;

    virtual Error pull_since(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view device_id,
                             std::uint64_t after_cursor,
                             std::size_t limit,
                             SyncPullResult& out) = 0;

    virtual Error pull_snapshot(std::string_view account_id,
                                std::string_view vault_id,
                                std::string_view device_id,
                                std::size_t limit,
                                std::string_view after_record_id,
                                SyncPullResult& out) = 0;
};

struct SyncReplicaOptions {
    std::string account_id;
    std::string vault_id;
    std::string device_id;
    bool push = true;
    bool pull = true;
    std::size_t push_limit = 500;
    std::size_t pull_page_size = 200;
    /// Stop pushing on first conflict/tombstoned error instead of continuing later ops.
    bool stop_on_push_conflict = false;
};

struct SyncPushFailure {
    std::string operation_id;
    std::string record_id;
    std::string error_code;
    std::string error_message;
    std::uint64_t server_revision = 0;
};

struct SyncReplicaReport {
    std::size_t pushed = 0;
    std::size_t deduplicated = 0;
    std::size_t push_conflicts = 0;
    std::size_t push_tombstoned = 0;
    std::size_t pulled_pages = 0;
    std::size_t pulled_applied = 0;
    std::size_t pulled_skipped_stale = 0;
    std::size_t pulled_rejected_tombstoned = 0;
    bool used_snapshot_bootstrap = false;
    std::uint64_t start_cursor = 0;
    std::uint64_t end_cursor = 0;
    std::vector<SyncPushFailure> failures;
};

/**
 * Bidirectional sync cycle between a local RecordStore (SQLite/Memory) and a
 * remote SyncTransport (direct PostgreSQL or HTTP sync server).
 *
 * Push drains local outbox FIFO and acks committed/deduplicated ops.
 * Pull fetches pages since the local cursor, falling back automatically to
 * paginated snapshot bootstrap when the server reports `cursor_expired`.
 */
Error sync_replica(RecordStore& local,
                   SyncTransport& remote,
                   const SyncReplicaOptions& opts,
                   SyncReplicaReport& report_out);

} // namespace pm::database
