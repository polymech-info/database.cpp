#pragma once

#include "pm/database/error.hpp"
#include "pm/database/types.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace pm::database {

enum class SyncErrorCode : std::uint16_t {
    Ok = 0,
    Forbidden,
    Revoked,
    Unauthorized,
    TokenExpired,
    Conflict,
    Tombstoned,
    OperationMismatch,
    CursorExpired,
    EncryptionRequired,
    SnapshotMismatch,
    Cancelled,
    DeadlineExceeded,
    Error,
};

enum class ConflictPolicy : std::uint8_t {
    StopAll = 1,
    SkipRecord = 2,
    CollectAndContinue = 3,
};

struct SnapshotCursor {
    std::uint64_t watermark = 0;
    std::string after_record_id;
    std::string snapshot_id;
};

struct SyncCall {
    std::size_t max_bytes = 0;
    std::uint32_t timeout_ms = 0;
    const std::atomic<bool>* cancel_flag = nullptr;
    std::chrono::steady_clock::time_point deadline{};

    [[nodiscard]] Error check() const {
        if (cancel_flag && cancel_flag->load(std::memory_order_relaxed))
            return Error::make(ErrorCode::Cancelled, "sync request cancelled");
        const auto now = std::chrono::steady_clock::now();
        if (deadline.time_since_epoch().count() != 0 && now >= deadline)
            return Error::make(ErrorCode::DeadlineExceeded, "sync request deadline exceeded");
        return Error::ok();
    }

    [[nodiscard]] std::uint32_t remaining_timeout_ms() const {
        if (deadline.time_since_epoch().count() == 0)
            return timeout_ms;
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            return 1;
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
        const auto capped = left <= 0 ? 1 : static_cast<std::uint32_t>(left);
        if (timeout_ms == 0)
            return capped;
        return capped < timeout_ms ? capped : timeout_ms;
    }
};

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
    SyncErrorCode error = SyncErrorCode::Ok;
    /// Serialization form of `error` ("ok" | "forbidden" | "revoked" | ...).
    std::string error_code;
    std::string error_message;
    std::uint64_t server_revision = 0;
    std::uint64_t change_cursor = 0;
    bool deduplicated = false;
};

struct SyncPullResult {
    bool ok = false;
    SyncErrorCode error = SyncErrorCode::Ok;
    /// Serialization form of `error` ("ok" | "forbidden" | "revoked" | "cursor_expired" | ...).
    std::string error_code;
    std::string error_message;
    std::vector<RemoteChange> changes;
    std::uint64_t next_cursor = 0;
    bool has_more = false;
    bool is_snapshot = false;
    SnapshotCursor snapshot;
};

struct SyncAuthPrincipal {
    std::string account_id;
    std::string vault_id;
    std::string device_id;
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

struct SyncReplicaOptions {
    std::string account_id;
    std::string vault_id;
    std::string device_id;
    bool push = true;
    bool pull = true;
    std::size_t push_limit = 500;
    std::size_t pull_page_size = 200;
    std::size_t max_push_bytes = 8U * 1024U * 1024U;
    std::size_t max_pull_bytes = 8U * 1024U * 1024U;
    /// Stop pushing on first conflict/tombstoned error instead of continuing later ops.
    bool stop_on_push_conflict = false;
    ConflictPolicy conflict_policy = ConflictPolicy::SkipRecord;
    std::uint32_t deadline_ms = 0;
    const std::atomic<bool>* cancel_flag = nullptr;
};

struct SyncPushFailure {
    std::string operation_id;
    std::string record_id;
    SyncErrorCode error = SyncErrorCode::Error;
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

[[nodiscard]] SyncErrorCode parse_sync_error_code(std::string_view code) noexcept;
[[nodiscard]] const char* sync_error_code_name(SyncErrorCode code) noexcept;
void normalize_sync_push_result(SyncPushResult& out);
void normalize_sync_pull_result(SyncPullResult& out);
[[nodiscard]] std::string make_snapshot_id(std::string_view vault_id, std::uint64_t watermark);

} // namespace pm::database
