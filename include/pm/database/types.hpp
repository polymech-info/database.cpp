#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace pm::database {

enum class BackendKind : std::uint8_t {
    Sqlite = 1,
    Memory = 2,
};

enum class JsonStorageMode : std::uint8_t {
    Text = 1,
    Jsonb = 2,
};

enum class PayloadLayout : std::uint8_t {
    /// Store payload BLOB inline on the main `records` row.
    Inline = 1,
    /// Keep `records` compact (metadata + summary_json only) and store bulky
    /// payloads in a separate `record_payloads` table to avoid B-tree bloat.
    SplitTable = 2,
};

enum class RecordAction : std::uint8_t {
    Upsert = 1,
    Tombstone = 2,
};

enum class RecordEncoding : std::uint8_t {
    Plaintext = 0,
    Encrypted = 1,
};

enum class Durability : std::uint8_t {
    Normal = 1,
    Full = 2,
};

enum class CheckpointMode : std::uint8_t {
    Passive = 1,
    Truncate = 2,
};

#if defined(__ANDROID__)
inline constexpr bool k_mobile_memory_profile = true;
#else
inline constexpr bool k_mobile_memory_profile = false;
#endif

enum class FaultPoint : std::uint8_t {
    None = 0,
    AfterOutboxInsert = 1,
    MidPullBatch = 2,
    BeforePullCommit = 3,
};

struct Limits {
    std::size_t max_payload_bytes = 16U * 1024U * 1024U; // 16 MiB default plaintext cap
    std::size_t max_summary_bytes = 64U * 1024U;         // 64 KiB extracted metadata cap
    std::size_t max_batch_size = 2048U;
    std::size_t max_id_bytes = 128U;

    /// AEAD envelopes are larger than the plaintext they seal.
    [[nodiscard]] std::size_t max_wire_bytes() const noexcept {
        return max_payload_bytes + 4096U;
    }
};

struct OpenOptions {
    BackendKind backend = BackendKind::Sqlite;
    /// Empty or ":memory:" opens an in-memory SQLite database when backend == Sqlite.
    std::filesystem::path path;
    bool read_only = false;
    JsonStorageMode json_mode = JsonStorageMode::Text;
    PayloadLayout payload_layout = PayloadLayout::SplitTable;
    bool wal = true;
    Durability durability = Durability::Normal;
    std::uint32_t busy_timeout_ms = 5000;
    /// Desktop 16 KiB pages cut overflow pages 4x for multi-MiB JSON payloads.
    /// Android starts at 8 KiB.
    std::uint32_t page_size = k_mobile_memory_profile ? 8192 : 16384;
    /// SQLite page cache in KiB. Always a positive KiB quantity; the engine
    /// converts it to SQLite's negative `PRAGMA cache_size` form.
    std::uint32_t cache_kib = k_mobile_memory_profile ? 8192 : 32768;
    /// Read-only WAL reader cache in KiB. 0 means use `cache_kib`.
    std::uint32_t reader_cache_kib = k_mobile_memory_profile ? 4096 : 16384;
    /// SQLite mmap_size in bytes (0 disables mmap).
    std::int64_t mmap_size_bytes = k_mobile_memory_profile ? (16LL * 1024 * 1024) : (64LL * 1024 * 1024);
    /// Limits retained -wal file size after checkpoint reset.
    std::int64_t journal_size_limit_bytes = k_mobile_memory_profile ? (16LL * 1024 * 1024) : (32LL * 1024 * 1024);
    bool foreign_keys = true;
    /// Fail fast on invalid UTF-8 JSON when payload_is_json is true.
    bool strict_json = true;
    /// Private-vault policy: every local write must seal. Default remains opt-in.
    bool require_encryption = false;
    Limits limits{};
};

struct BackendCapabilities {
    std::string backend_name;
    std::string backend_version;
    bool persistent = false;
    bool transactions = false;
    bool json_extract = false;
    bool jsonb = false;
    bool fts5 = false;
    bool explain_query_plan = false;
    bool incremental_blob_io = false;
};

/**
 * Lightweight metadata row returned without hydrating bulky payloads.
 */
struct RecordMeta {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string record_id;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::uint64_t local_revision = 0;
    std::uint64_t server_revision = 0;
    std::uint64_t base_revision = 0;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    RecordEncoding encoding = RecordEncoding::Plaintext;
    bool payload_is_json = false;
    std::uint64_t payload_bytes = 0;
    std::int64_t created_ms = 0;
    std::int64_t updated_ms = 0;
    std::string summary_json;
};

struct Record {
    RecordMeta meta;
    std::vector<std::uint8_t> payload;
};

struct PutOptions {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string record_id;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::string operation_id;
    std::optional<std::uint64_t> expected_base_revision;
    std::uint32_t key_epoch = 0;
    std::string summary_json;
    bool queue_sync = true;
    bool payload_is_json = true;
    /// Opt-in encryption. Requires an encrypting PayloadCodec; fails closed otherwise.
    bool encrypt = false;
    std::int64_t now_ms = 0;
};

struct BatchPutItem {
    PutOptions options;
    std::span<const std::uint8_t> payload;
};

/// Owned single record write inside a queued LogicalTransaction.
struct LogicalWriteOp {
    PutOptions options;
    std::vector<std::uint8_t> payload;
};

/// Atomic multi-op unit submitted to WriteQueue or commit_transactions_isolated().
struct LogicalTransaction {
    std::vector<LogicalWriteOp> puts;

    std::size_t approx_bytes() const noexcept {
        std::size_t total = 0;
        for (const auto& op : puts)
            total += op.payload.size() + op.options.summary_json.size() + 128;
        return total;
    }
};

struct LogicalTransactionResult {
    Error error;
    std::vector<RecordMeta> metas;
    /// True when a later Buffered write with the same coalesce key replaced this one.
    bool superseded = false;
};

struct DeleteOptions {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string record_id;
    std::string operation_id;
    std::optional<std::uint64_t> expected_base_revision;
    std::uint32_t key_epoch = 0;
    bool queue_sync = true;
    bool encrypt = false;
    std::int64_t now_ms = 0;
};

struct OutboxEntry {
    std::uint64_t seq = 0;
    std::string account_id;
    std::string vault_id;
    std::string operation_id;
    std::string record_id;
    std::string collection;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::uint64_t base_revision = 0;
    std::uint64_t local_revision = 0;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    RecordEncoding encoding = RecordEncoding::Plaintext;
    bool payload_is_json = false;
    std::string summary_json;
    std::vector<std::uint8_t> wire_payload;
    std::uint32_t attempts = 0;
    std::int64_t created_ms = 0;
};

struct RemoteChange {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string record_id;
    std::string parent_id;
    std::int64_t sort_key = 0;
    std::string operation_id;
    std::uint64_t server_revision = 0;
    std::uint64_t cursor = 0;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    RecordEncoding encoding = RecordEncoding::Plaintext;
    bool payload_is_json = true;
    std::string summary_json;
    std::vector<std::uint8_t> wire_payload;
    std::int64_t updated_ms = 0;
};

struct PullPageResult {
    std::size_t applied = 0;
    std::size_t skipped_stale = 0;
    std::size_t rejected_tombstoned = 0;
    std::uint64_t new_cursor = 0;
};

struct QueryOptions {
    std::string account_id;
    std::string vault_id;
    std::string collection;
    std::string parent_id;
    bool include_tombstones = false;
    /// Default false: scan lightweight metadata without hydrating large payloads.
    bool include_payload = false;
    std::size_t limit = 100;
    std::size_t offset = 0;
    std::optional<std::int64_t> after_sort_key;
    bool newest_first = false;
    /// Optional JSON path filter (e.g. "$.kind") evaluated on summary_json or payload.
    std::string json_path;
    std::string json_equals;
    /// When true, evaluate json_path on the full payload column instead of summary_json.
    bool filter_on_payload = false;
};

struct QueryPlanRow {
    int id = 0;
    int parent = 0;
    std::string detail;
};

struct HealthReport {
    std::string backend;
    std::string backend_version;
    std::string json_mode;
    std::string payload_layout;
    std::uint32_t schema_version = 0;
    bool wal_enabled = false;
    std::string journal_mode;
    std::string synchronous;
    bool jsonb_supported = false;
    bool fts5_supported = false;
    bool integrity_ok = false;
    std::uint64_t page_size = 0;
    std::uint64_t page_count = 0;
    std::uint64_t db_bytes = 0;
    std::uint64_t wal_bytes = 0;
    std::uint64_t record_count = 0;
    std::uint64_t outbox_count = 0;
};

const char* backend_kind_name(BackendKind kind) noexcept;
const char* json_storage_mode_name(JsonStorageMode mode) noexcept;
const char* payload_layout_name(PayloadLayout layout) noexcept;
const char* record_action_name(RecordAction action) noexcept;
const char* record_encoding_name(RecordEncoding encoding) noexcept;

} // namespace pm::database
