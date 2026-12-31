#pragma once

#include "pm/database/codec.hpp"
#include "pm/database/error.hpp"
#include "pm/database/sync/types.hpp"
#include "pm/database/types.hpp"

#include <cstdint>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

namespace pm::database {

/**
 * Backend-agnostic transactional record and sync-replica store.
 *
 * SQLite is the default backend (`BackendKind::Sqlite`); `BackendKind::Memory`
 * provides a reference backend with identical semantics for differential tests.
 * Additional backends (e.g. PostgreSQL) can implement this same contract.
 */
class RecordStore {
public:
    virtual ~RecordStore() = default;

    virtual BackendCapabilities capabilities() const = 0;

    /// Atomic local write + optional sync outbox enqueue in one transaction.
    virtual Error put_record(const PutOptions& opts,
                             std::span<const std::uint8_t> payload,
                             RecordMeta& out) = 0;

    /// Atomic multi-record write inside one backend transaction (eliminates
    /// per-record WAL commit overhead during imports and multi-record turns).
    virtual Error put_batch(std::span<const BatchPutItem> items,
                            std::vector<RecordMeta>& out) = 0;

    /**
     * Group-commit multiple independent logical transactions inside ONE outer
     * backend transaction, isolating each logical transaction with a SAVEPOINT.
     *
     * If one logical transaction fails (e.g. revision conflict or invalid JSON),
     * only that transaction rolls back and receives its Error in results_out[i].
     * If the outer COMMIT itself fails, returns that Error and callers must treat
     * every transaction in the batch as uncommitted.
     */
    virtual Error commit_transactions_isolated(
        std::span<const LogicalTransaction> txs,
        std::vector<LogicalTransactionResult>& results_out) = 0;

    /// Atomic tombstone write + optional sync outbox enqueue in one transaction.
    virtual Error delete_record(const DeleteOptions& opts, RecordMeta& out) = 0;

    /// Read one record scoped strictly to (account_id, vault_id, record_id).
    virtual Error get_record(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view record_id,
                             bool include_payload,
                             Record& out) = 0;

    /**
     * Read a byte slice directly from a plaintext stored payload without
     * hydrating the entire multi-MiB blob (uses `sqlite3_blob_open` on SQLite).
     * Fails closed on encrypted or JSONB-encoded records.
     */
    virtual Error read_payload_slice(std::string_view account_id,
                                     std::string_view vault_id,
                                     std::string_view record_id,
                                     std::uint64_t offset,
                                     std::span<std::uint8_t> dst,
                                     std::size_t& bytes_read_out) = 0;

    /// Query records; metadata-only by default (`opts.include_payload == false`).
    virtual Error query_records(const QueryOptions& opts,
                                std::vector<Record>& out) = 0;

    /// List pending outbox entries for (account_id, vault_id) in FIFO order.
    virtual Error pending_outbox(std::string_view account_id,
                                 std::string_view vault_id,
                                 std::size_t limit,
                                 std::vector<OutboxEntry>& out) = 0;

    /**
     * Acknowledge a single outbox operation after server commit.
     * Clears only the matching operation_id, preserves newer local edits, and
     * never advances the pull cursor.
     */
    virtual Error ack_outbox(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view operation_id,
                             std::uint64_t server_revision) = 0;

    virtual Error get_cursor(std::string_view account_id,
                             std::string_view vault_id,
                             std::uint64_t& cursor_out) = 0;

    /// Load interrupted snapshot-bootstrap progress. `found_out` is false when none is stored.
    virtual Error get_snapshot_progress(std::string_view account_id,
                                        std::string_view vault_id,
                                        SnapshotCursor& cursor_out,
                                        bool& found_out) = 0;

    virtual Error save_snapshot_progress(std::string_view account_id,
                                         std::string_view vault_id,
                                         const SnapshotCursor& cursor) = 0;

    virtual Error clear_snapshot_progress(std::string_view account_id,
                                          std::string_view vault_id) = 0;

    /**
     * Apply one remote sync page. When `persist_cursor` is true, advance the
     * cursor in the same transaction. Snapshot bootstrap pages pass
     * `persist_cursor=false` until the last page so an interrupted bootstrap
     * cannot look finished. On any authentication/codec/validation/fault
     * failure, rolls back the entire page and leaves the cursor unchanged.
     * Never enqueues imported changes into the outbox.
     */
    virtual Error apply_pull_page(std::string_view account_id,
                                  std::string_view vault_id,
                                  std::span<const RemoteChange> changes,
                                  std::uint64_t next_cursor,
                                  bool is_snapshot_bootstrap,
                                  bool persist_cursor,
                                  PullPageResult& out) = 0;

    virtual Error explain_query(const QueryOptions& opts,
                                std::vector<QueryPlanRow>& out) = 0;

    virtual Error checkpoint() = 0;
    virtual Error checkpoint_passive() { return checkpoint(); }
    virtual Error health(HealthReport& out) = 0;

    /// Deterministic fault-injection hook for crash/rollback tests.
    virtual void set_fault_point(FaultPoint point) noexcept = 0;
};

/// Open a store with the requested backend (default: SQLite) and optional codec.
std::unique_ptr<RecordStore> open_store(const OpenOptions& opts,
                                        std::shared_ptr<PayloadCodec> codec,
                                        Error& err);

/// Convenience overload using PassThroughCodec (plaintext / local-only).
std::unique_ptr<RecordStore> open_store(const OpenOptions& opts, Error& err);

/// Pure validation helpers shared across all backends.
Error validate_identifier(std::string_view value, std::string_view field_name, std::size_t max_bytes);
Error validate_json_utf8(std::span<const std::uint8_t> bytes, std::string_view field_name);

} // namespace pm::database
