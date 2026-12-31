#pragma once

#include "pm/database/store.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace pm::database {

enum class WriteMode : std::uint8_t {
    /// Fire-and-forget / coalescable progress and streaming checkpoints.
    Buffered = 0,
    /// Participates in group commit; caller awaits outer COMMIT completion.
    Committed = 1,
    /// Drains everything queued ahead and forces an immediate commit boundary.
    Barrier = 2,
};

struct WriteQueueOptions {
    /// Queue backpressure limits (separate from batch limits).
    std::size_t max_queued_ops = 256;
    std::size_t max_queued_bytes = k_mobile_memory_profile ? (4U * 1024U * 1024U) : (16U * 1024U * 1024U);
    /// Single-transaction group-commit batch limits.
    std::size_t max_batch_ops = 64;
    std::size_t max_batch_bytes = 2U * 1024U * 1024U;
    /// Short coalescing window (ms) to gather concurrent writers into one batch.
    /// Set to 0 to disable waiting (drains immediately ready items only).
    std::uint32_t coalesce_window_ms = 2;
    /// Dedicated SQLITE_OPEN_READONLY connections for concurrent WAL reads.
    std::size_t reader_connections = k_mobile_memory_profile ? 1 : 2;
    /// When true, submit() waits when the queue is at capacity; when false,
    /// returns an immediately-ready future carrying ErrorCode::Busy.
    bool block_when_full = true;
};

struct WriteQueueStats {
    std::uint64_t submitted_txs = 0;
    std::uint64_t committed_txs = 0;
    std::uint64_t failed_txs = 0;
    std::uint64_t coalesced_ops = 0;
    std::uint64_t batches_committed = 0;
    std::uint64_t busy_errors = 0;
    std::uint64_t oversized_solo_txs = 0;
    std::size_t peak_queue_ops = 0;
    std::size_t peak_queue_bytes = 0;
    double shutdown_drain_ms = 0.0;
};

/**
 * Optional single-writer bounded group-commit queue + dedicated read-only
 * WAL reader pool for a database file.
 *
 * Guarantees:
 * - Single writer thread owns all mutations on the writer store (no intra-process
 *   SQLITE_BUSY polling between producers sharing this queue).
 * - Logical transactions preserve atomicity; unrelated transactions sharing a
 *   batch are isolated via SQLite SAVEPOINTs and never acknowledged before the
 *   outer COMMIT succeeds.
 * - After a Committed/Barrier future resolves with !result.error, any fresh
 *   read on the reader pool observes the committed record (read-after-write).
 * - shutdown() / destructor drains all queued writes before closing handles.
 */
class WriteQueue {
public:
    ~WriteQueue();
    WriteQueue(const WriteQueue&) = delete;
    WriteQueue& operator=(const WriteQueue&) = delete;
    WriteQueue(WriteQueue&&) = delete;
    WriteQueue& operator=(WriteQueue&&) = delete;

    static std::unique_ptr<WriteQueue> open(const OpenOptions& db_opts,
                                            const WriteQueueOptions& queue_opts,
                                            std::shared_ptr<PayloadCodec> codec,
                                            Error& err);

    /// Submit an atomic logical transaction.
    /// `coalesce_key` is honored ONLY when `mode == WriteMode::Buffered` and
    /// `tx.puts.size() == 1`. Committed, Barrier, and multi-op transactions are
    /// never coalesced.
    std::future<LogicalTransactionResult> submit(LogicalTransaction tx,
                                                 WriteMode mode = WriteMode::Committed,
                                                 std::string coalesce_key = {});

    /// Convenience single-record submit.
    std::future<LogicalTransactionResult> put_record_async(PutOptions opts,
                                                           std::vector<std::uint8_t> payload,
                                                           WriteMode mode = WriteMode::Committed,
                                                           std::string coalesce_key = {});

    /// Wait until every write submitted before this call is durably committed.
    /// Returns Ok even if some preceding logical transactions failed.
    Error barrier();

    /// Drain like `barrier()`, then report the first preceding write failure.
    Error flush_checked();

    /// Read paths execute on the dedicated read-only WAL reader pool without
    /// acquiring the writer mutex.
    Error get_record(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view record_id,
                     bool include_payload,
                     Record& out);

    Error query_records(const QueryOptions& opts, std::vector<Record>& out);

    Error read_payload_slice(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view record_id,
                             std::uint64_t offset,
                             std::span<std::uint8_t> dst,
                             std::size_t& bytes_read_out);

    /// Read-only sync helpers executed on the dedicated WAL reader pool.
    Error pending_outbox(std::string_view account_id,
                         std::string_view vault_id,
                         std::size_t limit,
                         std::vector<OutboxEntry>& out);

    Error get_cursor(std::string_view account_id,
                     std::string_view vault_id,
                     std::uint64_t& cursor_out);

    Error get_snapshot_progress(std::string_view account_id,
                                std::string_view vault_id,
                                SnapshotCursor& cursor_out,
                                bool& found_out);

    Error save_snapshot_progress(std::string_view account_id,
                                 std::string_view vault_id,
                                 const SnapshotCursor& cursor);

    Error clear_snapshot_progress(std::string_view account_id,
                                  std::string_view vault_id);

    /// Mutating sync helpers serialized through the single writer thread so
    /// background sync runs concurrently with UI/LLM WriteQueue producers
    /// with zero intra-process SQLITE_BUSY contention.
    Error ack_outbox(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view operation_id,
                     std::uint64_t server_revision);

    Error apply_pull_page(std::string_view account_id,
                          std::string_view vault_id,
                          std::span<const RemoteChange> changes,
                          std::uint64_t next_cursor,
                          bool is_snapshot_bootstrap,
                          bool persist_cursor,
                          PullPageResult& out);

    Error delete_record(const DeleteOptions& opts, RecordMeta& out);

    /// Execute an arbitrary writer-side operation serialized on the writer thread.
    Error exec_on_writer(std::function<Error(RecordStore&)> fn);

    /// Drain pending writes, run WAL TRUNCATE checkpoint on writer, and return status.
    Error checkpoint();

    /// Drain pending writes, then run a PASSIVE WAL checkpoint.
    Error checkpoint_passive();

    /// Drain all queued writes and stop the writer thread cleanly. Idempotent.
    void shutdown();

    WriteQueueStats stats() const;

    std::size_t reader_count() const noexcept { return readers_.size(); }

private:
    struct Entry {
        LogicalTransaction tx;
        WriteMode mode = WriteMode::Committed;
        std::string coalesce_key;
        std::size_t approx_bytes = 0;
        std::promise<LogicalTransactionResult> promise;
        bool is_barrier_only = false;
        std::function<Error(RecordStore&)> writer_fn;
    };

    WriteQueue(WriteQueueOptions queue_opts,
               std::unique_ptr<RecordStore> writer,
               std::vector<std::unique_ptr<RecordStore>> readers);

    void writer_loop();
    RecordStore& pick_reader() noexcept;

    WriteQueueOptions opts_;
    std::unique_ptr<RecordStore> writer_;
    std::vector<std::unique_ptr<RecordStore>> readers_;
    std::atomic<std::size_t> reader_rr_{0};

    mutable std::mutex mutex_;
    std::condition_variable cv_not_empty_;
    std::condition_variable cv_not_full_;
    std::deque<Entry> queue_;
    std::size_t queued_bytes_ = 0;
    std::size_t inflight_bytes_ = 0;
    bool stopping_ = false;
    bool stopped_ = false;
    bool preceding_write_failed_ = false;
    Error preceding_write_error_{};
    WriteQueueStats stats_{};

    std::thread writer_thread_;
    std::condition_variable cv_stopped_;
    std::mutex shutdown_mutex_;
};

} // namespace pm::database
