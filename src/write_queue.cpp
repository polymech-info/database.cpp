#include "pm/database/write_queue.hpp"

#include <algorithm>
#include <chrono>

namespace pm::database {
namespace {

std::future<LogicalTransactionResult> make_error_future(Error err) {
    std::promise<LogicalTransactionResult> p;
    LogicalTransactionResult res;
    res.error = std::move(err);
    p.set_value(std::move(res));
    return p.get_future();
}

} // namespace

WriteQueue::WriteQueue(WriteQueueOptions queue_opts,
                       std::unique_ptr<RecordStore> writer,
                       std::vector<std::unique_ptr<RecordStore>> readers)
    : opts_(queue_opts),
      writer_(std::move(writer)),
      readers_(std::move(readers)),
      writer_thread_(&WriteQueue::writer_loop, this) {}

WriteQueue::~WriteQueue() {
    shutdown();
}

std::unique_ptr<WriteQueue> WriteQueue::open(const OpenOptions& db_opts,
                                             const WriteQueueOptions& queue_opts,
                                             std::shared_ptr<PayloadCodec> codec,
                                             Error& err) {
    err = Error::ok();
    if (db_opts.read_only) {
        err = Error::make(ErrorCode::InvalidArgument, "WriteQueue requires a writable OpenOptions");
        return nullptr;
    }
    if (queue_opts.max_queued_ops == 0 || queue_opts.max_batch_ops == 0) {
        err = Error::make(ErrorCode::InvalidArgument, "queue and batch op limits must be > 0");
        return nullptr;
    }

    auto writer = open_store(db_opts, codec, err);
    if (err || !writer)
        return nullptr;

    std::vector<std::unique_ptr<RecordStore>> readers;
    const bool file_backed_sqlite =
        db_opts.backend == BackendKind::Sqlite &&
        !db_opts.path.empty() && db_opts.path != ":memory:";
    if (file_backed_sqlite && queue_opts.reader_connections > 0) {
        OpenOptions ro = db_opts;
        ro.read_only = true;
        readers.reserve(queue_opts.reader_connections);
        for (std::size_t i = 0; i < queue_opts.reader_connections; ++i) {
            Error rerr;
            auto reader = open_store(ro, codec, rerr);
            if (rerr || !reader) {
                err = std::move(rerr);
                return nullptr;
            }
            readers.push_back(std::move(reader));
        }
    }

    return std::unique_ptr<WriteQueue>(
        new WriteQueue(queue_opts, std::move(writer), std::move(readers)));
}

std::future<LogicalTransactionResult> WriteQueue::submit(LogicalTransaction tx,
                                                         WriteMode mode,
                                                         std::string coalesce_key) {
    const std::size_t bytes = tx.approx_bytes();
    const bool can_coalesce =
        (mode == WriteMode::Buffered) && (tx.puts.size() == 1) && !coalesce_key.empty();

    std::unique_lock lock(mutex_);
    if (stopping_) {
        return make_error_future(
            Error::make(ErrorCode::InvalidArgument, "WriteQueue is shutting down"));
    }

    // Coalesce redundant Buffered single-op writes before checking backpressure,
    // so rapid progress updates never stall or bloat the queue.
    if (can_coalesce) {
        for (auto it = queue_.rbegin(); it != queue_.rend(); ++it) {
            if (it->mode == WriteMode::Buffered && !it->is_barrier_only &&
                it->coalesce_key == coalesce_key) {
                // Replace queued payload in place; fulfill superseded caller's
                // future immediately as coalesced (ok, empty metas).
                LogicalTransactionResult superseded{};
                it->promise.set_value(std::move(superseded));

                queued_bytes_ -= it->approx_bytes;
                it->tx = std::move(tx);
                it->approx_bytes = bytes;
                queued_bytes_ += bytes;
                it->promise = std::promise<LogicalTransactionResult>{};
                auto fut = it->promise.get_future();
                ++stats_.submitted_txs;
                ++stats_.coalesced_ops;
                stats_.peak_queue_bytes = std::max(stats_.peak_queue_bytes, queued_bytes_);
                return fut;
            }
        }
    }

    auto has_space = [&]() {
        if (stopping_)
            return true;
        // Always admit a single oversized transaction when queue is empty so
        // records larger than max_queued_bytes never deadlock.
        if (queue_.empty())
            return true;
        return queue_.size() < opts_.max_queued_ops &&
               (queued_bytes_ + bytes) <= opts_.max_queued_bytes;
    };

    if (!has_space()) {
        if (!opts_.block_when_full) {
            ++stats_.busy_errors;
            return make_error_future(
                Error::make(ErrorCode::Busy, "WriteQueue is full (backpressure)"));
        }
        cv_not_full_.wait(lock, has_space);
        if (stopping_) {
            return make_error_future(
                Error::make(ErrorCode::InvalidArgument, "WriteQueue is shutting down"));
        }
    }

    Entry entry{};
    entry.tx = std::move(tx);
    entry.mode = mode;
    entry.coalesce_key = can_coalesce ? std::move(coalesce_key) : std::string{};
    entry.approx_bytes = bytes;
    auto fut = entry.promise.get_future();

    queue_.push_back(std::move(entry));
    queued_bytes_ += bytes;
    ++stats_.submitted_txs;
    stats_.peak_queue_ops = std::max(stats_.peak_queue_ops, queue_.size());
    stats_.peak_queue_bytes = std::max(stats_.peak_queue_bytes, queued_bytes_);

    lock.unlock();
    cv_not_empty_.notify_one();
    return fut;
}

std::future<LogicalTransactionResult> WriteQueue::put_record_async(PutOptions opts,
                                                                   std::vector<std::uint8_t> payload,
                                                                   WriteMode mode,
                                                                   std::string coalesce_key) {
    LogicalTransaction tx;
    tx.puts.push_back(LogicalWriteOp{
        .options = std::move(opts),
        .payload = std::move(payload),
    });
    return submit(std::move(tx), mode, std::move(coalesce_key));
}

Error WriteQueue::barrier() {
    std::future<LogicalTransactionResult> fut;
    {
        std::lock_guard lock(mutex_);
        if (stopping_)
            return Error::make(ErrorCode::InvalidArgument, "WriteQueue is shutting down");
        Entry entry{};
        entry.mode = WriteMode::Barrier;
        entry.is_barrier_only = true;
        fut = entry.promise.get_future();
        queue_.push_back(std::move(entry));
    }
    cv_not_empty_.notify_one();
    auto res = fut.get();
    return res.error;
}

RecordStore& WriteQueue::pick_reader() noexcept {
    if (readers_.empty())
        return *writer_;
    const std::size_t idx = reader_rr_.fetch_add(1, std::memory_order_relaxed) % readers_.size();
    return *readers_[idx];
}

Error WriteQueue::get_record(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view record_id,
                             bool include_payload,
                             Record& out) {
    return pick_reader().get_record(account_id, vault_id, record_id, include_payload, out);
}

Error WriteQueue::query_records(const QueryOptions& opts, std::vector<Record>& out) {
    return pick_reader().query_records(opts, out);
}

Error WriteQueue::read_payload_slice(std::string_view account_id,
                                     std::string_view vault_id,
                                     std::string_view record_id,
                                     std::uint64_t offset,
                                     std::span<std::uint8_t> dst,
                                     std::size_t& bytes_read_out) {
    return pick_reader().read_payload_slice(account_id, vault_id, record_id, offset, dst, bytes_read_out);
}

Error WriteQueue::checkpoint() {
    if (auto e = barrier())
        return e;
    return writer_->checkpoint();
}

void WriteQueue::shutdown() {
    const auto t0 = std::chrono::steady_clock::now();
    {
        std::lock_guard lock(mutex_);
        if (stopped_)
            return;
        stopping_ = true;
    }
    cv_not_empty_.notify_all();
    cv_not_full_.notify_all();
    if (writer_thread_.joinable())
        writer_thread_.join();
    const auto t1 = std::chrono::steady_clock::now();
    {
        std::lock_guard lock(mutex_);
        stopped_ = true;
        stats_.shutdown_drain_ms =
            std::chrono::duration<double, std::milli>(t1 - t0).count();
    }
}

WriteQueueStats WriteQueue::stats() const {
    std::lock_guard lock(mutex_);
    return stats_;
}

void WriteQueue::writer_loop() {
    while (true) {
        std::vector<Entry> batch_entries;
        std::vector<Entry> barrier_entries;
        std::size_t batch_bytes = 0;

        {
            std::unique_lock lock(mutex_);
            cv_not_empty_.wait(lock, [&]() { return stopping_ || !queue_.empty(); });
            if (queue_.empty() && stopping_)
                break;

            // Coalesce window applies only when ALL queued items are fire-and-forget
            // Buffered writes (so rapid progress updates coalesce without burning I/O).
            // When any Committed or Barrier write is waiting, flush immediately without
            // sleeping (avoids Windows' 15.6ms timer tick on wait_for(2ms)): concurrent
            // writers arriving while the current COMMIT runs still group-commit naturally
            // into the very next batch!
            if (opts_.coalesce_window_ms > 0 && opts_.max_batch_ops > 1 && !stopping_) {
                auto should_flush_now = [&]() {
                    if (stopping_ || queue_.size() >= opts_.max_batch_ops ||
                        queued_bytes_ >= opts_.max_batch_bytes) {
                        return true;
                    }
                    for (const auto& e : queue_) {
                        if (e.mode != WriteMode::Buffered)
                            return true;
                    }
                    return false;
                };
                if (!should_flush_now()) {
                    cv_not_empty_.wait_for(
                        lock,
                        std::chrono::milliseconds(opts_.coalesce_window_ms),
                        should_flush_now);
                }
            }

            while (!queue_.empty() && batch_entries.size() < opts_.max_batch_ops) {
                auto& front = queue_.front();
                if (front.is_barrier_only) {
                    barrier_entries.push_back(std::move(front));
                    queue_.pop_front();
                    break;
                }

                // Explicit handling for individual transactions exceeding max_batch_bytes:
                // if we already have items in this batch, commit them first and run
                // the oversized transaction solo on the next cycle.
                if (front.approx_bytes > opts_.max_batch_bytes && !batch_entries.empty())
                    break;

                if (!batch_entries.empty() &&
                    (batch_bytes + front.approx_bytes) > opts_.max_batch_bytes) {
                    break;
                }

                const bool is_oversized_solo =
                    front.approx_bytes > opts_.max_batch_bytes && batch_entries.empty();
                const bool is_barrier = (front.mode == WriteMode::Barrier);

                queued_bytes_ -= front.approx_bytes;
                batch_bytes += front.approx_bytes;
                batch_entries.push_back(std::move(front));
                queue_.pop_front();

                if (is_oversized_solo) {
                    ++stats_.oversized_solo_txs;
                    break;
                }
                if (is_barrier)
                    break;
            }
        }
        cv_not_full_.notify_all();

        if (!batch_entries.empty()) {
            std::vector<LogicalTransaction> txs;
            txs.reserve(batch_entries.size());
            for (auto& e : batch_entries)
                txs.push_back(std::move(e.tx));

            std::vector<LogicalTransactionResult> results;
            Error outer_err = writer_->commit_transactions_isolated(txs, results);

            std::uint64_t ok_count = 0;
            std::uint64_t fail_count = 0;
            std::uint64_t busy_count = 0;

            if (outer_err) {
                if (outer_err.code == ErrorCode::Busy)
                    ++busy_count;
                for (auto& e : batch_entries) {
                    LogicalTransactionResult r{};
                    r.error = outer_err;
                    e.promise.set_value(std::move(r));
                    ++fail_count;
                }
                for (auto& b : barrier_entries) {
                    LogicalTransactionResult r{};
                    r.error = outer_err;
                    b.promise.set_value(std::move(r));
                }
            } else {
                for (std::size_t i = 0; i < batch_entries.size(); ++i) {
                    auto res = i < results.size() ? std::move(results[i]) : LogicalTransactionResult{};
                    if (res.error) {
                        ++fail_count;
                        if (res.error.code == ErrorCode::Busy)
                            ++busy_count;
                    } else {
                        ++ok_count;
                    }
                    batch_entries[i].promise.set_value(std::move(res));
                }
                for (auto& b : barrier_entries) {
                    b.promise.set_value(LogicalTransactionResult{});
                }
            }

            {
                std::lock_guard lock(mutex_);
                stats_.committed_txs += ok_count;
                stats_.failed_txs += fail_count;
                stats_.busy_errors += busy_count;
                ++stats_.batches_committed;
            }
        } else {
            for (auto& b : barrier_entries) {
                b.promise.set_value(LogicalTransactionResult{});
            }
        }
    }
}

} // namespace pm::database
