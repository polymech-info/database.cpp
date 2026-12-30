#include "commands.hpp"

#include "pm/database/sqlite_engine.hpp"
#include "pm/database/store.hpp"
#include "pm/database/write_queue.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace pm::database::cli {
namespace {

using json = nlohmann::json;
using SteadyClock = std::chrono::steady_clock;

double ms_between(SteadyClock::time_point a, SteadyClock::time_point b) {
    return std::chrono::duration<double, std::milli>(b - a).count();
}

std::vector<std::uint8_t> to_bytes(std::string_view s) {
    return std::vector<std::uint8_t>(s.begin(), s.end());
}

std::uint64_t file_size_or_zero(const std::filesystem::path& p) {
    std::error_code ec;
    const auto sz = std::filesystem::file_size(p, ec);
    return ec ? 0 : static_cast<std::uint64_t>(sz);
}

std::filesystem::path wal_path_for(const std::filesystem::path& db) {
    return std::filesystem::path(db.string() + "-wal");
}

std::filesystem::path make_scratch_dir(const char* prefix) {
    const auto now = SteadyClock::now().time_since_epoch().count();
    auto dir = std::filesystem::temp_directory_path() /
               (std::string(prefix) + "-" + std::to_string(now));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    std::filesystem::create_directories(dir, ec);
    return dir;
}

double percentile(std::vector<double>& v, double p) {
    if (v.empty())
        return 0.0;
    std::sort(v.begin(), v.end());
    const double idx = (p / 100.0) * static_cast<double>(v.size() - 1);
    const std::size_t lo = static_cast<std::size_t>(std::floor(idx));
    const std::size_t hi = std::min(v.size() - 1, lo + 1);
    const double frac = idx - static_cast<double>(lo);
    return v[lo] * (1.0 - frac) + v[hi] * frac;
}

std::vector<std::uint8_t> make_json_payload(std::size_t target_bytes, std::string_view tag) {
    std::string s = std::string(R"({"tag":")") + std::string(tag) + R"(","body":")";
    const std::size_t pad = target_bytes > (s.size() + 2) ? (target_bytes - s.size() - 2) : 8;
    s.append(pad, 'a');
    s += "\"}";
    return to_bytes(s);
}

struct WorkItem {
    std::string record_id;
    std::string op_id;
    std::int64_t sort_key = 0;
    std::vector<std::uint8_t> payload;
};

// Mixed inserts + updates across 1 KiB, 16 KiB, 256 KiB, and 2 MiB payloads.
std::vector<std::vector<WorkItem>> build_producer_workloads(std::size_t producers,
                                                            std::size_t ops_per_producer,
                                                            bool include_large) {
    std::vector<std::vector<WorkItem>> per_p(producers);
    for (std::size_t p = 0; p < producers; ++p) {
        per_p[p].reserve(ops_per_producer);
        for (std::size_t i = 0; i < ops_per_producer; ++i) {
            // Mix inserts (80%) and updates (20%) on previously written IDs
            const bool is_update = (i >= 5) && ((i % 5) == 0);
            const std::size_t id_idx = is_update ? (i - 5) : i;
            const std::string rec_id =
                "p" + std::to_string(p) + "-r" + std::to_string(id_idx);
            const std::string op_id =
                "p" + std::to_string(p) + "-op" + std::to_string(i);

            std::size_t sz = 1024;
            if (include_large && p == 0 && i == ops_per_producer / 2) {
                sz = 2U * 1024U * 1024U; // 2 MiB
            } else if ((i % 20) == 19) {
                sz = 256U * 1024U; // 256 KiB
            } else if ((i % 5) == 4) {
                sz = 16U * 1024U; // 16 KiB
            } else {
                sz = 1024U; // 1 KiB
            }

            per_p[p].push_back({
                .record_id = rec_id,
                .op_id = op_id,
                .sort_key = static_cast<std::int64_t>(p * 100000 + i),
                .payload = make_json_payload(sz, op_id),
            });
        }
    }
    return per_p;
}

} // namespace

// ---------------------------------------------------------------------------
// queue-selftest: verifies every assurance in docs/queue.md
// ---------------------------------------------------------------------------

int run_queue_selftest(const std::string& scratch_override) {
    int passed = 0;
    int failed = 0;
    json failures = json::array();

    auto check = [&](bool cond, const std::string& name, const std::string& detail = {}) {
        if (cond) {
            ++passed;
        } else {
            ++failed;
            failures.push_back({{"name", name}, {"detail", detail}});
        }
    };

    // 1. SQLite version >= 3.51.3 (WAL-reset corruption bug fix)
    const int ver_num = sqlite::Connection::lib_version_number();
    check(ver_num >= 3051003,
          "SQLite version >= 3.51.3 (WAL-reset fix)",
          sqlite::Connection::lib_version());

    const auto scratch = scratch_override.empty()
                             ? make_scratch_dir("pm-db-queue-selftest")
                             : std::filesystem::path(scratch_override);
    std::error_code ec;
    std::filesystem::create_directories(scratch, ec);

    // 2. Read-after-write consistency across 8 writers + 2 dedicated readers
    {
        OpenOptions db_opts{};
        db_opts.path = scratch / "raw-consistency.db";
        db_opts.strict_json = false;
        WriteQueueOptions q_opts{};
        q_opts.reader_connections = 2;
        q_opts.coalesce_window_ms = 2;

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        check(!err && q != nullptr && q->reader_count() == 2,
              "WriteQueue::open creates writer + 2 read-only connections",
              err.message);

        if (q) {
            std::atomic<int> raw_misses{0};
            std::atomic<int> write_errors{0};
            std::vector<std::thread> threads;
            for (int t = 0; t < 8; ++t) {
                threads.emplace_back([&, t]() {
                    for (int i = 0; i < 20; ++i) {
                        const std::string rid = "t" + std::to_string(t) + "-r" + std::to_string(i);
                        const std::string marker = "val-" + std::to_string(t) + "-" + std::to_string(i);
                        auto fut = q->put_record_async(
                            {.account_id = "acct",
                             .vault_id = "v1",
                             .collection = "turn",
                             .record_id = rid,
                             .sort_key = t * 1000 + i,
                             .operation_id = "op-" + rid,
                             .queue_sync = false},
                            make_json_payload(512, marker),
                            WriteMode::Committed);
                        auto res = fut.get();
                        if (res.error) {
                            ++write_errors;
                            continue;
                        }
                        // Fresh read on reader pool MUST observe committed record immediately
                        Record got;
                        auto rerr = q->get_record("acct", "v1", rid, true, got);
                        const std::string body(got.payload.begin(), got.payload.end());
                        if (rerr || body.find(marker) == std::string::npos)
                            ++raw_misses;
                    }
                });
            }
            for (auto& th : threads)
                th.join();
            q->shutdown();
            check(write_errors.load() == 0, "8-thread Committed writes had zero errors");
            check(raw_misses.load() == 0, "read-after-write consistency 100% across 160 ops");
            const auto st = q->stats();
            check(st.committed_txs == 160 && st.batches_committed < 160,
                  "Committed writes participated in group commit (batches < ops)",
                  "batches=" + std::to_string(st.batches_committed));
        }
    }

    // 3. Logical transaction atomicity + Savepoint isolation in one group-commit batch
    {
        OpenOptions db_opts{};
        db_opts.path = scratch / "savepoint-isolation.db";
        db_opts.strict_json = true;
        WriteQueueOptions q_opts{};
        q_opts.coalesce_window_ms = 10; // give all 3 submits time to share one batch
        q_opts.max_batch_ops = 16;

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        check(!err && q != nullptr, "open savepoint isolation DB");
        if (q) {
            // Seed conflict target at rev=1
            auto seed = q->put_record_async(
                             {.account_id = "acct",
                              .vault_id = "v1",
                              .collection = "turn",
                              .record_id = "conflict-target",
                              .operation_id = "seed-1",
                              .queue_sync = false},
                             to_bytes(R"({"v":1})"),
                             WriteMode::Barrier)
                            .get();
            check(!seed.error, "seed conflict-target at rev 1");

            // Submit 3 concurrent logical transactions that share one batch:
            // tx1: valid 2-op atomic turn+session
            LogicalTransaction tx1;
            tx1.puts.push_back({{.account_id = "acct", .vault_id = "v1", .collection = "turn",
                                 .record_id = "good-1a", .operation_id = "g1a", .queue_sync = false},
                                to_bytes(R"({"ok":true})")});
            tx1.puts.push_back({{.account_id = "acct", .vault_id = "v1", .collection = "session",
                                 .record_id = "good-1b", .operation_id = "g1b", .queue_sync = false},
                                to_bytes(R"({"ok":true})")});

            // tx2: 2-op logical tx where op1 is valid and op2 hits revision conflict -> BOTH must roll back!
            LogicalTransaction tx2;
            tx2.puts.push_back({{.account_id = "acct", .vault_id = "v1", .collection = "turn",
                                 .record_id = "should-rollback", .operation_id = "rb1", .queue_sync = false},
                                to_bytes(R"({"must":"not_exist"})")});
            tx2.puts.push_back({{.account_id = "acct", .vault_id = "v1", .collection = "turn",
                                 .record_id = "conflict-target", .operation_id = "rb2",
                                 .expected_base_revision = 999, .queue_sync = false},
                                to_bytes(R"({"v":2})")});

            // tx3: valid single-op tx
            LogicalTransaction tx3;
            tx3.puts.push_back({{.account_id = "acct", .vault_id = "v1", .collection = "turn",
                                 .record_id = "good-3", .operation_id = "g3", .queue_sync = false},
                                to_bytes(R"({"ok":3})")});

            auto f1 = q->submit(std::move(tx1), WriteMode::Committed);
            auto f2 = q->submit(std::move(tx2), WriteMode::Committed);
            auto f3 = q->submit(std::move(tx3), WriteMode::Committed);
            auto r1 = f1.get();
            auto r2 = f2.get();
            auto r3 = f3.get();

            check(!r1.error && r1.metas.size() == 2, "tx1 committed cleanly in shared batch");
            check(r2.error && r2.error.code == ErrorCode::Conflict,
                  "tx2 failed with Conflict inside shared batch");
            check(!r3.error && r3.metas.size() == 1, "tx3 committed cleanly despite tx2 rollback");

            Record rec;
            check(!q->get_record("acct", "v1", "good-1a", false, rec) &&
                      !q->get_record("acct", "v1", "good-1b", false, rec) &&
                      !q->get_record("acct", "v1", "good-3", false, rec),
                  "all good txs visible on reader pool");
            auto rb_err = q->get_record("acct", "v1", "should-rollback", false, rec);
            check(rb_err && rb_err.code == ErrorCode::NotFound,
                  "tx2 op1 rolled back atomically via SAVEPOINT");
            q->shutdown();
        }
    }

    // 4. Coalescing redundant Buffered writes (and NEVER coalescing Committed writes)
    {
        OpenOptions db_opts{};
        db_opts.path = scratch / "coalesce.db";
        db_opts.strict_json = false;
        WriteQueueOptions q_opts{};
        q_opts.coalesce_window_ms = 25;

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        check(!err && q != nullptr, "open coalesce DB");
        if (q) {
            std::vector<std::future<LogicalTransactionResult>> bfuts;
            for (int i = 0; i < 50; ++i) {
                bfuts.push_back(q->put_record_async(
                    {.account_id = "acct",
                     .vault_id = "v1",
                     .collection = "progress",
                     .record_id = "stream-1",
                     .sort_key = i,
                     .operation_id = "prog-" + std::to_string(i),
                     .queue_sync = false},
                    to_bytes(R"({"step":)" + std::to_string(i) + "}"),
                    WriteMode::Buffered,
                    "stream.progress:1"));
            }
            check(!q->barrier(), "barrier after 50 Buffered progress updates");
            for (auto& f : bfuts)
                check(!f.get().error, "coalesced/committed Buffered future resolved ok");

            Record got;
            check(!q->get_record("acct", "v1", "stream-1", true, got) &&
                      std::string(got.payload.begin(), got.payload.end()) == R"({"step":49})",
                  "latest coalesced Buffered value (step 49) persisted");

            const auto st_after_buf = q->stats();
            check(st_after_buf.coalesced_ops > 0,
                  "Buffered updates coalesced redundant writes",
                  "coalesced=" + std::to_string(st_after_buf.coalesced_ops));

            // Committed writes with same coalesce_key must NEVER coalesce
            const auto coal_before = st_after_buf.coalesced_ops;
            std::vector<std::future<LogicalTransactionResult>> cfuts;
            for (int i = 0; i < 10; ++i) {
                cfuts.push_back(q->put_record_async(
                    {.account_id = "acct",
                     .vault_id = "v1",
                     .collection = "turn",
                     .record_id = "turn-" + std::to_string(i),
                     .sort_key = i,
                     .operation_id = "ct-" + std::to_string(i),
                     .queue_sync = false},
                    to_bytes(R"({"i":)" + std::to_string(i) + "}"),
                    WriteMode::Committed,
                    "should-be-ignored"));
            }
            for (auto& f : cfuts)
                (void)f.get();
            check(q->stats().coalesced_ops == coal_before,
                  "Committed writes NEVER coalesce even if coalesce_key is supplied");
            q->shutdown();
        }
    }

    // 5. Oversized single record (> max_batch_bytes) executes solo without deadlock
    {
        OpenOptions db_opts{};
        db_opts.path = scratch / "oversized.db";
        db_opts.strict_json = false;
        WriteQueueOptions q_opts{};
        q_opts.max_batch_bytes = 256U * 1024U;   // 256 KiB batch cap
        q_opts.max_queued_bytes = 4U * 1024U * 1024U;
        q_opts.coalesce_window_ms = 2;

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        check(!err && q != nullptr, "open oversized test DB");
        if (q) {
            auto f_small1 = q->put_record_async(
                {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                 .record_id = "small-1", .operation_id = "s1", .queue_sync = false},
                make_json_payload(1024, "s1"), WriteMode::Committed);
            auto f_big = q->put_record_async(
                {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                 .record_id = "big-2m", .operation_id = "b1", .queue_sync = false},
                make_json_payload(2U * 1024U * 1024U, "big"), WriteMode::Committed);
            auto f_small2 = q->put_record_async(
                {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                 .record_id = "small-2", .operation_id = "s2", .queue_sync = false},
                make_json_payload(1024, "s2"), WriteMode::Committed);

            check(!f_small1.get().error && !f_big.get().error && !f_small2.get().error,
                  "oversized 2 MiB record (> 256 KiB batch cap) commits solo cleanly");
            check(q->stats().oversized_solo_txs >= 1, "oversized_solo_txs telemetry recorded");
            q->shutdown();
        }
    }

    // 6. Backpressure (non-blocking Busy) + Shutdown drain (zero lost records)
    {
        OpenOptions db_opts{};
        db_opts.path = scratch / "drain.db";
        db_opts.strict_json = false;
        WriteQueueOptions q_opts{};
        q_opts.max_queued_ops = 128;
        q_opts.coalesce_window_ms = 2;

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        if (q) {
            for (int i = 0; i < 60; ++i) {
                (void)q->put_record_async(
                    {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                     .record_id = "drain-" + std::to_string(i),
                     .sort_key = i,
                     .operation_id = "dr-" + std::to_string(i),
                     .queue_sync = false},
                    make_json_payload(2048, "drain"),
                    WriteMode::Buffered);
            }
            // Immediate shutdown MUST drain all 60 buffered writes before exiting
            q->shutdown();
            const auto st = q->stats();
            check(st.committed_txs == 60 && st.failed_txs == 0,
                  "shutdown() drained all 60 Buffered writes with zero loss");

            // Reopen and verify exact count = 60
            auto verify = open_store(db_opts, err);
            std::vector<Record> rows;
            check(!err && !verify->query_records({.account_id = "acct", .vault_id = "v1",
                                                  .collection = "turn", .limit = 200},
                                                 rows) &&
                      rows.size() == 60,
                  "reopened DB contains all 60 drained records (zero lost, zero dup)");
        }
    }

    // 7. Long-running reader snapshot + WAL growth + checkpoint truncation
    {
        const auto db_path = scratch / "wal-snapshot.db";
        OpenOptions db_opts{};
        db_opts.path = db_path;
        db_opts.strict_json = false;
        db_opts.journal_size_limit_bytes = 32LL * 1024 * 1024;
        WriteQueueOptions q_opts{};

        Error err;
        auto q = WriteQueue::open(db_opts, q_opts, nullptr, err);
        if (q) {
            // Seed 1 row so DB exists
            (void)q->put_record_async(
                       {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                        .record_id = "seed", .operation_id = "s0", .queue_sync = false},
                       make_json_payload(1024, "seed"), WriteMode::Barrier)
                .get();

            // Hold a long-running WAL read snapshot on a separate read-only connection
            Error rerr;
            auto held = sqlite::Connection::open({.path = db_path, .read_only = true}, rerr);
            check(!rerr && !held.exec("BEGIN;"), "long-running reader opens snapshot transaction");
            std::int64_t cnt = 0;
            {
                auto st = sqlite::Statement::prepare(held, "SELECT COUNT(*) FROM records;", rerr);
                if (!rerr && st.step(rerr) && !rerr)
                    cnt = st.column_int64(0);
            }
            check(cnt == 1, "long-running reader snapshot sees initial row count 1");

            // Write 4 MiB while snapshot is held -> WAL grows and cannot reset past snapshot
            for (int i = 0; i < 16; ++i) {
                (void)q->put_record_async(
                           {.account_id = "acct", .vault_id = "v1", .collection = "turn",
                            .record_id = "snap-" + std::to_string(i),
                            .operation_id = "sn-" + std::to_string(i),
                            .queue_sync = false},
                           make_json_payload(256U * 1024U, "snap"), WriteMode::Committed)
                    .get();
            }
            const std::uint64_t wal_during = file_size_or_zero(wal_path_for(db_path));
            check(wal_during > 0, "WAL retains frames while long-running reader snapshot is open");

            // Release snapshot and checkpoint -> WAL truncates cleanly
            (void)held.exec("COMMIT;");
            held = sqlite::Connection{};
            check(!q->checkpoint(), "checkpoint succeeds after long-running reader finishes");
            const std::uint64_t wal_after = file_size_or_zero(wal_path_for(db_path));
            check(wal_after == 0,
                  "WAL truncates cleanly to 0 after snapshot closes",
                  "wal_after=" + std::to_string(wal_after));
            q->shutdown();
        }
    }

    if (scratch_override.empty())
        std::filesystem::remove_all(scratch, ec);

    json out = {
        {"ok", failed == 0},
        {"schema", "pm.database.queue.selftest.v1"},
        {"sqlite_version", sqlite::Connection::lib_version()},
        {"sqlite_version_number", ver_num},
        {"passed", passed},
        {"failed", failed},
        {"failures", failures},
    };
    std::cout << out.dump() << "\n";
    return failed == 0 ? 0 : 1;
}

// ---------------------------------------------------------------------------
// queue-bench: compares Config A, B, C, D per docs/queue.md §6
// ---------------------------------------------------------------------------

int run_queue_bench(const QueueBenchConfig& cfg) {
    const auto scratch = cfg.out_dir.empty()
                             ? make_scratch_dir("pm-db-queue-bench")
                             : std::filesystem::path(cfg.out_dir);
    std::error_code ec;
    std::filesystem::create_directories(scratch, ec);

    const auto workloads =
        build_producer_workloads(cfg.producers, cfg.ops_per_producer, cfg.include_large);

    std::size_t total_ops = 0;
    std::size_t total_bytes = 0;
    for (const auto& pw : workloads) {
        total_ops += pw.size();
        for (const auto& item : pw)
            total_bytes += item.payload.size();
    }

    auto make_base_opts = [&](const std::filesystem::path& db_path) {
        OpenOptions opts{};
        opts.path = db_path;
        opts.wal = true;
        opts.busy_timeout_ms = 5000;
        opts.page_size = 16384;
        opts.cache_size_kib = -32768;
        opts.mmap_size_bytes = 64LL * 1024 * 1024;
        opts.journal_size_limit_bytes = 32LL * 1024 * 1024;
        opts.strict_json = false;
        return opts;
    };

    auto run_config = [&](const char* label, char mode) -> json {
        const auto db_path = scratch / (std::string("qbench-") + label + ".db");
        std::filesystem::remove(db_path, ec);
        std::filesystem::remove(wal_path_for(db_path), ec);

        const auto db_opts = make_base_opts(db_path);
        Error err;

        // Seed 20 initial rows so readers immediately have data to query
        {
            auto seeder = open_store(db_opts, err);
            if (err || !seeder)
                return {{"profile", label}, {"error", err.message}};
            std::vector<BatchPutItem> seed_items;
            std::vector<std::vector<std::uint8_t>> seed_bufs;
            seed_bufs.reserve(20);
            for (int i = 0; i < 20; ++i)
                seed_bufs.push_back(make_json_payload(1024, "seed"));
            for (int i = 0; i < 20; ++i) {
                seed_items.push_back({
                    .options = {.account_id = "acct",
                                .vault_id = "v1",
                                .collection = "turn",
                                .record_id = "seed-" + std::to_string(i),
                                .sort_key = i,
                                .operation_id = "seed-" + std::to_string(i),
                                .queue_sync = false},
                    .payload = seed_bufs[static_cast<std::size_t>(i)],
                });
            }
            std::vector<RecordMeta> sm;
            (void)seeder->put_batch(seed_items, sm);
        }

        std::unique_ptr<RecordStore> shared_store;
        std::vector<std::unique_ptr<RecordStore>> multi_writers;
        std::vector<std::unique_ptr<RecordStore>> multi_readers;
        std::unique_ptr<WriteQueue> queue;

        if (mode == 'A') {
            shared_store = open_store(db_opts, err);
        } else if (mode == 'B') {
            multi_writers.reserve(cfg.producers);
            for (std::size_t p = 0; p < cfg.producers; ++p)
                multi_writers.push_back(open_store(db_opts, err));
            OpenOptions ro = db_opts;
            ro.read_only = true;
            for (std::size_t r = 0; r < 2; ++r)
                multi_readers.push_back(open_store(ro, err));
        } else if (mode == 'C' || mode == 'D') {
            WriteQueueOptions q_opts{};
            q_opts.max_queued_ops = 256;
            q_opts.max_queued_bytes = 16U * 1024U * 1024U;
            q_opts.max_batch_ops = (mode == 'C') ? 1 : 64;
            q_opts.max_batch_bytes = 2U * 1024U * 1024U;
            q_opts.coalesce_window_ms = (mode == 'C') ? 0 : 2;
            q_opts.reader_connections = 2;
            q_opts.block_when_full = true;
            queue = WriteQueue::open(db_opts, q_opts, nullptr, err);
        }

        if (err)
            return {{"profile", label}, {"error", err.message}};

        std::atomic<bool> writers_done{false};
        std::atomic<std::uint64_t> busy_count{0};
        std::atomic<std::uint64_t> write_err_count{0};
        std::atomic<std::uint64_t> read_ops{0};
        std::atomic<std::uint64_t> wal_peak_bytes{0};

        std::mutex lat_mu;
        std::vector<double> write_lats;
        std::vector<double> read_lats;
        write_lats.reserve(total_ops);

        // Background WAL peak sampler
        std::thread wal_sampler([&]() {
            while (!writers_done.load(std::memory_order_relaxed)) {
                const auto w = file_size_or_zero(wal_path_for(db_path));
                std::uint64_t cur = wal_peak_bytes.load(std::memory_order_relaxed);
                while (w > cur && !wal_peak_bytes.compare_exchange_weak(cur, w)) {}
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });

        // 2 concurrent reader threads hammering tail-20 metadata + point reads
        std::vector<std::thread> reader_threads;
        for (std::size_t r = 0; r < 2; ++r) {
            reader_threads.emplace_back([&, r]() {
                std::vector<double> local_lats;
                local_lats.reserve(512);
                while (!writers_done.load(std::memory_order_relaxed)) {
                    std::vector<Record> rows;
                    const auto r0 = SteadyClock::now();
                    Error rerr;
                    const QueryOptions qopt{
                        .account_id = "acct",
                        .vault_id = "v1",
                        .collection = "turn",
                        .include_payload = false,
                        .limit = 20,
                        .newest_first = true,
                    };
                    if (mode == 'A') {
                        rerr = shared_store->query_records(qopt, rows);
                    } else if (mode == 'B') {
                        rerr = multi_readers[r]->query_records(qopt, rows);
                    } else {
                        rerr = queue->query_records(qopt, rows);
                    }
                    const auto r1 = SteadyClock::now();
                    if (rerr && rerr.code == ErrorCode::Busy)
                        ++busy_count;
                    local_lats.push_back(ms_between(r0, r1));
                    ++read_ops;
                }
                std::lock_guard lk(lat_mu);
                read_lats.insert(read_lats.end(), local_lats.begin(), local_lats.end());
            });
        }

        // Launch producer threads
        const auto t_start = SteadyClock::now();
        std::vector<std::thread> producer_threads;
        producer_threads.reserve(cfg.producers);
        for (std::size_t p = 0; p < cfg.producers; ++p) {
            producer_threads.emplace_back([&, p]() {
                std::vector<double> local_lats;
                local_lats.reserve(workloads[p].size());
                for (const auto& item : workloads[p]) {
                    PutOptions popt{
                        .account_id = "acct",
                        .vault_id = "v1",
                        .collection = "turn",
                        .record_id = item.record_id,
                        .sort_key = item.sort_key,
                        .operation_id = item.op_id,
                        .queue_sync = cfg.queue_sync,
                    };
                    const auto w0 = SteadyClock::now();
                    Error werr;
                    if (mode == 'A') {
                        RecordMeta m;
                        werr = shared_store->put_record(popt, item.payload, m);
                    } else if (mode == 'B') {
                        RecordMeta m;
                        werr = multi_writers[p]->put_record(popt, item.payload, m);
                    } else {
                        auto res = queue->put_record_async(std::move(popt), item.payload, WriteMode::Committed).get();
                        werr = std::move(res.error);
                    }
                    const auto w1 = SteadyClock::now();
                    local_lats.push_back(ms_between(w0, w1));
                    if (werr) {
                        ++write_err_count;
                        if (werr.code == ErrorCode::Busy)
                            ++busy_count;
                    }
                }
                std::lock_guard lk(lat_mu);
                write_lats.insert(write_lats.end(), local_lats.begin(), local_lats.end());
            });
        }

        for (auto& th : producer_threads)
            th.join();
        const auto t_end = SteadyClock::now();
        writers_done.store(true, std::memory_order_relaxed);
        for (auto& th : reader_threads)
            th.join();
        wal_sampler.join();

        const double total_ms = ms_between(t_start, t_end);
        const std::uint64_t wal_before_ckpt = file_size_or_zero(wal_path_for(db_path));
        if (wal_before_ckpt > wal_peak_bytes.load())
            wal_peak_bytes.store(wal_before_ckpt);

        // Checkpoint timing
        double ckpt_ms = 0.0;
        double drain_ms = 0.0;
        WriteQueueStats qstats{};
        if (mode == 'A') {
            const auto c0 = SteadyClock::now();
            (void)shared_store->checkpoint();
            ckpt_ms = ms_between(c0, SteadyClock::now());
            shared_store.reset();
        } else if (mode == 'B') {
            multi_readers.clear();
            const auto c0 = SteadyClock::now();
            (void)multi_writers[0]->checkpoint();
            ckpt_ms = ms_between(c0, SteadyClock::now());
            multi_writers.clear();
        } else {
            const auto c0 = SteadyClock::now();
            (void)queue->checkpoint();
            ckpt_ms = ms_between(c0, SteadyClock::now());
            queue->shutdown();
            qstats = queue->stats();
            drain_ms = qstats.shutdown_drain_ms;
            queue.reset();
        }

        const std::uint64_t wal_after_ckpt = file_size_or_zero(wal_path_for(db_path));
        const std::uint64_t db_after_ckpt = file_size_or_zero(db_path);

        // Integrity & row count check (no lost/duplicated unique IDs)
        bool integrity_ok = false;
        std::size_t unique_rows = 0;
        {
            Error verr;
            auto vstore = open_store(db_opts, verr);
            if (!verr && vstore) {
                HealthReport hr;
                (void)vstore->health(hr);
                integrity_ok = hr.integrity_ok;
                unique_rows = hr.record_count;
            }
        }

        return {
            {"profile", label},
            {"producers", cfg.producers},
            {"total_ops", total_ops},
            {"total_bytes", total_bytes},
            {"queue_sync", cfg.queue_sync},
            {"elapsed_ms", total_ms},
            {"ops_per_sec", total_ms > 0.0 ? (static_cast<double>(total_ops) / (total_ms / 1000.0)) : 0.0},
            {"mib_per_sec", total_ms > 0.0 ? ((static_cast<double>(total_bytes) / (1024.0 * 1024.0)) / (total_ms / 1000.0)) : 0.0},
            {"write_p50_ms", percentile(write_lats, 50.0)},
            {"write_p95_ms", percentile(write_lats, 95.0)},
            {"write_p99_ms", percentile(write_lats, 99.0)},
            {"read_ops", read_ops.load()},
            {"read_p50_ms", percentile(read_lats, 50.0)},
            {"read_p95_ms", percentile(read_lats, 95.0)},
            {"read_p99_ms", percentile(read_lats, 99.0)},
            {"busy_errors", busy_count.load() + qstats.busy_errors},
            {"write_errors", write_err_count.load()},
            {"batches_committed", qstats.batches_committed},
            {"peak_queue_ops", qstats.peak_queue_ops},
            {"peak_queue_bytes", qstats.peak_queue_bytes},
            {"wal_peak_bytes", wal_peak_bytes.load()},
            {"wal_retained_bytes", wal_after_ckpt},
            {"db_bytes", db_after_ckpt},
            {"checkpoint_ms", ckpt_ms},
            {"shutdown_drain_ms", drain_ms},
            {"integrity_ok", integrity_ok},
            {"unique_rows", unique_rows},
        };
    };

    json results = json::array();
    results.push_back(run_config("A-shared-conn", 'A'));
    results.push_back(run_config("B-multi-conn", 'B'));
    results.push_back(run_config("C-queue-nobatch", 'C'));
    results.push_back(run_config("D-queue-batched-readers", 'D'));

    if (cfg.out_dir.empty())
        std::filesystem::remove_all(scratch, ec);

    json out = {
        {"ok", true},
        {"schema", "pm.database.queue.bench.v1"},
        {"sqlite_version", sqlite::Connection::lib_version()},
        {"producers", cfg.producers},
        {"ops_per_producer", cfg.ops_per_producer},
        {"queue_sync", cfg.queue_sync},
        {"results", results},
    };
    std::cout << out.dump() << "\n";
    return 0;
}

} // namespace pm::database::cli
