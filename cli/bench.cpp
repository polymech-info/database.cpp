#include "commands.hpp"

#include "pm/database/codec.hpp"
#include "pm/database/store.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace pm::database::cli {
namespace {

using json = nlohmann::json;
using SteadyClock = std::chrono::steady_clock;

double elapsed_ms(SteadyClock::time_point start, SteadyClock::time_point end) {
    return std::chrono::duration<double, std::milli>(end - start).count();
}

struct SyntheticRecord {
    std::string record_id;
    std::string parent_id;
    std::int64_t sort_key = 0;
    bool is_large = false;
    std::string summary_json;
    std::vector<std::uint8_t> payload;
};

std::vector<std::uint8_t> make_synthetic_turn_json(std::size_t session_idx,
                                                   std::size_t turn_idx,
                                                   std::size_t target_kib,
                                                   bool is_tool_result) {
    const std::size_t target_bytes = target_kib * 1024U;
    std::string body;
    body.reserve(target_bytes + 512U);
    body += "{\"schema\":\"turn.v1\",\"session\":\"sess-";
    body += std::to_string(session_idx);
    body += "\",\"turn\":";
    body += std::to_string(turn_idx);
    body += ",\"kind\":\"";
    body += is_tool_result ? "tool_result" : "assistant";
    body += "\",\"tool_call_id\":\"";
    body += is_tool_result ? ("call-" + std::to_string(session_idx) + "-" + std::to_string(turn_idx)) : "";
    body += "\",\"provider\":{\"model\":\"synthetic-test\",\"usage\":{\"in\":512,\"out\":256}},\"chunks\":[";

    const std::string chunk =
        "\"0123456789abcdef_synthetic_large_json_payload_block_for_sqlite_vs_jsonb_stress_test_0123456789abcdef\"";
    bool first = true;
    while (body.size() + chunk.size() + 32U < target_bytes) {
        if (!first)
            body.push_back(',');
        first = false;
        body += chunk;
    }
    body += "],\"tail_tag\":\"";
    body += (is_tool_result ? "BULKY_TOOL" : "NORMAL_TURN");
    body += "\"}";
    return std::vector<std::uint8_t>(body.begin(), body.end());
}

std::vector<SyntheticRecord> build_dataset(const BenchConfig& cfg,
                                           std::size_t& total_bytes_out,
                                           std::size_t& large_count_out,
                                           std::string& first_large_id_out) {
    total_bytes_out = 0;
    large_count_out = 0;
    first_large_id_out.clear();

    std::vector<SyntheticRecord> data;
    data.reserve(cfg.sessions * cfg.turns_per_session);
    for (std::size_t s = 0; s < cfg.sessions; ++s) {
        const std::string parent = "sess-" + std::to_string(s);
        for (std::size_t t = 0; t < cfg.turns_per_session; ++t) {
            const bool is_large = (cfg.large_payload_every > 0) && (((t + 1) % cfg.large_payload_every) == 0);
            const std::size_t kib = is_large ? cfg.large_payload_kib : cfg.turn_payload_kib;
            auto payload = make_synthetic_turn_json(s, t, kib, is_large);
            const std::string rec_id = parent + "-t" + std::to_string(t);
            const std::string summary = std::string("{\"kind\":\"") +
                                        (is_large ? "tool_result" : "assistant") +
                                        "\",\"bytes\":" + std::to_string(payload.size()) + "}";
            total_bytes_out += payload.size();
            if (is_large) {
                large_count_out++;
                if (first_large_id_out.empty())
                    first_large_id_out = rec_id;
            }
            data.push_back(SyntheticRecord{
                .record_id = rec_id,
                .parent_id = parent,
                .sort_key = static_cast<std::int64_t>(s * 100000 + t),
                .is_large = is_large,
                .summary_json = summary,
                .payload = std::move(payload),
            });
        }
    }
    return data;
}

/// Baseline: flat JSON files on disk (one file per turn under session directories,
/// like a plain file-based session store without SQLite).
json run_flat_files_baseline(const std::vector<SyntheticRecord>& dataset,
                             std::size_t total_payload_bytes,
                             std::size_t large_count,
                             const std::string& first_large_id,
                             const std::filesystem::path& root_dir) {
    std::error_code ec;
    std::filesystem::remove_all(root_dir, ec);
    std::filesystem::create_directories(root_dir, ec);

    const auto t_write_start = SteadyClock::now();
    for (const auto& rec : dataset) {
        const auto dir = root_dir / rec.parent_id;
        std::filesystem::create_directories(dir, ec);
        const auto path = dir / (rec.record_id + ".json");
        std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
        ofs.write(reinterpret_cast<const char*>(rec.payload.data()),
                  static_cast<std::streamsize>(rec.payload.size()));
    }
    const auto t_write_end = SteadyClock::now();

    // Measure disk footprint
    std::uint64_t disk_bytes = 0;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root_dir, ec)) {
        if (entry.is_regular_file(ec))
            disk_bytes += entry.file_size(ec);
    }

    // Metadata-only tail-20 for sess-0 (directory scan + stat, no file parse)
    const auto t_meta_start = SteadyClock::now();
    std::vector<std::filesystem::path> sess0_files;
    for (const auto& entry : std::filesystem::directory_iterator(root_dir / "sess-0", ec)) {
        if (entry.is_regular_file(ec))
            sess0_files.push_back(entry.path());
    }
    std::sort(sess0_files.begin(), sess0_files.end(), std::greater<>());
    if (sess0_files.size() > 20)
        sess0_files.resize(20);
    const auto t_meta_end = SteadyClock::now();

    // Full hydration of tail-20
    const auto t_full_start = SteadyClock::now();
    std::size_t hydrated_bytes = 0;
    for (const auto& p : sess0_files) {
        std::ifstream ifs(p, std::ios::binary);
        std::vector<char> buf((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
        hydrated_bytes += buf.size();
    }
    const auto t_full_end = SteadyClock::now();

    // Filter across all files for `tail_tag == "BULKY_TOOL"` (must open & parse every JSON file!)
    const auto t_scan_start = SteadyClock::now();
    std::size_t payload_hits = 0;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root_dir, ec)) {
        if (!entry.is_regular_file(ec))
            continue;
        std::ifstream ifs(entry.path(), std::ios::binary);
        auto doc = json::parse(ifs, nullptr, false);
        if (!doc.is_discarded() && doc.contains("tail_tag") && doc["tail_tag"] == "BULKY_TOOL")
            payload_hits++;
    }
    const auto t_scan_end = SteadyClock::now();

    // 4 KiB seek+read slice from middle of first bulky file
    double slice_ms = -1.0;
    if (!first_large_id.empty()) {
        const auto pos = first_large_id.find("-t");
        const std::string parent = first_large_id.substr(0, pos);
        const auto path = root_dir / parent / (first_large_id + ".json");
        std::array<char, 4096> buf{};
        const auto s0 = SteadyClock::now();
        std::ifstream ifs(path, std::ios::binary);
        ifs.seekg(512 * 1024, std::ios::beg);
        ifs.read(buf.data(), static_cast<std::streamsize>(buf.size()));
        const auto s1 = SteadyClock::now();
        slice_ms = elapsed_ms(s0, s1);
    }

    const double write_ms = elapsed_ms(t_write_start, t_write_end);
    const double mib = static_cast<double>(total_payload_bytes) / (1024.0 * 1024.0);
    return json{
        {"profile", "flat-files"},
        {"json_mode", "text"},
        {"payload_layout", "files-on-disk"},
        {"batched", false},
        {"strict_json", false},
        {"queue_sync", false},
        {"total_records", dataset.size()},
        {"large_records", large_count},
        {"total_payload_bytes", total_payload_bytes},
        {"write_ms", write_ms},
        {"write_mib_per_s", write_ms > 0.0 ? (mib / (write_ms / 1000.0)) : 0.0},
        {"tail20_meta_rows", sess0_files.size()},
        {"tail20_meta_ms", elapsed_ms(t_meta_start, t_meta_end)},
        {"tail20_full_ms", elapsed_ms(t_full_start, t_full_end)},
        {"tail20_full_hydrated_bytes", hydrated_bytes},
        {"json_extract_summary_ms", -1.0},
        {"json_extract_summary_hits", 0},
        {"json_extract_payload_ms", elapsed_ms(t_scan_start, t_scan_end)},
        {"json_extract_payload_hits", payload_hits},
        {"blob_slice_4k_ms", slice_ms},
        {"db_bytes_after_ckpt", disk_bytes},
        {"wal_bytes_after_ckpt", 0},
    };
}

struct SqliteProfileSpec {
    std::string name;
    JsonStorageMode json_mode = JsonStorageMode::Text;
    PayloadLayout layout = PayloadLayout::SplitTable;
    std::uint32_t page_size = 16384;
    std::int64_t mmap_bytes = 64LL * 1024 * 1024;
    bool use_batch = true;
    bool strict_json = true;
    bool queue_sync = true;
    bool encrypt = false;
};

json run_sqlite_profile(const SqliteProfileSpec& spec,
                        const std::vector<SyntheticRecord>& dataset,
                        std::size_t total_payload_bytes,
                        std::size_t large_count,
                        const std::string& first_large_id,
                        const std::filesystem::path& db_path,
                        Error& err_out) {
    err_out = Error::ok();
    std::error_code ec;
    std::filesystem::remove(db_path, ec);
    auto wal_path = db_path;
    wal_path += "-wal";
    auto shm_path = db_path;
    shm_path += "-shm";
    std::filesystem::remove(wal_path, ec);
    std::filesystem::remove(shm_path, ec);

    OpenOptions opts{};
    opts.backend = BackendKind::Sqlite;
    opts.path = db_path;
    opts.json_mode = spec.json_mode;
    opts.payload_layout = spec.layout;
    opts.page_size = spec.page_size;
    opts.mmap_size_bytes = spec.mmap_bytes;
    opts.strict_json = spec.strict_json;
    opts.limits.max_payload_bytes = 64U * 1024U * 1024U;
    opts.limits.max_batch_size = std::max<std::size_t>(2048U, dataset.size() + 16U);

    auto codec = spec.encrypt ? make_test_keyed_codec("bench-key-v1") : make_passthrough_codec();
    auto store = open_store(opts, codec, err_out);
    if (err_out || !store)
        return {};

    const auto t_write_start = SteadyClock::now();
    if (spec.use_batch) {
        std::vector<BatchPutItem> items;
        items.reserve(dataset.size());
        for (const auto& rec : dataset) {
            items.push_back(BatchPutItem{
                .options = PutOptions{
                    .account_id = "bench-acct",
                    .vault_id = "bench-vault",
                    .collection = "turn",
                    .record_id = rec.record_id,
                    .parent_id = rec.parent_id,
                    .sort_key = rec.sort_key,
                    .operation_id = "op-" + rec.record_id,
                    .key_epoch = spec.encrypt ? 1U : 0U,
                    .summary_json = rec.summary_json,
                    .queue_sync = spec.queue_sync,
                    .payload_is_json = true,
                    .encrypt = spec.encrypt,
                },
                .payload = rec.payload,
            });
        }
        std::vector<RecordMeta> metas;
        err_out = store->put_batch(items, metas);
        if (err_out)
            return {};
    } else {
        for (const auto& rec : dataset) {
            RecordMeta meta{};
            err_out = store->put_record(
                PutOptions{
                    .account_id = "bench-acct",
                    .vault_id = "bench-vault",
                    .collection = "turn",
                    .record_id = rec.record_id,
                    .parent_id = rec.parent_id,
                    .sort_key = rec.sort_key,
                    .operation_id = "op-" + rec.record_id,
                    .key_epoch = spec.encrypt ? 1U : 0U,
                    .summary_json = rec.summary_json,
                    .queue_sync = spec.queue_sync,
                    .payload_is_json = true,
                    .encrypt = spec.encrypt,
                },
                rec.payload,
                meta);
            if (err_out)
                return {};
        }
    }
    const auto t_write_end = SteadyClock::now();

    HealthReport before_ckpt{};
    (void)store->health(before_ckpt);

    // 1. Metadata-only tail-20
    QueryOptions q_tail_meta{
        .account_id = "bench-acct",
        .vault_id = "bench-vault",
        .collection = "turn",
        .parent_id = "sess-0",
        .include_payload = false,
        .limit = 20,
        .newest_first = true,
    };
    std::vector<Record> rows;
    const auto t_meta_start = SteadyClock::now();
    err_out = store->query_records(q_tail_meta, rows);
    const auto t_meta_end = SteadyClock::now();
    if (err_out)
        return {};
    const std::size_t meta_rows = rows.size();

    // 2. Full-payload tail-20
    QueryOptions q_tail_full = q_tail_meta;
    q_tail_full.include_payload = true;
    const auto t_full_start = SteadyClock::now();
    err_out = store->query_records(q_tail_full, rows);
    const auto t_full_end = SteadyClock::now();
    if (err_out)
        return {};
    std::size_t hydrated_bytes = 0;
    for (const auto& r : rows)
        hydrated_bytes += r.payload.size();

    // 3. JSON extract on summary_json vs full payload
    double extract_summary_ms = -1.0;
    double extract_payload_ms = -1.0;
    std::size_t summary_hits = 0;
    std::size_t payload_hits = 0;
    {
        QueryOptions q_sum{
            .account_id = "bench-acct",
            .vault_id = "bench-vault",
            .collection = "turn",
            .include_payload = false,
            .limit = 1000,
            .json_path = "$.kind",
            .json_equals = "tool_result",
            .filter_on_payload = false,
        };
        const auto s0 = SteadyClock::now();
        err_out = store->query_records(q_sum, rows);
        const auto s1 = SteadyClock::now();
        if (err_out)
            return {};
        extract_summary_ms = elapsed_ms(s0, s1);
        summary_hits = rows.size();
    }
    if (!spec.encrypt) {
        QueryOptions q_pay{
            .account_id = "bench-acct",
            .vault_id = "bench-vault",
            .collection = "turn",
            .include_payload = false,
            .limit = 1000,
            .json_path = "$.tail_tag",
            .json_equals = "BULKY_TOOL",
            .filter_on_payload = true,
        };
        const auto p0 = SteadyClock::now();
        err_out = store->query_records(q_pay, rows);
        const auto p1 = SteadyClock::now();
        if (err_out)
            return {};
        extract_payload_ms = elapsed_ms(p0, p1);
        payload_hits = rows.size();
    }

    // 4. Incremental BLOB 4 KiB slice read vs full-row get on first bulky record
    double slice_ms = -1.0;
    double full_single_ms = -1.0;
    if (!first_large_id.empty()) {
        Record single{};
        const auto g0 = SteadyClock::now();
        (void)store->get_record("bench-acct", "bench-vault", first_large_id, true, single);
        const auto g1 = SteadyClock::now();
        full_single_ms = elapsed_ms(g0, g1);

        if (!spec.encrypt && spec.json_mode == JsonStorageMode::Text) {
            std::array<std::uint8_t, 4096> buf{};
            std::size_t nread = 0;
            const auto b0 = SteadyClock::now();
            auto se = store->read_payload_slice("bench-acct", "bench-vault", first_large_id, 512U * 1024U, buf, nread);
            const auto b1 = SteadyClock::now();
            if (!se && nread == buf.size())
                slice_ms = elapsed_ms(b0, b1);
        }
    }

    // 5. EXPLAIN QUERY PLAN
    std::vector<QueryPlanRow> plan;
    (void)store->explain_query(q_tail_meta, plan);
    json plan_json = json::array();
    for (const auto& r : plan)
        plan_json.push_back(r.detail);

    // 6. WAL checkpoint
    const auto t_ckpt_start = SteadyClock::now();
    (void)store->checkpoint();
    const auto t_ckpt_end = SteadyClock::now();

    HealthReport after_ckpt{};
    (void)store->health(after_ckpt);

    const double write_ms = elapsed_ms(t_write_start, t_write_end);
    const double mib = static_cast<double>(total_payload_bytes) / (1024.0 * 1024.0);
    return json{
        {"profile", spec.name},
        {"json_mode", json_storage_mode_name(spec.json_mode)},
        {"payload_layout", payload_layout_name(spec.layout)},
        {"page_size", after_ckpt.page_size},
        {"mmap_bytes", spec.mmap_bytes},
        {"batched", spec.use_batch},
        {"strict_json", spec.strict_json},
        {"encrypted", spec.encrypt},
        {"queue_sync", spec.queue_sync},
        {"total_records", dataset.size()},
        {"large_records", large_count},
        {"total_payload_bytes", total_payload_bytes},
        {"write_ms", write_ms},
        {"write_mib_per_s", write_ms > 0.0 ? (mib / (write_ms / 1000.0)) : 0.0},
        {"tail20_meta_rows", meta_rows},
        {"tail20_meta_ms", elapsed_ms(t_meta_start, t_meta_end)},
        {"tail20_full_ms", elapsed_ms(t_full_start, t_full_end)},
        {"tail20_full_hydrated_bytes", hydrated_bytes},
        {"json_extract_summary_ms", extract_summary_ms},
        {"json_extract_summary_hits", summary_hits},
        {"json_extract_payload_ms", extract_payload_ms},
        {"json_extract_payload_hits", payload_hits},
        {"single_large_full_get_ms", full_single_ms},
        {"blob_slice_4k_ms", slice_ms},
        {"checkpoint_ms", elapsed_ms(t_ckpt_start, t_ckpt_end)},
        {"db_bytes_before_ckpt", before_ckpt.db_bytes},
        {"wal_bytes_before_ckpt", before_ckpt.wal_bytes},
        {"db_bytes_after_ckpt", after_ckpt.db_bytes},
        {"wal_bytes_after_ckpt", after_ckpt.wal_bytes},
        {"outbox_count", after_ckpt.outbox_count},
        {"explain_tail20", plan_json},
    };
}

} // namespace

int run_bench(const BenchConfig& cfg) {
    if (cfg.mode != "compare" && cfg.mode != "text" && cfg.mode != "jsonb" && cfg.mode != "both") {
        std::cout << json{{"ok", false}, {"code", "usage"}, {"error", "bench --mode must be compare | text | jsonb | both"}}.dump()
                  << "\n";
        return 2;
    }

    std::filesystem::path base = cfg.db_path;
    bool cleanup = false;
    if (base.empty()) {
        base = std::filesystem::temp_directory_path() / "pm-database-bench";
        cleanup = true;
    }
    std::error_code ec;
    std::filesystem::create_directories(base, ec);

    std::size_t total_bytes = 0;
    std::size_t large_count = 0;
    std::string first_large_id;
    const auto dataset = build_dataset(cfg, total_bytes, large_count, first_large_id);

    // Measure pure CPU cost of nlohmann::json::accept over the entire dataset
    const auto v0 = SteadyClock::now();
    for (const auto& rec : dataset) {
        (void)validate_json_utf8(rec.payload, "payload");
    }
    const auto v1 = SteadyClock::now();
    const double json_accept_ms = elapsed_ms(v0, v1);

    std::vector<SqliteProfileSpec> specs;
    if (cfg.mode == "compare") {
        specs = {
            SqliteProfileSpec{
                .name = "sqlite-naive-per-row",
                .json_mode = JsonStorageMode::Text,
                .layout = PayloadLayout::Inline,
                .page_size = 4096,
                .mmap_bytes = 0,
                .use_batch = false,
                .strict_json = true,
                .queue_sync = cfg.queue_sync,
                .encrypt = cfg.encrypt,
            },
            SqliteProfileSpec{
                .name = "sqlite-tuned-text",
                .json_mode = JsonStorageMode::Text,
                .layout = PayloadLayout::SplitTable,
                .page_size = 16384,
                .mmap_bytes = 64LL * 1024 * 1024,
                .use_batch = true,
                .strict_json = false, // caller already validated / skips double-parse
                .queue_sync = cfg.queue_sync,
                .encrypt = cfg.encrypt,
            },
            SqliteProfileSpec{
                .name = "sqlite-tuned-text-nosync",
                .json_mode = JsonStorageMode::Text,
                .layout = PayloadLayout::SplitTable,
                .page_size = 16384,
                .mmap_bytes = 64LL * 1024 * 1024,
                .use_batch = true,
                .strict_json = false,
                .queue_sync = false,
                .encrypt = cfg.encrypt,
            },
            SqliteProfileSpec{
                .name = "sqlite-tuned-jsonb",
                .json_mode = JsonStorageMode::Jsonb,
                .layout = PayloadLayout::SplitTable,
                .page_size = 16384,
                .mmap_bytes = 64LL * 1024 * 1024,
                .use_batch = true,
                .strict_json = false,
                .queue_sync = cfg.queue_sync,
                .encrypt = cfg.encrypt,
            },
        };
    } else {
        if (cfg.mode == "text" || cfg.mode == "both") {
            specs.push_back(SqliteProfileSpec{
                .name = "sqlite-text",
                .json_mode = JsonStorageMode::Text,
                .layout = PayloadLayout::SplitTable,
                .page_size = 16384,
                .mmap_bytes = 64LL * 1024 * 1024,
                .use_batch = true,
                .strict_json = cfg.strict_json,
                .queue_sync = cfg.queue_sync,
                .encrypt = cfg.encrypt,
            });
        }
        if (cfg.mode == "jsonb" || cfg.mode == "both") {
            specs.push_back(SqliteProfileSpec{
                .name = "sqlite-jsonb",
                .json_mode = JsonStorageMode::Jsonb,
                .layout = PayloadLayout::SplitTable,
                .page_size = 16384,
                .mmap_bytes = 64LL * 1024 * 1024,
                .use_batch = true,
                .strict_json = cfg.strict_json,
                .queue_sync = cfg.queue_sync,
                .encrypt = cfg.encrypt,
            });
        }
    }

    json results = json::array();
    if (cfg.mode == "compare") {
        results.push_back(run_flat_files_baseline(dataset, total_bytes, large_count, first_large_id, base / "flat-files"));
    }

    Error err;
    for (const auto& spec : specs) {
        auto r = run_sqlite_profile(spec, dataset, total_bytes, large_count, first_large_id,
                                    base / (spec.name + ".db"), err);
        if (err) {
            std::cout << json{{"ok", false}, {"code", error_code_name(err.code)}, {"error", err.message}}.dump() << "\n";
            return 1;
        }
        results.push_back(std::move(r));
    }

    if (cleanup)
        std::filesystem::remove_all(base, ec);

    std::cout << json{
                     {"ok", true},
                     {"schema", "pm.database.bench.v2"},
                     {"strict_json_cpu_accept_ms", json_accept_ms},
                     {"results", results},
                 }
                     .dump()
              << "\n";
    return 0;
}

} // namespace pm::database::cli
