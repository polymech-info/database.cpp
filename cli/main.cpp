#include "commands.hpp"

#include "pm/database/codec.hpp"
#include "pm/database/sqlite_engine.hpp"
#include "pm/database/store.hpp"

#include <CLI/CLI.hpp>
#include <nlohmann/json.hpp>

#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

namespace {

using json = nlohmann::json;

json error_json(const pm::database::Error& err) {
    return json{
        {"ok", false},
        {"code", pm::database::error_code_name(err.code)},
        {"error", err.message},
    };
}

json meta_to_json(const pm::database::RecordMeta& m) {
    return json{
        {"account_id", m.account_id},
        {"vault_id", m.vault_id},
        {"collection", m.collection},
        {"record_id", m.record_id},
        {"parent_id", m.parent_id},
        {"sort_key", m.sort_key},
        {"local_revision", m.local_revision},
        {"server_revision", m.server_revision},
        {"base_revision", m.base_revision},
        {"key_epoch", m.key_epoch},
        {"action", pm::database::record_action_name(m.action)},
        {"encoding", pm::database::record_encoding_name(m.encoding)},
        {"payload_is_json", m.payload_is_json},
        {"payload_bytes", m.payload_bytes},
        {"created_ms", m.created_ms},
        {"updated_ms", m.updated_ms},
        {"summary_json", m.summary_json},
    };
}

json health_to_json(const pm::database::HealthReport& h) {
    return json{
        {"backend", h.backend},
        {"backend_version", h.backend_version},
        {"json_mode", h.json_mode},
        {"payload_layout", h.payload_layout},
        {"schema_version", h.schema_version},
        {"wal_enabled", h.wal_enabled},
        {"journal_mode", h.journal_mode},
        {"synchronous", h.synchronous},
        {"jsonb_supported", h.jsonb_supported},
        {"fts5_supported", h.fts5_supported},
        {"integrity_ok", h.integrity_ok},
        {"page_size", h.page_size},
        {"page_count", h.page_count},
        {"db_bytes", h.db_bytes},
        {"wal_bytes", h.wal_bytes},
        {"record_count", h.record_count},
        {"outbox_count", h.outbox_count},
    };
}

bool parse_backend(const std::string& name, pm::database::BackendKind& out) {
    if (name == "sqlite") {
        out = pm::database::BackendKind::Sqlite;
        return true;
    }
    if (name == "memory") {
        out = pm::database::BackendKind::Memory;
        return true;
    }
    return false;
}

bool parse_json_mode(const std::string& name, pm::database::JsonStorageMode& out) {
    if (name == "text") {
        out = pm::database::JsonStorageMode::Text;
        return true;
    }
    if (name == "jsonb") {
        out = pm::database::JsonStorageMode::Jsonb;
        return true;
    }
    return false;
}

std::shared_ptr<pm::database::PayloadCodec> codec_from_key(const std::string& key) {
    if (key.empty())
        return pm::database::make_passthrough_codec();
    return pm::database::make_test_keyed_codec(key);
}

bool read_file_bytes(const std::filesystem::path& path, std::vector<std::uint8_t>& out, std::string& err) {
    std::ifstream ifs(path, std::ios::binary);
    if (!ifs) {
        err = "unable to open file: " + path.string();
        return false;
    }
    out.assign(std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>());
    return true;
}

} // namespace

int main(int argc, char** argv) {
    CLI::App app{"PolyMech portable database and sync-replica CLI (pm-database)"};
    app.require_subcommand(1);

    std::string db_path;
    std::string backend_name = "sqlite";
    std::string json_mode_name = "text";
    std::string test_key;
    std::size_t max_payload_bytes = 16U * 1024U * 1024U;
    bool no_strict_json = false;

    app.add_option("--db", db_path, "Database file path (empty or :memory: for in-memory)");
    app.add_option("--backend", backend_name, "Storage backend: sqlite | memory");
    app.add_option("--json-mode", json_mode_name, "SQLite JSON storage mode: text | jsonb");
    app.add_option("--test-key", test_key, "Optional test-only codec key (non-cryptographic; exercises encrypted path)");
    app.add_option("--max-payload-bytes", max_payload_bytes, "Maximum payload size limit in bytes");
    app.add_flag("--no-strict-json", no_strict_json, "Disable fail-fast UTF-8 JSON validation on write");

    auto build_open_opts = [&](pm::database::OpenOptions& out, std::string& err_msg) -> bool {
        if (!parse_backend(backend_name, out.backend)) {
            err_msg = "unsupported --backend: " + backend_name;
            return false;
        }
        if (!parse_json_mode(json_mode_name, out.json_mode)) {
            err_msg = "unsupported --json-mode: " + json_mode_name;
            return false;
        }
        out.path = db_path;
        out.strict_json = !no_strict_json;
        out.limits.max_payload_bytes = max_payload_bytes;
        return true;
    };

    // capabilities
    auto* cmd_caps = app.add_subcommand("capabilities", "Report compiled backends, SQLite version, and features");

    // init
    auto* cmd_init = app.add_subcommand("init", "Initialize/migrate a database and report health");

    // health
    auto* cmd_health = app.add_subcommand("health", "Inspect database health, WAL size, and integrity");

    // put
    auto* cmd_put = app.add_subcommand("put", "Write a record atomically (with optional sync outbox & encryption)");
    std::string put_account;
    std::string put_vault;
    std::string put_collection = "turn";
    std::string put_id;
    std::string put_parent;
    std::int64_t put_sort_key = 0;
    std::string put_op_id;
    std::string put_data;
    std::string put_file;
    std::string put_summary;
    std::uint32_t put_epoch = 0;
    bool put_has_base_rev = false;
    std::uint64_t put_base_rev = 0;
    bool put_no_sync = false;
    bool put_raw_bytes = false;
    bool put_encrypt = false;
    cmd_put->add_option("--account", put_account)->required();
    cmd_put->add_option("--vault", put_vault)->required();
    cmd_put->add_option("--collection", put_collection);
    cmd_put->add_option("--id", put_id)->required();
    cmd_put->add_option("--parent", put_parent);
    cmd_put->add_option("--sort-key", put_sort_key);
    cmd_put->add_option("--op-id", put_op_id);
    cmd_put->add_option("--data", put_data);
    cmd_put->add_option("--file", put_file);
    cmd_put->add_option("--summary", put_summary);
    cmd_put->add_option("--epoch", put_epoch);
    auto* opt_put_base = cmd_put->add_option("--base-rev", put_base_rev);
    cmd_put->add_flag("--no-sync", put_no_sync);
    cmd_put->add_flag("--raw", put_raw_bytes, "Treat payload as opaque binary rather than JSON");
    cmd_put->add_flag("--encrypt", put_encrypt, "Seal payload via active codec (fails closed without key)");

    // get
    auto* cmd_get = app.add_subcommand("get", "Read one record by account/vault/id");
    std::string get_account;
    std::string get_vault;
    std::string get_id;
    bool get_include_payload = false;
    cmd_get->add_option("--account", get_account)->required();
    cmd_get->add_option("--vault", get_vault)->required();
    cmd_get->add_option("--id", get_id)->required();
    cmd_get->add_flag("--include-payload", get_include_payload);

    // delete
    auto* cmd_del = app.add_subcommand("delete", "Tombstone a record atomically");
    std::string del_account;
    std::string del_vault;
    std::string del_collection = "turn";
    std::string del_id;
    std::string del_op_id;
    std::uint64_t del_base_rev = 0;
    std::uint32_t del_epoch = 0;
    bool del_no_sync = false;
    bool del_encrypt = false;
    cmd_del->add_option("--account", del_account)->required();
    cmd_del->add_option("--vault", del_vault)->required();
    cmd_del->add_option("--collection", del_collection);
    cmd_del->add_option("--id", del_id)->required();
    cmd_del->add_option("--op-id", del_op_id);
    auto* opt_del_base = cmd_del->add_option("--base-rev", del_base_rev);
    cmd_del->add_option("--epoch", del_epoch);
    cmd_del->add_flag("--no-sync", del_no_sync);
    cmd_del->add_flag("--encrypt", del_encrypt);

    // query
    auto* cmd_query = app.add_subcommand("query", "Query records (metadata-first by default) or explain query plan");
    std::string q_account;
    std::string q_vault;
    std::string q_collection;
    std::string q_parent;
    std::size_t q_limit = 100;
    std::size_t q_offset = 0;
    bool q_newest = false;
    bool q_include_payload = false;
    bool q_include_tombstones = false;
    std::string q_json_path;
    std::string q_json_eq;
    bool q_filter_payload = false;
    bool q_explain = false;
    cmd_query->add_option("--account", q_account)->required();
    cmd_query->add_option("--vault", q_vault)->required();
    cmd_query->add_option("--collection", q_collection);
    cmd_query->add_option("--parent", q_parent);
    cmd_query->add_option("--limit", q_limit);
    cmd_query->add_option("--offset", q_offset);
    cmd_query->add_flag("--newest-first", q_newest);
    cmd_query->add_flag("--include-payload", q_include_payload);
    cmd_query->add_flag("--include-tombstones", q_include_tombstones);
    cmd_query->add_option("--json-path", q_json_path);
    cmd_query->add_option("--json-eq", q_json_eq);
    cmd_query->add_flag("--filter-payload", q_filter_payload);
    cmd_query->add_flag("--explain", q_explain);

    // outbox
    auto* cmd_outbox = app.add_subcommand("outbox", "Inspect pending sync outbox entries");
    std::string ob_account;
    std::string ob_vault;
    std::size_t ob_limit = 100;
    cmd_outbox->add_option("--account", ob_account)->required();
    cmd_outbox->add_option("--vault", ob_vault)->required();
    cmd_outbox->add_option("--limit", ob_limit);

    // ack
    auto* cmd_ack = app.add_subcommand("ack", "Acknowledge one outbox operation");
    std::string ack_account;
    std::string ack_vault;
    std::string ack_op_id;
    std::uint64_t ack_server_rev = 1;
    cmd_ack->add_option("--account", ack_account)->required();
    cmd_ack->add_option("--vault", ack_vault)->required();
    cmd_ack->add_option("--op-id", ack_op_id)->required();
    cmd_ack->add_option("--server-rev", ack_server_rev)->required();

    // selftest
    auto* cmd_selftest = app.add_subcommand("selftest", "Run deterministic sqlite + memory backend self-tests");
    std::string selftest_dir;
    cmd_selftest->add_option("--dir", selftest_dir, "Optional scratch directory for file-backed SQLite tests");

    // bench
    auto* cmd_bench = app.add_subcommand("bench", "Benchmark large JSON payloads (flat-files vs naive/tuned sqlite, text vs jsonb, blob slice)");
    pm::database::cli::BenchConfig bench_cfg{};
    std::string bench_db;
    cmd_bench->add_option("--out-db", bench_db, "Optional base directory for benchmark files/DBs");
    cmd_bench->add_option("--mode", bench_cfg.mode, "compare | text | jsonb | both");
    cmd_bench->add_option("--sessions", bench_cfg.sessions);
    cmd_bench->add_option("--turns-per-session", bench_cfg.turns_per_session);
    cmd_bench->add_option("--turn-kib", bench_cfg.turn_payload_kib);
    cmd_bench->add_option("--large-kib", bench_cfg.large_payload_kib);
    cmd_bench->add_option("--large-every", bench_cfg.large_payload_every);
    bool bench_no_sync = false;
    bool bench_no_strict = false;
    cmd_bench->add_flag("--no-sync", bench_no_sync);
    cmd_bench->add_flag("--no-strict-json", bench_no_strict);
    cmd_bench->add_flag("--encrypt", bench_cfg.encrypt, "Benchmark with opt-in test codec sealing");

    // queue-selftest
    auto* cmd_qself = app.add_subcommand(
        "queue-selftest", "Verify WriteQueue assurances (RAW, savepoints, coalescing, oversized, drain, WAL snapshot)");
    std::string qself_dir;
    cmd_qself->add_option("--dir", qself_dir);

    // queue-bench
    auto* cmd_qbench = app.add_subcommand(
        "queue-bench", "Compare Config A/B/C/D concurrent writers + 2 readers per docs/queue.md");
    pm::database::cli::QueueBenchConfig qbench_cfg{};
    cmd_qbench->add_option("--dir", qbench_cfg.out_dir);
    cmd_qbench->add_option("--producers", qbench_cfg.producers);
    cmd_qbench->add_option("--ops", qbench_cfg.ops_per_producer);
    cmd_qbench->add_flag("--sync", qbench_cfg.queue_sync, "Enable outbox queuing during bench");
    bool qbench_no_large = false;
    cmd_qbench->add_flag("--no-large", qbench_no_large, "Disable 2 MiB payload in mix");

    int pg_exit_code = 0;
    CLI::App* cmd_pg = pm::database::cli::register_pg_commands(app, db_path, test_key, pg_exit_code);

    try {
        app.parse(argc, argv);
    } catch (const CLI::ParseError& e) {
        if (e.get_exit_code() == 0)
            return app.exit(e);
        std::cout << json{{"ok", false}, {"code", "usage"}, {"error", e.what()}}.dump() << "\n";
        return 2;
    }

    if (cmd_pg && *cmd_pg) {
        return pg_exit_code;
    }

    if (*cmd_caps) {
        json backends = json::array();
#if PM_DATABASE_HAS_SQLITE
        backends.push_back("sqlite");
#endif
#if PM_DATABASE_HAS_MEMORY
        backends.push_back("memory");
#endif
#if PM_DATABASE_HAS_POSTGRES
        backends.push_back("postgres");
#endif
        json out = {
            {"ok", true},
            {"schema", "pm.database.capabilities.v1"},
            {"default_backend", "sqlite"},
            {"backends", backends},
            {"postgres_sync_server", static_cast<bool>(PM_DATABASE_HAS_POSTGRES)},
            {"encryption_optional", true},
            {"linked_crypto_libs", json::array()},
#if PM_DATABASE_HAS_SQLITE
            {"sqlite_version", pm::database::sqlite::Connection::lib_version()},
            {"jsonb_supported", pm::database::sqlite::Connection::supports_jsonb()},
            {"fts5_supported", pm::database::sqlite::Connection::supports_fts5()},
#endif
        };
        std::cout << out.dump() << "\n";
        return 0;
    }

    if (*cmd_selftest) {
        return pm::database::cli::run_selftest(selftest_dir);
    }

    if (*cmd_bench) {
        bench_cfg.db_path = bench_db;
        bench_cfg.queue_sync = !bench_no_sync;
        bench_cfg.strict_json = !bench_no_strict;
        return pm::database::cli::run_bench(bench_cfg);
    }

    if (*cmd_qself) {
        return pm::database::cli::run_queue_selftest(qself_dir);
    }

    if (*cmd_qbench) {
        qbench_cfg.include_large = !qbench_no_large;
        return pm::database::cli::run_queue_bench(qbench_cfg);
    }

    pm::database::OpenOptions open_opts{};
    std::string opt_err;
    if (!build_open_opts(open_opts, opt_err)) {
        std::cout << json{{"ok", false}, {"code", "usage"}, {"error", opt_err}}.dump() << "\n";
        return 2;
    }

    pm::database::Error err;
    auto store = pm::database::open_store(open_opts, codec_from_key(test_key), err);
    if (err || !store) {
        std::cout << error_json(err).dump() << "\n";
        return 1;
    }

    if (*cmd_init || *cmd_health) {
        pm::database::HealthReport h{};
        if (auto e = store->health(h)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        std::cout << json{{"ok", true}, {"health", health_to_json(h)}}.dump() << "\n";
        return 0;
    }

    if (*cmd_put) {
        put_has_base_rev = opt_put_base->count() > 0;
        std::vector<std::uint8_t> bytes;
        if (!put_file.empty()) {
            std::string ferr;
            if (!read_file_bytes(put_file, bytes, ferr)) {
                std::cout << json{{"ok", false}, {"code", "io_error"}, {"error", ferr}}.dump() << "\n";
                return 1;
            }
        } else {
            bytes.assign(put_data.begin(), put_data.end());
        }

        pm::database::PutOptions opts{
            .account_id = put_account,
            .vault_id = put_vault,
            .collection = put_collection,
            .record_id = put_id,
            .parent_id = put_parent,
            .sort_key = put_sort_key,
            .operation_id = put_op_id.empty() ? ("op-" + put_id) : put_op_id,
            .expected_base_revision = put_has_base_rev ? std::optional<std::uint64_t>(put_base_rev) : std::nullopt,
            .key_epoch = put_epoch,
            .summary_json = put_summary,
            .queue_sync = !put_no_sync,
            .payload_is_json = !put_raw_bytes,
            .encrypt = put_encrypt,
        };
        pm::database::RecordMeta meta{};
        if (auto e = store->put_record(opts, bytes, meta)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        std::cout << json{{"ok", true}, {"record", meta_to_json(meta)}}.dump() << "\n";
        return 0;
    }

    if (*cmd_get) {
        pm::database::Record rec{};
        if (auto e = store->get_record(get_account, get_vault, get_id, get_include_payload, rec)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        json out = {{"ok", true}, {"record", meta_to_json(rec.meta)}};
        if (get_include_payload) {
            out["payload"] = std::string(reinterpret_cast<const char*>(rec.payload.data()), rec.payload.size());
        }
        std::cout << out.dump() << "\n";
        return 0;
    }

    if (*cmd_del) {
        pm::database::DeleteOptions opts{
            .account_id = del_account,
            .vault_id = del_vault,
            .collection = del_collection,
            .record_id = del_id,
            .operation_id = del_op_id.empty() ? ("del-" + del_id) : del_op_id,
            .expected_base_revision = opt_del_base->count() > 0 ? std::optional<std::uint64_t>(del_base_rev) : std::nullopt,
            .key_epoch = del_epoch,
            .queue_sync = !del_no_sync,
            .encrypt = del_encrypt,
        };
        pm::database::RecordMeta meta{};
        if (auto e = store->delete_record(opts, meta)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        std::cout << json{{"ok", true}, {"record", meta_to_json(meta)}}.dump() << "\n";
        return 0;
    }

    if (*cmd_query) {
        pm::database::QueryOptions qopts{
            .account_id = q_account,
            .vault_id = q_vault,
            .collection = q_collection,
            .parent_id = q_parent,
            .include_tombstones = q_include_tombstones,
            .include_payload = q_include_payload,
            .limit = q_limit,
            .offset = q_offset,
            .newest_first = q_newest,
            .json_path = q_json_path,
            .json_equals = q_json_eq,
            .filter_on_payload = q_filter_payload,
        };

        if (q_explain) {
            std::vector<pm::database::QueryPlanRow> plan;
            if (auto e = store->explain_query(qopts, plan)) {
                std::cout << error_json(e).dump() << "\n";
                return 1;
            }
            json rows = json::array();
            for (const auto& r : plan)
                rows.push_back({{"id", r.id}, {"parent", r.parent}, {"detail", r.detail}});
            std::cout << json{{"ok", true}, {"plan", rows}}.dump() << "\n";
            return 0;
        }

        std::vector<pm::database::Record> recs;
        if (auto e = store->query_records(qopts, recs)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        json arr = json::array();
        for (const auto& r : recs) {
            json item = meta_to_json(r.meta);
            if (q_include_payload) {
                item["payload"] = std::string(reinterpret_cast<const char*>(r.payload.data()), r.payload.size());
            }
            arr.push_back(std::move(item));
        }
        std::cout << json{{"ok", true}, {"count", arr.size()}, {"records", arr}}.dump() << "\n";
        return 0;
    }

    if (*cmd_outbox) {
        std::vector<pm::database::OutboxEntry> entries;
        if (auto e = store->pending_outbox(ob_account, ob_vault, ob_limit, entries)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        json arr = json::array();
        for (const auto& o : entries) {
            arr.push_back({
                {"seq", o.seq},
                {"operation_id", o.operation_id},
                {"record_id", o.record_id},
                {"collection", o.collection},
                {"base_revision", o.base_revision},
                {"local_revision", o.local_revision},
                {"key_epoch", o.key_epoch},
                {"action", pm::database::record_action_name(o.action)},
                {"encoding", pm::database::record_encoding_name(o.encoding)},
                {"wire_bytes", o.wire_payload.size()},
            });
        }
        std::cout << json{{"ok", true}, {"count", arr.size()}, {"outbox", arr}}.dump() << "\n";
        return 0;
    }

    if (*cmd_ack) {
        if (auto e = store->ack_outbox(ack_account, ack_vault, ack_op_id, ack_server_rev)) {
            std::cout << error_json(e).dump() << "\n";
            return 1;
        }
        std::cout << json{{"ok", true}, {"acked_op_id", ack_op_id}, {"server_revision", ack_server_rev}}.dump() << "\n";
        return 0;
    }

    return 2;
}
