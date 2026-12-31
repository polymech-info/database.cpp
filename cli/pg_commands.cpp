#include "commands.hpp"
#include "sync_http.hpp"

#include "pm/database/codec.hpp"
#include "pm/database/store.hpp"
#include "pm/database/sync_protocol.hpp"
#include "pm/database/write_queue.hpp"
#if PM_DATABASE_HAS_POSTGRES
#include "pm/database/pg_sync_store.hpp"
#endif

#include <CLI/CLI.hpp>
#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <filesystem>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace pm::database::cli {

namespace {

using json = nlohmann::json;

std::atomic<bool> stop_requested{false};

void handle_sigint(int) noexcept {
    stop_requested.store(true);
}

std::vector<std::uint8_t> as_bytes(std::string_view s) {
    return std::vector<std::uint8_t>(s.begin(), s.end());
}

std::string as_string(std::span<const std::uint8_t> b) {
    return std::string(reinterpret_cast<const char*>(b.data()), b.size());
}

bool contains_marker(std::span<const std::uint8_t> hay, std::string_view needle) {
    if (needle.empty() || hay.size() < needle.size())
        return false;
    for (std::size_t i = 0; i + needle.size() <= hay.size(); ++i) {
        if (std::memcmp(hay.data() + i, needle.data(), needle.size()) == 0)
            return true;
    }
    return false;
}

json error_json(const Error& err) {
    return json{
        {"ok", false},
        {"code", error_code_name(err.code)},
        {"error", err.message},
    };
}

json health_to_json(const SyncServerHealth& h) {
    return json{
        {"backend", h.backend},
        {"server_version", h.server_version},
        {"schema_version", h.schema_version},
        {"vault_count", h.vault_count},
        {"device_count", h.device_count},
        {"record_count", h.record_count},
        {"change_count", h.change_count},
    };
}

json sync_report_to_json(const SyncReplicaReport& r) {
    json fails = json::array();
    for (const auto& f : r.failures) {
        fails.push_back({
            {"operation_id", f.operation_id},
            {"record_id", f.record_id},
            {"error_code", f.error_code},
            {"error_message", f.error_message},
            {"server_revision", f.server_revision},
        });
    }
    return json{
        {"pushed", r.pushed},
        {"deduplicated", r.deduplicated},
        {"push_conflicts", r.push_conflicts},
        {"push_tombstoned", r.push_tombstoned},
        {"pulled_pages", r.pulled_pages},
        {"pulled_applied", r.pulled_applied},
        {"pulled_skipped_stale", r.pulled_skipped_stale},
        {"pulled_rejected_tombstoned", r.pulled_rejected_tombstoned},
        {"used_snapshot_bootstrap", r.used_snapshot_bootstrap},
        {"start_cursor", r.start_cursor},
        {"end_cursor", r.end_cursor},
        {"failures", std::move(fails)},
    };
}

std::shared_ptr<PayloadCodec> make_cli_codec(const std::string& key) {
    if (key.empty())
        return make_passthrough_codec();
    return make_test_keyed_codec(key);
}

#if PM_DATABASE_HAS_POSTGRES
int run_pg_selftest_impl(const std::string& pg_uri, const std::filesystem::path& scratch_override) {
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

    const auto now_tick = std::chrono::steady_clock::now().time_since_epoch().count();
    const std::string run_tag = std::to_string(now_tick);
    const std::string acct_a = "acct-a-" + run_tag;
    const std::string acct_b = "acct-b-" + run_tag;
    const std::string vault_plain = "vault-plain-" + run_tag;
    const std::string vault_enc = "vault-enc-" + run_tag;

    std::filesystem::path scratch = scratch_override.empty()
        ? (std::filesystem::temp_directory_path() / ("pm-pg-selftest-" + run_tag))
        : scratch_override;
    std::error_code ec;
    std::filesystem::remove_all(scratch, ec);
    std::filesystem::create_directories(scratch, ec);

    // 1. Open PgSyncStore, run idempotent migrations & health check
    Error err;
    auto pg = PgSyncStore::open(PgSyncOptions{.conninfo = pg_uri, .auto_migrate = true}, err);
    check(!err && pg != nullptr, "pg_open_and_migrate", err.message);
    if (!pg) {
        std::cout << json{{"ok", false}, {"passed", passed}, {"failed", failed}, {"failures", failures}}.dump() << "\n";
        return 1;
    }
    std::shared_ptr<PgSyncStore> pg_shared(std::move(pg));

    SyncServerHealth health{};
    auto eh = pg_shared->health(health);
    check(!eh && health.schema_version >= 1 && !health.server_version.empty(),
          "pg_health_reports_version_and_schema", eh.message);

    // 2. Start live standalone HTTP sync server backed by PostgreSQL on ephemeral port
    PgHttpServer server(pg_shared);
    auto esrv = server.start("127.0.0.1", 0);
    const std::uint16_t port = server.bound_port();
    check(!esrv && port > 0, "http_sync_server_starts", esrv.message);

    HttpSyncClient http_client(HttpEndpoint{.host = "127.0.0.1", .port = port});
    SyncServerHealth http_health{};
    auto ehh = http_client.health(http_health);
    check(!ehh && http_health.backend == "postgres" && http_health.schema_version >= 1,
          "http_health_matches_postgres", ehh.message);

    // 3. Provision vault & devices (Desktop + Android + Laptop) over HTTP
    check(!http_client.create_vault(acct_a, vault_plain, "dev-desktop"), "create_vault_desktop");
    check(!http_client.approve_device(acct_a, vault_plain, "dev-android"), "approve_device_android");
    check(!http_client.approve_device(acct_a, vault_plain, "dev-laptop"), "approve_device_laptop");

    // Open local SQLite replicas for Desktop, Android, and Laptop
    auto open_local = [&](const std::string& name, std::shared_ptr<PayloadCodec> codec) {
        Error e;
        auto s = open_store(OpenOptions{.backend = BackendKind::Sqlite, .path = scratch / name},
                            std::move(codec), e);
        check(!e && s != nullptr, "open_sqlite_" + name, e.message);
        return s;
    };

    auto desktop = open_local("desktop.db", make_passthrough_codec());
    auto android = open_local("android.db", make_passthrough_codec());
    auto laptop = open_local("laptop.db", make_passthrough_codec());

    // -----------------------------------------------------------------------
    // Scenario A: Settings sync emulation (Desktop <-> HTTP/PG <-> Android)
    // -----------------------------------------------------------------------
    const std::vector<std::string> subtrees = {
        "theme", "scite", "providers", "hotkeys", "voice", "camera", "browser_history", "sync"
    };
    for (std::size_t i = 0; i < subtrees.size(); ++i) {
        RecordMeta m{};
        const std::string body = json{
            {"subtree", subtrees[i]},
            {"version", 1},
            {"editor", "desktop"},
            {"font_size", 13 + static_cast<int>(i)},
        }.dump();
        auto ep = desktop->put_record(
            PutOptions{
                .account_id = acct_a,
                .vault_id = vault_plain,
                .collection = "settings",
                .record_id = "settings:" + subtrees[i],
                .sort_key = static_cast<std::int64_t>(100 + i),
                .operation_id = "op-set-d-" + std::to_string(i),
                .summary_json = json{{"subtree", subtrees[i]}}.dump(),
            },
            as_bytes(body), m);
        check(!ep, "settings_desktop_put_" + subtrees[i], ep.message);
    }

    SyncReplicaReport rep{};
    auto ed1 = sync_replica(*desktop, http_client,
                            {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"},
                            rep);
    check(!ed1 && rep.pushed == subtrees.size() && rep.push_conflicts == 0,
          "settings_desktop_push_to_pg_http", ed1.message);

    // Android pulls all 8 settings subtrees from PostgreSQL over HTTP
    auto ea1 = sync_replica(*android, http_client,
                            {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android"},
                            rep);
    std::vector<Record> android_settings;
    (void)android->query_records(
        {.account_id = acct_a, .vault_id = vault_plain, .collection = "settings", .include_payload = true},
        android_settings);
    check(!ea1 && rep.pulled_applied == subtrees.size() && android_settings.size() == subtrees.size(),
          "settings_android_pulls_all_subtrees", ea1.message);

    // Android edits settings:theme -> pushes -> Desktop pulls updated settings:theme
    {
        RecordMeta m{};
        auto eu = android->put_record(
            PutOptions{
                .account_id = acct_a,
                .vault_id = vault_plain,
                .collection = "settings",
                .record_id = "settings:theme",
                .sort_key = 100,
                .operation_id = "op-set-android-theme-2",
                .summary_json = R"({"subtree":"theme","mode":"dark"})",
            },
            as_bytes(R"({"subtree":"theme","version":2,"editor":"android","mode":"dark"})"), m);
        check(!eu && m.base_revision == 1, "settings_android_updates_theme", eu.message);
    }
    auto ea2 = sync_replica(*android, http_client,
                            {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android"},
                            rep);
    check(!ea2 && rep.pushed == 1, "settings_android_pushes_theme", ea2.message);

    auto ed2 = sync_replica(*desktop, http_client,
                            {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"},
                            rep);
    Record desktop_theme{};
    (void)desktop->get_record(acct_a, vault_plain, "settings:theme", true, desktop_theme);
    check(!ed2 && desktop_theme.meta.server_revision == 2 &&
              as_string(desktop_theme.payload).find("\"dark\"") != std::string::npos,
          "settings_desktop_pulls_android_theme", ed2.message);

    // Offline conflict emulation: Desktop & Android both edit settings:scite from rev 1
    {
        RecordMeta md{}, ma{};
        (void)desktop->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "settings",
                .record_id = "settings:scite", .sort_key = 101,
                .operation_id = "op-conflict-desktop",
            },
            as_bytes(R"({"subtree":"scite","tab_width":2,"winner":"desktop"})"), md);
        (void)android->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "settings",
                .record_id = "settings:scite", .sort_key = 101,
                .operation_id = "op-conflict-android",
            },
            as_bytes(R"({"subtree":"scite","tab_width":4,"loser":"android"})"), ma);

        // Desktop pushes first (wins rev 2)
        (void)sync_replica(*desktop, http_client,
                           {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"}, rep);
        check(rep.pushed == 1 && rep.push_conflicts == 0, "settings_conflict_desktop_wins_rev2");

        // Android pushes stale base_revision=1 -> PG returns conflict!
        (void)sync_replica(*android, http_client,
                           {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android"}, rep);
        check(rep.push_conflicts == 1 && rep.pulled_applied >= 1,
              "settings_conflict_detected_on_pg_and_remote_pulled");

        // Verify Android received Desktop's rev 2 on pull
        Record a_scite{};
        (void)android->get_record(acct_a, vault_plain, "settings:scite", true, a_scite);
        check(a_scite.meta.server_revision == 2 &&
                  as_string(a_scite.payload).find("\"desktop\"") != std::string::npos,
              "settings_conflict_android_converges_to_server_rev2");

        // Clear Android's stale outbox entry after conflict resolution (in real host, rebase/drop)
        (void)android->ack_outbox(acct_a, vault_plain, "op-conflict-android", 2);
    }

    // -----------------------------------------------------------------------
    // Scenario B: LLM session sync emulation (incl. 2 MiB bulky tool turn)
    // -----------------------------------------------------------------------
    const std::string sess_id = "sess-main-01";
    const std::string bulky_blob(2U * 1024U * 1024U - 128U, 'L');
    const std::string bulky_json = std::string(R"({"role":"tool","session":")") + sess_id +
                                   R"(","output":")" + bulky_blob + R"("})";
    {
        RecordMeta m{};
        (void)desktop->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "llm_session",
                .record_id = sess_id, .sort_key = 1000,
                .operation_id = "op-sess-create",
                .summary_json = R"({"title":"Postgres sync plan","turns":2})",
            },
            as_bytes(R"({"id":"sess-main-01","title":"Postgres sync plan","model":"local-qwen"})"), m);

        (void)desktop->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "llm_turn",
                .record_id = "turn-001", .parent_id = sess_id, .sort_key = 1001,
                .operation_id = "op-turn-001",
                .summary_json = R"({"role":"user","tokens":18})",
            },
            as_bytes(R"({"role":"user","text":"sync this session to my phone"})"), m);

        (void)desktop->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "llm_turn",
                .record_id = "turn-002-bulky", .parent_id = sess_id, .sort_key = 1002,
                .operation_id = "op-turn-002-bulky",
                .summary_json = R"({"role":"tool","bulky":true})",
            },
            as_bytes(bulky_json), m);
    }

    const auto t_llm_start = std::chrono::steady_clock::now();
    auto ed_llm = sync_replica(*desktop, http_client,
                               {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"},
                               rep);
    const double llm_push_ms = std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - t_llm_start).count();
    check(!ed_llm && rep.pushed == 3, "llm_session_desktop_pushes_2m_turn_over_http", ed_llm.message);

    const auto t_llm_pull = std::chrono::steady_clock::now();
    auto ea_llm = sync_replica(*android, http_client,
                               {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android"},
                               rep);
    const double llm_pull_ms = std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - t_llm_pull).count();
    Record android_bulky{};
    (void)android->get_record(acct_a, vault_plain, "turn-002-bulky", true, android_bulky);
    check(!ea_llm && android_bulky.payload.size() == bulky_json.size() &&
              android_bulky.meta.parent_id == sess_id && android_bulky.meta.sort_key == 1002 &&
              as_string(android_bulky.payload) == bulky_json,
          "llm_session_android_pulls_exact_2m_turn", ea_llm.message);

    // Android appends reply turn-003 -> Desktop pulls it
    {
        RecordMeta m{};
        (void)android->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "llm_turn",
                .record_id = "turn-003-phone", .parent_id = sess_id, .sort_key = 1003,
                .operation_id = "op-turn-003-phone",
                .summary_json = R"({"role":"user","from":"android"})",
            },
            as_bytes(R"({"role":"user","text":"reply from android"})"), m);
        (void)sync_replica(*android, http_client,
                           {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android"}, rep);
        (void)sync_replica(*desktop, http_client,
                           {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"}, rep);
        std::vector<Record> desktop_turns;
        (void)desktop->query_records(
            {.account_id = acct_a, .vault_id = vault_plain, .collection = "llm_turn",
             .parent_id = sess_id, .newest_first = true},
            desktop_turns);
        check(desktop_turns.size() == 3 && desktop_turns[0].meta.record_id == "turn-003-phone",
              "llm_session_desktop_receives_android_reply_in_sort_order");
    }

    // -----------------------------------------------------------------------
    // Scenario C: Sync invariants on real PostgreSQL
    // -----------------------------------------------------------------------
    // C1. Dropped-ack idempotency + operation_mismatch tamper guard
    {
        pg_shared->drop_next_ack();
        SyncPushRequest req{
            .account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop",
            .operation_id = "op-idem-1", .record_id = "idem-rec", .collection = "settings",
            .base_revision = 0, .wire_payload = as_bytes(R"({"idem":1})"),
        };
        SyncPushResult r1{}, r2{}, r3{};
        (void)http_client.push_op(req, r1);
        check(!r1.ok && r1.error_code == "dropped_ack", "pg_dropped_ack_fault_fires");

        // Exact retry -> deduplicated ok with same revision
        (void)http_client.push_op(req, r2);
        check(r2.ok && r2.deduplicated && r2.server_revision == 1, "pg_retry_deduplicates_idempotently");

        // Tampered retry with same operation_id -> operation_mismatch
        req.wire_payload = as_bytes(R"({"idem":999})");
        (void)http_client.push_op(req, r3);
        check(!r3.ok && r3.error_code == "operation_mismatch", "pg_rejects_operation_id_tamper");
    }

    // C2. Tombstone non-resurrection
    {
        RecordMeta dm{};
        (void)desktop->delete_record(
            DeleteOptions{
                .account_id = acct_a, .vault_id = vault_plain, .collection = "settings",
                .record_id = "settings:camera", .operation_id = "op-del-camera",
            },
            dm);
        (void)sync_replica(*desktop, http_client,
                           {.account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-desktop"}, rep);
        SyncPushRequest zombie{
            .account_id = acct_a, .vault_id = vault_plain, .device_id = "dev-android",
            .operation_id = "op-zombie-camera", .record_id = "settings:camera", .collection = "settings",
            .base_revision = 2, .action = RecordAction::Upsert,
            .wire_payload = as_bytes(R"({"resurrect":true})"),
        };
        SyncPushResult zr{};
        (void)http_client.push_op(zombie, zr);
        check(!zr.ok && zr.error_code == "tombstoned", "pg_blocks_tombstone_resurrection");
    }

    // C3. Account isolation + device revocation
    {
        SyncPullResult cross{};
        (void)http_client.pull_since(acct_b, vault_plain, "dev-desktop", 0, 50, cross);
        check(!cross.ok && cross.error_code == "forbidden", "pg_enforces_account_isolation");

        check(!http_client.revoke_device(acct_a, vault_plain, "dev-laptop", 2), "pg_revokes_device");
        SyncPullResult rev_pull{};
        (void)http_client.pull_since(acct_a, vault_plain, "dev-laptop", 0, 50, rev_pull);
        check(!rev_pull.ok && rev_pull.error_code == "revoked", "pg_blocks_revoked_device_pull");
    }

    // C4. Cursor expiry -> automatic snapshot bootstrap for a fresh device
    {
        check(!http_client.approve_device(acct_a, vault_plain, "dev-tablet"), "approve_device_tablet");
        check(!http_client.advance_retention_floor(acct_a, vault_plain, 5), "advance_retention_floor");

        auto tablet = open_local("tablet.db", make_passthrough_codec());
        auto et = sync_replica(*tablet, http_client,
                               {.account_id = acct_a, .vault_id = vault_plain,
                                .device_id = "dev-tablet", .pull_page_size = 4},
                               rep);
        Record tablet_bulky{};
        (void)tablet->get_record(acct_a, vault_plain, "turn-002-bulky", true, tablet_bulky);
        check(!et && rep.used_snapshot_bootstrap && rep.pulled_pages >= 2 &&
                  tablet_bulky.payload.size() == bulky_json.size(),
              "pg_cursor_expired_triggers_paginated_snapshot_bootstrap", et.message);
    }

    // C5. Encrypted vault zero-knowledge leak check on PostgreSQL
    {
        const std::string secret_marker = "PG_SYNTH_SECRET_MARKER_7741";
        check(!http_client.create_vault(acct_a, vault_enc, "dev-desktop"), "create_encrypted_vault");
        check(!http_client.approve_device(acct_a, vault_enc, "dev-android"), "approve_encrypted_android");

        auto enc_key = make_test_keyed_codec("vault-user-key-pg-test");
        auto enc_d = open_local("enc-desktop.db", enc_key);
        auto enc_a = open_local("enc-android.db", enc_key);

        RecordMeta em{};
        (void)enc_d->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_enc, .collection = "llm_turn",
                .record_id = "enc-turn-1", .sort_key = 1, .operation_id = "op-enc-1",
                .key_epoch = 1, .encrypt = true,
            },
            as_bytes(R"({"secret":")" + secret_marker + R"("})"), em);

        (void)sync_replica(*enc_d, http_client,
                           {.account_id = acct_a, .vault_id = vault_enc, .device_id = "dev-desktop"}, rep);

        std::vector<PgStoredRecordView> server_rows;
        (void)pg_shared->query_records(acct_a, vault_enc, "llm_turn", 10, true, server_rows);
        const bool leaked_to_pg = !server_rows.empty() &&
                                  contains_marker(server_rows[0].wire_payload, secret_marker);

        (void)sync_replica(*enc_a, http_client,
                           {.account_id = acct_a, .vault_id = vault_enc, .device_id = "dev-android"}, rep);
        Record dec{};
        auto edec = enc_a->get_record(acct_a, vault_enc, "enc-turn-1", true, dec);
        check(!leaked_to_pg && !edec && contains_marker(dec.payload, secret_marker),
              "pg_encrypted_sync_zero_plaintext_leak_and_decrypts_on_android", edec.message);
    }

    // C6. Concurrent multi-device HTTP pushes to the same PostgreSQL vault
    {
        const std::string vault_conc = "vault-conc-" + run_tag;
        check(!http_client.create_vault(acct_a, vault_conc, "dev-0"), "create_concurrent_vault");
        for (int d = 1; d < 4; ++d)
            check(!http_client.approve_device(acct_a, vault_conc, "dev-" + std::to_string(d)),
                  "approve_concurrent_dev_" + std::to_string(d));

        std::atomic<int> conc_ok{0};
        std::vector<std::thread> threads;
        for (int d = 0; d < 4; ++d) {
            threads.emplace_back([&, d]() {
                HttpSyncClient cli(HttpEndpoint{.host = "127.0.0.1", .port = port});
                for (int i = 0; i < 10; ++i) {
                    SyncPushRequest rq{
                        .account_id = acct_a,
                        .vault_id = vault_conc,
                        .device_id = "dev-" + std::to_string(d),
                        .operation_id = "op-c-" + std::to_string(d) + "-" + std::to_string(i),
                        .record_id = "rec-" + std::to_string(d) + "-" + std::to_string(i),
                        .collection = "llm_turn",
                        .sort_key = d * 100 + i,
                        .base_revision = 0,
                        .wire_payload = as_bytes(R"({"d":)" + std::to_string(d) + R"(,"i":)" + std::to_string(i) + "}"),
                    };
                    SyncPushResult rr{};
                    if (!cli.push_op(rq, rr) && rr.ok)
                        conc_ok.fetch_add(1);
                }
            });
        }
        for (auto& t : threads)
            t.join();

        SyncPullResult all_conc{};
        (void)http_client.pull_since(acct_a, vault_conc, "dev-0", 0, 100, all_conc);
        bool strictly_monotonic = (all_conc.changes.size() == 40);
        for (std::size_t i = 0; i < all_conc.changes.size(); ++i) {
            if (all_conc.changes[i].cursor != i + 1)
                strictly_monotonic = false;
        }
        check(conc_ok.load() == 40 && strictly_monotonic,
              "pg_concurrent_4_device_http_push_40_ops_monotonic_cursors");
    }

    // -----------------------------------------------------------------------
    // Scenario D: live WriteQueue producers + concurrent background HTTP sync
    // -----------------------------------------------------------------------
    {
        const std::string vault_wq = "vault-wq-" + run_tag;
        check(!http_client.create_vault(acct_a, vault_wq, "dev-desktop"), "create_write_queue_vault");
        check(!http_client.approve_device(acct_a, vault_wq, "dev-android"), "approve_write_queue_android");

        Error wq_err;
        auto wq = WriteQueue::open(
            OpenOptions{.backend = BackendKind::Sqlite, .path = scratch / "queue-desktop.db"},
            WriteQueueOptions{}, make_passthrough_codec(), wq_err);
        check(!wq_err && wq != nullptr, "open_write_queue_desktop", wq_err.message);

        if (wq) {
            auto seed_fut = wq->put_record_async(
                PutOptions{
                    .account_id = acct_a, .vault_id = vault_wq, .collection = "llm_session",
                    .record_id = "sess-wq", .sort_key = 1, .operation_id = "op-wq-sess-0",
                },
                as_bytes(R"({"id":"sess-wq","title":"queue-seed","turns":0})"));
            auto seed_res = seed_fut.get();
            check(!seed_res.error, "write_queue_seed_session_header", seed_res.error.message);

            std::atomic<bool> producers_done{false};
            std::atomic<int> producer_ok{0};
            std::atomic<int> reader_ok{0};
            std::atomic<int> sync_ok{0};
            std::atomic<int> sync_fail{0};

            std::thread syncer([&]() {
                HttpSyncClient cli(HttpEndpoint{.host = "127.0.0.1", .port = port});
                while (!producers_done.load()) {
                    SyncReplicaReport r{};
                    auto e = sync_replica(*wq, cli,
                                          {.account_id = acct_a, .vault_id = vault_wq,
                                           .device_id = "dev-desktop", .push_limit = 64,
                                           .pull_page_size = 50},
                                          r);
                    if (e)
                        sync_fail.fetch_add(1);
                    else
                        sync_ok.fetch_add(1);
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                for (int i = 0; i < 8; ++i) {
                    SyncReplicaReport r{};
                    auto e = sync_replica(*wq, cli,
                                          {.account_id = acct_a, .vault_id = vault_wq,
                                           .device_id = "dev-desktop"},
                                          r);
                    if (e)
                        sync_fail.fetch_add(1);
                    else
                        sync_ok.fetch_add(1);
                }
            });

            std::thread reader([&]() {
                while (!producers_done.load()) {
                    std::vector<Record> rows;
                    if (!wq->query_records({.account_id = acct_a, .vault_id = vault_wq,
                                            .collection = "llm_turn", .limit = 20},
                                           rows)) {
                        reader_ok.fetch_add(1);
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            });

            std::vector<std::thread> producers;
            for (int p = 0; p < 4; ++p) {
                producers.emplace_back([&, p]() {
                    for (int i = 0; i < 20; ++i) {
                        const std::string rid = "wq-turn-" + std::to_string(p) + "-" + std::to_string(i);
                        auto fut = wq->put_record_async(
                            PutOptions{
                                .account_id = acct_a, .vault_id = vault_wq, .collection = "llm_turn",
                                .record_id = rid, .parent_id = "sess-wq",
                                .sort_key = p * 100 + i,
                                .operation_id = "op-" + rid,
                            },
                            as_bytes(json{{"p", p}, {"i", i}, {"text", "queued turn"}}.dump()));
                        auto res = fut.get();
                        if (!res.error)
                            producer_ok.fetch_add(1);
                    }
                });
            }
            producers.emplace_back([&]() {
                for (int i = 1; i <= 12; ++i) {
                    auto fut = wq->put_record_async(
                        PutOptions{
                            .account_id = acct_a, .vault_id = vault_wq, .collection = "llm_session",
                            .record_id = "sess-wq", .sort_key = 1,
                            .operation_id = "op-wq-sess-" + std::to_string(i),
                        },
                        as_bytes(json{{"id", "sess-wq"}, {"title", "queue-live-" + std::to_string(i)},
                                      {"turns", i}}
                                     .dump()));
                    auto res = fut.get();
                    if (!res.error)
                        producer_ok.fetch_add(1);
                }
            });

            for (auto& t : producers)
                t.join();
            producers_done.store(true);
            reader.join();
            syncer.join();
            (void)wq->barrier();

            std::vector<OutboxEntry> leftover;
            (void)wq->pending_outbox(acct_a, vault_wq, 500, leftover);
            Record live_header{};
            (void)wq->get_record(acct_a, vault_wq, "sess-wq", true, live_header);
            check(producer_ok.load() == 92 && leftover.empty() && sync_fail.load() == 0 &&
                      reader_ok.load() > 0 &&
                      as_string(live_header.payload).find("queue-live-12") != std::string::npos,
                  "write_queue_concurrent_producers_and_background_sync",
                  "producers=" + std::to_string(producer_ok.load()) +
                      " leftover=" + std::to_string(leftover.size()) +
                      " sync_fail=" + std::to_string(sync_fail.load()));

            auto android_wq = open_local("android-wq.db", make_passthrough_codec());
            SyncReplicaReport wq_pull{};
            auto eaw = sync_replica(*android_wq, http_client,
                                    {.account_id = acct_a, .vault_id = vault_wq,
                                     .device_id = "dev-android", .pull_page_size = 40},
                                    wq_pull);
            std::vector<Record> android_turns;
            (void)android_wq->query_records(
                {.account_id = acct_a, .vault_id = vault_wq, .collection = "llm_turn", .limit = 200},
                android_turns);
            Record android_header{};
            (void)android_wq->get_record(acct_a, vault_wq, "sess-wq", true, android_header);
            check(!eaw && android_turns.size() == 80 &&
                      as_string(android_header.payload).find("queue-live-12") != std::string::npos,
                  "write_queue_android_replica_sees_all_turns_and_latest_header", eaw.message);
        }
    }

    // -----------------------------------------------------------------------
    // Scenario E: offline LLM session merge/rebase, pagination, HTTP restart
    // -----------------------------------------------------------------------
    {
        const std::string vault_off = "vault-off-" + run_tag;
        check(!http_client.create_vault(acct_a, vault_off, "dev-desktop"), "create_offline_vault");
        check(!http_client.approve_device(acct_a, vault_off, "dev-android"), "approve_offline_android");

        auto desk_off = open_local("offline-desktop.db", make_passthrough_codec());
        auto and_off = open_local("offline-android.db", make_passthrough_codec());
        RecordMeta m{};
        (void)desk_off->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_off, .collection = "llm_session",
                .record_id = "sess-off", .sort_key = 1, .operation_id = "op-off-create",
            },
            as_bytes(R"({"id":"sess-off","title":"shared","desktop_note":"","android_note":""})"), m);
        (void)sync_replica(*desk_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-desktop"},
                           rep);
        (void)sync_replica(*and_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-android"},
                           rep);

        (void)desk_off->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_off, .collection = "llm_session",
                .record_id = "sess-off", .sort_key = 1, .operation_id = "op-off-desk",
            },
            as_bytes(R"({"id":"sess-off","title":"shared","desktop_note":"from-desktop","android_note":""})"),
            m);
        (void)and_off->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_off, .collection = "llm_session",
                .record_id = "sess-off", .sort_key = 1, .operation_id = "op-off-and",
            },
            as_bytes(R"({"id":"sess-off","title":"shared","desktop_note":"","android_note":"from-android"})"),
            m);

        Record android_local_before{};
        (void)and_off->get_record(acct_a, vault_off, "sess-off", true, android_local_before);
        const std::string android_offline_payload = as_string(android_local_before.payload);

        (void)sync_replica(*desk_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-desktop"},
                           rep);
        check(rep.pushed == 1 && rep.push_conflicts == 0, "offline_desktop_session_header_wins_rev2");

        (void)sync_replica(*and_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-android"},
                           rep);
        Record android_after_conflict{};
        (void)and_off->get_record(acct_a, vault_off, "sess-off", true, android_after_conflict);
        check(rep.push_conflicts == 1 && android_after_conflict.meta.server_revision == 2 &&
                  as_string(android_after_conflict.payload).find("from-desktop") != std::string::npos,
              "offline_android_conflict_pulls_desktop_header");

        (void)and_off->ack_outbox(acct_a, vault_off, "op-off-and", 2);
        const std::string merged =
            R"({"id":"sess-off","title":"shared","desktop_note":"from-desktop","android_note":"from-android"})";
        check(android_offline_payload.find("from-android") != std::string::npos,
              "offline_android_kept_local_note_before_rebase");
        (void)and_off->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_off, .collection = "llm_session",
                .record_id = "sess-off", .sort_key = 1, .operation_id = "op-off-merge",
            },
            as_bytes(merged), m);
        (void)sync_replica(*and_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-android"},
                           rep);
        check(rep.pushed == 1 && rep.push_conflicts == 0, "offline_android_rebases_merged_header");

        (void)sync_replica(*desk_off, http_client,
                           {.account_id = acct_a, .vault_id = vault_off, .device_id = "dev-desktop"},
                           rep);
        Record desk_merged{};
        (void)desk_off->get_record(acct_a, vault_off, "sess-off", true, desk_merged);
        check(desk_merged.meta.server_revision == 3 &&
                  as_string(desk_merged.payload).find("from-desktop") != std::string::npos &&
                  as_string(desk_merged.payload).find("from-android") != std::string::npos,
              "offline_desktop_converges_to_merged_session_header");
    }

    {
        const std::string vault_page = "vault-page-" + run_tag;
        check(!http_client.create_vault(acct_a, vault_page, "dev-desktop"), "create_paginated_vault");
        check(!http_client.approve_device(acct_a, vault_page, "dev-android"), "approve_paginated_android");
        auto desk_page = open_local("page-desktop.db", make_passthrough_codec());
        auto and_page = open_local("page-android.db", make_passthrough_codec());
        RecordMeta m{};
        (void)desk_page->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_page, .collection = "llm_session",
                .record_id = "sess-500", .sort_key = 0, .operation_id = "op-page-sess",
            },
            as_bytes(R"({"id":"sess-500","title":"paginated"})"), m);
        for (int i = 0; i < 500; ++i) {
            (void)desk_page->put_record(
                PutOptions{
                    .account_id = acct_a, .vault_id = vault_page, .collection = "llm_turn",
                    .record_id = "page-turn-" + std::to_string(i), .parent_id = "sess-500",
                    .sort_key = i + 1, .operation_id = "op-page-turn-" + std::to_string(i),
                },
                as_bytes(json{{"i", i}, {"role", "user"}}.dump()), m);
        }
        auto ep = sync_replica(*desk_page, http_client,
                               {.account_id = acct_a, .vault_id = vault_page, .device_id = "dev-desktop",
                                .push_limit = 600},
                               rep);
        check(!ep && rep.pushed == 501, "paginated_desktop_pushes_500_turns_plus_header", ep.message);

        auto ea = sync_replica(*and_page, http_client,
                               {.account_id = acct_a, .vault_id = vault_page, .device_id = "dev-android",
                                .pull_page_size = 50},
                               rep);
        std::vector<Record> page_turns;
        (void)and_page->query_records(
            {.account_id = acct_a, .vault_id = vault_page, .collection = "llm_turn", .limit = 600},
            page_turns);
        check(!ea && rep.pulled_pages >= 10 && page_turns.size() == 500,
              "paginated_android_pulls_500_turns_in_pages_of_50", ea.message);
    }

    {
        const std::string vault_net = "vault-net-" + run_tag;
        check(!http_client.create_vault(acct_a, vault_net, "dev-desktop"), "create_restart_vault");
        auto desk_net = open_local("restart-desktop.db", make_passthrough_codec());
        RecordMeta m{};
        (void)desk_net->put_record(
            PutOptions{
                .account_id = acct_a, .vault_id = vault_net, .collection = "llm_turn",
                .record_id = "turn-restart", .sort_key = 1, .operation_id = "op-restart-1",
            },
            as_bytes(R"({"text":"survive http restart"})"), m);

        server.stop();
        HttpSyncClient dead(HttpEndpoint{.host = "127.0.0.1", .port = port});
        SyncReplicaReport dead_rep{};
        auto dead_err = sync_replica(*desk_net, dead,
                                     {.account_id = acct_a, .vault_id = vault_net,
                                      .device_id = "dev-desktop"},
                                     dead_rep);
        check(static_cast<bool>(dead_err), "http_sync_fails_while_server_is_down", dead_err.message);

        auto restart_err = server.start("127.0.0.1", port);
        check(!restart_err && server.bound_port() == port, "http_sync_server_restarts_on_same_port",
              restart_err.message);
        HttpSyncClient revived(HttpEndpoint{.host = "127.0.0.1", .port = port});
        auto live_err = sync_replica(*desk_net, revived,
                                     {.account_id = acct_a, .vault_id = vault_net,
                                      .device_id = "dev-desktop"},
                                     rep);
        std::vector<PgStoredRecordView> net_rows;
        (void)pg_shared->query_records(acct_a, vault_net, "llm_turn", 10, true, net_rows);
        check(!live_err && rep.pushed == 1 && net_rows.size() == 1 &&
                  as_string(net_rows[0].wire_payload).find("survive http restart") != std::string::npos,
              "http_restart_resumes_pending_outbox_push", live_err.message);
        http_client = HttpSyncClient(HttpEndpoint{.host = "127.0.0.1", .port = port});
    }

    {
        std::vector<std::uint8_t> rec_pkg = as_bytes("PMRK-TEST-RECOVERY-PACKAGE");
        check(!http_client.put_recovery_package(acct_a, vault_plain, rec_pkg),
              "http_put_recovery_package");
        std::vector<std::uint8_t> rec_got;
        auto eget = http_client.get_recovery_package(acct_a, vault_plain, rec_got);
        check(!eget && rec_got == rec_pkg, "http_get_recovery_package_roundtrip", eget.message);
    }

    // -----------------------------------------------------------------------
    // Scenario G: HTTP auth boundary (device tokens + custom JWT verifier)
    // -----------------------------------------------------------------------
    {
        const std::string vault_auth = "vault-auth-" + run_tag;
        const std::string admin_token = "admin-token-" + run_tag;
        const std::string desk_token = "desk-token-" + run_tag;
        const std::string and_token = "and-token-" + run_tag;
        const std::string exp_token = "exp-token-" + run_tag;

        HttpServerAuthConfig auth_cfg{
            .require_bearer_auth = true,
            .admin_token = admin_token,
        };
        PgHttpServer auth_server(pg_shared, auth_cfg);
        auto eas = auth_server.start("127.0.0.1", 0);
        const std::uint16_t auth_port = auth_server.bound_port();
        check(!eas && auth_port > 0, "auth_http_server_starts", eas.message);

        HttpSyncClient anon(HttpEndpoint{.host = "127.0.0.1", .port = auth_port});
        HttpSyncClient admin(HttpEndpoint{.host = "127.0.0.1", .port = auth_port, .bearer_token = admin_token});
        HttpSyncClient desk(HttpEndpoint{.host = "127.0.0.1", .port = auth_port, .bearer_token = desk_token});
        HttpSyncClient phone(HttpEndpoint{.host = "127.0.0.1", .port = auth_port, .bearer_token = and_token});
        HttpSyncClient wrong(HttpEndpoint{.host = "127.0.0.1", .port = auth_port, .bearer_token = "wrong-token-xx"});

        SyncServerHealth ah{};
        check(!anon.health(ah) && ah.backend == "postgres", "auth_health_stays_unauthenticated");

        check(static_cast<bool>(anon.create_vault(acct_a, vault_auth, "dev-desktop")),
              "auth_missing_admin_token_rejects_create_vault");
        check(static_cast<bool>(desk.create_vault(acct_a, vault_auth, "dev-desktop")),
              "auth_device_token_cannot_call_admin_create_vault");
        check(!admin.create_vault(acct_a, vault_auth, "dev-desktop"), "auth_admin_creates_vault");
        check(!admin.approve_device(acct_a, vault_auth, "dev-android"), "auth_admin_approves_android");
        check(!admin.issue_device_token(acct_a, vault_auth, "dev-desktop", desk_token),
              "auth_issue_desktop_token");
        check(!admin.issue_device_token(acct_a, vault_auth, "dev-android", and_token),
              "auth_issue_android_token");

        const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
        check(!admin.issue_device_token(acct_a, vault_auth, "dev-android", exp_token, now_ms - 1000),
              "auth_issue_already_expired_token");

        SyncPushRequest push{
            .account_id = acct_a, .vault_id = vault_auth, .device_id = "dev-desktop",
            .operation_id = "op-auth-1", .record_id = "auth-rec", .collection = "llm_turn",
            .base_revision = 0, .wire_payload = as_bytes(R"({"auth":true})"),
        };
        SyncPushResult pr{};
        (void)anon.push_op(push, pr);
        check(!pr.ok && pr.error_code == "unauthorized", "auth_missing_bearer_rejects_push");
        (void)wrong.push_op(push, pr);
        check(!pr.ok && pr.error_code == "unauthorized", "auth_wrong_bearer_rejects_push");

        HttpSyncClient expired(HttpEndpoint{.host = "127.0.0.1", .port = auth_port, .bearer_token = exp_token});
        SyncPushRequest exp_push = push;
        exp_push.device_id = "dev-android";
        exp_push.operation_id = "op-auth-exp";
        (void)expired.push_op(exp_push, pr);
        check(!pr.ok && pr.error_code == "token_expired", "auth_expired_token_rejects_push");

        SyncPushRequest mismatch = push;
        mismatch.device_id = "dev-android";
        (void)desk.push_op(mismatch, pr);
        check(!pr.ok && pr.error_code == "forbidden", "auth_token_principal_mismatch_rejected");

        (void)desk.push_op(push, pr);
        check(pr.ok && pr.server_revision == 1, "auth_valid_device_token_pushes");

        SyncPullResult pull{};
        (void)phone.pull_since(acct_a, vault_auth, "dev-android", 0, 10, pull);
        check(pull.ok && pull.changes.size() == 1, "auth_android_token_pulls_desktop_change");

        (void)admin.push_op(push, pr);
        check(!pr.ok && pr.error_code == "unauthorized", "auth_admin_token_cannot_push_as_device");

        check(!admin.revoke_device(acct_a, vault_auth, "dev-android", 2), "auth_revoke_android");
        (void)phone.pull_since(acct_a, vault_auth, "dev-android", 0, 10, pull);
        check(!pull.ok && pull.error_code == "revoked", "auth_revoked_device_token_blocked");

        HttpServerAuthConfig jwt_cfg{
            .require_bearer_auth = true,
            .admin_token = admin_token,
            .custom_verifier =
                [](std::string_view bearer, SyncAuthPrincipal& principal_out, std::string& err_code_out) {
                    constexpr std::string_view k_prefix = "jwt:";
                    if (bearer.size() <= k_prefix.size() || bearer.substr(0, k_prefix.size()) != k_prefix) {
                        err_code_out = "unauthorized";
                        return false;
                    }
                    const std::string rest(bearer.substr(k_prefix.size()));
                    const auto p1 = rest.find(':');
                    const auto p2 = p1 == std::string::npos ? std::string::npos : rest.find(':', p1 + 1);
                    if (p1 == std::string::npos || p2 == std::string::npos) {
                        err_code_out = "unauthorized";
                        return false;
                    }
                    principal_out = SyncAuthPrincipal{
                        .account_id = rest.substr(0, p1),
                        .vault_id = rest.substr(p1 + 1, p2 - p1 - 1),
                        .device_id = rest.substr(p2 + 1),
                    };
                    return true;
                },
        };
        PgHttpServer jwt_server(pg_shared, jwt_cfg);
        auto ejs = jwt_server.start("127.0.0.1", 0);
        check(!ejs && jwt_server.bound_port() > 0, "jwt_http_server_starts", ejs.message);
        const std::string jwt_ok = "jwt:" + acct_a + ":" + vault_auth + ":dev-desktop";
        HttpSyncClient jwt_cli(HttpEndpoint{
            .host = "127.0.0.1", .port = jwt_server.bound_port(), .bearer_token = jwt_ok});
        HttpSyncClient jwt_bad(HttpEndpoint{
            .host = "127.0.0.1", .port = jwt_server.bound_port(), .bearer_token = "jwt:bad"});
        SyncPushRequest jwt_push = push;
        jwt_push.operation_id = "op-auth-jwt";
        jwt_push.record_id = "auth-jwt-rec";
        jwt_push.base_revision = 0;
        (void)jwt_cli.push_op(jwt_push, pr);
        check(pr.ok, "auth_custom_verifier_accepts_scoped_jwt");
        (void)jwt_bad.push_op(jwt_push, pr);
        check(!pr.ok && pr.error_code == "unauthorized", "auth_custom_verifier_rejects_malformed_jwt");

        jwt_server.stop();
        auth_server.stop();
    }

    server.stop();
    if (scratch_override.empty())
        std::filesystem::remove_all(scratch, ec);

    std::cout << json{
        {"ok", failed == 0},
        {"passed", passed},
        {"failed", failed},
        {"pg_server_version", health.server_version},
        {"pg_schema_version", health.schema_version},
        {"llm_2m_http_push_ms", llm_push_ms},
        {"llm_2m_http_pull_ms", llm_pull_ms},
        {"failures", failures},
    }.dump() << "\n";
    return failed == 0 ? 0 : 1;
}
#endif // PM_DATABASE_HAS_POSTGRES

} // namespace

CLI::App* register_pg_commands(CLI::App& app,
                               const std::string& db_path,
                               const std::string& test_key,
                               int& exit_code_out) {
    auto* cmd_pg = app.add_subcommand("pg", "PostgreSQL sync server, direct PG sync, and HTTP sync client");
    cmd_pg->require_subcommand(1);

    // Shared pg options stored via shared_ptr so CLI11 callbacks stay lifetime-safe
    struct PgArgs {
        std::string pg_uri;
        std::string server_url;
        std::string bind = "127.0.0.1";
        std::uint16_t port = 8787;
        std::string account_id;
        std::string vault_id;
        std::string device_id;
        std::string collection;
        std::uint32_t new_epoch = 0;
        std::uint64_t retention_floor = 0;
        std::size_t limit = 100;
        bool include_payload = false;
        std::string scratch_dir;
        std::string bearer_token;
        std::string admin_token;
        std::string raw_token;
        std::int64_t expires_ms = 0;
        bool require_auth = false;
    };
    auto args = std::make_shared<PgArgs>();

    auto* sub_health = cmd_pg->add_subcommand("health", "Check PostgreSQL (or HTTP sync server) health");
    sub_health->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI (or PM_PG_URI / DATABASE_URL)");
    sub_health->add_option("--server", args->server_url, "HTTP sync server URL (e.g. http://127.0.0.1:8787)");
    sub_health->add_option("--bearer", args->bearer_token, "Optional Authorization Bearer token");

    auto* sub_init = cmd_pg->add_subcommand("init", "Apply PostgreSQL pm_sync_* schema migrations");
    sub_init->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI (or PM_PG_URI / DATABASE_URL)");

    auto* sub_create_vault = cmd_pg->add_subcommand("create-vault", "Create/register a vault and initial device");
    sub_create_vault->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI");
    sub_create_vault->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_create_vault->add_option("--account", args->account_id)->required();
    sub_create_vault->add_option("--vault", args->vault_id)->required();
    sub_create_vault->add_option("--device", args->device_id)->required();
    sub_create_vault->add_option("--bearer", args->bearer_token, "Admin bearer token when the HTTP server requires auth");

    auto* sub_approve = cmd_pg->add_subcommand("approve-device", "Approve an additional device for a vault");
    sub_approve->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI");
    sub_approve->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_approve->add_option("--account", args->account_id)->required();
    sub_approve->add_option("--vault", args->vault_id)->required();
    sub_approve->add_option("--device", args->device_id)->required();
    sub_approve->add_option("--bearer", args->bearer_token, "Admin bearer token when the HTTP server requires auth");

    auto* sub_revoke = cmd_pg->add_subcommand("revoke-device", "Revoke a device and optionally bump key epoch");
    sub_revoke->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI");
    sub_revoke->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_revoke->add_option("--account", args->account_id)->required();
    sub_revoke->add_option("--vault", args->vault_id)->required();
    sub_revoke->add_option("--device", args->device_id)->required();
    sub_revoke->add_option("--new-epoch", args->new_epoch, "Optional new key epoch");
    sub_revoke->add_option("--bearer", args->bearer_token, "Admin bearer token when the HTTP server requires auth");

    auto* sub_issue = cmd_pg->add_subcommand("issue-token", "Issue a device bearer token for HTTP sync");
    sub_issue->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI");
    sub_issue->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_issue->add_option("--account", args->account_id)->required();
    sub_issue->add_option("--vault", args->vault_id)->required();
    sub_issue->add_option("--device", args->device_id)->required();
    sub_issue->add_option("--token", args->raw_token, "Raw device bearer token (>= 8 bytes)")->required();
    sub_issue->add_option("--expires-ms", args->expires_ms, "Unix expiry in ms; 0 means no expiry");
    sub_issue->add_option("--bearer", args->bearer_token, "Admin bearer token when the HTTP server requires auth");

    auto* sub_query = cmd_pg->add_subcommand("query", "List synced records stored in PostgreSQL");
    sub_query->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI");
    sub_query->add_option("--account", args->account_id)->required();
    sub_query->add_option("--vault", args->vault_id)->required();
    sub_query->add_option("--collection", args->collection);
    sub_query->add_option("--limit", args->limit);
    sub_query->add_flag("--include-payload", args->include_payload);

    auto* sub_sync = cmd_pg->add_subcommand("sync", "Bidirectional sync between local SQLite --db and PG/HTTP server");
    sub_sync->add_option("--pg-uri", args->pg_uri, "Direct PostgreSQL URI");
    sub_sync->add_option("--server", args->server_url, "HTTP sync server URL (e.g. http://127.0.0.1:8787)");
    sub_sync->add_option("--account", args->account_id)->required();
    sub_sync->add_option("--vault", args->vault_id)->required();
    sub_sync->add_option("--device", args->device_id)->required();
    sub_sync->add_option("--bearer", args->bearer_token, "Device bearer token when the HTTP server requires auth");

    auto* sub_push = cmd_pg->add_subcommand("push", "Push local SQLite outbox to PG/HTTP server");
    sub_push->add_option("--pg-uri", args->pg_uri, "Direct PostgreSQL URI");
    sub_push->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_push->add_option("--account", args->account_id)->required();
    sub_push->add_option("--vault", args->vault_id)->required();
    sub_push->add_option("--device", args->device_id)->required();
    sub_push->add_option("--bearer", args->bearer_token, "Device bearer token when the HTTP server requires auth");

    auto* sub_pull = cmd_pg->add_subcommand("pull", "Pull remote changes from PG/HTTP server into local SQLite");
    sub_pull->add_option("--pg-uri", args->pg_uri, "Direct PostgreSQL URI");
    sub_pull->add_option("--server", args->server_url, "HTTP sync server URL");
    sub_pull->add_option("--account", args->account_id)->required();
    sub_pull->add_option("--vault", args->vault_id)->required();
    sub_pull->add_option("--device", args->device_id)->required();
    sub_pull->add_option("--bearer", args->bearer_token, "Device bearer token when the HTTP server requires auth");

    auto* sub_serve = cmd_pg->add_subcommand("serve", "Run standalone HTTP sync server backed by PostgreSQL");
    sub_serve->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI (or PM_PG_URI / DATABASE_URL)");
    sub_serve->add_option("--bind", args->bind, "Bind IPv4 address (default 127.0.0.1)");
    sub_serve->add_option("--port", args->port, "Bind TCP port (default 8787; 0 for ephemeral)");
    sub_serve->add_flag("--require-auth", args->require_auth, "Require Authorization Bearer tokens");
    sub_serve->add_option("--admin-token", args->admin_token, "Admin bearer token used with --require-auth");

    auto* sub_selftest = cmd_pg->add_subcommand(
        "selftest", "Run full Desktop+Android <-> HTTP Server <-> PostgreSQL sync emulation suite");
    sub_selftest->add_option("--pg-uri", args->pg_uri, "PostgreSQL URI (or PM_PG_URI / DATABASE_URL)");
    sub_selftest->add_option("--scratch", args->scratch_dir, "Optional scratch directory");

    auto run_sync_mode = [args, &db_path, &test_key, &exit_code_out](bool do_push, bool do_pull) {
        if (db_path.empty()) {
            std::cout << error_json(Error::make(ErrorCode::InvalidArgument, "--db <sqlite.db> is required")).dump() << "\n";
            exit_code_out = 2;
            return;
        }
        Error err;
        auto local = open_store(OpenOptions{.backend = BackendKind::Sqlite, .path = db_path},
                                make_cli_codec(test_key), err);
        if (err || !local) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }

        SyncReplicaOptions sopts{
            .account_id = args->account_id,
            .vault_id = args->vault_id,
            .device_id = args->device_id,
            .push = do_push,
            .pull = do_pull,
        };
        SyncReplicaReport report{};

        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient client(ep);
            err = sync_replica(*local, client, sopts, report);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            const std::string uri = resolve_pg_uri(args->pg_uri);
            auto pg = PgSyncStore::open(PgSyncOptions{.conninfo = uri, .auto_migrate = true}, err);
            if (err || !pg) {
                std::cout << error_json(err).dump() << "\n";
                exit_code_out = 1;
                return;
            }
            err = sync_replica(*local, *pg, sopts, report);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled; pass --server");
#endif
        }

        if (err) {
            std::cout << json{
                {"ok", false},
                {"code", error_code_name(err.code)},
                {"error", err.message},
                {"report", sync_report_to_json(report)},
            }.dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"report", sync_report_to_json(report)}}.dump() << "\n";
        exit_code_out = 0;
    };

    sub_health->callback([args, &exit_code_out]() {
        SyncServerHealth h{};
        Error err;
        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient cli(ep);
            err = cli.health(h);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            auto pg = PgSyncStore::open(
                PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = false}, err);
            if (!err && pg)
                err = pg->health(h);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled");
#endif
        }
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"health", health_to_json(h)}}.dump() << "\n";
        exit_code_out = 0;
    });

    sub_init->callback([args, &exit_code_out]() {
#if PM_DATABASE_HAS_POSTGRES
        Error err;
        auto pg = PgSyncStore::open(
            PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
        SyncServerHealth h{};
        if (!err && pg)
            err = pg->health(h);
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"health", health_to_json(h)}}.dump() << "\n";
        exit_code_out = 0;
#else
        std::cout << error_json(Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled")).dump() << "\n";
        exit_code_out = 1;
#endif
    });

    sub_create_vault->callback([args, &exit_code_out]() {
        Error err;
        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient cli(ep);
            err = cli.create_vault(args->account_id, args->vault_id, args->device_id);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            auto pg = PgSyncStore::open(
                PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
            if (!err && pg)
                err = pg->create_vault(args->account_id, args->vault_id, args->device_id);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled");
#endif
        }
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"account_id", args->account_id},
                          {"vault_id", args->vault_id}, {"device_id", args->device_id}}.dump() << "\n";
        exit_code_out = 0;
    });

    sub_approve->callback([args, &exit_code_out]() {
        Error err;
        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient cli(ep);
            err = cli.approve_device(args->account_id, args->vault_id, args->device_id);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            auto pg = PgSyncStore::open(
                PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
            if (!err && pg)
                err = pg->approve_device(args->account_id, args->vault_id, args->device_id);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled");
#endif
        }
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"approved", true}, {"device_id", args->device_id}}.dump() << "\n";
        exit_code_out = 0;
    });

    sub_revoke->callback([args, &exit_code_out]() {
        Error err;
        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient cli(ep);
            err = cli.revoke_device(args->account_id, args->vault_id, args->device_id, args->new_epoch);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            auto pg = PgSyncStore::open(
                PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
            if (!err && pg)
                err = pg->revoke_device(args->account_id, args->vault_id, args->device_id, args->new_epoch);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled");
#endif
        }
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"revoked", true}, {"device_id", args->device_id}}.dump() << "\n";
        exit_code_out = 0;
    });

    sub_issue->callback([args, &exit_code_out]() {
        Error err;
        if (!args->server_url.empty()) {
            HttpEndpoint ep{};
            std::string perr;
            if (!parse_http_url(args->server_url, ep, perr)) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument, perr)).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            ep.bearer_token = args->bearer_token;
            HttpSyncClient cli(ep);
            err = cli.issue_device_token(args->account_id, args->vault_id, args->device_id,
                                         args->raw_token, args->expires_ms);
        } else {
#if PM_DATABASE_HAS_POSTGRES
            auto pg = PgSyncStore::open(
                PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
            if (!err && pg)
                err = pg->issue_device_token(args->account_id, args->vault_id, args->device_id,
                                             args->raw_token, args->expires_ms);
#else
            err = Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled");
#endif
        }
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        std::cout << json{{"ok", true}, {"device_id", args->device_id}, {"issued", true}}.dump() << "\n";
        exit_code_out = 0;
    });

    sub_query->callback([args, &exit_code_out]() {
#if PM_DATABASE_HAS_POSTGRES
        Error err;
        auto pg = PgSyncStore::open(
            PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
        std::vector<PgStoredRecordView> rows;
        if (!err && pg)
            err = pg->query_records(args->account_id, args->vault_id, args->collection,
                                    args->limit, args->include_payload, rows);
        if (err) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        json arr = json::array();
        for (const auto& r : rows) {
            json item{
                {"account_id", r.account_id},
                {"vault_id", r.vault_id},
                {"collection", r.collection},
                {"record_id", r.record_id},
                {"parent_id", r.parent_id},
                {"sort_key", r.sort_key},
                {"server_revision", r.server_revision},
                {"key_epoch", r.key_epoch},
                {"action", record_action_name(r.action)},
                {"encoding", record_encoding_name(r.encoding)},
                {"operation_id", r.operation_id},
                {"summary_json", r.summary_json},
                {"updated_ms", r.updated_ms},
            };
            if (args->include_payload) {
                if (r.encoding == RecordEncoding::Plaintext)
                    item["payload"] = as_string(r.wire_payload);
                else
                    item["wire_payload_b64"] = base64_encode(r.wire_payload);
            }
            arr.push_back(std::move(item));
        }
        std::cout << json{{"ok", true}, {"count", rows.size()}, {"records", std::move(arr)}}.dump() << "\n";
        exit_code_out = 0;
#else
        std::cout << error_json(Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled")).dump() << "\n";
        exit_code_out = 1;
#endif
    });

    sub_sync->callback([run_sync_mode]() { run_sync_mode(true, true); });
    sub_push->callback([run_sync_mode]() { run_sync_mode(true, false); });
    sub_pull->callback([run_sync_mode]() { run_sync_mode(false, true); });

    sub_serve->callback([args, &exit_code_out]() {
#if PM_DATABASE_HAS_POSTGRES
        Error err;
        auto pg = PgSyncStore::open(
            PgSyncOptions{.conninfo = resolve_pg_uri(args->pg_uri), .auto_migrate = true}, err);
        if (err || !pg) {
            std::cout << error_json(err).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        SyncServerHealth h{};
        (void)pg->health(h);
        std::shared_ptr<PgSyncStore> pg_shared(std::move(pg));
        HttpServerAuthConfig auth{};
        if (args->require_auth) {
            if (args->admin_token.empty()) {
                std::cout << error_json(Error::make(ErrorCode::InvalidArgument,
                                                    "--require-auth needs --admin-token")).dump() << "\n";
                exit_code_out = 2;
                return;
            }
            auth.require_bearer_auth = true;
            auth.admin_token = args->admin_token;
        }
        PgHttpServer server(pg_shared, auth);
        if (auto e = server.start(args->bind, args->port)) {
            std::cout << error_json(e).dump() << "\n";
            exit_code_out = 1;
            return;
        }
        stop_requested.store(false);
        std::signal(SIGINT, handle_sigint);
        std::signal(SIGTERM, handle_sigint);

        std::cout << json{
            {"ok", true},
            {"event", "listening"},
            {"bind", args->bind},
            {"port", server.bound_port()},
            {"url", "http://" + args->bind + ":" + std::to_string(server.bound_port())},
            {"require_auth", args->require_auth},
            {"health", health_to_json(h)},
        }.dump() << std::endl;

        while (!stop_requested.load())
            std::this_thread::sleep_for(std::chrono::milliseconds(50));

        server.stop();
        exit_code_out = 0;
#else
        std::cout << error_json(Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled")).dump() << "\n";
        exit_code_out = 1;
#endif
    });

    sub_selftest->callback([args, &exit_code_out]() {
#if PM_DATABASE_HAS_POSTGRES
        const std::string uri = resolve_pg_uri(args->pg_uri);
        if (uri.empty()) {
            std::cout << error_json(Error::make(ErrorCode::InvalidArgument,
                                                "provide --pg-uri or set PM_PG_URI / DATABASE_URL")).dump() << "\n";
            exit_code_out = 2;
            return;
        }
        exit_code_out = run_pg_selftest_impl(uri, args->scratch_dir);
#else
        std::cout << error_json(Error::make(ErrorCode::BackendUnavailable, "PostgreSQL libpq support is not compiled")).dump() << "\n";
        exit_code_out = 1;
#endif
    });

    return cmd_pg;
}

} // namespace pm::database::cli
