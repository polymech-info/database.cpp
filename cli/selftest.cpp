#include "commands.hpp"

#include "pm/database/codec.hpp"
#include "pm/database/store.hpp"
#if PM_DATABASE_HAS_SQLITE
#include "pm/database/sqlite_engine.hpp"
#endif

#include <nlohmann/json.hpp>

#include <array>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

namespace pm::database::cli {
namespace {

using json = nlohmann::json;

std::vector<std::uint8_t> as_bytes(std::string_view s) {
    return std::vector<std::uint8_t>(s.begin(), s.end());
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

struct CheckLog {
    json checks = json::array();
    std::size_t failed = 0;

    void check(bool cond, const std::string& name, const std::string& detail = {}) {
        checks.push_back({{"name", name}, {"ok", cond}, {"detail", detail}});
        if (!cond)
            failed++;
    }
};

void run_backend_suite(BackendKind kind,
                       JsonStorageMode json_mode,
                       PayloadLayout layout,
                       const std::filesystem::path& db_path,
                       const std::string& label,
                       CheckLog& log) {
    OpenOptions opts{};
    opts.backend = kind;
    opts.path = db_path;
    opts.json_mode = json_mode;
    opts.payload_layout = layout;
    opts.limits.max_payload_bytes = 64U * 1024U; // 64 KiB cap for fast fail-fast testing

    Error err;
    auto store = open_store(opts, err);
    log.check(!err && store != nullptr, label + ":open_plaintext", err.message);
    if (!store)
        return;

    // 1. Fail-fast structural checks (malformed JSON & payload size limit)
    {
        RecordMeta m{};
        auto bad_json = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "bad-json",
                .operation_id = "op-bad-json",
                .payload_is_json = true,
            },
            as_bytes("{not valid json"),
            m);
        log.check(bad_json.code == ErrorCode::MalformedJson, label + ":reject_malformed_json", bad_json.message);

        std::vector<std::uint8_t> huge(opts.limits.max_payload_bytes + 1, 'a');
        auto too_big = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "huge",
                .operation_id = "op-huge",
                .payload_is_json = false,
            },
            huge,
            m);
        log.check(too_big.code == ErrorCode::PayloadTooLarge, label + ":reject_oversized_payload", too_big.message);
    }

    // 2. Plaintext CRUD + metadata-first query + JSON filter + incremental BLOB slice
    {
        const auto p1 = as_bytes(R"({"role":"user","kind":"prompt","text":"hello world slice target"})");
        RecordMeta m1{};
        auto e1 = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "t1",
                .parent_id = "s1",
                .sort_key = 10,
                .operation_id = "op-t1",
                .summary_json = R"({"kind":"prompt","tokens":4})",
            },
            p1,
            m1);
        log.check(!e1 && m1.local_revision == 1 && m1.encoding == RecordEncoding::Plaintext,
                  label + ":put_plaintext", e1.message);

        Record meta_only{};
        auto eg0 = store->get_record("acct-a", "v1", "t1", false, meta_only);
        log.check(!eg0 && meta_only.payload.empty() && meta_only.meta.payload_bytes == p1.size(),
                  label + ":get_metadata_only", eg0.message);

        Record full{};
        auto eg1 = store->get_record("acct-a", "v1", "t1", true, full);
        log.check(!eg1 && !full.payload.empty(), label + ":get_full_payload", eg1.message);

        // Incremental BLOB slice check (allowed on raw text, rejected on JSONB)
        std::array<std::uint8_t, 12> slice_buf{};
        std::size_t nread = 0;
        auto esl = store->read_payload_slice("acct-a", "v1", "t1", 39, slice_buf, nread);
        if (kind == BackendKind::Sqlite && json_mode == JsonStorageMode::Jsonb) {
            log.check(esl.code == ErrorCode::InvalidArgument, label + ":slice_rejects_jsonb", esl.message);
        } else {
            const std::string got(reinterpret_cast<const char*>(slice_buf.data()), nread);
            log.check(!esl && got == "hello world ", label + ":incremental_blob_slice", got);
        }

        std::vector<Record> filtered;
        auto eq = store->query_records(
            QueryOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .json_path = "$.kind",
                .json_equals = "prompt",
                .filter_on_payload = true,
            },
            filtered);
        log.check(!eq && filtered.size() == 1 && filtered[0].meta.record_id == "t1",
                  label + ":json_extract_filter", eq.message);

        // Duplicate operation_id must fail fast
        RecordMeta dup_m{};
        auto dup_e = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "t2",
                .operation_id = "op-t1",
            },
            p1,
            dup_m);
        log.check(dup_e.code == ErrorCode::AlreadyExists, label + ":reject_duplicate_op_id", dup_e.message);
    }

    // 2b. Atomic put_batch + rollback on mid-batch error
    {
        const auto bp1 = as_bytes(R"({"batch":1})");
        const auto bp2 = as_bytes("{bad json in batch");
        std::vector<BatchPutItem> bad_batch = {
            BatchPutItem{
                .options = PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "batch",
                    .record_id = "b-rollback",
                    .operation_id = "op-b-rollback",
                },
                .payload = bp1,
            },
            BatchPutItem{
                .options = PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "batch",
                    .record_id = "b-bad",
                    .operation_id = "op-b-bad",
                },
                .payload = bp2,
            },
        };
        std::vector<RecordMeta> bmetas;
        auto ebad = store->put_batch(bad_batch, bmetas);
        Record ghost{};
        auto eg = store->get_record("acct-a", "v1", "b-rollback", false, ghost);
        log.check(ebad.code == ErrorCode::MalformedJson && eg.code == ErrorCode::NotFound,
                  label + ":put_batch_rolls_back_atomically", ebad.message);

        const auto okp1 = as_bytes(R"({"batch":10})");
        const auto okp2 = as_bytes(R"({"batch":20})");
        std::vector<BatchPutItem> good_batch = {
            BatchPutItem{
                .options = PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "batch",
                    .record_id = "b-ok-1",
                    .sort_key = 1,
                    .operation_id = "op-b-ok-1",
                    .queue_sync = false,
                },
                .payload = okp1,
            },
            BatchPutItem{
                .options = PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "batch",
                    .record_id = "b-ok-2",
                    .sort_key = 2,
                    .operation_id = "op-b-ok-2",
                    .queue_sync = false,
                },
                .payload = okp2,
            },
        };
        auto eok = store->put_batch(good_batch, bmetas);
        log.check(!eok && bmetas.size() == 2, label + ":put_batch_commits_all", eok.message);
    }

    // 3. Outbox ack clears only matched op and NEVER advances pull cursor
    {
        std::vector<OutboxEntry> ob;
        auto eo = store->pending_outbox("acct-a", "v1", 10, ob);
        log.check(!eo && ob.size() == 1 && ob[0].operation_id == "op-t1", label + ":outbox_has_op", eo.message);

        auto ea = store->ack_outbox("acct-a", "v1", "op-t1", 5);
        std::uint64_t cursor = 99;
        auto ec = store->get_cursor("acct-a", "v1", cursor);
        Record rec{};
        auto eg = store->get_record("acct-a", "v1", "t1", false, rec);
        log.check(!ea && !ec && !eg && cursor == 0 && rec.meta.server_revision == 5,
                  label + ":ack_keeps_cursor_zero", ea.message);

        // Stale base_revision conflict check
        RecordMeta cm{};
        auto conflict = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "t1",
                .operation_id = "op-t1-stale",
                .expected_base_revision = 4,
            },
            as_bytes(R"({"role":"user","text":"stale"})"),
            cm);
        log.check(conflict.code == ErrorCode::Conflict, label + ":reject_stale_base_rev", conflict.message);
    }

    // 4. Atomic pull page + crash rollback leaves cursor and records untouched
    {
        std::vector<RemoteChange> page = {
            RemoteChange{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "remote-1",
                .parent_id = "s1",
                .sort_key = 20,
                .operation_id = "rop-1",
                .server_revision = 6,
                .cursor = 11,
                .action = RecordAction::Upsert,
                .encoding = RecordEncoding::Plaintext,
                .payload_is_json = true,
                .summary_json = R"({"kind":"reply"})",
                .wire_payload = as_bytes(R"({"role":"assistant","text":"remote reply 1"})"),
                .updated_ms = 1000,
            },
            RemoteChange{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "remote-2",
                .parent_id = "s1",
                .sort_key = 30,
                .operation_id = "rop-2",
                .server_revision = 7,
                .cursor = 12,
                .action = RecordAction::Upsert,
                .encoding = RecordEncoding::Plaintext,
                .payload_is_json = true,
                .summary_json = R"({"kind":"reply"})",
                .wire_payload = as_bytes(R"({"role":"assistant","text":"remote reply 2"})"),
                .updated_ms = 1001,
            },
        };

        store->set_fault_point(FaultPoint::MidPullBatch);
        PullPageResult pr{};
        auto ef = store->apply_pull_page("acct-a", "v1", page, 12, false, true, pr);
        std::uint64_t cursor_after_fault = 99;
        (void)store->get_cursor("acct-a", "v1", cursor_after_fault);
        Record ghost{};
        auto eg = store->get_record("acct-a", "v1", "remote-1", false, ghost);
        log.check(ef.code == ErrorCode::InjectedFault && cursor_after_fault == 0 && eg.code == ErrorCode::NotFound,
                  label + ":mid_pull_fault_rolls_back", ef.message);

        // Retry cleanly: succeeds and does NOT re-enqueue into outbox
        auto okp = store->apply_pull_page("acct-a", "v1", page, 12, false, true, pr);
        std::uint64_t cursor_after_ok = 0;
        (void)store->get_cursor("acct-a", "v1", cursor_after_ok);
        std::vector<OutboxEntry> ob_after_pull;
        (void)store->pending_outbox("acct-a", "v1", 10, ob_after_pull);
        log.check(!okp && pr.applied == 2 && cursor_after_ok == 12 && ob_after_pull.empty(),
                  label + ":pull_applies_without_outbox_echo", okp.message);
    }

    // 5. Tombstone non-resurrection (local and remote)
    {
        RecordMeta dm{};
        auto ed = store->delete_record(
            DeleteOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "remote-1",
                .operation_id = "del-remote-1",
                .expected_base_revision = 6,
            },
            dm);
        log.check(!ed && dm.action == RecordAction::Tombstone, label + ":delete_tombstone", ed.message);

        RecordMeta rm{};
        auto revive = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "remote-1",
                .operation_id = "revive-1",
            },
            as_bytes(R"({"text":"zombie"})"),
            rm);
        log.check(revive.code == ErrorCode::Tombstoned, label + ":local_reject_resurrect", revive.message);

        RemoteChange stale_remote{
            .account_id = "acct-a",
            .vault_id = "v1",
            .collection = "turn",
            .record_id = "remote-1",
            .operation_id = "stale-rop",
            .server_revision = 8,
            .cursor = 13,
            .action = RecordAction::Upsert,
            .encoding = RecordEncoding::Plaintext,
            .payload_is_json = true,
            .wire_payload = as_bytes(R"({"text":"delayed remote zombie"})"),
            .updated_ms = 2000,
        };
        PullPageResult pr{};
        auto ep = store->apply_pull_page("acct-a", "v1", std::span(&stale_remote, 1), 13, false, true, pr);
        log.check(!ep && pr.rejected_tombstoned == 1 && pr.applied == 0,
                  label + ":remote_reject_resurrect", ep.message);
    }

    // 6. Account A / B isolation
    {
        Record rec_b{};
        auto eb = store->get_record("acct-b", "v1", "t1", false, rec_b);
        log.check(eb.code == ErrorCode::NotFound, label + ":account_isolation_read", eb.message);

        RemoteChange cross{
            .account_id = "acct-b",
            .vault_id = "v1",
            .collection = "turn",
            .record_id = "leak",
            .operation_id = "cross-op",
            .server_revision = 1,
            .cursor = 14,
            .action = RecordAction::Upsert,
            .encoding = RecordEncoding::Plaintext,
            .payload_is_json = true,
            .wire_payload = as_bytes(R"({"text":"cross"})"),
        };
        PullPageResult pr{};
        auto ex = store->apply_pull_page("acct-a", "v1", std::span(&cross, 1), 14, false, true, pr);
        log.check(ex.code == ErrorCode::AccountScopeMismatch, label + ":account_isolation_pull", ex.message);
    }

    // 7. Opt-in encryption fail-closed checks
    {
        RecordMeta em{};
        auto no_codec = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "enc-fail",
                .operation_id = "op-enc-fail",
                .encrypt = true,
            },
            as_bytes(R"({"secret":"SYNTH_MARKER_42"})"),
            em);
        log.check(no_codec.code == ErrorCode::EncryptionRequired,
                  label + ":encrypt_without_codec_fails_closed", no_codec.message);
    }

    // 8. Opt-in keyed codec: zero marker in outbox, round-trip ok, wrong key fails closed
    {
        const std::string marker = "SYNTH_SECRET_MARKER_991";
        auto enc_path = db_path;
        if (!enc_path.empty() && enc_path != ":memory:")
            enc_path += ".enc.db";

        OpenOptions enc_opts = opts;
        enc_opts.path = enc_path;

        auto key_a = make_test_keyed_codec("user-key-alpha");
        Error e_open;
        auto enc_store = open_store(enc_opts, key_a, e_open);
        log.check(!e_open && enc_store != nullptr, label + ":open_with_optin_codec", e_open.message);
        if (enc_store) {
            RecordMeta em{};
            auto ep = enc_store->put_record(
                PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "turn",
                    .record_id = "sec-1",
                    .operation_id = "op-sec-1",
                    .key_epoch = 1,
                    .encrypt = true,
                },
                as_bytes(R"({"secret":")" + marker + R"("})"),
                em);
            std::vector<OutboxEntry> ob;
            (void)enc_store->pending_outbox("acct-a", "v1", 10, ob);
            const bool leaked = !ob.empty() && contains_marker(ob[0].wire_payload, marker);
            const std::vector<std::uint8_t> sec_v1_wire = ob.empty() ? std::vector<std::uint8_t>{}
                                                                     : ob[0].wire_payload;
            Record read_back{};
            auto er = enc_store->get_record("acct-a", "v1", "sec-1", true, read_back);
            const bool decoded_ok = !er && contains_marker(read_back.payload, marker);
            log.check(!ep && !ob.empty() && !leaked && decoded_ok,
                      label + ":encrypted_roundtrip_no_outbox_leak", ep.message);

            // Overwrite encrypted record before ack: op-sec-1 must preserve exact original wire bytes
            const std::string marker2 = "SYNTH_SECRET_MARKER_992";
            auto ep2 = enc_store->put_record(
                PutOptions{
                    .account_id = "acct-a",
                    .vault_id = "v1",
                    .collection = "turn",
                    .record_id = "sec-1",
                    .operation_id = "op-sec-2",
                    .key_epoch = 1,
                    .encrypt = true,
                },
                as_bytes(R"({"secret":")" + marker2 + R"("})"),
                em);
            std::vector<OutboxEntry> ob2;
            (void)enc_store->pending_outbox("acct-a", "v1", 10, ob2);
            const bool cow_enc_ok = !ep2 && ob2.size() == 2 &&
                                    ob2[0].operation_id == "op-sec-1" &&
                                    ob2[0].wire_payload == sec_v1_wire &&
                                    ob2[1].operation_id == "op-sec-2" &&
                                    ob2[1].wire_payload != sec_v1_wire &&
                                    !contains_marker(ob2[1].wire_payload, marker2);
            log.check(cow_enc_ok, label + ":encrypted_outbox_copy_on_overwrite", ep2.message);

            auto ea1 = enc_store->ack_outbox("acct-a", "v1", "op-sec-1", 1);
            std::vector<OutboxEntry> ob_reseal;
            (void)enc_store->pending_outbox("acct-a", "v1", 10, ob_reseal);
            Record resealed{};
            auto er_reseal = enc_store->get_record("acct-a", "v1", "sec-1", true, resealed);
            const bool reseal_ok = !ea1 && ob_reseal.size() == 1 &&
                                   ob_reseal[0].operation_id == "op-sec-2" &&
                                   ob_reseal[0].base_revision == 1 &&
                                   !er_reseal && contains_marker(resealed.payload, marker2);
            log.check(reseal_ok, label + ":encrypted_consecutive_ack_reseals_remaining", ea1.message);

            // Slice read on encrypted record must fail closed
            std::array<std::uint8_t, 8> enc_slice{};
            std::size_t enc_n = 0;
            auto esl = enc_store->read_payload_slice("acct-a", "v1", "sec-1", 0, enc_slice, enc_n);
            log.check(esl.code == ErrorCode::EncryptionRequired, label + ":slice_rejects_encrypted", esl.message);

            if (kind == BackendKind::Sqlite && !enc_path.empty() && enc_path != ":memory:") {
                enc_store.reset();

                Error e_wrong;
                auto wrong_store = open_store(enc_opts, make_test_keyed_codec("wrong-key"), e_wrong);
                Record wrong_rec{};
                auto ew = wrong_store ? wrong_store->get_record("acct-a", "v1", "sec-1", true, wrong_rec)
                                      : e_wrong;
                log.check(ew.code == ErrorCode::DecryptionFailed, label + ":wrong_key_fails_closed", ew.message);

                Error e_none;
                auto plain_store = open_store(enc_opts, make_passthrough_codec(), e_none);
                Record plain_rec{};
                auto en = plain_store ? plain_store->get_record("acct-a", "v1", "sec-1", true, plain_rec)
                                      : e_none;
                log.check(en.code == ErrorCode::EncryptionRequired, label + ":missing_key_fails_closed", en.message);
            }
        }
    }

    // 9. SQLite-specific EXPLAIN QUERY PLAN check
    if (kind == BackendKind::Sqlite) {
        std::vector<QueryPlanRow> plan;
        auto ex = store->explain_query(
            QueryOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .limit = 20,
                .newest_first = true,
            },
            plan);
        bool uses_index = false;
        for (const auto& row : plan) {
            if (row.detail.find("idx_records_scope_collection_sort") != std::string::npos)
                uses_index = true;
        }
        log.check(!ex && uses_index, label + ":explain_uses_collection_sort_index",
                  plan.empty() ? "empty plan" : plan[0].detail);
    }

    // 10. Outbox copy-on-overwrite references (zero duplication + detach on update/delete/pull)
    {
        const std::string cow_acct = "acct-cow";
        const std::string cow_vault = "v-cow";
        const auto v1_bytes = as_bytes(R"({"ver":1,"body":"alpha-original-payload"})");
        const auto v2_bytes = as_bytes(R"({"ver":2,"body":"beta-updated-payload"})");
        const auto local_pull_bytes = as_bytes(R"({"ver":1,"body":"local-unacked-before-pull"})");
        const auto remote_pull_bytes = as_bytes(R"({"ver":2,"body":"remote-server-overwrite"})");

        RecordMeta m{};
        auto e1 = store->put_record(
            PutOptions{
                .account_id = cow_acct,
                .vault_id = cow_vault,
                .collection = "doc",
                .record_id = "cow-1",
                .operation_id = "op-cow-1",
            },
            v1_bytes, m);

        std::vector<OutboxEntry> ob1;
        auto eo1 = store->pending_outbox(cow_acct, cow_vault, 20, ob1);
        log.check(!e1 && !eo1 && ob1.size() == 1 && ob1[0].wire_payload == v1_bytes,
                  label + ":outbox_ref_resolves_v1", e1.message);

#if PM_DATABASE_HAS_SQLITE
        if (kind == BackendKind::Sqlite && !db_path.empty() && db_path != ":memory:") {
            Error ero;
            auto ro = sqlite::Connection::open(
                sqlite::ConnectionOptions{.path = db_path, .read_only = true}, ero);
            Error es;
            auto st = sqlite::Statement::prepare(
                ro,
                "SELECT payload_inline, length(wire_payload) FROM outbox WHERE operation_id='op-cow-1';",
                es);
            bool zero_dup = false;
            if (!ero && !es && st.step(es))
                zero_dup = (st.column_int(0) == 0 && st.column_int64(1) == 0);
            log.check(zero_dup, label + ":outbox_ref_zero_inline_bytes",
                      ero ? ero.message : es.message);
        }
#endif

        // Overwrite before ack -> op-cow-1 must detach v1, op-cow-2 references v2
        auto e2 = store->put_record(
            PutOptions{
                .account_id = cow_acct,
                .vault_id = cow_vault,
                .collection = "doc",
                .record_id = "cow-1",
                .operation_id = "op-cow-2",
            },
            v2_bytes, m);
        std::vector<OutboxEntry> ob2;
        auto eo2 = store->pending_outbox(cow_acct, cow_vault, 20, ob2);
        log.check(!e2 && !eo2 && ob2.size() == 2 &&
                      ob2[0].operation_id == "op-cow-1" && ob2[0].wire_payload == v1_bytes &&
                      ob2[1].operation_id == "op-cow-2" && ob2[1].wire_payload == v2_bytes,
                  label + ":outbox_cow_preserves_v1_on_overwrite", e2.message);

        // Delete before ack -> op-cow-2 must detach v2, op-cow-3 is tombstone
        auto e3 = store->delete_record(
            DeleteOptions{
                .account_id = cow_acct,
                .vault_id = cow_vault,
                .collection = "doc",
                .record_id = "cow-1",
                .operation_id = "op-cow-3",
            },
            m);
        std::vector<OutboxEntry> ob3;
        auto eo3 = store->pending_outbox(cow_acct, cow_vault, 20, ob3);
        log.check(!e3 && !eo3 && ob3.size() == 3 &&
                      ob3[0].wire_payload == v1_bytes &&
                      ob3[1].wire_payload == v2_bytes &&
                      ob3[2].action == RecordAction::Tombstone,
                  label + ":outbox_cow_preserves_v2_on_delete", e3.message);

        // Pull overwrite before ack -> unacked local op must keep local bytes, not remote bytes
        auto ep_loc = store->put_record(
            PutOptions{
                .account_id = cow_acct,
                .vault_id = cow_vault,
                .collection = "doc",
                .record_id = "cow-pull",
                .operation_id = "op-cow-pull-local",
            },
            local_pull_bytes, m);
        RemoteChange remote{
            .account_id = cow_acct,
            .vault_id = cow_vault,
            .collection = "doc",
            .record_id = "cow-pull",
            .operation_id = "op-cow-pull-remote",
            .server_revision = 2,
            .action = RecordAction::Upsert,
            .encoding = RecordEncoding::Plaintext,
            .payload_is_json = true,
            .wire_payload = remote_pull_bytes,
            .updated_ms = 2000,
        };
        PullPageResult pr{};
        auto ep_rem = store->apply_pull_page(cow_acct, cow_vault, std::span(&remote, 1), 1, false, true, pr);
        std::vector<OutboxEntry> ob4;
        auto eo4 = store->pending_outbox(cow_acct, cow_vault, 20, ob4);
        bool pull_preserved = false;
        for (const auto& entry : ob4) {
            if (entry.operation_id == "op-cow-pull-local")
                pull_preserved = (entry.wire_payload == local_pull_bytes);
        }
        log.check(!ep_loc && !ep_rem && !eo4 && pr.applied == 1 && pull_preserved,
                  label + ":outbox_cow_preserves_local_on_pull", ep_rem.message);
    }

    // 11. Outbox metadata snapshot survives a later overwrite of the live record
    {
        RecordMeta mm{};
        auto e1 = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "meta-snap",
                .parent_id = "session-a",
                .sort_key = 7,
                .operation_id = "op-meta-1",
                .summary_json = R"({"title":"first"})",
            },
            as_bytes(R"({"v":1})"),
            mm);
        auto e2 = store->put_record(
            PutOptions{
                .account_id = "acct-a",
                .vault_id = "v1",
                .collection = "turn",
                .record_id = "meta-snap",
                .parent_id = "session-b",
                .sort_key = 99,
                .operation_id = "op-meta-2",
                .summary_json = R"({"title":"second"})",
            },
            as_bytes(R"({"v":2})"),
            mm);
        std::vector<OutboxEntry> ob;
        auto eo = store->pending_outbox("acct-a", "v1", 50, ob);
        const OutboxEntry* first = nullptr;
        for (const auto& entry : ob) {
            if (entry.operation_id == "op-meta-1")
                first = &entry;
        }
        log.check(!e1 && !e2 && !eo && first && first->parent_id == "session-a" &&
                      first->sort_key == 7 && first->summary_json == R"({"title":"first"})",
                  label + ":outbox_snapshots_metadata_at_enqueue", eo.message);
    }

    // 12. Snapshot bootstrap must not persist the cursor until the last page
    {
        RemoteChange snap_row{
            .account_id = "acct-a",
            .vault_id = "v1",
            .collection = "turn",
            .record_id = "snap-partial",
            .operation_id = "op-snap-partial",
            .server_revision = 1,
            .cursor = 40,
            .action = RecordAction::Upsert,
            .encoding = RecordEncoding::Plaintext,
            .payload_is_json = true,
            .wire_payload = as_bytes(R"({"snap":true})"),
            .updated_ms = 3000,
        };
        PullPageResult pr{};
        auto ep = store->apply_pull_page("acct-a", "v1", std::span(&snap_row, 1), 40, true, false, pr);
        std::uint64_t cursor = 99;
        (void)store->get_cursor("acct-a", "v1", cursor);
        Record got{};
        auto eg = store->get_record("acct-a", "v1", "snap-partial", false, got);
        log.check(!ep && !eg && cursor != 40, label + ":incomplete_snapshot_does_not_persist_cursor", ep.message);

        auto done = store->apply_pull_page("acct-a", "v1", {}, 40, true, true, pr);
        (void)store->get_cursor("acct-a", "v1", cursor);
        log.check(!done && cursor == 40, label + ":completed_snapshot_persists_watermark", done.message);
    }

    // 13. Private-vault require_encryption rejects plaintext writes
    {
        OpenOptions priv = opts;
        priv.require_encryption = true;
        if (!priv.path.empty() && priv.path != ":memory:")
            priv.path += ".priv.db";
        Error e_open;
        auto priv_store = open_store(priv, make_test_keyed_codec("priv-key"), e_open);
        RecordMeta pm{};
        auto denied = priv_store ? priv_store->put_record(
                                       PutOptions{
                                           .account_id = "acct-a",
                                           .vault_id = "v1",
                                           .collection = "turn",
                                           .record_id = "priv-1",
                                           .operation_id = "op-priv-1",
                                       },
                                       as_bytes(R"({"plain":true})"),
                                       pm)
                                 : e_open;
        log.check(denied.code == ErrorCode::EncryptionRequired,
                  label + ":require_encryption_rejects_plaintext", denied.message);
    }
}

} // namespace

int run_selftest(const std::filesystem::path& scratch_dir) {
    CheckLog log;
    std::filesystem::path base = scratch_dir;
    bool cleanup = false;
    if (base.empty()) {
        base = std::filesystem::temp_directory_path() / "pm-database-selftest";
        cleanup = true;
    }
    std::error_code ec;
    std::filesystem::remove_all(base, ec);
    std::filesystem::create_directories(base, ec);

#if PM_DATABASE_HAS_MEMORY
    run_backend_suite(BackendKind::Memory, JsonStorageMode::Text, PayloadLayout::Inline, {}, "memory", log);
#endif
#if PM_DATABASE_HAS_SQLITE
    run_backend_suite(BackendKind::Sqlite, JsonStorageMode::Text, PayloadLayout::Inline,
                      base / "inline-text.db", "sqlite-inline-text", log);
    run_backend_suite(BackendKind::Sqlite, JsonStorageMode::Text, PayloadLayout::SplitTable,
                      base / "split-text.db", "sqlite-split-text", log);
    run_backend_suite(BackendKind::Sqlite, JsonStorageMode::Jsonb, PayloadLayout::SplitTable,
                      base / "split-jsonb.db", "sqlite-split-jsonb", log);
#endif

    if (cleanup)
        std::filesystem::remove_all(base, ec);

    json out = {
        {"ok", log.failed == 0},
        {"schema", "pm.database.selftest.v1"},
        {"passed", log.checks.size() - log.failed},
        {"failed", log.failed},
        {"checks", log.checks},
    };
    std::cout << out.dump() << "\n";
    return log.failed == 0 ? 0 : 1;
}

} // namespace pm::database::cli
