#include "pm/database/sqlite_engine.hpp"
#include "pm/database/store.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <mutex>

namespace pm::database::detail {
namespace {

std::int64_t now_unix_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

constexpr std::array<sqlite::Migration, 5> k_schema_migrations = {{
    {
        1,
        "initial_records_outbox_cursors",
        R"SQL(
        CREATE TABLE IF NOT EXISTS records (
            account_id          TEXT    NOT NULL,
            vault_id            TEXT    NOT NULL,
            record_id           TEXT    NOT NULL,
            collection          TEXT    NOT NULL,
            parent_id           TEXT    NOT NULL DEFAULT '',
            sort_key            INTEGER NOT NULL DEFAULT 0,
            local_revision      INTEGER NOT NULL,
            server_revision     INTEGER NOT NULL DEFAULT 0,
            base_revision       INTEGER NOT NULL DEFAULT 0,
            key_epoch           INTEGER NOT NULL DEFAULT 0,
            action              INTEGER NOT NULL,
            encoding            INTEGER NOT NULL DEFAULT 0,
            payload_is_json     INTEGER NOT NULL DEFAULT 0,
            payload_is_jsonb    INTEGER NOT NULL DEFAULT 0,
            payload_bytes       INTEGER NOT NULL DEFAULT 0,
            last_operation_id   TEXT    NOT NULL DEFAULT '',
            created_ms          INTEGER NOT NULL,
            updated_ms          INTEGER NOT NULL,
            summary_json        TEXT    NOT NULL DEFAULT '',
            payload             BLOB    NOT NULL DEFAULT X'',
            PRIMARY KEY (account_id, vault_id, record_id)
        );

        CREATE INDEX IF NOT EXISTS idx_records_scope_collection_sort
            ON records (account_id, vault_id, collection, sort_key, record_id);

        CREATE INDEX IF NOT EXISTS idx_records_scope_parent_sort
            ON records (account_id, vault_id, parent_id, sort_key, record_id);

        CREATE TABLE IF NOT EXISTS outbox (
            seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
            account_id          TEXT    NOT NULL,
            vault_id            TEXT    NOT NULL,
            operation_id        TEXT    NOT NULL,
            record_id           TEXT    NOT NULL,
            collection          TEXT    NOT NULL,
            base_revision       INTEGER NOT NULL,
            local_revision      INTEGER NOT NULL,
            key_epoch           INTEGER NOT NULL,
            action              INTEGER NOT NULL,
            encoding            INTEGER NOT NULL,
            wire_payload        BLOB    NOT NULL,
            attempts            INTEGER NOT NULL DEFAULT 0,
            created_ms          INTEGER NOT NULL,
            UNIQUE (account_id, vault_id, operation_id)
        );

        CREATE INDEX IF NOT EXISTS idx_outbox_scope_seq
            ON outbox (account_id, vault_id, seq);

        CREATE TABLE IF NOT EXISTS sync_cursors (
            account_id          TEXT    NOT NULL,
            vault_id            TEXT    NOT NULL,
            cursor              INTEGER NOT NULL DEFAULT 0,
            updated_ms          INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (account_id, vault_id)
        );
        )SQL",
    },
    {
        2,
        "split_record_payloads_table",
        R"SQL(
        CREATE TABLE IF NOT EXISTS record_payloads (
            account_id          TEXT    NOT NULL,
            vault_id            TEXT    NOT NULL,
            record_id           TEXT    NOT NULL,
            payload             BLOB    NOT NULL DEFAULT X'',
            PRIMARY KEY (account_id, vault_id, record_id)
        );
        )SQL",
    },
    {
        3,
        "outbox_copy_on_overwrite_refs",
        R"SQL(
        ALTER TABLE outbox ADD COLUMN payload_inline INTEGER NOT NULL DEFAULT 1;
        CREATE INDEX IF NOT EXISTS idx_outbox_scope_record_ref
            ON outbox (account_id, vault_id, record_id)
            WHERE payload_inline = 0;
        )SQL",
    },
    {
        4,
        "outbox_metadata_snapshot",
        R"SQL(
        ALTER TABLE outbox ADD COLUMN parent_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE outbox ADD COLUMN sort_key INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE outbox ADD COLUMN payload_is_json INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE outbox ADD COLUMN summary_json TEXT NOT NULL DEFAULT '';
        )SQL",
    },
    {
        5,
        "sync_snapshot_progress",
        R"SQL(
        CREATE TABLE IF NOT EXISTS sync_snapshots (
            account_id          TEXT    NOT NULL,
            vault_id            TEXT    NOT NULL,
            snapshot_id         TEXT    NOT NULL,
            watermark           INTEGER NOT NULL,
            after_record_id     TEXT    NOT NULL DEFAULT '',
            updated_ms          INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (account_id, vault_id)
        );
        )SQL",
    },
}};

struct ExistingRecordState {
    bool exists = false;
    std::uint64_t local_revision = 0;
    std::uint64_t server_revision = 0;
    RecordAction action = RecordAction::Upsert;
    std::int64_t created_ms = 0;
};

/**
 * Persistent prepared statement cache (`SQLITE_PREPARE_PERSISTENT`) owned by
 * one `SqliteStore` connection. Declared *after* `conn_` so all statements
 * finalize before `sqlite3_close_v2()`.
 */
struct StatementCache {
    sqlite::Statement load_existing;
    sqlite::Statement upsert_inline_raw;
    sqlite::Statement upsert_inline_jsonb;
    sqlite::Statement upsert_meta_split;
    sqlite::Statement upsert_payload_split_raw;
    sqlite::Statement upsert_payload_split_jsonb;
    sqlite::Statement delete_payload_split;
    sqlite::Statement detach_outbox_refs;
    sqlite::Statement insert_outbox;
    sqlite::Statement get_meta;
    sqlite::Statement get_full_inline;
    sqlite::Statement get_full_split;
    sqlite::Statement slice_lookup_inline;
    sqlite::Statement slice_lookup_split;
    sqlite::Statement load_cursor;
    sqlite::Statement upsert_cursor;
    sqlite::Statement load_snapshot;
    sqlite::Statement upsert_snapshot;
    sqlite::Statement delete_snapshot;
    sqlite::Statement ack_select;
    sqlite::Statement ack_delete;
    sqlite::Statement ack_update;
    sqlite::Statement ack_advance_outbox;
};

class SqliteStore final : public RecordStore {
public:
    SqliteStore(OpenOptions opts,
                std::shared_ptr<PayloadCodec> codec,
                sqlite::Connection conn,
                std::uint32_t schema_version)
        : opts_(std::move(opts)),
          codec_(std::move(codec)),
          conn_(std::move(conn)),
          schema_version_(schema_version) {}

    Error init_statements() {
        jsonb_available_ = conn_.probe_jsonb();
        auto prep = [&](sqlite::Statement& slot, std::string_view sql) -> Error {
            Error err;
            slot = sqlite::Statement::prepare_persistent(conn_, sql, err);
            return err;
        };

        if (auto e = prep(stmts_.load_existing,
                          "SELECT local_revision, server_revision, action, created_ms "
                          "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.upsert_inline_raw,
                          "INSERT INTO records ("
                          "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
                          "  local_revision, server_revision, base_revision, key_epoch, action,"
                          "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
                          "  last_operation_id, created_ms, updated_ms, summary_json, payload"
                          ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,0,?14,?15,?16,?17,?18,?19) "
                          "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
                          "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
                          "  local_revision=excluded.local_revision, server_revision=excluded.server_revision,"
                          "  base_revision=excluded.base_revision, key_epoch=excluded.key_epoch, action=excluded.action,"
                          "  encoding=excluded.encoding, payload_is_json=excluded.payload_is_json,"
                          "  payload_is_jsonb=excluded.payload_is_jsonb, payload_bytes=excluded.payload_bytes,"
                          "  last_operation_id=excluded.last_operation_id, updated_ms=excluded.updated_ms,"
                          "  summary_json=excluded.summary_json, payload=excluded.payload;"))
            return e;

        if (jsonb_available_) {
            if (auto e = prep(stmts_.upsert_inline_jsonb,
                              "INSERT INTO records ("
                              "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
                              "  local_revision, server_revision, base_revision, key_epoch, action,"
                              "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
                              "  last_operation_id, created_ms, updated_ms, summary_json, payload"
                              ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,1,?14,?15,?16,?17,?18,jsonb(?19)) "
                              "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
                              "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
                              "  local_revision=excluded.local_revision, server_revision=excluded.server_revision,"
                              "  base_revision=excluded.base_revision, key_epoch=excluded.key_epoch, action=excluded.action,"
                              "  encoding=excluded.encoding, payload_is_json=excluded.payload_is_json,"
                              "  payload_is_jsonb=excluded.payload_is_jsonb, payload_bytes=excluded.payload_bytes,"
                              "  last_operation_id=excluded.last_operation_id, updated_ms=excluded.updated_ms,"
                              "  summary_json=excluded.summary_json, payload=excluded.payload;"))
                return e;

            if (auto e = prep(stmts_.upsert_payload_split_jsonb,
                              "INSERT INTO record_payloads(account_id, vault_id, record_id, payload) "
                              "VALUES(?1, ?2, ?3, jsonb(?4)) "
                              "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET payload=excluded.payload;"))
                return e;
        }

        if (auto e = prep(stmts_.upsert_meta_split,
                          "INSERT INTO records ("
                          "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
                          "  local_revision, server_revision, base_revision, key_epoch, action,"
                          "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
                          "  last_operation_id, created_ms, updated_ms, summary_json, payload"
                          ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,X'') "
                          "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
                          "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
                          "  local_revision=excluded.local_revision, server_revision=excluded.server_revision,"
                          "  base_revision=excluded.base_revision, key_epoch=excluded.key_epoch, action=excluded.action,"
                          "  encoding=excluded.encoding, payload_is_json=excluded.payload_is_json,"
                          "  payload_is_jsonb=excluded.payload_is_jsonb, payload_bytes=excluded.payload_bytes,"
                          "  last_operation_id=excluded.last_operation_id, updated_ms=excluded.updated_ms,"
                          "  summary_json=excluded.summary_json, payload=X'';"))
            return e;

        if (auto e = prep(stmts_.upsert_payload_split_raw,
                          "INSERT INTO record_payloads(account_id, vault_id, record_id, payload) "
                          "VALUES(?1, ?2, ?3, ?4) "
                          "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET payload=excluded.payload;"))
            return e;

        if (auto e = prep(stmts_.delete_payload_split,
                          "DELETE FROM record_payloads WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.detach_outbox_refs,
                          "UPDATE outbox "
                          "SET wire_payload = COALESCE(("
                          "      SELECT CASE WHEN r.payload_is_jsonb = 1"
                          "                  THEN CAST(json(COALESCE(p.payload, r.payload)) AS BLOB)"
                          "                  ELSE COALESCE(p.payload, r.payload, X'') END"
                          "      FROM records r"
                          "      LEFT JOIN record_payloads p"
                          "        ON p.account_id = r.account_id AND p.vault_id = r.vault_id AND p.record_id = r.record_id"
                          "      WHERE r.account_id = outbox.account_id"
                          "        AND r.vault_id   = outbox.vault_id"
                          "        AND r.record_id  = outbox.record_id"
                          "    ), X''),"
                          "    payload_inline = 1 "
                          "WHERE account_id=?1 AND vault_id=?2 AND record_id=?3 AND payload_inline = 0;"))
            return e;

        if (auto e = prep(stmts_.insert_outbox,
                          "INSERT INTO outbox("
                          "  account_id, vault_id, operation_id, record_id, collection,"
                          "  base_revision, local_revision, key_epoch, action, encoding,"
                          "  wire_payload, payload_inline, created_ms,"
                          "  parent_id, sort_key, payload_is_json, summary_json"
                          ") VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17);"))
            return e;

        if (auto e = prep(stmts_.get_meta,
                          "SELECT account_id, vault_id, collection, record_id, parent_id, sort_key,"
                          "       local_revision, server_revision, base_revision, key_epoch, action,"
                          "       encoding, payload_is_json, payload_bytes, created_ms, updated_ms,"
                          "       summary_json, last_operation_id "
                          "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.get_full_inline,
                          "SELECT account_id, vault_id, collection, record_id, parent_id, sort_key,"
                          "       local_revision, server_revision, base_revision, key_epoch, action,"
                          "       encoding, payload_is_json, payload_bytes, created_ms, updated_ms,"
                          "       summary_json, last_operation_id,"
                          "       CASE WHEN payload_is_jsonb = 1 THEN CAST(json(payload) AS BLOB) ELSE payload END "
                          "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.get_full_split,
                          "SELECT r.account_id, r.vault_id, r.collection, r.record_id, r.parent_id, r.sort_key,"
                          "       r.local_revision, r.server_revision, r.base_revision, r.key_epoch, r.action,"
                          "       r.encoding, r.payload_is_json, r.payload_bytes, r.created_ms, r.updated_ms,"
                          "       r.summary_json, r.last_operation_id,"
                          "       CASE WHEN r.payload_is_jsonb = 1"
                          "            THEN CAST(json(COALESCE(p.payload, r.payload)) AS BLOB)"
                          "            ELSE COALESCE(p.payload, r.payload) END "
                          "FROM records r "
                          "LEFT JOIN record_payloads p "
                          "  ON p.account_id = r.account_id AND p.vault_id = r.vault_id AND p.record_id = r.record_id "
                          "WHERE r.account_id=?1 AND r.vault_id=?2 AND r.record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.slice_lookup_inline,
                          "SELECT rowid, encoding, payload_is_jsonb "
                          "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.slice_lookup_split,
                          "SELECT p.rowid, r.encoding, r.payload_is_jsonb "
                          "FROM records r "
                          "JOIN record_payloads p "
                          "  ON p.account_id = r.account_id AND p.vault_id = r.vault_id AND p.record_id = r.record_id "
                          "WHERE r.account_id=?1 AND r.vault_id=?2 AND r.record_id=?3;"))
            return e;

        if (auto e = prep(stmts_.load_cursor,
                          "SELECT cursor FROM sync_cursors WHERE account_id=?1 AND vault_id=?2;"))
            return e;

        if (schema_version_ >= 5) {
            if (auto e = prep(stmts_.load_snapshot,
                              "SELECT snapshot_id, watermark, after_record_id FROM sync_snapshots "
                              "WHERE account_id=?1 AND vault_id=?2;"))
                return e;
        }

        if (opts_.read_only)
            return Error::ok();

        if (auto e = prep(stmts_.upsert_cursor,
                          "INSERT INTO sync_cursors(account_id, vault_id, cursor, updated_ms) "
                          "VALUES(?1, ?2, ?3, ?4) "
                          "ON CONFLICT(account_id, vault_id) DO UPDATE SET cursor=excluded.cursor, updated_ms=excluded.updated_ms;"))
            return e;

        if (schema_version_ >= 5) {
            if (auto e = prep(stmts_.upsert_snapshot,
                              "INSERT INTO sync_snapshots(account_id, vault_id, snapshot_id, watermark, after_record_id, updated_ms) "
                              "VALUES(?1, ?2, ?3, ?4, ?5, ?6) "
                              "ON CONFLICT(account_id, vault_id) DO UPDATE SET "
                              "snapshot_id=excluded.snapshot_id, watermark=excluded.watermark, "
                              "after_record_id=excluded.after_record_id, updated_ms=excluded.updated_ms;"))
                return e;
            if (auto e = prep(stmts_.delete_snapshot,
                              "DELETE FROM sync_snapshots WHERE account_id=?1 AND vault_id=?2;"))
                return e;
        }

        if (auto e = prep(stmts_.ack_select,
                          "SELECT record_id FROM outbox WHERE account_id=?1 AND vault_id=?2 AND operation_id=?3;"))
            return e;

        if (auto e = prep(stmts_.ack_delete,
                          "DELETE FROM outbox WHERE account_id=?1 AND vault_id=?2 AND operation_id=?3;"))
            return e;

        if (auto e = prep(stmts_.ack_update,
                          "UPDATE records SET server_revision = MAX(server_revision, ?1) "
                          "WHERE account_id=?2 AND vault_id=?3 AND record_id=?4;"))
            return e;

        if (auto e = prep(stmts_.ack_advance_outbox,
                          "UPDATE outbox SET base_revision = ?1 "
                          "WHERE account_id=?2 AND vault_id=?3 AND record_id=?4 "
                          "  AND encoding = 0 AND base_revision < ?1;"))
            return e;

        return Error::ok();
    }

    BackendCapabilities capabilities() const override {
        return BackendCapabilities{
            .backend_name = "sqlite",
            .backend_version = sqlite::Connection::lib_version(),
            .persistent = !opts_.path.empty() && opts_.path != ":memory:",
            .transactions = true,
            .json_extract = true,
            .jsonb = jsonb_available_,
            .fts5 = sqlite::Connection::supports_fts5(),
            .explain_query_plan = true,
            .incremental_blob_io = true,
        };
    }

    Error put_record(const PutOptions& opts,
                     std::span<const std::uint8_t> payload,
                     RecordMeta& out) override {
        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;
        if (auto e = put_one_in_tx(opts, payload, out))
            return e;
        return tx.commit();
    }

    Error put_batch(std::span<const BatchPutItem> items,
                    std::vector<RecordMeta>& out) override {
        out.clear();
        if (items.size() > opts_.limits.max_batch_size)
            return Error::make(ErrorCode::InvalidArgument, "batch exceeds max_batch_size");
        if (items.empty())
            return Error::ok();

        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

        out.reserve(items.size());
        for (const auto& item : items) {
            RecordMeta meta{};
            if (auto e = put_one_in_tx(item.options, item.payload, meta)) {
                out.clear();
                return e;
            }
            out.push_back(std::move(meta));
        }
        return tx.commit();
    }

    Error commit_transactions_isolated(
        std::span<const LogicalTransaction> txs,
        std::vector<LogicalTransactionResult>& results_out) override {
        results_out.clear();
        if (txs.empty())
            return Error::ok();
        if (opts_.read_only)
            return Error::make(ErrorCode::InvalidArgument, "cannot write on read-only store");

        std::lock_guard lock(mutex_);
        Error err;
        auto outer = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

        results_out.resize(txs.size());
        const bool use_savepoints = txs.size() > 1;
        for (std::size_t i = 0; i < txs.size(); ++i) {
            const auto& ltx = txs[i];
            if (ltx.puts.empty())
                continue;
            const std::string sp = "sp_" + std::to_string(i);
            if (use_savepoints) {
                if (auto e = conn_.exec("SAVEPOINT " + sp + ";")) {
                    results_out.clear();
                    return e;
                }
            }
            std::vector<RecordMeta> metas;
            metas.reserve(ltx.puts.size());
            Error tx_err = Error::ok();
            for (const auto& op : ltx.puts) {
                RecordMeta meta{};
                if (auto e = put_one_in_tx(op.options, op.payload, meta)) {
                    tx_err = std::move(e);
                    break;
                }
                metas.push_back(std::move(meta));
            }
            if (tx_err) {
                if (use_savepoints) {
                    if (auto e = conn_.exec("ROLLBACK TO SAVEPOINT " + sp + ";")) {
                        results_out.clear();
                        return e;
                    }
                    if (auto e = conn_.exec("RELEASE SAVEPOINT " + sp + ";")) {
                        results_out.clear();
                        return e;
                    }
                    results_out[i].error = std::move(tx_err);
                } else {
                    // Single logical tx in outer transaction: let RAII outer rollback cleanly.
                    results_out[0].error = std::move(tx_err);
                    return Error::ok();
                }
            } else {
                if (use_savepoints) {
                    if (auto e = conn_.exec("RELEASE SAVEPOINT " + sp + ";")) {
                        results_out.clear();
                        return e;
                    }
                }
                results_out[i].metas = std::move(metas);
            }
        }

        if (auto e = outer.commit()) {
            // Never report success when outer COMMIT fails.
            results_out.clear();
            return e;
        }
        return Error::ok();
    }

    Error delete_record(const DeleteOptions& opts, RecordMeta& out) override {
        if (auto e = validate_identifier(opts.account_id, "account_id", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.vault_id, "vault_id", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.collection, "collection", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.record_id, "record_id", opts_.limits.max_id_bytes))
            return e;
        if (opts.queue_sync) {
            if (auto e = validate_identifier(opts.operation_id, "operation_id", opts_.limits.max_id_bytes))
                return e;
        }
        if (opts.encrypt && (!codec_ || !codec_->is_encrypting()))
            return Error::make(ErrorCode::EncryptionRequired, "encrypt=true requires an encrypting PayloadCodec");
        if (opts_.require_encryption && !opts.encrypt)
            return Error::make(ErrorCode::EncryptionRequired, "private vault requires encrypted writes");

        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

        ExistingRecordState cur{};
        if (auto e = load_existing(opts.account_id, opts.vault_id, opts.record_id, cur))
            return e;
        if (!cur.exists)
            return Error::make(ErrorCode::NotFound, "record not found");
        if (opts.expected_base_revision && *opts.expected_base_revision != cur.server_revision)
            return Error::make(ErrorCode::Conflict, "expected_base_revision does not match stored server_revision");

        const std::uint64_t base_rev = opts.expected_base_revision.value_or(cur.server_revision);
        const std::uint64_t next_local_rev = cur.local_revision + 1;
        const std::int64_t ts = opts.now_ms != 0 ? opts.now_ms : now_unix_ms();
        const std::string op_id = opts.operation_id.empty()
                                      ? ("del-" + std::to_string(next_local_rev))
                                      : opts.operation_id;

        std::vector<std::uint8_t> wire;
        const RecordEncoding enc = opts.encrypt ? RecordEncoding::Encrypted : RecordEncoding::Plaintext;
        if (opts.encrypt) {
            const CodecContext ctx{
                .account_id = opts.account_id,
                .vault_id = opts.vault_id,
                .record_id = opts.record_id,
                .operation_id = op_id,
                .key_epoch = opts.key_epoch,
                .action = RecordAction::Tombstone,
                .base_revision = base_rev,
            };
            if (auto e = codec_->seal(ctx, {}, wire))
                return e;
        }

        if (auto e = detach_pending_outbox_refs(opts.account_id, opts.vault_id, opts.record_id))
            return e;

        auto stmt = sqlite::Statement::prepare(
            conn_,
            "UPDATE records SET "
            "  local_revision=?1, base_revision=?2, key_epoch=?3, action=?4,"
            "  encoding=?5, payload_is_json=0, payload_is_jsonb=0, payload_bytes=0,"
            "  last_operation_id=?6, updated_ms=?7, summary_json='', payload=?8 "
            "WHERE account_id=?9 AND vault_id=?10 AND record_id=?11;",
            err);
        if (err)
            return err;
        (void)stmt.bind_int64(1, static_cast<std::int64_t>(next_local_rev));
        (void)stmt.bind_int64(2, static_cast<std::int64_t>(base_rev));
        (void)stmt.bind_int64(3, static_cast<std::int64_t>(opts.key_epoch));
        (void)stmt.bind_int(4, static_cast<int>(RecordAction::Tombstone));
        (void)stmt.bind_int(5, static_cast<int>(enc));
        (void)stmt.bind_text_static(6, op_id);
        (void)stmt.bind_int64(7, ts);
        (void)stmt.bind_blob_static(8, wire);
        (void)stmt.bind_text_static(9, opts.account_id);
        (void)stmt.bind_text_static(10, opts.vault_id);
        (void)stmt.bind_text_static(11, opts.record_id);
        (void)stmt.step(err);
        if (err)
            return err;

        if (opts_.payload_layout == PayloadLayout::SplitTable) {
            sqlite::StatementResetGuard guard(stmts_.delete_payload_split);
            (void)stmts_.delete_payload_split.bind_text_static(1, opts.account_id);
            (void)stmts_.delete_payload_split.bind_text_static(2, opts.vault_id);
            (void)stmts_.delete_payload_split.bind_text_static(3, opts.record_id);
            (void)stmts_.delete_payload_split.step(err);
            if (err)
                return err;
        }

        if (opts.queue_sync) {
            if (auto e = insert_outbox(opts.account_id, opts.vault_id, op_id, opts.record_id,
                                       opts.collection, {}, 0, false, {},
                                       base_rev, next_local_rev, opts.key_epoch,
                                       RecordAction::Tombstone, enc, wire, /*payload_inline=*/true, ts)) {
                return e;
            }
        }

        if (auto e = tx.commit())
            return e;

        out = RecordMeta{
            .account_id = opts.account_id,
            .vault_id = opts.vault_id,
            .collection = opts.collection,
            .record_id = opts.record_id,
            .parent_id = {},
            .sort_key = 0,
            .local_revision = next_local_rev,
            .server_revision = cur.server_revision,
            .base_revision = base_rev,
            .key_epoch = opts.key_epoch,
            .action = RecordAction::Tombstone,
            .encoding = enc,
            .payload_is_json = false,
            .payload_bytes = 0,
            .created_ms = cur.created_ms,
            .updated_ms = ts,
            .summary_json = {},
        };
        return Error::ok();
    }

    Error get_record(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view record_id,
                     bool include_payload,
                     Record& out) override {
        std::lock_guard lock(mutex_);
        const sqlite::Statement& stmt =
            !include_payload
                ? stmts_.get_meta
                : (opts_.payload_layout == PayloadLayout::SplitTable ? stmts_.get_full_split : stmts_.get_full_inline);
        sqlite::StatementResetGuard guard(stmt);
        (void)stmt.bind_text_static(1, account_id);
        (void)stmt.bind_text_static(2, vault_id);
        (void)stmt.bind_text_static(3, record_id);
        Error err;
        if (!stmt.step(err)) {
            if (err)
                return err;
            return Error::make(ErrorCode::NotFound, "record not found");
        }
        return read_record_row(stmt, include_payload, out);
    }

    Error read_payload_slice(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view record_id,
                             std::uint64_t offset,
                             std::span<std::uint8_t> dst,
                             std::size_t& bytes_read_out) override {
        bytes_read_out = 0;
        std::lock_guard lock(mutex_);

        const bool split = (opts_.payload_layout == PayloadLayout::SplitTable);
        const sqlite::Statement& lookup = split ? stmts_.slice_lookup_split : stmts_.slice_lookup_inline;
        std::int64_t rowid = 0;
        RecordEncoding enc = RecordEncoding::Plaintext;
        bool is_jsonb = false;
        {
            sqlite::StatementResetGuard guard(lookup);
            (void)lookup.bind_text_static(1, account_id);
            (void)lookup.bind_text_static(2, vault_id);
            (void)lookup.bind_text_static(3, record_id);
            Error err;
            if (!lookup.step(err)) {
                if (err)
                    return err;
                return Error::make(ErrorCode::NotFound, "record payload not found");
            }
            rowid = lookup.column_int64(0);
            enc = static_cast<RecordEncoding>(lookup.column_int(1));
            is_jsonb = lookup.column_int(2) != 0;
        }

        if (enc != RecordEncoding::Plaintext)
            return Error::make(ErrorCode::EncryptionRequired, "incremental slice read is disallowed on encrypted records");
        if (is_jsonb)
            return Error::make(ErrorCode::InvalidArgument, "incremental slice read requires raw text/blob storage, not JSONB");

        Error err;
        auto blob = sqlite::BlobHandle::open_readonly(
            conn_, split ? "record_payloads" : "records", "payload", rowid, err);
        if (err)
            return err;

        const std::size_t total = blob.size();
        if (offset >= total || dst.empty())
            return Error::ok();

        const std::size_t to_read = std::min<std::size_t>(dst.size(), total - static_cast<std::size_t>(offset));
        if (auto e = blob.read(static_cast<std::size_t>(offset), dst.subspan(0, to_read)))
            return e;
        bytes_read_out = to_read;
        return Error::ok();
    }

    Error query_records(const QueryOptions& opts, std::vector<Record>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        std::string sql;
        std::vector<std::string> text_binds;
        std::vector<std::int64_t> int_binds;
        std::vector<bool> bind_is_int;
        build_query_sql(opts, opts_.payload_layout, false, sql, text_binds, int_binds, bind_is_int);

        Error err;
        auto stmt = sqlite::Statement::prepare(conn_, sql, err);
        if (err)
            return err;
        if (auto e = bind_query_params(stmt, text_binds, int_binds, bind_is_int))
            return e;

        while (stmt.step(err)) {
            Record rec;
            if (auto e = read_record_row(stmt, opts.include_payload, rec))
                return e;
            out.push_back(std::move(rec));
        }
        return err;
    }

    Error pending_outbox(std::string_view account_id,
                         std::string_view vault_id,
                         std::size_t limit,
                         std::vector<OutboxEntry>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        Error err;
        const char* base_sql =
            "SELECT o.seq, o.account_id, o.vault_id, o.operation_id, o.record_id, o.collection,"
            "       o.base_revision, o.local_revision, o.key_epoch, o.action, o.encoding,"
            "       CASE WHEN o.payload_inline = 1 THEN o.wire_payload"
            "            WHEN r.payload_is_jsonb = 1 THEN CAST(json(COALESCE(p.payload, r.payload)) AS BLOB)"
            "            ELSE COALESCE(p.payload, r.payload, X'') END,"
            "       o.attempts, o.created_ms, o.parent_id, o.sort_key, o.payload_is_json, o.summary_json "
            "FROM outbox o "
            "LEFT JOIN records r "
            "  ON o.payload_inline = 0"
            " AND r.account_id = o.account_id AND r.vault_id = o.vault_id AND r.record_id = o.record_id "
            "LEFT JOIN record_payloads p "
            "  ON o.payload_inline = 0"
            " AND p.account_id = o.account_id AND p.vault_id = o.vault_id AND p.record_id = o.record_id "
            "WHERE o.account_id=?1 AND o.vault_id=?2 ORDER BY o.seq ASC";
        const std::string sql = limit == 0
            ? std::string(base_sql) + ";"
            : std::string(base_sql) + " LIMIT ?3;";

        auto stmt = sqlite::Statement::prepare(conn_, sql, err);
        if (err)
            return err;
        (void)stmt.bind_text_static(1, account_id);
        (void)stmt.bind_text_static(2, vault_id);
        if (limit != 0)
            (void)stmt.bind_int64(3, static_cast<std::int64_t>(limit));

        while (stmt.step(err)) {
            out.push_back(OutboxEntry{
                .seq = static_cast<std::uint64_t>(stmt.column_int64(0)),
                .account_id = stmt.column_text(1),
                .vault_id = stmt.column_text(2),
                .operation_id = stmt.column_text(3),
                .record_id = stmt.column_text(4),
                .collection = stmt.column_text(5),
                .parent_id = stmt.column_text(14),
                .sort_key = stmt.column_int64(15),
                .base_revision = static_cast<std::uint64_t>(stmt.column_int64(6)),
                .local_revision = static_cast<std::uint64_t>(stmt.column_int64(7)),
                .key_epoch = static_cast<std::uint32_t>(stmt.column_int64(8)),
                .action = static_cast<RecordAction>(stmt.column_int(9)),
                .encoding = static_cast<RecordEncoding>(stmt.column_int(10)),
                .payload_is_json = stmt.column_int(16) != 0,
                .summary_json = stmt.column_text(17),
                .wire_payload = stmt.column_blob(11),
                .attempts = static_cast<std::uint32_t>(stmt.column_int64(12)),
                .created_ms = stmt.column_int64(13),
            });
        }
        return err;
    }

    Error ack_outbox(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view operation_id,
                     std::uint64_t server_revision) override {
        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

        std::string record_id;
        {
            sqlite::StatementResetGuard guard(stmts_.ack_select);
            (void)stmts_.ack_select.bind_text_static(1, account_id);
            (void)stmts_.ack_select.bind_text_static(2, vault_id);
            (void)stmts_.ack_select.bind_text_static(3, operation_id);
            if (!stmts_.ack_select.step(err)) {
                if (err)
                    return err;
                return Error::make(ErrorCode::NotFound, "outbox operation not found");
            }
            record_id = stmts_.ack_select.column_text(0);
        }

        {
            sqlite::StatementResetGuard guard(stmts_.ack_delete);
            (void)stmts_.ack_delete.bind_text_static(1, account_id);
            (void)stmts_.ack_delete.bind_text_static(2, vault_id);
            (void)stmts_.ack_delete.bind_text_static(3, operation_id);
            (void)stmts_.ack_delete.step(err);
            if (err)
                return err;
        }

        {
            sqlite::StatementResetGuard guard(stmts_.ack_update);
            (void)stmts_.ack_update.bind_int64(1, static_cast<std::int64_t>(server_revision));
            (void)stmts_.ack_update.bind_text_static(2, account_id);
            (void)stmts_.ack_update.bind_text_static(3, vault_id);
            (void)stmts_.ack_update.bind_text_static(4, record_id);
            (void)stmts_.ack_update.step(err);
            if (err)
                return err;
        }

        {
            sqlite::StatementResetGuard guard(stmts_.ack_advance_outbox);
            (void)stmts_.ack_advance_outbox.bind_int64(1, static_cast<std::int64_t>(server_revision));
            (void)stmts_.ack_advance_outbox.bind_text_static(2, account_id);
            (void)stmts_.ack_advance_outbox.bind_text_static(3, vault_id);
            (void)stmts_.ack_advance_outbox.bind_text_static(4, record_id);
            (void)stmts_.ack_advance_outbox.step(err);
            if (err)
                return err;
        }

        if (auto e = reseal_encrypted_outbox_after_ack(account_id, vault_id, record_id, server_revision))
            return e;

        return tx.commit();
    }

    Error get_cursor(std::string_view account_id,
                     std::string_view vault_id,
                     std::uint64_t& cursor_out) override {
        cursor_out = 0;
        std::lock_guard lock(mutex_);
        return load_cursor_locked(account_id, vault_id, cursor_out);
    }

    Error get_snapshot_progress(std::string_view account_id,
                                std::string_view vault_id,
                                SnapshotCursor& cursor_out,
                                bool& found_out) override {
        cursor_out = {};
        found_out = false;
        if (schema_version_ < 5 || !stmts_.load_snapshot.valid())
            return Error::ok();
        std::lock_guard lock(mutex_);
        sqlite::StatementResetGuard guard(stmts_.load_snapshot);
        (void)stmts_.load_snapshot.bind_text_static(1, account_id);
        (void)stmts_.load_snapshot.bind_text_static(2, vault_id);
        Error err;
        if (stmts_.load_snapshot.step(err)) {
            found_out = true;
            cursor_out.snapshot_id = stmts_.load_snapshot.column_text(0);
            cursor_out.watermark = static_cast<std::uint64_t>(stmts_.load_snapshot.column_int64(1));
            cursor_out.after_record_id = stmts_.load_snapshot.column_text(2);
        }
        return err;
    }

    Error save_snapshot_progress(std::string_view account_id,
                                 std::string_view vault_id,
                                 const SnapshotCursor& cursor) override {
        if (opts_.read_only)
            return Error::make(ErrorCode::InvalidArgument, "read-only store cannot save snapshot progress");
        std::lock_guard lock(mutex_);
        sqlite::StatementResetGuard guard(stmts_.upsert_snapshot);
        (void)stmts_.upsert_snapshot.bind_text_static(1, account_id);
        (void)stmts_.upsert_snapshot.bind_text_static(2, vault_id);
        (void)stmts_.upsert_snapshot.bind_text_static(3, cursor.snapshot_id);
        (void)stmts_.upsert_snapshot.bind_int64(4, static_cast<std::int64_t>(cursor.watermark));
        (void)stmts_.upsert_snapshot.bind_text_static(5, cursor.after_record_id);
        (void)stmts_.upsert_snapshot.bind_int64(6, now_unix_ms());
        Error err;
        (void)stmts_.upsert_snapshot.step(err);
        return err;
    }

    Error clear_snapshot_progress(std::string_view account_id,
                                  std::string_view vault_id) override {
        if (opts_.read_only)
            return Error::make(ErrorCode::InvalidArgument, "read-only store cannot clear snapshot progress");
        std::lock_guard lock(mutex_);
        sqlite::StatementResetGuard guard(stmts_.delete_snapshot);
        (void)stmts_.delete_snapshot.bind_text_static(1, account_id);
        (void)stmts_.delete_snapshot.bind_text_static(2, vault_id);
        Error err;
        (void)stmts_.delete_snapshot.step(err);
        return err;
    }

    Error apply_pull_page(std::string_view account_id,
                          std::string_view vault_id,
                          std::span<const RemoteChange> changes,
                          std::uint64_t next_cursor,
                          bool is_snapshot_bootstrap,
                          bool persist_cursor,
                          PullPageResult& out) override {
        out = {};
        if (changes.size() > opts_.limits.max_batch_size)
            return Error::make(ErrorCode::InvalidArgument, "pull page exceeds max_batch_size");

        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

        std::uint64_t current_cursor = 0;
        if (auto e = load_cursor_locked(account_id, vault_id, current_cursor))
            return e;
        if (!is_snapshot_bootstrap && persist_cursor && next_cursor < current_cursor)
            return Error::make(ErrorCode::Conflict, "pull cursor regression detected");

        PullPageResult staged{};
        staged.new_cursor = next_cursor;

        for (std::size_t idx = 0; idx < changes.size(); ++idx) {
            const auto& ch = changes[idx];
            if (ch.account_id != account_id || ch.vault_id != vault_id)
                return Error::make(ErrorCode::AccountScopeMismatch, "remote change crosses account or vault boundary");
            if (ch.wire_payload.size() > opts_.limits.max_wire_bytes())
                return Error::make(ErrorCode::PayloadTooLarge, "remote payload exceeds max_wire_bytes");

            std::vector<std::uint8_t> verified_plain;
            std::span<const std::uint8_t> plain_span = ch.wire_payload;
            if (ch.encoding == RecordEncoding::Encrypted) {
                if (!codec_ || !codec_->is_encrypting())
                    return Error::make(ErrorCode::EncryptionRequired, "cannot pull encrypted record without encrypting codec");
                const CodecContext ctx{
                    .account_id = ch.account_id,
                    .vault_id = ch.vault_id,
                    .record_id = ch.record_id,
                    .operation_id = ch.operation_id,
                    .key_epoch = ch.key_epoch,
                    .action = ch.action,
                    .base_revision = ch.server_revision > 0 ? ch.server_revision - 1 : 0,
                };
                if (auto e = codec_->open(ctx, ch.wire_payload, verified_plain))
                    return e;
                plain_span = verified_plain;
            }

            if (ch.action == RecordAction::Upsert && opts_.strict_json && ch.payload_is_json) {
                if (auto e = validate_json_utf8(plain_span, "remote payload"))
                    return e;
            }

            ExistingRecordState cur{};
            if (auto e = load_existing(ch.account_id, ch.vault_id, ch.record_id, cur))
                return e;

            if (cur.exists) {
                if (cur.action == RecordAction::Tombstone && ch.action == RecordAction::Upsert) {
                    staged.rejected_tombstoned++;
                    continue;
                }
                if (cur.server_revision >= ch.server_revision && ch.server_revision > 0) {
                    staged.skipped_stale++;
                    continue;
                }
            }

            const bool is_tombstone = (ch.action == RecordAction::Tombstone);
            const bool store_as_jsonb = (!is_tombstone) && (ch.encoding == RecordEncoding::Plaintext) &&
                                        ch.payload_is_json &&
                                        (opts_.json_mode == JsonStorageMode::Jsonb) &&
                                        jsonb_available_;
            const std::uint64_t next_local_rev = cur.exists ? (cur.local_revision + 1) : 1;
            const std::uint64_t base_rev = ch.server_revision > 0 ? ch.server_revision - 1 : 0;
            const std::int64_t created_ms = cur.exists ? cur.created_ms : ch.updated_ms;

            if (cur.exists) {
                if (auto e = detach_pending_outbox_refs(ch.account_id, ch.vault_id, ch.record_id))
                    return e;
            }

            if (auto e = write_record_row(ch.account_id, ch.vault_id, ch.record_id, ch.collection,
                                          ch.parent_id, ch.sort_key, next_local_rev, ch.server_revision,
                                          base_rev, ch.key_epoch, ch.action, ch.encoding,
                                          (!is_tombstone && ch.payload_is_json), store_as_jsonb,
                                          plain_span.size(), ch.operation_id, created_ms, ch.updated_ms,
                                          is_tombstone ? std::string_view{} : std::string_view(ch.summary_json),
                                          ch.wire_payload)) {
                return e;
            }

            staged.applied++;
            if (fault_ == FaultPoint::MidPullBatch && idx == 0) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault mid pull batch");
            }
        }

        if (persist_cursor) {
            sqlite::StatementResetGuard guard(stmts_.upsert_cursor);
            (void)stmts_.upsert_cursor.bind_text_static(1, account_id);
            (void)stmts_.upsert_cursor.bind_text_static(2, vault_id);
            (void)stmts_.upsert_cursor.bind_int64(3, static_cast<std::int64_t>(next_cursor));
            (void)stmts_.upsert_cursor.bind_int64(4, now_unix_ms());
            (void)stmts_.upsert_cursor.step(err);
            if (err)
                return err;
        }

        if (fault_ == FaultPoint::BeforePullCommit) {
            fault_ = FaultPoint::None;
            return Error::make(ErrorCode::InjectedFault, "injected fault before pull commit");
        }

        if (auto e = tx.commit())
            return e;
        out = staged;
        return Error::ok();
    }

    Error explain_query(const QueryOptions& opts, std::vector<QueryPlanRow>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        std::string sql;
        std::vector<std::string> text_binds;
        std::vector<std::int64_t> int_binds;
        std::vector<bool> bind_is_int;
        build_query_sql(opts, opts_.payload_layout, true, sql, text_binds, int_binds, bind_is_int);

        Error err;
        auto stmt = sqlite::Statement::prepare(conn_, sql, err);
        if (err)
            return err;
        if (auto e = bind_query_params(stmt, text_binds, int_binds, bind_is_int))
            return e;

        while (stmt.step(err)) {
            out.push_back(QueryPlanRow{
                .id = stmt.column_int(0),
                .parent = stmt.column_int(1),
                .detail = stmt.column_text(3),
            });
        }
        return err;
    }

    Error checkpoint() override {
        std::lock_guard lock(mutex_);
        return conn_.checkpoint_wal(CheckpointMode::Truncate);
    }

    Error checkpoint_passive() override {
        std::lock_guard lock(mutex_);
        return conn_.checkpoint_wal(CheckpointMode::Passive);
    }

    Error health(HealthReport& out) override {
        std::lock_guard lock(mutex_);
        std::string journal_mode;
        std::string synchronous;
        (void)conn_.pragma_text("PRAGMA journal_mode;", journal_mode);
        std::int64_t sync_level = 0;
        if (!conn_.pragma_int64("PRAGMA synchronous;", sync_level)) {
            if (sync_level == 2)
                synchronous = "full";
            else if (sync_level == 1)
                synchronous = "normal";
            else if (sync_level == 0)
                synchronous = "off";
            else
                synchronous = std::to_string(sync_level);
        }

        std::int64_t page_size = 0;
        std::int64_t page_count = 0;
        (void)conn_.pragma_int64("PRAGMA page_size;", page_size);
        (void)conn_.pragma_int64("PRAGMA page_count;", page_count);

        std::string integrity;
        (void)conn_.pragma_text("PRAGMA quick_check(1);", integrity);

        std::uint64_t rec_count = 0;
        std::uint64_t outbox_count = 0;
        Error err;
        {
            auto s = sqlite::Statement::prepare(conn_, "SELECT COUNT(*) FROM records;", err);
            if (!err && s.step(err))
                rec_count = static_cast<std::uint64_t>(s.column_int64(0));
        }
        {
            auto s = sqlite::Statement::prepare(conn_, "SELECT COUNT(*) FROM outbox;", err);
            if (!err && s.step(err))
                outbox_count = static_cast<std::uint64_t>(s.column_int64(0));
        }

        std::uint64_t db_bytes = 0;
        std::uint64_t wal_bytes = 0;
        if (!opts_.path.empty() && opts_.path != ":memory:") {
            std::error_code ec;
            if (std::filesystem::exists(opts_.path, ec))
                db_bytes = std::filesystem::file_size(opts_.path, ec);
            auto wal_path = opts_.path;
            wal_path += "-wal";
            if (std::filesystem::exists(wal_path, ec))
                wal_bytes = std::filesystem::file_size(wal_path, ec);
        }

        out = HealthReport{
            .backend = "sqlite",
            .backend_version = sqlite::Connection::lib_version(),
            .json_mode = json_storage_mode_name(opts_.json_mode),
            .payload_layout = payload_layout_name(opts_.payload_layout),
            .schema_version = schema_version_,
            .wal_enabled = (journal_mode == "wal" || journal_mode == "WAL"),
            .journal_mode = journal_mode,
            .synchronous = synchronous,
            .jsonb_supported = jsonb_available_,
            .fts5_supported = sqlite::Connection::supports_fts5(),
            .integrity_ok = (integrity == "ok"),
            .page_size = static_cast<std::uint64_t>(page_size),
            .page_count = static_cast<std::uint64_t>(page_count),
            .db_bytes = db_bytes,
            .wal_bytes = wal_bytes,
            .record_count = rec_count,
            .outbox_count = outbox_count,
        };
        return Error::ok();
    }

    void set_fault_point(FaultPoint point) noexcept override {
        std::lock_guard lock(mutex_);
        fault_ = point;
    }

private:
    Error put_one_in_tx(const PutOptions& opts,
                        std::span<const std::uint8_t> payload,
                        RecordMeta& out) {
        if (auto e = validate_identifier(opts.account_id, "account_id", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.vault_id, "vault_id", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.collection, "collection", opts_.limits.max_id_bytes))
            return e;
        if (auto e = validate_identifier(opts.record_id, "record_id", opts_.limits.max_id_bytes))
            return e;
        if (opts.queue_sync) {
            if (auto e = validate_identifier(opts.operation_id, "operation_id", opts_.limits.max_id_bytes))
                return e;
        }
        if (payload.size() > opts_.limits.max_payload_bytes)
            return Error::make(ErrorCode::PayloadTooLarge, "payload exceeds configured max_payload_bytes");
        if (opts.summary_json.size() > opts_.limits.max_summary_bytes)
            return Error::make(ErrorCode::PayloadTooLarge, "summary_json exceeds configured max_summary_bytes");
        if (opts_.strict_json && opts.payload_is_json) {
            if (auto e = validate_json_utf8(payload, "payload"))
                return e;
        }
        if (opts_.strict_json && !opts.summary_json.empty()) {
            const auto span = std::span<const std::uint8_t>(
                reinterpret_cast<const std::uint8_t*>(opts.summary_json.data()), opts.summary_json.size());
            if (auto e = validate_json_utf8(span, "summary_json"))
                return e;
        }
        if (opts.encrypt && (!codec_ || !codec_->is_encrypting()))
            return Error::make(ErrorCode::EncryptionRequired, "encrypt=true requires an encrypting PayloadCodec");
        if (opts_.require_encryption && !opts.encrypt)
            return Error::make(ErrorCode::EncryptionRequired, "private vault requires encrypted writes");

        ExistingRecordState cur{};
        if (auto e = load_existing(opts.account_id, opts.vault_id, opts.record_id, cur))
            return e;

        if (cur.exists && cur.action == RecordAction::Tombstone)
            return Error::make(ErrorCode::Tombstoned, "cannot upsert a tombstoned record");
        if (opts.expected_base_revision && *opts.expected_base_revision != cur.server_revision)
            return Error::make(ErrorCode::Conflict, "expected_base_revision does not match stored server_revision");

        const std::uint64_t base_rev = opts.expected_base_revision.value_or(cur.server_revision);
        const std::uint64_t next_local_rev = cur.local_revision + 1;
        const std::int64_t ts = opts.now_ms != 0 ? opts.now_ms : now_unix_ms();
        const std::int64_t created_ms = cur.exists ? cur.created_ms : ts;
        const std::string op_id = opts.operation_id.empty()
                                      ? ("local-" + std::to_string(next_local_rev))
                                      : opts.operation_id;

        std::vector<std::uint8_t> sealed_buf;
        std::span<const std::uint8_t> wire_span = payload;
        const RecordEncoding enc = opts.encrypt ? RecordEncoding::Encrypted : RecordEncoding::Plaintext;
        if (opts.encrypt) {
            const CodecContext ctx{
                .account_id = opts.account_id,
                .vault_id = opts.vault_id,
                .record_id = opts.record_id,
                .operation_id = op_id,
                .key_epoch = opts.key_epoch,
                .action = RecordAction::Upsert,
                .base_revision = base_rev,
            };
            if (auto e = codec_->seal(ctx, payload, sealed_buf))
                return e;
            wire_span = sealed_buf;
            if (wire_span.size() > opts_.limits.max_wire_bytes())
                return Error::make(ErrorCode::PayloadTooLarge, "sealed payload exceeds max_wire_bytes");
        }

        const bool store_as_jsonb = (!opts.encrypt) && opts.payload_is_json &&
                                    (opts_.json_mode == JsonStorageMode::Jsonb) &&
                                    jsonb_available_;

        if (cur.exists) {
            if (auto e = detach_pending_outbox_refs(opts.account_id, opts.vault_id, opts.record_id))
                return e;
        }

        if (auto e = write_record_row(opts.account_id, opts.vault_id, opts.record_id, opts.collection,
                                      opts.parent_id, opts.sort_key, next_local_rev, cur.server_revision,
                                      base_rev, opts.key_epoch, RecordAction::Upsert, enc,
                                      opts.payload_is_json, store_as_jsonb, payload.size(), op_id,
                                      created_ms, ts, opts.summary_json, wire_span)) {
            return e;
        }

        if (opts.queue_sync) {
            if (auto e = insert_outbox(opts.account_id, opts.vault_id, op_id, opts.record_id,
                                       opts.collection, opts.parent_id, opts.sort_key,
                                       opts.payload_is_json, opts.summary_json,
                                       base_rev, next_local_rev, opts.key_epoch,
                                       RecordAction::Upsert, enc, {}, /*payload_inline=*/false, ts)) {
                return e;
            }
            if (fault_ == FaultPoint::AfterOutboxInsert) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault after outbox insert");
            }
        }

        out = RecordMeta{
            .account_id = opts.account_id,
            .vault_id = opts.vault_id,
            .collection = opts.collection,
            .record_id = opts.record_id,
            .parent_id = opts.parent_id,
            .sort_key = opts.sort_key,
            .local_revision = next_local_rev,
            .server_revision = cur.server_revision,
            .base_revision = base_rev,
            .key_epoch = opts.key_epoch,
            .action = RecordAction::Upsert,
            .encoding = enc,
            .payload_is_json = opts.payload_is_json,
            .payload_bytes = static_cast<std::uint64_t>(payload.size()),
            .created_ms = created_ms,
            .updated_ms = ts,
            .summary_json = opts.summary_json,
        };
        return Error::ok();
    }

    Error write_record_row(std::string_view account_id,
                           std::string_view vault_id,
                           std::string_view record_id,
                           std::string_view collection,
                           std::string_view parent_id,
                           std::int64_t sort_key,
                           std::uint64_t local_rev,
                           std::uint64_t server_rev,
                           std::uint64_t base_rev,
                           std::uint32_t key_epoch,
                           RecordAction action,
                           RecordEncoding enc,
                           bool payload_is_json,
                           bool store_as_jsonb,
                           std::size_t plain_bytes,
                           std::string_view op_id,
                           std::int64_t created_ms,
                           std::int64_t updated_ms,
                           std::string_view summary_json,
                           std::span<const std::uint8_t> wire_span) const {
        Error err;
        if (opts_.payload_layout == PayloadLayout::SplitTable) {
            {
                sqlite::StatementResetGuard guard(stmts_.upsert_meta_split);
                (void)stmts_.upsert_meta_split.bind_text_static(1, account_id);
                (void)stmts_.upsert_meta_split.bind_text_static(2, vault_id);
                (void)stmts_.upsert_meta_split.bind_text_static(3, record_id);
                (void)stmts_.upsert_meta_split.bind_text_static(4, collection);
                (void)stmts_.upsert_meta_split.bind_text_static(5, parent_id);
                (void)stmts_.upsert_meta_split.bind_int64(6, sort_key);
                (void)stmts_.upsert_meta_split.bind_int64(7, static_cast<std::int64_t>(local_rev));
                (void)stmts_.upsert_meta_split.bind_int64(8, static_cast<std::int64_t>(server_rev));
                (void)stmts_.upsert_meta_split.bind_int64(9, static_cast<std::int64_t>(base_rev));
                (void)stmts_.upsert_meta_split.bind_int64(10, static_cast<std::int64_t>(key_epoch));
                (void)stmts_.upsert_meta_split.bind_int(11, static_cast<int>(action));
                (void)stmts_.upsert_meta_split.bind_int(12, static_cast<int>(enc));
                (void)stmts_.upsert_meta_split.bind_int(13, payload_is_json ? 1 : 0);
                (void)stmts_.upsert_meta_split.bind_int(14, store_as_jsonb ? 1 : 0);
                (void)stmts_.upsert_meta_split.bind_int64(15, static_cast<std::int64_t>(plain_bytes));
                (void)stmts_.upsert_meta_split.bind_text_static(16, op_id);
                (void)stmts_.upsert_meta_split.bind_int64(17, created_ms);
                (void)stmts_.upsert_meta_split.bind_int64(18, updated_ms);
                (void)stmts_.upsert_meta_split.bind_text_static(19, summary_json);
                (void)stmts_.upsert_meta_split.step(err);
                if (err)
                    return err;
            }
            const sqlite::Statement& pstmt = store_as_jsonb ? stmts_.upsert_payload_split_jsonb
                                                            : stmts_.upsert_payload_split_raw;
            sqlite::StatementResetGuard pguard(pstmt);
            (void)pstmt.bind_text_static(1, account_id);
            (void)pstmt.bind_text_static(2, vault_id);
            (void)pstmt.bind_text_static(3, record_id);
            if (store_as_jsonb) {
                std::string_view sv(reinterpret_cast<const char*>(wire_span.data()), wire_span.size());
                if (auto e = pstmt.bind_text_static(4, sv))
                    return e;
            } else {
                if (auto e = pstmt.bind_blob_static(4, wire_span))
                    return e;
            }
            (void)pstmt.step(err);
            return err;
        }

        // Inline payload layout
        const sqlite::Statement& stmt = store_as_jsonb ? stmts_.upsert_inline_jsonb : stmts_.upsert_inline_raw;
        sqlite::StatementResetGuard guard(stmt);
        (void)stmt.bind_text_static(1, account_id);
        (void)stmt.bind_text_static(2, vault_id);
        (void)stmt.bind_text_static(3, record_id);
        (void)stmt.bind_text_static(4, collection);
        (void)stmt.bind_text_static(5, parent_id);
        (void)stmt.bind_int64(6, sort_key);
        (void)stmt.bind_int64(7, static_cast<std::int64_t>(local_rev));
        (void)stmt.bind_int64(8, static_cast<std::int64_t>(server_rev));
        (void)stmt.bind_int64(9, static_cast<std::int64_t>(base_rev));
        (void)stmt.bind_int64(10, static_cast<std::int64_t>(key_epoch));
        (void)stmt.bind_int(11, static_cast<int>(action));
        (void)stmt.bind_int(12, static_cast<int>(enc));
        (void)stmt.bind_int(13, payload_is_json ? 1 : 0);
        (void)stmt.bind_int64(14, static_cast<std::int64_t>(plain_bytes));
        (void)stmt.bind_text_static(15, op_id);
        (void)stmt.bind_int64(16, created_ms);
        (void)stmt.bind_int64(17, updated_ms);
        (void)stmt.bind_text_static(18, summary_json);
        if (store_as_jsonb) {
            std::string_view sv(reinterpret_cast<const char*>(wire_span.data()), wire_span.size());
            if (auto e = stmt.bind_text_static(19, sv))
                return e;
        } else {
            if (auto e = stmt.bind_blob_static(19, wire_span))
                return e;
        }
        (void)stmt.step(err);
        return err;
    }

    Error load_existing(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view record_id,
                        ExistingRecordState& out) const {
        out = {};
        sqlite::StatementResetGuard guard(stmts_.load_existing);
        (void)stmts_.load_existing.bind_text_static(1, account_id);
        (void)stmts_.load_existing.bind_text_static(2, vault_id);
        (void)stmts_.load_existing.bind_text_static(3, record_id);
        Error err;
        if (stmts_.load_existing.step(err)) {
            out.exists = true;
            out.local_revision = static_cast<std::uint64_t>(stmts_.load_existing.column_int64(0));
            out.server_revision = static_cast<std::uint64_t>(stmts_.load_existing.column_int64(1));
            out.action = static_cast<RecordAction>(stmts_.load_existing.column_int(2));
            out.created_ms = stmts_.load_existing.column_int64(3);
        }
        return err;
    }

    Error load_cursor_locked(std::string_view account_id,
                             std::string_view vault_id,
                             std::uint64_t& cursor_out) const {
        cursor_out = 0;
        sqlite::StatementResetGuard guard(stmts_.load_cursor);
        (void)stmts_.load_cursor.bind_text_static(1, account_id);
        (void)stmts_.load_cursor.bind_text_static(2, vault_id);
        Error err;
        if (stmts_.load_cursor.step(err))
            cursor_out = static_cast<std::uint64_t>(stmts_.load_cursor.column_int64(0));
        return err;
    }

    Error detach_pending_outbox_refs(std::string_view account_id,
                                     std::string_view vault_id,
                                     std::string_view record_id) const {
        sqlite::StatementResetGuard guard(stmts_.detach_outbox_refs);
        (void)stmts_.detach_outbox_refs.bind_text_static(1, account_id);
        (void)stmts_.detach_outbox_refs.bind_text_static(2, vault_id);
        (void)stmts_.detach_outbox_refs.bind_text_static(3, record_id);
        Error err;
        (void)stmts_.detach_outbox_refs.step(err);
        return err;
    }

    Error insert_outbox(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view operation_id,
                        std::string_view record_id,
                        std::string_view collection,
                        std::string_view parent_id,
                        std::int64_t sort_key,
                        bool payload_is_json,
                        std::string_view summary_json,
                        std::uint64_t base_rev,
                        std::uint64_t local_rev,
                        std::uint32_t key_epoch,
                        RecordAction action,
                        RecordEncoding enc,
                        std::span<const std::uint8_t> wire_payload,
                        bool payload_inline,
                        std::int64_t created_ms) const {
        sqlite::StatementResetGuard guard(stmts_.insert_outbox);
        (void)stmts_.insert_outbox.bind_text_static(1, account_id);
        (void)stmts_.insert_outbox.bind_text_static(2, vault_id);
        (void)stmts_.insert_outbox.bind_text_static(3, operation_id);
        (void)stmts_.insert_outbox.bind_text_static(4, record_id);
        (void)stmts_.insert_outbox.bind_text_static(5, collection);
        (void)stmts_.insert_outbox.bind_int64(6, static_cast<std::int64_t>(base_rev));
        (void)stmts_.insert_outbox.bind_int64(7, static_cast<std::int64_t>(local_rev));
        (void)stmts_.insert_outbox.bind_int64(8, static_cast<std::int64_t>(key_epoch));
        (void)stmts_.insert_outbox.bind_int(9, static_cast<int>(action));
        (void)stmts_.insert_outbox.bind_int(10, static_cast<int>(enc));
        (void)stmts_.insert_outbox.bind_blob_static(11, wire_payload);
        (void)stmts_.insert_outbox.bind_int(12, payload_inline ? 1 : 0);
        (void)stmts_.insert_outbox.bind_int64(13, created_ms);
        (void)stmts_.insert_outbox.bind_text_static(14, parent_id);
        (void)stmts_.insert_outbox.bind_int64(15, sort_key);
        (void)stmts_.insert_outbox.bind_int(16, payload_is_json ? 1 : 0);
        (void)stmts_.insert_outbox.bind_text_static(17, summary_json);
        Error err;
        (void)stmts_.insert_outbox.step(err);
        if (err.code == ErrorCode::Conflict)
            return Error::make(ErrorCode::AlreadyExists, "operation_id already exists in outbox");
        return err;
    }

    Error reseal_encrypted_outbox_after_ack(std::string_view account_id,
                                            std::string_view vault_id,
                                            std::string_view record_id,
                                            std::uint64_t server_revision) {
        Error err;
        auto stmt = sqlite::Statement::prepare(
            conn_,
            "SELECT o.operation_id, o.base_revision, o.key_epoch, o.action, o.payload_inline,"
            "       CASE WHEN o.payload_inline = 1 THEN o.wire_payload"
            "            WHEN r.payload_is_jsonb = 1 THEN CAST(json(COALESCE(p.payload, r.payload)) AS BLOB)"
            "            ELSE COALESCE(p.payload, r.payload, X'') END,"
            "       r.last_operation_id "
            "FROM outbox o "
            "LEFT JOIN records r "
            "  ON r.account_id = o.account_id AND r.vault_id = o.vault_id AND r.record_id = o.record_id "
            "LEFT JOIN record_payloads p "
            "  ON p.account_id = o.account_id AND p.vault_id = o.vault_id AND p.record_id = o.record_id "
            "WHERE o.account_id=?1 AND o.vault_id=?2 AND o.record_id=?3 "
            "  AND o.encoding=1 AND o.base_revision < ?4 "
            "ORDER BY o.seq ASC;",
            err);
        if (err)
            return err;
        (void)stmt.bind_text_static(1, account_id);
        (void)stmt.bind_text_static(2, vault_id);
        (void)stmt.bind_text_static(3, record_id);
        (void)stmt.bind_int64(4, static_cast<std::int64_t>(server_revision));

        struct PendingReseal {
            std::string operation_id;
            std::uint64_t base_revision = 0;
            std::uint32_t key_epoch = 0;
            RecordAction action = RecordAction::Upsert;
            std::vector<std::uint8_t> wire;
            std::string last_operation_id;
        };
        std::vector<PendingReseal> pending;
        while (stmt.step(err)) {
            pending.push_back(PendingReseal{
                .operation_id = stmt.column_text(0),
                .base_revision = static_cast<std::uint64_t>(stmt.column_int64(1)),
                .key_epoch = static_cast<std::uint32_t>(stmt.column_int64(2)),
                .action = static_cast<RecordAction>(stmt.column_int(3)),
                .wire = stmt.column_blob(5),
                .last_operation_id = stmt.column_text(6),
            });
        }
        if (err)
            return err;
        if (pending.empty())
            return Error::ok();
        if (!codec_ || !codec_->is_encrypting())
            return Error::make(ErrorCode::EncryptionRequired,
                               "cannot reseal encrypted outbox without encrypting codec");

        for (const auto& item : pending) {
            const CodecContext open_ctx{
                .account_id = std::string(account_id),
                .vault_id = std::string(vault_id),
                .record_id = std::string(record_id),
                .operation_id = item.operation_id,
                .key_epoch = item.key_epoch,
                .action = item.action,
                .base_revision = item.base_revision,
            };
            std::vector<std::uint8_t> plain;
            if (auto e = codec_->open(open_ctx, item.wire, plain))
                return e;
            CodecContext seal_ctx = open_ctx;
            seal_ctx.base_revision = server_revision;
            std::vector<std::uint8_t> sealed;
            if (auto e = codec_->seal(seal_ctx, plain, sealed))
                return e;

            auto upd = sqlite::Statement::prepare(
                conn_,
                "UPDATE outbox SET base_revision=?1, wire_payload=?2, payload_inline=1 "
                "WHERE account_id=?3 AND vault_id=?4 AND operation_id=?5;",
                err);
            if (err)
                return err;
            (void)upd.bind_int64(1, static_cast<std::int64_t>(server_revision));
            (void)upd.bind_blob_static(2, sealed);
            (void)upd.bind_text_static(3, account_id);
            (void)upd.bind_text_static(4, vault_id);
            (void)upd.bind_text_static(5, item.operation_id);
            (void)upd.step(err);
            if (err)
                return err;

            if (item.operation_id == item.last_operation_id) {
                if (opts_.payload_layout == PayloadLayout::SplitTable) {
                    sqlite::StatementResetGuard pguard(stmts_.upsert_payload_split_raw);
                    (void)stmts_.upsert_payload_split_raw.bind_text_static(1, account_id);
                    (void)stmts_.upsert_payload_split_raw.bind_text_static(2, vault_id);
                    (void)stmts_.upsert_payload_split_raw.bind_text_static(3, record_id);
                    if (auto e = stmts_.upsert_payload_split_raw.bind_blob_static(4, sealed))
                        return e;
                    (void)stmts_.upsert_payload_split_raw.step(err);
                    if (err)
                        return err;
                } else {
                    auto rec = sqlite::Statement::prepare(
                        conn_,
                        "UPDATE records SET payload=?1, base_revision=?2 "
                        "WHERE account_id=?3 AND vault_id=?4 AND record_id=?5;",
                        err);
                    if (err)
                        return err;
                    (void)rec.bind_blob_static(1, sealed);
                    (void)rec.bind_int64(2, static_cast<std::int64_t>(server_revision));
                    (void)rec.bind_text_static(3, account_id);
                    (void)rec.bind_text_static(4, vault_id);
                    (void)rec.bind_text_static(5, record_id);
                    (void)rec.step(err);
                    if (err)
                        return err;
                }
                auto base_upd = sqlite::Statement::prepare(
                    conn_,
                    "UPDATE records SET base_revision=?1 "
                    "WHERE account_id=?2 AND vault_id=?3 AND record_id=?4;",
                    err);
                if (err)
                    return err;
                (void)base_upd.bind_int64(1, static_cast<std::int64_t>(server_revision));
                (void)base_upd.bind_text_static(2, account_id);
                (void)base_upd.bind_text_static(3, vault_id);
                (void)base_upd.bind_text_static(4, record_id);
                (void)base_upd.step(err);
                if (err)
                    return err;
            }
        }
        return Error::ok();
    }

    Error read_record_row(const sqlite::Statement& stmt, bool include_payload, Record& out) const {
        out.meta = RecordMeta{
            .account_id = stmt.column_text(0),
            .vault_id = stmt.column_text(1),
            .collection = stmt.column_text(2),
            .record_id = stmt.column_text(3),
            .parent_id = stmt.column_text(4),
            .sort_key = stmt.column_int64(5),
            .local_revision = static_cast<std::uint64_t>(stmt.column_int64(6)),
            .server_revision = static_cast<std::uint64_t>(stmt.column_int64(7)),
            .base_revision = static_cast<std::uint64_t>(stmt.column_int64(8)),
            .key_epoch = static_cast<std::uint32_t>(stmt.column_int64(9)),
            .action = static_cast<RecordAction>(stmt.column_int(10)),
            .encoding = static_cast<RecordEncoding>(stmt.column_int(11)),
            .payload_is_json = stmt.column_int(12) != 0,
            .payload_bytes = static_cast<std::uint64_t>(stmt.column_int64(13)),
            .created_ms = stmt.column_int64(14),
            .updated_ms = stmt.column_int64(15),
            .summary_json = stmt.column_text(16),
        };
        const std::string_view last_op_id = stmt.column_text_view(17);
        out.payload.clear();
        if (!include_payload)
            return Error::ok();

        const auto raw_view = stmt.column_blob_view(18);
        if (out.meta.encoding == RecordEncoding::Plaintext) {
            out.payload.assign(raw_view.begin(), raw_view.end());
            return Error::ok();
        }
        if (!codec_ || !codec_->is_encrypting())
            return Error::make(ErrorCode::EncryptionRequired, "record is encrypted; encrypting PayloadCodec required");
        const CodecContext ctx{
            .account_id = out.meta.account_id,
            .vault_id = out.meta.vault_id,
            .record_id = out.meta.record_id,
            .operation_id = std::string(last_op_id),
            .key_epoch = out.meta.key_epoch,
            .action = out.meta.action,
            .base_revision = out.meta.base_revision,
        };
        return codec_->open(ctx, raw_view, out.payload);
    }

    static void build_query_sql(const QueryOptions& opts,
                                PayloadLayout layout,
                                bool explain,
                                std::string& sql,
                                std::vector<std::string>& text_binds,
                                std::vector<std::int64_t>& int_binds,
                                std::vector<bool>& bind_is_int) {
        auto push_text = [&](const std::string& v) {
            text_binds.push_back(v);
            bind_is_int.push_back(false);
            return "?" + std::to_string(bind_is_int.size());
        };
        auto push_int = [&](std::int64_t v) {
            int_binds.push_back(v);
            bind_is_int.push_back(true);
            return "?" + std::to_string(bind_is_int.size());
        };

        const bool need_payload_join =
            (layout == PayloadLayout::SplitTable) &&
            (opts.include_payload || (!opts.json_path.empty() && opts.filter_on_payload));

        sql = explain ? "EXPLAIN QUERY PLAN " : "";
        sql += "SELECT r.account_id, r.vault_id, r.collection, r.record_id, r.parent_id, r.sort_key,"
               "       r.local_revision, r.server_revision, r.base_revision, r.key_epoch, r.action,"
               "       r.encoding, r.payload_is_json, r.payload_bytes, r.created_ms, r.updated_ms,"
               "       r.summary_json, r.last_operation_id";
        if (opts.include_payload) {
            if (need_payload_join) {
                sql += ", CASE WHEN r.payload_is_jsonb = 1"
                       "       THEN CAST(json(COALESCE(p.payload, r.payload)) AS BLOB)"
                       "       ELSE COALESCE(p.payload, r.payload) END";
            } else {
                sql += ", CASE WHEN r.payload_is_jsonb = 1 THEN CAST(json(r.payload) AS BLOB) ELSE r.payload END";
            }
        }
        sql += " FROM records r";
        if (need_payload_join) {
            sql += " LEFT JOIN record_payloads p"
                   " ON p.account_id = r.account_id AND p.vault_id = r.vault_id AND p.record_id = r.record_id";
        }
        sql += " WHERE r.account_id=" + push_text(opts.account_id);
        sql += " AND r.vault_id=" + push_text(opts.vault_id);
        if (!opts.collection.empty())
            sql += " AND r.collection=" + push_text(opts.collection);
        if (!opts.parent_id.empty())
            sql += " AND r.parent_id=" + push_text(opts.parent_id);
        if (!opts.include_tombstones)
            sql += " AND r.action=1";
        if (opts.after_sort_key) {
            sql += opts.newest_first
                       ? (" AND r.sort_key < " + push_int(*opts.after_sort_key))
                       : (" AND r.sort_key > " + push_int(*opts.after_sort_key));
        }
        if (!opts.json_path.empty()) {
            const std::string p = push_text(opts.json_path);
            const std::string v = push_text(opts.json_equals);
            if (opts.filter_on_payload) {
                const char* col = need_payload_join ? "COALESCE(p.payload, r.payload)" : "r.payload";
                sql += " AND r.encoding=0 AND r.payload_is_json=1"
                       " AND CAST(json_extract(CASE WHEN r.payload_is_jsonb=1 THEN ";
                sql += col;
                sql += " ELSE CAST(";
                sql += col;
                sql += " AS TEXT) END, " + p + ") AS TEXT) = " + v;
            } else {
                sql += " AND r.summary_json <> '' AND CAST(json_extract(r.summary_json, " + p + ") AS TEXT) = " + v;
            }
        }
        sql += opts.newest_first
                   ? " ORDER BY r.sort_key DESC, r.record_id DESC"
                   : " ORDER BY r.sort_key ASC, r.record_id ASC";
        if (opts.limit != 0)
            sql += " LIMIT " + push_int(static_cast<std::int64_t>(opts.limit));
        if (opts.offset != 0)
            sql += " OFFSET " + push_int(static_cast<std::int64_t>(opts.offset));
        sql += ";";
    }

    static Error bind_query_params(const sqlite::Statement& stmt,
                                   const std::vector<std::string>& text_binds,
                                   const std::vector<std::int64_t>& int_binds,
                                   const std::vector<bool>& bind_is_int) {
        std::size_t ti = 0;
        std::size_t ii = 0;
        for (std::size_t i = 0; i < bind_is_int.size(); ++i) {
            const int idx = static_cast<int>(i + 1);
            if (bind_is_int[i]) {
                if (auto e = stmt.bind_int64(idx, int_binds[ii++]))
                    return e;
            } else {
                if (auto e = stmt.bind_text_static(idx, text_binds[ti++]))
                    return e;
            }
        }
        return Error::ok();
    }

    OpenOptions opts_;
    std::shared_ptr<PayloadCodec> codec_;
    // Declaration order matters: `stmts_` MUST destroy before `conn_` closes.
    sqlite::Connection conn_;
    StatementCache stmts_{};
    std::uint32_t schema_version_ = 0;
    bool jsonb_available_ = false;
    mutable std::mutex mutex_;
    FaultPoint fault_ = FaultPoint::None;
};

} // namespace

std::unique_ptr<RecordStore> open_sqlite_store(const OpenOptions& opts,
                                               std::shared_ptr<PayloadCodec> codec,
                                               Error& err) {
    if (opts.json_mode == JsonStorageMode::Jsonb && !sqlite::Connection::supports_jsonb()) {
        err = Error::make(ErrorCode::BackendUnavailable, "linked SQLite version does not support JSONB");
        return nullptr;
    }

    const sqlite::ConnectionOptions conn_opts{
        .path = opts.path,
        .read_only = opts.read_only,
        .wal = opts.wal,
        .durability = (opts.durability == Durability::Full) ? sqlite::Durability::Full
                                                           : sqlite::Durability::Normal,
        .busy_timeout_ms = opts.busy_timeout_ms,
        .page_size = opts.page_size,
        .cache_kib = opts.cache_kib,
        .mmap_size_bytes = opts.mmap_size_bytes,
        .journal_size_limit_bytes = opts.journal_size_limit_bytes,
        .foreign_keys = opts.foreign_keys,
    };
    auto conn = sqlite::Connection::open(conn_opts, err);
    if (err)
        return nullptr;

    std::uint32_t version = 0;
    if (opts.read_only) {
        err = sqlite::read_schema_version(conn, version);
        if (err)
            return nullptr;
    } else {
        err = sqlite::run_migrations(conn, k_schema_migrations, version);
        if (err)
            return nullptr;
    }

    if (opts.json_mode == JsonStorageMode::Jsonb && !conn.probe_jsonb()) {
        err = Error::make(ErrorCode::BackendUnavailable, "SQLite jsonb() is not available on this connection");
        return nullptr;
    }

    auto store = std::make_unique<SqliteStore>(opts, std::move(codec), std::move(conn), version);
    err = store->init_statements();
    if (err)
        return nullptr;
    return store;
}

} // namespace pm::database::detail
