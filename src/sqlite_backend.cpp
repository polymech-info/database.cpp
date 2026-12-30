#include "pm/database/sqlite_engine.hpp"
#include "pm/database/store.hpp"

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

constexpr std::array<sqlite::Migration, 1> k_schema_migrations = {{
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
}};

struct ExistingRecordState {
    bool exists = false;
    std::uint64_t local_revision = 0;
    std::uint64_t server_revision = 0;
    RecordAction action = RecordAction::Upsert;
    std::int64_t created_ms = 0;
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

    BackendCapabilities capabilities() const override {
        return BackendCapabilities{
            .backend_name = "sqlite",
            .backend_version = sqlite::Connection::lib_version(),
            .persistent = !opts_.path.empty() && opts_.path != ":memory:",
            .transactions = true,
            .json_extract = true,
            .jsonb = sqlite::Connection::supports_jsonb(),
            .fts5 = sqlite::Connection::supports_fts5(),
            .explain_query_plan = true,
        };
    }

    Error put_record(const PutOptions& opts,
                     std::span<const std::uint8_t> payload,
                     RecordMeta& out) override {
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

        std::lock_guard lock(mutex_);
        Error err;
        auto tx = sqlite::Transaction::begin_immediate(conn_, err);
        if (err)
            return err;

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

        std::vector<std::uint8_t> wire_bytes;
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
            if (auto e = codec_->seal(ctx, payload, wire_bytes))
                return e;
        } else {
            wire_bytes.assign(payload.begin(), payload.end());
        }

        const bool store_as_jsonb = (!opts.encrypt) && opts.payload_is_json &&
                                    (opts_.json_mode == JsonStorageMode::Jsonb) &&
                                    sqlite::Connection::supports_jsonb();

        const char* upsert_sql = store_as_jsonb
            ? "INSERT INTO records ("
              "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
              "  local_revision, server_revision, base_revision, key_epoch, action,"
              "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
              "  last_operation_id, created_ms, updated_ms, summary_json, payload"
              ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,1,?14,?15,?16,?17,?18,jsonb(CAST(?19 AS TEXT))) "
              "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
              "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
              "  local_revision=excluded.local_revision, base_revision=excluded.base_revision,"
              "  key_epoch=excluded.key_epoch, action=excluded.action, encoding=excluded.encoding,"
              "  payload_is_json=excluded.payload_is_json, payload_is_jsonb=excluded.payload_is_jsonb,"
              "  payload_bytes=excluded.payload_bytes, last_operation_id=excluded.last_operation_id,"
              "  updated_ms=excluded.updated_ms, summary_json=excluded.summary_json, payload=excluded.payload;"
            : "INSERT INTO records ("
              "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
              "  local_revision, server_revision, base_revision, key_epoch, action,"
              "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
              "  last_operation_id, created_ms, updated_ms, summary_json, payload"
              ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,0,?14,?15,?16,?17,?18,?19) "
              "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
              "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
              "  local_revision=excluded.local_revision, base_revision=excluded.base_revision,"
              "  key_epoch=excluded.key_epoch, action=excluded.action, encoding=excluded.encoding,"
              "  payload_is_json=excluded.payload_is_json, payload_is_jsonb=excluded.payload_is_jsonb,"
              "  payload_bytes=excluded.payload_bytes, last_operation_id=excluded.last_operation_id,"
              "  updated_ms=excluded.updated_ms, summary_json=excluded.summary_json, payload=excluded.payload;";

        auto stmt = sqlite::Statement::prepare(conn_, upsert_sql, err);
        if (err)
            return err;
        (void)stmt.bind_text(1, opts.account_id);
        (void)stmt.bind_text(2, opts.vault_id);
        (void)stmt.bind_text(3, opts.record_id);
        (void)stmt.bind_text(4, opts.collection);
        (void)stmt.bind_text(5, opts.parent_id);
        (void)stmt.bind_int64(6, opts.sort_key);
        (void)stmt.bind_int64(7, static_cast<std::int64_t>(next_local_rev));
        (void)stmt.bind_int64(8, static_cast<std::int64_t>(cur.server_revision));
        (void)stmt.bind_int64(9, static_cast<std::int64_t>(base_rev));
        (void)stmt.bind_int64(10, static_cast<std::int64_t>(opts.key_epoch));
        (void)stmt.bind_int(11, static_cast<int>(RecordAction::Upsert));
        (void)stmt.bind_int(12, static_cast<int>(enc));
        (void)stmt.bind_int(13, opts.payload_is_json ? 1 : 0);
        (void)stmt.bind_int64(14, static_cast<std::int64_t>(payload.size()));
        (void)stmt.bind_text(15, op_id);
        (void)stmt.bind_int64(16, created_ms);
        (void)stmt.bind_int64(17, ts);
        (void)stmt.bind_text(18, opts.summary_json);
        if (store_as_jsonb) {
            std::string_view sv(reinterpret_cast<const char*>(wire_bytes.data()), wire_bytes.size());
            if (auto e = stmt.bind_text(19, sv))
                return e;
        } else {
            if (auto e = stmt.bind_blob(19, wire_bytes))
                return e;
        }
        (void)stmt.step(err);
        if (err)
            return err;

        if (opts.queue_sync) {
            if (auto e = insert_outbox(opts.account_id, opts.vault_id, op_id, opts.record_id,
                                       opts.collection, base_rev, next_local_rev, opts.key_epoch,
                                       RecordAction::Upsert, enc, wire_bytes, ts)) {
                return e;
            }
            if (fault_ == FaultPoint::AfterOutboxInsert) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault after outbox insert");
            }
        }

        if (auto e = tx.commit())
            return e;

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
        (void)stmt.bind_text(6, op_id);
        (void)stmt.bind_int64(7, ts);
        (void)stmt.bind_blob(8, wire);
        (void)stmt.bind_text(9, opts.account_id);
        (void)stmt.bind_text(10, opts.vault_id);
        (void)stmt.bind_text(11, opts.record_id);
        (void)stmt.step(err);
        if (err)
            return err;

        if (opts.queue_sync) {
            if (auto e = insert_outbox(opts.account_id, opts.vault_id, op_id, opts.record_id,
                                       opts.collection, base_rev, next_local_rev, opts.key_epoch,
                                       RecordAction::Tombstone, enc, wire, ts)) {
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
        Error err;
        const char* sql = include_payload
            ? "SELECT account_id, vault_id, collection, record_id, parent_id, sort_key,"
              "       local_revision, server_revision, base_revision, key_epoch, action,"
              "       encoding, payload_is_json, payload_bytes, created_ms, updated_ms,"
              "       summary_json, last_operation_id,"
              "       CASE WHEN payload_is_jsonb = 1 THEN CAST(json(payload) AS BLOB) ELSE payload END "
              "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;"
            : "SELECT account_id, vault_id, collection, record_id, parent_id, sort_key,"
              "       local_revision, server_revision, base_revision, key_epoch, action,"
              "       encoding, payload_is_json, payload_bytes, created_ms, updated_ms,"
              "       summary_json, last_operation_id "
              "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;";

        auto stmt = sqlite::Statement::prepare(conn_, sql, err);
        if (err)
            return err;
        (void)stmt.bind_text(1, account_id);
        (void)stmt.bind_text(2, vault_id);
        (void)stmt.bind_text(3, record_id);
        if (!stmt.step(err)) {
            if (err)
                return err;
            return Error::make(ErrorCode::NotFound, "record not found");
        }
        return read_record_row(stmt, include_payload, out);
    }

    Error query_records(const QueryOptions& opts, std::vector<Record>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        std::string sql;
        std::vector<std::string> text_binds;
        std::vector<std::int64_t> int_binds;
        std::vector<bool> bind_is_int;
        build_query_sql(opts, false, sql, text_binds, int_binds, bind_is_int);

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
        const std::string sql = limit == 0
            ? "SELECT seq, account_id, vault_id, operation_id, record_id, collection,"
              "       base_revision, local_revision, key_epoch, action, encoding,"
              "       wire_payload, attempts, created_ms "
              "FROM outbox WHERE account_id=?1 AND vault_id=?2 ORDER BY seq ASC;"
            : "SELECT seq, account_id, vault_id, operation_id, record_id, collection,"
              "       base_revision, local_revision, key_epoch, action, encoding,"
              "       wire_payload, attempts, created_ms "
              "FROM outbox WHERE account_id=?1 AND vault_id=?2 ORDER BY seq ASC LIMIT ?3;";

        auto stmt = sqlite::Statement::prepare(conn_, sql, err);
        if (err)
            return err;
        (void)stmt.bind_text(1, account_id);
        (void)stmt.bind_text(2, vault_id);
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
                .base_revision = static_cast<std::uint64_t>(stmt.column_int64(6)),
                .local_revision = static_cast<std::uint64_t>(stmt.column_int64(7)),
                .key_epoch = static_cast<std::uint32_t>(stmt.column_int64(8)),
                .action = static_cast<RecordAction>(stmt.column_int(9)),
                .encoding = static_cast<RecordEncoding>(stmt.column_int(10)),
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
            auto sel = sqlite::Statement::prepare(
                conn_,
                "SELECT record_id FROM outbox WHERE account_id=?1 AND vault_id=?2 AND operation_id=?3;",
                err);
            if (err)
                return err;
            (void)sel.bind_text(1, account_id);
            (void)sel.bind_text(2, vault_id);
            (void)sel.bind_text(3, operation_id);
            if (!sel.step(err)) {
                if (err)
                    return err;
                return Error::make(ErrorCode::NotFound, "outbox operation not found");
            }
            record_id = sel.column_text(0);
        }

        {
            auto del = sqlite::Statement::prepare(
                conn_,
                "DELETE FROM outbox WHERE account_id=?1 AND vault_id=?2 AND operation_id=?3;",
                err);
            if (err)
                return err;
            (void)del.bind_text(1, account_id);
            (void)del.bind_text(2, vault_id);
            (void)del.bind_text(3, operation_id);
            (void)del.step(err);
            if (err)
                return err;
        }

        {
            auto upd = sqlite::Statement::prepare(
                conn_,
                "UPDATE records SET server_revision = MAX(server_revision, ?1) "
                "WHERE account_id=?2 AND vault_id=?3 AND record_id=?4;",
                err);
            if (err)
                return err;
            (void)upd.bind_int64(1, static_cast<std::int64_t>(server_revision));
            (void)upd.bind_text(2, account_id);
            (void)upd.bind_text(3, vault_id);
            (void)upd.bind_text(4, record_id);
            (void)upd.step(err);
            if (err)
                return err;
        }

        return tx.commit();
    }

    Error get_cursor(std::string_view account_id,
                     std::string_view vault_id,
                     std::uint64_t& cursor_out) override {
        cursor_out = 0;
        std::lock_guard lock(mutex_);
        return load_cursor_locked(account_id, vault_id, cursor_out);
    }

    Error apply_pull_page(std::string_view account_id,
                          std::string_view vault_id,
                          std::span<const RemoteChange> changes,
                          std::uint64_t next_cursor,
                          bool is_snapshot_bootstrap,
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
        if (!is_snapshot_bootstrap && next_cursor < current_cursor)
            return Error::make(ErrorCode::Conflict, "pull cursor regression detected");

        PullPageResult staged{};
        staged.new_cursor = next_cursor;

        for (std::size_t idx = 0; idx < changes.size(); ++idx) {
            const auto& ch = changes[idx];
            if (ch.account_id != account_id || ch.vault_id != vault_id)
                return Error::make(ErrorCode::AccountScopeMismatch, "remote change crosses account or vault boundary");
            if (ch.wire_payload.size() > opts_.limits.max_payload_bytes)
                return Error::make(ErrorCode::PayloadTooLarge, "remote payload exceeds max_payload_bytes");

            std::vector<std::uint8_t> verified_plain;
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
            } else {
                verified_plain = ch.wire_payload;
            }

            if (ch.action == RecordAction::Upsert && opts_.strict_json && ch.payload_is_json) {
                if (auto e = validate_json_utf8(verified_plain, "remote payload"))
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
                                        sqlite::Connection::supports_jsonb();
            const std::uint64_t next_local_rev = cur.exists ? (cur.local_revision + 1) : 1;
            const std::uint64_t base_rev = ch.server_revision > 0 ? ch.server_revision - 1 : 0;
            const std::int64_t created_ms = cur.exists ? cur.created_ms : ch.updated_ms;

            const char* sql = store_as_jsonb
                ? "INSERT INTO records ("
                  "  account_id, vault_id, record_id, collection, parent_id, sort_key,"
                  "  local_revision, server_revision, base_revision, key_epoch, action,"
                  "  encoding, payload_is_json, payload_is_jsonb, payload_bytes,"
                  "  last_operation_id, created_ms, updated_ms, summary_json, payload"
                  ") VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,1,?14,?15,?16,?17,?18,jsonb(CAST(?19 AS TEXT))) "
                  "ON CONFLICT(account_id, vault_id, record_id) DO UPDATE SET "
                  "  collection=excluded.collection, parent_id=excluded.parent_id, sort_key=excluded.sort_key,"
                  "  local_revision=excluded.local_revision, server_revision=excluded.server_revision,"
                  "  base_revision=excluded.base_revision, key_epoch=excluded.key_epoch, action=excluded.action,"
                  "  encoding=excluded.encoding, payload_is_json=excluded.payload_is_json,"
                  "  payload_is_jsonb=excluded.payload_is_jsonb, payload_bytes=excluded.payload_bytes,"
                  "  last_operation_id=excluded.last_operation_id, updated_ms=excluded.updated_ms,"
                  "  summary_json=excluded.summary_json, payload=excluded.payload;"
                : "INSERT INTO records ("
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
                  "  summary_json=excluded.summary_json, payload=excluded.payload;";

            auto stmt = sqlite::Statement::prepare(conn_, sql, err);
            if (err)
                return err;
            (void)stmt.bind_text(1, ch.account_id);
            (void)stmt.bind_text(2, ch.vault_id);
            (void)stmt.bind_text(3, ch.record_id);
            (void)stmt.bind_text(4, ch.collection);
            (void)stmt.bind_text(5, ch.parent_id);
            (void)stmt.bind_int64(6, ch.sort_key);
            (void)stmt.bind_int64(7, static_cast<std::int64_t>(next_local_rev));
            (void)stmt.bind_int64(8, static_cast<std::int64_t>(ch.server_revision));
            (void)stmt.bind_int64(9, static_cast<std::int64_t>(base_rev));
            (void)stmt.bind_int64(10, static_cast<std::int64_t>(ch.key_epoch));
            (void)stmt.bind_int(11, static_cast<int>(ch.action));
            (void)stmt.bind_int(12, static_cast<int>(ch.encoding));
            (void)stmt.bind_int(13, (!is_tombstone && ch.payload_is_json) ? 1 : 0);
            (void)stmt.bind_int64(14, static_cast<std::int64_t>(verified_plain.size()));
            (void)stmt.bind_text(15, ch.operation_id);
            (void)stmt.bind_int64(16, created_ms);
            (void)stmt.bind_int64(17, ch.updated_ms);
            (void)stmt.bind_text(18, is_tombstone ? std::string_view{} : std::string_view(ch.summary_json));
            if (store_as_jsonb) {
                std::string_view sv(reinterpret_cast<const char*>(ch.wire_payload.data()), ch.wire_payload.size());
                if (auto e = stmt.bind_text(19, sv))
                    return e;
            } else {
                if (auto e = stmt.bind_blob(19, ch.wire_payload))
                    return e;
            }
            (void)stmt.step(err);
            if (err)
                return err;

            staged.applied++;
            if (fault_ == FaultPoint::MidPullBatch && idx == 0) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault mid pull batch");
            }
        }

        {
            auto cur_stmt = sqlite::Statement::prepare(
                conn_,
                "INSERT INTO sync_cursors(account_id, vault_id, cursor, updated_ms) "
                "VALUES(?1, ?2, ?3, ?4) "
                "ON CONFLICT(account_id, vault_id) DO UPDATE SET cursor=excluded.cursor, updated_ms=excluded.updated_ms;",
                err);
            if (err)
                return err;
            (void)cur_stmt.bind_text(1, account_id);
            (void)cur_stmt.bind_text(2, vault_id);
            (void)cur_stmt.bind_int64(3, static_cast<std::int64_t>(next_cursor));
            (void)cur_stmt.bind_int64(4, now_unix_ms());
            (void)cur_stmt.step(err);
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
        build_query_sql(opts, true, sql, text_binds, int_binds, bind_is_int);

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
        return conn_.checkpoint_wal();
    }

    Error health(HealthReport& out) override {
        std::lock_guard lock(mutex_);
        std::string journal_mode;
        (void)conn_.pragma_text("PRAGMA journal_mode;", journal_mode);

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
            .schema_version = schema_version_,
            .wal_enabled = (journal_mode == "wal" || journal_mode == "WAL"),
            .jsonb_supported = sqlite::Connection::supports_jsonb(),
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
    Error load_existing(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view record_id,
                        ExistingRecordState& out) const {
        out = {};
        Error err;
        auto stmt = sqlite::Statement::prepare(
            conn_,
            "SELECT local_revision, server_revision, action, created_ms "
            "FROM records WHERE account_id=?1 AND vault_id=?2 AND record_id=?3;",
            err);
        if (err)
            return err;
        (void)stmt.bind_text(1, account_id);
        (void)stmt.bind_text(2, vault_id);
        (void)stmt.bind_text(3, record_id);
        if (stmt.step(err)) {
            out.exists = true;
            out.local_revision = static_cast<std::uint64_t>(stmt.column_int64(0));
            out.server_revision = static_cast<std::uint64_t>(stmt.column_int64(1));
            out.action = static_cast<RecordAction>(stmt.column_int(2));
            out.created_ms = stmt.column_int64(3);
        }
        return err;
    }

    Error load_cursor_locked(std::string_view account_id,
                             std::string_view vault_id,
                             std::uint64_t& cursor_out) const {
        cursor_out = 0;
        Error err;
        auto stmt = sqlite::Statement::prepare(
            conn_,
            "SELECT cursor FROM sync_cursors WHERE account_id=?1 AND vault_id=?2;",
            err);
        if (err)
            return err;
        (void)stmt.bind_text(1, account_id);
        (void)stmt.bind_text(2, vault_id);
        if (stmt.step(err))
            cursor_out = static_cast<std::uint64_t>(stmt.column_int64(0));
        return err;
    }

    Error insert_outbox(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view operation_id,
                        std::string_view record_id,
                        std::string_view collection,
                        std::uint64_t base_rev,
                        std::uint64_t local_rev,
                        std::uint32_t key_epoch,
                        RecordAction action,
                        RecordEncoding enc,
                        std::span<const std::uint8_t> wire_payload,
                        std::int64_t created_ms) const {
        Error err;
        auto stmt = sqlite::Statement::prepare(
            conn_,
            "INSERT INTO outbox("
            "  account_id, vault_id, operation_id, record_id, collection,"
            "  base_revision, local_revision, key_epoch, action, encoding, wire_payload, created_ms"
            ") VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12);",
            err);
        if (err)
            return err;
        (void)stmt.bind_text(1, account_id);
        (void)stmt.bind_text(2, vault_id);
        (void)stmt.bind_text(3, operation_id);
        (void)stmt.bind_text(4, record_id);
        (void)stmt.bind_text(5, collection);
        (void)stmt.bind_int64(6, static_cast<std::int64_t>(base_rev));
        (void)stmt.bind_int64(7, static_cast<std::int64_t>(local_rev));
        (void)stmt.bind_int64(8, static_cast<std::int64_t>(key_epoch));
        (void)stmt.bind_int(9, static_cast<int>(action));
        (void)stmt.bind_int(10, static_cast<int>(enc));
        (void)stmt.bind_blob(11, wire_payload);
        (void)stmt.bind_int64(12, created_ms);
        (void)stmt.step(err);
        if (err.code == ErrorCode::Conflict)
            return Error::make(ErrorCode::AlreadyExists, "operation_id already exists in outbox");
        return err;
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
        const std::string last_op_id = stmt.column_text(17);
        out.payload.clear();
        if (!include_payload)
            return Error::ok();

        std::vector<std::uint8_t> raw = stmt.column_blob(18);
        if (out.meta.encoding == RecordEncoding::Plaintext) {
            out.payload = std::move(raw);
            return Error::ok();
        }
        if (!codec_ || !codec_->is_encrypting())
            return Error::make(ErrorCode::EncryptionRequired, "record is encrypted; encrypting PayloadCodec required");
        const CodecContext ctx{
            .account_id = out.meta.account_id,
            .vault_id = out.meta.vault_id,
            .record_id = out.meta.record_id,
            .operation_id = last_op_id,
            .key_epoch = out.meta.key_epoch,
            .action = out.meta.action,
            .base_revision = out.meta.base_revision,
        };
        return codec_->open(ctx, raw, out.payload);
    }

    static void build_query_sql(const QueryOptions& opts,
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

        sql = explain ? "EXPLAIN QUERY PLAN " : "";
        sql += "SELECT account_id, vault_id, collection, record_id, parent_id, sort_key,"
               "       local_revision, server_revision, base_revision, key_epoch, action,"
               "       encoding, payload_is_json, payload_bytes, created_ms, updated_ms,"
               "       summary_json, last_operation_id";
        if (opts.include_payload) {
            sql += ", CASE WHEN payload_is_jsonb = 1 THEN CAST(json(payload) AS BLOB) ELSE payload END";
        }
        sql += " FROM records WHERE account_id=" + push_text(opts.account_id);
        sql += " AND vault_id=" + push_text(opts.vault_id);
        if (!opts.collection.empty())
            sql += " AND collection=" + push_text(opts.collection);
        if (!opts.parent_id.empty())
            sql += " AND parent_id=" + push_text(opts.parent_id);
        if (!opts.include_tombstones)
            sql += " AND action=1";
        if (opts.after_sort_key) {
            sql += opts.newest_first
                       ? (" AND sort_key < " + push_int(*opts.after_sort_key))
                       : (" AND sort_key > " + push_int(*opts.after_sort_key));
        }
        if (!opts.json_path.empty()) {
            const std::string p = push_text(opts.json_path);
            const std::string v = push_text(opts.json_equals);
            if (opts.filter_on_payload) {
                sql += " AND encoding=0 AND payload_is_json=1"
                       " AND CAST(json_extract(CASE WHEN payload_is_jsonb=1 THEN payload ELSE CAST(payload AS TEXT) END, " +
                       p + ") AS TEXT) = " + v;
            } else {
                sql += " AND summary_json <> '' AND CAST(json_extract(summary_json, " + p + ") AS TEXT) = " + v;
            }
        }
        sql += opts.newest_first
                   ? " ORDER BY sort_key DESC, record_id ASC"
                   : " ORDER BY sort_key ASC, record_id ASC";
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
                if (auto e = stmt.bind_text(idx, text_binds[ti++]))
                    return e;
            }
        }
        return Error::ok();
    }

    OpenOptions opts_;
    std::shared_ptr<PayloadCodec> codec_;
    sqlite::Connection conn_;
    std::uint32_t schema_version_ = 0;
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
        .wal = opts.wal,
        .busy_timeout_ms = opts.busy_timeout_ms,
        .page_size = opts.page_size,
        .cache_size_kib = opts.cache_size_kib,
        .foreign_keys = opts.foreign_keys,
    };
    auto conn = sqlite::Connection::open(conn_opts, err);
    if (err)
        return nullptr;

    std::uint32_t version = 0;
    err = sqlite::run_migrations(conn, k_schema_migrations, version);
    if (err)
        return nullptr;

    return std::make_unique<SqliteStore>(opts, std::move(codec), std::move(conn), version);
}

} // namespace pm::database::detail
