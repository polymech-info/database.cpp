#include "pm/database/sqlite_engine.hpp"

#include <sqlite3.h>

#include <cstring>
#include <limits>
#include <string>
#include <utility>

namespace pm::database::sqlite {
namespace {

std::string path_to_utf8(const std::filesystem::path& p) {
    if (p.empty())
        return ":memory:";
#if defined(__cpp_char8_t)
    const auto u8 = p.u8string();
    return std::string(reinterpret_cast<const char*>(u8.data()), u8.size());
#else
    return p.u8string();
#endif
}

bool sql_has_executable_tail(const char* tail) {
    if (!tail)
        return false;
    while (*tail != '\0') {
        if (*tail == ' ' || *tail == '\t' || *tail == '\n' || *tail == '\r' || *tail == '\f' || *tail == '\v') {
            ++tail;
            continue;
        }
        if (tail[0] == '-' && tail[1] == '-') {
            tail += 2;
            while (*tail != '\0' && *tail != '\n')
                ++tail;
            continue;
        }
        if (tail[0] == '/' && tail[1] == '*') {
            tail += 2;
            while (*tail != '\0' && !(tail[0] == '*' && tail[1] == '/'))
                ++tail;
            if (*tail != '\0')
                tail += 2;
            continue;
        }
        return true;
    }
    return false;
}

Error map_sqlite_error(sqlite3* db, int rc, std::string_view context) {
    const char* msg = db ? sqlite3_errmsg(db) : sqlite3_errstr(rc);
    std::string text(context);
    text += ": ";
    text += msg ? msg : "unknown sqlite error";
    const int base = rc & 0xFF;
    if (base == SQLITE_BUSY)
        return Error::make(ErrorCode::Busy, std::move(text));
    if (base == SQLITE_LOCKED)
        return Error::make(ErrorCode::Locked, std::move(text));
    if (base == SQLITE_CORRUPT || base == SQLITE_NOTADB)
        return Error::make(ErrorCode::Corrupt, std::move(text));
    if (base == SQLITE_CONSTRAINT)
        return Error::make(ErrorCode::Conflict, std::move(text));
    if (base == SQLITE_IOERR || base == SQLITE_FULL || base == SQLITE_CANTOPEN || base == SQLITE_READONLY)
        return Error::make(ErrorCode::IoError, std::move(text));
    return Error::make(ErrorCode::IoError, std::move(text));
}

Error exec_raw(sqlite3* db, const char* sql) {
    if (!db)
        return Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
    char* errmsg = nullptr;
    const int rc = sqlite3_exec(db, sql, nullptr, nullptr, &errmsg);
    if (rc != SQLITE_OK) {
        std::string text = errmsg ? errmsg : sqlite3_errmsg(db);
        if (errmsg)
            sqlite3_free(errmsg);
        return map_sqlite_error(db, rc, text);
    }
    return Error::ok();
}

} // namespace

Connection::~Connection() {
    if (db_) {
        sqlite3_close_v2(db_);
        db_ = nullptr;
    }
}

Connection::Connection(Connection&& other) noexcept : db_(std::exchange(other.db_, nullptr)) {}

Connection& Connection::operator=(Connection&& other) noexcept {
    if (this != &other) {
        if (db_)
            sqlite3_close_v2(db_);
        db_ = std::exchange(other.db_, nullptr);
    }
    return *this;
}

Connection Connection::open(const ConnectionOptions& opts, Error& err) {
    err = Error::ok();
    const std::string utf8 = path_to_utf8(opts.path);
    const bool in_memory = (utf8 == ":memory:");

    if (!in_memory && !opts.read_only && opts.path.has_parent_path()) {
        std::error_code ec;
        std::filesystem::create_directories(opts.path.parent_path(), ec);
        if (ec) {
            err = Error::make(ErrorCode::IoError, "failed to create database parent directory: " + ec.message());
            return {};
        }
    }

    sqlite3* raw = nullptr;
    const int flags = opts.read_only
                          ? (SQLITE_OPEN_READONLY | SQLITE_OPEN_FULLMUTEX | SQLITE_OPEN_URI)
                          : (SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX | SQLITE_OPEN_URI);
    const int rc = sqlite3_open_v2(utf8.c_str(), &raw, flags, nullptr);
    if (rc != SQLITE_OK) {
        err = map_sqlite_error(raw, rc, "sqlite3_open_v2");
        if (raw)
            sqlite3_close_v2(raw);
        return {};
    }

    Connection conn(raw);
    sqlite3_busy_timeout(conn.db_, static_cast<int>(opts.busy_timeout_ms));

    if (opts.read_only) {
        (void)conn.exec("PRAGMA query_only = ON;");
    } else {
        if (opts.page_size != 0 && !in_memory) {
            // Takes effect only on a freshly created empty DB; harmless no-op otherwise.
            (void)conn.exec("PRAGMA page_size = " + std::to_string(opts.page_size) + ";");
        }
        if (opts.foreign_keys) {
            if (auto e = conn.exec("PRAGMA foreign_keys = ON;")) {
                err = std::move(e);
                return {};
            }
        }
        if (opts.wal && !in_memory) {
            std::string mode;
            if (auto e = conn.pragma_text("PRAGMA journal_mode = WAL;", mode)) {
                err = std::move(e);
                return {};
            }
            if (mode != "wal" && mode != "WAL") {
                err = Error::make(ErrorCode::BackendUnavailable,
                                  "SQLite WAL unavailable, actual mode: " + mode);
                return {};
            }
            const char* sync = (opts.durability == Durability::Full) ? "FULL" : "NORMAL";
            if (auto e = conn.exec(std::string("PRAGMA synchronous = ") + sync + ";")) {
                err = std::move(e);
                return {};
            }
            if (opts.journal_size_limit_bytes > 0) {
                (void)conn.exec("PRAGMA journal_size_limit = " +
                                std::to_string(opts.journal_size_limit_bytes) + ";");
            }
        }
    }
    if (opts.cache_kib != 0) {
        const auto cache_pragma = -static_cast<std::int32_t>(opts.cache_kib);
        if (auto e = conn.exec("PRAGMA cache_size = " + std::to_string(cache_pragma) + ";")) {
            err = std::move(e);
            return {};
        }
    }
    if (opts.mmap_size_bytes > 0 && !in_memory) {
        (void)conn.exec("PRAGMA mmap_size = " + std::to_string(opts.mmap_size_bytes) + ";");
    } else if (!in_memory) {
        (void)conn.exec("PRAGMA mmap_size = 0;");
    }
    (void)conn.exec("PRAGMA temp_store = MEMORY;");
    return conn;
}

Error Connection::exec(std::string_view sql) const {
    if (!db_)
        return Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
    std::string copy(sql);
    char* errmsg = nullptr;
    const int rc = sqlite3_exec(db_, copy.c_str(), nullptr, nullptr, &errmsg);
    if (rc != SQLITE_OK) {
        std::string text = errmsg ? errmsg : sqlite3_errmsg(db_);
        if (errmsg)
            sqlite3_free(errmsg);
        return map_sqlite_error(db_, rc, text);
    }
    return Error::ok();
}

Error Connection::pragma_int64(std::string_view pragma_sql, std::int64_t& out) const {
    Error err;
    auto stmt = Statement::prepare(*this, pragma_sql, err);
    if (err)
        return err;
    if (!stmt.step(err)) {
        if (err)
            return err;
        return Error::make(ErrorCode::NotFound, "pragma returned no rows");
    }
    out = stmt.column_int64(0);
    return Error::ok();
}

Error Connection::pragma_text(std::string_view pragma_sql, std::string& out) const {
    Error err;
    auto stmt = Statement::prepare(*this, pragma_sql, err);
    if (err)
        return err;
    if (!stmt.step(err)) {
        if (err)
            return err;
        return Error::make(ErrorCode::NotFound, "pragma returned no rows");
    }
    out = stmt.column_text(0);
    return Error::ok();
}

bool Connection::in_transaction() const noexcept {
    return db_ && sqlite3_get_autocommit(db_) == 0;
}

Error Connection::checkpoint_wal(CheckpointMode mode) const {
    if (!db_)
        return Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
    int log_frames = 0;
    int ckpt_frames = 0;
    const int sqlite_mode = (mode == CheckpointMode::Passive) ? SQLITE_CHECKPOINT_PASSIVE
                                                              : SQLITE_CHECKPOINT_TRUNCATE;
    const int rc = sqlite3_wal_checkpoint_v2(db_, nullptr, sqlite_mode, &log_frames, &ckpt_frames);
    if (rc != SQLITE_OK)
        return map_sqlite_error(db_, rc, "sqlite3_wal_checkpoint_v2");
    return Error::ok();
}

bool Connection::probe_jsonb() const {
    if (!db_ || !supports_jsonb())
        return false;
    sqlite3_stmt* stmt = nullptr;
    const int rc = sqlite3_prepare_v2(db_, "SELECT jsonb('{}');", -1, &stmt, nullptr);
    if (rc != SQLITE_OK || !stmt) {
        if (stmt)
            sqlite3_finalize(stmt);
        return false;
    }
    const int step_rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    return step_rc == SQLITE_ROW;
}

std::string Connection::lib_version() {
    return sqlite3_libversion();
}

int Connection::lib_version_number() {
    return sqlite3_libversion_number();
}

bool Connection::supports_jsonb() {
    return sqlite3_libversion_number() >= 3045000;
}

bool Connection::supports_fts5() {
    return sqlite3_compileoption_used("ENABLE_FTS5") != 0;
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
        stmt_ = nullptr;
    }
}

Statement::Statement(Statement&& other) noexcept
    : db_(std::exchange(other.db_, nullptr)),
      stmt_(std::exchange(other.stmt_, nullptr)) {}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_)
            sqlite3_finalize(stmt_);
        db_ = std::exchange(other.db_, nullptr);
        stmt_ = std::exchange(other.stmt_, nullptr);
    }
    return *this;
}

Statement Statement::prepare(const Connection& conn, std::string_view sql, Error& err) {
    err = Error::ok();
    if (!conn.valid()) {
        err = Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
        return {};
    }
    if (sql.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        err = Error::make(ErrorCode::InvalidArgument, "SQL exceeds SQLite int length");
        return {};
    }
    const std::string sql_copy(sql);
    sqlite3_stmt* raw = nullptr;
    const char* tail = nullptr;
    const int rc = sqlite3_prepare_v2(conn.raw(), sql_copy.c_str(), static_cast<int>(sql_copy.size()), &raw, &tail);
    if (rc != SQLITE_OK) {
        err = map_sqlite_error(conn.raw(), rc, "sqlite3_prepare_v2");
        return {};
    }
    if (!raw) {
        err = Error::make(ErrorCode::InvalidArgument, "SQL contains no executable statement");
        return {};
    }
    if (sql_has_executable_tail(tail)) {
        sqlite3_finalize(raw);
        err = Error::make(ErrorCode::InvalidArgument, "SQL contains more than one statement");
        return {};
    }
    return Statement(conn.raw(), raw);
}

Statement Statement::prepare_persistent(const Connection& conn, std::string_view sql, Error& err) {
    err = Error::ok();
    if (!conn.valid()) {
        err = Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
        return {};
    }
    if (sql.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        err = Error::make(ErrorCode::InvalidArgument, "SQL exceeds SQLite int length");
        return {};
    }
    const std::string sql_copy(sql);
    sqlite3_stmt* raw = nullptr;
    const char* tail = nullptr;
    const int rc = sqlite3_prepare_v3(
        conn.raw(), sql_copy.c_str(), static_cast<int>(sql_copy.size()), SQLITE_PREPARE_PERSISTENT, &raw, &tail);
    if (rc != SQLITE_OK) {
        err = map_sqlite_error(conn.raw(), rc, "sqlite3_prepare_v3");
        return {};
    }
    if (!raw) {
        err = Error::make(ErrorCode::InvalidArgument, "SQL contains no executable statement");
        return {};
    }
    if (sql_has_executable_tail(tail)) {
        sqlite3_finalize(raw);
        err = Error::make(ErrorCode::InvalidArgument, "SQL contains more than one statement");
        return {};
    }
    return Statement(conn.raw(), raw);
}

Error Statement::reset() const {
    if (!stmt_)
        return Error::make(ErrorCode::InvalidArgument, "statement is closed");
    const int reset_rc = sqlite3_reset(stmt_);
    const int clear_rc = sqlite3_clear_bindings(stmt_);
    if (reset_rc != SQLITE_OK)
        return map_sqlite_error(db_, reset_rc, "sqlite3_reset");
    if (clear_rc != SQLITE_OK)
        return map_sqlite_error(db_, clear_rc, "sqlite3_clear_bindings");
    return Error::ok();
}

Error Statement::bind_null(int index) const {
    const int rc = sqlite3_bind_null(stmt_, index);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_null");
}

Error Statement::bind_int(int index, int value) const {
    const int rc = sqlite3_bind_int(stmt_, index, value);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_int");
}

Error Statement::bind_int64(int index, std::int64_t value) const {
    const int rc = sqlite3_bind_int64(stmt_, index, static_cast<sqlite3_int64>(value));
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_int64");
}

Error Statement::bind_text(int index, std::string_view value) const {
    if (value.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        return Error::make(ErrorCode::PayloadTooLarge, "text binding exceeds SQLite int length");
    const char* ptr = value.empty() ? "" : value.data();
    const int rc = sqlite3_bind_text(stmt_, index, ptr, static_cast<int>(value.size()), SQLITE_TRANSIENT);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_text");
}

Error Statement::bind_blob(int index, std::span<const std::uint8_t> value) const {
    if (value.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        return Error::make(ErrorCode::PayloadTooLarge, "blob binding exceeds SQLite int length");
    const void* ptr = value.empty() ? static_cast<const void*>("") : static_cast<const void*>(value.data());
    const int rc = sqlite3_bind_blob(stmt_, index, ptr, static_cast<int>(value.size()), SQLITE_TRANSIENT);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_blob");
}

Error Statement::bind_text_static(int index, std::string_view value) const {
    if (value.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        return Error::make(ErrorCode::PayloadTooLarge, "text binding exceeds SQLite int length");
    const char* ptr = value.empty() ? "" : value.data();
    const int rc = sqlite3_bind_text(stmt_, index, ptr, static_cast<int>(value.size()), SQLITE_STATIC);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_text(static)");
}

Error Statement::bind_blob_static(int index, std::span<const std::uint8_t> value) const {
    if (value.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        return Error::make(ErrorCode::PayloadTooLarge, "blob binding exceeds SQLite int length");
    const void* ptr = value.empty() ? static_cast<const void*>("") : static_cast<const void*>(value.data());
    const int rc = sqlite3_bind_blob(stmt_, index, ptr, static_cast<int>(value.size()), SQLITE_STATIC);
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_bind_blob(static)");
}

bool Statement::step(Error& err) const {
    err = Error::ok();
    const int rc = sqlite3_step(stmt_);
    if (rc == SQLITE_ROW)
        return true;
    if (rc == SQLITE_DONE)
        return false;
    err = map_sqlite_error(db_, rc, "sqlite3_step");
    return false;
}

bool Statement::column_is_null(int col) const {
    return sqlite3_column_type(stmt_, col) == SQLITE_NULL;
}

int Statement::column_int(int col) const {
    return sqlite3_column_int(stmt_, col);
}

std::int64_t Statement::column_int64(int col) const {
    return static_cast<std::int64_t>(sqlite3_column_int64(stmt_, col));
}

std::string Statement::column_text(int col) const {
    const auto sv = column_text_view(col);
    return std::string(sv.data(), sv.size());
}

std::vector<std::uint8_t> Statement::column_blob(int col) const {
    const auto view = column_blob_view(col);
    return std::vector<std::uint8_t>(view.begin(), view.end());
}

std::string_view Statement::column_text_view(int col) const {
    const unsigned char* text = sqlite3_column_text(stmt_, col);
    const int bytes = sqlite3_column_bytes(stmt_, col);
    if (!text || bytes <= 0)
        return {};
    return std::string_view(reinterpret_cast<const char*>(text), static_cast<std::size_t>(bytes));
}

std::span<const std::uint8_t> Statement::column_blob_view(int col) const {
    const void* data = sqlite3_column_blob(stmt_, col);
    const int bytes = sqlite3_column_bytes(stmt_, col);
    if (!data || bytes <= 0)
        return {};
    return std::span<const std::uint8_t>(static_cast<const std::uint8_t*>(data), static_cast<std::size_t>(bytes));
}

BlobHandle::~BlobHandle() {
    if (blob_) {
        sqlite3_blob_close(blob_);
        blob_ = nullptr;
    }
}

BlobHandle::BlobHandle(BlobHandle&& other) noexcept
    : db_(std::exchange(other.db_, nullptr)),
      blob_(std::exchange(other.blob_, nullptr)) {}

BlobHandle& BlobHandle::operator=(BlobHandle&& other) noexcept {
    if (this != &other) {
        if (blob_)
            sqlite3_blob_close(blob_);
        db_ = std::exchange(other.db_, nullptr);
        blob_ = std::exchange(other.blob_, nullptr);
    }
    return *this;
}

BlobHandle BlobHandle::open_readonly(const Connection& conn,
                                     const char* table,
                                     const char* column,
                                     std::int64_t rowid,
                                     Error& err) {
    err = Error::ok();
    if (!conn.valid()) {
        err = Error::make(ErrorCode::InvalidArgument, "sqlite connection is closed");
        return {};
    }
    sqlite3_blob* raw = nullptr;
    const int rc = sqlite3_blob_open(conn.raw(), "main", table, column, static_cast<sqlite3_int64>(rowid), 0, &raw);
    if (rc != SQLITE_OK) {
        err = map_sqlite_error(conn.raw(), rc, "sqlite3_blob_open");
        return {};
    }
    return BlobHandle(conn.raw(), raw);
}

std::size_t BlobHandle::size() const noexcept {
    if (!blob_)
        return 0;
    const int n = sqlite3_blob_bytes(blob_);
    return n > 0 ? static_cast<std::size_t>(n) : 0;
}

Error BlobHandle::read(std::size_t offset, std::span<std::uint8_t> dst) const {
    if (!blob_)
        return Error::make(ErrorCode::InvalidArgument, "blob handle is closed");
    if (dst.empty())
        return Error::ok();
    if (offset > static_cast<std::size_t>(std::numeric_limits<int>::max()) ||
        dst.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return Error::make(ErrorCode::InvalidArgument, "blob read offset/length exceeds SQLite int range");
    }
    const int rc = sqlite3_blob_read(blob_, dst.data(), static_cast<int>(dst.size()), static_cast<int>(offset));
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_blob_read");
}

Error BlobHandle::reopen(std::int64_t rowid) const {
    if (!blob_)
        return Error::make(ErrorCode::InvalidArgument, "blob handle is closed");
    const int rc = sqlite3_blob_reopen(blob_, static_cast<sqlite3_int64>(rowid));
    return rc == SQLITE_OK ? Error::ok() : map_sqlite_error(db_, rc, "sqlite3_blob_reopen");
}

Transaction::~Transaction() {
    rollback();
}

Transaction::Transaction(Transaction&& other) noexcept
    : db_(std::exchange(other.db_, nullptr)),
      active_(std::exchange(other.active_, false)) {}

Transaction& Transaction::operator=(Transaction&& other) noexcept {
    if (this != &other) {
        rollback();
        db_ = std::exchange(other.db_, nullptr);
        active_ = std::exchange(other.active_, false);
    }
    return *this;
}

Transaction Transaction::begin_immediate(const Connection& conn, Error& err) {
    err = conn.exec("BEGIN IMMEDIATE;");
    if (err)
        return {};
    return Transaction(conn.raw());
}

Error Transaction::commit() {
    if (!active_ || !db_)
        return Error::ok();
    auto err = exec_raw(db_, "COMMIT;");
    if (!err || sqlite3_get_autocommit(db_))
        active_ = false;
    return err;
}

void Transaction::rollback() noexcept {
    if (!active_ || !db_)
        return;
    for (int attempt = 0; attempt < 3; ++attempt) {
        (void)exec_raw(db_, "ROLLBACK;");
        if (sqlite3_get_autocommit(db_)) {
            active_ = false;
            return;
        }
    }
}

Error read_schema_version(const Connection& conn, std::uint32_t& version_out) {
    version_out = 0;
    Error err;
    auto exists = Statement::prepare(
        conn,
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations';",
        err);
    if (err)
        return err;
    const bool has_table = exists.step(err);
    if (err)
        return err;
    if (has_table) {
        auto stmt = Statement::prepare(conn, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations;", err);
        if (err)
            return err;
        if (stmt.step(err))
            version_out = static_cast<std::uint32_t>(stmt.column_int64(0));
        return err;
    }
    std::int64_t uv = 0;
    if (auto e = conn.pragma_int64("PRAGMA user_version;", uv))
        return e;
    version_out = static_cast<std::uint32_t>(uv);
    return Error::ok();
}

Error run_migrations(const Connection& conn,
                     std::span<const Migration> migrations,
                     std::uint32_t& current_version_out) {
    current_version_out = 0;
    std::uint32_t max_supported = 0;
    for (const auto& m : migrations) {
        if (m.version == 0)
            return Error::make(ErrorCode::MigrationFailed, "migration version must be > 0");
        if (m.version > max_supported)
            max_supported = m.version;
    }

    Error err;
    auto tx = Transaction::begin_immediate(conn, err);
    if (err)
        return Error::make(ErrorCode::MigrationFailed, err.message);

    if (auto e = conn.exec(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "  version INTEGER PRIMARY KEY,"
            "  name TEXT NOT NULL,"
            "  applied_ms INTEGER NOT NULL"
            ");")) {
        return Error::make(ErrorCode::MigrationFailed, "create schema_migrations failed: " + e.message);
    }

    if (auto e = read_schema_version(conn, current_version_out))
        return Error::make(ErrorCode::MigrationFailed, e.message);
    if (current_version_out > max_supported) {
        return Error::make(ErrorCode::MigrationFailed,
                           "database schema version " + std::to_string(current_version_out) +
                               " is newer than this build supports (" + std::to_string(max_supported) + ")");
    }

    for (const auto& m : migrations) {
        if (m.version <= current_version_out)
            continue;

        if (auto e = conn.exec(m.sql))
            return Error::make(ErrorCode::MigrationFailed,
                               "migration v" + std::to_string(m.version) + " (" + std::string(m.name) + ") failed: " + e.message);

        auto ins = Statement::prepare(
            conn,
            "INSERT INTO schema_migrations(version, name, applied_ms) "
            "VALUES(?1, ?2, CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER));",
            err);
        if (err)
            return Error::make(ErrorCode::MigrationFailed, err.message);
        if (auto e = ins.bind_int64(1, static_cast<std::int64_t>(m.version)))
            return Error::make(ErrorCode::MigrationFailed, e.message);
        if (auto e = ins.bind_text_static(2, m.name))
            return Error::make(ErrorCode::MigrationFailed, e.message);
        (void)ins.step(err);
        if (err)
            return Error::make(ErrorCode::MigrationFailed, err.message);
        current_version_out = m.version;
    }

    if (auto e = conn.exec("PRAGMA user_version = " + std::to_string(current_version_out) + ";"))
        return Error::make(ErrorCode::MigrationFailed, "failed to update user_version: " + e.message);

    if (auto e = tx.commit())
        return Error::make(ErrorCode::MigrationFailed, e.message);
    return Error::ok();
}

} // namespace pm::database::sqlite
