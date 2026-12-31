#pragma once

#include "pm/database/error.hpp"
#include "pm/database/types.hpp"

#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <string_view>
#include <vector>

struct sqlite3;
struct sqlite3_stmt;
struct sqlite3_blob;

namespace pm::database::sqlite {

struct Migration {
    std::uint32_t version = 0;
    std::string_view name;
    std::string_view sql;
};

enum class Durability : std::uint8_t {
    /// WAL + NORMAL: durable across process crash; recent commits can vanish on power loss.
    Normal = 1,
    /// WAL + FULL: syncs the WAL on every commit.
    Full = 2,
};

struct ConnectionOptions {
    std::filesystem::path path;
    bool read_only = false;
    bool wal = true;
    Durability durability = Durability::Normal;
    std::uint32_t busy_timeout_ms = 5000;
    std::uint32_t page_size = 16384;
    /// Page cache in KiB. Converted internally to SQLite's negative cache_size.
    std::uint32_t cache_kib = 32768;
    std::int64_t mmap_size_bytes = 64LL * 1024 * 1024;
    /// Limits retained -wal size after checkpoint reset (default 32 MiB).
    std::int64_t journal_size_limit_bytes = 32LL * 1024 * 1024;
    bool foreign_keys = true;
};

/**
 * RAII owner for a single sqlite3* handle.
 * Move-only; closes the handle deterministically on destruction.
 */
class Connection {
public:
    Connection() = default;
    ~Connection();
    Connection(Connection&& other) noexcept;
    Connection& operator=(Connection&& other) noexcept;
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    static Connection open(const ConnectionOptions& opts, Error& err);

    bool valid() const noexcept { return db_ != nullptr; }
    sqlite3* raw() const noexcept { return db_; }

    [[nodiscard]] Error exec(std::string_view sql) const;
    [[nodiscard]] Error pragma_int64(std::string_view pragma_sql, std::int64_t& out) const;
    [[nodiscard]] Error pragma_text(std::string_view pragma_sql, std::string& out) const;
    [[nodiscard]] Error checkpoint_wal(CheckpointMode mode = CheckpointMode::Truncate) const;
    [[nodiscard]] bool probe_jsonb() const;
    [[nodiscard]] bool in_transaction() const noexcept;

    static std::string lib_version();
    static int lib_version_number();
    static bool supports_jsonb();
    static bool supports_fts5();

private:
    explicit Connection(sqlite3* db) noexcept : db_(db) {}
    sqlite3* db_ = nullptr;
};

/**
 * RAII owner for a compiled sqlite3_stmt*.
 *
 * Supports both one-shot (`prepare`) and long-lived cached statements
 * (`prepare_persistent` with `SQLITE_PREPARE_PERSISTENT`), plus zero-copy
 * `SQLITE_STATIC` bindings and non-owning column views.
 */
class Statement {
public:
    Statement() = default;
    ~Statement();
    Statement(Statement&& other) noexcept;
    Statement& operator=(Statement&& other) noexcept;
    Statement(const Statement&) = delete;
    Statement& operator=(const Statement&) = delete;

    static Statement prepare(const Connection& conn, std::string_view sql, Error& err);
    static Statement prepare_persistent(const Connection& conn, std::string_view sql, Error& err);

    bool valid() const noexcept { return stmt_ != nullptr; }
    sqlite3_stmt* raw() const noexcept { return stmt_; }

    [[nodiscard]] Error reset() const;
    [[nodiscard]] Error bind_null(int index) const;
    [[nodiscard]] Error bind_int(int index, int value) const;
    [[nodiscard]] Error bind_int64(int index, std::int64_t value) const;
    /// Copies the buffer into SQLite (`SQLITE_TRANSIENT`). Safe for temporaries.
    [[nodiscard]] Error bind_text(int index, std::string_view value) const;
    [[nodiscard]] Error bind_blob(int index, std::span<const std::uint8_t> value) const;
    /// Zero-copy binding (`SQLITE_STATIC`). Caller guarantees `value` stays alive until `reset()`.
    [[nodiscard]] Error bind_text_static(int index, std::string_view value) const;
    [[nodiscard]] Error bind_blob_static(int index, std::span<const std::uint8_t> value) const;

    /// Returns true if a row is available (SQLITE_ROW), false on SQLITE_DONE.
    bool step(Error& err) const;

    bool column_is_null(int col) const;
    int column_int(int col) const;
    std::int64_t column_int64(int col) const;
    std::string column_text(int col) const;
    std::vector<std::uint8_t> column_blob(int col) const;
    /// Non-owning views valid until the next `step()`, `reset()`, or statement destruction.
    std::string_view column_text_view(int col) const;
    std::span<const std::uint8_t> column_blob_view(int col) const;

private:
    Statement(sqlite3* db, sqlite3_stmt* stmt) noexcept : db_(db), stmt_(stmt) {}
    sqlite3* db_ = nullptr;
    sqlite3_stmt* stmt_ = nullptr;
};

/**
 * RAII guard that resets and clears bindings on a cached `Statement` on scope exit.
 */
class StatementResetGuard {
public:
    explicit StatementResetGuard(const Statement& stmt) noexcept : stmt_(&stmt) {}
    ~StatementResetGuard() {
        if (stmt_ && stmt_->valid())
            (void)stmt_->reset();
    }
    StatementResetGuard(const StatementResetGuard&) = delete;
    StatementResetGuard& operator=(const StatementResetGuard&) = delete;

private:
    const Statement* stmt_ = nullptr;
};

/**
 * RAII owner for SQLite incremental BLOB I/O (`sqlite3_blob_open`).
 * Reads or writes slices of multi-MiB blobs without loading the whole row.
 */
class BlobHandle {
public:
    BlobHandle() = default;
    ~BlobHandle();
    BlobHandle(BlobHandle&& other) noexcept;
    BlobHandle& operator=(BlobHandle&& other) noexcept;
    BlobHandle(const BlobHandle&) = delete;
    BlobHandle& operator=(const BlobHandle&) = delete;

    static BlobHandle open_readonly(const Connection& conn,
                                    const char* table,
                                    const char* column,
                                    std::int64_t rowid,
                                    Error& err);

    bool valid() const noexcept { return blob_ != nullptr; }
    std::size_t size() const noexcept;
    [[nodiscard]] Error read(std::size_t offset, std::span<std::uint8_t> dst) const;
    [[nodiscard]] Error reopen(std::int64_t rowid) const;

private:
    BlobHandle(sqlite3* db, sqlite3_blob* blob) noexcept : db_(db), blob_(blob) {}
    sqlite3* db_ = nullptr;
    sqlite3_blob* blob_ = nullptr;
};

/**
 * RAII IMMEDIATE transaction guard. Rolls back automatically unless committed.
 */
class Transaction {
public:
    Transaction() = default;
    ~Transaction();
    Transaction(Transaction&& other) noexcept;
    Transaction& operator=(Transaction&& other) noexcept;
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

    static Transaction begin_immediate(const Connection& conn, Error& err);

    [[nodiscard]] Error commit();
    void rollback() noexcept;
    bool active() const noexcept { return active_; }

private:
    explicit Transaction(sqlite3* db) noexcept : db_(db), active_(true) {}
    sqlite3* db_ = nullptr;
    bool active_ = false;
};

/// Read the authoritative schema version from `schema_migrations`, falling back to `user_version`.
[[nodiscard]] Error read_schema_version(const Connection& conn, std::uint32_t& version_out);

/// Apply forward-only migrations under one IMMEDIATE transaction.
[[nodiscard]] Error run_migrations(const Connection& conn,
                                   std::span<const Migration> migrations,
                                   std::uint32_t& current_version_out);

} // namespace pm::database::sqlite
