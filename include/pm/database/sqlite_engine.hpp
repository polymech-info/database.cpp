#pragma once

#include "pm/database/error.hpp"

#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <string_view>
#include <vector>

struct sqlite3;
struct sqlite3_stmt;

namespace pm::database::sqlite {

struct Migration {
    std::uint32_t version = 0;
    std::string_view name;
    std::string_view sql;
};

struct ConnectionOptions {
    std::filesystem::path path;
    bool wal = true;
    std::uint32_t busy_timeout_ms = 5000;
    std::uint32_t page_size = 4096;
    std::int32_t cache_size_kib = -16384;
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

    Error exec(std::string_view sql) const;
    Error pragma_int64(std::string_view pragma_sql, std::int64_t& out) const;
    Error pragma_text(std::string_view pragma_sql, std::string& out) const;
    Error checkpoint_wal() const;

    static std::string lib_version();
    static bool supports_jsonb();
    static bool supports_fts5();

private:
    explicit Connection(sqlite3* db) noexcept : db_(db) {}
    sqlite3* db_ = nullptr;
};

/**
 * RAII owner for a compiled sqlite3_stmt*.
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

    bool valid() const noexcept { return stmt_ != nullptr; }
    sqlite3_stmt* raw() const noexcept { return stmt_; }

    Error reset() const;
    Error bind_null(int index) const;
    Error bind_int(int index, int value) const;
    Error bind_int64(int index, std::int64_t value) const;
    Error bind_text(int index, std::string_view value) const;
    Error bind_blob(int index, std::span<const std::uint8_t> value) const;

    /// Returns true if a row is available (SQLITE_ROW), false on SQLITE_DONE.
    bool step(Error& err) const;

    bool column_is_null(int col) const;
    int column_int(int col) const;
    std::int64_t column_int64(int col) const;
    std::string column_text(int col) const;
    std::vector<std::uint8_t> column_blob(int col) const;

private:
    Statement(sqlite3* db, sqlite3_stmt* stmt) noexcept : db_(db), stmt_(stmt) {}
    sqlite3* db_ = nullptr;
    sqlite3_stmt* stmt_ = nullptr;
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

    Error commit();
    void rollback() noexcept;
    bool active() const noexcept { return active_; }

private:
    explicit Transaction(const Connection* conn) noexcept : conn_(conn), active_(true) {}
    const Connection* conn_ = nullptr;
    bool active_ = false;
};

/// Apply forward-only migrations inside per-version IMMEDIATE transactions.
Error run_migrations(const Connection& conn,
                     std::span<const Migration> migrations,
                     std::uint32_t& current_version_out);

} // namespace pm::database::sqlite
