#pragma once

#include <cstdint>
#include <string>

namespace pm::database {

enum class ErrorCode : std::uint16_t {
    Ok = 0,
    InvalidArgument,
    NotFound,
    AlreadyExists,
    Conflict,
    Tombstoned,
    PayloadTooLarge,
    MalformedJson,
    AccountScopeMismatch,
    EpochStale,
    EncryptionRequired,
    DecryptionFailed,
    Busy,
    Locked,
    Cancelled,
    DeadlineExceeded,
    Corrupt,
    MigrationFailed,
    BackendUnavailable,
    IoError,
    InjectedFault,
    Superseded,
};

/**
 * Typed failure value. `operator bool()` is true on failure, so
 * `if (auto err = store->put_record(...)) return err;` reads directly.
 */
struct Error {
    ErrorCode code = ErrorCode::Ok;
    std::string message;

    explicit operator bool() const noexcept { return code != ErrorCode::Ok; }

    static Error ok() noexcept { return {}; }
    static Error make(ErrorCode code, std::string message);
};

const char* error_code_name(ErrorCode code) noexcept;

} // namespace pm::database
