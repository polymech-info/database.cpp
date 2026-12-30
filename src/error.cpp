#include "pm/database/error.hpp"
#include "pm/database/types.hpp"

namespace pm::database {

Error Error::make(ErrorCode code, std::string message) {
    return Error{code, std::move(message)};
}

const char* error_code_name(ErrorCode code) noexcept {
    switch (code) {
    case ErrorCode::Ok: return "ok";
    case ErrorCode::InvalidArgument: return "invalid_argument";
    case ErrorCode::NotFound: return "not_found";
    case ErrorCode::AlreadyExists: return "already_exists";
    case ErrorCode::Conflict: return "conflict";
    case ErrorCode::Tombstoned: return "tombstoned";
    case ErrorCode::PayloadTooLarge: return "payload_too_large";
    case ErrorCode::MalformedJson: return "malformed_json";
    case ErrorCode::AccountScopeMismatch: return "account_scope_mismatch";
    case ErrorCode::EpochStale: return "epoch_stale";
    case ErrorCode::EncryptionRequired: return "encryption_required";
    case ErrorCode::DecryptionFailed: return "decryption_failed";
    case ErrorCode::Busy: return "busy";
    case ErrorCode::Corrupt: return "corrupt";
    case ErrorCode::MigrationFailed: return "migration_failed";
    case ErrorCode::BackendUnavailable: return "backend_unavailable";
    case ErrorCode::IoError: return "io_error";
    case ErrorCode::InjectedFault: return "injected_fault";
    }
    return "unknown";
}

const char* backend_kind_name(BackendKind kind) noexcept {
    switch (kind) {
    case BackendKind::Sqlite: return "sqlite";
    case BackendKind::Memory: return "memory";
    }
    return "unknown";
}

const char* json_storage_mode_name(JsonStorageMode mode) noexcept {
    switch (mode) {
    case JsonStorageMode::Text: return "text";
    case JsonStorageMode::Jsonb: return "jsonb";
    }
    return "unknown";
}

const char* payload_layout_name(PayloadLayout layout) noexcept {
    switch (layout) {
    case PayloadLayout::Inline: return "inline";
    case PayloadLayout::SplitTable: return "split";
    }
    return "unknown";
}

const char* record_action_name(RecordAction action) noexcept {
    switch (action) {
    case RecordAction::Upsert: return "upsert";
    case RecordAction::Tombstone: return "tombstone";
    }
    return "unknown";
}

const char* record_encoding_name(RecordEncoding encoding) noexcept {
    switch (encoding) {
    case RecordEncoding::Plaintext: return "plaintext";
    case RecordEncoding::Encrypted: return "encrypted";
    }
    return "unknown";
}

} // namespace pm::database
