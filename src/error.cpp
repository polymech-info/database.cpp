#include "pm/database/error.hpp"
#include "pm/database/sync/types.hpp"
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
    case ErrorCode::Locked: return "locked";
    case ErrorCode::Cancelled: return "cancelled";
    case ErrorCode::DeadlineExceeded: return "deadline_exceeded";
    case ErrorCode::Corrupt: return "corrupt";
    case ErrorCode::MigrationFailed: return "migration_failed";
    case ErrorCode::BackendUnavailable: return "backend_unavailable";
    case ErrorCode::IoError: return "io_error";
    case ErrorCode::InjectedFault: return "injected_fault";
    case ErrorCode::Superseded: return "superseded";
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

SyncErrorCode parse_sync_error_code(std::string_view code) noexcept {
    if (code.empty() || code == "ok")
        return SyncErrorCode::Ok;
    if (code == "forbidden")
        return SyncErrorCode::Forbidden;
    if (code == "revoked")
        return SyncErrorCode::Revoked;
    if (code == "unauthorized")
        return SyncErrorCode::Unauthorized;
    if (code == "token_expired")
        return SyncErrorCode::TokenExpired;
    if (code == "conflict")
        return SyncErrorCode::Conflict;
    if (code == "tombstoned")
        return SyncErrorCode::Tombstoned;
    if (code == "operation_mismatch")
        return SyncErrorCode::OperationMismatch;
    if (code == "cursor_expired")
        return SyncErrorCode::CursorExpired;
    if (code == "encryption_required")
        return SyncErrorCode::EncryptionRequired;
    if (code == "snapshot_mismatch")
        return SyncErrorCode::SnapshotMismatch;
    if (code == "cancelled")
        return SyncErrorCode::Cancelled;
    if (code == "deadline_exceeded")
        return SyncErrorCode::DeadlineExceeded;
    return SyncErrorCode::Error;
}

const char* sync_error_code_name(SyncErrorCode code) noexcept {
    switch (code) {
    case SyncErrorCode::Ok: return "ok";
    case SyncErrorCode::Forbidden: return "forbidden";
    case SyncErrorCode::Revoked: return "revoked";
    case SyncErrorCode::Unauthorized: return "unauthorized";
    case SyncErrorCode::TokenExpired: return "token_expired";
    case SyncErrorCode::Conflict: return "conflict";
    case SyncErrorCode::Tombstoned: return "tombstoned";
    case SyncErrorCode::OperationMismatch: return "operation_mismatch";
    case SyncErrorCode::CursorExpired: return "cursor_expired";
    case SyncErrorCode::EncryptionRequired: return "encryption_required";
    case SyncErrorCode::SnapshotMismatch: return "snapshot_mismatch";
    case SyncErrorCode::Cancelled: return "cancelled";
    case SyncErrorCode::DeadlineExceeded: return "deadline_exceeded";
    case SyncErrorCode::Error: return "error";
    }
    return "error";
}

void normalize_sync_push_result(SyncPushResult& out) {
    if (out.error_code.empty())
        out.error_code = out.ok ? "ok" : sync_error_code_name(out.error == SyncErrorCode::Ok ? SyncErrorCode::Error : out.error);
    out.error = out.ok ? SyncErrorCode::Ok : parse_sync_error_code(out.error_code);
}

void normalize_sync_pull_result(SyncPullResult& out) {
    if (out.error_code.empty())
        out.error_code = out.ok ? "ok" : sync_error_code_name(out.error == SyncErrorCode::Ok ? SyncErrorCode::Error : out.error);
    out.error = out.ok ? SyncErrorCode::Ok : parse_sync_error_code(out.error_code);
}

std::string make_snapshot_id(std::string_view vault_id, std::uint64_t watermark) {
    return std::string(vault_id) + ":" + std::to_string(watermark);
}

} // namespace pm::database
