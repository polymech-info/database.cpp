#include "pm/database/sync/replica.hpp"
#include "pm/database/store.hpp"
#include "pm/database/write_queue.hpp"

#include <chrono>
#include <unordered_set>

namespace pm::database {

namespace {

Error map_remote_error(SyncErrorCode code, const std::string& msg) {
    switch (code) {
    case SyncErrorCode::Conflict:
        return Error::make(ErrorCode::Conflict, msg.empty() ? "remote revision conflict" : msg);
    case SyncErrorCode::Tombstoned:
        return Error::make(ErrorCode::Tombstoned, msg.empty() ? "remote record is tombstoned" : msg);
    case SyncErrorCode::Forbidden:
    case SyncErrorCode::Revoked:
    case SyncErrorCode::Unauthorized:
    case SyncErrorCode::TokenExpired:
        return Error::make(ErrorCode::AccountScopeMismatch,
                           msg.empty() ? std::string("remote access ") + sync_error_code_name(code) : msg);
    case SyncErrorCode::OperationMismatch:
        return Error::make(ErrorCode::Conflict, msg.empty() ? "operation_id digest mismatch" : msg);
    case SyncErrorCode::EncryptionRequired:
        return Error::make(ErrorCode::EncryptionRequired, msg.empty() ? "vault requires encrypted payloads" : msg);
    case SyncErrorCode::Cancelled:
        return Error::make(ErrorCode::Cancelled, msg.empty() ? "sync request cancelled" : msg);
    case SyncErrorCode::DeadlineExceeded:
        return Error::make(ErrorCode::DeadlineExceeded, msg.empty() ? "sync request deadline exceeded" : msg);
    case SyncErrorCode::SnapshotMismatch:
        return Error::make(ErrorCode::Conflict, msg.empty() ? "snapshot_id mismatch" : msg);
    default:
        return Error::make(ErrorCode::IoError, msg.empty() ? std::string("remote sync error: ") + sync_error_code_name(code) : msg);
    }
}

SyncCall make_call(const SyncReplicaOptions& opts,
                   std::size_t max_bytes,
                   std::chrono::steady_clock::time_point deadline) {
    SyncCall call;
    call.max_bytes = max_bytes;
    call.cancel_flag = opts.cancel_flag;
    call.deadline = deadline;
    if (opts.deadline_ms > 0 && deadline.time_since_epoch().count() == 0) {
        call.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(opts.deadline_ms);
    }
    return call;
}

std::size_t push_bytes(const OutboxEntry& op) {
    return op.wire_payload.size() + op.summary_json.size();
}

ConflictPolicy effective_conflict_policy(const SyncReplicaOptions& opts) {
    if (opts.stop_on_push_conflict)
        return ConflictPolicy::StopAll;
    return opts.conflict_policy;
}

template <typename LocalReplica>
Error bootstrap_snapshot(LocalReplica& local,
                         SyncTransport& remote,
                         const SyncReplicaOptions& opts,
                         const SyncCall& call,
                         SnapshotCursor cursor,
                         SyncReplicaReport& report_out,
                         std::uint64_t& cursor_out) {
    report_out.used_snapshot_bootstrap = true;
    const std::size_t page_size = opts.pull_page_size == 0 ? 200 : opts.pull_page_size;

    for (;;) {
        if (auto e = call.check())
            return e;
        SyncPullResult snap{};
        if (auto e = remote.pull_snapshot(opts.account_id, opts.vault_id, opts.device_id,
                                          page_size, cursor, call, snap)) {
            return e;
        }
        if (!snap.ok)
            return map_remote_error(snap.error, snap.error_message);
        if (cursor.watermark == 0)
            cursor.watermark = snap.next_cursor;
        if (snap.next_cursor != cursor.watermark)
            return Error::make(ErrorCode::Conflict, "snapshot page watermark changed");
        if (!snap.snapshot.snapshot_id.empty())
            cursor.snapshot_id = snap.snapshot.snapshot_id;
        if (!snap.changes.empty())
            cursor.after_record_id = snap.changes.back().record_id;

        const bool persist_cursor = !snap.has_more;
        if (!snap.changes.empty() || persist_cursor) {
            PullPageResult pr{};
            if (auto e = local.apply_pull_page(opts.account_id, opts.vault_id,
                                               snap.changes, cursor.watermark,
                                               /*is_snapshot_bootstrap=*/true,
                                               persist_cursor, pr)) {
                return e;
            }
            report_out.pulled_pages++;
            report_out.pulled_applied += pr.applied;
            report_out.pulled_skipped_stale += pr.skipped_stale;
            report_out.pulled_rejected_tombstoned += pr.rejected_tombstoned;
        }

        if (persist_cursor) {
            if (auto e = local.clear_snapshot_progress(opts.account_id, opts.vault_id))
                return e;
            cursor_out = cursor.watermark;
            return Error::ok();
        }

        if (auto e = local.save_snapshot_progress(opts.account_id, opts.vault_id, cursor))
            return e;

        if (snap.changes.empty()) {
            if (auto e = local.clear_snapshot_progress(opts.account_id, opts.vault_id))
                return e;
            cursor_out = cursor.watermark;
            return Error::ok();
        }
    }
}

template <typename LocalReplica>
Error sync_replica_impl(LocalReplica& local,
                        SyncTransport& remote,
                        const SyncReplicaOptions& opts,
                        SyncReplicaReport& report_out) {
    report_out = {};

    if (auto e = validate_identifier(opts.account_id, "account_id", 128))
        return e;
    if (auto e = validate_identifier(opts.vault_id, "vault_id", 128))
        return e;
    if (auto e = validate_identifier(opts.device_id, "device_id", 128))
        return e;

    const auto deadline = opts.deadline_ms == 0
                              ? std::chrono::steady_clock::time_point{}
                              : std::chrono::steady_clock::now() + std::chrono::milliseconds(opts.deadline_ms);
    const auto push_call = make_call(opts, opts.max_push_bytes, deadline);
    const auto pull_call = make_call(opts, opts.max_pull_bytes == 0 ? 8U * 1024U * 1024U : opts.max_pull_bytes, deadline);
    if (auto e = push_call.check())
        return e;

    if (auto e = local.get_cursor(opts.account_id, opts.vault_id, report_out.start_cursor))
        return e;
    report_out.end_cursor = report_out.start_cursor;

    if (opts.push) {
        std::unordered_set<std::string> blocked_records;
        std::size_t pushed_attempts = 0;
        std::size_t pushed_bytes = 0;
        const std::size_t push_cap = opts.push_limit == 0 ? 500 : opts.push_limit;
        const std::size_t byte_cap = opts.max_push_bytes == 0 ? 8U * 1024U * 1024U : opts.max_push_bytes;
        const auto policy = effective_conflict_policy(opts);

        while (pushed_attempts < push_cap) {
            if (auto e = push_call.check())
                return e;
            std::vector<OutboxEntry> pending;
            if (auto e = local.pending_outbox(opts.account_id, opts.vault_id, push_cap, pending))
                return e;
            if (pending.empty())
                break;

            const OutboxEntry* chosen = nullptr;
            for (const auto& op : pending) {
                if (blocked_records.contains(op.record_id))
                    continue;
                chosen = &op;
                break;
            }
            if (!chosen)
                break;

            const OutboxEntry op = *chosen;
            const std::size_t op_bytes = push_bytes(op);
            if (pushed_attempts > 0 && pushed_bytes + op_bytes > byte_cap)
                break;

            ++pushed_attempts;
            pushed_bytes += op_bytes;

            SyncPushRequest req{
                .account_id = op.account_id,
                .vault_id = op.vault_id,
                .device_id = opts.device_id,
                .operation_id = op.operation_id,
                .record_id = op.record_id,
                .collection = op.collection,
                .parent_id = op.parent_id,
                .sort_key = op.sort_key,
                .base_revision = op.base_revision,
                .key_epoch = op.key_epoch,
                .action = op.action,
                .encoding = op.encoding,
                .payload_is_json = op.payload_is_json,
                .summary_json = (op.encoding == RecordEncoding::Encrypted || op.action == RecordAction::Tombstone)
                                    ? std::string{}
                                    : op.summary_json,
                .wire_payload = op.wire_payload,
                .updated_ms = op.created_ms,
            };

            SyncPushResult pres{};
            if (auto e = remote.push_op(req, push_call, pres))
                return e;

            if (pres.ok) {
                if (auto e = local.ack_outbox(op.account_id, op.vault_id, op.operation_id, pres.server_revision))
                    return e;
                report_out.pushed++;
                if (pres.deduplicated)
                    report_out.deduplicated++;
                continue;
            }

            if (pres.error == SyncErrorCode::Forbidden || pres.error == SyncErrorCode::Revoked ||
                pres.error == SyncErrorCode::Unauthorized || pres.error == SyncErrorCode::TokenExpired ||
                pres.error == SyncErrorCode::OperationMismatch || pres.error == SyncErrorCode::EncryptionRequired) {
                report_out.failures.push_back(SyncPushFailure{
                    .operation_id = op.operation_id,
                    .record_id = op.record_id,
                    .error = pres.error,
                    .error_code = pres.error_code,
                    .error_message = pres.error_message,
                    .server_revision = pres.server_revision,
                });
                return map_remote_error(pres.error, pres.error_message);
            }

            if (pres.error == SyncErrorCode::Conflict)
                report_out.push_conflicts++;
            else if (pres.error == SyncErrorCode::Tombstoned)
                report_out.push_tombstoned++;

            report_out.failures.push_back(SyncPushFailure{
                .operation_id = op.operation_id,
                .record_id = op.record_id,
                .error = pres.error,
                .error_code = pres.error_code,
                .error_message = pres.error_message,
                .server_revision = pres.server_revision,
            });

            if (policy != ConflictPolicy::CollectAndContinue)
                blocked_records.insert(op.record_id);
            if (policy == ConflictPolicy::StopAll)
                break;
        }
    }

    if (opts.pull) {
        std::uint64_t cursor = report_out.start_cursor;
        const std::size_t page_size = opts.pull_page_size == 0 ? 200 : opts.pull_page_size;

        SnapshotCursor resume{};
        bool have_snapshot = false;
        if (auto e = local.get_snapshot_progress(opts.account_id, opts.vault_id, resume, have_snapshot))
            return e;
        if (have_snapshot) {
            if (auto e = bootstrap_snapshot(local, remote, opts, pull_call, resume, report_out, cursor))
                return e;
        } else {
            for (;;) {
                if (auto e = pull_call.check())
                    return e;
                SyncPullResult pull{};
                if (auto e = remote.pull_since(opts.account_id, opts.vault_id, opts.device_id,
                                               cursor, page_size, pull_call, pull)) {
                    return e;
                }

                if (!pull.ok) {
                    if (pull.error == SyncErrorCode::CursorExpired) {
                        SnapshotCursor fresh{};
                        if (auto e = bootstrap_snapshot(local, remote, opts, pull_call, fresh, report_out, cursor))
                            return e;
                        break;
                    }
                    return map_remote_error(pull.error, pull.error_message);
                }

                if (pull.changes.empty() && pull.next_cursor <= cursor)
                    break;

                PullPageResult pr{};
                if (auto e = local.apply_pull_page(opts.account_id, opts.vault_id,
                                                   pull.changes, pull.next_cursor,
                                                   /*is_snapshot_bootstrap=*/false,
                                                   /*persist_cursor=*/true, pr)) {
                    return e;
                }
                report_out.pulled_pages++;
                report_out.pulled_applied += pr.applied;
                report_out.pulled_skipped_stale += pr.skipped_stale;
                report_out.pulled_rejected_tombstoned += pr.rejected_tombstoned;
                cursor = pull.next_cursor;

                if (!pull.has_more)
                    break;
            }
        }

        report_out.end_cursor = cursor;
    }

    return Error::ok();
}

} // namespace

Error sync_replica(RecordStore& local,
                   SyncTransport& remote,
                   const SyncReplicaOptions& opts,
                   SyncReplicaReport& report_out) {
    return sync_replica_impl(local, remote, opts, report_out);
}

Error sync_replica(WriteQueue& local_queue,
                   SyncTransport& remote,
                   const SyncReplicaOptions& opts,
                   SyncReplicaReport& report_out) {
    return sync_replica_impl(local_queue, remote, opts, report_out);
}

} // namespace pm::database
