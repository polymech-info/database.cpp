#include "pm/database/sync_protocol.hpp"

namespace pm::database {

namespace {

Error map_remote_error(const std::string& code, const std::string& msg) {
    if (code == "conflict")
        return Error::make(ErrorCode::Conflict, msg.empty() ? "remote revision conflict" : msg);
    if (code == "tombstoned")
        return Error::make(ErrorCode::Tombstoned, msg.empty() ? "remote record is tombstoned" : msg);
    if (code == "forbidden" || code == "revoked")
        return Error::make(ErrorCode::AccountScopeMismatch, msg.empty() ? ("remote access " + code) : msg);
    if (code == "operation_mismatch")
        return Error::make(ErrorCode::Conflict, msg.empty() ? "operation_id digest mismatch" : msg);
    return Error::make(ErrorCode::IoError, msg.empty() ? ("remote sync error: " + code) : msg);
}

} // namespace

Error sync_replica(RecordStore& local,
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

    if (auto e = local.get_cursor(opts.account_id, opts.vault_id, report_out.start_cursor))
        return e;
    report_out.end_cursor = report_out.start_cursor;

    // 1. Push phase: drain local outbox FIFO and acknowledge committed ops.
    if (opts.push) {
        std::vector<OutboxEntry> pending;
        if (auto e = local.pending_outbox(opts.account_id, opts.vault_id, opts.push_limit, pending))
            return e;

        for (const auto& op : pending) {
            SyncPushRequest req{
                .account_id = op.account_id,
                .vault_id = op.vault_id,
                .device_id = opts.device_id,
                .operation_id = op.operation_id,
                .record_id = op.record_id,
                .collection = op.collection,
                .base_revision = op.base_revision,
                .key_epoch = op.key_epoch,
                .action = op.action,
                .encoding = op.encoding,
                .payload_is_json = (op.action == RecordAction::Upsert),
                .wire_payload = op.wire_payload,
                .updated_ms = op.created_ms,
            };

            // Hydrate lightweight metadata (parent_id, sort_key, summary_json, payload_is_json)
            // without reading the payload a second time.
            Record meta_only{};
            if (!local.get_record(op.account_id, op.vault_id, op.record_id, /*include_payload=*/false, meta_only)) {
                req.parent_id = meta_only.meta.parent_id;
                req.sort_key = meta_only.meta.sort_key;
                req.payload_is_json = meta_only.meta.payload_is_json;
                if (op.action == RecordAction::Upsert)
                    req.summary_json = meta_only.meta.summary_json;
            }

            SyncPushResult pres{};
            if (auto e = remote.push_op(req, pres))
                return e;

            if (pres.ok) {
                if (auto e = local.ack_outbox(op.account_id, op.vault_id, op.operation_id, pres.server_revision))
                    return e;
                report_out.pushed++;
                if (pres.deduplicated)
                    report_out.deduplicated++;
                continue;
            }

            if (pres.error_code == "forbidden" || pres.error_code == "revoked" ||
                pres.error_code == "operation_mismatch") {
                report_out.failures.push_back(SyncPushFailure{
                    .operation_id = op.operation_id,
                    .record_id = op.record_id,
                    .error_code = pres.error_code,
                    .error_message = pres.error_message,
                    .server_revision = pres.server_revision,
                });
                return map_remote_error(pres.error_code, pres.error_message);
            }

            if (pres.error_code == "conflict")
                report_out.push_conflicts++;
            else if (pres.error_code == "tombstoned")
                report_out.push_tombstoned++;

            report_out.failures.push_back(SyncPushFailure{
                .operation_id = op.operation_id,
                .record_id = op.record_id,
                .error_code = pres.error_code,
                .error_message = pres.error_message,
                .server_revision = pres.server_revision,
            });

            if (opts.stop_on_push_conflict)
                break;
        }
    }

    // 2. Pull phase: fetch incremental change pages; fall back to snapshot bootstrap on cursor_expired.
    if (opts.pull) {
        std::uint64_t cursor = report_out.start_cursor;
        const std::size_t page_size = opts.pull_page_size == 0 ? 200 : opts.pull_page_size;

        for (;;) {
            SyncPullResult pull{};
            if (auto e = remote.pull_since(opts.account_id, opts.vault_id, opts.device_id,
                                           cursor, page_size, pull)) {
                return e;
            }

            if (!pull.ok) {
                if (pull.error_code == "cursor_expired") {
                    report_out.used_snapshot_bootstrap = true;
                    std::string after_record_id;
                    for (;;) {
                        SyncPullResult snap{};
                        if (auto e = remote.pull_snapshot(opts.account_id, opts.vault_id, opts.device_id,
                                                          page_size, after_record_id, snap)) {
                            return e;
                        }
                        if (!snap.ok)
                            return map_remote_error(snap.error_code, snap.error_message);

                        const std::uint64_t page_cursor = snap.has_more ? cursor : snap.next_cursor;
                        if (!snap.changes.empty() || !snap.has_more) {
                            PullPageResult pr{};
                            if (auto e = local.apply_pull_page(opts.account_id, opts.vault_id,
                                                               snap.changes, page_cursor,
                                                               /*is_snapshot_bootstrap=*/true, pr)) {
                                return e;
                            }
                            report_out.pulled_pages++;
                            report_out.pulled_applied += pr.applied;
                            report_out.pulled_skipped_stale += pr.skipped_stale;
                            report_out.pulled_rejected_tombstoned += pr.rejected_tombstoned;
                        }

                        if (!snap.has_more || snap.changes.empty()) {
                            cursor = snap.next_cursor;
                            break;
                        }
                        after_record_id = snap.changes.back().record_id;
                    }
                    break;
                }
                return map_remote_error(pull.error_code, pull.error_message);
            }

            if (pull.changes.empty() && pull.next_cursor <= cursor)
                break;

            PullPageResult pr{};
            if (auto e = local.apply_pull_page(opts.account_id, opts.vault_id,
                                               pull.changes, pull.next_cursor,
                                               /*is_snapshot_bootstrap=*/false, pr)) {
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

        report_out.end_cursor = cursor;
    }

    return Error::ok();
}

} // namespace pm::database
