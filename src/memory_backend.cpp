#include "pm/database/store.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <map>
#include <mutex>

namespace pm::database::detail {
namespace {

std::int64_t now_unix_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

struct ScopeKey {
    std::string account_id;
    std::string vault_id;
    bool operator<(const ScopeKey& o) const {
        if (account_id != o.account_id)
            return account_id < o.account_id;
        return vault_id < o.vault_id;
    }
};

struct RecordKey {
    std::string account_id;
    std::string vault_id;
    std::string record_id;
    bool operator<(const RecordKey& o) const {
        if (account_id != o.account_id)
            return account_id < o.account_id;
        if (vault_id != o.vault_id)
            return vault_id < o.vault_id;
        return record_id < o.record_id;
    }
};

struct StoredRow {
    RecordMeta meta;
    std::string last_operation_id;
    std::vector<std::uint8_t> stored_payload;
};

/// Minimal JSON path evaluator supporting `$.a.b` for parity with SQLite json_extract.
bool match_json_path_equals(std::string_view json_text,
                            std::string_view path,
                            std::string_view expected) {
    if (path.size() < 2 || path[0] != '$' || path[1] != '.')
        return false;
    nlohmann::json doc = nlohmann::json::parse(json_text.begin(), json_text.end(), nullptr, false);
    if (doc.is_discarded())
        return false;
    const nlohmann::json* cur = &doc;
    std::size_t pos = 2;
    while (pos <= path.size()) {
        const std::size_t dot = path.find('.', pos);
        const std::string key(path.substr(pos, dot == std::string_view::npos ? path.size() - pos : dot - pos));
        if (!cur->is_object() || !cur->contains(key))
            return false;
        cur = &((*cur)[key]);
        if (dot == std::string_view::npos)
            break;
        pos = dot + 1;
    }
    if (cur->is_string())
        return cur->get_ref<const std::string&>() == expected;
    return cur->dump() == expected;
}

class MemoryStore final : public RecordStore {
public:
    MemoryStore(OpenOptions opts, std::shared_ptr<PayloadCodec> codec)
        : opts_(std::move(opts)), codec_(std::move(codec)) {}

    BackendCapabilities capabilities() const override {
        return BackendCapabilities{
            .backend_name = "memory",
            .backend_version = "0.1.0",
            .persistent = false,
            .transactions = true,
            .json_extract = true,
            .jsonb = false,
            .fts5 = false,
            .explain_query_plan = false,
            .incremental_blob_io = true,
        };
    }

    Error put_batch(std::span<const BatchPutItem> items, std::vector<RecordMeta>& out) override {
        out.clear();
        if (items.size() > opts_.limits.max_batch_size)
            return Error::make(ErrorCode::InvalidArgument, "batch exceeds max_batch_size");
        std::lock_guard lock(mutex_);
        auto saved_records = records_;
        auto saved_outbox = outbox_;
        const std::uint64_t saved_seq = next_seq_;
        out.reserve(items.size());
        for (const auto& item : items) {
            RecordMeta meta{};
            if (auto e = put_record_locked(item.options, item.payload, meta)) {
                records_ = std::move(saved_records);
                outbox_ = std::move(saved_outbox);
                next_seq_ = saved_seq;
                out.clear();
                return e;
            }
            out.push_back(std::move(meta));
        }
        return Error::ok();
    }

    Error commit_transactions_isolated(
        std::span<const LogicalTransaction> txs,
        std::vector<LogicalTransactionResult>& results_out) override {
        results_out.clear();
        if (txs.empty())
            return Error::ok();
        std::lock_guard lock(mutex_);
        results_out.resize(txs.size());
        for (std::size_t i = 0; i < txs.size(); ++i) {
            const auto saved_records = records_;
            const auto saved_outbox = outbox_;
            const auto saved_seq = next_seq_;
            std::vector<RecordMeta> metas;
            metas.reserve(txs[i].puts.size());
            Error tx_err = Error::ok();
            for (const auto& op : txs[i].puts) {
                RecordMeta meta{};
                if (auto e = put_record_locked(op.options, op.payload, meta)) {
                    tx_err = std::move(e);
                    break;
                }
                metas.push_back(std::move(meta));
            }
            if (tx_err) {
                records_ = saved_records;
                outbox_ = saved_outbox;
                next_seq_ = saved_seq;
                results_out[i].error = std::move(tx_err);
            } else {
                results_out[i].metas = std::move(metas);
            }
        }
        return Error::ok();
    }

    Error put_record(const PutOptions& opts,
                     std::span<const std::uint8_t> payload,
                     RecordMeta& out) override {
        std::lock_guard lock(mutex_);
        return put_record_locked(opts, payload, out);
    }

    Error read_payload_slice(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view record_id,
                             std::uint64_t offset,
                             std::span<std::uint8_t> dst,
                             std::size_t& bytes_read_out) override {
        bytes_read_out = 0;
        std::lock_guard lock(mutex_);
        const RecordKey key{std::string(account_id), std::string(vault_id), std::string(record_id)};
        auto it = records_.find(key);
        if (it == records_.end())
            return Error::make(ErrorCode::NotFound, "record not found");
        if (it->second.meta.encoding != RecordEncoding::Plaintext)
            return Error::make(ErrorCode::EncryptionRequired, "slice read requires plaintext record");
        if (offset >= it->second.stored_payload.size())
            return Error::ok();
        const std::size_t avail = it->second.stored_payload.size() - static_cast<std::size_t>(offset);
        const std::size_t n = std::min(avail, dst.size());
        std::copy_n(it->second.stored_payload.data() + offset, n, dst.data());
        bytes_read_out = n;
        return Error::ok();
    }

private:
    Error put_record_locked(const PutOptions& opts,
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

        const RecordKey key{opts.account_id, opts.vault_id, opts.record_id};
        auto it = records_.find(key);
        const std::uint64_t current_server_rev = (it == records_.end()) ? 0 : it->second.meta.server_revision;
        const std::uint64_t current_local_rev = (it == records_.end()) ? 0 : it->second.meta.local_revision;
        if (it != records_.end() && it->second.meta.action == RecordAction::Tombstone)
            return Error::make(ErrorCode::Tombstoned, "cannot upsert a tombstoned record");
        if (opts.expected_base_revision && *opts.expected_base_revision != current_server_rev)
            return Error::make(ErrorCode::Conflict, "expected_base_revision does not match stored server_revision");

        const std::uint64_t base_rev = opts.expected_base_revision.value_or(current_server_rev);
        const std::string op_id = opts.operation_id.empty()
                                      ? ("local-" + std::to_string(next_seq_ + 1))
                                      : opts.operation_id;

        std::vector<std::uint8_t> stored_bytes;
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
            if (auto e = codec_->seal(ctx, payload, stored_bytes))
                return e;
            if (stored_bytes.size() > opts_.limits.max_wire_bytes())
                return Error::make(ErrorCode::PayloadTooLarge, "sealed payload exceeds max_wire_bytes");
        } else {
            stored_bytes.assign(payload.begin(), payload.end());
        }

        const std::int64_t ts = opts.now_ms != 0 ? opts.now_ms : now_unix_ms();
        StoredRow next_row;
        next_row.meta = RecordMeta{
            .account_id = opts.account_id,
            .vault_id = opts.vault_id,
            .collection = opts.collection,
            .record_id = opts.record_id,
            .parent_id = opts.parent_id,
            .sort_key = opts.sort_key,
            .local_revision = current_local_rev + 1,
            .server_revision = current_server_rev,
            .base_revision = base_rev,
            .key_epoch = opts.key_epoch,
            .action = RecordAction::Upsert,
            .encoding = enc,
            .payload_is_json = opts.payload_is_json,
            .payload_bytes = static_cast<std::uint64_t>(payload.size()),
            .created_ms = (it == records_.end()) ? ts : it->second.meta.created_ms,
            .updated_ms = ts,
            .summary_json = opts.summary_json,
        };
        next_row.last_operation_id = op_id;
        next_row.stored_payload = stored_bytes;

        if (opts.queue_sync) {
            for (const auto& existing : outbox_) {
                if (existing.account_id == opts.account_id &&
                    existing.vault_id == opts.vault_id &&
                    existing.operation_id == op_id) {
                    return Error::make(ErrorCode::AlreadyExists, "operation_id already exists in outbox");
                }
            }
            if (fault_ == FaultPoint::AfterOutboxInsert) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault after outbox insert");
            }
            outbox_.push_back(OutboxEntry{
                .seq = ++next_seq_,
                .account_id = opts.account_id,
                .vault_id = opts.vault_id,
                .operation_id = op_id,
                .record_id = opts.record_id,
                .collection = opts.collection,
                .parent_id = opts.parent_id,
                .sort_key = opts.sort_key,
                .base_revision = base_rev,
                .local_revision = next_row.meta.local_revision,
                .key_epoch = opts.key_epoch,
                .action = RecordAction::Upsert,
                .encoding = enc,
                .payload_is_json = opts.payload_is_json,
                .summary_json = opts.summary_json,
                .wire_payload = std::move(stored_bytes),
                .attempts = 0,
                .created_ms = ts,
            });
        }

        out = next_row.meta;
        records_[key] = std::move(next_row);
        return Error::ok();
    }

public:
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
        const RecordKey key{opts.account_id, opts.vault_id, opts.record_id};
        auto it = records_.find(key);
        if (it == records_.end())
            return Error::make(ErrorCode::NotFound, "record not found");
        if (opts.expected_base_revision && *opts.expected_base_revision != it->second.meta.server_revision)
            return Error::make(ErrorCode::Conflict, "expected_base_revision does not match stored server_revision");

        const std::uint64_t base_rev = opts.expected_base_revision.value_or(it->second.meta.server_revision);
        const std::string op_id = opts.operation_id.empty()
                                      ? ("del-" + std::to_string(next_seq_ + 1))
                                      : opts.operation_id;
        const std::int64_t ts = opts.now_ms != 0 ? opts.now_ms : now_unix_ms();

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

        StoredRow next_row = it->second;
        next_row.meta.local_revision += 1;
        next_row.meta.base_revision = base_rev;
        next_row.meta.key_epoch = opts.key_epoch;
        next_row.meta.action = RecordAction::Tombstone;
        next_row.meta.encoding = enc;
        next_row.meta.payload_is_json = false;
        next_row.meta.payload_bytes = 0;
        next_row.meta.updated_ms = ts;
        next_row.meta.summary_json.clear();
        next_row.last_operation_id = op_id;
        next_row.stored_payload = wire;

        if (opts.queue_sync) {
            for (const auto& existing : outbox_) {
                if (existing.account_id == opts.account_id &&
                    existing.vault_id == opts.vault_id &&
                    existing.operation_id == op_id) {
                    return Error::make(ErrorCode::AlreadyExists, "operation_id already exists in outbox");
                }
            }
            outbox_.push_back(OutboxEntry{
                .seq = ++next_seq_,
                .account_id = opts.account_id,
                .vault_id = opts.vault_id,
                .operation_id = op_id,
                .record_id = opts.record_id,
                .collection = opts.collection,
                .parent_id = {},
                .sort_key = 0,
                .base_revision = base_rev,
                .local_revision = next_row.meta.local_revision,
                .key_epoch = opts.key_epoch,
                .action = RecordAction::Tombstone,
                .encoding = enc,
                .payload_is_json = false,
                .summary_json = {},
                .wire_payload = std::move(wire),
                .attempts = 0,
                .created_ms = ts,
            });
        }

        out = next_row.meta;
        records_[key] = std::move(next_row);
        return Error::ok();
    }

    Error get_record(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view record_id,
                     bool include_payload,
                     Record& out) override {
        std::lock_guard lock(mutex_);
        const RecordKey key{std::string(account_id), std::string(vault_id), std::string(record_id)};
        auto it = records_.find(key);
        if (it == records_.end())
            return Error::make(ErrorCode::NotFound, "record not found");

        out.meta = it->second.meta;
        out.payload.clear();
        if (include_payload) {
            if (auto e = decode_row(it->second, out.payload))
                return e;
        }
        return Error::ok();
    }

    Error query_records(const QueryOptions& opts, std::vector<Record>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        std::vector<const StoredRow*> matches;
        for (const auto& [k, row] : records_) {
            if (row.meta.account_id != opts.account_id || row.meta.vault_id != opts.vault_id)
                continue;
            if (!opts.collection.empty() && row.meta.collection != opts.collection)
                continue;
            if (!opts.parent_id.empty() && row.meta.parent_id != opts.parent_id)
                continue;
            if (!opts.include_tombstones && row.meta.action == RecordAction::Tombstone)
                continue;
            if (opts.after_sort_key) {
                if (opts.newest_first && row.meta.sort_key >= *opts.after_sort_key)
                    continue;
                if (!opts.newest_first && row.meta.sort_key <= *opts.after_sort_key)
                    continue;
            }
            if (!opts.json_path.empty()) {
                if (opts.filter_on_payload) {
                    if (row.meta.encoding != RecordEncoding::Plaintext || !row.meta.payload_is_json)
                        continue;
                    std::string_view sv(reinterpret_cast<const char*>(row.stored_payload.data()),
                                        row.stored_payload.size());
                    if (!match_json_path_equals(sv, opts.json_path, opts.json_equals))
                        continue;
                } else {
                    if (!match_json_path_equals(row.meta.summary_json, opts.json_path, opts.json_equals))
                        continue;
                }
            }
            matches.push_back(&row);
        }

        std::sort(matches.begin(), matches.end(), [&](const StoredRow* a, const StoredRow* b) {
            if (a->meta.sort_key != b->meta.sort_key)
                return opts.newest_first ? (a->meta.sort_key > b->meta.sort_key)
                                         : (a->meta.sort_key < b->meta.sort_key);
            return opts.newest_first ? (a->meta.record_id > b->meta.record_id)
                                     : (a->meta.record_id < b->meta.record_id);
        });

        const std::size_t start = std::min(opts.offset, matches.size());
        const std::size_t end = opts.limit == 0
                                    ? matches.size()
                                    : std::min(matches.size(), start + opts.limit);
        for (std::size_t i = start; i < end; ++i) {
            Record rec;
            rec.meta = matches[i]->meta;
            if (opts.include_payload) {
                if (auto e = decode_row(*matches[i], rec.payload))
                    return e;
            }
            out.push_back(std::move(rec));
        }
        return Error::ok();
    }

    Error pending_outbox(std::string_view account_id,
                         std::string_view vault_id,
                         std::size_t limit,
                         std::vector<OutboxEntry>& out) override {
        out.clear();
        std::lock_guard lock(mutex_);
        for (const auto& entry : outbox_) {
            if (entry.account_id == account_id && entry.vault_id == vault_id) {
                out.push_back(entry);
                if (limit != 0 && out.size() >= limit)
                    break;
            }
        }
        return Error::ok();
    }

    Error ack_outbox(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view operation_id,
                     std::uint64_t server_revision) override {
        std::lock_guard lock(mutex_);
        auto it = std::find_if(outbox_.begin(), outbox_.end(), [&](const OutboxEntry& e) {
            return e.account_id == account_id && e.vault_id == vault_id && e.operation_id == operation_id;
        });
        if (it == outbox_.end())
            return Error::make(ErrorCode::NotFound, "outbox operation not found");

        const std::string record_id = it->record_id;
        const RecordKey rk{std::string(account_id), std::string(vault_id), record_id};
        auto rit = records_.find(rk);
        if (rit != records_.end() && rit->second.meta.server_revision < server_revision) {
            rit->second.meta.server_revision = server_revision;
        }
        outbox_.erase(it);

        for (auto& entry : outbox_) {
            if (entry.account_id != account_id || entry.vault_id != vault_id || entry.record_id != record_id)
                continue;
            if (entry.base_revision >= server_revision)
                continue;
            if (entry.encoding == RecordEncoding::Plaintext) {
                entry.base_revision = server_revision;
                continue;
            }
            if (!codec_ || !codec_->is_encrypting())
                return Error::make(ErrorCode::EncryptionRequired,
                                   "cannot reseal encrypted outbox without encrypting codec");
            const CodecContext open_ctx{
                .account_id = entry.account_id,
                .vault_id = entry.vault_id,
                .record_id = entry.record_id,
                .operation_id = entry.operation_id,
                .key_epoch = entry.key_epoch,
                .action = entry.action,
                .base_revision = entry.base_revision,
            };
            std::vector<std::uint8_t> plain;
            if (auto e = codec_->open(open_ctx, entry.wire_payload, plain))
                return e;
            CodecContext seal_ctx = open_ctx;
            seal_ctx.base_revision = server_revision;
            std::vector<std::uint8_t> sealed;
            if (auto e = codec_->seal(seal_ctx, plain, sealed))
                return e;
            entry.base_revision = server_revision;
            entry.wire_payload = sealed;
            if (rit != records_.end() && rit->second.last_operation_id == entry.operation_id) {
                rit->second.stored_payload = std::move(sealed);
                rit->second.meta.base_revision = server_revision;
            }
        }
        return Error::ok();
    }

    Error get_cursor(std::string_view account_id,
                     std::string_view vault_id,
                     std::uint64_t& cursor_out) override {
        std::lock_guard lock(mutex_);
        auto it = cursors_.find(ScopeKey{std::string(account_id), std::string(vault_id)});
        cursor_out = (it == cursors_.end()) ? 0 : it->second;
        return Error::ok();
    }

    Error get_snapshot_progress(std::string_view account_id,
                                std::string_view vault_id,
                                SnapshotCursor& cursor_out,
                                bool& found_out) override {
        std::lock_guard lock(mutex_);
        auto it = snapshots_.find(ScopeKey{std::string(account_id), std::string(vault_id)});
        found_out = it != snapshots_.end();
        cursor_out = found_out ? it->second : SnapshotCursor{};
        return Error::ok();
    }

    Error save_snapshot_progress(std::string_view account_id,
                                 std::string_view vault_id,
                                 const SnapshotCursor& cursor) override {
        std::lock_guard lock(mutex_);
        snapshots_[ScopeKey{std::string(account_id), std::string(vault_id)}] = cursor;
        return Error::ok();
    }

    Error clear_snapshot_progress(std::string_view account_id,
                                  std::string_view vault_id) override {
        std::lock_guard lock(mutex_);
        snapshots_.erase(ScopeKey{std::string(account_id), std::string(vault_id)});
        return Error::ok();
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
        const ScopeKey sk{std::string(account_id), std::string(vault_id)};
        const std::uint64_t current_cursor = cursors_.contains(sk) ? cursors_[sk] : 0;
        if (!is_snapshot_bootstrap && persist_cursor && next_cursor < current_cursor)
            return Error::make(ErrorCode::Conflict, "pull cursor regression detected");

        // Transactional staging copy: commit only if every change verifies cleanly.
        auto staged_records = records_;
        PullPageResult staged_result{};
        staged_result.new_cursor = next_cursor;

        for (std::size_t idx = 0; idx < changes.size(); ++idx) {
            const auto& ch = changes[idx];
            if (ch.account_id != account_id || ch.vault_id != vault_id)
                return Error::make(ErrorCode::AccountScopeMismatch, "remote change crosses account or vault boundary");
            if (ch.wire_payload.size() > opts_.limits.max_wire_bytes())
                return Error::make(ErrorCode::PayloadTooLarge, "remote payload exceeds max_wire_bytes");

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

            const RecordKey rk{ch.account_id, ch.vault_id, ch.record_id};
            auto it = staged_records.find(rk);
            if (it != staged_records.end()) {
                if (it->second.meta.action == RecordAction::Tombstone && ch.action == RecordAction::Upsert) {
                    staged_result.rejected_tombstoned++;
                    continue;
                }
                if (it->second.meta.server_revision >= ch.server_revision && ch.server_revision > 0) {
                    staged_result.skipped_stale++;
                    continue;
                }
            }

            StoredRow next_row;
            next_row.meta = RecordMeta{
                .account_id = ch.account_id,
                .vault_id = ch.vault_id,
                .collection = ch.collection,
                .record_id = ch.record_id,
                .parent_id = ch.parent_id,
                .sort_key = ch.sort_key,
                .local_revision = (it == staged_records.end()) ? 1 : (it->second.meta.local_revision + 1),
                .server_revision = ch.server_revision,
                .base_revision = ch.server_revision > 0 ? ch.server_revision - 1 : 0,
                .key_epoch = ch.key_epoch,
                .action = ch.action,
                .encoding = ch.encoding,
                .payload_is_json = (ch.action == RecordAction::Upsert) && ch.payload_is_json,
                .payload_bytes = static_cast<std::uint64_t>(verified_plain.size()),
                .created_ms = (it == staged_records.end()) ? ch.updated_ms : it->second.meta.created_ms,
                .updated_ms = ch.updated_ms,
                .summary_json = (ch.action == RecordAction::Tombstone) ? std::string{} : ch.summary_json,
            };
            next_row.last_operation_id = ch.operation_id;
            next_row.stored_payload = ch.wire_payload;
            staged_records[rk] = std::move(next_row);
            staged_result.applied++;

            if (fault_ == FaultPoint::MidPullBatch && idx == 0) {
                fault_ = FaultPoint::None;
                return Error::make(ErrorCode::InjectedFault, "injected fault mid pull batch");
            }
        }

        if (fault_ == FaultPoint::BeforePullCommit) {
            fault_ = FaultPoint::None;
            return Error::make(ErrorCode::InjectedFault, "injected fault before pull commit");
        }

        records_ = std::move(staged_records);
        if (persist_cursor)
            cursors_[sk] = next_cursor;
        out = staged_result;
        return Error::ok();
    }

    Error explain_query(const QueryOptions&, std::vector<QueryPlanRow>& out) override {
        out.clear();
        out.push_back(QueryPlanRow{0, 0, "MEMORY MAP SCAN"});
        return Error::ok();
    }

    Error checkpoint() override { return Error::ok(); }

    Error health(HealthReport& out) override {
        std::lock_guard lock(mutex_);
        out = HealthReport{
            .backend = "memory",
            .backend_version = "0.1.0",
            .json_mode = "text",
            .payload_layout = "memory",
            .schema_version = 5,
            .wal_enabled = false,
            .jsonb_supported = false,
            .fts5_supported = false,
            .integrity_ok = true,
            .page_size = 0,
            .page_count = 0,
            .db_bytes = 0,
            .wal_bytes = 0,
            .record_count = records_.size(),
            .outbox_count = outbox_.size(),
        };
        return Error::ok();
    }

    void set_fault_point(FaultPoint point) noexcept override {
        std::lock_guard lock(mutex_);
        fault_ = point;
    }

private:
    Error decode_row(const StoredRow& row, std::vector<std::uint8_t>& out) const {
        if (row.meta.encoding == RecordEncoding::Plaintext) {
            out = row.stored_payload;
            return Error::ok();
        }
        if (!codec_ || !codec_->is_encrypting())
            return Error::make(ErrorCode::EncryptionRequired, "record is encrypted; encrypting PayloadCodec required");
        const CodecContext ctx{
            .account_id = row.meta.account_id,
            .vault_id = row.meta.vault_id,
            .record_id = row.meta.record_id,
            .operation_id = row.last_operation_id,
            .key_epoch = row.meta.key_epoch,
            .action = row.meta.action,
            .base_revision = row.meta.base_revision,
        };
        return codec_->open(ctx, row.stored_payload, out);
    }

    OpenOptions opts_;
    std::shared_ptr<PayloadCodec> codec_;
    mutable std::mutex mutex_;
    std::map<RecordKey, StoredRow> records_;
    std::vector<OutboxEntry> outbox_;
    std::map<ScopeKey, std::uint64_t> cursors_;
    std::map<ScopeKey, SnapshotCursor> snapshots_;
    std::uint64_t next_seq_ = 0;
    FaultPoint fault_ = FaultPoint::None;
};

} // namespace

std::unique_ptr<RecordStore> open_memory_store(const OpenOptions& opts,
                                               std::shared_ptr<PayloadCodec> codec,
                                               Error& err) {
    err = Error::ok();
    return std::make_unique<MemoryStore>(opts, std::move(codec));
}

} // namespace pm::database::detail
