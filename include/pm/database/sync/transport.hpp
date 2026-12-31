#pragma once

#include "pm/database/error.hpp"
#include "pm/database/sync/types.hpp"

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace pm::database {

/**
 * Transport-agnostic remote sync server contract.
 * Implemented both directly over PostgreSQL (`PgSyncStore`) and over HTTP
 * (`HttpSyncClient`) so desktop/Android clients and server tests share one driver.
 *
 * Convenience overloads without `SyncCall` remain for existing callers.
 */
class SyncTransport {
public:
    virtual ~SyncTransport() = default;

    virtual Error push_op(const SyncPushRequest& req, const SyncCall& call, SyncPushResult& out) = 0;

    virtual Error pull_since(std::string_view account_id,
                             std::string_view vault_id,
                             std::string_view device_id,
                             std::uint64_t after_cursor,
                             std::size_t limit,
                             const SyncCall& call,
                             SyncPullResult& out) = 0;

    /// `cursor.watermark == 0` establishes a snapshot watermark and `snapshot_id`.
    /// Later pages must pass that same cursor so bootstrap cannot skip changes
    /// that arrived while pages were in flight.
    virtual Error pull_snapshot(std::string_view account_id,
                                std::string_view vault_id,
                                std::string_view device_id,
                                std::size_t limit,
                                SnapshotCursor& cursor,
                                const SyncCall& call,
                                SyncPullResult& out) = 0;

    Error push_op(const SyncPushRequest& req, SyncPushResult& out) {
        return push_op(req, SyncCall{}, out);
    }

    Error pull_since(std::string_view account_id,
                     std::string_view vault_id,
                     std::string_view device_id,
                     std::uint64_t after_cursor,
                     std::size_t limit,
                     SyncPullResult& out) {
        return pull_since(account_id, vault_id, device_id, after_cursor, limit, SyncCall{}, out);
    }

    Error pull_snapshot(std::string_view account_id,
                        std::string_view vault_id,
                        std::string_view device_id,
                        std::size_t limit,
                        std::string_view after_record_id,
                        std::uint64_t watermark,
                        SyncPullResult& out) {
        SnapshotCursor cursor{
            .watermark = watermark,
            .after_record_id = std::string(after_record_id),
        };
        return pull_snapshot(account_id, vault_id, device_id, limit, cursor, SyncCall{}, out);
    }
};

} // namespace pm::database
