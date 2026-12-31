#pragma once

#include "pm/database/error.hpp"
#include "pm/database/sync/transport.hpp"
#include "pm/database/sync/types.hpp"

namespace pm::database {

class RecordStore;
class WriteQueue;

/**
 * Bidirectional sync cycle between a local RecordStore (SQLite/Memory) and a
 * remote SyncTransport (direct PostgreSQL or HTTP sync server).
 *
 * Push drains local outbox FIFO and acks committed/deduplicated ops.
 * Pull fetches pages since the local cursor, falling back automatically to
 * paginated snapshot bootstrap when the server reports `cursor_expired`.
 * Interrupted snapshot bootstrap resumes from the persisted SnapshotCursor.
 */
Error sync_replica(RecordStore& local,
                   SyncTransport& remote,
                   const SyncReplicaOptions& opts,
                   SyncReplicaReport& report_out);

/**
 * Concurrent-safe bidirectional sync against an active WriteQueue.
 * Reads outbox/cursor/metadata on the dedicated read-only WAL reader pool,
 * performs remote HTTP/PG I/O outside any DB lock, and serializes ack_outbox
 * and apply_pull_page through the single writer thread.
 */
Error sync_replica(WriteQueue& local_queue,
                   SyncTransport& remote,
                   const SyncReplicaOptions& opts,
                   SyncReplicaReport& report_out);

} // namespace pm::database
