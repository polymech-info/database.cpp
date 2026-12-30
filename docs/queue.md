**No — SQLite does not have an internal commit queue.**

Even in WAL mode, SQLite is strictly **single-writer per database file** (regardless of whether writers hit the same table or different tables). Multiple readers can run concurrently with one writer, but writers never run in parallel or queue FIFO inside SQLite.

### What actually happens when multiple sources write fast to the same table

1. **Multiple threads sharing one `RecordStore` / `sqlite3*` connection (our current setup):**
   - Our `std::mutex` (and `SQLITE_OPEN_FULLMUTEX`) serializes every call — **including reads**, which currently block behind a large write on that same mutex even though WAL supports lock-free concurrent readers on a separate connection.
   - There is **no group commit**: if 8 sources each call `put_record()` at the same time, SQLite runs 8 separate `BEGIN IMMEDIATE ... COMMIT` transactions sequentially (`~11–17×` slower than batching them, as our 1,000-row benchmark just showed: `261.9 ms` per-row vs `15.2–24.6 ms` batched).

2. **Multiple connections (same process or separate processes like `tanit.exe` + `tanit-cli.exe`):**
   - SQLite does **not** FIFO-queue waiting writers. The losing writer gets `SQLITE_BUSY` and enters `sqlite3_busy_timeout` (currently `5000 ms` in `src/sqlite_engine.cpp`), which is a **polling sleep loop** (1 ms → 2 ms → 5 ms → … → 100 ms backoff).
   - Under heavy multi-connection bursts, you get jittery latency spikes, unfair starvation, and eventually `SQLITE_BUSY` errors once the timeout expires.
   - Because we already use `BEGIN IMMEDIATE`, we at least avoid the classic deferred-`BEGIN` read→write upgrade deadlock (where SQLite returns `SQLITE_BUSY` *immediately* without honoring `busy_timeout`).

3. **What controls disk/WAL size under fast writes (not a queue, just the WAL buffer):**
   - `PRAGMA wal_autocheckpoint` (SQLite default: `1000` pages = `~16 MiB` at our `16 KiB` page size) triggers a passive checkpoint on commit — **unless** a long-running reader holds an old snapshot, in which case `-wal` keeps growing unboundedly until that reader finishes.
   - `PRAGMA journal_size_limit` (we haven't set this yet) caps how big `-wal` stays on disk after a checkpoint truncates it (otherwise a burst leaves a large preallocated `-wal` file around).

---

### The standard high-throughput SQLite pattern for multi-source writes

If multiple sources in the same process hit `records` concurrently (LLM turn streaming, background sync applier, tool outputs, UI state updates), you build two small pieces in `packages/database.cpp`:

1. **Bounded MPSC group-commit `WriteQueue` in front of the single writer:**
   - Explicit capacity limits by **both count and bytes** (e.g. `max_ops = 256`, `max_bytes = 16 MiB`) so a runaway producer hits predictable backpressure instead of blowing RAM or causing `SQLITE_BUSY`.
   - One dedicated writer thread wakes up, drains everything currently queued (optionally coalescing over a tiny window like `2–8 ms` for non-blocking writes, or flushing immediately on caller `await`), and commits the whole burst in **one `BEGIN IMMEDIATE ... COMMIT`** (`put_batch`), then resolves each caller's result.
   - Zero `SQLITE_BUSY` polling inside the process, fair FIFO ordering, and automatic **10×+ group-commit throughput** under contention.
2. **Separate read-only connection(s) (`SQLITE_OPEN_READONLY`):**
   - Readers never block behind a 2 MiB write or a queued batch — WAL gives them an instant consistent snapshot in parallel.
   - Cross-process writers (`tanit.exe` + `tanit-cli.exe`) still coordinate safely via WAL + `BEGIN IMMEDIATE` + `busy_timeout`.

If you want, I can add a **multi-threaded contention benchmark** right into `pm-database bench` (e.g., 8 concurrent writer threads + 2 reader threads hammering `records`) comparing:
1. Direct per-call writes on 1 shared connection,
2. Multi-connection writers hitting `busy_timeout`, and
3. A bounded group-commit `WriteQueue` + separate read connection,

along with setting `PRAGMA journal_size_limit` and fixing the 2× outbox duplication — want to run that experiment?

-----


**Yes, architecturally correct.** I'd approve the experiment, with a few corrections and additional requirements.

The proposed single-writer queue with separate reader connections is exactly what I'd consider for Tanit.

## 1. Fact-check

| Claim | Verdict |
|---|---|
| SQLite has no internal FIFO commit queue | ✅ Correct |
| Single writer per database, including WAL | ✅ Correct |
| Shared connection serializes reads and writes | ✅ Correct under the described mutex |
| `BEGIN IMMEDIATE` avoids lock upgrade problems | ✅ Correct |
| `busy_timeout` uses repeated sleeps | ✅ Generally correct |
| WAL allows concurrent readers | ✅ Correct |
| Readers never block | ⚠️ Too absolute |
| Automatic 10× throughput improvement | ⚠️ Depends on workload |
| Queue guarantees fairness | ⚠️ Depends on implementation |
| `journal_size_limit` prevents WAL growth | ⚠️ Only limits retained size after reset |
| Zero `SQLITE_BUSY` within the process | ⚠️ Only under controlled connection usage |

SQLite explicitly documents single-writer concurrency, passive automatic checkpoints and exceptional cases where WAL readers can still encounter `SQLITE_BUSY`. [sqlite.org](https://sqlite.org/wal.html?utm_source=chatgpt.com)

I haven't inspected your current implementation or independently reproduced the benchmark.

## 2. Important — check your SQLite version first

SQLite documented a **WAL-reset corruption bug** affecting concurrent connections attempting writes or checkpoints simultaneously.

Fixed in:

- SQLite 3.51.3 and later
- SQLite 3.50.7
- SQLite 3.44.6

This is particularly relevant to your desktop + CLI architecture. [sqlite.org](https://sqlite.org/wal.html?utm_source=chatgpt.com)

Verify the actual linked versions on Android and Windows.

## 3. Architecture I'd approve

```mermaid
flowchart TD
    A[LLM sessions] --> Q
    B[Tool outputs] --> Q
    C[Sync engine] --> Q
    D[Background tasks] --> Q

    Q[Bounded write queue] --> W[Single writer thread]
    W --> DB[(SQLite WAL)]

    DB --> R1[UI reader]
    DB --> R2[Agent reader]
    DB --> R3[Search reader]
```

Keep it simple initially. A `std::deque`, mutex and condition variable are sufficient. I wouldn't introduce a lock-free queue here.

## 4. Changes I'd request from the agent

### A. Separate queue capacity from batch capacity

These are different concerns.

| Parameter | Suggested starting value |
|---|---:|
| Maximum queued operations | 256 |
| Maximum queued bytes | 16 MiB |
| Maximum batch operations | 64 |
| Maximum batch bytes | 2 MiB |
| Coalescing window | 2 ms |
| Reader connections | 2 |
| Busy timeout | 5 seconds |
| Journal size limit | 32 MiB |

Benchmark these values. Define explicit handling for individual records exceeding the batch limit.

A full 16 MiB transaction could introduce considerable latency for other writers.

### B. Three write modes

```cpp
enum class WriteMode {
    Buffered,
    Committed,
    Barrier
};
```

| Mode | Usage |
|---|---|
| Buffered | Progress, temporary state, streaming checkpoints |
| Committed | Completed turns, tool results, memories |
| Barrier | Shutdown, export, synchronization boundaries |

A committed write can participate in group commit. Waiting for its result shouldn't automatically force an individual transaction.

### C. Preserve transaction boundaries

This is essential for your encrypted synchronization architecture.

```cpp
write_transaction({
    insert_turn(turn),
    insert_artifacts(artifacts),
    update_session(session),
    enqueue_sync(operation)
});
```

These operations must succeed or fail together.

The queue should accept **logical transactions**, not just individual SQL statements.

For unrelated operations sharing a batch, consider savepoints to isolate recoverable failures. Never acknowledge success before the outer commit succeeds.

### D. Guarantee read-after-write consistency

```cpp
auto result = store.put_record(record).get();

auto loaded = store.get_record(record.id);
```

After successful completion, a fresh read transaction must observe the committed record.

Existing reader snapshots may still see older data. Keep read transactions short.

### E. Coalesce redundant writes

Particularly useful for Tanit.

```text
session.title       → latest value
session.updated_at  → latest value
stream.progress     → latest value
playback.position   → latest value
```

Never coalesce:

- Completed conversation turns
- Tool calls and results
- Audit events
- Independent synchronization operations

For LLM streaming, accumulate tokens in memory and persist periodic checkpoints plus the final completed message.

## 5. Your benchmark is already promising

Based on your supplied figures:

| Method | 1,000 records | Records/sec |
|---|---:|---:|
| Individual transactions | 261.9 ms | 3,818 |
| Batched | 24.6 ms | 40,650 |
| Batched | 15.2 ms | 65,789 |

That's a **10.6–17.2× improvement** for that benchmark.

However, even 3,818 writes/sec is considerable for a chat application.

My primary motivation for the queue would be **predictable UI latency, asynchronous persistence and controlled contention**.

## 6. Benchmark requirements

I'd ask the agent to compare four configurations:

| Test | Configuration |
|---|---|
| A | Current shared connection |
| B | Multiple independent writer connections |
| C | Single writer queue without batching |
| D | Single writer queue with batching and separate readers |

Test with:

- 1, 4, 8 and 16 producers
- Two concurrent readers
- 1 KiB, 16 KiB, 256 KiB and 2 MiB JSON payloads
- Mixed inserts and updates
- Long-running reader snapshots
- Separate CLI process writing concurrently
- Outbox enabled and disabled
- Identical durability settings across comparisons

Measure:

- Throughput
- Write latency p50/p95/p99
- Read latency p50/p95/p99
- Queue depth and memory consumption
- WAL peak and retained size
- Checkpoint duration
- `SQLITE_BUSY` count
- Shutdown drain time
- Lost or duplicated records after simulated crashes

## 7. One thing I'd avoid

Don't introduce the write queue into every database automatically.

For a small settings database or CLI utility, direct transactions are perfectly adequate.

Make it an optional execution policy of `pm-database`, shared by all stores accessing the same database file within a process.

**My verdict: proceed with the benchmark and implementation prototype.** Fix the outbox duplication separately so its performance impact can be measured independently. Keep the existing synchronous API available, and don't change durability settings merely to improve benchmark numbers.

---

**Encrypt at the synchronization boundary, outside the SQLite writer thread.** Local database encryption is a separate concern.

## 1. Recommended architecture

```mermaid
flowchart TD
    A[LLM / Tools / UI] --> B[WriteQueue]
    B --> C[SQLite transaction]
    C --> D[(Local records)]
    C --> E[(Sync outbox)]

    E --> F[Background sync worker]
    F --> G[Serialize and compress]
    G --> H[Encrypt with user key]
    H --> I[HTTPS upload]
    I --> J[(PostgreSQL ciphertext)]
```

Incoming synchronization follows the reverse path. Decrypt and validate before submitting to the local write queue.

## 2. Where and when

| Stage | Encryption |
|---|---|
| LLM streaming | None beyond transport |
| In-memory records | Plaintext |
| WriteQueue | Plaintext |
| SQLite records | Optional database encryption |
| SQLite WAL | Covered by compatible database encryption |
| Sync outbox | References to immutable local versions |
| Background sync worker | **E2EE here** |
| Network | E2EE + TLS |
| PostgreSQL | Ciphertext |
| Cloud backups | Ciphertext |

## 3. Avoid outbox duplication

Given your current 2× duplication issue, I'd store references where possible.

```sql
CREATE TABLE sync_outbox (
    operation_id TEXT PRIMARY KEY NOT NULL,
    record_id    TEXT NOT NULL,
    revision     INTEGER NOT NULL,
    operation    INTEGER NOT NULL,
    created_at   INTEGER NOT NULL
);
```

The writer commits the record and outbox entry atomically.

The background worker then:

```cpp
auto pending = outbox::next_batch(db);

for (const auto& op : pending) {
    auto record = records::get_version(db, op.id, op.revision);
    auto payload = serialize(record);
    auto compressed = compress(payload);
    auto encrypted = vault::encrypt(key, compressed);

    sync::upload(encrypted);
}
```

Conceptual example only.

**Important:** references require immutable or retained record versions. Otherwise a subsequent update could overwrite an unsynchronized version. Persist the sealed envelope before transmission for exact retries, or use a properly designed coalescing policy.

## 4. Local database encryption

I'd evaluate **SQLCipher** independently.

| Approach | Advantages | Disadvantages |
|---|---|---|
| Plain SQLite | Simplest, fast, searchable | Readable database files |
| SQLCipher | Transparent database encryption | Additional dependency and overhead |
| Per-record encryption | Selective protection | Complicates queries, indexing and JSON extraction |

For Tanit, I'd favour SQLCipher if local encryption is required. Keep SQLite's JSON functions, indexes, FTS and context extraction available after unlocking.

Use separate keys for local database protection and cloud synchronization.

## 5. Thread responsibilities

| Thread | Responsibility |
|---|---|
| Producers | Construct records |
| Writer | Transactions, batching, outbox references |
| Readers | Queries and context extraction |
| Sync worker | Serialization, compression, encryption, upload |
| Sync receiver | Authentication, decryption, validation |
| Writer | Apply incoming changes atomically |

Never hold a database transaction open during network operations or application-level encryption.

## 6. Package boundaries

```text
pm-database/
    sqlite_engine.cpp
    record_store.cpp
    write_queue.cpp
    sync_outbox.cpp

pm-crypto/
    vault.cpp
    key_store.cpp
    record_crypto.cpp
    file_crypto.cpp

pm-sync/
    sync_worker.cpp
    sync_transport.cpp
    sync_apply.cpp
```

**Keep `pm-database` independent of E2EE, user accounts and cloud infrastructure.**

It should remain usable as a standalone embedded database package, including for entirely offline applications. The synchronization layer owns user-specific encryption and key management.
