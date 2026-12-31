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

---

# Performance

Measured on Windows NTFS (MSVC 19.52 `/O2 /W4`, C++20) with pinned **SQLite `3.51.3`** (`sqlite3_libversion_number() == 3051003`, containing the WAL-reset corruption fix).

Decision note: **SQLCipher is not used.** Local and sync protection uses per-record libsodium XChaCha20-Poly1305 (`PMVR/v1`) through `pm::database::PayloadCodec`, keeping `pm-database-lib` crypto-free and allowing plaintext + encrypted collections in one database.

## 1. Engine baseline & verified assurances

Engine settings used across all tuned/queue runs:
- `WAL` (activation verified), `PRAGMA synchronous = NORMAL` by default (`Durability::Full` selects `FULL`), `PRAGMA page_size = 16384`, `PRAGMA cache_size = -32768` (32 MiB), `PRAGMA mmap_size = 67108864` (64 MiB), `PRAGMA journal_size_limit = 33554432` (32 MiB), `PRAGMA busy_timeout = 5000`.
- Schema v2 split `record_payloads` table, cached `SQLITE_PREPARE_PERSISTENT` statements, `SQLITE_STATIC` zero-copy binds, non-owning `column_*_view()` reads, and `ORDER BY r.sort_key DESC, r.record_id DESC` index alignment (eliminating `TEMP B-TREE` sorts — cut tail-20 full hydration from `4.54 ms` to `1.93 ms`).

Assurances verified by `pm-database queue-selftest` (103/103 checks) and `tests/test-queue.mjs` (20/20):
- SQLite `>= 3.51.3` asserted at runtime.
- **Failed `COMMIT` recovery:** a deferred foreign-key violation leaves the connection inside the transaction; `rollback()` restores autocommit and a later `BEGIN IMMEDIATE` succeeds.
- **Concurrent migrations:** two writable openers serialize on `BEGIN IMMEDIATE`, both reach schema v5, and a read-only opener reports the same `schema_migrations` version.
- **Snapshot bootstrap progress:** `sync_snapshots` persists `snapshot_id` / watermark / `after_record_id` without advancing `sync_cursors`. `checkpoint_passive()` succeeds.
- **Read-after-write consistency:** 160/160 exact hits across 8 concurrent writer threads + 2 dedicated `SQLITE_OPEN_READONLY` WAL reader connections.
- **Logical transaction atomicity & `SAVEPOINT` isolation:** conflicting logical transaction in a shared group-commit batch rolls back cleanly without affecting sibling transactions; no caller is acknowledged before outer `COMMIT` succeeds.
- **Coalescing rules:** 50 rapid `Buffered` progress updates coalesce to the latest value; `Committed` turns never coalesce even when a `coalesce_key` is supplied. Coalesce only replaces the immediately preceding compatible `Buffered` entry and never jumps across a `Committed` or `Barrier` write.
- **Oversized single records (`> max_batch_bytes`):** 2 MiB record against a 256 KiB batch cap runs solo without deadlock.
- **Shutdown drain:** 60 `Buffered` writes followed immediately by `shutdown()` persist 60/60 with `0.06–0.09 ms` drain time (zero lost, zero duplicated). Concurrent `shutdown()` calls join once.
- **`flush_checked()`:** drain still succeeds via `barrier()`, then reports a preceding logical transaction failure.
- **Long-running reader snapshot:** `-wal` retains frames while an open `BEGIN` snapshot exists and truncates cleanly to `0` bytes after snapshot release + checkpoint.
- **Cross-process concurrent CLI writes:** 2 independent `pm-database.exe` processes writing concurrently to the same WAL DB finish 30/30 with `PRAGMA integrity_check = ok`.

## 2. Critical Windows finding: `wait_for(2ms)` timer-tick trap

An initial `WriteQueue` prototype slept `cv.wait_for(2ms)` before flushing a batch even when `WriteMode::Committed` callers were blocked on `.get()`. On Windows (default `15.625 ms` scheduler quantum), `wait_for(2ms)` actually slept **`15.6 ms` per batch**, collapsing `D-queue-batched-readers` to `519 ops/s` (`write p50 = 15.35 ms`).

**Fix:** `coalesce_window_ms` now sleeps **only** when all queued items are fire-and-forget `WriteMode::Buffered`. Whenever any `Committed` or `Barrier` item is queued, the writer flushes immediately with **zero sleep** (opportunistic group commit: writers arriving while the current `COMMIT` runs naturally accumulate into the very next batch). This raised `D-queue-batched-readers` from `519 ops/s` to **`4,507–7,646 ops/s`** (`8.7×` improvement).

## 3. Contention matrix: Config A / B / C / D (`pm-database queue-bench`)

Identical durability (`WAL` + `synchronous=NORMAL`), 2 concurrent reader threads, mixed inserts (80%) + updates (20%) across `1 KiB`, `16 KiB`, `256 KiB`, and `2 MiB` JSON payloads. Every run reported `0` write errors, `0` `SQLITE_BUSY` errors, `integrity_ok = true`, and `0` retained WAL bytes after checkpoint.

| Scenario | Config | Throughput | Write p50 / p95 / p99 | Read p50 / p95 / p99 | Batches | WAL peak |
|---|---|---:|---:|---:|---:|---:|
| **1 producer** (`60` ops, nosync) | A — shared conn | `831 ops/s` (`40.7 MiB/s`) | `0.17 / 0.97 / 24.54 ms` | `0.13 / 0.28 / 14.41 ms` | — | `8.84 MiB` |
| | B — multi-conn | `2,540 ops/s` (`124.3 MiB/s`) | `0.20 / 0.96 / 4.81 ms` | `0.17 / 0.26 / 0.39 ms` | — | `8.84 MiB` |
| | C — queue (nobatch) | `1,898 ops/s` (`92.9 MiB/s`) | `0.23 / 1.26 / 5.12 ms` | `0.18 / 0.36 / 0.66 ms` | `60` | `8.84 MiB` |
| | **D — queue + batch + 2 RO** | **`2,011 ops/s` (`98.4 MiB/s`)** | **`0.27 / 0.96 / 5.23 ms`** | **`0.19 / 0.35 / 0.67 ms`** | **`60`** | **`8.84 MiB`** |
| **4 producers** (`240` ops, nosync) | A — shared conn | `881 ops/s` (`21.1 MiB/s`) | `0.13 / 0.96 / 27.11 ms` | `0.11 / 0.17 / 5.19 ms` | — | `15.84 MiB` |
| | B — multi-conn | `2,215 ops/s` (`53.1 MiB/s`) | `0.15 / 0.67 / 26.62 ms` | `0.12 / 0.23 / 0.32 ms` | — | `16.29 MiB` |
| | C — queue (nobatch) | `2,992 ops/s` (`71.7 MiB/s`) | `0.71 / 1.93 / 28.43 ms` | `0.18 / 0.35 / 0.47 ms` | `240` | `16.15 MiB` |
| | **D — queue + batch + 2 RO** | **`3,027 ops/s` (`72.5 MiB/s`)** | **`0.64 / 3.48 / 22.44 ms`** | **`0.18 / 0.33 / 0.47 ms`** | **`117`** | **`15.69 MiB`** |
| **8 producers** (`480` ops, nosync) | A — shared conn | `322–1,372 ops/s` | `0.11 / 0.44 / 33–116 ms` | `0.09 / 0.12 / 0.16 ms` | — | `15.91 MiB` |
| | B — multi-conn | `1,502–2,268 ops/s` | `0.14 / 2.44 / 44–89 ms` | `0.12 / 0.22 / 0.31 ms` | — | `21.55 MiB` |
| | C — queue (nobatch) | `2,848 ops/s` (`56.4 MiB/s`) | `0.92 / 17.21 / 33.62 ms` | `0.11 / 0.21 / 0.28 ms` | `480` | `16.01 MiB` |
| | **D — queue + batch + 2 RO** | **`4,507 ops/s` (`89.2 MiB/s`)** | **`0.62 / 6.80 / 25.74 ms`** | **`0.10 / 0.23 / 0.30 ms`** | **`94`** | **`16.16 MiB`** |
| **16 producers** (`960` ops, nosync) | A — shared conn | `546 ops/s` (`9.7 MiB/s`) | `0.13 / 0.65 / 148.11 ms` | `0.09 / 0.15 / 0.22 ms` | — | `15.96 MiB` |
| | B — multi-conn | `1,216 ops/s` (`21.5 MiB/s`) | `0.13 / 0.71 / 150.78 ms` | `0.10 / 0.20 / 0.30 ms` | — | `21.25 MiB` |
| | C — queue (nobatch) | `3,221 ops/s` (`57.0 MiB/s`) | `2.07 / 23.08 / 31.07 ms` | `0.13 / 0.29 / 0.39 ms` | `960` | `16.10 MiB` |
| | **D — queue + batch + 2 RO** | **`7,646 ops/s` (`135.4 MiB/s`)** | **`1.03 / 4.92 / 37.62 ms`** | **`0.13 / 0.30 / 0.38 ms`** | **`69`** | **`17.34 MiB`** |
| **8 producers + outbox** (`--sync`) | A — shared conn | `976 ops/s` (`19.3 MiB/s`) | `0.16 / 1.10 / 114.66 ms` | `0.09 / 0.15 / 0.17 ms` | — | `15.80 MiB` |
| | B — multi-conn | `993 ops/s` (`19.7 MiB/s`) | `0.25 / 7.23 / 82.97 ms` | `0.14 / 0.29 / 0.49 ms` | — | `21.84 MiB` |
| | C — queue (nobatch) | `1,624 ops/s` (`32.1 MiB/s`) | `1.87 / 24.51 / 38.58 ms` | `0.16 / 0.36 / 0.61 ms` | `480` | `16.90 MiB` |
| | **D — queue + batch + 2 RO** | **`3,175 ops/s` (`62.8 MiB/s`)** | **`1.02 / 5.39 / 45.95 ms`** | **`0.14 / 0.31 / 0.41 ms`** | **`95`** | **`18.86 MiB`** |

Key takeaways:
- At **1 producer**, separating readers (`D`) cuts read p99 latency **21.5×** (`14.41 ms → 0.67 ms`) by keeping WAL reads off the writer mutex during 2 MiB writes.
- At **16 producers**, `D` delivers **`14.0×`** higher throughput than shared-connection `A` and **`6.3×`** higher than multi-connection `B`, cuts write p99 **4×** (`148–151 ms → 37.6 ms`), and collapses `960` WAL commits into `69` batches (`13.9×` fewer commits).
- **Schema v3 copy-on-overwrite outbox references (2× write amplification fixed):** `outbox.payload_inline = 0` now references `record_payloads` / `records` instead of duplicating payloads on write, materializing a detached copy only when a record is overwritten, deleted, or overwritten by `apply_pull_page` before `ack_outbox`. Post-fix parity in the same thermal run:
  - `bench --mode compare` (`17.5 MiB` raw): `sqlite-tuned-text` (`--sync`) dropped from **`36.8 MiB` → `17.83 MiB`** (`1.00×` vs `nosync` `17.83 MiB`) and write ratio vs `nosync` dropped from **`2.04×` → `~0.94–1.00×`** (`189.7 ms` vs `202.7 ms`); `sqlite-tuned-jsonb` dropped from **`36.6 MiB` → `17.64 MiB`**.
  - `queue-bench` (`D-queue-batched-readers`, 8 producers × 60 ops): `--sync` DB size `10.53 MiB` vs `nosync` `10.50 MiB` (`1.003×`) and throughput parity (`1,457 ops/s` vs `1,248 ops/s`).
  - `pm-encryption vault-bench` (`llm xchacha20-sync`): DB size dropped from **`38.25 MiB` → `19.27 MiB`** (`1.00×` vs `xchacha20-nosync`), with write time matching `xchacha20-nosync` (`258.0 ms` vs `266.6 ms`).

## 4. Flat files vs. SQLite baselines (`pm-database bench --mode compare`)

**Large JSON (`200` records, `8 × 2 MiB` bulky JSON + `192 × 8 KiB` turns = `17.5 MiB` raw; standalone `nlohmann::json::accept()` CPU cost = `126–140 ms`):**

| Profile | Write | Tail-20 meta | Tail-20 full (2.15 MiB) | Summary query | Payload JSON scan | 4 KiB slice | Disk |
|---|---:|---:|---:|---:|---:|---:|---:|
| `flat-files` | `232.6 ms` (`75.2 MiB/s`) | `0.14 ms` | `18.38 ms` | n/a | `221.5 ms` | `0.053 ms` | `17.5 MiB` |
| `sqlite-naive-per-row` (4 KiB, inline, strict JSON, outbox) | `394.0 ms` (`44.4 MiB/s`) | `0.18 ms` | `2.87 ms` | `0.46 ms` | `30.2 ms` | `0.090 ms` | `35.3 MiB` |
| `sqlite-tuned-text` (16 KiB, mmap, split, batch, outbox) | `152.8 ms` (`114.4 MiB/s`) | `0.18 ms` | `1.93 ms` | `0.33 ms` | `19.1 ms` | `0.039 ms` | `36.8 MiB` |
| `sqlite-tuned-text-nosync` (no outbox duplication) | **`74.0 ms` (`236.4 MiB/s`)** | **`0.15 ms`** | **`1.53 ms`** | **`0.29 ms`** | `19.1 ms` | **`0.035 ms`** | **`17.8 MiB`** |
| `sqlite-tuned-jsonb` (with outbox) | `183.1 ms` (`95.5 MiB/s`) | `0.16 ms` | `2.97 ms` | `0.34 ms` | **`8.1 ms`** | n/a | `36.6 MiB` |

**Small turns on Windows NTFS (`1,000 × 4 KiB` = `3.8 MiB` raw):**
- `flat-files`: `1,428.4 ms` (`2.67 MiB/s`) | `sqlite-naive-per-row`: `261.9 ms` (`14.6 MiB/s`) | `sqlite-tuned-text`: `24.6 ms` (`155.2 MiB/s`, **58× faster**) | `sqlite-tuned-text-nosync`: **`15.2 ms` (`250.5 MiB/s`, 94× faster)**.

## 5. Per-record libsodium encryption (`pm-encryption vault-bench`)

Measured with real `pm-encryption-lib` primitives (`PMVR/v1` `crypto_aead_xchacha20poly1305_ietf` + 50 B overhead + canonical AAD, `PMVA/v1` `crypto_secretstream_xchacha20poly1305`, `PMRK/v1` Argon2id) wired through `pm::database::PayloadCodec`:

- **Pure crypto throughput:**
  - XChaCha20-Poly1305 `4 KiB`: seal **`388.4 MiB/s`**, open **`540.8 MiB/s`** (`~7–10 µs`/record)
  - XChaCha20-Poly1305 `2 MiB`: seal **`632.2 MiB/s`**, open **`676.3 MiB/s`**
  - `crypto_secretstream` `16 MiB` (64 KiB chunks): seal **`576.0 MiB/s`**, open **`586.3 MiB/s`**
  - Argon2id recovery KDF: `Interactive` **`86.9 ms`**, `Moderate` **`477.0 ms`**
- **Substitute #1 — `settings_store` (`25` subtrees / `162.9 KiB`, incl. 1,000-row `browser_history`):**
  - Monolithic `PME1` full-file rewrite: cold load `11.87 ms`, 100× single-field update **`1,380.9 ms`** (`13.8 ms`/edit)
  - Per-subtree encrypted SQLite (`PMVR`): cold load all 25 = **`0.64 ms`** (`18.5×` faster), 100× per-row `scite` updates = **`14.0 ms`** (**`98.4×` faster**), 100× batched = **`1.1 ms`** (**`1,255×` faster**)
- **Substitute #2 — `agent_ipc` (`200` live `~512 B` descriptors):**
  - Flat files: register `181.6 ms` / list `19.76 ms`
  - Plaintext SQLite: register `49.8 ms` / list `0.95 ms`
  - Encrypted SQLite (`PMVR`): register **`57.8 ms`** / list **`1.61 ms`** (`+40 µs`/register, `+3.3 µs`/decrypt)
- **Substitute #3 — `llm_session` (`200` turns, `8 × 2 MiB` bulky = `17.5 MiB`):**
  - `plain-nosync` vs **`xchacha20-nosync`**: write `95.0 ms` (`184.1 MiB/s`) vs **`135.9 ms` (`128.8 MiB/s`)**, tail-20 full `2.53 ms` vs **`5.41 ms`** (still `3.4×` faster than plaintext flat files), single 2 MiB get `2.59 ms` vs **`4.48 ms`**, DB size `19.25 MiB` vs **`19.25 MiB`**
  - `plain-sync` vs **`xchacha20-sync`**: write `191.4 ms` (`91.4 MiB/s`) vs **`223.8 ms` (`78.2 MiB/s`, `+17%`)**, DB size `38.25 MiB` vs **`38.25 MiB`**

