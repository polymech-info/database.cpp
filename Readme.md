# Polymech Database Layer (`pm-database`)

Portable C++20 record, sync-replica, and benchmark library with a standalone CLI (`pm-database`).

- **SQLite is a backend** (`BackendKind::Sqlite`, default) behind `pm::database::RecordStore`, not a leaked public API. `BackendKind::Memory` implements the same contract for differential testing; future backends (e.g. PostgreSQL) sit behind the same boundary.
- **Encryption is optional**: plaintext / local-only records work out of the box with `PassThroughCodec` and zero crypto dependencies. Callers that want user-key encryption inject a `pm::database::PayloadCodec` (wired to `pm-encryption-lib` via `VaultPayloadCodec`); encrypted records fail closed when opened without an encrypting codec or with the wrong key.
- **Per-record encryption boundary**: SQLite does not have write-transform hooks (`sqlite3_update_hook` is notification-only, and page-level VFS encryption cannot sync individual records zero-knowledge). `RecordStore` calls `PayloadCodec::seal()` / `open()` per record at the store boundary, so one AEAD seal covers both local storage and E2EE sync outbox payloads while allowing plaintext and encrypted collections to coexist in one database.
- **Fail-fast & large JSON stress testing**: strict UTF-8 JSON checks, configurable size limits, atomic write+outbox and pull-page+cursor transactions, tombstone non-resurrection, account isolation, fault-injection hooks, `EXPLAIN QUERY PLAN`, and a 5-way `bench` subcommand comparing flat JSON files on disk vs. naive SQLite vs. tuned SQLite (`text` / `jsonb` / `nosync`) and `sqlite3_blob_open` slicing.

`operator bool` on `pm::database::Error` is **true on failure**, so `if (auto err = store->put_record(...)) return err;` reads directly.

## Low-level SQLite design & measured numbers

Schema v5 keeps the v4 split-payload, copy-on-overwrite outbox, and outbox metadata snapshot, and stores interrupted snapshot-bootstrap progress in `sync_snapshots` separately from `sync_cursors`. Schema v4 snapshots `parent_id` / `sort_key` / `summary_json` / `payload_is_json` onto each outbox row so sync push does not hydrate metadata from the live record. Writable opens take `BEGIN IMMEDIATE` before reading `schema_migrations`, apply pending migrations in that same transaction, reject a database newer than this build, and publish the same version to `PRAGMA user_version` so read-only openers agree. Schema v3 separates compact metadata (`records`) from large payloads (`record_payloads`, `PayloadLayout::SplitTable` default), replaces full-payload duplication in `outbox.wire_payload` with copy-on-overwrite references (`outbox.payload_inline = 0`, indexed via partial index `idx_outbox_scope_record_ref`, detaching a snapshot only if a record is overwritten/deleted/pulled before `ack_outbox`), caches hot statements with `sqlite3_prepare_v3(..., SQLITE_PREPARE_PERSISTENT)`, uses `SQLITE_STATIC` zero-copy binds and non-owning `column_*_view()` reads, defaults to `16 KiB` pages + `32 MiB` writer cache + `16 MiB` reader cache + `64 MiB` `mmap` on desktop (`8 KiB` / `8 MiB` / `4 MiB` / `16 MiB` on Android), aligns descending `ORDER BY r.sort_key DESC, r.record_id DESC` with `(…, sort_key, record_id)` indexes to avoid `TEMP B-TREE` sorts, and exposes `put_batch()` and `read_payload_slice()` (`sqlite3_blob_open`).

Measured on Windows NTFS (MSVC Release/Dev `/W4`, SQLite 3.51.3):

- **Large JSON workload (`200` records, `8 × 2 MiB` bulky JSON + `192 × 8 KiB` turns = `17.5 MiB` raw; standalone `nlohmann::json::accept()` CPU cost = `126 ms`):**
  - `flat-files`: write `232.6 ms` (`75.2 MiB/s`), tail-20 full `18.38 ms`, payload JSON scan `221.5 ms`, 4 KiB seek+read `0.053 ms`, disk `17.5 MiB`
  - `sqlite-naive-per-row` (4 KiB pages, no mmap, inline blob, per-row commit, `strict_json=true`, with outbox): write `394.0 ms` (`44.4 MiB/s`), tail-20 full `2.87 ms`, summary query `0.46 ms`, payload scan `30.2 ms`, 4 KiB slice `0.090 ms`, disk `35.3 MiB`
  - `sqlite-tuned-text` (16 KiB pages, 64 MiB mmap, split payload table, `put_batch`, persistent stmts, with outbox): write `152.8 ms` (`114.4 MiB/s`), tail-20 full `1.93 ms`, summary query `0.33 ms`, payload scan `19.1 ms`, 4 KiB slice `0.039 ms` (vs `1.66 ms` full get), disk `36.8 MiB`
  - `sqlite-tuned-text-nosync` (same without `outbox.wire_payload` duplication): write `74.0 ms` (`236.4 MiB/s`), tail-20 full `1.53 ms`, summary query `0.29 ms`, 4 KiB slice `0.035 ms`, disk `17.8 MiB`
  - `sqlite-tuned-jsonb` (with outbox): write `183.1 ms` (`95.5 MiB/s`), tail-20 full `2.97 ms`, payload scan `8.1 ms`, full get `2.71 ms` (`sqlite3_blob_open` unavailable), disk `36.6 MiB`
- **Small-turn workload (`1,000 × 4 KiB` turns = `3.8 MiB` raw on NTFS):**
  - `flat-files`: write `1,428.4 ms` (`2.67 MiB/s`), payload scan `111.9 ms`
  - `sqlite-naive-per-row`: write `261.9 ms` (`14.6 MiB/s`), payload scan `7.2 ms`
  - `sqlite-tuned-text`: write `24.6 ms` (`155.2 MiB/s`), payload scan `4.8 ms`
  - `sqlite-tuned-text-nosync`: write `15.2 ms` (`250.5 MiB/s`)
  - `sqlite-tuned-jsonb`: write `32.4 ms` (`117.7 MiB/s`), payload scan `1.56 ms`

### Known trade-offs & concurrency notes

- **Plain UTF-8 JSON text + small `summary_json` is the default** over JSONB: `summary_json` queries run in `~0.3 ms` without JSONB's `+20%` write overhead, `+63%` full-read reconversion cost, or loss of `sqlite3_blob_open` slicing.
- **Outbox copy-on-overwrite references (Schema v3 — 2× write amplification eliminated)**: `put_record` / `put_batch` writes `outbox.payload_inline = 0` with an empty `wire_payload`, and `pending_outbox` resolves the live row from `record_payloads` / `records` (converting JSONB back via `json(...)` if needed). Before any subsequent `put`, `delete_record`, or `apply_pull_page` mutates an existing record, `detach_pending_outbox_refs` snapshots the previous wire bytes into `outbox.wire_payload` (`payload_inline = 1`) so unacked retries keep byte-identical plaintext or AEAD ciphertext.
  - **Measured before vs. after (17.5 MiB large JSON workload & `pm-encryption vault-bench`):**
    - `sqlite-tuned-text` (`--sync` ON): disk dropped from **`36.8 MiB` → `17.83 MiB`** (**`1.00×`** parity with `sqlite-tuned-text-nosync`'s `17.83 MiB`), write time ratio vs. `nosync` dropped from **`2.04×`** (`149 ms` vs `73 ms`) to **`~0.94–1.00×`** (`189.7 ms` vs `202.7 ms` in the same thermal run).
    - `sqlite-tuned-jsonb` (`--sync` ON): disk dropped from **`36.6 MiB` → `17.64 MiB`** (`0.99×`).
    - `pm-encryption vault-bench` (`llm xchacha20-sync`): DB size dropped from **`38.25 MiB` → `19.27 MiB`** (`1.00×` parity with `xchacha20-nosync`), and `xchacha20-sync` write throughput now matches `xchacha20-nosync` (`258.0 ms` vs `266.6 ms`).
    - `queue-bench` (`D-queue-batched-readers`, 8 producers × 60 ops): `--sync` DB size is `10.53 MiB` vs `nosync` `10.50 MiB` (`1.003×`) with parity throughput (`1,457 ops/s` vs `1,248 ops/s`).
- **Optional bounded single-writer `WriteQueue` + read-only WAL reader pool (`include/pm/database/write_queue.hpp`):**
  - Pinned SQLite `3.51.3` (`sqlite3_libversion_number() >= 3051003` asserted in `queue-selftest` for the WAL-reset corruption fix), plus `PRAGMA journal_size_limit = 32 MiB` default. WAL activation is verified (`journal_mode` must become `wal`). `Durability::{Normal,Full}` maps to `PRAGMA synchronous`; default remains `Normal`. Failed `COMMIT` keeps the transaction active until rollback restores autocommit. `OpenOptions.cache_kib` is always KiB. Routine maintenance can use `checkpoint_passive()`; `checkpoint()` still TRUNCATEs. JSONB support is probed with `SELECT jsonb('{}')`. `SQLITE_BUSY` and `SQLITE_LOCKED` map to distinct error codes.
  - Separate queue capacity (`256` ops / `16 MiB`) vs. batch capacity (`64` ops / `2 MiB`), `WriteMode::{Buffered, Committed, Barrier}`, SAVEPOINT-isolated logical transactions (`commit_transactions_isolated`), FIFO `Buffered`-only coalescing of the immediately preceding compatible entry, solo execution for oversized records (`> max_batch_bytes`), and `2` dedicated `SQLITE_OPEN_READONLY` WAL reader connections. `flush_checked()` reports a preceding logical failure after drain; `barrier()` still only waits.
  - **Windows timer-tick finding:** `coalesce_window_ms` sleeps **only** when all queued entries are fire-and-forget `Buffered` writes; any waiting `Committed` or `Barrier` entry triggers immediate zero-sleep **opportunistic group commit** (avoids Windows' `15.625 ms` `wait_for(2ms)` timer tick, which otherwise caps throughput at `519 ops/s`).
  - **Measured contention matrix (`pm-database queue-bench`, mixed `1 KiB / 16 KiB / 256 KiB / 2 MiB` JSON + 2 concurrent readers, WAL + `synchronous=NORMAL`):**
    - `1` producer: `A-shared-conn` `831 ops/s` (`read p99=14.41 ms`) vs. `D-queue-batched-readers` **`2,011 ops/s`** (`read p99=0.67 ms`, **21.5× lower read tail**).
    - `8` producers (nosync): `A` `322–1,372 ops/s` (`w_p99=33–116 ms`), `B-multi-conn` `1,502–2,268 ops/s` (`w_p99=44–89 ms`), `C-queue-nobatch` `2,848 ops/s` vs. **`D-queue-batched-readers` `4,507 ops/s` (`89.2 MiB/s`, `w_p50/95/99=0.62/6.80/25.74 ms`, `read p99=0.30 ms`, `94` batches, `busy=0`)**.
    - `16` producers (nosync): `A` `546 ops/s` (`w_p99=148 ms`), `B` `1,216 ops/s` (`w_p99=151 ms`), `C` `3,221 ops/s` vs. **`D` `7,646 ops/s` (`135.4 MiB/s`, `14×` over A / `6.3×` over B, `w_p95=4.92 ms`, `read p99=0.38 ms`, `69` commits instead of `960`)**.
    - `8` producers (with outbox `--sync`): `A` `976 ops/s`, `B` `993 ops/s`, `C` `1,624 ops/s` vs. **`D` `3,175 ops/s` (`62.8 MiB/s`, `w_p95=5.39 ms`, `read p99=0.41 ms`)**.

## Build and test

From `packages/database.cpp`:

```text
npm run configure
npm run build:cpp
npm test
```

From the repo root:

```text
npm run configure:database
npm run build:cpp:database
npm run test:pm-database
```

By default CMake fetches the pinned SQLite amalgamation (3.51.3). To build offline against a local amalgamation directory containing `sqlite3.c` and `sqlite3.h`, pass `-DPM_DATABASE_SQLITE_DIR=<path>`. Android SDK CMake 3.22 cannot use that FetchContent URL download, so the Android subdirectory downloads and extracts the same zip with `file(DOWNLOAD)`.

Set `PM_DATABASE_CLI` to point `npm test` at another binary.

## CLI

JSON on stdout: exit `0` ok, `1` operation/protocol failure, `2` usage error.

```text
pm-database capabilities
pm-database --db local.db init
pm-database --db local.db put --account a --vault v1 --collection turn --id t1 --op-id op1 --data '{"role":"user","text":"hi"}'
pm-database --db local.db get --account a --vault v1 --id t1 --include-payload
pm-database --db local.db query --account a --vault v1 --collection turn --limit 20 --newest-first --explain
pm-database --db local.db outbox --account a --vault v1
pm-database --db local.db ack --account a --vault v1 --op-id op1 --server-rev 1
pm-database --db local.db delete --account a --vault v1 --id t1 --op-id del1 --base-rev 1
pm-database selftest
pm-database bench --mode compare --sessions 4 --turns-per-session 50 --large-kib 2048 --large-every 25
```

## PostgreSQL sync server & CLI (`pm-database pg ...`)

Desktop and Android clients keep local SQLite and sync over the HTTP server API (`local SQLite <=> HTTP Sync Server`). PostgreSQL sits behind that API. Clients do not link libpq. `PgSyncStore` compiles for the standalone package CLI and for a later in-process agent backend on the server.

- **Package CLI default:** top-level `packages/database.cpp` builds set `PM_DATABASE_BACKEND_POSTGRES=ON` and compile `PgSyncStore` when `libpq` is found. Subdirectory consumers (Tanit desktop, Android, llm session-store tests) default this OFF. Android never compiles `PgSyncStore`. The generic `SyncTransport` + `sync_replica()` driver (`include/pm/database/sync/{types,transport,replica}.hpp`, `src/sync_driver.cpp`) has zero `libpq` dependency and builds everywhere. `sync_protocol.hpp` remains a compatibility umbrella.
- **PostgreSQL schema (`pm_sync_*`, idempotent `pm_sync_schema_migrations`, currently v3):** `pm_sync_vaults`, `pm_sync_devices`, `pm_sync_records`, `pm_sync_changes`, `pm_sync_operations`. Enforces vault-level `FOR UPDATE` monotonic cursors, optimistic `base_revision` checks (`conflict`), native PG `sha256(bytea)` operation idempotency (`deduplicated` / `operation_mismatch`), tombstone non-resurrection (`tombstoned`), account isolation (`forbidden`), device revocation (`revoked`), and `retention_floor` snapshot bootstrap (`cursor_expired`). Snapshot pages reuse a frozen watermark and `snapshot_id` from the first page; interrupted bootstrap resumes from persisted `SnapshotCursor`. Push/pull honor `max_push_bytes` / `max_pull_bytes` (default 8 MiB) and always emit an oversized first record. Transport calls accept cancellation flags and deadlines. Sync failures use typed `SyncErrorCode` internally and strings at the JSON boundary. Optional `pm_sync_vaults.require_encryption` rejects plaintext pushes.
- **Local vs. Docker PostgreSQL resolution (`scripts/pg-env.mjs`):**
  1. Explicit `--pg-uri` / `PM_PG_URI` / `DATABASE_URL`
  2. Locally installed PostgreSQL (e.g. Windows PostgreSQL 18; `test:pg` and `pg:server` spin up an isolated cluster via `initdb`/`pg_ctl` on a free port)
  3. Docker fallback via `containers/README.md` (`polymech-base`, Postgres 17 on port `5432`)

```text
# Start standalone HTTP sync server (auto-resolves local PG or Docker polymech-base)
npm run pg:server

# Or run directly via CLI
pm-database pg init --pg-uri postgresql://postgres@127.0.0.1:5432/pm_sync
pm-database pg serve --pg-uri postgresql://postgres@127.0.0.1:5432/pm_sync --bind 127.0.0.1 --port 8787
pm-database pg serve --pg-uri postgresql://postgres@127.0.0.1:5432/pm_sync --require-auth --admin-token "$ADMIN"
pm-database pg create-vault --server http://127.0.0.1:8787 --account acct-1 --vault v1 --device desktop-win
pm-database pg approve-device --server http://127.0.0.1:8787 --account acct-1 --vault v1 --device android-pixel
pm-database pg issue-token --server http://127.0.0.1:8787 --account acct-1 --vault v1 --device desktop-win --token "$DEVICE"
pm-database --db desktop.db pg sync --server http://127.0.0.1:8787 --bearer "$DEVICE" --account acct-1 --vault v1 --device desktop-win
pm-database --db android.db pg sync --server http://127.0.0.1:8787 --account acct-1 --vault v1 --device android-pixel
pm-database pg query --pg-uri postgresql://postgres@127.0.0.1:5432/pm_sync --account acct-1 --vault v1 --collection settings
pm-database pg selftest --pg-uri postgresql://postgres@127.0.0.1:5432/pm_sync
```

HTTP sync routes exposed by `pm-database pg serve`: `GET /v1/health`, `POST /v1/vaults`, `POST /v1/vaults/devices/approve`, `POST /v1/vaults/devices/revoke`, `POST /v1/vaults/retention`, `POST /v1/vaults/tokens`, `POST /v1/vaults/recovery`, `POST /v1/vaults/recovery/get`, `POST /v1/sync/push`, `POST /v1/sync/pull`, `POST /v1/sync/snapshot`, `POST /v1/sync/query`. With `--require-auth`, admin routes need `Authorization: Bearer <admin-token>` and sync routes need a device token issued by `pg issue-token` (or a host `custom_verifier` such as a Zitadel JWT). File bytes stay on VFS; this server stores record payloads only.

Measured on local PostgreSQL 18.3 (`npm run test:pg`, 100 C++ `pg selftest` checks + 24 CLI/HTTP tests): 2 MiB LLM turn `Desktop SQLite -> HTTP -> PostgreSQL` push **`257.0 ms`**, `PostgreSQL -> HTTP -> Android SQLite` pull **`92.7 ms`**. `pg selftest` covers settings + LLM session sync, 2 MiB turns, concurrent 4-device push, WriteQueue producers with background HTTP sync, offline session-header merge/rebase, paginated 500-turn pull, HTTP server restart, recovery-package roundtrip, and the bearer-auth boundary (missing/wrong/expired/mismatched/revoked tokens, admin vs device, custom JWT verifier).

## Integration

The host links the static library. It does not spawn `pm-database` and it does not compile `cli/`.

```cmake
if(NOT TARGET pm-database-lib)
  set(PM_DATABASE_BACKEND_POSTGRES OFF CACHE BOOL "Client: local SQLite; sync over HTTP API" FORCE)
  add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/packages/database.cpp
                   ${CMAKE_CURRENT_BINARY_DIR}/pm-database-lib EXCLUDE_FROM_ALL)
endif()
target_link_libraries(${HOST_TARGET} PRIVATE pm-database-lib)
```

Put that inside the feature flag that owns the caller. Link every host target that calls the library. The second target must see `if(NOT TARGET pm-database-lib)`.

The host includes `pm/database/store.hpp` (and optionally `pm/database/sqlite_engine.hpp` for custom SQLite schema modules), passes explicit paths and an optional `PayloadCodec`, and maps `Error` onto its own status codes.

`npm run build:cpp:database` and `npm run test:pm-database` from the repo root exercise this package without building tanit.

Tanit desktop, security, and Android link `pm-database-lib` with the Postgres backend off. `PgSyncStore` compiles into the standalone package library when libpq is found.

## On the radar

- **Compression:** neither SQLite nor PostgreSQL compresses AEAD ciphertext usefully. Encrypted sessions need client-side compress-then-seal after the P0 correctness work.
- **Key rotation / re-encrypt:** `VaultKeyring` epoch rotation exists in `pm-encryption-lib`; local records and outbox rows are not yet rewritten onto a new epoch.
- **User export:** legal export of chat sessions to JSON / Markdown files is still unspecified.
