#!/usr/bin/env node
import { cleanupDir, createAssert, finish, makeTempDir, requireExe, run } from './commons.mjs';

const c = requireExe(createAssert());
const tmp = makeTempDir('pm-db-bench-');

try {
  // Side-by-side comparison: flat-files vs naive sqlite vs tuned sqlite (text / nosync / jsonb)
  const r = run(
    [
      'bench',
      '--out-db', tmp,
      '--mode', 'compare',
      '--sessions', '4',
      '--turns-per-session', '50',
      '--turn-kib', '8',
      '--large-kib', '2048',
      '--large-every', '25',
    ],
    { timeout: 90_000 }
  );

  c.assert(r.status === 0 && r.json?.ok === true, 'compare large JSON bench exits 0');
  const results = r.json?.results || [];
  c.assert(results.length === 5, 'bench produced all 5 comparison profiles');
  console.log(`  [cpu] nlohmann::json::accept over full dataset = ${Number(r.json?.strict_json_cpu_accept_ms ?? 0).toFixed(2)} ms`);

  for (const res of results) {
    const p = res.profile;
    c.assert(res.total_records === 200, `${p}: wrote 200 records`);
    c.assert(res.large_records === 8, `${p}: wrote 8 x 2 MiB bulky JSON records`);
    c.assert(res.tail20_meta_rows === 20, `${p}: tail-20 metadata scan returned 20 rows`);
    c.assert(res.json_extract_payload_hits === 8, `${p}: payload filter matched 8 bulky records`);
    c.assert(res.wal_bytes_after_ckpt === 0, `${p}: WAL truncated cleanly after checkpoint`);
    console.log(
      `  [${p}] write=${res.write_ms.toFixed(1)}ms (${res.write_mib_per_s.toFixed(1)} MiB/s) ` +
        `tail20_meta=${res.tail20_meta_ms.toFixed(2)}ms tail20_full=${res.tail20_full_ms.toFixed(2)}ms ` +
        `summary_q=${res.json_extract_summary_ms >= 0 ? res.json_extract_summary_ms.toFixed(2) + 'ms' : 'n/a'} ` +
        `payload_q=${res.json_extract_payload_ms.toFixed(2)}ms ` +
        `slice4k=${res.blob_slice_4k_ms >= 0 ? res.blob_slice_4k_ms.toFixed(3) + 'ms' : 'n/a'} ` +
        `disk=${(res.db_bytes_after_ckpt / (1024 * 1024)).toFixed(2)}MiB`
    );
  }
} finally {
  cleanupDir(tmp);
}

finish(c);
