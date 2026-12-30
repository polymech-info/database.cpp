#!/usr/bin/env node
import { spawn } from 'node:child_process';
import { join } from 'node:path';
import {
  cleanupDir,
  createAssert,
  exePath,
  finish,
  makeTempDir,
  requireExe,
  run,
} from './commons.mjs';

const c = requireExe(createAssert());
const tmp = makeTempDir('pm-db-queue-');

function runAsync(args) {
  return new Promise((resolve) => {
    const child = spawn(exePath(), args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => { stdout += d.toString(); });
    child.stderr.on('data', (d) => { stderr += d.toString(); });
    child.on('close', (code) => {
      let json = null;
      try { json = JSON.parse(stdout.trim()); } catch { json = null; }
      resolve({ status: code ?? -1, stdout, stderr, json });
    });
  });
}

try {
  // 1. In-process assurances from docs/queue.md
  const st = run(['queue-selftest'], { timeout: 60_000 });
  c.assert(st.status === 0 && st.json?.ok === true, 'queue-selftest exits 0 and ok');
  c.assert(
    st.json?.sqlite_version_number >= 3051003,
    `SQLite >= 3.51.3 WAL-reset fix verified (${st.json?.sqlite_version})`
  );
  c.assert(
    st.json?.failed === 0 && st.json?.passed >= 20,
    `queue-selftest zero failures (${st.json?.passed} checks)`
  );

  // 2. Config A / B / C / D contention benchmark (8 producers + 2 readers)
  const bench = run(['queue-bench', '--producers', '8', '--ops', '60'], { timeout: 120_000 });
  c.assert(bench.status === 0 && bench.json?.ok === true, 'queue-bench exits 0');
  const results = bench.json?.results || [];
  c.assert(results.length === 4, 'queue-bench produced all 4 configs (A, B, C, D)');

  for (const r of results) {
    c.assert(r.write_errors === 0, `${r.profile}: zero write errors`);
    c.assert(r.integrity_ok === true, `${r.profile}: integrity_check ok`);
    c.assert(r.wal_retained_bytes === 0, `${r.profile}: WAL truncated cleanly after checkpoint`);
    console.log(
      `  [${r.profile}] ${r.ops_per_sec.toFixed(0)} ops/s (${r.mib_per_sec.toFixed(1)} MiB/s)` +
      ` | write p50/p95/p99=${r.write_p50_ms.toFixed(2)}/${r.write_p95_ms.toFixed(2)}/${r.write_p99_ms.toFixed(2)}ms` +
      ` | read p50/p95/p99=${r.read_p50_ms.toFixed(2)}/${r.read_p95_ms.toFixed(2)}/${r.read_p99_ms.toFixed(2)}ms` +
      ` | busy=${r.busy_errors} batches=${r.batches_committed} peakQ=${r.peak_queue_ops}/${(r.peak_queue_bytes / 1024).toFixed(0)}KiB` +
      ` | walPeak=${(r.wal_peak_bytes / (1024 * 1024)).toFixed(2)}MiB ckpt=${r.checkpoint_ms.toFixed(1)}ms drain=${r.shutdown_drain_ms.toFixed(2)}ms`
    );
  }

  // 3. Cross-process concurrent writers on the same WAL database (desktop + CLI simulation)
  const xdb = join(tmp, 'cross-proc.db');
  const init = run(['--db', xdb, 'init']);
  c.assert(init.status === 0, 'cross-process WAL DB initialized');

  const procs = [];
  for (let p = 0; p < 2; p++) {
    procs.push((async () => {
      let ok = 0;
      for (let i = 0; i < 15; i++) {
        const res = await runAsync([
          '--db', xdb,
          'put',
          '--account', 'acct',
          '--vault', 'v1',
          '--collection', 'turn',
          '--id', `proc-${p}-row-${i}`,
          '--op-id', `proc-${p}-op-${i}`,
          '--no-sync',
          '--data', JSON.stringify({ proc: p, i }),
        ]);
        if (res.status === 0 && res.json?.ok) ok++;
      }
      return ok;
    })());
  }
  const counts = await Promise.all(procs);
  c.assert(counts[0] === 15 && counts[1] === 15, `cross-process concurrent CLI writes succeeded (${counts[0]}+${counts[1]}=30)`);

  const health = run(['--db', xdb, 'health']);
  c.assert(
    health.status === 0 && health.json?.health?.integrity_ok === true && health.json?.health?.record_count === 30,
    'cross-process DB passes integrity_check with all 30 rows'
  );
} finally {
  cleanupDir(tmp);
}

finish(c);
