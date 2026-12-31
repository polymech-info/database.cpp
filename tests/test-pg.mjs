#!/usr/bin/env node
import { spawn } from 'node:child_process';
import { join } from 'node:path';
import { cleanupDir, createAssert, exePath, finish, makeTempDir, requireExe, run } from './commons.mjs';
import { acquirePostgres } from '../scripts/pg-env.mjs';

const c = requireExe(createAssert());

// 1. Verify postgres capability is compiled into pm-database
const caps = run(['capabilities']);
c.assert(caps.status === 0 && caps.json?.ok === true, 'capabilities exits 0');
if (!caps.json?.postgres_sync_server) {
  console.log('  skip  pm-database built without PostgreSQL libpq (PM_DATABASE_HAS_POSTGRES=0)');
  finish(c);
}
c.assert(Array.isArray(caps.json.backends) && caps.json.backends.includes('postgres'),
  'capabilities reports postgres backend');

let pg;
try {
  pg = await acquirePostgres({ ephemeralDb: true });
} catch (err) {
  console.error(`  FAIL  could not acquire PostgreSQL (local or Docker): ${err.message}`);
  process.exit(1);
}
console.log(`  info  postgres target mode=${pg.mode}`);

const dir = makeTempDir('pm-db-pg-');
let serverProc = null;

try {
  // 2. Direct PG init + health via CLI
  const init = run(['pg', 'init', '--pg-uri', pg.uri]);
  c.assert(init.status === 0 && init.json?.ok === true, 'pg init migrates schema');
  c.assert(init.json?.health?.schema_version >= 1,
    `pg schema version >= 1 (${init.json?.health?.schema_version})`);
  c.assert(Boolean(init.json?.health?.server_version),
    `pg server version reported (${init.json?.health?.server_version})`);

  // 3. Full C++ Desktop + Android <-> HTTP Sync Server <-> PostgreSQL emulation selftest
  const st = run(['pg', 'selftest', '--pg-uri', pg.uri], { timeout: 120_000 });
  c.assert(st.status === 0 && st.json?.ok === true, 'pg selftest exits 0 and ok');
  c.assert(st.json?.failed === 0 && st.json?.passed >= 80,
    `pg selftest zero failures (${st.json?.passed} checks)`);
  if (st.json?.ok) {
    console.log(
      `  [pg-selftest] pg=${st.json.pg_server_version} ` +
      `2MiB_llm_push=${st.json.llm_2m_http_push_ms.toFixed(1)}ms ` +
      `2MiB_llm_pull=${st.json.llm_2m_http_pull_ms.toFixed(1)}ms`
    );
  } else {
    console.log('  selftest output:', st.stdout, st.stderr);
  }

  // 4. Separate-process standalone `pm-database pg serve` + CLI Desktop/Android sync emulation
  const listenInfo = await new Promise((resolveListen, rejectListen) => {
    serverProc = spawn(exePath(), ['pg', 'serve', '--pg-uri', pg.uri, '--bind', '127.0.0.1', '--port', '0'], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let buf = '';
    const timer = setTimeout(() => rejectListen(new Error('pg serve startup timeout')), 10_000);
    serverProc.stdout.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      const nl = buf.indexOf('\n');
      if (nl !== -1) {
        clearTimeout(timer);
        try {
          resolveListen(JSON.parse(buf.slice(0, nl)));
        } catch (e) {
          rejectListen(e);
        }
      }
    });
    serverProc.on('exit', (code) => {
      clearTimeout(timer);
      rejectListen(new Error(`pg serve exited early with code ${code}`));
    });
  });

  const serverUrl = listenInfo.url;
  c.assert(listenInfo.ok === true && listenInfo.event === 'listening' && listenInfo.port > 0,
    `standalone pg serve listening on ${serverUrl}`);

  // HTTP health via CLI
  const hh = run(['pg', 'health', '--server', serverUrl]);
  c.assert(hh.status === 0 && hh.json?.ok === true && hh.json?.health?.backend === 'postgres',
    'pg health --server responds ok over HTTP');

  // Provision vault & approve Android over HTTP CLI
  const acct = 'acct-cli-emu';
  const vault = 'vault-cli-emu';
  const cv = run(['pg', 'create-vault', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'desktop-win']);
  c.assert(cv.status === 0 && cv.json?.ok === true, 'CLI create-vault over HTTP succeeds');

  const ap = run(['pg', 'approve-device', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'android-pixel']);
  c.assert(ap.status === 0 && ap.json?.ok === true, 'CLI approve-device over HTTP succeeds');

  // Desktop writes a settings subtree & an LLM session turn locally, then syncs via HTTP server
  const desktopDb = join(dir, 'desktop.db');
  const androidDb = join(dir, 'android.db');

  run(['--db', desktopDb, 'put', '--account', acct, '--vault', vault,
    '--collection', 'settings', '--id', 'settings:providers', '--op-id', 'op-cli-set-1',
    '--sort-key', '10', '--data', '{"default":"local-llama","temperature":0.2}']);
  run(['--db', desktopDb, 'put', '--account', acct, '--vault', vault,
    '--collection', 'llm_turn', '--id', 'turn-cli-1', '--parent', 'sess-cli-1',
    '--op-id', 'op-cli-turn-1', '--sort-key', '100',
    '--data', '{"role":"user","text":"hello from desktop sqlite -> http -> postgres"}']);

  const dSync = run(['--db', desktopDb, 'pg', 'sync', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'desktop-win']);
  c.assert(dSync.status === 0 && dSync.json?.ok === true && dSync.json?.report?.pushed === 2,
    'Desktop CLI pg sync pushes 2 records (settings + llm_turn) to HTTP server');

  // Android CLI pulls from HTTP server into fresh Android SQLite DB
  const aSync = run(['--db', androidDb, 'pg', 'sync', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'android-pixel']);
  c.assert(aSync.status === 0 && aSync.json?.ok === true && aSync.json?.report?.pulled_applied === 2,
    'Android CLI pg sync pulls both records from PostgreSQL via HTTP server');

  const aGet = run(['--db', androidDb, 'get', '--account', acct, '--vault', vault,
    '--id', 'settings:providers', '--include-payload']);
  c.assert(aGet.status === 0 && aGet.json?.payload?.includes('local-llama'),
    'Android SQLite replica contains exact Desktop settings subtree');

  // Android modifies settings:providers locally & syncs back -> Desktop pulls rev 2
  run(['--db', androidDb, 'put', '--account', acct, '--vault', vault,
    '--collection', 'settings', '--id', 'settings:providers', '--op-id', 'op-cli-set-2',
    '--sort-key', '10', '--data', '{"default":"cloud-claude","temperature":0.5}']);

  const aPush = run(['--db', androidDb, 'pg', 'push', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'android-pixel']);
  c.assert(aPush.status === 0 && aPush.json?.report?.pushed === 1,
    'Android CLI pg push uploads updated settings rev 2');

  const dPull = run(['--db', desktopDb, 'pg', 'pull', '--server', serverUrl,
    '--account', acct, '--vault', vault, '--device', 'desktop-win']);
  c.assert(dPull.status === 0 && dPull.json?.report?.pulled_applied === 1,
    'Desktop CLI pg pull receives Android settings rev 2');

  const dGet = run(['--db', desktopDb, 'get', '--account', acct, '--vault', vault,
    '--id', 'settings:providers', '--include-payload']);
  c.assert(dGet.status === 0 && dGet.json?.record?.server_revision === 2 &&
    dGet.json?.payload?.includes('cloud-claude'),
    'Desktop SQLite replica converged to Android rev 2');

  // Inspect server-side PostgreSQL directly via `pg query`
  const pq = run(['pg', 'query', '--pg-uri', pg.uri, '--account', acct, '--vault', vault,
    '--collection', 'settings', '--include-payload']);
  c.assert(pq.status === 0 && pq.json?.count === 1 && pq.json?.records?.[0]?.server_revision === 2,
    'Direct pg query inspects synced rev 2 row in PostgreSQL');

  if (serverProc) {
    serverProc.kill();
    await new Promise((r) => setTimeout(r, 150));
    serverProc = null;
  }

  const adminToken = 'admin-cli-token';
  const deviceToken = 'device-cli-token';
  const authListen = await new Promise((resolveListen, rejectListen) => {
    serverProc = spawn(exePath(), [
      'pg', 'serve', '--pg-uri', pg.uri, '--bind', '127.0.0.1', '--port', '0',
      '--require-auth', '--admin-token', adminToken,
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    let buf = '';
    const timer = setTimeout(() => rejectListen(new Error('auth pg serve startup timeout')), 10_000);
    serverProc.stdout.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      const nl = buf.indexOf('\n');
      if (nl !== -1) {
        clearTimeout(timer);
        try {
          resolveListen(JSON.parse(buf.slice(0, nl)));
        } catch (e) {
          rejectListen(e);
        }
      }
    });
    serverProc.on('exit', (code) => {
      clearTimeout(timer);
      rejectListen(new Error(`auth pg serve exited early with code ${code}`));
    });
  });
  c.assert(authListen.ok === true && authListen.require_auth === true,
    'auth pg serve reports require_auth');

  const authUrl = authListen.url;
  const denied = run(['pg', 'create-vault', '--server', authUrl,
    '--account', 'acct-auth', '--vault', 'vault-auth', '--device', 'desktop-win']);
  c.assert(denied.status !== 0, 'create-vault without admin bearer is rejected');

  const allowed = run(['pg', 'create-vault', '--server', authUrl, '--bearer', adminToken,
    '--account', 'acct-auth', '--vault', 'vault-auth', '--device', 'desktop-win']);
  c.assert(allowed.status === 0 && allowed.json?.ok === true, 'create-vault with admin bearer succeeds');

  const issued = run(['pg', 'issue-token', '--server', authUrl, '--bearer', adminToken,
    '--account', 'acct-auth', '--vault', 'vault-auth', '--device', 'desktop-win',
    '--token', deviceToken]);
  c.assert(issued.status === 0 && issued.json?.ok === true, 'issue-token with admin bearer succeeds');

  const authDb = join(dir, 'auth-desktop.db');
  run(['--db', authDb, 'put', '--account', 'acct-auth', '--vault', 'vault-auth',
    '--collection', 'llm_turn', '--id', 'turn-auth-1', '--op-id', 'op-auth-cli-1',
    '--data', '{"role":"user","text":"auth boundary"}']);
  const noTok = run(['--db', authDb, 'pg', 'sync', '--server', authUrl,
    '--account', 'acct-auth', '--vault', 'vault-auth', '--device', 'desktop-win']);
  c.assert(noTok.status !== 0, 'pg sync without device bearer is rejected');
  const withTok = run(['--db', authDb, 'pg', 'sync', '--server', authUrl, '--bearer', deviceToken,
    '--account', 'acct-auth', '--vault', 'vault-auth', '--device', 'desktop-win']);
  c.assert(withTok.status === 0 && withTok.json?.ok === true && withTok.json?.report?.pushed === 1,
    'pg sync with device bearer pushes the turn');
} finally {
  if (serverProc) {
    serverProc.kill();
    await new Promise((r) => setTimeout(r, 150));
  }
  cleanupDir(dir);
  pg.stop();
}

finish(c);
