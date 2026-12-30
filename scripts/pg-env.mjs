import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dir = dirname(fileURLToPath(import.meta.url));
const DEFAULT_CONTAINERS_DIR = process.env.PM_CONTAINERS_DIR ||
  resolve(__dir, '../../../../../polymech/containers');

function findFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolvePort(port));
    });
  });
}

function findLocalPgBinDir() {
  if (process.platform === 'win32') {
    for (const ver of ['18', '17', '16', '15']) {
      const dir = `C:\\Program Files\\PostgreSQL\\${ver}\\bin`;
      if (existsSync(join(dir, 'initdb.exe')) && existsSync(join(dir, 'pg_ctl.exe')))
        return dir;
    }
  }
  const which = spawnSync(process.platform === 'win32' ? 'where' : 'which', ['initdb'], {
    encoding: 'utf8',
  });
  if (which.status === 0 && which.stdout.trim()) {
    const bin = dirname(which.stdout.trim().split(/\r?\n/)[0]);
    const ctl = join(bin, process.platform === 'win32' ? 'pg_ctl.exe' : 'pg_ctl');
    if (existsSync(ctl))
      return bin;
  }
  return null;
}

function startEphemeralLocalPg(binDir, port, keepDataDir) {
  const exe = (name) => join(binDir, process.platform === 'win32' ? `${name}.exe` : name);
  const root = keepDataDir || mkdtempSync(join(tmpdir(), 'pm-pg-local-'));
  const pgdata = join(root, 'data');
  const logfile = join(root, 'postgres.log');
  const isFresh = !existsSync(join(pgdata, 'PG_VERSION'));

  if (isFresh) {
    const r = spawnSync(exe('initdb'), [
      '-D', pgdata,
      '-U', 'postgres',
      '-A', 'trust',
      '--encoding=UTF8',
      '--no-locale',
    ], { encoding: 'utf8' });
    if (r.status !== 0)
      throw new Error(`initdb failed: ${r.stderr || r.stdout}`);
  }

  const start = spawnSync(exe('pg_ctl'), [
    '-D', pgdata,
    '-l', logfile,
    '-o', `-h 127.0.0.1 -p ${port} -k ""`,
    '-w',
    'start',
  ], { stdio: 'ignore' });
  if (start.status !== 0) {
    const logText = existsSync(logfile) ? readFileSync(logfile, 'utf8') : '';
    throw new Error(`pg_ctl start failed (exit ${start.status}): ${logText}`);
  }

  const uri = `postgresql://postgres@127.0.0.1:${port}/postgres`;
  return {
    mode: 'local-ephemeral',
    uri,
    binDir,
    dataDir: pgdata,
    stop() {
      spawnSync(exe('pg_ctl'), ['-D', pgdata, '-m', 'fast', '-w', 'stop'], { stdio: 'ignore' });
      if (!keepDataDir)
        rmSync(root, { recursive: true, force: true });
    },
  };
}

function startDockerPolymechBasePg({ ephemeralDb = true } = {}) {
  const app = process.env.PM_PG_CONTAINER || 'polymech-base';
  const inspect = spawnSync('docker', ['inspect', '-f', '{{.State.Running}}', app], {
    encoding: 'utf8',
  });
  let running = inspect.status === 0 && inspect.stdout.trim() === 'true';

  if (!running && existsSync(join(DEFAULT_CONTAINERS_DIR, 'launcher'))) {
    const start = spawnSync('bash', ['launcher', 'start', app], {
      cwd: DEFAULT_CONTAINERS_DIR,
      encoding: 'utf8',
    });
    if (start.status === 0)
      running = true;
  }
  if (!running)
    throw new Error(`Docker container '${app}' is not running (see @containers/README.md)`);

  // Check if host port 5432 is bound to polymech-base or another local postgres service
  const passFile = join(DEFAULT_CONTAINERS_DIR, 'shared', app, 'zitadel', 'dbpass');
  let dbpass = '';
  if (existsSync(passFile)) {
    dbpass = readFileSync(passFile, 'utf8').trim();
  } else {
    const r = spawnSync('docker', ['exec', app, 'cat', '/shared/zitadel/dbpass'], { encoding: 'utf8' });
    if (r.status === 0 && r.stdout.trim())
      dbpass = r.stdout.trim();
  }
  if (!dbpass)
    throw new Error(`Unable to read postgres password for ${app} (${passFile})`);

  const dbName = ephemeralDb ? `pm_sync_test_${process.pid}_${Date.now()}` : 'pm_sync';
  const create = spawnSync('docker', [
    'exec', app, 'psql', '-U', 'postgres', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1',
    '-c', `CREATE DATABASE "${dbName}";`,
  ], { encoding: 'utf8' });
  if (create.status !== 0 && !/already exists/i.test(create.stderr || ''))
    throw new Error(`docker exec CREATE DATABASE failed: ${create.stderr || create.stdout}`);

  let hostPort = process.env.PM_PG_DOCKER_PORT || '';
  if (!hostPort) {
    const pr = spawnSync('docker', ['port', app, '5432/tcp'], { encoding: 'utf8' });
    if (pr.status === 0 && pr.stdout.trim()) {
      const m = pr.stdout.trim().match(/:(\d+)\s*$/m);
      if (m) hostPort = m[1];
    }
  }
  if (!hostPort) hostPort = '5432';
  const uri = `postgresql://postgres:${encodeURIComponent(dbpass)}@127.0.0.1:${hostPort}/${dbName}`;
  return {
    mode: 'docker-polymech-base',
    container: app,
    dbName,
    uri,
    stop() {
      if (!ephemeralDb) return;
      spawnSync('docker', [
        'exec', app, 'psql', '-U', 'postgres', '-d', 'postgres',
        '-c', `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${dbName}';`,
        '-c', `DROP DATABASE IF EXISTS "${dbName}";`,
      ], { encoding: 'utf8' });
    },
  };
}

/**
 * Resolve a live PostgreSQL URI for testing or running `pm-database pg serve`.
 * Priority:
 *   1. Explicit PM_PG_URI or DATABASE_URL env var
 *   2. Locally installed PostgreSQL (ephemeral isolated cluster on a free port)
 *   3. Docker polymech-base container (@containers/README.md)
 */
export async function acquirePostgres({ keepDataDir = null, ephemeralDb = true } = {}) {
  const forcedMode = (process.env.PM_PG_MODE || '').toLowerCase();
  const envUri = process.env.PM_PG_URI || process.env.DATABASE_URL || '';

  if (envUri && forcedMode !== 'local' && forcedMode !== 'docker') {
    return {
      mode: 'env',
      uri: envUri,
      stop() {},
    };
  }

  if (forcedMode !== 'docker') {
    const binDir = findLocalPgBinDir();
    if (binDir) {
      const port = await findFreePort();
      return startEphemeralLocalPg(binDir, port, keepDataDir);
    }
  }

  return startDockerPolymechBasePg({ ephemeralDb });
}

export function findLocalPgBinDirSync() {
  return findLocalPgBinDir();
}
