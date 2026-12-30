#!/usr/bin/env node
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { acquirePostgres } from './pg-env.mjs';

const __dir = dirname(fileURLToPath(import.meta.url));
const pkgRoot = resolve(__dir, '..');
const exeName = process.platform === 'win32' ? 'pm-database.exe' : 'pm-database';
const cliPath = process.env.PM_DATABASE_CLI || join(pkgRoot, 'build', 'dev', exeName);

if (!existsSync(cliPath)) {
  console.error(`pm-database CLI not found at ${cliPath}; run "npm run build:cpp" first.`);
  process.exit(1);
}

const bind = process.env.PM_SYNC_BIND || '127.0.0.1';
const port = process.env.PM_SYNC_PORT || '8787';
const dataDir = process.env.PM_PG_DATA_DIR || null;

const pg = await acquirePostgres({ keepDataDir: dataDir, ephemeralDb: false });
console.error(`[pg-server] postgres mode=${pg.mode} uri=${pg.uri.replace(/:[^:@/]+@/, ':***@')}`);

const child = spawn(cliPath, ['pg', 'serve', '--pg-uri', pg.uri, '--bind', bind, '--port', port], {
  stdio: 'inherit',
});

function shutdown() {
  child.kill('SIGINT');
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

child.on('exit', (code) => {
  pg.stop();
  process.exit(code ?? 0);
});
