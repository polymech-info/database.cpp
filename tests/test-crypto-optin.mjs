#!/usr/bin/env node
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { cleanupDir, createAssert, finish, makeTempDir, requireExe, run } from './commons.mjs';

const c = requireExe(createAssert());
const tmp = makeTempDir('pm-db-crypto-');

try {
  const db = join(tmp, 'optin.db');
  const marker = 'SYNTH_PRIVATE_MARKER_7731_DO_NOT_LEAK';

  // 1. Plaintext record works with no key
  const plain = run([
    '--db', db,
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'plain-1',
    '--op-id', 'op-plain',
    '--data', '{"note":"local plaintext works without keys"}',
  ]);
  c.assert(plain.status === 0 && plain.json?.record?.encoding === 'plaintext', 'plaintext write works with no key');

  // 2. Requesting --encrypt without a key fails closed
  const noKey = run([
    '--db', db,
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'sec-fail',
    '--op-id', 'op-sec-fail',
    '--encrypt',
    '--data', JSON.stringify({ secret: marker }),
  ]);
  c.assert(noKey.status === 1 && noKey.json?.code === 'encryption_required', '--encrypt without key fails closed');

  // 3. Opt-in keyed write succeeds and hides marker from raw SQLite + WAL bytes
  const sealed = run([
    '--db', db,
    '--test-key', 'user-secret-key-A',
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'sec-1',
    '--op-id', 'op-sec-1',
    '--epoch', '1',
    '--encrypt',
    '--data', JSON.stringify({ secret: marker }),
  ]);
  c.assert(sealed.status === 0 && sealed.json?.record?.encoding === 'encrypted', 'opt-in encrypted write succeeds');

  const rawDb = readFileSync(db);
  c.assert(!rawDb.includes(Buffer.from(marker, 'utf8')), 'synthetic marker absent from raw SQLite db file');
  const wal = `${db}-wal`;
  if (existsSync(wal)) {
    const rawWal = readFileSync(wal);
    c.assert(!rawWal.includes(Buffer.from(marker, 'utf8')), 'synthetic marker absent from SQLite WAL file');
  }

  // 4. Correct key decrypts
  const okRead = run([
    '--db', db,
    '--test-key', 'user-secret-key-A',
    'get',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'sec-1',
    '--include-payload',
  ]);
  c.assert(okRead.status === 0 && okRead.json?.payload?.includes(marker), 'correct key decrypts record');

  // 5. Wrong key fails closed
  const wrongRead = run([
    '--db', db,
    '--test-key', 'wrong-key-B',
    'get',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'sec-1',
    '--include-payload',
  ]);
  c.assert(wrongRead.status === 1 && wrongRead.json?.code === 'decryption_failed', 'wrong key fails closed with decryption_failed');

  // 6. Missing key fails closed
  const missingRead = run([
    '--db', db,
    'get',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'sec-1',
    '--include-payload',
  ]);
  c.assert(missingRead.status === 1 && missingRead.json?.code === 'encryption_required', 'missing key fails closed with encryption_required');
} finally {
  cleanupDir(tmp);
}

finish(c);
