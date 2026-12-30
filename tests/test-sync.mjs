#!/usr/bin/env node
import { join } from 'node:path';
import { cleanupDir, createAssert, finish, makeTempDir, requireExe, run } from './commons.mjs';

const c = requireExe(createAssert());
const tmp = makeTempDir('pm-db-sync-');

try {
  // Full differential selftest across memory, sqlite-text, and sqlite-jsonb
  const st = run(['selftest', '--dir', join(tmp, 'selftest')]);
  c.assert(st.status === 0 && st.json?.ok === true, 'selftest passes across memory, sqlite-text, and sqlite-jsonb');
  c.assert((st.json?.failed ?? 1) === 0, `selftest zero failures (${st.json?.passed ?? 0} checks)`);

  // CLI outbox -> ack -> revision conflict -> tombstone workflow
  const db = join(tmp, 'sync.db');
  const p1 = run([
    '--db', db,
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'rec-1',
    '--op-id', 'op-1',
    '--data', '{"v":1}',
  ]);
  c.assert(p1.status === 0, 'put queues op-1');

  const ob1 = run(['--db', db, 'outbox', '--account', 'acct-a', '--vault', 'v1']);
  c.assert(ob1.status === 0 && ob1.json?.count === 1 && ob1.json?.outbox?.[0]?.operation_id === 'op-1', 'outbox lists op-1');

  const ack = run(['--db', db, 'ack', '--account', 'acct-a', '--vault', 'v1', '--op-id', 'op-1', '--server-rev', '3']);
  c.assert(ack.status === 0 && ack.json?.ok === true, 'ack clears op-1 and sets server_revision=3');

  const ob2 = run(['--db', db, 'outbox', '--account', 'acct-a', '--vault', 'v1']);
  c.assert(ob2.status === 0 && ob2.json?.count === 0, 'outbox empty after ack');

  const stale = run([
    '--db', db,
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'rec-1',
    '--op-id', 'op-stale',
    '--base-rev', '2',
    '--data', '{"v":2}',
  ]);
  c.assert(stale.status === 1 && stale.json?.code === 'conflict', 'stale base_revision rejected with conflict');

  const del = run([
    '--db', db,
    'delete',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'rec-1',
    '--op-id', 'op-del',
    '--base-rev', '3',
  ]);
  c.assert(del.status === 0 && del.json?.record?.action === 'tombstone', 'delete writes tombstone');

  const revive = run([
    '--db', db,
    'put',
    '--account', 'acct-a',
    '--vault', 'v1',
    '--id', 'rec-1',
    '--op-id', 'op-revive',
    '--data', '{"v":3}',
  ]);
  c.assert(revive.status === 1 && revive.json?.code === 'tombstoned', 'tombstoned record cannot be resurrected');
} finally {
  cleanupDir(tmp);
}

finish(c);
