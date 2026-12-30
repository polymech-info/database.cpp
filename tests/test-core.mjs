#!/usr/bin/env node
import { join } from 'node:path';
import { cleanupDir, createAssert, finish, makeTempDir, requireExe, run } from './commons.mjs';

const c = requireExe(createAssert());
const tmp = makeTempDir('pm-db-core-');

try {
  const caps = run(['capabilities']);
  c.assert(caps.status === 0 && caps.json?.ok === true, 'capabilities exits 0');
  c.assert(caps.json?.default_backend === 'sqlite', 'default backend is sqlite');
  c.assert(caps.json?.backends?.includes('sqlite') && caps.json?.backends?.includes('memory'), 'both sqlite and memory backends compiled');
  c.assert(caps.json?.jsonb_supported === true, 'sqlite >= 3.45 JSONB supported');
  c.assert(caps.json?.encryption_optional === true, 'encryption reported optional');

  const db = join(tmp, 'core.db');
  const init = run(['--db', db, 'init']);
  c.assert(init.status === 0 && init.json?.ok === true, 'init creates sqlite db');
  c.assert(init.json?.health?.wal_enabled === true, 'WAL enabled');
  c.assert(init.json?.health?.integrity_ok === true, 'integrity check ok');
  c.assert(init.json?.health?.schema_version === 3, 'schema migrated to v3');

  // Put plaintext JSON record
  const put = run([
    '--db', db,
    'put',
    '--account', 'acct-1',
    '--vault', 'v1',
    '--collection', 'turn',
    '--id', 't1',
    '--parent', 'sess-1',
    '--sort-key', '10',
    '--op-id', 'op-1',
    '--summary', '{"kind":"prompt","tokens":12}',
    '--data', '{"role":"user","kind":"prompt","text":"hello sqlite"}',
  ]);
  c.assert(put.status === 0 && put.json?.ok === true, 'put plaintext JSON succeeds');
  c.assert(put.json?.record?.encoding === 'plaintext', 'encoding is plaintext');

  // Fail-fast on malformed JSON
  const badJson = run([
    '--db', db,
    'put',
    '--account', 'acct-1',
    '--vault', 'v1',
    '--id', 'bad-1',
    '--op-id', 'op-bad',
    '--data', '{broken json',
  ]);
  c.assert(badJson.status === 1 && badJson.json?.code === 'malformed_json', 'malformed JSON fails fast');

  // Fail-fast on payload size limit
  const big = run([
    '--db', db,
    '--max-payload-bytes', '16',
    'put',
    '--account', 'acct-1',
    '--vault', 'v1',
    '--id', 'big-1',
    '--op-id', 'op-big',
    '--data', '{"text":"this exceeds sixteen bytes"}',
  ]);
  c.assert(big.status === 1 && big.json?.code === 'payload_too_large', 'oversized payload fails fast');

  // Metadata-only vs payload-included get
  const getMeta = run(['--db', db, 'get', '--account', 'acct-1', '--vault', 'v1', '--id', 't1']);
  c.assert(getMeta.status === 0 && getMeta.json?.payload === undefined, 'get without --include-payload omits payload');

  const getFull = run(['--db', db, 'get', '--account', 'acct-1', '--vault', 'v1', '--id', 't1', '--include-payload']);
  c.assert(getFull.status === 0 && getFull.json?.payload?.includes('hello sqlite'), 'get with --include-payload returns payload');

  // EXPLAIN QUERY PLAN verifies index usage
  const plan = run([
    '--db', db,
    'query',
    '--account', 'acct-1',
    '--vault', 'v1',
    '--collection', 'turn',
    '--limit', '20',
    '--newest-first',
    '--explain',
  ]);
  c.assert(
    plan.status === 0 &&
      plan.json?.plan?.some((row) => String(row.detail || '').includes('idx_records_scope_collection_sort')),
    'EXPLAIN QUERY PLAN uses collection/sort index'
  );
  c.assert(
    plan.status === 0 &&
      !plan.json?.plan?.some((row) => String(row.detail || '').includes('TEMP B-TREE')),
    'EXPLAIN QUERY PLAN avoids TEMP B-TREE on newest-first tail query'
  );

  // Usage error returns exit code 2
  const usage = run(['get']);
  c.assert(usage.status === 2, 'missing required args exits 2');
} finally {
  cleanupDir(tmp);
}

finish(c);
