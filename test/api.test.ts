import assert from 'node:assert/strict';
import { test } from 'node:test';
import * as api from '../src/index.ts';

test('public API exports', () => {
  for (const name of [
    'App',
    'Database',
    'Collection',
    'S3Store',
    'MemoryStore',
    'Lock',
    'EventLog',
    'Blobs',
    'storeFromEnv',
    'ulid',
    'listAll',
    'scoped',
    'parseLimit',
  ]) {
    assert.ok(name in api, name);
  }
  assert.equal(api.parseLimit(null), 50);
  assert.equal(api.parseLimit('7'), 7);
});
