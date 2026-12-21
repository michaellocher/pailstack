import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { ValidationError } from '../src/errors.ts';
import * as api from '../src/index.ts';
import { MemoryStore } from '../src/storage/memory.ts';

suite('database and memory store edges', () => {
  test('defining a collection twice with options throws; lookup without options reuses it', () => {
    const db = new Database(new MemoryStore());
    const a = db.collection('things', {});
    assert.equal(db.collection('things'), a);
    assert.throws(() => db.collection('things', {}), /already defined/);
    assert.equal(db.log('x'), db.log('x'));
  });

  test('init refuses a bucket with another layout', async () => {
    const memory = new MemoryStore();
    await memory.put('_meta/manifest.json', JSON.stringify({ layout: 99, createdAt: 'x' }));
    await assert.rejects(new Database(memory).init(), /not supported/);
  });

  test('memory delete honours If-Match', async () => {
    const memory = new MemoryStore();
    await memory.put('k', 'v');
    await assert.rejects(memory.delete('k', { ifMatch: '"other"' }), api.PreconditionFailedError);
  });

  test('invalid names and ids are rejected', () => {
    const db = new Database(new MemoryStore());
    assert.throws(() => db.collection('Bad Name'), ValidationError);
    assert.throws(() => db.collection('ok', { indexes: { 'bad index': () => 1 } }), ValidationError);
    assert.throws(() => api.encodeValue(Number.NaN), ValidationError);
  });
});
