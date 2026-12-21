import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { S3Store } from '../src/s3/client.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { scoped } from '../src/storage/scoped.ts';

suite('blobs and scoping', () => {
  test('blobs round-trip under blobs/<id>', async () => {
    const memory = new MemoryStore();
    const db = new Database(memory, { prefix: 'p/' });
    const { id } = await db.blobs.put('bin', { contentType: 'text/plain' });
    assert.equal((await memory.head(`p/blobs/${id}`))?.key, `p/blobs/${id}`);
    assert.equal((await db.store.head(`blobs/${id}`))?.key, `blobs/${id}`);
    assert.equal((await db.blobs.get(id))?.contentType, 'text/plain');
    await db.blobs.delete(id);
    assert.equal(await db.blobs.get(id), null);
    await assert.rejects(db.blobs.url(id), /cannot pre-sign/);
  });

  test('pre-signed blob URLs include the prefix', async () => {
    const s3 = new S3Store({ endpoint: 'http://s3.test', region: 'us-east-1', bucket: 'b', credentials: { accessKeyId: 'a', secretAccessKey: 's' } });
    const url = new URL(await new Database(s3, { prefix: 'env' }).blobs.url('f1', { method: 'PUT', expiresIn: 30 }));
    assert.equal(url.pathname, '/b/env/blobs/f1');
  });

  test('empty prefix returns the store itself', () => {
    const memory = new MemoryStore();
    assert.equal(scoped(memory, ''), memory);
  });
});

test('blobs stream without buffering', async () => {
  const db = new Database(new MemoryStore(), { prefix: 'p' });
  const { id } = await db.blobs.put('streamed body', { contentType: 'text/plain' });
  const blob = await db.blobs.stream(id);
  assert.equal(blob?.size, 13);
  assert.equal(await new Response(blob?.body).text(), 'streamed body');
  assert.equal(await db.blobs.stream('missing'), null);
});
