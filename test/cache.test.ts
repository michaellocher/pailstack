import assert from 'node:assert/strict';
import { test } from 'node:test';
import { CachedStore, type ConditionalGet } from '../src/storage/cache.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import type { ObjectStore, StoredObject } from '../src/storage/types.ts';

const text = (obj: StoredObject | null) => (obj ? new TextDecoder().decode(obj.body) : null);

/** Counts calls per method on the wrapped store. */
function counting(store: ObjectStore) {
  const calls: Record<string, number> = {};
  const proxy = new Proxy(store, {
    get(target, prop) {
      const value = Reflect.get(target, prop, target) as unknown;
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        calls[String(prop)] = (calls[String(prop)] ?? 0) + 1;
        return value.apply(target, args);
      };
    },
  });
  return { store: proxy as ObjectStore, calls };
}

test('unchanged objects are revalidated with HEAD and served from memory', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  // Hide the conditional GET so the HEAD fallback is exercised.
  const plain = new Proxy(backend, {
    get(target, prop) {
      if (prop === 'getIfNoneMatch') return undefined;
      const value = Reflect.get(target, prop, target) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
  }) as ObjectStore;
  const { store, calls } = counting(plain);
  const cache = new CachedStore(store);
  assert.equal(text(await cache.get('k')), 'v1');
  assert.equal(text(await cache.get('k')), 'v1');
  assert.equal(calls.get, 1);
  assert.equal(calls.head, 1);
  assert.equal(cache.stats.hits, 1);
});

test('stores with a conditional GET revalidate with one request and no HEAD', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  const { store, calls } = counting(backend);
  const cache = new CachedStore(store);
  assert.equal(text(await cache.get('k')), 'v1');
  assert.equal(text(await cache.get('k')), 'v1');
  assert.equal(calls.getIfNoneMatch, 1);
  assert.equal(calls.head, undefined);
  await backend.put('k', 'v2');
  assert.equal(text(await cache.get('k')), 'v2');
});

test('changes by other writers are seen on the next read (ttl 0)', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  const cache = new CachedStore(backend);
  assert.equal(text(await cache.get('k')), 'v1');
  await backend.put('k', 'v2');
  assert.equal(text(await cache.get('k')), 'v2');
  await backend.delete('k');
  assert.equal(await cache.get('k'), null);
  assert.equal(cache.stats.entries, 0);
});

test('ttl serves without requests, but own writes and deletes invalidate immediately', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  const { store, calls } = counting(backend);
  const cache = new CachedStore(store, { ttlMs: 60_000 });
  await cache.get('k');
  await cache.get('k');
  assert.equal(calls.get, 1);
  assert.equal(calls.head, undefined);
  await cache.put('k', 'v2');
  assert.equal(text(await cache.get('k')), 'v2');
  await cache.delete('k');
  assert.equal(await cache.get('k'), null);
  await cache.put('k', 'v3');
  await cache.get('k');
  await backend.put('k', 'v4');
  assert.equal(text(await cache.get('k')), 'v3');
});

test('a read overlapping an own write never caches the old version', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'old');
  const { promise: release, resolve } = Promise.withResolvers<void>();
  let first = true;
  const slow = {
    get: async (key) => {
      const obj = await backend.get(key); // reads the old version ...
      if (first) {
        first = false;
        await release; // ... and returns only after the write below completed
      }
      return obj;
    },
    head: (key) => backend.head(key),
    put: (...a) => backend.put(...a),
    delete: (...a) => backend.delete(...a),
    list: (...a) => backend.list(...a),
    getStream: (...a) => backend.getStream(...a),
  } as ObjectStore;
  const cache = new CachedStore(slow, { ttlMs: 60_000 });
  const read = cache.get('k');
  await cache.put('k', 'new');
  resolve();
  assert.equal(text(await read), 'old'); // fine: the read started before the write finished
  assert.equal(text(await cache.get('k')), 'new'); // but it must not have been cached
});

test('LRU eviction by bytes and entries; oversized objects are not cached', async () => {
  const backend = new MemoryStore();
  for (const k of ['a', 'b', 'c']) await backend.put(k, k.repeat(10));
  await backend.put('big', 'x'.repeat(100));
  const cache = new CachedStore(backend, { maxBytes: 25, ttlMs: 60_000 });
  await cache.get('a');
  await cache.get('b');
  await cache.get('a');
  await cache.get('c');
  assert.deepEqual([cache.stats.entries, cache.stats.bytes, cache.stats.evictions], [2, 20, 1]);
  const hits = cache.stats.hits;
  await cache.get('a');
  assert.equal(cache.stats.hits, hits + 1);
  await cache.get('big');
  assert.equal(cache.stats.entries, 2);
  const byCount = new CachedStore(backend, { maxEntries: 1 });
  await byCount.get('a');
  await byCount.get('b');
  assert.equal(byCount.stats.entries, 1);
});

test('returned buffers are copies', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'abc');
  const cache = new CachedStore(backend, { ttlMs: 60_000 });
  (await cache.get('k'))!.body.fill(0);
  (await cache.get('k'))!.body.fill(0);
  assert.equal(text(await cache.get('k')), 'abc');
  const revalidating = new CachedStore(backend);
  await revalidating.get('k');
  (await revalidating.get('k'))!.body.fill(0);
  assert.equal(text(await revalidating.get('k')), 'abc');
});

test('uses a conditional GET (304) when the backend offers one', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  let notModified = 0;
  let heads = 0;
  const conditional = {
    get: (k: string) => backend.get(k),
    getStream: (k: string) => backend.getStream(k),
    head: (k: string) => {
      heads++;
      return backend.head(k);
    },
    put: (...a: Parameters<ObjectStore['put']>) => backend.put(...a),
    delete: (...a: Parameters<ObjectStore['delete']>) => backend.delete(...a),
    list: (...a: Parameters<ObjectStore['list']>) => backend.list(...a),
    async getIfNoneMatch(key: string, etag: string): Promise<StoredObject | 'not-modified' | null> {
      const obj = await backend.get(key);
      if (obj?.etag === etag) {
        notModified++;
        return 'not-modified';
      }
      return obj;
    },
  } as ObjectStore & ConditionalGet;
  const cache = new CachedStore(conditional);
  await cache.get('k');
  assert.equal(text(await cache.get('k')), 'v1');
  await backend.put('k', 'v2');
  assert.equal(text(await cache.get('k')), 'v2');
  await backend.delete('k');
  assert.equal(await cache.get('k'), null);
  assert.deepEqual([notModified, heads], [1, 0]);
});

test('unknown methods are delegated; non-read-only ones invalidate', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'v1');
  const extended = {
    get: (k: string) => backend.get(k),
    getStream: (k: string) => backend.getStream(k),
    head: (k: string) => backend.head(k),
    put: (...a: Parameters<ObjectStore['put']>) => backend.put(...a),
    delete: (...a: Parameters<ObjectStore['delete']>) => backend.delete(...a),
    list: (...a: Parameters<ObjectStore['list']>) => backend.list(...a),
    async putStream(key: string, body: string) {
      return backend.put(key, body);
    },
    async compact() {
      await backend.put('k', 'compacted');
    },
    presign: async (_m: string, key: string) => `https://example.test/${key}`,
  };
  const cache = new CachedStore(extended as unknown as ObjectStore, { ttlMs: 60_000 }) as CachedStore & typeof extended;
  await cache.get('k');
  await cache.putStream('k', 'v2');
  assert.equal(text(await cache.get('k')), 'v2');
  await cache.compact();
  assert.equal(text(await cache.get('k')), 'compacted');
  assert.equal(await cache.presign('GET', 'k'), 'https://example.test/k');
  assert.ok('presign' in cache);
  assert.equal((await cache.head('k'))?.size, 9);
  assert.equal((await cache.list()).objects.length, 1);
  assert.ok(await cache.getStream('k'));
  cache.clear();
  assert.equal(cache.stats.entries, 0);
});

test('a read that completes while an own write is in flight is dropped after the write', async () => {
  const backend = new MemoryStore();
  await backend.put('k', 'old');
  const { promise: gate, resolve } = Promise.withResolvers<void>();
  const slowPut = {
    get: (k: string) => backend.get(k),
    getStream: (k: string) => backend.getStream(k),
    head: (k: string) => backend.head(k),
    put: async (...a: Parameters<ObjectStore['put']>) => {
      await gate;
      return backend.put(...a);
    },
    delete: (...a: Parameters<ObjectStore['delete']>) => backend.delete(...a),
    list: (...a: Parameters<ObjectStore['list']>) => backend.list(...a),
  } as ObjectStore;
  const cache = new CachedStore(slowPut, { ttlMs: 60_000 });
  const write = cache.put('k', 'new');
  assert.equal(text(await cache.get('k')), 'old'); // read started and finished during the write
  resolve();
  await write;
  assert.equal(text(await cache.get('k')), 'new');
});
