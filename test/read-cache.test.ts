import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { CHANGES_PREFIX, ChangeFeed, isChangeKey } from '../src/db/feed.ts';
import { ConflictError, ValidationError } from '../src/errors.ts';
import { ulidTime } from '../src/ids.ts';
import { createLogger, silentLogger } from '../src/logger.ts';
import { CachedStore } from '../src/storage/cache.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { Clock } from '../src/time.ts';
import { boom, intercept, lines, sleep, text } from './helpers.ts';

interface User {
  email: string;
  status: string;
}
const define = (db: Database) => db.collection<User>('users', { indexes: { status: (u) => u.status }, unique: { email: (u) => u.email } });

test('a TTL CachedStore under the data layer does not break uniqueness', async () => {
  const backend = new MemoryStore();
  const a = define(new Database(new CachedStore(backend, { ttlMs: 60_000 })));
  const b = define(new Database(backend));
  await b.create({ email: 'f@x.de', status: 'a' }, { id: 'x' });
  await a.get('x');
  await b.delete('x');
  await b.create({ email: 'e@x.de', status: 'a' }, { id: 'x' });
  await assert.rejects(a.create({ email: 'e@x.de', status: 'a' }, { id: 'y' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique');
});

test('a TTL CachedStore under the data layer does not drop live index entries', async () => {
  const backend = new MemoryStore();
  const a = define(new Database(new CachedStore(backend, { ttlMs: 60_000 })));
  const b = define(new Database(backend));
  await b.create({ email: 'f@x.de', status: 'a' }, { id: 'x' });
  await a.get('x');
  await b.delete('x');
  await b.create({ email: 'e@x.de', status: 'a' }, { id: 'x' });
  await Array.fromAsync(a.findBy('status', 'a'));
  assert.deepEqual(
    (await Array.fromAsync(b.findBy('status', 'a'))).map((d) => d.data.email),
    ['e@x.de'],
  );
});

/** Counts calls per method on the wrapped store. */
function counting(store: ObjectStore) {
  const calls: Record<string, number> = {};
  const proxy = new Proxy(store, {
    get(target, prop) {
      const value = Reflect.get(target, prop, target) as unknown;
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        // Document reads separately: other objects (e.g. the feed, pack manifests) are not cached.
        const name = prop === 'get' && typeof args[0] === 'string' && /\/d\//.test(args[0]) ? 'getDoc' : String(prop);
        calls[name] = (calls[name] ?? 0) + 1;
        return value.apply(target, args);
      };
    },
  });
  return {
    store: proxy as ObjectStore,
    calls,
    reset: () => {
      for (const k of Object.keys(calls)) delete calls[k];
    },
  };
}

const feedKeys = async (store: ObjectStore) => Array.fromAsync(listAll(store, { prefix: CHANGES_PREFIX }), (o) => o.key);

test('hot reads cost no requests; queries cost only their LIST', async () => {
  const { store, calls, reset } = counting(new MemoryStore());
  await using db = new Database(store, { readCache: { pollMs: 60_000 }, logger: silentLogger });
  const users = define(db);
  await users.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await users.get('x');
  await Array.fromAsync(users.findBy('status', 'a'));
  reset();
  for (let i = 0; i < 10; i++) assert.equal((await users.get('x'))?.data.email, 'a@x.de');
  assert.equal(calls.getDoc, undefined);
  assert.equal(calls.getIfNoneMatch, undefined);
  assert.equal((await Array.fromAsync(users.findBy('status', 'a'))).length, 1);
  assert.equal((await Array.fromAsync(users.scan())).length, 1);
  assert.equal(calls.getDoc, undefined);
  assert.ok((calls.list ?? 0) >= 2);
  assert.ok(db.cache!.stats.hits >= 12);
});

test('own writes are visible at once; other replicas see them after the next poll', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, { readCache: { pollMs: 60_000 }, logger: silentLogger });
  await using b = new Database(backend, { readCache: { pollMs: 60_000 }, logger: silentLogger });
  const ua = define(a);
  const ub = define(b);
  await ua.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  assert.equal((await ub.get('x'))?.data.status, 'a');
  await ua.update('x', (u) => ({ ...u, status: 'b' }));
  assert.equal((await ua.get('x'))?.data.status, 'b');
  assert.equal((await ub.get('x'))?.data.status, 'a');
  await a.syncChanges();
  assert.ok((await b.syncChanges()) >= 1);
  assert.equal((await ub.get('x'))?.data.status, 'b');
  await ub.get('x');
  await a.transaction(async (tx) => {
    await tx.update(ua, 'x', (u) => ({ ...u, status: 'c' }));
  });
  await a.syncChanges();
  await b.syncChanges();
  assert.equal((await ub.get('x'))?.data.status, 'c');
  await ua.delete('x');
  await a.syncChanges();
  await b.syncChanges();
  assert.equal(await ub.get('x'), null);
});

test('the background feed invalidates other replicas within about one poll', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, { readCache: { pollMs: 10, flushMs: 5 }, logger: silentLogger });
  await using b = new Database(backend, { readCache: { pollMs: 10, flushMs: 5 }, logger: silentLogger });
  const ua = define(a);
  const ub = define(b);
  await ua.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await ub.get('x');
  await ua.update('x', (u) => ({ ...u, status: 'b' }));
  const started = performance.now();
  while ((await ub.get('x'))?.data.status !== 'b') {
    assert.ok(performance.now() - started < 2000, 'replica b never saw the change');
    await sleep(5);
  }
});

test('writes are batched into one feed object per flush; large batches go into the body', async () => {
  const backend = new MemoryStore();
  await using db = new Database(backend, { readCache: { pollMs: 60_000, flushMs: 60_000 }, logger: silentLogger });
  const users = define(db);
  await Promise.all(Array.from({ length: 10 }, (_, i) => users.create({ email: `${i}@x.de`, status: 'a' })));
  await db.syncChanges();
  const small = await feedKeys(backend);
  assert.equal(small.length, 1);
  assert.ok(!small[0]!.endsWith('.json'), 'small batches are named, not stored');
  const ids = Array.from({ length: 40 }, (_, i) => `doc-${i}-${'x'.repeat(40)}`);
  await Promise.all(ids.map((id) => users.create({ email: `${id}@x.de`, status: 'a' }, { id })));
  await db.syncChanges();
  const all = await feedKeys(backend);
  assert.equal(all.length, 2);
  assert.ok(all[1]!.endsWith('.json'));
  const applied: string[] = [];
  const follower = new ChangeFeed(backend, (key) => applied.push(key), {}, silentLogger);
  assert.equal(await follower.poll(), 50);
  assert.equal(new Set(applied).size, 50);
  await follower.close();
});

test('missed announcements: staleness is bounded by maxStaleMs', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, { readCache: { feed: false, maxStaleMs: 40 }, logger: silentLogger });
  const ua = define(a);
  const ub = define(new Database(backend));
  await ub.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await ua.get('x');
  await ub.update('x', (u) => ({ ...u, status: 'b' })); // nothing announced
  assert.equal((await ua.get('x'))?.data.status, 'a');
  await sleep(50);
  assert.equal((await ua.get('x'))?.data.status, 'b');
  assert.equal((await feedKeys(backend)).length, 0);
  assert.equal(await a.syncChanges(), 0);
});

test('protocol reads ignore the cache: uniqueness and index entries hold without any feed', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, { readCache: { feed: false, maxStaleMs: 60_000 }, logger: silentLogger });
  const ua = define(a);
  const ub = define(new Database(backend));
  await ub.create({ email: 'f@x.de', status: 'a' }, { id: 'x' });
  await ua.get('x');
  await ub.delete('x');
  await ub.create({ email: 'e@x.de', status: 'a' }, { id: 'x' });
  await assert.rejects(ua.create({ email: 'e@x.de', status: 'a' }, { id: 'y' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique');
  // The index disagrees with the cached copy, so the query answers from the current document.
  assert.deepEqual(
    (await Array.fromAsync(ua.findBy('status', 'a'))).map((d) => d.data.email),
    ['e@x.de'],
  );
  assert.deepEqual(
    (await Array.fromAsync(ub.findBy('status', 'a'))).map((d) => d.data.email),
    ['e@x.de'],
  );
  // Writes are based on the current version, never on the cached one.
  await ub.update('x', (u) => ({ ...u, status: 'b' }));
  const updated = await ua.update('x', (u) => ({ ...u, email: 'g@x.de' }));
  assert.deepEqual(updated.data, { email: 'g@x.de', status: 'b' });
  assert.equal(updated.version, 3);
});

test('a moved index value is found right away, even with a stale cached copy', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, { readCache: { feed: false, maxStaleMs: 60_000 }, logger: silentLogger });
  const ua = define(a);
  const ub = define(new Database(backend));
  await ub.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await ua.get('x');
  await ub.update('x', (u) => ({ ...u, status: 'b' }));
  assert.deepEqual(
    (await Array.fromAsync(ua.findBy('status', 'b'))).map((d) => d.data.status),
    ['b'],
  );
  assert.equal((await ua.get('x'))?.data.status, 'b');
});

test('feed retention deletes old batches only', async () => {
  const backend = new MemoryStore();
  const feed = new ChangeFeed(backend, () => {}, { retentionMs: 100_000, lookbackMs: 1000, maxStaleMs: 1000 }, silentLogger);
  const now = Date.now();
  await backend.put(`${CHANGES_PREFIX}${ulidTime(now - 200_000)}AAAAAAAAAAAAAAAA.json`, '[]');
  await backend.put(`${CHANGES_PREFIX}${ulidTime(now - 150_000)}AAAAAAAAAAAAAAAA.json`, '[]');
  await backend.put(`${CHANGES_PREFIX}${ulidTime(now - 1000)}AAAAAAAAAAAAAAAA.json`, '[]');
  assert.equal(await feed.prune(now), 2);
  assert.equal((await feedKeys(backend)).length, 1);
  await backend.put(`${CHANGES_PREFIX}${ulidTime(now - 200_000)}BBBBBBBBBBBBBBBB.json`, '[]');
  await feed.poll();
  assert.equal((await feedKeys(backend)).length, 1);
  await feed.close();
});

test('poll applies each batch once, skips unreadable ones, and survives pruned bodies', async () => {
  const backend = new MemoryStore();
  const seen: string[] = [];
  const feed = new ChangeFeed(backend, (key) => seen.push(key), {}, silentLogger);
  const t = ulidTime(Date.now());
  await backend.put(`${CHANGES_PREFIX}${t}AAAAAAAAAAAAAAAA.${Buffer.from(JSON.stringify(['c/u/d/1.json'])).toString('base64url')}`, '');
  await backend.put(`${CHANGES_PREFIX}${t}AAAAAAAAAAAAAAAB.json`, JSON.stringify(['c/u/d/2.json', 7]));
  await backend.put(`${CHANGES_PREFIX}${t}AAAAAAAAAAAAAAAC.json`, 'not json');
  assert.equal(await feed.poll(), 2);
  assert.equal(await feed.poll(), 0);
  assert.deepEqual(seen, ['c/u/d/1.json', 'c/u/d/2.json']);
  feed.record('c/u/i/status/x');
  await feed.flush();
  assert.equal((await feedKeys(backend)).length, 3);
  await feed.close();
  feed.record('c/u/d/3.json');
  await feed.flush();
  assert.equal((await feedKeys(backend)).length, 3);
});

test('a failed append is logged, never thrown', async () => {
  const backend = new MemoryStore();
  const failing: ObjectStore = new Proxy(backend, {
    get(target, prop) {
      if (prop === 'put') return () => Promise.reject(new Error('down'));
      const value = Reflect.get(target, prop, target) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const warnings: string[] = [];
  const logger = { ...silentLogger, warn: (msg: string) => void warnings.push(msg), child: () => logger };
  const feed = new ChangeFeed(failing, () => {}, {}, logger);
  feed.record('c/u/d/1.json');
  await feed.flush();
  assert.deepEqual(warnings, ['change feed append failed']);
  await feed.close();
});

test('readCache options are validated and cannot be combined with a CachedStore', () => {
  const backend = new MemoryStore();
  assert.throws(() => new Database(new CachedStore(backend), { readCache: true }), ValidationError);
  assert.throws(() => new Database(backend, { readCache: { pollMs: 0 } }), ValidationError);
  assert.throws(() => new Database(backend, { readCache: { retentionMs: 1000 } }), ValidationError);
});

test('a CachedStore passed in keeps its TTL for public reads only, with a prefix', async () => {
  const backend = new MemoryStore();
  const cache = new CachedStore(backend, { ttlMs: 60_000 });
  const a = new Database(cache, { prefix: 'app' });
  assert.equal(a.cache, cache);
  const ua = define(a);
  const ub = define(new Database(backend, { prefix: 'app' }));
  await ub.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await ua.get('x');
  await ub.update('x', (u) => ({ ...u, status: 'b' }));
  assert.equal((await ua.get('x'))?.data.status, 'a');
  assert.equal((await ua.update('x', (u) => u)).version, 3);
  assert.equal((await ua.get('x'))?.data.status, 'b');
  await a.close();
  assert.equal(await a.syncChanges(), 0);
});

test('announceChanges: an instance without a cache still publishes its writes', async () => {
  const backend = new MemoryStore();
  await using writer = new Database(backend, { announceChanges: true, logger: silentLogger });
  await using reader = new Database(backend, { readCache: { pollMs: 60_000 }, logger: silentLogger });
  const uw = define(writer);
  const ur = define(reader);
  await uw.create({ email: 'a@x.de', status: 'a' }, { id: 'x' });
  await ur.get('x');
  await uw.update('x', (u) => ({ ...u, status: 'b' }));
  assert.equal(await writer.syncChanges(), 0);
  assert.ok((await reader.syncChanges()) >= 1);
  assert.equal((await ur.get('x'))?.data.status, 'b');
  assert.equal(writer.cache, undefined);
});

type Item = { tags: string[]; n: number; c?: string };

test('count() is exact although the read cache holds an older copy', async () => {
  const backend = new MemoryStore();
  await using a = new Database(backend, {
    readCache: { pollMs: 60_000 },
    logger: silentLogger,
  });
  await using b = new Database(backend, { logger: silentLogger });
  const define = (db: Database) => db.collection<Item>('items', { indexes: { n: (i) => i.n } });
  const ca = define(a);
  const cb = define(b);
  await cb.create({ tags: [], n: 1 }, { id: 'x' });
  assert.equal((await ca.get('x'))?.data.n, 1);
  await cb.update('x', (d) => ({ ...d, n: 2 }));
  assert.equal((await ca.get('x'))?.data.n, 1, 'get() may serve the cached copy until the feed arrives');
  assert.equal(await ca.count('n', 1), 0);
  assert.equal(await ca.count('n', 2), 1);
  assert.equal(await ca.count({ where: (d) => d.n === 2 }), 1);
});

test('isChangeKey matches /^c/[^/]+/d// at any offset', async () => {
  const keys = ['c/a/d/x.json', 'c/a/d/', 'c//d/x', 'c/a/b/d/x', 'c/a/i/x', 'x/c/a/d/x', 'c/a', 'c/a/', 'c/a/d', 'c/abc/d/1', 'p/c/a/d/x'];
  for (const key of keys) {
    assert.equal(isChangeKey(key), /^c\/[^/]+\/d\//.test(key), key);
    assert.equal(isChangeKey(`pre/${key}`, 4), /^c\/[^/]+\/d\//.test(key), `pre/${key}`);
  }
});

suite('reports read fresh data', () => {
  test('export(), exportTo() and aggregate() bypass the read cache; get() may lag', async () => {
    const store = new MemoryStore();
    const writer = new Database(store, { logger: silentLogger }).collection<{ n: number }>('c');
    const cachedDb = new Database(store, { logger: silentLogger, readCache: { feed: false, maxStaleMs: 60_000 } });
    const cached = cachedDb.collection<{ n: number }>('c');
    const doc = await writer.create({ n: 1 });
    assert.equal((await cached.get(doc.id))?.data.n, 1);
    await writer.replace(doc.id, { n: 2 });
    assert.equal((await cached.get(doc.id))?.data.n, 1, 'public reads may be stale up to maxStaleMs');
    const result = await cached.exportTo();
    assert.deepEqual(
      lines(text((await store.get(result.key))?.body)).map((d) => d.data),
      [{ n: 2 }],
    );
    assert.deepEqual(
      lines(await new Response(cached.export()).text()).map((d) => d.data),
      [{ n: 2 }],
    );
    const [group] = await cached.aggregate({ values: { n: (d) => d.n } });
    assert.equal(group?.values.n?.sum, 2);
    await cachedDb.close();
  });
});

suite('read cache', () => {
  test('a suspension (wall clock jumps, performance.now() does not) clears the cache', async () => {
    const memory = new MemoryStore();
    let wall = 1_000_000;
    const cache = new CachedStore(memory, { ttlMs: 60_000, clock: new Clock(() => wall) });
    await memory.put('k', 'v1');
    assert.equal(text((await cache.get('k'))?.body), 'v1');
    await memory.put('k', 'v2');
    wall += 500;
    assert.equal(text((await cache.get('k'))?.body), 'v1', 'within ttl and no jump: cached');
    wall += 10 * 60_000;
    assert.equal(text((await cache.get('k'))?.body), 'v2');
  });

  test('only cacheable keys are cached; conditional GETs are reads; other writes invalidate every key argument', async () => {
    const memory = new MemoryStore();
    const extra = Object.assign(memory, {
      async copy(from: string, to: string) {
        const obj = await memory.get(from);
        await memory.put(to, obj!.body);
      },
    });
    const cache = new CachedStore(extra, { ttlMs: 60_000, cacheable: (key) => key.startsWith('doc/') }) as CachedStore & {
      copy(a: string, b: string): Promise<void>;
    };
    await memory.put('doc/a', 'a1');
    await memory.put('doc/b', 'b1');
    await memory.put('seg/s', 'big');
    await cache.get('seg/s');
    await cache.get('doc/a');
    await cache.get('doc/b');
    assert.equal(cache.stats.entries, 2);
    const { etag } = (await memory.head('doc/a'))!;
    assert.equal(await (cache as unknown as ObjectStore).getIfNoneMatch!('doc/a', etag), 'not-modified');
    assert.equal(cache.stats.entries, 2, 'a conditional GET does not invalidate');
    await memory.put('doc/a', 'a2');
    await cache.copy('doc/a', 'doc/b');
    assert.equal(text((await cache.get('doc/b'))?.body), 'a2', 'the second key argument was invalidated too');
  });

  test('Database caches documents only', async () => {
    const db = new Database(new MemoryStore(), { prefix: 'app', logger: silentLogger, readCache: { feed: false } });
    const c = db.collection<{ n: number }>('c', { unique: { n: (d) => String(d.n) } });
    for (let i = 0; i < 3; i++) await c.create({ n: i });
    await c.pack();
    for (const doc of await Array.fromAsync(c.scan())) await c.get(doc.id);
    assert.equal(db.cache?.stats.entries, 3);
    await db.close();
  });
});

test('a failing change-feed poll is logged and the loop keeps polling', async () => {
  const backend = new MemoryStore();
  let lists = 0;
  const store = intercept(backend, {
    list: (options) => {
      if (options?.prefix?.startsWith(CHANGES_PREFIX)) {
        lists++;
        throw boom();
      }
    },
  });
  const warnings: string[] = [];
  const logger = createLogger({ level: 'debug', write: (_level, line) => void warnings.push(line) });
  await using db = new Database(store, { readCache: { pollMs: 5 }, logger });
  const deadline = Date.now() + 2000;
  while (lists < 3 && Date.now() < deadline) await sleep(5);
  assert.ok(lists >= 3, 'the loop survived failed polls');
  assert.ok(warnings.some((line) => line.includes('change feed poll failed')));
  await db.close();
});

test('a failing cleanup does not fail the poll', async () => {
  const backend = new MemoryStore();
  const store = intercept(backend, {
    delete: () => {
      throw boom();
    },
  });
  const feed = new ChangeFeed(store, () => {}, { retentionMs: 100_000, lookbackMs: 1000, maxStaleMs: 1000 }, silentLogger);
  await backend.put(`${CHANGES_PREFIX}${ulidTime(Date.now() - 200_000)}AAAAAAAAAAAAAAAA.json`, '[]');
  await feed.poll();
  const left = await backend.list({ prefix: CHANGES_PREFIX });
  assert.equal(left.objects.length, 1);
  await feed.close();
});
