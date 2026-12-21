import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { App, clientAddress, normalizeIp } from '../src/http/app.ts';
import { addressKey, BucketLimiter, MemoryLimiter, rateLimit, SharedLimiter, type SharedLimiterOptions } from '../src/http/ratelimit.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { intercept, sleep } from './helpers.ts';

test('memory limiter: burst up to capacity, denied requests take nothing, refill over the window', async () => {
  const limiter = new MemoryLimiter({ capacity: 3, windowSeconds: 0.3 });
  const results = [];
  for (let i = 0; i < 4; i++) results.push(await limiter.consume('k'));
  assert.deepEqual(
    results.map((r) => r.allowed),
    [true, true, true, false],
  );
  assert.deepEqual(
    results.map((r) => r.remaining),
    [2, 1, 0, 0],
  );
  assert.ok(results[3]!.retryAfterSeconds >= 1);
  assert.equal((await limiter.consume('other')).allowed, true, 'keys are independent');
  await sleep(120);
  assert.equal((await limiter.consume('k')).allowed, true);
  assert.equal((await limiter.consume('k')).allowed, false);
  await limiter.reset('k');
  assert.equal((await limiter.consume('k')).remaining, 2);

  // A denied request must not drain the partial refill: 1 of 2 tokens back, cost 2 denied, cost 1 still fits.
  const partial = new MemoryLimiter({ capacity: 2, windowSeconds: 0.4 });
  await partial.consume('k', 2);
  await sleep(250);
  assert.equal((await partial.consume('k', 2)).allowed, false);
  assert.equal((await partial.consume('k', 1)).allowed, true);
});

test('memory limiter: cost, validation and bounded memory (LRU eviction)', async () => {
  assert.throws(() => new MemoryLimiter({ capacity: 0, windowSeconds: 1 }), RangeError);
  assert.throws(() => new MemoryLimiter({ capacity: 1, windowSeconds: 0 }), RangeError);
  assert.throws(() => new MemoryLimiter({ capacity: 1, windowSeconds: 1, name: 'Bad Name' }), RangeError);
  assert.throws(() => new MemoryLimiter({ capacity: 1, windowSeconds: 1, maxKeys: 0 }), RangeError);
  const limiter = new MemoryLimiter({ capacity: 5, windowSeconds: 60, maxKeys: 2 });
  await assert.rejects(limiter.consume('a', 6), RangeError);
  assert.equal((await limiter.consume('a', 5)).remaining, 0);
  await limiter.consume('b');
  await limiter.consume('a', 0.5);
  await limiter.consume('c');
  assert.equal(limiter.size, 2);
  assert.equal((await limiter.consume('a')).allowed, false, 'a was kept (recently used)');
  assert.equal((await limiter.consume('b')).remaining, 4, 'b was evicted and starts full');
});

test('rateLimit middleware: IETF headers, 429 problem with Retry-After, keyed by client address', async () => {
  const db = new Database(new MemoryStore());
  const app = new App(db, { logger: silentLogger })
    .use(rateLimit({ limiter: new MemoryLimiter({ capacity: 2, windowSeconds: 60, name: 'api' }) }))
    .get('/x', () => 'ok');
  const call = (ip: string) => app.fetch(new Request('http://test/x'), { remoteAddress: ip });

  const first = await call('192.0.2.1');
  assert.equal(first.status, 200);
  assert.equal(first.headers.get('ratelimit-policy'), '"api";q=2;w=60');
  assert.equal(first.headers.get('ratelimit'), '"api";r=1;t=30');
  await call('192.0.2.1');
  const denied = await call('192.0.2.1');
  assert.equal(denied.status, 429);
  assert.equal(denied.headers.get('content-type'), 'application/problem+json');
  assert.ok(Number(denied.headers.get('retry-after')) >= 1);
  assert.equal(denied.headers.get('ratelimit'), '"api";r=0;t=60');
  assert.equal((await call('192.0.2.2')).status, 200, 'other client unaffected');
  // One IPv6 host owns a /64: rotating the interface id must not get a fresh budget.
  await call('2001:db8:1:2::1');
  await call('2001:db8:1:2::2');
  assert.equal((await call('2001:db8:1:2:aaaa::3')).status, 429);
  assert.equal((await call('2001:db8:1:3::1')).status, 200);
});

test('rateLimit middleware: custom key, skip, and outer middleware still sees 429', async () => {
  const db = new Database(new MemoryStore());
  const seen: number[] = [];
  const app = new App(db, { logger: silentLogger })
    .use(async (_ctx, next) => {
      const response = await next();
      seen.push(response.status);
      return response;
    })
    .use(
      rateLimit({
        limiter: new MemoryLimiter({ capacity: 1, windowSeconds: 60 }),
        key: (ctx) => ctx.request.headers.get('x-user') ?? undefined,
      }),
    )
    .get('/x', () => 'ok');
  const call = (user?: string) => app.fetch(new Request('http://test/x', { headers: user ? { 'x-user': user } : {} }));
  assert.equal((await call('u1')).status, 200);
  assert.equal((await call('u1')).status, 429);
  assert.equal((await call()).status, 200);
  assert.equal((await call()).status, 200, 'no key: not limited');
  assert.deepEqual(seen, [200, 429, 200, 200]);
});

test('bucket limiter: one budget across instances, atomic under concurrency, hashed keys', async () => {
  const store = new MemoryStore();
  const a = new BucketLimiter(store, 'login', { capacity: 5, windowSeconds: 3600, attempts: 50 });
  const b = new BucketLimiter(store, 'login', { capacity: 5, windowSeconds: 3600, attempts: 50 });
  const results = await Promise.all(Array.from({ length: 12 }, (_, i) => (i % 2 ? a : b).consume('alice@example.eu')));
  assert.equal(results.filter((r) => r.allowed).length, 5);
  const keys = (await Array.fromAsync(listAll(store, {}))).map((o) => o.key);
  assert.equal(keys.length, 1);
  assert.match(keys[0]!, /^_ratelimit\/login\/[0-9a-f]{64}$/);
  await a.reset('alice@example.eu');
  assert.equal((await b.consume('alice@example.eu')).allowed, true);
  assert.throws(() => new BucketLimiter(store, 'Bad Name', { capacity: 1, windowSeconds: 1 }));
});

test('bucket limiter: denied requests do not write; contention beyond attempts fails closed; corrupt state resets', async () => {
  const store = new MemoryStore();
  let puts = 0;
  const counted = intercept(store, { put: () => void puts++ });
  const limiter = new BucketLimiter(counted, 'x', { capacity: 1, windowSeconds: 3600 });
  await limiter.consume('k');
  await limiter.consume('k');
  assert.equal(puts, 1);

  let interfere = true;
  const contended = intercept(store, {
    put: async (key) => {
      if (interfere) await store.put(key, JSON.stringify({ tokens: 1, at: Date.now() }));
    },
  });
  const busy = new BucketLimiter(contended, 'y', { capacity: 3, windowSeconds: 3600, attempts: 3 });
  const result = await busy.consume('k'); // first write is create-only: interference makes it fail
  interfere = false;
  assert.equal(result.allowed, false);

  const fresh = new BucketLimiter(store, 'z', { capacity: 2, windowSeconds: 3600 });
  await fresh.consume('k');
  const [object] = await Array.fromAsync(listAll(store, { prefix: '_ratelimit/z/' }));
  await store.put(object!.key, 'not json');
  assert.equal((await fresh.consume('k')).remaining, 1, 'corrupt bucket starts full');
});

test('addressKey groups IPv6 by /64 and handles compressed and embedded-IPv4 forms', () => {
  assert.equal(addressKey(undefined), 'ip:unknown');
  assert.equal(addressKey('192.0.2.7'), 'ip:192.0.2.7');
  assert.equal(addressKey('2001:db8::1'), 'ip6:2001:0db8:0000:0000::/64');
  assert.equal(addressKey('2001:db8:a:b:c:d:e:f'), 'ip6:2001:0db8:000a:000b::/64');
  assert.equal(addressKey('::1'), 'ip6:0000:0000:0000:0000::/64');
  assert.equal(addressKey('64:ff9b::192.0.2.1'), 'ip6:0064:ff9b:0000:0000::/64');
});

test('client address: socket peer by default, X-Forwarded-For only through trusted hops', () => {
  const headers = new Headers({ 'x-forwarded-for': '6.6.6.6, 203.0.113.9, 10.0.0.2' });
  assert.equal(clientAddress(headers, '10.0.0.1'), '10.0.0.1', 'header ignored without trustProxy');
  assert.equal(clientAddress(headers, '10.0.0.1', 1), '10.0.0.2');
  assert.equal(clientAddress(headers, '10.0.0.1', 2), '203.0.113.9');
  assert.equal(clientAddress(new Headers({ 'x-forwarded-for': '203.0.113.9' }), '10.0.0.1', 3), '203.0.113.9');
  assert.equal(clientAddress(new Headers({ 'x-forwarded-for': 'garbage' }), '10.0.0.1', 1), undefined);
  assert.equal(clientAddress(new Headers(), undefined), undefined);
  assert.equal(normalizeIp('::ffff:192.0.2.1'), '192.0.2.1');
  assert.equal(normalizeIp('[2001:DB8::1]:443'), '2001:db8::1');
  assert.equal(normalizeIp('fe80::1%eth0'), 'fe80::1');
  assert.throws(() => new App(new Database(new MemoryStore()), { trustProxy: -1 }), RangeError);
});

test('ctx.ip on a real socket', async () => {
  const app = new App(new Database(new MemoryStore()), { logger: silentLogger }).get('/ip', (ctx) => ({ ip: ctx.ip ?? null }));
  await using server = await app.listen(0, '127.0.0.1');
  const { port } = server.address() as { port: number };
  const body = await (await fetch(`http://127.0.0.1:${port}/ip`, { headers: { 'x-forwarded-for': '6.6.6.6' } })).json();
  assert.deepEqual(body, { ip: '127.0.0.1' });
});

const WINDOW_MS = 60_000;
/** Fake clock starting at a window boundary. */
function fakeClock(start = 1000 * WINDOW_MS) {
  const clock = {
    now: start,
    advance: (ms: number) => {
      clock.now += ms;
    },
    fn: () => clock.now,
  };
  return clock;
}

function counted(store: ObjectStore) {
  const calls = { get: 0, put: 0 };
  return {
    calls,
    store: intercept(store, {
      get: () => void calls.get++,
      put: () => void calls.put++,
    }),
  };
}

const shared = (store: ObjectStore, clock: { fn: () => number }, options: Partial<SharedLimiterOptions> = {}) =>
  new SharedLimiter(store, 'api', { capacity: 100, windowSeconds: 60, localAllowance: 10, syncIntervalMs: 0, clock: clock.fn, ...options });

const stored = async (store: ObjectStore) => {
  const [obj] = await Array.fromAsync(listAll(store, { prefix: '_ratelimit/api/' }));
  return JSON.parse(new TextDecoder().decode((await store.get(obj!.key))!.body)) as { w: number; count: number; prev: number };
};

test('shared limiter: replicas share one budget; overshoot stays within replicas × localAllowance', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  const a = shared(memory, clock);
  const b = shared(memory, clock);
  let admitted = 0;
  for (let i = 0; i < 400; i++) {
    const limiter = i % 3 === 0 ? b : a;
    if ((await limiter.consume('client')).allowed) admitted++;
  }
  assert.ok(admitted >= 100, `admitted ${admitted}`);
  assert.ok(admitted <= 100 + 2 * 10, `admitted ${admitted}, bound is capacity + replicas × allowance`);
  await a.sync();
  await b.sync();
  assert.equal((await stored(memory)).count, admitted, 'every admitted token ends up in the shared object');
  const denied = await a.consume('client');
  assert.equal(denied.allowed, false);
  assert.equal(denied.remaining, 0);
  assert.ok(denied.retryAfterSeconds >= 1);
});

test('shared limiter: bucket requests scale with syncs, not with requests', async () => {
  const clock = fakeClock();
  const { store, calls } = counted(new MemoryStore());
  const limiter = shared(store, clock, { capacity: 10_000, localAllowance: 100 });
  for (let i = 0; i < 1000; i++) assert.equal((await limiter.consume('k')).allowed, true);
  assert.ok(calls.get + calls.put <= 20, `${calls.get} GETs and ${calls.put} PUTs for 1000 requests`);
  await limiter.sync();
  assert.equal((await stored(store)).count, 1000);
});

test('shared limiter: sliding window — the previous window decays, retry and reset are consistent', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  const limiter = shared(memory, clock, { localAllowance: 100 });
  for (let i = 0; i < 100; i++) await limiter.consume('k');
  assert.equal((await limiter.consume('k')).allowed, false);
  clock.advance(WINDOW_MS);
  const blocked = await limiter.consume('k');
  assert.equal(blocked.allowed, false);
  assert.equal(blocked.retryAfterSeconds, 1, 'one token decays after 0.6 s');
  assert.equal((await limiter.consume('k', 30)).retryAfterSeconds, 18, '30 tokens decay after 30 % of the window');
  clock.advance(WINDOW_MS / 2);
  const half = await limiter.consume('k');
  assert.equal(half.allowed, true);
  assert.equal(half.remaining, 49);
  await limiter.sync();
  assert.deepEqual(await stored(memory), { w: 1001, prev: 100, count: 1 });
  clock.advance(3 * WINDOW_MS);
  assert.equal((await limiter.consume('k')).remaining, 99, 'older windows no longer count');
});

test('shared limiter: fail closed by default, fail open on request, with backoff instead of a call per request', async () => {
  const clock = fakeClock();
  let gets = 0;
  const broken = intercept(new MemoryStore(), {
    get: () => {
      gets++;
      throw new Error('bucket down');
    },
  });
  const errors: unknown[] = [];
  const closed = shared(broken, clock, { onError: (e) => errors.push(e) });
  const results = [];
  for (let i = 0; i < 15; i++) results.push((await closed.consume('k')).allowed);
  assert.deepEqual(results, [...Array(10).fill(true), ...Array(5).fill(false)], 'local allowance, then denied');
  assert.equal(gets, 1, 'one failed sync, then backoff');
  assert.equal(errors.length, 1);
  clock.advance(1000);
  await closed.consume('k');
  assert.equal(gets, 2, 'retried after the backoff');

  const open = shared(broken, clock, { failMode: 'open' });
  let admitted = 0;
  for (let i = 0; i < 150; i++) if ((await open.consume('k')).allowed) admitted++;
  assert.equal(admitted, 100, 'open: local knowledge only, still capped at capacity');
});

test('shared limiter: a window roll during a flush neither loses nor double-counts tokens', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  let during: Promise<unknown> | undefined;
  const store = intercept(memory, {
    put: () => {
      if (!during) {
        clock.advance(WINDOW_MS); // the window changes while our PUT is in flight ...
        during = limiter.consume('k'); // ... and a request arrives in the new window
      }
    },
  });
  const limiter = shared(store, clock, { localAllowance: 1000 });
  for (let i = 0; i < 5; i++) await limiter.consume('k');
  await limiter.sync();
  await during;
  await limiter.sync();
  await limiter.sync();
  assert.deepEqual(await stored(memory), { w: 1001, prev: 5, count: 1 });
  // Tokens never flushed before the window rolled still land in the shared `prev`.
  const late = shared(memory, clock, { localAllowance: 1000 });
  for (let i = 0; i < 4; i++) await late.consume('other');
  clock.advance(WINDOW_MS);
  await late.sync();
  const objects = await Array.fromAsync(listAll(memory, { prefix: '_ratelimit/api/' }));
  const states = await Promise.all(objects.map(async (o) => JSON.parse(new TextDecoder().decode((await memory.get(o.key))!.body))));
  assert.ok(
    states.some((st) => st.w === 1002 && st.prev === 4 && st.count === 0),
    JSON.stringify(states),
  );
});

test('shared limiter: bounded memory flushes evicted keys; idle keys are forgotten; dispose flushes and stops', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  const limiter = shared(memory, clock, { maxKeys: 1 });
  await limiter.consume('a');
  await limiter.consume('b');
  assert.equal(limiter.size, 1);
  await limiter.sync();
  const counts = await Promise.all(
    (await Array.fromAsync(listAll(memory, { prefix: '_ratelimit/api/' }))).map(
      async (o) => JSON.parse(new TextDecoder().decode((await memory.get(o.key))!.body)).count,
    ),
  );
  assert.deepEqual(counts.sort(), [1, 1]);
  clock.advance(3 * WINDOW_MS);
  await limiter.sync();
  assert.equal(limiter.size, 0, 'idle for two windows: dropped');

  const timed = new SharedLimiter(memory, 'timed', { capacity: 10, windowSeconds: 60, syncIntervalMs: 20 });
  await timed.consume('k');
  let obj: { key: string } | undefined;
  for (let waited = 0; !obj && waited < 5000; waited += 20) {
    await sleep(20);
    [obj] = await Array.fromAsync(listAll(memory, { prefix: '_ratelimit/timed/' }));
  }
  assert.ok(obj, 'background sync wrote the shared object');
  await timed.consume('k');
  await timed[Symbol.asyncDispose]();
  assert.equal(JSON.parse(new TextDecoder().decode((await memory.get(obj.key))!.body)).count, 2, 'dispose flushed');
  await assert.rejects(timed.consume('k'), /disposed/);
  await timed[Symbol.asyncDispose]();

  assert.throws(() => shared(memory, clock, { localAllowance: 0 }), RangeError);
  assert.throws(() => shared(memory, clock, { maxKeys: 0 }), RangeError);
  await limiter.reset('b');
  assert.equal(limiter.size, 0);
});

test('shared limiter: contention beyond the attempts surfaces, the middleware works with it', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  let rival = 0;
  const racing = intercept(memory, {
    put: async (key) => {
      await memory.put(key, JSON.stringify({ w: 1000, prev: 0, count: ++rival })); // someone always wins first
    },
  });
  const errors: unknown[] = [];
  const limiter = shared(racing, clock, { localAllowance: 1, attempts: 2, onError: (e) => errors.push(e) });
  assert.equal((await limiter.consume('k')).allowed, true);
  assert.equal((await limiter.consume('k')).allowed, false, 'sync failed under contention: closed');
  assert.equal(errors.length, 1);

  const app = new App(new Database(new MemoryStore()), { logger: silentLogger })
    .use(rateLimit({ limiter: shared(new MemoryStore(), clock, { capacity: 1, localAllowance: 1 }) }))
    .get('/x', () => 'ok');
  assert.equal((await app.fetch(new Request('http://t/x'), { remoteAddress: '192.0.2.1' })).status, 200);
  assert.equal((await app.fetch(new Request('http://t/x'), { remoteAddress: '192.0.2.1' })).status, 429);
});

test('shared limiter: evicting a key whose sync is in flight does not count its tokens twice', async () => {
  const memory = new MemoryStore();
  const clock = fakeClock();
  const putGate = Promise.withResolvers<void>();
  const getGate = Promise.withResolvers<void>();
  let puts = 0;
  let gets = 0;
  const store = intercept(memory, {
    // The background sync's PUT waits until the eviction flush has taken its snapshot.
    put: async () => {
      if (++puts === 1) await putGate.promise;
    },
    // A second reader (the eviction flush) only reads after the sync has landed and settled.
    get: async () => {
      if (++gets === 2) await getGate.promise;
    },
  });
  const limiter = shared(store, clock, { maxKeys: 1, localAllowance: 50 });
  for (let i = 0; i < 3; i++) assert.ok((await limiter.consume('a')).allowed);
  const syncing = limiter.sync();
  await sleep(5);
  await limiter.consume('b'); // evicts 'a' while its sync is in flight
  await sleep(5);
  putGate.resolve();
  await sleep(5);
  getGate.resolve();
  await syncing;
  await limiter.sync();
  const objects = await Array.fromAsync(listAll(memory, { prefix: '_ratelimit/api/' }));
  const counts = await Promise.all(
    objects.map(async (o) => (JSON.parse(new TextDecoder().decode((await memory.get(o.key))!.body)) as { count: number }).count),
  );
  assert.deepEqual(counts.toSorted(), [1, 3], "a's 3 tokens are counted once, b's 1 token once");
  await limiter[Symbol.asyncDispose]();
});
