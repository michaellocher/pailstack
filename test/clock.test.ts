/** The S3-synchronised clock, and leases that stay correct across instances with skewed host clocks. */
import assert from 'node:assert/strict';
import { type TestContext, test } from 'node:test';
import { Accounts } from '../src/auth/accounts.ts';
import { OneTimeTokens } from '../src/auth/tokens.ts';
import { Database } from '../src/db/database.ts';
import { Lock } from '../src/db/lock.ts';
import { LockedError, PreconditionFailedError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { S3Store } from '../src/s3/client.ts';
import { CachedStore } from '../src/storage/cache.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { scoped } from '../src/storage/scoped.ts';
import type { ObjectStore } from '../src/storage/types.ts';
import { Clock, clockOf, defaultClock, isSurelyPast, mayBePast } from '../src/time.ts';
import { sleep } from './helpers.ts';

const httpDate = (ms: number) => new Date(ms).toUTCString();

test('one sample bounds the offset by the 1 s Date resolution plus the round trip', () => {
  const clock = new Clock(() => 10_000);
  assert.equal(clock.synced, false);
  assert.equal(clock.offsetMs, 0);
  assert.equal(clock.uncertaintyMs, 0);
  clock.observe(httpDate(70_000), 9_900, 10_000);
  assert.equal(clock.synced, true);
  assert.ok(Math.abs(clock.epochMs() - 70_500) <= 600, `estimate ${clock.epochMs()}`);
  assert.equal(clock.uncertaintyMs, 550);
});

test('samples are intersected, so the estimate tightens below the 1 s resolution', () => {
  let host = 0;
  const clock = new Clock(() => host);
  const server = (h: number) => h + 123_456;
  for (const h of [1_000, 2_300, 3_700, 5_050, 6_950, 8_400]) {
    host = h;
    const s = server(h);
    clock.observe(httpDate(Math.floor(s / 1000) * 1000), h - 5, h + 5);
  }
  assert.ok(clock.uncertaintyMs < 200, `uncertainty ${clock.uncertaintyMs}`);
  assert.ok(Math.abs(clock.offsetMs - 123_456) <= clock.uncertaintyMs, `offset ${clock.offsetMs}`);
});

test('a contradicting sample (stepped clock) starts over; readings stay monotonic', () => {
  let host = 100_000;
  const clock = new Clock(() => host);
  clock.observe(httpDate(500_000), host - 10, host);
  const before = clock.epochMs();
  clock.observe(httpDate(499_000), host - 10, host);
  assert.equal(clock.epochMs(), before);
  host += 2_000;
  assert.ok(clock.epochMs() > before);
  clock.observe(httpDate(9_000_000), host - 10, host);
  assert.ok(Math.abs(clock.epochMs() - 9_000_500) <= 600);
  const offset = clock.offsetMs;
  clock.observe(null, host, host);
  clock.observe('not a date', host, host);
  clock.observe(httpDate(1), host, host - 1);
  assert.equal(clock.offsetMs, offset);
});

test('uncertainty grows with drift between samples; surely/maybe past bracket it', () => {
  let host = 0;
  const clock = new Clock(() => host);
  clock.observe(httpDate(0), -10, 10);
  const u0 = clock.uncertaintyMs;
  host = 1_000_000;
  assert.equal(clock.uncertaintyMs, u0 + 100);
  const t = new Date(clock.epochMs()).toISOString();
  assert.equal(isSurelyPast(t, clock), false);
  assert.equal(mayBePast(t, clock), true);
  const longAgo = new Date(clock.epochMs() - clock.uncertaintyMs - 1).toISOString();
  assert.equal(isSurelyPast(longAgo, clock), true);
});

test('stores expose their clock; scoped and cached stores forward it', () => {
  const clock = new Clock();
  const s3 = new S3Store({ endpoint: 'http://s3.test', region: 'r', bucket: 'b', credentials: { accessKeyId: 'a', secretAccessKey: 's' }, clock });
  assert.equal(clockOf(s3), clock);
  assert.equal(clockOf(scoped(s3, 'app')), clock);
  assert.equal(clockOf(new CachedStore(s3)), clock);
  assert.equal(clockOf(new MemoryStore()), defaultClock);
  assert.equal(
    new S3Store({ endpoint: 'http://s3.test', region: 'r', bucket: 'b', credentials: { accessKeyId: 'a', secretAccessKey: 's' } }).clock,
    defaultClock,
  );
});

/** A minimal S3 server over a MemoryStore, answering with its own (true) time in `Date`. */
function fakeS3(t: TestContext, backend = new MemoryStore()) {
  const xml = (status: number, code: string) => new Response(`<Error><Code>${code}</Code></Error>`, { status, headers: { date: httpDate(Date.now()) } });
  t.mock.method(globalThis, 'fetch', async (input: string, init: RequestInit = {}) => {
    const url = new URL(input);
    const key = decodeURIComponent(url.pathname.replace(/^\/bkt\/?/, ''));
    const headers = new Headers(init.headers);
    const date = { date: httpDate(Date.now()) };
    const ifMatch = headers.get('if-match') ?? undefined;
    try {
      switch (init.method) {
        case 'GET': {
          const obj = await backend.get(key);
          return obj ? new Response(obj.body, { headers: { ...date, etag: obj.etag } }) : xml(404, 'NoSuchKey');
        }
        case 'PUT': {
          const ifNoneMatch = headers.get('if-none-match') === '*' ? ('*' as const) : undefined;
          const { etag } = await backend.put(key, init.body as Uint8Array, { ...(ifMatch && { ifMatch }), ...(ifNoneMatch && { ifNoneMatch }) });
          return new Response(null, { headers: { ...date, etag } });
        }
        case 'HEAD': {
          const info = await backend.head(key);
          return info ? new Response(null, { headers: { ...date, etag: info.etag } }) : new Response(null, { status: 404, headers: date });
        }
        case 'DELETE':
          await backend.delete(key, ifMatch ? { ifMatch } : {});
          return new Response(null, { status: 204, headers: date });
        default:
          return xml(400, 'Unsupported');
      }
    } catch (error) {
      if (error instanceof PreconditionFailedError) return xml(412, 'PreconditionFailed');
      throw error;
    }
  });
}

const skewedStore = (skewMs: number) =>
  new S3Store({
    endpoint: 'http://s3.test',
    region: 'eu-central-1',
    bucket: 'bkt',
    credentials: { accessKeyId: 'a', secretAccessKey: 's' },
    maxRetries: 0,
    clock: new Clock(() => Date.now() + skewMs),
  });

test('instances with host clocks skewed by ±2 min agree on lease ownership', async (t) => {
  fakeS3(t);
  const ahead = skewedStore(+120_000);
  const behind = skewedStore(-120_000);

  // The holder's host clock is 2 min behind: by its host time the lease would last 2 min longer.
  const held = await Lock.acquire(behind, 'job', { ttlSeconds: 1, autoRenew: false });
  await assert.rejects(Lock.acquire(ahead, 'job'), LockedError);
  assert.ok(Math.abs(ahead.clock.epochMs() - behind.clock.epochMs()) < 2_500, 'both follow the server clock');

  await new Promise<void>((resolve) => held.signal.addEventListener('abort', () => resolve(), { once: true }));
  assert.ok(held.signal.reason instanceof LockedError);

  const taken = await Lock.acquire(ahead, 'job', { waitMs: 5_000 });
  assert.notEqual(taken.owner, held.owner);
  await taken.release();
  await held.release();
});

test('a lease is never taken over while it may still be valid on its holder', async (t) => {
  fakeS3(t);
  const a = skewedStore(0);
  const b = skewedStore(0);
  const held = await Lock.acquire(a, 'job', { ttlSeconds: 1, autoRenew: false });
  // Poll aggressively: b must not take over before a has given up (signal aborted).
  const taken = await Lock.acquire(b, 'job', { waitMs: 5_000 });
  assert.equal(held.signal.aborted, true, 'holder gave up before the takeover');
  await taken.release();
});

test('the lease signal aborts at expiry even without renewal ticks', async () => {
  const lock = await Lock.acquire(new MemoryStore(), 'quick', { ttlSeconds: 0.2, autoRenew: false });
  await sleep(350);
  assert.equal(lock.signal.aborted, true);
  await lock.release();
});

test('renewing re-arms the expiry; release disarms it', async () => {
  const lock = await Lock.acquire(new MemoryStore(), 'renewed', { ttlSeconds: 0.3, autoRenew: false });
  await sleep(150);
  await lock.renew();
  await sleep(200);
  assert.equal(lock.signal.aborted, false);
  await sleep(200);
  assert.equal(lock.signal.aborted, true, 'the renewed lease expires too');
  await lock.release();

  const other = await Lock.acquire(new MemoryStore(), 'released', { ttlSeconds: 0.2, autoRenew: false });
  await other.release();
  await sleep(300);
  assert.equal(other.signal.aborted, false, 'released locks are not reported as lost');
});

/** The same backend seen through a store with its own clock (another instance). */
const withClock = (store: ObjectStore, clock: Clock): ObjectStore =>
  new Proxy(store, {
    get: (target, prop) => {
      if (prop === 'clock') return clock;
      const value = Reflect.get(target, prop, target) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
    has: (target, prop) => prop === 'clock' || prop in target,
  });

test('uncertainty margins: a takeover never happens before the holder has given up', async () => {
  // True offset 0 for both, but their estimates err in opposite directions by 400 ms (± 500 ms).
  const s = Math.floor(Date.now() / 1000) * 1000;
  const behind = new Clock();
  behind.observe(httpDate(s), s + 899, s + 900);
  const ahead = new Clock();
  ahead.observe(httpDate(s), s + 99, s + 100);
  assert.ok(ahead.epochMs() - behind.epochMs() >= 790);

  const backend = new MemoryStore();
  const held = await Lock.acquire(withClock(backend, behind), 'job', { ttlSeconds: 1, autoRenew: false });
  const lease = JSON.parse(new TextDecoder().decode((await backend.get('_locks/job'))!.body)) as { expiresAt: string };
  // Poll every 10 ms (the built-in backoff would hide a too-early takeover).
  let taken: Lock | undefined;
  while (!taken) {
    taken = await Lock.acquire(withClock(backend, ahead), 'job').catch(() => undefined);
    if (!taken) await sleep(10);
  }
  assert.equal(held.signal.aborted, true, 'the holder gave up first');
  assert.ok(Date.now() > Date.parse(lease.expiresAt), 'taken over only after the true expiry');
  await taken.release();
});

test('sessions and one-time tokens expire by the storage clock, not the host clock', async () => {
  const serverBehind = new Clock();
  const t0 = Date.now();
  serverBehind.observe(httpDate(t0 - 3_600_000), t0 - 5, t0 + 5);
  const db = new Database(withClock(new MemoryStore({ clock: serverBehind }), serverBehind), { logger: silentLogger });
  const accounts = new Accounts(db, { scrypt: { ln: 10, r: 8, p: 1 }, idleSeconds: 1800, absoluteSeconds: 1800 });
  await accounts.register({ email: 'clock@example.com', password: 'correct horse battery' });
  const result = await accounts.login({ login: 'clock@example.com', password: 'correct horse battery' });
  assert.ok('token' in result);
  // By host time the session (server time + 30 min) ended 30 min ago; by storage time it is valid.
  assert.ok(Date.parse(result.session.absoluteExpiresAt) < Date.now());
  assert.ok(await accounts.authenticate(result.token));

  const tokens = new OneTimeTokens(db);
  const { token, expiresAt } = await tokens.issue('test', 1800);
  assert.ok(Math.abs(Date.parse(expiresAt) - (serverBehind.epochMs() + 1_800_000)) < 5_000, 'expiry is in storage time');
  assert.ok(await tokens.peek('test', token));
});
