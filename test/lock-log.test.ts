import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { EventLog } from '../src/db/log.ts';
import { LockedError, StorageError, ValidationError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { intercept, pastId, sleep } from './helpers.ts';

test('locks are exclusive and released by await using', async () => {
  const db = new Database(new MemoryStore());
  {
    await using lock = await db.lock('job');
    assert.ok(lock.owner);
    await assert.rejects(db.lock('job'), LockedError);
  }
  await using again = await db.lock('job');
  assert.ok(again);
});

test('waiting lock acquires after release', async () => {
  const db = new Database(new MemoryStore());
  const first = await db.lock('job');
  setTimeout(() => void first.release(), 50);
  await using second = await db.lock('job', { waitMs: 2000 });
  assert.notEqual(second.owner, first.owner);
});

test('expired leases are taken over; the old holder notices on renew', async () => {
  const db = new Database(new MemoryStore());
  const stale = await db.lock('job', { ttlSeconds: -1 });
  await using fresh = await db.lock('job');
  await assert.rejects(stale.renew(), LockedError);
  await stale.release();
  await assert.rejects(db.lock('job'), LockedError);
  assert.ok(fresh);
});

test('event log appends in order and reads from a cursor', async () => {
  const log = new Database(new MemoryStore()).log<{ n: number }>('events');
  const entries = [];
  for (let n = 0; n < 5; n++) entries.push(await log.append({ n }));
  assert.deepEqual(await Array.fromAsync(log.read(), (e) => e.event.n), [0, 1, 2, 3, 4]);
  assert.deepEqual(await Array.fromAsync(log.read({ after: entries[2]!.id }), (e) => e.event.n), [3, 4]);
});

test('init is idempotent', async () => {
  const db = new Database(new MemoryStore());
  const first = await db.init();
  assert.deepEqual(await db.init(), first);
});

test('renew extends a held lease; waiting gives up after waitMs', async () => {
  const db = new Database(new MemoryStore());
  await using lock = await db.lock('job', { ttlSeconds: 5 });
  await lock.renew();
  const started = performance.now();
  await assert.rejects(db.lock('job', { waitMs: 120 }), LockedError);
  assert.ok(performance.now() - started >= 100);
  await lock.release();
  await lock.release();
});

test('event log read honours limit', async () => {
  const log = new Database(new MemoryStore()).log<number>('n');
  for (let i = 0; i < 3; i++) await log.append(i);
  assert.deepEqual(await Array.fromAsync(log.read({ limit: 2 }), (e) => e.event), [0, 1]);
});

test('overlapping lock renewals do not lose the lease', async () => {
  const store = intercept(new MemoryStore(), { put: (key) => (key.startsWith('_locks/') ? sleep(150) : undefined) });
  const db = new Database(store);
  await using lock = await db.lock('job', { ttlSeconds: 0.3 });
  await Promise.all([lock.renew(), lock.renew()]);
  await sleep(450);
  assert.equal(lock.signal.aborted, false, String(lock.signal.reason));
});

suite('lock release', () => {
  test('release waits for an in-flight renewal, so the lease is really released', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, {});
    let gate: Promise<void> | undefined;
    let open = () => {};
    const landed = Promise.withResolvers<void>();
    const read = Promise.withResolvers<void>();
    store.put = async (key, body, options) => {
      const result = await memory.put(key, body, options);
      if (gate && key.startsWith('_locks/')) {
        landed.resolve();
        await gate; // landed; the response is still on its way
      }
      return result;
    };
    store.get = async (key) => {
      const result = await memory.get(key);
      read.resolve();
      return result;
    };
    const db = new Database(store, { logger: silentLogger });
    const lock = await db.lock('job', { autoRenew: false });
    // ETags are content hashes: a renewal in the same millisecond would write identical bytes.
    await sleep(5);
    gate = new Promise<void>((resolve) => (open = resolve));
    const renewal = lock.renew();
    await landed.promise;
    const release = lock.release();
    // A release that doesn't wait reads the lock object now; one that waits reads nothing yet.
    await Promise.race([read.promise, sleep(50)]);
    open();
    await Promise.all([renewal, release]);
    assert.equal(await memory.head('_locks/job'), null, 'the lease object is gone');
    const again = await db.lock('job', { autoRenew: false });
    await again.release();
  });

  test('renew after release fails instead of re-creating the lease', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const lock = await db.lock('job', { autoRenew: false });
    await lock.release();
    await assert.rejects(lock.renew(), /released/);
  });
});

suite('lock lifecycle', () => {
  test('auto-renew keeps a short lease alive while held', async () => {
    const db = new Database(new MemoryStore());
    await using lock = await db.lock('job', { ttlSeconds: 0.3 });
    await sleep(500);
    await assert.rejects(db.lock('job'), LockedError);
    assert.equal(lock.signal.aborted, false);
  });

  test('without auto-renew the lease expires', async () => {
    const db = new Database(new MemoryStore());
    await using _held = await db.lock('job', { ttlSeconds: 0.1, autoRenew: false });
    await sleep(150);
    await using taken = await db.lock('job');
    assert.ok(taken);
  });

  test('a stolen lease aborts the signal', async () => {
    const memory = new MemoryStore();
    const db = new Database(memory);
    await using lock = await db.lock('job', { ttlSeconds: 0.3 });
    await memory.put('_locks/job', JSON.stringify({ owner: 'thief', expiresAt: '2099-01-01T00:00:00Z' }));
    await sleep(150);
    assert.equal(lock.signal.aborted, true);
    assert.ok(lock.signal.reason instanceof LockedError);
    await assert.rejects(lock.renew(), LockedError);
  });

  test('storage outage: keep retrying, abort once the lease has run out', async () => {
    let down = false;
    const store = intercept(new MemoryStore(), {
      put: (key) => {
        if (down && key.startsWith('_locks/')) throw new StorageError('S3 down', 0, 'NetworkError');
      },
    });
    const db = new Database(store);
    await using lock = await db.lock('job', { ttlSeconds: 0.3 });
    down = true;
    await sleep(150);
    assert.equal(lock.signal.aborted, false, 'still within the lease');
    await sleep(300);
    assert.equal(lock.signal.aborted, true);
  });

  test('reindex stops when its lock is lost', async () => {
    const db = new Database(new MemoryStore());
    const items = db.collection<{ n: number }>('items', { indexes: { n: (d) => d.n } });
    await items.create({ n: 1 });
    const controller = new AbortController();
    controller.abort(new LockedError('lost'));
    await assert.rejects(items.reindex({ signal: controller.signal }), LockedError);
  });
});

suite('event log from an instant', () => {
  test('read({ since }) starts at the first entry of that instant', async () => {
    const store = new MemoryStore();
    const log = new EventLog<number>(store, 'events', silentLogger);
    const at = (minute: number) => Date.UTC(2026, 11, 21, 10, minute);
    for (let m = 0; m < 5; m++) await store.put(`log/events/${pastId(at(m))}.json`, JSON.stringify({ id: 'x', at: '', event: m }));
    assert.deepEqual(await Array.fromAsync(log.read({ since: '2026-12-21T10:02:00Z' }), (e) => e.event), [2, 3, 4]);
    assert.deepEqual(await Array.fromAsync(log.read({ since: '2026-12-21T11:02:00+01:00', limit: 1 }), (e) => e.event), [2]);
    assert.deepEqual(await Array.fromAsync(log.read({ since: '2026-12-21T10:04:00.001Z' }), (e) => e.event), []);
    await assert.rejects(Array.fromAsync(log.read({ since: 'yesterday' })), ValidationError);
    await assert.rejects(Array.fromAsync(log.read({ since: '2026-12-21T10:00:00Z', after: 'x' })), ValidationError);
  });
});
