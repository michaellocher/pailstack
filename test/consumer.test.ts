import assert from 'node:assert/strict';
import { test } from 'node:test';
import { processBatch } from '../src/db/consumer.ts';
import { Database } from '../src/db/database.ts';
import { Lock } from '../src/db/lock.ts';
import { EventLog } from '../src/db/log.ts';
import { LockedError, StorageError } from '../src/errors.ts';
import { ulid } from '../src/ids.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { intercept, sleep } from './helpers.ts';

const fast = { settleMs: 0, pollMs: 5, retryBaseMs: 5, maxBackoffMs: 20, logger: silentLogger };

async function filled(n: number, store = new MemoryStore()) {
  const log = new EventLog<number>(store, 'events', silentLogger);
  for (let i = 0; i < n; i++) await log.append(i);
  return { store, log };
}

async function until(check: () => boolean, ms = 2000) {
  const deadline = performance.now() + ms;
  while (!check()) {
    if (performance.now() > deadline) throw new Error('timed out');
    await sleep(5);
  }
}

test('consumeOnce delivers in order, in batches, and resumes from the committed cursor', async () => {
  const { log } = await filled(5);
  const batches: number[][] = [];
  const handler = (entries: { event: number }[]) => void batches.push(entries.map((e) => e.event));
  assert.equal(await log.consumeOnce('worker', handler, { batchSize: 2, settleMs: 0 }), 5);
  assert.deepEqual(batches, [[0, 1], [2, 3], [4]]);
  await log.append(5);
  assert.equal(await log.consumeOnce('worker', handler, { settleMs: 0 }), 1);
  assert.deepEqual(batches.at(-1), [5]);
  assert.equal(await log.consumeOnce('worker', handler, { settleMs: 0 }), 0);
  assert.equal(await log.consumeOnce('other', () => {}, { settleMs: 0 }), 6);
});

test('a failing handler does not advance the cursor (at-least-once)', async () => {
  const { log } = await filled(3);
  await assert.rejects(
    log.consumeOnce('w', () => Promise.reject(new Error('boom')), { settleMs: 0 }),
    /boom/,
  );
  assert.equal(await log.cursor('w'), undefined);
  const seen: number[] = [];
  await log.consumeOnce('w', (entries) => void seen.push(...entries.map((e) => e.event)), { settleMs: 0 });
  assert.deepEqual(seen, [0, 1, 2]);
});

test('entries younger than settleMs are held back', async () => {
  const { log } = await filled(2);
  assert.equal(await log.consumeOnce('w', () => {}, { settleMs: 60_000 }), 0);
  assert.equal(await log.cursor('w'), undefined);
  await sleep(30);
  assert.equal(await log.consumeOnce('w', () => {}, { settleMs: 20 }), 2);
});

test('only one replica holds a consumer at a time', async () => {
  const { store, log } = await filled(1);
  const other = new EventLog<number>(store, 'events', silentLogger);
  const { promise: blocked, resolve } = Promise.withResolvers<void>();
  const running = log.consumeOnce('w', () => blocked, { settleMs: 0 });
  await sleep(20);
  await assert.rejects(
    other.consumeOnce('w', () => {}, { settleMs: 0 }),
    LockedError,
  );
  resolve();
  assert.equal(await running, 1);
});

test('the cursor is never committed after the lease was lost', async () => {
  const { store, log } = await filled(2);
  const lock = await Lock.acquire(store, 'consumer-events-w', { autoRenew: false });
  const target = {
    store,
    prefix: 'log/events/',
    lockName: 'consumer-events-w',
    cursorKey: '_meta/consumers/events/w.json',
    readCursor: async () => null,
  };
  let sawAbort = false;
  await assert.rejects(
    processBatch(
      target,
      async (_entries, { signal }) => {
        await store.put('_locks/consumer-events-w', '{"owner":"thief","expiresAt":"2999-01-01T00:00:00Z"}');
        await lock.renew().catch(() => {});
        sawAbort = signal.aborted;
      },
      lock,
      { settleMs: 0 },
    ),
    LockedError,
  );
  assert.ok(sawAbort);
  assert.equal(await log.cursor('w'), undefined);
});

test('a cursor moved by someone else is a conflict, not an overwrite', async () => {
  const { store, log } = await filled(2);
  await log.consumeOnce('w', () => {}, { settleMs: 0 });
  await log.append(2);
  const lock = await Lock.acquire(store, 'consumer-events-w');
  const cursorKey = '_meta/consumers/events/w.json';
  const target = {
    store,
    prefix: 'log/events/',
    lockName: 'consumer-events-w',
    cursorKey,
    readCursor: async () => {
      const obj = (await store.get(cursorKey))!;
      return { etag: obj.etag, after: JSON.parse(new TextDecoder().decode(obj.body)).after as string };
    },
  };
  await assert.rejects(
    processBatch(target, () => void store.put(cursorKey, '{"after":"ZZZ"}'), lock, { settleMs: 0 }),
    LockedError,
  );
  await lock.release();
});

test('background consumer follows new appends, stops cleanly and releases its lease', async () => {
  const { log } = await filled(3);
  const seen: number[] = [];
  const consumer = log.consume('w', (entries) => void seen.push(...entries.map((e) => e.event)), fast);
  await until(() => seen.length === 3);
  assert.ok(consumer.active);
  await log.append(3);
  await until(() => seen.length === 4);
  assert.equal(consumer.processed, 4);
  await consumer.stop();
  assert.equal(consumer.active, false);
  assert.deepEqual(seen, [0, 1, 2, 3]);
  assert.equal(await log.consumeOnce('w', () => {}, { settleMs: 0 }), 0);
});

test('a standby replica takes over where the active one stopped', async () => {
  const { store, log } = await filled(2);
  const seen: string[] = [];
  const first = log.consume('w', (entries) => void seen.push(...entries.map((e) => `a${e.event}`)), fast);
  await until(() => seen.length === 2);
  const second = new EventLog<number>(store, 'events', silentLogger).consume('w', (entries) => void seen.push(...entries.map((e) => `b${e.event}`)), fast);
  await sleep(30);
  assert.equal(second.active, false);
  await first.stop();
  await log.append(2);
  await until(() => seen.length === 3);
  assert.deepEqual(seen, ['a0', 'a1', 'b2']);
  await second.stop();
});

test('handler failures back off and retry the same batch', async () => {
  const { log } = await filled(1);
  const errors: number[] = [];
  let calls = 0;
  await using consumer = log.consume(
    'w',
    () => {
      if (++calls < 3) throw new Error('flaky');
    },
    { ...fast, onError: (_e, attempt) => errors.push(attempt) },
  );
  await until(() => consumer.processed === 1);
  assert.deepEqual(errors, [1, 2]);
  assert.equal(calls, 3);
});

test('an AbortSignal stops the consumer; the handler sees it', async () => {
  const { log } = await filled(1);
  const controller = new AbortController();
  let handlerSignal: AbortSignal | undefined;
  const consumer = log.consume(
    'w',
    async (_entries, { signal }) => {
      handlerSignal = signal;
      controller.abort();
    },
    { ...fast, signal: controller.signal },
  );
  await consumer.done;
  assert.ok(handlerSignal?.aborted);
  assert.equal(consumer.processed, 1);
  const preAborted = log.consume('w', () => {}, { ...fast, signal: AbortSignal.abort() });
  await preAborted.done;
  assert.equal(preAborted.processed, 0);
});

test('long stream and consumer names get a valid lock name; db.log() works', async () => {
  const db = new Database(new MemoryStore());
  const name = `c${'x'.repeat(60)}`;
  const log = db.log<number>(`s${'y'.repeat(60)}`);
  await log.append(1);
  assert.equal(await log.consumeOnce(name, () => {}, { settleMs: 0 }), 1);
  assert.ok(await log.cursor(name));
});

test('a background consumer that loses its lease stands by and resumes once it is free', async () => {
  const { store, log } = await filled(1);
  const seen: number[] = [];
  const consumer = log.consume('w', (entries) => void seen.push(...entries.map((e) => e.event)), { ...fast, lockTtlSeconds: 0.15 });
  await until(() => seen.length === 1);
  await store.put('_locks/consumer-events-w', '{"owner":"thief","expiresAt":"2999-01-01T00:00:00Z"}');
  await until(() => !consumer.active);
  await log.append(1);
  await sleep(40);
  assert.deepEqual(seen, [0]);
  await store.delete('_locks/consumer-events-w');
  await until(() => seen.length === 2);
  await consumer.stop();
});

/** A ULID for an arbitrary time (`ulid()` itself is monotonic and would clamp past times). */
const idAt = (ms: number): string => {
  const B32 = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
  let time = '';
  for (let i = 0, n = ms; i < 10; i++, n = Math.floor(n / 32)) time = B32[n % 32] + time;
  return time + ulid().slice(10);
};

const cursorDoc = async (store: MemoryStore, name: string) =>
  JSON.parse(new TextDecoder().decode((await store.get(`_meta/consumers/events/${name}.json`))!.body)) as { after: string; recent?: string[]; floor?: string };

test('an append that lands behind the committed cursor is still delivered, exactly once', async () => {
  const store = new MemoryStore();
  const { promise: gate, resolve: open } = Promise.withResolvers<void>();
  let held = false;
  const slow = intercept(store, {
    put: async (key) => {
      if (key.startsWith('log/') && !held) {
        held = true;
        await gate; // the write is in flight while later appends land and get consumed
      }
    },
  });
  const appender = new EventLog<string>(slow, 'events', silentLogger);
  const log = new EventLog<string>(store, 'events', silentLogger);
  const seen: string[] = [];
  const handler = (entries: { event: string }[]) => void seen.push(...entries.map((e) => e.event));

  const late = appender.append('late'); // id assigned now, lands later
  await sleep(5);
  await log.append('early');
  assert.equal(await log.consumeOnce('w', handler), 1);
  assert.deepEqual(seen, ['early']);
  const { after } = await cursorDoc(store, 'w');
  open();
  const lateEntry = await late;
  assert.ok(lateEntry.id < after, 'the late entry sorts behind the committed cursor');

  assert.equal(await log.consumeOnce('w', handler), 1);
  assert.deepEqual(seen, ['early', 'late']);
  assert.equal(await log.consumeOnce('w', handler), 0, 'nothing is redelivered');
  await log.append('next');
  assert.equal(await log.consumeOnce('w', handler), 1);
  assert.deepEqual(seen, ['early', 'late', 'next']);
});

test('entries are delivered right away by default (no settle delay)', async () => {
  const { log } = await filled(1);
  assert.equal(await log.consumeOnce('w', () => {}), 1);
});

test('the cursor remembers only ids inside the lookback window', async () => {
  const store = new MemoryStore();
  const log = new EventLog<number>(store, 'events', silentLogger);
  const now = Date.now();
  const ids = [now - 60_000, now - 30_000, now - 10_000, now - 1_000, now].map(idAt);
  for (const [i, id] of ids.entries()) await store.put(`log/events/${id}.json`, JSON.stringify({ id, at: '', event: i }));
  const seen: number[] = [];
  assert.equal(await log.consumeOnce('w', (entries) => void seen.push(...entries.map((e) => e.event))), 5);
  assert.deepEqual(seen, [0, 1, 2, 3, 4]);
  const cursor = await cursorDoc(store, 'w');
  assert.equal(cursor.after, ids[4]);
  assert.deepEqual(cursor.recent, ids.slice(2));
  assert.equal(cursor.floor, undefined);
});

test('cursors written before lookback existed count everything up to them as delivered', async () => {
  const { store, log } = await filled(3);
  const ids = (await store.list({ prefix: 'log/events/' })).objects.map((o) => o.key.slice('log/events/'.length, -5));
  await store.put('_meta/consumers/events/w.json', JSON.stringify({ after: ids[1], at: '' }));
  const seen: number[] = [];
  assert.equal(await log.consumeOnce('w', (entries) => void seen.push(...entries.map((e) => e.event))), 1);
  assert.deepEqual(seen, [2]);
  const cursor = await cursorDoc(store, 'w');
  assert.equal(cursor.floor, ids[1], 'kept while it is inside the window');
  assert.equal(await log.consumeOnce('w', () => {}), 0);
});

test('a slow append is written again under a fresh id; three slow attempts fail', async (t) => {
  const real = performance.now.bind(performance);
  let extra = 0;
  t.mock.method(performance, 'now', () => real() + extra);
  let slowPuts = 1;
  const store = new MemoryStore();
  const slow = intercept(store, {
    put: (key) => {
      if (key.startsWith('log/') && slowPuts-- > 0) extra += 6_000; // took longer than the append window
    },
  });
  const log = new EventLog<string>(slow, 'events', silentLogger);
  const entry = await log.append('x');
  const listed = (await store.list({ prefix: 'log/events/' })).objects;
  assert.equal(listed.length, 2);
  assert.ok(entry.copyOf && entry.copyOf < entry.id);
  assert.ok(listed.some((o) => o.key.includes(entry.copyOf!)));

  slowPuts = 3;
  await assert.rejects(log.append('y'), (error: unknown) => error instanceof StorageError && error.code === 'SlowAppend');
});

test('lookbackMs must exceed the append window', async () => {
  const { log } = await filled(1);
  await assert.rejects(
    log.consumeOnce('w', () => {}, { lookbackMs: 5_000 }),
    RangeError,
  );
});
