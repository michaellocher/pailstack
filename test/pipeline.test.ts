import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { encodeValue } from '../src/db/encoding.ts';
import { forEachConcurrent, ordered } from '../src/db/pipeline.ts';
import { ConflictError, ValidationError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { intercept, sleep, slow } from './helpers.ts';

interface Item {
  name: string;
  group: string;
  rank: number;
}

function raise(value: unknown): never {
  throw new Error(String(value));
}

const itemsOn = (store: ObjectStore, options: { concurrency?: number } = {}) =>
  new Database(store, { logger: silentLogger }).collection<Item>('items', {
    indexes: { group: (i) => i.group, rank: { by: (i) => i.rank, desc: true } },
    unique: { name: (i) => i.name },
    ...options,
  });

async function seed(store: ObjectStore, n: number) {
  const items = itemsOn(store);
  const ids: string[] = [];
  for (let i = 0; i < n; i++) ids.push((await items.create({ name: `n${i}`, group: 'g', rank: (i * 7) % n })).id);
  return ids;
}

suite('pipeline helpers', () => {
  test('ordered: results in source order under random latency, window respected', async () => {
    let inFlight = 0;
    let max = 0;
    const source = (async function* () {
      for (let i = 0; i < 40; i++) yield i;
    })();
    const out = await Array.fromAsync(
      ordered(
        source,
        async (i) => {
          max = Math.max(max, ++inFlight);
          await sleep(Math.random() * 10);
          inFlight--;
          return i * 2;
        },
        () => 6,
      ),
    );
    assert.deepEqual(
      out,
      Array.from({ length: 40 }, (_, i) => i * 2),
    );
    assert.equal(max, 6);
  });

  test('ordered: an error surfaces at its position; stopping early closes the source and drops later errors', async () => {
    const results: number[] = [];
    await assert.rejects(async () => {
      for await (const v of ordered(
        [1, 2, 3, 4].values() as unknown as AsyncIterator<number>,
        async (i) => (i === 3 ? raise(i) : i),
        () => 4,
      ))
        results.push(v);
    }, /3/);
    assert.deepEqual(results, [1, 2]);

    let closed = false;
    const source = (async function* () {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        closed = true;
      }
    })();
    for await (const v of ordered(
      source,
      async (i) => {
        if (i === 0) return i;
        await sleep(5);
        return raise(i);
      },
      () => 3,
    )) {
      assert.equal(v, 0);
      break;
    }
    assert.ok(closed);
    await sleep(20); // the dropped rejections must not surface as unhandled
  });

  test('forEachConcurrent: bounded, and the first error stops the rest', async () => {
    let inFlight = 0;
    let max = 0;
    let done = 0;
    await forEachConcurrent(
      (async function* () {
        for (let i = 0; i < 30; i++) yield i;
      })(),
      async () => {
        max = Math.max(max, ++inFlight);
        await sleep(2);
        inFlight--;
        done++;
      },
      5,
    );
    assert.equal(max, 5);
    assert.equal(done, 30);
    let started = 0;
    await assert.rejects(
      forEachConcurrent(
        (async function* () {
          for (let i = 0; i < 100; i++) yield i;
        })(),
        async (i) => {
          started++;
          await sleep(1);
          if (i === 3) throw new Error('stop');
        },
        2,
      ),
      /stop/,
    );
    assert.ok(started < 10, `started ${started}`);
  });
});

suite('pipelined queries', () => {
  test('50 hits at 20 ms each load far faster than sequentially, in index order', async () => {
    const memory = new MemoryStore();
    await seed(memory, 50);
    const { store, stats } = slow(memory, 20);
    const items = itemsOn(store);
    const started = performance.now();
    const docs = await Array.fromAsync(items.findBy('group', 'g'));
    const ms = performance.now() - started;
    assert.equal(docs.length, 50);
    assert.ok(ms < 300, `took ${Math.round(ms)} ms (sequential: >1000 ms)`);
    assert.ok(stats.maxInFlight <= 32);
    const ranks = await Array.fromAsync(items.range('rank', { gte: 0 }), (d) => d.data.rank);
    assert.deepEqual(
      ranks,
      [...ranks].sort((a, b) => a - b),
    );
    const desc = await Array.fromAsync(items.range('rank', { lte: 49, order: 'desc' }), (d) => d.data.rank);
    assert.deepEqual(desc, [...ranks].reverse());
  });

  test('order holds under random latency; limits and early stops bound the reads', async () => {
    const memory = new MemoryStore();
    await seed(memory, 40);
    const { store, stats, reset } = slow(memory, 15, { random: true });
    const items = itemsOn(store);
    const expected = await Array.fromAsync(itemsOn(memory).range('rank', { gte: 0 }), (d) => d.id);
    assert.deepEqual(await Array.fromAsync(items.range('rank', { gte: 0 }), (d) => d.id), expected);
    assert.deepEqual(await Array.fromAsync(items.scan(), (d) => d.id), [...expected].sort());

    reset();
    assert.equal((await Array.fromAsync(items.range('rank', { gte: 0, limit: 5 }))).length, 5);
    assert.equal(stats.calls.get, 5);
    reset();
    for await (const _ of items.scan()) break;
    assert.ok(stats.calls.get! <= 8, `${stats.calls.get} reads for one result`);
    reset();
    await Array.fromAsync(items.scan({ concurrency: 3 }));
    assert.ok(stats.maxInFlight <= 3);
  });

  test('a dead hit and duplicate hits of one document share a read and keep the position right', async () => {
    const memory = new MemoryStore();
    const items = itemsOn(memory);
    const a = await items.create({ name: 'a', group: 'g', rank: 1 });
    await items.create({ name: 'b', group: 'g', rank: 2 });
    // A leftover entry of an old version of `a` at rank 0 (its writer settled: version 1 < 2).
    await items.update(a.id, (x) => ({ ...x, rank: 3 }));
    const stale = `c/items/i/rank/${encodeValue(0)}/${a.id}/OLDGEN`;
    await memory.put(
      stale,
      JSON.stringify({
        inc: (JSON.parse(new TextDecoder().decode((await memory.get(`c/items/d/${a.id}.json`))!.body)) as { inc: string }).inc,
        version: 1,
        base: null,
        at: new Date().toISOString(),
      }),
    );
    const { store, stats } = slow(memory, 5);
    const docs = await Array.fromAsync(itemsOn(store).range('rank', { gte: 0 }), (d) => d.data.name);
    assert.deepEqual(docs, ['b', 'a']);
    assert.equal(stats.calls.get! - 1, 2, 'one read per document plus the dead entry itself');
    assert.equal(await memory.get(stale), null);
  });

  test('candidate ids: no document reads, never miss a match, may include stale ones', async () => {
    const memory = new MemoryStore();
    const items = itemsOn(memory);
    const a = await items.create({ name: 'a', group: 'x', rank: 1 });
    const b = await items.create({ name: 'b', group: 'x', rank: 2 });
    await items.create({ name: 'c', group: 'y', rank: 3 });
    const stale = `c/items/i/group/${encodeValue('x')}/ghost/G`;
    await memory.put(stale, '{}');
    const { store, stats } = slow(memory, 1);
    const fast = itemsOn(store);
    assert.deepEqual(await Array.fromAsync(fast.candidateIds('group', 'x')), [a.id, b.id, 'ghost'].sort());
    assert.deepEqual(await Array.fromAsync(fast.candidateIds('group', 'x', { limit: 1 })), [[a.id, b.id, 'ghost'].sort()[0]]);
    assert.deepEqual(await Array.fromAsync(fast.rangeCandidateIds('rank', { gte: 2 })), [b.id, (await Array.fromAsync(items.findBy('group', 'y')))[0]!.id]);
    assert.deepEqual(await Array.fromAsync(fast.rangeCandidateIds('rank', { lte: 3, order: 'desc', limit: 2 })), [
      (await Array.fromAsync(items.findBy('group', 'y')))[0]!.id,
      b.id,
    ]);
    assert.equal(stats.calls.get, undefined);
    assert.deepEqual(await Array.fromAsync(items.findBy('group', 'x'), (d) => d.id), [a.id, b.id]);
  });

  test('concurrency is validated', async () => {
    const items = itemsOn(new MemoryStore());
    assert.throws(() => items.findBy('group', 'g', { concurrency: 0 }), ValidationError);
    await assert.rejects(Array.fromAsync(items.scan({ concurrency: 1.5 })), ValidationError);
    assert.throws(() => itemsOn(new MemoryStore(), { concurrency: 5000 }), ValidationError);
  });

  test('reindex works in parallel, bounded, with the same result', async () => {
    const memory = new MemoryStore();
    await seed(memory, 30);
    await memory.put(`c/items/i/group/${encodeValue('zzz')}/nobody/G`, JSON.stringify({ inc: 'X', version: 1, base: 'gone', at: new Date().toISOString() }));
    const { store, stats } = slow(memory, 10);
    const started = performance.now();
    const result = await itemsOn(store).reindex({ concurrency: 8 });
    assert.deepEqual(result, { documents: 30, removed: 1 });
    assert.ok(stats.maxInFlight > 1 && stats.maxInFlight <= 8 * 4, `max in flight ${stats.maxInFlight}`);
    assert.ok(performance.now() - started < 30 * 10 * 3, 'not sequential');
  });
});

suite('fewer round trips for writes', () => {
  test('claims and index entries go out together; a failed claim leaves no late entry behind', async () => {
    const memory = new MemoryStore();
    const items = itemsOn(memory);
    await items.create({ name: 'taken', group: 'g', rank: 1 });
    const { store, stats } = slow(memory, 20);
    await itemsOn(store).create({ name: 'free', group: 'g', rank: 2 });
    assert.ok(stats.maxInFlight >= 4, `claim and 3 entries in parallel, saw ${stats.maxInFlight}`);

    // The claim fails at once while entry writes are still in flight.
    const late = intercept(memory, { put: (key) => (key.includes('/i/') || key.includes('/r/') ? sleep(30) : undefined) });
    await assert.rejects(itemsOn(late).create({ name: 'taken', group: 'other', rank: 9 }), (e) => e instanceof ConflictError && e.cause === 'unique');
    await sleep(50);
    const entries = await Array.fromAsync(listAll(memory, { prefix: 'c/items/' }), (o) => o.key);
    assert.ok(!entries.some((k) => k.includes(encodeValue('other')) || k.includes(encodeValue(9))), entries.join('\n'));
  });
});
