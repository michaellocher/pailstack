import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { suite, test } from 'node:test';
import { Counter } from '../src/db/counter.ts';
import { Database } from '../src/db/database.ts';
import { ConflictError, NotFoundError, PreconditionFailedError, StorageError, ValidationError } from '../src/errors.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import type { ObjectStore } from '../src/storage/types.ts';
import { intercept } from './helpers.ts';

interface Item {
  email: string;
  n: number;
}

const parseItem = (input: unknown): Item => {
  const i = input as Item;
  if (typeof i?.email !== 'string') throw new Error('email required');
  if (!Number.isInteger(i.n)) throw new Error('n must be an integer');
  return { email: i.email, n: i.n };
};

const itemsOf = (store: ObjectStore) => new Database(store).collection<Item>('items', { schema: parseItem, unique: { email: (i) => i.email } });

/** Counts PUTs to document keys. */
function counting(store: MemoryStore) {
  const stats = { docPuts: 0 };
  const wrapped = intercept(store, {
    put: (key) => {
      if (key.startsWith('c/items/d/')) stats.docPuts++;
    },
  });
  return { stats, store: wrapped };
}

suite('group commit (update)', () => {
  test('concurrent updates in one process are combined and none is lost', async () => {
    const memory = new MemoryStore();
    const { stats, store } = counting(memory);
    const items = itemsOf(store);
    const doc = await items.create({ email: 'hot@x.de', n: 0 });
    stats.docPuts = 0;
    const results = await Promise.all(Array.from({ length: 100 }, () => items.update(doc.id, (d) => ({ ...d, n: d.n + 1 }))));
    assert.equal((await items.require(doc.id)).data.n, 100);
    assert.ok(stats.docPuts <= 3, `expected few writes, got ${stats.docPuts}`);
    const last = results.at(-1)!;
    assert.equal(last.data.n, 100);
    assert.ok(results.filter((r) => r.version === last.version).length >= 99);
  });

  test('two replicas hammering one document lose no update', async () => {
    const memory = new MemoryStore();
    const a = itemsOf(memory);
    const b = itemsOf(memory);
    const doc = await a.create({ email: 'hot@x.de', n: 0 });
    const inc = (d: Item) => ({ ...d, n: d.n + 1 });
    await Promise.all([
      ...Array.from({ length: 40 }, () => a.update(doc.id, inc, { retries: 50 })),
      ...Array.from({ length: 40 }, () => b.update(doc.id, inc, { retries: 50 })),
    ]);
    assert.equal((await a.require(doc.id)).data.n, 80);
  });

  test('a throwing change fails only its caller', async () => {
    const items = itemsOf(new MemoryStore());
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    const inc = (d: Item) => ({ ...d, n: d.n + 1 });
    const results = await Promise.allSettled([
      items.update(doc.id, inc),
      items.update(doc.id, inc),
      items.update(doc.id, () => {
        throw new Error('nope');
      }),
      items.update(doc.id, inc),
    ]);
    assert.deepEqual(
      results.map((r) => r.status),
      ['fulfilled', 'fulfilled', 'rejected', 'fulfilled'],
    );
    assert.equal(((results[2] as PromiseRejectedResult).reason as Error).message, 'nope');
    assert.equal((await items.require(doc.id)).data.n, 3);
  });

  test('a schema failure fails only its caller, later changes see the earlier ones', async () => {
    const items = itemsOf(new MemoryStore());
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    const seen: number[] = [];
    const results = await Promise.allSettled([
      items.update(doc.id, (d) => ({ ...d, n: d.n + 1 })),
      items.update(doc.id, (d) => ({ ...d, n: d.n + 10 })),
      items.update(doc.id, (d) => ({ ...d, n: 0.5 })),
      items.update(doc.id, (d) => {
        seen.push(d.n);
        return { ...d, n: d.n + 100 };
      }),
    ]);
    assert.ok((results[2] as PromiseRejectedResult).reason instanceof ValidationError);
    assert.deepEqual(seen, [11]);
    assert.equal((await items.require(doc.id)).data.n, 111);
  });

  test('a unique conflict of the combined result fails only the offending change', async () => {
    const items = itemsOf(new MemoryStore());
    await items.create({ email: 'taken@x.de', n: 0 });
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    const results = await Promise.allSettled([
      items.update(doc.id, (d) => ({ ...d, n: d.n + 1 })),
      items.update(doc.id, (d) => ({ ...d, n: d.n + 1 })),
      items.update(doc.id, (d) => ({ ...d, email: 'taken@x.de' })),
      items.update(doc.id, (d) => ({ ...d, n: d.n + 1 })),
    ]);
    assert.deepEqual(
      results.map((r) => r.status),
      ['fulfilled', 'fulfilled', 'rejected', 'fulfilled'],
    );
    const reason = (results[2] as PromiseRejectedResult).reason as ConflictError;
    assert.ok(reason instanceof ConflictError);
    assert.equal(reason.cause, 'unique');
    assert.deepEqual((await items.require(doc.id)).data, { email: 'a@x.de', n: 3 });
  });

  test('a missing document fails the whole round with NotFoundError', async () => {
    const items = itemsOf(new MemoryStore());
    const results = await Promise.allSettled(Array.from({ length: 3 }, () => items.update('nope', (d) => d)));
    for (const r of results) assert.ok((r as PromiseRejectedResult).reason instanceof NotFoundError);
  });

  test('a storage error fails the whole round, and the next round works again', async () => {
    const memory = new MemoryStore();
    let fail = false;
    const items = itemsOf(
      intercept(memory, {
        get: () => {
          if (fail) throw new StorageError('boom', 503, 'ServiceUnavailable');
        },
      }),
    );
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    const inc = (d: Item) => ({ ...d, n: d.n + 1 });
    const first = items.update(doc.id, inc);
    fail = true;
    const batched = [items.update(doc.id, inc), items.update(doc.id, inc)];
    await first.catch(() => {});
    const results = await Promise.allSettled(batched);
    for (const r of results) assert.ok((r as PromiseRejectedResult).reason instanceof StorageError);
    fail = false;
    await items.update(doc.id, inc);
    assert.ok((await items.require(doc.id)).data.n >= 1);
  });

  test('stale rounds retry, and callers out of retries get the conflict', async () => {
    const memory = new MemoryStore();
    const other = itemsOf(memory);
    let docPuts = 0;
    const items = itemsOf(
      intercept(memory, {
        put: async (key) => {
          // put 1: create, put 2: the first round; the batched round then conflicts twice.
          if (key.startsWith('c/items/d/') && [3, 4].includes(++docPuts)) await other.update(doc.id, (d) => ({ ...d, n: d.n + 1000 }));
        },
      }),
    );
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    const inc = (d: Item) => ({ ...d, n: d.n + 1 });
    const first = items.update(doc.id, inc);
    const batched = [items.update(doc.id, inc, { retries: 0 }), items.update(doc.id, inc, { retries: 5 }), items.update(doc.id, inc, { retries: 1 })];
    await first;
    const results = await Promise.allSettled(batched);
    const rejected = results[0] as PromiseRejectedResult;
    assert.ok(rejected.reason instanceof ConflictError && rejected.reason.cause === 'stale');
    assert.equal(results[1]!.status, 'fulfilled');
    assert.equal((results[2] as PromiseRejectedResult).reason.cause, 'stale');
    assert.equal((await items.require(doc.id)).data.n, 1 + 2000 + 1);
  });

  test('updates with ifMatch are not combined and fail fast when stale', async () => {
    const items = itemsOf(new MemoryStore());
    const doc = await items.create({ email: 'a@x.de', n: 0 });
    await items.update(doc.id, (d) => ({ ...d, n: 1 }));
    await assert.rejects(
      items.update(doc.id, (d) => d, { ifMatch: doc.etag }),
      (e: unknown) => e instanceof ConflictError && e.cause === 'stale',
    );
  });

  test('an update issued from within its own round does not wait for that round', async () => {
    const memory = new MemoryStore();
    let nested: Promise<unknown> | undefined;
    let items!: ReturnType<typeof itemsOf>;
    let id = '';
    items = itemsOf(
      intercept(memory, {
        put: async (key) => {
          if (id && key.startsWith('c/items/d/') && !nested) {
            nested = items.update(id, (d) => ({ ...d, n: d.n + 100 }));
            await nested; // would deadlock if it queued behind this round
          }
        },
      }),
    );
    ({ id } = await items.create({ email: 'a@x.de', n: 0 }));
    const inc = (d: Item) => ({ ...d, n: d.n + 1 });
    await Promise.all([items.update(id, inc), items.update(id, inc), items.update(id, inc)]);
    assert.equal((await items.require(id)).data.n, 103);
  });

  test('an invalid id rejects like before', async () => {
    const items = itemsOf(new MemoryStore());
    await assert.rejects(
      items.update('../x', (d) => d),
      ValidationError,
    );
  });
});

suite('Counter', () => {
  test('many writers on several replicas count exactly', async () => {
    const memory = new MemoryStore();
    const replicas = [new Database(memory), new Database(memory), new Database(memory)].map((db) => db.counter('likes', { shards: 4 }));
    await Promise.all(replicas.flatMap((c) => Array.from({ length: 60 }, (_, i) => c.add('post-1', i % 2 ? 2 : -1))));
    assert.equal(await replicas[0]!.value('post-1'), 3 * 30 * 2 - 3 * 30);
    assert.equal(await replicas[1]!.value('other'), 0);
  });

  test('concurrent adds in one process are combined into few writes', async () => {
    const memory = new MemoryStore();
    let puts = 0;
    const db = new Database(intercept(memory, { put: () => void puts++ }));
    const likes = db.counter('likes');
    await Promise.all(Array.from({ length: 100 }, () => likes.add('p')));
    assert.equal(await likes.value('p'), 100);
    assert.ok(puts <= 3, `expected few writes, got ${puts}`);
    puts = 0;
    const alone = likes.add('p');
    await Promise.all([alone, likes.add('p', 5), likes.add('p', -5)]);
    assert.equal(puts, 1);
    assert.equal(await likes.value('p'), 101);
  });

  test('reset deletes all shards; counters are cached per name', async () => {
    const db = new Database(new MemoryStore());
    const views = db.counter('views', { shards: 2 });
    assert.equal(db.counter('views'), views);
    assert.throws(() => db.counter('views', { shards: 3 }), /already defined/);
    for (let i = 0; i < 10; i++) await views.add('a');
    await views.reset('a');
    assert.equal(await views.value('a'), 0);
  });

  test('rejects invalid names, keys, shard counts and increments', async () => {
    const store = new MemoryStore();
    assert.throws(() => new Counter(store, 'Bad Name'), ValidationError);
    assert.throws(() => new Counter(store, 'c', { shards: 0 }), ValidationError);
    assert.throws(() => new Counter(store, 'c', { shards: 1.5 }), ValidationError);
    assert.throws(() => new Counter(store, 'c', { shards: 257 }), ValidationError);
    const c = new Counter(store, 'c');
    await assert.rejects(c.add('a', 0.5), ValidationError);
    await assert.rejects(c.add('a/b'), ValidationError);
    await assert.rejects(c.value('a/b'), ValidationError);
  });

  test('an ambiguous write that landed is not counted twice', async () => {
    const memory = new MemoryStore();
    let failures = 1;
    const store = intercept(memory, {
      put: async (key, body, options) => {
        if (failures-- > 0) {
          await memory.put(key, body, options); // it landed, but the client never heard back
          throw new PreconditionFailedError(key, { ambiguous: true });
        }
      },
    });
    const c = new Counter(store, 'c', { shards: 8 });
    await c.add('k', 7);
    assert.equal(await c.value('k'), 7);
  });

  test('an ambiguous write that did not land is retried on its shard', async () => {
    const memory = new MemoryStore();
    let failures = 2;
    const shards = new Set<string>();
    const store = intercept(memory, {
      put: (key) => {
        shards.add(key);
        if (failures-- > 0) throw new StorageError('timeout', 0, 'Timeout');
      },
    });
    const c = new Counter(store, 'c', { shards: 64 });
    await c.add('k', 3);
    assert.equal(await c.value('k'), 3);
    assert.equal(shards.size, 1);
  });

  test('gives up after its retries and reports other errors at once', async () => {
    const memory = new MemoryStore();
    let mode: 'conflict' | 'denied' | 'ok' = 'conflict';
    let puts = 0;
    const store = intercept(memory, {
      put: (key) => {
        puts++;
        if (mode === 'conflict') throw new PreconditionFailedError(key);
        if (mode === 'denied') throw new StorageError('denied', 403, 'AccessDenied');
      },
    });
    const c = new Counter(store, 'c', { retries: 2 });
    await assert.rejects(c.add('k'), PreconditionFailedError);
    assert.equal(puts, 3);
    mode = 'denied';
    puts = 0;
    await assert.rejects(c.add('k'), StorageError);
    assert.equal(puts, 1);
    mode = 'ok';
    await c.add('k', 2);
    assert.equal(await c.value('k'), 2);
  });
});

type Row = { n: number; s: string };

test('an invalid index value in a combined update round fails only its own caller', async () => {
  const db = new Database(new MemoryStore());
  const items = db.collection<Row>('items', { indexes: { s: (d) => d.s, n: (d) => d.n }, unique: { s: (d) => d.s } });
  const doc = await items.create({ n: 0, s: 'a' });
  const inc = (x: Row) => ({ ...x, n: x.n + 1 });
  const results = await Promise.allSettled([
    items.update(doc.id, inc),
    items.update(doc.id, inc),
    items.update(doc.id, (x) => ({ ...x, s: 'z'.repeat(400) })),
    items.update(doc.id, inc),
  ]);
  assert.deepEqual(
    results.map((r) => r.status),
    ['fulfilled', 'fulfilled', 'rejected', 'fulfilled'],
  );
  assert.ok((results[2] as PromiseRejectedResult).reason instanceof ValidationError);
  const now = await items.require(doc.id);
  assert.equal(now.data.n, 3);
  assert.equal(now.data.s, 'a');
  assert.deepEqual(
    (await Array.fromAsync(items.findBy('n', 3))).map((d) => d.id),
    [doc.id],
  );
});

test('cross-document nested updates do not deadlock', async () => {
  const db = new Database(new MemoryStore());
  const items = db.collection<Row>('items', { indexes: { n: (d) => d.n } });
  const a = await items.create({ n: 0, s: 'a' });
  const b = await items.create({ n: 0, s: 'b' });
  const timeout = AbortSignal.timeout(5000);
  const both = Promise.all([
    // Changes re-run on conflicts, so keep the nested writes idempotent.
    items.update(a.id, async (x) => {
      await items.update(b.id, (y) => ({ ...y, s: 'touched' }));
      return { ...x, n: 10 };
    }),
    items.update(b.id, async (x) => {
      await items.update(a.id, (y) => ({ ...y, s: 'touched' }));
      return { ...x, n: 10 };
    }),
  ]);
  await Promise.race([both, new Promise((_, reject) => timeout.addEventListener('abort', () => reject(new Error('deadlock'))))]);
  for (const { id } of [a, b]) assert.deepEqual((await items.require(id)).data, { n: 10, s: 'touched' });
});

test("each combined change runs in its caller's async context, not the leader's", async () => {
  const db = new Database(new MemoryStore());
  const items = db.collection<Row>('items');
  const doc = await items.create({ n: 0, s: '' });
  const als = new AsyncLocalStorage<string>();
  const seen: (string | undefined)[] = [];
  await Promise.all(
    ['first', 'second', 'third'].map((name) =>
      als.run(name, () =>
        items.update(doc.id, (x) => {
          seen.push(als.getStore());
          return { ...x, s: x.s + name[0] };
        }),
      ),
    ),
  );
  assert.deepEqual(seen.toSorted(), ['first', 'second', 'third']);
  assert.equal((await items.require(doc.id)).data.s.length, 3);
  // The leader's context doesn't leak into later rounds either.
  await als.run('outer', () => items.update(doc.id, (x) => x));
  let late: string | undefined = 'unset';
  await items.update(doc.id, (x) => {
    late = als.getStore();
    return x;
  });
  assert.equal(late, undefined);
});

test('counter add stays exactly-once when many other adds land before an ambiguous retry', async () => {
  const mem = new MemoryStore();
  const other = new Counter(mem, 'c', { shards: 1 });
  let armed = true;
  const store = intercept(mem, {});
  const put = store.put;
  store.put = async (key, body, options) => {
    const result = await put(key, body, options);
    if (armed) {
      armed = false;
      for (let i = 0; i < 17; i++) await other.add('k', 1);
      throw new PreconditionFailedError(key, { ambiguous: true });
    }
    return result;
  };
  await new Counter(store, 'c', { shards: 1 }).add('k', 100);
  assert.equal(await other.value('k'), 117);
});
