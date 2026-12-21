import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Collection, type Doc } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { encodeTuple, type IndexTuple, type IndexValue } from '../src/db/encoding.ts';
import { ConflictError, ValidationError } from '../src/errors.ts';
import { App } from '../src/http/app.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';

const rank = (v: IndexValue) => (v === null ? 0 : v === false ? 1 : v === true ? 2 : typeof v === 'number' ? 3 : 4);
const bytes = new TextEncoder();
function compareValue(a: IndexValue, b: IndexValue): number {
  const r = rank(a) - rank(b);
  if (r !== 0) return r;
  if (typeof a === 'number' && typeof b === 'number') return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a === 'string' && typeof b === 'string') {
    const x = bytes.encode(a);
    const y = bytes.encode(b);
    for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return x[i]! - y[i]!;
    return x.length - y.length;
  }
  return 0;
}
function compareTuple(a: IndexTuple, b: IndexTuple): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const c = compareValue(a[i]!, b[i]!);
    if (c !== 0) return c;
  }
  return a.length - b.length;
}

/** Deterministic PRNG so failures reproduce. */
function rng(seed: number) {
  return () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed / 2 ** 32;
  };
}
const STRINGS = ['', 'a', 'ab', 'abc', 'b', 'a-b', 'é', '日本', '😀', 'z~'];
function randomValue(r: () => number): IndexValue {
  const k = r();
  if (k < 0.08) return null;
  if (k < 0.16) return r() < 0.5;
  if (k < 0.55) return Math.round((r() - 0.5) * 2000) / 8;
  return STRINGS[Math.floor(r() * STRINGS.length)]!;
}

suite('tuple encoding', () => {
  test('byte order equals tuple order, ascending and descending (random tuples)', () => {
    const r = rng(42);
    for (const length of [1, 2, 3]) {
      const tuples = Array.from({ length: 400 }, () => Array.from({ length }, () => randomValue(r)));
      const expected = tuples.toSorted(compareTuple).map((t) => JSON.stringify(t));
      // Keys are `<enc>/<id>`: compare with the separator to be exact about what S3 sorts.
      const asc = tuples.toSorted((a, b) => (`${encodeTuple(a)}/` < `${encodeTuple(b)}/` ? -1 : encodeTuple(a) === encodeTuple(b) ? 0 : 1));
      assert.deepEqual(asc.map((t) => JSON.stringify(t)).map(normalize), expected.map(normalize));
      const desc = tuples.toSorted((a, b) =>
        `${encodeTuple(a, true)}/` < `${encodeTuple(b, true)}/` ? -1 : encodeTuple(a, true) === encodeTuple(b, true) ? 0 : 1,
      );
      assert.deepEqual(
        desc.map((t) => JSON.stringify(t)).map(normalize),
        expected
          .toReversed()
          .map(normalize)
          .toSorted(sameGroupOrder(expected.toReversed().map(normalize))),
      );
    }
  });

  test('a prefix of components is a key prefix of exactly the tuples that start with it', () => {
    const r = rng(7);
    const tuples = Array.from({ length: 300 }, () => [randomValue(r), randomValue(r), randomValue(r)]);
    for (const desc of [false, true]) {
      for (const t of tuples.slice(0, 60)) {
        for (const k of [1, 2]) {
          const prefix = t.slice(0, k);
          const enc = encodeTuple(prefix, desc);
          for (const u of tuples) {
            const starts = compareTuple(u.slice(0, k), prefix) === 0;
            assert.equal(encodeTuple(u, desc).startsWith(enc), starts, `${JSON.stringify(u)} vs prefix ${JSON.stringify(prefix)} (desc ${desc})`);
          }
        }
      }
    }
  });

  test('keys stay within the key alphabet and the length limit', () => {
    assert.match(encodeTuple(['a-b', 1, null, true, '日本']), /^[0-9a-z-]+$/);
    assert.match(encodeTuple(['a-b', 1, null, true, '日本'], true), /^[0-9a-z]+$/);
    assert.throws(() => encodeTuple([]), ValidationError);
    assert.throws(() => encodeTuple(['x'.repeat(200), 'y'.repeat(200)]), /too long/);
    assert.throws(() => encodeTuple([{} as never]), /Cannot index object/);
    assert.throws(() => encodeTuple([['nested'] as never]), /Cannot index an array/);
    assert.throws(() => encodeTuple([Number.NaN]), ValidationError);
  });
});

// -0 and 0 encode the same; JSON.stringify keeps them apart.
const normalize = (s: string) => s.replaceAll('-0,', '0,').replaceAll('-0]', '0]');
/** Equal tuples are interchangeable: sort runs of equal JSON the same way on both sides. */
const sameGroupOrder = (reference: string[]) => (a: string, b: string) => reference.indexOf(a) - reference.indexOf(b);

interface Order {
  customer: string;
  total: number;
  status: string;
  tags: string[];
}

function orders(store = new MemoryStore()) {
  const db = new Database(store, { logger: silentLogger });
  const col = db.collection<Order>('orders', {
    indexes: {
      by_customer: { fields: (o) => [o.customer, o.total], desc: true },
      by_tag: { fields: (o) => o.tags.map((t) => [t, o.status]) },
      status: (o) => o.status,
    },
  });
  return { db, col, store };
}

const ids = (docs: Doc<Order>[]) => docs.map((d) => d.id);
const sortedIds = (docs: Doc<Order>[]) => ids(docs).toSorted();

async function workload(col: Collection<Order>, seed: number, n = 120) {
  const r = rng(seed);
  const live = new Map<string, Order>();
  const pick = <T>(xs: readonly T[]) => xs[Math.floor(r() * xs.length)]!;
  for (let i = 0; i < n; i++) {
    const op = r();
    if (op < 0.6 || live.size < 5) {
      const data: Order = {
        customer: pick(['c1', 'c2', 'c3']),
        total: Math.floor(r() * 20),
        status: pick(['open', 'paid']),
        tags: r() < 0.5 ? ['a', 'b'] : ['b'],
      };
      const doc = await col.create(data);
      live.set(doc.id, data);
    } else if (op < 0.85) {
      const id = pick([...live.keys()]);
      const data = { ...live.get(id)!, total: Math.floor(r() * 20), customer: pick(['c1', 'c2', 'c3']) };
      await col.replace(id, data);
      live.set(id, data);
    } else {
      const id = pick([...live.keys()]);
      await col.delete(id);
      live.delete(id);
    }
  }
  return live;
}

suite('compound indexes and where', () => {
  for (const packed of [false, true]) {
    test(`queries match an in-memory model (${packed ? 'packed, bulk' : 'per-document reads'})`, async () => {
      const { col } = orders();
      const live = await workload(col, packed ? 11 : 12);
      if (packed) {
        await col.pack();
        const [first] = [...live.keys()];
        const changed = { ...live.get(first!)!, total: 99, customer: 'c1' };
        await col.replace(first!, changed);
        live.set(first!, changed);
      }
      const bulk = packed;
      const model = [...live].map(([id, data]) => ({ id, data }));
      const byTotalThenId = (a: { id: string; data: Order }, b: { id: string; data: Order }) => a.data.total - b.data.total || (a.id < b.id ? -1 : 1);

      for (const customer of ['c1', 'c2', 'c3']) {
        const all = await Array.fromAsync(col.findBy('by_customer', [customer], { bulk }));
        assert.deepEqual(
          sortedIds(all),
          model
            .filter((m) => m.data.customer === customer)
            .map((m) => m.id)
            .toSorted(),
        );
        assert.deepEqual(
          all.map((d) => d.data.total),
          all.map((d) => d.data.total).toSorted((a, b) => a - b),
          'prefix results come in tuple order',
        );
        assert.equal(await col.count('by_customer', [customer]), all.length);
        assert.deepEqual(sortedIds(await Array.fromAsync(col.findBy('by_customer', customer))), sortedIds(all), 'a scalar is a one-component prefix');
        const exact = await Array.fromAsync(col.findBy('by_customer', [customer, 7], { bulk }));
        assert.deepEqual(
          sortedIds(exact),
          model
            .filter((m) => m.data.customer === customer && m.data.total === 7)
            .map((m) => m.id)
            .toSorted(),
        );
      }

      const bounds: { gt?: number; gte?: number; lt?: number; lte?: number }[] = [
        {},
        { gte: 5 },
        { gt: 5 },
        { lt: 12 },
        { lte: 12 },
        { gte: 3, lt: 9 },
        { gt: 3, lte: 9 },
        { gte: 7, lte: 7 },
      ];
      for (const b of bounds) {
        const inBounds = (t: number) =>
          (b.gt === undefined || t > b.gt) && (b.gte === undefined || t >= b.gte) && (b.lt === undefined || t < b.lt) && (b.lte === undefined || t <= b.lte);
        const expected = model.filter((m) => m.data.customer === 'c1' && inBounds(m.data.total)).toSorted(byTotalThenId);
        const asc = await Array.fromAsync(col.range('by_customer', { prefix: ['c1'], ...b, bulk }));
        assert.deepEqual(
          asc.map((d) => d.data.total),
          expected.map((m) => m.data.total),
          `asc ${JSON.stringify(b)}`,
        );
        assert.deepEqual(sortedIds(asc), expected.map((m) => m.id).toSorted());
        const desc = await Array.fromAsync(col.range('by_customer', { prefix: ['c1'], ...b, order: 'desc', bulk }));
        assert.deepEqual(
          desc.map((d) => d.data.total),
          expected.map((m) => m.data.total).toReversed(),
          `desc ${JSON.stringify(b)}`,
        );
        assert.equal(await col.count('by_customer', { range: { prefix: ['c1'], ...b } }), expected.length);
        const candidates = await Array.fromAsync(col.rangeCandidateIds('by_customer', { prefix: ['c1'], ...b }));
        for (const m of expected) assert.ok(candidates.includes(m.id), 'candidates are a superset');
        const top3 = await Array.fromAsync(col.range('by_customer', { prefix: ['c1'], ...b, order: 'desc', limit: 3, bulk }));
        assert.deepEqual(
          top3.map((d) => d.data.total),
          expected
            .map((m) => m.data.total)
            .toReversed()
            .slice(0, 3),
        );
      }

      const firstComponent = await Array.fromAsync(col.range('by_customer', { gte: 'c2', bulk }));
      assert.deepEqual(
        sortedIds(firstComponent),
        model
          .filter((m) => m.data.customer >= 'c2')
          .map((m) => m.id)
          .toSorted(),
      );

      const tagB = await Array.fromAsync(col.findBy('by_tag', ['b'], { bulk }));
      assert.deepEqual(sortedIds(tagB), model.map((m) => m.id).toSorted());
      const tagAOpen = await Array.fromAsync(col.findBy('by_tag', ['a', 'open'], { bulk }));
      assert.deepEqual(
        sortedIds(tagAOpen),
        model
          .filter((m) => m.data.tags.includes('a') && m.data.status === 'open')
          .map((m) => m.id)
          .toSorted(),
      );
      assert.deepEqual((await Array.fromAsync(col.candidateIds('by_tag', ['a', 'open']))).toSorted(), ids(tagAOpen).toSorted());

      const big = (o: Order) => o.total >= 10;
      const scanned = await Array.fromAsync(col.scan({ where: big, bulk }));
      assert.deepEqual(
        ids(scanned),
        model
          .filter((m) => big(m.data))
          .map((m) => m.id)
          .toSorted(),
      );
      const firstTwo = await Array.fromAsync(col.scan({ where: big, limit: 2, bulk }));
      assert.deepEqual(ids(firstTwo), ids(scanned).slice(0, 2));
      const paidBig = await Array.fromAsync(col.findBy('status', 'paid', { where: big, limit: 1000, bulk }));
      assert.deepEqual(
        sortedIds(paidBig),
        model
          .filter((m) => m.data.status === 'paid' && big(m.data))
          .map((m) => m.id)
          .toSorted(),
      );
      const one = await Array.fromAsync(col.findBy('status', 'paid', { where: big, limit: 1, bulk }));
      assert.equal(one.length, Math.min(1, paidBig.length));
      assert.equal(await col.count({ where: big }), scanned.length);
      assert.equal(await col.count('status', 'paid', { where: big }), paidBig.length);
      assert.equal(
        await col.count('by_customer', { range: { prefix: ['c1'], where: big } }),
        model.filter((m) => m.data.customer === 'c1' && big(m.data)).length,
      );
      assert.equal(
        await col.count('by_customer', { range: { prefix: ['c1'] } }, { where: big }),
        model.filter((m) => m.data.customer === 'c1' && big(m.data)).length,
      );
      const found = await col.findOne('by_customer', ['c1'], { where: big });
      assert.equal(found?.id, model.filter((m) => m.data.customer === 'c1' && big(m.data)).toSorted(byTotalThenId)[0]?.id);
      assert.deepEqual(await Array.fromAsync(col.findBy('status', 'paid', { where: () => false, limit: 1 })), []);
    });
  }

  test('validation errors', async () => {
    const { col, db } = orders();
    await assert.rejects(async () => Array.fromAsync(col.findBy('status', ['paid'])), /not compound/);
    await assert.rejects(async () => Array.fromAsync(col.range('status', { prefix: ['x'] })), /not compound/);
    await assert.rejects(async () => Array.fromAsync(col.findBy('by_customer', [{} as never])), ValidationError);
    await assert.rejects(async () => Array.fromAsync(col.range('by_tag', { prefix: ['a'], order: 'desc' })), /desc: true/);
    const bad = db.collection<{ x: unknown }>('bad', { indexes: { pair: { fields: (d) => d.x as never } } });
    await assert.rejects(bad.create({ x: 'scalar' }), /must return a tuple/);
    await assert.rejects(bad.create({ x: [{ deep: 1 }] }), /Cannot index object/);
    await assert.rejects(bad.create({ x: ['a'.repeat(300)] }), /too long/);
    const none = await bad.create({ x: [] });
    assert.equal(await bad.count('pair', ['a']), 0);
    assert.ok(none.id);
    assert.throws(() => db.collection('broken', { indexes: { p: { fields: 'nope' as never } } }), /must be a function/);
  });

  test('compound unique constraints', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const users = db.collection<{ tenant: string; email: string }>('users', { unique: { email: (u) => [u.tenant, u.email] } });
    const a = await users.create({ tenant: 't1', email: 'x@example.com' });
    await users.create({ tenant: 't2', email: 'x@example.com' });
    await assert.rejects(users.create({ tenant: 't1', email: 'x@example.com' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique');
    const b = await users.create({ tenant: 't1', email: 'y@example.com' });
    await assert.rejects(users.replace(b.id, { tenant: 't1', email: 'x@example.com' }), ConflictError);
    await users.delete(a.id);
    await users.replace(b.id, { tenant: 't1', email: 'x@example.com' });
  });

  test('reindex fills a newly added compound index; transactions keep it exact', async () => {
    const store = new MemoryStore();
    const before = new Database(store, { logger: silentLogger }).collection<Order>('orders');
    for (let i = 0; i < 30; i++) await before.create({ customer: `c${i % 3}`, total: i, status: 'open', tags: [] });
    const { col, db } = orders(store);
    assert.equal(await col.count('by_customer', ['c1']), 0, 'not indexed yet');
    const { documents } = await col.reindex();
    assert.equal(documents, 30);
    const c1 = await Array.fromAsync(col.range('by_customer', { prefix: ['c1'], gte: 10, order: 'desc' }));
    assert.deepEqual(
      c1.map((d) => d.data.total),
      [28, 25, 22, 19, 16, 13, 10],
    );

    const [x, y] = c1;
    await db.transaction(async (tx) => {
      await tx.replace(col, x!.id, { ...x!.data, customer: 'c2' });
      await tx.replace(col, y!.id, { ...y!.data, total: 1 });
    });
    const after = await Array.fromAsync(col.range('by_customer', { prefix: ['c1'], gte: 10, order: 'desc' }));
    assert.deepEqual(
      after.map((d) => d.data.total),
      [22, 19, 16, 13, 10],
    );
    assert.ok((await Array.fromAsync(col.findBy('by_customer', ['c2', 28]))).some((d) => d.id === x!.id));
    assert.ok((await Array.fromAsync(col.findBy('by_customer', ['c1', 1]))).some((d) => d.id === y!.id));
  });
});

test('REST lookups take a JSON tuple prefix for compound indexes', async () => {
  const { App } = await import('../src/http/app.ts');
  const { col, db } = orders();
  await col.create({ customer: 'c1', total: 5, status: 'open', tags: [] });
  await col.create({ customer: 'c1', total: 9, status: 'open', tags: [] });
  await col.create({ customer: 'c2', total: 5, status: 'open', tags: [] });
  const app = new App(db).resource('/orders', col);
  const get = async (query: string) => (await (await app.fetch(new Request(`http://x/orders?${query}`))).json()) as { items: { data: Order }[] };
  assert.equal((await get(`by=by_customer&value=${encodeURIComponent('["c1"]')}`)).items.length, 2);
  assert.deepEqual(
    (await get(`by=by_customer&value=${encodeURIComponent('["c1",9]')}`)).items.map((i) => i.data.total),
    [9],
  );
  assert.equal((await get('by=status&value=open')).items.length, 3);
  assert.equal((await get(`by=status&value=${encodeURIComponent('["open"]')}`)).items.length, 0);
});

type Item = { tags: string[]; n: number; c?: string };

type Row = { n: number; s: string };

test('REST ?value= is a tuple only for compound indexes', async () => {
  const db = new Database(new MemoryStore());
  type Tag = { label: string; tenant: string };
  const tags = db.collection<Tag>('tags', {
    indexes: { label: (t) => t.label, by_tenant: { fields: (t) => [t.tenant, t.label] } },
  });
  await tags.create({ label: '["a","b"]', tenant: 't1' });
  await tags.create({ label: 'x', tenant: 't1' });
  const app = new App(db).resource('/tags', tags);
  const get = async (q: string) => ((await (await app.fetch(new Request(`http://t/tags?${q}`))).json()) as { items: { data: Tag }[] }).items;
  const literal = await get(`by=label&value=${encodeURIComponent('["a","b"]')}`);
  assert.deepEqual(
    literal.map((d) => d.data.label),
    ['["a","b"]'],
  );
  const tuple = await get(`by=by_tenant&value=${encodeURIComponent('["t1","x"]')}`);
  assert.deepEqual(
    tuple.map((d) => d.data.label),
    ['x'],
  );
  const prefix = await get(`by=by_tenant&value=${encodeURIComponent('["t1"]')}`);
  assert.equal(prefix.length, 2);
});

test('count() with a range where and an option where needs both', async () => {
  const db = new Database(new MemoryStore());
  const items = db.collection<Row>('items', { indexes: { n: (d) => d.n } });
  for (let n = 0; n < 10; n++) await items.create({ n, s: n % 2 ? 'odd' : 'even' });
  const count = await items.count('n', { range: { gte: 2, where: (d) => d.s === 'even' } }, { where: (d) => d.n < 7 });
  assert.equal(count, 3);
  assert.equal(await items.count('n', { range: { gte: 2, where: (d) => d.s === 'even' } }), 4);
  assert.equal(await items.count('n', { range: { gte: 2 } }, { where: (d) => d.n < 7 }), 5);
});

test('compound index arity is enforced on writes and queries', async () => {
  const db = new Database(new MemoryStore());
  type Ev = { a: string; b?: string };
  const events = db.collection<Ev>('events', {
    indexes: { ab: { fields: (e) => (e.b === undefined ? [e.a] : [e.a, e.b]), arity: 2 } },
  });
  await events.create({ a: 'x', b: '1' });
  await assert.rejects(events.create({ a: 'x' }), ValidationError);
  const doc = await events.create({ a: 'x', b: '2' });
  await assert.rejects(
    events.update(doc.id, () => ({ a: 'x' })),
    ValidationError,
  );
  assert.equal((await events.require(doc.id)).data.b, '2');
  assert.equal(await events.count('ab', ['x']), 2);
  assert.throws(() => events.findBy('ab', ['x', '1', 'z']), ValidationError);
  assert.throws(() => events.range('ab', { prefix: ['x', '1'], gte: 'a' }), ValidationError);
  assert.equal((await Array.fromAsync(events.range('ab', { prefix: ['x'], gte: '2' }))).length, 1);
  assert.throws(() => db.collection<Ev>('bad', { indexes: { ab: { fields: (e) => [e.a], arity: 0 } } }), ValidationError);

  const loose = db.collection<Ev>('loose', { indexes: { ab: { fields: (e) => (e.b === undefined ? [e.a] : [e.a, e.b]) } } });
  await loose.create({ a: 'x' });
  await loose.create({ a: 'x', b: '1' });
  assert.equal(await loose.count('ab', ['x']), 2);
});

test('tuples of one document must have the same length, even without arity', async () => {
  const items = new Collection<Item>(
    new MemoryStore(),
    'items',
    {
      indexes: {
        t: {
          fields: (i) => i.tags.map((t) => (t === 'short' ? [t] : [t, i.n])),
        },
      },
    },
    silentLogger,
  );
  await items.create({ tags: ['a', 'b'], n: 1 });
  await items.create({ tags: ['short'], n: 1 });
  await assert.rejects(items.create({ tags: ['a', 'short'], n: 1 }), (e) => e instanceof ValidationError && /same length, got 2 and 1/.test(e.message));
  assert.equal(await items.count(), 2);
});
