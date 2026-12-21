import assert from 'node:assert/strict';
import { afterEach, beforeEach, suite, test } from 'node:test';
import { Collection, type Doc } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { PACK_GRACE_SECONDS, type PackManifest, PackView, segmentCache } from '../src/db/pack.ts';
import { aggregate, join } from '../src/db/report.ts';
import { ConflictError, StorageError, ValidationError } from '../src/errors.ts';
import { ulid } from '../src/ids.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { Clock } from '../src/time.ts';
import { boom, intercept, sleep, text } from './helpers.ts';

interface Item {
  n: number;
  tag: string;
  tags: string[];
}

const decode = (body: Uint8Array) => new TextDecoder().decode(body);
const collect = async <T>(it: AsyncIterable<T>): Promise<T[]> => Array.fromAsync(it);
const plain = <T>(docs: Doc<T>[]) => docs.map((d) => ({ ...d }));

/** Counts GETs of documents (`/d/` keys) and LIST requests going to the store. */
function counting(store: ObjectStore) {
  const counts = { docGets: 0, gets: 0, lists: 0 };
  const wrapped = intercept(store, {
    get: (key) => {
      counts.gets++;
      if (key.includes('/d/')) counts.docGets++;
    },
    list: () => void counts.lists++,
  });
  if (store.clock) Object.defineProperty(wrapped, 'clock', { value: store.clock, enumerable: true });
  return { store: wrapped, counts, reset: () => Object.assign(counts, { docGets: 0, gets: 0, lists: 0 }) };
}

suite('packs: bulk reads', () => {
  let memory: MemoryStore;
  let counter: ReturnType<typeof counting>;
  let db: Database;
  let items: Collection<Item>;
  const time = { ms: Date.now() };

  const define = () =>
    db.collection<Item>('items', {
      indexes: { n: { by: (i) => i.n, desc: true }, tag: (i) => i.tag, tags: (i) => i.tags },
    });

  beforeEach(async () => {
    segmentCache.clear();
    time.ms = Date.now();
    memory = new MemoryStore({ clock: new Clock(() => time.ms) });
    counter = counting(memory);
    db = new Database(counter.store);
    items = define();
  });

  const seed = async (count: number, tag = (i: number) => (i % 3 === 0 ? 'a' : 'b')) => {
    for (let i = 0; i < count; i++) {
      await items.create({ n: i, tag: tag(i), tags: [`t${i % 5}`, 'all'] }, { id: `doc-${String(i).padStart(5, '0')}` });
    }
  };

  /** Both read paths must agree on everything a caller can observe. */
  const assertEquivalent = async () => {
    assert.deepEqual(plain(await collect(items.scan({ bulk: true }))), plain(await collect(items.scan({ bulk: false }))));
    for (const value of ['a', 'b', 'zzz']) {
      assert.deepEqual(plain(await collect(items.findBy('tag', value, { bulk: true }))), plain(await collect(items.findBy('tag', value, { bulk: false }))));
    }
    assert.deepEqual(plain(await collect(items.findBy('tags', 'all', { bulk: true }))), plain(await collect(items.findBy('tags', 'all', { bulk: false }))));
    for (const order of ['asc', 'desc'] as const) {
      const q = { gte: 10, lt: 200, order };
      assert.deepEqual(plain(await collect(items.range('n', { ...q, bulk: true }))), plain(await collect(items.range('n', { ...q, bulk: false }))));
      assert.deepEqual(
        plain(await collect(items.range('n', { order, limit: 7, bulk: true }))),
        plain(await collect(items.range('n', { order, limit: 7, bulk: false }))),
      );
    }
    assert.deepEqual(
      plain(await collect(items.scan({ after: 'doc-00042', limit: 30, bulk: true }))),
      plain(await collect(items.scan({ after: 'doc-00042', limit: 30, bulk: false }))),
    );
  };

  test('an unchanged collection scans without a single document GET', async () => {
    await seed(300);
    const stats = await items.pack({ segmentDocs: 64 });
    assert.equal(stats.documents, 300);
    assert.equal(stats.fetched, 300);
    assert.equal(stats.segments, 5);
    segmentCache.clear();
    counter.reset();
    const docs = await collect(items.scan());
    assert.equal(docs.length, 300);
    assert.equal(counter.counts.docGets, 0);
    assert.equal(counter.counts.gets, 5);
    assert.ok(counter.counts.lists <= 6, `lists ${counter.counts.lists}`);
    assert.deepEqual(plain(docs), plain(await collect(items.scan({ bulk: false }))));
  });

  test('changes after the pack are read individually and results stay exact', async () => {
    await seed(300);
    await items.pack({ segmentDocs: 64 });
    await items.update('doc-00005', (d) => ({ ...d, n: 1000, tag: 'c' }));
    await items.update('doc-00006', (d) => ({ ...d, tags: ['moved'] }));
    await items.delete('doc-00007');
    await items.create({ n: 5000, tag: 'a', tags: ['all'] }, { id: 'doc-00003x' });
    await items.create({ n: 5001, tag: 'a', tags: ['all'] }, { id: 'zzz-last' });
    counter.reset();
    const docs = await collect(items.scan());
    assert.equal(docs.length, 301);
    assert.equal(docs.find((d) => d.id === 'doc-00005')!.data.tag, 'c');
    assert.ok(!docs.some((d) => d.id === 'doc-00007'));
    assert.equal(counter.counts.docGets, 5);
    await assertEquivalent();
  });

  test('documents held by an undecided transaction read as before it, in both paths', async () => {
    await seed(20);
    await items.pack();
    const key = 'c/items/d/doc-00002.json';
    const prev = decode((await memory.get(key))!.body);
    const next = JSON.stringify({ ...JSON.parse(prev), version: 2, data: { n: 99, tag: 'z', tags: [] } });
    await memory.put('_tx/T1.json', JSON.stringify({ status: 'pending', at: '2026-12-21T10:00:00.000Z', expires: '2999-01-01T00:00:00.000Z', docs: [key] }));
    await memory.put(key, JSON.stringify({ pending: { tx: 'T1', prev, next } }));
    const docs = await collect(items.scan({ bulk: true }));
    assert.equal(docs.find((d) => d.id === 'doc-00002')!.data.n, 2);
    await assertEquivalent();
    const stats = await items.pack();
    assert.equal(stats.documents, 19);
    await assertEquivalent();
  });

  test('big index queries switch to the pack on their own; small ones keep per-document reads', async () => {
    await seed(900, (i) => (i < 600 ? 'a' : 'b'));
    await items.pack({ segmentDocs: 200 });
    counter.reset();
    const big = await collect(items.findBy('tag', 'a'));
    assert.equal(big.length, 600);
    assert.equal(counter.counts.docGets, 0);
    counter.reset();
    const small = await collect(items.findBy('tag', 'a', { limit: 10 }));
    assert.equal(small.length, 10);
    assert.equal(counter.counts.docGets, 10);
    counter.reset();
    assert.equal((await collect(items.range('n', { gte: 0, lt: 100 }))).length, 100);
    assert.equal(counter.counts.docGets, 100);
    counter.reset();
    assert.equal(await items.count('tag', 'a'), 600);
    assert.equal(counter.counts.docGets, 0);
  });

  test('index changes after the pack: hits are checked against the listed version', async () => {
    await seed(400, () => 'a');
    await items.pack({ segmentDocs: 100 });
    for (let i = 0; i < 50; i++) await items.update(`doc-${String(i).padStart(5, '0')}`, (d) => ({ ...d, tag: 'b' }));
    assert.equal(await items.count('tag', 'a'), 350);
    assert.equal(await items.count('tag', 'b'), 50);
    await assertEquivalent();
  });

  test('random workload: bulk and per-document reads always agree', async () => {
    await seed(250);
    let rnd = 42;
    const next = () => {
      rnd = (rnd * 1103515245 + 12345) % 2 ** 31;
      return rnd / 2 ** 31;
    };
    for (let round = 0; round < 4; round++) {
      await items.pack({ segmentDocs: 40 });
      for (let k = 0; k < 40; k++) {
        const id = `doc-${String(Math.floor(next() * 260)).padStart(5, '0')}`;
        const roll = next();
        const doc = await items.get(id);
        if (!doc) await items.create({ n: Math.floor(next() * 300), tag: 'a', tags: ['all'] }, { id });
        else if (roll < 0.3) await items.delete(id);
        else await items.update(id, (d) => ({ ...d, n: Math.floor(next() * 300), tag: next() < 0.5 ? 'a' : 'b' }));
      }
      await assertEquivalent();
    }
  });

  test('incremental packs read only changed documents and upload only changed segments', async () => {
    await seed(300);
    await items.pack({ segmentDocs: 50 });
    const again = await items.pack({ segmentDocs: 50 });
    assert.deepEqual({ ...again }, { documents: 300, reused: 300, fetched: 0, segments: 6, written: 0, deleted: 0 });
    await items.update('doc-00120', (d) => ({ ...d, n: -1 }));
    const third = await items.pack({ segmentDocs: 50 });
    assert.equal(third.fetched, 1);
    assert.equal(third.written, 1);
    const manifest = JSON.parse(decode((await memory.get('c/items/p/current.json'))!.body)) as PackManifest;
    assert.equal(manifest.retired.length, 1);
  });

  test('new documents at the end form new segments; deletions merge small ones', async () => {
    await seed(100);
    await items.pack({ segmentDocs: 40 });
    for (let i = 100; i < 190; i++) await items.create({ n: i, tag: 'a', tags: [] }, { id: `doc-${String(i).padStart(5, '0')}` });
    const grown = await items.pack({ segmentDocs: 40 });
    assert.equal(grown.documents, 190);
    assert.ok(grown.written <= 4, `written ${grown.written}`);
    for (let i = 0; i < 40; i++) await items.delete(`doc-${String(i).padStart(5, '0')}`);
    const shrunk = await items.pack({ segmentDocs: 40 });
    assert.equal(shrunk.documents, 150);
    await assertEquivalent();
  });

  test('retired segments are deleted after the grace period; orphans after twice that', async () => {
    await seed(100);
    await items.pack({ segmentDocs: 50 });
    await items.update('doc-00001', (d) => ({ ...d, n: -1 }));
    await items.pack({ segmentDocs: 50 });
    await memory.put('c/items/p/s/orphan', 'x');
    const segments = async () => (await collect(listAll(memory, { prefix: 'c/items/p/s/' }))).length;
    assert.equal(await segments(), 4);
    assert.equal((await items.pack({ segmentDocs: 50 })).deleted, 0);
    time.ms += (PACK_GRACE_SECONDS + 1) * 1000;
    assert.equal((await items.pack({ segmentDocs: 50 })).deleted, 1);
    assert.equal(await segments(), 3);
    time.ms += PACK_GRACE_SECONDS * 1000;
    assert.equal((await items.pack({ segmentDocs: 50 })).deleted, 1);
    assert.equal(await segments(), 2);
    await assertEquivalent();
  });

  test('a deleted segment makes readers fall back to GETs', async () => {
    await seed(120);
    await items.pack({ segmentDocs: 50 });
    segmentCache.clear();
    const manifest = JSON.parse(decode((await memory.get('c/items/p/current.json'))!.body)) as PackManifest;
    await memory.delete(manifest.segments[1]!.key);
    counter.reset();
    assert.equal((await collect(items.scan())).length, 120);
    assert.equal(counter.counts.docGets, 50);
    await assertEquivalent();
  });

  test('a backend whose LIST ETags differ from GET ETags gets an empty pack, and reads stay correct', async () => {
    const odd: ObjectStore = Object.assign(Object.create(null), counter.store, {
      list: async (options: Parameters<ObjectStore['list']>[0]) => {
        const page = await counter.store.list(options);
        return { ...page, objects: page.objects.map((o) => ({ ...o, etag: `"other-${o.etag}"` })) };
      },
    });
    const oddDb = new Database(odd);
    const c = oddDb.collection<Item>('items', { indexes: { tag: (i) => i.tag } });
    for (let i = 0; i < 30; i++) await c.create({ n: i, tag: 'a', tags: [] });
    const stats = await c.pack();
    assert.equal(stats.documents, 0);
    assert.equal((await collect(c.scan({ bulk: true }))).length, 30);
    assert.equal(await c.count('tag', 'a'), 30);
  });

  test('concurrent packs: exactly one wins, the other gets ConflictError', async () => {
    await seed(50);
    const results = await Promise.allSettled([items.pack(), items.pack()]);
    assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
    const failed = results.find((r) => r.status === 'rejected')!;
    assert.ok(failed.status === 'rejected' && failed.reason instanceof ConflictError);
    await assertEquivalent();
  });

  test('dropPack removes everything; reindex and old readers ignore pack keys', async () => {
    await seed(60);
    await items.pack();
    await items.reindex();
    assert.ok((await collect(listAll(memory, { prefix: 'c/items/p/' }))).length >= 2);
    await assertEquivalent();
    await items.dropPack();
    assert.equal((await collect(listAll(memory, { prefix: 'c/items/p/' }))).length, 0);
    assert.equal((await collect(items.scan({ bulk: true }))).length, 60);
  });

  test('db.pack() packs every collection in the bucket, defined here or not', async () => {
    await seed(10);
    await new Database(counter.store).collection('other').create({ x: 1 });
    assert.deepEqual(await db.collectionNames(), ['items', 'other']);
    const result = await db.pack();
    assert.deepEqual(Object.keys(result).sort(), ['items', 'other']);
    assert.equal(result.other!.documents, 1);
    // a concurrent pack of the same collection is skipped, not fatal
    const slow = new Database(
      intercept(counter.store, {
        put: async (key) => {
          if (key === 'c/items/p/current.json') await items.pack();
        },
      }),
    );
    const skipped = await slow.pack();
    assert.ok(!('items' in skipped));
  });
});

suite('reporting', () => {
  interface Order {
    customer: string;
    status: string;
    total?: number;
  }
  let db: Database;
  let orders: Collection<Order>;
  let customers: Collection<{ name: string }>;

  beforeEach(async () => {
    db = new Database(new MemoryStore());
    orders = db.collection<Order>('orders', { indexes: { status: (o) => o.status } });
    customers = db.collection<{ name: string }>('customers');
    await customers.create({ name: 'Ada' }, { id: 'ada' });
    await customers.create({ name: 'Bob' }, { id: 'bob' });
    await orders.create({ customer: 'ada', status: 'paid', total: 10 });
    await orders.create({ customer: 'ada', status: 'paid', total: 30 });
    await orders.create({ customer: 'bob', status: 'open', total: 5 });
    await orders.create({ customer: 'eve', status: 'open' });
  });

  test('count', async () => {
    assert.equal(await orders.count(), 4);
    assert.equal(await orders.count('status', 'paid'), 2);
    assert.equal(await orders.count('status', { range: { gte: 'o', lt: 'p' } }), 2);
    await assert.rejects(orders.count('status'), ValidationError);
  });

  test('getMany keeps order, repeats and gaps', async () => {
    const docs = await collect(orders.scan());
    const many = await orders.getMany([docs[1]!.id, 'missing', docs[0]!.id, docs[1]!.id]);
    assert.deepEqual(
      many.map((d) => d?.id ?? null),
      [docs[1]!.id, null, docs[0]!.id, docs[1]!.id],
    );
  });

  test('aggregate per group, over all documents or a query', async () => {
    const groups = await orders.aggregate({ groupBy: (o) => o.status, values: { total: (o) => o.total } });
    assert.deepEqual(groups, [
      { key: 'paid', count: 2, values: { total: { count: 2, sum: 40, min: 10, max: 30, avg: 20 } } },
      { key: 'open', count: 2, values: { total: { count: 1, sum: 5, min: 5, max: 5, avg: 5 } } },
    ]);
    const paid = await orders.aggregate({ source: orders.findBy('status', 'paid') });
    assert.deepEqual(paid, [{ key: undefined, count: 2, values: {} }]);
    assert.deepEqual(await aggregate(orders.findBy('status', 'none')), []);
  });

  test('join pairs documents with referenced ones, reading each once', async () => {
    let reads = 0;
    const counted = db.collection<{ name: string }>('customers');
    const original = counted.getMany.bind(counted);
    counted.getMany = async (ids) => {
      reads += ids.length;
      return original(ids);
    };
    const pairs = await collect(join(orders.scan(), counted, (o) => o.customer, { batch: 2 }));
    assert.deepEqual(
      pairs.map(([o, c]) => [o.data.customer, c?.data.name ?? null]),
      [
        ['ada', 'Ada'],
        ['ada', 'Ada'],
        ['bob', 'Bob'],
        ['eve', null],
      ],
    );
    assert.equal(reads, 3);
    const noKey = await collect(join(orders.scan(), customers, () => undefined));
    assert.ok(noKey.every(([, c]) => c === null));
  });

  test('export streams NDJSON, one document per line', async () => {
    for (let i = 0; i < 600; i++) await orders.create({ customer: 'x', status: 'bulk' });
    const text = await new Response(orders.export()).text();
    const lines = text.trimEnd().split('\n');
    assert.equal(lines.length, 604);
    assert.ok(text.endsWith('\n'));
    assert.equal((JSON.parse(lines[0]!) as Doc<Order>).data.customer, 'ada');
    const partial = orders.export(orders.findBy('status', 'paid')).getReader();
    const first = await partial.read();
    assert.equal(decode(first.value!).trimEnd().split('\n').length, 2);
    await partial.cancel();
  });
});

const resetSegments = () => {
  segmentCache.maxBytes = 64 * 1024 ** 2;
  segmentCache.clear();
};

test('rebuilding a pack drops the replaced segments from the segment cache', async () => {
  segmentCache.clear();
  const items = new Collection<{ n: number; pad: string }>(new MemoryStore(), 'items', {}, silentLogger);
  const ids: string[] = [];
  for (let i = 0; i < 300; i++) ids.push((await items.create({ n: i, pad: 'x'.repeat(200) })).id);
  await items.pack({ segmentBytes: 16 * 1024 });
  const first = segmentCache.bytes;
  assert.ok(first > 0);
  for (let round = 0; round < 5; round++) {
    for (const id of ids) await items.update(id, (d) => ({ ...d, n: d.n + 1 }));
    await items.pack({ segmentBytes: 16 * 1024 });
  }
  assert.ok(segmentCache.bytes <= first * 1.2, `cache holds ${segmentCache.bytes} bytes after 5 rebuilds (one pack: ${first})`);
  await items.dropPack();
  assert.equal(segmentCache.bytes, 0);
});

suite('bulk reads with bounded memory', () => {
  afterEach(resetSegments);

  const docs = 'c/x/d/';
  const manifestOf = (ids: string[]): PackManifest => ({
    pack: 'p',
    createdAt: '2026-01-01T00:00:00Z',
    count: 1,
    segments: [{ key: 'c/x/p/s/one', first: ids[0]!, last: ids[0]!, count: 1, bytes: 1 }],
    retired: [],
  });

  test('a large unpacked tail is listed in time slices, at most a bounded number of entries ahead', async () => {
    const memory = new MemoryStore();
    const base = Date.now() - 3_600_000;
    const ids = Array.from({ length: 12_000 }, (_, i) => ulid(base + i * 250));
    await Promise.all(ids.map((id) => memory.put(`${docs}${id}.json`, '{}')));
    let listed = 0;
    const startAfters = new Set<string | undefined>();
    const store = intercept(memory, { list: (o) => void startAfters.add(o?.startAfter) });
    const counted: ObjectStore = {
      ...store,
      list: async (o) => {
        const page = await store.list(o);
        listed += page.objects.length;
        return page;
      },
    };
    const view = new PackView(counted, docs, manifestOf(ids));
    const iterator = view.listed(undefined);
    await iterator.next();
    await sleep(50);
    // 8 ranges may each buffer 5000 entries plus one page in flight; never the whole 12 000 in one range.
    assert.ok(startAfters.size > 2, `tail split into slices (${startAfters.size} listings)`);
    const all = [{ id: ids[0]! }, ...(await Array.fromAsync({ [Symbol.asyncIterator]: () => iterator }))].map((e) => e.id);
    assert.deepEqual(
      all,
      [...ids].sort((a, b) => (`${a}.json` < `${b}.json` ? -1 : 1)),
    );
    assert.ok(listed >= ids.length);

    // One range alone (non-ULID ids: no slices) stops listing ahead once its buffer is full.
    const memory2 = new MemoryStore();
    const plainIds = Array.from({ length: 12_000 }, (_, i) => `k${String(i).padStart(6, '0')}`);
    await Promise.all(plainIds.map((id) => memory2.put(`${docs}${id}.json`, '{}')));
    let ahead = 0;
    const plain2 = intercept(memory2, {});
    const store2: ObjectStore = {
      ...plain2,
      list: async (o) => {
        const page = await plain2.list(o);
        ahead += page.objects.length;
        return page;
      },
    };
    const view2 = new PackView(store2, docs, manifestOf(plainIds));
    const it2 = view2.listed(undefined);
    await it2.next();
    await sleep(100);
    assert.ok(ahead <= 5000 + 2000, `listed ${ahead} entries ahead`);
    let rest = 1;
    for await (const _ of { [Symbol.asyncIterator]: () => it2 }) rest++;
    assert.equal(rest, plainIds.length);
  });

  test('a failed range listing surfaces when the range is read', async () => {
    const memory = new MemoryStore();
    for (const id of ['a', 'b', 'c']) await memory.put(`${docs}${id}.json`, '{}');
    const failing = intercept(memory, {
      list: (o) => {
        if (o?.startAfter) throw new Error('list failed');
      },
    });
    const view = new PackView(failing, docs, manifestOf(['a']));
    await assert.rejects(Array.fromAsync(view.listed(undefined)), /list failed/);
  });

  test('etags() answers lookups like the listed ETags, keeping only changed ids', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const c = db.collection<{ n: number }>('c', { indexes: { n: (d) => d.n } });
    const created = [];
    for (let i = 0; i < 30; i++) created.push(await c.create({ n: i }, { id: `id${String(i).padStart(2, '0')}` }));
    await c.pack({ segmentDocs: 7 });
    await c.replace('id03', { n: 103 });
    await c.delete('id10');
    await c.create({ n: 99 }, { id: 'id10a' });
    const manifest = JSON.parse(text((await db.store.get('c/c/p/current.json'))?.body)) as PackManifest;
    const packView = new PackView(db.store, 'c/c/d/', manifest);
    const listedEtags = new Map((await Array.fromAsync(listAll(db.store, { prefix: 'c/c/d/' }))).map((o) => [o.key.slice(6, -5), o.etag]));
    const etags = await packView.etags();
    for (const id of [...created.map((d) => d.id), 'id10a', 'nope']) {
      const expected = listedEtags.has(id) ? await packView.lookup(id, listedEtags.get(id)!) : undefined;
      const got = etags.get(id) === undefined ? undefined : await packView.lookup(id, etags.get(id)!);
      assert.deepEqual(got, expected, id);
    }
    assert.equal(etags.get('id03'), undefined);
    assert.equal(etags.get('id10'), undefined);
    const ids = async (bulk: boolean) => (await Array.fromAsync(c.range('n', { bulk }))).map((d) => `${d.id}:${d.version}`);
    assert.deepEqual(await ids(true), await ids(false));
  });
});

suite('packs', () => {
  afterEach(resetSegments);

  test('packing a collection that does not exist creates nothing', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const stats = await new Collection(db.store, 'typo', {}, silentLogger).pack();
    assert.equal(stats.documents, 0);
    assert.deepEqual(await db.collectionNames(), []);
    assert.equal(await db.hasCollection('typo'), false);
    await db.collection<{ n: number }>('real').create({ n: 1 });
    assert.equal(await db.hasCollection('real'), true);
    assert.deepEqual(await db.pack(), { real: { documents: 1, reused: 0, fetched: 1, segments: 1, written: 1, deleted: 0 } });
  });

  test('a referenced segment that went missing is uploaded again by the next pack', async () => {
    const store = new MemoryStore();
    const db = new Database(store, { logger: silentLogger });
    const c = db.collection<{ n: number }>('c');
    for (let i = 0; i < 5; i++) await c.create({ n: i });
    await c.pack();
    const manifest = JSON.parse(text((await store.get('c/c/p/current.json'))?.body)) as PackManifest;
    const key = manifest.segments[0]!.key;
    await store.delete(key);
    const stats = await c.pack();
    assert.equal(stats.written, 1);
    assert.ok(await store.head(key), 'segment restored');
    assert.equal((await c.pack()).written, 0, 'an intact segment is not uploaded again');
  });
});

suite('aggregate measure names', () => {
  test('constructor, toString and hasOwnProperty are plain names; __proto__ is rejected', async () => {
    const docs = async function* () {
      yield { id: '1', data: { x: 1 } } as never;
      yield { id: '2', data: { x: 3 } } as never;
    };
    const measure = (d: { x: number }) => d.x;
    const [group] = await aggregate<{ x: number }>(docs(), { values: { constructor: measure, toString: measure, hasOwnProperty: measure } });
    for (const name of ['constructor', 'toString', 'hasOwnProperty']) {
      assert.deepEqual(group?.values[name], { count: 2, sum: 4, min: 1, max: 3, avg: 2 }, name);
    }
    await assert.rejects(aggregate<{ x: number }>(docs(), { values: { ['__proto__']: measure } }), ValidationError);
    assert.equal(({} as Record<string, unknown>).count, undefined, 'Object.prototype untouched');
  });
});

test('a failed segment upload fails pack() and leaves the manifest alone', async () => {
  const backend = new MemoryStore();
  const store = intercept(backend, {
    put: (key) => {
      if (key.includes('/p/') && !key.endsWith('current.json')) throw boom();
    },
  });
  const db = new Database(store, { logger: silentLogger });
  const items = db.collection<{ n: number }>('items');
  for (let i = 0; i < 5; i++) await items.create({ n: i });
  await assert.rejects(items.pack(), StorageError);
  assert.equal(await backend.get('c/items/p/current.json'), null);
  assert.equal((await Array.fromAsync(items.scan())).length, 5);
});

test('an unreadable manifest fails the read once, then is fetched again', async () => {
  const backend = new MemoryStore();
  let failManifest = false;
  const store = intercept(backend, {
    get: (key) => {
      if (failManifest && key.endsWith('/p/current.json')) throw boom();
    },
  });
  const writer = new Database(backend, { logger: silentLogger }).collection<{ n: number }>('items');
  for (let i = 0; i < 300; i++) await writer.create({ n: i });
  await writer.pack();
  const items = new Database(store, { logger: silentLogger }).collection<{ n: number }>('items');
  failManifest = true;
  await assert.rejects(Array.fromAsync(items.scan()), StorageError);
  failManifest = false;
  assert.equal((await Array.fromAsync(items.scan())).length, 300);
});

test('a failing segment download fails the query, the next query reads it again', async () => {
  const backend = new MemoryStore();
  let failSegments = false;
  const store = intercept(backend, {
    get: (key) => {
      if (failSegments && key.includes('/p/') && !key.endsWith('current.json')) throw boom();
    },
  });
  const limit = segmentCache.maxBytes;
  segmentCache.maxBytes = 0; // nothing is cached in this process: every query downloads its segments
  try {
    const writer = new Database(backend, { logger: silentLogger }).collection<{ n: number }>('items');
    for (let i = 0; i < 301; i++) await writer.create({ n: i });
    await writer.pack();
    const items = new Database(store, { logger: silentLogger }).collection<{ n: number }>('items');
    failSegments = true;
    await assert.rejects(Array.fromAsync(items.scan()), StorageError);
    failSegments = false;
    assert.equal((await Array.fromAsync(items.scan())).length, 301);
  } finally {
    segmentCache.maxBytes = limit;
  }
});
