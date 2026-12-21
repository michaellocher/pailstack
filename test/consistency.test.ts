/** Index consistency, descending ranges and unique-claim settlement. */
import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Collection, MAX_REQUEST_AGE_SECONDS } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { encodeValue, invertEncoded } from '../src/db/encoding.ts';
import { ConflictError, StorageError, ValidationError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { type ListOptions, listAll, type ObjectStore, type PutOptions } from '../src/storage/types.ts';
import { type Clock, isoNow } from '../src/time.ts';
import { clockedUsers, emailsOf, intercept, type Member, sleep, text, usersOn } from './helpers.ts';

interface Todo {
  title: string;
  tag: string;
  due?: number;
}

const todosOn = (store: ObjectStore, options: { desc?: boolean } = {}) =>
  new Database(store, { logger: silentLogger }).collection<Todo>('todos', {
    indexes: { tag: (t) => t.tag, due: options.desc ? { by: (t) => t.due, desc: true } : (t) => t.due },
    unique: { title: (t) => t.title },
  });

const keys = async (store: ObjectStore, prefix = '') => Array.fromAsync(listAll(store, { prefix }), (o) => o.key);
const ids = <T>(docs: AsyncIterable<{ id: string; data: T }>) => Array.fromAsync(docs, (d) => d.id);
const utf8 = (obj: { body: Uint8Array } | null) => new TextDecoder().decode(obj?.body);
const network = () => new StorageError('S3 PUT: timed out', 0, 'NetworkError');

suite('index consistency', () => {
  test('a document is findable as soon as it is stored, before its write returns', async () => {
    // The entries exist before the document does.
    let todos!: ReturnType<typeof todosOn>;
    const seen: string[][] = [];
    const memory = new MemoryStore();
    const store: ObjectStore = {
      ...intercept(memory, {}),
      put: async (key, body, options) => {
        const result = await memory.put(key, body, options);
        if (key.includes('/d/')) seen.push(await ids(todos.findBy('tag', (JSON.parse(String(body)) as { data: Todo }).data.tag)));
        return result;
      },
    };
    todos = todosOn(store);
    const doc = await todos.create({ title: 'a', tag: 'x' });
    assert.deepEqual(seen, [[doc.id]]);
  });

  test('a cleanup of an older version never removes entries a newer version needs', async () => {
    // A (x -> y) stored its document; before its cleanup deletes the x entry, B (y -> x) completes.
    let todos!: ReturnType<typeof todosOn>;
    let id = '';
    let armed = false;
    const store = intercept(new MemoryStore(), {
      put: (key, body) => {
        if (key.includes('/d/') && String(body).includes('"tag":"y"')) armed = true;
      },
      delete: async (key) => {
        if (armed && key.includes('/i/tag/')) {
          armed = false;
          await todos.update(id, (t) => ({ ...t, tag: 'x' }));
        }
      },
    });
    todos = todosOn(store);
    ({ id } = await todos.create({ title: 't', tag: 'x' }));
    await todos.update(id, (t) => ({ ...t, tag: 'y' }));
    assert.equal((await todos.require(id)).data.tag, 'x');
    assert.deepEqual(await ids(todos.findBy('tag', 'x')), [id]);
  });

  test('concurrent writers: every document is found under its final values, nothing else remains', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, { put: () => sleep(Math.random() * 3), delete: () => sleep(Math.random() * 3) });
    const todos = todosOn(store);
    const docs = await Promise.all(Array.from({ length: 4 }, (_, i) => todos.create({ title: `t${i}`, tag: 'a', due: i })));
    const tags = ['a', 'b', 'c'];
    await Promise.all(Array.from({ length: 24 }, (_, n) => todos.update(docs[n % 4]!.id, (t) => ({ ...t, tag: tags[n % 3]!, due: n }), { retries: 100 })));
    for (const doc of docs) {
      const now = await todos.require(doc.id);
      assert.ok((await ids(todos.findBy('tag', now.data.tag))).includes(doc.id));
      assert.ok((await ids(todos.range('due', { gte: now.data.due!, lte: now.data.due! }))).includes(doc.id));
    }
    // Each document has exactly its own entries (the lazy cleanup above and the commit cleanup removed the rest).
    await todos.reindex();
    assert.equal((await keys(memory, 'c/todos/i/')).length, 8);
  });

  test('entries of a write that did not land are removed once the document moved past it', async () => {
    let fail = false;
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: (key) => {
        if (fail && key.includes('/d/')) throw network(); // lost before reaching S3
      },
    });
    const todos = todosOn(store);
    const { id } = await todos.create({ title: 't', tag: 'a' });
    fail = true;
    await assert.rejects(
      todos.update(id, (t) => ({ ...t, tag: 'ghost' })),
      StorageError,
    );
    fail = false;
    assert.equal((await keys(memory, 'c/todos/i/tag/')).length, 2); // ambiguous outcome: the entry stays
    assert.deepEqual(await ids(todos.findBy('tag', 'ghost')), []); // still in flight as far as anyone knows
    assert.equal((await keys(memory, 'c/todos/i/tag/')).length, 2);
    await todos.update(id, (t) => ({ ...t, title: 't2' })); // version moves past the lost write
    assert.deepEqual(await ids(todos.findBy('tag', 'ghost')), []);
    assert.equal((await keys(memory, 'c/todos/i/tag/')).length, 1);
  });

  test('uncommitted entries of a create are kept while young and removed when old', async () => {
    const memory = new MemoryStore();
    const todos = todosOn(memory);
    const enc = encodeValue('t');
    const entry = (at: string) => JSON.stringify({ inc: 'X', version: 1, base: null, at });
    await memory.put(`c/todos/i/tag/${enc}/ghost/G1`, entry(new Date().toISOString()));
    await memory.put(`c/todos/i/tag/${enc}/old/G2`, entry('2026-01-01T00:00:00.000Z'));
    assert.deepEqual(await ids(todos.findBy('tag', 't')), []);
    assert.deepEqual(await keys(memory, 'c/todos/i/'), [`c/todos/i/tag/${enc}/ghost/G1`]);
  });

  test('an index pre-write failure stores nothing, a later write succeeds', async () => {
    let fail = true;
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: (key) => {
        if (fail && key.includes('/i/due/')) throw new StorageError('S3 down', 503, 'SlowDown');
      },
    });
    const todos = todosOn(store);
    await assert.rejects(todos.create({ title: 'a', tag: 'x', due: 1 }), StorageError);
    assert.deepEqual(await keys(memory), []);
    fail = false;
    assert.ok(await todos.create({ title: 'a', tag: 'x', due: 1 }));
  });
});

suite('descending ranges', () => {
  test('inverted encoding reverses the order, prefixes included', () => {
    const values = [null, false, true, -1e9, -1.5, -0, 0, 1e-9, 2, 1e9, '', 'a', 'a\u0000', 'ab', 'b', 'é', '😀'];
    const encoded = values.map((v) => encodeValue(v));
    const inverted = encoded.map(invertEncoded);
    const ascending = encoded.map((e, i) => [e, inverted[i]!] as const).toSorted((x, y) => (x[0] < y[0] ? -1 : x[0] > y[0] ? 1 : 0));
    for (let i = 1; i < ascending.length; i++) {
      const [prevEnc, prevInv] = ascending[i - 1]!;
      const [enc, inv] = ascending[i]!;
      if (prevEnc === enc) assert.equal(prevInv, inv);
      else assert.ok(prevInv > inv, `${prevEnc} < ${enc} but inverted not reversed`);
    }
  });

  test('range(..., { order: "desc" }) with all bound kinds', async () => {
    const todos = todosOn(new MemoryStore(), { desc: true });
    for (const due of [40, 7, 18, 65, 18, 30, -3]) await todos.create({ title: `t${due}-${Math.random()}`, tag: 'x', due });
    const dues = (q: Parameters<typeof todos.range>[1]) => Array.fromAsync(todos.range('due', { ...q, order: 'desc' }), (d) => d.data.due);
    assert.deepEqual(await dues({ gte: 18 }), [65, 40, 30, 18, 18]);
    assert.deepEqual(await dues({ gt: 18, lt: 65 }), [40, 30]);
    assert.deepEqual(await dues({ lte: 18 }), [18, 18, 7, -3]);
    assert.deepEqual(await dues({ lt: 18 }), [7, -3]);
    assert.deepEqual(await dues({ gte: -100, limit: 2 }), [65, 40]);
    assert.deepEqual(await Array.fromAsync(todos.range('due', { gte: 18 }), (d) => d.data.due), [18, 18, 30, 40, 65]);
  });

  test('strings in descending order, with prefixes', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const words = db.collection<{ w: string }>('words', { indexes: { w: { by: (d) => d.w, desc: true } } });
    for (const w of ['a', 'ab', 'abc', 'b', 'ba', '']) await words.create({ w });
    const desc = await Array.fromAsync(words.range('w', { gte: '', order: 'desc' }), (d) => d.data.w);
    assert.deepEqual(desc, ['ba', 'b', 'abc', 'ab', 'a', '']);
    assert.deepEqual(await Array.fromAsync(words.range('w', { gt: 'a', lte: 'b', order: 'desc' }), (d) => d.data.w), ['b', 'abc', 'ab']);
  });

  test('descending ranges need desc: true; reindex adds the entries for existing documents', async () => {
    const memory = new MemoryStore();
    const plain = todosOn(memory);
    await plain.create({ title: 'a', tag: 'x', due: 1 });
    await plain.create({ title: 'b', tag: 'x', due: 2 });
    assert.throws(() => plain.range('due', { gte: 0, order: 'desc' }), ValidationError);
    const withDesc = todosOn(memory, { desc: true });
    assert.deepEqual(await Array.fromAsync(withDesc.range('due', { gte: 0, order: 'desc' })), []);
    await withDesc.reindex();
    assert.deepEqual(await Array.fromAsync(withDesc.range('due', { gte: 0, order: 'desc' }), (d) => d.data.due), [2, 1]);
  });

  test('a stale entry does not put a document at the wrong position', async () => {
    const memory = new MemoryStore();
    const todos = todosOn(memory, { desc: true });
    const a = await todos.create({ title: 'a', tag: 'x', due: 10 });
    await todos.create({ title: 'b', tag: 'x', due: 20 });
    // A leftover entry claims "a" has due 30.
    await memory.put(`c/todos/i/due/${encodeValue(30)}/${a.id}`, '');
    assert.deepEqual(await Array.fromAsync(todos.range('due', { gte: 0 }), (d) => d.data.due), [10, 20]);
    assert.deepEqual(await Array.fromAsync(todos.range('due', { gte: 15 }), (d) => d.data.due), [20]);
  });
});

suite('unique claims', () => {
  test('the claim of a crashed update is taken over at once (the holder is fenced)', async () => {
    let fail = false;
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: (key) => {
        if (fail && key.includes('/d/')) throw network();
      },
    });
    const todos = todosOn(store);
    const a = await todos.create({ title: 'a', tag: 'x' });
    fail = true;
    await assert.rejects(
      todos.update(a.id, (t) => ({ ...t, title: 'wanted' })),
      StorageError,
    );
    fail = false;
    const b = await todos.create({ title: 'wanted', tag: 'y' });
    assert.equal(b.data.title, 'wanted');
    const fenced = await todos.require(a.id);
    assert.equal(fenced.version, 2);
    assert.deepEqual(fenced.data, a.data);
    // The crashed writer's view is stale now.
    await assert.rejects(todos.replace(a.id, { title: 'wanted', tag: 'x' }, { ifMatch: a.etag }), ConflictError);
  });

  test('a value is free again right after a create, an update or a delete gave it up', async () => {
    const memory = new MemoryStore();
    const todos = todosOn(memory);
    const a = await todos.create({ title: 'one', tag: 'x' });
    await todos.update(a.id, (t) => ({ ...t, title: 'two' }));
    assert.ok(await todos.create({ title: 'one', tag: 'y' }));
    await todos.delete(a.id);
    assert.ok(await todos.create({ title: 'two', tag: 'y' }));
    const c = await todos.create({ title: 'three', tag: 'x' });
    await todos.delete(c.id); // a create's claim, its document gone: free at once, not after the grace period
    assert.ok(await todos.create({ title: 'three', tag: 'y' }));
    assert.equal((await keys(memory, 'c/todos/u/')).length, 3);
  });

  test('a leftover claim is free once its document moved past the claiming version', async () => {
    let fail = false;
    const store = intercept(new MemoryStore(), {
      delete: (key) => {
        if (fail && key.includes('/u/')) throw network(); // the release after the update is lost
      },
    });
    const todos = todosOn(store);
    const a = await todos.create({ title: 'mine', tag: 'x' });
    fail = true;
    await todos.update(a.id, (t) => ({ ...t, title: 'other' }));
    fail = false;
    assert.ok(await todos.create({ title: 'mine', tag: 'y' })); // no grace period: version 2 > 1
  });

  test('a claim of a create in flight is respected for the grace period', async () => {
    const memory = new MemoryStore();
    const todos = todosOn(memory);
    const claim = (at: string) => JSON.stringify({ id: 'inflight', inc: 'X', version: 1, base: null, at });
    await memory.put(`c/todos/u/title/${encodeValue('fresh')}`, claim(new Date().toISOString()));
    await assert.rejects(todos.create({ title: 'fresh', tag: 'x' }), (e) => e instanceof ConflictError && e.cause === 'unique');
    await memory.put(`c/todos/u/title/${encodeValue('old')}`, claim('2026-01-01T00:00:00.000Z'));
    assert.ok(await todos.create({ title: 'old', tag: 'x' }));
  });

  test('a stalled create is fenced after the grace period: it can never land, the value moves on', async () => {
    const memory = new MemoryStore();
    const release = Promise.withResolvers<void>();
    let stalled = '';
    const store = intercept(memory, {
      put: async (key) => {
        if (key.startsWith('c/todos/d/') && !stalled) {
          stalled = key;
          await release.promise; // the first create's document PUT hangs in the network
        }
      },
    });
    const todos = new Database(store, { logger: silentLogger }).collection<Todo>('todos', {
      indexes: { tag: (t) => t.tag },
      unique: { title: (t) => t.title },
      claimGraceSeconds: 0.05,
    });
    const first = todos.create({ title: 'same', tag: 'a' }, { id: 'first' });
    await sleep(10);
    await assert.rejects(todos.create({ title: 'same', tag: 'b' }), (e) => e instanceof ConflictError && e.cause === 'unique'); // within grace
    await sleep(60);
    const second = await todos.create({ title: 'same', tag: 'b' }, { id: 'second' });
    assert.match(utf8(await memory.get('c/todos/d/first.json')), /tombstone/);
    release.resolve();
    await assert.rejects(first, ConflictError); // its If-None-Match PUT meets the tombstone
    assert.equal(await todos.get('first'), null);
    assert.deepEqual(await ids(todos.scan()), [second.id]);
    assert.deepEqual(await ids(todos.findBy('tag', 'a')), []);
    assert.deepEqual(await ids(todos.findBy('tag', 'b')), [second.id]);
    await assert.rejects(todos.create({ title: 'same', tag: 'c' }), (e) => e instanceof ConflictError && e.cause === 'unique');
  });

  test('a caller-chosen id behind a tombstone can be created again; reindex removes old tombstones only', async () => {
    const memory = new MemoryStore();
    const todos = todosOn(memory);
    const tombstone = (at: string) => JSON.stringify({ tombstone: { at } });
    await memory.put('c/todos/d/reused.json', tombstone(new Date().toISOString()));
    await memory.put('c/todos/d/young.json', tombstone(new Date().toISOString()));
    await memory.put('c/todos/d/ancient.json', tombstone('2026-01-01T00:00:00.000Z'));
    assert.equal(await todos.get('reused'), null);
    const doc = await todos.create({ title: 'again', tag: 'x' }, { id: 'reused' });
    assert.equal((await todos.require('reused')).etag, doc.etag);
    assert.deepEqual(await ids(todos.findBy('tag', 'x')), ['reused']);
    await todos.reindex();
    assert.deepEqual(await keys(memory, 'c/todos/d/'), ['c/todos/d/reused.json', 'c/todos/d/young.json']);
  });

  test('a transaction creating over a tombstone restores it exactly when it aborts', async () => {
    const memory = new MemoryStore();
    const db = new Database(memory, { logger: silentLogger });
    const todos = db.collection<Todo>('todos', { unique: { title: (t) => t.title } });
    const tombstone = JSON.stringify({ tombstone: { at: new Date().toISOString() } });
    await memory.put('c/todos/d/t.json', tombstone);
    const other = await todos.create({ title: 'o', tag: 'x' });
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.create(todos, { title: 't', tag: 'x' }, { id: 't' });
        await tx.update(todos, other.id, (o) => ({ ...o, title: 'o2' }));
        throw new Error('boom');
      }),
      /boom/,
    );
    assert.equal(utf8(await memory.get('c/todos/d/t.json')), tombstone);
    await db.transaction(async (tx) => {
      await tx.create(todos, { title: 't', tag: 'x' }, { id: 't' });
      await tx.update(todos, other.id, (o) => ({ ...o, title: 'o2' }));
    });
    assert.equal((await todos.require('t')).data.title, 't');
  });
});

suite('unique claims and index maintenance', () => {
  interface Todo {
    title: string;
    tag: string;
  }
  const todos = (store: ReturnType<typeof intercept> | MemoryStore, logger = silentLogger) =>
    new Database(store, { logger }).collection<Todo>('todos', { indexes: { tag: (t) => t.tag }, unique: { title: (t) => t.title } });

  test('a write that may have landed (timeout) keeps its unique claims', async () => {
    let failOnce = true;
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: async (key, body, options) => {
        if (failOnce && key.includes('/d/')) {
          failOnce = false;
          await memory.put(key, body, options); // S3 stored it ...
          throw new StorageError('S3 PUT: timed out', 0, 'NetworkError'); // ... but the response was lost
        }
      },
    });
    const collection = todos(store);
    await assert.rejects(collection.create({ title: 'Foo', tag: 'a' }), StorageError);
    await assert.rejects(collection.create({ title: 'Foo', tag: 'b' }), (e) => e instanceof ConflictError && e.cause === 'unique');
  });

  test('a late cleanup of an older update does not remove entries a newer update needs', async () => {
    let collection!: ReturnType<typeof todos>;
    let id = '';
    let armed = false;
    const store = intercept(new MemoryStore(), {
      // A (tag x -> y) has just written its document ...
      put: (key, body) => {
        if (key.includes('/d/') && String(body).includes('"tag":"y"')) armed = true;
      },
      // ... and before its cleanup removes the x entry, B (tag y -> x) runs to completion.
      delete: async (key) => {
        if (armed && key.includes('/i/')) {
          armed = false;
          await collection.update(id, (t) => ({ ...t, tag: 'x' }));
        }
      },
    });
    collection = todos(store);
    ({ id } = await collection.create({ title: 't', tag: 'x' }));
    await collection.update(id, (t) => ({ ...t, tag: 'y' }));
    assert.equal((await collection.require(id)).data.tag, 'x');
    assert.deepEqual(await Array.fromAsync(collection.findBy('tag', 'x'), (d) => d.id), [id]);
  });

  test('an index write failure fails the write before the document is stored', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: (key) => {
        if (key.includes('/i/')) throw new StorageError('S3 down', 503, 'SlowDown');
      },
    });
    await assert.rejects(todos(store).create({ title: 'x', tag: 'a' }), StorageError);
    assert.deepEqual(await Array.fromAsync(listAll(memory), (o) => o.key), []);
  });

  test('findOne fetches one document, not a page', async () => {
    let gets = 0;
    const store = intercept(new MemoryStore(), { get: (key) => void (key.includes('/d/') && gets++) });
    const collection = todos(store);
    for (let i = 0; i < 50; i++) await collection.create({ title: `t${i}`, tag: 'same' });
    gets = 0;
    assert.ok(await collection.findOne('tag', 'same'));
    assert.equal(gets, 1);
  });
});

type Row = { n: number; s: string };

test('index listings size their LIST pages to the limit and grow ×4', async () => {
  const mem = new MemoryStore();
  const lists: ListOptions[] = [];
  const store = intercept(mem, { list: (options) => void lists.push(options ?? {}) });
  const db = new Database(store);
  const items = db.collection<Row>('items', { indexes: { n: { by: (d) => d.n, desc: true }, s: (d) => d.s } });
  for (let n = 0; n < 300; n++) await items.create({ n, s: 'same' });
  const indexLists = () => lists.filter((l) => /\/[ir]\/|\/d\/$/.test(l.prefix ?? ''));

  lists.length = 0;
  assert.equal((await Array.fromAsync(items.range('n', { order: 'desc', limit: 20, bulk: false }))).length, 20);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [40],
  );

  lists.length = 0;
  assert.ok(await items.findOne('s', 'same'));
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [32],
  );

  lists.length = 0;
  assert.equal((await Array.fromAsync(items.candidateIds('s', 'same', { limit: 5 }))).length, 5);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [32],
  );

  lists.length = 0;
  assert.equal((await Array.fromAsync(items.findBy('s', 'same', { limit: 5, where: (d) => d.n % 2 === 0, bulk: false }))).length, 5);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [256],
  );

  lists.length = 0;
  assert.equal((await Array.fromAsync(items.scan({ limit: 100, bulk: false }))).length, 100);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [200],
  );

  lists.length = 0;
  assert.equal((await Array.fromAsync(items.rangeCandidateIds('n', { gte: 0, limit: 299 }))).length, 299);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [598],
  );
  lists.length = 0;
  assert.equal((await Array.fromAsync(items.range('n', { gte: 0, limit: 10, where: (d) => d.n > 290, bulk: false }))).length, 9);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [256, 1000],
  );
  lists.length = 0;
  assert.equal((await Array.fromAsync(items.candidateIds('s', 'same', { limit: 200 }))).length, 200);
  assert.deepEqual(
    indexLists().map((l) => l.maxKeys),
    [400],
  );

  lists.length = 0;
  assert.equal(await items.count('s', 'same'), 300);
  assert.deepEqual(
    indexLists()
      .map((l) => l.maxKeys)
      .slice(0, 1),
    [1000],
  );
});

type Item = { tags: string[]; n: number; c?: string };

suite('query de-duplication', () => {
  test('exact-value findBy yields each document once, across generations and many values', async () => {
    const items = new Collection<Item>(new MemoryStore(), 'items', { indexes: { tag: (i) => i.tags, n: (i) => i.n } }, silentLogger);
    for (let i = 0; i < 30; i++) await items.create({ tags: ['a', 'b'], n: i % 3 }, { id: `d${String(i).padStart(2, '0')}` });
    // Updates leave entries of older generations next to the current ones until cleanup.
    for (let i = 0; i < 30; i += 2)
      await items.update(`d${String(i).padStart(2, '0')}`, (d) => ({
        ...d,
        tags: ['a', 'b', 'c'],
      }));
    const ids = await Array.fromAsync(items.findBy('tag', 'a', { bulk: false }), (d) => d.id);
    assert.equal(ids.length, 30);
    assert.equal(new Set(ids).size, 30);
    assert.equal(await items.count('tag', 'a'), 30);
    assert.equal(await items.count('n', 1), 10);
    assert.equal(await items.count('tag', 'c', { where: (d) => d.n === 0 }), 5);
  });

  test('a range still counts a document once although it has several values in it', async () => {
    const items = new Collection<Item>(new MemoryStore(), 'items', { indexes: { tag: (i) => i.tags } }, silentLogger);
    for (let i = 0; i < 10; i++) await items.create({ tags: ['a', 'b', 'c'], n: i });
    assert.equal(await items.count('tag', { range: { gte: 'a', lte: 'c' } }), 10);
  });

  test('compound: full tuples with arity and prefixes both yield each document once', async () => {
    const items = new Collection<Item>(
      new MemoryStore(),
      'items',
      {
        indexes: {
          exact: { fields: (i) => i.tags.map((t) => [t, i.n]), arity: 2 },
          loose: { fields: (i) => i.tags.map((t) => [i.c ?? 'x', t]) },
        },
      },
      silentLogger,
    );
    for (let i = 0; i < 12; i++) await items.create({ tags: ['a', 'b'], n: i % 2, c: 'k' });
    assert.equal(await items.count('exact', ['a', 1]), 6);
    assert.equal(await items.count('exact', ['a']), 12);
    assert.equal(await items.count('loose', ['k']), 12, 'a prefix lists each document under both tags');
  });
});

suite('range bounds', () => {
  test('null is a real bound (it sorts first), not "no bound"', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const c = db.collection<{ due: string | null }>('tasks', { indexes: { due: { by: (t) => t.due, desc: true } } });
    await c.create({ due: null }, { id: 'none' });
    await c.create({ due: '2026-12-24' }, { id: 'xmas' });
    const ids = (q: Parameters<typeof c.range>[1]) => Array.fromAsync(c.range('due', q), (d) => d.id);
    assert.deepEqual(await ids({ gt: null }), []);
    assert.deepEqual(await ids({ lt: null }), []);
    assert.deepEqual(await ids({ gte: null }), ['none']);
    assert.deepEqual(await ids({ lte: null }), ['none']);
    assert.deepEqual(await ids({ gt: null, order: 'desc' }), []);
    assert.deepEqual(await ids({ gte: null, order: 'desc' }), ['none']);
    assert.deepEqual(await ids({ gte: '2026-01-01' }), ['xmas']);
  });
});

suite('a stalled create of a reused id', () => {
  test('deleting a document leaves a tombstone, so a stalled create of its id can never land', async () => {
    // The create of "x" stalls between its claims and its document write.
    let stall = true;
    const { users, gates, advance } = clockedUsers({
      hold: (key, _b, o) => {
        if (!(key.endsWith('/d/x.json') && o.ifNoneMatch === '*' && stall)) return false;
        stall = false;
        return true;
      },
    });
    const stalled = users.create({ email: 'taken@x.eu' }, { id: 'x' });
    await sleep(5);
    assert.equal(gates.length, 1);
    advance(2);
    const winner = await users.create({ email: 'taken@x.eu' }, { id: 'w' });
    await users.create({ email: 'other@x.eu' }, { id: 'x' });
    assert.equal(await users.delete('x'), true);
    // The stalled request finally arrives: the key holds a tombstone, so If-None-Match fails.
    gates[0]!.release();
    await assert.rejects(stalled, (e) => e instanceof ConflictError);
    assert.equal(await users.get('x'), null);
    assert.deepEqual(await emailsOf(users), [`${winner.id}:taken@x.eu`]);
    await assert.rejects(users.create({ email: 'taken@x.eu' }), (e) => e instanceof ConflictError && e.cause === 'unique');
  });

  test('once tombstones are cleaned up, a create stalled since before them is too old for S3', async () => {
    let stall = true;
    const { users, gates, advance, memory } = clockedUsers({
      hold: (key, _b, o) => {
        if (!(key.endsWith('/d/x.json') && o.ifNoneMatch === '*' && stall)) return false;
        stall = false;
        return true;
      },
    });
    const stalled = users.create({ email: 'taken@x.eu' }, { id: 'x' });
    await sleep(5);
    advance(2);
    const winner = await users.create({ email: 'taken@x.eu' }, { id: 'w' });
    await users.create({ email: 'other@x.eu' }, { id: 'x' });
    await users.delete('x');
    advance(MAX_REQUEST_AGE_SECONDS + 1);
    await users.reindex();
    assert.equal(await memory.get('c/users/d/x.json'), null);
    gates[0]!.release();
    await assert.rejects(stalled, (e) => e instanceof StorageError && e.code === 'RequestTimeTooSkewed');
    assert.equal(await memory.get('c/users/d/x.json'), null);
    assert.deepEqual(await emailsOf(users), [`${winner.id}:taken@x.eu`]);
  });

  test('tombstones are kept while young and removed by scans and reindex once old', async () => {
    const { users, memory, advance } = clockedUsers();
    await users.create({ email: 'a@x.eu' }, { id: 'a' });
    await users.create({ email: 'b@x.eu' }, { id: 'b' });
    await users.delete('a');
    await users.delete('b');
    assert.deepEqual(await emailsOf(users), []);
    assert.equal((await keys(memory, 'c/users/d/')).length, 2);
    advance(MAX_REQUEST_AGE_SECONDS - 60);
    await users.reindex();
    assert.equal((await keys(memory, 'c/users/d/')).length, 2);
    advance(120);
    await Array.fromAsync(users.scan());
    assert.deepEqual(await keys(memory, 'c/users/d/'), []);
    await users.create({ email: 'c@x.eu' }, { id: 'c' });
    await users.delete('c');
    assert.equal(await users.get('c'), null);
    assert.equal((await keys(memory, 'c/users/d/')).length, 1);
    advance(MAX_REQUEST_AGE_SECONDS + 1);
    assert.equal(await users.get('c'), null);
    assert.deepEqual(await keys(memory, 'c/users/d/'), []);
    await users.create({ email: 'a@x.eu' }, { id: 'a' });
    assert.equal((await users.require('a')).data.email, 'a@x.eu');
  });

  test('a failing tombstone cleanup never fails reads', async () => {
    const { users, advance, store } = clockedUsers();
    await users.create({ email: 'a@x.eu' }, { id: 'a' });
    await users.delete('a');
    advance(MAX_REQUEST_AGE_SECONDS + 1);
    const broken = intercept(store, {
      delete: async () => {
        throw new StorageError('S3 DELETE: 500 InternalError', 500, 'InternalError');
      },
    });
    Object.defineProperty(broken, 'clock', { value: (store as { clock?: Clock }).clock });
    const again = new Database(broken, { logger: silentLogger }).collection<Member>('users', { unique: { email: (u) => u.email } });
    assert.equal(await again.get('a'), null);
    assert.deepEqual(await Array.fromAsync(again.scan()), []);
  });

  test('a create over a tombstone that is cleaned up meanwhile still succeeds', async () => {
    const { users, memory, advance, store } = clockedUsers();
    await users.create({ email: 'a@x.eu' }, { id: 'a' });
    await users.delete('a');
    advance(MAX_REQUEST_AGE_SECONDS + 1);
    let reaped = false;
    const racing = intercept(store, {
      put: async (key, _body, options) => {
        if (key === 'c/users/d/a.json' && options?.ifMatch && !reaped) {
          reaped = true;
          await memory.delete(key);
        }
      },
    });
    Object.defineProperty(racing, 'clock', { value: (store as { clock?: Clock }).clock });
    const again = new Database(racing, { logger: silentLogger }).collection<Member>('users', {
      unique: { email: (u) => u.email },
      indexes: { email: (u) => u.email },
    });
    assert.equal((await again.create({ email: 'a2@x.eu' }, { id: 'a' })).data.email, 'a2@x.eu');
  });

  test('entries and claims of a create that never landed are dead after MAX_REQUEST_AGE, without fencing', async () => {
    // The document write of "x" never arrives (held forever).
    const { users, memory, advance } = clockedUsers({ grace: 3600, hold: (key, _b, o) => key.endsWith('/d/x.json') && o.ifNoneMatch === '*' });
    void users.create({ email: 'lost@x.eu' }, { id: 'x' });
    await sleep(5);
    assert.equal((await keys(memory, 'c/users/i/')).length, 1);
    advance(60);
    await assert.rejects(users.create({ email: 'lost@x.eu' }), (e) => e instanceof ConflictError && e.cause === 'unique');
    assert.deepEqual(await Array.fromAsync(users.findBy('email', 'lost@x.eu')), []);
    assert.equal((await keys(memory, 'c/users/i/')).length, 1);
    advance(MAX_REQUEST_AGE_SECONDS);
    await Array.fromAsync(users.findBy('email', 'lost@x.eu'));
    assert.deepEqual(await keys(memory, 'c/users/i/'), []);
    const taker = await users.create({ email: 'lost@x.eu' });
    assert.equal(await memory.get('c/users/d/x.json'), null);
    assert.deepEqual(await emailsOf(users), [`${taker.id}:lost@x.eu`]);
  });
});

suite('swapping unique values in one transaction', () => {
  const pair = async (users: Collection<Member>) => {
    await users.create({ email: 'one@x.eu' }, { id: 'a' });
    await users.create({ email: 'two@x.eu' }, { id: 'b' });
  };
  const swap = (db: Database, users: Collection<Member>, options = {}) =>
    db.transaction(async (tx) => {
      await tx.update(users, 'a', () => ({ email: 'two@x.eu' }));
      await tx.update(users, 'b', () => ({ email: 'one@x.eu' }));
    }, options);
  const taken = async (users: Collection<Member>, email: string) =>
    assert.rejects(users.create({ email }), (e) => e instanceof ConflictError && e.cause === 'unique', `${email} should be taken`);

  test('a swap commits, and both values stay protected', async () => {
    const { db, users } = clockedUsers();
    await pair(users);
    await swap(db, users);
    assert.deepEqual(await emailsOf(users), ['a:two@x.eu', 'b:one@x.eu']);
    await taken(users, 'one@x.eu');
    await taken(users, 'two@x.eu');
    await users.update('a', () => ({ email: 'three@x.eu' }));
    assert.equal((await users.create({ email: 'two@x.eu' })).data.email, 'two@x.eu');
    await taken(users, 'one@x.eu');
  });

  test('a swap that fails before its intents gives both values back', async () => {
    let failRecord = true;
    const { db } = clockedUsers();
    const failing = intercept(db.store, {
      put: async (key) => {
        if (key.startsWith('_tx/') && failRecord) {
          failRecord = false;
          throw new StorageError('S3 PUT: 403 AccessDenied', 403, 'AccessDenied');
        }
      },
    });
    Object.defineProperty(failing, 'clock', { value: (db.store as { clock?: Clock }).clock });
    const db2 = new Database(failing, { logger: silentLogger });
    const users2 = db2.collection<Member>('users', { unique: { email: (u) => u.email }, indexes: { email: (u) => u.email }, claimGraceSeconds: 1 });
    await pair(users2);
    await assert.rejects(swap(db2, users2), StorageError);
    assert.deepEqual(await emailsOf(users2), ['a:one@x.eu', 'b:two@x.eu']);
    await taken(users2, 'one@x.eu');
    await taken(users2, 'two@x.eu');
    await users2.update('b', () => ({ email: 'five@x.eu' }));
    assert.equal((await users2.create({ email: 'two@x.eu' })).data.email, 'two@x.eu');
  });

  test('a swap that crashes before its commit point is rolled back; the values stay with their owners', async () => {
    const { db, users, advance } = clockedUsers({ hold: (key, body) => key.startsWith('_tx/') && body.includes('"status":"committed"') });
    await pair(users);
    void swap(db, users, { timeoutSeconds: 10 }); // the client dies at the commit point
    await sleep(20);
    await taken(users, 'one@x.eu');
    advance(11);
    await taken(users, 'two@x.eu');
    assert.deepEqual(await emailsOf(users), ['a:one@x.eu', 'b:two@x.eu']);
    await taken(users, 'one@x.eu');
    await taken(users, 'two@x.eu');
    await users.update('a', () => ({ email: 'six@x.eu' }));
    assert.equal((await users.create({ email: 'one@x.eu' })).data.email, 'one@x.eu');
    await taken(users, 'two@x.eu');
  });

  test('a swap that crashes after its commit point is rolled forward by readers', async () => {
    let committed = false;
    let dying = 2; // the client's own two roll-forward writes hang; readers' writes go through
    const { db, users } = clockedUsers({
      hold: (key, body) => {
        if (key.startsWith('_tx/') && body.includes('"status":"committed"')) committed = true;
        else if (committed && key.includes('/d/') && !body.includes('"pending"') && dying > 0) return dying-- > 0;
        return false;
      },
    });
    await pair(users);
    void swap(db, users);
    await sleep(20);
    assert.ok(committed);
    assert.deepEqual(await emailsOf(users), ['a:two@x.eu', 'b:one@x.eu']);
    await taken(users, 'one@x.eu');
    await taken(users, 'two@x.eu');
    await users.update('b', () => ({ email: 'seven@x.eu' }));
    assert.equal((await users.create({ email: 'one@x.eu' })).data.email, 'one@x.eu');
  });

  test('between the takeover and the intents, a contender finds both values held', async () => {
    let holdIntents = true;
    const { db, users, gates, advance } = clockedUsers({ hold: (key, body) => holdIntents && key.includes('/d/') && body.includes('"pending"') });
    await pair(users);
    const swapping = swap(db, users);
    await sleep(20);
    assert.ok(gates.length >= 1);
    advance(5);
    await taken(users, 'one@x.eu');
    await taken(users, 'two@x.eu');
    holdIntents = false;
    for (const gate of gates) gate.release();
    await swapping;
    assert.deepEqual(await emailsOf(users), ['a:two@x.eu', 'b:one@x.eu']);
  });

  test('outside a swap, a value held by another document is still taken inside a transaction', async () => {
    const { db, users } = clockedUsers();
    await pair(users);
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.update(users, 'a', () => ({ email: 'two@x.eu' }));
        await tx.update(users, 'b', () => ({ email: 'two@x.eu' }));
      }),
      (e) => e instanceof ConflictError && e.cause === 'unique',
    );
    assert.deepEqual(await emailsOf(users), ['a:one@x.eu', 'b:two@x.eu']);
  });

  test('transaction intents on empty keys are signed with the time their claims recorded', async () => {
    const intents: PutOptions[] = [];
    const { db, users } = clockedUsers({
      hold: (key, body, o) => {
        if (key.endsWith('/d/n.json') && body.includes('"pending"')) intents.push(o);
        return false;
      },
    });
    await pair(users);
    await db.transaction(async (tx) => {
      await tx.create(users, { email: 'new@x.eu' }, { id: 'n' });
      await tx.update(users, 'a', () => ({ email: 'uno@x.eu' }));
    });
    assert.equal(intents.length, 1);
    assert.equal(typeof intents[0]!.requestTime, 'string');
  });

  test('a transaction delete leaves a tombstone', async () => {
    const { db, users, memory } = clockedUsers();
    await pair(users);
    await db.transaction(async (tx) => {
      await tx.delete(users, 'a');
      await tx.update(users, 'b', () => ({ email: 'one@x.eu' }));
    });
    assert.deepEqual(await emailsOf(users), ['b:one@x.eu']);
    assert.match(text((await memory.get('c/users/d/a.json'))?.body), /^\{"tombstone":/);
  });
});

const hex = (s: string) => new TextEncoder().encode(s).toHex();

suite('unique constraints', () => {
  test('two concurrent creates with the same unique value: exactly one wins', async () => {
    // Delay document writes so the second writer sees the first claim before its document exists.
    const store = intercept(new MemoryStore(), { put: (key) => (key.includes('/d/') ? sleep(20) : undefined) });
    const users = usersOn(store);
    const results = await Promise.allSettled([users.create({ email: 'milk' }), users.create({ email: 'milk' })]);
    assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
    const rejected = results.find((r) => r.status === 'rejected');
    assert.ok(rejected?.reason instanceof ConflictError && rejected.reason.cause === 'unique');
    assert.equal((await Array.fromAsync(users.scan())).length, 1);
  });

  test('a fresh claim without its document is respected; an old one is taken over', async () => {
    const store = new MemoryStore();
    const users = usersOn(store);
    await store.put(`c/users/u/email/s${hex('fresh')}`, JSON.stringify({ id: 'inflight', at: isoNow() }));
    await assert.rejects(users.create({ email: 'fresh' }), ConflictError);
    const old = Temporal.Now.instant().subtract({ hours: 1 }).toString();
    await store.put(`c/users/u/email/s${hex('old')}`, JSON.stringify({ id: 'crashed', at: old }));
    assert.equal((await users.create({ email: 'old' })).data.email, 'old');
  });

  test('duplicate-id create does not release the live document claim', async () => {
    const users = usersOn(new MemoryStore());
    await users.create({ email: 'a@x.de' }, { id: 'fixed' });
    await assert.rejects(users.create({ email: 'a@x.de' }, { id: 'fixed' }), (e) => e instanceof ConflictError && e.cause === 'exists');
    await assert.rejects(users.create({ email: 'a@x.de' }, { id: 'other' }), (e) => e instanceof ConflictError && e.cause === 'unique');
  });
});

test('invalid index values fail before anything is persisted', async () => {
  const store = new MemoryStore();
  const users = usersOn(store);
  await assert.rejects(users.create({ email: 'a@x.de', roles: ['x'.repeat(300)] }), ValidationError);
  assert.deepEqual(await Array.fromAsync(listAll(store)), []);
});

test('reindex keeps index entries written by concurrent writers', async () => {
  let users!: ReturnType<typeof usersOn>;
  let injected = false;
  const store = intercept(new MemoryStore(), {
    list: async ({ prefix } = {}) => {
      // Once reindex has scanned the documents and starts its cleanup, a new document arrives.
      if (prefix?.endsWith('/i/') && !injected) {
        injected = true;
        await users.create({ email: 'late@x.de', roles: ['late'] });
      }
    },
  });
  users = usersOn(store);
  await users.create({ email: 'early@x.de', roles: ['early'] });
  await users.reindex();
  assert.ok(injected);
  assert.deepEqual(await Array.fromAsync(users.findBy('role', 'late'), (d) => d.data.email), ['late@x.de']);
});

test('range() without bounds covers the whole index, ascending and descending, across value types', async () => {
  const memory = new MemoryStore();
  const db = new Database(memory, { logger: silentLogger });
  const things = db.collection<{ v: string | number | boolean | null }>('things', { indexes: { v: { by: (t) => t.v, desc: true } } });
  const values = ['b', 3, null, 'a', -1, true, 'ab', false, 10.5];
  for (const v of values) await things.create({ v });
  const asc = await Array.fromAsync(things.range('v', {}), (d) => d.data.v);
  assert.deepEqual(asc, [null, false, true, -1, 3, 10.5, 'a', 'ab', 'b']);
  assert.deepEqual(await Array.fromAsync(things.range('v', { order: 'desc' }), (d) => d.data.v), [...asc].reverse());
  assert.deepEqual(await Array.fromAsync(things.range('v', { order: 'desc', limit: 2 }), (d) => d.data.v), ['b', 'ab']);
  assert.deepEqual((await Array.fromAsync(things.rangeCandidateIds('v', { order: 'desc' }))).length, values.length);
});
