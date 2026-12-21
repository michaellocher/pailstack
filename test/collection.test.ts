import assert from 'node:assert/strict';
import { beforeEach, suite, test } from 'node:test';
import type { Collection } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { ConflictError, NotFoundError, ValidationError } from '../src/errors.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll } from '../src/storage/types.ts';
import { intercept } from './helpers.ts';

interface User {
  email: string;
  age: number;
  roles: string[];
}

const parseUser = (input: unknown): User => {
  const u = input as User;
  if (typeof u?.email !== 'string') throw new Error('email required');
  return { email: u.email, age: u.age ?? 0, roles: u.roles ?? [] };
};

suite('Collection', () => {
  let store: MemoryStore;
  let users: Collection<User>;

  beforeEach(() => {
    store = new MemoryStore();
    users = new Database(store, { prefix: 'app' }).collection<User>('users', {
      schema: parseUser,
      indexes: { age: (u) => u.age, role: (u) => u.roles },
      unique: { email: (u) => u.email.toLowerCase() },
    });
  });

  test('create, get, version bump on update', async () => {
    const created = await users.create({ email: 'a@x.de', age: 30 });
    assert.equal(created.version, 1);
    assert.deepEqual((await users.get(created.id))?.data, { email: 'a@x.de', age: 30, roles: [] });
    const updated = await users.update(created.id, (u) => ({ ...u, age: 31 }));
    assert.equal(updated.version, 2);
    assert.notEqual(updated.etag, created.etag);
    assert.equal(updated.createdAt, created.createdAt);
  });

  test('keys live under the database prefix', async () => {
    const { id } = await users.create({ email: 'a@x.de' });
    const keys = await Array.fromAsync(listAll(store), (o) => o.key);
    assert.ok(keys.includes(`app/c/users/d/${id}.json`));
    assert.ok(keys.every((k) => k.startsWith('app/')));
  });

  test('schema errors become ValidationError', async () => {
    await assert.rejects(users.create({ nope: true }), ValidationError);
  });

  test('duplicate ids conflict', async () => {
    await users.create({ email: 'a@x.de' }, { id: 'fixed' });
    await assert.rejects(users.create({ email: 'b@x.de' }, { id: 'fixed' }), ConflictError);
  });

  test('replace with stale ifMatch conflicts', async () => {
    const doc = await users.create({ email: 'a@x.de' });
    await users.replace(doc.id, { email: 'a@x.de', age: 1 });
    await assert.rejects(users.replace(doc.id, { email: 'a@x.de', age: 2 }, { ifMatch: doc.etag }), ConflictError);
  });

  test('concurrent updates are all applied (group commit)', async () => {
    const { id } = await users.create({ email: 'a@x.de', age: 0 });
    await Promise.all(Array.from({ length: 10 }, () => users.update(id, (u) => ({ ...u, age: u.age + 1 }), { retries: 50 })));
    const doc = await users.require(id);
    assert.equal(doc.data.age, 10);
    // One round for the first call, one for the nine queued behind it.
    assert.equal(doc.version, 3);
  });

  test('findBy uses index and follows updates', async () => {
    const a = await users.create({ email: 'a@x.de', roles: ['admin', 'dev'] });
    await users.create({ email: 'b@x.de', roles: ['dev'] });
    assert.deepEqual(await Array.fromAsync(users.findBy('role', 'admin'), (d) => d.id), [a.id]);
    assert.equal((await Array.fromAsync(users.findBy('role', 'dev'))).length, 2);
    await users.update(a.id, (u) => ({ ...u, roles: ['dev'] }));
    assert.deepEqual(await Array.fromAsync(users.findBy('role', 'admin')), []);
  });

  test('range queries return documents ordered by value', async () => {
    for (const age of [40, 7, 18, 65, 18, 30]) await users.create({ email: `${age}-${Math.random()}@x.de`, age });
    const ages = (q: Parameters<typeof users.range>[1]) => Array.fromAsync(users.range('age', q), (d) => d.data.age);
    assert.deepEqual(await ages({ gte: 18 }), [18, 18, 30, 40, 65]);
    assert.deepEqual(await ages({ gt: 18, lt: 65 }), [30, 40]);
    assert.deepEqual(await ages({ lte: 18 }), [7, 18, 18]);
    assert.deepEqual(await ages({ gte: 0, limit: 2 }), [7, 18]);
  });

  test('stale index entries are filtered out and removed by queries and by reindex', async () => {
    const doc = await users.create({ email: 'a@x.de', roles: ['admin'] });
    const ghost = `app/c/users/i/role/s${new TextEncoder().encode('ghost').toHex()}/${doc.id}/GHOST`;
    const leftover = JSON.stringify({ inc: 'X', version: 1, base: 'gone', at: new Date().toISOString() });
    await store.put(ghost, leftover);
    assert.deepEqual(await users.reindex(), { documents: 1, removed: 1 });
    await store.put(ghost, leftover);
    assert.deepEqual(await Array.fromAsync(users.findBy('role', 'ghost')), []);
    assert.equal(await store.head(ghost), null);
  });

  test('unique constraints', async () => {
    const a = await users.create({ email: 'A@x.de' });
    await assert.rejects(users.create({ email: 'a@x.de' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique');
    await users.update(a.id, (u) => ({ ...u, email: 'new@x.de' }));
    await users.create({ email: 'a@x.de' }); // old value released
    await assert.rejects(users.create({ email: 'NEW@x.de' }), ConflictError);
  });

  test('stale unique claims (crash leftovers) are taken over', async () => {
    await store.put(
      `app/c/users/u/email/s${new TextEncoder().encode('z@x.de').toHex()}`,
      JSON.stringify({ id: 'ghost', inc: 'X', version: 1, base: null, at: '2026-01-01T00:00:00.000Z' }),
    );
    const doc = await users.create({ email: 'z@x.de' });
    assert.equal(doc.data.email, 'z@x.de');
  });

  test('delete removes document, index entries and claims', async () => {
    const { id } = await users.create({ email: 'a@x.de', age: 5, roles: ['x'] });
    assert.equal(await users.delete(id), true);
    assert.equal(await users.delete(id), false);
    await assert.rejects(users.require(id), NotFoundError);
    // Only a tombstone stays at the document key (it fences stalled creates of this id).
    const left = await Array.fromAsync(listAll(store, { prefix: 'app/c/users/' }), (o) => o.key);
    assert.deepEqual(left, [`app/c/users/d/${id}.json`]);
    assert.match(new TextDecoder().decode((await store.get(left[0]!))!.body), /^\{"tombstone":/);
  });

  test('scan paginates by id cursor', async () => {
    const ids = [];
    for (let i = 0; i < 5; i++) ids.push((await users.create({ email: `${i}@x.de` })).id);
    assert.deepEqual(await Array.fromAsync(users.scan(), (d) => d.id), ids);
    assert.deepEqual(await Array.fromAsync(users.scan({ after: ids[1], limit: 2 }), (d) => d.id), ids.slice(2, 4));
  });
});

suite('Collection edges', () => {
  test('findOne, and scans larger than one fetch batch', async () => {
    const items = new Database(new MemoryStore()).collection<{ n: number }>('items', { indexes: { n: (d) => d.n } });
    for (let n = 0; n < 205; n++) await items.create({ n });
    assert.equal((await Array.fromAsync(items.scan())).length, 205);
    assert.equal((await Array.fromAsync(items.scan({ limit: 150 }))).length, 150);
    assert.equal((await items.findOne('n', 42))?.data.n, 42);
    assert.equal(await items.findOne('n', 999), null);
  });

  test('delete racing a concurrent update is a stale conflict', async () => {
    let items!: Collection<{ n: number }>;
    let raced = false;
    const store = intercept(new MemoryStore(), {
      put: async (key, body, options) => {
        if (options?.ifMatch && String(body).includes('"tombstone"') && !raced) {
          raced = true;
          await items.update(key.split('/').at(-1)!.replace('.json', ''), (d) => ({ n: d.n + 1 }));
        }
      },
    });
    items = new Database(store).collection('items');
    const { id } = await items.create({ n: 1 });
    await assert.rejects(items.delete(id), (e) => e instanceof ConflictError && e.cause === 'stale');
    assert.equal((await items.require(id)).data.n, 2);
  });
});
