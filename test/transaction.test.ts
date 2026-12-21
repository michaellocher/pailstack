/** Multi-document transactions. */
import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { ConflictError, NotFoundError, StorageError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { intercept, sleep, slow } from './helpers.ts';

interface Account {
  owner: string;
  balance: number;
  tag?: string;
}

const bankOn = (store: ObjectStore) => {
  const db = new Database(store, { logger: silentLogger });
  const accounts = db.collection<Account>('accounts', { indexes: { tag: (a) => a.tag }, unique: { owner: (a) => a.owner } });
  return { db, accounts };
};

const keys = (store: ObjectStore, prefix = '') => Array.fromAsync(listAll(store, { prefix }), (o) => o.key);
const never = () => new Promise<never>(() => {});

const transfer = (db: Database, accounts: ReturnType<typeof bankOn>['accounts'], from: string, to: string, amount: number) =>
  db.transaction(
    async (tx) => {
      const a = await tx.require(accounts, from);
      if (a.data.balance < amount) throw new Error('insufficient funds');
      await tx.update(accounts, from, (x) => ({ ...x, balance: x.balance - amount }));
      await tx.update(accounts, to, (x) => ({ ...x, balance: x.balance + amount }));
    },
    { retries: 100 },
  );

suite('transactions', () => {
  test('commits several documents atomically and leaves no transaction record', async () => {
    const memory = new MemoryStore();
    const { db, accounts } = bankOn(memory);
    await accounts.create({ owner: 'a', balance: 100 }, { id: 'a' });
    await accounts.create({ owner: 'b', balance: 0 }, { id: 'b' });
    const result = await db.transaction(async (tx) => {
      await tx.update(accounts, 'a', (x) => ({ ...x, balance: x.balance - 30 }));
      await tx.update(accounts, 'b', (x) => ({ ...x, balance: x.balance + 30 }));
      await tx.create(accounts, { owner: 'c', balance: 1 }, { id: 'c' });
      return 'done';
    });
    assert.equal(result, 'done');
    assert.deepEqual(await Array.fromAsync(accounts.scan(), (d) => [d.id, d.data.balance, d.version]), [
      ['a', 70, 2],
      ['b', 30, 2],
      ['c', 1, 1],
    ]);
    assert.deepEqual(await keys(memory, '_tx/'), []);
  });

  test('concurrent transfers keep the total (first committer wins, losers re-run)', async () => {
    const store = intercept(new MemoryStore(), { put: () => sleep(Math.random() * 2) });
    const { db, accounts } = bankOn(store);
    for (const id of ['a', 'b', 'c']) await accounts.create({ owner: id, balance: 100 }, { id });
    const moves = Array.from(
      { length: 15 },
      (_, i) =>
        [
          ['a', 'b'],
          ['b', 'c'],
          ['c', 'a'],
        ][i % 3]!,
    );
    await Promise.all(moves.map(([from, to]) => transfer(db, accounts, from!, to!, 7)));
    const docs = await Array.fromAsync(accounts.scan());
    assert.equal(
      docs.reduce((sum, d) => sum + d.data.balance, 0),
      300,
    );
    assert.deepEqual(
      docs.map((d) => d.data.balance),
      [100, 100, 100],
    );
  });

  test('a conflicting single write makes the transaction re-run', async () => {
    const { db, accounts } = bankOn(new MemoryStore());
    await accounts.create({ owner: 'a', balance: 1 }, { id: 'a' });
    let runs = 0;
    await db.transaction(async (tx) => {
      runs++;
      await tx.update(accounts, 'a', (x) => ({ ...x, balance: x.balance * 10 }));
      if (runs === 1) await accounts.update('a', (x) => ({ ...x, balance: x.balance + 1 }));
    });
    assert.equal(runs, 2);
    assert.equal((await accounts.require('a')).data.balance, 20);
  });

  test('read-only documents are validated, so write skew cannot happen', async () => {
    const { db, accounts } = bankOn(new MemoryStore());
    await accounts.create({ owner: 'a', balance: 1 }, { id: 'a' });
    await accounts.create({ owner: 'b', balance: 1 }, { id: 'b' });
    let runs = 0;
    await db.transaction(async (tx) => {
      runs++;
      const a = await tx.require(accounts, 'a');
      if (runs === 1) await accounts.update('a', (x) => ({ ...x, balance: 5 }));
      await tx.update(accounts, 'b', (x) => ({ ...x, balance: a.data.balance }));
    });
    assert.equal(runs, 2);
    assert.equal((await accounts.require('b')).data.balance, 5);
  });

  test('write skew cannot happen: both validate while the other holds its intent', async () => {
    // Each reads a and b and goes off duty if the other stays on duty. Both validate at the same
    // moment (barrier): validation after the intents sees the other's intent, so one re-runs.
    let waiting = 0;
    let release!: () => void;
    const barrier = new Promise<void>((resolve) => (release = resolve));
    const store = intercept(new MemoryStore(), {
      head: async () => {
        if (++waiting === 2) release();
        if (waiting <= 2) await barrier;
      },
    });
    const { db, accounts } = bankOn(store);
    await accounts.create({ owner: 'a', balance: 1 }, { id: 'a' });
    await accounts.create({ owner: 'b', balance: 1 }, { id: 'b' });
    const offDuty = (me: string, other: string) =>
      db.transaction(
        async (tx) => {
          const mine = await tx.require(accounts, me);
          const theirs = await tx.require(accounts, other);
          if (mine.data.balance + theirs.data.balance >= 2) await tx.update(accounts, me, (x) => ({ ...x, balance: 0 }));
        },
        { retries: 20 },
      );
    await Promise.all([offDuty('a', 'b'), offDuty('b', 'a')]);
    const sum = (await accounts.require('a')).data.balance + (await accounts.require('b')).data.balance;
    assert.equal(sum, 1);
  });

  test('read-only transactions see a consistent snapshot', async () => {
    const { db, accounts } = bankOn(new MemoryStore());
    await accounts.create({ owner: 'a', balance: 50 }, { id: 'a' });
    await accounts.create({ owner: 'b', balance: 50 }, { id: 'b' });
    let runs = 0;
    const total = await db.transaction(async (tx) => {
      runs++;
      const a = await tx.require(accounts, 'a');
      if (runs === 1) await transfer(db, accounts, 'a', 'b', 10); // lands between the two reads
      const b = await tx.require(accounts, 'b');
      return a.data.balance + b.data.balance;
    });
    assert.equal(runs, 2);
    assert.equal(total, 100);
  });

  test('a crash after the commit point: every reader sees all writes', async () => {
    const memory = new MemoryStore();
    let crashed = false;
    const owner = bankOn(
      intercept(memory, {
        put: (key, body) => {
          // Roll-forward writes are plain envelopes on document keys: the owner "dies" there.
          if (key.includes('/d/') && !String(body).includes('"pending"') && String(body).includes('"version":2')) {
            crashed = true;
            return never();
          }
        },
      }),
    );
    await owner.accounts.create({ owner: 'a', balance: 10 }, { id: 'a' });
    await owner.accounts.create({ owner: 'b', balance: 0 }, { id: 'b' });
    void transfer(owner.db, owner.accounts, 'a', 'b', 10);
    while (!crashed) await sleep(1);
    const reader = bankOn(memory);
    assert.equal((await reader.accounts.require('b')).data.balance, 10);
    assert.equal((await reader.accounts.require('a')).data.balance, 0);
    assert.deepEqual(await Array.fromAsync(reader.accounts.scan(), (d) => d.data.balance), [0, 10]);
    assert.equal(await reader.db.recoverTransactions(), 1);
    assert.deepEqual(await keys(memory, '_tx/'), []);
  });

  test('recoverTransactions also settles documents of collections it does not know', async () => {
    const memory = new MemoryStore();
    const owner = bankOn(
      intercept(memory, {
        put: (key, body) => (key.includes('/d/') && !String(body).includes('"pending"') && String(body).includes('"version":2') ? never() : undefined),
      }),
    );
    await owner.accounts.create({ owner: 'a', balance: 10 }, { id: 'a' });
    await owner.accounts.create({ owner: 'b', balance: 0 }, { id: 'b' });
    void transfer(owner.db, owner.accounts, 'a', 'b', 10);
    while (!(await keys(memory, '_tx/')).length) await sleep(1);
    await sleep(20);
    const bare = new Database(memory, { logger: silentLogger });
    assert.equal(await bare.recoverTransactions(), 1);
    for (const id of ['a', 'b']) assert.ok(!new TextDecoder().decode((await memory.get(`c/accounts/d/${id}.json`))!.body).includes('"pending"'));
    assert.equal((await bankOn(memory).accounts.require('b')).data.balance, 10);
    const pendingRecord = { status: 'pending', at: '2026-12-21T00:00:00.000Z', expires: '2999-01-01T00:00:00.000Z', docs: [] };
    await memory.put('_tx/young.json', JSON.stringify(pendingRecord));
    assert.equal(await bare.recoverTransactions(), 0);
  });

  test('a crash before the commit point: readers see the old state, writers wait, expiry rolls back', async () => {
    const memory = new MemoryStore();
    const owner = bankOn(
      intercept(memory, {
        put: (key, body) => (key.startsWith('_tx/') && String(body).includes('"committed"') ? never() : undefined),
      }),
    );
    await owner.accounts.create({ owner: 'a', balance: 10, tag: 'old' }, { id: 'a' });
    await owner.accounts.create({ owner: 'b', balance: 0 }, { id: 'b' });
    void owner.db.transaction(
      async (tx) => {
        await tx.update(owner.accounts, 'a', (x) => ({ ...x, balance: 0, tag: 'new' }));
        await tx.update(owner.accounts, 'b', (x) => ({ ...x, balance: 10 }));
      },
      { timeoutSeconds: 0.3 },
    );
    await sleep(30);
    const reader = bankOn(memory);
    assert.equal((await reader.accounts.require('a')).data.balance, 10);
    assert.deepEqual(await Array.fromAsync(reader.accounts.findBy('tag', 'old'), (d) => d.id), ['a']);
    assert.deepEqual(await Array.fromAsync(reader.accounts.findBy('tag', 'new')), []);
    await assert.rejects(
      reader.accounts.update('a', (x) => x, { retries: 0 }),
      (e) => e instanceof ConflictError && e.cause === 'stale',
    );
    await sleep(350);
    await reader.accounts.update('a', (x) => ({ ...x, balance: 11 }));
    assert.equal((await reader.accounts.require('a')).data.balance, 11);
    assert.equal((await reader.accounts.require('b')).data.balance, 0);
    assert.deepEqual(await Array.fromAsync(reader.accounts.findBy('tag', 'new')), []);
    assert.equal(await reader.db.recoverTransactions(), 1);
    assert.deepEqual((await keys(memory)).filter((k) => k.includes('/i/')).length, 1);
  });

  test('an abort after some intents were placed restores the exact previous bytes', async () => {
    const memory = new MemoryStore();
    const text = async (key: string) => new TextDecoder().decode((await memory.get(key))!.body);
    let interfere = true;
    const store = intercept(memory, {
      put: async (key, body) => {
        // While the intents go out, someone else changes b: its intent fails, a's must be undone.
        if (interfere && key.endsWith('/d/b.json') && String(body).includes('"pending"')) {
          interfere = false;
          await memory.put(key, (await text(key)).replace('"balance":0', '"balance":7'));
        }
      },
    });
    const { db, accounts } = bankOn(store);
    await accounts.create({ owner: 'a', balance: 10 }, { id: 'a' });
    await accounts.create({ owner: 'b', balance: 0 }, { id: 'b' });
    const before = await memory.get('c/accounts/d/a.json');
    await assert.rejects(
      db.transaction(
        async (tx) => {
          await tx.update(accounts, 'a', (x) => ({ ...x, balance: 5 }));
          await tx.update(accounts, 'b', (x) => ({ ...x, balance: 5 }));
        },
        { retries: 0 },
      ),
      (e) => e instanceof ConflictError && e.cause === 'stale',
    );
    assert.equal((await memory.get('c/accounts/d/a.json'))?.etag, before?.etag);
    assert.equal(await text('c/accounts/d/a.json'), new TextDecoder().decode(before!.body));
    assert.deepEqual(await keys(memory, '_tx/'), []);
  });

  test('unique constraints and failures inside a transaction leave nothing behind', async () => {
    const memory = new MemoryStore();
    const { db, accounts } = bankOn(memory);
    await accounts.create({ owner: 'taken', balance: 0 }, { id: 'x' });
    const before = await keys(memory);
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.create(accounts, { owner: 'new', balance: 0, tag: 't' });
        await tx.create(accounts, { owner: 'taken', balance: 0 });
      }),
      (e) => e instanceof ConflictError && e.cause === 'unique',
    );
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.create(accounts, { owner: 'n1', balance: 0, tag: 't' }, { id: 'n1' });
        await tx.create(accounts, { owner: 'n1', balance: 0 }, { id: 'n2' });
      }),
      ConflictError,
    );
    await assert.rejects(
      db.transaction(() => {
        throw new Error('boom');
      }),
      /boom/,
    );
    assert.deepEqual(await keys(memory), before);
    assert.ok(await accounts.create({ owner: 'new', balance: 0 }));
  });

  test('a unique value can move to another document inside one transaction', async () => {
    const { db, accounts } = bankOn(new MemoryStore());
    await accounts.create({ owner: 'old', balance: 0 }, { id: 'a' });
    await db.transaction(async (tx) => {
      await tx.update(accounts, 'a', (x) => ({ ...x, owner: 'renamed' }));
      await tx.create(accounts, { owner: 'old', balance: 0 }, { id: 'b' });
    });
    assert.equal((await accounts.require('a')).data.owner, 'renamed');
    assert.equal((await accounts.require('b')).data.owner, 'old');
    await assert.rejects(accounts.create({ owner: 'old', balance: 0 }), (e) => e instanceof ConflictError && e.cause === 'unique');
  });

  test('create, delete, require and misuse', async () => {
    const memory = new MemoryStore();
    const { db, accounts } = bankOn(memory);
    await accounts.create({ owner: 'a', balance: 0, tag: 'gone' }, { id: 'a' });
    await db.transaction(async (tx) => {
      assert.equal(await tx.delete(accounts, 'a'), true);
      assert.equal(await tx.get(accounts, 'a'), null);
      assert.equal(await tx.delete(accounts, 'missing'), false);
      await assert.rejects(tx.require(accounts, 'missing'), NotFoundError);
      await assert.rejects(
        tx.update(accounts, 'missing', (x) => x),
        NotFoundError,
      );
      const c = await tx.create(accounts, { owner: 'c', balance: 1 }, { id: 'c' });
      assert.equal(c.etag, '');
      await tx.update(accounts, 'c', (x) => ({ ...x, balance: 2 }));
      await assert.rejects(tx.create(accounts, { owner: 'c2', balance: 0 }, { id: 'c' }), (e) => e instanceof ConflictError && e.cause === 'exists');
      await tx.create(accounts, { owner: 'tmp', balance: 0 }, { id: 'tmp' });
      await tx.delete(accounts, 'tmp');
    });
    assert.deepEqual(await Array.fromAsync(accounts.scan(), (d) => [d.id, d.data.balance, d.version]), [['c', 2, 1]]);
    assert.deepEqual(await Array.fromAsync(accounts.findBy('tag', 'gone')), []);
    assert.deepEqual(
      (await keys(memory)).filter((k) => !k.startsWith('c/accounts/d/') && !k.startsWith('c/accounts/u/')),
      [],
    );
    assert.ok(await accounts.create({ owner: 'a', balance: 0 })); // a's value was released

    let leaked!: Parameters<Parameters<typeof db.transaction>[0]>[0];
    await db.transaction((tx) => {
      leaked = tx;
    });
    await assert.rejects(leaked.get(accounts, 'c'), /already finished/);
    const other = new Database(new MemoryStore()).collection<Account>('accounts');
    await assert.rejects(
      db.transaction((tx) => tx.get(other, 'c')),
      /another database/,
    );
  });

  test('gives up after the configured retries', async () => {
    const { db, accounts } = bankOn(new MemoryStore());
    await accounts.create({ owner: 'a', balance: 0 }, { id: 'a' });
    let runs = 0;
    await assert.rejects(
      db.transaction(
        async (tx) => {
          runs++;
          await tx.update(accounts, 'a', (x) => x);
          await accounts.update('a', (x) => ({ ...x, balance: x.balance + 1 }));
        },
        { retries: 2 },
      ),
      (e) => e instanceof ConflictError && e.cause === 'stale',
    );
    assert.equal(runs, 3);
  });
});

interface Item {
  name: string;
  group: string;
  rank: number;
}

suite('transaction fast paths and overlap', () => {
  const setup = () => {
    const memory = new MemoryStore();
    const { store, stats, reset } = slow(memory, 5);
    const db = new Database(store, { logger: silentLogger });
    const items = db.collection<Item>('items', { indexes: { group: (i) => i.group }, unique: { name: (i) => i.name } });
    return { memory, db, items, stats, reset };
  };
  const txKeys = (stats: { keys: string[] }) => stats.keys.filter((k) => k.includes('_tx/'));

  test('a single write needs no record or intent, and still re-runs on a conflict', async () => {
    const { db, items, stats, reset } = setup();
    const doc = await items.create({ name: 'a', group: 'g', rank: 1 });
    reset();
    await db.transaction(async (tx) => {
      await tx.update(items, doc.id, (i) => ({ ...i, rank: 2 }));
    });
    assert.deepEqual(txKeys(stats), []);
    assert.equal((await items.require(doc.id)).data.rank, 2);

    let runs = 0;
    await db.transaction(async (tx) => {
      runs++;
      const current = await tx.require(items, doc.id);
      if (runs === 1) await items.update(doc.id, (i) => ({ ...i, rank: 100 }));
      await tx.replace(items, doc.id, { ...current.data, rank: current.data.rank + 1 });
    });
    assert.equal(runs, 2);
    assert.equal((await items.require(doc.id)).data.rank, 101);

    const outcomes = await Promise.allSettled(
      ['x', 'y'].map((name) => db.transaction(async (tx) => tx.create(items, { name, group: 'g', rank: 0 }, { id: 'same' }))),
    );
    assert.equal(outcomes.filter((o) => o.status === 'fulfilled').length, 1);
    const lost = outcomes.find((o) => o.status === 'rejected') as PromiseRejectedResult;
    assert.ok(lost.reason instanceof ConflictError && lost.reason.cause === 'exists');
  });

  test('one read needs no validation; several reads are validated', async () => {
    const { db, items, stats, reset } = setup();
    const a = await items.create({ name: 'a', group: 'g', rank: 1 });
    const b = await items.create({ name: 'b', group: 'g', rank: 1 });
    reset();
    await db.transaction((tx) => tx.get(items, a.id));
    assert.equal(stats.calls.head, undefined);
    assert.equal(stats.calls.get, 1);
    reset();
    await db.transaction(async (tx) => [await tx.get(items, a.id), await tx.get(items, b.id)]);
    assert.equal(stats.calls.head, 2);
  });

  test('the record is written while documents are prepared, and kept if a roll-forward fails', async () => {
    const memory = new MemoryStore();
    let failForward = false;
    let concurrentWithRecord = false;
    let recordInFlight = false;
    const store = intercept(memory, {
      put: async (key, body) => {
        if (key.startsWith('_tx/') && String(body).includes('"pending"')) {
          recordInFlight = true;
          await sleep(10);
          recordInFlight = false;
        }
        if (key.includes('/i/') && recordInFlight) concurrentWithRecord = true;
        if (failForward && key.includes('/d/') && !String(body).includes('pending')) throw new StorageError('S3 PUT: timed out', 0, 'NetworkError');
      },
    });
    const db = new Database(store, { logger: silentLogger });
    const items = db.collection<Item>('items', { indexes: { group: (i) => i.group } });
    const [a, b] = [await items.create({ name: 'a', group: 'g', rank: 1 }), await items.create({ name: 'b', group: 'g', rank: 1 })];
    failForward = true;
    await db.transaction(async (tx) => {
      await tx.update(items, a.id, (i) => ({ ...i, group: 'h' }));
      await tx.update(items, b.id, (i) => ({ ...i, group: 'h' }));
    });
    failForward = false;
    assert.ok(concurrentWithRecord, 'index entries were written while the record was in flight');
    // Intents are still in place and the record says committed: readers roll forward, never back.
    assert.equal((await Array.fromAsync(listAll(memory, { prefix: '_tx/' }))).length, 1);
    assert.equal((await items.require(a.id)).data.group, 'h');
    assert.equal((await items.require(b.id)).data.group, 'h');
    assert.deepEqual((await Array.fromAsync(items.findBy('group', 'h'), (d) => d.id)).sort(), [a.id, b.id].sort());
    assert.equal(await db.recoverTransactions(), 1);
    assert.deepEqual(await Array.fromAsync(listAll(memory, { prefix: '_tx/' })), []);
  });

  test('a failed record write leaves no claims or entries behind', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: async (key) => {
        if (key.startsWith('_tx/')) {
          await sleep(10);
          throw new StorageError('denied', 403, 'AccessDenied');
        }
      },
    });
    const db = new Database(store, { logger: silentLogger });
    const items = db.collection<Item>('items', { indexes: { group: (i) => i.group }, unique: { name: (i) => i.name } });
    const [a, b] = [await items.create({ name: 'a', group: 'g', rank: 1 }), await items.create({ name: 'b', group: 'g', rank: 1 })];
    const before = await Array.fromAsync(listAll(memory), (o) => o.key);
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.update(items, a.id, (i) => ({ ...i, name: 'a2', group: 'h' }));
        await tx.update(items, b.id, (i) => ({ ...i, name: 'b2', group: 'h' }));
      }),
      StorageError,
    );
    assert.deepEqual(await Array.fromAsync(listAll(memory), (o) => o.key), before);
  });
});
