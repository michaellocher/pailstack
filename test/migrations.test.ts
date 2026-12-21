import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import type { Migration } from '../src/db/migrations.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { sleep } from './helpers.ts';

suite('migrations', () => {
  const counting = (ids: string[]) => {
    const runs = new Map<string, number>();
    const migrations: Migration[] = ids.map((id) => ({
      id,
      up: async () => {
        await sleep(10);
        runs.set(id, (runs.get(id) ?? 0) + 1);
      },
    }));
    return { runs, migrations };
  };

  test('apply in order, once', async () => {
    const db = new Database(new MemoryStore());
    const { runs, migrations } = counting(['001-a', '002-b']);
    assert.deepEqual(await db.migrate(migrations), ['001-a', '002-b']);
    assert.deepEqual(await db.migrate(migrations), []);
    assert.deepEqual([...runs.values()], [1, 1]);
    const { migrations: more } = counting(['001-a', '002-b', '003-c']);
    assert.deepEqual(await db.migrate(more), ['003-c']);
  });

  test('concurrent instances run each migration exactly once', async () => {
    const memory = new MemoryStore();
    const { runs, migrations } = counting(['001-a', '002-b']);
    const results = await Promise.all([0, 1, 2].map(() => new Database(memory).migrate(migrations, { waitMs: 5000 })));
    assert.deepEqual([...runs.values()], [1, 1]);
    assert.deepEqual(results.flat().toSorted(), ['001-a', '002-b']);
  });

  test('a failed migration is not recorded and runs again next time', async () => {
    const db = new Database(new MemoryStore());
    let fail = true;
    const migrations: Migration[] = [
      {
        id: 'flaky',
        up: async () => {
          if (fail) throw new Error('boom');
        },
      },
    ];
    await assert.rejects(db.migrate(migrations), /boom/);
    fail = false;
    assert.deepEqual(await db.migrate(migrations), ['flaky']);
  });

  test('ids are validated and unique', async () => {
    const db = new Database(new MemoryStore());
    const up = async () => {};
    await assert.rejects(
      db.migrate([
        { id: 'a', up },
        { id: 'a', up },
      ]),
      /Duplicate/,
    );
    await assert.rejects(db.migrate([{ id: 'no spaces', up }]), /Invalid id/);
  });
});
