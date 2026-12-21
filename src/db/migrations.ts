import { PreconditionFailedError } from '../errors.ts';
import { assertId } from '../ids.ts';
import { listAll } from '../storage/types.ts';
import { isoNow } from '../time.ts';
import type { Database } from './database.ts';

export interface Migration {
  /** Stable, unique id, e.g. `2026-12-21-backfill-priority`. Applied in array order. */
  id: string;
  /** Must be idempotent (reruns if the process dies before the completion marker). `signal` aborts if the lock is lost. */
  up: (db: Database, signal: AbortSignal) => Promise<void>;
}

const PREFIX = '_meta/migrations/';

/** Applies pending migrations once across instances (under the `migrations` lock, recorded at `_meta/migrations/<id>.json`); returns the ids run. */
export async function migrate(db: Database, migrations: readonly Migration[], { waitMs = 120_000 } = {}): Promise<string[]> {
  const ids = migrations.map((m) => assertId(m.id));
  if (new Set(ids).size !== ids.length) throw new Error('Duplicate migration id');

  await using lock = await db.lock('migrations', { ttlSeconds: 60, waitMs });
  const applied = new Set(await Array.fromAsync(listAll(db.store, { prefix: PREFIX }), (o) => o.key.slice(PREFIX.length, -'.json'.length)));
  const ran: string[] = [];
  for (const migration of migrations) {
    if (applied.has(migration.id)) continue;
    await migration.up(db, lock.signal);
    lock.signal.throwIfAborted();
    await db.store
      .put(`${PREFIX}${migration.id}.json`, JSON.stringify({ id: migration.id, appliedAt: isoNow() }), { ifNoneMatch: '*', contentType: 'application/json' })
      .catch((error: unknown) => {
        if (!(error instanceof PreconditionFailedError)) throw error;
      });
    ran.push(migration.id);
  }
  return ran;
}
