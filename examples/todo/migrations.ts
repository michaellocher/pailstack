import type { Migration } from '../../src/index.ts';
import type { Todo } from './app.ts';

/**
 * Applied once per bucket, in order, under a lock (see Database#migrate). Never edit or reorder
 * applied ones. Run them after the collections are defined: an undefined collection has no indexes.
 */
export const migrations: Migration[] = [
  {
    id: '2026-12-21-reindex-todos',
    // Idempotent: rebuilding indexes twice is harmless.
    up: async (db, signal) => {
      await db.collection<Todo>('todos').reindex({ signal });
    },
  },
];
