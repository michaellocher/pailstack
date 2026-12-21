import { ConflictError, NotFoundError, PreconditionFailedError } from '../errors.ts';
import { ulid } from '../ids.ts';
import type { Logger } from '../logger.ts';
import type { ObjectStore } from '../storage/types.ts';
import { clockOf, isoIn, isoNow, isPast } from '../time.ts';
import {
  type Collection,
  type CollectionInternals,
  type Doc,
  type Envelope,
  internals,
  type Prepared,
  type Snapshot,
  type TxContext,
  tombstoneBody,
} from './collection.ts';

/**
 * Multi-document transactions on plain S3 conditional writes: one record `_tx/<id>.json` and one
 * intent per written document.
 *
 *   1. Create the record `{status: "pending", expires}` (If-None-Match) while claiming unique
 *      values and writing index entries (invisible to readers, so no record needed).
 *   2. Replace every written document with an intent `{pending: {tx, prev, next}}` (the exact
 *      bytes before and after), conditional on the ETag read in the transaction.
 *   3. Re-check the ETags of documents that were only read.
 *   4. Commit point: flip the record to "committed" (If-Match). Exactly one of this and an abort
 *      (by the owner, or by anyone once the record expired) wins.
 *   5. Roll every intent forward, clean up, delete the record.
 *
 * Whoever reads an intent resolves it: committed -> forward, aborted or no record -> back,
 * pending -> `prev` (or abort if expired), so a crash at any point is completed by the next reader.
 * One written document and no other reads is a plain conditional write; a single read needs no validation.
 *
 * Guarantees: atomic visibility for every reader (an intent consults the record), and serializable:
 * written documents are checked by their ETags and locked by intents, read-only ones are
 * re-validated after ALL intents are in place, so write skew cannot happen. The loser gets
 * ConflictError and the callback re-runs. Plain single writes never overwrite an intent.
 */

const JSON_TYPE = 'application/json';
export const TX_PREFIX = '_tx/';

export interface Pending {
  tx: string;
  /** Exact bytes before the transaction, null if there was no document. */
  prev: string | null;
  /** Exact bytes after, null for a delete. */
  next: string | null;
}

export interface TxRecord {
  status: 'pending' | 'committed' | 'aborted';
  at: string;
  /** After this anyone may abort a pending transaction. */
  expires: string;
  docs: string[];
}

export interface TransactionOptions {
  /** Callback re-runs after a conflict. Default 5. */
  retries?: number;
  /** Seconds until others may abort an uncommitted transaction. Default 30. */
  timeoutSeconds?: number;
}

const recordKey = (tx: string) => `${TX_PREFIX}${tx}.json`;
const decode = (body: Uint8Array) => new TextDecoder().decode(body);

/** Settle the intent at `key`: `forward`, `back`, `raced` (the document changed meanwhile: read again) or `in-progress` (undecided, not expired). */
export async function resolvePending(store: ObjectStore, key: string, etag: string, pending: Pending): Promise<'forward' | 'back' | 'raced' | 'in-progress'> {
  for (let attempt = 0; attempt < 3; attempt++) {
    const obj = await store.get(recordKey(pending.tx));
    // No record: records exist before any intent and go only after every intent is settled, so this is an abort.
    let status: TxRecord['status'] = 'aborted';
    if (obj) {
      const record = JSON.parse(decode(obj.body)) as TxRecord;
      status = record.status;
      if (status === 'pending') {
        if (!isPast(record.expires, clockOf(store))) return 'in-progress';
        try {
          await store.put(recordKey(pending.tx), JSON.stringify({ ...record, status: 'aborted' }), { ifMatch: obj.etag, contentType: JSON_TYPE });
          status = 'aborted';
        } catch (error) {
          if (error instanceof PreconditionFailedError) continue; // the owner committed or aborted meanwhile
          throw error;
        }
      }
    }
    const target = status === 'committed' ? pending.next : pending.prev;
    try {
      if (target === null) await store.delete(key, { ifMatch: etag });
      else await store.put(key, target, { ifMatch: etag, contentType: JSON_TYPE });
    } catch (error) {
      if (error instanceof PreconditionFailedError) return 'raced';
      throw error;
    }
    return status === 'committed' ? 'forward' : 'back';
  }
  return 'raced';
}

/** Status of transaction `tx` (`missing`: finished or never created). Aborts an expired pending one. */
export async function txStatus(store: ObjectStore, tx: string): Promise<TxRecord['status'] | 'missing'> {
  for (let attempt = 0; attempt < 3; attempt++) {
    const obj = await store.get(recordKey(tx));
    if (!obj) return 'missing';
    const record = JSON.parse(decode(obj.body)) as TxRecord;
    if (record.status !== 'pending' || !isPast(record.expires, clockOf(store))) return record.status;
    try {
      await store.put(recordKey(tx), JSON.stringify({ ...record, status: 'aborted' }), { ifMatch: obj.etag, contentType: JSON_TYPE });
      return 'aborted';
    } catch (error) {
      if (!(error instanceof PreconditionFailedError)) throw error; // decided meanwhile: read again
    }
  }
  return 'pending';
}

interface Entry<T = unknown> {
  c: CollectionInternals<T>;
  id: string;
  key: string;
  snap: Snapshot<T>;
  /** undefined: only read; null: delete; otherwise the new version. */
  next: Envelope<T> | null | undefined;
}

interface Write {
  entry: Entry;
  prepared: Prepared<unknown> | null;
  /** Exact bytes after the commit: the new version, a tombstone for a delete, or the unchanged state. */
  next: string | null;
  intent: string;
  intentEtag?: string;
}

/** Handle passed to the `db.transaction()` callback. */
export class Transaction {
  readonly id = ulid();
  readonly #store: ObjectStore;
  readonly #log: Logger;
  readonly #timeoutSeconds: number;
  readonly #entries = new Map<string, Entry>();
  #closed = false;

  constructor(store: ObjectStore, logger: Logger, timeoutSeconds = 30) {
    this.#store = store;
    this.#log = logger.child({ tx: this.id });
    this.#timeoutSeconds = timeoutSeconds;
  }

  async get<T>(collection: Collection<T>, id: string): Promise<Doc<T> | null> {
    const entry = await this.#entry(collection, id);
    const env = current(entry);
    return env ? entry.c.toDoc(env, entry.next === undefined ? entry.snap.etag! : '') : null;
  }

  async require<T>(collection: Collection<T>, id: string): Promise<Doc<T>> {
    return (await this.get(collection, id)) ?? raise(new NotFoundError(`${collection.name}/${id} not found`));
  }

  /** Documents written in a transaction have an empty `etag` until it commits. */
  async create<T>(collection: Collection<T>, input: unknown, { id = ulid() }: { id?: string } = {}): Promise<Doc<T>> {
    const entry = await this.#entry(collection, id);
    if (current(entry)) throw new ConflictError(`${collection.name}/${id} already exists`, { cause: 'exists' });
    return this.#write(entry, await entry.c.parse(input));
  }

  async replace<T>(collection: Collection<T>, id: string, input: unknown): Promise<Doc<T>> {
    const entry = await this.#existing(collection, id);
    return this.#write(entry, await entry.c.parse(input));
  }

  async update<T>(collection: Collection<T>, id: string, change: (data: T) => unknown): Promise<Doc<T>> {
    const entry = await this.#existing(collection, id);
    return this.#write(entry, await entry.c.parse(change(structuredClone(current(entry)!.data))));
  }

  async delete<T>(collection: Collection<T>, id: string): Promise<boolean> {
    const entry = await this.#entry(collection, id);
    if (!current(entry)) return false;
    entry.next = null;
    return true;
  }

  async #entry<T>(collection: Collection<T>, id: string): Promise<Entry<T>> {
    if (this.#closed) throw new Error('Transaction is already finished');
    const c = collection[internals];
    if (c.store !== this.#store) throw new Error(`Collection ${c.name} belongs to another database`);
    const key = c.key(id);
    const known = this.#entries.get(key);
    if (known) return known as Entry<T>;
    const snap = await c.read(id);
    if (snap.locked) throw new ConflictError(`${c.name}/${id} is held by another transaction`, { cause: 'stale' });
    const entry: Entry<T> = { c, id, key, snap, next: undefined };
    this.#entries.set(key, entry as Entry);
    return entry;
  }

  async #existing<T>(collection: Collection<T>, id: string): Promise<Entry<T>> {
    const entry = await this.#entry(collection, id);
    if (!current(entry)) throw new NotFoundError(`${collection.name}/${id} not found`);
    return entry;
  }

  #write<T>(entry: Entry<T>, data: T): Doc<T> {
    const advanced = entry.next ?? null;
    entry.next = advanced
      ? { ...advanced, updatedAt: isoNow(clockOf(this.#store)), data }
      : entry.c.successor(entry.next === null ? null : entry.snap.envelope, entry.id, data);
    return entry.c.toDoc(entry.next, '');
  }

  /** @internal */
  async commit(): Promise<void> {
    if (this.#closed) throw new Error('Transaction is already finished');
    this.#closed = true;
    const entries = [...this.#entries.values()];
    const written = entries.filter((e) => e.next !== undefined);
    const readOnly = entries.filter((e) => e.next === undefined);
    if (!written.length) return readOnly.length > 1 ? this.#validate(readOnly) : undefined;
    if (written.length === 1 && !readOnly.length) return this.#single(written[0]!);

    const record: TxRecord = {
      status: 'pending',
      at: isoNow(clockOf(this.#store)),
      expires: isoIn(this.#timeoutSeconds, clockOf(this.#store)),
      docs: written.map((e) => e.key),
    };
    const recordPut = this.#store.put(recordKey(this.id), JSON.stringify(record), { ifNoneMatch: '*', contentType: JSON_TYPE });
    const preparations = written.map(async (entry): Promise<Write> => {
      // Created and deleted again: the intent only guards the absence.
      const lockOnly = entry.next === null && !entry.snap.envelope;
      const prepared = lockOnly ? null : await entry.c.prepare(entry.snap.envelope, entry.snap.etag, entry.next!, this.#context(entry.c));
      const next = lockOnly ? entry.snap.raw : (prepared!.raw ?? tombstoneBody(prepared!.at));
      return { entry, prepared, next, intent: JSON.stringify({ pending: { tx: this.id, prev: entry.snap.raw, next } satisfies Pending }) };
    });
    const [recorded, ...prepared] = await Promise.allSettled([recordPut, ...preparations]);
    const writes = prepared.flatMap((r) => (r.status === 'fulfilled' ? [r.value as Write] : []));
    if (recorded!.status === 'rejected') {
      // No intent was written; a record that may exist after all just expires.
      await Promise.all(writes.map((w) => (w.prepared ? w.entry.c.discard(w.prepared) : undefined))).catch(() => {});
      throw recorded!.reason;
    }
    let recordEtag = (recorded!.value as { etag: string }).etag;
    try {
      const failedPrepare = prepared.find((r) => r.status === 'rejected');
      if (failedPrepare) throw failedPrepare.reason;
      // allSettled: abort only once no intent write is in flight.
      const placed = await Promise.allSettled(
        writes.map(async (w) => {
          // On an empty key the intent is a create, signed with the time its claims recorded.
          const condition =
            w.entry.snap.etag === null ? { ifNoneMatch: '*' as const, ...(w.prepared && { requestTime: w.prepared.at }) } : { ifMatch: w.entry.snap.etag };
          try {
            ({ etag: w.intentEtag } = await this.#store.put(w.entry.key, w.intent, { ...condition, contentType: JSON_TYPE }));
          } catch (error) {
            throw error instanceof PreconditionFailedError ? stale(w.entry) : error;
          }
        }),
      );
      const failed = placed.find((r) => r.status === 'rejected');
      if (failed) throw failed.reason;
      await this.#validate(readOnly);
      ({ etag: recordEtag } = await this.#store
        .put(recordKey(this.id), JSON.stringify({ ...record, status: 'committed' }), { ifMatch: recordEtag, contentType: JSON_TYPE })
        .catch((error: unknown) => {
          throw error instanceof PreconditionFailedError ? new ConflictError(`transaction ${this.id} was aborted (expired)`, { cause: 'stale' }) : error;
        }));
    } catch (error) {
      if ((await this.#abort(record, recordEtag, writes)) === 'aborted') throw error;
      // The commit point was reached after all (its response got lost): finish the commit.
    }
    await this.#rollForward(writes);
  }

  /** One written document and no other reads: a plain conditional write, no record or intent. */
  async #single(entry: Entry): Promise<void> {
    if (entry.next === null && !entry.snap.envelope) return; // created and deleted again: nothing to write
    try {
      await entry.c.commit(entry.snap, entry.next!);
    } catch (error) {
      if (error instanceof ConflictError && (error.cause === 'stale' || error.cause === 'exists')) throw stale(entry);
      throw error;
    }
  }

  #context<T>(c: CollectionInternals<T>): TxContext<T> {
    return {
      id: this.id,
      nextOf: (id) => {
        const entry = this.#entries.get(c.key(id));
        return entry?.c.name === c.name ? (entry.next as Envelope<T> | null | undefined) : undefined;
      },
    };
  }

  async #validate(readOnly: Entry[]): Promise<void> {
    await Promise.all(
      readOnly.map(async (entry) => {
        const head = await this.#store.head(entry.key);
        if ((head?.etag ?? null) !== entry.snap.etag) throw stale(entry);
      }),
    );
  }

  async #rollForward(writes: Write[]): Promise<void> {
    const forwarded = await Promise.all(
      writes.map(async ({ entry, next, intentEtag }) => {
        try {
          if (next === null) await this.#store.delete(entry.key, { ifMatch: intentEtag! });
          else await this.#store.put(entry.key, next, { ifMatch: intentEtag!, contentType: JSON_TYPE });
        } catch (error) {
          if (!(error instanceof PreconditionFailedError)) {
            this.#log.warn('roll-forward failed; readers will complete it', { key: entry.key, error });
            return false;
          }
        }
        return true;
      }),
    );
    await Promise.all([
      ...writes.map(({ entry, prepared }, i) =>
        prepared && forwarded[i]
          ? entry.c.settle(prepared.next, prepared.prev).catch((error: unknown) => this.#log.warn('cleanup failed', { key: entry.key, error }))
          : undefined,
      ),
      forwarded.every(Boolean) ? this.#store.delete(recordKey(this.id)).catch(() => {}) : undefined,
    ]);
  }

  /** Abort unless the commit point was already reached, undoing everything that definitely happened. */
  async #abort(record: TxRecord, recordEtag: string, writes: Write[]): Promise<'aborted' | 'committed'> {
    try {
      await this.#store.put(recordKey(this.id), JSON.stringify({ ...record, status: 'aborted' }), { ifMatch: recordEtag, contentType: JSON_TYPE });
    } catch (error) {
      if (!(error instanceof PreconditionFailedError)) {
        this.#log.warn('abort failed; the transaction expires and readers roll it back', { error });
        return 'aborted';
      }
      const now = await this.#store.get(recordKey(this.id));
      if (now && (JSON.parse(decode(now.body)) as TxRecord).status === 'committed') return 'committed';
    }
    await Promise.all(
      writes.map(async ({ entry, prepared }) => {
        try {
          const obj = await this.#store.get(entry.key);
          const stored = obj && (JSON.parse(decode(obj.body)) as { pending?: Pending });
          if (obj && stored?.pending?.tx === this.id) {
            if (entry.snap.raw === null) await this.#store.delete(entry.key, { ifMatch: obj.etag });
            else await this.#store.put(entry.key, entry.snap.raw, { ifMatch: obj.etag, contentType: JSON_TYPE });
          }
          if (prepared) await entry.c.discard(prepared);
        } catch (error) {
          this.#log.warn('rollback failed; readers will complete it', { key: entry.key, error });
        }
      }),
    );
    await this.#store.delete(recordKey(this.id)).catch(() => {});
    return 'aborted';
  }
}

const current = <T>(entry: Entry<T>): Envelope<T> | null => (entry.next !== undefined ? entry.next : entry.snap.envelope);

const stale = (entry: Entry) => new ConflictError(`${entry.c.name}/${entry.id} was modified concurrently`, { cause: 'stale' });

const raise = (error: Error): never => {
  throw error;
};
