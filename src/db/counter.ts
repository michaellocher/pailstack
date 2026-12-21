import { PreconditionFailedError, StorageError, ValidationError } from '../errors.ts';
import { assertId, assertName, ulid } from '../ids.ts';
import { listAll, type ObjectStore } from '../storage/types.ts';
import { clockOf, epochMs } from '../time.ts';
import { jitter, MAX_REQUEST_AGE_SECONDS } from './collection.ts';
import { forEachConcurrent } from './pipeline.ts';

export interface CounterOptions {
  /** Objects each value is spread over (writers pick one at random; reads cost a LIST plus a GET per shard). Default 16, max 256; changing it later is safe. */
  shards?: number;
  /** Conditional-write attempts per add, then the last error is thrown; if ambiguous (timeout, 5xx), the add may still have landed. Default 10. */
  retries?: number;
}

/** Stored shard: partial sum, plus per writer the id and time of its last write (to detect that an ambiguous write landed). */
interface Shard {
  v: number;
  by?: Record<string, { w: string; t: number }>;
}

/** Writer entries expire after this (the data layer's bound for late writes); a writer re-reads far sooner. */
const WRITER_TTL_MS = MAX_REQUEST_AGE_SECONDS * 1000;

const ambiguous = (error: unknown) => (error instanceof PreconditionFailedError || error instanceof StorageError) && error.ambiguous;

/**
 * Sharded counters for hot values: `add()` writes one of `shards` objects at
 * `counters/<name>/<key>/<shard>.json`, `value()` sums them.
 *
 * - Exact: adds are conditional writes; after an ambiguous failure the writer stays on its shard
 *   and checks its own entry before retrying, so no add counts twice. Only if all `retries` fail
 *   ambiguously does `add()` throw without knowing the outcome.
 * - Concurrent adds to a key in one process are combined into one write.
 * - `value()` is no snapshot: it includes every add completed before it started.
 */
export class Counter {
  readonly name: string;
  readonly #store: ObjectStore;
  readonly #shards: number;
  readonly #retries: number;
  readonly #pending = new Map<string, { delta: number; waiters: PromiseWithResolvers<void>[] }>();
  /** This writer's id in the shards' `by` maps; its writes per key are sequential (see #flush). */
  readonly #writer = ulid();

  constructor(store: ObjectStore, name: string, { shards = 16, retries = 10 }: CounterOptions = {}) {
    this.name = assertName(name, 'counter name');
    if (!Number.isInteger(shards) || shards < 1 || shards > 256) throw new ValidationError(`Invalid shard count ${shards} (1..256)`);
    this.#store = store;
    this.#shards = shards;
    this.#retries = retries;
  }

  #prefix = (key: string) => `counters/${this.name}/${assertId(key)}/`;

  /** Adds `n` (an integer, may be negative) to `key`; resolves once durable. */
  add(key: string, n = 1): Promise<void> {
    try {
      if (!Number.isSafeInteger(n)) throw new ValidationError(`Invalid counter increment ${n}`);
      this.#prefix(key);
    } catch (error) {
      return Promise.reject(error);
    }
    const waiter = Promise.withResolvers<void>();
    const pending = this.#pending.get(key);
    if (pending) {
      pending.delta += n;
      pending.waiters.push(waiter);
    } else {
      this.#pending.set(key, { delta: n, waiters: [waiter] });
      void this.#flush(key);
    }
    return waiter.promise;
  }

  async #flush(key: string): Promise<void> {
    for (;;) {
      const batch = this.#pending.get(key);
      if (!batch) return;
      // Adds arriving while this round writes start the next round.
      this.#pending.set(key, { delta: 0, waiters: [] });
      try {
        if (batch.delta !== 0) await this.#write(key, batch.delta);
        for (const w of batch.waiters) w.resolve();
      } catch (error) {
        for (const w of batch.waiters) w.reject(error);
      }
      if (this.#pending.get(key)!.waiters.length === 0) {
        this.#pending.delete(key);
        return;
      }
    }
  }

  async #write(key: string, delta: number): Promise<void> {
    const write = ulid();
    let shard = this.#pick();
    let sticky = false;
    for (let attempt = 0; ; attempt++) {
      const shardKey = `${this.#prefix(key)}${shard}.json`;
      const current = await this.#store.get(shardKey);
      const state: Shard = current ? (JSON.parse(new TextDecoder().decode(current.body)) as Shard) : { v: 0 };
      if (sticky && state.by?.[this.#writer]?.w === write) return; // the ambiguous attempt did land
      const now = epochMs(clockOf(this.#store));
      const by: Record<string, { w: string; t: number }> = {};
      for (const [writer, entry] of Object.entries(state.by ?? {})) if (now - entry.t < WRITER_TTL_MS) by[writer] = entry;
      by[this.#writer] = { w: write, t: now };
      const next: Shard = { v: state.v + delta, by };
      try {
        await this.#store.put(shardKey, JSON.stringify(next), {
          contentType: 'application/json',
          ...(current ? { ifMatch: current.etag } : { ifNoneMatch: '*' as const }),
        });
        return;
      } catch (error) {
        const unsure = ambiguous(error);
        if (!unsure && !(error instanceof PreconditionFailedError)) throw error;
        if (attempt >= this.#retries) throw error;
        // An unsure write is conditional on the state we read, so it lands on this shard or never:
        // stay here, and the next read shows whether it landed.
        if (unsure) sticky = true;
        if (!sticky) shard = this.#pick();
        await jitter(Math.min(attempt, 4));
      }
    }
  }

  #pick = () => Math.floor(Math.random() * this.#shards);

  /** Sum of all shards of `key`. */
  async value(key: string): Promise<number> {
    let sum = 0;
    await forEachConcurrent(
      listAll(this.#store, { prefix: this.#prefix(key) }),
      async ({ key: shardKey }) => {
        const obj = await this.#store.get(shardKey);
        if (obj) sum += (JSON.parse(new TextDecoder().decode(obj.body)) as Shard).v;
      },
      16,
    );
    return sum;
  }

  /** Deletes all shards of `key`. Not atomic: concurrent adds may survive. */
  async reset(key: string): Promise<void> {
    for await (const { key: shardKey } of listAll(this.#store, { prefix: this.#prefix(key) })) await this.#store.delete(shardKey);
  }
}
