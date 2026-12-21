import { setTimeout as sleep } from 'node:timers/promises';
import { LockedError, PreconditionFailedError } from '../errors.ts';
import { ulidTime, ulidTimeOf } from '../ids.ts';
import { type Logger, silentLogger } from '../logger.ts';
import type { ObjectStore } from '../storage/types.ts';
import { clockOf, epochMs, isoNow } from '../time.ts';
import { Lock } from './lock.ts';
import { APPEND_WINDOW_MS, type LogEntry } from './log.ts';

export type Handler<E> = (entries: LogEntry<E>[], context: { signal: AbortSignal }) => Promise<void> | void;

export interface RunOnceOptions {
  /** Entries per handler call. Default 100 (max 1000, one listing page). */
  batchSize?: number;
  /** Re-scan this far behind the cursor for late-visible entries (delivered out of order). Must exceed the append window plus twice the clock uncertainty. Default 15 000. */
  lookbackMs?: number;
  /** Hold back entries younger than this (e.g. to batch more per call). Default 0. */
  settleMs?: number;
  /** Lease ttl for the consumer lock. Default 30. */
  lockTtlSeconds?: number;
  /** How long to wait for the lease if another replica holds it. Default 0. */
  waitMs?: number;
  signal?: AbortSignal;
}

export interface ConsumeOptions extends Omit<RunOnceOptions, 'waitMs'> {
  /** Pause between polls when caught up, and between lease attempts on standby. Default 1000. */
  pollMs?: number;
  /** First retry delay after a handler or storage failure; doubles up to maxBackoffMs. Default 1000. */
  retryBaseMs?: number;
  maxBackoffMs?: number;
  /** Called on every failed batch (after logging); the batch is retried. */
  onError?: (error: unknown, attempt: number) => void;
  logger?: Logger;
}

export interface ConsumerTarget {
  store: ObjectStore;
  prefix: string;
  lockName: string;
  cursorKey: string;
  readCursor(): Promise<Cursor | null>;
}

/** Committed position at `_meta/consumers/<stream>/<name>.json`. `recent`: delivered ids inside the lookback window behind `after`; every id up to `floor` counts as delivered. */
export interface Cursor {
  etag: string;
  after: string;
  recent?: string[];
  floor?: string;
}

const idOf = (key: string, prefix: string) => key.slice(prefix.length, -'.json'.length);

/**
 * Deliver the next batch, then commit the cursor conditionally; returns the count (0: caught up).
 * At-least-once: a crash between handler and commit redelivers.
 *
 * Why late entries are not lost: an entry gets its id (time t, clock error <= u) before its write
 * lands, and `append` guarantees it lands by t + u + W (APPEND_WINDOW_MS) or is re-announced under
 * a fresh id. A cursor `after` came from a listing at server time >= after - u, so an entry missing
 * from it has t > after - (W + 2u). Each poll re-lists from after - lookbackMs (>= W + 2u) and
 * delivers what `recent` lacks.
 */
export async function processBatch<E>(
  target: ConsumerTarget,
  handler: Handler<E>,
  lock: Lock,
  { batchSize = 100, lookbackMs = 15_000, settleMs = 0, signal }: Pick<RunOnceOptions, 'batchSize' | 'lookbackMs' | 'settleMs' | 'signal'> = {},
): Promise<number> {
  if (!(lookbackMs > APPEND_WINDOW_MS)) throw new RangeError(`lookbackMs must exceed the append window (${APPEND_WINDOW_MS} ms) plus clock uncertainty`);
  const limit = Math.min(batchSize, 1000);
  const cursor = await target.readCursor();
  const recent = new Set(cursor?.recent);
  const floor = cursor ? (cursor.recent === undefined ? cursor.after : cursor.floor) : undefined;
  const delivered = (id: string) => (floor !== undefined && id <= floor) || recent.has(id);
  const settled = epochMs(clockOf(target.store)) - settleMs;

  const late: string[] = [];
  const fresh: string[] = [];
  const startAfter = cursor ? `${target.prefix}${ulidTime(ulidTimeOf(cursor.after) - lookbackMs)}` : undefined;
  scan: for (let token: string | undefined, first = true; first || token; first = false) {
    const page = await target.store.list({
      prefix: target.prefix,
      startAfter,
      maxKeys: 1000,
      ...(token && { continuationToken: token }),
    });
    for (const { key } of page.objects) {
      const id = idOf(key, target.prefix);
      if (cursor && id <= cursor.after) {
        if (!delivered(id)) late.push(id);
      } else {
        if (ulidTimeOf(id) > settled) break scan; // newer ones are not settled either
        fresh.push(id);
      }
      if (late.length + fresh.length >= limit) break scan;
    }
    token = page.nextToken;
  }
  const ids = [...late, ...fresh];
  if (ids.length === 0) return 0;

  const bodies = await Promise.all(ids.map((id) => target.store.get(`${target.prefix}${id}.json`)));
  const entries = bodies.flatMap((obj) => (obj ? [JSON.parse(new TextDecoder().decode(obj.body)) as LogEntry<E>] : []));
  const handlerSignal = signal ? AbortSignal.any([signal, lock.signal]) : lock.signal;
  if (entries.length > 0) await handler(entries, { signal: handlerSignal });

  // Never commit without the lease: a new holder may be past or before this batch.
  if (lock.signal.aborted) throw lock.signal.reason;
  const after = fresh.at(-1) ?? cursor!.after;
  // Only ids the next polls still scan need remembering.
  const horizon = ulidTimeOf(after) - lookbackMs;
  const keep = [...recent, ...ids].filter((id) => ulidTimeOf(id) >= horizon).sort();
  const nextFloor = floor !== undefined && ulidTimeOf(floor) >= horizon ? floor : undefined;
  try {
    await target.store.put(
      target.cursorKey,
      JSON.stringify({
        after,
        recent: keep,
        ...(nextFloor !== undefined && { floor: nextFloor }),
        at: isoNow(clockOf(target.store)),
      }),
      {
        ...(cursor ? { ifMatch: cursor.etag } : { ifNoneMatch: '*' as const }),
        contentType: 'application/json',
      },
    );
  } catch (error) {
    if (!(error instanceof PreconditionFailedError)) throw error;
    throw new LockedError(`Cursor of consumer lease "${target.lockName}" was moved by someone else`);
  }
  return ids.length;
}

export async function runOnce<E>(target: ConsumerTarget, handler: Handler<E>, options: RunOnceOptions = {}): Promise<number> {
  const { batchSize = 100, lockTtlSeconds = 30, waitMs = 0, signal } = options;
  await using lock = await Lock.acquire(target.store, target.lockName, {
    ttlSeconds: lockTtlSeconds,
    waitMs,
  });
  let total = 0;
  for (;;) {
    signal?.throwIfAborted();
    const n = await processBatch(target, handler, lock, options);
    total += n;
    if (n < Math.min(batchSize, 1000)) return total;
  }
}

/** Background consumer started by `EventLog.consume()`. */
export class Consumer implements AsyncDisposable {
  /** Resolves once stopped and the lease is released; never rejects. */
  readonly done: Promise<void>;
  #processed = 0;
  #active = false;
  readonly #stop = new AbortController();

  constructor(target: ConsumerTarget, handler: Handler<never>, options: ConsumeOptions) {
    if (options.signal) {
      if (options.signal.aborted) this.#stop.abort();
      else
        options.signal.addEventListener('abort', () => this.#stop.abort(), {
          once: true,
        });
    }
    this.done = this.#run(target, handler, options);
  }

  /** Entries committed since start. */
  get processed(): number {
    return this.#processed;
  }

  /** True while this replica holds the consumer lease. */
  get active(): boolean {
    return this.#active;
  }

  /** Stop (the running handler sees an aborted signal) and release the lease. */
  async stop(): Promise<void> {
    this.#stop.abort();
    await this.done;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }

  async #run(target: ConsumerTarget, handler: Handler<never>, options: ConsumeOptions): Promise<void> {
    const { pollMs = 1000, retryBaseMs = 1000, maxBackoffMs = 60_000, lockTtlSeconds = 30, batchSize = 100, onError } = options;
    const log = (options.logger ?? silentLogger).child({
      consumer: target.lockName,
    });
    const stopped = this.#stop.signal;
    let failures = 0;
    const fail = async (error: unknown) => {
      failures++;
      log.error('consumer batch failed; retrying', {
        error,
        attempt: failures,
      });
      try {
        onError?.(error, failures);
      } catch {}
      await pause(Math.min(maxBackoffMs, retryBaseMs * 2 ** (failures - 1)) * (0.5 + Math.random()), stopped);
    };

    while (!stopped.aborted) {
      let lock: Lock;
      try {
        lock = await Lock.acquire(target.store, target.lockName, {
          ttlSeconds: lockTtlSeconds,
        });
      } catch (error) {
        if (error instanceof LockedError)
          await pause(pollMs, stopped); // standby
        else await fail(error);
        continue;
      }
      this.#active = true;
      const signal = AbortSignal.any([stopped, lock.signal]);
      let lost = false;
      try {
        while (!signal.aborted) {
          try {
            const n = await processBatch(target, handler, lock, {
              ...options,
              signal: stopped,
            });
            this.#processed += n;
            failures = 0;
            if (n < Math.min(batchSize, 1000)) await pause(pollMs, signal);
          } catch (error) {
            if (stopped.aborted) break; // handler gave up because we are stopping; redelivered later
            if (lock.signal.aborted || error instanceof LockedError) {
              log.warn('consumer lease lost; standing by', { error });
              lost = true;
              break;
            }
            await fail(error);
          }
        }
      } finally {
        this.#active = false;
        await lock.release().catch((error: unknown) => log.warn('consumer lease release failed', { error }));
      }
      if (lost) await pause(pollMs, stopped);
    }
  }
}

const pause = (ms: number, signal: AbortSignal): Promise<void> => sleep(ms, undefined, { signal }).catch(() => {});
