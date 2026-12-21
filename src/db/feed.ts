import { setTimeout as sleep } from 'node:timers/promises';
import { ValidationError } from '../errors.ts';
import { ulid, ulidTime, ulidTimeOf } from '../ids.ts';
import type { Logger } from '../logger.ts';
import { listAll, type ObjectStore } from '../storage/types.ts';
import { epochMs, syncedClock } from '../time.ts';

/**
 * Change feed for read caches: which document keys changed, not their new content.
 *
 *   _changes/<ulid>.<base64url(JSON keys)>   small batch, keys in the name (no GET)
 *   _changes/<ulid>.json                     large batch, keys in the body
 *
 * Writers announce every document write (failed or ambiguous ones too: extra invalidation is
 * harmless). Not needed for correctness: a lost batch only leaves other replicas stale until `maxStaleMs`.
 */
export const CHANGES_PREFIX = '_changes/';

export interface ReadCacheOptions {
  /** Upper bound on staleness: cached documents are served without asking S3 for at most this long. Default 30 000. */
  maxStaleMs?: number;
  /** Publish and follow the change feed. Default true. */
  feed?: boolean;
  /** Feed LIST interval. Default 1000. */
  pollMs?: number;
  /** Write batching time before appending to the feed. Default 100. */
  flushMs?: number;
  /** Each poll re-lists this window to catch late appends. Default 15 000. */
  lookbackMs?: number;
  /** Feed batches older than this are deleted. Default 10 min. */
  retentionMs?: number;
  /** Cache size limits, see CacheOptions. */
  maxBytes?: number;
  maxEntries?: number;
}

/** Keys the feed announces: documents (`c/<name>/d/...`, starting at `from`). */
export const isChangeKey = (key: string, from = 0): boolean => {
  // /^c\/[^/]+\/d\// without regex or slice: hot path.
  if (!key.startsWith('c/', from)) return false;
  const slash = key.indexOf('/', from + 2);
  return slash > from + 2 && key.startsWith('d/', slash + 1);
};

const NAME_LIMIT = 700;

export { ulidTime, ulidTimeOf };

export class ChangeFeed {
  readonly #store: ObjectStore;
  readonly #onChange: (key: string) => void;
  readonly #log: Logger;
  readonly #pollMs: number;
  readonly #flushMs: number;
  readonly #lookbackMs: number;
  readonly #retentionMs: number;
  readonly #maxStaleMs: number;
  readonly #pending = new Set<string>();
  /** Applied feed objects by key with their time (pruned outside the window). */
  readonly #seen = new Map<string, number>();
  readonly #stop = new AbortController();
  #timer: ReturnType<typeof setTimeout> | undefined;
  #flushing: Promise<void> = Promise.resolve();
  #lastOk: number | undefined;
  #nextPrune = 0;
  #loop: Promise<void> | undefined;

  constructor(store: ObjectStore, onChange: (key: string) => void, options: ReadCacheOptions, logger: Logger) {
    this.#store = store;
    this.#onChange = onChange;
    this.#log = logger;
    this.#pollMs = positive(options.pollMs ?? 1000, 'pollMs');
    this.#flushMs = positive(options.flushMs ?? 100, 'flushMs');
    this.#lookbackMs = positive(options.lookbackMs ?? 15_000, 'lookbackMs');
    this.#retentionMs = positive(options.retentionMs ?? 10 * 60_000, 'retentionMs');
    this.#maxStaleMs = positive(options.maxStaleMs ?? 30_000, 'maxStaleMs');
    if (this.#retentionMs < 2 * (this.#lookbackMs + this.#maxStaleMs)) {
      throw new ValidationError('readCache.retentionMs must be at least twice lookbackMs + maxStaleMs');
    }
  }

  /** Start polling (unref'd). */
  start(): void {
    this.#loop ??= (async () => {
      const signal = this.#stop.signal;
      while (!signal.aborted) {
        await this.poll().catch((error: unknown) => this.#log.warn('change feed poll failed', { error }));
        await sleep(this.#pollMs, undefined, { ref: false, signal }).catch(() => {});
      }
    })();
  }

  /** Announce a written document key (batched). */
  record(key: string): void {
    if (!isChangeKey(key) || this.#stop.signal.aborted) return;
    this.#pending.add(key);
    if (this.#timer) return;
    this.#timer = setTimeout(() => void this.flush(), this.#flushMs);
    this.#timer.unref();
  }

  /** Append the batched keys now. Never throws. */
  flush(): Promise<void> {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    if (this.#pending.size === 0) return this.#flushing;
    const keys = [...this.#pending];
    this.#pending.clear();
    this.#flushing = this.#flushing.then(() =>
      this.#append(keys).catch((error: unknown) =>
        this.#log.warn('change feed append failed', {
          keys: keys.length,
          error,
        }),
      ),
    );
    return this.#flushing;
  }

  async #append(keys: string[]): Promise<void> {
    const encoded = Buffer.from(JSON.stringify(keys)).toString('base64url');
    const inName = encoded.length <= NAME_LIMIT;
    // A batch landing later than half the lookback may be missed by pollers: announce again.
    for (let attempt = 1; attempt <= 3; attempt++) {
      const clock = await syncedClock(this.#store);
      const started = performance.now();
      const key = `${CHANGES_PREFIX}${ulid(epochMs(clock))}.${inName ? encoded : 'json'}`;
      await this.#store.put(key, inName ? '' : JSON.stringify(keys), {
        ifNoneMatch: '*',
        contentType: 'application/json',
      });
      if (performance.now() - started < this.#lookbackMs / 2) return;
    }
  }

  /** List the window once and invalidate the keys of unseen batches; returns their count. */
  async poll(): Promise<number> {
    const now = epochMs(await syncedClock(this.#store));
    const from = Math.max(Math.min(now, this.#lastOk ?? now) - this.#lookbackMs, now - this.#maxStaleMs - this.#lookbackMs);
    let invalidated = 0;
    for await (const { key } of listAll(this.#store, {
      prefix: CHANGES_PREFIX,
      startAfter: CHANGES_PREFIX + ulidTime(from),
    })) {
      if (this.#seen.has(key)) continue;
      const name = key.slice(CHANGES_PREFIX.length);
      const dot = name.indexOf('.');
      const payload = name.slice(dot + 1);
      let keys: unknown;
      try {
        if (payload === 'json') {
          const obj = await this.#store.get(key);
          if (!obj) continue; // pruned meanwhile
          keys = JSON.parse(new TextDecoder().decode(obj.body));
        } else keys = JSON.parse(Buffer.from(payload, 'base64url').toString());
      } catch (error) {
        this.#log.warn('change feed batch unreadable', { key, error });
        keys = [];
      }
      this.#seen.set(key, ulidTimeOf(name));
      for (const changed of Array.isArray(keys) ? keys : []) {
        if (typeof changed !== 'string') continue;
        this.#onChange(changed);
        invalidated++;
      }
    }
    for (const [key, at] of this.#seen) if (at < from - this.#lookbackMs) this.#seen.delete(key);
    this.#lastOk = now;
    if (now >= this.#nextPrune) {
      // Spread cleanup over replicas.
      this.#nextPrune = now + (this.#retentionMs / 2) * (0.5 + Math.random());
      await this.prune(now).catch((error: unknown) => this.#log.debug('change feed cleanup skipped', { error }));
    }
    return invalidated;
  }

  /** Delete batches older than the retention; returns how many. */
  async prune(now?: number): Promise<number> {
    const cutoff = CHANGES_PREFIX + ulidTime((now ?? epochMs(await syncedClock(this.#store))) - this.#retentionMs);
    let removed = 0;
    for await (const { key } of listAll(this.#store, {
      prefix: CHANGES_PREFIX,
    })) {
      if (key >= cutoff) break;
      await this.#store.delete(key);
      removed++;
    }
    return removed;
  }

  /** Flush pending announcements and stop polling. */
  async close(): Promise<void> {
    await this.flush();
    this.#stop.abort();
    await this.#loop;
  }
}

/** Wrap `store` so every put/delete of a document key is announced on `feed` afterwards, whatever its outcome. */
export function announcing(store: ObjectStore, feed: ChangeFeed): ObjectStore {
  const put: ObjectStore['put'] = (key, body, options) => store.put(key, body, options).finally(() => feed.record(key));
  const del: ObjectStore['delete'] = (key, options) => store.delete(key, options).finally(() => feed.record(key));
  return new Proxy(store, {
    get(target, prop) {
      if (prop === 'put') return put;
      if (prop === 'delete') return del;
      const value = Reflect.get(target, prop, target) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

function positive(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) throw new ValidationError(`readCache.${name} must be a positive number`);
  return value;
}
