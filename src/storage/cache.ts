import { type Clock, defaultClock } from '../time.ts';
import type { Body, DeleteOptions, ObjectStore, PutOptions, StoredObject } from './types.ts';

/** Optional backend capability: conditional GET; `'not-modified'` on 304. Without it, revalidation is HEAD + ETag compare. */
export interface ConditionalGet {
  getIfNoneMatch(key: string, etag: string): Promise<StoredObject | 'not-modified' | null>;
}

export interface CacheOptions {
  /** Upper bound for cached body bytes (LRU eviction). Default 64 MiB. */
  maxBytes?: number;
  /** Upper bound for cached objects. Default 10 000. */
  maxEntries?: number;
  /** Serve cached objects without a request for this long; up to `ttlMs` stale w.r.t. other writers. Default 0: always revalidate. */
  ttlMs?: number;
  /** Only keys for which this returns true are cached; others pass through. Default: all. */
  cacheable?: (key: string) => boolean;
  /** Wall clock compared with `performance.now()` to detect suspensions. */
  clock?: Clock;
}

export interface CacheStats {
  hits: number;
  misses: number;
  revalidations: number;
  evictions: number;
  entries: number;
  bytes: number;
}

interface Entry {
  body: Uint8Array;
  etag: string;
  contentType: string | undefined;
  checkedAt: number;
}

/** Every method not listed here counts as a write. */
const READ_ONLY = new Set<PropertyKey>(['get', 'getIfNoneMatch', 'getStream', 'head', 'list', 'presign']);

/** A wall-clock jump this much beyond the monotonic clock's (suspension) drops every entry: TTL ages are unknown. */
const SUSPEND_SLACK_MS = 1000;

const hasConditionalGet = (store: ObjectStore): store is ObjectStore & ConditionalGet =>
  typeof (store as Partial<ConditionalGet>).getIfNoneMatch === 'function';

export interface CachedStore extends ObjectStore {}

/**
 * ETag-revalidating read cache in front of any ObjectStore.
 *
 * - `get()` is answered from memory if the ETag is unchanged: one conditional GET (or HEAD)
 *   per read, none within `ttlMs`.
 * - Writes through the wrapper (and any method not known to be read-only) invalidate the key
 *   before and after; a read overlapping a write never populates the cache, so this instance
 *   never serves data older than its own write. Other writers are seen on the next revalidation.
 * - `getStream`, `head`, `list` and keys rejected by `cacheable` pass through uncached.
 */
// biome-ignore lint/suspicious/noUnsafeDeclarationMerging: the interface types the methods the constructor's Proxy forwards to the wrapped store
export class CachedStore {
  readonly #store: ObjectStore;
  readonly #maxBytes: number;
  readonly #maxEntries: number;
  readonly #ttlMs: number;
  readonly #cacheable: (key: string) => boolean;
  readonly #clock: Clock;
  /** Wall and monotonic time at the last TTL hit. */
  #seen: { wall: number; mono: number } | undefined;
  readonly #entries = new Map<string, Entry>();
  /** Reads in flight per key; a write marks them dirty so they don't populate the cache. */
  readonly #reads = new Map<string, Set<{ dirty: boolean }>>();
  /** The same cache with `get()` always revalidating (`ttlMs: 0`); for reads correctness depends on. */
  readonly strict: ObjectStore;
  #bytes = 0;
  #stats = { hits: 0, misses: 0, revalidations: 0, evictions: 0 };

  constructor(
    store: ObjectStore,
    { maxBytes = 64 * 1024 * 1024, maxEntries = 10_000, ttlMs = 0, cacheable = () => true, clock = defaultClock }: CacheOptions = {},
  ) {
    this.#store = store;
    this.#cacheable = cacheable;
    this.#clock = clock;
    this.#maxBytes = maxBytes;
    this.#maxEntries = maxEntries;
    this.#ttlMs = ttlMs;
    const strictGet = (key: string) => this.#get(key, 0);
    // Delegate what this class does not define (presign, multipart, ...). Unknown methods count
    // as writes: they invalidate every string argument, or the whole cache if there is none.
    const handler = (strict: boolean): ProxyHandler<this> => ({
      get: (target, prop) => {
        if (strict && prop === 'get') return strictGet;
        if (strict && prop === 'strict') return undefined;
        if (prop in target) {
          const value = Reflect.get(target, prop, target) as unknown;
          return typeof value === 'function' ? value.bind(target) : value;
        }
        const value = Reflect.get(store, prop, store) as unknown;
        if (typeof value !== 'function') return value;
        if (READ_ONLY.has(prop)) return value.bind(store);
        return (...args: unknown[]) =>
          target.#writeAll(
            args.filter((arg) => typeof arg === 'string'),
            () => value.apply(store, args),
          );
      },
      has: (target, prop) => prop in target || prop in store,
    });
    this.strict = new Proxy(this, handler(true)) as unknown as ObjectStore;
    // biome-ignore lint/correctness/noConstructorReturn: the Proxy is the public instance (delegation); a factory would break `new CachedStore()`
    return new Proxy(this, handler(false));
  }

  /** Drop one key. */
  invalidate(key: string): void {
    this.#invalidate(key);
  }

  get stats(): CacheStats {
    return { ...this.#stats, entries: this.#entries.size, bytes: this.#bytes };
  }

  /** Drop everything. */
  clear(): void {
    this.#entries.clear();
    this.#bytes = 0;
    for (const tokens of this.#reads.values()) for (const token of tokens) token.dirty = true;
  }

  get(key: string): Promise<StoredObject | null> {
    return this.#get(key, this.#ttlMs);
  }

  async #get(key: string, ttlMs: number): Promise<StoredObject | null> {
    if (!this.#cacheable(key)) return this.#store.get(key);
    if (ttlMs > 0) this.#checkSuspended();
    const cached = this.#entries.get(key);
    if (cached && ttlMs > 0 && performance.now() - cached.checkedAt < ttlMs) {
      this.#touch(key, cached);
      this.#stats.hits++;
      return copy(cached);
    }
    const token = { dirty: false };
    const tokens = this.#reads.getOrInsertComputed(key, () => new Set());
    tokens.add(token);
    try {
      const result = await this.#fetch(key, cached);
      if (!token.dirty) {
        if (result) this.#set(key, result.object, result.checkedAt);
        else this.#drop(key);
      }
      return result && copy(result.object);
    } finally {
      tokens.delete(token);
      if (tokens.size === 0) this.#reads.delete(key);
    }
  }

  async #fetch(key: string, cached: Entry | undefined): Promise<{ object: StoredObject; checkedAt: number } | null> {
    const checkedAt = performance.now();
    if (cached) {
      this.#stats.revalidations++;
      if (hasConditionalGet(this.#store)) {
        const result = await this.#store.getIfNoneMatch(key, cached.etag);
        if (result === 'not-modified') {
          this.#stats.hits++;
          return { object: cached, checkedAt };
        }
        this.#stats.misses++;
        return result && { object: result, checkedAt };
      }
      const info = await this.#store.head(key);
      if (!info) {
        this.#stats.misses++;
        return null;
      }
      if (info.etag === cached.etag) {
        this.#stats.hits++;
        return { object: cached, checkedAt };
      }
    }
    this.#stats.misses++;
    const object = await this.#store.get(key);
    return object && { object, checkedAt };
  }

  put(key: string, body: Body, options?: PutOptions): Promise<{ etag: string }> {
    return this.#write(key, () => this.#store.put(key, body, options));
  }

  delete(key: string, options?: DeleteOptions): Promise<void> {
    return this.#write(key, () => this.#store.delete(key, options));
  }

  #checkSuspended(): void {
    const now = { wall: this.#clock.hostMs(), mono: performance.now() };
    const last = this.#seen;
    this.#seen = now;
    if (last && now.wall - last.wall - (now.mono - last.mono) > SUSPEND_SLACK_MS) this.clear();
  }

  async #writeAll<T>(keys: string[], run: () => Promise<T>): Promise<T> {
    if (!keys.length) return this.#write(undefined, run);
    for (const key of keys) this.#invalidate(key);
    try {
      return await run();
    } finally {
      for (const key of keys) this.#invalidate(key);
    }
  }

  async #write<T>(key: string | undefined, run: () => Promise<T>): Promise<T> {
    this.#invalidate(key);
    try {
      return await run();
    } finally {
      // A read started meanwhile may have fetched the old version.
      this.#invalidate(key);
    }
  }

  #invalidate(key: string | undefined): void {
    if (key === undefined) {
      this.clear();
      return;
    }
    this.#drop(key);
    for (const token of this.#reads.get(key) ?? []) token.dirty = true;
  }

  #set(key: string, object: StoredObject, checkedAt: number): void {
    this.#drop(key);
    const size = object.body.byteLength;
    if (size > this.#maxBytes) return;
    // Private copy: callers may mutate their buffer.
    const body = object.body.slice();
    this.#entries.set(key, { body, etag: object.etag, contentType: object.contentType, checkedAt });
    this.#bytes += size;
    for (const [oldest, entry] of this.#entries) {
      if (this.#bytes <= this.#maxBytes && this.#entries.size <= this.#maxEntries) break;
      this.#entries.delete(oldest);
      this.#bytes -= entry.body.byteLength;
      this.#stats.evictions++;
    }
  }

  #touch(key: string, entry: Entry): void {
    this.#entries.delete(key);
    this.#entries.set(key, entry);
  }

  #drop(key: string): void {
    const entry = this.#entries.get(key);
    if (!entry) return;
    this.#entries.delete(key);
    this.#bytes -= entry.body.byteLength;
  }

  // Uncached pass-through reads, defined so `this` is a complete ObjectStore too.
  getStream: ObjectStore['getStream'] = (key) => this.#store.getStream(key);
  head: ObjectStore['head'] = (key) => this.#store.head(key);
  list: ObjectStore['list'] = (options) => this.#store.list(options);
}

const copy = (object: StoredObject): StoredObject => ({ body: object.body.slice(), etag: object.etag, contentType: object.contentType });
