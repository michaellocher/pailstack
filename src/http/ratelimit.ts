import { createHash } from 'node:crypto';
import { isIPv6 } from 'node:net';
import { PreconditionFailedError } from '../errors.ts';
import { assertName } from '../ids.ts';
import type { ObjectStore } from '../storage/types.ts';
import { type Clock, clockOf, epochMs } from '../time.ts';
import type { Context, Middleware } from './app.ts';
import { withHeaders } from './middleware.ts';

/** Token bucket: `capacity` tokens, refilled continuously over `windowSeconds`; a request takes `cost` tokens. */
export interface RateLimitPolicy {
  capacity: number;
  windowSeconds: number;
  /** Policy name for the `RateLimit` / `RateLimit-Policy` headers. Default "default". */
  name?: string;
}

export interface RateLimitResult {
  allowed: boolean;
  limit: number;
  /** Whole tokens left after this request. */
  remaining: number;
  /** Seconds until the bucket is full again. */
  resetSeconds: number;
  /** Seconds until enough tokens for this request are available (0 when allowed). */
  retryAfterSeconds: number;
}

export interface Limiter {
  readonly policy: Required<RateLimitPolicy>;
  /** Takes `cost` tokens for `key` if available; never takes tokens on a denied request. */
  consume(key: string, cost?: number): Promise<RateLimitResult>;
  /** Refills the bucket for `key` (e.g. after a successful login). */
  reset(key: string): Promise<void>;
}

interface Bucket {
  tokens: number;
  /** epoch ms of the last refill computation */
  at: number;
}

const normalizePolicy = ({ capacity, windowSeconds, name = 'default' }: RateLimitPolicy): Required<RateLimitPolicy> => {
  if (!(capacity > 0) || !Number.isFinite(capacity)) throw new RangeError('capacity must be a positive number');
  if (!(windowSeconds > 0) || !Number.isFinite(windowSeconds)) throw new RangeError('windowSeconds must be a positive number');
  if (!/^[a-z][a-z0-9_-]{0,62}$/.test(name)) throw new RangeError(`Invalid policy name ${JSON.stringify(name)}`);
  return { capacity, windowSeconds, name };
};

/** Pure token-bucket step, shared by both limiters. */
function take(policy: Required<RateLimitPolicy>, bucket: Bucket | undefined, cost: number, nowMs: number): { bucket: Bucket; result: RateLimitResult } {
  const rate = policy.capacity / (policy.windowSeconds * 1000); // tokens per ms
  const elapsed = bucket ? Math.max(0, nowMs - bucket.at) : 0;
  const before = bucket ? Math.min(policy.capacity, bucket.tokens + elapsed * rate) : policy.capacity;
  const allowed = cost <= before;
  const tokens = allowed ? before - cost : before;
  const result: RateLimitResult = {
    allowed,
    limit: policy.capacity,
    remaining: Math.floor(tokens),
    resetSeconds: Math.ceil((policy.capacity - tokens) / rate / 1000),
    retryAfterSeconds: allowed ? 0 : Math.max(1, Math.ceil((cost - tokens) / rate / 1000)),
  };
  return { bucket: { tokens, at: nowMs }, result };
}

const checkCost = (cost: number, policy: Required<RateLimitPolicy>) => {
  if (!(cost > 0) || cost > policy.capacity) throw new RangeError(`cost must be in (0, ${policy.capacity}]`);
};

/** Per-process limiter, bounded to `maxKeys` buckets (LRU; an evicted bucket restarts full). Each replica counts separately. */
export class MemoryLimiter implements Limiter {
  readonly policy: Required<RateLimitPolicy>;
  readonly #buckets = new Map<string, Bucket>();
  readonly #maxKeys: number;

  constructor(policy: RateLimitPolicy & { maxKeys?: number }) {
    this.policy = normalizePolicy(policy);
    this.#maxKeys = policy.maxKeys ?? 10_000;
    if (!Number.isInteger(this.#maxKeys) || this.#maxKeys < 1) throw new RangeError('maxKeys must be a positive integer');
  }

  get size(): number {
    return this.#buckets.size;
  }

  async consume(key: string, cost = 1): Promise<RateLimitResult> {
    checkCost(cost, this.policy);
    const current = this.#buckets.get(key);
    this.#buckets.delete(key); // re-inserted below: Map order doubles as LRU order
    const { bucket, result } = take(this.policy, current, cost, epochMs());
    this.#buckets.set(key, bucket);
    while (this.#buckets.size > this.#maxKeys) this.#buckets.delete(this.#buckets.keys().next().value!);
    return result;
  }

  async reset(key: string): Promise<void> {
    this.#buckets.delete(key);
  }
}

/**
 * Cluster-wide limiter: one object per key at `_ratelimit/<name>/<sha256(key)>`, updated with
 * conditional writes. Each `consume()` costs a GET and a PUT (more under contention), so use it for
 * low-volume endpoints such as login, not general traffic. Needs synchronised clocks; under heavy
 * contention on one key it fails closed.
 */
export class BucketLimiter implements Limiter {
  readonly policy: Required<RateLimitPolicy>;
  readonly #store: ObjectStore;
  readonly #prefix: string;
  readonly #attempts: number;

  constructor(store: ObjectStore, name: string, policy: Omit<RateLimitPolicy, 'name'> & { attempts?: number }) {
    this.policy = normalizePolicy({ ...policy, name: assertName(name, 'limiter name') });
    this.#store = store;
    this.#prefix = `_ratelimit/${name}/`;
    this.#attempts = policy.attempts ?? 5;
  }

  #key = (key: string) => this.#prefix + createHash('sha256').update(key).digest('hex');

  async consume(key: string, cost = 1): Promise<RateLimitResult> {
    checkCost(cost, this.policy);
    const objectKey = this.#key(key);
    for (let attempt = 0; attempt < this.#attempts; attempt++) {
      const current = await this.#store.get(objectKey);
      const stored = current ? parseBucket(current.body) : undefined;
      const { bucket, result } = take(this.policy, stored, cost, epochMs());
      if (!result.allowed) return result; // denied requests do not write
      try {
        await this.#store.put(objectKey, JSON.stringify(bucket), {
          contentType: 'application/json',
          ...(current ? { ifMatch: current.etag } : { ifNoneMatch: '*' as const }),
        });
        return result;
      } catch (error) {
        if (!(error instanceof PreconditionFailedError)) throw error;
        await new Promise((resolve) => setTimeout(resolve, Math.random() * 20 * 2 ** attempt));
      }
    }
    return { allowed: false, limit: this.policy.capacity, remaining: 0, resetSeconds: 1, retryAfterSeconds: 1 };
  }

  async reset(key: string): Promise<void> {
    await this.#store.delete(this.#key(key));
  }
}

function parseBucket(body: Uint8Array): Bucket | undefined {
  try {
    const value = JSON.parse(new TextDecoder().decode(body)) as Partial<Bucket>;
    if (typeof value.tokens === 'number' && typeof value.at === 'number' && Number.isFinite(value.tokens + value.at)) {
      return { tokens: value.tokens, at: value.at };
    }
  } catch {}
  return undefined; // corrupt state: start over with a full bucket
}

export interface SharedLimiterOptions extends Omit<RateLimitPolicy, 'name'> {
  /**
   * Tokens one replica may hand out for a key before it must reconcile with the bucket.
   * This bounds the overshoot (see the class comment). Default: 10 % of capacity, at least 1.
   */
  localAllowance?: number;
  /** Background reconciliation interval. Default 1000 ms; 0 disables the timer (call `sync()` yourself). */
  syncIntervalMs?: number;
  /**
   * What to do when the bucket can't be reached while a key's local allowance is used up:
   * `'closed'` (default) denies, `'open'` keeps deciding from local knowledge only.
   */
  failMode?: 'open' | 'closed';
  /** Keys tracked in memory; least recently used ones are flushed and dropped first. Default 10 000. */
  maxKeys?: number;
  /** Conditional-write attempts per key and sync. Default 5. */
  attempts?: number;
  /** Called with errors from background syncs (they are retried at the next interval). */
  onError?: (error: unknown) => void;
  /** Clock in epoch ms (tests). Default: the store's clock (follows the S3 server), so windows align across replicas. */
  clock?: () => number;
}

/** Shared state per key: a sliding-window counter (current and previous fixed window). */
interface WindowState {
  w: number;
  count: number;
  prev: number;
}

interface SharedEntry {
  /** Window the local counters refer to. */
  w: number;
  /** Global state for `w` as of the last sync (includes our flushed tokens). */
  known: WindowState;
  /** Tokens handed out in window `w` and not yet flushed. */
  pending: number;
  /** Tokens handed out in window `w - 1` and not yet flushed. */
  carry: number;
  lastUsed: number;
  /** No foreground sync before this (epoch ms) after a failed one. */
  backoffUntil: number;
  syncing?: Promise<void>;
}

/**
 * Cluster-wide limiter with one bucket request per active key and interval, not per request: each
 * replica decides locally and reconciles with `_ratelimit/<name>/<sha256(key)>` by conditional
 * writes every `syncIntervalMs` and when a key's local allowance is used up.
 *
 * Sliding-window counter (`prev × (1 − elapsed fraction) + current`) on epoch-aligned windows, so
 * replicas need synchronised clocks. Across R replicas at most `capacity + R × localAllowance`
 * tokens pass per window. `failMode: 'closed'` (default) denies when the bucket is unreachable and
 * the local allowance is used up, since the app's own data lives in that bucket anyway; use
 * `'open'` for limits that only shape traffic.
 */
export class SharedLimiter implements Limiter, AsyncDisposable {
  readonly policy: Required<RateLimitPolicy>;
  readonly #store: ObjectStore;
  readonly #prefix: string;
  readonly #allowance: number;
  readonly #failOpen: boolean;
  readonly #maxKeys: number;
  readonly #attempts: number;
  readonly #onError: (error: unknown) => void;
  readonly #clock: () => number;
  readonly #entries = new Map<string, SharedEntry>();
  /** Flushes of evicted keys still in flight. */
  readonly #evicting = new Set<Promise<void>>();
  readonly #timer: ReturnType<typeof setInterval> | undefined;
  readonly #backoffMs: number;
  #closed = false;

  constructor(store: ObjectStore, name: string, options: SharedLimiterOptions) {
    this.policy = normalizePolicy({ capacity: options.capacity, windowSeconds: options.windowSeconds, name: assertName(name, 'limiter name') });
    this.#store = store;
    this.#prefix = `_ratelimit/${name}/`;
    this.#allowance = options.localAllowance ?? Math.max(1, Math.floor(this.policy.capacity / 10));
    if (!(this.#allowance > 0)) throw new RangeError('localAllowance must be positive');
    this.#failOpen = options.failMode === 'open';
    this.#maxKeys = options.maxKeys ?? 10_000;
    if (!Number.isInteger(this.#maxKeys) || this.#maxKeys < 1) throw new RangeError('maxKeys must be a positive integer');
    this.#attempts = options.attempts ?? 5;
    this.#onError = options.onError ?? (() => {});
    const storeClock = clockOf(store as { readonly clock?: Clock | undefined });
    this.#clock = options.clock ?? (() => epochMs(storeClock));
    const interval = options.syncIntervalMs ?? 1000;
    this.#backoffMs = interval > 0 ? interval : 1000;
    if (interval > 0) {
      this.#timer = setInterval(() => void this.sync().catch(this.#onError), interval);
      this.#timer.unref();
    }
  }

  get size(): number {
    return this.#entries.size;
  }

  get #windowMs() {
    return this.policy.windowSeconds * 1000;
  }

  #objectKey = (key: string) => this.#prefix + createHash('sha256').update(key).digest('hex');

  /** Moves the entry's local counters to window `w`. */
  #roll(entry: SharedEntry, w: number): void {
    if (entry.w === w) return;
    if (entry.w === w - 1) {
      entry.known = { w, prev: entry.known.count, count: 0 };
      entry.carry = entry.pending;
    } else {
      entry.known = { w, prev: 0, count: 0 };
      entry.carry = 0; // older than the previous window: irrelevant for any estimate
    }
    entry.pending = 0;
    entry.w = w;
  }

  #estimate(entry: SharedEntry, nowMs: number): { used: number; fraction: number } {
    const fraction = (nowMs - entry.w * this.#windowMs) / this.#windowMs;
    const prev = entry.known.prev + entry.carry;
    return { used: prev * (1 - fraction) + entry.known.count + entry.pending, fraction };
  }

  #result(entry: SharedEntry, nowMs: number, cost: number, allowed: boolean): RateLimitResult {
    const { capacity, windowSeconds } = this.policy;
    const { used, fraction } = this.#estimate(entry, nowMs);
    const prev = entry.known.prev + entry.carry;
    const current = entry.known.count + entry.pending;
    const left = (1 - fraction) * windowSeconds;
    // Retry: until prev has decayed enough in this window, or the current count in the next one.
    let retry = 0;
    if (!allowed) {
      if (prev > 0 && capacity - current - cost >= 0) retry = (1 - (capacity - current - cost) / prev - fraction) * windowSeconds;
      else if (capacity - cost >= 0 && current > 0) retry = left + Math.max(0, 1 - (capacity - cost) / current) * windowSeconds;
      else retry = left;
    }
    return {
      allowed,
      limit: capacity,
      remaining: Math.max(0, Math.floor(capacity - used)),
      resetSeconds: Math.ceil(current > 0 ? left + windowSeconds : prev > 0 ? left : 0),
      retryAfterSeconds: allowed ? 0 : Math.max(1, Math.ceil(retry - 1e-9)), // epsilon: float noise must not add a second
    };
  }

  #entry(key: string, w: number, nowMs: number): SharedEntry {
    let entry = this.#entries.get(key);
    if (entry)
      this.#entries.delete(key); // re-inserted: Map order doubles as LRU order
    else entry = { w, known: { w, prev: 0, count: 0 }, pending: 0, carry: 0, lastUsed: nowMs, backoffUntil: 0 };
    entry.lastUsed = nowMs;
    this.#entries.set(key, entry);
    while (this.#entries.size > this.#maxKeys) {
      const [oldest, evicted] = this.#entries.entries().next().value!;
      this.#entries.delete(oldest);
      if (evicted.pending > 0 || evicted.carry > 0 || evicted.syncing) {
        // Wait for a sync already in flight (it has read the same pending counts), then flush only
        // what is still unflushed, so no token is counted twice.
        const flush = (evicted.syncing ?? Promise.resolve())
          .catch(() => {})
          .then(() => (evicted.pending > 0 || evicted.carry > 0 ? this.#syncEntry(oldest, evicted) : undefined))
          .catch(this.#onError);
        this.#evicting.add(flush);
        void flush.finally(() => this.#evicting.delete(flush));
      }
    }
    this.#roll(entry, w);
    return entry;
  }

  async consume(key: string, cost = 1): Promise<RateLimitResult> {
    checkCost(cost, this.policy);
    if (this.#closed) throw new Error('SharedLimiter is disposed');
    let nowMs = this.#clock();
    let entry = this.#entry(key, Math.floor(nowMs / this.#windowMs), nowMs);
    if (entry.pending + entry.carry + cost > this.#allowance) {
      // Local allowance used up: reconcile before handing out more.
      try {
        if (nowMs < entry.backoffUntil) throw new Error('rate-limit sync backing off after a failure');
        await this.#syncEntry(key, entry);
      } catch (error) {
        if (nowMs >= entry.backoffUntil) {
          entry.backoffUntil = nowMs + this.#backoffMs;
          this.#onError(error);
        }
        if (!this.#failOpen && entry.pending + entry.carry + cost > this.#allowance) return this.#result(entry, nowMs, cost, false);
      }
      nowMs = this.#clock();
      entry = this.#entry(key, Math.floor(nowMs / this.#windowMs), nowMs);
    }
    const allowed = this.#estimate(entry, nowMs).used + cost <= this.policy.capacity;
    if (allowed) entry.pending += cost;
    return this.#result(entry, nowMs, cost, allowed);
  }

  async reset(key: string): Promise<void> {
    this.#entries.delete(key);
    await this.#store.delete(this.#objectKey(key));
  }

  /** Single-flight sync of one key. */
  #syncEntry(key: string, entry: SharedEntry): Promise<void> {
    entry.syncing ??= this.#flush(key, entry).finally(() => {
      entry.syncing = undefined;
    });
    return entry.syncing;
  }

  /** Adds our unflushed counts to the shared object and refreshes what we know about the others. */
  async #flush(key: string, entry: SharedEntry): Promise<void> {
    const objectKey = this.#objectKey(key);
    for (let attempt = 0; attempt < this.#attempts; attempt++) {
      const w = entry.w;
      const pending = entry.pending;
      const carry = entry.carry;
      const current = await this.#store.get(objectKey);
      const stored = current ? parseWindow(current.body) : undefined;
      // Bring the stored state to our window; our carry belongs to w - 1, i.e. to `prev`.
      let base: WindowState;
      if (stored && stored.w >= w)
        base = stored; // clocks within a window of each other: just add
      else if (stored && stored.w === w - 1) base = { w, prev: stored.count, count: 0 };
      else base = { w, prev: 0, count: 0 };
      const next: WindowState = { w: base.w, prev: base.prev + carry, count: base.count + pending };
      try {
        if (pending > 0 || carry > 0) {
          await this.#store.put(objectKey, JSON.stringify(next), {
            contentType: 'application/json',
            ...(current ? { ifMatch: current.etag } : { ifNoneMatch: '*' as const }),
          });
        }
      } catch (error) {
        if (!(error instanceof PreconditionFailedError)) throw error;
        await new Promise((resolve) => setTimeout(resolve, Math.random() * 20 * 2 ** attempt));
        continue;
      }
      // Tokens handed out while we were waiting stay pending; a roll meanwhile moved them to carry.
      if (entry.w === w) {
        entry.pending -= pending;
        entry.carry -= carry;
        entry.known = next;
      } else if (entry.w === w + 1) {
        entry.carry -= pending; // flushed as `count` of the window that is now `prev`
        entry.known = { w: entry.w, prev: next.count, count: entry.known.count };
      }
      entry.backoffUntil = 0;
      return;
    }
    throw new PreconditionFailedError(objectKey);
  }

  /** Reconciles every key with unflushed tokens or recent use and forgets keys idle for two windows. */
  async sync(): Promise<void> {
    const nowMs = this.#clock();
    const w = Math.floor(nowMs / this.#windowMs);
    const work: Promise<void>[] = [...this.#evicting];
    for (const [key, entry] of this.#entries) {
      if (nowMs - entry.lastUsed > 2 * this.#windowMs && entry.pending === 0 && entry.carry === 0) {
        this.#entries.delete(key);
        continue;
      }
      this.#roll(entry, w);
      if (entry.pending > 0 || entry.carry > 0 || nowMs - entry.lastUsed <= this.#windowMs) work.push(this.#syncEntry(key, entry));
    }
    const failed = (await Promise.allSettled(work)).find((r) => r.status === 'rejected');
    if (failed) throw failed.reason;
  }

  /** Stops the timer and flushes what is left. */
  async [Symbol.asyncDispose](): Promise<void> {
    if (this.#closed) return;
    clearInterval(this.#timer);
    await this.sync().finally(() => {
      this.#closed = true;
    });
  }
}

function parseWindow(body: Uint8Array): WindowState | undefined {
  try {
    const value = JSON.parse(new TextDecoder().decode(body)) as Partial<WindowState>;
    if ([value.w, value.count, value.prev].every((n) => typeof n === 'number' && Number.isFinite(n))) {
      return { w: value.w!, count: value.count!, prev: value.prev! };
    }
  } catch {}
  return undefined;
}

/** Rate-limit key for an address: IPv6 clients are grouped by /64, since one host usually owns a whole /64. */
export function addressKey(ip: string | undefined): string {
  if (ip === undefined) return 'ip:unknown';
  if (!isIPv6(ip)) return `ip:${ip}`;
  return `ip6:${expandIPv6(ip).slice(0, 4).join(':')}::/64`;
}

function expandIPv6(ip: string): string[] {
  let address = ip.toLowerCase();
  const v4 = /(\d+)\.(\d+)\.(\d+)\.(\d+)$/.exec(address); // embedded IPv4 tail
  if (v4) {
    const [a, b, c, d] = v4.slice(1).map(Number) as [number, number, number, number];
    address = `${address.slice(0, v4.index)}${((a << 8) | b).toString(16)}:${((c << 8) | d).toString(16)}`;
  }
  const [head = '', tail] = address.split('::');
  const left = head ? head.split(':') : [];
  const right = tail ? tail.split(':') : [];
  const groups = tail === undefined ? left : [...left, ...Array<string>(8 - left.length - right.length).fill('0'), ...right];
  return groups.map((g) => g.padStart(4, '0'));
}

export interface RateLimitOptions {
  limiter: Limiter;
  /** Bucket key per request. Default: client address (`ctx.ip`, IPv6 grouped by /64). Return undefined to skip. */
  key?: (ctx: Context) => string | undefined | Promise<string | undefined>;
  /** Tokens per request. Default 1. */
  cost?: (ctx: Context) => number;
}

/** Rate limiting middleware: IETF `RateLimit` / `RateLimit-Policy` headers (draft-ietf-httpapi-ratelimit-headers), 429 + `Retry-After` when exhausted. */
export function rateLimit({ limiter, key = (ctx) => addressKey(ctx.ip), cost = () => 1 }: RateLimitOptions): Middleware {
  const { name, capacity, windowSeconds } = limiter.policy;
  const policyHeader = `"${name}";q=${capacity};w=${windowSeconds}`;
  return async (ctx, next) => {
    const bucket = await key(ctx);
    if (bucket === undefined) return next();
    const result = await limiter.consume(bucket, cost(ctx));
    const headers = {
      'ratelimit-policy': policyHeader,
      ratelimit: `"${name}";r=${result.remaining};t=${result.resetSeconds}`,
    };
    if (!result.allowed) {
      // Returned, not thrown, so outer middleware (access log, CORS, security headers) still runs.
      return Response.json(
        { status: 429, title: 'Too many requests' },
        {
          status: 429,
          headers: { 'content-type': 'application/problem+json', 'retry-after': String(result.retryAfterSeconds), ...headers },
        },
      );
    }
    return withHeaders(await next(), headers);
  };
}
