import { setTimeout as sleep } from 'node:timers/promises';
import { LockedError, PreconditionFailedError } from '../errors.ts';
import { assertName, ulid } from '../ids.ts';
import type { ObjectStore } from '../storage/types.ts';
import { type Clock, clockOf, isoIn, isSurelyPast, msUntilMayBePast, syncedClock } from '../time.ts';

export interface LockOptions {
  /** Lease duration; an expired lease can be taken over. Default 30 s. */
  ttlSeconds?: number;
  /** How long to retry while held elsewhere. Default 0 (fail fast). */
  waitMs?: number;
  /** Renew every ttl/3 in the background. Default true. */
  autoRenew?: boolean;
}

interface Lease {
  owner: string;
  expiresAt: string;
}

const JSON_TYPE = 'application/json';

/**
 * Distributed lease at `_locks/<name>` (conditional PUT). Hand `lock.signal` to long-running work:
 *
 *   await using lock = await db.lock('nightly-job');
 *   await collection.reindex({ signal: lock.signal });
 *
 * Expiry follows the store's clock: takeover only once surely past, and the holder
 * treats the lease as lost as soon as it may be past.
 */
export class Lock implements AsyncDisposable {
  readonly name: string;
  readonly owner: string;
  readonly #store: ObjectStore;
  readonly #clock: Clock;
  readonly #key: string;
  readonly #ttl: number;
  readonly #controller = new AbortController();
  #etag: string;
  #expiresAt: string;
  #released = false;
  #timer: NodeJS.Timeout | undefined;
  #expiry: NodeJS.Timeout | undefined;
  #renewing: Promise<void> | undefined;

  private constructor(store: ObjectStore, name: string, owner: string, lease: { etag: string; expiresAt: string }, ttl: number, autoRenew: boolean) {
    this.#store = store;
    this.#clock = clockOf(store);
    this.name = name;
    this.owner = owner;
    this.#key = lockKey(name);
    this.#etag = lease.etag;
    this.#expiresAt = lease.expiresAt;
    this.#ttl = ttl;
    this.#armExpiry();
    if (autoRenew && ttl > 0) {
      this.#timer = setInterval(() => void this.#tick(), (ttl * 1000) / 3);
      this.#timer.unref();
    }
  }

  /** Aborted (reason: LockedError) when the lease is lost. */
  get signal(): AbortSignal {
    return this.#controller.signal;
  }

  static async acquire(store: ObjectStore, name: string, { ttlSeconds = 30, waitMs = 0, autoRenew = true }: LockOptions = {}): Promise<Lock> {
    const key = lockKey(assertName(name, 'lock name'));
    const owner = ulid();
    const deadline = performance.now() + waitMs;
    const clock = await syncedClock(store);
    const write = async (condition: { ifNoneMatch: '*' } | { ifMatch: string }) => {
      const expiresAt = isoIn(ttlSeconds, clock);
      const { etag } = await store.put(key, JSON.stringify({ owner, expiresAt } satisfies Lease), { ...condition, contentType: JSON_TYPE });
      return new Lock(store, name, owner, { etag, expiresAt }, ttlSeconds, autoRenew);
    };

    for (let attempt = 0; ; attempt++) {
      try {
        return await write({ ifNoneMatch: '*' });
      } catch (error) {
        if (!(error instanceof PreconditionFailedError)) throw error;
      }
      const current = await store.get(key);
      if (current) {
        const lease = JSON.parse(new TextDecoder().decode(current.body)) as Lease;
        if (isSurelyPast(lease.expiresAt, clock)) {
          try {
            return await write({ ifMatch: current.etag });
          } catch (error) {
            if (!(error instanceof PreconditionFailedError)) throw error;
          }
        }
      }
      if (performance.now() >= deadline) throw new LockedError(`Lock "${name}" is held`);
      await sleep(Math.min(50 * 2 ** attempt, 1000) * (0.5 + Math.random()));
    }
  }

  /** Extend the lease; throws LockedError (and aborts `signal`) if lost. Concurrent calls share one renewal: a second PUT with the same ETag would look like a lost lease. */
  renew(): Promise<void> {
    this.#renewing ??= this.#renew().finally(() => {
      this.#renewing = undefined;
    });
    return this.#renewing;
  }

  async #renew(): Promise<void> {
    if (this.#controller.signal.aborted) throw this.#controller.signal.reason;
    if (this.#released) throw new LockedError(`Lock "${this.name}" was released`);
    const expiresAt = isoIn(this.#ttl, this.#clock);
    try {
      const { etag } = await this.#store.put(this.#key, JSON.stringify({ owner: this.owner, expiresAt } satisfies Lease), {
        ifMatch: this.#etag,
        contentType: JSON_TYPE,
      });
      this.#etag = etag;
      this.#expiresAt = expiresAt;
      this.#armExpiry();
    } catch (error) {
      if (!(error instanceof PreconditionFailedError)) throw error;
      throw this.#lose(`Lock "${this.name}" was lost`);
    }
  }

  async #tick(): Promise<void> {
    // Transient errors retry on the next tick; #armExpiry reports a lease that runs out meanwhile.
    await this.renew().catch(() => {});
  }

  /** Abort `signal` as soon as the lease may have expired. */
  #armExpiry(): void {
    clearTimeout(this.#expiry);
    const expiresAt = this.#expiresAt;
    const expire = () => {
      if (this.#expiresAt === expiresAt && !this.#released) this.#lose(`Lock "${this.name}" expired before it could be renewed`);
    };
    this.#expiry = setTimeout(
      () => {
        // A renewal in flight decides: success means no takeover (it would change the ETag).
        if (this.#renewing) void this.#renewing.then(expire, expire);
        else expire();
      },
      Math.max(0, msUntilMayBePast(expiresAt, this.#clock)),
    );
    this.#expiry.unref();
  }

  #lose(message: string): LockedError {
    const error = new LockedError(message);
    clearInterval(this.#timer);
    clearTimeout(this.#expiry);
    if (!this.#controller.signal.aborted) this.#controller.abort(error);
    return error;
  }

  async release(): Promise<void> {
    if (this.#released) return;
    this.#released = true;
    clearInterval(this.#timer);
    clearTimeout(this.#expiry);
    // A renewal in flight changes the ETag; wait, or the delete below would miss and the lease stay held.
    await this.#renewing?.catch(() => {});
    const current = await this.#store.get(this.#key);
    if (current?.etag !== this.#etag) return; // already lost
    await this.#store.delete(this.#key, { ifMatch: this.#etag }).catch((error: unknown) => {
      if (!(error instanceof PreconditionFailedError)) throw error;
    });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.release();
  }
}

const lockKey = (name: string) => `_locks/${name}`;
