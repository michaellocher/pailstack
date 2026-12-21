import { ConflictError, PreconditionFailedError, ValidationError } from '../errors.ts';
import { createLogger, type Logger } from '../logger.ts';
import { CachedStore } from '../storage/cache.ts';
import { prefixBase, scoped } from '../storage/scoped.ts';
import { listAll, type ObjectStore } from '../storage/types.ts';
import { clockOf, isoNow, isPast } from '../time.ts';
import { Blobs } from './blobs.ts';
import { Collection, type CollectionOptions, jitter } from './collection.ts';
import { Counter, type CounterOptions } from './counter.ts';
import { type ExportOptions, type ExportResult, isSensitiveCollection } from './export.ts';
import { announcing, ChangeFeed, isChangeKey, type ReadCacheOptions } from './feed.ts';
import { Lock, type LockOptions } from './lock.ts';
import { EventLog } from './log.ts';
import { type Migration, migrate } from './migrations.ts';
import { type PackOptions, type PackStats, Packs } from './pack.ts';
import { type Pending, resolvePending, Transaction, type TransactionOptions, TX_PREFIX, type TxRecord } from './transaction.ts';

/** Bucket layout version; `init()` refuses a bucket whose manifest says otherwise. */
export const LAYOUT_VERSION = 1;

/** What the database needs from a collection of any document type. */
type Registered = Pick<Collection<unknown>, 'get' | 'pack' | 'exportTo'>;

export interface DatabaseOptions {
  /** Keep everything below this prefix of the bucket. */
  prefix?: string;
  logger?: Logger;
  /** Serve reads from memory, invalidated by a change feed (see README "Read cache"). `true` uses the defaults. */
  readCache?: boolean | ReadCacheOptions;
  /** Publish the change feed without caching. Every writer must publish, or read-cache replicas see its writes only after `maxStaleMs`. Default false. */
  announceChanges?: boolean;
}

export interface Manifest {
  layout: number;
  createdAt: string;
}

/**
 * Everything lives in one bucket (optionally below a prefix):
 *
 *   _meta/manifest.json   layout version, written by `init()`
 *   _meta/migrations/     one marker per applied migration
 *   _locks/<name>         leases
 *   _tx/<id>.json         records of running (or crashed) transactions
 *   c/<collection>/...    documents, indexes, unique claims
 *   log/<stream>/...      event logs
 *   blobs/<id>            binary objects
 *   exports/              NDJSON exports
 *   _changes/<ulid>.*     change feed (read cache / announceChanges)
 *   counters/<name>/...   sharded counters
 */
export class Database {
  readonly store: ObjectStore;
  readonly blobs: Blobs;
  readonly logger: Logger;
  /** Normalized key prefix ('' or ending with '/'). */
  readonly prefix: string;
  readonly #collections = new Map<string, Registered>();
  readonly #logs = new Map<string, EventLog<unknown>>();
  readonly #counters = new Map<string, Counter>();
  /** The read cache (from `readCache` or the CachedStore passed in). */
  readonly cache: CachedStore | undefined;
  /** Public document reads; `store` never serves a cached object unrevalidated. */
  readonly #reader: ObjectStore;
  readonly #feed: ChangeFeed | undefined;

  /** `store` may be a CachedStore: its TTL then applies to public reads only (see `CachedStore.strict`). */
  constructor(store: ObjectStore, { prefix = '', logger = createLogger(), readCache, announceChanges = false }: DatabaseOptions = {}) {
    this.logger = logger;
    this.prefix = prefixBase(prefix);
    const given = store instanceof CachedStore && store.strict ? store : undefined;
    if (readCache && given) throw new ValidationError('Pass either a CachedStore or `readCache`, not both');
    const options = readCache === true ? {} : readCache || undefined;
    const cache = options
      ? new CachedStore(store, {
          ttlMs: options.maxStaleMs ?? 30_000,
          maxBytes: options.maxBytes,
          maxEntries: options.maxEntries,
          // Documents only: caching anything else would just evict them.
          cacheable: (key) => key.startsWith(this.prefix) && isChangeKey(key, this.prefix.length),
        })
      : given;
    this.cache = cache;
    this.store = scoped(cache ? cache.strict : store, prefix);
    this.#reader = scoped(cache ?? store, prefix);
    if (cache && options && options.feed !== false) {
      const base = this.prefix;
      const feed = new ChangeFeed(this.store, (key) => cache.invalidate(base + key), options, logger);
      this.store = announcing(this.store, feed);
      this.#feed = feed;
      feed.start();
    } else if (announceChanges) {
      const feed = new ChangeFeed(this.store, () => {}, {}, logger);
      this.store = announcing(this.store, feed);
      this.#feed = feed;
    }
    this.blobs = new Blobs(this.store);
  }

  /** Publish pending change announcements and apply other replicas' now. Returns the number of keys invalidated. */
  async syncChanges(): Promise<number> {
    if (!this.#feed) return 0;
    await this.#feed.flush();
    return this.cache ? this.#feed.poll() : 0;
  }

  /** Publish pending announcements and stop following the change feed. Idempotent. */
  async close(): Promise<void> {
    await this.#feed?.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  collection<T>(name: string, options?: CollectionOptions<T>): Collection<T> {
    if (this.#collections.has(name) && options) throw new Error(`Collection "${name}" is already defined`);
    return this.#collections.getOrInsertComputed(
      name,
      () => new Collection<T>(this.store, name, options, this.logger, this.#reader),
    ) as unknown as Collection<T>;
  }

  log<E>(stream: string): EventLog<E> {
    return this.#logs.getOrInsertComputed(stream, () => new EventLog<E>(this.store, stream, this.logger)) as EventLog<E>;
  }

  counter(name: string, options?: CounterOptions): Counter {
    if (this.#counters.has(name) && options) throw new Error(`Counter "${name}" is already defined`);
    return this.#counters.getOrInsertComputed(name, () => new Counter(this.store, name, options));
  }

  lock(name: string, options?: LockOptions): Promise<Lock> {
    return Lock.acquire(this.store, name, options);
  }

  migrate(migrations: readonly Migration[], options?: { waitMs?: number }): Promise<string[]> {
    return migrate(this, migrations, options);
  }

  /** Run `fn` as one atomic transaction (see ./transaction.ts). On a conflict `fn` re-runs, so keep side effects out of it; after `retries` ConflictError is thrown. */
  async transaction<R>(fn: (tx: Transaction) => Promise<R> | R, { retries = 5, timeoutSeconds = 30 }: TransactionOptions = {}): Promise<R> {
    for (let attempt = 0; ; attempt++) {
      const tx = new Transaction(this.store, this.logger, timeoutSeconds);
      try {
        const result = await fn(tx);
        await tx.commit();
        return result;
      } catch (error) {
        if (!(error instanceof ConflictError) || error.cause !== 'stale' || attempt >= retries) throw error;
        await jitter(attempt);
      }
    }
  }

  /** Settle the documents of decided or expired transactions and delete their records (readers do it lazily). Returns the number removed. */
  async recoverTransactions(): Promise<number> {
    let removed = 0;
    for await (const { key } of listAll(this.store, { prefix: TX_PREFIX })) {
      const obj = await this.store.get(key);
      if (!obj) continue;
      const record = JSON.parse(new TextDecoder().decode(obj.body)) as TxRecord;
      if (record.status === 'pending' && !isPast(record.expires, clockOf(this.store))) continue;
      const tx = key.slice(TX_PREFIX.length, -'.json'.length);
      let settled = true;
      for (const docKey of record.docs) {
        const [, name, id] = /^c\/([^/]+)\/d\/(.+)\.json$/.exec(docKey) ?? [];
        const collection = name === undefined ? undefined : this.#collections.get(name);
        if (collection) {
          await collection.get(id!); // resolves the intent
          continue;
        }
        const doc = await this.store.get(docKey);
        const pending = doc && (JSON.parse(new TextDecoder().decode(doc.body)) as { pending?: Pending }).pending;
        if (doc && pending?.tx === tx && (await resolvePending(this.store, docKey, doc.etag, pending)) === 'in-progress') settled = false;
      }
      if (!settled) continue;
      // Safe even if the owner still runs: its commit (If-Match on the record) fails.
      await this.store.delete(key);
      removed++;
    }
    return removed;
  }

  /** Names of all collections with data in the bucket. */
  async collectionNames(): Promise<string[]> {
    const names: string[] = [];
    let continuationToken: string | undefined;
    do {
      const page = await this.store.list({ prefix: 'c/', delimiter: '/', continuationToken });
      names.push(...page.prefixes.map((p) => p.slice(2, -1)));
      continuationToken = page.nextToken;
    } while (continuationToken);
    return names;
  }

  /** Whether a collection has anything in the bucket. One LIST request. */
  async hasCollection(name: string): Promise<boolean> {
    const page = await this.store.list({ prefix: `c/${name}/`, maxKeys: 1 });
    return page.objects.length > 0 || page.prefixes.length > 0;
  }

  /** `Collection.pack()` for every collection in the bucket; one packed concurrently elsewhere is skipped. */
  async pack(options?: PackOptions): Promise<Record<string, PackStats>> {
    const result: Record<string, PackStats> = {};
    for (const name of await this.collectionNames()) {
      const collection = this.#collections.get(name);
      try {
        result[name] = collection ? await collection.pack(options) : await new Packs(this.store, `c/${name}/`).build(options);
      } catch (error) {
        if (!(error instanceof ConflictError)) throw error;
        this.logger.info('pack skipped: packed concurrently', { collection: name });
      }
    }
    return result;
  }

  /**
   * `Collection.exportTo()` for several collections. Without `include`: all except `exclude` and
   * sensitive ones (see `isSensitiveCollection`), which need `allowSensitive`. `include` names must exist.
   */
  async exportAll(options: Omit<ExportOptions, 'key'> & { include?: readonly string[]; exclude?: readonly string[] } = {}): Promise<ExportResult[]> {
    const { include, exclude = [], ...exportOptions } = options;
    const existing = await this.collectionNames();
    const missing = include?.filter((name) => !existing.includes(name)) ?? [];
    if (missing.length) throw new ValidationError(`No such collection: ${missing.join(', ')}`);
    const names = (include ?? existing.filter((name) => options.allowSensitive || !isSensitiveCollection(name))).filter((name) => !exclude.includes(name));
    const results: ExportResult[] = [];
    for (const name of names) {
      options.signal?.throwIfAborted();
      const collection = this.#collections.get(name) ?? new Collection(this.store, name, {}, this.logger);
      results.push(await collection.exportTo(exportOptions));
    }
    return results;
  }

  /** Idempotent bucket bootstrap: writes the manifest once; throws if the bucket has another layout. */
  async init(): Promise<Manifest> {
    const manifest: Manifest = { layout: LAYOUT_VERSION, createdAt: isoNow(clockOf(this.store)) };
    try {
      await this.store.put('_meta/manifest.json', JSON.stringify(manifest, null, 2), {
        ifNoneMatch: '*',
        contentType: 'application/json',
      });
      return manifest;
    } catch (error) {
      if (!(error instanceof PreconditionFailedError)) throw error;
    }
    const existing = await this.store.get('_meta/manifest.json');
    if (!existing) return this.init();
    const current = JSON.parse(new TextDecoder().decode(existing.body)) as Manifest;
    if (current.layout !== LAYOUT_VERSION) {
      throw new Error(`Bucket layout ${current.layout} is not supported (this version uses layout ${LAYOUT_VERSION})`);
    }
    return current;
  }
}
