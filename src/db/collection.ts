import { AsyncLocalStorage } from 'node:async_hooks';
import { ConflictError, NotFoundError, PreconditionFailedError, StorageError, ValidationError } from '../errors.ts';
import { assertId, assertLimit, assertName, ulid } from '../ids.ts';
import { createLogger, type Logger } from '../logger.ts';
import { listAll, type ObjectStore, REQUEST_VALIDITY_SECONDS } from '../storage/types.ts';
import { clockOf, isOlderThan, isoNow } from '../time.ts';
import { encodeComponent, encodeTuple, encodeValue, type IndexTuple, type IndexValue, invertEncoded, invertTag, tagUpperBound, typeTag } from './encoding.ts';
import { type ExportOptions, type ExportResult, exportTo } from './export.ts';
import { type PackOptions, type PackStats, Packs, type PackView } from './pack.ts';
import { forEachConcurrent, ordered } from './pipeline.ts';
import { type AggregateOptions, aggregate, type Group, type GroupKey, ndjson } from './report.ts';
import { parse, type Schema } from './schema.ts';
import { type Pending, resolvePending, txStatus } from './transaction.ts';

/**
 * A collection of JSON documents. Layout below `c/<name>/`:
 *
 *   d/<id>.json                           the document, a transaction intent, or a tombstone (reads as absent)
 *   i/<index>/<encodedValue>/<id>/<gen>   ascending index entries
 *   r/<index>/<invertedValue>/<id>/<gen>  descending index entries (`desc: true`)
 *   u/<unique>/<encodedValue>             unique-constraint claims
 *
 * Invariant: a write that changes the index entries writes ALL entries of the new version under a
 * fresh generation `gen` BEFORE the document and deletes the old generation afterwards. Only one
 * writer writes under a generation, and it is deleted only once it can never become current
 * again, so queries never miss a committed document. Superfluous entries are filtered on read and
 * deleted lazily once provably dead (#settled) or by `reindex()`.
 *
 * Claims and entries record their writer (incarnation `inc`, version, base ETag), which proves when
 * that writer can no longer land. A create (If-None-Match: *) can't land while its key holds
 * anything else, so a stalled create is fenced by a tombstone on its key.
 */

export type Indexer<T> = (doc: T) => IndexValue | readonly IndexValue[] | undefined;

/** Compound index: one tuple per document, or an array of tuples to index it under several. */
export type TupleIndexer<T> = (doc: T) => IndexTuple | readonly IndexTuple[] | undefined;

/**
 * An index: the value function, `{ by, desc: true }` to also support descending ranges, or
 * `{ fields, desc?, arity? }` for a compound index over a tuple, e.g. `{ fields: (o) => [o.customer, o.createdAt] }`.
 * Query a compound index with a tuple prefix (`findBy('byCustomer', ['c1'])`) and a range on the
 * next component (`range('byCustomer', { prefix: ['c1'], gte: '2026-01-01' })`). The tuples of one
 * document must have the same length (ValidationError otherwise); `arity` also enforces it across
 * documents and for queries.
 */
export type IndexDefinition<T> = Indexer<T> | { by: Indexer<T>; desc?: boolean } | { fields: TupleIndexer<T>; desc?: boolean; arity?: number };

/** One value, or for compound indexes a tuple prefix. */
export type IndexQueryValue = IndexValue | IndexTuple;

export interface CollectionOptions<T> {
  schema?: Schema<T>;
  /** Secondary indexes. Return an array to index one document under several values (e.g. tags). */
  indexes?: Record<string, IndexDefinition<T>>;
  /** Unique constraints; undefined/null skips one. Return a tuple for a compound constraint, e.g. `(u) => [u.tenant, u.email]`. */
  unique?: Record<string, (doc: T) => IndexValue | IndexTuple | undefined>;
  /** How long a unique claim of a create that has not landed counts as in flight, before a contender fences it. Not a safety margin. Default 5. */
  claimGraceSeconds?: number;
  /** Document reads in flight per query. Default 32. */
  concurrency?: number;
}

export interface Doc<T> {
  id: string;
  version: number;
  etag: string;
  createdAt: string;
  updatedAt: string;
  data: T;
}

/** Stored document. `inc` identifies the incarnation (fixed at create), `gen` the index generation. */
export interface Envelope<T> {
  id: string;
  version: number;
  createdAt: string;
  updatedAt: string;
  inc: string;
  gen: string;
  data: T;
}

export interface WriteOptions {
  /** Expected ETag of the current document; ConflictError if it changed. */
  ifMatch?: string;
}

export interface QueryOptions<T = unknown> {
  /** Maximum number of documents returned (after `where`). */
  limit?: number;
  /** Keep only documents for which this returns true. Doesn't save reads: every candidate is still read. */
  where?: (data: T) => boolean;
  /** Document reads in flight; defaults to the collection's `concurrency`. */
  concurrency?: number;
  /** Read through the pack (see `pack()`): `true` always, `false` never. Default: when one exists and the result is big. */
  bulk?: boolean;
}

export interface RangeQuery<T = unknown> {
  /** Compound indexes: leading components to match exactly; the bounds apply to the next one. */
  prefix?: IndexTuple;
  gt?: IndexValue;
  gte?: IndexValue;
  lt?: IndexValue;
  lte?: IndexValue;
  limit?: number;
  /** `'desc'` needs an index defined with `desc: true`. Default `'asc'`. */
  order?: 'asc' | 'desc';
  /** Document reads in flight; defaults to the collection's `concurrency`. */
  concurrency?: number;
  /** See {@link QueryOptions.bulk}. */
  bulk?: boolean;
  /** See {@link QueryOptions.where}. */
  where?: (data: T) => boolean;
}

export interface Snapshot<T> {
  etag: string | null;
  /** The committed state; while `locked`, the one before the undecided transaction. */
  envelope: Envelope<T> | null;
  /** Exact stored bytes (null if absent or locked). */
  raw: string | null;
  /** An undecided transaction holds the document. */
  locked: boolean;
}

/** Who wrote a claim or an index entry, so others can tell whether that write may still land. */
interface WriterMeta {
  inc: string;
  version: number;
  /** ETag the write is conditional on; null for creates. */
  base: string | null;
  /** Creates are signed with `at` (requestTime), so they can't land after MAX_REQUEST_AGE. */
  at: string;
}

interface Claim extends WriterMeta {
  id: string;
  /** Set when a transaction took the value over from another document it writes (a swap); until it commits, `prev` still decides (see #effective). */
  tx?: string;
  prev?: Claim;
}

/** Lets #prepare move unique values between the documents of one transaction. */
export interface TxContext<T> {
  id: string;
  /** The version this transaction writes for `id`: undefined if none, null for a delete. */
  nextOf(id: string): Envelope<T> | null | undefined;
}

/** A write whose claims and entries are in place, ready for the document write. */
export interface Prepared<T> {
  id: string;
  prev: Envelope<T> | null;
  next: Envelope<T> | null;
  raw: string | null;
  base: string | null;
  at: string;
  claims: { name: string; enc: string; key: string; etag: string; prev?: Claim }[];
}

interface UpdateWaiter<T> {
  change: (data: T) => unknown;
  retries: number;
  attempts: number;
  resolve: (doc: Doc<T>) => void;
  reject: (error: unknown) => void;
  /** Runs a function in the caller's async context (not the round leader's). */
  run: <R>(fn: () => R) => R;
}

/** `has`/`add` of a Set, remembering only the last id (consecutive duplicates). */
class LastId {
  #last: string | undefined;
  has(id: string): boolean {
    return id === this.#last;
  }
  add(id: string): void {
    this.#last = id;
  }
}

interface Hit {
  id: string;
  slot: string;
  key: string;
  gen: string;
}

export interface CollectionInternals<T> {
  readonly store: ObjectStore;
  readonly name: string;
  key(id: string): string;
  read(id: string): Promise<Snapshot<T>>;
  parse(input: unknown): Promise<T>;
  successor(prev: Envelope<T> | null, id: string, data: T): Envelope<T>;
  prepare(prev: Envelope<T> | null, base: string | null, next: Envelope<T> | null, tx?: TxContext<T>): Promise<Prepared<T>>;
  commit(snap: Snapshot<T>, next: Envelope<T> | null): Promise<Doc<T> | null>;
  discard(p: Prepared<T>): Promise<void>;
  settle(winner: Envelope<T> | null, loser: Envelope<T> | null): Promise<void>;
  toDoc(envelope: Envelope<T>, etag: string): Doc<T>;
}

/** Access for transactions; not public API. */
export const internals = Symbol('pailstack.collection.internals');

const JSON_TYPE = 'application/json';
const CONCURRENCY = 32;
/** Scans and queries below this limit never use the pack. */
const BULK_MIN = 256;
/**
 * No create can land later than this after the `at` it recorded: it is signed with that time
 * (`requestTime`) and S3 rejects requests older than REQUEST_VALIDITY_SECONDS; the rest is clock
 * margin. So a claim or entry of an unlanded create, and a tombstone, are dead once older than this.
 */
export const MAX_REQUEST_AGE_SECONDS = 2 * REQUEST_VALIDITY_SECONDS;
const ABSENT: Snapshot<never> = { etag: null, envelope: null, raw: null, locked: false };
const utf8 = new TextDecoder();
/** Set inside a group-commit round. Updates issued from there are never combined: waiting for a round from inside one could deadlock (A's change updates B while B's updates A). */
const inRound = new AsyncLocalStorage<true>();
/** Rounds run in this context, detached from whichever caller led them. */
const detached = AsyncLocalStorage.snapshot();

export class Collection<T> {
  readonly name: string;
  readonly #store: ObjectStore;
  /** Public reads; may be cached. Every protocol decision reads `#store`. */
  readonly #reader: ObjectStore;
  readonly #options: CollectionOptions<T>;
  readonly #indexes: Map<string, IndexSpec<T>>;
  readonly #root: string;
  readonly #log: Logger;
  readonly #grace: number;
  readonly #concurrency: number;
  readonly #packs: Packs;
  /** Group commit: callers waiting for the next update round. */
  readonly #updates = new Map<string, UpdateWaiter<T>[]>();

  constructor(store: ObjectStore, name: string, options: CollectionOptions<T> = {}, logger: Logger = createLogger(), reader: ObjectStore = store) {
    this.#log = logger.child({ collection: name });
    this.name = assertName(name, 'collection name');
    for (const index of Object.keys({ ...options.indexes, ...options.unique })) assertName(index, 'index name');
    this.#store = store;
    this.#reader = reader;
    this.#options = options;
    this.#indexes = new Map(Object.entries(options.indexes ?? {}).map(([n, d]) => [n, indexSpec(n, d)]));
    this.#root = `c/${name}/`;
    this.#packs = new Packs(store, this.#root);
    this.#grace = options.claimGraceSeconds ?? 5;
    this.#concurrency = concurrencyOf(options.concurrency, CONCURRENCY);
  }

  #docKey = (id: string) => `${this.#root}d/${assertId(id)}.json`;
  #uniqueKey = (name: string, encoded: string) => `${this.#root}u/${name}/${encoded}`;
  #entryKey = (slot: string, gen: string) => `${this.#root}${slot}/${gen}`;

  async get(id: string): Promise<Doc<T> | null> {
    const snap = await this.#read(id, this.#reader);
    if (snap.envelope) return this.#toDoc(snap.envelope, snap.etag!);
    if (!snap.locked) await this.#reap(id, snap).catch((error: unknown) => this.#log.debug('tombstone cleanup skipped', { id, error }));
    return null;
  }

  async require(id: string): Promise<Doc<T>> {
    return (await this.get(id)) ?? raise(new NotFoundError(`${this.name}/${id} not found`));
  }

  /** All documents in id order (creation order with ULIDs). */
  async *scan({ after, limit = Infinity, concurrency, bulk, where }: QueryOptions<T> & { after?: string } = {}): AsyncGenerator<Doc<T>> {
    assertLimit(limit);
    const width = concurrencyOf(concurrency, this.#concurrency);
    let count = 0;
    let examined = 0;
    const reach = where ? Infinity : limit;
    const view = bulk === false || (bulk === undefined && reach < BULK_MIN) ? null : await this.#packs.view();
    const perRange = view ? Math.max(1, view.manifest.count / view.manifest.segments.length) : 1;
    const ids = this.#ids(after, firstPage(limit, !!where));
    const source = view
      ? view.listed(after, () => Math.ceil((reach - count) / perRange))
      : (async function* () {
          for await (const id of ids) yield { id, etag: undefined };
        })();
    const read = async ({ id, etag }: { id: string; etag: string | undefined }) => ({
      id,
      snap: (await this.#packed(view, id, etag)) ?? (await this.#read(id, this.#reader)),
    });
    for await (const { id, snap } of ordered(source, read, () => window(width, reach, where ? examined : count))) {
      examined++;
      if (!snap.envelope) {
        if (!snap.locked) await this.#reap(id, snap).catch((error: unknown) => this.#log.debug('tombstone cleanup skipped', { id, error }));
        continue;
      }
      if (where && !where(snap.envelope.data)) continue;
      yield this.#toDoc(snap.envelope, snap.etag!);
      if (++count >= limit) return;
    }
  }

  /** Documents whose index `index` contains `value`. */
  findBy(index: string, value: IndexQueryValue, { limit = Infinity, concurrency, bulk, where }: QueryOptions<T> = {}): AsyncGenerator<Doc<T>> {
    assertLimit(limit);
    // Exact values list a document's entries next to each other, so the previous id suffices for de-duplication.
    const spec = this.#index(index);
    const exact = !spec.compound || (spec.arity !== undefined && (Array.isArray(value) ? value.length : 1) === spec.arity);
    return this.#query(this.#equalHits(index, value, firstPage(limit, !!where)), limit, concurrencyOf(concurrency, this.#concurrency), bulk, where, exact);
  }

  /** Whether `index` is a compound (tuple) index. */
  isCompound(index: string): boolean {
    return this.#index(index).compound;
  }

  /**
   * Ids from the index alone (LIST requests only). A SUPERSET of `findBy()`: never misses a
   * committed document with the value, but may include ones that no longer have it.
   */
  candidateIds(index: string, value: IndexQueryValue, { limit = Infinity }: { limit?: number } = {}): AsyncGenerator<string> {
    assertLimit(limit);
    return uniqueIds(this.#equalHits(index, value, firstPage(limit)), limit);
  }

  /** `candidateIds()` for a range, ordered by the (possibly stale) indexed value. */
  rangeCandidateIds(index: string, query: RangeQuery<T>): AsyncGenerator<string> {
    const { limit = Infinity } = query;
    assertLimit(limit);
    return uniqueIds(this.#rangeHits(index, query, firstPage(limit)), limit);
  }

  #equalHits(index: string, value: IndexQueryValue, first: number): AsyncGenerator<Hit> {
    // Tuple codes are prefix-free, so a prefix of components is a plain key prefix.
    const spec = this.#index(index);
    if (spec.compound) {
      const tuple = Array.isArray(value) ? value : [value];
      this.#checkArity(index, spec, tuple.length, false);
      return this.#hits(`${this.#root}i/${index}/${encodeTuple(tuple)}`, () => true, undefined, first);
    }
    if (Array.isArray(value)) throw new ValidationError(`${this.name} index "${index}" is not compound; query it with a single value`);
    return this.#hits(`${this.#root}i/${index}/${encodeValue(value as IndexValue)}/`, () => true, undefined, first);
  }

  async findOne(index: string, value: IndexQueryValue, { where }: Pick<QueryOptions<T>, 'where'> = {}): Promise<Doc<T> | null> {
    for await (const doc of this.findBy(index, value, { limit: 1, where })) return doc;
    return null;
  }

  /** Documents ordered by index value; all bounds must share one type. No bounds: the whole index, e.g. `range('createdAt', { order: 'desc', limit: 20 })`. */
  range(index: string, query: RangeQuery<T>): AsyncGenerator<Doc<T>> {
    const { limit = Infinity, concurrency, bulk, where } = query;
    assertLimit(limit);
    return this.#query(this.#rangeHits(index, query, firstPage(limit, !!where)), limit, concurrencyOf(concurrency, this.#concurrency), bulk, where, false);
  }

  /**
   * Exact number of documents: all, those whose `index` contains `value`, or those in a range
   * (`count('age', { range: { gte: 18 } })`). Reads every match (with a pack, only those changed
   * since), and never from the read cache. Ranges and tuple prefixes keep one id per match in memory.
   */
  async count(
    index?: string | Pick<QueryOptions<T>, 'where'>,
    value?: IndexQueryValue | { range: RangeQuery<T> },
    { where }: Pick<QueryOptions<T>, 'where'> = {},
  ): Promise<number> {
    if (typeof index === 'object') {
      where = index.where;
      index = undefined;
    }
    let n = 0;
    const self = this.#fresh();
    const docs =
      index === undefined
        ? self.scan({ where })
        : value === undefined
          ? raise(new ValidationError('count(index) needs a value or { range }'))
          : value !== null && typeof value === 'object' && !Array.isArray(value)
            ? self.range(index, { ...(value as { range: RangeQuery<T> }).range, where: both((value as { range: RangeQuery<T> }).range.where, where) })
            : self.findBy(index, value as IndexQueryValue, { where });
    for await (const _ of docs) n++;
    return n;
  }

  /** Documents by id, in the order given (null where missing). */
  async getMany(ids: readonly string[], { concurrency }: { concurrency?: number } = {}): Promise<(Doc<T> | null)[]> {
    const unique = [...new Set(ids)];
    const found = new Map<string, Doc<T> | null>();
    const source = (async function* () {
      yield* unique;
    })();
    await forEachConcurrent(source, async (id) => void found.set(id, await this.get(id)), concurrencyOf(concurrency, this.#concurrency));
    return ids.map((id) => found.get(id) ?? null);
  }

  /** Count, sum, min, max and average per group, over `source` (any query result) or all documents (see ./report.ts). */
  aggregate<K extends GroupKey = GroupKey>(options: AggregateOptions<T, K> & { source?: AsyncIterable<Doc<T>> } = {}): Promise<Group<K>[]> {
    return aggregate(options.source ?? this.#fresh().scan(), options);
  }

  /** NDJSON stream of `source` (default: all documents, never from the read cache). */
  export(source: AsyncIterable<Doc<T>> = this.#fresh().scan()): ReadableStream<Uint8Array> {
    return ndjson(source);
  }

  /** This collection without the read cache: the source for reports and exports, which must not lag. */
  #fresh(): Collection<T> {
    if (this.#reader === this.#store) return this;
    this.#strictTwin ??= new Collection<T>(this.#store, this.name, this.#options, this.#log);
    return this.#strictTwin;
  }
  #strictTwin: Collection<T> | undefined;

  /** Write the NDJSON export of `source` (default: all documents, never from the read cache) to `exports/<collection>.ndjson[.gz]` (see ./export.ts). */
  exportTo(options: ExportOptions & { source?: AsyncIterable<Doc<T>> } = {}): Promise<ExportResult> {
    return exportTo(this.#store, this.name, options.source ?? this.#fresh().scan(), options);
  }

  /**
   * Snapshot the collection into a pack so scans, counts and big queries need a few requests
   * instead of one GET per document; documents changed since are read individually, so results
   * stay current. Incremental; run it periodically. A concurrent run loses with ConflictError.
   */
  pack(options?: PackOptions): Promise<PackStats> {
    return this.#packs.build(options);
  }

  dropPack(): Promise<void> {
    return this.#packs.drop();
  }

  #query(
    hits: AsyncGenerator<Hit>,
    limit: number,
    concurrency: number,
    bulk: boolean | undefined,
    where: ((data: T) => boolean) | undefined,
    adjacent: boolean,
  ): AsyncGenerator<Doc<T>> {
    if (bulk === false || (bulk === undefined && (where ? Infinity : limit) < BULK_MIN))
      return this.#verified(hits, limit, concurrency, undefined, where, adjacent);
    return this.#bulkQuery(hits, limit, concurrency, bulk, where, adjacent);
  }

  /** Buffers hits until the query is big enough that listing the collection beats one GET per hit, then reads unchanged documents from the pack. */
  async *#bulkQuery(
    hits: AsyncGenerator<Hit>,
    limit: number,
    concurrency: number,
    bulk: boolean | undefined,
    where: ((data: T) => boolean) | undefined,
    adjacent: boolean,
  ): AsyncGenerator<Doc<T>> {
    const head: Hit[] = [];
    let exhausted = false;
    const take = async (n: number) => {
      while (!exhausted && head.length < n) {
        const step = await hits.next();
        if (step.done) exhausted = true;
        else head.push(step.value);
      }
    };
    try {
      let view: PackView | null = null;
      if (bulk) view = await this.#packs.view();
      else {
        await take(BULK_MIN);
        if (!exhausted) view = await this.#packs.view();
        if (view) await take(Math.max(BULK_MIN, 16 * Math.ceil(view.manifest.count / 1000)));
        if (exhausted) view = null;
      }
      const all = (async function* () {
        yield* head;
        if (!exhausted) yield* hits;
      })();
      if (!view) {
        yield* this.#verified(all, limit, concurrency, undefined, where, adjacent);
        return;
      }
      const etags = await view.etags();
      const packed = view;
      const load = async (id: string) => (await this.#packed(packed, id, etags.get(id))) ?? (await this.#readHolder(id, this.#reader));
      yield* this.#verified(all, limit, concurrency, load, where, adjacent);
    } finally {
      await hits.return(undefined);
    }
  }

  async #packed(view: PackView | null, id: string, etag: string | undefined): Promise<Snapshot<T> | undefined> {
    if (!view || etag === undefined) return undefined;
    const entry = await view.lookup(id, etag);
    return entry && { etag: entry.etag, envelope: JSON.parse(entry.raw) as Envelope<T>, raw: entry.raw, locked: false };
  }

  #rangeHits(index: string, query: RangeQuery<T>, first: number): AsyncGenerator<Hit> {
    const { gt, gte, lt, lte, order = 'asc' } = query;
    const desc = order === 'desc';
    const spec = this.#index(index);
    if (desc && !spec.desc) throw new ValidationError(`${this.name} index "${index}" is not defined with desc: true`);
    // `null` is a valid bound (sorts first): select by `!== undefined`, never `??`.
    const lower = gt !== undefined ? gt : gte;
    const upper = lt !== undefined ? lt : lte;
    const anchor = lower !== undefined ? lower : upper;
    const base = `${this.#root}${desc ? 'r' : 'i'}/${index}/`;
    if (spec.compound) {
      this.#checkArity(index, spec, query.prefix?.length ?? 0, anchor !== undefined);
      return this.#tupleRangeHits(base, query, desc, lower, upper, anchor, first);
    }
    if (query.prefix !== undefined) throw new ValidationError(`${this.name} index "${index}" is not compound; \`prefix\` needs a compound index`);
    // No bounds: the whole index across value types (mirrored tags list in exactly the reverse order).
    if (anchor === undefined) return this.#hits(base, () => true, undefined, first);
    const lowEnc = lower === undefined ? undefined : encodeValue(lower);
    const highEnc = upper === undefined ? undefined : encodeValue(upper);

    // Listing runs ascending: forward entries from the lower bound, or inverted ones from the upper bound.
    let tag = typeTag(anchor);
    let start = lowEnc;
    let startExclusive = gt !== undefined;
    let end = highEnc;
    let endExclusive = lt !== undefined;
    if (desc) {
      tag = invertTag(tag);
      start = highEnc === undefined ? undefined : invertEncoded(highEnc);
      startExclusive = lt !== undefined;
      end = lowEnc === undefined ? undefined : invertEncoded(lowEnc);
      endExclusive = gt !== undefined;
    }
    const startAfter = start === undefined ? base + tag : startExclusive ? `${base}${start}0` : base + start; // "/" < "0"
    const inRange = (enc: string) => enc.startsWith(tag) && enc < tagUpperBound(tag) && (end === undefined || (endExclusive ? enc < end : enc <= end));
    return this.#hits(base, inRange, startAfter, first);
  }

  #checkArity(index: string, { arity }: IndexSpec<T>, length: number, ranged: boolean): void {
    if (arity === undefined || length + (ranged ? 1 : 0) <= arity) return;
    throw new ValidationError(`${this.name} index "${index}" has ${arity}-component tuples; this query needs ${length + (ranged ? 1 : 0)}`);
  }

  /**
   * Range over the component after `prefix`. Component codes are prefix-free: an entry whose next
   * component equals a bound starts with that bound's code (inclusive ends compare by prefix,
   * exclusive starts skip past it with "~", which sorts above every key character).
   */
  #tupleRangeHits(
    base: string,
    { prefix = [], gt, lt }: RangeQuery<T>,
    desc: boolean,
    lower: IndexValue | undefined,
    upper: IndexValue | undefined,
    anchor: IndexValue | undefined,
    first: number,
  ): AsyncGenerator<Hit> {
    const root = base + (prefix.length ? encodeTuple(prefix, desc) : '');
    const skip = root.length - base.length;
    if (anchor === undefined) return this.#hits(root, () => true, undefined, first);
    const lowEnc = lower === undefined ? undefined : encodeComponent(lower, desc);
    const highEnc = upper === undefined ? undefined : encodeComponent(upper, desc);
    const tag = desc ? invertTag(typeTag(anchor)) : typeTag(anchor);
    const [start, startExclusive, end, endExclusive] = desc
      ? [highEnc, lt !== undefined, lowEnc, gt !== undefined]
      : [lowEnc, gt !== undefined, highEnc, lt !== undefined];
    const startAfter = start === undefined ? root + tag : startExclusive ? `${root}${start}~` : root + start;
    const inRange = (enc: string) => {
      const rest = enc.slice(skip);
      if (!rest.startsWith(tag)) return false;
      if (end === undefined) return true;
      return endExclusive ? rest < end : rest < end || rest.startsWith(end);
    };
    return this.#hits(root, inRange, startAfter, first);
  }

  async create(input: unknown, { id = ulid() }: { id?: string } = {}): Promise<Doc<T>> {
    const data = await parse(this.#options.schema, input);
    const exists = () => new ConflictError(`${this.name}/${id} already exists`, { cause: 'exists' });
    for (let attempt = 0; ; attempt++) {
      // First try create-only on an empty key. A tombstone of this id (caller-chosen ids only) is
      // replaced by a write conditional on it, so a fenced create still can't land.
      const snap = attempt === 0 ? ABSENT : await this.#read(id);
      if (snap.envelope || snap.locked) throw exists();
      try {
        return (await this.#commit(snap, this.#successor(null, assertId(id), data)))!;
      } catch (error) {
        const raced = error instanceof ConflictError && (error.cause === 'exists' || error.cause === 'stale');
        if (!raced) throw error;
        if (attempt >= 3) throw exists();
      }
    }
  }

  /** Replace the document's data. Without `ifMatch`: last writer wins. */
  async replace(id: string, input: unknown, { ifMatch }: WriteOptions = {}): Promise<Doc<T>> {
    const snap = await this.#current(id, ifMatch);
    const data = await parse(this.#options.schema, input);
    return (await this.#commit(snap, this.#successor(snap.envelope, id, data)))!;
  }

  /**
   * Read-modify-write, retried on concurrent modification (or an undecided transaction) up to
   * `retries` times. With `ifMatch` no retry.
   *
   * Group commit: concurrent updates of one id in this process are applied in call order with a
   * single conditional PUT, and every caller of the round gets the combined result. A change that
   * throws or yields an invalid document fails only its caller; so does the offending one of a
   * unique conflict. Not combined: calls with `ifMatch` and updates issued from inside a round.
   */
  update(id: string, change: (data: T) => unknown, { ifMatch, retries = 5 }: WriteOptions & { retries?: number } = {}): Promise<Doc<T>> {
    if (ifMatch !== undefined || !validId(id) || inRound.getStore()) return this.#updateOne(id, change, ifMatch, retries);
    const { promise, resolve, reject } = Promise.withResolvers<Doc<T>>();
    const queue = this.#updates.get(id);
    const waiter: UpdateWaiter<T> = { change, retries, attempts: 0, resolve, reject, run: AsyncLocalStorage.snapshot() };
    if (queue) queue.push(waiter);
    else {
      this.#updates.set(id, [waiter]);
      detached(() => void this.#drainUpdates(id));
    }
    return promise;
  }

  async #updateOne(id: string, change: (data: T) => unknown, ifMatch: string | undefined, retries: number): Promise<Doc<T>> {
    for (let attempt = 0; ; attempt++) {
      try {
        const snap = await this.#current(id, ifMatch);
        const data = await parse(this.#options.schema, change(structuredClone(snap.envelope!.data)));
        return (await this.#commit(snap, this.#successor(snap.envelope, id, data)))!;
      } catch (error) {
        if (!(error instanceof ConflictError) || error.cause !== 'stale' || ifMatch !== undefined || attempt >= retries) throw error;
        await jitter(attempt);
      }
    }
  }

  async #drainUpdates(id: string): Promise<void> {
    const queue = this.#updates.get(id)!;
    try {
      while (queue.length > 0) {
        const batch = queue.splice(0);
        await inRound
          .run(true, () => this.#updateRound(id, batch))
          .catch((error: unknown) => {
            for (const w of batch) w.reject(error);
          });
      }
    } finally {
      this.#updates.delete(id);
    }
  }

  async #updateRound(id: string, batch: UpdateWaiter<T>[]): Promise<void> {
    if (batch.length === 1) {
      const [w] = batch as [UpdateWaiter<T>];
      return this.#updateOne(id, this.#inContext(w), undefined, w.retries).then(w.resolve, w.reject);
    }
    let waiting = batch;
    for (;;) {
      let snap: Snapshot<T>;
      try {
        snap = await this.#current(id, undefined);
      } catch (error) {
        if (!(await this.#retryRound(waiting, error))) return;
        waiting = waiting.filter((w) => w.attempts <= w.retries);
        continue;
      }
      let data = snap.envelope!.data;
      const applied: UpdateWaiter<T>[] = [];
      for (const w of waiting) {
        try {
          const next = await parse(this.#options.schema, await this.#inContext(w)(structuredClone(data)));
          this.#derive(id, next); // invalid index or unique values fail this caller only
          data = next;
          applied.push(w);
        } catch (error) {
          w.reject(error);
        }
      }
      waiting = applied;
      if (waiting.length === 0) return;
      try {
        const doc = (await this.#commit(snap, this.#successor(snap.envelope, id, data)))!;
        for (const w of waiting) w.resolve(doc);
        return;
      } catch (error) {
        if (error instanceof ConflictError && error.cause !== 'stale' && waiting.length > 1) {
          // e.g. a unique conflict: apply the changes one by one to find the offender.
          for (const w of waiting) await this.#updateOne(id, this.#inContext(w), undefined, w.retries).then(w.resolve, w.reject);
          return;
        }
        if (!(await this.#retryRound(waiting, error))) return;
        waiting = waiting.filter((w) => w.attempts <= w.retries);
      }
    }
  }

  #inContext(w: UpdateWaiter<T>): (data: T) => unknown {
    return (data) => w.run(() => inRound.run(true, () => w.change(data)));
  }

  /** Throws what #prepare would throw for the index and unique values of `data`. */
  #derive(id: string, data: T): void {
    this.#slots({ id, version: 0, createdAt: '', updatedAt: '', inc: '', gen: '', data });
    for (const name of Object.keys(this.#options.unique ?? {})) this.#uniqueValue(name, data);
  }

  /** After a failed round: a stale conflict costs every waiter one attempt (those out of retries fail), any other error fails all. Returns whether anyone is left. */
  async #retryRound(waiting: UpdateWaiter<T>[], error: unknown): Promise<boolean> {
    const stale = error instanceof ConflictError && error.cause === 'stale';
    let left = 0;
    let attempt = 0;
    for (const w of waiting) {
      if (stale && w.attempts < w.retries) {
        attempt = Math.max(attempt, w.attempts++);
        left++;
      } else {
        w.attempts = Infinity;
        w.reject(error);
      }
    }
    if (left > 0) await jitter(attempt);
    return left > 0;
  }

  async delete(id: string, { ifMatch }: WriteOptions = {}): Promise<boolean> {
    const snap = await this.#read(id);
    if (!snap.envelope) return false;
    if (snap.locked || (ifMatch !== undefined && ifMatch !== snap.etag)) throw this.#stale(id);
    await this.#commit(snap, null);
    return true;
  }

  /** Write missing index entries (run after adding or changing an index) and delete dead ones. */
  async reindex({ signal, concurrency }: { signal?: AbortSignal; concurrency?: number } = {}): Promise<{ documents: number; removed: number }> {
    const width = concurrencyOf(concurrency, this.#concurrency);
    const wanted = new Set<string>();
    let documents = 0;
    await forEachConcurrent(
      this.#ids(),
      async (id) => {
        signal?.throwIfAborted();
        const snap = await this.#read(id);
        const env = snap.envelope;
        if (!env) {
          if (!snap.locked) await this.#reap(id, snap);
          return;
        }
        if (snap.locked) return;
        documents++;
        const meta = JSON.stringify({ inc: env.inc, version: env.version, base: snap.etag, at: isoNow(clockOf(this.#store)) } satisfies WriterMeta);
        const keys = [...this.#slots(env)].map((slot) => this.#entryKey(slot, env.gen));
        for (const key of keys) wanted.add(key);
        await Promise.all(keys.map((key) => this.#store.put(key, meta, { ifNoneMatch: '*', contentType: JSON_TYPE }).catch(ignorePrecondition)));
      },
      width,
    );
    let removed = 0;
    for (const kind of ['i', 'r']) {
      await forEachConcurrent(
        listAll(this.#store, { prefix: `${this.#root}${kind}/` }),
        async ({ key }) => {
          if (wanted.has(key)) return;
          signal?.throwIfAborted();
          const hit = this.#parseHit(key);
          if (hit) {
            if (!(await this.#removeIfDead(hit, await this.#readHolder(hit.id)))) return;
          } else {
            await this.#store.delete(key); // not an entry key
          }
          removed++;
        },
        width,
      );
    }
    return { documents, removed };
  }

  get [internals](): CollectionInternals<T> {
    return {
      store: this.#store,
      name: this.name,
      key: this.#docKey,
      read: (id) => this.#read(id),
      parse: (input) => parse(this.#options.schema, input),
      successor: (prev, id, data) => this.#successor(prev, id, data),
      prepare: (prev, base, next, tx) => this.#prepare(prev, base, next, tx),
      commit: (snap, next) => this.#commit(snap, next),
      discard: (p) => this.#discard(p),
      settle: (winner, loser) => this.#settle(winner, loser),
      toDoc: (envelope, etag) => this.#toDoc(envelope, etag),
    };
  }

  /** Read a document, settling intents of decided transactions on the way; an undecided one yields the state before it, `locked`. */
  async #read(id: string, store: ObjectStore = this.#store): Promise<Snapshot<T>> {
    const key = this.#docKey(id);
    for (let attempt = 0; ; attempt++) {
      const obj = await store.get(key);
      if (!obj) return ABSENT;
      const raw = utf8.decode(obj.body);
      const stored = JSON.parse(raw) as Envelope<T> | { pending: Pending } | { tombstone: Tombstone };
      if ('tombstone' in stored) return { etag: obj.etag, envelope: null, raw, locked: false };
      if (!('pending' in stored)) return { etag: obj.etag, envelope: stored, raw, locked: false };
      const { pending } = stored;
      const outcome = attempt < 3 ? await resolvePending(this.#store, key, obj.etag, pending) : 'in-progress';
      const prev = envelopeOf<T>(pending.prev);
      if (outcome === 'in-progress') return { etag: obj.etag, envelope: prev, raw: null, locked: true };
      if (outcome === 'raced') continue;
      const next = envelopeOf<T>(pending.next);
      const [winner, loser] = outcome === 'forward' ? [next, prev] : [prev, next];
      await this.#settle(winner, loser, outcome === 'forward').catch((error: unknown) => this.#log.warn('transaction cleanup failed', { id, error }));
    }
  }

  /** #read, but an invalid id (e.g. from a corrupt claim) reads as absent. */
  #readHolder(id: string, store: ObjectStore = this.#store): Promise<Snapshot<T>> {
    try {
      assertId(id);
    } catch {
      return Promise.resolve(ABSENT);
    }
    return this.#read(id, store);
  }

  async #current(id: string, ifMatch: string | undefined): Promise<Snapshot<T>> {
    const snap = await this.#read(id);
    if (!snap.envelope) throw new NotFoundError(`${this.name}/${id} not found`);
    if (snap.locked || (ifMatch !== undefined && ifMatch !== snap.etag)) throw this.#stale(id);
    return snap;
  }

  async *#ids(after?: string, first = MAX_PAGE): AsyncGenerator<string> {
    const objects = listGrowing(this.#store, { prefix: `${this.#root}d/`, startAfter: after === undefined ? undefined : this.#docKey(after) }, first);
    for await (const { key } of objects) yield key.slice(this.#root.length + 2, -'.json'.length);
  }

  /** Index entries under `prefix` while `inRange`. */
  async *#hits(prefix: string, inRange: (enc: string) => boolean, startAfter: string | undefined, first: number): AsyncGenerator<Hit> {
    for await (const { key } of listGrowing(this.#store, { prefix, startAfter }, first)) {
      const hit = this.#parseHit(key);
      if (!hit) continue;
      if (!inRange(hit.slot.split('/')[2]!)) return;
      yield hit;
    }
  }

  /** `<kind>/<index>/<enc>/<id>/<gen>` below the root. */
  #parseHit(key: string): Hit | null {
    const parts = key.slice(this.#root.length).split('/');
    if (parts.length !== 5) return null;
    const [kind, index, enc, id, gen] = parts as [string, string, string, string, string];
    return { id, slot: `${kind}/${index}/${enc}/${id}`, key, gen };
  }

  /**
   * Load the documents behind hits and yield each at its first hit it really has, so ordering
   * follows current values. Hits of one document share a read; dead hits are deleted on the way.
   * `adjacent`: all hits of a document are listed consecutively, so only the previous id is
   * remembered. Ranges and tuple prefixes need the full set: a document updated during the query
   * can match again at another position.
   */
  async *#verified(
    hits: AsyncGenerator<Hit>,
    limit: number,
    concurrency: number,
    /** Snapshots as of a pack listing, possibly older than the hit. */
    bulkLoad?: (id: string) => Promise<Snapshot<T>>,
    where?: (data: T) => boolean,
    adjacent = false,
  ): AsyncGenerator<Doc<T>> {
    const yielded = adjacent ? new LastId() : new Set<string>();
    const reads = new Map<string, { snap: Promise<Snapshot<T>>; refs: number }>();
    const cleanup = new Set<Promise<unknown>>();
    let count = 0;
    let examined = 0;
    const reach = where ? Infinity : limit;
    const fresh = async function* () {
      for await (const hit of hits) if (!yielded.has(hit.id)) yield hit;
    };
    const load = (hit: Hit) => {
      let read = reads.get(hit.id);
      if (!read) {
        read = { snap: bulkLoad ? bulkLoad(hit.id) : this.#readHolder(hit.id, this.#reader), refs: 0 };
        reads.set(hit.id, read);
      }
      read.refs++;
      return read.snap.then((snap) => ({ hit, snap }));
    };
    try {
      for await (let { hit, snap } of ordered(fresh(), load, () => window(concurrency, reach, where ? examined : count))) {
        examined++;
        const read = reads.get(hit.id)!;
        if (--read.refs === 0) reads.delete(hit.id);
        if (!this.#needed(hit, snap) && (bulkLoad || this.#reader !== this.#store)) {
          // The index disagrees with a possibly stale copy: decide on the current one.
          snap = await this.#readHolder(hit.id);
          if (read.refs > 0) read.snap = Promise.resolve(snap);
        }
        if (!this.#needed(hit, snap)) {
          const job = this.#removeIfDead(hit, snap)
            .catch((error: unknown) => this.#log.debug('index cleanup skipped', { key: hit.key, error }))
            .finally(() => cleanup.delete(job));
          cleanup.add(job);
          continue;
        }
        if (yielded.has(hit.id) || !snap.envelope || !this.#slots(snap.envelope).has(hit.slot)) continue;
        yielded.add(hit.id); // a document that fails `where` fails it at every later hit too
        if (where && !where(snap.envelope.data)) continue;
        yield this.#toDoc(snap.envelope, snap.etag!);
        if (++count >= limit) return;
      }
    } finally {
      await Promise.all(cleanup);
    }
  }

  /** Does the document need this entry? Undecided transactions keep everything. */
  #needed(hit: Hit, snap: Snapshot<T>): boolean {
    if (snap.locked) return true;
    const env = snap.envelope;
    return !!env && env.gen === hit.gen && this.#slots(env).has(hit.slot);
  }

  /** Delete an entry the document does not need, if no write can make it needed again: one of the current generation that the document lacks (index definition changed), or one whose writer has settled. */
  async #removeIfDead(hit: Hit, snap: Snapshot<T>): Promise<boolean> {
    if (this.#needed(hit, snap)) return false;
    if (snap.envelope?.gen !== hit.gen) {
      const obj = await this.#store.get(hit.key);
      if (!obj) return false;
      const meta = JSON.parse(utf8.decode(obj.body)) as WriterMeta;
      if (!this.#settled(meta, snap)) return false;
    }
    await this.#store.delete(hit.key);
    return true;
  }

  /**
   * Can the writer described by `meta` no longer change the document? Stable: once settled, always.
   * - Same incarnation and the document has a version >= the writer's: that version is decided and
   *   the writer's base is gone for good (ETags are content hashes; a rollback restores exactly the
   *   state before its intent).
   * - An update whose base ETag is not the stored one can never land.
   * - A create (no base) lands whenever the key is free, so it is settled once the key holds
   *   anything else (#tombstone fences it) or it is older than MAX_REQUEST_AGE. Keys become free
   *   again only by removing a tombstone, after MAX_REQUEST_AGE.
   * Undecided transactions never are settled.
   */
  #settled(meta: WriterMeta, snap: Snapshot<T>): boolean {
    if (snap.locked) return false;
    const env = snap.envelope;
    if (env && env.inc === meta.inc) return env.version >= meta.version;
    if (meta.base) return snap.etag !== meta.base;
    return snap.etag !== null || isOlderThan(meta.at, MAX_REQUEST_AGE_SECONDS, clockOf(this.#store));
  }

  #successor(prev: Envelope<T> | null, id: string, data: T): Envelope<T> {
    const at = isoNow(clockOf(this.#store));
    return prev
      ? { id, version: prev.version + 1, createdAt: prev.createdAt, updatedAt: at, inc: prev.inc, gen: prev.gen, data }
      : { id, version: 1, createdAt: at, updatedAt: at, inc: ulid(), gen: ulid(), data };
  }

  async #commit(snap: Snapshot<T>, next: Envelope<T> | null): Promise<Doc<T> | null> {
    const id = (next ?? snap.envelope)!.id;
    const key = this.#docKey(id);
    const p = await this.#prepare(snap.envelope, snap.etag, next);
    let etag = '';
    try {
      if (p.raw === null) {
        // A delete leaves a tombstone: a stalled create of this id must not find the key free until it is too old to land.
        await this.#store.put(key, tombstoneBody(p.at), { ifMatch: snap.etag!, contentType: JSON_TYPE });
      } else {
        const condition = snap.etag === null ? { ifNoneMatch: '*' as const, requestTime: p.at } : { ifMatch: snap.etag };
        ({ etag } = await this.#store.put(key, p.raw, { ...condition, contentType: JSON_TYPE }));
      }
    } catch (error) {
      // Only a definite rejection proves the document was not written; otherwise claims and entries stay until provably dead.
      if (definite(error)) await this.#discard(p).catch((e: unknown) => this.#log.warn('cleanup after a failed write failed', { id, error: e }));
      if (error instanceof PreconditionFailedError) {
        throw snap.etag ? this.#stale(id) : new ConflictError(`${this.name}/${id} already exists`, { cause: 'exists' });
      }
      throw error;
    }
    // Leftovers of the old version are harmless; a failed cleanup is repaired lazily.
    await this.#settle(p.next, p.prev).catch((error: unknown) => this.#log.warn('cleanup of the previous version failed', { id, error }));
    return p.next ? this.#toDoc(p.next, etag) : null;
  }

  /** Claim new unique values and write the new version's index entries, before the document (generation rules: see the file header). */
  async #prepare(prev: Envelope<T> | null, base: string | null, next: Envelope<T> | null, tx?: TxContext<T>): Promise<Prepared<T>> {
    const id = (next ?? prev)!.id;
    const at = isoNow(clockOf(this.#store));
    const p: Prepared<T> = { id, prev, next: null, raw: null, base, at, claims: [] };
    if (!next) return p;
    // Encode up front: invalid values must fail before anything is persisted.
    const after = this.#slots(next);
    const uniques = this.#newUniques(prev, next.data);
    const carry = prev !== null && prev.inc === next.inc && sameSet(this.#slots(prev), after);
    p.next = { ...next, gen: carry ? prev.gen : ulid() };
    p.raw = JSON.stringify(p.next);
    const meta: WriterMeta = { inc: next.inc, version: next.version, base, at };
    // Only after every write has settled may a failure be cleaned up, or a late success would be left behind.
    const body = JSON.stringify(meta);
    const results = await Promise.allSettled([
      ...uniques.map(([name, enc]) => this.#claim(name, enc, p, meta, tx)),
      ...(carry ? [] : [...after].map((slot) => this.#store.put(this.#entryKey(slot, p.next!.gen), body, { contentType: JSON_TYPE }))),
    ]);
    const failed = results.find((r) => r.status === 'rejected'); // claims come first: a unique conflict wins
    if (failed) {
      await this.#discard(p).catch(() => {});
      throw failed.reason;
    }
    return p;
  }

  /** Undo #prepare for a write that definitely did not land. */
  async #discard(p: Prepared<T>): Promise<void> {
    const next = p.next;
    await Promise.all([
      ...(next && next.gen !== p.prev?.gen ? [...this.#slots(next)].map((slot) => this.#store.delete(this.#entryKey(slot, next.gen))) : []),
      ...p.claims.map(async ({ name, enc, key, etag, prev }) => {
        if (prev) return void (await this.#store.put(key, JSON.stringify(prev), { ifMatch: etag, contentType: JSON_TYPE }).catch(ignorePrecondition));
        const holder = await this.#read(p.id);
        if (holder.locked || (holder.envelope && this.#uniqueValue(name, holder.envelope.data) === enc)) return;
        await this.#store.delete(key, { ifMatch: etag }).catch(ignorePrecondition); // re-claimed meanwhile: keep
      }),
    ]);
  }

  /**
   * After `winner` replaced `loser` (commit, roll-forward or roll-back): delete the loser's index
   * generation and release unique values only it had. `loserCommitted`: not a rolled-back intent.
   */
  async #settle(winner: Envelope<T> | null, loser: Envelope<T> | null, loserCommitted = true): Promise<void> {
    if (!loser) return;
    const sameGen = winner !== null && winner.gen === loser.gen;
    await Promise.all([
      ...(sameGen ? [] : [...this.#slots(loser)].map((slot) => this.#store.delete(this.#entryKey(slot, loser.gen)))),
      ...Object.keys(this.#options.unique ?? {}).flatMap((name) => {
        const enc = this.#uniqueValue(name, loser.data);
        return enc !== undefined && enc !== (winner ? this.#uniqueValue(name, winner.data) : undefined)
          ? [this.#release(name, enc, loser, loserCommitted)]
          : [];
      }),
    ]);
  }

  #stale = (id: string) => new ConflictError(`${this.name}/${id} was modified concurrently`, { cause: 'stale' });

  #toDoc(envelope: Envelope<T>, etag: string): Doc<T> {
    const { id, version, createdAt, updatedAt, data } = envelope;
    return { id, version, etag, createdAt, updatedAt, data };
  }

  #index(index: string): IndexSpec<T> {
    if (!Object.hasOwn(this.#options.indexes ?? {}, index)) throw new ValidationError(`${this.name} has no index "${index}"`);
    return this.#indexes.get(index)!;
  }

  /** Index slots (`<kind>/<index>/<enc>/<id>`) of a version. */
  #slots(env: Envelope<T>): Set<string> {
    const slots = new Set<string>();
    for (const [index, { by, desc, compound, arity }] of this.#indexes) {
      const raw = by(env.data);
      if (raw === undefined) continue;
      if (compound) {
        const tuples = tuplesOf(raw as IndexTuple | readonly IndexTuple[]);
        // A shorter tuple is a prefix of a longer one, so a prefix query would list the document under both.
        const length = arity ?? tuples[0]?.length;
        for (const tuple of tuples) {
          if (tuple.length !== length) {
            throw new ValidationError(
              arity !== undefined
                ? `${this.name} index "${index}" needs ${arity}-component tuples, got ${tuple.length}`
                : `${this.name} index "${index}": tuples of one document must have the same length, got ${length} and ${tuple.length} (set \`arity\` to fix it)`,
            );
          }
          slots.add(`i/${index}/${encodeTuple(tuple)}/${env.id}`);
          if (desc) slots.add(`r/${index}/${encodeTuple(tuple, true)}/${env.id}`);
        }
        continue;
      }
      for (const value of Array.isArray(raw) ? raw : [raw]) {
        const enc = encodeValue(value as IndexValue);
        slots.add(`i/${index}/${enc}/${env.id}`);
        if (desc) slots.add(`r/${index}/${invertEncoded(enc)}/${env.id}`);
      }
    }
    return slots;
  }

  #uniqueValue(name: string, data: T): string | undefined {
    const value = this.#options.unique?.[name]?.(data);
    if (value === undefined || value === null) return undefined;
    return Array.isArray(value) ? encodeTuple(value) : encodeValue(value as IndexValue);
  }

  /** Unique values `data` has and `prev` lacked. */
  #newUniques(prev: Envelope<T> | null, data: T): [string, string][] {
    return Object.keys(this.#options.unique ?? {}).flatMap((name) => {
      const enc = this.#uniqueValue(name, data);
      return enc !== undefined && (prev === null || this.#uniqueValue(name, prev.data) !== enc) ? [[name, enc] as [string, string]] : [];
    });
  }

  /**
   * Claim a unique value. Another document's claim is respected while it has the value or its
   * writer may still land. An update in flight is fenced at once (bumping the holder's version); a
   * create in flight by a tombstone on its key, after `claimGraceSeconds`.
   */
  async #claim(name: string, enc: string, p: Prepared<T>, meta: WriterMeta, tx?: TxContext<T>): Promise<void> {
    const key = this.#uniqueKey(name, enc);
    const body = JSON.stringify({ id: p.id, ...meta } satisfies Claim);
    const taken = () => new ConflictError(`${this.name}: unique "${name}" already taken`, { cause: 'unique' });
    for (let attempt = 0; attempt < 6; attempt++) {
      try {
        const { etag } = await this.#store.put(key, body, { ifNoneMatch: '*', contentType: JSON_TYPE });
        return void p.claims.push({ name, enc, key, etag });
      } catch (error) {
        if (!(error instanceof PreconditionFailedError)) throw error;
      }
      const existing = await this.#store.get(key);
      if (!existing) continue;
      const claim = await this.#effective(JSON.parse(utf8.decode(existing.body)) as Claim, name, enc);
      if (claim === 'held') throw taken();
      let replaced: Claim | undefined;
      if (claim && claim.id !== p.id) {
        const holder = await this.#readHolder(claim.id);
        const state = this.#claimState(claim, name, enc, holder);
        if (state === 'held') {
          // A swap: this transaction also writes the holder, without the value.
          const next = tx?.nextOf(claim.id);
          if (!tx || holder.locked || next === undefined || (next !== null && this.#uniqueValue(name, next.data) === enc)) throw taken();
          replaced = claim;
        } else if (state === 'pending') {
          // A create gets the grace period to land first.
          if (!holder.envelope && !isOlderThan(claim.at, this.#grace, clockOf(this.#store))) throw taken();
          if (holder.envelope) {
            await this.#fence(holder).catch((error: unknown) => {
              if (!(error instanceof ConflictError)) throw error;
            });
          } else await this.#tombstone(claim.id, holder);
          continue;
        }
      }
      const next = replaced ? JSON.stringify({ id: p.id, ...meta, tx: tx!.id, prev: replaced } satisfies Claim) : body;
      try {
        const { etag } = await this.#store.put(key, next, { ifMatch: existing.etag, contentType: JSON_TYPE });
        return void p.claims.push({ name, enc, key, etag, ...(replaced && { prev: replaced }) });
      } catch (error) {
        if (!(error instanceof PreconditionFailedError)) throw error;
      }
    }
    throw taken();
  }

  /**
   * The claim that decides. For a takeover inside a transaction: held while it is undecided, the
   * new holder's once committed, otherwise the replaced `prev` (or nobody). Plain claims decide themselves.
   */
  async #effective(claim: Claim, name: string, enc: string): Promise<Claim | null | 'held'> {
    if (claim.tx === undefined) return claim;
    const { tx, prev, ...own } = claim;
    const status = await txStatus(this.#store, tx);
    if (status === 'pending') return 'held';
    if (status === 'committed') return own;
    if (status === 'missing') {
      // Finished (every intent settled) or never started.
      const holder = await this.#readHolder(claim.id);
      if (holder.locked || (holder.envelope && this.#uniqueValue(name, holder.envelope.data) === enc)) return own;
    }
    return prev ?? null;
  }

  /** `known`: a committed version of the holder seen earlier (e.g. the one just deleted); writers of that incarnation up to its version are settled even if the document is gone. */
  #claimState(claim: Claim, name: string, enc: string, holder: Snapshot<T>, known?: Envelope<T>): 'held' | 'pending' | 'dead' {
    if (!validId(claim.id)) return 'dead'; // corrupt: no document can hold it
    if (holder.locked) return 'held';
    if (holder.envelope && this.#uniqueValue(name, holder.envelope.data) === enc) return 'held';
    const passed = known !== undefined && known.inc === claim.inc && known.version >= claim.version;
    return passed || this.#settled(claim, holder) ? 'dead' : 'pending';
  }

  /** Move a document to a new version with the same data, so writes based on the old one fail. */
  async #fence(holder: Snapshot<T>): Promise<void> {
    const env = holder.envelope!;
    await this.#commit(holder, { ...this.#successor(env, env.id, env.data), updatedAt: env.updatedAt });
  }

  /** Make a pending create of `id` impossible with a tombstone on its key, conditional on the state `holder` saw. False if the key changed meanwhile. */
  async #tombstone(id: string, holder: Snapshot<T>): Promise<boolean> {
    const condition = holder.etag === null ? { ifNoneMatch: '*' as const } : { ifMatch: holder.etag };
    try {
      await this.#store.put(this.#docKey(id), tombstoneBody(isoNow(clockOf(this.#store))), { ...condition, contentType: JSON_TYPE });
      return true;
    } catch (error) {
      if (error instanceof PreconditionFailedError) return false;
      throw error;
    }
  }

  /** Remove a tombstone once MAX_REQUEST_AGE has passed: S3 rejects every create it could have fenced. */
  async #reap(id: string, snap: Snapshot<T>): Promise<void> {
    const tomb = snap.raw === null ? undefined : tombstoneOf(snap.raw);
    if (!tomb || !isOlderThan(tomb.at, MAX_REQUEST_AGE_SECONDS, clockOf(this.#store))) return;
    await this.#store.delete(this.#docKey(id), { ifMatch: snap.etag! }).catch(ignorePrecondition);
  }

  /** Release the claim of a replaced version once no write of that document can still need it. */
  async #release(name: string, enc: string, loser: Envelope<T>, committed: boolean): Promise<void> {
    const key = this.#uniqueKey(name, enc);
    const existing = await this.#store.get(key);
    if (!existing) return;
    const claim = await this.#effective(JSON.parse(utf8.decode(existing.body)) as Claim, name, enc);
    if (claim === 'held') return;
    if (claim) {
      if (claim.id !== loser.id) return;
      if (this.#claimState(claim, name, enc, await this.#readHolder(loser.id), committed ? loser : undefined) !== 'dead') return;
    }
    await this.#store.delete(key, { ifMatch: existing.etag }).catch(ignorePrecondition);
  }
}

async function* uniqueIds(hits: AsyncGenerator<{ id: string }>, limit: number): AsyncGenerator<string> {
  const seen = new Set<string>();
  for await (const { id } of hits) {
    if (seen.has(id)) continue;
    seen.add(id);
    yield id;
    if (seen.size >= limit) return;
  }
}

/** Reads in flight: slow start (8, then twice what was taken) so early stoppers don't pay for a full window. */
const window = (concurrency: number, limit: number, taken: number) => Math.min(concurrency, limit - taken, Math.max(8, 2 * taken));

function concurrencyOf(value: number | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value < 1 || value > 1000) throw new ValidationError('concurrency must be an integer from 1 to 1000');
  return value;
}

interface Tombstone {
  at: string;
}

/** Stored in place of a deleted or fenced document; reads as absent. */
export const tombstoneBody = (at: string): string => JSON.stringify({ tombstone: { at } satisfies Tombstone });

export const tombstoneOf = (raw: string): Tombstone | undefined => (JSON.parse(raw) as { tombstone?: Tombstone }).tombstone;

function envelopeOf<T>(raw: string | null): Envelope<T> | null {
  if (raw === null) return null;
  const stored = JSON.parse(raw) as Envelope<T> | { tombstone: Tombstone };
  return 'tombstone' in stored ? null : stored;
}

function validId(id: string): boolean {
  try {
    assertId(id);
    return true;
  } catch {
    return false;
  }
}

/** True only if the write provably did not take effect. Ambiguous errors (timeouts, network, 5xx) and 408/429 are no proof. */
const definite = (error: unknown) =>
  (error instanceof PreconditionFailedError && !error.ambiguous) ||
  (error instanceof StorageError && !error.ambiguous && error.status >= 400 && error.status < 500 && error.status !== 408 && error.status !== 429);

const ignorePrecondition = (error: unknown) => {
  if (!(error instanceof PreconditionFailedError)) throw error;
};

interface IndexSpec<T> {
  by: (doc: T) => unknown;
  desc: boolean;
  compound: boolean;
  arity?: number;
}

function indexSpec<T>(name: string, definition: IndexDefinition<T>): IndexSpec<T> {
  if (typeof definition === 'function') return { by: definition, desc: false, compound: false };
  if ('fields' in definition) {
    if (typeof definition.fields !== 'function') throw new ValidationError(`Index "${name}": \`fields\` must be a function`);
    const { arity } = definition;
    if (arity !== undefined && !(Number.isInteger(arity) && arity >= 1)) throw new ValidationError(`Index "${name}": \`arity\` must be a positive integer`);
    return { by: definition.fields, desc: !!definition.desc, compound: true, arity };
  }
  return { by: definition.by, desc: !!definition.desc, compound: false };
}

function tuplesOf(raw: IndexTuple | readonly IndexTuple[]): readonly IndexTuple[] {
  if (!Array.isArray(raw)) throw new ValidationError('A compound index must return a tuple (array) or an array of tuples');
  if (raw.length === 0) return [];
  return Array.isArray(raw[0]) ? (raw as readonly IndexTuple[]) : [raw as IndexTuple];
}

/** S3's cap on keys per LIST. */
const MAX_PAGE = 1000;

/** First LIST page size for about `limit` results: twice that (room for stale entries), bigger with a `where`, a full page without a limit. */
const firstPage = (limit: number, filtered = false): number =>
  limit === Infinity ? MAX_PAGE : Math.min(MAX_PAGE, Math.max(filtered ? 256 : 32, Math.ceil(limit * (filtered ? 8 : 2))));

/** Like listAll, but the first page asks for `first` keys and each next one for 4× more. */
async function* listGrowing(store: ObjectStore, options: { prefix: string; startAfter?: string }, first: number): AsyncGenerator<{ key: string }> {
  let maxKeys = Math.min(MAX_PAGE, first);
  let continuationToken: string | undefined;
  do {
    const page = await store.list({ ...options, maxKeys, continuationToken });
    yield* page.objects;
    continuationToken = page.nextToken;
    maxKeys = Math.min(MAX_PAGE, maxKeys * 4);
  } while (continuationToken);
}

const both = <T>(a: ((data: T) => boolean) | undefined, b: ((data: T) => boolean) | undefined) => (a && b ? (data: T) => a(data) && b(data) : (a ?? b));

const sameSet = (a: Set<string>, b: Set<string>) => a.size === b.size && a.isSubsetOf(b);

const raise = (error: Error): never => {
  throw error;
};

export const jitter = (attempt: number) => new Promise((resolve) => setTimeout(resolve, Math.random() * 20 * 2 ** attempt));
