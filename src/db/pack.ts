import { createHash } from 'node:crypto';
import { ConflictError, PreconditionFailedError } from '../errors.ts';
import { ulid, ulidTime, ulidTimeOf } from '../ids.ts';
import { listAll, type ObjectInfo, type ObjectStore } from '../storage/types.ts';
import { clockOf, epochMs, isOlderThan, isoNow } from '../time.ts';
import { forEachConcurrent, ordered } from './pipeline.ts';

/**
 * Packs: immutable snapshots of a collection, so bulk reads need few requests instead of one GET
 * per document. Layout below `c/<name>/`:
 *
 *   p/current.json   manifest of the current pack (replaced with If-Match)
 *   p/s/<sha256>     segment: `<id>\t<etag>\t<stored JSON>\n` lines of a contiguous id range,
 *                    content-addressed, so an unchanged range keeps its object
 *
 * Correctness never depends on freshness: a packed copy is used only if its ETag equals the one
 * LIST returned, i.e. what a GET would return. Anything else falls back to GET. Only plain
 * committed documents are packed.
 */

export interface PackSegment {
  key: string;
  /** First and last id in the segment. */
  first: string;
  last: string;
  count: number;
  bytes: number;
}

export interface PackManifest {
  pack: string;
  createdAt: string;
  count: number;
  segments: PackSegment[];
  /** Segments dropped by a recent pack; deleted once readers can't need them anymore. */
  retired: { key: string; at: string }[];
}

export interface PackOptions {
  /** Documents per segment. Default 5000. */
  segmentDocs?: number;
  /** Bytes per segment (a single larger document still gets its own segment). Default 8 MiB. */
  segmentBytes?: number;
  /** GETs of changed documents in flight. Default 32. */
  concurrency?: number;
  signal?: AbortSignal;
}

export interface PackStats {
  /** Documents in the new pack. */
  documents: number;
  /** Documents taken from the previous pack without a GET. */
  reused: number;
  /** Documents read with a GET. */
  fetched: number;
  segments: number;
  /** Segments uploaded (the others were unchanged). */
  written: number;
  /** Old segments deleted. */
  deleted: number;
}

export interface PackEntry {
  etag: string;
  raw: string;
}

type Segment = Map<string, PackEntry>;

/** Dropped segments stay readable this long for readers of the older manifest; orphans (lost manifest race) go after twice that. */
export const PACK_GRACE_SECONDS = 30 * 60;
/** How long a fetched manifest is reused; older ones stay correct. */
const MANIFEST_TTL_MS = 5000;
const SEGMENT_DOCS = 5000;
const SEGMENT_BYTES = 8 * 1024 ** 2;
/** LIST ranges fetched in parallel by bulk reads. */
const LIST_CONCURRENCY = 8;
/** Entries a range buffers ahead of its reader (bounds listing memory). */
const RANGE_BUFFER = SEGMENT_DOCS;
/** Parallel slices for the range after the last segment. */
const TAIL_SLICES = LIST_CONCURRENCY;
const ULID = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const utf8 = new TextDecoder();

/** ETags compared across LIST and GET ignore quotes, weak prefix and case. */
export const sameEtag = (a: string, b: string): boolean => normEtag(a) === normEtag(b);
const normEtag = (etag: string) => etag.replace(/^W\//, '').replaceAll('"', '').toLowerCase();

/** Id order as keys `<id>.json` sort in a listing (`a.json` > `a-b.json`). */
const after = (a: string, b: string): boolean => `${a}.json` > `${b}.json`;

async function* each<T>(items: Iterable<T>): AsyncGenerator<T> {
  yield* items;
}

/** Content-addressed segments shared process-wide (LRU by bytes). */
class SegmentCache {
  readonly #entries = new Map<string, { segment: Segment; bytes: number }>();
  #bytes = 0;
  maxBytes = 64 * 1024 ** 2;

  get(key: string): Segment | undefined {
    const hit = this.#entries.get(key);
    if (!hit) return undefined;
    this.#entries.delete(key);
    this.#entries.set(key, hit);
    return hit.segment;
  }

  set(key: string, segment: Segment, bytes: number): void {
    if (bytes > this.maxBytes || this.#entries.has(key)) return;
    this.#entries.set(key, { segment, bytes });
    this.#bytes += bytes;
    for (const [k, v] of this.#entries) {
      if (this.#bytes <= this.maxBytes) break;
      this.#entries.delete(k);
      this.#bytes -= v.bytes;
    }
  }

  delete(key: string): void {
    const hit = this.#entries.get(key);
    if (!hit) return;
    this.#entries.delete(key);
    this.#bytes -= hit.bytes;
  }

  get bytes(): number {
    return this.#bytes;
  }

  clear(): void {
    this.#entries.clear();
    this.#bytes = 0;
  }
}

/** Segments of `old` that `next` no longer uses leave the cache at once, so replaced ones don't crowd out live ones. */
function forgetReplaced(old: PackManifest | null | undefined, next: PackManifest | null): void {
  if (!old || old.pack === next?.pack) return;
  const live = new Set(next?.segments.map((s) => s.key));
  for (const s of old.segments) if (!live.has(s.key)) segmentCache.delete(s.key);
}

export const segmentCache = new SegmentCache();

/** Pack storage of one collection. */
export class Packs {
  readonly #store: ObjectStore;
  readonly #root: string;
  readonly #manifestKey: string;
  #manifest: { value: Promise<PackManifest | null>; at: number } | undefined;
  /** Last manifest fetched or written, to evict its replaced segments. */
  #seen: PackManifest | null | undefined;

  constructor(store: ObjectStore, root: string) {
    this.#store = store;
    this.#root = root;
    this.#manifestKey = `${root}p/current.json`;
  }

  get #docs() {
    return `${this.#root}d/`;
  }

  /** The current manifest (null without a pack), reused for MANIFEST_TTL_MS. */
  manifest(): Promise<PackManifest | null> {
    const cached = this.#manifest;
    if (cached && performance.now() - cached.at < MANIFEST_TTL_MS) return cached.value;
    const value = this.#store.get(this.#manifestKey).then((obj) => {
      const manifest = obj ? (JSON.parse(utf8.decode(obj.body)) as PackManifest) : null;
      forgetReplaced(this.#seen, manifest);
      this.#seen = manifest;
      return manifest;
    });
    value.catch(() => {
      this.#manifest = undefined;
    });
    this.#manifest = { value, at: performance.now() };
    return value;
  }

  /** A reader over the current pack, or null. */
  async view(): Promise<PackView | null> {
    const manifest = await this.manifest();
    return manifest?.segments.length ? new PackView(this.#store, this.#docs, manifest) : null;
  }

  /**
   * Build a new pack, reusing documents of the previous one whose listed ETag is unchanged.
   * Safe to run concurrently (the loser gets ConflictError) and during writes.
   */
  async build({ segmentDocs = SEGMENT_DOCS, segmentBytes = SEGMENT_BYTES, concurrency = 32, signal }: PackOptions = {}): Promise<PackStats> {
    const clock = clockOf(this.#store);
    const current = await this.#store.get(this.#manifestKey);
    const old = current ? (JSON.parse(utf8.decode(current.body)) as PackManifest) : null;
    const oldView = old && new PackView(this.#store, this.#docs, old);
    const stats: PackStats = { documents: 0, reused: 0, fetched: 0, segments: 0, written: 0, deleted: 0 };

    const resolve = async (info: ObjectInfo): Promise<{ id: string; entry: PackEntry | null }> => {
      signal?.throwIfAborted();
      const id = info.key.slice(this.#docs.length, -'.json'.length);
      const reused = await oldView?.lookup(id, info.etag);
      if (reused) {
        stats.reused++;
        return { id, entry: reused };
      }
      stats.fetched++;
      const obj = await this.#store.get(info.key);
      if (!obj || !sameEtag(obj.etag, info.etag)) return { id, entry: null }; // changed meanwhile, or LIST/GET ETags differ
      const raw = utf8.decode(obj.body);
      return { id, entry: packable(id, raw) ? { etag: obj.etag, raw } : null };
    };
    const listed = listAll(this.#store, { prefix: this.#docs });
    const docs = async function* () {
      for await (const info of listed) if (info.key.endsWith('.json')) yield info;
    };

    // One group per old segment's id range (so unchanged ranges hash the same), split when full,
    // small ones merged into the next. Finished groups upload at once, bounding memory.
    const oldKeys = new Set(old?.segments.map((s) => s.key));
    const bounds = old?.segments.map((s) => s.last) ?? [];
    const segments: PackSegment[] = [];
    const uploads = new Set<Promise<void>>();
    let failure: { error: unknown } | undefined;
    const upload = async (index: number, items: { id: string; entry: PackEntry }[]) => {
      const body = items.map(({ id, entry }) => `${id}\t${entry.etag}\t${entry.raw}\n`).join('');
      const key = `${this.#root}p/s/${createHash('sha256').update(body).digest('base64url')}`;
      // HEAD a reused key too, so a segment that went missing is repaired.
      if (!oldKeys.has(key) || !(await this.#store.head(key))) {
        await this.#store.put(key, body, { ifNoneMatch: '*', contentType: 'text/tab-separated-values' }).catch((error: unknown) => {
          if (!(error instanceof PreconditionFailedError)) throw error; // same content already stored
        });
        stats.written++;
      }
      segmentCache.set(key, new Map(items.map(({ id, entry }) => [id, entry])), body.length);
      segments[index] = { key, first: items[0]!.id, last: items.at(-1)!.id, count: items.length, bytes: Buffer.byteLength(body) };
    };
    let group: { id: string; entry: PackEntry }[] = [];
    let groupBytes = 0;
    let groups = 0;
    let bound = 0;
    const cut = async () => {
      if (!group.length) return;
      const job = upload(groups++, group)
        .catch((error: unknown) => {
          failure ??= { error };
        })
        .finally(() => uploads.delete(job));
      uploads.add(job);
      group = [];
      groupBytes = 0;
      while (uploads.size >= 4) await Promise.race(uploads);
      if (failure) throw failure.error;
    };
    for await (const { id, entry } of ordered(docs(), resolve, () => concurrency)) {
      while (bound < bounds.length && after(id, bounds[bound]!)) {
        bound++;
        if (group.length >= segmentDocs / 4) await cut();
      }
      if (!entry) continue;
      const bytes = id.length + entry.etag.length + entry.raw.length + 3;
      if (group.length >= segmentDocs || (group.length && groupBytes + bytes > segmentBytes)) await cut();
      group.push({ id, entry });
      groupBytes += bytes;
    }
    await cut();
    await Promise.all(uploads);
    if (failure) throw failure.error;

    // Nothing to pack and no pack yet (e.g. mistyped name): write nothing.
    if (!current && !segments.length) return stats;

    const live = new Set(segments.map((s) => s.key));
    const at = isoNow(clock);
    const retired = [
      ...(old?.retired ?? []).filter((r) => !live.has(r.key)),
      ...(old?.segments ?? []).filter((s) => !live.has(s.key)).map((s) => ({ key: s.key, at })),
    ];
    const expired = retired.filter((r) => isOlderThan(r.at, PACK_GRACE_SECONDS, clock));
    const manifest: PackManifest = {
      pack: ulid(),
      createdAt: at,
      count: segments.reduce((n, s) => n + s.count, 0),
      segments,
      retired: retired.filter((r) => !expired.includes(r)),
    };
    try {
      await this.#store.put(this.#manifestKey, JSON.stringify(manifest), {
        ...(current ? { ifMatch: current.etag } : { ifNoneMatch: '*' }),
        contentType: 'application/json',
      });
    } catch (error) {
      if (error instanceof PreconditionFailedError) throw new ConflictError(`${this.#root} was packed concurrently`, { cause: 'stale' });
      throw error;
    }
    this.#manifest = { value: Promise.resolve(manifest), at: performance.now() };
    forgetReplaced(old, manifest);
    forgetReplaced(this.#seen, manifest);
    this.#seen = manifest;

    // Delete only after the manifest no longer references it.
    const known = new Set([...live, ...manifest.retired.map((r) => r.key)]);
    const doomed = new Set(expired.map((r) => r.key));
    for await (const info of listAll(this.#store, { prefix: `${this.#root}p/s/` })) {
      if (known.has(info.key)) continue;
      if (info.lastModified !== undefined && isOlderThan(info.lastModified, 2 * PACK_GRACE_SECONDS, clock)) doomed.add(info.key);
    }
    await forEachConcurrent(
      each(doomed),
      async (key) => {
        await this.#store.delete(key);
        stats.deleted++;
      },
      8,
    );
    stats.documents = manifest.count;
    stats.segments = segments.length;
    return stats;
  }

  /** Remove the pack (manifest and segments). */
  async drop(): Promise<void> {
    await this.#store.delete(this.#manifestKey);
    this.#manifest = undefined;
    await forEachConcurrent(
      listAll(this.#store, { prefix: `${this.#root}p/` }),
      async ({ key }) => {
        segmentCache.delete(key);
        await this.#store.delete(key);
      },
      8,
    );
    this.#seen = null;
  }
}

/** Plain committed documents the line format can hold. */
function packable(id: string, raw: string): boolean {
  if (raw.includes('\n') || raw.includes('\t') || raw.includes('\r')) return false;
  try {
    const stored = JSON.parse(raw) as Record<string, unknown>;
    return typeof stored === 'object' && stored !== null && stored.id === id && !('pending' in stored) && !('tombstone' in stored);
  } catch {
    return false;
  }
}

/** Bulk reads against one manifest. */
export class PackView {
  readonly manifest: PackManifest;
  readonly #store: ObjectStore;
  readonly #docs: string;
  /** Loads in flight, so concurrent readers share one GET. */
  readonly #loading = new Map<string, Promise<Segment>>();
  /** What `etags()` reports for a current packed copy; never a real ETag. */
  readonly #fresh = `\u0000fresh:${ulid()}`;

  constructor(store: ObjectStore, docs: string, manifest: PackManifest) {
    this.#store = store;
    this.#docs = docs;
    this.manifest = manifest;
  }

  /** The packed copy of `id` if it equals the listed version. */
  async lookup(id: string, listedEtag: string): Promise<PackEntry | undefined> {
    const segments = this.manifest.segments;
    let lo = 0;
    let hi = segments.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const s = segments[mid]!;
      if (after(s.first, id)) hi = mid - 1;
      else if (after(id, s.last)) lo = mid + 1;
      else {
        const entry = (await this.#segment(s)).get(id);
        return entry && (listedEtag === this.#fresh || sameEtag(entry.etag, listedEtag)) ? entry : undefined;
      }
    }
    return undefined;
  }

  #segment(s: PackSegment): Promise<Segment> {
    const cached = segmentCache.get(s.key);
    if (cached) return Promise.resolve(cached);
    return this.#loading.getOrInsertComputed(s.key, async () => {
      await Promise.resolve(); // let getOrInsertComputed insert before the finally deletes
      try {
        return await this.#load(s);
      } finally {
        this.#loading.delete(s.key);
      }
    });
  }

  async #load(s: PackSegment): Promise<Segment> {
    {
      const obj = await this.#store.get(s.key);
      if (!obj) return new Map(); // deleted by a newer pack: everything in it falls back to GETs
      const segment: Segment = new Map();
      const text = utf8.decode(obj.body);
      for (const line of text.split('\n')) {
        if (!line) continue;
        const a = line.indexOf('\t');
        const b = line.indexOf('\t', a + 1);
        if (a < 0 || b < 0) continue;
        segment.set(line.slice(0, a), { etag: line.slice(a + 1, b), raw: line.slice(b + 1) });
      }
      segmentCache.set(s.key, segment, obj.body.length);
      return segment;
    }
  }

  /**
   * Every document id after `from` with its listed ETag, in id order. Ranges (split at segment
   * boundaries, the tail into ULID time slices) are listed in parallel, at most `ranges()` at a time,
   * each at most {@link RANGE_BUFFER} entries ahead of the reader; segments load alongside.
   */
  async *listed(from: string | undefined, ranges: () => number = () => LIST_CONCURRENCY): AsyncGenerator<{ id: string; etag: string }> {
    const cuts = this.manifest.segments.map((s) => s.last).filter((last) => from === undefined || after(last, from));
    cuts.push(...this.#tailCuts(cuts.at(-1) ?? from));
    const starts = [from, ...cuts];
    const window = () => Math.max(1, Math.min(LIST_CONCURRENCY, ranges()));
    const running: (RangeListing | undefined)[] = [];
    let next = 0;
    try {
      for (let i = 0; i < starts.length; i++) {
        while (next < starts.length && next - i < window()) {
          const upper = cuts[next];
          const seg = upper === undefined ? undefined : this.manifest.segments.find((s) => s.last === upper);
          if (seg) this.#segment(seg).catch(() => {}); // warm the cache while listing
          running[next] = new RangeListing(this.#range(starts[next], upper), RANGE_BUFFER);
          next++;
        }
        yield* running[i]!.drain();
        running[i] = undefined;
      }
    } finally {
      for (const listing of running) listing?.stop();
    }
  }

  /** Listed documents with `lower` < id <= `upper` (undefined: unbounded). */
  async *#range(lower: string | undefined, upper: string | undefined): AsyncGenerator<{ id: string; etag: string }> {
    for await (const info of listAll(this.#store, { prefix: this.#docs, startAfter: lower === undefined ? undefined : `${this.#docs}${lower}.json` })) {
      if (!info.key.endsWith('.json')) continue;
      const id = info.key.slice(this.#docs.length, -'.json'.length);
      if (upper !== undefined && after(id, upper)) return;
      yield { id, etag: info.etag };
    }
  }

  /** Cut points splitting ids after `lower` into time slices up to now, if `lower` is a ULID. Only affects parallelism, not the result. */
  #tailCuts(lower: string | undefined): string[] {
    if (lower === undefined || !ULID.test(lower)) return [];
    const start = ulidTimeOf(lower);
    const end = epochMs(clockOf(this.#store));
    const cuts: string[] = [];
    for (let i = 1; i < TAIL_SLICES && end > start; i++) {
      const cut = ulidTime(start + ((end - start) * i) / TAIL_SLICES);
      if (after(cut, cuts.at(-1) ?? lower)) cuts.push(cut);
    }
    return cuts;
  }

  /**
   * For reads in arbitrary id order: `get(id)` returns a value to pass as `lookup(id, ...)`'s
   * listed ETag (undefined if the packed copy is stale). One listing; memory is one range plus stale ids.
   */
  async etags(): Promise<{ get(id: string): string | undefined }> {
    const segments = this.manifest.segments;
    const stale = new Set<string>();
    let s = 0;
    let current = new Map<string, string>(); // listed ids within segments[s]
    const close = async () => {
      for (const [id, entry] of await this.#segment(segments[s]!)) {
        const listed = current.get(id);
        if (listed === undefined || !sameEtag(entry.etag, listed)) stale.add(id);
      }
      current = new Map();
      s++;
    };
    for await (const { id, etag } of this.listed(undefined)) {
      while (s < segments.length && after(id, segments[s]!.last)) await close();
      if (s < segments.length && !after(segments[s]!.first, id)) current.set(id, etag);
    }
    while (s < segments.length) await close();
    const fresh = this.#fresh;
    return { get: (id) => (stale.has(id) ? undefined : fresh) };
  }
}

/** Lists one range in the background, at most `limit` entries ahead of its reader. */
class RangeListing {
  readonly #items: ({ id: string; etag: string } | undefined)[] = [];
  #head = 0;
  #done = false;
  #failure: { error: unknown } | undefined;
  #stopped = false;
  #wakeReader: (() => void) | undefined;
  #wakeLister: (() => void) | undefined;

  constructor(source: AsyncGenerator<{ id: string; etag: string }>, limit: number) {
    void this.#run(source, limit);
  }

  async #run(source: AsyncGenerator<{ id: string; etag: string }>, limit: number): Promise<void> {
    try {
      for await (const item of source) {
        if (this.#stopped) return;
        this.#items.push(item);
        this.#wake('reader');
        while (this.#items.length - this.#head >= limit && !this.#stopped) await new Promise<void>((resolve) => (this.#wakeLister = resolve));
        if (this.#stopped) return;
      }
    } catch (error) {
      this.#failure = { error }; // surfaced when read
    } finally {
      this.#done = true;
      this.#wake('reader');
    }
  }

  #wake(who: 'reader' | 'lister'): void {
    const wake = who === 'reader' ? this.#wakeReader : this.#wakeLister;
    if (who === 'reader') this.#wakeReader = undefined;
    else this.#wakeLister = undefined;
    wake?.();
  }

  stop(): void {
    this.#stopped = true;
    this.#wake('lister');
  }

  async *drain(): AsyncGenerator<{ id: string; etag: string }> {
    for (;;) {
      if (this.#head < this.#items.length) {
        const item = this.#items[this.#head]!;
        this.#items[this.#head++] = undefined;
        if (this.#head >= 1024 && this.#head * 2 >= this.#items.length) {
          this.#items.splice(0, this.#head);
          this.#head = 0;
        }
        this.#wake('lister');
        yield item;
        continue;
      }
      if (this.#failure) throw this.#failure.error;
      if (this.#done) return;
      await new Promise<void>((resolve) => (this.#wakeReader = resolve));
    }
  }
}
