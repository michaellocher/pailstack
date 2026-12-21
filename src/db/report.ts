import { ValidationError } from '../errors.ts';
import type { Collection, Doc } from './collection.ts';

/** Group keys are compared with SameValueZero, so use strings, numbers, booleans or null. */
export type GroupKey = string | number | boolean | null | undefined;

export interface AggregateOptions<T, K extends GroupKey = GroupKey> {
  /** Group by this value; without it, all documents form one group (key undefined). */
  groupBy?: (data: T) => K;
  /** Numeric measures per group: count, sum, min, max and avg of each; undefined/null/NaN are skipped. */
  values?: Record<string, (data: T) => number | null | undefined>;
}

export interface Stats {
  /** Documents that had a number for this measure. */
  count: number;
  sum: number;
  min: number;
  max: number;
  avg: number;
}

export interface Group<K extends GroupKey = GroupKey> {
  key: K;
  count: number;
  /** Per measure name, as own properties (`constructor` or `toString` are names like any other). */
  values: Record<string, Stats>;
}

/**
 * Count, sum, min, max and avg per group over a document stream, in one pass, groups in order of first appearance, e.g.
 * `aggregate(orders.scan(), { groupBy: (o) => o.status, values: { total: (o) => o.total } })`.
 */
export async function aggregate<T, K extends GroupKey = GroupKey>(
  docs: AsyncIterable<Doc<T>>,
  { groupBy, values = {} }: AggregateOptions<T, K> = {},
): Promise<Group<K>[]> {
  const groups = new Map<K, { key: K; count: number; values: Map<string, Stats> }>();
  const measures = Object.entries(values);
  // Maps keep names off Object.prototype, but `__proto__` would still change a prototype once a caller Object.assigns the result.
  if (measures.some(([name]) => name === '__proto__')) throw new ValidationError('aggregate: "__proto__" is not a valid measure name');
  for await (const doc of docs) {
    const key = groupBy ? groupBy(doc.data) : (undefined as K);
    const group = groups.getOrInsertComputed(key, () => ({ key, count: 0, values: new Map<string, Stats>() }));
    group.count++;
    for (const [name, fn] of measures) {
      const v = fn(doc.data);
      if (typeof v !== 'number' || Number.isNaN(v)) continue;
      const s = group.values.getOrInsertComputed(name, () => ({ count: 0, sum: 0, min: Infinity, max: -Infinity, avg: 0 }));
      s.count++;
      s.sum += v;
      s.min = Math.min(s.min, v);
      s.max = Math.max(s.max, v);
      s.avg = s.sum / s.count;
    }
  }
  return [...groups.values()].map(({ key, count, values }) => ({ key, count, values: Object.fromEntries(values) }));
}

/**
 * Hash join: pairs each document with the `other` document `key` points at (null if missing).
 * Ids are fetched in batches via `getMany` and remembered (up to `cache`). For a join against
 * most of `other`, build a Map from `other.scan()` instead.
 */
export async function* join<T, U>(
  docs: AsyncIterable<Doc<T>>,
  other: Collection<U>,
  key: (data: T) => string | null | undefined,
  { batch = 100, cache = 100_000 }: { batch?: number; cache?: number } = {},
): AsyncGenerator<[Doc<T>, Doc<U> | null]> {
  const known = new Map<string, Doc<U> | null>();
  let pending: Doc<T>[] = [];
  const flush = async function* () {
    const missing = [...new Set(pending.map((d) => key(d.data)).filter((id): id is string => typeof id === 'string' && !known.has(id)))];
    if (missing.length) {
      const found = await other.getMany(missing);
      for (const [i, id] of missing.entries()) known.set(id, found[i]!);
    }
    for (const doc of pending) {
      const id = key(doc.data);
      yield [doc, typeof id === 'string' ? (known.get(id) ?? null) : null] as [Doc<T>, Doc<U> | null];
    }
    pending = [];
    while (known.size > cache) known.delete(known.keys().next().value!);
  };
  for await (const doc of docs) {
    pending.push(doc);
    if (pending.length >= batch) yield* flush();
  }
  yield* flush();
}

/** Newline-delimited JSON, one `Doc` per line (e.g. for DuckDB or `blobs.putStream()`). */
export function ndjson<T>(docs: AsyncIterable<Doc<T>>): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  const iterator = docs[Symbol.asyncIterator]();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const lines: string[] = [];
      while (lines.length < 256) {
        const step = await iterator.next();
        if (step.done) {
          if (lines.length) controller.enqueue(encoder.encode(lines.join('')));
          controller.close();
          return;
        }
        lines.push(`${JSON.stringify(step.value)}\n`);
      }
      controller.enqueue(encoder.encode(lines.join('')));
    },
    async cancel() {
      await iterator.return?.(undefined);
    },
  });
}
