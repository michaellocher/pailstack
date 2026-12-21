import { PreconditionFailedError, ValidationError } from '../errors.ts';
import { prefixBase } from '../storage/scoped.ts';
import type { ObjectStore } from '../storage/types.ts';
import { clockOf, isoNow } from '../time.ts';
import type { Doc } from './collection.ts';
import { ndjson } from './report.ts';

/** Exports live below this prefix, outside everything the data layer reads. */
export const EXPORTS_PREFIX = 'exports/';

/** Per-export metadata, kept apart so globs like `exports/*.ndjson` skip it. */
export const EXPORTS_META_PREFIX = `${EXPORTS_PREFIX}_meta/`;

/** `auth_*` and `_*` collections hold secrets or internals; exported only with `allowSensitive`. */
export const isSensitiveCollection = (name: string): boolean => name.startsWith('auth_') || name.startsWith('_');

export const exportMetaKey = (key: string): string => `${EXPORTS_META_PREFIX}${key.slice(EXPORTS_PREFIX.length)}.json`;

export interface ExportOptions {
  /** Target key, must start with `exports/`. Default `exports/<collection>.ndjson` (`.ndjson.gz` with `gzip`). */
  key?: string;
  /** Gzip the output. Implied by a `key` ending in `.gz`; a contradicting `key` is rejected. */
  gzip?: boolean;
  /** Required to export a sensitive collection (see {@link isSensitiveCollection}). */
  allowSensitive?: boolean;
  /** Multipart part size in bytes (at least 5 MiB). */
  partSize?: number;
  /** Parts uploaded in parallel. Default 4. */
  concurrency?: number;
  signal?: AbortSignal;
}

export interface ExportResult {
  collection: string;
  key: string;
  documents: number;
  /** Stored size (compressed with `gzip`). */
  bytes: number;
  etag: string;
  gzip: boolean;
  exportedAt: string;
  /** A concurrent export replaced the object first; its metadata stands. */
  superseded?: true;
}

export const exportKey = (collection: string, gzip = false) => `${EXPORTS_PREFIX}${collection}.ndjson${gzip ? '.gz' : ''}`;

/**
 * Stream `docs` as NDJSON into the bucket at `key` with bounded memory. The object appears only
 * when the upload completes (readers never see a partial file); then metadata is recorded under `exports/_meta/`.
 */
export async function exportTo<T>(store: ObjectStore, collection: string, docs: AsyncIterable<Doc<T>>, options: ExportOptions = {}): Promise<ExportResult> {
  if (isSensitiveCollection(collection) && !options.allowSensitive) {
    throw new ValidationError(`Collection "${collection}" holds secrets or internals; export it only with allowSensitive (CLI: --include-secrets)`);
  }
  const gzip = options.gzip ?? options.key?.endsWith('.gz') ?? false;
  const key = options.key ?? exportKey(collection, gzip);
  if (
    !key.startsWith(EXPORTS_PREFIX) ||
    key.startsWith(EXPORTS_META_PREFIX) ||
    key.endsWith('/') ||
    key.split('/').some((part) => part === '..' || part === '.' || part === '')
  ) {
    throw new ValidationError(`Export key must be a file below "${EXPORTS_PREFIX}" and outside "${EXPORTS_META_PREFIX}": ${key}`);
  }
  if (gzip !== key.endsWith('.gz')) throw new ValidationError(`Export key must end in ".gz" exactly when gzip is on: ${key}`);
  const startedAt = isoNow(clockOf(store));
  let documents = 0;
  const counted = (async function* () {
    for await (const doc of docs) {
      documents++;
      yield doc;
    }
  })();
  const lines = ndjson(counted);
  const body = gzip ? lines.pipeThrough(new CompressionStream('gzip') as unknown as TransformStream<Uint8Array, Uint8Array>) : lines;
  const { etag, size } = await store.putStream(key, body, {
    contentType: gzip ? 'application/gzip' : 'application/x-ndjson',
    partSize: options.partSize,
    concurrency: options.concurrency,
    signal: options.signal,
  });
  const result: ExportResult = {
    collection,
    key,
    documents,
    bytes: size,
    etag,
    gzip,
    exportedAt: startedAt,
  };
  return (await recordMeta(store, key, result)) ? result : { ...result, superseded: true };
}

/**
 * Write the metadata only while the object is still ours, conditional on the metadata seen first,
 * so it never describes an overwritten object. False if a newer export replaced ours.
 */
async function recordMeta(store: ObjectStore, key: string, result: ExportResult): Promise<boolean> {
  const metaKey = exportMetaKey(key);
  const body = JSON.stringify(result, null, 2);
  for (;;) {
    const meta = await store.head(metaKey);
    const object = await store.head(key);
    if (object?.etag !== result.etag) return false;
    try {
      await store.put(metaKey, body, {
        contentType: 'application/json',
        ...(meta ? { ifMatch: meta.etag } : { ifNoneMatch: '*' }),
      });
      return true;
    } catch (error) {
      if (!(error instanceof PreconditionFailedError)) throw error;
    }
  }
}

export interface DuckDbTarget {
  /** S3 endpoint URL, e.g. https://fsn1.your-objectstorage.com or http://localhost:9000. */
  endpoint: string;
  region: string;
  bucket: string;
  /** Database prefix (S3_PREFIX), '' for none. */
  prefix: string;
  forcePathStyle: boolean;
}

const sql = (value: string) => `'${value.replaceAll("'", "''")}'`;

/** DuckDB statements querying exports straight from the bucket. Credentials are placeholders: use a read-only key limited to `<prefix>exports/`. */
export function duckdbSnippet(target: DuckDbTarget, keys: readonly string[]): string {
  const url = new URL(target.endpoint);
  const secret = [
    'TYPE s3',
    "KEY_ID '<S3_ACCESS_KEY_ID>'",
    "SECRET '<S3_SECRET_ACCESS_KEY>'",
    `REGION ${sql(target.region)}`,
    `ENDPOINT ${sql(url.host)}`,
    `URL_STYLE ${sql(target.forcePathStyle ? 'path' : 'vhost')}`,
    `USE_SSL ${url.protocol === 'https:'}`,
  ].join(', ');
  const lines = ['INSTALL httpfs;', 'LOAD httpfs;', `CREATE SECRET pailstack (${secret});`];
  for (const key of keys) {
    lines.push(`SELECT * FROM read_json(${sql(`s3://${target.bucket}/${prefixBase(target.prefix)}${key}`)}) LIMIT 10;`);
  }
  return lines.join('\n');
}
