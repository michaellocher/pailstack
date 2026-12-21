import type { Clock } from '../time.ts';
/** The backend contract (S3Store, MemoryStore). ETags are passed verbatim, including quotes. */

export type Body = Uint8Array | string;

export interface ObjectInfo {
  key: string;
  etag: string;
  size: number;
  /** ISO 8601 instant; undefined if the backend did not report it. */
  lastModified: string | undefined;
}

export interface StoredObject {
  body: Uint8Array;
  etag: string;
  contentType: string | undefined;
}

export interface ObjectStream {
  body: ReadableStream<Uint8Array>;
  etag: string;
  contentType: string | undefined;
  /** Content length in bytes, NaN if unknown. */
  size: number;
}

export interface PutOptions {
  contentType?: string;
  cacheControl?: string;
  /** Only write if the current object has this ETag (optimistic concurrency). */
  ifMatch?: string;
  /** `'*'`: only write if the key does not exist yet (create-only). */
  ifNoneMatch?: '*';
  /**
   * Sign the request as made at this instant (ISO 8601), retries included. S3 rejects requests
   * older than {@link REQUEST_VALIDITY_SECONDS}, so a write can never land after requestTime + 15 min;
   * used to prove a stalled create is dead.
   */
  requestTime?: string;
}

/** S3 rejects signed requests whose timestamp is further than this from its own clock (SigV4: 15 min). */
export const REQUEST_VALIDITY_SECONDS = 15 * 60;

export interface DeleteOptions {
  /** Requires backend support for conditional DELETE. */
  ifMatch?: string;
}

export interface ListOptions {
  prefix?: string;
  startAfter?: string;
  continuationToken?: string;
  delimiter?: string;
  maxKeys?: number;
}

export interface ListPage {
  objects: ObjectInfo[];
  prefixes: string[];
  nextToken: string | undefined;
}

export interface PresignOptions {
  expiresIn?: number;
}

/** A web stream, a Node Readable, or any async iterable of bytes. */
export type StreamBody = ReadableStream<Uint8Array> | AsyncIterable<Uint8Array>;

export interface PutStreamOptions extends PutOptions {
  /** Fail with TooLargeError (and abort the upload) once more bytes than this arrive. */
  maxBytes?: number;
  /** Cancels the upload; a started multipart upload is aborted. */
  signal?: AbortSignal;
  /** First part size in bytes, at least 5 MiB (S3 minimum). Default 8 MiB; doubles every 1000 parts. */
  partSize?: number;
  /** Parts uploaded in parallel. Memory use is about (concurrency + 1) × part size. Default 4. */
  concurrency?: number;
}

export interface UploadPart {
  partNumber: number;
  etag: string;
}

export interface MultipartOptions {
  contentType?: string;
  cacheControl?: string;
}

/** Conditions checked when a multipart upload is completed (the moment the object appears). */
export type CompleteOptions = Pick<PutOptions, 'ifMatch' | 'ifNoneMatch'>;

export interface ObjectStore {
  /** Clock synced with the server (S3 `Date` headers); read it via `clockOf(store)`. */
  readonly clock?: Clock | undefined;
  get(key: string): Promise<StoredObject | null>;
  /** Conditional GET: 'not-modified' if the ETag still matches, null if gone. */
  getIfNoneMatch?(key: string, etag: string): Promise<StoredObject | 'not-modified' | null>;
  /** Like get(), but streams the body instead of buffering it (large blobs). */
  getStream(key: string): Promise<ObjectStream | null>;
  head(key: string): Promise<ObjectInfo | null>;
  /** Throws PreconditionFailedError if a condition does not hold. */
  put(key: string, body: Body, options?: PutOptions): Promise<{ etag: string }>;
  /** Uploads a stream of any size unbuffered: one PUT up to the part size, else multipart. Conditions apply when the object appears. */
  putStream(key: string, body: StreamBody, options?: PutStreamOptions): Promise<{ etag: string; size: number }>;
  /** Idempotent: deleting a missing key succeeds. */
  delete(key: string, options?: DeleteOptions): Promise<void>;
  list(options?: ListOptions): Promise<ListPage>;
  /** Optional: direct client access to an object via a pre-signed URL. */
  presign?(method: 'GET' | 'PUT', key: string, options?: PresignOptions): Promise<string>;

  /** Optional multipart primitives (S3 semantics: parts 1..10000, all but the last at least 5 MiB). */
  createMultipartUpload?(key: string, options?: MultipartOptions): Promise<string>;
  uploadPart?(key: string, uploadId: string, partNumber: number, body: Uint8Array, options?: { signal?: AbortSignal }): Promise<UploadPart>;
  /** Pre-signed URL for a client to PUT one part directly; the response's ETag header is the part's etag. */
  presignPart?(key: string, uploadId: string, partNumber: number, options?: PresignOptions): Promise<string>;
  /** Throws PreconditionFailedError if a condition does not hold; the upload stays open then. */
  completeMultipartUpload?(key: string, uploadId: string, parts: readonly UploadPart[], options?: CompleteOptions): Promise<{ etag: string }>;
  /** Idempotent: aborting an unknown or finished upload succeeds. */
  abortMultipartUpload?(key: string, uploadId: string): Promise<void>;
}

/** S3 limits for multipart uploads. */
export const MIN_PART_SIZE = 5 * 1024 ** 2;
export const MAX_PARTS = 10_000;

/** Iterate every object under a prefix, following continuation tokens. */
export async function* listAll(store: ObjectStore, options: Omit<ListOptions, 'continuationToken' | 'delimiter'> = {}): AsyncGenerator<ObjectInfo> {
  let continuationToken: string | undefined;
  do {
    const page = await store.list({ ...options, continuationToken });
    yield* page.objects;
    continuationToken = page.nextToken;
  } while (continuationToken);
}

export const utf8 = new TextEncoder();
export const toBytes = (body: Body): Uint8Array => (typeof body === 'string' ? utf8.encode(body) : body);
