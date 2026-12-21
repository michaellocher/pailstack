import { setTimeout as sleep } from 'node:timers/promises';
import { PreconditionFailedError, StorageError } from '../errors.ts';
import { multipartEtag, uploadStream } from '../storage/stream.ts';
import {
  type Body,
  type CompleteOptions,
  type DeleteOptions,
  type ListOptions,
  type ListPage,
  type MultipartOptions,
  type ObjectInfo,
  type ObjectStore,
  type ObjectStream,
  type PresignOptions,
  type PutOptions,
  type PutStreamOptions,
  type StoredObject,
  type StreamBody,
  toBytes,
  type UploadPart,
} from '../storage/types.ts';
import { type Clock, defaultClock, httpDateToIso, isHttpDate, toInstant } from '../time.ts';
import { type CredentialProvider, fromStatic } from './credentials.ts';
import { type Credentials, canonicalQuery, EMPTY_SHA256, encodeKeyPath, presignQuery, sha256Hex, signHeaders } from './sigv4.ts';
import { elements, escapeXml, text } from './xml.ts';

export interface S3Options {
  /** e.g. `https://fsn1.your-objectstorage.com`, `https://s3.eu-central-1.amazonaws.com`, `http://versitygw:7070` */
  endpoint: string;
  region: string;
  bucket: string;
  /** Static keys, or a provider (rotating secret files, AWS roles); see ./credentials.ts. */
  credentials: Credentials | CredentialProvider;
  /** `https://host/bucket/key` instead of `https://bucket.host/key`. Default: true (works everywhere). */
  forcePathStyle?: boolean;
  /** Public endpoint used for pre-signed URLs, if clients reach S3 under another hostname. */
  publicEndpoint?: string | undefined;
  /** Per-attempt timeout in ms (headers, and the body for buffered calls). Uploads get 1 ms more per 256 bytes. Default 15 000. */
  timeoutMs?: number;
  /** Retries after throttling (429, 503 SlowDown), other 5xx, timeouts and network errors. Default 3. */
  maxRetries?: number;
  /** Clock synced from the server's `Date` headers and used for signing. Default: the shared `defaultClock`; pass `new Clock()` for a bucket on another server. */
  clock?: Clock;
  /** Called before each retry (metrics, logging). */
  /** Longest wait honoured from a `Retry-After` header. Default MAX_RETRY_AFTER_MS (30 s). */
  maxRetryAfterMs?: number;
  onRetry?: (event: { method: string; key: string | undefined; attempt: number; reason: string }) => void;
}

interface SendOptions {
  key?: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
  body?: Uint8Array;
  /** Caller cancellation: stops the attempt and all retries. */
  signal?: AbortSignal | undefined;
  /** Extra per-attempt time on top of `timeoutMs` (slow server-side work). */
  extraTimeMs?: number;
  /** Sign every attempt with this time instead of now (bounds when the request can still land). */
  signedAt?: Temporal.Instant;
}

/** Extra time per attempt for uploads, assuming at least 256 KiB/s. */
const MIN_UPLOAD_BYTES_PER_MS = 256;

interface BufferedResponse {
  status: number;
  headers: Headers;
  body: Uint8Array;
  /** An earlier attempt may have reached the server (timeout, network error, 5xx after sending). */
  ambiguous: boolean;
}

const RETRYABLE = new Set([429, 500, 502, 503, 504]);
const decoder = new TextDecoder();

/** ObjectStore over the S3 REST API, built on fetch + node:crypto. */
/** Longest Retry-After honoured; a server asking for more gets this (held locks and requests must not stall). */
export const MAX_RETRY_AFTER_MS = 30_000;

/** Retry-After in ms (seconds only; HTTP dates fall back to jittered backoff), clamped to [0, max]. */
export function retryAfter(header: string | null, max = MAX_RETRY_AFTER_MS): number | undefined {
  const seconds = Number(header ?? '');
  if (header === null || header.trim() === '' || !Number.isFinite(seconds)) return undefined;
  return Math.min(max, Math.max(0, seconds * 1000));
}

export class S3Store implements ObjectStore {
  readonly options: S3Options;
  readonly #origin: string;
  readonly #host: string;
  readonly #publicOrigin: string;
  readonly #publicHost: string;
  readonly #bucketPath: string;
  readonly #credentials: CredentialProvider;
  /** Follows the S3 server's clock (see `S3Options.clock`). */
  readonly clock: Clock;

  constructor(options: S3Options) {
    this.options = options;
    const pathStyle = options.forcePathStyle ?? true;
    const resolve = (endpoint: string) => {
      const url = new URL(endpoint);
      const host = pathStyle ? url.host : `${options.bucket}.${url.host}`;
      return { origin: `${url.protocol}//${host}`, host };
    };
    ({ origin: this.#origin, host: this.#host } = resolve(options.endpoint));
    ({ origin: this.#publicOrigin, host: this.#publicHost } = resolve(options.publicEndpoint ?? options.endpoint));
    this.#bucketPath = pathStyle ? `/${options.bucket}` : '';
    this.#credentials = typeof options.credentials === 'function' ? options.credentials : fromStatic(options.credentials);
    this.clock = options.clock ?? defaultClock;
  }

  /** Estimated offset of the S3 server clock against this host's clock. */
  get clockOffsetMs(): number {
    return this.clock.offsetMs;
  }

  #path = (key: string | undefined) => `${this.#bucketPath}/${key === undefined ? '' : encodeKeyPath(key)}`;

  async #signedFetch(method: string, { key, query = {}, headers = {}, body, signedAt }: SendOptions, signal: AbortSignal): Promise<Response> {
    const path = this.#path(key);
    const qs = canonicalQuery(query);
    const signed = signHeaders(
      {
        method,
        host: this.#host,
        path,
        query,
        headers,
        payloadHash: body ? sha256Hex(body) : EMPTY_SHA256,
      },
      {
        credentials: await this.#credentials(),
        region: this.options.region,
        at: signedAt ?? this.clock.now(),
      },
    );
    delete signed.host; // fetch derives it from the URL
    const sent = this.clock.hostMs();
    const response = await fetch(`${this.#origin}${path}${qs ? `?${qs}` : ''}`, { method, headers: signed, body, signal });
    this.clock.observe(response.headers.get('date'), sent, this.clock.hostMs());
    return response;
  }

  /**
   * One logical request with timeouts and retries. With `stream`, returns once headers arrive and
   * leaves the body unread; otherwise the body is read inside the timeout.
   */
  async #request(method: string, options: SendOptions, stream: true): Promise<{ response: Response; ambiguous: boolean }>;
  async #request(method: string, options: SendOptions, stream?: false): Promise<BufferedResponse>;
  async #request(method: string, options: SendOptions, stream = false): Promise<BufferedResponse | { response: Response; ambiguous: boolean }> {
    const maxRetries = this.options.maxRetries ?? 3;
    let ambiguous = false;
    for (let attempt = 0; ; attempt++) {
      options.signal?.throwIfAborted();
      const controller = new AbortController();
      const timeoutMs = (this.options.timeoutMs ?? 15_000) + (options.extraTimeMs ?? 0) + Math.ceil((options.body?.byteLength ?? 0) / MIN_UPLOAD_BYTES_PER_MS);
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs);
      const signal = options.signal ? AbortSignal.any([controller.signal, options.signal]) : controller.signal;
      let reason: string;
      let retryAfterMs: number | undefined;
      try {
        const response = await this.#signedFetch(method, options, signal);
        if (stream && response.ok) {
          clearTimeout(timer);
          return { response, ambiguous };
        }
        const body = await response.bytes();
        clearTimeout(timer);
        const result: BufferedResponse = {
          status: response.status,
          headers: response.headers,
          body,
          ambiguous,
        };
        const code = response.ok ? undefined : text(decoder.decode(body), 'Code');
        if (code === 'RequestTimeTooSkewed' && attempt === 0 && !options.signedAt) {
          // The response's Date header has already re-synchronised the clock; sign again.
          // Without a usable Date header nothing was learned; retrying would only fail again.
          if (!isHttpDate(response.headers.get('date'))) {
            return stream
              ? {
                  response: new Response(body, {
                    status: response.status,
                    headers: response.headers,
                  }),
                  ambiguous,
                }
              : result;
          }
          reason = 'clock skew';
        } else if (RETRYABLE.has(response.status) && attempt < maxRetries) {
          reason = `${response.status} ${code ?? ''}`.trim();
          retryAfterMs = retryAfter(response.headers.get('retry-after'), this.options.maxRetryAfterMs);
          ambiguous ||= method !== 'GET' && method !== 'HEAD';
        } else if (stream) {
          return {
            response: new Response(body, {
              status: response.status,
              headers: response.headers,
            }),
            ambiguous,
          };
        } else {
          return result;
        }
      } catch (error) {
        clearTimeout(timer);
        options.signal?.throwIfAborted();
        const cause = controller.signal.aborted ? new Error(`timed out after ${timeoutMs} ms`) : error;
        if (attempt >= maxRetries) {
          throw new StorageError(`S3 ${method} ${options.key ?? ''}: ${Error.isError(cause) ? cause.message : String(cause)}`, 0, 'NetworkError', { cause });
        }
        reason = controller.signal.aborted ? 'timeout' : 'network error';
        ambiguous = true;
      }
      this.options.onRetry?.({
        method,
        key: options.key,
        attempt: attempt + 1,
        reason,
      });
      // Full jitter, capped; honour Retry-After from throttling responses.
      await sleep(retryAfterMs ?? Math.random() * Math.min(5000, 100 * 2 ** attempt), undefined, { signal: options.signal }).catch((error: unknown) => {
        options.signal?.throwIfAborted(); // the caller's reason, not a generic AbortError
        throw error;
      });
    }
  }

  #fail(res: { status: number; body: Uint8Array; ambiguous?: boolean }, what: string): never {
    const xml = decoder.decode(res.body);
    const code = text(xml, 'Code') ?? `HTTP${res.status}`;
    const ambiguous = res.ambiguous ?? false;
    if (res.status === 412 || (res.status === 409 && code === 'ConditionalRequestConflict')) {
      throw new PreconditionFailedError(what, { ambiguous });
    }
    throw new StorageError(`S3 ${what}: ${res.status} ${code} ${text(xml, 'Message') ?? ''}`.trim(), res.status, code, { ambiguous });
  }

  async get(key: string): Promise<StoredObject | null> {
    const res = await this.#request('GET', { key });
    if (res.status === 404) return null;
    if (res.status >= 300) this.#fail(res, `GET ${key}`);
    return {
      body: res.body,
      etag: res.headers.get('etag') ?? '',
      contentType: res.headers.get('content-type') ?? undefined,
    };
  }

  async getIfNoneMatch(key: string, etag: string): Promise<StoredObject | 'not-modified' | null> {
    const res = await this.#request('GET', {
      key,
      headers: { 'if-none-match': etag },
    });
    if (res.status === 304) return 'not-modified';
    if (res.status === 404) return null;
    if (res.status >= 300) this.#fail(res, `GET ${key}`);
    return {
      body: res.body,
      etag: res.headers.get('etag') ?? '',
      contentType: res.headers.get('content-type') ?? undefined,
    };
  }

  async getStream(key: string): Promise<ObjectStream | null> {
    const { response } = await this.#request('GET', { key }, true);
    if (response.status === 404) {
      await response.body?.cancel();
      return null;
    }
    if (!response.ok) this.#fail({ status: response.status, body: await response.bytes() }, `GET ${key}`);
    return {
      body: response.body ?? new ReadableStream({ start: (c) => c.close() }),
      etag: response.headers.get('etag') ?? '',
      contentType: response.headers.get('content-type') ?? undefined,
      size: Number(response.headers.get('content-length') ?? Number.NaN),
    };
  }

  /** Object metadata via a one-byte ranged GET: fetch closes the connection after every HEAD, costing a TLS handshake each time. */
  async head(key: string): Promise<ObjectInfo | null> {
    const { response } = await this.#request('GET', { key, headers: { range: 'bytes=0-0' } }, true);
    const info = (size: number): ObjectInfo => ({
      key,
      etag: response.headers.get('etag') ?? '',
      size,
      lastModified: httpDateToIso(response.headers.get('last-modified')),
    });
    if (response.status === 206) {
      await response.bytes();
      const total = /\/(\d+)$/.exec(response.headers.get('content-range') ?? '')?.[1];
      if (total !== undefined) return info(Number(total));
    } else if (response.status === 200) {
      // Range ignored: the length is the whole object; do not download it.
      await response.body?.cancel();
      return info(Number(response.headers.get('content-length') ?? 0));
    } else if (response.status === 404) {
      await response.body?.cancel();
      return null;
    } else if (response.status !== 416) {
      this.#fail({ status: response.status, body: await response.bytes() }, `HEAD ${key}`);
    } else {
      await response.body?.cancel();
    }
    // An empty object has no byte to range over (416), or no usable Content-Range: ask with HEAD.
    return this.#headRequest(key);
  }

  async #headRequest(key: string): Promise<ObjectInfo | null> {
    const res = await this.#request('HEAD', { key });
    if (res.status === 404) return null;
    if (res.status >= 300) throw new StorageError(`S3 HEAD ${key}: ${res.status}`, res.status, `HTTP${res.status}`);
    return {
      key,
      etag: res.headers.get('etag') ?? '',
      size: Number(res.headers.get('content-length') ?? 0),
      lastModified: httpDateToIso(res.headers.get('last-modified')),
    };
  }

  async put(key: string, body: Body, options: PutOptions = {}): Promise<{ etag: string }> {
    const bytes = toBytes(body);
    const headers: Record<string, string> = {};
    if (options.contentType) headers['content-type'] = options.contentType;
    if (options.cacheControl) headers['cache-control'] = options.cacheControl;
    if (options.ifMatch) headers['if-match'] = options.ifMatch;
    if (options.ifNoneMatch) headers['if-none-match'] = options.ifNoneMatch;
    const signedAt = options.requestTime === undefined ? undefined : toInstant(options.requestTime);
    const res = await this.#request('PUT', {
      key,
      headers,
      body: bytes,
      ...(signedAt && { signedAt }),
    });
    if (res.status < 300) return { etag: res.headers.get('etag') ?? '' };

    // S3 answers If-Match on a missing key with 404 NoSuchKey; for callers that is a failed precondition.
    const preconditionFailed = res.status === 412 || res.status === 409 || (res.status === 404 && options.ifMatch !== undefined);
    if (preconditionFailed && res.ambiguous && (options.ifMatch || options.ifNoneMatch)) {
      // An earlier attempt may have written these exact bytes and only the response got lost.
      const current = await this.get(key);
      if (current && Buffer.from(current.body).equals(bytes)) return { etag: current.etag };
    }
    if (res.status === 404 && options.ifMatch)
      throw new PreconditionFailedError(`PUT ${key}`, {
        ambiguous: res.ambiguous,
      });
    this.#fail(res, `PUT ${key}`);
  }

  putStream(key: string, body: StreamBody, options?: PutStreamOptions): Promise<{ etag: string; size: number }> {
    return uploadStream(this, key, body, options);
  }

  async createMultipartUpload(key: string, { contentType, cacheControl }: MultipartOptions = {}): Promise<string> {
    const headers: Record<string, string> = {};
    if (contentType) headers['content-type'] = contentType;
    if (cacheControl) headers['cache-control'] = cacheControl;
    const res = await this.#request('POST', {
      key,
      query: { uploads: '' },
      headers,
    });
    if (res.status >= 300) this.#fail(res, `CreateMultipartUpload ${key}`);
    const uploadId = text(decoder.decode(res.body), 'UploadId');
    if (!uploadId) throw new StorageError(`S3 CreateMultipartUpload ${key}: no UploadId in response`, res.status, 'MalformedResponse');
    return uploadId;
  }

  async uploadPart(key: string, uploadId: string, partNumber: number, body: Uint8Array, { signal }: { signal?: AbortSignal } = {}): Promise<UploadPart> {
    const res = await this.#request('PUT', {
      key,
      query: { partNumber: String(partNumber), uploadId },
      body,
      signal,
    });
    if (res.status >= 300) this.#fail(res, `UploadPart ${key} #${partNumber}`);
    const etag = res.headers.get('etag');
    if (!etag) throw new StorageError(`S3 UploadPart ${key} #${partNumber}: no ETag in response`, res.status, 'MalformedResponse');
    return { partNumber, etag };
  }

  presignPart(key: string, uploadId: string, partNumber: number, { expiresIn = 900 }: PresignOptions = {}): Promise<string> {
    return this.#presign('PUT', key, { partNumber: String(partNumber), uploadId }, expiresIn);
  }

  async completeMultipartUpload(key: string, uploadId: string, parts: readonly UploadPart[], options: CompleteOptions = {}): Promise<{ etag: string }> {
    const what = `CompleteMultipartUpload ${key}`;
    const headers: Record<string, string> = {
      'content-type': 'application/xml',
    };
    if (options.ifMatch) headers['if-match'] = options.ifMatch;
    if (options.ifNoneMatch) headers['if-none-match'] = options.ifNoneMatch;
    const body = toBytes(
      `<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
        parts.map((p) => `<Part><PartNumber>${p.partNumber}</PartNumber><ETag>${escapeXml(p.etag)}</ETag></Part>`).join('') +
        `</CompleteMultipartUpload>`,
    );
    const maxRetries = this.options.maxRetries ?? 3;
    for (let attempt = 0; ; attempt++) {
      // Joining parts can take a while on large objects.
      const res = await this.#request('POST', {
        key,
        query: { uploadId },
        headers,
        body,
        extraTimeMs: 60_000,
      });
      const xml = decoder.decode(res.body);
      if (res.status < 300 && !/<Error[\s>]/.test(xml)) {
        return { etag: text(xml, 'ETag') ?? res.headers.get('etag') ?? '' };
      }
      // S3 may answer 200 and put the error in the body (the response streams while parts are joined).
      const code = text(xml, 'Code') ?? '';
      const status = res.status >= 300 ? res.status : code === 'PreconditionFailed' ? 412 : 500;
      if (res.status < 300 && ['InternalError', 'SlowDown', 'ServiceUnavailable'].includes(code) && attempt < maxRetries) {
        this.options.onRetry?.({
          method: 'POST',
          key,
          attempt: attempt + 1,
          reason: `200 ${code}`,
        });
        await sleep(Math.random() * Math.min(5000, 100 * 2 ** attempt));
        continue;
      }
      const ambiguous = res.ambiguous || attempt > 0;
      if (ambiguous) {
        // An earlier attempt may have completed the upload and only the response got lost.
        const current = await this.head(key);
        if (current && current.etag === multipartEtag(parts)) return { etag: current.etag };
      }
      if (status === 404 && code === 'NoSuchKey' && options.ifMatch) throw new PreconditionFailedError(what, { ambiguous });
      this.#fail({ status, body: res.body, ambiguous }, what);
    }
  }

  async abortMultipartUpload(key: string, uploadId: string): Promise<void> {
    const res = await this.#request('DELETE', { key, query: { uploadId } });
    if (res.status >= 300 && res.status !== 404) this.#fail(res, `AbortMultipartUpload ${key}`);
  }

  async delete(key: string, options: DeleteOptions = {}): Promise<void> {
    const headers: Record<string, string> = options.ifMatch ? { 'if-match': options.ifMatch } : {};
    const res = await this.#request('DELETE', { key, headers });
    if (res.status >= 300 && res.status !== 404) this.#fail(res, `DELETE ${key}`);
  }

  async list(options: ListOptions = {}): Promise<ListPage> {
    const query: Record<string, string> = { 'list-type': '2' };
    if (options.prefix) query.prefix = options.prefix;
    if (options.startAfter) query['start-after'] = options.startAfter;
    if (options.continuationToken) query['continuation-token'] = options.continuationToken;
    if (options.delimiter) query.delimiter = options.delimiter;
    if (options.maxKeys) query['max-keys'] = String(options.maxKeys);
    const res = await this.#request('GET', { query });
    if (res.status >= 300) this.#fail(res, `LIST ${options.prefix ?? ''}`);
    const xml = decoder.decode(res.body);
    return {
      objects: elements(xml, 'Contents').map((c) => ({
        key: text(c, 'Key')!,
        etag: text(c, 'ETag') ?? '',
        size: Number(text(c, 'Size') ?? 0),
        lastModified: text(c, 'LastModified'),
      })),
      prefixes: elements(xml, 'CommonPrefixes').map((p) => text(p, 'Prefix')!),
      nextToken: text(xml, 'IsTruncated') === 'true' ? text(xml, 'NextContinuationToken') : undefined,
    };
  }

  presign(method: 'GET' | 'PUT', key: string, { expiresIn = 900 }: PresignOptions = {}): Promise<string> {
    return this.#presign(method, key, {}, expiresIn);
  }

  async #presign(method: string, key: string, query: Record<string, string>, expiresIn: number): Promise<string> {
    const path = this.#path(key);
    const qs = presignQuery(
      { method, host: this.#publicHost, path, query },
      {
        credentials: await this.#credentials(),
        region: this.options.region,
        expiresIn,
        at: this.clock.now(),
      },
    );
    return `${this.#publicOrigin}${path}?${qs}`;
  }

  /** Bucket bootstrap for `pailstack init`. Returns false if the bucket already existed. */
  async createBucket(): Promise<boolean> {
    const { region } = this.options;
    const body =
      region === 'us-east-1'
        ? undefined
        : toBytes(
            `<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
              `<LocationConstraint>${escapeXml(region)}</LocationConstraint></CreateBucketConfiguration>`,
          );
    const res = await this.#request('PUT', body ? { body } : {});
    if (res.status < 300) return true;
    const code = text(decoder.decode(res.body), 'Code') ?? '';
    if (['BucketAlreadyOwnedByYou', 'BucketAlreadyExists'].includes(code)) return false;
    this.#fail(res, 'create bucket');
  }

  async bucketExists(): Promise<boolean> {
    const res = await this.#request('HEAD', {});
    if (res.status === 404) return false;
    if (res.status >= 300) throw new StorageError(`S3 HEAD bucket: ${res.status}`, res.status, `HTTP${res.status}`);
    return true;
  }
}
