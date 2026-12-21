import { createHash } from 'node:crypto';
import { PreconditionFailedError, StorageError } from '../errors.ts';
import { ulid } from '../ids.ts';
import { type Clock, isoNow, requestTimeValid } from '../time.ts';
import { multipartEtag, uploadStream } from './stream.ts';
import {
  type Body,
  type CompleteOptions,
  type DeleteOptions,
  type ListOptions,
  type ListPage,
  MAX_PARTS,
  MIN_PART_SIZE,
  type MultipartOptions,
  type ObjectInfo,
  type ObjectStore,
  type ObjectStream,
  type PutOptions,
  type PutStreamOptions,
  type StoredObject,
  type StreamBody,
  toBytes,
  type UploadPart,
} from './types.ts';

interface Entry {
  body: Uint8Array;
  etag: string;
  contentType: string | undefined;
  lastModified: string;
}

interface Upload {
  key: string;
  options: MultipartOptions;
  parts: Map<number, { body: Uint8Array; etag: string }>;
}

const md5 = (bytes: Uint8Array) => `"${createHash('md5').update(bytes).digest('hex')}"`;

/** In-process ObjectStore with S3 semantics (conditional writes, sorted listing, delimiters). */
export class MemoryStore implements ObjectStore {
  readonly #objects = new Map<string, Entry>();
  readonly #uploads = new Map<string, Upload>();
  /** Injected clock (tests); absent: the process clock. */
  declare readonly clock?: Clock;

  constructor({ clock }: { clock?: Clock } = {}) {
    // Own property only when given, so property-forwarding wrappers see nothing new.
    if (clock) Object.defineProperty(this, 'clock', { value: clock, enumerable: true });
  }

  /** Multipart uploads started and neither completed nor aborted (for tests). */
  get openUploads(): number {
    return this.#uploads.size;
  }

  async get(key: string): Promise<StoredObject | null> {
    const entry = this.#objects.get(key);
    return entry ? { body: entry.body.slice(), etag: entry.etag, contentType: entry.contentType } : null;
  }

  async getIfNoneMatch(key: string, etag: string): Promise<StoredObject | 'not-modified' | null> {
    const entry = this.#objects.get(key);
    if (entry?.etag === etag) return 'not-modified';
    return this.get(key);
  }

  async getStream(key: string): Promise<ObjectStream | null> {
    const obj = await this.get(key);
    if (!obj) return null;
    const { body, ...rest } = obj;
    return { ...rest, size: body.byteLength, body: new Blob([body as Uint8Array<ArrayBuffer>]).stream() };
  }

  async head(key: string): Promise<ObjectInfo | null> {
    const entry = this.#objects.get(key);
    return entry ? info(key, entry) : null;
  }

  async put(key: string, body: Body, options: PutOptions = {}): Promise<{ etag: string }> {
    if (options.requestTime !== undefined && !requestTimeValid(options.requestTime, this.clock)) {
      throw new StorageError(`PUT ${key}: 403 RequestTimeTooSkewed`, 403, 'RequestTimeTooSkewed');
    }
    this.#check(key, options);
    const bytes = toBytes(body).slice();
    const etag = md5(bytes);
    this.#objects.set(key, { body: bytes, etag, contentType: options.contentType, lastModified: isoNow(this.clock) });
    return { etag };
  }

  #check(key: string, options: CompleteOptions) {
    const current = this.#objects.get(key);
    if (options.ifNoneMatch === '*' && current) throw new PreconditionFailedError(key);
    if (options.ifMatch !== undefined && current?.etag !== options.ifMatch) throw new PreconditionFailedError(key);
  }

  putStream(key: string, body: StreamBody, options?: PutStreamOptions): Promise<{ etag: string; size: number }> {
    return uploadStream(this as Required<MemoryStore>, key, body, options);
  }

  async createMultipartUpload(key: string, options: MultipartOptions = {}): Promise<string> {
    const uploadId = ulid();
    this.#uploads.set(uploadId, { key, options, parts: new Map() });
    return uploadId;
  }

  #upload(key: string, uploadId: string): Upload {
    const upload = this.#uploads.get(uploadId);
    if (!upload || upload.key !== key) throw new StorageError(`No such upload ${uploadId}`, 404, 'NoSuchUpload');
    return upload;
  }

  async uploadPart(key: string, uploadId: string, partNumber: number, body: Uint8Array, { signal }: { signal?: AbortSignal } = {}): Promise<UploadPart> {
    signal?.throwIfAborted();
    const upload = this.#upload(key, uploadId);
    if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > MAX_PARTS) {
      throw new StorageError(`Invalid part number ${partNumber}`, 400, 'InvalidArgument');
    }
    const bytes = body.slice();
    const etag = md5(bytes);
    upload.parts.set(partNumber, { body: bytes, etag });
    return { partNumber, etag };
  }

  async completeMultipartUpload(key: string, uploadId: string, parts: readonly UploadPart[], options: CompleteOptions = {}): Promise<{ etag: string }> {
    const upload = this.#upload(key, uploadId);
    if (parts.length === 0) throw new StorageError('No parts', 400, 'MalformedXML');
    if (parts.some((p, i) => i > 0 && p.partNumber <= parts[i - 1]!.partNumber)) throw new StorageError('Parts out of order', 400, 'InvalidPartOrder');
    const chosen = parts.map(({ partNumber, etag }, i) => {
      const part = upload.parts.get(partNumber);
      if (!part || part.etag !== etag) throw new StorageError(`Invalid part ${partNumber}`, 400, 'InvalidPart');
      if (i < parts.length - 1 && part.body.byteLength < MIN_PART_SIZE) throw new StorageError(`Part ${partNumber} too small`, 400, 'EntityTooSmall');
      return part.body;
    });
    this.#check(key, options);
    const bytes = new Uint8Array(chosen.reduce((n, b) => n + b.byteLength, 0));
    let offset = 0;
    for (const b of chosen) {
      bytes.set(b, offset);
      offset += b.byteLength;
    }
    const etag = multipartEtag(parts);
    this.#objects.set(key, { body: bytes, etag, contentType: upload.options.contentType, lastModified: isoNow() });
    this.#uploads.delete(uploadId);
    return { etag };
  }

  async abortMultipartUpload(key: string, uploadId: string): Promise<void> {
    if (this.#uploads.get(uploadId)?.key === key) this.#uploads.delete(uploadId);
  }

  async delete(key: string, options: DeleteOptions = {}): Promise<void> {
    const current = this.#objects.get(key);
    if (options.ifMatch !== undefined && current && current.etag !== options.ifMatch) {
      throw new PreconditionFailedError(key);
    }
    this.#objects.delete(key);
  }

  async list({ prefix = '', startAfter, continuationToken, delimiter, maxKeys = 1000 }: ListOptions = {}): Promise<ListPage> {
    const after = continuationToken ?? startAfter ?? '';
    const objects: ObjectInfo[] = [];
    const prefixes: string[] = [];
    let last: string | undefined;
    let truncated = false;

    const keys = this.#objects
      .keys()
      .filter((k) => k.startsWith(prefix) && k > after)
      .filter((k) => !(delimiter && after.endsWith(delimiter) && k.startsWith(after)))
      .toArray()
      .sort();

    for (const key of keys) {
      const cut = delimiter ? key.indexOf(delimiter, prefix.length) : -1;
      const common = cut >= 0 ? key.slice(0, cut + delimiter!.length) : undefined;
      if (common !== undefined && common === prefixes.at(-1)) continue;
      if (objects.length + prefixes.length >= maxKeys) {
        truncated = true;
        break;
      }
      if (common !== undefined) {
        prefixes.push(common);
        last = common;
      } else {
        objects.push(info(key, this.#objects.get(key)!));
        last = key;
      }
    }
    return { objects, prefixes, nextToken: truncated ? last : undefined };
  }
}

const info = (key: string, e: Entry): ObjectInfo => ({
  key,
  etag: e.etag,
  size: e.body.byteLength,
  lastModified: e.lastModified,
});
