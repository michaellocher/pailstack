import { assertId, ulid } from '../ids.ts';
import type { Body, ObjectStore, ObjectStream, StoredObject, StreamBody, UploadPart } from '../storage/types.ts';

export interface BlobStreamOptions {
  id?: string;
  contentType?: string;
  /** Fail with TooLargeError (the upload is aborted) once more bytes than this arrive. */
  maxBytes?: number;
  signal?: AbortSignal;
}

/** Binary objects at `blobs/<id>`. Large uploads/downloads should stream or bypass the app via URLs. */
export class Blobs {
  readonly #store: ObjectStore;

  constructor(store: ObjectStore) {
    this.#store = store;
  }

  #key = (id: string) => `blobs/${assertId(id)}`;

  async put(body: Body, { id = ulid(), contentType = 'application/octet-stream' } = {}): Promise<{ id: string; etag: string }> {
    const { etag } = await this.#store.put(this.#key(id), body, { contentType });
    return { id, etag };
  }

  /** Uploads a stream of any size without buffering it (multipart beyond 8 MiB). */
  async putStream(
    body: StreamBody,
    { id = ulid(), contentType = 'application/octet-stream', maxBytes, signal }: BlobStreamOptions = {},
  ): Promise<{ id: string; etag: string; size: number }> {
    const { etag, size } = await this.#store.putStream(this.#key(id), body, {
      contentType,
      ...(maxBytes !== undefined && { maxBytes }),
      ...(signal && { signal }),
    });
    return { id, etag, size };
  }

  get(id: string): Promise<StoredObject | null> {
    return this.#store.get(this.#key(id));
  }

  /** Streams the blob without buffering it in memory. */
  stream(id: string): Promise<ObjectStream | null> {
    return this.#store.getStream(this.#key(id));
  }

  delete(id: string): Promise<void> {
    return this.#store.delete(this.#key(id));
  }

  /** Pre-signed URL for direct browser upload (PUT, up to 5 GiB) or download (GET). */
  async url(id: string, { method = 'GET', expiresIn = 900 }: { method?: 'GET' | 'PUT'; expiresIn?: number } = {}): Promise<string> {
    if (!this.#store.presign) throw new Error('This storage backend cannot pre-sign URLs');
    return this.#store.presign(method, this.#key(id), { expiresIn });
  }

  /** Direct-to-S3 upload: client PUTs parts to `partUrl()`s (collecting each ETag header), then `completeUpload()` or `abortUpload()`. */
  async startUpload({ id = ulid(), contentType = 'application/octet-stream' } = {}): Promise<{ id: string; uploadId: string }> {
    const uploadId = await this.#multipart('createMultipartUpload')(this.#key(id), { contentType });
    return { id, uploadId };
  }

  async partUrl(id: string, uploadId: string, partNumber: number, { expiresIn = 900 } = {}): Promise<string> {
    return this.#multipart('presignPart')(this.#key(id), uploadId, partNumber, { expiresIn });
  }

  async completeUpload(id: string, uploadId: string, parts: readonly UploadPart[]): Promise<{ id: string; etag: string }> {
    const sorted = parts.toSorted((a, b) => a.partNumber - b.partNumber);
    const { etag } = await this.#multipart('completeMultipartUpload')(this.#key(id), uploadId, sorted);
    return { id, etag };
  }

  async abortUpload(id: string, uploadId: string): Promise<void> {
    return this.#multipart('abortMultipartUpload')(this.#key(id), uploadId);
  }

  #multipart<K extends 'createMultipartUpload' | 'presignPart' | 'completeMultipartUpload' | 'abortMultipartUpload'>(name: K): NonNullable<ObjectStore[K]> {
    const fn = this.#store[name];
    if (!fn) throw new Error(`This storage backend does not support ${name}`);
    return fn.bind(this.#store) as NonNullable<ObjectStore[K]>;
  }
}
