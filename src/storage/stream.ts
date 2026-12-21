import { createHash } from 'node:crypto';
import { TooLargeError } from '../errors.ts';
import { MAX_PARTS, MIN_PART_SIZE, type ObjectStore, type PutStreamOptions, type StreamBody, type UploadPart } from './types.ts';

const DEFAULT_PART_SIZE = 8 * 1024 ** 2;
const MAX_PART_SIZE = 512 * 1024 ** 2;

type MultipartStore = Required<Pick<ObjectStore, 'put' | 'createMultipartUpload' | 'uploadPart' | 'completeMultipartUpload' | 'abortMultipartUpload'>>;

/** Part size for part `n` (1-based): `base`, doubling every 1000 parts, capped at 512 MiB (10 000 parts reach ~2.5 TiB). */
export const partSizeFor = (base: number, n: number) => Math.min(MAX_PART_SIZE, base * 2 ** Math.floor((n - 1) / 1000));

/** Cuts a byte stream into parts, one allocation each; pulled lazily so memory is bounded. */
async function* cut(body: StreamBody, base: number, onBytes: (n: number) => void): AsyncGenerator<Uint8Array> {
  let n = 1;
  let part = new Uint8Array(partSizeFor(base, n));
  let fill = 0;
  for await (const chunk of body) {
    onBytes(chunk.byteLength);
    for (let offset = 0; offset < chunk.byteLength; ) {
      const take = Math.min(part.byteLength - fill, chunk.byteLength - offset);
      part.set(chunk.subarray(offset, offset + take), fill);
      fill += take;
      offset += take;
      if (fill === part.byteLength) {
        yield part;
        part = new Uint8Array(partSizeFor(base, ++n));
        fill = 0;
      }
    }
  }
  if (fill > 0) yield part.subarray(0, fill);
}

/** Shared putStream(): one PUT up to a part, else multipart, aborted on failure or cancellation. */
export async function uploadStream(
  store: MultipartStore,
  key: string,
  body: StreamBody,
  { maxBytes, signal, partSize, concurrency = 4, contentType, cacheControl, ifMatch, ifNoneMatch }: PutStreamOptions = {},
): Promise<{ etag: string; size: number }> {
  signal?.throwIfAborted();
  const base = Math.max(MIN_PART_SIZE, partSize ?? DEFAULT_PART_SIZE);
  let size = 0;
  const parts = cut(body, base, (n) => {
    size += n;
    if (maxBytes !== undefined && size > maxBytes) throw new TooLargeError(maxBytes);
    signal?.throwIfAborted();
  });

  try {
    const first = await parts.next();
    const second = first.done ? first : await parts.next();
    if (second.done) {
      const bytes = first.done ? new Uint8Array() : first.value;
      signal?.throwIfAborted();
      const { etag } = await store.put(key, bytes, { contentType, cacheControl, ifMatch, ifNoneMatch });
      return { etag, size };
    }

    const uploadId = await store.createMultipartUpload(key, { contentType, cacheControl });
    const stop = new AbortController();
    const partSignal = signal ? AbortSignal.any([signal, stop.signal]) : stop.signal;
    const done: UploadPart[] = [];
    const inflight = new Set<Promise<void>>();
    let failure: { error: unknown } | undefined;
    let partNumber = 0;

    const start = (bytes: Uint8Array) => {
      if (++partNumber > MAX_PARTS) throw new TooLargeError(size, { cause: 'more than 10000 parts' });
      const task: Promise<void> = store
        .uploadPart(key, uploadId, partNumber, bytes, { signal: partSignal })
        .then((part) => void done.push(part))
        .catch((error: unknown) => {
          failure ??= { error };
          stop.abort(error);
        })
        .finally(() => inflight.delete(task));
      inflight.add(task);
    };

    try {
      start((first as IteratorYieldResult<Uint8Array>).value);
      start(second.value);
      for (;;) {
        while (inflight.size >= Math.max(1, concurrency) && !failure) await Promise.race(inflight);
        if (failure) throw failure.error;
        const next = await parts.next();
        if (next.done) break;
        start(next.value);
      }
      await Promise.all(inflight);
      if (failure) throw (failure as { error: unknown }).error;
      signal?.throwIfAborted();
      done.sort((a, b) => a.partNumber - b.partNumber);
      const { etag } = await store.completeMultipartUpload(key, uploadId, done, { ifMatch, ifNoneMatch });
      return { etag, size };
    } catch (error) {
      stop.abort(error);
      await Promise.allSettled(inflight);
      // Best effort: a failed abort leaves parts behind until the bucket's lifecycle rule removes them.
      await store.abortMultipartUpload(key, uploadId).catch(() => {});
      throw error;
    }
  } finally {
    await parts.return(undefined); // cancels the source stream if we stopped early
  }
}

/** ETag S3 assigns to a completed multipart upload: md5 over the parts' binary md5s, plus `-N`. */
export function multipartEtag(parts: readonly UploadPart[]): string {
  const hash = createHash('md5');
  for (const { etag } of parts) hash.update(Buffer.from(etag.replaceAll('"', ''), 'hex'));
  return `"${hash.digest('hex')}-${parts.length}"`;
}
