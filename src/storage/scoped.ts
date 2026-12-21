import type { ObjectStore } from './types.ts';

/** `prefix` as a key prefix: '' stays '', anything else ends with exactly one '/' ("app" and "app/" both give "app/"). */
export const prefixBase = (prefix: string): string => (!prefix || prefix.endsWith('/') ? prefix : `${prefix}/`);

/**
 * Confines a store to `prefix/` inside the bucket, so several apps or environments can share
 * one bucket. Keys seen by callers are relative to the prefix.
 */
export function scoped(store: ObjectStore, prefix: string): ObjectStore {
  if (!prefix) return store;
  const base = prefixBase(prefix);
  const strip = (key: string) => key.slice(base.length);
  const presign = store.presign?.bind(store);
  const getIfNoneMatch = store.getIfNoneMatch?.bind(store);
  const create = store.createMultipartUpload?.bind(store);
  const part = store.uploadPart?.bind(store);
  const presignPart = store.presignPart?.bind(store);
  const complete = store.completeMultipartUpload?.bind(store);
  const abort = store.abortMultipartUpload?.bind(store);
  return {
    ...(store.clock && { clock: store.clock }),
    get: (key) => store.get(base + key),
    getStream: (key) => store.getStream(base + key),
    head: async (key) => {
      const info = await store.head(base + key);
      return info && { ...info, key };
    },
    put: (key, body, options) => store.put(base + key, body, options),
    putStream: (key, body, options) => store.putStream(base + key, body, options),
    delete: (key, options) => store.delete(base + key, options),
    list: async (options = {}) => {
      const page = await store.list({
        ...options,
        prefix: base + (options.prefix ?? ''),
        startAfter: options.startAfter === undefined ? undefined : base + options.startAfter,
      });
      return {
        objects: page.objects.map((o) => ({ ...o, key: strip(o.key) })),
        prefixes: page.prefixes.map(strip),
        nextToken: page.nextToken,
      };
    },
    ...(getIfNoneMatch && { getIfNoneMatch: (key, etag) => getIfNoneMatch(base + key, etag) }),
    ...(presign && { presign: (method, key, options) => presign(method, base + key, options) }),
    ...(create && { createMultipartUpload: (key, options) => create(base + key, options) }),
    ...(part && { uploadPart: (key, id, n, body, options) => part(base + key, id, n, body, options) }),
    ...(presignPart && { presignPart: (key, id, n, options) => presignPart(base + key, id, n, options) }),
    ...(complete && { completeMultipartUpload: (key, id, parts, options) => complete(base + key, id, parts, options) }),
    ...(abort && { abortMultipartUpload: (key, id) => abort(base + key, id) }),
  };
}
