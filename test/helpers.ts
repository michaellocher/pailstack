import type { Collection } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { StorageError } from '../src/errors.ts';
import { ulid, ulidTime } from '../src/ids.ts';
import { createLogger, type LogLevel, silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import type { ObjectStore, PutOptions } from '../src/storage/types.ts';
import { Clock } from '../src/time.ts';

type Hooks = {
  [K in 'get' | 'getStream' | 'head' | 'put' | 'delete' | 'list']?: (...args: Parameters<ObjectStore[K]>) => void | Promise<void>;
};

const OPTIONAL = [
  'getIfNoneMatch',
  'presign',
  'createMultipartUpload',
  'uploadPart',
  'presignPart',
  'completeMultipartUpload',
  'abortMultipartUpload',
] as const;

/** Wraps a store and runs a hook before each core call; putStream and optional methods pass through. */
export function intercept(store: ObjectStore, hooks: Hooks): ObjectStore {
  const wrapped: ObjectStore = {
    get: async (...a) => {
      await hooks.get?.(...a);
      return store.get(...a);
    },
    getStream: async (...a) => {
      await hooks.getStream?.(...a);
      return store.getStream(...a);
    },
    head: async (...a) => {
      await hooks.head?.(...a);
      return store.head(...a);
    },
    put: async (...a) => {
      await hooks.put?.(...a);
      return store.put(...a);
    },
    putStream: (...a) => store.putStream(...a),
    delete: async (...a) => {
      await hooks.delete?.(...a);
      return store.delete(...a);
    },
    list: async (...a) => {
      await hooks.list?.(...a);
      return store.list(...a);
    },
  };
  for (const name of OPTIONAL) {
    const fn = store[name];
    if (fn) Object.assign(wrapped, { [name]: fn.bind(store) });
  }
  return wrapped;
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export interface Member {
  email: string;
}

/** A store on a fake clock (`time.ms` moves it) whose puts can be held at a gate. */
export function clockedUsers({ grace = 1, hold }: { grace?: number; hold?: (key: string, body: string, options: PutOptions) => boolean } = {}) {
  const time = { ms: Date.UTC(2026, 11, 21, 10) };
  const clock = new Clock(() => time.ms);
  const memory = new MemoryStore({ clock });
  const gates: { key: string; release: () => void; landed: Promise<unknown> }[] = [];
  const store = intercept(memory, {
    put: async (key, body, options = {}) => {
      if (!hold?.(key, String(body), options)) return;
      const { promise, resolve } = Promise.withResolvers<void>();
      const entry = { key, release: () => resolve(), landed: Promise.resolve() };
      gates.push(entry);
      await promise;
    },
  });
  Object.defineProperty(store, 'clock', { value: clock });
  const db = new Database(store, { logger: silentLogger });
  const users = db.collection<Member>('users', { unique: { email: (u) => u.email }, indexes: { email: (u) => u.email }, claimGraceSeconds: grace });
  const advance = (seconds: number) => {
    time.ms += seconds * 1000;
  };
  return { memory, store, db, users, gates, advance, clock };
}

export const emailsOf = (users: Collection<Member>) => Array.fromAsync(users.scan(), (d) => `${d.id}:${d.data.email}`);

/** A store where every call takes `ms` (or a random 1..ms), tracking calls in flight per method. */
export function slow(inner: ObjectStore, ms: number, { random = false } = {}) {
  const stats = { calls: {} as Record<string, number>, inFlight: 0, maxInFlight: 0, keys: [] as string[] };
  const hook = (name: string) => async (key?: unknown) => {
    stats.calls[name] = (stats.calls[name] ?? 0) + 1;
    if (typeof key === 'string') stats.keys.push(`${name} ${key}`);
    stats.inFlight++;
    stats.maxInFlight = Math.max(stats.maxInFlight, stats.inFlight);
    await sleep(random ? 1 + Math.random() * ms : ms);
    stats.inFlight--;
  };
  const store = intercept(inner, { get: hook('get'), head: hook('head'), put: hook('put'), delete: hook('delete'), list: hook('list') });
  return { store, stats, reset: () => Object.assign(stats, { calls: {}, inFlight: 0, maxInFlight: 0, keys: [] }) };
}

export const text = (body: Uint8Array | undefined) => new TextDecoder().decode(body);

export const lines = (body: string) =>
  body
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line) as { id: string; data: unknown });

export const boom = () => new StorageError('injected', 503, 'SlowDown');

/** An entry id from the past (`ulid()` never goes back in time). */
export const pastId = (ms: number) => ulidTime(ms) + ulid().slice(10);

export interface User {
  email: string;
  roles?: string[];
}

export const usersOn = (store: MemoryStore | ReturnType<typeof intercept>) =>
  new Database(store).collection<User>('users', {
    indexes: { role: (u) => u.roles ?? [] },
    unique: { email: (u) => u.email },
  });

export const capture = () => {
  const lines: { level: LogLevel; entry: Record<string, unknown> }[] = [];
  return { lines, logger: createLogger({ level: 'debug', write: (level, line) => lines.push({ level, entry: JSON.parse(line) }) }) };
};
