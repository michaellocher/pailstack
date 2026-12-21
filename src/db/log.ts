import { createHash } from 'node:crypto';
import { StorageError, ValidationError } from '../errors.ts';
import { assertName, ulid, ulidTime } from '../ids.ts';
import { createLogger, type Logger } from '../logger.ts';
import { listAll, type ObjectStore } from '../storage/types.ts';
import { epochMs, isoNow, syncedClock, toInstant } from '../time.ts';
import { type ConsumeOptions, Consumer, type Handler, type RunOnceOptions, runOnce } from './consumer.ts';

/** Every append is visible within this long after its id's timestamp (slower ones are re-announced, see `append`); consumer lookback must cover it. */
export const APPEND_WINDOW_MS = 5000;
const MAX_APPEND_ATTEMPTS = 3;

export interface LogEntry<E> {
  id: string;
  at: string;
  event: E;
  /** On a re-announced copy of a slow append: the id of the original (which may be delivered too). */
  copyOf?: string;
}

/** Append-only event stream at `log/<stream>/<ulid>.json`; ULIDs sort by time, so `startAfter` is a cursor. */
export class EventLog<E = unknown> {
  readonly stream: string;
  readonly #store: ObjectStore;
  readonly #prefix: string;
  readonly #logger: Logger;

  constructor(store: ObjectStore, stream: string, logger: Logger = createLogger()) {
    this.stream = assertName(stream, 'stream name');
    this.#store = store;
    this.#prefix = `log/${stream}/`;
    this.#logger = logger;
  }

  /**
   * Appends an event with an id from the store's clock. A write slower than APPEND_WINDOW_MS is
   * written again under a fresh id (`copyOf`); consumers may see both. Throws after 3 slow attempts.
   * A failed append may still have landed; retrying can duplicate.
   */
  async append(event: E): Promise<LogEntry<E>> {
    const clock = await syncedClock(this.#store);
    let original: string | undefined;
    for (let attempt = 1; ; attempt++) {
      const started = performance.now();
      const entry: LogEntry<E> = {
        id: ulid(epochMs(clock)),
        at: isoNow(clock),
        event,
        ...(original && { copyOf: original }),
      };
      await this.#store.put(`${this.#prefix}${entry.id}.json`, JSON.stringify(entry), {
        ifNoneMatch: '*',
        contentType: 'application/json',
      });
      const tookMs = Math.round(performance.now() - started);
      if (tookMs <= APPEND_WINDOW_MS) return entry;
      original ??= entry.id;
      if (attempt >= MAX_APPEND_ATTEMPTS) {
        throw new StorageError(
          `Event log append to "${this.stream}" was too slow (${tookMs} ms) ${attempt} times; it may or may not be delivered`,
          0,
          'SlowAppend',
        );
      }
      this.#logger.warn('slow event log append; writing it again so consumers cannot miss it', { stream: this.stream, id: entry.id, tookMs });
    }
  }

  /** Entries in order, after entry id `after`, or from instant `since` (ISO 8601, by entry id: allow slack for slow appends). Reads forward only. */
  async *read({ after, since, limit = Infinity }: { after?: string; since?: string; limit?: number } = {}): AsyncGenerator<LogEntry<E>> {
    if (after !== undefined && since !== undefined) throw new ValidationError('read() takes `after` or `since`, not both');
    let count = 0;
    // `<time>.json` sorts before every id of that millisecond ('.' < '0').
    const from = since === undefined ? after : ulidTime(Math.max(0, sinceMs(since)));
    const startAfter = from === undefined ? undefined : `${this.#prefix}${from}.json`;
    for await (const { key } of listAll(this.#store, {
      prefix: this.#prefix,
      startAfter,
    })) {
      if (count++ >= limit) return;
      const obj = await this.#store.get(key);
      if (obj) yield JSON.parse(new TextDecoder().decode(obj.body)) as LogEntry<E>;
    }
  }

  /** Start a background consumer: at-least-once, in order, one replica at a time; standbys take over. Stop via `consumer.stop()`, `await using`, or `options.signal`. */
  consume(name: string, handler: Handler<E>, options: ConsumeOptions = {}): Consumer {
    return new Consumer(this.#target(name), handler, {
      logger: this.#logger,
      ...options,
    });
  }

  /** Process what is available once (e.g. cron) under the consumer's lease; returns the count, throws LockedError if `waitMs` runs out. */
  consumeOnce(name: string, handler: Handler<E>, options: RunOnceOptions = {}): Promise<number> {
    return runOnce(this.#target(name), handler, options);
  }

  /** The consumer's committed cursor (last handled entry id). */
  async cursor(name: string): Promise<string | undefined> {
    return (await this.#target(name).readCursor())?.after;
  }

  #target(name: string) {
    assertName(name, 'consumer name');
    const store = this.#store;
    const prefix = this.#prefix;
    const cursorKey = `_meta/consumers/${this.stream}/${name}.json`;
    return {
      store,
      prefix,
      lockName: consumerLockName(this.stream, name),
      cursorKey,
      async readCursor() {
        const obj = await store.get(cursorKey);
        if (!obj) return null;
        const { after, recent, floor } = JSON.parse(new TextDecoder().decode(obj.body)) as { after: string; recent?: string[]; floor?: string };
        return {
          etag: obj.etag,
          after,
          ...(recent && { recent }),
          ...(floor !== undefined && { floor }),
        };
      },
    };
  }
}

/** Lock names max out at 63 chars; longer ones fall back to a hash. */
const consumerLockName = (stream: string, name: string): string => {
  const plain = `consumer-${stream}-${name}`;
  return plain.length <= 63 ? plain : `consumer-${createHash('sha256').update(`${stream}/${name}`).digest('hex').slice(0, 48)}`;
};

function sinceMs(since: string): number {
  try {
    return toInstant(since).epochMilliseconds;
  } catch {
    throw new ValidationError(`\`since\` must be an ISO 8601 instant with Z or offset: ${since}`);
  }
}
