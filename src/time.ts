/**
 * The one shared time helper: every clock read and timestamp format goes through here (persisted
 * timestamps are ISO 8601 with `Z`; calendar-day or wall-clock logic, if ever needed, belongs here too).
 *
 * Decisions several instances must agree on (leases, session and token expiry, event-log ids) use
 * a {@link Clock} that follows the S3 server's `Date` headers, so skewed host clocks still agree
 * to within `clock.uncertaintyMs`.
 */

import { type ObjectStore, REQUEST_VALIDITY_SECONDS } from './storage/types.ts';

/** Temporal durations must be integers; accept fractional seconds by converting to ms. */
const ms = (seconds: number): number => Math.round(seconds * 1000);

// Date.now(): the same host clock as Temporal.Now, without an Instant per call (cached reads check it every time).
const hostMs = (): number => Date.now();

/** Assumed worst-case drift of a host clock between samples (100 ppm). */
const DRIFT = 1e-4;
/** Backward corrections smaller than this are absorbed (time stands still) to keep the clock monotonic. */
const MAX_HOLD_MS = 2000;

/**
 * Host clock corrected by its offset to the S3 server, estimated from `Date` headers. Each sample
 * bounds the offset to an interval (the header has 1 s resolution and was stamped between request
 * and response); intervals are intersected and widen by the assumed drift, and a contradicting
 * sample (stepped clock) starts over. Readings never go backwards by more than {@link MAX_HOLD_MS}.
 */
export class Clock {
  readonly #host: () => number;
  #lo = 0;
  #hi = 0;
  #at = 0;
  #synced = false;
  #last = -Infinity;

  /** `host` returns this machine's wall-clock time in epoch ms (injectable for tests). */
  constructor(host: () => number = hostMs) {
    this.#host = host;
  }

  /** This machine's uncorrected wall-clock time in epoch ms. */
  hostMs(): number {
    return this.#host();
  }

  /** Feeds an HTTP `Date` header with the host times (from {@link hostMs}) of sending and receiving; invalid headers are ignored. */
  observe(dateHeader: string | null, sentMs: number, receivedMs: number): void {
    const server = dateHeader ? Date.parse(dateHeader) : Number.NaN;
    if (Number.isNaN(server) || receivedMs < sentMs) return;
    // server stamped in [server, server + 1000) at a host time in [sentMs, receivedMs].
    const lo = server - receivedMs;
    const hi = server + 999 - sentMs;
    if (this.#synced) {
      const widen = Math.abs(receivedMs - this.#at) * DRIFT;
      const oldLo = this.#lo - widen;
      const oldHi = this.#hi + widen;
      if (lo <= oldHi && hi >= oldLo) {
        this.#lo = Math.max(lo, oldLo);
        this.#hi = Math.min(hi, oldHi);
        this.#at = receivedMs;
        return;
      }
    }
    this.#lo = lo;
    this.#hi = hi;
    this.#at = receivedMs;
    this.#synced = true;
  }

  /** True once at least one server time sample was observed. */
  get synced(): boolean {
    return this.#synced;
  }

  /** Estimated offset of the reference clock against the host clock (0 until synced). */
  get offsetMs(): number {
    return this.#synced ? Math.round((this.#lo + this.#hi) / 2) : 0;
  }

  /**
   * Maximum error of {@link epochMs} against the reference clock. 0 until synced: without a
   * reference, the host clock is the truth.
   */
  get uncertaintyMs(): number {
    if (!this.#synced) return 0;
    const widen = Math.abs(this.#host() - this.#at) * DRIFT;
    return Math.ceil((this.#hi - this.#lo) / 2 + widen);
  }

  /** Reference time in epoch ms; never goes backwards by less than 2 s (it stands still instead). */
  epochMs(): number {
    const value = this.#host() + this.offsetMs;
    if (value >= this.#last || value < this.#last - MAX_HOLD_MS) this.#last = value;
    return this.#last;
  }

  now(): Temporal.Instant {
    return Temporal.Instant.fromEpochMilliseconds(this.epochMs());
  }
}

/** Process-wide clock, synchronised by `S3Store` unless it is given its own. */
export const defaultClock = new Clock();

/** The clock a store keeps time with (stores without their own use the default clock). */
export const clockOf = (store: Pick<ObjectStore, 'clock'> & object): Clock => ('clock' in store && store.clock) || defaultClock;

/** The store's clock, synchronised first if needed (one HEAD). Call before computing an expiry others will check; on failure it stays on host time. */
export async function syncedClock(store: Pick<ObjectStore, 'clock' | 'head'>): Promise<Clock> {
  const own = 'clock' in store ? store.clock : undefined;
  if (own && !own.synced) await store.head('_meta/manifest.json').catch(() => {});
  return own ?? defaultClock;
}

const iso = (instant: Temporal.Instant): string => instant.toString({ smallestUnit: 'millisecond' });
const instant = (value: string): Temporal.Instant => Temporal.Instant.from(value);

export const now = (clock: Clock = defaultClock): Temporal.Instant => clock.now();

export const epochMs = (clock: Clock = defaultClock): number => clock.epochMs();

/** e.g. `2026-12-21T07:48:00.123Z` */
export const isoNow = (clock: Clock = defaultClock): string => iso(clock.now());

export const isoIn = (seconds: number, clock: Clock = defaultClock): string => iso(clock.now().add({ milliseconds: ms(seconds) }));

export const isPast = (value: string, clock: Clock = defaultClock): boolean => Temporal.Instant.compare(instant(value), clock.now()) <= 0;

/**
 * Past on every instance: `value` lies before the earliest the reference time can be. Use it
 * before taking something over (an expired lease), so no instance still considers it valid.
 */
export const isSurelyPast = (value: string, clock: Clock = defaultClock): boolean => instant(value).epochMilliseconds < clock.epochMs() - clock.uncertaintyMs;

/**
 * Possibly past on some instance: `value` lies before the latest the reference time can be.
 * Use it to stop relying on something you hold (your own lease) in time.
 */
export const mayBePast = (value: string, clock: Clock = defaultClock): boolean => instant(value).epochMilliseconds <= clock.epochMs() + clock.uncertaintyMs;

/** Milliseconds until `value` may be past on some instance (see {@link mayBePast}); ≤ 0 once it may be. */
export const msUntilMayBePast = (value: string, clock: Clock = defaultClock): number =>
  instant(value).epochMilliseconds - (clock.epochMs() + clock.uncertaintyMs);

export const isOlderThan = (value: string, seconds: number, clock: Clock = defaultClock): boolean =>
  Temporal.Instant.compare(instant(value).add({ milliseconds: ms(seconds) }), clock.now()) <= 0;

/** True once `value` minus `seconds` has passed, i.e. `value` lies less than `seconds` in the future. */
export const expiresWithin = (value: string, seconds: number, clock: Clock = defaultClock): boolean =>
  Temporal.Instant.compare(instant(value).subtract({ milliseconds: ms(seconds) }), clock.now()) <= 0;

/** Would S3 still accept a request signed at `requestTime`? (within 15 min of the reference clock, either way) */
export const requestTimeValid = (requestTime: string, clock: Clock = defaultClock): boolean =>
  Math.abs(instant(requestTime).epochMilliseconds - clock.epochMs()) <= REQUEST_VALIDITY_SECONDS * 1000;

/** Instant as a Temporal.Instant (for signing with an explicit request time). */
export const toInstant = (value: string): Temporal.Instant => instant(value);

/** True if `header` is a parseable RFC 9110 HTTP date. */
export const isHttpDate = (header: string | null): boolean => header !== null && !Number.isNaN(Date.parse(header));

/** RFC 9110 HTTP date (e.g. `Last-Modified`) as ISO instant; undefined if missing or invalid. */
export const httpDateToIso = (header: string | null): string | undefined => {
  const ms = header ? Date.parse(header) : Number.NaN;
  return Number.isNaN(ms)
    ? undefined
    : Temporal.Instant.fromEpochMilliseconds(ms).toString({
        smallestUnit: 'millisecond',
      });
};

/** SigV4 timestamp format, e.g. `20130524T000000Z`. */
export const amzDate = (instant: Temporal.Instant): string => instant.toString({ smallestUnit: 'second' }).replaceAll(/[-:]/g, '');

/** Seconds since the epoch, as used by JWT `exp`/`nbf`/`iat` (NumericDate, may be fractional). */
export const epochSeconds = (clock: Clock = defaultClock): number => clock.epochMs() / 1000;

/** Seconds from now until `iso` (negative once it has passed). */
export const secondsUntil = (value: string, clock: Clock = defaultClock): number => (instant(value).epochMilliseconds - clock.epochMs()) / 1000;
