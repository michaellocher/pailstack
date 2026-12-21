import { ValidationError } from './errors.ts';
import { epochMs } from './time.ts';

const B32 = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
let lastMs = -1;
let lastRand: number[] = [];

/** Monotonic ULID (48 bit ms timestamp, 80 random bits, Crockford base32); lexicographic order is creation order, so S3 listings are time-ordered. */
export function ulid(ms: number = epochMs()): string {
  if (ms <= lastMs) {
    ms = lastMs;
    increment(lastRand);
  } else {
    lastMs = ms;
    lastRand = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b & 31);
  }
  return ulidTime(ms) + lastRand.map((d) => B32[d]).join('');
}

/** The 10-character time part of every ULID created at `ms`: all of them sort after it. */
export function ulidTime(ms: number): string {
  let time = '';
  for (let i = 0, n = Math.max(0, Math.floor(ms)); i < 10; i++, n = Math.floor(n / 32)) time = B32[n % 32] + time;
  return time;
}

/** The time (epoch ms) in the first 10 characters of a ULID. */
export function ulidTimeOf(id: string): number {
  let ms = 0;
  for (const char of id.slice(0, 10)) ms = ms * 32 + B32.indexOf(char);
  return ms;
}

function increment(digits: number[]): void {
  for (let i = digits.length - 1; i >= 0; i--) {
    if (digits[i]! < 31) {
      digits[i]!++;
      return;
    }
    digits[i] = 0;
  }
  throw new Error('ULID random component overflow');
}

const SAFE_ID = /^[A-Za-z0-9_-]{1,128}$/;
const SAFE_NAME = /^[a-z][a-z0-9_-]{0,62}$/;

export function assertId(id: string): string {
  if (!SAFE_ID.test(id)) throw new ValidationError(`Invalid id ${JSON.stringify(id)} (allowed: A-Z a-z 0-9 _ -, max 128)`);
  return id;
}

/** Page sizes: a positive integer, or Infinity for "no limit". */
export function assertLimit(limit: number): number {
  if (limit !== Infinity && !(Number.isInteger(limit) && limit > 0)) throw new ValidationError(`Invalid limit ${limit}`);
  return limit;
}

export function assertName(name: string, what = 'name'): string {
  if (!SAFE_NAME.test(name)) throw new ValidationError(`Invalid ${what} ${JSON.stringify(name)} (allowed: a-z 0-9 _ -, max 63)`);
  return name;
}
