/**
 * Order-preserving key encoding for index values, so S3's lexicographic listing is a sorted index.
 *
 *   null  -> "a"        false -> "b"        true -> "c"
 *   number -> "n" + 16 hex chars (IEEE-754, sign-flipped so byte order == numeric order)
 *   string -> "s" + hex(UTF-8)
 */

import { ValidationError } from '../errors.ts';

export type IndexValue = string | number | boolean | null;

const MAX_ENCODED = 512;
const utf8 = new TextEncoder();

export function encodeValue(value: IndexValue): string {
  if (value === null) return 'a';
  if (typeof value === 'boolean') return value ? 'c' : 'b';
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ValidationError(`Cannot index non-finite number ${value}`);
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setFloat64(0, value === 0 ? 0 : value);
    if (value < 0) for (let i = 0; i < 8; i++) bytes[i] = ~bytes[i]! & 0xff;
    else bytes[0]! ^= 0x80;
    return `n${bytes.toHex()}`;
  }
  const encoded = `s${utf8.encode(value).toHex()}`;
  if (encoded.length > MAX_ENCODED) throw new ValidationError(`Index value too long (${value.length} chars)`);
  return encoded;
}

export const typeTag = (value: IndexValue): string => encodeValue(value)[0]!;

/**
 * Order-inverting encoding for descending indexes. Tags are mirrored, hex digits complemented,
 * and a "z" terminator makes a value sort after its extensions (the reverse of the forward prefix rule).
 */
export function invertEncoded(encoded: string): string {
  let out = invertTag(encoded[0]!);
  for (let i = 1; i < encoded.length; i++) out += (15 - Number.parseInt(encoded[i]!, 16)).toString(16);
  return `${out}z`;
}

export const invertTag = (tag: string): string => String.fromCharCode(219 - tag.charCodeAt(0));

/** Exclusive upper bound for keys with this (forward or inverted) type tag. */
export const tagUpperBound = (tag: string): string => `${tag}~`;

/**
 * Compound index keys: each component is self-delimiting (no code is a prefix of another), so
 * byte order is tuple order and a component prefix is a LIST prefix.
 *
 *   ascending:  encodeValue(v), strings followed by "-" (below every hex digit)
 *   descending: invertEncoded(encodeValue(v)) (ends in "z", above every hex digit)
 */
export type IndexTuple = readonly IndexValue[];

export function encodeComponent(value: IndexValue, desc = false): string {
  assertIndexValue(value);
  const enc = encodeValue(value);
  return desc ? invertEncoded(enc) : typeof value === 'string' ? `${enc}-` : enc;
}

export function encodeTuple(values: IndexTuple, desc = false): string {
  if (!Array.isArray(values) || values.length === 0) throw new ValidationError('A compound index value needs at least one component');
  const encoded = values.map((value) => encodeComponent(value, desc)).join('');
  if (encoded.length > MAX_ENCODED) throw new ValidationError(`Compound index value too long (${encoded.length} encoded chars, max ${MAX_ENCODED})`);
  return encoded;
}

export function assertIndexValue(value: unknown): asserts value is IndexValue {
  if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return;
  throw new ValidationError(`Cannot index ${Array.isArray(value) ? 'an array' : typeof value} value; use string, number, boolean or null`);
}
