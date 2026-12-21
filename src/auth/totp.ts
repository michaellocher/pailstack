import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { epochSeconds } from '../time.ts';

/** RFC 6238 time-based one-time passwords (the codes of authenticator apps). */

export type TotpAlgorithm = 'SHA1' | 'SHA256' | 'SHA512';

export interface TotpOptions {
  /** Default SHA1: the only algorithm every authenticator app supports. */
  algorithm?: TotpAlgorithm;
  digits?: 6 | 7 | 8;
  /** Time step in seconds. Default 30. */
  step?: number;
}

const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';

/** RFC 4648 base32 without padding (the format of `otpauth://` secrets). */
export function base32Encode(bytes: Uint8Array): string {
  let bits = 0;
  let value = 0;
  let out = '';
  for (const byte of bytes) {
    value = (value << 8) | byte;
    bits += 8;
    while (bits >= 5) {
      out += ALPHABET[(value >>> (bits - 5)) & 31];
      bits -= 5;
    }
  }
  if (bits > 0) out += ALPHABET[(value << (5 - bits)) & 31];
  return out;
}

export function base32Decode(text: string): Uint8Array {
  const clean = text.toUpperCase().replaceAll(/[\s=-]/g, '');
  const out: number[] = [];
  let bits = 0;
  let value = 0;
  for (const char of clean) {
    const index = ALPHABET.indexOf(char);
    if (index < 0) throw new RangeError('Invalid base32');
    value = (value << 5) | index;
    bits += 5;
    if (bits >= 8) {
      out.push((value >>> (bits - 8)) & 255);
      bits -= 8;
    }
  }
  return Uint8Array.from(out);
}

/** 20 random bytes (160 bits, RFC 4226 recommendation), base32-encoded. */
export const generateTotpSecret = (): string => base32Encode(randomBytes(20));

/** HOTP (RFC 4226) for one counter value. */
export function hotp(secret: Uint8Array, counter: number, { algorithm = 'SHA1', digits = 6 }: TotpOptions = {}): string {
  const message = Buffer.alloc(8);
  message.writeBigUInt64BE(BigInt(counter));
  const mac = createHmac(algorithm.toLowerCase(), secret).update(message).digest();
  const offset = mac[mac.length - 1]! & 0x0f;
  const binary = (mac.readUInt32BE(offset) & 0x7fffffff) % 10 ** digits;
  return String(binary).padStart(digits, '0');
}

export const totpStep = (seconds = epochSeconds(), step = 30): number => Math.floor(seconds / step);

/** Code for a point in time (epoch seconds; default now). */
export function totp(secret: Uint8Array, options: TotpOptions & { time?: number } = {}): string {
  return hotp(secret, totpStep(options.time ?? epochSeconds(), options.step ?? 30), options);
}

/** Returns the step matching `code` within `now ± window`, or null. Steps up to `afterStep` are refused (replay); comparison is constant-time. */
export function verifyTotp(
  secret: Uint8Array,
  code: string,
  { window = 1, afterStep = -1, time, ...options }: TotpOptions & { window?: number; afterStep?: number; time?: number } = {},
): number | null {
  const digits = options.digits ?? 6;
  if (typeof code !== 'string' || !new RegExp(`^\\d{${digits}}$`).test(code)) return null;
  const current = totpStep(time ?? epochSeconds(), options.step ?? 30);
  let matched: number | null = null;
  for (let step = current - window; step <= current + window; step++) {
    const equal = step >= 0 && timingSafeEqual(Buffer.from(hotp(secret, step, options)), Buffer.from(code));
    if (equal && step > afterStep && matched === null) matched = step;
  }
  return matched;
}

/** `otpauth://` URI for QR codes (Key Uri Format). */
export function totpUri({ issuer, account, secret, ...options }: TotpOptions & { issuer: string; account: string; secret: string }): string {
  const label = `${encodeURIComponent(issuer)}:${encodeURIComponent(account)}`;
  const params = new URLSearchParams({
    secret,
    issuer,
    algorithm: options.algorithm ?? 'SHA1',
    digits: String(options.digits ?? 6),
    period: String(options.step ?? 30),
  });
  return `otpauth://totp/${label}?${params}`;
}
