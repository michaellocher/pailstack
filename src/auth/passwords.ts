import { randomBytes, type ScryptOptions, scrypt, timingSafeEqual } from 'node:crypto';

/** scrypt cost parameters; `ln` is log2(N). The default (N=2^17, r=8, p=1) is the OWASP recommendation (128 MiB per hash). */
export interface ScryptParams {
  ln: number;
  r: number;
  p: number;
}

export const DEFAULT_SCRYPT: Readonly<ScryptParams> = Object.freeze({ ln: 17, r: 8, p: 1 });

const KEY_LENGTH = 32;
const SALT_LENGTH = 16;
/** Longer passwords are rejected before hashing (no CPU/memory amplification). */
export const MAX_PASSWORD_LENGTH = 1024;

const derive = (password: string, salt: Buffer, { ln, r, p }: ScryptParams, keyLength: number) => {
  const N = 2 ** ln;
  const options: ScryptOptions = { N, r, p, maxmem: 128 * N * r * p + 32 * 1024 * 1024 };
  const { promise, resolve, reject } = Promise.withResolvers<Buffer>();
  // Async scrypt runs on the libuv thread pool, so hashing never blocks the event loop.
  scrypt(password.normalize('NFKC'), salt, keyLength, options, (error, key) => (error ? reject(error) : resolve(key)));
  return promise;
};

const checkParams = ({ ln, r, p }: ScryptParams) => {
  if (![ln, r, p].every(Number.isInteger) || ln < 10 || ln > 22 || r < 1 || r > 32 || p < 1 || p > 16) {
    throw new RangeError(`Unsupported scrypt parameters ln=${ln} r=${r} p=${p}`);
  }
};

const checkLength = (password: string) => {
  if (typeof password !== 'string' || password.length > MAX_PASSWORD_LENGTH) throw new RangeError('Password too long');
};

/** PHC format `$scrypt$ln=17,r=8,p=1$<salt>$<hash>`; the parameters travel with the hash. */
export async function hashPassword(password: string, params: ScryptParams = DEFAULT_SCRYPT): Promise<string> {
  checkLength(password);
  checkParams(params);
  const salt = randomBytes(SALT_LENGTH);
  const key = await derive(password, salt, params, KEY_LENGTH);
  return `$scrypt$ln=${params.ln},r=${params.r},p=${params.p}$${salt.toString('base64url')}$${key.toString('base64url')}`;
}

interface Parsed {
  params: ScryptParams;
  salt: Buffer;
  key: Buffer;
}

const PHC = /^\$scrypt\$ln=(\d{1,2}),r=(\d{1,2}),p=(\d{1,2})\$([\w-]{16,})\$([\w-]{32,})$/;

function parse(encoded: string): Parsed | null {
  const m = PHC.exec(encoded);
  if (!m) return null;
  const params = { ln: Number(m[1]), r: Number(m[2]), p: Number(m[3]) };
  try {
    checkParams(params);
  } catch {
    return null;
  }
  return { params, salt: Buffer.from(m[4]!, 'base64url'), key: Buffer.from(m[5]!, 'base64url') };
}

/** Constant-time comparison of the derived key. Malformed hashes verify as false. */
export async function verifyPassword(password: string, encoded: string): Promise<boolean> {
  if (typeof password !== 'string' || password.length > MAX_PASSWORD_LENGTH) return false;
  const parsed = parse(encoded);
  if (!parsed) return false;
  const key = await derive(password, parsed.salt, parsed.params, parsed.key.length);
  return timingSafeEqual(key, parsed.key);
}

/** True when the stored hash uses weaker (or different) parameters than `params`. */
export function needsRehash(encoded: string, params: ScryptParams = DEFAULT_SCRYPT): boolean {
  const parsed = parse(encoded);
  if (!parsed) return true;
  const { ln, r, p } = parsed.params;
  return ln !== params.ln || r !== params.r || p !== params.p || parsed.key.length !== KEY_LENGTH;
}
