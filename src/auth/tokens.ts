import { createCipheriv, createDecipheriv, createHash, randomBytes } from 'node:crypto';
import type { Collection } from '../db/collection.ts';
import type { Database } from '../db/database.ts';
import { ConflictError, NotFoundError } from '../errors.ts';
import { type Clock, clockOf, isoIn, isoNow, isPast, syncedClock } from '../time.ts';

export const randomToken = (): string => randomBytes(32).toString('base64url');
export const hashToken = (token: string): string => createHash('sha256').update(token).digest('hex');
export const TOKEN_PATTERN = /^[\w-]{43}$/;

export interface TokenRecord {
  purpose: string;
  userId?: string | undefined;
  expiresAt: string;
  usedAt?: string;
  data: Record<string, unknown>;
}

/** Single-use, expiring tokens; only sha256(token) is stored. A conditional write lets exactly one concurrent consumer win. */
export class OneTimeTokens {
  readonly collection: Collection<TokenRecord>;
  readonly #store: Database['store'];
  readonly #clock: Clock;

  constructor(db: Database) {
    this.collection = db.collection<TokenRecord>('auth_tokens');
    this.#store = db.store;
    this.#clock = clockOf(db.store);
  }

  async issue(purpose: string, ttlSeconds: number, fields: { userId?: string; data?: Record<string, unknown>; token?: string } = {}) {
    const token = fields.token ?? randomToken();
    await syncedClock(this.#store);
    const expiresAt = isoIn(ttlSeconds, this.#clock);
    await this.collection.create({ purpose, userId: fields.userId, expiresAt, data: fields.data ?? {} }, { id: hashToken(token) });
    return { token, expiresAt };
  }

  /** The live record for `token` and `purpose`, without using it up. */
  async peek(purpose: string, token: string): Promise<(TokenRecord & { etag: string; id: string }) | null> {
    if (typeof token !== 'string' || !TOKEN_PATTERN.test(token)) return null;
    const doc = await this.collection.get(hashToken(token));
    if (!doc || doc.data.purpose !== purpose || doc.data.usedAt !== undefined) return null;
    if (isPast(doc.data.expiresAt, this.#clock)) {
      await this.collection.delete(doc.id).catch(() => {});
      return null;
    }
    return { ...doc.data, etag: doc.etag, id: doc.id };
  }

  /** Uses the token up; null if unknown, expired, of another purpose, or already used (also concurrently). */
  async consume(purpose: string, token: string): Promise<TokenRecord | null> {
    const record = await this.peek(purpose, token);
    if (!record) return null;
    const { etag, id, ...data } = record;
    try {
      await this.collection.replace(id, { ...data, usedAt: isoNow(this.#clock) }, { ifMatch: etag });
    } catch (error) {
      // Changed or already deleted by a concurrent consumer.
      if (error instanceof ConflictError || error instanceof NotFoundError) return null;
      throw error;
    }
    await this.collection.delete(id).catch(() => {});
    return data;
  }

  /** Deletes expired and used records left behind (e.g. by crashes). */
  async purge({ signal }: { signal?: AbortSignal } = {}): Promise<number> {
    let removed = 0;
    for await (const doc of this.collection.scan()) {
      signal?.throwIfAborted();
      if (doc.data.usedAt !== undefined || isPast(doc.data.expiresAt, this.#clock)) {
        if (await this.collection.delete(doc.id).catch(() => false)) removed++;
      }
    }
    return removed;
  }
}

/**
 * Optional encryption at rest for secrets that must be recoverable (TOTP seeds): AES-256-GCM with
 * a 32-byte key held outside the bucket. Without a key, values are stored as `plain:`.
 */
export class SecretBox {
  readonly #key: Buffer | undefined;

  constructor(key?: Uint8Array | string) {
    if (key === undefined) return;
    this.#key = typeof key === 'string' ? Buffer.from(key, 'base64') : Buffer.from(key);
    if (this.#key.length !== 32) throw new RangeError('Secret key must be 32 bytes (base64 for strings)');
  }

  seal(plain: string): string {
    if (!this.#key) return `plain:${plain}`;
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', this.#key, iv);
    const data = Buffer.concat([cipher.update(plain, 'utf8'), cipher.final()]);
    return `v1:${iv.toString('base64url')}:${data.toString('base64url')}:${cipher.getAuthTag().toString('base64url')}`;
  }

  open(sealed: string): string {
    if (sealed.startsWith('plain:')) return sealed.slice(6);
    const [version, iv, data, tag] = sealed.split(':');
    if (version !== 'v1' || !iv || data === undefined || !tag) throw new Error('Unknown secret format');
    if (!this.#key) throw new Error('Encrypted secret but no key configured');
    const decipher = createDecipheriv('aes-256-gcm', this.#key, Buffer.from(iv, 'base64url'));
    decipher.setAuthTag(Buffer.from(tag, 'base64url'));
    return Buffer.concat([decipher.update(Buffer.from(data, 'base64url')), decipher.final()]).toString('utf8');
  }
}
