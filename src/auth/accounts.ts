import { createHash, randomInt } from 'node:crypto';
import type { Collection, Doc } from '../db/collection.ts';
import type { Database } from '../db/database.ts';
import { AuthenticationError, ConflictError, ForbiddenError, NotFoundError, RateLimitedError, ValidationError } from '../errors.ts';
import { addressKey, type Limiter, MemoryLimiter } from '../http/ratelimit.ts';
import type { Logger } from '../logger.ts';
import { type Clock, clockOf, isOlderThan, isoIn, isoNow, isPast, syncedClock } from '../time.ts';
import { DEFAULT_SCRYPT, hashPassword, MAX_PASSWORD_LENGTH, needsRehash, type ScryptParams, verifyPassword } from './passwords.ts';
import { hashToken, OneTimeTokens, randomToken, SecretBox, TOKEN_PATTERN } from './tokens.ts';
import { base32Decode, generateTotpSecret, totpUri, verifyTotp } from './totp.ts';

export { hashToken } from './tokens.ts';

/**
 * Password accounts, sessions, email verification, password reset and TOTP MFA, stored in the bucket.
 * Only hashes of session and one-time tokens are stored, so a bucket leak yields no usable tokens.
 * "Log out everywhere", password changes and resets bump the user's `sessionEpoch`; sessions, MFA
 * challenges and reset tokens from an older epoch are rejected even if their documents still exist.
 */

export interface TotpState {
  /** Sealed base32 seed (see SecretBox). */
  secret: string;
  /** Last accepted time step: codes of this step or earlier are refused (replay protection). */
  lastStep: number;
  /** sha256 of each unused recovery code. */
  recoveryCodes: string[];
  enabledAt: string;
}

export interface User {
  email: string;
  username?: string | undefined;
  /** PHC scrypt hash, or '' for accounts without a password (OIDC-only). */
  passwordHash: string;
  roles: string[];
  sessionEpoch: number;
  disabled?: boolean;
  emailVerifiedAt?: string;
  totp?: TotpState;
  pendingTotp?: { secret: string; createdAt: string };
}

export interface Session {
  userId: string;
  epoch: number;
  lastSeenAt: string;
  idleExpiresAt: string;
  absoluteExpiresAt: string;
  userAgent?: string | undefined;
  ip?: string | undefined;
}

export interface Identity {
  userId: string;
  issuer: string;
  subject: string;
}

/** A user as it may leave the server: never the password hash or MFA secrets. */
export interface PublicUser {
  id: string;
  email: string;
  username: string | undefined;
  roles: string[];
  emailVerified: boolean;
  mfa: boolean;
  createdAt: string;
}

export interface SessionInfo {
  /** Hash of the token; safe to log or show (e.g. in a session list). */
  id: string;
  expiresAt: string;
  absoluteExpiresAt: string;
}

export interface LoginResult {
  token: string;
  user: PublicUser;
  session: SessionInfo;
}

/** Password was right, but a second factor is needed: call `completeMfa()` with this challenge. */
export interface MfaChallenge {
  mfaRequired: true;
  challenge: string;
  expiresAt: string;
}

/** Messages for the app to deliver (email, SMS, ...); the library sends nothing itself. */
export type AccountMessage =
  | { type: 'verify-email'; to: string; userId: string; token: string; expiresAt: string }
  | { type: 'reset-password'; to: string; userId: string; token: string; expiresAt: string };

export interface ClientInfo {
  ip?: string | undefined;
  userAgent?: string | undefined;
}

export interface AccountsOptions {
  scrypt?: ScryptParams;
  /** Inactivity timeout. Default 7 days. */
  idleSeconds?: number;
  /** Hard session lifetime. Default 30 days. */
  absoluteSeconds?: number;
  /** Extend the idle expiry at most this often. Default 5 minutes. */
  renewAfterSeconds?: number;
  minPasswordLength?: number;
  /** Attempt throttling per login name (also unknown ones, so it reveals nothing) and per client address. Defaults: 10 and 100 per 15 min. */
  limiters?: { account?: Limiter; address?: Limiter };
  /** Store client IP and user agent on sessions (personal data). Default true. */
  recordClientInfo?: boolean;
  /** Delivers verification and reset tokens. Without it, those flows are unavailable. */
  notify?: (message: AccountMessage) => void | Promise<void>;
  /** Refuse login until the email address is verified. Default false. */
  requireVerifiedEmail?: boolean;
  /** 32-byte key (or base64) to encrypt TOTP seeds at rest; keep it outside the bucket. Required for TOTP. */
  secretsKey?: Uint8Array | string;
  /** Store TOTP seeds unencrypted when no `secretsKey` is set (tests, local dev only). Default false. */
  allowPlaintextSecrets?: boolean;
  /** Issuer name shown in authenticator apps. Default "pailstack". */
  totpIssuer?: string;
  verifyEmailTtlSeconds?: number;
  resetTtlSeconds?: number;
  mfaChallengeTtlSeconds?: number;
}

export interface LoginInput extends ClientInfo {
  /** Email or username. */
  login: string;
  password: string;
}

const EMAIL = /^[^\s@]{1,64}@[^\s@]{1,252}$/;
const USERNAME = /^[a-z0-9][a-z0-9_.-]{1,62}$/;
const RECOVERY_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const RECOVERY_CODES = 10;
const PENDING_TOTP_SECONDS = 900;

const normalizeEmail = (email: string) => email.trim().toLowerCase();
const recoveryHash = (code: string) => createHash('sha256').update(code.toUpperCase().replaceAll(/[\s-]/g, '')).digest('hex');
const newRecoveryCode = () => {
  const chars = Array.from({ length: 10 }, () => RECOVERY_ALPHABET[randomInt(RECOVERY_ALPHABET.length)]).join('');
  return `${chars.slice(0, 5)}-${chars.slice(5)}`;
};
const identityId = (issuer: string, subject: string) => createHash('sha256').update(`${issuer}\n${subject}`).digest('hex');
const invalidCredentials = () => new AuthenticationError('Invalid credentials');
const invalidToken = () => new AuthenticationError('Invalid or expired token');

export class Accounts {
  readonly users: Collection<User>;
  readonly sessions: Collection<Session>;
  readonly identities: Collection<Identity>;
  readonly tokens: OneTimeTokens;
  readonly #scrypt: ScryptParams;
  readonly #idle: number;
  readonly #absolute: number;
  readonly #renewAfter: number;
  readonly #minPassword: number;
  readonly #accountLimiter: Limiter;
  readonly #addressLimiter: Limiter;
  readonly #options: AccountsOptions;
  readonly #box: SecretBox;
  readonly #log: Logger;
  /** Expiry follows the storage's clock, so every instance agrees. */
  readonly #clock: Clock;
  readonly #store: Database['store'];
  readonly #background = new Set<Promise<void>>();
  /** Hash used for unknown users, so a failed login costs the same work whether the account exists or not. */
  readonly #dummyHash: Promise<string>;

  constructor(db: Database, options: AccountsOptions = {}) {
    this.#options = options;
    this.#scrypt = options.scrypt ?? DEFAULT_SCRYPT;
    this.#idle = options.idleSeconds ?? 7 * 24 * 3600;
    this.#absolute = options.absoluteSeconds ?? 30 * 24 * 3600;
    this.#renewAfter = options.renewAfterSeconds ?? 300;
    this.#minPassword = options.minPasswordLength ?? 12;
    this.#accountLimiter = options.limiters?.account ?? new MemoryLimiter({ capacity: 10, windowSeconds: 900, name: 'login-account' });
    this.#addressLimiter = options.limiters?.address ?? new MemoryLimiter({ capacity: 100, windowSeconds: 900, name: 'login-address' });
    this.#box = new SecretBox(options.secretsKey);
    this.#log = db.logger.child({ component: 'accounts' });
    this.#store = db.store;
    this.#clock = clockOf(db.store);
    this.#dummyHash = hashPassword(randomToken(), this.#scrypt);
    this.#dummyHash.catch(() => {});

    this.users = db.collection<User>('auth_users', {
      unique: { email: (u) => u.email, username: (u) => u.username },
      indexes: { email: (u) => u.email, username: (u) => u.username },
    });
    this.sessions = db.collection<Session>('auth_sessions', { indexes: { user: (s) => s.userId } });
    this.identities = db.collection<Identity>('auth_identities', { indexes: { user: (i) => i.userId } });
    this.tokens = new OneTimeTokens(db);
  }

  /** Resolves once background work (password-reset delivery) has finished; for tests and shutdown. */
  async settled(): Promise<void> {
    while (this.#background.size) await Promise.allSettled([...this.#background]);
  }

  #checkPassword(password: unknown): string {
    if (typeof password !== 'string' || [...password].length < this.#minPassword) {
      throw new ValidationError(`Password must have at least ${this.#minPassword} characters`);
    }
    if (password.length > MAX_PASSWORD_LENGTH) throw new ValidationError(`Password must have at most ${MAX_PASSWORD_LENGTH} characters`);
    return password;
  }

  async #throttle(limiter: Limiter, key: string): Promise<void> {
    const result = await limiter.consume(key);
    if (!result.allowed) throw new RateLimitedError('Too many attempts', result.retryAfterSeconds);
  }

  /** Creates an account. ConflictError (409) if the email or username is taken. Sends a verification message if `notify` is set. */
  async register(input: { email: string; password: string; username?: string; roles?: string[] }): Promise<PublicUser> {
    const password = this.#checkPassword(input.password);
    const user = await this.#create(input, await hashPassword(password, this.#scrypt), false);
    if (this.#options.notify) {
      await this.requestEmailVerification(user.id).catch((error: unknown) => this.#log.error('verification message failed', { error, userId: user.id }));
    }
    return user;
  }

  /** Creates an account without a password (e.g. provisioned from an identity provider). */
  async provision(input: { email: string; username?: string; roles?: string[]; emailVerified?: boolean }): Promise<PublicUser> {
    return this.#create(input, '', input.emailVerified ?? false);
  }

  async #create(input: { email: string; username?: string; roles?: string[] }, passwordHash: string, verified: boolean): Promise<PublicUser> {
    const email = typeof input.email === 'string' ? normalizeEmail(input.email) : '';
    if (!EMAIL.test(email)) throw new ValidationError('Invalid email address');
    const username = input.username === undefined ? undefined : String(input.username).trim().toLowerCase();
    if (username !== undefined && (!USERNAME.test(username) || username.includes('@'))) throw new ValidationError('Invalid username');
    const roles = input.roles ?? [];
    if (!Array.isArray(roles) || !roles.every((r) => typeof r === 'string')) throw new ValidationError('roles must be a list of strings');
    const user: User = { email, username, passwordHash, roles, sessionEpoch: 0, ...(verified && { emailVerifiedAt: isoNow(this.#clock) }) };
    return publicUser(await this.users.create(user));
  }

  async findByEmail(email: string): Promise<Doc<User> | null> {
    return this.users.findOne('email', normalizeEmail(email));
  }

  async #findByLogin(login: string): Promise<Doc<User> | null> {
    const value = login.trim().toLowerCase();
    try {
      return await (value.includes('@') ? this.users.findOne('email', value) : this.users.findOne('username', value));
    } catch (error) {
      // A value no index can hold (too long, ...) names no account: same answer as unknown.
      if (error instanceof ValidationError) return null;
      throw error;
    }
  }

  /** Checks credentials; unknown, wrong-password and disabled accounts give the same AuthenticationError. Returns an MfaChallenge when TOTP is enabled. */
  async login({ login, password, ip, userAgent }: LoginInput): Promise<LoginResult | MfaChallenge> {
    if (typeof login !== 'string' || typeof password !== 'string') throw invalidCredentials();
    // Logins no index can hold name no account (#findByLogin); they still cost a full hash.
    const accountKey = `login:${hashToken(login.trim().toLowerCase())}`;
    await this.#throttle(this.#addressLimiter, addressKey(ip));
    await this.#throttle(this.#accountLimiter, accountKey);

    const user = await this.#findByLogin(login);
    const valid = await verifyPassword(password, user?.data.passwordHash || (await this.#dummyHash));
    if (!user || !valid || user.data.disabled) throw invalidCredentials();
    await this.#accountLimiter.reset(accountKey);
    if (this.#options.requireVerifiedEmail && !user.data.emailVerifiedAt) throw new ForbiddenError('Email address not verified');

    let current = user;
    if (needsRehash(user.data.passwordHash, this.#scrypt)) {
      // Conditional on the version whose hash was verified: a password change or reset that lands
      // while we hash must win, never be overwritten with the old password.
      const passwordHash = await hashPassword(password, this.#scrypt);
      current = await this.users.replace(user.id, { ...user.data, passwordHash }, { ifMatch: user.etag }).catch(() => user);
    }
    if (current.data.totp) {
      const ttl = this.#options.mfaChallengeTtlSeconds ?? 300;
      const { token, expiresAt } = await this.tokens.issue('mfa', ttl, { userId: current.id, data: { epoch: current.data.sessionEpoch } });
      return { mfaRequired: true, challenge: token, expiresAt };
    }
    return this.#open(current, { ip, userAgent });
  }

  /** Second login step: a TOTP code or an unused recovery code for the challenge from `login()`. */
  async completeMfa({ challenge, code, ip, userAgent }: { challenge: string; code: string } & ClientInfo): Promise<LoginResult> {
    await this.#throttle(this.#addressLimiter, addressKey(ip));
    const record = await this.tokens.peek('mfa', challenge);
    if (!record?.userId) throw invalidToken();
    await this.#throttle(this.#accountLimiter, `mfa:${record.userId}`);
    const user = await this.users.get(record.userId);
    if (!user || user.data.disabled || user.data.sessionEpoch !== record.data.epoch) throw invalidToken();
    if (!(await this.#useSecondFactor(user.id, String(code ?? '')))) throw invalidCredentials();
    if (!(await this.tokens.consume('mfa', challenge))) throw invalidToken();
    await this.#accountLimiter.reset(`mfa:${user.id}`);
    return this.#open(await this.users.require(user.id), { ip, userAgent });
  }

  /** Opens a session for a user authenticated by other means (e.g. OIDC). */
  async createSession(userId: string, client: ClientInfo = {}): Promise<LoginResult> {
    const user = await this.users.get(userId);
    if (!user || user.data.disabled) throw invalidCredentials();
    return this.#open(user, client);
  }

  async #open(user: Doc<User>, { ip, userAgent }: ClientInfo): Promise<LoginResult> {
    await syncedClock(this.#store);
    const token = randomToken();
    const record = this.#options.recordClientInfo ?? true;
    const session = await this.sessions.create(
      {
        userId: user.id,
        epoch: user.data.sessionEpoch,
        lastSeenAt: isoNow(this.#clock),
        idleExpiresAt: isoIn(this.#idle, this.#clock),
        absoluteExpiresAt: isoIn(this.#absolute, this.#clock),
        ...(record && { userAgent: userAgent?.slice(0, 256), ip }),
      },
      { id: hashToken(token) },
    );
    return { token, user: publicUser(user), session: sessionInfo(session) };
  }

  /** Resolves a session token to its user, or null if unknown, expired or revoked. */
  async authenticate(token: string): Promise<{ user: PublicUser; session: SessionInfo } | null> {
    if (typeof token !== 'string' || !TOKEN_PATTERN.test(token)) return null;
    const id = hashToken(token);
    const session = await this.sessions.get(id);
    if (!session) return null;
    const { data } = session;
    if (isPast(data.idleExpiresAt, this.#clock) || isPast(data.absoluteExpiresAt, this.#clock)) {
      await this.sessions.delete(id).catch(() => {});
      return null;
    }
    const user = await this.users.get(data.userId);
    if (!user || user.data.disabled || user.data.sessionEpoch !== data.epoch) return null;

    let current = session;
    if (isOlderThan(data.lastSeenAt, this.#renewAfter, this.#clock)) {
      // Losing a race with a concurrent renewal is fine.
      const renewed = { ...data, lastSeenAt: isoNow(this.#clock), idleExpiresAt: isoIn(this.#idle, this.#clock) };
      current = await this.sessions.replace(id, renewed, { ifMatch: session.etag }).catch(() => session);
    }
    return { user: publicUser(user), session: sessionInfo(current) };
  }

  /** Ends one session. Returns false if the token was not a live session. */
  async logout(token: string): Promise<boolean> {
    if (typeof token !== 'string' || !TOKEN_PATTERN.test(token)) return false;
    return this.sessions.delete(hashToken(token));
  }

  /** Revokes every session of the user (also ones the index does not know about, via the epoch). */
  async logoutAll(userId: string): Promise<void> {
    await this.users.update(userId, (u) => ({ ...u, sessionEpoch: u.sessionEpoch + 1 }));
    await this.#deleteSessions(userId);
  }

  async #deleteSessions(userId: string): Promise<void> {
    for await (const session of this.sessions.findBy('user', userId)) {
      await this.sessions.delete(session.id).catch((error: unknown) => {
        if (!(error instanceof ConflictError)) throw error;
      });
    }
  }

  /** Deletes expired session documents and used/expired tokens; run periodically (e.g. under a lock). */
  async purgeExpiredSessions({ signal }: { signal?: AbortSignal } = {}): Promise<number> {
    let removed = 0;
    for await (const session of this.sessions.scan()) {
      signal?.throwIfAborted();
      if (isPast(session.data.idleExpiresAt, this.#clock) || isPast(session.data.absoluteExpiresAt, this.#clock)) {
        if (await this.sessions.delete(session.id).catch(() => false)) removed++;
      }
    }
    return removed + (await this.tokens.purge({ ...(signal && { signal }) }));
  }

  /** Changes the password after checking the current one; revokes all sessions and returns a fresh one. */
  async changePassword(userId: string, currentPassword: string, newPassword: string, client: ClientInfo = {}): Promise<LoginResult> {
    // Throttled like logins: a stolen session must not become an online password-guessing oracle.
    const key = `password:${userId}`;
    await this.#throttle(this.#addressLimiter, addressKey(client.ip));
    await this.#throttle(this.#accountLimiter, key);
    const user = await this.users.require(userId);
    if (!(await verifyPassword(String(currentPassword), user.data.passwordHash || (await this.#dummyHash)))) {
      throw new ForbiddenError('Current password is wrong');
    }
    await this.#accountLimiter.reset(key);
    return this.setPassword(userId, newPassword, client);
  }

  /** Administrative password reset (no current password): revokes all sessions, returns a new one. */
  async setPassword(userId: string, newPassword: string, client: ClientInfo = {}): Promise<LoginResult> {
    const updated = await this.#replacePassword(userId, newPassword);
    return this.#open(updated, client);
  }

  async #replacePassword(userId: string, newPassword: string, change: (u: User) => User = (u) => u): Promise<Doc<User>> {
    const passwordHash = await hashPassword(this.#checkPassword(newPassword), this.#scrypt);
    const updated = await this.users.update(userId, (u) => change({ ...u, passwordHash, sessionEpoch: u.sessionEpoch + 1 }));
    await this.#deleteSessions(userId);
    return updated;
  }

  /** Starts a password reset. Resolves the same way (and as fast) whether or not the address has an account; delivery runs in the background. */
  async requestPasswordReset(email: string, { ip }: ClientInfo = {}): Promise<void> {
    if (!this.#options.notify) throw new ForbiddenError('Password reset is not configured');
    if (typeof email !== 'string' || email.length > 320) return;
    const normalized = normalizeEmail(email);
    await this.#throttle(this.#addressLimiter, addressKey(ip));
    await this.#throttle(this.#accountLimiter, `reset:${normalized}`);
    this.#inBackground(async () => {
      const user = await this.findByEmail(normalized);
      if (!user || user.data.disabled || user.data.email !== normalized) return;
      const { token, expiresAt } = await this.tokens.issue('reset-password', this.#options.resetTtlSeconds ?? 3600, {
        userId: user.id,
        data: { epoch: user.data.sessionEpoch, email: user.data.email },
      });
      await this.#options.notify!({ type: 'reset-password', to: user.data.email, userId: user.id, token, expiresAt });
    }, 'password reset delivery failed');
  }

  /** Completes a reset: sets the password, revokes all sessions and marks the address verified. */
  async resetPassword(token: string, newPassword: string): Promise<void> {
    this.#checkPassword(newPassword);
    const record = await this.tokens.consume('reset-password', token);
    if (!record?.userId) throw invalidToken();
    const user = await this.users.get(record.userId);
    if (!user || user.data.sessionEpoch !== record.data.epoch || user.data.email !== record.data.email) throw invalidToken();
    await this.#replacePassword(user.id, newPassword, (u) => ({ ...u, emailVerifiedAt: u.emailVerifiedAt ?? isoNow(this.#clock) }));
  }

  #inBackground(work: () => Promise<void>, message: string): void {
    const task = work().catch((error: unknown) => this.#log.error(message, { error }));
    this.#background.add(task);
    void task.finally(() => this.#background.delete(task));
  }

  /** Sends a verification token for the user's current address (no-op when already verified). */
  async requestEmailVerification(userId: string): Promise<void> {
    if (!this.#options.notify) throw new ForbiddenError('Email verification is not configured');
    const user = await this.users.require(userId);
    if (user.data.emailVerifiedAt) return;
    await this.#throttle(this.#accountLimiter, `verify:${user.id}`);
    const { token, expiresAt } = await this.tokens.issue('verify-email', this.#options.verifyEmailTtlSeconds ?? 86_400, {
      userId: user.id,
      data: { email: user.data.email },
    });
    await this.#options.notify({ type: 'verify-email', to: user.data.email, userId: user.id, token, expiresAt });
  }

  /** Marks the address verified; the token is single-use and only valid for the address it was sent to. */
  async verifyEmail(token: string): Promise<PublicUser> {
    const record = await this.tokens.consume('verify-email', token);
    if (!record?.userId) throw invalidToken();
    const user = await this.users.get(record.userId);
    if (!user || user.data.email !== record.data.email) throw invalidToken();
    return publicUser(await this.users.update(user.id, (u) => ({ ...u, emailVerifiedAt: u.emailVerifiedAt ?? isoNow(this.#clock) })));
  }

  /** Starts enrolment: returns the seed and an `otpauth://` URI for a QR code. Confirm with a code to enable. */
  async beginTotp(userId: string): Promise<{ secret: string; uri: string }> {
    const user = await this.users.require(userId);
    if (user.data.totp) throw new ConflictError('TOTP is already enabled', { cause: 'exists' });
    if (this.#options.secretsKey === undefined && !this.#options.allowPlaintextSecrets) {
      throw new Error('TOTP needs `secretsKey` (32 bytes, base64) so seeds are encrypted in the bucket');
    }
    const secret = generateTotpSecret();
    await this.users.update(userId, (u) => ({ ...u, pendingTotp: { secret: this.#box.seal(secret), createdAt: isoNow(this.#clock) } }));
    return { secret, uri: totpUri({ issuer: this.#options.totpIssuer ?? 'pailstack', account: user.data.email, secret }) };
  }

  /** Enables TOTP after the first valid code; returns recovery codes (shown once, stored hashed). */
  async confirmTotp(userId: string, code: string): Promise<{ recoveryCodes: string[] }> {
    await this.#throttle(this.#accountLimiter, `mfa:${userId}`);
    const user = await this.users.require(userId);
    const pending = user.data.pendingTotp;
    if (!pending || isOlderThan(pending.createdAt, PENDING_TOTP_SECONDS, this.#clock)) throw new ValidationError('No TOTP enrolment in progress');
    const step = verifyTotp(base32Decode(this.#box.open(pending.secret)), String(code ?? ''));
    if (step === null) throw new ValidationError('Invalid code');
    const recoveryCodes = Array.from({ length: RECOVERY_CODES }, newRecoveryCode);
    const totp: TotpState = { secret: pending.secret, lastStep: step, recoveryCodes: recoveryCodes.map(recoveryHash), enabledAt: isoNow(this.#clock) };
    await this.users.replace(userId, { ...withoutKey(user.data, 'pendingTotp'), totp }, { ifMatch: user.etag });
    await this.#accountLimiter.reset(`mfa:${userId}`);
    return { recoveryCodes };
  }

  /** Disables TOTP after re-authentication with the password or a current code. */
  async disableTotp(userId: string, proof: { password?: string; code?: string }): Promise<void> {
    await this.#throttle(this.#accountLimiter, `mfa:${userId}`);
    const user = await this.users.require(userId);
    if (!user.data.totp) return;
    const byPassword = typeof proof.password === 'string' && (await verifyPassword(proof.password, user.data.passwordHash || (await this.#dummyHash)));
    if (!byPassword && !(typeof proof.code === 'string' && (await this.#useSecondFactor(userId, proof.code)))) {
      throw new ForbiddenError('Re-authentication failed');
    }
    await this.users.update(userId, (u) => withoutKey(u, 'totp'));
  }

  /** Replaces all recovery codes (after a valid TOTP code). */
  async regenerateRecoveryCodes(userId: string, code: string): Promise<{ recoveryCodes: string[] }> {
    await this.#throttle(this.#accountLimiter, `mfa:${userId}`);
    if (!(await this.#useSecondFactor(userId, String(code ?? ''), { totpOnly: true }))) throw new ForbiddenError('Invalid code');
    const recoveryCodes = Array.from({ length: RECOVERY_CODES }, newRecoveryCode);
    await this.users.update(userId, (u) => (u.totp ? { ...u, totp: { ...u.totp, recoveryCodes: recoveryCodes.map(recoveryHash) } } : u));
    return { recoveryCodes };
  }

  async #useSecondFactor(userId: string, code: string, { totpOnly = false } = {}): Promise<boolean> {
    // Conditional write: of two concurrent requests with the same code only one wins.
    for (let attempt = 0; attempt < 5; attempt++) {
      const user = await this.users.get(userId);
      const totp = user?.data.totp;
      if (!user || !totp) return false;
      let next: TotpState;
      const digits = code.replaceAll(/\s/g, '');
      if (/^\d{6}$/.test(digits)) {
        const step = verifyTotp(base32Decode(this.#box.open(totp.secret)), digits, { afterStep: totp.lastStep });
        if (step === null) return false;
        next = { ...totp, lastStep: step };
      } else {
        if (totpOnly) return false;
        const hash = recoveryHash(code);
        if (!totp.recoveryCodes.includes(hash)) return false;
        next = { ...totp, recoveryCodes: totp.recoveryCodes.filter((h) => h !== hash) };
      }
      try {
        await this.users.replace(userId, { ...user.data, totp: next }, { ifMatch: user.etag });
        return true;
      } catch (error) {
        if (!(error instanceof ConflictError)) throw error; // concurrent change: re-check against the new state
      }
    }
    return false;
  }

  /** The user linked to an external identity (issuer + subject), if any. */
  async findByIdentity(issuer: string, subject: string): Promise<Doc<User> | null> {
    const identity = await this.identities.get(identityId(issuer, subject));
    return identity ? this.users.get(identity.data.userId) : null;
  }

  /** Links an external identity to a user. ConflictError if it is already linked (to anyone). */
  async linkIdentity(userId: string, issuer: string, subject: string): Promise<void> {
    await this.users.require(userId);
    await this.identities.create({ userId, issuer, subject }, { id: identityId(issuer, subject) }).catch((error: unknown) => {
      throw error instanceof ConflictError ? new ConflictError('This identity is already linked to an account', { cause: 'exists' }) : error;
    });
  }

  async unlinkIdentity(userId: string, issuer: string, subject: string): Promise<boolean> {
    const id = identityId(issuer, subject);
    const identity = await this.identities.get(id);
    if (!identity || identity.data.userId !== userId) throw new NotFoundError('Identity not linked to this account');
    return this.identities.delete(id, { ifMatch: identity.etag });
  }
}

function withoutKey<T extends object, K extends keyof T>(value: T, key: K): Omit<T, K> {
  const { [key]: _removed, ...rest } = value;
  return rest;
}

export const publicUser = ({ id, createdAt, data }: Doc<User>): PublicUser => ({
  id,
  email: data.email,
  username: data.username,
  roles: data.roles,
  emailVerified: data.emailVerifiedAt !== undefined,
  mfa: data.totp !== undefined,
  createdAt,
});

const sessionInfo = ({ id, data }: Doc<Session>): SessionInfo => ({
  id,
  expiresAt: [data.idleExpiresAt, data.absoluteExpiresAt].sort()[0]!,
  absoluteExpiresAt: data.absoluteExpiresAt,
});
