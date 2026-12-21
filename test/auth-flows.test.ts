import assert from 'node:assert/strict';
import { createHash, webcrypto } from 'node:crypto';
import { test } from 'node:test';
import { type AccountMessage, Accounts, type AccountsOptions, type LoginResult, type MfaChallenge } from '../src/auth/accounts.ts';
import { authenticate } from '../src/auth/middleware.ts';
import { OidcVerifier } from '../src/auth/oidc.ts';
import { OidcLogin, type OidcLoginOptions, safeReturnPath } from '../src/auth/oidc-login.ts';
import { authRoutes, oidcRoutes } from '../src/auth/routes.ts';
import { SecretBox } from '../src/auth/tokens.ts';
import { base32Decode, base32Encode, hotp, totp, totpUri, verifyTotp } from '../src/auth/totp.ts';
import { Database } from '../src/db/database.ts';
import { AuthenticationError, ConflictError, ForbiddenError, RateLimitedError, UnavailableError, ValidationError } from '../src/errors.ts';
import { App } from '../src/http/app.ts';
import { MemoryLimiter } from '../src/http/ratelimit.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { sleep } from './helpers.ts';

const FAST = { ln: 10, r: 8, p: 1 };
const PASSWORD = 'correct horse battery';
const nowSeconds = () => Date.now() / 1000;

async function bucketText(store: MemoryStore): Promise<string> {
  let all = '';
  for await (const o of listAll(store, {})) all += `${o.key}\n${new TextDecoder().decode((await store.get(o.key))!.body)}\n`;
  return all;
}

/** Store wrapper (Proxy, so it follows interface additions) with hooks before put/delete. */
type Hook = (key: string) => Promise<void> | void;
function hooked(store: ObjectStore, hooks: { get?: Hook; put?: Hook; delete?: Hook }): ObjectStore {
  return new Proxy(store, {
    get: (target, prop) => {
      const original = (Reflect.get(target, prop) as (...a: unknown[]) => unknown).bind(target);
      const hook = prop === 'get' ? hooks.get : prop === 'put' ? hooks.put : prop === 'delete' ? hooks.delete : undefined;
      if (!hook) return original;
      // GET hooks run after the read (the caller holds a possibly stale copy); others before the call.
      return prop === 'get'
        ? async (key: string, ...rest: unknown[]) => {
            const result = await original(key, ...rest);
            await hook(key);
            return result;
          }
        : async (key: string, ...rest: unknown[]) => {
            await hook(key);
            return original(key, ...rest);
          };
    },
  });
}

/** Holds matching puts until `n` of them are waiting, so concurrent writers really race on the same version. */
function putBarrier(match: (key: string) => boolean, n = 2) {
  const waiting: (() => void)[] = [];
  let armed = true;
  return async (key: string) => {
    if (!armed || !match(key)) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    waiting.push(resolve);
    if (waiting.length >= n) {
      armed = false;
      for (const release of waiting) release();
    }
    await Promise.race([promise, sleep(500)]);
  };
}

/** Pauses the caller after the `nth` matching GET until released, so a second request can run between a read and its write. */
function pauseGet(match: (key: string) => boolean, nth: number) {
  let count = 0;
  const paused = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  return {
    hook: async (key: string) => {
      if (!match(key) || ++count !== nth) return;
      paused.resolve();
      await gate.promise;
    },
    paused: paused.promise,
    release: gate.resolve,
  };
}

const setup = (options: AccountsOptions = {}, wrap: (store: ObjectStore) => ObjectStore = (s) => s) => {
  const store = new MemoryStore();
  const db = new Database(wrap(store), { logger: silentLogger });
  const messages: AccountMessage[] = [];
  const accounts = new Accounts(db, { scrypt: FAST, allowPlaintextSecrets: true, notify: (m) => void messages.push(m), ...options });
  return { store, db, accounts, messages };
};

const isSession = (r: LoginResult | MfaChallenge): r is LoginResult => !('mfaRequired' in r);

test('totp: RFC 6238 appendix B test vectors (SHA1, SHA256, SHA512)', () => {
  const seeds = {
    SHA1: '12345678901234567890',
    SHA256: '12345678901234567890123456789012',
    SHA512: '1234567890123456789012345678901234567890123456789012345678901234',
  } as const;
  const vectors: [number, string, string, string][] = [
    [59, '94287082', '46119246', '90693936'],
    [1111111109, '07081804', '68084774', '25091201'],
    [1111111111, '14050471', '67062674', '99943326'],
    [1234567890, '89005924', '91819424', '93441116'],
    [2000000000, '69279037', '90698825', '38618901'],
    [20000000000, '65353130', '77737706', '47863826'],
  ];
  for (const [time, sha1, sha256, sha512] of vectors) {
    for (const [algorithm, expected] of [
      ['SHA1', sha1],
      ['SHA256', sha256],
      ['SHA512', sha512],
    ] as const) {
      assert.equal(totp(Buffer.from(seeds[algorithm]), { time, digits: 8, algorithm }), expected, `${algorithm} @ ${time}`);
    }
  }
  const hotps = ['755224', '287082', '359152', '969429', '338314', '254676', '287922', '162583', '399871', '520489'];
  for (const [counter, code] of hotps.entries()) assert.equal(hotp(Buffer.from(seeds.SHA1), counter), code);
});

test('totp: base32 (RFC 4648 vectors), verification window, replay guard, URI', () => {
  for (const [plain, encoded] of [
    ['', ''],
    ['f', 'MY'],
    ['fo', 'MZXQ'],
    ['foo', 'MZXW6'],
    ['foob', 'MZXW6YQ'],
    ['fooba', 'MZXW6YTB'],
    ['foobar', 'MZXW6YTBOI'],
  ]) {
    assert.equal(base32Encode(Buffer.from(plain!)), encoded);
    assert.equal(Buffer.from(base32Decode(encoded!)).toString(), plain);
  }
  assert.equal(Buffer.from(base32Decode('mzxw 6ytb-oi==')).toString(), 'foobar');
  assert.throws(() => base32Decode('MZ1'), RangeError);

  const secret = Buffer.from('12345678901234567890');
  const time = 1111111111;
  const step = Math.floor(time / 30);
  const at = (offset: number) => totp(secret, { time: time + offset * 30 });
  assert.equal(verifyTotp(secret, at(0), { time }), step);
  assert.equal(verifyTotp(secret, at(-1), { time }), step - 1);
  assert.equal(verifyTotp(secret, at(1), { time }), step + 1);
  assert.equal(verifyTotp(secret, at(2), { time }), null, 'outside the window');
  assert.equal(verifyTotp(secret, at(0), { time, afterStep: step }), null, 'replay of the used step');
  assert.equal(verifyTotp(secret, at(-1), { time, afterStep: step - 1 }), null);
  assert.equal(verifyTotp(secret, at(1), { time, afterStep: step }), step + 1);
  assert.equal(verifyTotp(secret, '12345', { time }), null);
  assert.equal(verifyTotp(secret, `${at(0)} `, { time }), null);
  assert.equal(verifyTotp(secret, 42 as unknown as string, { time }), null);
  assert.equal(
    totpUri({ issuer: 'Acme EU', account: 'a@example.eu', secret: 'ABC' }),
    'otpauth://totp/Acme%20EU:a%40example.eu?secret=ABC&issuer=Acme+EU&algorithm=SHA1&digits=6&period=30',
  );
});

test('secret box: AES-GCM sealing, tamper detection, key checks', () => {
  const box = new SecretBox(new Uint8Array(32).fill(7));
  const sealed = box.seal('JBSWY3DPEHPK3PXP');
  assert.match(sealed, /^v1:/);
  assert.ok(!sealed.includes('JBSWY3DPEHPK3PXP'));
  assert.equal(box.open(sealed), 'JBSWY3DPEHPK3PXP');
  const parts = sealed.split(':');
  parts[2] = Buffer.from('AAAAAAAAAAAAAAAA').toString('base64url');
  assert.throws(() => box.open(parts.join(':')));
  assert.throws(() => new SecretBox(new Uint8Array(32).fill(8)).open(sealed));
  assert.throws(() => new SecretBox().open(sealed), /no key/);
  assert.equal(new SecretBox().seal('x'), 'plain:x');
  assert.throws(() => new SecretBox(new Uint8Array(16)), RangeError);
});

async function enrolled(options: AccountsOptions = {}, wrap?: (store: ObjectStore) => ObjectStore) {
  const ctx = setup(options, wrap);
  const user = await ctx.accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const { secret, uri } = await ctx.accounts.beginTotp(user.id);
  assert.match(uri, /^otpauth:\/\/totp\/pailstack:alice%40example\.eu\?secret=/);
  const seed = base32Decode(secret);
  await assert.rejects(ctx.accounts.confirmTotp(user.id, '000000'), ValidationError);
  const fresh = await ctx.accounts.users.require(user.id);
  await ctx.accounts.users.update(user.id, (u) => ({ ...u, pendingTotp: { ...u.pendingTotp!, createdAt: '2020-01-01T00:00:00.000Z' } }));
  await assert.rejects(ctx.accounts.confirmTotp(user.id, totp(seed)), ValidationError);
  await ctx.accounts.users.update(user.id, (u) => ({ ...u, pendingTotp: fresh.data.pendingTotp }));
  const { recoveryCodes } = await ctx.accounts.confirmTotp(user.id, totp(seed));
  return { ...ctx, user, secret, seed, recoveryCodes };
}

const challenge = async (accounts: Accounts) => {
  const result = await accounts.login({ login: 'alice@example.eu', password: PASSWORD });
  assert.ok(!isSession(result), 'MFA users get a challenge, not a session');
  return result.challenge;
};

test('mfa: enrolment, two-step login, replay protection, recovery codes', async () => {
  const { accounts, user, seed, recoveryCodes, store, secret } = await enrolled({ secretsKey: Buffer.alloc(32, 1).toString('base64') });
  assert.equal(recoveryCodes.length, 10);
  assert.ok(recoveryCodes.every((c) => /^[A-Z2-9]{5}-[A-Z2-9]{5}$/.test(c)));
  assert.equal((await accounts.users.require(user.id)).data.pendingTotp, undefined);
  await assert.rejects(accounts.beginTotp(user.id), ConflictError);

  const text = await bucketText(store);
  assert.ok(!text.includes(secret), 'TOTP seed encrypted at rest');
  for (const code of recoveryCodes) assert.ok(!text.includes(code) && !text.includes(code.replace('-', '')), 'recovery codes hashed');

  let c = await challenge(accounts);
  assert.ok(!text.includes(c));
  await assert.rejects(accounts.completeMfa({ challenge: c, code: totp(seed) }), AuthenticationError);
  const next = totp(seed, { time: nowSeconds() + 30 });
  const session = await accounts.completeMfa({ challenge: c, code: next });
  assert.ok(await accounts.authenticate(session.token));
  assert.equal(session.user.mfa, true);
  await assert.rejects(accounts.completeMfa({ challenge: c, code: recoveryCodes[5]! }), AuthenticationError, 'challenge is single-use');

  c = await challenge(accounts);
  await assert.rejects(accounts.completeMfa({ challenge: c, code: next }), AuthenticationError, 'TOTP code replay');
  assert.ok(await accounts.completeMfa({ challenge: c, code: recoveryCodes[0]!.toLowerCase() }));
  c = await challenge(accounts);
  await assert.rejects(accounts.completeMfa({ challenge: c, code: recoveryCodes[0]! }), AuthenticationError, 'recovery code is single-use');
  assert.ok(await accounts.completeMfa({ challenge: c, code: recoveryCodes[1]!.replace('-', '') }));

  await assert.rejects(accounts.completeMfa({ challenge: 'x'.repeat(43), code: '123456' }), AuthenticationError);
  await assert.rejects(accounts.completeMfa({ challenge: 'nope', code: '123456' }), AuthenticationError);
});

test('mfa: concurrent use of one code succeeds once; challenge expiry and revocation', async () => {
  let barrier: ((key: string) => Promise<void>) | undefined;
  const { accounts, seed } = await enrolled({ mfaChallengeTtlSeconds: 0.2 }, (store) => hooked(store, { put: (key) => barrier?.(key) }));
  barrier = putBarrier((key) => key.includes('auth_users/d/'));
  const code = totp(seed, { time: nowSeconds() + 30 });
  const [a, b] = [await challenge(accounts), await challenge(accounts)];
  const results = await Promise.allSettled([accounts.completeMfa({ challenge: a, code }), accounts.completeMfa({ challenge: b, code })]);
  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);

  const expiring = await challenge(accounts);
  await sleep(250);
  await assert.rejects(accounts.completeMfa({ challenge: expiring, code: totp(seed, { time: nowSeconds() + 60 }) }), AuthenticationError);
});

test('mfa: a pending challenge dies with logout-all; wrong codes are throttled', async () => {
  const { accounts, seed, user } = await enrolled({
    limiters: { account: new MemoryLimiter({ capacity: 3, windowSeconds: 3600 }) },
  });
  const c = await challenge(accounts);
  await accounts.logoutAll(user.id);
  await assert.rejects(accounts.completeMfa({ challenge: c, code: totp(seed, { time: nowSeconds() + 30 }) }), AuthenticationError);

  const fresh = await challenge(accounts);
  const outcomes = [];
  for (let i = 0; i < 4; i++) outcomes.push(await accounts.completeMfa({ challenge: fresh, code: '000000' }).catch((e: Error) => e.constructor.name));
  assert.deepEqual(outcomes, ['AuthenticationError', 'AuthenticationError', 'RateLimitedError', 'RateLimitedError']);
});

test('mfa: disable needs the password or a code; recovery codes can be regenerated', async () => {
  const { accounts, seed, user, recoveryCodes } = await enrolled();
  await assert.rejects(accounts.regenerateRecoveryCodes(user.id, recoveryCodes[0]!), ForbiddenError, 'needs a TOTP code');
  const { recoveryCodes: fresh } = await accounts.regenerateRecoveryCodes(user.id, totp(seed, { time: nowSeconds() + 30 }));
  const c = await challenge(accounts);
  await assert.rejects(accounts.completeMfa({ challenge: c, code: recoveryCodes[2]! }), AuthenticationError, 'old codes revoked');
  assert.ok(await accounts.completeMfa({ challenge: c, code: fresh[0]! }));

  await assert.rejects(accounts.disableTotp(user.id, { password: 'wrong password!' }), ForbiddenError);
  await assert.rejects(accounts.disableTotp(user.id, {}), ForbiddenError);
  await accounts.disableTotp(user.id, { password: PASSWORD });
  const direct = await accounts.login({ login: 'alice@example.eu', password: PASSWORD });
  assert.ok(isSession(direct));
  assert.equal(direct.user.mfa, false);

  const { accounts: other, user: bob, seed: bobSeed } = await enrolled();
  await other.disableTotp(bob.id, { code: totp(bobSeed, { time: nowSeconds() + 30 }) });
  assert.equal((await other.users.require(bob.id)).data.totp, undefined);
});

test('email verification: single-use, purpose-bound, address-bound tokens; optional login gate', async () => {
  let barrier: ((key: string) => Promise<void>) | undefined;
  let failDeletes = false;
  const { accounts, messages, store } = setup({ requireVerifiedEmail: true }, (s) =>
    hooked(s, {
      put: (key) => barrier?.(key),
      delete: (key) => {
        if (failDeletes && key.includes('auth_tokens/')) throw new Error('delete failed');
      },
    }),
  );
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  assert.equal(user.emailVerified, false);
  assert.equal(messages.length, 1);
  const message = messages[0]!;
  assert.equal(message.type, 'verify-email');
  assert.equal(message.to, 'alice@example.eu');
  assert.ok(!(await bucketText(store)).includes(message.token), 'token stored hashed');

  await assert.rejects(accounts.login({ login: 'alice@example.eu', password: PASSWORD }), ForbiddenError);
  await assert.rejects(accounts.resetPassword(message.token, 'some new password'), AuthenticationError, 'wrong purpose');
  // Two concurrent consumers of one token: exactly one wins. Cleanup deletes fail, so the
  // "used" marker alone must stop a later reuse.
  failDeletes = true;
  barrier = putBarrier((key) => key.includes('auth_tokens/d/'));
  const raced = await Promise.allSettled([accounts.verifyEmail(message.token), accounts.verifyEmail(message.token)]);
  assert.equal(raced.filter((r) => r.status === 'fulfilled').length, 1);
  await assert.rejects(accounts.verifyEmail(message.token), AuthenticationError, 'single-use');
  failDeletes = false;
  assert.ok(isSession(await accounts.login({ login: 'alice@example.eu', password: PASSWORD })));
  await accounts.requestEmailVerification(user.id);
  assert.equal(messages.length, 1, 'already verified: nothing sent');

  const bob = await accounts.register({ email: 'bob@example.eu', password: PASSWORD });
  const token = messages.at(-1)!.token;
  await accounts.users.update(bob.id, (u) => ({ ...u, email: 'bob2@example.eu' }));
  await assert.rejects(accounts.verifyEmail(token), AuthenticationError);
  await assert.rejects(accounts.verifyEmail('garbage'), AuthenticationError);
});

test('email verification: tokens expire; unconfigured notify is refused', async () => {
  const { accounts, messages } = setup({ verifyEmailTtlSeconds: 0.05 });
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  await sleep(80);
  await assert.rejects(accounts.verifyEmail(messages[0]!.token), AuthenticationError);
  const bare = new Accounts(new Database(new MemoryStore(), { logger: silentLogger }), { scrypt: FAST });
  const user = await bare.register({ email: 'x@example.eu', password: PASSWORD });
  await assert.rejects(bare.requestEmailVerification(user.id), ForbiddenError);
  await assert.rejects(bare.requestPasswordReset('x@example.eu'), ForbiddenError);
});

test('password reset: no enumeration, revokes sessions, single-use, invalidates older tokens', async () => {
  const { accounts, messages } = setup();
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  messages.length = 0;
  const session = (await accounts.login({ login: 'alice@example.eu', password: PASSWORD })) as LoginResult;

  assert.equal(await accounts.requestPasswordReset('nobody@example.eu'), undefined);
  assert.equal(await accounts.requestPasswordReset(' ALICE@example.eu '), undefined);
  await accounts.requestPasswordReset('alice@example.eu');
  await accounts.settled();
  assert.deepEqual(
    messages.map((m) => [m.type, m.to]),
    [
      ['reset-password', 'alice@example.eu'],
      ['reset-password', 'alice@example.eu'],
    ],
  );
  const [first, second] = messages as [AccountMessage, AccountMessage];

  await assert.rejects(accounts.resetPassword(first.token, 'short'), ValidationError);
  await accounts.resetPassword(first.token, 'brand new password');
  assert.equal(await accounts.authenticate(session.token), null, 'sessions revoked');
  await assert.rejects(accounts.login({ login: 'alice@example.eu', password: PASSWORD }), AuthenticationError);
  assert.ok(await accounts.login({ login: 'alice@example.eu', password: 'brand new password' }));
  await assert.rejects(accounts.resetPassword(first.token, 'another new password'), AuthenticationError, 'single-use');
  await assert.rejects(accounts.resetPassword(second.token, 'another new password'), AuthenticationError, 'older outstanding token dies');
  assert.equal((await accounts.findByEmail('alice@example.eu'))!.data.emailVerifiedAt !== undefined, true, 'inbox control proven');
});

test('password reset: response does not wait for lookup or delivery; throttled; expiring', async () => {
  let release!: () => void;
  const gate = new Promise<void>((resolve) => (release = resolve));
  const sent: string[] = [];
  const { accounts } = setup({
    notify: async (m) => {
      if (m.type !== 'reset-password') return;
      await gate;
      sent.push(m.to);
    },
    limiters: { account: new MemoryLimiter({ capacity: 2, windowSeconds: 3600 }) },
    resetTtlSeconds: 0.1,
  });
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  await accounts.requestPasswordReset('alice@example.eu');
  assert.deepEqual(sent, []);
  release();
  await accounts.settled();
  assert.deepEqual(sent, ['alice@example.eu']);

  await accounts.requestPasswordReset('alice@example.eu');
  await assert.rejects(accounts.requestPasswordReset('alice@example.eu'), RateLimitedError);
  await assert.rejects(
    accounts
      .requestPasswordReset('nobody@example.eu')
      .then(() => accounts.requestPasswordReset('nobody@example.eu'))
      .then(() => accounts.requestPasswordReset('nobody@example.eu')),
    RateLimitedError,
    'unknown addresses throttle the same',
  );
  await accounts.settled();

  const { accounts: quick, messages } = setup({ resetTtlSeconds: 0.05 });
  await quick.register({ email: 'bob@example.eu', password: PASSWORD });
  await quick.requestPasswordReset('bob@example.eu');
  await quick.settled();
  await sleep(80);
  await assert.rejects(quick.resetPassword(messages.at(-1)!.token, 'brand new password'), AuthenticationError);
});

test('sessions: recordClientInfo false keeps IP and user agent out of the bucket', async () => {
  for (const recordClientInfo of [true, false]) {
    const { accounts, store } = setup({ recordClientInfo });
    await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
    await accounts.login({ login: 'alice@example.eu', password: PASSWORD, ip: '198.51.100.77', userAgent: 'TestAgent/1.0' });
    const text = await bucketText(store);
    assert.equal(text.includes('198.51.100.77'), recordClientInfo);
    assert.equal(text.includes('TestAgent/1.0'), recordClientInfo);
  }
});

test('routes: MFA login, reset and verification over HTTP map domain errors to statuses', async () => {
  const { accounts, db, messages } = setup();
  const app = new App(db, { logger: silentLogger }).use(authenticate({ accounts }));
  authRoutes(app, accounts, { cookie: false });
  const call = async (path: string, body?: unknown, token?: string) => {
    const response = await app.fetch(
      new Request(`http://test${path}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) },
        body: JSON.stringify(body ?? {}),
      }),
    );
    return { status: response.status, headers: response.headers, json: response.status === 204 || response.status === 202 ? null : await response.json() };
  };
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const login = await call('/auth/login', { login: 'alice@example.eu', password: PASSWORD });
  const token = (login.json as LoginResult).token;

  const setupTotp = await call('/auth/mfa/totp/setup', {}, token);
  assert.equal(setupTotp.headers.get('cache-control'), 'no-store');
  const seed = base32Decode((setupTotp.json as { secret: string }).secret);
  const confirmed = await call('/auth/mfa/totp/confirm', { code: totp(seed) }, token);
  assert.equal((confirmed.json as { recoveryCodes: string[] }).recoveryCodes.length, 10);

  const step1 = await call('/auth/login', { login: 'alice@example.eu', password: PASSWORD });
  assert.equal((step1.json as MfaChallenge).mfaRequired, true);
  assert.ok(!('token' in (step1.json as object)));
  const bad = await call('/auth/login/mfa', { challenge: (step1.json as MfaChallenge).challenge, code: '000000' });
  assert.equal(bad.status, 401);
  assert.match(bad.headers.get('www-authenticate')!, /^Bearer/);
  const step2 = await call('/auth/login/mfa', { challenge: (step1.json as MfaChallenge).challenge, code: totp(seed, { time: nowSeconds() + 30 }) });
  assert.equal(step2.status, 200);
  assert.equal((await call('/auth/login', { login: 'alice@example.eu', password: 'wrong password!' })).status, 401);
  assert.equal((await call('/auth/login', { login: 1, password: PASSWORD })).status, 400);

  assert.equal((await call('/auth/email/verify/request', {}, (step2.json as LoginResult).token)).status, 202);
  const verify = messages.findLast((m) => m.type === 'verify-email')!;
  assert.equal(((await call('/auth/email/verify', { token: verify.token })).json as { emailVerified: boolean }).emailVerified, true);

  assert.equal((await call('/auth/password/forgot', { email: 'nobody@example.eu' })).status, 202);
  assert.equal((await call('/auth/password/forgot', { email: 'alice@example.eu' })).status, 202);
  await accounts.settled();
  const reset = messages.findLast((m) => m.type === 'reset-password')!;
  assert.equal((await call('/auth/password/reset', { token: reset.token, newPassword: 'brand new password' })).status, 204);
  assert.equal((await call('/auth/password/reset', { token: reset.token, newPassword: 'brand new password' })).status, 401);
  assert.equal((await call('/auth/mfa/totp/disable', { password: PASSWORD }, (step2.json as LoginResult).token)).status, 401, 'session revoked by reset');
  void user;
});

const ISSUER = 'https://id.example.eu/realms/main';
const CLIENT = 'pailstack-web';
const SECRET = 'client secret:with/specials';
const REDIRECT = 'https://app.example.eu/auth/oidc/callback';
const b64 = (v: unknown) => Buffer.from(JSON.stringify(v)).toString('base64url');

interface Pending {
  challenge: string;
  nonce: string;
  redirectUri: string;
}

async function idp(options: { s256?: boolean; endSession?: boolean } = {}) {
  const pair = (await webcrypto.subtle.generateKey({ name: 'ECDSA', namedCurve: 'P-256' }, true, ['sign', 'verify'])) as webcrypto.CryptoKeyPair;
  const jwk = { ...(await webcrypto.subtle.exportKey('jwk', pair.publicKey)), kid: 'k1', use: 'sig', alg: 'ES256' };
  const codes = new Map<string, Pending>();
  const state = {
    claims: {} as Record<string, unknown>,
    nonceOverride: undefined as string | undefined,
    atHashOverride: undefined as string | undefined,
    tokenStatus: 200,
    jwksDown: false,
    requests: [] as { auth: string | null; form: URLSearchParams }[],
  };
  const sign = async (payload: Record<string, unknown>) => {
    const input = `${b64({ alg: 'ES256', kid: 'k1', typ: 'JWT' })}.${b64(payload)}`;
    const sig = await webcrypto.subtle.sign({ name: 'ECDSA', hash: 'SHA-256' }, pair.privateKey, new TextEncoder().encode(input));
    return `${input}.${Buffer.from(sig).toString('base64url')}`;
  };
  const fetchMock = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = String(input);
    if (url === `${ISSUER}/.well-known/openid-configuration`) {
      return Response.json({
        issuer: ISSUER,
        jwks_uri: `${ISSUER}/certs`,
        authorization_endpoint: `${ISSUER}/auth`,
        token_endpoint: `${ISSUER}/token`,
        ...(options.endSession !== false && { end_session_endpoint: `${ISSUER}/logout` }),
        code_challenge_methods_supported: options.s256 === false ? ['plain'] : ['S256'],
      });
    }
    if (url === `${ISSUER}/certs`) return state.jwksDown ? new Response('down', { status: 503 }) : Response.json({ keys: [jwk] });
    if (url === `${ISSUER}/token`) {
      if (state.tokenStatus !== 200) return new Response('{}', { status: state.tokenStatus });
      const form = new URLSearchParams(String(init?.body));
      state.requests.push({ auth: new Headers(init?.headers).get('authorization'), form });
      const pending = codes.get(form.get('code') ?? '');
      codes.delete(form.get('code') ?? '');
      const pkce = createHash('sha256')
        .update(form.get('code_verifier') ?? '')
        .digest('base64url');
      if (!pending || pkce !== pending.challenge || form.get('redirect_uri') !== pending.redirectUri) {
        return Response.json({ error: 'invalid_grant' }, { status: 400 });
      }
      const accessToken = 'at-123';
      const digest = createHash('sha256').update(accessToken).digest();
      const now = Math.floor(Date.now() / 1000);
      const idToken = await sign({
        iss: ISSUER,
        sub: 'kc-user-1',
        aud: CLIENT,
        exp: now + 300,
        iat: now,
        nonce: state.nonceOverride ?? pending.nonce,
        at_hash: state.atHashOverride ?? digest.subarray(0, 16).toString('base64url'),
        email: 'alice@example.eu',
        email_verified: true,
        ...state.claims,
      });
      return Response.json({ access_token: accessToken, id_token: idToken, token_type: 'Bearer' });
    }
    return new Response('not found', { status: 404 });
  }) as typeof fetch;
  const authorize = (authorizationUrl: string) => {
    const url = new URL(authorizationUrl);
    assert.equal(url.origin + url.pathname, `${ISSUER}/auth`);
    assert.equal(url.searchParams.get('code_challenge_method'), 'S256');
    assert.equal(url.searchParams.get('response_type'), 'code');
    assert.equal(url.searchParams.get('client_id'), CLIENT);
    assert.match(url.searchParams.get('scope')!, /^openid( |$)/);
    const code = `code-${codes.size}-${Math.random()}`;
    codes.set(code, {
      challenge: url.searchParams.get('code_challenge')!,
      nonce: url.searchParams.get('nonce')!,
      redirectUri: url.searchParams.get('redirect_uri')!,
    });
    return new URLSearchParams({ code, state: url.searchParams.get('state')! });
  };
  return { fetch: fetchMock, authorize, state };
}

async function oidcSetup(options: Partial<OidcLoginOptions> = {}, provider?: Awaited<ReturnType<typeof idp>>) {
  const ctx = setup();
  const p = provider ?? (await idp());
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: CLIENT, fetch: p.fetch });
  const login = new OidcLogin({
    verifier,
    accounts: ctx.accounts,
    clientId: CLIENT,
    clientSecret: SECRET,
    redirectUri: REDIRECT,
    autoProvision: true,
    ...options,
  });
  return { ...ctx, idp: p, verifier, login };
}

test('oidc login: code + PKCE + state + nonce, auto-provisioning, identity reuse', async () => {
  const { login, idp: provider, accounts } = await oidcSetup();
  const start = await login.start({ returnTo: '/dashboard?tab=1' });
  const callback = provider.authorize(start.url);
  const result = await login.finish(callback, start.state, { ip: '192.0.2.1' });
  assert.equal(result.returnTo, '/dashboard?tab=1');
  assert.equal(result.user.email, 'alice@example.eu');
  assert.equal(result.user.emailVerified, true);
  assert.equal(result.linked, false);
  assert.ok(await accounts.authenticate(result.token));

  const [request] = provider.state.requests;
  assert.equal(request!.auth, `Basic ${Buffer.from(`${CLIENT}:${new URLSearchParams({ s: SECRET }).toString().slice(2)}`).toString('base64')}`);
  assert.equal(request!.form.get('grant_type'), 'authorization_code');
  assert.equal(request!.form.get('client_secret'), null, 'secret not in the body with basic auth');

  const again = await login.start();
  const second = await login.finish(provider.authorize(again.url), again.state);
  assert.equal(second.user.id, result.user.id);
  assert.equal(second.returnTo, '/');
  await assert.rejects(accounts.login({ login: 'alice@example.eu', password: '' }), AuthenticationError);
});

test('oidc login: state must match the cookie and is single-use; provider errors', async () => {
  const { login, idp: provider } = await oidcSetup();
  const start = await login.start();
  const callback = provider.authorize(start.url);
  await assert.rejects(login.finish(callback, undefined), AuthenticationError, 'no state cookie');
  const other = await login.start();
  await assert.rejects(login.finish(callback, other.state), AuthenticationError, 'cookie from another login');
  await login.finish(callback, start.state);
  await assert.rejects(login.finish(callback, start.state), AuthenticationError, 'replayed callback');
  const fresh = provider.authorize(start.url);
  await assert.rejects(login.finish(fresh, start.state), /expired or already used/);
  await assert.rejects(login.finish(new URLSearchParams({ error: 'access_denied', state: start.state }), start.state), /access_denied/);
  await assert.rejects(login.finish(new URLSearchParams({ state: other.state }), other.state), AuthenticationError, 'no code');
});

test('oidc login: nonce, at_hash, audience and azp are enforced', async () => {
  const run = async (mutate: (s: Awaited<ReturnType<typeof idp>>['state']) => void) => {
    const { login, idp: provider } = await oidcSetup();
    mutate(provider.state);
    const start = await login.start();
    return login.finish(provider.authorize(start.url), start.state).then(
      () => 'ok',
      (e: Error) => e.message,
    );
  };
  assert.equal(await run(() => {}), 'ok');
  assert.equal(await run((s) => (s.nonceOverride = 'other-nonce')), 'ID token nonce mismatch');
  assert.equal(await run((s) => (s.claims = { nonce: undefined })), 'ID token nonce mismatch');
  assert.equal(await run((s) => (s.atHashOverride = 'AAAAAAAAAAAAAAAAAAAAAA')), 'ID token at_hash mismatch');
  assert.equal(await run((s) => (s.claims = { aud: [CLIENT, 'other'], azp: 'other' })), 'ID token azp mismatch');
  assert.equal(await run((s) => (s.claims = { aud: [CLIENT, 'other'] })), 'ID token azp mismatch');
  assert.equal(await run((s) => (s.claims = { aud: [CLIENT, 'other'], azp: CLIENT })), 'ok');
  assert.equal(await run((s) => (s.claims = { aud: 'other' })), 'Invalid ID token');
  assert.equal(await run((s) => (s.claims = { exp: 1 })), 'Invalid ID token');
});

test('oidc login: PKCE verifier and redirect URI must match what the provider saw', async () => {
  const { login, idp: provider } = await oidcSetup();
  const start = await login.start();
  const callback = provider.authorize(start.url);
  const tampered = new URL(start.url);
  tampered.searchParams.set('code_challenge', createHash('sha256').update('attacker').digest('base64url'));
  const forged = provider.authorize(tampered.href);
  const forgedQuery = new URLSearchParams({ code: forged.get('code')!, state: start.state });
  await assert.rejects(login.finish(forgedQuery, start.state), /invalid_grant/);
  void callback;
});

test('oidc login: no account takeover by email; explicit linking; conflicts', async () => {
  const takeover = await oidcSetup();
  const local = await takeover.accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  let start = await takeover.login.start();
  await assert.rejects(takeover.login.finish(takeover.idp.authorize(start.url), start.state), /already exists/);

  const byEmail = await oidcSetup({ linkVerifiedEmail: true, autoProvision: false });
  const bob = await byEmail.accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  byEmail.idp.state.claims = { email_verified: false };
  start = await byEmail.login.start();
  await assert.rejects(byEmail.login.finish(byEmail.idp.authorize(start.url), start.state), /No account is linked/);
  // Verified by the provider, but the local account never proved control of the mailbox: anyone
  // could have pre-registered it (pre-hijacking), so it must not be handed the identity.
  byEmail.idp.state.claims = {};
  start = await byEmail.login.start();
  await assert.rejects(byEmail.login.finish(byEmail.idp.authorize(start.url), start.state), /already exists/);
  assert.equal(await byEmail.accounts.findByIdentity(ISSUER, 'kc-user-1'), null);
  await byEmail.accounts.users.update(bob.id, (u) => ({ ...u, emailVerifiedAt: '2026-12-21T00:00:00Z' }));
  start = await byEmail.login.start();
  assert.equal((await byEmail.login.finish(byEmail.idp.authorize(start.url), start.state)).user.id, bob.id);

  start = await takeover.login.start({ linkUserId: local.id });
  const linked = await takeover.login.finish(takeover.idp.authorize(start.url), start.state);
  assert.equal(linked.linked, true);
  assert.equal(linked.user.id, local.id);
  const other = await takeover.accounts.register({ email: 'carol@example.eu', password: PASSWORD });
  start = await takeover.login.start({ linkUserId: other.id });
  await assert.rejects(takeover.login.finish(takeover.idp.authorize(start.url), start.state), ConflictError);
  await assert.rejects(takeover.accounts.linkIdentity(other.id, ISSUER, 'kc-user-1'), ConflictError);
  assert.equal(await takeover.accounts.unlinkIdentity(local.id, ISSUER, 'kc-user-1'), true);

  const decided = await oidcSetup({ autoProvision: (claims) => (claims.email === 'alice@example.eu' ? { roles: ['staff'] } : false) });
  start = await decided.login.start();
  assert.deepEqual((await decided.login.finish(decided.idp.authorize(start.url), start.state)).user.roles, ['staff']);
});

test('oidc login: provider outages are 503, not 401; S256 required; logout URL', async () => {
  const { login, idp: provider } = await oidcSetup();
  let start = await login.start();
  provider.state.tokenStatus = 502;
  await assert.rejects(login.finish(provider.authorize(start.url), start.state), UnavailableError);
  provider.state.tokenStatus = 200;
  const logoutUrl = new URL((await login.logoutUrl({ postLogoutRedirectUri: 'https://app.example.eu/' }))!);
  assert.equal(logoutUrl.origin + logoutUrl.pathname, `${ISSUER}/logout`);
  assert.equal(logoutUrl.searchParams.get('client_id'), CLIENT);
  assert.equal(logoutUrl.searchParams.get('post_logout_redirect_uri'), 'https://app.example.eu/');

  const plain = await oidcSetup({}, await idp({ s256: false, endSession: false }));
  await assert.rejects(plain.login.start(), /PKCE/);
  assert.equal(await plain.login.logoutUrl(), undefined);

  const down = await oidcSetup();
  down.idp.state.jwksDown = true;
  start = await down.login.start();
  await assert.rejects(down.login.finish(down.idp.authorize(start.url), start.state), UnavailableError);

  const post = await oidcSetup({ tokenEndpointAuth: 'client_secret_post' });
  start = await post.login.start();
  await post.login.finish(post.idp.authorize(start.url), start.state);
  assert.equal(post.idp.state.requests[0]!.auth, null);
  assert.equal(post.idp.state.requests[0]!.form.get('client_secret'), SECRET);

  assert.throws(() => new OidcLogin({ verifier: down.verifier, accounts: down.accounts, clientId: 'not-the-audience', redirectUri: REDIRECT }), /audience/);
});

test('oidc routes: browser round trip with cookies, open-redirect guard, link and logout', async () => {
  const { login, idp: provider, accounts, db } = await oidcSetup();
  const ORIGIN = 'https://app.example.eu';
  const app = new App(db, { logger: silentLogger }).use(authenticate({ accounts, allowedOrigins: [ORIGIN] }));
  authRoutes(app, accounts);
  oidcRoutes(app, accounts, login, { postLogoutRedirectUri: `${ORIGIN}/` });
  const get = (path: string, cookie?: string) => app.fetch(new Request(`http://test${path}`, { headers: cookie ? { cookie } : {} }));
  const cookieValue = (response: Response, name: string) =>
    response.headers
      .getSetCookie()
      .find((c) => c.startsWith(`${name}=`))
      ?.split(';')[0];

  const begin = await get('/auth/oidc/login?returnTo=//evil.example/x');
  assert.equal(begin.status, 302);
  const stateCookie = cookieValue(begin, '__Host-pailstack_oidc')!;
  assert.match(begin.headers.get('set-cookie')!, /^__Host-pailstack_oidc=[\w-]{43}; Path=\/; Max-Age=\d+; HttpOnly; Secure; SameSite=Lax$/);
  const query = provider.authorize(begin.headers.get('location')!);

  assert.equal((await get(`/auth/oidc/callback?${query}`)).status, 401, 'callback without the state cookie');
  const begin2 = await get('/auth/oidc/login?returnTo=/settings');
  const query2 = provider.authorize(begin2.headers.get('location')!);
  const done = await get(`/auth/oidc/callback?${query2}`, cookieValue(begin2, '__Host-pailstack_oidc'));
  assert.equal(done.status, 303);
  assert.equal(done.headers.get('location'), '/settings');
  const session = cookieValue(done, '__Host-pailstack_session')!;
  assert.ok(done.headers.getSetCookie().some((c) => c.startsWith('__Host-pailstack_oidc=;') && c.includes('Max-Age=0')));
  const me = await (await get('/auth/me', session)).json();
  assert.equal((me as { email: string }).email, 'alice@example.eu');

  void stateCookie;
  const post = (path: string, headers: Record<string, string>) =>
    app.fetch(new Request(`http://test${path}`, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: '{}' }));
  assert.equal((await post('/auth/oidc/logout', { cookie: session })).status, 403, 'CSRF-checked');
  const out = await post('/auth/oidc/logout', { cookie: session, origin: ORIGIN });
  assert.equal(((await out.json()) as { logoutUrl: string }).logoutUrl.startsWith(`${ISSUER}/logout?`), true);
  assert.equal((await get('/auth/me', session)).status, 401);

  assert.equal(safeReturnPath('/a/b?c#d'), '/a/b?c#d');
  for (const bad of ['//evil', '/\\evil', 'https://evil', 'evil', '/a\nb', '', null]) assert.equal(safeReturnPath(bad), '/');
});

test('oidc middleware: unreachable JWKS gives 503 with Retry-After', async () => {
  const provider = await idp();
  provider.state.jwksDown = true;
  const oidc = new OidcVerifier({ issuer: ISSUER, audience: CLIENT, fetch: provider.fetch });
  const app = new App(new Database(new MemoryStore()), { logger: silentLogger }).use(authenticate({ oidc })).get('/x', () => 'ok');
  const token = `${b64({ alg: 'ES256', kid: 'k1' })}.${b64({ sub: 'x' })}.${Buffer.from('sig').toString('base64url')}`;
  const response = await app.fetch(new Request('http://test/x', { headers: { authorization: `Bearer ${token}` } }));
  assert.equal(response.status, 503);
  assert.equal(response.headers.get('retry-after'), '5');
  const again = await app.fetch(new Request('http://test/x', { headers: { authorization: `Bearer ${token}` } }));
  assert.equal(again.status, 503, 'still unavailable (not "invalid token") while the provider is down');
});

test('races: a write between the read and the conditional write cannot double-spend a code or token', async () => {
  // MFA: request A reads the user (2nd GET: inside the second-factor check), then B logs in
  // with the same code before A writes. A must then see the used step and fail.
  let mfaGet: ReturnType<typeof pauseGet> | undefined;
  const mfa = await enrolled({}, (store) => hooked(store, { get: (key) => mfaGet?.hook(key) }));
  const code = totp(mfa.seed, { time: nowSeconds() + 30 });
  const [a, b] = [await challenge(mfa.accounts), await challenge(mfa.accounts)];
  mfaGet = pauseGet((key) => key.includes('auth_users/d/'), 2);
  const first = mfa.accounts.completeMfa({ challenge: a, code }).then(
    () => 'ok',
    (e: Error) => e.constructor.name,
  );
  await mfaGet.paused;
  const second = await mfa.accounts.completeMfa({ challenge: b, code }).then(
    () => 'ok',
    (e: Error) => e.constructor.name,
  );
  mfaGet.release();
  assert.deepEqual([second, await first], ['ok', 'AuthenticationError']);

  // One-time token: A peeks, B consumes, A must not consume it again.
  // Cleanup deletes fail here, so the used record stays and only the conditional write stops A.
  let tokenGet: ReturnType<typeof pauseGet> | undefined;
  const ctx = setup({}, (store) =>
    hooked(store, {
      get: (key) => tokenGet?.hook(key),
      delete: (key) => {
        if (tokenGet && key.includes('auth_tokens/')) throw new Error('delete failed');
      },
    }),
  );
  await ctx.accounts.register({ email: 'bob@example.eu', password: PASSWORD });
  const token = ctx.messages[0]!.token;
  tokenGet = pauseGet((key) => key.includes('auth_tokens/d/'), 1);
  const slow = ctx.accounts.verifyEmail(token).then(
    () => 'ok',
    (e: Error) => e.constructor.name,
  );
  await tokenGet.paused;
  const fast = await ctx.accounts.verifyEmail(token).then(
    () => 'ok',
    (e: Error) => e.constructor.name,
  );
  tokenGet.release();
  assert.deepEqual([fast, await slow], ['ok', 'AuthenticationError']);
});

test('TOTP enrolment refuses to store seeds unencrypted unless explicitly allowed', async () => {
  const db = new Database(new MemoryStore(), { logger: silentLogger });
  const accounts = new Accounts(db, { scrypt: FAST });
  const user = await accounts.register({ email: 'nokey@example.com', password: 'correct horse battery' });
  await assert.rejects(accounts.beginTotp(user.id), /secretsKey/);
});
