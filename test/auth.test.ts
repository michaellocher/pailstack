import assert from 'node:assert/strict';
import { createHash, createHmac, webcrypto } from 'node:crypto';
import { test } from 'node:test';
import { Accounts, hashToken, type LoginInput, type LoginResult } from '../src/auth/accounts.ts';
import { authenticate, currentUser, requireRole, SESSION_COOKIE } from '../src/auth/middleware.ts';
import { claimList, type JwtAlgorithm, OidcVerifier, TokenError } from '../src/auth/oidc.ts';
import { hashPassword, needsRehash, verifyPassword } from '../src/auth/passwords.ts';
import { authRoutes } from '../src/auth/routes.ts';
import { Database } from '../src/db/database.ts';
import { AuthenticationError, ConflictError, ForbiddenError, RateLimitedError, UnavailableError, ValidationError } from '../src/errors.ts';
import { App } from '../src/http/app.ts';
import { MemoryLimiter } from '../src/http/ratelimit.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { intercept, sleep } from './helpers.ts';

const FAST = { ln: 10, r: 8, p: 1 };

/** HTTP status the app maps a domain error to. */
const statusOf = (e: unknown): number | unknown =>
  e instanceof AuthenticationError ? 401 : e instanceof ForbiddenError ? 403 : e instanceof RateLimitedError ? 429 : e instanceof UnavailableError ? 503 : e;

/** Password login that must yield a session (no MFA). */
async function signIn(accounts: Accounts, input: LoginInput): Promise<LoginResult> {
  const result = await accounts.login(input);
  assert.ok(!('mfaRequired' in result));
  return result;
}
const PASSWORD = 'correct horse battery';

test('passwords: PHC-encoded scrypt, verify, needsRehash', async () => {
  const hash = await hashPassword(PASSWORD, FAST);
  assert.match(hash, /^\$scrypt\$ln=10,r=8,p=1\$[\w-]{22}\$[\w-]{43}$/);
  assert.notEqual(hash, await hashPassword(PASSWORD, FAST), 'random salt');
  assert.equal(await verifyPassword(PASSWORD, hash), true);
  assert.equal(await verifyPassword(`${PASSWORD}!`, hash), false);
  assert.equal(await verifyPassword('Å', await hashPassword('Å', FAST)), true, 'NFKC normalisation');
  assert.equal(await verifyPassword(PASSWORD, 'garbage'), false);
  assert.equal(await verifyPassword(PASSWORD, hash.replace('ln=10', 'ln=40')), false, 'absurd params refused');
  assert.equal(await verifyPassword('x'.repeat(2000), hash), false);
  await assert.rejects(hashPassword('x'.repeat(2000), FAST), RangeError);
  await assert.rejects(hashPassword('x', { ln: 4, r: 8, p: 1 }), RangeError);
  assert.equal(needsRehash(hash, FAST), false);
  assert.equal(needsRehash(hash, { ...FAST, ln: 11 }), true);
  assert.equal(needsRehash(hash), true, 'default params are stronger');
  assert.equal(needsRehash('garbage'), true);
  const [, , params, salt, key] = hash.split('$');
  const forged = `$scrypt$${params}$${salt}$${createHash('sha256').update('x').digest('base64url')}`;
  assert.equal(await verifyPassword(PASSWORD, forged), false);
  assert.equal(key!.length, 43);
});

const setup = (options: ConstructorParameters<typeof Accounts>[1] = {}, store: ObjectStore = new MemoryStore()) => {
  const db = new Database(store, { logger: silentLogger });
  return { db, store, accounts: new Accounts(db, { scrypt: FAST, ...options }) };
};

test('accounts: register validates and enforces unique email and username', async () => {
  const { accounts } = setup();
  const user = await accounts.register({ email: ' Alice@Example.EU ', username: 'Alice', password: PASSWORD, roles: ['admin'] });
  assert.equal(user.email, 'alice@example.eu');
  assert.equal(user.username, 'alice');
  assert.ok(!('passwordHash' in user));
  await assert.rejects(accounts.register({ email: 'ALICE@example.eu', password: PASSWORD }), ConflictError);
  await assert.rejects(accounts.register({ email: 'b@example.eu', username: 'alice', password: PASSWORD }), ConflictError);
  await assert.rejects(accounts.register({ email: 'nope', password: PASSWORD }), ValidationError);
  await assert.rejects(accounts.register({ email: 'c@example.eu', password: 'short' }), ValidationError);
  await assert.rejects(accounts.register({ email: 'c@example.eu', username: 'a@b', password: PASSWORD }), ValidationError);
  await assert.rejects(accounts.register({ email: 'c@example.eu', password: 'x'.repeat(2000) }), ValidationError);
});

test('accounts: login by email or username; only sha256(token) is stored', async () => {
  const { accounts, store } = setup();
  await accounts.register({ email: 'alice@example.eu', username: 'alice', password: PASSWORD });
  const viaEmail = await signIn(accounts, { login: 'ALICE@example.eu', password: PASSWORD, ip: '192.0.2.1' });
  const viaName = await signIn(accounts, { login: 'alice', password: PASSWORD });
  assert.match(viaEmail.token, /^[\w-]{43}$/);
  assert.notEqual(viaEmail.token, viaName.token);
  assert.equal(viaEmail.session.id, hashToken(viaEmail.token));
  assert.equal(viaEmail.session.id, createHash('sha256').update(viaEmail.token).digest('hex'));

  for await (const object of listAll(store, {})) {
    const body = new TextDecoder().decode((await store.get(object.key))!.body);
    assert.ok(!object.key.includes(viaEmail.token) && !body.includes(viaEmail.token), `token leaked into ${object.key}`);
    assert.ok(!body.includes(PASSWORD), `password leaked into ${object.key}`);
  }
  const auth = await accounts.authenticate(viaEmail.token);
  assert.equal(auth?.user.email, 'alice@example.eu');
  assert.equal(await accounts.authenticate(viaEmail.session.id), null);
  assert.equal(await accounts.authenticate('x'.repeat(43)), null);
  assert.equal(await accounts.authenticate('not a token'), null);
});

test('accounts: the same generic 401 for wrong password, unknown and disabled accounts', async () => {
  const { accounts } = setup();
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const failure = async (login: string, password: string) => {
    const error = await signIn(accounts, { login, password }).then(
      () => null,
      (e: unknown) => e as Error,
    );
    return { status: statusOf(error), message: error?.message };
  };
  const expected = { status: 401, message: 'Invalid credentials' };
  assert.deepEqual(await failure('alice@example.eu', 'wrong password!'), expected);
  assert.deepEqual(await failure('bob@example.eu', PASSWORD), expected);
  assert.deepEqual(await failure('bob', PASSWORD), expected);
  await accounts.users.update(user.id, (u) => ({ ...u, disabled: true }));
  assert.deepEqual(await failure('alice@example.eu', PASSWORD), expected);
});

test('accounts: unknown accounts cost a full password hash (no timing oracle)', async () => {
  const { accounts } = setup({ scrypt: { ln: 15, r: 8, p: 1 } });
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  await signIn(accounts, { login: 'nobody@example.eu', password: 'x' }).catch(() => {});
  const time = async (login: string) => {
    const started = performance.now();
    await signIn(accounts, { login, password: 'wrong password!' }).catch(() => {});
    return performance.now() - started;
  };
  const known = await time('alice@example.eu');
  const unknown = await time('nobody@example.eu');
  assert.ok(unknown > known * 0.5, `unknown ${unknown.toFixed(1)} ms vs known ${known.toFixed(1)} ms`);
});

test('accounts: brute-force throttling per account (also unknown ones) and per address', async () => {
  const { accounts } = setup({
    limiters: {
      account: new MemoryLimiter({ capacity: 3, windowSeconds: 3600 }),
      address: new MemoryLimiter({ capacity: 5, windowSeconds: 3600 }),
    },
  });
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const attempt = (login: string, password: string, ip: string) => accounts.login({ login, password, ip }).then(() => 200, statusOf);

  assert.equal(await attempt('alice@example.eu', 'wrong password!', '192.0.2.1'), 401);
  assert.equal(await attempt('alice@example.eu', 'wrong password!', '192.0.2.1'), 401);
  assert.equal(await attempt('alice@example.eu', PASSWORD, '192.0.2.1'), 200);
  for (let i = 0; i < 3; i++) assert.equal(await attempt('alice@example.eu', 'wrong password!', `198.51.100.${i}`), 401);
  assert.equal(await attempt('alice@example.eu', PASSWORD, '198.51.100.99'), 429);
  for (let i = 0; i < 3; i++) assert.equal(await attempt('ghost@example.eu', 'x', `203.0.113.${i}`), 401);
  assert.equal(await attempt('ghost@example.eu', 'x', '203.0.113.50'), 429);
  const results = [];
  for (let i = 0; i < 6; i++) results.push(await attempt(`user${i}@example.eu`, 'x', '192.0.2.200'));
  assert.deepEqual(results, [401, 401, 401, 401, 401, 429]);
  const error = (await signIn(accounts, { login: 'x@example.eu', password: 'x', ip: '192.0.2.200' }).catch((e: unknown) => e)) as RateLimitedError;
  assert.ok(error.retryAfterSeconds >= 1);
});

test('accounts: idle and absolute expiry; renewal is throttled', async () => {
  let puts = 0;
  const store = intercept(new MemoryStore(), { put: (key) => void (key.includes('auth_sessions/d/') && puts++) });
  const { accounts } = setup({ idleSeconds: 0.3, absoluteSeconds: 60, renewAfterSeconds: 0.1 }, store);
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const { token } = await signIn(accounts, { login: 'alice@example.eu', password: PASSWORD });
  puts = 0;
  await accounts.authenticate(token);
  await accounts.authenticate(token);
  assert.equal(puts, 0, 'fresh session: no write per request');
  await sleep(150);
  const renewed = await accounts.authenticate(token);
  assert.equal(puts, 1, 'renewed once after renewAfterSeconds');
  await accounts.authenticate(token);
  assert.equal(puts, 1);
  await sleep(200);
  assert.ok(await accounts.authenticate(token));
  assert.ok(renewed);
  await sleep(350);
  assert.equal(await accounts.authenticate(token), null, 'idle timeout');
  assert.equal(await accounts.sessions.get(hashToken(token)), null, 'expired session removed');

  const short = setup({ idleSeconds: 60, absoluteSeconds: 0.2, renewAfterSeconds: 0 }).accounts;
  await short.register({ email: 'bob@example.eu', password: PASSWORD });
  const login = await signIn(short, { login: 'bob@example.eu', password: PASSWORD });
  const info = await short.authenticate(login.token);
  assert.ok(info!.session.expiresAt <= login.session.absoluteExpiresAt, 'renewal never extends beyond the absolute expiry');
  await sleep(250);
  assert.equal(await short.authenticate(login.token), null, 'absolute timeout despite activity');
});

test('accounts: logout, logout-all (even for sessions the index misses), purge', async () => {
  let hideSessions = false;
  const store = new MemoryStore();
  // A store whose session index listing comes back empty (simulating a missed index entry).
  const list: ObjectStore['list'] = async (options = {}) =>
    hideSessions && options.prefix?.includes('auth_sessions/i/') ? { objects: [], prefixes: [], nextToken: undefined } : store.list(options);
  const blind = new Proxy(store, {
    get: (target, prop) => (prop === 'list' ? list : (Reflect.get(target, prop) as (...a: unknown[]) => unknown).bind(target)),
  });
  const { accounts } = setup({}, blind);
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const a = await signIn(accounts, { login: 'alice@example.eu', password: PASSWORD });
  const b = await signIn(accounts, { login: 'alice@example.eu', password: PASSWORD });
  assert.equal(await accounts.logout(a.token), true);
  assert.equal(await accounts.logout(a.token), false);
  assert.equal(await accounts.logout('bogus'), false);
  assert.equal(await accounts.authenticate(a.token), null);
  assert.ok(await accounts.authenticate(b.token));

  hideSessions = true;
  await accounts.logoutAll(user.id);
  assert.ok(await accounts.sessions.get(b.session.id), 'session document survived (index miss)');
  assert.equal(await accounts.authenticate(b.token), null, 'but the epoch revokes it');
  hideSessions = false;

  const expiring = setup({ idleSeconds: 0.05 }).accounts;
  await expiring.register({ email: 'x@example.eu', password: PASSWORD });
  await signIn(expiring, { login: 'x@example.eu', password: PASSWORD });
  await signIn(expiring, { login: 'x@example.eu', password: PASSWORD });
  await sleep(80);
  assert.equal(await expiring.purgeExpiredSessions(), 2);
});

test('accounts: password change checks the current password and revokes other sessions', async () => {
  const { accounts } = setup();
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const other = await signIn(accounts, { login: 'alice@example.eu', password: PASSWORD });
  await assert.rejects(accounts.changePassword(user.id, 'wrong password!', 'a new long password'), ForbiddenError);
  await assert.rejects(accounts.changePassword(user.id, PASSWORD, 'short'), ValidationError);
  const fresh = await accounts.changePassword(user.id, PASSWORD, 'a new long password');
  assert.equal(await accounts.authenticate(other.token), null);
  assert.ok(await accounts.authenticate(fresh.token));
  await assert.rejects(accounts.login({ login: 'alice@example.eu', password: PASSWORD }), AuthenticationError);
  assert.ok(await signIn(accounts, { login: 'alice@example.eu', password: 'a new long password' }));
});

test('accounts: login upgrades hashes made with weaker parameters', async () => {
  const store = new MemoryStore();
  const old = setup({}, store).accounts;
  const user = await old.register({ email: 'alice@example.eu', password: PASSWORD });
  const stronger = setup({ scrypt: { ...FAST, ln: 11 } }, store).accounts;
  await signIn(stronger, { login: 'alice@example.eu', password: PASSWORD });
  const stored = await stronger.users.require(user.id);
  assert.match(stored.data.passwordHash, /^\$scrypt\$ln=11,/);
  assert.ok(await signIn(stronger, { login: 'alice@example.eu', password: PASSWORD }));
});

test('accounts: password change is throttled like login (no guessing oracle for stolen sessions)', async () => {
  const { accounts } = setup({
    limiters: {
      account: new MemoryLimiter({ capacity: 3, windowSeconds: 3600 }),
      address: new MemoryLimiter({ capacity: 100, windowSeconds: 3600 }),
    },
  });
  const user = await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  const change = (current: string, next = 'a new long password') =>
    accounts.changePassword(user.id, current, next, { ip: '192.0.2.1' }).then(() => 200, statusOf);
  assert.equal(await change('wrong password!'), 403);
  assert.equal(await change(PASSWORD, 'first new password'), 200, 'a success resets the budget');
  for (let i = 0; i < 3; i++) assert.equal(await change('wrong password!'), 403);
  assert.equal(await change('first new password'), 429, 'budget exhausted: even the right password is refused');
});

test('accounts: over-long or unindexable logins get the uniform 401, never 400', async () => {
  const { accounts } = setup();
  await accounts.register({ email: 'alice@example.eu', password: PASSWORD });
  for (const login of ['a'.repeat(300), `${'ä'.repeat(130)}@example.eu`, 'x'.repeat(5000)]) {
    const error = await accounts.login({ login, password: PASSWORD }).then(
      () => null,
      (e: unknown) => e as Error,
    );
    assert.equal(statusOf(error), 401, `login of length ${login.length}`);
    assert.equal(error?.message, 'Invalid credentials');
  }
});

test('accounts: the login rehash never overwrites a concurrent password change', async () => {
  const backend = new MemoryStore();
  const old = setup({}, backend).accounts;
  const user = await old.register({ email: 'alice@example.eu', password: PASSWORD });
  let racing = false;
  let raced = false;
  const store = intercept(backend, {
    put: async (key) => {
      // The rehash write of the user document: let a password reset land right before it.
      if (raced || racing || !key.endsWith(`/d/${user.id}.json`)) return;
      racing = true;
      await stronger.setPassword(user.id, 'reset after compromise');
      racing = false;
      raced = true;
    },
  });
  const stronger = setup({ scrypt: { ...FAST, ln: 11 } }, store).accounts;
  await signIn(stronger, { login: 'alice@example.eu', password: PASSWORD });
  assert.ok(raced, 'the reset ran inside the rehash window');
  await assert.rejects(stronger.login({ login: 'alice@example.eu', password: PASSWORD }), AuthenticationError);
  assert.ok(await signIn(stronger, { login: 'alice@example.eu', password: 'reset after compromise' }));
});

const ORIGIN = 'https://app.example.eu';

const appSetup = async (options: { registration?: boolean } = {}) => {
  const { accounts, db } = setup();
  await accounts.register({ email: 'admin@example.eu', password: PASSWORD, roles: ['admin'] });
  await accounts.register({ email: 'user@example.eu', password: PASSWORD });
  const app = new App(db, { logger: silentLogger })
    .use(authenticate({ accounts, allowedOrigins: [ORIGIN] }))
    .get('/admin', (ctx) => ({ admin: requireRole(ctx, 'admin').email }))
    .post('/things', (ctx) => ({ by: currentUser(ctx)?.email ?? null }));
  authRoutes(app, accounts, options);
  const call = (method: string, path: string, { body, headers = {} }: { body?: unknown; headers?: Record<string, string> } = {}) =>
    app.fetch(
      new Request(`http://test${path}`, {
        method,
        headers: { 'content-type': 'application/json', ...headers },
        body: body === undefined ? undefined : JSON.stringify(body),
      }),
      { remoteAddress: '192.0.2.10' },
    );
  const login = async (email: string, password = PASSWORD) => {
    const response = await call('POST', '/auth/login', { body: { login: email, password } });
    return { response, body: (await response.json()) as { token: string } };
  };
  return { app, call, login, accounts };
};

test('routes: login sets a hardened __Host- cookie; bearer and cookie both authenticate', async () => {
  const { call, login } = await appSetup();
  const { response, body } = await login('admin@example.eu');
  assert.equal(response.status, 200);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  const cookie = response.headers.get('set-cookie')!;
  assert.match(cookie, new RegExp(`^${SESSION_COOKIE}=${body.token}; Path=/; Max-Age=\\d+; HttpOnly; Secure; SameSite=Lax$`));
  assert.ok(SESSION_COOKIE.startsWith('__Host-'));

  const me = await call('GET', '/auth/me', { headers: { authorization: `Bearer ${body.token}` } });
  const profile = (await me.json()) as { id: string };
  assert.deepEqual(profile, { id: profile.id, email: 'admin@example.eu', roles: ['admin'], via: 'session' });
  assert.match(profile.id, /^[0-9A-Z]{26}$/);
  const viaCookie = await call('GET', '/admin', { headers: { cookie: `other=1; ${SESSION_COOKIE}=${body.token}` } });
  assert.deepEqual(await viaCookie.json(), { admin: 'admin@example.eu' });

  const anonymous = await call('GET', '/auth/me');
  assert.equal(anonymous.status, 401);
  assert.match(anonymous.headers.get('www-authenticate')!, /^Bearer/);
  const invalid = await call('GET', '/auth/me', { headers: { authorization: 'Bearer nope' } });
  assert.equal(invalid.status, 401);
  assert.match(invalid.headers.get('www-authenticate')!, /error="invalid_token"/);
  assert.equal((await call('GET', '/auth/me', { headers: { authorization: 'Basic abc' } })).status, 401);
  assert.equal((await call('GET', '/auth/me', { headers: { cookie: `${SESSION_COOKIE}=stale` } })).status, 401);
});

test('routes: role checks give 403, wrong credentials 401', async () => {
  const { call, login } = await appSetup();
  const { body } = await login('user@example.eu');
  assert.equal((await call('GET', '/admin', { headers: { authorization: `Bearer ${body.token}` } })).status, 403);
  assert.equal((await call('GET', '/admin')).status, 401);
  assert.equal((await login('user@example.eu', 'wrong password!')).response.status, 401);
  assert.equal((await call('POST', '/auth/login', { body: [1] })).status, 400);
});

test('routes: CSRF - cookie-authenticated unsafe requests need an allowed Origin', async () => {
  const { call, login } = await appSetup();
  const { body } = await login('user@example.eu');
  const cookie = `${SESSION_COOKIE}=${body.token}`;
  assert.equal((await call('POST', '/things', { body: {}, headers: { cookie } })).status, 403, 'no Origin');
  assert.equal((await call('POST', '/things', { body: {}, headers: { cookie, origin: 'https://evil.example' } })).status, 403);
  assert.equal((await call('POST', '/things', { body: {}, headers: { cookie, origin: 'null' } })).status, 403);
  assert.equal((await call('POST', '/things', { body: {}, headers: { cookie, 'sec-fetch-site': 'cross-site' } })).status, 403);
  const allowed = await call('POST', '/things', { body: {}, headers: { cookie, origin: ORIGIN } });
  assert.deepEqual(await allowed.json(), { by: 'user@example.eu' });
  const sameOrigin = await call('POST', '/things', { body: {}, headers: { cookie, 'sec-fetch-site': 'same-origin' } });
  assert.equal(sameOrigin.status, 200);
  assert.equal((await call('GET', '/auth/me', { headers: { cookie } })).status, 200, 'safe methods need no Origin');
  const bearer = await call('POST', '/things', { body: {}, headers: { authorization: `Bearer ${body.token}` } });
  assert.deepEqual(await bearer.json(), { by: 'user@example.eu' }, 'bearer tokens are not CSRF-able');
});

test('routes: CSRF - same-origin requests pass without configuration, cross-origin ones do not', async () => {
  const { accounts, db } = setup();
  await accounts.register({ email: 'user@example.eu', password: PASSWORD });
  const app = new App(db, { logger: silentLogger }).use(authenticate({ accounts })).post('/things', (ctx) => ({ by: currentUser(ctx)?.email ?? null }));
  const { token } = await signIn(accounts, { login: 'user@example.eu', password: PASSWORD });
  const post = (headers: Record<string, string>) =>
    app.fetch(new Request('http://localhost/things', { method: 'POST', headers: { cookie: `${SESSION_COOKIE}=${token}`, ...headers } })).then((r) => r.status);
  assert.equal(await post({ 'sec-fetch-site': 'same-origin', origin: 'https://app.example.eu', host: 'app.example.eu' }), 200);
  assert.equal(
    await post({ 'sec-fetch-site': 'cross-site', origin: 'https://app.example.eu', host: 'app.example.eu' }),
    403,
    'metadata wins over a matching Origin',
  );
  assert.equal(await post({ 'sec-fetch-site': 'same-site', origin: 'https://sub.example.eu', host: 'app.example.eu' }), 403);
  assert.equal(await post({ origin: 'https://app.example.eu', host: 'app.example.eu' }), 200);
  assert.equal(await post({ origin: 'https://app.example.eu:8443', host: 'app.example.eu:8443' }), 200);
  assert.equal(await post({ origin: 'https://evil.example', host: 'app.example.eu' }), 403);
  assert.equal(await post({ origin: 'https://app.example.eu.evil.example', host: 'app.example.eu' }), 403);
  assert.equal(await post({ origin: 'https://app.example.eu:8443', host: 'app.example.eu' }), 403, 'port is part of the origin');
  assert.equal(await post({ origin: 'null', host: 'app.example.eu' }), 403);
  assert.equal(await post({ host: 'app.example.eu' }), 403, 'neither Origin nor Fetch Metadata');
  assert.equal(await post({ origin: 'https://app.example.eu' }), 403, 'no Host to compare with');
});

test('routes: register only when enabled; logout, logout-all, password change', async () => {
  const closed = await appSetup();
  assert.equal((await closed.call('POST', '/auth/register', { body: { email: 'n@example.eu', password: PASSWORD } })).status, 404);

  const { call, login } = await appSetup({ registration: true });
  const created = await call('POST', '/auth/register', { body: { email: 'new@example.eu', password: PASSWORD, username: 'neo' } });
  assert.equal(created.status, 201);
  assert.ok(!('passwordHash' in ((await created.json()) as object)));
  assert.equal((await call('POST', '/auth/register', { body: { email: 'new@example.eu', password: PASSWORD } })).status, 409);

  const auth = (token: string) => ({ authorization: `Bearer ${token}` });
  const first = (await login('neo')).body.token;
  const second = (await login('new@example.eu')).body.token;
  const out = await call('POST', '/auth/logout', { headers: auth(first) });
  assert.equal(out.status, 204);
  assert.match(out.headers.get('set-cookie')!, /Max-Age=0/);
  assert.equal((await call('GET', '/auth/me', { headers: auth(first) })).status, 401);

  const changed = await call('POST', '/auth/password', { headers: auth(second), body: { currentPassword: PASSWORD, newPassword: 'another long secret' } });
  assert.equal(changed.status, 200);
  const third = ((await changed.json()) as { token: string }).token;
  assert.equal((await call('GET', '/auth/me', { headers: auth(second) })).status, 401);
  assert.equal((await call('POST', '/auth/logout-all', { headers: auth(third) })).status, 204);
  assert.equal((await call('GET', '/auth/me', { headers: auth(third) })).status, 401);
  assert.equal((await call('POST', '/auth/logout')).status, 401);
});

const ISSUER = 'https://id.example.eu/realms/main';
const AUDIENCE = 'pailstack-api';
const b64 = (value: unknown) => Buffer.from(typeof value === 'string' ? value : JSON.stringify(value)).toString('base64url');
const now = () => Math.floor(Date.now() / 1000);

interface Signer {
  alg: JwtAlgorithm;
  kid: string;
  jwk: webcrypto.JsonWebKey;
  sign(header: Record<string, unknown>, payload: Record<string, unknown>): Promise<string>;
}

const PARAMS: Partial<
  Record<
    JwtAlgorithm,
    {
      gen: webcrypto.RsaHashedKeyGenParams | webcrypto.EcKeyGenParams | webcrypto.Algorithm;
      sign: webcrypto.Algorithm | webcrypto.RsaPssParams | webcrypto.EcdsaParams;
    }
  >
> = {
  RS256: {
    gen: { name: 'RSASSA-PKCS1-v1_5', modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: 'SHA-256' },
    sign: { name: 'RSASSA-PKCS1-v1_5' },
  },
  PS256: {
    gen: { name: 'RSA-PSS', modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: 'SHA-256' },
    sign: { name: 'RSA-PSS', saltLength: 32 } as webcrypto.RsaPssParams,
  },
  ES256: { gen: { name: 'ECDSA', namedCurve: 'P-256' }, sign: { name: 'ECDSA', hash: 'SHA-256' } as webcrypto.EcdsaParams },
  EdDSA: { gen: { name: 'Ed25519' }, sign: { name: 'Ed25519' } },
};

async function signer(alg: JwtAlgorithm, kid = `${alg}-1`): Promise<Signer> {
  const { gen, sign } = PARAMS[alg]!;
  const pair = (await webcrypto.subtle.generateKey(gen as webcrypto.EcKeyGenParams, true, ['sign', 'verify'])) as webcrypto.CryptoKeyPair;
  const jwk = { ...(await webcrypto.subtle.exportKey('jwk', pair.publicKey)), kid, use: 'sig' };
  return {
    alg,
    kid,
    jwk,
    async sign(header, payload) {
      const input = `${b64({ alg, kid, typ: 'JWT', ...header })}.${b64(payload)}`;
      const signature = await webcrypto.subtle.sign(sign, pair.privateKey, new TextEncoder().encode(input));
      return `${input}.${Buffer.from(signature).toString('base64url')}`;
    },
  };
}

const claims = (extra: Record<string, unknown> = {}) => ({ iss: ISSUER, sub: 'user-1', aud: AUDIENCE, exp: now() + 300, iat: now(), ...extra });

function provider(keys: webcrypto.JsonWebKey[]) {
  const calls: string[] = [];
  const state = { keys, issuer: ISSUER };
  const fetchMock = (async (input: string | URL | Request) => {
    const url = String(input);
    calls.push(url);
    if (url === `${ISSUER}/.well-known/openid-configuration`) return Response.json({ issuer: state.issuer, jwks_uri: `${ISSUER}/certs` });
    if (url === `${ISSUER}/certs`) return Response.json({ keys: state.keys });
    return new Response('not found', { status: 404 });
  }) as typeof fetch;
  return { calls, state, fetch: fetchMock };
}

test('oidc: verifies RS256, PS256, ES256 and EdDSA tokens via discovery + JWKS', async () => {
  const signers = await Promise.all((['RS256', 'PS256', 'ES256', 'EdDSA'] as const).map((alg) => signer(alg)));
  const idp = provider(signers.map((s) => s.jwk));
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch: idp.fetch });
  for (const s of signers) {
    const verified = await verifier.verify(await s.sign({}, claims({ email: 'a@example.eu' })));
    assert.equal(verified.sub, 'user-1', s.alg);
  }
  assert.deepEqual(idp.calls, [`${ISSUER}/.well-known/openid-configuration`, `${ISSUER}/certs`], 'keys are cached');
});

test('oidc: rejects alg none, HMAC (key confusion), disallowed algorithms and tampering', async () => {
  const rs = await signer('RS256');
  const idp = provider([rs.jwk]);
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch: idp.fetch, algorithms: ['RS256'] });
  const reject = (token: string, message: RegExp) => assert.rejects(verifier.verify(token), (e: unknown) => e instanceof TokenError && message.test(e.message));

  await reject(`${b64({ alg: 'none', kid: rs.kid })}.${b64(claims())}.`, /Algorithm not allowed/);
  await reject(`${b64({ alg: 'NONE', kid: rs.kid })}.${b64(claims())}.`, /Algorithm not allowed/);
  // Classic confusion: HS256 "signed" with the public key's bytes as the HMAC secret.
  const input = `${b64({ alg: 'HS256', kid: rs.kid })}.${b64(claims())}`;
  const mac = createHmac('sha256', JSON.stringify(rs.jwk)).update(input).digest('base64url');
  await reject(`${input}.${mac}`, /Algorithm not allowed/);
  const es = await signer('ES256');
  await reject(await es.sign({}, claims()), /Algorithm not allowed/);

  const good = await rs.sign({}, claims());
  const [h, , s] = good.split('.');
  await reject(`${h}.${b64(claims({ sub: 'admin' }))}.${s}`, /Invalid signature/);
  await reject(`${h}.${b64(claims())}`, /Malformed/);
  await reject('a.b.c.d', /Malformed/);
  await reject(`${b64('[1]')}.${b64(claims())}.x`, /Malformed/);
  await reject(await rs.sign({ crit: ['exp'] }, claims()), /critical/);
  await reject(await rs.sign({ kid: 'unknown' }, claims()), /No matching signing key/);
  assert.equal((await verifier.verify(good)).sub, 'user-1');

  const pinned = await signer('RS256', 'pinned');
  const verifier2 = new OidcVerifier({
    issuer: ISSUER,
    audience: AUDIENCE,
    fetch: provider([{ ...pinned.jwk, alg: 'PS256' }]).fetch,
  });
  await assert.rejects(verifier2.verify(await pinned.sign({}, claims())), /No matching signing key/);
  assert.throws(() => new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, algorithms: ['HS256' as JwtAlgorithm] }), /Unsupported/);
});

test('oidc: checks iss, aud, exp, nbf, iat with leeway', async () => {
  const rs = await signer('ES256');
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: [AUDIENCE, 'other'], fetch: provider([rs.jwk]).fetch, leewaySeconds: 30, maxAgeSeconds: 3600 });
  const check = async (extra: Record<string, unknown>) =>
    verifier.verify(await rs.sign({}, claims(extra))).then(
      () => 'ok',
      (e: Error) => e.message,
    );

  assert.equal(await check({}), 'ok');
  assert.equal(await check({ aud: ['x', 'other'] }), 'ok');
  assert.equal(await check({ aud: 'x' }), 'Wrong audience');
  assert.equal(await check({ aud: ['x'] }), 'Wrong audience');
  assert.equal(await check({ aud: undefined }), 'Wrong audience');
  assert.equal(await check({ iss: `${ISSUER}/` }), 'Wrong issuer');
  assert.equal(await check({ sub: '' }), 'Missing "sub"');
  assert.equal(await check({ exp: now() - 10 }), 'ok', 'within leeway');
  assert.equal(await check({ exp: now() - 31 }), 'Token expired');
  assert.equal(await check({ exp: undefined }), 'Missing or invalid "exp"');
  assert.equal(await check({ exp: '9999999999' }), 'Missing or invalid "exp"');
  assert.equal(await check({ nbf: now() + 10 }), 'ok');
  assert.equal(await check({ nbf: now() + 60 }), 'Token not yet valid');
  assert.equal(await check({ iat: now() + 60 }), 'Token issued in the future');
  assert.equal(await check({ iat: now() - 7200 }), 'Token too old');
  assert.equal(await check({ iat: undefined }), 'Missing or invalid "iat"', 'maxAge requires iat');
});

test('oidc: key rotation refetches the JWKS, but at most once per minRefetchSeconds', async () => {
  const old = await signer('RS256', 'old');
  const rotated = await signer('RS256', 'new');
  const idp = provider([old.jwk]);
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch: idp.fetch, minRefetchSeconds: 0.2 });
  await verifier.verify(await old.sign({}, claims()));
  assert.equal(idp.calls.length, 2);
  idp.state.keys = [old.jwk, rotated.jwk];
  await sleep(250);
  assert.equal((await verifier.verify(await rotated.sign({}, claims()))).sub, 'user-1');
  assert.equal(idp.calls.length, 3, 'one JWKS refetch, discovery cached');
  const forged = await signer('RS256', 'forged');
  for (let i = 0; i < 5; i++) await assert.rejects(verifier.verify(await forged.sign({ kid: `r${i}` }, claims())));
  assert.equal(idp.calls.length, 3);
});

test('oidc: discovery issuer mismatch, https only, kid-less tokens need an unambiguous key', async () => {
  const rs = await signer('RS256');
  const idp = provider([rs.jwk]);
  idp.state.issuer = 'https://evil.example';
  const verifier = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch: idp.fetch });
  await assert.rejects(verifier.verify(await rs.sign({}, claims())), UnavailableError);
  assert.throws(() => new OidcVerifier({ issuer: 'http://id.example.eu', audience: AUDIENCE }), /https/);
  assert.ok(new OidcVerifier({ issuer: 'http://localhost:8080', audience: AUDIENCE, allowHttp: true }));
  assert.throws(() => new OidcVerifier({ issuer: ISSUER, audience: [] }), /audience/);

  const second = await signer('RS256', 'two');
  const direct = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, jwksUri: `${ISSUER}/certs`, fetch: provider([rs.jwk, second.jwk]).fetch });
  await assert.rejects(direct.verify(await rs.sign({ kid: undefined }, claims())), /No matching signing key/);
  const single = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, jwksUri: `${ISSUER}/certs`, fetch: provider([rs.jwk]).fetch });
  assert.equal((await single.verify(await rs.sign({ kid: undefined }, claims()))).sub, 'user-1');
});

test('oidc middleware: JWT bearer sets the user with roles from a nested claim', async () => {
  const rs = await signer('RS256');
  const oidc = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch: provider([rs.jwk]).fetch });
  const app = new App(new Database(new MemoryStore()), { logger: silentLogger })
    .use(authenticate({ oidc, rolesClaim: 'realm_access.roles' }))
    .get('/admin', (ctx) => ({ user: requireRole(ctx, 'admin').id, via: currentUser(ctx)?.via }));
  const call = (token?: string) => app.fetch(new Request('http://test/admin', { headers: token ? { authorization: `Bearer ${token}` } : {} }));

  const admin = await rs.sign({}, claims({ realm_access: { roles: ['admin'] } }));
  assert.deepEqual(await (await call(admin)).json(), { user: 'user-1', via: 'oidc' });
  assert.equal((await call(await rs.sign({}, claims()))).status, 403);
  assert.equal((await call(await rs.sign({}, claims({ exp: now() - 3600 })))).status, 401);
  assert.equal((await call()).status, 401);
  assert.throws(() => authenticate({}));
  assert.deepEqual(claimList({ scope: 'a b' }, 'scope'), ['a', 'b']);
  assert.deepEqual(claimList({ a: { b: ['x', 1] } }, 'a.b'), ['x']);
  assert.deepEqual(claimList({ a: 1 }, 'a.constructor'), []);
});

test('oidc: typ is compared without the optional application/ prefix; absent typ needs an explicit opt-in', async () => {
  const rs = await signer('RS256');
  const fetch = provider([rs.jwk]).fetch;
  const strict = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch, types: ['at+jwt'] });
  assert.equal((await strict.verify(await rs.sign({ typ: 'at+jwt' }, claims()))).sub, 'user-1');
  assert.equal((await strict.verify(await rs.sign({ typ: 'application/at+jwt' }, claims()))).sub, 'user-1');
  assert.equal((await strict.verify(await rs.sign({ typ: 'Application/AT+JWT' }, claims()))).sub, 'user-1');
  await assert.rejects(strict.verify(await rs.sign({ typ: 'JWT' }, claims())), /Unexpected token type/);
  await assert.rejects(strict.verify(await rs.sign({ typ: undefined }, claims())), /Unexpected token type/);
  await assert.rejects(strict.verify(await rs.sign({ typ: 'undefined' }, claims())), /Unexpected token type/);
  const prefixed = new OidcVerifier({ issuer: ISSUER, audience: AUDIENCE, fetch, types: ['application/at+jwt', ''] });
  assert.equal((await prefixed.verify(await rs.sign({ typ: 'at+jwt' }, claims()))).sub, 'user-1');
  assert.equal((await prefixed.verify(await rs.sign({ typ: undefined }, claims()))).sub, 'user-1');
});
