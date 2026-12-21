import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { suite, type TestContext, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { ConflictError, PreconditionFailedError, StorageError } from '../src/errors.ts';
import { silentLogger } from '../src/logger.ts';
import { MAX_RETRY_AFTER_MS, retryAfter, type S3Options, S3Store } from '../src/s3/client.ts';
import { cached, fromContainerEndpoint, fromFiles, fromWebIdentity } from '../src/s3/credentials.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll, type PutOptions, REQUEST_VALIDITY_SECONDS } from '../src/storage/types.ts';
import { Clock } from '../src/time.ts';
import { clockedUsers, intercept } from './helpers.ts';

const base: S3Options = {
  endpoint: 'http://s3.test',
  region: 'eu-central-1',
  bucket: 'b',
  credentials: { accessKeyId: 'AK', secretAccessKey: 'SK' },
  maxRetries: 3,
  timeoutMs: 1000,
};

type Reply = Response | Error | ((signal: AbortSignal) => Promise<Response>);

/** Each fetch consumes the next scripted reply; Errors are thrown like network failures. */
function script(t: TestContext, replies: Reply[]) {
  const requests: { method: string; headers: Headers; url: string }[] = [];
  t.mock.method(globalThis, 'fetch', async (url: string, init: RequestInit = {}) => {
    requests.push({ method: init.method ?? 'GET', headers: new Headers(init.headers), url });
    const reply = replies.shift();
    if (!reply) throw new Error('unexpected request');
    if (reply instanceof Error) throw reply;
    if (typeof reply === 'function') return reply(init.signal!);
    return reply;
  });
  return requests;
}

const xml = (status: number, code: string, headers: Record<string, string> = {}) => new Response(`<Error><Code>${code}</Code></Error>`, { status, headers });

suite('S3Store retries', () => {
  test('retries throttling and 5xx, then succeeds; reports each retry', async (t) => {
    script(t, [xml(503, 'SlowDown', { 'retry-after': '0' }), xml(500, 'InternalError'), new Response('ok', { headers: { etag: '"e"' } })]);
    const retries: string[] = [];
    const s3 = new S3Store({ ...base, onRetry: (e) => retries.push(`${e.attempt}:${e.reason}`) });
    assert.equal(new TextDecoder().decode((await s3.get('k'))?.body), 'ok');
    assert.deepEqual(retries, ['1:503 SlowDown', '2:500 InternalError']);
  });

  test('gives up after maxRetries with the last S3 error', async (t) => {
    script(t, [xml(500, 'InternalError'), xml(500, 'InternalError')]);
    await assert.rejects(new S3Store({ ...base, maxRetries: 1 }).get('k'), (e) => e instanceof StorageError && e.status === 500);
  });

  test('network errors are retried; exhausted retries become StorageError(0, NetworkError)', async (t) => {
    script(t, [new TypeError('fetch failed'), new Response('ok'), new TypeError('fetch failed'), new TypeError('fetch failed')]);
    const s3 = new S3Store({ ...base, maxRetries: 1 });
    assert.ok(await s3.get('k'));
    await assert.rejects(s3.get('k'), (e) => e instanceof StorageError && e.status === 0 && e.code === 'NetworkError' && /fetch failed/.test(e.message));
  });

  test('each attempt times out', async (t) => {
    const hang = (signal: AbortSignal) => new Promise<Response>((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)));
    script(t, [hang, hang]);
    await assert.rejects(
      new S3Store({ ...base, maxRetries: 1, timeoutMs: 20 }).get('k'),
      (e) => e instanceof StorageError && /timed out after 20 ms/.test(e.message),
    );
  });

  test('4xx errors are not retried', async (t) => {
    const requests = script(t, [xml(403, 'AccessDenied')]);
    await assert.rejects(new S3Store(base).get('k'), (e) => e instanceof StorageError && e.code === 'AccessDenied');
    assert.equal(requests.length, 1);
  });

  test('clock skew is learned from the Date header and the request re-signed', async (t) => {
    const serverTime = new Date(Date.now() + 3_600_000);
    const requests = script(t, [xml(403, 'RequestTimeTooSkewed', { date: serverTime.toUTCString() }), new Response('ok')]);
    const s3 = new S3Store({ ...base, clock: new Clock() }); // its own clock: the default one is process-wide
    assert.ok(await s3.get('k'));
    assert.ok(Math.abs(s3.clockOffsetMs - 3_600_000) < 2000, String(s3.clockOffsetMs));
    const signedAt = requests[1]!.headers.get('x-amz-date')!;
    assert.equal(signedAt.slice(0, 11), serverTime.toISOString().replaceAll(/[-:]/g, '').slice(0, 11));
    const url = new URL(await s3.presign('GET', 'k'));
    assert.equal(url.searchParams.get('X-Amz-Date')?.slice(0, 11), signedAt.slice(0, 11));
  });

  test('skew error without a usable Date header is reported, not looped', async (t) => {
    script(t, [xml(403, 'RequestTimeTooSkewed')]);
    await assert.rejects(new S3Store(base).get('k'), (e) => e instanceof StorageError && e.code === 'RequestTimeTooSkewed');
  });

  test('streaming GET: skew error without a Date header is a StorageError, not a TypeError', async (t) => {
    script(t, [xml(403, 'RequestTimeTooSkewed')]);
    await assert.rejects(new S3Store(base).getStream('k'), (e) => e instanceof StorageError && e.code === 'RequestTimeTooSkewed');
  });
});

suite('ambiguous conditional writes', () => {
  test('a lost response followed by 412 is resolved by reading the object back', async (t) => {
    const requests = script(t, [new TypeError('socket hang up'), xml(412, 'PreconditionFailed'), new Response('payload', { headers: { etag: '"mine"' } })]);
    assert.deepEqual(await new S3Store(base).put('k', 'payload', { ifNoneMatch: '*' }), { etag: '"mine"' });
    assert.deepEqual(
      requests.map((r) => r.method),
      ['PUT', 'PUT', 'GET'],
    );
  });

  test('... and stays a conflict when someone else wrote different bytes', async (t) => {
    script(t, [xml(503, 'SlowDown', { 'retry-after': '0' }), xml(412, 'PreconditionFailed'), new Response('theirs')]);
    await assert.rejects(new S3Store(base).put('k', 'payload', { ifMatch: '"e"' }), PreconditionFailedError);
  });

  test('... or when the object is gone (If-Match answered with 404)', async (t) => {
    script(t, [new TypeError('reset'), xml(404, 'NoSuchKey'), xml(404, 'NoSuchKey')]);
    await assert.rejects(new S3Store(base).put('k', 'payload', { ifMatch: '"e"' }), PreconditionFailedError);
  });

  test('an unambiguous 412 needs no read-back', async (t) => {
    const requests = script(t, [xml(412, 'PreconditionFailed')]);
    await assert.rejects(new S3Store(base).put('k', 'x', { ifNoneMatch: '*' }), PreconditionFailedError);
    assert.equal(requests.length, 1);
  });
});

suite('streaming GET', () => {
  test('streams the body, maps 404 and errors', async (t) => {
    script(t, [new Response('streamed', { headers: { 'content-length': '8', etag: '"s"' } }), xml(404, 'NoSuchKey'), xml(403, 'AccessDenied')]);
    const s3 = new S3Store({ ...base, maxRetries: 0 });
    const obj = await s3.getStream('k');
    assert.equal(obj?.size, 8);
    assert.equal(await new Response(obj?.body).text(), 'streamed');
    assert.equal(await s3.getStream('missing'), null);
    await assert.rejects(s3.getStream('denied'), (e) => e instanceof StorageError && e.code === 'AccessDenied');
  });

  test('retries before the first byte', async (t) => {
    script(t, [xml(503, 'SlowDown', { 'retry-after': '0' }), new Response('ok')]);
    assert.equal(await new Response((await new S3Store(base).getStream('k'))?.body).text(), 'ok');
  });
});

suite('credential providers', () => {
  test('a provider is used for signing and presigning', async (t) => {
    const requests = script(t, [new Response('ok')]);
    let calls = 0;
    const s3 = new S3Store({
      ...base,
      credentials: async () => {
        calls++;
        return { accessKeyId: 'DYN', secretAccessKey: 's', sessionToken: 'tok' };
      },
    });
    await s3.get('k');
    assert.match(requests[0]!.headers.get('authorization')!, /Credential=DYN\//);
    assert.equal(requests[0]!.headers.get('x-amz-security-token'), 'tok');
    assert.match(await s3.presign('GET', 'k'), /X-Amz-Credential=DYN/);
    assert.equal(calls, 2);
  });

  test('cached() refreshes ahead of expiry and shares concurrent refreshes', async () => {
    let n = 0;
    const soon = Temporal.Now.instant().add({ seconds: 60 }).toString();
    const later = Temporal.Now.instant().add({ hours: 1 }).toString();
    const provider = cached(async () => ({ accessKeyId: `K${++n}`, secretAccessKey: 's', expiresAt: n === 1 ? soon : later }), { refreshBeforeSeconds: 300 });
    const [a, b] = await Promise.all([provider(), provider()]);
    assert.equal(a.accessKeyId, 'K1');
    assert.equal(b, a);
    assert.equal((await provider()).accessKeyId, 'K2', 'expires within 5 min: refreshed');
    assert.equal((await provider()).accessKeyId, 'K2', 'fresh: cached');
  });

  test('cached() retries after a failed refresh', async () => {
    let n = 0;
    const provider = cached(async () => {
      if (++n === 1) throw new Error('down');
      return { accessKeyId: 'ok', secretAccessKey: 's' };
    });
    await assert.rejects(provider(), /down/);
    assert.equal((await provider()).accessKeyId, 'ok');
  });

  test('fromFiles reads mounted secrets and picks up rotation after the TTL', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'pailstack-creds-'));
    t.after(() => rm(dir, { recursive: true }));
    const [id, secret, token] = ['id', 'secret', 'token'].map((f) => join(dir, f)) as [string, string, string];
    await Promise.all([writeFile(id, 'AK1\n'), writeFile(secret, 'SK1\n'), writeFile(token, 'T1')]);
    const provider = fromFiles({ accessKeyId: id, secretAccessKey: secret, sessionToken: token }, { ttlSeconds: 0.05 });
    assert.deepEqual(await provider(), { accessKeyId: 'AK1', secretAccessKey: 'SK1', sessionToken: 'T1' });
    await writeFile(id, 'AK2');
    assert.equal((await provider()).accessKeyId, 'AK1');
    await new Promise((r) => setTimeout(r, 80));
    assert.equal((await provider()).accessKeyId, 'AK2');
  });

  test('fromContainerEndpoint (ECS task role, EKS Pod Identity)', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'pailstack-creds-'));
    t.after(() => rm(dir, { recursive: true }));
    await writeFile(join(dir, 'token'), 'pod-token\n');
    const requests = script(t, [
      Response.json({ AccessKeyId: 'ECS', SecretAccessKey: 's', Token: 't', Expiration: '2099-01-01T00:00:00Z' }),
      new Response('no', { status: 500 }),
    ]);
    const provider = fromContainerEndpoint({
      AWS_CONTAINER_CREDENTIALS_FULL_URI: 'http://169.254.170.23/v1/credentials',
      AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: join(dir, 'token'),
    });
    assert.deepEqual(await provider(), { accessKeyId: 'ECS', secretAccessKey: 's', sessionToken: 't', expiresAt: '2099-01-01T00:00:00Z' });
    assert.equal(requests[0]?.headers.get('authorization'), 'pod-token');
    assert.equal(requests[0]?.url, 'http://169.254.170.23/v1/credentials');
    await assert.rejects(fromContainerEndpoint({ AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: '/creds', AWS_CONTAINER_AUTHORIZATION_TOKEN: 'x' })(), /answered 500/);
    assert.equal(requests[1]?.url, 'http://169.254.170.2/creds');
  });

  test('fromWebIdentity (EKS IRSA)', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'pailstack-creds-'));
    t.after(() => rm(dir, { recursive: true }));
    await writeFile(join(dir, 'jwt'), 'eyJ.token\n');
    const requests = script(t, [
      new Response(`<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
        <AccessKeyId>ASIA</AccessKeyId><SecretAccessKey>sec</SecretAccessKey><SessionToken>sess</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>
        </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`),
      new Response('<ErrorResponse><Error><Code>InvalidIdentityToken</Code></Error></ErrorResponse>', { status: 400 }),
    ]);
    const env = { AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: join(dir, 'jwt'), AWS_REGION: 'eu-central-1' };
    assert.deepEqual(await fromWebIdentity(env)(), { accessKeyId: 'ASIA', secretAccessKey: 'sec', sessionToken: 'sess', expiresAt: '2099-01-01T00:00:00Z' });
    assert.equal(requests[0]?.url, 'https://sts.eu-central-1.amazonaws.com');
    await assert.rejects(fromWebIdentity({ ...env, AWS_REGION: undefined })(), /InvalidIdentityToken/);
    assert.equal(requests[1]?.url, 'https://sts.amazonaws.com');
    assert.throws(() => fromWebIdentity({}), /AWS_ROLE_ARN/);
  });
});

const quick: S3Options = { ...base, timeoutMs: 50, clock: new Clock() };

const hang = (signal: AbortSignal) => new Promise<Response>((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)));

suite('ambiguous failures never release what a landed write needs', () => {
  test('S3Store marks errors after an earlier timed-out attempt as ambiguous', async (t) => {
    script(t, [hang, xml(429, 'SlowDown'), xml(429, 'SlowDown')]);
    const error = await new S3Store({ ...quick, maxRetries: 2 }).put('k', 'v', { ifNoneMatch: '*' }).catch((e: unknown) => e);
    assert.ok(error instanceof StorageError);
    assert.equal(error.status, 429);
    assert.equal(error.ambiguous, true);
  });

  test('a single rejected attempt is not ambiguous; network errors always are', async (t) => {
    script(t, [xml(429, 'SlowDown'), new TypeError('fetch failed')]);
    const store = new S3Store({ ...quick, maxRetries: 0 });
    const throttled = await store.put('k', 'v').catch((e: unknown) => e);
    assert.ok(throttled instanceof StorageError && !throttled.ambiguous);
    const network = await store.put('k', 'v').catch((e: unknown) => e);
    assert.ok(network instanceof StorageError && network.status === 0 && network.ambiguous);
  });

  test('a precondition failure after a timed-out attempt is ambiguous', async (t) => {
    // Attempt 1 lands but its response is lost; attempt 2 sees its own write as a conflict.
    // The read-back finds other bytes (someone overwrote it meanwhile), so it stays an error.
    script(t, [hang, xml(412, 'PreconditionFailed'), new Response('other', { headers: { etag: '"e2"' } })]);
    const error = await new S3Store({ ...quick, maxRetries: 1 }).put('k', 'v', { ifNoneMatch: '*' }).catch((e: unknown) => e);
    assert.ok(error instanceof PreconditionFailedError);
    assert.equal(error.ambiguous, true);
  });

  test('a create that landed before an ambiguous 429 keeps its index entries and unique claim', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, {});
    store.put = async (key, body, options) => {
      const result = await memory.put(key, body, options);
      if (key.startsWith('c/things/d/')) throw new StorageError('S3 PUT: 429 SlowDown', 429, 'SlowDown', { ambiguous: true });
      return result;
    };
    const db = new Database(store, { logger: silentLogger });
    const things = db.collection<{ name: string; tag: string }>('things', { indexes: { tag: (t) => t.tag }, unique: { name: (t) => t.name } });
    await assert.rejects(things.create({ name: 'n', tag: 'a' }, { id: 'one' }), StorageError);

    store.put = (key, body, options) => memory.put(key, body, options);
    assert.ok(await things.get('one'), 'the document landed');
    assert.deepEqual(
      (await Array.fromAsync(things.findBy('tag', 'a'))).map((d) => d.id),
      ['one'],
    );
    await assert.rejects(things.create({ name: 'n', tag: 'b' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique');
  });

  test('ambiguous rejections (precondition or 4xx after an earlier attempt) keep entries and claims', async () => {
    const errors = [
      () => new PreconditionFailedError('PUT doc', { ambiguous: true }),
      () => new StorageError('S3 PUT: 400 BadDigest', 400, 'BadDigest', { ambiguous: true }),
    ];
    for (const make of errors) {
      const memory = new MemoryStore();
      const store = intercept(memory, {});
      store.put = async (key, body, options) => {
        const result = await memory.put(key, body, options);
        if (key.startsWith('c/things/d/')) throw make(); // landed, then an ambiguous rejection
        return result;
      };
      const things = new Database(store, { logger: silentLogger }).collection<{ name: string; tag: string }>('things', {
        indexes: { tag: (t) => t.tag },
        unique: { name: (t) => t.name },
      });
      await assert.rejects(things.create({ name: 'n', tag: 'a' }, { id: 'one' }));
      store.put = (key, body, options) => memory.put(key, body, options);
      const name = make().name;
      assert.deepEqual(
        (await Array.fromAsync(things.findBy('tag', 'a'))).map((d) => d.id),
        ['one'],
        name,
      );
      await assert.rejects(things.create({ name: 'n', tag: 'b' }), (e: unknown) => e instanceof ConflictError && e.cause === 'unique', name);
    }
  });

  test('408 and 429 are never proof that a write did not land', async () => {
    for (const status of [408, 429]) {
      const memory = new MemoryStore();
      const store = intercept(memory, {
        put: (key) => {
          if (key.startsWith('c/things/d/')) throw new StorageError(`S3 PUT: ${status}`, status, 'X');
        },
      });
      const things = new Database(store, { logger: silentLogger }).collection<{ tag: string }>('things', { indexes: { tag: (t) => t.tag } });
      await assert.rejects(things.create({ tag: 'a' }), StorageError);
      const entries = await Array.fromAsync(listAll(memory, { prefix: 'c/things/i/' }));
      assert.equal(entries.length, 1, `${status}: entries stay until provably dead`);
    }
  });

  test('a definite 4xx still cleans up', async () => {
    const memory = new MemoryStore();
    const store = intercept(memory, {
      put: (key) => {
        if (key.startsWith('c/things/d/')) throw new StorageError('S3 PUT: 403 AccessDenied', 403, 'AccessDenied');
      },
    });
    const things = new Database(store, { logger: silentLogger }).collection<{ tag: string }>('things', { indexes: { tag: (t) => t.tag } });
    await assert.rejects(things.create({ tag: 'a' }), StorageError);
    assert.equal((await Array.fromAsync(listAll(memory, { prefix: 'c/things/i/' }))).length, 0);
  });
});

suite('Retry-After is capped', () => {
  test('retryAfter parses seconds and clamps', () => {
    assert.equal(retryAfter('2'), 2000);
    assert.equal(retryAfter('3600'), MAX_RETRY_AFTER_MS);
    assert.equal(retryAfter('-5'), 0);
    assert.equal(retryAfter(''), undefined);
    assert.equal(retryAfter(null), undefined);
    assert.equal(retryAfter('Wed, 21 Oct 2026 07:28:00 GMT'), undefined);
  });

  test('a server asking for an hour is retried after at most the cap', async (t) => {
    script(t, [xml(503, 'SlowDown', { 'retry-after': '3600' }), new Response(null, { headers: { etag: '"e"' } })]);
    const started = performance.now();
    const put = await new S3Store({ ...quick, maxRetries: 1, maxRetryAfterMs: 20 }).put('k', 'v');
    assert.deepEqual(put, { etag: '"e"' });
    assert.ok(performance.now() - started < 1000, 'waited for the cap, not the hour');
  });
});

const s3 = () =>
  new S3Store({
    endpoint: 'http://s3.test',
    region: 'eu-central-1',
    bucket: 'b',
    credentials: { accessKeyId: 'A', secretAccessKey: 'S' },
    maxRetries: 3,
    clock: new Clock(),
  });

suite('request time (signature age)', () => {
  test('the memory store rejects a request signed more than 15 minutes away, like S3', async () => {
    const time = { ms: Date.UTC(2026, 11, 21) };
    const store = new MemoryStore({ clock: new Clock(() => time.ms) });
    const iso = (offsetS: number) => new Date(time.ms + offsetS * 1000).toISOString();
    await store.put('ok', 'x', { requestTime: iso(-(REQUEST_VALIDITY_SECONDS - 1)) });
    await assert.rejects(
      store.put('old', 'x', { requestTime: iso(-(REQUEST_VALIDITY_SECONDS + 1)) }),
      (e) => e instanceof StorageError && e.code === 'RequestTimeTooSkewed',
    );
    await assert.rejects(store.put('future', 'x', { requestTime: iso(REQUEST_VALIDITY_SECONDS + 1) }), StorageError);
    assert.equal(await store.get('old'), null);
  });

  test('S3Store signs every attempt with requestTime', async (t: TestContext) => {
    const dates: string[] = [];
    t.mock.method(globalThis, 'fetch', async (_url: string, init: RequestInit = {}) => {
      dates.push(new Headers(init.headers).get('x-amz-date')!);
      return dates.length === 1 ? new Response('', { status: 503 }) : new Response('', { headers: { etag: '"e"' } });
    });
    await s3().put('k', 'v', { requestTime: '2026-12-21T09:00:00.000Z' });
    assert.deepEqual(dates, ['20261221T090000Z', '20261221T090000Z']);
  });

  test('S3Store does not re-sign a skew rejection of a request with a fixed requestTime', async (t: TestContext) => {
    let calls = 0;
    t.mock.method(globalThis, 'fetch', async () => {
      calls++;
      return new Response('<Error><Code>RequestTimeTooSkewed</Code></Error>', { status: 403, headers: { date: new Date().toUTCString() } });
    });
    await assert.rejects(
      s3().put('k', 'v', { requestTime: '2026-12-21T09:00:00.000Z' }),
      (e) => e instanceof StorageError && e.code === 'RequestTimeTooSkewed',
    );
    assert.equal(calls, 1);
  });

  test('creates are signed with the time their claims and entries recorded', async () => {
    const seen: PutOptions[] = [];
    const { users } = clockedUsers({
      hold: (key, _b, o) => {
        if (key.endsWith('/d/a.json')) seen.push(o);
        return false;
      },
    });
    await users.create({ email: 'a@x.eu' }, { id: 'a' });
    assert.equal(typeof seen[0]?.requestTime, 'string');
  });
});
