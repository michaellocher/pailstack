import assert from 'node:assert/strict';
import { type AddressInfo, connect } from 'node:net';
import { suite, test } from 'node:test';
import { Database } from '../src/db/database.ts';
import { ValidationError } from '../src/errors.ts';
import { App, HttpError, parseEtags, requestUrl } from '../src/http/app.ts';
import { accessLog, cors, securityHeaders, withHeaders } from '../src/http/middleware.ts';
import { requireBearer } from '../src/http/security.ts';
import { createLogger, parseLevel, silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { capture, usersOn } from './helpers.ts';

interface Note {
  text: string;
  pinned?: boolean;
}

const setup = () => {
  const db = new Database(new MemoryStore());
  const notes = db.collection<Note>('notes', { indexes: { pinned: (n) => n.pinned ?? false } });
  const app = new App(db).resource('/notes', notes).get('/hello/:name', ({ params }) => ({ hi: params.name }));
  const call = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
    app.fetch(
      new Request(`http://test${path}`, {
        method,
        headers: { 'content-type': 'application/json', ...headers },
        body: body === undefined ? undefined : JSON.stringify(body),
      }),
    );
  return { app, call };
};

test('routes with params', async () => {
  const { call } = setup();
  assert.deepEqual(await (await call('GET', '/hello/pailstack')).json(), { hi: 'pailstack' });
  assert.equal((await call('GET', '/nope')).status, 404);
  const wrong = await call('POST', '/hello/x');
  assert.equal(wrong.status, 405);
  assert.equal(wrong.headers.get('allow'), 'GET');
});

test('resource CRUD with ETag / If-Match', async () => {
  const { call } = setup();
  const created = await call('POST', '/notes', { text: 'one' });
  assert.equal(created.status, 201);
  const { id } = (await created.json()) as { id: string };
  const etag = created.headers.get('etag')!;
  assert.equal(created.headers.get('location'), `/notes/${id}`);

  assert.equal((await call('GET', `/notes/${id}`, undefined, { 'if-none-match': etag })).status, 304);

  const patched = await call('PATCH', `/notes/${id}`, { pinned: true }, { 'if-match': etag });
  assert.equal(patched.status, 200);
  assert.deepEqual(((await patched.json()) as { data: Note }).data, { text: 'one', pinned: true });

  assert.equal((await call('PUT', `/notes/${id}`, { text: 'stale' }, { 'if-match': etag })).status, 412);

  const list = (await (await call('GET', '/notes?by=pinned&value=true')).json()) as { items: unknown[] };
  assert.equal(list.items.length, 1);

  assert.equal((await call('DELETE', `/notes/${id}`)).status, 204);
  assert.equal((await call('GET', `/notes/${id}`)).status, 404);
});

test('invalid JSON is a 400 problem response', async () => {
  const { app } = setup();
  const res = await app.fetch(new Request('http://test/notes', { method: 'POST', body: '{nope' }));
  assert.equal(res.status, 400);
  assert.equal(res.headers.get('content-type'), 'application/problem+json');
});

test('listen() serves real HTTP and supports await using', async () => {
  const { app } = setup();
  await using server = await app.listen(0, '127.0.0.1');
  const { port } = server.address() as { port: number };
  const res = await fetch(`http://127.0.0.1:${port}/notes`, { method: 'POST', body: JSON.stringify({ text: 'via http' }) });
  assert.equal(res.status, 201);
  const list = (await (await fetch(`http://127.0.0.1:${port}/notes`)).json()) as { items: { data: Note }[] };
  assert.equal(list.items[0]?.data.text, 'via http');
});

test('responses: strings, undefined, HEAD, PUT, PATCH validation, error mapping', async (t) => {
  const db = new Database(new MemoryStore());
  const notes = db.collection<Note>('notes');
  const app = new App(db)
    .resource('/notes', notes)
    .get('/text', () => 'plain')
    .get('/empty', () => undefined)
    .get('/locked', async () => {
      await db.lock('busy');
      await db.lock('busy');
    })
    .get('/boom', () => {
      throw new Error('boom');
    })
    .use(async (ctx, next) => (ctx.url.pathname === '/mw-boom' ? Promise.reject(new HttpError(418, 'teapot')) : next()));
  const call = (method: string, path: string, body?: string, headers?: RequestInit['headers']) =>
    app.fetch(new Request(`http://t${path}`, { method, body, headers }));

  assert.equal(await (await call('GET', '/text')).text(), 'plain');
  assert.equal((await call('GET', '/empty')).status, 204);
  assert.equal((await call('HEAD', '/text')).status, 200);
  assert.equal((await call('GET', '/locked')).status, 423);
  const errors = t.mock.method(console, 'error', () => {});
  assert.equal((await call('GET', '/boom')).status, 500);
  assert.equal(errors.mock.callCount(), 1);
  assert.equal((await call('GET', '/mw-boom')).status, 418, 'errors thrown by middleware are still mapped');

  const { id } = (await (await call('POST', '/notes', '{"text":"a"}')).json()) as { id: string };
  const put = await call('PUT', `/notes/${id}`, '{"text":"b"}');
  assert.equal(((await put.json()) as { data: Note }).data.text, 'b');
  assert.equal((await call('PATCH', `/notes/${id}`, '[1]')).status, 400);
  assert.equal((await call('DELETE', `/notes/${id}`)).status, 204);
  assert.equal((await call('DELETE', `/notes/${id}`)).status, 404);
  assert.equal((await call('POST', '/notes', '{}', { 'content-length': String(2 << 20) })).status, 413);

  for (let i = 0; i < 3; i++) await call('POST', '/notes', `{"text":"${i}"}`);
  const page = (await (await call('GET', '/notes?limit=2')).json()) as { items: { id: string }[]; next?: string };
  assert.equal(page.items.length, 2);
  const rest = (await (await call('GET', `/notes?after=${page.next}`)).json()) as { items: unknown[]; next?: string };
  assert.equal(rest.items.length, 1);
  assert.equal(rest.next, undefined);
});

test('node:http bridge: HEAD, set-cookie, handler crash after headers', async () => {
  const db = new Database(new MemoryStore());
  const app = new App(db)
    .get('/cookies', () => {
      const headers = new Headers();
      headers.append('set-cookie', 'a=1');
      headers.append('set-cookie', 'b=2');
      return new Response('body', { headers });
    })
    .get('/broken-stream', () => new Response(new ReadableStream({ pull: (c) => c.error(new Error('stream broke')) })));
  await using server = await app.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  const res = await fetch(`${base}/cookies`);
  assert.deepEqual(res.headers.getSetCookie(), ['a=1', 'b=2']);
  assert.equal(await res.text(), 'body');
  const head = await fetch(`${base}/cookies`, { method: 'HEAD' });
  assert.equal(head.status, 200);
  await assert.rejects(fetch(`${base}/broken-stream`).then((r) => r.text()));
});

test('security helpers', async () => {
  const { requireBearer, safeContentType, userContentResponse } = await import('../src/http/security.ts');
  const req = (authorization?: string) => new Request('http://t', { headers: authorization ? { authorization } : {} });
  const secret = 's'.repeat(32);
  assert.doesNotThrow(() => requireBearer(req(`Bearer ${secret}`), secret));
  assert.doesNotThrow(() => requireBearer(req(`bearer   ${secret}`), secret));
  assert.throws(
    () => requireBearer(req(), secret),
    (e) => e instanceof HttpError && e.status === 401,
  );
  assert.throws(
    () => requireBearer(req(`Bearer ${secret}x`), secret),
    (e) => e instanceof HttpError && e.status === 401,
  );
  assert.throws(
    () => requireBearer(req(`Bearer ${secret}`), undefined),
    (e) => e instanceof HttpError && e.status === 403,
  );
  assert.throws(
    () => requireBearer(req(`Bearer `), ''),
    (e) => e instanceof HttpError && e.status === 403,
  );
  assert.equal(safeContentType(null), 'application/octet-stream');
  assert.equal(safeContentType(' application/PDF ; x=1'), 'application/pdf');
  assert.equal(safeContentType('text/html', new Set(['text/html'])), 'text/html');
  const res = userContentResponse(new Uint8Array(), undefined, 'a"b/../c.txt');
  assert.equal(res.headers.get('content-disposition'), 'attachment; filename="a_b_.._c.txt"');
});

test('TooLargeError from a streaming upload becomes 413', async () => {
  const db = new Database(new MemoryStore());
  const app = new App(db).post('/up', async ({ request, db }) => db.blobs.putStream(request.body!, { maxBytes: 4 }));
  const res = await app.fetch(new Request('http://t/up', { method: 'POST', body: 'too large' }));
  assert.equal(res.status, 413);
});

const rawRequest = (port: number, raw: string) =>
  new Promise<string>((resolve, reject) => {
    const socket = connect(port, '127.0.0.1', () => socket.end(raw));
    let data = '';
    socket
      .on('data', (chunk) => (data += chunk))
      .on('end', () => resolve(data))
      .on('error', reject);
  });

suite('request targets', () => {
  test('"//host/admin" is not routed as /admin; absolute-form works; Host is ignored', async () => {
    const app = new App(new Database(new MemoryStore()), { logger: silentLogger }).get('/admin/secret', () => 'admin').get('/whoami', ({ url }) => url.host);
    await using server = await app.listen(0, '127.0.0.1');
    const { port } = server.address() as { port: number };
    const sneaky = await rawRequest(port, 'GET //x/admin/secret HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n');
    assert.match(sneaky, /^HTTP\/1\.1 404/);
    const absolute = await rawRequest(port, 'GET http://example.com/admin/secret HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n');
    assert.match(absolute, /^HTTP\/1\.1 200[\s\S]*\r\nadmin\r\n/);
    const host = await rawRequest(port, 'GET /whoami HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n');
    assert.match(host, /\r\nlocalhost\r\n/);
  });

  test('requestUrl', () => {
    assert.equal(requestUrl('//x/y?z=1')?.pathname, '//x/y');
    assert.equal(requestUrl('//x/y?z=1')?.host, 'localhost');
    assert.equal(requestUrl('https://h/p?q')?.href, 'http://localhost/p?q');
    assert.equal(requestUrl('*'), null);
    assert.equal(requestUrl('ftp://h/p'), null);
    assert.equal(requestUrl(undefined), null);
  });
});

test('inherited property names are not indexes or log levels', async () => {
  const db = new Database(new MemoryStore(), { logger: silentLogger });
  const notes = db.collection<{ t: string }>('notes', { indexes: { t: (n) => n.t } });
  const app = new App(db, { logger: silentLogger }).resource('/notes', notes);
  for (const by of ['__proto__', 'constructor', 'toString']) {
    assert.equal((await app.fetch(new Request(`http://t/notes?by=${by}&value=1`))).status, 400, by);
  }
  assert.equal(parseLevel('constructor'), 'info');
});

test('CORS appends Origin to an existing Vary header', async () => {
  const app = new App(new Database(new MemoryStore()), { logger: silentLogger })
    .use(cors({ origins: ['https://a.example'] }))
    .get('/v', () => new Response('x', { headers: { vary: 'Accept-Encoding' } }))
    .get('/star', () => new Response('x', { headers: { vary: '*' } }));
  const res = await app.fetch(new Request('http://t/v', { headers: { origin: 'https://a.example' } }));
  assert.equal(res.headers.get('vary'), 'Accept-Encoding, Origin');
  assert.equal((await app.fetch(new Request('http://t/v'))).headers.get('vary'), 'Accept-Encoding, Origin');
  assert.equal((await app.fetch(new Request('http://t/star'))).headers.get('vary'), '*');
});

suite('conditional requests on resources (RFC 9110)', () => {
  const setup = async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    const notes = db.collection<{ text: string }>('notes');
    const app = new App(db, { logger: silentLogger }).resource('/notes', notes);
    const doc = await notes.create({ text: 'a' }, { id: 'n1' });
    const call = (method: string, path: string, headers: Record<string, string>, body?: unknown) =>
      app.fetch(new Request(`http://t${path}`, { method, headers, ...(body !== undefined && { body: JSON.stringify(body) }) }));
    return { call, etag: doc.etag, notes };
  };

  test('parseEtags handles *, lists, weak tags and garbage', () => {
    assert.equal(parseEtags(null), undefined);
    assert.equal(parseEtags(' * '), '*');
    assert.deepEqual(parseEtags('"a", W/"b" ,"c"'), [
      { tag: '"a"', weak: false },
      { tag: '"b"', weak: true },
      { tag: '"c"', weak: false },
    ]);
    assert.deepEqual(parseEtags('garbage'), []);
  });

  test('If-Match: * requires an existing document', async () => {
    const { call } = await setup();
    assert.equal((await call('PUT', '/notes/n1', { 'if-match': '*' }, { text: 'b' })).status, 200);
    assert.equal((await call('PUT', '/notes/missing', { 'if-match': '*' }, { text: 'b' })).status, 412);
  });

  test('If-Match lists match by strong comparison; weak tags never match', async () => {
    const { call, etag, notes } = await setup();
    assert.equal((await call('PATCH', '/notes/n1', { 'if-match': `W/${etag}` }, { text: 'w' })).status, 412);
    assert.equal((await call('PATCH', '/notes/n1', { 'if-match': '"nope"' }, { text: 'x' })).status, 412);
    assert.equal((await call('PATCH', '/notes/n1', { 'if-match': 'garbage' }, { text: 'x' })).status, 412);
    const ok = await call('PATCH', '/notes/n1', { 'if-match': `"nope", ${etag}` }, { text: 'b' });
    assert.equal(ok.status, 200);
    assert.equal((await notes.get('n1'))?.data.text, 'b');
    const current = ok.headers.get('etag')!;
    assert.equal((await call('DELETE', '/notes/n1', { 'if-match': `${etag}, "x"` })).status, 412, 'stale tag in a list');
    assert.equal((await call('DELETE', '/notes/n1', { 'if-match': `"x", ${current}` })).status, 204);
  });

  test('If-None-Match on GET uses weak comparison and *', async () => {
    const { call, etag } = await setup();
    for (const header of [etag, `W/${etag}`, `"x", ${etag}`, '*']) {
      assert.equal((await call('GET', '/notes/n1', { 'if-none-match': header })).status, 304, header);
    }
    assert.equal((await call('GET', '/notes/n1', { 'if-none-match': '"x"' })).status, 200);
  });
});

const ORIGIN = 'https://app.example.eu';

test('a middleware that throws still gets CORS, security headers and an access-log line', async () => {
  const lines: Record<string, unknown>[] = [];
  const logger = createLogger({ write: (_level, line) => void lines.push(JSON.parse(line)) });
  const app = new App(new Database(new MemoryStore()), { logger })
    .use(accessLog())
    .use(securityHeaders())
    .use(cors({ origins: [ORIGIN] }))
    .use(async (ctx, next) => {
      if (ctx.request.method !== 'GET') requireBearer(ctx.request, 'x'.repeat(32));
      return next();
    })
    .post('/todos', () => ({ ok: true }));
  const res = await app.fetch(new Request('http://t/todos', { method: 'POST', headers: { origin: ORIGIN } }));
  assert.equal(res.status, 401);
  assert.equal(res.headers.get('access-control-allow-origin'), ORIGIN, 'CORS decorates the error');
  assert.equal(res.headers.get('x-content-type-options'), 'nosniff', 'security headers decorate the error');
  assert.ok(res.headers.get('www-authenticate'));
  const access = lines.find((l) => l.msg === 'request');
  assert.equal(access?.status, 401, 'the access log sees the 401');
});

function streamingApp() {
  const state = { cancelled: 0 };
  const app = new App(new Database(new MemoryStore())).get('/file', () => {
    const body = new ReadableStream<Uint8Array>({
      pull: (controller) => controller.enqueue(new Uint8Array(1024)),
      cancel: () => void state.cancelled++,
    });
    return new Response(body, { headers: { 'content-type': 'application/octet-stream' } });
  });
  return { app, state };
}

test('HEAD on a streaming GET route cancels the body (app.fetch)', async () => {
  const { app, state } = streamingApp();
  const res = await app.fetch(new Request('http://t/file', { method: 'HEAD' }));
  assert.equal(res.status, 200);
  assert.equal(res.body, null, 'HEAD responses carry no body');
  assert.equal(res.headers.get('content-type'), 'application/octet-stream');
  assert.ok(res.headers.get('x-request-id'));
  assert.equal(state.cancelled, 1, 'the stream was released');
});

test('HEAD on a streaming GET route cancels the body (node:http bridge)', async () => {
  const { app, state } = streamingApp();
  const server = app.listen(0, '127.0.0.1');
  await using _ = { [Symbol.asyncDispose]: async () => void (await server).close() };
  const { port } = (await server).address() as AddressInfo;
  const res = await fetch(`http://127.0.0.1:${port}/file`, { method: 'HEAD' });
  assert.equal(res.status, 200);
  assert.equal(res.headers.get('content-type'), 'application/octet-stream');
  assert.equal(state.cancelled, 1);
});

suite('HTTP', () => {
  const notesApp = () => {
    const db = new Database(new MemoryStore());
    const notes = db.collection<{ text: string }>('notes', { indexes: { text: (n) => n.text } });
    const seen: number[] = [];
    const app = new App(db)
      .use(async (_ctx, next) => {
        const res = await next();
        seen.push(res.status);
        res.headers.set('x-seen', 'yes');
        return res;
      })
      .resource('/notes', notes);
    return { app, seen };
  };
  const get = (app: App, path: string) => app.fetch(new Request(`http://t${path}`));

  test('middleware sees error responses', async () => {
    const { app, seen } = notesApp();
    const res = await get(app, '/notes/doesnotexist');
    assert.equal(res.status, 404);
    assert.equal(res.headers.get('x-seen'), 'yes');
    assert.deepEqual(seen, [404]);
  });

  test('bad client input is a 400, not a 500 or an unbounded scan', async () => {
    const { app } = notesApp();
    for (const path of [
      '/notes?limit=abc',
      '/notes?limit=0',
      '/notes?limit=-1',
      '/notes?limit=1.5',
      '/notes?limit=5000',
      '/notes/bad.id',
      '/notes?by=nope&value=1',
      '/notes?after=a.b',
    ]) {
      assert.equal((await get(app, path)).status, 400, path);
    }
  });

  test('collection limits are validated', async () => {
    const users = usersOn(new MemoryStore());
    await assert.rejects(Array.fromAsync(users.scan({ limit: Number.NaN })), ValidationError);
    await assert.rejects(async () => Array.fromAsync(users.findBy('role', 'x', { limit: 0 })), ValidationError);
  });

  test('JSON body limit is enforced while streaming, without Content-Length', async () => {
    const { app } = notesApp();
    let pulled = 0;
    const chunk = new Uint8Array(64 * 1024).fill(0x20);
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled += chunk.byteLength;
        if (pulled > 8 * 1024 * 1024) controller.close();
        else controller.enqueue(chunk);
      },
    });
    const res = await app.fetch(new Request('http://t/notes', { method: 'POST', body, duplex: 'half' }));
    assert.equal(res.status, 413);
    assert.ok(pulled < 2 * 1024 * 1024, `read ${pulled} bytes`);
  });
});

suite('request ids, access log, security headers, CORS', () => {
  const build = (logger = silentLogger) =>
    new App(new Database(new MemoryStore()), { logger })
      .use(accessLog())
      .use(securityHeaders({ hsts: true }))
      .use(cors({ origins: ['https://app.example'], credentials: true }))
      .get('/x', () => ({ ok: true }))
      .get('/own-csp', () => new Response('x', { headers: { 'content-security-policy': 'custom' } }))
      .get('/fetched', () => Response.redirect('https://elsewhere.example/', 302));

  test('request id is propagated when valid, generated otherwise, and logged', async () => {
    const { lines, logger } = capture();
    const app = build(logger);
    assert.equal((await app.fetch(new Request('http://t/x', { headers: { 'x-request-id': 'abc-123' } }))).headers.get('x-request-id'), 'abc-123');
    const generated = (await app.fetch(new Request('http://t/x', { headers: { 'x-request-id': 'bad id\n' } }))).headers.get('x-request-id');
    assert.match(generated!, /^[0-9A-Z]{26}$/);
    assert.deepEqual(
      lines.map((l) => [l.entry.msg, l.entry.requestId, l.entry.status]),
      [
        ['request', 'abc-123', 200],
        ['request', generated, 200],
      ],
    );
    assert.equal(typeof lines[0]!.entry.durationMs, 'number');
  });

  test('security headers are defaults, not overrides; immutable responses are copied', async () => {
    const app = build();
    const res = await app.fetch(new Request('http://t/x'));
    assert.equal(res.headers.get('x-content-type-options'), 'nosniff');
    assert.equal(res.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');
    assert.equal(res.headers.get('cache-control'), 'no-store');
    assert.equal((await app.fetch(new Request('http://t/own-csp'))).headers.get('content-security-policy'), 'custom');
    const redirect = await app.fetch(new Request('http://t/fetched'));
    assert.equal(redirect.status, 302);
    assert.equal(redirect.headers.get('x-frame-options'), 'DENY');
    assert.ok(redirect.headers.get('x-request-id'));
  });

  test('CORS for allowed origins, preflight, nothing for others', async () => {
    const app = build();
    const allowed = await app.fetch(new Request('http://t/x', { headers: { origin: 'https://app.example' } }));
    assert.equal(allowed.headers.get('access-control-allow-origin'), 'https://app.example');
    assert.equal(allowed.headers.get('access-control-allow-credentials'), 'true');
    assert.match(allowed.headers.get('access-control-expose-headers')!, /etag/);
    const other = await app.fetch(new Request('http://t/x', { headers: { origin: 'https://evil.example' } }));
    assert.equal(other.headers.get('access-control-allow-origin'), null);
    assert.equal(other.headers.get('vary'), 'Origin');
    const preflight = await app.fetch(
      new Request('http://t/x', { method: 'OPTIONS', headers: { origin: 'https://app.example', 'access-control-request-method': 'PUT' } }),
    );
    assert.equal(preflight.status, 204);
    assert.match(preflight.headers.get('access-control-allow-methods')!, /PUT/);
    const deniedPreflight = await app.fetch(
      new Request('http://t/x', { method: 'OPTIONS', headers: { origin: 'https://evil.example', 'access-control-request-method': 'PUT' } }),
    );
    assert.equal(deniedPreflight.headers.get('access-control-allow-methods'), null);
    assert.throws(() => cors({ origins: '*', credentials: true }), /credentials/);
    const any = new App(new Database(new MemoryStore()), { logger: silentLogger }).use(cors({ origins: '*' })).get('/', () => 'x');
    assert.equal((await any.fetch(new Request('http://t/', { headers: { origin: 'https://a.example' } }))).headers.get('access-control-allow-origin'), '*');
  });

  test('withHeaders can overwrite', () => {
    const res = withHeaders(new Response(null, { headers: { a: '1' } }), { a: '2' }, { overwrite: true });
    assert.equal(res.headers.get('a'), '2');
  });
});
