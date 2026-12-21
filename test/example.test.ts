import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mock, suite, test } from 'node:test';
import { gunzipSync } from 'node:zlib';
import { createTodoApp, parseTodo } from '../examples/todo/app.ts';
import { secretFromEnv } from '../examples/todo/env.ts';
import { startPackJob } from '../examples/todo/jobs.ts';
import { Database } from '../src/db/database.ts';
import { LockedError } from '../src/errors.ts';
import { createLogger, silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { listAll } from '../src/storage/types.ts';
import { intercept, pastId, sleep } from './helpers.ts';

const TOKEN = 'x'.repeat(40);
const ADMIN = { authorization: `Bearer ${TOKEN}` };

const WRITER = 'w'.repeat(40);
const WRITE = { authorization: `Bearer ${WRITER}` };

/** `call` sends the write token to /todos and /files unless the headers set `authorization`. */
const setup = (options: Parameters<typeof createTodoApp>[1] = { adminToken: TOKEN, writeToken: WRITER }) => {
  const store = new MemoryStore();
  const app = createTodoApp(new Database(store), options);
  const call = (method: string, path: string, body?: RequestInit['body'], headers?: RequestInit['headers']) =>
    app.fetch(
      new Request(`http://t${path}`, { method, body, headers: { ...(/^\/(todos|files)/.test(path) && WRITE), ...(headers as Record<string, string>) } }),
    );
  return { call, store, app };
};

test('parseTodo normalises input', () => {
  assert.deepEqual(parseTodo({ title: '  x ', tags: ['a', 1], done: 'yes' }), { title: 'x', done: false, tags: ['a'], priority: 0 });
  assert.throws(() => parseTodo({ title: ' ' }), /title is required/);
  assert.throws(() => parseTodo(null), /title is required/);
});

test('todo example routes', async () => {
  const { call } = setup();
  assert.equal((await call('GET', '/health')).status, 404, 'probes come from serve(): /healthz and /readyz');

  for (const [title, priority] of [
    ['low', 1],
    ['high', 9],
    ['mid', 5],
  ] as const) {
    assert.equal((await call('POST', '/todos', JSON.stringify({ title, priority }))).status, 201);
  }
  const created = await call('POST', '/todos', JSON.stringify({ title: 'HIGH' }));
  assert.equal(created.status, 409, 'titles are unique case-insensitively');
  assert.ok(created.headers.get('server-timing'));

  const urgent = (await (await call('GET', '/todos-by-priority?min=5')).json()) as { title: string }[];
  assert.deepEqual(
    urgent.map((t) => t.title),
    ['mid', 'high'],
  );
  assert.equal((await call('GET', '/todos-by-priority?min=abc')).status, 400);

  const audit = (await (await call('GET', '/audit', undefined, ADMIN)).json()) as { event: { status: number } }[];
  assert.deepEqual(
    audit.map((e) => e.event.status),
    [201, 201, 201, 409],
  );

  const upload = await call('POST', '/files', 'file body', { 'content-type': 'text/plain' });
  const { id } = (await upload.json()) as { id: string };
  const file = await call('GET', `/files/${id}`);
  assert.equal(await file.text(), 'file body');
  assert.equal(file.headers.get('content-type'), 'text/plain; charset=utf-8');
  assert.equal((await call('GET', '/files/missing')).status, 404);
  const raw = (await (await call('POST', '/files', new Uint8Array([1]))).json()) as { id: string };
  assert.equal((await call('GET', `/files/${raw.id}`)).headers.get('content-type'), 'application/octet-stream');
});

suite('todo example security', () => {
  test('admin endpoints require the bearer token', async () => {
    const { call } = setup();
    for (const [method, path] of [
      ['POST', '/admin/reindex'],
      ['GET', '/audit'],
    ] as const) {
      const anonymous = await call(method, path);
      assert.equal(anonymous.status, 401, `${method} ${path}`);
      assert.equal(anonymous.headers.get('www-authenticate'), 'Bearer realm="pailstack"');
      assert.equal((await call(method, path, undefined, { authorization: 'Bearer wrong' })).status, 401);
      assert.equal((await call(method, path, undefined, { authorization: `Basic ${TOKEN}` })).status, 401);
      assert.equal((await call(method, path, undefined, ADMIN)).status, 200);
    }
  });

  test('admin endpoints are closed when no token is configured', async () => {
    const { call } = setup({});
    assert.equal((await call('POST', '/admin/reindex')).status, 403);
    assert.equal((await call('GET', '/audit', undefined, { authorization: 'Bearer anything' })).status, 403);
  });

  test('short admin and write tokens are rejected at startup', () => {
    assert.throws(() => createTodoApp(new Database(new MemoryStore()), { adminToken: 'short' }), /ADMIN_TOKEN must be at least 32/);
    assert.throws(() => createTodoApp(new Database(new MemoryStore()), { writeToken: 'short' }), /WRITE_TOKEN must be at least 32/);
  });

  test('writes need the write token; reads stay public', async () => {
    const { call } = setup();
    for (const [method, path] of [
      ['POST', '/todos'],
      ['PUT', '/todos/x'],
      ['PATCH', '/todos/x'],
      ['DELETE', '/todos/x'],
      ['POST', '/files'],
    ] as const) {
      assert.equal((await call(method, path, '{}', { authorization: '' })).status, 401, `${method} ${path}`);
      assert.equal((await call(method, path, '{}', { authorization: 'Bearer wrong' })).status, 401, `${method} ${path}`);
      assert.equal((await call(method, path, '{}', ADMIN)).status, 401, `${method} ${path}: the admin token is not a write token`);
    }
    assert.equal((await call('GET', '/todos', undefined, {})).status, 200);
    assert.equal((await call('POST', '/todosx', undefined, { authorization: '' })).status, 404, 'only the todo and file paths need the token');
  });

  test('without a write token the API is read-only', async () => {
    const { call } = setup({ adminToken: TOKEN });
    assert.equal((await call('POST', '/todos', JSON.stringify({ title: 'x' }))).status, 403);
    assert.equal((await call('POST', '/files', 'x')).status, 403);
    assert.equal((await call('GET', '/todos')).status, 200);
  });

  test('requests are rate limited per client address', async () => {
    const { app } = setup({ writeToken: WRITER, requestsPerMinute: 3 });
    const get = (ip: string) => app.fetch(new Request('http://t/todos'), { remoteAddress: ip });
    for (let i = 0; i < 3; i++) assert.equal((await get('192.0.2.1')).status, 200);
    const limited = await get('192.0.2.1');
    assert.equal(limited.status, 429);
    assert.ok(Number(limited.headers.get('retry-after')) > 0);
    assert.equal((await get('192.0.2.2')).status, 200, 'other clients have their own budget');
    const { app: open } = setup({ requestsPerMinute: 0 });
    for (let i = 0; i < 5; i++) assert.equal((await open.fetch(new Request('http://t/todos'))).status, 200);
  });

  test('uploads over the limit are rejected while streaming and not stored', async () => {
    const { call, store } = setup({ adminToken: TOKEN, writeToken: WRITER, maxUploadBytes: 1024 });
    let pulled = 0;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled += 256;
        if (pulled > 1024 * 1024) controller.close();
        else controller.enqueue(new Uint8Array(256));
      },
    });
    const res = await new Promise<Response>((resolve) =>
      resolve(
        createTodoApp(new Database(store), { writeToken: WRITER, maxUploadBytes: 1024 }).fetch(
          new Request('http://t/files', { method: 'POST', body, duplex: 'half', headers: WRITE }),
        ),
      ),
    );
    assert.equal(res.status, 413);
    assert.ok(pulled < 4096, `read ${pulled} bytes`);
    assert.equal((await call('POST', '/files', new Uint8Array(1025))).status, 413);
    assert.equal((await call('POST', '/files', new Uint8Array(1024))).status, 201);
    assert.equal((await Array.fromAsync(listAll(store, { prefix: 'blobs/' }))).length, 1);
  });

  test('active content is never served inline (stored XSS)', async () => {
    const { call } = setup();
    for (const type of ['text/html', 'image/svg+xml', 'application/xhtml+xml', 'text/javascript', 'TEXT/HTML; charset=utf-8', '']) {
      const { id } = (await (
        await call('POST', '/files', new TextEncoder().encode('<script>alert(1)</script>'), type ? { 'content-type': type } : {})
      ).json()) as { id: string };
      const res = await call('GET', `/files/${id}`);
      assert.equal(res.headers.get('content-type'), 'application/octet-stream', type);
      assert.match(res.headers.get('content-disposition')!, /^attachment;/);
      assert.equal(res.headers.get('x-content-type-options'), 'nosniff');
      assert.match(res.headers.get('content-security-policy')!, /sandbox/);
    }
    const png = (await (await call('POST', '/files', new Uint8Array([0x89, 0x50]), { 'content-type': 'Image/PNG' })).json()) as { id: string };
    const res = await call('GET', `/files/${png.id}`);
    assert.equal(res.headers.get('content-type'), 'image/png');
    assert.match(res.headers.get('content-disposition')!, /^inline;/);
    assert.match(res.headers.get('content-security-policy')!, /default-src 'none'/);
  });

  test('uploads are stored with a sanitised type (pre-signed S3 URLs serve it without the app)', async () => {
    const { call, store } = setup();
    const { id } = (await (await call('POST', '/files', new TextEncoder().encode('<svg onload=alert(1)>'), { 'content-type': 'image/svg+xml' })).json()) as {
      id: string;
    };
    assert.equal((await store.get(`blobs/${id}`))?.contentType, 'application/octet-stream');
  });

  test('blobs stored with an active type (before this fix) are neutralised when served', async () => {
    const { call, store } = setup();
    await store.put('blobs/legacy', '<script>alert(1)</script>', { contentType: 'text/html' });
    const res = await call('GET', '/files/legacy');
    assert.equal(res.headers.get('content-type'), 'application/octet-stream');
    assert.match(res.headers.get('content-disposition')!, /^attachment; filename="legacy"/);
  });
});

test('example migrations run against the defined collections', async () => {
  const { migrations } = await import('../examples/todo/migrations.ts');
  const db = new Database(new MemoryStore());
  createTodoApp(db);
  assert.deepEqual(await db.migrate(migrations), ['2026-12-21-reindex-todos']);
});

test('audit: only authenticated or successful writes cost an S3 write; anonymous probes do not', async () => {
  const { call, store } = setup();
  const auditObjects = async () => (await Array.fromAsync(listAll(store, { prefix: 'log/requests/' }))).length;
  const settle = () => new Promise((resolve) => setTimeout(resolve, 20));
  for (const [method, path, headers] of [
    ['HEAD', '/todos', {}],
    ['HEAD', '/anything', {}],
    ['OPTIONS', '/todos', {}],
    ['POST', '/nope', {}],
    ['DELETE', '/nope/1', {}],
    ['POST', '/todos', { authorization: 'Bearer wrong' }],
    ['POST', '/admin/reindex', {}],
  ] as const) {
    await call(method, path, method === 'POST' && path === '/todos' ? '{}' : undefined, headers);
  }
  await settle();
  assert.equal(await auditObjects(), 0, 'nothing anonymous or unknown was audited');
  assert.equal((await call('POST', '/todos', JSON.stringify({ title: 'a' }))).status, 201);
  assert.equal((await call('POST', '/admin/reindex', undefined, ADMIN)).status, 200);
  await settle();
  assert.equal(await auditObjects(), 2, 'the authenticated write and the successful admin call are audited');
});

suite('todo example: new features', () => {
  test('likes: a sharded counter per todo, writes need the token', async () => {
    const { call } = setup();
    const { id } = (await (await call('POST', '/todos', JSON.stringify({ title: 'liked' }))).json()) as { id: string };
    assert.equal((await call('POST', `/todos/${id}/like`, undefined, { authorization: '' })).status, 401);
    assert.equal((await call('POST', `/todos/${id}/like`)).status, 204);
    assert.equal((await call('POST', `/todos/${id}/like`)).status, 204);
    assert.deepEqual(await (await call('GET', `/todos/${id}/likes`, undefined, { authorization: '' })).json(), { likes: 2 });
    assert.equal((await call('POST', '/todos/01ARZ3NDEKTSV4RRFFQ69G5FAV/like')).status, 404, 'only existing todos');
    assert.deepEqual(await (await call('GET', '/todos/01ARZ3NDEKTSV4RRFFQ69G5FAV/likes')).json(), { likes: 0 });
  });

  test('compound index: open or done todos, most urgent first', async () => {
    const { call } = setup();
    for (const [title, priority, done] of [
      ['a', 1, false],
      ['b', 9, false],
      ['c', 5, true],
      ['d', 7, false],
      ['e', 3, true],
    ] as const) {
      assert.equal((await call('POST', '/todos', JSON.stringify({ title, priority, done }))).status, 201);
    }
    const titles = async (query: string) => ((await (await call('GET', `/todos-by-status${query}`)).json()) as { title: string }[]).map((t) => t.title);
    assert.deepEqual(await titles(''), ['b', 'd', 'a']);
    assert.deepEqual(await titles('?min=5'), ['b', 'd']);
    assert.deepEqual(await titles('?done=true'), ['c', 'e']);
    assert.equal((await call('GET', '/todos-by-status?done=maybe')).status, 400);
    assert.equal((await call('GET', '/todos-by-status?min=abc')).status, 400);
  });

  test('admin export writes gzip NDJSON into the bucket', async () => {
    const { call, store } = setup();
    await call('POST', '/todos', JSON.stringify({ title: 'exported' }));
    assert.equal((await call('POST', '/admin/export')).status, 401);
    const res = await call('POST', '/admin/export', undefined, ADMIN);
    assert.equal(res.status, 200);
    const result = (await res.json()) as { key: string; documents: number };
    assert.deepEqual([result.key, result.documents], ['exports/todos.ndjson.gz', 1]);
    const lines = gunzipSync((await store.get(result.key))!.body)
      .toString()
      .trimEnd()
      .split('\n');
    assert.equal((JSON.parse(lines[0]!) as { data: { title: string } }).data.title, 'exported');
  });
});

suite('todo example: pack job', () => {
  test('one replica packs per round; stop() ends it', async () => {
    const store = new MemoryStore();
    const db = new Database(store);
    createTodoApp(db);
    const todos = db.collection<{ title: string }>('todos');
    for (let i = 0; i < 3; i++) await todos.create({ title: `t${i}` });
    const job = startPackJob(db, { intervalMs: 0, logger: silentLogger });
    assert.equal(await job.run(), true);
    assert.ok(await store.get('c/todos/p/current.json'), 'the pack exists');

    await using held = await db.lock('pack-job', { ttlSeconds: 60 });
    assert.equal(await job.run(), false, 'another replica holds the lock');
    await held[Symbol.asyncDispose]();

    const [a, b] = [job.run(), job.run()];
    assert.equal(a, b, 'concurrent calls share one run');
    assert.equal(await a, true);
    await job.stop();
    assert.equal(await job.run(), false, 'stopped');
  });

  test('a failing pack is logged and the timer keeps running', async () => {
    const lines: string[] = [];
    const logger = createLogger({ level: 'debug', write: (_level, line) => void lines.push(line) });
    const db = new Database(new MemoryStore());
    db.pack = () => Promise.reject(new Error('boom'));
    const job = startPackJob(db, { intervalMs: 5, logger });
    const deadline = Date.now() + 2000;
    while (lines.filter((l) => l.includes('pack job failed')).length < 2 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 5));
    assert.ok(lines.filter((l) => l.includes('pack job failed')).length >= 2);
    await job.stop();
  });

  test('stop() aborts a running pack without logging a failure', async () => {
    const lines: string[] = [];
    const logger = createLogger({ level: 'debug', write: (_level, line) => void lines.push(line) });
    const db = new Database(new MemoryStore());
    let started!: () => void;
    const begun = new Promise<void>((resolve) => (started = resolve));
    db.pack = ({ signal } = {}) =>
      new Promise((_, reject) => {
        started();
        signal!.addEventListener('abort', () => reject(signal!.reason), { once: true });
      });
    const job = startPackJob(db, { intervalMs: 0, logger });
    const run = job.run();
    await begun;
    await job.stop();
    assert.equal(await run, false);
    assert.ok(!lines.some((l) => l.includes('pack job failed')));
  });
});

test('secretFromEnv: a mounted file or the variable, never both', () => {
  const dir = mkdtempSync(join(tmpdir(), 'todo-secret-'));
  try {
    const file = join(dir, 'token');
    writeFileSync(file, `${'f'.repeat(40)}\n`);
    assert.equal(secretFromEnv({ WRITE_TOKEN_FILE: file }, 'WRITE_TOKEN'), 'f'.repeat(40));
    assert.equal(secretFromEnv({ WRITE_TOKEN: 'abc' }, 'WRITE_TOKEN'), 'abc');
    assert.equal(secretFromEnv({ WRITE_TOKEN: '' }, 'WRITE_TOKEN'), undefined);
    assert.equal(secretFromEnv({}, 'WRITE_TOKEN'), undefined);
    assert.throws(() => secretFromEnv({ WRITE_TOKEN: 'a', WRITE_TOKEN_FILE: file }, 'WRITE_TOKEN'), /not both/);
    writeFileSync(file, '\n');
    assert.equal(secretFromEnv({ WRITE_TOKEN_FILE: file }, 'WRITE_TOKEN'), undefined);
  } finally {
    rmSync(dir, { recursive: true });
  }
});

suite('todo example', () => {
  test('reindex holds its lock until the reindex has finished', async () => {
    let db!: Database;
    const attempts: unknown[] = [];
    const store = intercept(new MemoryStore(), {
      list: async ({ prefix } = {}) => {
        if (prefix?.includes('/i/'))
          attempts.push(
            await db.lock('reindex').then(
              (l) => {
                l.release();
                return 'acquired';
              },
              (e) => e,
            ),
          );
      },
    });
    db = new Database(store);
    const adminToken = 'a'.repeat(32);
    const app = createTodoApp(db, { adminToken });
    const res = await app.fetch(new Request('http://t/admin/reindex', { method: 'POST', headers: { authorization: `Bearer ${adminToken}` } }));
    assert.equal(res.status, 200);
    assert.ok(attempts.length > 0);
    for (const a of attempts) assert.ok(a instanceof LockedError, String(a));
  });

  test('a failing audit write is logged, not an unhandled rejection', async () => {
    const store = intercept(new MemoryStore(), {
      put: (key) => {
        if (key.startsWith('log/')) throw new Error('S3 down');
      },
    });
    const errors = mock.method(console, 'error', () => {});
    try {
      const writeToken = 'w'.repeat(32);
      const app = createTodoApp(new Database(store), { writeToken });
      const res = await app.fetch(
        new Request('http://t/todos', { method: 'POST', body: JSON.stringify({ title: 'x' }), headers: { authorization: `Bearer ${writeToken}` } }),
      );
      assert.equal(res.status, 201);
      await sleep(10);
      assert.equal(errors.mock.callCount(), 1);
      assert.match(String(errors.mock.calls[0]?.arguments[0]), /audit/);
    } finally {
      errors.mock.restore();
    }
  });
});

suite('todo example: audit log', () => {
  test('example /audit?minutes and ?since show recent requests', async () => {
    const token = 'x'.repeat(40);
    const store = new MemoryStore();
    const app = createTodoApp(new Database(store, { logger: silentLogger }), {
      adminToken: token,
      writeToken: token,
    });
    const call = (path: string, method = 'GET', body?: string) =>
      app.fetch(
        new Request(`http://t${path}`, {
          method,
          body,
          headers: { authorization: `Bearer ${token}` },
        }),
      );
    await store.put(
      `log/requests/${pastId(Date.UTC(2020, 0, 1))}.json`,
      JSON.stringify({
        id: 'old',
        at: '',
        event: { status: 200, path: '/old' },
      }),
    );
    assert.equal((await call('/todos', 'POST', JSON.stringify({ title: 'a' }))).status, 201);
    for (let i = 0; i < 50 && (await Array.fromAsync(listAll(store, { prefix: 'log/requests/' }))).length < 2; i++) await new Promise((r) => setTimeout(r, 5));
    const paths = async (query: string) =>
      (
        (await (await call(`/audit${query}`)).json()) as {
          event: { path: string };
        }[]
      ).map((e) => e.event.path);
    assert.deepEqual(await paths(''), ['/old', '/todos']);
    assert.deepEqual(await paths('?minutes=5'), ['/todos']);
    assert.deepEqual(await paths('?since=2021-01-01T00:00:00Z'), ['/todos']);
    assert.equal((await call('/audit?minutes=0')).status, 400);
    assert.equal((await call('/audit?minutes=5&after=x')).status, 400);
    assert.equal((await call('/audit?since=soon')).status, 400);
  });
});
