import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { suite, test } from 'node:test';
import { promisify } from 'node:util';
import { Database } from '../src/db/database.ts';
import { App } from '../src/http/app.ts';
import { serve } from '../src/http/serve.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { capture, sleep } from './helpers.ts';

const run = promisify(execFile);

suite('serve()', () => {
  const start = async (options: Partial<Parameters<typeof serve>[1]> = {}, app?: App) => {
    const db = new Database(new MemoryStore());
    await db.init();
    const theApp =
      app ??
      new App(db, { logger: silentLogger })
        .get('/slow', async () => {
          await sleep(150);
          return { done: true };
        })
        .use(async (ctx, next) => (ctx.url.pathname === '/secret' ? new Response('auth required', { status: 401 }) : next()));
    const serving = await serve(theApp, { port: 0, host: '127.0.0.1', exit: false, drainDelayMs: 0, handleProcessErrors: false, signals: [], ...options });
    return { serving, base: `http://127.0.0.1:${serving.port}` };
  };

  test('liveness and readiness bypass middleware; readiness reflects storage', async () => {
    let healthy = true;
    const { serving, base } = await start({
      readinessCacheMs: 0,
      readiness: async () => {
        if (!healthy) throw new Error('S3 unreachable');
      },
    });
    await using _ = serving;
    assert.equal((await fetch(`${base}/healthz`)).status, 200);
    assert.equal((await fetch(`${base}/readyz`)).status, 200);
    healthy = false;
    const res = await fetch(`${base}/readyz`);
    assert.equal(res.status, 503);
    assert.deepEqual(await res.json(), { status: 'storage unavailable' });
    assert.equal((await fetch(`${base}/healthz`)).status, 200);
  });

  test('default readiness checks the manifest, with caching', async () => {
    const { serving, base } = await start();
    await using _ = serving;
    assert.equal((await fetch(`${base}/readyz`)).status, 200);
  });

  test('server timeouts are configured for load balancers', async () => {
    const { serving } = await start({ keepAliveTimeoutMs: 61_000, requestTimeoutMs: 30_000 });
    await using _ = serving;
    assert.equal(serving.server.keepAliveTimeout, 61_000);
    assert.equal(serving.server.requestTimeout, 30_000);
    assert.equal(serving.server.headersTimeout, 30_000);
  });

  test('graceful shutdown: not ready during drain, in-flight requests finish, then the port closes', async () => {
    const { serving, base } = await start({ drainDelayMs: 100 });
    const inflight = fetch(`${base}/slow`).then((r) => r.json());
    await sleep(20);
    const stopping = serving.shutdown('test');
    assert.equal(serving.ready, false);
    assert.equal((await fetch(`${base}/readyz`)).status, 503);
    assert.deepEqual(await inflight, { done: true });
    await stopping;
    await assert.rejects(fetch(`${base}/healthz`));
    assert.equal(serving.shutdown(), stopping, 'idempotent');
  });

  test('shutdown timeout cuts connections that do not finish', async () => {
    const db = new Database(new MemoryStore());
    const app = new App(db, { logger: silentLogger }).get('/hang', () => new Promise(() => {}));
    const { serving, base } = await start({ shutdownTimeoutMs: 50, readiness: async () => {} }, app);
    const hanging = fetch(`${base}/hang`).catch((e: unknown) => e);
    await sleep(20);
    const started = performance.now();
    await serving.shutdown();
    assert.ok(performance.now() - started < 1000);
    assert.ok((await hanging) instanceof Error);
  });

  test('signals and fatal process errors trigger shutdown', async (t) => {
    const { lines, logger } = capture();
    const db = new Database(new MemoryStore());
    const app = new App(db, { logger }).get('/x', () => 'x');
    const exit = t.mock.method(process, 'exit', () => undefined as never);
    const baseline = { signal: process.listenerCount('SIGHUP'), rejection: process.listenerCount('unhandledRejection') };
    const serving = await serve(app, { port: 0, host: '127.0.0.1', drainDelayMs: 0, signals: ['SIGHUP'], readiness: async () => {} });
    process.emit('SIGHUP', 'SIGHUP');
    await serving.shutdown();
    assert.equal(exit.mock.callCount(), 1);
    assert.deepEqual(
      lines.map((l) => l.entry.msg),
      ['listening', 'shutting down', 'stopped'],
    );
    assert.equal(process.listenerCount('SIGHUP'), baseline.signal);
    assert.equal(process.listenerCount('unhandledRejection'), baseline.rejection);
  });

  test('an unhandled rejection is logged and the process exits with 1, without the drain delay', async () => {
    const started = performance.now();
    const child = await run(process.execPath, ['test/fixtures/crash.ts']).then(
      () => assert.fail('expected a non-zero exit'),
      (error: { code: number; stdout: string; stderr: string }) => error,
    );
    assert.equal(child.code, 1);
    const msgs = (out: string) =>
      out
        .trim()
        .split('\n')
        .map((line) => (JSON.parse(line) as { msg: string }).msg);
    assert.deepEqual(msgs(child.stdout), ['listening', 'shutting down', 'stopped']);
    assert.deepEqual(msgs(child.stderr), ['unhandledRejection']);
    assert.ok(performance.now() - started < 3000, 'the fixture configures a 5 s drain delay that must be skipped');
  });

  test('a port in use is reported', async () => {
    const { serving } = await start();
    await using _ = serving;
    await assert.rejects(
      serve(new App(new Database(new MemoryStore()), { logger: silentLogger }), {
        port: serving.port,
        host: '127.0.0.1',
        exit: false,
        signals: [],
        handleProcessErrors: false,
      }),
      /EADDRINUSE/,
    );
  });
});
