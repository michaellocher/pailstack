import { createServer, type Server } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import type { App } from './app.ts';

export interface ServeOptions {
  port: number;
  host?: string;
  /** After SIGTERM, keep serving but report not-ready this long so the load balancer drains first. Default 5000. */
  drainDelayMs?: number;
  /** Max time to let in-flight requests finish before connections are cut. Default 20 000. */
  shutdownTimeoutMs?: number;
  /** Keep-alive must outlast the load balancer's idle timeout (often 60 s). Default 65 000. */
  keepAliveTimeoutMs?: number;
  /** Max time to receive a complete request. Default 60 000. */
  requestTimeoutMs?: number;
  /** Readiness check, e.g. S3 reachable. Throw to report not ready. Default: HEAD on the manifest. */
  readiness?: () => Promise<void>;
  /** How long a readiness result is reused, to keep probe traffic off S3. Default 5000. */
  readinessCacheMs?: number;
  livenessPath?: string;
  readinessPath?: string;
  signals?: readonly NodeJS.Signals[];
  /** Log and exit(1) on unhandledRejection / uncaughtException (the orchestrator restarts). Default true. */
  handleProcessErrors?: boolean;
  /** Call process.exit when shutdown completes. Default true; tests pass false. */
  exit?: boolean;
}

export interface Serving extends AsyncDisposable {
  server: Server;
  port: number;
  /** Graceful shutdown: not-ready, drain delay, close, wait for in-flight requests (bounded). */
  shutdown(reason?: string): Promise<void>;
  readonly ready: boolean;
}

/** Production entrypoint: `/healthz` (liveness), `/readyz` (bucket reachable and not shutting down, else 503), timeouts, graceful shutdown. */
export async function serve(app: App, options: ServeOptions): Promise<Serving> {
  const {
    port,
    host = '0.0.0.0',
    drainDelayMs = 5000,
    shutdownTimeoutMs = 20_000,
    keepAliveTimeoutMs = 65_000,
    requestTimeoutMs = 60_000,
    readiness = async () => void (await app.db.store.head('_meta/manifest.json')),
    readinessCacheMs = 5000,
    livenessPath = '/healthz',
    readinessPath = '/readyz',
    signals = ['SIGTERM', 'SIGINT'],
    handleProcessErrors = true,
    exit = true,
  } = options;
  const log = app.log;
  let shuttingDown: Promise<void> | undefined;
  let lastCheck: { at: number; ok: boolean } | undefined;

  const check = async (): Promise<boolean> => {
    if (lastCheck && performance.now() - lastCheck.at < readinessCacheMs) return lastCheck.ok;
    let ok = true;
    try {
      await readiness();
    } catch (error) {
      ok = false;
      log.warn('readiness check failed', { error });
    }
    lastCheck = { at: performance.now(), ok };
    return ok;
  };
  const probe = (status: number, body: object) => Response.json(body, { status, headers: { 'cache-control': 'no-store' } });
  app
    .probe(livenessPath, () => probe(200, { status: 'ok' }))
    .probe(readinessPath, async () => {
      if (shuttingDown) return probe(503, { status: 'shutting down' });
      return (await check()) ? probe(200, { status: 'ready' }) : probe(503, { status: 'storage unavailable' });
    });

  const server = createServer(app.nodeHandler());
  server.keepAliveTimeout = keepAliveTimeoutMs;
  server.headersTimeout = Math.min(keepAliveTimeoutMs + 1000, requestTimeoutMs);
  server.requestTimeout = requestTimeoutMs;

  const { promise, resolve, reject } = Promise.withResolvers<void>();
  server.once('error', reject).listen(port, host, () => resolve());
  await promise;
  const address = server.address();
  const boundPort = typeof address === 'object' && address ? address.port : port;
  log.info('listening', { host, port: boundPort });

  const onSignal = (signal: NodeJS.Signals) => void shutdown(signal);
  const onFatal = (error: unknown, kind: string) => {
    log.error(kind, { error });
    process.exitCode = 1;
    // The process state is unknown: stop taking traffic now, only let in-flight requests finish.
    void shutdown(kind, { drain: false });
  };
  const onRejection = (error: unknown) => onFatal(error, 'unhandledRejection');
  const onException = (error: unknown) => onFatal(error, 'uncaughtException');
  for (const signal of signals) process.on(signal, onSignal);
  if (handleProcessErrors) {
    process.on('unhandledRejection', onRejection);
    process.on('uncaughtException', onException);
  }

  function shutdown(reason = 'shutdown', { drain = true }: { drain?: boolean } = {}): Promise<void> {
    shuttingDown ??= (async () => {
      log.info('shutting down', { reason, drainDelayMs: drain ? drainDelayMs : 0 });
      if (drain) await sleep(drainDelayMs);
      const closed = new Promise<void>((done) => server.close(() => done()));
      // Keep-alive connections become idle as their last request finishes; close them as they do.
      server.closeIdleConnections();
      const sweeper = setInterval(() => server.closeIdleConnections(), 50);
      const deadline = new AbortController();
      const timedOut = await Promise.race([closed.then(() => false), sleep(shutdownTimeoutMs, true, { signal: deadline.signal }).catch(() => false)]);
      deadline.abort();
      clearInterval(sweeper);
      if (timedOut) {
        log.warn('shutdown timeout: closing remaining connections', { shutdownTimeoutMs });
        server.closeAllConnections();
        await closed;
      }
      for (const signal of signals) process.off(signal, onSignal);
      process.off('unhandledRejection', onRejection);
      process.off('uncaughtException', onException);
      log.info('stopped');
      if (exit) process.exit();
    })();
    return shuttingDown;
  }

  return {
    server,
    port: boundPort,
    shutdown,
    get ready() {
      return !shuttingDown;
    },
    [Symbol.asyncDispose]: () => shutdown('dispose'),
  };
}
