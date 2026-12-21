import {
  App,
  accessLog,
  cors,
  type Database,
  HttpError,
  isoIn,
  type Logger,
  limitedBody,
  MemoryLimiter,
  rateLimit,
  requireBearer,
  safeContentType,
  securityHeaders,
  userContentResponse,
  ValidationError,
} from '../../src/index.ts';

export interface Todo {
  title: string;
  done: boolean;
  tags: string[];
  priority: number;
}

// Any Standard Schema (zod, valibot, arktype) works here too; a plain function keeps it dependency-free.
export function parseTodo(input: unknown): Todo {
  const t = input as Partial<Todo> | null;
  if (typeof t?.title !== 'string' || !t.title.trim()) throw new ValidationError('title is required');
  return {
    title: t.title.trim(),
    done: t.done === true,
    tags: Array.isArray(t.tags) ? t.tags.filter((x) => typeof x === 'string') : [],
    priority: typeof t.priority === 'number' ? t.priority : 0,
  };
}

export interface TodoAppOptions {
  /** Bearer token for /admin/* and /audit. Unset: those endpoints answer 403. */
  adminToken?: string | undefined;
  /** Bearer token for writes on /todos and /files. Unset: writes answer 403. Real apps would use `Accounts` + `authenticate()`. */
  writeToken?: string | undefined;
  /** Upload limit for POST /files; uploads stream to S3 (multipart), so this is a policy, not a memory bound. Default 100 MiB. */
  maxUploadBytes?: number;
  /** Requests per client address and minute (token bucket, per replica). Default 300; 0 disables. */
  requestsPerMinute?: number;
  /** Proxy hops in front of the app whose X-Forwarded-For is trusted (see AppOptions.trustProxy). Default 0. */
  trustProxy?: number;
  /** Browser origins allowed to call the API (CORS). Default: none. */
  corsOrigins?: readonly string[];
  logger?: Logger;
}

const MIN_TOKEN_LENGTH = 32;
const SAFE_METHODS = new Set(['GET', 'HEAD', 'OPTIONS']);
const WRITE_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);
const WRITE_PATHS = /^\/(?:todos|files)(?:\/|$)/;

export function createTodoApp(
  db: Database,
  { adminToken, writeToken, maxUploadBytes = 100 * 1024 ** 2, requestsPerMinute = 300, trustProxy = 0, corsOrigins = [], logger }: TodoAppOptions = {},
): App {
  for (const [name, token] of [
    ['ADMIN_TOKEN', adminToken],
    ['WRITE_TOKEN', writeToken],
  ] as const) {
    if (token !== undefined && token.length < MIN_TOKEN_LENGTH) {
      throw new Error(`${name} must be at least ${MIN_TOKEN_LENGTH} characters (e.g. openssl rand -hex 32)`);
    }
  }
  const todos = db.collection<Todo>('todos', {
    schema: parseTodo,
    indexes: {
      done: (t) => t.done,
      tag: (t) => t.tags,
      priority: (t) => t.priority,
      // Compound: open/done first, then priority, so "open todos, most urgent first" is one listing.
      status_priority: { fields: (t) => [t.done, t.priority], desc: true },
    },
    unique: { title: (t) => t.title.toLowerCase() },
  });
  // Likes are hot values that many replicas change at once: a sharded counter, not a field.
  const likes = db.counter('todo-likes');
  const audit = db.log<{
    method: string;
    path: string;
    status: number;
    ms: number;
  }>('requests');

  const app = new App(db, { trustProxy, ...(logger && { logger }) })
    .use(accessLog())
    .use(securityHeaders())
    .use(cors({ origins: corsOrigins }));
  if (requestsPerMinute > 0)
    app.use(
      rateLimit({
        limiter: new MemoryLimiter({
          name: 'requests',
          capacity: requestsPerMinute,
          windowSeconds: 60,
        }),
      }),
    );
  return app
    .use((ctx, next) => {
      // Safe by default: anonymous clients can read, writes need the write token.
      if (!SAFE_METHODS.has(ctx.request.method) && WRITE_PATHS.test(ctx.url.pathname)) requireBearer(ctx.request, writeToken);
      return next();
    })
    .use(async (ctx, next) => {
      const started = performance.now();
      const response = await next();
      const ms = Math.round(performance.now() - started);
      // Audit writes only; /todos and /files already passed the write-token check, elsewhere only successes count.
      const write = WRITE_METHODS.has(ctx.request.method);
      if (write && (WRITE_PATHS.test(ctx.url.pathname) || response.status < 400)) {
        // Fire-and-forget, but never let a failed audit write become an unhandled rejection.
        audit
          .append({
            method: ctx.request.method,
            path: ctx.url.pathname,
            status: response.status,
            ms,
          })
          .catch((error: unknown) => ctx.log.error('audit append failed', { error }));
      }
      response.headers.set('server-timing', `app;dur=${ms}`);
      return response;
    })
    .resource('/todos', todos)
    .get('/todos-by-priority', async ({ url }) => {
      const min = Number(url.searchParams.get('min') ?? 0);
      return Array.fromAsync(todos.range('priority', { gte: min, limit: 100 }), (d) => ({ id: d.id, ...d.data }));
    })
    .get('/todos-by-status', async ({ url }) => {
      const done = url.searchParams.get('done') ?? 'false';
      if (done !== 'true' && done !== 'false') throw new ValidationError('done must be true or false');
      const min = Number(url.searchParams.get('min') ?? 0);
      const hits = todos.range('status_priority', {
        prefix: [done === 'true'],
        gte: min,
        order: 'desc',
        limit: 100,
      });
      return Array.fromAsync(hits, (d) => ({ id: d.id, ...d.data }));
    })
    .post('/todos/:id/like', async ({ params }) => {
      const id = params.id!;
      await todos.require(id);
      await likes.add(id);
      return new Response(null, { status: 204 });
    })
    .get('/todos/:id/likes', async ({ params }) => ({
      likes: await likes.value(params.id!),
    }))
    .post('/admin/reindex', async ({ db, request }) => {
      requireBearer(request, adminToken);
      await using lock = await db.lock('reindex', { ttlSeconds: 300 });
      // `return await`: the lock must stay held until the reindex has finished.
      return await todos.reindex({ signal: lock.signal });
    })
    .get('/audit', ({ url, request }) => {
      requireBearer(request, adminToken);
      // Oldest first, 100 per page: ?after=<id> pages on, ?since=<ISO instant> or ?minutes=<n>
      // starts at a recent point (a listing only reads forward, so that is the "newest" view).
      const query = url.searchParams;
      const minutes = query.get('minutes');
      if (minutes !== null && !/^[1-9]\d{0,5}$/.test(minutes)) throw new ValidationError('minutes must be a whole number from 1 to 999999');
      const since = minutes !== null ? isoIn(-Number(minutes) * 60) : (query.get('since') ?? undefined);
      const after = query.get('after') ?? undefined;
      if ([minutes, query.get('since'), after].filter((v) => v !== null && v !== undefined).length > 1) {
        throw new ValidationError('use one of after, since and minutes');
      }
      return Array.fromAsync(audit.read({ after, since, limit: 100 }));
    })
    .post('/admin/export', async ({ request }) => {
      requireBearer(request, adminToken);
      // NDJSON (gzip) into the bucket at exports/todos.ndjson.gz, for DuckDB or a warehouse.
      return todos.exportTo({ gzip: true });
    })
    .post('/files', async ({ request, db }) => {
      // Streams straight to S3 (multipart beyond 8 MiB), size-limited on the way; only inert
      // types are kept, everything else becomes octet-stream.
      const { id, size } = await db.blobs.putStream(limitedBody(request, maxUploadBytes), {
        contentType: safeContentType(request.headers.get('content-type')),
        maxBytes: maxUploadBytes,
        signal: request.signal,
      });
      return Response.json({ id, size }, { status: 201 });
    })
    .get('/files/:id', async ({ params, db }) => {
      const id = params.id!;
      const blob = await db.blobs.stream(id);
      if (!blob) throw new HttpError(404, 'Not found');
      return userContentResponse(blob.body, blob.contentType, id, {
        size: blob.size,
      });
    });
}
