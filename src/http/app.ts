import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { isIP } from 'node:net';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { Collection, Doc } from '../db/collection.ts';
import type { Database } from '../db/database.ts';
import {
  AuthenticationError,
  ConflictError,
  ForbiddenError,
  LockedError,
  NotFoundError,
  RateLimitedError,
  TooLargeError,
  UnavailableError,
  ValidationError,
} from '../errors.ts';
import { ulid } from '../ids.ts';
import { createLogger, type Logger } from '../logger.ts';

export class HttpError extends Error {
  override name = 'HttpError';
  readonly status: number;
  readonly details: unknown;
  /** Extra response headers, e.g. `www-authenticate` on 401. */
  readonly headers: Record<string, string>;
  constructor(status: number, message: string, details?: unknown, headers: Record<string, string> = {}) {
    super(message);
    this.status = status;
    this.details = details;
    this.headers = headers;
  }
}

export interface Context {
  request: Request;
  url: URL;
  params: Record<string, string | undefined>;
  db: Database;
  /** Per-request scratch space for middleware (auth user, timings, ...). */
  state: Map<string, unknown>;
  /** From a valid incoming `x-request-id`, or generated; echoed in the response. */
  requestId: string;
  /** Logger with `requestId` attached. */
  log: Logger;
  /** Client address (see `trustProxy`); undefined when unknown, e.g. `app.fetch()` without connection info. */
  ip: string | undefined;
  /** Parsed JSON body (400 on invalid JSON, 413 above the limit). */
  json<T = unknown>(): Promise<T>;
}

export type Handler = (ctx: Context) => unknown;
export type Middleware = (ctx: Context, next: () => Promise<Response>) => Response | Promise<Response>;

interface Route {
  method: string;
  pattern: URLPattern;
  handler: Handler;
}

const MAX_JSON_BYTES = 1 << 20;
const REQUEST_ID = /^[\w.:-]{1,128}$/;

export interface AppOptions {
  logger?: Logger;
  /** Reverse proxies in front whose `X-Forwarded-For` entries are trusted. 0 (default) ignores the forgeable header. */
  trustProxy?: number;
}

/** Connection details the HTTP bridge knows but a fetch `Request` does not carry. */
export interface ConnectionInfo {
  remoteAddress?: string | undefined;
}

/** Fetch-style app: `app.fetch(Request) -> Response`, so it runs on node:http and is testable without a socket. */
export class App {
  readonly db: Database;
  readonly log: Logger;
  readonly #routes: Route[] = [];
  readonly #middleware: Middleware[] = [];
  readonly #probes = new Map<string, () => Response | Promise<Response>>();
  readonly #trustProxy: number;

  constructor(db: Database, { logger = createLogger(), trustProxy = 0 }: AppOptions = {}) {
    if (!Number.isInteger(trustProxy) || trustProxy < 0) throw new RangeError('trustProxy must be a non-negative integer');
    this.db = db;
    this.log = logger;
    this.#trustProxy = trustProxy;
  }

  /** Endpoints answered before routing and middleware (health checks: no auth, no access log). */
  probe(path: string, handler: () => Response | Promise<Response>): this {
    this.#probes.set(path, handler);
    return this;
  }

  use(middleware: Middleware): this {
    this.#middleware.push(middleware);
    return this;
  }

  route(method: string, path: string, handler: Handler): this {
    this.#routes.push({ method: method.toUpperCase(), pattern: new URLPattern({ pathname: path }), handler });
    return this;
  }

  get = (path: string, handler: Handler) => this.route('GET', path, handler);
  post = (path: string, handler: Handler) => this.route('POST', path, handler);
  put = (path: string, handler: Handler) => this.route('PUT', path, handler);
  patch = (path: string, handler: Handler) => this.route('PATCH', path, handler);
  delete = (path: string, handler: Handler) => this.route('DELETE', path, handler);

  /**
   * REST endpoints for a collection. Responses carry the document ETag; a stale `If-Match` on
   * PUT/PATCH/DELETE yields 412 (an S3 conditional write).
   *
   *   GET    /path?limit=&after=        list (cursor = last id)
   *   GET    /path?by=<index>&value=    lookup via index (value parsed as JSON if possible; a JSON array is a tuple only for compound indexes)
   *   POST   /path                      create
   *   GET    /path/:id                  read
   *   PUT    /path/:id                  replace
   *   PATCH  /path/:id                  shallow merge
   *   DELETE /path/:id                  delete
   */
  resource<T extends object>(path: string, collection: Collection<T>): this {
    const item = `${path}/:id`;
    const id = (ctx: Context) => ctx.params.id!;
    // If-Match (RFC 9110 13.1.1): `*` pins the current version, lists match strongly (weak tags never). No match is 412.
    const ifMatch = async (ctx: Context): Promise<string | undefined> => {
      const tags = parseEtags(ctx.request.headers.get('if-match'));
      if (tags === undefined) return undefined;
      const current = await collection.get(id(ctx));
      const matches = current && (tags === '*' || tags.some((t) => !t.weak && t.tag === current.etag));
      if (!matches) throw new HttpError(412, 'Precondition failed');
      return current.etag;
    };
    const precondition = async <R>(work: () => Promise<R>): Promise<R> => {
      try {
        return await work();
      } catch (error) {
        if (error instanceof ConflictError && error.cause === 'stale') throw new HttpError(412, error.message);
        throw error;
      }
    };

    return this.get(path, async (ctx) => {
      const q = ctx.url.searchParams;
      const limit = parseLimit(q.get('limit'));
      const by = q.get('by');
      const docs = by
        ? collection.findBy(by, parseValue(q.get('value') ?? '', collection.isCompound(by)), { limit })
        : collection.scan({ after: q.get('after') ?? undefined, limit });
      const items = (await Array.fromAsync(docs)).map(represent);
      return { items, next: !by && items.length === limit ? items.at(-1)?.id : undefined };
    })
      .post(path, async (ctx) => {
        const doc = await collection.create(await ctx.json());
        return withDoc(doc, 201, { location: `${ctx.url.pathname}/${doc.id}` });
      })
      .get(item, async (ctx) => {
        const doc = await collection.require(id(ctx));
        // If-None-Match (RFC 9110 13.1.2): weak comparison (parseEtags drops `W/`), `*` matches any document.
        const tags = parseEtags(ctx.request.headers.get('if-none-match'));
        if (tags === '*' || tags?.some((t) => t.tag === doc.etag)) return new Response(null, { status: 304, headers: { etag: doc.etag } });
        return withDoc(doc);
      })
      .put(item, async (ctx) => {
        const body = await ctx.json();
        const condition = await ifMatch(ctx);
        return withDoc(await precondition(() => collection.replace(id(ctx), body, { ifMatch: condition })));
      })
      .patch(item, async (ctx) => {
        const patch = await ctx.json<Partial<T>>();
        if (typeof patch !== 'object' || patch === null || Array.isArray(patch)) throw new HttpError(400, 'Expected a JSON object');
        const condition = await ifMatch(ctx);
        return withDoc(await precondition(() => collection.update(id(ctx), (data) => ({ ...data, ...patch }), { ifMatch: condition })));
      })
      .delete(item, async (ctx) => {
        const condition = await ifMatch(ctx);
        const deleted = await precondition(() => collection.delete(id(ctx), { ifMatch: condition }));
        if (!deleted) throw new HttpError(404, 'Not found');
        return new Response(null, { status: 204 });
      });
  }

  fetch = async (request: Request, connection: ConnectionInfo = {}): Promise<Response> => {
    const url = new URL(request.url);
    const probe = this.#probes.get(url.pathname);
    if (probe && (request.method === 'GET' || request.method === 'HEAD')) return probe();

    const incoming = request.headers.get('x-request-id');
    const requestId = incoming && REQUEST_ID.test(incoming) ? incoming : ulid();
    const log = this.log.child({ requestId });
    const ip = clientAddress(request.headers, connection.remoteAddress, this.#trustProxy);
    let response = await this.#dispatch(request, url, requestId, log, ip);
    if (request.method === 'HEAD' && response.body) {
      // HEAD answers GET routes: release the body (e.g. an open S3 stream) instead of leaking it.
      await response.body.cancel().catch(() => {});
      response = new Response(null, response);
    }
    try {
      response.headers.set('x-request-id', requestId);
      return response;
    } catch {
      const copy = new Response(response.body, response);
      copy.headers.set('x-request-id', requestId);
      return copy;
    }
  };

  async #dispatch(request: Request, url: URL, requestId: string, log: Logger, ip: string | undefined): Promise<Response> {
    const matches = this.#routes.flatMap((route) => {
      const m = route.pattern.exec(url);
      return m ? [{ route, params: m.pathname.groups }] : [];
    });
    const match = matches.find((m) => m.route.method === request.method || (request.method === 'HEAD' && m.route.method === 'GET'));

    const ctx: Context = {
      request,
      url,
      params: match?.params ?? {},
      db: this.db,
      state: new Map(),
      requestId,
      log,
      ip,
      json: () => readJson(request),
    };

    const endpoint = async (): Promise<Response> => {
      if (!match) {
        if (matches.length) {
          const allow = [...new Set(matches.map((m) => m.route.method))].join(', ');
          return problem(405, 'Method not allowed', undefined, { allow });
        }
        return problem(404, 'Not found');
      }
      try {
        return toResponse(await match.route.handler(ctx));
      } catch (error) {
        // Converted here, inside the chain, so middleware also sees error responses.
        return errorResponse(error, log);
      }
    };

    // Convert a throwing middleware's error at its own level so outer ones (CORS, headers, log) still decorate it.
    const chain = this.#middleware.reduceRight<() => Promise<Response>>(
      (next, middleware) => async () => {
        try {
          return await middleware(ctx, next);
        } catch (error) {
          return errorResponse(error, log);
        }
      },
      endpoint,
    );

    try {
      return await chain();
    } catch (error) {
      return errorResponse(error, log);
    }
  }

  /** Request listener for node:http / node:https servers. */
  nodeHandler(): (req: IncomingMessage, res: ServerResponse) => void {
    return (req, res) => void this.#bridge(req, res);
  }

  /** Serve on node:http (development, tests). For production use `serve()`. Supports `await using`. */
  async listen(port: number, hostname = '0.0.0.0'): Promise<Server> {
    const server = createServer(this.nodeHandler());
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    server.once('error', reject).listen(port, hostname, () => resolve());
    await promise;
    return server;
  }

  async #bridge(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const controller = new AbortController();
    res.once('close', () => controller.abort());
    try {
      const headers = new Headers();
      for (let i = 0; i < req.rawHeaders.length; i += 2) headers.append(req.rawHeaders[i]!, req.rawHeaders[i + 1]!);
      const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
      const url = requestUrl(req.url);
      if (!url) {
        res.writeHead(400).end();
        return;
      }
      const request = new Request(url, {
        method: req.method ?? 'GET',
        headers,
        body: hasBody ? (Readable.toWeb(req) as ReadableStream<Uint8Array>) : undefined,
        duplex: 'half',
        signal: controller.signal,
      });
      const response = await this.fetch(request, { remoteAddress: req.socket.remoteAddress });

      res.statusCode = response.status;
      for (const [name, value] of response.headers) if (name !== 'set-cookie') res.setHeader(name, value);
      const cookies = response.headers.getSetCookie();
      if (cookies.length) res.setHeader('set-cookie', cookies);
      if (response.body && req.method !== 'HEAD') await pipeline(Readable.fromWeb(response.body), res);
      else {
        await response.body?.cancel().catch(() => {});
        res.end();
      }
    } catch (error) {
      if (!controller.signal.aborted) this.log.error('response failed', { error, method: req.method, path: req.url });
      if (!res.headersSent) res.writeHead(500).end();
      else res.destroy(error as Error);
    }
  }
}

/** Reads a body of at most `maxBytes`, counted while streaming (chunked bodies have no Content-Length); 413 beyond. */
export async function readBytes(request: Request, { maxBytes }: { maxBytes: number }): Promise<Uint8Array> {
  const tooLarge = () => new HttpError(413, `Payload too large (limit ${maxBytes} bytes)`);
  if (Number(request.headers.get('content-length') ?? 0) > maxBytes) throw tooLarge();
  const chunks: Uint8Array[] = [];
  let size = 0;
  if (request.body) {
    const reader = request.body.getReader();
    for (let r = await reader.read(); !r.done; r = await reader.read()) {
      size += r.value.byteLength;
      if (size > maxBytes) {
        await reader.cancel();
        throw tooLarge();
      }
      chunks.push(r.value);
    }
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

/** Request target to URL on a fixed origin. `//host/admin` stays a literal path (not protocol-relative); Host is never trusted. */
export function requestUrl(target: string | undefined): URL | null {
  if (target === undefined) return null;
  if (target.startsWith('/')) return URL.parse(`http://localhost${target}`);
  const absolute = URL.parse(target); // absolute-form, e.g. from forward proxies
  if (!absolute || (absolute.protocol !== 'http:' && absolute.protocol !== 'https:')) return null;
  return URL.parse(`http://localhost${absolute.pathname}${absolute.search}`);
}

/**
 * Client address. With `trustProxy = n` it is the n-th entry from the right (socket peer counted
 * last); entries further left are client-controlled. Invalid entries yield undefined, not a forged key.
 */
export function clientAddress(headers: Headers, remoteAddress: string | undefined, trustProxy = 0): string | undefined {
  const chain =
    trustProxy > 0
      ? (headers.get('x-forwarded-for') ?? '')
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
      : [];
  if (remoteAddress !== undefined) chain.push(remoteAddress);
  const candidate = chain.at(-1 - trustProxy) ?? chain[0];
  return candidate === undefined ? undefined : normalizeIp(candidate);
}

/** Strips IPv4-mapped IPv6 prefixes and zone ids; undefined if not an IP address. */
export function normalizeIp(raw: string): string | undefined {
  let ip = raw.trim().replace(/%.*$/, '');
  if (/^\[.*\](:\d+)?$/.test(ip)) ip = ip.slice(1, ip.indexOf(']'));
  const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(ip);
  if (mapped) ip = mapped[1]!;
  return isIP(ip) ? ip.toLowerCase() : undefined;
}

async function readJson<T>(request: Request): Promise<T> {
  const bytes = await readBytes(request, { maxBytes: MAX_JSON_BYTES });
  try {
    return JSON.parse(new TextDecoder().decode(bytes)) as T;
  } catch {
    throw new HttpError(400, 'Invalid JSON body');
  }
}

/** `?limit=`: integer 1..max, default when absent. */
/** An If-Match / If-None-Match value: `*` or entity tags with weakness. Malformed members are skipped. */
export function parseEtags(header: string | null): '*' | { tag: string; weak: boolean }[] | undefined {
  if (header === null) return undefined;
  if (header.trim() === '*') return '*';
  return Array.from(header.matchAll(/(W\/)?("[\x21\x23-\x7e\x80-\xff]*")/g), (m) => ({ tag: m[2]!, weak: m[1] !== undefined }));
}

export function parseLimit(raw: string | null, { fallback = 50, max = 1000 } = {}): number {
  if (raw === null) return fallback;
  const limit = Number(raw);
  if (!/^\d+$/.test(raw) || limit < 1 || limit > max) throw new HttpError(400, `limit must be an integer from 1 to ${max}`);
  return limit;
}

type Scalar = string | number | boolean | null;
const isScalar = (value: unknown): value is Scalar => value === null || ['string', 'number', 'boolean'].includes(typeof value);

/** `?value=` as a JSON scalar, or for a compound index an array of scalars; anything else is the raw string. */
const parseValue = (raw: string, compound: boolean): Scalar | Scalar[] => {
  try {
    const value: unknown = JSON.parse(raw);
    if (isScalar(value)) return value;
    if (compound && Array.isArray(value) && value.length > 0 && value.every(isScalar)) return value;
  } catch {}
  return raw;
};

const represent = <T>({ etag: _etag, data, ...meta }: Doc<T>) => ({ ...meta, data });

const withDoc = <T>(doc: Doc<T>, status = 200, headers: Record<string, string> = {}) =>
  Response.json(represent(doc), { status, headers: { etag: doc.etag, ...headers } });

function toResponse(value: unknown): Response {
  if (value instanceof Response) return value;
  if (value === undefined) return new Response(null, { status: 204 });
  if (typeof value === 'string') return new Response(value, { headers: { 'content-type': 'text/plain; charset=utf-8' } });
  return Response.json(value);
}

/** RFC 9457 problem details. */
function problem(status: number, title: string, details?: unknown, headers: Record<string, string> = {}): Response {
  return Response.json(
    { status, title, ...(details !== undefined && { details }) },
    { status, headers: { 'content-type': 'application/problem+json', ...headers } },
  );
}

function errorResponse(error: unknown, log: Logger): Response {
  if (error instanceof HttpError) return problem(error.status, error.message, error.details, error.headers);
  if (error instanceof NotFoundError) return problem(404, error.message);
  if (error instanceof ValidationError) return problem(400, error.message, error.issues);
  if (error instanceof ConflictError) return problem(409, error.message);
  if (error instanceof LockedError) return problem(423, error.message);
  if (error instanceof TooLargeError) return problem(413, error.message);
  if (error instanceof AuthenticationError) return problem(401, error.message, undefined, { 'www-authenticate': 'Bearer realm="pailstack"' });
  if (error instanceof ForbiddenError) return problem(403, error.message);
  if (error instanceof RateLimitedError) return problem(429, error.message, undefined, { 'retry-after': String(error.retryAfterSeconds) });
  if (error instanceof UnavailableError) {
    log.warn('dependency unavailable', { error });
    return problem(503, error.message, undefined, { 'retry-after': String(error.retryAfterSeconds) });
  }
  log.error('unhandled error', { error });
  return problem(500, 'Internal server error');
}
