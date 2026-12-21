import type { Middleware } from './app.ts';

/** Sets headers on a response, cloning it first if its headers are immutable (e.g. fetch results). */
export function withHeaders(response: Response, headers: Record<string, string>, { overwrite = false } = {}): Response {
  const apply = (target: Headers) => {
    for (const [name, value] of Object.entries(headers)) if (overwrite || !target.has(name)) target.set(name, value);
  };
  try {
    apply(response.headers);
    return response;
  } catch {
    const copy = new Response(response.body, response);
    apply(copy.headers);
    return copy;
  }
}

/** One info line per request: method, path, status, duration. Probes are not logged. */
export function accessLog(): Middleware {
  return async (ctx, next) => {
    const started = performance.now();
    const response = await next();
    ctx.log.info('request', {
      method: ctx.request.method,
      path: ctx.url.pathname,
      status: response.status,
      durationMs: Math.round(performance.now() - started),
    });
    return response;
  };
}

/** Safe default headers for API responses (handler values win). Enable `hsts` only if the app is HTTPS-only. */
export function securityHeaders({ hsts = false }: { hsts?: boolean } = {}): Middleware {
  const defaults: Record<string, string> = {
    'x-content-type-options': 'nosniff',
    'x-frame-options': 'DENY',
    'referrer-policy': 'no-referrer',
    'cross-origin-opener-policy': 'same-origin',
    'content-security-policy': "default-src 'none'; frame-ancestors 'none'",
    'cache-control': 'no-store',
    ...(hsts && { 'strict-transport-security': 'max-age=31536000; includeSubDomains' }),
  };
  return async (_ctx, next) => withHeaders(await next(), defaults);
}

export interface CorsOptions {
  /** Allowed origins (exact match), or '*' for any origin without credentials. */
  origins: readonly string[] | '*';
  methods?: readonly string[];
  headers?: readonly string[];
  exposeHeaders?: readonly string[];
  credentials?: boolean;
  maxAgeSeconds?: number;
}

/** CORS including preflight; disallowed origins simply get no CORS headers. */
export function cors({
  origins,
  methods = ['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'],
  headers = ['content-type', 'authorization', 'if-match', 'if-none-match'],
  exposeHeaders = ['etag', 'location', 'x-request-id'],
  credentials = false,
  maxAgeSeconds = 600,
}: CorsOptions): Middleware {
  if (origins === '*' && credentials) throw new Error('CORS: credentials cannot be combined with origins "*"');
  const allowed = origins === '*' ? undefined : new Set(origins);
  return async (ctx, next) => {
    const origin = ctx.request.headers.get('origin');
    const ok = origin !== null && (allowed === undefined || allowed.has(origin));
    const common: Record<string, string> = ok
      ? {
          'access-control-allow-origin': allowed === undefined ? '*' : origin,
          ...(credentials && { 'access-control-allow-credentials': 'true' }),
        }
      : {};
    if (ctx.request.method === 'OPTIONS' && ctx.request.headers.has('access-control-request-method')) {
      return new Response(null, {
        status: 204,
        headers: ok
          ? {
              ...common,
              vary: 'Origin',
              'access-control-allow-methods': methods.join(', '),
              'access-control-allow-headers': headers.join(', '),
              'access-control-max-age': String(maxAgeSeconds),
            }
          : { vary: 'Origin' },
      });
    }
    const response = await next();
    const vary = response.headers.get('vary');
    const varyOrigin = vary && !/(^|,)\s*(origin|\*)\s*(,|$)/i.test(vary) ? `${vary}, Origin` : (vary ?? 'Origin');
    return withHeaders(
      response,
      { ...common, ...(ok && { 'access-control-expose-headers': exposeHeaders.join(', ') }), vary: varyOrigin },
      { overwrite: true },
    );
  };
}
