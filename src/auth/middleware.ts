import type { Context, Middleware } from '../http/app.ts';
import { HttpError } from '../http/app.ts';
import type { Accounts } from './accounts.ts';
import { claimList, type JwtClaims, looksLikeJwt, type OidcVerifier, TokenError } from './oidc.ts';

export interface AuthUser {
  id: string;
  email: string | undefined;
  roles: readonly string[];
  via: 'session' | 'oidc';
  /** Session id (hash of the token) for session users. */
  sessionId?: string;
  /** Verified token claims for OIDC users. */
  claims?: JwtClaims;
}

export interface AuthenticateOptions {
  accounts?: Accounts;
  oidc?: OidcVerifier;
  /** Claim holding OIDC roles, dot-separated for nested claims. Default `roles`; Keycloak: `realm_access.roles`. */
  rolesClaim?: string;
  /** Accept the session token from this cookie (only with `accounts`). Default SESSION_COOKIE. False disables cookies. */
  cookie?: string | false;
  /** Extra origins (e.g. a separate frontend) allowed to send cookie-authenticated unsafe requests; others get 403 (CSRF). Bearer tokens are exempt. */
  allowedOrigins?: readonly string[];
}

/** `__Host-` prefix: the browser only accepts it with Secure, Path=/ and no Domain, so subdomains cannot set or overwrite it. */
export const SESSION_COOKIE = '__Host-pailstack_session';

const USER = 'user';
const SAFE_METHODS = new Set(['GET', 'HEAD', 'OPTIONS']);

const challenge = (error?: string) => ({
  'www-authenticate': error ? `Bearer realm="pailstack", error="${error}"` : 'Bearer realm="pailstack"',
});

/** The authenticated user, if any. */
export const currentUser = (ctx: Context): AuthUser | undefined => ctx.state.get(USER) as AuthUser | undefined;

/** 401 unless a user is authenticated. */
export function requireUser(ctx: Context): AuthUser {
  const user = currentUser(ctx);
  if (!user) throw new HttpError(401, 'Authentication required', undefined, challenge());
  return user;
}

/** 401 without a user, 403 unless the user has at least one of `roles`. */
export function requireRole(ctx: Context, ...roles: string[]): AuthUser {
  const user = requireUser(ctx);
  if (!roles.some((role) => user.roles.includes(role))) throw new HttpError(403, 'Forbidden');
  return user;
}

export function readCookie(request: Request, name: string): string | undefined {
  for (const part of (request.headers.get('cookie') ?? '').split(';')) {
    const index = part.indexOf('=');
    if (index > 0 && part.slice(0, index).trim() === name) return part.slice(index + 1).trim();
  }
  return undefined;
}

export function sessionCookie(token: string, maxAgeSeconds: number, name = SESSION_COOKIE): string {
  return `${name}=${token}; Path=/; Max-Age=${Math.max(0, Math.floor(maxAgeSeconds))}; HttpOnly; Secure; SameSite=Lax`;
}

export const clearSessionCookie = (name = SESSION_COOKIE): string => sessionCookie('', 0, name);

/**
 * CSRF check for cookie-authenticated unsafe requests, trusting only headers a page cannot forge:
 * an allowed Origin passes; else Fetch Metadata decides (only `Sec-Fetch-Site: same-origin`
 * passes); else the Origin must match `Host` (a rewriting proxy needs `allowedOrigins`).
 * Neither Origin nor Fetch Metadata: rejected.
 */
function sameOriginAllowed(request: Request, allowed: readonly string[]): boolean {
  const origin = request.headers.get('origin');
  const usable = origin !== null && origin !== 'null';
  if (usable && allowed.includes(origin)) return true;
  const site = request.headers.get('sec-fetch-site');
  if (site !== null) return site === 'same-origin';
  if (!usable) return false;
  const host = request.headers.get('host');
  return host !== null && URL.parse(origin)?.host === host.trim().toLowerCase();
}

/** Resolves the caller from a Bearer token (session token or, with `oidc`, JWT) or the session cookie. Anonymous requests pass; an invalid bearer token gets 401. */
export function authenticate(options: AuthenticateOptions): Middleware {
  const { accounts, oidc, rolesClaim = 'roles', cookie = SESSION_COOKIE, allowedOrigins = [] } = options;
  if (!accounts && !oidc) throw new Error('authenticate() needs accounts and/or oidc');

  const fromSession = async (token: string): Promise<AuthUser | undefined> => {
    const result = await accounts?.authenticate(token);
    return result ? { id: result.user.id, email: result.user.email, roles: result.user.roles, via: 'session', sessionId: result.session.id } : undefined;
  };

  return async (ctx, next) => {
    const header = ctx.request.headers.get('authorization');
    if (header !== null) {
      const match = /^Bearer[ ]+([\w.~+/-]+=*)$/i.exec(header);
      if (!match) throw new HttpError(401, 'Malformed Authorization header', undefined, challenge('invalid_request'));
      const token = match[1]!;
      let user: AuthUser | undefined;
      if (oidc && looksLikeJwt(token)) {
        try {
          const claims = await oidc.verify(token);
          const email = typeof claims.email === 'string' ? claims.email : undefined;
          user = { id: claims.sub, email, roles: claimList(claims, rolesClaim), via: 'oidc', claims };
        } catch (error) {
          if (!(error instanceof TokenError)) throw error;
          ctx.log.info('bearer token rejected', { reason: error.message });
        }
      } else {
        user = await fromSession(token);
      }
      if (!user) throw new HttpError(401, 'Invalid or expired token', undefined, challenge('invalid_token'));
      ctx.state.set(USER, user);
      return next();
    }

    const token = accounts && cookie ? readCookie(ctx.request, cookie) : undefined;
    if (token) {
      if (!SAFE_METHODS.has(ctx.request.method) && !sameOriginAllowed(ctx.request, allowedOrigins)) {
        throw new HttpError(403, 'Cross-origin request rejected');
      }
      const user = await fromSession(token);
      if (user) ctx.state.set(USER, user);
    }
    return next();
  };
}
