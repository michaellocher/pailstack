import { type App, type Context, HttpError } from '../http/app.ts';
import { secondsUntil } from '../time.ts';
import type { Accounts, LoginResult } from './accounts.ts';
import { clearSessionCookie, readCookie, requireUser, SESSION_COOKIE, sessionCookie } from './middleware.ts';
import type { OidcLogin } from './oidc-login.ts';

export interface AuthRoutesOptions {
  /** Route prefix. Default `/auth`. */
  prefix?: string;
  /** Allow self-service sign-up via `POST <prefix>/register`. Default false. */
  registration?: boolean;
  /** Also deliver the session as a cookie on login (browser apps). Default true. */
  cookie?: boolean;
  cookieName?: string;
}

const client = (ctx: Context) => ({ ip: ctx.ip, userAgent: ctx.request.headers.get('user-agent') ?? undefined });

const body = async (ctx: Context): Promise<Record<string, unknown>> => {
  const value = await ctx.json();
  if (typeof value !== 'object' || value === null || Array.isArray(value)) throw new HttpError(400, 'Expected a JSON object');
  return value as Record<string, unknown>;
};

const str = (input: Record<string, unknown>, name: string): string => {
  const value = input[name];
  if (typeof value !== 'string') throw new HttpError(400, `"${name}" must be a string`);
  return value;
};

const noStore = { 'cache-control': 'no-store' };

/** JSON response carrying a new session; with `cookie`, also as the session cookie. */
function issued(result: LoginResult, cookie: string | false): Response {
  const headers = new Headers(noStore);
  if (cookie) headers.append('set-cookie', sessionCookie(result.token, secondsUntil(result.session.absoluteExpiresAt), cookie));
  return Response.json(result, { headers });
}

const sessionToken = (ctx: Context, cookieName: string) =>
  /^Bearer[ ]+(\S+)$/i.exec(ctx.request.headers.get('authorization') ?? '')?.[1] ?? readCookie(ctx.request, cookieName);

const sessionUser = (ctx: Context) => {
  const user = requireUser(ctx);
  if (user.via !== 'session') throw new HttpError(400, 'Not a session of this application');
  return user;
};

/**
 * JSON endpoints for password accounts. Mount `authenticate({ accounts })` as middleware too.
 *
 *   POST <prefix>/register               {email, password, username?}   (only with `registration: true`)
 *   POST <prefix>/login                  {login, password} -> session, or {mfaRequired, challenge}
 *   POST <prefix>/login/mfa              {challenge, code} -> session (code: TOTP or recovery code)
 *   POST <prefix>/logout                                                 ends the current session
 *   POST <prefix>/logout-all                                             ends every session of the user
 *   POST <prefix>/password               {currentPassword, newPassword} -> new session (others revoked)
 *   POST <prefix>/password/forgot        {email} -> 202 always (token goes to `notify`)
 *   POST <prefix>/password/reset         {token, newPassword}
 *   POST <prefix>/email/verify/request                                   sends a new verification token
 *   POST <prefix>/email/verify           {token}
 *   POST <prefix>/mfa/totp/setup         -> {secret, uri}
 *   POST <prefix>/mfa/totp/confirm       {code} -> {recoveryCodes}
 *   POST <prefix>/mfa/totp/disable       {password} or {code}
 *   POST <prefix>/mfa/recovery-codes     {code} -> {recoveryCodes}
 *   GET  <prefix>/me
 */
export function authRoutes(app: App, accounts: Accounts, options: AuthRoutesOptions = {}): App {
  const { prefix = '/auth', registration = false, cookie = true, cookieName = SESSION_COOKIE } = options;
  const cookieFor = cookie ? cookieName : false;
  const cleared = () => new Response(null, { status: 204, headers: cookie ? { 'set-cookie': clearSessionCookie(cookieName) } : {} });
  const accepted = () => new Response(null, { status: 202 });

  if (registration) {
    app.post(`${prefix}/register`, async (ctx) => {
      const input = await body(ctx);
      const user = await accounts.register({
        email: str(input, 'email'),
        password: str(input, 'password'),
        ...(input.username !== undefined && { username: str(input, 'username') }),
      });
      return Response.json(user, { status: 201 });
    });
  }

  return app
    .post(`${prefix}/login`, async (ctx) => {
      const input = await body(ctx);
      const result = await accounts.login({ login: str(input, 'login'), password: str(input, 'password'), ...client(ctx) });
      return 'mfaRequired' in result ? Response.json(result, { headers: noStore }) : issued(result, cookieFor);
    })
    .post(`${prefix}/login/mfa`, async (ctx) => {
      const input = await body(ctx);
      return issued(await accounts.completeMfa({ challenge: str(input, 'challenge'), code: str(input, 'code'), ...client(ctx) }), cookieFor);
    })
    .post(`${prefix}/logout`, async (ctx) => {
      sessionUser(ctx);
      await accounts.logout(sessionToken(ctx, cookieName) ?? '');
      return cleared();
    })
    .post(`${prefix}/logout-all`, async (ctx) => {
      await accounts.logoutAll(sessionUser(ctx).id);
      return cleared();
    })
    .post(`${prefix}/password`, async (ctx) => {
      const user = sessionUser(ctx);
      const input = await body(ctx);
      return issued(await accounts.changePassword(user.id, str(input, 'currentPassword'), str(input, 'newPassword'), client(ctx)), cookieFor);
    })
    .post(`${prefix}/password/forgot`, async (ctx) => {
      await accounts.requestPasswordReset(str(await body(ctx), 'email'), client(ctx));
      return accepted();
    })
    .post(`${prefix}/password/reset`, async (ctx) => {
      const input = await body(ctx);
      await accounts.resetPassword(str(input, 'token'), str(input, 'newPassword'));
      return cleared();
    })
    .post(`${prefix}/email/verify/request`, async (ctx) => {
      await accounts.requestEmailVerification(sessionUser(ctx).id);
      return accepted();
    })
    .post(`${prefix}/email/verify`, async (ctx) => accounts.verifyEmail(str(await body(ctx), 'token')))
    .post(`${prefix}/mfa/totp/setup`, async (ctx) => Response.json(await accounts.beginTotp(sessionUser(ctx).id), { headers: noStore }))
    .post(`${prefix}/mfa/totp/confirm`, async (ctx) => {
      const user = sessionUser(ctx);
      return Response.json(await accounts.confirmTotp(user.id, str(await body(ctx), 'code')), { headers: noStore });
    })
    .post(`${prefix}/mfa/totp/disable`, async (ctx) => {
      const user = sessionUser(ctx);
      const input = await body(ctx);
      await accounts.disableTotp(user.id, {
        ...(typeof input.password === 'string' && { password: input.password }),
        ...(typeof input.code === 'string' && { code: input.code }),
      });
      return new Response(null, { status: 204 });
    })
    .post(`${prefix}/mfa/recovery-codes`, async (ctx) => {
      const user = sessionUser(ctx);
      return Response.json(await accounts.regenerateRecoveryCodes(user.id, str(await body(ctx), 'code')), { headers: noStore });
    })
    .get(`${prefix}/me`, (ctx) => {
      const { id, email, roles, via } = requireUser(ctx);
      return { id, email, roles, via };
    });
}

export interface OidcRoutesOptions {
  /** Route prefix. Default `/auth/oidc`. */
  prefix?: string;
  sessionCookieName?: string;
  /** Cookie holding the pending login's state. Default `__Host-pailstack_oidc`. */
  stateCookieName?: string;
  /** Where the provider sends the browser after logout. */
  postLogoutRedirectUri?: string;
}

/**
 * Browser endpoints for OIDC login. Requires `authenticate({ accounts, allowedOrigins })` as
 * middleware (POST endpoints are CSRF-checked there). The callback path must match `redirectUri`.
 *
 *   GET  <prefix>/login?returnTo=/path   302 to the provider (sets the state cookie)
 *   GET  <prefix>/callback               exchanges the code, sets the session cookie, 303 to returnTo
 *   POST <prefix>/link                   {returnTo?} -> {url}: link a provider identity to the signed-in user
 *   POST <prefix>/logout                 ends the local session -> {logoutUrl} at the provider (if any)
 */
export function oidcRoutes(app: App, accounts: Accounts, login: OidcLogin, options: OidcRoutesOptions = {}): App {
  const { prefix = '/auth/oidc', sessionCookieName = SESSION_COOKIE, stateCookieName = '__Host-pailstack_oidc', postLogoutRedirectUri } = options;
  const stateCookie = (state: string, expiresAt: string) => sessionCookie(state, secondsUntil(expiresAt), stateCookieName);

  return app
    .get(`${prefix}/login`, async (ctx) => {
      const start = await login.start({ returnTo: ctx.url.searchParams.get('returnTo') ?? '/' });
      return new Response(null, {
        status: 302,
        headers: { location: start.url, 'set-cookie': stateCookie(start.state, start.expiresAt), ...noStore },
      });
    })
    .get(`${prefix}/callback`, async (ctx) => {
      const result = await login.finish(ctx.url.searchParams, readCookie(ctx.request, stateCookieName), client(ctx));
      const headers = new Headers({ location: result.returnTo, ...noStore });
      headers.append('set-cookie', clearSessionCookie(stateCookieName));
      headers.append('set-cookie', sessionCookie(result.token, secondsUntil(result.session.absoluteExpiresAt), sessionCookieName));
      return new Response(null, { status: 303, headers });
    })
    .post(`${prefix}/link`, async (ctx) => {
      const user = sessionUser(ctx);
      const input = await body(ctx);
      const start = await login.start({ linkUserId: user.id, ...(typeof input.returnTo === 'string' && { returnTo: input.returnTo }) });
      return Response.json({ url: start.url }, { headers: { 'set-cookie': stateCookie(start.state, start.expiresAt), ...noStore } });
    })
    .post(`${prefix}/logout`, async (ctx) => {
      sessionUser(ctx);
      await accounts.logout(sessionToken(ctx, sessionCookieName) ?? '');
      const logoutUrl = await login.logoutUrl({ ...(postLogoutRedirectUri && { postLogoutRedirectUri }) });
      return Response.json({ logoutUrl: logoutUrl ?? null }, { headers: { 'set-cookie': clearSessionCookie(sessionCookieName) } });
    });
}
