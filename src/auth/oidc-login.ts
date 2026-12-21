import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { AuthenticationError, ConflictError, UnavailableError, ValidationError } from '../errors.ts';
import type { Accounts, ClientInfo, LoginResult } from './accounts.ts';
import { type JwtClaims, type OidcVerifier, TokenError } from './oidc.ts';
import { TOKEN_PATTERN } from './tokens.ts';

/**
 * OpenID Connect login (authorization code flow, PKCE S256, state, nonce) that ends in a local session.
 * The callback must present `state` in both the query and a `__Host-` cookie, binding it to the
 * browser that started the login. Identities link by issuer + subject, never by email alone.
 * Local TOTP is skipped: the provider is responsible for MFA.
 */

export interface OidcLoginOptions {
  /** Verifier for the provider; its audience must include `clientId`. */
  verifier: OidcVerifier;
  accounts: Accounts;
  clientId: string;
  clientSecret?: string;
  /** Default: `client_secret_basic` with a secret, `none` (public client) without. */
  tokenEndpointAuth?: 'client_secret_basic' | 'client_secret_post' | 'none';
  /** Absolute callback URL registered at the provider. */
  redirectUri: string;
  scopes?: readonly string[];
  /** Create an account on first login. A function can decide per login and assign roles. */
  autoProvision?: boolean | ((claims: JwtClaims) => { roles?: string[] } | false);
  /** Attach a first login to an existing account with the same email if the provider says it is verified. Default false. */
  linkVerifiedEmail?: boolean;
  /** Lifetime of a pending login. Default 10 minutes. */
  stateTtlSeconds?: number;
  /** Extra authorization parameters (e.g. `{ prompt: 'login' }`, `{ acr_values: '...' }`). */
  authorizationParams?: Record<string, string>;
}

export interface OidcLoginStart {
  /** Redirect the browser here. */
  url: string;
  /** Put this in the state cookie (see `oidcRoutes`). */
  state: string;
  expiresAt: string;
}

export interface OidcLoginResult extends LoginResult {
  /** Safe, same-origin path to continue at. */
  returnTo: string;
  claims: JwtClaims;
  /** Set when the login linked the identity to an already signed-in user. */
  linked: boolean;
}

const b64url = (bytes: Uint8Array) => Buffer.from(bytes).toString('base64url');
const sha256 = (value: string, algorithm = 'sha256') => createHash(algorithm).update(value).digest();

const hasControlOrBackslash = (s: string): boolean => [...s].some((c) => c.charCodeAt(0) <= 0x1f || c === '\x7f' || c === '\\');

/** Only same-origin absolute paths: `/x`, not `//host`, `/\host`, `https://...` or control characters. */
export function safeReturnPath(raw: unknown, fallback = '/'): string {
  if (typeof raw !== 'string' || raw.length > 2048) return fallback;
  if (!/^\/(?![/\\])/.test(raw) || hasControlOrBackslash(raw)) return fallback;
  return raw;
}

/** Hash for `at_hash`/`c_hash`: by the ID token's algorithm (OIDC Core 3.1.3.6; Ed25519 uses SHA-512). */
const HASH_FOR_ALG: Record<string, string> = {
  RS256: 'sha256',
  PS256: 'sha256',
  ES256: 'sha256',
  RS384: 'sha384',
  PS384: 'sha384',
  ES384: 'sha384',
  RS512: 'sha512',
  PS512: 'sha512',
  EdDSA: 'sha512',
  Ed25519: 'sha512',
};

export class OidcLogin {
  readonly #options: OidcLoginOptions;

  constructor(options: OidcLoginOptions) {
    if (!options.verifier.audiences.has(options.clientId)) throw new Error('The verifier audience must include clientId');
    if (!URL.parse(options.redirectUri)) throw new Error('redirectUri must be an absolute URL');
    this.#options = options;
  }

  get issuer(): string {
    return this.#options.verifier.issuer;
  }

  /** Begins a login (or, with `linkUserId`, linking an identity to a signed-in user). */
  async start({ returnTo, linkUserId }: { returnTo?: string; linkUserId?: string } = {}): Promise<OidcLoginStart> {
    const metadata = await this.#options.verifier.metadata();
    if (!metadata.authorization_endpoint || !metadata.token_endpoint) throw new UnavailableError('Provider does not support the authorization code flow');
    const methods = metadata.code_challenge_methods_supported;
    if (Array.isArray(methods) && !methods.includes('S256')) throw new UnavailableError('Provider does not support PKCE S256');

    const verifier = b64url(randomBytes(32));
    const nonce = b64url(randomBytes(32));
    const { token: state, expiresAt } = await this.#options.accounts.tokens.issue('oidc-login', this.#options.stateTtlSeconds ?? 600, {
      ...(linkUserId !== undefined && { userId: linkUserId }),
      data: { verifier, nonce, returnTo: safeReturnPath(returnTo), link: linkUserId !== undefined },
    });
    const url = new URL(metadata.authorization_endpoint);
    const params = {
      ...this.#options.authorizationParams,
      response_type: 'code',
      client_id: this.#options.clientId,
      redirect_uri: this.#options.redirectUri,
      scope: [...new Set(['openid', ...(this.#options.scopes ?? ['email', 'profile'])])].join(' '),
      state,
      nonce,
      code_challenge: b64url(sha256(verifier)),
      code_challenge_method: 'S256',
    };
    for (const [name, value] of Object.entries(params)) url.searchParams.set(name, value);
    return { url: url.href, state, expiresAt };
  }

  /** Handles the provider's redirect; `cookieState` is the state cookie set by `start()`. */
  async finish(query: URLSearchParams, cookieState: string | undefined, client: ClientInfo = {}): Promise<OidcLoginResult> {
    const error = query.get('error');
    if (error !== null) throw new AuthenticationError(`Login was not completed (${error.replaceAll(/[^\w.-]/g, '').slice(0, 64)})`);
    const state = query.get('state') ?? '';
    const code = query.get('code');
    if (!code || !TOKEN_PATTERN.test(state) || !cookieState || !equal(state, cookieState)) throw new AuthenticationError('Login state mismatch');
    const record = await this.#options.accounts.tokens.consume('oidc-login', state);
    if (!record) throw new AuthenticationError('Login expired or already used');
    const { verifier, nonce, returnTo, link } = record.data as { verifier: string; nonce: string; returnTo: string; link: boolean };

    const tokens = await this.#exchange(code, verifier);
    let verified: Awaited<ReturnType<OidcVerifier['verifyDetailed']>>;
    try {
      verified = await this.#options.verifier.verifyDetailed(tokens.idToken);
    } catch (e) {
      if (e instanceof TokenError) throw new AuthenticationError('Invalid ID token', { cause: e });
      throw e;
    }
    const { header, claims } = verified;
    this.#checkIdToken(claims, header, nonce, tokens.accessToken);

    const accounts = this.#options.accounts;
    let userId: string;
    let linked = false;
    const existing = await accounts.findByIdentity(this.issuer, claims.sub);
    if (link) {
      if (existing && existing.id !== record.userId) throw new ConflictError('This identity is linked to another account', { cause: 'exists' });
      if (!existing) await accounts.linkIdentity(record.userId!, this.issuer, claims.sub);
      userId = record.userId!;
      linked = true;
    } else if (existing) {
      userId = existing.id;
    } else {
      userId = await this.#firstLogin(claims);
    }
    const session = await accounts.createSession(userId, client);
    return { ...session, returnTo, claims, linked };
  }

  #checkIdToken(claims: JwtClaims, header: Record<string, unknown>, nonce: string, accessToken: string | undefined): void {
    const { clientId } = this.#options;
    const audiences = typeof claims.aud === 'string' ? [claims.aud] : claims.aud;
    if (!audiences.includes(clientId)) throw new AuthenticationError('ID token is not for this client');
    if ((audiences.length > 1 || claims.azp !== undefined) && claims.azp !== clientId) throw new AuthenticationError('ID token azp mismatch');
    if (typeof claims.nonce !== 'string' || !equal(claims.nonce, nonce)) throw new AuthenticationError('ID token nonce mismatch');
    const atHash = claims.at_hash;
    if (atHash !== undefined && accessToken !== undefined) {
      const algorithm = HASH_FOR_ALG[String(header.alg)];
      const digest = algorithm ? sha256(accessToken, algorithm) : undefined;
      if (!digest || typeof atHash !== 'string' || !equal(atHash, b64url(digest.subarray(0, digest.length / 2)))) {
        throw new AuthenticationError('ID token at_hash mismatch');
      }
    }
  }

  async #firstLogin(claims: JwtClaims): Promise<string> {
    const { accounts, autoProvision = false, linkVerifiedEmail = false } = this.#options;
    const email = typeof claims.email === 'string' ? claims.email : undefined;
    const emailVerified = claims.email_verified === true;
    if (email && emailVerified && linkVerifiedEmail) {
      const user = await accounts.findByEmail(email);
      if (user) {
        // Link by email only to verified accounts: otherwise someone could pre-register the victim's
        // address with their own password and be handed the account at first OIDC login (pre-hijacking).
        if (!user.data.emailVerifiedAt || user.data.disabled) {
          throw new AuthenticationError('An account with this email already exists; sign in and link the identity');
        }
        await accounts.linkIdentity(user.id, this.issuer, claims.sub);
        return user.id;
      }
    }
    const decision = typeof autoProvision === 'function' ? autoProvision(claims) : autoProvision && {};
    if (!decision) throw new AuthenticationError('No account is linked to this identity');
    if (!email) throw new AuthenticationError('The identity provider did not return an email address');
    let user: Awaited<ReturnType<typeof accounts.provision>>;
    try {
      user = await accounts.provision({ email, emailVerified, ...(decision.roles && { roles: decision.roles }) });
    } catch (error) {
      if (error instanceof ConflictError) throw new AuthenticationError('An account with this email already exists; sign in and link the identity');
      if (error instanceof ValidationError) throw new AuthenticationError('The identity provider returned an unusable email address');
      throw error;
    }
    await accounts.linkIdentity(user.id, this.issuer, claims.sub);
    return user.id;
  }

  async #exchange(code: string, verifier: string): Promise<{ idToken: string; accessToken: string | undefined }> {
    const { clientId, clientSecret, redirectUri } = this.#options;
    const auth = this.#options.tokenEndpointAuth ?? (clientSecret ? 'client_secret_basic' : 'none');
    const metadata = await this.#options.verifier.metadata();
    const body = new URLSearchParams({ grant_type: 'authorization_code', code, redirect_uri: redirectUri, code_verifier: verifier, client_id: clientId });
    const headers: Record<string, string> = { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/json' };
    if (auth === 'client_secret_basic') {
      // RFC 6749 2.3.1: form-urlencode both parts before base64.
      const user = encodeURIComponent(clientId).replaceAll('%20', '+');
      const pass = encodeURIComponent(clientSecret ?? '').replaceAll('%20', '+');
      headers.authorization = `Basic ${Buffer.from(`${user}:${pass}`).toString('base64')}`;
    } else if (auth === 'client_secret_post') {
      body.set('client_secret', clientSecret ?? '');
    }
    let response: Response;
    try {
      response = await this.#options.verifier.fetch(metadata.token_endpoint!, {
        method: 'POST',
        headers,
        body,
        redirect: 'error',
        signal: AbortSignal.timeout(10_000),
      });
    } catch (error) {
      throw new UnavailableError('Identity provider unreachable', 5, { cause: error });
    }
    if (response.status >= 500) throw new UnavailableError(`Token endpoint answered ${response.status}`);
    const json = (await response.json().catch(() => ({}))) as Record<string, unknown>;
    if (!response.ok)
      throw new AuthenticationError(
        `Code exchange failed (${String(json.error ?? response.status)
          .replaceAll(/[^\w.-]/g, '')
          .slice(0, 64)})`,
      );
    if (typeof json.id_token !== 'string') throw new AuthenticationError('Token response has no ID token');
    return { idToken: json.id_token, accessToken: typeof json.access_token === 'string' ? json.access_token : undefined };
  }

  /** RP-initiated logout URL at the provider (undefined if it offers none). */
  async logoutUrl({ postLogoutRedirectUri, idTokenHint }: { postLogoutRedirectUri?: string; idTokenHint?: string } = {}): Promise<string | undefined> {
    const endpoint = (await this.#options.verifier.metadata()).end_session_endpoint;
    if (!endpoint) return undefined;
    const url = new URL(endpoint);
    url.searchParams.set('client_id', this.#options.clientId);
    if (postLogoutRedirectUri) url.searchParams.set('post_logout_redirect_uri', postLogoutRedirectUri);
    if (idTokenHint) url.searchParams.set('id_token_hint', idTokenHint);
    return url.href;
  }
}

function equal(a: string, b: string): boolean {
  return timingSafeEqual(sha256(a), sha256(b));
}
