import type { webcrypto } from 'node:crypto';
import { UnavailableError } from '../errors.ts';
import { epochMs, epochSeconds } from '../time.ts';

type CryptoKey = webcrypto.CryptoKey;
type ImportParams = webcrypto.RsaHashedImportParams | webcrypto.EcKeyImportParams | webcrypto.Algorithm;
type VerifyParams = webcrypto.Algorithm | webcrypto.RsaPssParams | webcrypto.EcdsaParams;

/**
 * Verifies JWTs (ID tokens or JWT access tokens) from an OpenID provider with WebCrypto. Keys come
 * from the JWKS and are cached; an unknown `kid` refetches at most once per `minRefetchSeconds`,
 * so forged random kids cannot make us hammer the provider.
 */

export type JwtAlgorithm = 'RS256' | 'RS384' | 'RS512' | 'PS256' | 'PS384' | 'PS512' | 'ES256' | 'ES384' | 'EdDSA' | 'Ed25519';

/** Asymmetric algorithms only: `none` and HMAC (HS*) are never accepted. */
export const SUPPORTED_ALGORITHMS: readonly JwtAlgorithm[] = ['RS256', 'RS384', 'RS512', 'PS256', 'PS384', 'PS512', 'ES256', 'ES384', 'EdDSA', 'Ed25519'];

export interface JwtClaims {
  iss: string;
  sub: string;
  aud: string | string[];
  exp: number;
  nbf?: number;
  iat?: number;
  [claim: string]: unknown;
}

export interface OidcOptions {
  /** Expected `iss`, exactly as the provider reports it (e.g. `https://id.example.eu/realms/main`). */
  issuer: string;
  /** Accepted `aud` values; the token must name at least one. */
  audience: string | readonly string[];
  /** Skip discovery and use this JWKS URL. */
  jwksUri?: string;
  algorithms?: readonly JwtAlgorithm[];
  /** Allowed clock difference for exp/nbf/iat. Default 60 s. */
  leewaySeconds?: number;
  /** Reject tokens whose `iat` is older than this (optional). */
  maxAgeSeconds?: number;
  /** Allowed `typ` header values, e.g. `['at+jwt']` (RFC 9068); `application/` prefixes are ignored. Include `''` to accept tokens without `typ`. Default: any. */
  types?: readonly string[];
  cacheSeconds?: number;
  minRefetchSeconds?: number;
  /** Allow `http:` issuer/JWKS URLs (local development only). */
  allowHttp?: boolean;
  fetch?: typeof fetch;
}

/** Provider metadata from `/.well-known/openid-configuration` (the fields used here). */
export interface ProviderMetadata {
  issuer: string;
  jwks_uri: string;
  authorization_endpoint?: string;
  token_endpoint?: string;
  end_session_endpoint?: string;
  code_challenge_methods_supported?: string[];
  [field: string]: unknown;
}

/** The token is invalid (401). Provider outages are UnavailableError (503) instead. */
export class TokenError extends Error {
  override name = 'TokenError';
}

interface Jwk extends webcrypto.JsonWebKey {
  kid?: string;
  use?: string;
}

const ALGORITHMS: Record<JwtAlgorithm, { kty: string; import: ImportParams; verify: VerifyParams; crv?: string }> = {
  RS256: { kty: 'RSA', import: { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, verify: { name: 'RSASSA-PKCS1-v1_5' } },
  RS384: { kty: 'RSA', import: { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-384' }, verify: { name: 'RSASSA-PKCS1-v1_5' } },
  RS512: { kty: 'RSA', import: { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-512' }, verify: { name: 'RSASSA-PKCS1-v1_5' } },
  PS256: { kty: 'RSA', import: { name: 'RSA-PSS', hash: 'SHA-256' }, verify: { name: 'RSA-PSS', saltLength: 32 } },
  PS384: { kty: 'RSA', import: { name: 'RSA-PSS', hash: 'SHA-384' }, verify: { name: 'RSA-PSS', saltLength: 48 } },
  PS512: { kty: 'RSA', import: { name: 'RSA-PSS', hash: 'SHA-512' }, verify: { name: 'RSA-PSS', saltLength: 64 } },
  ES256: { kty: 'EC', crv: 'P-256', import: { name: 'ECDSA', namedCurve: 'P-256' }, verify: { name: 'ECDSA', hash: 'SHA-256' } },
  ES384: { kty: 'EC', crv: 'P-384', import: { name: 'ECDSA', namedCurve: 'P-384' }, verify: { name: 'ECDSA', hash: 'SHA-384' } },
  EdDSA: { kty: 'OKP', crv: 'Ed25519', import: { name: 'Ed25519' }, verify: { name: 'Ed25519' } },
  // RFC 9864 fully-specified name; WebCrypto exports Ed25519 JWKs with this `alg`.
  Ed25519: { kty: 'OKP', crv: 'Ed25519', import: { name: 'Ed25519' }, verify: { name: 'Ed25519' } },
};

const MAX_TOKEN_LENGTH = 16 * 1024;
const MAX_JWKS_BYTES = 256 * 1024;

const decodeJson = (part: string): Record<string, unknown> => {
  if (!/^[\w-]+$/.test(part)) throw new TokenError('Malformed token');
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(part, 'base64url').toString('utf8'));
  } catch {
    throw new TokenError('Malformed token');
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) throw new TokenError('Malformed token');
  return value as Record<string, unknown>;
};

/** Cheap structural test to route bearer tokens between session and JWT verification. */
/** Lowercased media type without the optional `application/` prefix (RFC 7515 §4.1.9). */
const mediaType = (value: string): string =>
  value
    .trim()
    .toLowerCase()
    .replace(/^application\//, '');

export const looksLikeJwt = (token: string): boolean => /^[\w-]+\.[\w-]+\.[\w-]+$/.test(token);

export class OidcVerifier {
  readonly issuer: string;
  readonly #audience: ReadonlySet<string>;
  readonly #algorithms: ReadonlySet<string>;
  readonly #options: OidcOptions;
  readonly #fetch: typeof fetch;
  #jwksUri: string | undefined;
  #metadata: Promise<ProviderMetadata> | undefined;
  #keys = new Map<string, Jwk>();
  readonly #imported = new Map<string, Promise<CryptoKey>>();
  #fetchedAt = -Infinity;
  #inflight: Promise<void> | undefined;

  constructor(options: OidcOptions) {
    this.#options = options;
    this.issuer = options.issuer;
    this.#audience = new Set(typeof options.audience === 'string' ? [options.audience] : options.audience);
    if (this.#audience.size === 0) throw new Error('OIDC audience is required');
    const algorithms = options.algorithms ?? SUPPORTED_ALGORITHMS;
    for (const alg of algorithms) if (!Object.hasOwn(ALGORITHMS, alg)) throw new Error(`Unsupported algorithm ${alg}`);
    this.#algorithms = new Set(algorithms);
    this.#fetch = options.fetch ?? globalThis.fetch;
    this.#checkUrl(options.issuer);
    if (options.jwksUri) this.#jwksUri = this.#checkUrl(options.jwksUri);
  }

  #checkUrl(raw: string): string {
    const url = URL.parse(raw);
    if (!url || !(url.protocol === 'https:' || (this.#options.allowHttp && url.protocol === 'http:'))) {
      throw new Error(`OIDC URLs must use https: ${raw}`);
    }
    return raw;
  }

  /** Verifies signature and claims; throws TokenError, or UnavailableError when the keys cannot be fetched. */
  async verify(token: string): Promise<JwtClaims> {
    return (await this.verifyDetailed(token)).claims;
  }

  /** Like `verify()`, also returning the protected header (e.g. `alg` for `at_hash` checks). */
  async verifyDetailed(token: string): Promise<{ header: Record<string, unknown>; claims: JwtClaims }> {
    if (typeof token !== 'string' || token.length > MAX_TOKEN_LENGTH) throw new TokenError('Malformed token');
    const parts = token.split('.');
    if (parts.length !== 3) throw new TokenError('Malformed token');
    const [headerPart, payloadPart, signaturePart] = parts as [string, string, string];
    const header = decodeJson(headerPart);

    const alg = header.alg;
    if (typeof alg !== 'string' || !this.#algorithms.has(alg) || !Object.hasOwn(ALGORITHMS, alg)) {
      throw new TokenError(`Algorithm not allowed: ${String(alg)}`);
    }
    if (header.crit !== undefined) throw new TokenError('Unsupported critical header');
    if (this.#options.types) {
      // RFC 7515 4.1.9: `typ` may omit the `application/` prefix. No `typ` passes only if '' is listed.
      const typ = typeof header.typ === 'string' ? mediaType(header.typ) : '';
      if (!this.#options.types.some((t) => mediaType(t) === typ)) throw new TokenError('Unexpected token type');
    }
    const kid = typeof header.kid === 'string' ? header.kid : undefined;

    const key = await this.#key(alg as JwtAlgorithm, kid);
    if (!/^[\w-]*$/.test(signaturePart)) throw new TokenError('Malformed token');
    const valid = await crypto.subtle.verify(
      ALGORITHMS[alg as JwtAlgorithm].verify,
      key,
      Buffer.from(signaturePart, 'base64url'),
      new TextEncoder().encode(`${headerPart}.${payloadPart}`),
    );
    if (!valid) throw new TokenError('Invalid signature');

    const claims = decodeJson(payloadPart);
    this.#checkClaims(claims);
    return { header, claims: claims as JwtClaims };
  }

  #checkClaims(claims: Record<string, unknown>): void {
    const leeway = this.#options.leewaySeconds ?? 60;
    const now = epochSeconds();
    const numeric = (name: string, required: boolean): number | undefined => {
      const value = claims[name];
      if (value === undefined && !required) return undefined;
      if (typeof value !== 'number' || !Number.isFinite(value)) throw new TokenError(`Missing or invalid "${name}"`);
      return value;
    };
    if (claims.iss !== this.issuer) throw new TokenError('Wrong issuer');
    if (typeof claims.sub !== 'string' || claims.sub === '') throw new TokenError('Missing "sub"');
    const aud = claims.aud;
    const audiences = typeof aud === 'string' ? [aud] : Array.isArray(aud) ? aud : [];
    if (!audiences.some((a) => typeof a === 'string' && this.#audience.has(a))) throw new TokenError('Wrong audience');

    const exp = numeric('exp', true)!;
    if (now >= exp + leeway) throw new TokenError('Token expired');
    const nbf = numeric('nbf', false);
    if (nbf !== undefined && now < nbf - leeway) throw new TokenError('Token not yet valid');
    const iat = numeric('iat', this.#options.maxAgeSeconds !== undefined);
    if (iat !== undefined && iat > now + leeway) throw new TokenError('Token issued in the future');
    if (iat !== undefined && this.#options.maxAgeSeconds !== undefined && now > iat + this.#options.maxAgeSeconds + leeway) {
      throw new TokenError('Token too old');
    }
  }

  async #key(alg: JwtAlgorithm, kid: string | undefined): Promise<CryptoKey> {
    const cacheSeconds = this.#options.cacheSeconds ?? 600;
    const minRefetch = this.#options.minRefetchSeconds ?? 60;
    const age = (epochMs() - this.#fetchedAt) / 1000;
    if (age >= cacheSeconds) await this.#refresh();
    let jwk = this.#select(alg, kid);
    // With no keys at all (provider was down), retry sooner than after a plain unknown kid.
    const throttle = this.#keys.size === 0 ? Math.min(minRefetch, 5) : minRefetch;
    if (!jwk && (epochMs() - this.#fetchedAt) / 1000 >= throttle) {
      await this.#refresh(); // probably a key rotation
      jwk = this.#select(alg, kid);
    }
    if (!jwk && this.#keys.size === 0) throw new UnavailableError('Identity provider signing keys unavailable');
    if (!jwk) throw new TokenError('No matching signing key');
    const id = `${jwk.kid ?? ''}\u0000${alg}\u0000${jwk.n ?? jwk.x ?? ''}`;
    const imported = this.#imported.getOrInsertComputed(
      id,
      () => crypto.subtle.importKey('jwk', jwk, ALGORITHMS[alg].import, false, ['verify']) as Promise<CryptoKey>,
    );
    try {
      return await imported;
    } catch {
      this.#imported.delete(id);
      throw new TokenError('Unusable signing key');
    }
  }

  #select(alg: JwtAlgorithm, kid: string | undefined): Jwk | undefined {
    const spec = ALGORITHMS[alg];
    const candidates = [...this.#keys.values()].filter(
      (k) =>
        k.kty === spec.kty &&
        (spec.crv === undefined || k.crv === spec.crv) &&
        (k.alg === undefined || k.alg === alg || (spec.crv === 'Ed25519' && (k.alg === 'EdDSA' || k.alg === 'Ed25519'))) &&
        (k.use === undefined || k.use === 'sig') &&
        (kid === undefined || k.kid === kid),
    );
    // Without a kid, only an unambiguous key is acceptable.
    return kid === undefined && candidates.length !== 1 ? undefined : candidates[0];
  }

  #refresh(): Promise<void> {
    this.#inflight ??= this.#load().finally(() => (this.#inflight = undefined));
    return this.#inflight;
  }

  async #load(): Promise<void> {
    try {
      this.#jwksUri ??= (await this.metadata()).jwks_uri;
      const jwks = await this.#json(this.#jwksUri);
      const keys = Array.isArray(jwks.keys) ? (jwks.keys as Jwk[]) : [];
      this.#keys = new Map(keys.filter((k) => typeof k === 'object' && k !== null).map((k, i) => [k.kid ?? `#${i}`, k]));
      this.#imported.clear();
    } catch (error) {
      // Keep serving with the keys we have; a failed fetch still counts for refetch throttling.
      if (this.#keys.size === 0) throw new UnavailableError('Identity provider signing keys unavailable', 5, { cause: error });
    } finally {
      this.#fetchedAt = epochMs();
    }
  }

  /** Discovery document (cached; refetched after a failure). Endpoint URLs are checked for https. */
  metadata(): Promise<ProviderMetadata> {
    this.#metadata ??= this.#discover().catch((error: unknown) => {
      this.#metadata = undefined;
      throw error instanceof UnavailableError ? error : new UnavailableError('Identity provider discovery failed', 5, { cause: error });
    });
    return this.#metadata;
  }

  async #discover(): Promise<ProviderMetadata> {
    const config = await this.#json(`${this.issuer.replace(/\/+$/, '')}/.well-known/openid-configuration`);
    if (config.issuer !== this.issuer) throw new Error('Discovery document issuer mismatch');
    if (typeof config.jwks_uri !== 'string') throw new Error('Discovery document has no jwks_uri');
    for (const field of ['jwks_uri', 'authorization_endpoint', 'token_endpoint', 'end_session_endpoint']) {
      if (config[field] !== undefined) this.#checkUrl(String(config[field]));
    }
    return config as ProviderMetadata;
  }

  /** The `fetch` used for provider requests (shared with the login flow). */
  get fetch(): typeof fetch {
    return this.#fetch;
  }

  /** Accepted audiences. */
  get audiences(): ReadonlySet<string> {
    return this.#audience;
  }

  async #json(url: string): Promise<Record<string, unknown>> {
    const response = await this.#fetch(url, { headers: { accept: 'application/json' }, redirect: 'error', signal: AbortSignal.timeout(10_000) });
    if (!response.ok) throw new Error(`GET ${url}: ${response.status}`);
    const text = await response.text();
    if (text.length > MAX_JWKS_BYTES) throw new Error(`GET ${url}: response too large`);
    const value: unknown = JSON.parse(text);
    if (typeof value !== 'object' || value === null) throw new Error(`GET ${url}: not a JSON object`);
    return value as Record<string, unknown>;
  }
}

/** Reads a (possibly nested, dot-separated) claim such as Keycloak's `realm_access.roles` as a string list. */
export function claimList(claims: Record<string, unknown>, path: string): string[] {
  let value: unknown = claims;
  for (const segment of path.split('.')) {
    value = typeof value === 'object' && value !== null && Object.hasOwn(value, segment) ? (value as Record<string, unknown>)[segment] : undefined;
  }
  if (typeof value === 'string') return value.split(' ').filter(Boolean);
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === 'string') : [];
}
