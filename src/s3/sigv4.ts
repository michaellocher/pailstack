import { createHash, createHmac } from 'node:crypto';
import { amzDate, now } from '../time.ts';

/** AWS Signature Version 4, header and query (pre-signed URL) variants. No SDK needed. */

export interface Credentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string | undefined;
}

export interface SigningContext {
  credentials: Credentials;
  region: string;
  service?: string;
  /** Override the clock (tests). */
  at?: Temporal.Instant;
}

export interface RequestToSign {
  method: string;
  host: string;
  /** Already URI-encoded path, e.g. `/bucket/some%20key`. */
  path: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
  payloadHash: string;
}

export const UNSIGNED_PAYLOAD = 'UNSIGNED-PAYLOAD';
export const EMPTY_SHA256 = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

export const sha256Hex = (data: Uint8Array | string): string => createHash('sha256').update(data).digest('hex');
const hmac = (key: Uint8Array | string, data: string) => createHmac('sha256', key).update(data).digest();

/** RFC 3986 encoding as SigV4 demands it (encodeURIComponent leaves !'()* alone). */
export function uriEncode(value: string): string {
  return encodeURIComponent(value).replaceAll(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

export const encodeKeyPath = (key: string): string => key.split('/').map(uriEncode).join('/');

export function canonicalQuery(query: Record<string, string> = {}): string {
  return Object.entries(query)
    .map(([k, v]) => [uriEncode(k), uriEncode(v)] as const)
    .sort(([a, av], [b, bv]) => (a < b ? -1 : a > b ? 1 : av < bv ? -1 : av > bv ? 1 : 0))
    .map(([k, v]) => `${k}=${v}`)
    .join('&');
}

const keyCache = new Map<string, Uint8Array>();

function signingKey(secret: string, day: string, region: string, service: string): Uint8Array {
  const id = `${secret}|${day}|${region}|${service}`;
  let key = keyCache.get(id);
  if (!key) {
    if (keyCache.size > 32) keyCache.clear();
    key = hmac(hmac(hmac(hmac(`AWS4${secret}`, day), region), service), 'aws4_request');
    keyCache.set(id, key);
  }
  return key;
}

function signature(canonicalRequest: string, stamp: string, scope: string, key: Uint8Array): string {
  const stringToSign = ['AWS4-HMAC-SHA256', stamp, scope, sha256Hex(canonicalRequest)].join('\n');
  return createHmac('sha256', key).update(stringToSign).digest('hex');
}

function scopeOf(ctx: SigningContext) {
  const stamp = amzDate(ctx.at ?? now());
  const day = stamp.slice(0, 8);
  const service = ctx.service ?? 's3';
  return {
    stamp,
    scope: `${day}/${ctx.region}/${service}/aws4_request`,
    key: signingKey(ctx.credentials.secretAccessKey, day, ctx.region, service),
  };
}

/** Returns the full header set to send (includes host, x-amz-date, authorization, ...). */
export function signHeaders(req: RequestToSign, ctx: SigningContext): Record<string, string> {
  const { stamp, scope, key } = scopeOf(ctx);
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(req.headers ?? {})) headers[name.toLowerCase()] = value;
  headers.host = req.host;
  headers['x-amz-date'] = stamp;
  headers['x-amz-content-sha256'] = req.payloadHash;
  if (ctx.credentials.sessionToken) headers['x-amz-security-token'] = ctx.credentials.sessionToken;

  const names = Object.keys(headers).sort();
  const signedHeaders = names.join(';');
  const canonicalRequest = [
    req.method,
    req.path,
    canonicalQuery(req.query),
    names.map((n) => `${n}:${headers[n]!.trim().replaceAll(/\s+/g, ' ')}\n`).join(''),
    signedHeaders,
    req.payloadHash,
  ].join('\n');

  headers.authorization =
    `AWS4-HMAC-SHA256 Credential=${ctx.credentials.accessKeyId}/${scope},` +
    `SignedHeaders=${signedHeaders},Signature=${signature(canonicalRequest, stamp, scope, key)}`;
  return headers;
}

/** Returns the complete query string (without `?`) of a pre-signed URL. */
export function presignQuery(req: Omit<RequestToSign, 'headers' | 'payloadHash'>, ctx: SigningContext & { expiresIn: number }): string {
  const { stamp, scope, key } = scopeOf(ctx);
  const query: Record<string, string> = {
    ...req.query,
    'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
    'X-Amz-Credential': `${ctx.credentials.accessKeyId}/${scope}`,
    'X-Amz-Date': stamp,
    'X-Amz-Expires': String(ctx.expiresIn),
    'X-Amz-SignedHeaders': 'host',
    ...(ctx.credentials.sessionToken && { 'X-Amz-Security-Token': ctx.credentials.sessionToken }),
  };
  const qs = canonicalQuery(query);
  const canonicalRequest = [req.method, req.path, qs, `host:${req.host}\n`, 'host', UNSIGNED_PAYLOAD].join('\n');
  return `${qs}&X-Amz-Signature=${signature(canonicalRequest, stamp, scope, key)}`;
}
