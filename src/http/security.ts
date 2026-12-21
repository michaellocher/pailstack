import { createHash, timingSafeEqual } from 'node:crypto';
import { HttpError } from './app.ts';

/** Checks `Authorization: Bearer <token>` against a secret in constant time: 401 if missing or wrong, 403 if no secret is configured (closed by default). */
export function requireBearer(request: Request, secret: string | undefined, realm = 'pailstack'): void {
  if (!secret) throw new HttpError(403, 'This endpoint is disabled: no access token is configured');
  const header = request.headers.get('authorization') ?? '';
  const match = /^Bearer\s+(\S+)$/i.exec(header);
  const challenge = { 'www-authenticate': `Bearer realm="${realm}"` };
  if (!match) throw new HttpError(401, 'Authentication required', undefined, challenge);
  // Hash both sides: timingSafeEqual needs equal lengths, and hashing hides the secret's length.
  const digest = (value: string) => createHash('sha256').update(value).digest();
  if (!timingSafeEqual(digest(match[1]!), digest(secret))) throw new HttpError(401, 'Invalid token', undefined, challenge);
}

/** Content types browsers render without executing anything; everything else (HTML, SVG, XML, JS) is served as an opaque download. */
export const INERT_CONTENT_TYPES: ReadonlySet<string> = new Set([
  'image/png',
  'image/jpeg',
  'image/gif',
  'image/webp',
  'image/avif',
  'application/pdf',
  'text/plain',
]);

/** Media type without parameters, lowercased; anything not on the allowlist becomes octet-stream. */
export function safeContentType(raw: string | null | undefined, allowed: ReadonlySet<string> = INERT_CONTENT_TYPES): string {
  const type = (raw ?? '').split(';', 1)[0]!.trim().toLowerCase();
  return allowed.has(type) ? type : 'application/octet-stream';
}

/** Serves uploaded bytes without letting them run on this origin (stored XSS): type allowlist, no sniffing, sandboxing CSP, `attachment` for non-inert types. */
export function userContentResponse(
  body: Uint8Array | ReadableStream<Uint8Array>,
  contentType: string | undefined,
  filename = 'download',
  { size }: { size?: number } = {},
): Response {
  const type = safeContentType(contentType);
  const disposition = type === 'application/octet-stream' ? 'attachment' : 'inline';
  return new Response(body, {
    headers: {
      ...(size !== undefined && Number.isFinite(size) && { 'content-length': String(size) }),
      'content-type': type === 'text/plain' ? 'text/plain; charset=utf-8' : type,
      'content-disposition': `${disposition}; filename="${filename.replaceAll(/[^\w.-]/g, '_')}"`,
      'x-content-type-options': 'nosniff',
      'content-security-policy': "default-src 'none'; sandbox",
      'cross-origin-resource-policy': 'same-origin',
    },
  });
}
