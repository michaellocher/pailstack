import { readFile } from 'node:fs/promises';
import { epochMs, expiresWithin } from '../time.ts';
import type { Credentials } from './sigv4.ts';
import { text } from './xml.ts';

/**
 * Credential sources. Static keys cover most self-hosted and EU providers; the providers below add
 * rotation (mounted secrets) and short-lived AWS role credentials, refreshed before they expire.
 */

export interface ExpiringCredentials extends Credentials {
  /** ISO 8601 instant; refreshed `refreshBeforeSeconds` ahead of it. */
  expiresAt?: string | undefined;
}

export type CredentialProvider = () => Promise<ExpiringCredentials>;

/**
 * Caches a provider until shortly before expiry (or for `ttlSeconds` when credentials carry no
 * expiry). Concurrent callers share one refresh; a failed refresh is retried on the next call.
 */
export function cached(
  provider: CredentialProvider,
  { refreshBeforeSeconds = 300, ttlSeconds = Infinity }: { refreshBeforeSeconds?: number; ttlSeconds?: number } = {},
): CredentialProvider {
  let current: ExpiringCredentials | undefined;
  let fetchedAt = 0;
  let pending: Promise<ExpiringCredentials> | undefined;
  const fresh = (c: ExpiringCredentials) => (c.expiresAt ? !expiresWithin(c.expiresAt, refreshBeforeSeconds) : epochMs() - fetchedAt < ttlSeconds * 1000);
  return async () => {
    if (current && fresh(current)) return current;
    pending ??= provider()
      .then((c) => {
        current = c;
        fetchedAt = epochMs();
        return c;
      })
      .finally(() => {
        pending = undefined;
      });
    return pending;
  };
}

export const fromStatic =
  (credentials: Credentials): CredentialProvider =>
  async () =>
    credentials;

/** Keys from mounted files (Kubernetes/Docker secrets), re-read every `ttlSeconds` so rotation needs no restart. */
export function fromFiles(
  files: { accessKeyId: string; secretAccessKey: string; sessionToken?: string | undefined },
  { ttlSeconds = 60 } = {},
): CredentialProvider {
  const read = async (path: string) => (await readFile(path, 'utf8')).trim();
  return cached(
    async () => ({
      accessKeyId: await read(files.accessKeyId),
      secretAccessKey: await read(files.secretAccessKey),
      sessionToken: files.sessionToken ? await read(files.sessionToken) : undefined,
    }),
    { ttlSeconds },
  );
}

/** AWS ECS task roles and EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_FULL_URI / _RELATIVE_URI). */
export function fromContainerEndpoint(env: NodeJS.ProcessEnv = process.env): CredentialProvider {
  const url = env.AWS_CONTAINER_CREDENTIALS_FULL_URI ?? `http://169.254.170.2${env.AWS_CONTAINER_CREDENTIALS_RELATIVE_URI ?? ''}`;
  return cached(async () => {
    const tokenFile = env.AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE;
    const token = tokenFile ? (await readFile(tokenFile, 'utf8')).trim() : env.AWS_CONTAINER_AUTHORIZATION_TOKEN;
    const res = await fetch(url, { headers: token ? { authorization: token } : {}, signal: AbortSignal.timeout(5000) });
    if (!res.ok) throw new Error(`Container credentials endpoint answered ${res.status}`);
    const c = (await res.json()) as { AccessKeyId: string; SecretAccessKey: string; Token?: string; Expiration?: string };
    return { accessKeyId: c.AccessKeyId, secretAccessKey: c.SecretAccessKey, sessionToken: c.Token, expiresAt: c.Expiration };
  });
}

/** AWS EKS IRSA / any OIDC web identity: AssumeRoleWithWebIdentity with a projected token file. */
export function fromWebIdentity(env: NodeJS.ProcessEnv = process.env): CredentialProvider {
  const roleArn = env.AWS_ROLE_ARN;
  const tokenFile = env.AWS_WEB_IDENTITY_TOKEN_FILE;
  if (!roleArn || !tokenFile) throw new Error('AWS_ROLE_ARN and AWS_WEB_IDENTITY_TOKEN_FILE are required');
  const region = env.AWS_REGION ?? env.AWS_DEFAULT_REGION;
  const endpoint = env.AWS_STS_ENDPOINT ?? (region ? `https://sts.${region}.amazonaws.com` : 'https://sts.amazonaws.com');
  return cached(async () => {
    const params = new URLSearchParams({
      Action: 'AssumeRoleWithWebIdentity',
      Version: '2011-06-15',
      RoleArn: roleArn,
      RoleSessionName: env.AWS_ROLE_SESSION_NAME ?? `pailstack-${epochMs()}`,
      WebIdentityToken: (await readFile(tokenFile, 'utf8')).trim(),
    });
    const res = await fetch(endpoint, { method: 'POST', body: params, signal: AbortSignal.timeout(10_000) });
    const xml = await res.text();
    if (!res.ok) throw new Error(`STS AssumeRoleWithWebIdentity failed: ${res.status} ${text(xml, 'Code') ?? ''}`.trim());
    return {
      accessKeyId: text(xml, 'AccessKeyId')!,
      secretAccessKey: text(xml, 'SecretAccessKey')!,
      sessionToken: text(xml, 'SessionToken'),
      expiresAt: text(xml, 'Expiration'),
    };
  });
}
