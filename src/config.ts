import type { Logger } from './logger.ts';
import { S3Store } from './s3/client.ts';
import { type CredentialProvider, fromContainerEndpoint, fromFiles, fromWebIdentity } from './s3/credentials.ts';
import type { Credentials } from './s3/sigv4.ts';
import { MemoryStore } from './storage/memory.ts';
import { prefixBase } from './storage/scoped.ts';
import type { ObjectStore } from './storage/types.ts';

/**
 * The whole backend configuration, from the environment (`node --env-file=.env`).
 *
 *   S3_ENDPOINT            https://fsn1.your-objectstorage.com | http://versitygw:7070 | memory: (dev only)
 *   S3_REGION              default us-east-1 (provider-specific, e.g. fsn1, eu-central-1, auto)
 *   S3_BUCKET              the one bucket
 *   S3_PREFIX              optional key prefix (share a bucket between apps/environments); "app" and "app/" are the same
 *   S3_FORCE_PATH_STYLE    default true; "false" for virtual-hosted buckets
 *   S3_PUBLIC_ENDPOINT     optional host used in pre-signed URLs
 *   S3_TIMEOUT_MS          per-attempt timeout, default 15000
 *   S3_MAX_RETRIES         default 3
 *
 * Credentials, first match wins:
 *   S3_ACCESS_KEY_ID + S3_SECRET_ACCESS_KEY [+ S3_SESSION_TOKEN]               static keys
 *   S3_ACCESS_KEY_ID_FILE + S3_SECRET_ACCESS_KEY_FILE [+ S3_SESSION_TOKEN_FILE] mounted secrets, re-read on rotation
 *   AWS_ROLE_ARN + AWS_WEB_IDENTITY_TOKEN_FILE                                   AWS EKS IRSA / OIDC
 *   AWS_CONTAINER_CREDENTIALS_FULL_URI | _RELATIVE_URI                           AWS ECS task role / EKS Pod Identity
 */
export interface StoreConfig {
  store: ObjectStore;
  /** S3_PREFIX, normalized: '' or ending with '/', so `prefix + key` is the object key in the bucket. */
  prefix: string;
}

export function storeFromEnv(env: NodeJS.ProcessEnv = process.env, { logger }: { logger?: Logger } = {}): StoreConfig {
  const prefix = prefixBase(env.S3_PREFIX ?? '');
  const endpoint = env.S3_ENDPOINT ?? 'memory:';
  if (endpoint === 'memory:') {
    if (env.NODE_ENV === 'production') throw new Error('S3_ENDPOINT is required in production (the in-memory store loses all data)');
    (logger?.warn ?? console.warn)('S3_ENDPOINT not set, using in-memory store (data is lost on exit)');
    return { store: new MemoryStore(), prefix };
  }
  if (!URL.canParse(endpoint)) throw new Error(`S3_ENDPOINT is not a URL: ${endpoint}`);
  return {
    prefix,
    store: new S3Store({
      endpoint,
      region: env.S3_REGION || 'us-east-1',
      bucket: required(env, 'S3_BUCKET'),
      credentials: credentialsFromEnv(env),
      forcePathStyle: env.S3_FORCE_PATH_STYLE !== 'false',
      publicEndpoint: env.S3_PUBLIC_ENDPOINT || undefined,
      timeoutMs: intFromEnv(env, 'S3_TIMEOUT_MS', 15_000, { min: 100 }),
      maxRetries: intFromEnv(env, 'S3_MAX_RETRIES', 3, { min: 0, max: 10 }),
      ...(logger && { onRetry: (event) => logger.warn('s3 retry', event) }),
    }),
  };
}

export function credentialsFromEnv(env: NodeJS.ProcessEnv = process.env): Credentials | CredentialProvider {
  if (env.S3_ACCESS_KEY_ID || env.S3_SECRET_ACCESS_KEY) {
    return {
      accessKeyId: required(env, 'S3_ACCESS_KEY_ID'),
      secretAccessKey: required(env, 'S3_SECRET_ACCESS_KEY'),
      sessionToken: env.S3_SESSION_TOKEN || undefined,
    };
  }
  if (env.S3_ACCESS_KEY_ID_FILE || env.S3_SECRET_ACCESS_KEY_FILE) {
    return fromFiles({
      accessKeyId: required(env, 'S3_ACCESS_KEY_ID_FILE'),
      secretAccessKey: required(env, 'S3_SECRET_ACCESS_KEY_FILE'),
      sessionToken: env.S3_SESSION_TOKEN_FILE || undefined,
    });
  }
  if (env.AWS_WEB_IDENTITY_TOKEN_FILE) return fromWebIdentity(env);
  if (env.AWS_CONTAINER_CREDENTIALS_FULL_URI || env.AWS_CONTAINER_CREDENTIALS_RELATIVE_URI) return fromContainerEndpoint(env);
  throw new Error('No S3 credentials: set S3_ACCESS_KEY_ID/S3_SECRET_ACCESS_KEY, their *_FILE variants, or AWS role variables');
}

export function intFromEnv(env: NodeJS.ProcessEnv, name: string, fallback: number, { min = -Infinity, max = Infinity } = {}): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${name} must be an integer${Number.isFinite(min) ? ` >= ${min}` : ''}${Number.isFinite(max) ? ` <= ${max}` : ''}, got "${raw}"`);
  }
  return value;
}

function required(env: NodeJS.ProcessEnv, name: string): string {
  const value = env[name];
  if (!value) throw new Error(`Missing environment variable ${name}`);
  return value;
}
