import { readFileSync } from 'node:fs';

/**
 * A secret from `<NAME>_FILE` (a mounted secret file, e.g. in Kubernetes) or from `<NAME>`.
 * Read once at startup; rotating it needs a restart. Empty means unset.
 */
export function secretFromEnv(env: Record<string, string | undefined>, name: string): string | undefined {
  const file = env[`${name}_FILE`];
  if (file && env[name]) throw new Error(`Set either ${name} or ${name}_FILE, not both`);
  const value = file ? readFileSync(file, 'utf8').trim() : env[name];
  return value || undefined;
}
