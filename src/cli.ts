#!/usr/bin/env node
import { once } from 'node:events';
import { parseArgs } from 'node:util';
import { storeFromEnv } from './config.ts';
import { Collection } from './db/collection.ts';
import { Database } from './db/database.ts';
import { duckdbSnippet, type ExportResult, isSensitiveCollection } from './db/export.ts';
import { sameEtag } from './db/pack.ts';
import { PreconditionFailedError, StorageError } from './errors.ts';
import { ulid } from './ids.ts';
import { S3Store } from './s3/client.ts';
import { MIN_PART_SIZE } from './storage/types.ts';
import { isoIn, syncedClock } from './time.ts';

const HELP = `pailstack <command>

  init [--create-bucket]   create the bucket (optional) and write the layout manifest
  doctor                   verify the backend supports everything pailstack relies on
                           (run it against every new provider/bucket before going live)
  pack [collection...]     refresh the packs (bulk-read snapshots) of all or some collections;
                           run it periodically, e.g. hourly from a cron job
  export <collection>      write all documents as NDJSON to stdout
  export <collection...> --to-bucket [--gzip]
  export --all [--gzip] [--exclude <collection>]...
                           write NDJSON exports into the bucket (exports/<collection>.ndjson[.gz])
                           and print DuckDB statements that query them in place
                           auth_* and _* collections hold password hashes, TOTP seeds and session
                           data: --all skips them, naming one needs --include-secrets

Configuration comes from S3_* environment variables (see src/config.ts).`;

const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: {
    'create-bucket': { type: 'boolean', default: false },
    'to-bucket': { type: 'boolean', default: false },
    all: { type: 'boolean', default: false },
    gzip: { type: 'boolean', default: false },
    exclude: { type: 'string', multiple: true, default: [] },
    'include-secrets': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h' },
  },
});

const command = values.help ? 'help' : positionals[0];
if (command !== 'init' && command !== 'doctor' && command !== 'pack' && command !== 'export') {
  console.log(HELP);
  process.exit(command === undefined || command === 'help' ? 0 : 1);
}

// Only now: help must work without (or with broken) storage configuration.
if (!process.env.S3_ENDPOINT) {
  console.error('S3_ENDPOINT is not set. Point it at the bucket to check (use S3_ENDPOINT=memory: only for a dry run).');
  process.exit(1);
}
const { store, prefix } = storeFromEnv();
const db = new Database(store, { prefix });

/** Named collections must exist: a typo must not create (pack) or silently export an empty collection. */
async function existing(names: string[]): Promise<string[]> {
  const missing = [];
  for (const name of names) if (!(await db.hasCollection(name))) missing.push(name);
  if (missing.length) {
    console.error(`No such collection: ${missing.join(', ')}`);
    process.exit(1);
  }
  return names;
}

switch (command) {
  case 'init': {
    if (store instanceof S3Store) {
      if (values['create-bucket']) {
        const created = await store.createBucket();
        console.log(created ? `Created bucket ${store.options.bucket}` : `Bucket ${store.options.bucket} already exists`);
      } else if (!(await store.bucketExists())) {
        console.error(`Bucket ${store.options.bucket} does not exist (use --create-bucket)`);
        process.exit(1);
      }
    }
    console.log('Manifest:', await db.init());
    break;
  }
  case 'doctor': {
    const key = `_doctor/${ulid()}`;
    const check = async (label: string, fn: () => Promise<unknown>) => {
      try {
        await fn();
        console.log(`  ok    ${label}`);
        return true;
      } catch (error) {
        console.log(`  FAIL  ${label}: ${Error.isError(error) ? error.message : String(error)}`);
        return false;
      }
    };
    const expectPrecondition = async (fn: () => Promise<unknown>) => {
      try {
        await fn();
      } catch (error) {
        if (error instanceof PreconditionFailedError) return;
        throw error;
      }
      throw new Error('write succeeded although its precondition was false');
    };
    let etag = '';
    const results = [
      await check('PUT create-only (If-None-Match: *)', async () => ({ etag } = await db.store.put(key, 'v1', { ifNoneMatch: '*' }))),
      await check('PUT create-only rejects existing key', () => expectPrecondition(() => db.store.put(key, 'x', { ifNoneMatch: '*' }))),
      await check('PUT If-Match with current ETag', async () => ({ etag } = await db.store.put(key, 'v2', { ifMatch: etag }))),
      await check('PUT If-Match rejects stale ETag', () => expectPrecondition(() => db.store.put(key, 'x', { ifMatch: '"stale"' }))),
      await check('GET read-after-write', async () => {
        const body = new TextDecoder().decode((await db.store.get(key))?.body);
        if (body !== 'v2') throw new Error(`read ${JSON.stringify(body)}`);
      }),
      await check('LIST with prefix', async () => {
        const page = await db.store.list({ prefix: '_doctor/' });
        if (!page.objects.some((o) => o.key === key)) throw new Error('object not listed');
      }),
      await check('LIST reports the current ETag after an overwrite (bulk reads)', async () => {
        const listed = `${key}-etag`;
        await db.store.put(listed, 'one');
        const { etag: put } = await db.store.put(listed, 'two');
        const got = (await db.store.get(listed))?.etag ?? '';
        const info = (await db.store.list({ prefix: listed })).objects.find((o) => o.key === listed);
        await db.store.delete(listed);
        if (!info || !sameEtag(info.etag, put) || !sameEtag(got, put)) {
          throw new Error(`PUT ${put}, GET ${got}, LIST ${info?.etag}: packs are never used (reads stay correct, one GET per document)`);
        }
      }),
      await check('10 concurrent create-only PUTs: exactly one wins', async () => {
        const raceKey = `${key}-race`;
        const results = await Promise.allSettled(Array.from({ length: 10 }, (_, i) => db.store.put(raceKey, `w${i}`, { ifNoneMatch: '*' })));
        await db.store.delete(raceKey);
        const won = results.filter((r) => r.status === 'fulfilled').length;
        const other = results.find((r) => r.status === 'rejected' && !(r.reason instanceof PreconditionFailedError));
        if (other?.status === 'rejected') throw other.reason;
        if (won !== 1) throw new Error(`${won} writers won (conditional writes are not atomic)`);
      }),
      await check('PUT If-Match on a deleted key is rejected', async () => {
        const gone = `${key}-gone`;
        const { etag: old } = await db.store.put(gone, 'x');
        await db.store.delete(gone);
        await expectPrecondition(() => db.store.put(gone, 'y', { ifMatch: old }));
        await db.store.delete(gone);
      }),
      await check('PUT signed 20 minutes ago is rejected (required: bounds stalled creates)', async () => {
        const stale = `${key}-stale`;
        const clock = await syncedClock(db.store);
        let rejected = false;
        try {
          await db.store.put(stale, 'x', { requestTime: isoIn(-20 * 60, clock) });
        } catch (error) {
          if (!(error instanceof StorageError) || error.status !== 403) throw error;
          rejected = true;
        }
        const landed = await db.store.head(stale);
        if (landed) await db.store.delete(stale);
        if (!rejected || landed) throw new Error('the provider accepted a request signed 20 minutes ago');
      }),
      await check('multipart upload (2 parts) round-trips', async () => {
        const parts = [new Uint8Array(MIN_PART_SIZE).fill(1), new Uint8Array([2])];
        const { size } = await db.store.putStream(`${key}-mp`, ReadableStream.from(parts), { partSize: MIN_PART_SIZE });
        const head = await db.store.head(`${key}-mp`);
        if (size !== MIN_PART_SIZE + 1 || head?.size !== size) throw new Error(`stored ${head?.size} of ${size} bytes`);
      }),
      await check('multipart completion honours If-None-Match: *', async () => {
        const parts = [new Uint8Array(MIN_PART_SIZE), new Uint8Array([3])];
        await expectPrecondition(() => db.store.putStream(`${key}-mp`, ReadableStream.from(parts), { partSize: MIN_PART_SIZE, ifNoneMatch: '*' }));
        await db.store.delete(`${key}-mp`);
      }),
      await check('GET If-None-Match answers 304 (read cache)', async () => {
        if (!db.store.getIfNoneMatch) return;
        if ((await db.store.getIfNoneMatch(key, etag)) !== 'not-modified') throw new Error('no 304 for the current ETag');
      }),
      await check('DELETE If-Match rejects stale ETag', () => expectPrecondition(() => db.store.delete(key, { ifMatch: '"stale"' }))),
      await check('DELETE If-Match with current ETag', () => db.store.delete(key, { ifMatch: etag })),
    ];
    await db.store.delete(`${key}-mp`).catch(() => {});
    await db.store.delete(key).catch(() => {});
    const failed = results.filter((ok) => !ok).length;
    console.log(failed ? `\n${failed} check(s) failed` : '\nAll checks passed');
    process.exitCode = failed ? 1 : 0;
    break;
  }
  case 'pack': {
    const names = positionals.length > 1 ? await existing(positionals.slice(1)) : await db.collectionNames();
    for (const name of names) {
      const started = performance.now();
      const stats = await new Collection(db.store, name, {}, db.logger).pack();
      console.log(
        `${name}: ${stats.documents} documents in ${stats.segments} segments (${stats.fetched} read, ${stats.written} uploaded, ${stats.deleted} deleted) in ${Math.round(performance.now() - started)} ms`,
      );
    }
    break;
  }
  case 'export': {
    const allowSensitive = values['include-secrets'];
    if (values.all && positionals.length > 1) {
      console.error('export --all takes no collection names (use --exclude to skip some)');
      process.exit(1);
    }
    const names = values.all
      ? (await db.collectionNames()).filter((name) => (allowSensitive || !isSensitiveCollection(name)) && !values.exclude.includes(name))
      : positionals.slice(1);
    const toBucket = values['to-bucket'] || values.all;
    if (!names.length && !values.all) {
      console.error('usage: pailstack export <collection> | export <collection...> --to-bucket [--gzip] | export --all [--gzip] [--exclude <collection>]');
      process.exit(1);
    }
    const secret = names.filter((name) => isSensitiveCollection(name) && !allowSensitive);
    if (secret.length) {
      console.error(`${secret.join(', ')}: holds secrets or internals (password hashes, TOTP seeds, sessions); add --include-secrets to export anyway`);
      process.exit(1);
    }
    if (!toBucket) {
      if (names.length !== 1 || values.gzip) {
        console.error('stdout export takes exactly one collection and no --gzip (pipe it through gzip); use --to-bucket for more');
        process.exit(1);
      }
      await existing(names);
      for await (const chunk of new Collection(db.store, names[0]!, {}, db.logger).export())
        if (!process.stdout.write(chunk)) await once(process.stdout, 'drain');
      break;
    }
    if (!values.all) await existing(names);
    const results: ExportResult[] = [];
    for (const name of names) {
      const started = performance.now();
      const result = await new Collection(db.store, name, {}, db.logger).exportTo({ gzip: values.gzip, allowSensitive });
      results.push(result);
      console.log(`${name}: ${result.documents} documents, ${result.bytes} bytes -> ${prefix}${result.key} in ${Math.round(performance.now() - started)} ms`);
    }
    const endpoint = process.env.S3_ENDPOINT!;
    if (results.length && !endpoint.startsWith('memory:') && URL.canParse(endpoint)) {
      const target = {
        endpoint,
        region: process.env.S3_REGION || 'us-east-1',
        bucket: process.env.S3_BUCKET ?? '',
        prefix,
        forcePathStyle: process.env.S3_FORCE_PATH_STYLE !== 'false',
      };
      console.log(
        `\nQuery in place with DuckDB (fill in the credentials):\n\n${duckdbSnippet(
          target,
          results.map((r) => r.key),
        )}`,
      );
    }
    break;
  }
}
