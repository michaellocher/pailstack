import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { credentialsFromEnv, intFromEnv, storeFromEnv } from '../src/config.ts';
import { Database } from '../src/db/database.ts';
import { duckdbSnippet } from '../src/db/export.ts';
import { createLogger, silentLogger } from '../src/logger.ts';
import { S3Store } from '../src/s3/client.ts';
import { MemoryStore } from '../src/storage/memory.ts';

suite('config', () => {
  test('defaults to the in-memory store', (t) => {
    const warn = t.mock.method(console, 'warn', () => {});
    const { store, prefix } = storeFromEnv({ S3_PREFIX: 'app' });
    assert.ok(store instanceof MemoryStore);
    assert.equal(prefix, 'app/'); // normalized, so `prefix + key` is always the bucket key
    assert.equal(warn.mock.callCount(), 1);
  });

  test('builds an S3Store from S3_* variables', () => {
    const { store, prefix } = storeFromEnv({
      S3_ENDPOINT: 'http://localhost:9000',
      S3_BUCKET: 'b',
      S3_ACCESS_KEY_ID: 'a',
      S3_SECRET_ACCESS_KEY: 's',
      S3_FORCE_PATH_STYLE: 'false',
      S3_PUBLIC_ENDPOINT: 'https://cdn.test',
    });
    assert.ok(store instanceof S3Store);
    assert.equal(store.options.region, 'us-east-1');
    assert.equal(store.options.forcePathStyle, false);
    assert.equal(prefix, '');
  });

  test('reports missing variables', () => {
    assert.throws(() => storeFromEnv({ S3_ENDPOINT: 'http://x' }), /S3_BUCKET/);
  });
});

suite('environment configuration', () => {
  const s3 = { S3_ENDPOINT: 'https://fsn1.your-objectstorage.com', S3_BUCKET: 'b', S3_REGION: 'fsn1' };

  test('static, file and AWS role credentials', () => {
    assert.deepEqual(credentialsFromEnv({ S3_ACCESS_KEY_ID: 'a', S3_SECRET_ACCESS_KEY: 's' }), {
      accessKeyId: 'a',
      secretAccessKey: 's',
      sessionToken: undefined,
    });
    assert.equal(typeof credentialsFromEnv({ S3_ACCESS_KEY_ID_FILE: '/run/a', S3_SECRET_ACCESS_KEY_FILE: '/run/s' }), 'function');
    assert.equal(typeof credentialsFromEnv({ AWS_WEB_IDENTITY_TOKEN_FILE: '/t', AWS_ROLE_ARN: 'arn' }), 'function');
    assert.equal(typeof credentialsFromEnv({ AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: '/c' }), 'function');
    assert.throws(() => credentialsFromEnv({ S3_ACCESS_KEY_ID: 'a' }), /S3_SECRET_ACCESS_KEY/);
    assert.throws(() => credentialsFromEnv({ S3_ACCESS_KEY_ID_FILE: '/a' }), /S3_SECRET_ACCESS_KEY_FILE/);
    assert.throws(() => credentialsFromEnv({}), /No S3 credentials/);
  });

  test('numbers are validated', () => {
    assert.equal(intFromEnv({}, 'X', 5), 5);
    assert.equal(intFromEnv({ X: '' }, 'X', 5), 5);
    assert.equal(intFromEnv({ X: '7' }, 'X', 5, { min: 1 }), 7);
    assert.throws(() => intFromEnv({ X: 'abc' }, 'X', 5), /X must be an integer, got "abc"/);
    assert.throws(() => intFromEnv({ X: '0' }, 'X', 5, { min: 1, max: 3 }), />= 1 <= 3/);
  });

  test('S3 settings, retry logging, and production guards', () => {
    const warnings: string[] = [];
    const logger = createLogger({ write: (_l, line) => warnings.push(JSON.parse(line).msg) });
    const { store } = storeFromEnv(
      { ...s3, S3_FILE: '', S3_ACCESS_KEY_ID: 'a', S3_SECRET_ACCESS_KEY: 's', S3_TIMEOUT_MS: '2000', S3_MAX_RETRIES: '5' },
      { logger },
    );
    assert.ok(store instanceof S3Store);
    assert.equal(store.options.region, 'fsn1');
    assert.equal(store.options.timeoutMs, 2000);
    assert.equal(store.options.maxRetries, 5);
    store.options.onRetry?.({ method: 'GET', key: 'k', attempt: 1, reason: '503' });
    assert.deepEqual(warnings, ['s3 retry']);
    assert.throws(() => storeFromEnv({ ...s3, S3_ACCESS_KEY_ID: 'a', S3_SECRET_ACCESS_KEY: 's', S3_MAX_RETRIES: '99' }), /S3_MAX_RETRIES/);
    assert.throws(() => storeFromEnv({ S3_ENDPOINT: 'not a url', S3_BUCKET: 'b' }), /not a URL/);
    assert.throws(() => storeFromEnv({ NODE_ENV: 'production' }), /required in production/);
    storeFromEnv({}, { logger });
    assert.deepEqual(warnings.at(-1), 'S3_ENDPOINT not set, using in-memory store (data is lost on exit)');
  });
});

suite('prefix joining', () => {
  test('S3_PREFIX with or without a trailing slash gives the same keys and DuckDB URLs', () => {
    const warn = console.warn;
    console.warn = () => {};
    try {
      assert.equal(storeFromEnv({ S3_PREFIX: 'app' }).prefix, 'app/');
      assert.equal(storeFromEnv({ S3_PREFIX: 'app/' }).prefix, 'app/');
      assert.equal(storeFromEnv({}).prefix, '');
    } finally {
      console.warn = warn;
    }
    for (const prefix of ['app', 'app/']) {
      const snippet = duckdbSnippet({ endpoint: 'https://h:9000', region: 'r', bucket: 'b', prefix, forcePathStyle: true }, ['exports/x.ndjson']);
      assert.match(snippet, /'s3:\/\/b\/app\/exports\/x\.ndjson'/);
      assert.equal(new Database(new MemoryStore(), { prefix, logger: silentLogger }).prefix, 'app/');
    }
    assert.equal(new Database(new MemoryStore(), { logger: silentLogger }).prefix, '');
  });
});
