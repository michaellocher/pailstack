import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { suite, test } from 'node:test';
import { promisify } from 'node:util';
import type { Doc } from '../src/db/collection.ts';
import { Database } from '../src/db/database.ts';
import { duckdbSnippet, type ExportResult, exportKey, exportMetaKey, exportTo, isSensitiveCollection } from '../src/db/export.ts';
import { ndjson } from '../src/db/report.ts';
import { ValidationError } from '../src/errors.ts';
import { ulid } from '../src/ids.ts';
import { silentLogger } from '../src/logger.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { MIN_PART_SIZE } from '../src/storage/types.ts';
import { intercept, lines, text } from './helpers.ts';

const run = promisify(execFile);
const plain = (docs: Doc<unknown>[]) => docs.map((d) => ({ ...d }));

async function setup() {
  const store = new MemoryStore();
  const db = new Database(store, { prefix: 'app/', logger: silentLogger });
  const orders = db.collection<{ status: string; total: number }>('orders', { indexes: { status: (o) => o.status } });
  for (let i = 0; i < 40; i++) await orders.create({ status: i % 3 ? 'paid' : 'open', total: i });
  return { store, db, orders };
}

test('exportTo writes the NDJSON export into the bucket, equal to scan()', async () => {
  const { store, orders } = await setup();
  await orders.delete((await orders.findOne('status', 'open'))!.id);
  const result = await orders.exportTo();
  assert.equal(result.key, 'exports/orders.ndjson');
  assert.equal(result.documents, 39);
  assert.equal(result.gzip, false);
  const obj = (await store.get('app/exports/orders.ndjson'))!;
  assert.equal(obj.contentType, 'application/x-ndjson');
  assert.equal(result.bytes, obj.body.length);
  assert.deepEqual(lines(text(obj.body)), plain(await Array.fromAsync(orders.scan())));
  const sidecar = JSON.parse(text((await store.get('app/exports/_meta/orders.ndjson.json'))!.body)) as ExportResult;
  assert.deepEqual(sidecar, result);
  assert.ok(!Number.isNaN(Date.parse(sidecar.exportedAt)));
});

test('gzip exports decompress to the same lines; a .gz key implies gzip', async () => {
  const { store, orders } = await setup();
  const result = await orders.exportTo({ gzip: true });
  assert.equal(result.key, 'exports/orders.ndjson.gz');
  const obj = (await store.get('app/exports/orders.ndjson.gz'))!;
  assert.equal(obj.contentType, 'application/gzip');
  const unzipped = await new Response(new Blob([obj.body as Uint8Array<ArrayBuffer>]).stream().pipeThrough(new DecompressionStream('gzip'))).text();
  assert.deepEqual(lines(unzipped), plain(await Array.fromAsync(orders.scan())));
  assert.ok(obj.body.length < (await orders.exportTo()).bytes, 'compressed is smaller');

  const custom = await orders.exportTo({ key: 'exports/2026/paid.ndjson.gz', source: orders.findBy('status', 'paid') });
  assert.equal(custom.gzip, true);
  assert.equal(custom.documents, 26);
});

test('a query result can be exported; empty exports are valid', async () => {
  const { store, orders } = await setup();
  const result = await orders.exportTo({ key: 'exports/none.ndjson', source: orders.findBy('status', 'refunded') });
  assert.equal(result.documents, 0);
  assert.equal((await store.get('app/exports/none.ndjson'))!.body.length, 0);
});

test('export keys must be files below exports/', async () => {
  const { orders } = await setup();
  for (const key of ['c/orders/d/x.json', '_meta/manifest.json', 'exports/', 'exports/../c/x', 'exports/./x', 'blobs/x']) {
    await assert.rejects(orders.exportTo({ key }), ValidationError, key);
  }
});

test('large exports stream through multipart with bounded parts', async () => {
  const store = new MemoryStore();
  let parts = 0;
  const upload = store.uploadPart.bind(store);
  store.uploadPart = (...args) => {
    parts++;
    return upload(...args);
  };
  const payload = 'x'.repeat(1000);
  async function* docs(): AsyncGenerator<Doc<{ payload: string }>> {
    for (let i = 0; i < 12_000; i++) {
      yield { id: `d${i}`, version: 1, etag: '"e"', createdAt: '2026-01-01T00:00:00Z', updatedAt: '2026-01-01T00:00:00Z', data: { payload } };
    }
  }
  const result = await exportTo(store, 'big', docs(), { partSize: MIN_PART_SIZE });
  assert.equal(result.documents, 12_000);
  assert.ok(result.bytes > 2 * MIN_PART_SIZE);
  assert.ok(parts >= 3, `uploaded in ${parts} parts`);
  const body = text((await store.get('exports/big.ndjson'))!.body);
  assert.equal(body.split('\n').length - 1, 12_000);
});

test('an aborted export leaves no object behind', async () => {
  const { store, orders } = await setup();
  const controller = new AbortController();
  async function* slow() {
    for await (const doc of orders.scan()) {
      controller.abort();
      yield doc;
    }
  }
  await assert.rejects(orders.exportTo({ source: slow(), signal: controller.signal, partSize: MIN_PART_SIZE }));
  assert.equal(await store.get('app/exports/orders.ndjson'), null);
  assert.equal(await store.get('app/exports/_meta/orders.ndjson.json'), null);
});

test('exportAll exports every collection in the bucket, defined in this process or not', async () => {
  const { store, db } = await setup();
  const other = new Database(store, { prefix: 'app/', logger: silentLogger });
  await other.collection<{ n: number }>('events').create({ n: 1 });
  const results = await db.exportAll({ gzip: true });
  assert.deepEqual(
    results.map((r) => [r.collection, r.key, r.documents]),
    [
      ['events', exportKey('events', true), 1],
      ['orders', exportKey('orders', true), 40],
    ],
  );
  assert.deepEqual(await db.collectionNames(), ['events', 'orders']);
  const aborted = new AbortController();
  aborted.abort();
  await assert.rejects(db.exportAll({ signal: aborted.signal }));
});

test('duckdbSnippet builds httpfs statements without secrets', () => {
  const snippet = duckdbSnippet({ endpoint: 'https://fsn1.your-objectstorage.com', region: 'fsn1', bucket: 'prod', prefix: "it's/", forcePathStyle: false }, [
    'exports/orders.ndjson',
    'exports/users.ndjson.gz',
  ]);
  assert.match(snippet, /^INSTALL httpfs;\nLOAD httpfs;\n/);
  assert.match(snippet, /KEY_ID '<S3_ACCESS_KEY_ID>', SECRET '<S3_SECRET_ACCESS_KEY>'/);
  assert.match(snippet, /REGION 'fsn1', ENDPOINT 'fsn1.your-objectstorage.com', URL_STYLE 'vhost', USE_SSL true/);
  assert.match(snippet, /read_json\('s3:\/\/prod\/it''s\/exports\/orders.ndjson'\)/);
  assert.match(snippet, /read_json\('s3:\/\/prod\/it''s\/exports\/users.ndjson.gz'\)/);
  const local = duckdbSnippet({ endpoint: 'http://localhost:9000', region: 'us-east-1', bucket: 'dev', prefix: '', forcePathStyle: true }, [
    'exports/a.ndjson',
  ]);
  assert.match(local, /ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false/);
  assert.match(local, /'s3:\/\/dev\/exports\/a.ndjson'/);
});

test('cli: export --to-bucket and --all; stdout mode takes one collection', async () => {
  const env = { ...process.env, S3_ENDPOINT: 'memory:' };
  const cli = (...args: string[]) => run(process.execPath, ['src/cli.ts', ...args], { env });
  const missing = (e: { code: number; stderr: string }) => e.code === 1 && /No such collection: items\b/.test(e.stderr);
  await assert.rejects(cli('export', 'items', '--to-bucket'), missing);
  await assert.rejects(cli('export', 'items'), missing);
  await assert.rejects(cli('export', 'auth_users', '--to-bucket'), (e: { code: number; stderr: string }) => e.code === 1 && /--include-secrets/.test(e.stderr));
  await assert.rejects(cli('export', '--all', 'items'), (e: { code: number; stderr: string }) => e.code === 1 && /--exclude/.test(e.stderr));
  assert.equal((await cli('export', '--all', '--exclude', 'x')).stdout, '');
  await assert.rejects(cli('export', 'a', 'b'), (e: { code: number; stderr: string }) => e.code === 1 && /exactly one collection/.test(e.stderr));
  await assert.rejects(cli('export', 'a', '--gzip'), (e: { code: number }) => e.code === 1);
});

suite('exports never include secrets by default', () => {
  test('exportAll skips auth_* and _* collections; include, exclude and allowSensitive', async () => {
    const db = new Database(new MemoryStore(), { logger: silentLogger });
    for (const name of ['auth_users', 'auth_sessions', 'orders', 'events']) await db.collection<{ n: number }>(name).create({ n: 1 });
    await db.store.put('c/_internal/d/x.json', '{}');
    assert.deepEqual(
      (await db.exportAll()).map((r) => r.collection),
      ['events', 'orders'],
    );
    assert.deepEqual(
      (await db.exportAll({ exclude: ['events'] })).map((r) => r.collection),
      ['orders'],
    );
    assert.deepEqual(
      (await db.exportAll({ include: ['orders'] })).map((r) => r.collection),
      ['orders'],
    );
    await assert.rejects(db.exportAll({ include: ['auth_users'] }), /allowSensitive/);
    await assert.rejects(db.exportAll({ include: ['typo'] }), (e) => e instanceof ValidationError && /No such collection: typo/.test(e.message));
    assert.deepEqual(
      (await db.exportAll({ include: ['auth_users'], allowSensitive: true })).map((r) => r.key),
      ['exports/auth_users.ndjson'],
    );
    assert.deepEqual(
      (await db.exportAll({ allowSensitive: true, exclude: ['_internal'] })).map((r) => r.collection),
      ['auth_sessions', 'auth_users', 'events', 'orders'],
    );
    await assert.rejects(db.collection('auth_sessions').exportTo(), ValidationError);
    assert.ok(isSensitiveCollection('auth_tokens') && isSensitiveCollection('_x') && !isSensitiveCollection('authors'));
  });
});

suite('export keys and metadata', () => {
  test('metadata lives under exports/_meta/, which is not a valid export key; gzip and .gz must agree', async () => {
    const store = new MemoryStore();
    const c = new Database(store, { logger: silentLogger }).collection<{ n: number }>('c');
    await c.create({ n: 1 });
    const result = await c.exportTo({ key: 'exports/a.ndjson' });
    assert.equal(exportMetaKey(result.key), 'exports/_meta/a.ndjson.json');
    assert.ok(await store.get('exports/_meta/a.ndjson.json'));
    // What used to be the sidecar's key is an ordinary export now and doesn't clobber anything.
    await c.exportTo({ key: 'exports/a.ndjson.json' });
    assert.equal(lines(text((await store.get('exports/a.ndjson'))?.body)).length, 1);
    await assert.rejects(c.exportTo({ key: 'exports/_meta/x.ndjson' }), ValidationError);
    await assert.rejects(c.exportTo({ key: 'exports/a//b.ndjson' }), ValidationError);
    await assert.rejects(c.exportTo({ key: 'exports/a.ndjson', gzip: true }), /\.gz/);
    await assert.rejects(c.exportTo({ key: 'exports/a.ndjson.gz', gzip: false }), /\.gz/);
    assert.equal((await c.exportTo({ key: 'exports/a.ndjson.gz' })).gzip, true);
  });
});

suite('concurrent exports', () => {
  const doc = (n: number): Doc<{ n: number }> => ({
    id: ulid(),
    version: 1,
    etag: '"e"',
    createdAt: '2026-12-21T10:00:00Z',
    updatedAt: '2026-12-21T10:00:00Z',
    data: { n },
  });
  const source = (count: number) =>
    (async function* () {
      for (let i = 0; i < count; i++) yield doc(i);
    })();

  for (const step of ['head', 'put'] as const) {
    test(`the metadata describes the export whose object stands (older export paused before its meta ${step})`, async () => {
      const backend = new MemoryStore();
      let pause: Promise<void> | undefined;
      let resume!: () => void;
      let paused!: () => void;
      const reached = new Promise<void>((resolve) => (paused = resolve));
      const metaKey = exportMetaKey('exports/items.ndjson');
      const hook = async (key: string) => {
        if (key !== metaKey || pause === undefined) return;
        const wait = pause;
        pause = undefined; // only the first export's first call
        paused();
        await wait;
      };
      const store = intercept(backend, step === 'head' ? { head: hook } : { put: hook });
      pause = new Promise<void>((resolve) => (resume = resolve));
      const items = new Database(store, { logger: silentLogger }).collection<{
        n: number;
      }>('items');
      const older = items.exportTo({ source: source(3) });
      await reached;
      const newer = await items.exportTo({ source: source(5) });
      resume();
      const first = await older;
      assert.equal(first.superseded, true);
      assert.equal(newer.superseded, undefined);
      const meta = JSON.parse(new TextDecoder().decode((await backend.get(metaKey))!.body)) as { documents: number; etag: string };
      assert.equal(meta.documents, 5);
      assert.equal(meta.etag, (await backend.head('exports/items.ndjson'))!.etag);
    });
  }

  test('a later export over a finished one rewrites the metadata', async () => {
    const store = new MemoryStore();
    const items = new Database(store, { logger: silentLogger }).collection<{
      n: number;
    }>('items');
    await items.exportTo({ source: source(1) });
    const second = await items.exportTo({ source: source(2) });
    assert.equal(second.superseded, undefined);
    assert.equal((JSON.parse(new TextDecoder().decode((await store.get(exportMetaKey(second.key)))!.body)) as { documents: number }).documents, 2);
  });
});

test('ndjson: cancelling the stream closes the source', async () => {
  let closed = false;
  async function* docs() {
    try {
      for (let i = 0; ; i++) yield { i };
    } finally {
      closed = true;
    }
  }
  const reader = ndjson(docs() as AsyncIterable<never>).getReader();
  assert.equal((await reader.read()).done, false);
  await reader.cancel();
  assert.ok(closed);
});
