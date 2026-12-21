import assert from 'node:assert/strict';
import { beforeEach, suite, type TestContext, test } from 'node:test';
import { PreconditionFailedError, StorageError } from '../src/errors.ts';
import { type S3Options, S3Store } from '../src/s3/client.ts';
import { escapeXml, unescapeXml } from '../src/s3/xml.ts';
import { httpDateToIso } from '../src/time.ts';

interface Call {
  url: URL;
  method: string;
  headers: Headers;
  body: string;
}

const options: S3Options = {
  endpoint: 'http://s3.test:9000',
  region: 'eu-central-1',
  bucket: 'bkt',
  credentials: { accessKeyId: 'AK', secretAccessKey: 'SK', sessionToken: 'TOKEN' },
  maxRetries: 0,
};

/** Replaces fetch for one test; `reply` sees each request and returns the response. */
function fakeS3(t: TestContext, reply: (call: Call) => Response) {
  const calls: Call[] = [];
  t.mock.method(globalThis, 'fetch', async (input: string, init: RequestInit = {}) => {
    const call: Call = {
      url: new URL(input),
      method: init.method ?? 'GET',
      headers: new Headers(init.headers),
      body: init.body ? new TextDecoder().decode(init.body as Uint8Array) : '',
    };
    calls.push(call);
    return reply(call);
  });
  return calls;
}

const xmlError = (status: number, code: string) => new Response(`<Error><Code>${code}</Code><Message>msg &amp; more</Message></Error>`, { status });

suite('S3Store', () => {
  let s3: S3Store;
  beforeEach(() => {
    s3 = new S3Store(options);
  });

  test('GET returns body, etag and content type; path-style URL with encoded key', async (t) => {
    const calls = fakeS3(t, () => new Response('hello', { headers: { etag: '"e1"', 'content-type': 'text/plain' } }));
    const obj = await s3.get('dir/a b+c.txt');
    assert.equal(new TextDecoder().decode(obj?.body), 'hello');
    assert.equal(obj?.etag, '"e1"');
    assert.equal(obj?.contentType, 'text/plain');
    const [call] = calls;
    assert.equal(call?.url.pathname, '/bkt/dir/a%20b%2Bc.txt');
    assert.equal(call?.url.host, 's3.test:9000');
    assert.match(
      call!.headers.get('authorization')!,
      /^AWS4-HMAC-SHA256 Credential=AK\/\d{8}\/eu-central-1\/s3\/aws4_request, ?SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,Signature=[0-9a-f]{64}$/,
    );
    assert.equal(call?.headers.get('x-amz-security-token'), 'TOKEN');
    assert.equal(call?.headers.has('host'), false);
  });

  test('GET 404 is null, other errors are StorageError with S3 code', async (t) => {
    fakeS3(t, (c) => (c.url.pathname.endsWith('missing') ? xmlError(404, 'NoSuchKey') : xmlError(403, 'AccessDenied')));
    assert.equal(await s3.get('missing'), null);
    await assert.rejects(s3.get('secret'), (e) => e instanceof StorageError && e.status === 403 && e.code === 'AccessDenied' && /msg & more/.test(e.message));
  });

  test('HEAD maps headers, 404 and errors', async (t) => {
    fakeS3(t, (c) =>
      c.url.pathname.endsWith('/a')
        ? new Response(null, { headers: { etag: '"e"', 'content-length': '12', 'last-modified': 'Mon, 21 Dec 2026 07:00:00 GMT' } })
        : new Response(null, { status: c.url.pathname.endsWith('/b') ? 404 : 500 }),
    );
    assert.deepEqual(await s3.head('a'), { key: 'a', etag: '"e"', size: 12, lastModified: '2026-12-21T07:00:00.000Z' });
    assert.equal(await s3.head('b'), null);
    await assert.rejects(s3.head('c'), StorageError);
  });

  test('head() uses a one-byte ranged GET (keeps the connection); empty objects fall back to HEAD', async (t) => {
    const meta = { etag: '"e"', 'last-modified': 'Mon, 21 Dec 2026 07:00:00 GMT' };
    const calls = fakeS3(t, (c) => {
      const name = c.url.pathname.split('/').at(-1);
      if (c.method === 'HEAD') return new Response(null, { headers: { ...meta, 'content-length': '0' } });
      if (name === 'big') return new Response('x', { status: 206, headers: { ...meta, 'content-range': 'bytes 0-0/5000000' } });
      if (name === 'odd') return new Response('x', { status: 206, headers: meta });
      if (name === 'empty') return xmlError(416, 'InvalidRange');
      return xmlError(403, 'AccessDenied');
    });
    assert.deepEqual(await s3.head('big'), { key: 'big', etag: '"e"', size: 5_000_000, lastModified: '2026-12-21T07:00:00.000Z' });
    assert.equal(calls[0]?.method, 'GET');
    assert.equal(calls[0]?.headers.get('range'), 'bytes=0-0');
    assert.deepEqual(await s3.head('empty'), { key: 'empty', etag: '"e"', size: 0, lastModified: '2026-12-21T07:00:00.000Z' });
    assert.deepEqual(
      calls.slice(1).map((c) => c.method),
      ['GET', 'HEAD'],
    );
    assert.equal((await s3.head('odd'))?.size, 0);
    await assert.rejects(s3.head('denied'), (e) => e instanceof StorageError && e.code === 'AccessDenied');
  });

  test('PUT sends conditional and content headers and signs the payload', async (t) => {
    const calls = fakeS3(t, () => new Response(null, { headers: { etag: '"new"' } }));
    assert.deepEqual(await s3.put('k', 'data', { contentType: 'application/json', cacheControl: 'no-cache', ifMatch: '"old"' }), { etag: '"new"' });
    await s3.put('k2', new Uint8Array([1, 2]), { ifNoneMatch: '*' });
    const [first, second] = calls;
    assert.equal(first?.method, 'PUT');
    assert.equal(first?.body, 'data');
    assert.equal(first?.headers.get('if-match'), '"old"');
    assert.equal(first?.headers.get('content-type'), 'application/json');
    assert.equal(first?.headers.get('cache-control'), 'no-cache');
    assert.equal(first?.headers.get('x-amz-content-sha256'), '3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7');
    assert.equal(second?.headers.get('if-none-match'), '*');
  });

  test('PUT failures map to PreconditionFailedError or StorageError', async (t) => {
    const responses = [
      xmlError(412, 'PreconditionFailed'),
      xmlError(409, 'ConditionalRequestConflict'),
      xmlError(409, 'OperationAborted'),
      xmlError(404, 'NoSuchBucket'),
    ];
    fakeS3(t, () => responses.shift()!);
    await assert.rejects(s3.put('k', 'x', { ifNoneMatch: '*' }), PreconditionFailedError);
    await assert.rejects(s3.put('k', 'x', { ifMatch: '"e"' }), PreconditionFailedError);
    await assert.rejects(s3.put('k', 'x'), (e) => e instanceof StorageError && e.code === 'OperationAborted');
    await assert.rejects(s3.put('k', 'x'), (e) => e instanceof StorageError && e.code === 'NoSuchBucket');
  });

  test('DELETE is idempotent, honours If-Match', async (t) => {
    const responses = [new Response(null, { status: 204 }), new Response(null, { status: 404 }), xmlError(412, 'PreconditionFailed')];
    const calls = fakeS3(t, () => responses.shift()!);
    await s3.delete('k');
    await s3.delete('k');
    await assert.rejects(s3.delete('k', { ifMatch: '"e"' }), PreconditionFailedError);
    assert.equal(calls[2]?.headers.get('if-match'), '"e"');
  });

  test('LIST sends query parameters and parses contents, prefixes and tokens', async (t) => {
    const calls = fakeS3(
      t,
      () =>
        new Response(`<?xml version="1.0"?><ListBucketResult>
          <Prefix>p/</Prefix><IsTruncated>true</IsTruncated><NextContinuationToken>tok&amp;1</NextContinuationToken>
          <Contents><Key>p/a&amp;b&#x20;&#233;</Key><ETag>&quot;e1&quot;</ETag><Size>3</Size><LastModified>2026-12-21T07:00:00.000Z</LastModified></Contents>
          <Contents><Key>p/c</Key></Contents>
          <CommonPrefixes><Prefix>p/d/</Prefix></CommonPrefixes>
        </ListBucketResult>`),
    );
    const page = await s3.list({ prefix: 'p/', startAfter: 'p/0', continuationToken: 't', delimiter: '/', maxKeys: 2 });
    assert.deepEqual(page, {
      objects: [
        { key: 'p/a&b é', etag: '"e1"', size: 3, lastModified: '2026-12-21T07:00:00.000Z' },
        { key: 'p/c', etag: '', size: 0, lastModified: undefined },
      ],
      prefixes: ['p/d/'],
      nextToken: 'tok&1',
    });
    assert.deepEqual(Object.fromEntries(calls[0]!.url.searchParams), {
      'list-type': '2',
      prefix: 'p/',
      'start-after': 'p/0',
      'continuation-token': 't',
      delimiter: '/',
      'max-keys': '2',
    });
    assert.equal(calls[0]?.url.pathname, '/bkt/');
  });

  test('LIST errors and untruncated results', async (t) => {
    const responses = [new Response('<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>'), xmlError(500, 'InternalError')];
    fakeS3(t, () => responses.shift()!);
    assert.deepEqual(await s3.list(), { objects: [], prefixes: [], nextToken: undefined });
    await assert.rejects(s3.list(), StorageError);
  });

  test('virtual-hosted style puts the bucket in the host', async (t) => {
    const calls = fakeS3(t, () => new Response('x'));
    await new S3Store({ ...options, forcePathStyle: false }).get('k');
    assert.equal(calls[0]?.url.host, 'bkt.s3.test:9000');
    assert.equal(calls[0]?.url.pathname, '/k');
  });

  test('presign builds a signed URL on the public endpoint', async () => {
    const url = new URL(await new S3Store({ ...options, publicEndpoint: 'https://files.example.com' }).presign('PUT', 'up/f.png', { expiresIn: 60 }));
    assert.equal(url.origin, 'https://files.example.com');
    assert.equal(url.pathname, '/bkt/up/f.png');
    assert.equal(url.searchParams.get('X-Amz-Expires'), '60');
    assert.equal(url.searchParams.get('X-Amz-Security-Token'), 'TOKEN');
    assert.match(url.searchParams.get('X-Amz-Signature')!, /^[0-9a-f]{64}$/);
    assert.equal(new URL(await s3.presign('GET', 'k')).searchParams.get('X-Amz-Expires'), '900');
  });

  test('createBucket sends the location constraint and tolerates existing buckets', async (t) => {
    const responses = [new Response(null), xmlError(409, 'BucketAlreadyOwnedByYou'), xmlError(403, 'AccessDenied')];
    const calls = fakeS3(t, () => responses.shift()!);
    assert.equal(await s3.createBucket(), true);
    assert.match(calls[0]!.body, /<LocationConstraint>eu-central-1<\/LocationConstraint>/);
    assert.equal(await s3.createBucket(), false);
    await assert.rejects(s3.createBucket(), StorageError);
  });

  test('createBucket in us-east-1 sends no body', async (t) => {
    const calls = fakeS3(t, () => new Response(null));
    await new S3Store({ ...options, region: 'us-east-1' }).createBucket();
    assert.equal(calls[0]?.body, '');
  });

  test('bucketExists', async (t) => {
    const responses = [new Response(null), new Response(null, { status: 404 }), new Response(null, { status: 403 })];
    fakeS3(t, () => responses.shift()!);
    assert.equal(await s3.bucketExists(), true);
    assert.equal(await s3.bucketExists(), false);
    await assert.rejects(s3.bucketExists(), StorageError);
  });
});

test('XML entity helpers round-trip', () => {
  const raw = `a&b<c>"d"'e'`;
  assert.equal(escapeXml(raw), 'a&amp;b&lt;c&gt;&quot;d&quot;&apos;e&apos;');
  assert.equal(unescapeXml(escapeXml(raw)), raw);
  assert.equal(unescapeXml('&#65;&#x42;&#X43;&unknown;'), 'ABC&unknown;');
});

test('HEAD without or with an invalid Last-Modified reports undefined', async (t) => {
  const replies = [new Response(null, { headers: { etag: '"e"' } }), new Response(null, { headers: { 'last-modified': 'garbage' } })];
  t.mock.method(globalThis, 'fetch', async () => replies.shift()!);
  const s3 = new S3Store({
    endpoint: 'http://s3.test',
    region: 'us-east-1',
    bucket: 'b',
    credentials: { accessKeyId: 'a', secretAccessKey: 's' },
    maxRetries: 0,
  });
  assert.equal((await s3.head('k'))?.lastModified, undefined);
  assert.equal((await s3.head('k'))?.lastModified, undefined);
  assert.equal(httpDateToIso('Mon, 21 Dec 2026 07:00:00 GMT'), '2026-12-21T07:00:00.000Z');
});

test('values read from S3 XML do not keep the whole response alive', async () => {
  const { setFlagsFromString } = await import('node:v8');
  const { runInNewContext } = await import('node:vm');
  const { text } = await import('../src/s3/xml.ts');
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc') as () => void;
  gc();
  const before = process.memoryUsage().heapUsed;
  const kept: string[] = [];
  for (let i = 0; i < 40; i++) {
    const xml = `<Contents><Key>prefix-01MACFKDYAXEDPR245VY8QH3R8/c/items/d/${i}.json</Key></Contents>${'<Contents/>'.repeat(25_000)}${i}`;
    kept.push(text(xml, 'Key')!);
  }
  gc();
  const grew = process.memoryUsage().heapUsed - before;
  assert.equal(kept[3], 'prefix-01MACFKDYAXEDPR245VY8QH3R8/c/items/d/3.json');
  assert.ok(grew < 2 * 1024 ** 2, `40 keys retained ${(grew / 1024 ** 2).toFixed(1)} MiB (each response is ~270 KiB)`);
});

suite('S3 If-Match on a deleted key', () => {
  test('S3Store maps 404 on conditional PUT to PreconditionFailedError', async (t) => {
    t.mock.method(globalThis, 'fetch', async () => new Response('<Error><Code>NoSuchKey</Code></Error>', { status: 404 }));
    const s3 = new S3Store({ endpoint: 'http://s3.test', region: 'us-east-1', bucket: 'b', credentials: { accessKeyId: 'a', secretAccessKey: 's' } });
    await assert.rejects(s3.put('k', 'x', { ifMatch: '"e"' }), PreconditionFailedError);
  });
});
