import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { suite, type TestContext, test } from 'node:test';
import { Blobs } from '../src/db/blobs.ts';
import { PreconditionFailedError, StorageError, TooLargeError } from '../src/errors.ts';
import { HttpError } from '../src/http/app.ts';
import { limitedBody } from '../src/http/body.ts';
import { type S3Options, S3Store } from '../src/s3/client.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { scoped } from '../src/storage/scoped.ts';
import { multipartEtag, partSizeFor } from '../src/storage/stream.ts';
import { MIN_PART_SIZE, type ObjectStore } from '../src/storage/types.ts';
import { sleep } from './helpers.ts';

const MiB = 1024 ** 2;

/** Deterministic pseudo-random bytes. */
export function bytes(size: number, seed = 1): Uint8Array {
  const out = new Uint8Array(size);
  let x = seed;
  for (let i = 0; i < size; i++) {
    x = (x * 1103515245 + 12345) >>> 0;
    out[i] = x >>> 24;
  }
  return out;
}

/** A web stream yielding `data` in uneven chunks; records whether it was cancelled. */
export function chunked(data: Uint8Array, chunk = 300_001) {
  const state = { cancelled: false, pulled: 0 };
  let offset = 0;
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (offset >= data.byteLength) return controller.close();
      controller.enqueue(data.slice(offset, offset + chunk));
      state.pulled += Math.min(chunk, data.byteLength - offset);
      offset += chunk;
    },
    cancel() {
      state.cancelled = true;
    },
  });
  return { stream, state };
}

const md5 = (b: Uint8Array) => `"${createHash('md5').update(b).digest('hex')}"`;

/** Wraps a MemoryStore's multipart calls with hooks. */
function hooked(store: MemoryStore, hooks: { uploadPart?: (n: number) => Promise<void> | void; complete?: () => void; put?: () => void }): ObjectStore {
  const wrapper = Object.create(store) as MemoryStore;
  return Object.assign(wrapper, {
    put: async (...a: Parameters<MemoryStore['put']>) => {
      hooks.put?.();
      return store.put(...a);
    },
    putStream: (...a: Parameters<MemoryStore['putStream']>) => MemoryStore.prototype.putStream.apply(wrapper, a),
    uploadPart: async (...a: Parameters<MemoryStore['uploadPart']>) => {
      await hooks.uploadPart?.(a[2]);
      a[4]?.signal?.throwIfAborted();
      return store.uploadPart(...a);
    },
    completeMultipartUpload: async (...a: Parameters<MemoryStore['completeMultipartUpload']>) => {
      hooks.complete?.();
      return store.completeMultipartUpload(...a);
    },
    createMultipartUpload: (...a: Parameters<MemoryStore['createMultipartUpload']>) => store.createMultipartUpload(...a),
    abortMultipartUpload: (...a: Parameters<MemoryStore['abortMultipartUpload']>) => store.abortMultipartUpload(...a),
  });
}

suite('putStream (memory)', () => {
  test('a body up to one part is a single PUT', async () => {
    const store = new MemoryStore();
    let completes = 0;
    const s = hooked(store, { complete: () => completes++ });
    const data = bytes(MIN_PART_SIZE);
    const { etag, size } = await s.putStream('k', chunked(data).stream, { contentType: 'x/y' });
    assert.equal(size, data.byteLength);
    assert.equal(etag, md5(data));
    assert.equal(completes, 0);
    assert.deepEqual((await store.get('k'))?.body, data);
    assert.equal((await store.get('k'))?.contentType, 'x/y');
  });

  test('an empty body creates an empty object; async iterables work too', async () => {
    const store = new MemoryStore();
    assert.equal((await store.putStream('e', (async function* () {})())).size, 0);
    assert.equal((await store.get('e'))?.body.byteLength, 0);
    await store.putStream(
      'i',
      (async function* () {
        yield new Uint8Array([1]);
        yield Buffer.from([2, 3]);
      })(),
    );
    assert.deepEqual([...(await store.get('i'))!.body], [1, 2, 3]);
  });

  test('larger bodies go multipart, round-trip exactly and leave no open upload', async () => {
    const store = new MemoryStore();
    const data = bytes(2 * MIN_PART_SIZE + 12_345, 7);
    const { etag, size } = await store.putStream('big', chunked(data).stream, { partSize: MIN_PART_SIZE, contentType: 'a/b' });
    assert.equal(size, data.byteLength);
    assert.match(etag, /^"[0-9a-f]{32}-3"$/);
    const got = await store.get('big');
    assert.ok(Buffer.from(got!.body).equals(data));
    assert.equal(got?.etag, etag);
    assert.equal(got?.contentType, 'a/b');
    assert.equal(store.openUploads, 0);
  });

  test('exactly one full part is a single PUT; one byte more is multipart', async () => {
    const store = new MemoryStore();
    assert.doesNotMatch((await store.putStream('a', chunked(bytes(MIN_PART_SIZE)).stream, { partSize: 1 })).etag, /-/);
    assert.match((await store.putStream('b', chunked(bytes(MIN_PART_SIZE + 1)).stream, { partSize: 1 })).etag, /-2"$/);
  });

  test('maxBytes: TooLargeError, upload aborted, source cancelled, nothing written', async () => {
    const store = new MemoryStore();
    const { stream, state } = chunked(bytes(3 * MIN_PART_SIZE));
    await assert.rejects(
      store.putStream('k', stream, { maxBytes: MIN_PART_SIZE + 10 }),
      (e) => e instanceof TooLargeError && e.maxBytes === MIN_PART_SIZE + 10,
    );
    assert.equal(await store.get('k'), null);
    assert.equal(store.openUploads, 0);
    assert.ok(state.cancelled, 'source stream cancelled');
    assert.ok(state.pulled < 2 * MIN_PART_SIZE, 'stopped reading early');
    await assert.rejects(store.putStream('s', chunked(bytes(11)).stream, { maxBytes: 10 }), TooLargeError);
    assert.equal(await store.get('s'), null);
    await store.putStream('ok', chunked(bytes(10)).stream, { maxBytes: 10 });
  });

  test('conditions apply on completion; a failed condition aborts the upload', async () => {
    const store = new MemoryStore();
    await store.put('k', 'original');
    const big = () => chunked(bytes(MIN_PART_SIZE + 1)).stream;
    const mp = { partSize: 1 };
    await assert.rejects(store.putStream('k', big(), { ...mp, ifNoneMatch: '*' }), PreconditionFailedError);
    await assert.rejects(store.putStream('k', big(), { ...mp, ifMatch: '"nope"' }), PreconditionFailedError);
    await assert.rejects(store.putStream('missing', big(), { ...mp, ifMatch: '"nope"' }), PreconditionFailedError);
    assert.equal(new TextDecoder().decode((await store.get('k'))?.body), 'original');
    assert.equal(store.openUploads, 0);
    const { etag } = (await store.head('k'))!;
    assert.match((await store.putStream('k', big(), { ...mp, ifMatch: etag })).etag, /-2"$/);
    await store.putStream('new', big(), { ...mp, ifNoneMatch: '*' });
    assert.equal((await store.head('k'))?.size, MIN_PART_SIZE + 1);
    await assert.rejects(store.putStream('new', chunked(bytes(3)).stream, { ifNoneMatch: '*' }), PreconditionFailedError);
  });

  test('a failing part aborts the upload and cancels the source', async () => {
    const store = new MemoryStore();
    const s = hooked(store, {
      uploadPart: (n) => {
        if (n === 2) throw new StorageError('boom', 500, 'InternalError');
      },
    });
    const { stream, state } = chunked(bytes(6 * MIN_PART_SIZE));
    await assert.rejects(s.putStream('k', stream, { concurrency: 1 }), /boom/);
    assert.equal(store.openUploads, 0);
    assert.equal(await store.get('k'), null);
    assert.ok(state.cancelled);
  });

  test('a failing source aborts the upload and surfaces its error', async () => {
    const store = new MemoryStore();
    const failing = (async function* () {
      yield bytes(MIN_PART_SIZE + 1);
      yield bytes(MIN_PART_SIZE);
      throw new Error('client went away');
    })();
    await assert.rejects(store.putStream('k', failing, { partSize: MIN_PART_SIZE }), /client went away/);
    assert.equal(store.openUploads, 0);
    assert.equal(await store.get('k'), null);
  });

  test('a failing completion aborts the upload', async () => {
    const store = new MemoryStore();
    const s = hooked(store, {
      complete: () => {
        throw new StorageError('nope', 500, 'InternalError');
      },
    });
    await assert.rejects(s.putStream('k', chunked(bytes(MIN_PART_SIZE + 1)).stream, { partSize: 1 }), /nope/);
    assert.equal(store.openUploads, 0);
  });

  test('signal: cancelling mid-upload aborts it', async () => {
    const store = new MemoryStore();
    const controller = new AbortController();
    const s = hooked(store, {
      uploadPart: async (n) => {
        if (n === 2) controller.abort(new Error('user cancelled'));
        await sleep(1);
      },
    });
    await assert.rejects(s.putStream('k', chunked(bytes(5 * MIN_PART_SIZE)).stream, { signal: controller.signal }), /user cancelled/);
    assert.equal(store.openUploads, 0);
    assert.equal(await store.get('k'), null);
    await assert.rejects(store.putStream('k', chunked(bytes(1)).stream, { signal: AbortSignal.abort(new Error('early')) }), /early/);
  });

  test('parts in flight never exceed concurrency; reading waits for a free slot', async () => {
    const store = new MemoryStore();
    let inflight = 0;
    let peak = 0;
    const s = hooked(store, {
      uploadPart: async () => {
        peak = Math.max(peak, ++inflight);
        await sleep(5);
        inflight--;
      },
    });
    const { stream, state } = chunked(bytes(8 * MIN_PART_SIZE + 1));
    await s.putStream('k', stream, { concurrency: 2 });
    assert.equal(peak, 2);
    assert.equal(state.pulled, 8 * MIN_PART_SIZE + 1);
    assert.equal((await store.head('k'))?.size, 8 * MIN_PART_SIZE + 1);
  });

  test('parts finishing out of order are completed in part-number order', async () => {
    const store = new MemoryStore();
    const s = hooked(store, { uploadPart: (n) => (n === 1 ? sleep(30) : undefined) });
    const data = bytes(3 * MIN_PART_SIZE + 9, 3);
    await s.putStream('k', chunked(data).stream, { partSize: 1 });
    assert.ok(Buffer.from((await store.get('k'))!.body).equals(data));
  });

  test('reading is bounded by concurrency (backpressure)', async () => {
    const store = new MemoryStore();
    const { stream, state } = chunked(bytes(10 * MIN_PART_SIZE), MiB);
    const gate = Promise.withResolvers<void>();
    let started = 0;
    const s = hooked(store, {
      uploadPart: async () => {
        started++;
        await gate.promise;
      },
    });
    const upload = s.putStream('k', stream, { concurrency: 2 });
    await sleep(50);
    assert.equal(started, 2);
    assert.ok(state.pulled <= 3 * MIN_PART_SIZE + 2 * MiB, `pulled ${state.pulled}`);
    gate.resolve();
    await upload;
  });

  test('part size starts at partSize (min 5 MiB) and doubles every 1000 parts, capped', () => {
    assert.equal(partSizeFor(8 * MiB, 1), 8 * MiB);
    assert.equal(partSizeFor(8 * MiB, 1000), 8 * MiB);
    assert.equal(partSizeFor(8 * MiB, 1001), 16 * MiB);
    assert.equal(partSizeFor(8 * MiB, 10_000), 512 * MiB);
    const total = Array.from({ length: 10_000 }, (_, i) => partSizeFor(8 * MiB, i + 1)).reduce((a, b) => a + b);
    assert.ok(total > 2 * 1024 ** 4, 'more than 2 TiB fit into 10 000 parts');
  });

  test('MemoryStore multipart validates like S3', async () => {
    const store = new MemoryStore();
    const id = await store.createMultipartUpload('k');
    const small = await store.uploadPart('k', id, 1, bytes(10));
    const last = await store.uploadPart('k', id, 2, bytes(10));
    await assert.rejects(store.completeMultipartUpload('k', id, [small, last]), (e) => e instanceof StorageError && e.code === 'EntityTooSmall');
    await assert.rejects(store.completeMultipartUpload('k', id, [{ ...small, etag: '"x"' }]), (e) => e instanceof StorageError && e.code === 'InvalidPart');
    await assert.rejects(store.completeMultipartUpload('k', id, [last, small]), (e) => e instanceof StorageError && e.code === 'InvalidPartOrder');
    await assert.rejects(store.completeMultipartUpload('k', id, []), (e) => e instanceof StorageError && e.code === 'MalformedXML');
    await assert.rejects(store.uploadPart('k', id, 0, bytes(1)), (e) => e instanceof StorageError && e.code === 'InvalidArgument');
    await assert.rejects(store.uploadPart('other', id, 1, bytes(1)), (e) => e instanceof StorageError && e.code === 'NoSuchUpload');
    assert.deepEqual(await store.completeMultipartUpload('k', id, [small]), { etag: multipartEtag([small]) });
    await assert.rejects(store.completeMultipartUpload('k', id, [small]), (e) => e instanceof StorageError && e.code === 'NoSuchUpload');
    await store.abortMultipartUpload('k', id);
  });

  test('scoped() prefixes putStream and multipart keys', async () => {
    const inner = new MemoryStore();
    const store = scoped(inner, 'app');
    await store.putStream('a', chunked(bytes(MIN_PART_SIZE + 1)).stream, { partSize: 1 });
    assert.equal((await inner.head('app/a'))?.size, MIN_PART_SIZE + 1);
    const id = await store.createMultipartUpload!('b');
    const part = await store.uploadPart!('b', id, 1, bytes(3));
    await store.completeMultipartUpload!('b', id, [part]);
    assert.equal((await inner.head('app/b'))?.size, 3);
    const id2 = await store.createMultipartUpload!('c');
    await store.abortMultipartUpload!('c', id2);
    assert.equal(inner.openUploads, 0);
  });
});

suite('blobs streaming and direct uploads', () => {
  test('putStream stores a blob with size and maxBytes', async () => {
    const store = new MemoryStore();
    const blobs = new Blobs(store);
    const data = bytes(MIN_PART_SIZE + 3);
    const { id, size, etag } = await blobs.putStream(chunked(data).stream, { contentType: 'image/png' });
    assert.equal(size, data.byteLength);
    assert.equal((await blobs.get(id))?.etag, etag);
    assert.equal((await blobs.get(id))?.contentType, 'image/png');
    await assert.rejects(blobs.putStream(chunked(data).stream, { id: 'x', maxBytes: 100 }), TooLargeError);
    assert.equal(await blobs.get('x'), null);
    await assert.rejects(blobs.putStream(chunked(data).stream, { signal: AbortSignal.abort() }));
  });

  test('startUpload / completeUpload / abortUpload; partUrl needs a presigning backend', async () => {
    const store = new MemoryStore();
    const blobs = new Blobs(store);
    const { id, uploadId } = await blobs.startUpload({ contentType: 'video/mp4' });
    const p2 = await store.uploadPart(`blobs/${id}`, uploadId, 2, bytes(4, 2));
    const p1 = await store.uploadPart(`blobs/${id}`, uploadId, 1, bytes(MIN_PART_SIZE, 1));
    assert.deepEqual(await blobs.completeUpload(id, uploadId, [p2, p1]), { id, etag: multipartEtag([p1, p2]) });
    assert.equal((await blobs.get(id))?.contentType, 'video/mp4');
    const second = await blobs.startUpload({ id: 'other' });
    await blobs.abortUpload('other', second.uploadId);
    assert.equal(store.openUploads, 0);
    await assert.rejects(blobs.partUrl(id, uploadId, 1), /does not support presignPart/);
    await assert.rejects(blobs.startUpload({ id: '../x' }), /Invalid id/);
  });
});

suite('limitedBody', () => {
  const post = (body: RequestInit['body'], headers: Record<string, string> = {}) =>
    new Request('http://x/', { method: 'POST', body, headers, duplex: 'half' } as RequestInit);

  test('rejects a declared Content-Length over the limit right away', () => {
    assert.throws(
      () => limitedBody(post('x'.repeat(11), { 'content-length': '11' }), 10),
      (e) => e instanceof HttpError && e.status === 413,
    );
  });

  test('passes bodies within the limit, empty bodies included', async () => {
    assert.equal(await new Response(limitedBody(post('0123456789'), 10)).text(), '0123456789');
    assert.equal(await new Response(limitedBody(post(null, {}), 10)).text(), '');
  });

  test('a streamed body over the limit fails putStream with 413 and writes nothing', async () => {
    const store = new MemoryStore();
    const { stream, state } = chunked(bytes(3 * MIN_PART_SIZE));
    const request = post(stream);
    await assert.rejects(store.putStream('k', limitedBody(request, MIN_PART_SIZE + 1)), (e) => e instanceof HttpError && e.status === 413);
    assert.equal(await store.get('k'), null);
    assert.equal(store.openUploads, 0);
    assert.ok(state.cancelled, 'request body cancelled');
  });
});

suite('S3Store multipart (mocked S3)', () => {
  const options: S3Options = {
    endpoint: 'http://s3.test:9000',
    region: 'eu-central-1',
    bucket: 'bkt',
    credentials: { accessKeyId: 'AK', secretAccessKey: 'SK' },
    maxRetries: 2,
  };
  interface Call {
    url: URL;
    method: string;
    headers: Headers;
    body: string;
    size: number;
  }
  function fakeS3(t: TestContext, reply: (call: Call) => Response | Promise<Response>) {
    const calls: Call[] = [];
    t.mock.method(globalThis, 'fetch', async (input: string, init: RequestInit = {}) => {
      const raw = (init.body as Uint8Array | undefined) ?? new Uint8Array();
      const call = { url: new URL(input), method: init.method ?? 'GET', headers: new Headers(init.headers), body: '', size: raw.byteLength };
      if (raw.byteLength < 10_000) call.body = new TextDecoder().decode(raw);
      calls.push(call);
      init.signal?.throwIfAborted();
      return reply(call);
    });
    t.mock.method(Math, 'random', () => 0);
    return calls;
  }
  const created = () => new Response('<InitiateMultipartUploadResult><UploadId>U&amp;1</UploadId></InitiateMultipartUploadResult>');
  const partEtag = (n: string) => `"${'0'.repeat(31)}${n}"`;

  test('create, upload parts, complete: requests are well-formed', async (t) => {
    const calls = fakeS3(t, (c) => {
      if (c.method === 'POST' && c.url.searchParams.has('uploads')) return created();
      if (c.method === 'PUT') return new Response(null, { headers: { etag: partEtag(c.url.searchParams.get('partNumber')!) } });
      return new Response('<CompleteMultipartUploadResult><ETag>&quot;final-2&quot;</ETag></CompleteMultipartUploadResult>');
    });
    const s3 = new S3Store(options);
    const res = await s3.putStream('dir/k', chunked(bytes(MIN_PART_SIZE + 5)).stream, {
      partSize: MIN_PART_SIZE,
      contentType: 'a/b',
      cacheControl: 'no-store',
      ifNoneMatch: '*',
    });
    assert.deepEqual(res, { etag: '"final-2"', size: MIN_PART_SIZE + 5 });
    const [create, ...rest] = calls;
    assert.equal(create?.url.search, '?uploads=');
    assert.equal(create?.headers.get('content-type'), 'a/b');
    assert.equal(create?.headers.get('cache-control'), 'no-store');
    assert.equal(create?.headers.has('if-none-match'), false, 'conditions belong on completion');
    const parts = rest.filter((c) => c.method === 'PUT').sort((a, b) => a.url.search.localeCompare(b.url.search));
    assert.deepEqual(
      parts.map((p) => [p.url.searchParams.get('partNumber'), p.url.searchParams.get('uploadId'), p.size]),
      [
        ['1', 'U&1', MIN_PART_SIZE],
        ['2', 'U&1', 5],
      ],
    );
    const complete = calls.at(-1)!;
    assert.equal(complete.method, 'POST');
    assert.equal(complete.url.searchParams.get('uploadId'), 'U&1');
    assert.equal(complete.headers.get('if-none-match'), '*');
    assert.equal(
      complete.body,
      '<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
        `<Part><PartNumber>1</PartNumber><ETag>&quot;${'0'.repeat(31)}1&quot;</ETag></Part>` +
        `<Part><PartNumber>2</PartNumber><ETag>&quot;${'0'.repeat(31)}2&quot;</ETag></Part></CompleteMultipartUpload>`,
    );
  });

  test('complete answering 200 with an <Error> body is a failure (retried when transient)', async (t) => {
    const completions = [
      new Response('<?xml version="1.0"?>\n<Error><Code>InternalError</Code><Message>try again</Message></Error>'),
      new Response('<CompleteMultipartUploadResult><ETag>"ok-1"</ETag></CompleteMultipartUploadResult>'),
      new Response('<Error><Code>PreconditionFailed</Code></Error>'),
      new Response('<Error><Code>AccessDenied</Code></Error>'),
    ];
    fakeS3(t, (c) => (c.headers.get('range') ? new Response(null, { status: 404 }) : completions.shift()!));
    const s3 = new S3Store(options);
    const parts = [{ partNumber: 1, etag: '"a"' }];
    assert.deepEqual(await s3.completeMultipartUpload('k', 'u', parts), { etag: '"ok-1"' });
    await assert.rejects(s3.completeMultipartUpload('k', 'u', parts, { ifMatch: '"x"' }), PreconditionFailedError);
    await assert.rejects(s3.completeMultipartUpload('k', 'u', parts), (e) => e instanceof StorageError && e.code === 'AccessDenied');
  });

  test('complete whose response got lost is recognised by the multipart ETag', async (t) => {
    const parts = [
      { partNumber: 1, etag: md5(bytes(10)) },
      { partNumber: 2, etag: md5(bytes(3)) },
    ];
    let completes = 0;
    fakeS3(t, (c) => {
      if (c.headers.get('range')) return new Response('x', { status: 206, headers: { etag: multipartEtag(parts), 'content-range': 'bytes 0-0/13' } });
      if (completes++ === 0) throw new TypeError('fetch failed');
      return new Response('<Error><Code>NoSuchUpload</Code></Error>', { status: 404 });
    });
    const s3 = new S3Store(options);
    assert.deepEqual(await s3.completeMultipartUpload('k', 'u', parts, { ifNoneMatch: '*' }), { etag: multipartEtag(parts) });
  });

  test('complete NoSuchUpload without a matching object is an error', async (t) => {
    fakeS3(t, (c) =>
      c.headers.get('range')
        ? new Response('x', { status: 206, headers: { etag: '"other-2"', 'content-range': 'bytes 0-0/1' } })
        : new Response('<Error><Code>NoSuchUpload</Code></Error>', { status: 404 }),
    );
    const s3 = new S3Store(options);
    await assert.rejects(s3.completeMultipartUpload('k', 'u', [{ partNumber: 1, etag: '"a"' }]), (e) => e instanceof StorageError && e.code === 'NoSuchUpload');
  });

  test('a failing part aborts the upload with DELETE ?uploadId', async (t) => {
    const calls = fakeS3(t, (c) => {
      if (c.method === 'POST') return created();
      if (c.method === 'DELETE') return new Response(null, { status: 204 });
      return new Response('<Error><Code>AccessDenied</Code></Error>', { status: 403 });
    });
    const s3 = new S3Store(options);
    await assert.rejects(
      s3.putStream('k', chunked(bytes(MIN_PART_SIZE + 1)).stream, { partSize: 1 }),
      (e) => e instanceof StorageError && e.code === 'AccessDenied',
    );
    const abort = calls.find((c) => c.method === 'DELETE');
    assert.equal(abort?.url.searchParams.get('uploadId'), 'U&1');
    assert.equal(abort?.url.pathname, '/bkt/k');
  });

  test('abort tolerates 404 and fails on other errors; create without UploadId fails', async (t) => {
    const responses = [
      new Response(null, { status: 404 }),
      new Response('<Error><Code>AccessDenied</Code></Error>', { status: 403 }),
      new Response('<x/>'),
      new Response(null, { status: 200 }),
    ];
    fakeS3(t, () => responses.shift()!);
    const s3 = new S3Store({ ...options, maxRetries: 0 });
    await s3.abortMultipartUpload('k', 'u');
    await assert.rejects(s3.abortMultipartUpload('k', 'u'), StorageError);
    await assert.rejects(s3.createMultipartUpload('k'), (e) => e instanceof StorageError && e.code === 'MalformedResponse');
    await assert.rejects(s3.uploadPart('k', 'u', 1, bytes(1)), (e) => e instanceof StorageError && e.code === 'MalformedResponse');
  });

  test('part retries reuse the retry logic; a caller abort stops retries', async (t) => {
    let attempts = 0;
    fakeS3(t, () => (attempts++ < 1 ? new Response(null, { status: 503 }) : new Response(null, { headers: { etag: '"p"' } })));
    const s3 = new S3Store(options);
    assert.deepEqual(await s3.uploadPart('k', 'u', 3, bytes(5)), { partNumber: 3, etag: '"p"' });
    assert.equal(attempts, 2);

    attempts = 0;
    const controller = new AbortController();
    t.mock.method(globalThis, 'fetch', async () => {
      attempts++;
      controller.abort(new Error('cancelled'));
      return new Response(null, { status: 503 });
    });
    await assert.rejects(s3.uploadPart('k', 'u', 1, bytes(5), { signal: controller.signal }), /cancelled/);
    assert.equal(attempts, 1);
  });

  test('getIfNoneMatch sends If-None-Match and maps 304, 404, 200 and errors', async (t) => {
    const responses = [
      new Response(null, { status: 304 }),
      new Response(null, { status: 404 }),
      new Response('new', { headers: { etag: '"e2"', 'content-type': 'text/plain' } }),
      new Response('<Error><Code>AccessDenied</Code></Error>', { status: 403 }),
    ];
    const calls = fakeS3(t, () => responses.shift()!);
    const s3 = new S3Store(options);
    assert.equal(await s3.getIfNoneMatch('k', '"e1"'), 'not-modified');
    assert.equal(calls[0]?.headers.get('if-none-match'), '"e1"');
    assert.equal(calls[0]?.method, 'GET');
    assert.equal(await s3.getIfNoneMatch('k', '"e1"'), null);
    const fresh = await s3.getIfNoneMatch('k', '"e1"');
    assert.ok(fresh && fresh !== 'not-modified');
    assert.deepEqual([new TextDecoder().decode(fresh.body), fresh.etag, fresh.contentType], ['new', '"e2"', 'text/plain']);
    await assert.rejects(s3.getIfNoneMatch('k', '"e1"'), (e) => e instanceof StorageError && e.code === 'AccessDenied');
  });

  test('scoped() forwards getIfNoneMatch only when the inner store has it', async () => {
    const inner = new MemoryStore();
    const store = scoped(inner, 'p');
    const { etag } = await store.put('a', 'x');
    assert.equal(await store.getIfNoneMatch!('a', etag), 'not-modified');
    assert.equal(await inner.getIfNoneMatch('p/a', etag), 'not-modified');
    const { getIfNoneMatch: _, ...without } = {
      ...inner,
      get: inner.get.bind(inner),
      getStream: inner.getStream.bind(inner),
      head: inner.head.bind(inner),
      put: inner.put.bind(inner),
      putStream: inner.putStream.bind(inner),
      delete: inner.delete.bind(inner),
      list: inner.list.bind(inner),
    } as ObjectStore;
    assert.equal(scoped(without, 'p').getIfNoneMatch, undefined);
  });

  test('a caller abort cancels the request in flight', { timeout: 5000 }, async (t) => {
    t.mock.method(
      globalThis,
      'fetch',
      (_: string, init: RequestInit) => new Promise((_resolve, reject) => init.signal!.addEventListener('abort', () => reject(init.signal!.reason))),
    );
    const s3 = new S3Store({ ...options, timeoutMs: 30_000 }); // only the caller's signal can end this
    const controller = new AbortController();
    const pending = s3.uploadPart('k', 'u', 1, bytes(5), { signal: controller.signal });
    setTimeout(() => controller.abort(new Error('user left')), 10);
    await assert.rejects(pending, /user left/);
  });

  test('presignPart signs partNumber and uploadId into the URL', async () => {
    const s3 = new S3Store({ ...options, publicEndpoint: 'https://files.example.com' });
    const url = new URL(await s3.presignPart('a b', 'U/1', 7, { expiresIn: 60 }));
    assert.equal(url.origin, 'https://files.example.com');
    assert.equal(url.pathname, '/bkt/a%20b');
    assert.equal(url.searchParams.get('partNumber'), '7');
    assert.equal(url.searchParams.get('uploadId'), 'U/1');
    assert.equal(url.searchParams.get('X-Amz-Expires'), '60');
    assert.match(url.searchParams.get('X-Amz-Signature')!, /^[0-9a-f]{64}$/);
  });

  test('upload timeouts grow with the body size', async (t) => {
    let aborted = false;
    t.mock.method(
      globalThis,
      'fetch',
      (_: string, init: RequestInit) =>
        new Promise((resolve, reject) => {
          init.signal!.addEventListener('abort', () => {
            aborted = true;
            reject(init.signal!.reason);
          });
          setTimeout(() => resolve(new Response(null, { headers: { etag: '"p"' } })), 60);
        }),
    );
    // 50 ms base + 32 KiB / 256 B per ms = 178 ms: a 60 ms answer fits.
    const s3 = new S3Store({ ...options, maxRetries: 0, timeoutMs: 50 });
    await s3.uploadPart('k', 'u', 1, bytes(32 * 1024));
    assert.equal(aborted, false);
    await assert.rejects(s3.uploadPart('k', 'u', 1, bytes(1)), /timed out after 51 ms/);
  });
});
