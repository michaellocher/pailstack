import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { PreconditionFailedError, StorageError } from '../src/errors.ts';
import { ulid } from '../src/ids.ts';
import { listAll, type ObjectStore } from '../src/storage/types.ts';
import { isoIn, syncedClock } from '../src/time.ts';

/** Behaviour every ObjectStore must provide. Run against MemoryStore and (optionally) real S3. */
export function storeContract(name: string, makeStore: () => ObjectStore) {
  suite(`ObjectStore contract: ${name}`, () => {
    const store = makeStore();
    const root = `_test/${ulid()}/`;
    const toBytesOf = (s: string) => new TextEncoder().encode(s);
    const text = async (key: string) => new TextDecoder().decode((await store.get(root + key))?.body);

    test('get/head of a missing key returns null', async () => {
      assert.equal(await store.get(`${root}missing`), null);
      assert.equal(await store.head(`${root}missing`), null);
    });

    test('put then get, etag matches head', async () => {
      const { etag } = await store.put(`${root}a`, 'hello', { contentType: 'text/plain' });
      const obj = await store.get(`${root}a`);
      assert.equal(new TextDecoder().decode(obj?.body), 'hello');
      assert.equal(obj?.etag, etag);
      assert.equal((await store.head(`${root}a`))?.etag, etag);
      assert.equal((await store.head(`${root}a`))?.size, 5);
    });

    test('head reports size and etag of an empty object', async () => {
      const { etag } = await store.put(`${root}empty`, new Uint8Array());
      const info = await store.head(`${root}empty`);
      assert.equal(info?.etag, etag);
      assert.equal(info?.size, 0);
    });

    test('a request signed more than 15 minutes ago is rejected; a recent requestTime works', async () => {
      const clock = await syncedClock(store);
      await assert.rejects(store.put(`${root}stale`, 'x', { requestTime: isoIn(-20 * 60, clock) }), (e) => e instanceof StorageError && e.status === 403);
      assert.equal(await store.head(`${root}stale`), null);
      await store.put(`${root}recent`, 'x', { ifNoneMatch: '*', requestTime: isoIn(-5, clock) });
      assert.equal(await text('recent'), 'x');
    });

    test('If-None-Match: * only creates', async () => {
      await store.put(`${root}once`, '1', { ifNoneMatch: '*' });
      await assert.rejects(store.put(`${root}once`, '2', { ifNoneMatch: '*' }), PreconditionFailedError);
      assert.equal(await text('once'), '1');
    });

    test('If-Match guards against lost updates', async () => {
      const { etag } = await store.put(`${root}cas`, 'v1');
      const { etag: etag2 } = await store.put(`${root}cas`, 'v2', { ifMatch: etag });
      await assert.rejects(store.put(`${root}cas`, 'v3', { ifMatch: etag }), PreconditionFailedError);
      assert.notEqual(etag, etag2);
      assert.equal(await text('cas'), 'v2');
    });

    test('If-Match on a missing key is a failed precondition', async () => {
      const { etag } = await store.put(`${root}deleted`, 'x');
      await store.delete(`${root}deleted`);
      await assert.rejects(store.put(`${root}deleted`, 'y', { ifMatch: etag }), PreconditionFailedError);
      assert.equal(await store.get(`${root}deleted`), null);
    });

    test('concurrent create-only writes: exactly one wins', async () => {
      const results = await Promise.allSettled(Array.from({ length: 10 }, (_, i) => store.put(`${root}race-create`, `w${i}`, { ifNoneMatch: '*' })));
      assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
      for (const r of results) if (r.status === 'rejected') assert.ok(r.reason instanceof PreconditionFailedError, String(r.reason));
    });

    test('concurrent If-Match writes on one ETag: exactly one wins', async () => {
      const { etag } = await store.put(`${root}race-cas`, 'v0');
      const results = await Promise.allSettled(Array.from({ length: 10 }, (_, i) => store.put(`${root}race-cas`, `w${i}`, { ifMatch: etag })));
      assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
      for (const r of results) if (r.status === 'rejected') assert.ok(r.reason instanceof PreconditionFailedError, String(r.reason));
    });

    test('keys with special characters round-trip', async () => {
      const key = `${root}sp ace/ümlaut+plus=eq&amp(1)*!.json`;
      await store.put(key, 'x');
      assert.equal(new TextDecoder().decode((await store.get(key))?.body), 'x');
      assert.ok((await store.list({ prefix: `${root}sp ace/` })).objects.some((o) => o.key === key));
    });

    test('list is sorted, paginated, supports startAfter and delimiter', async () => {
      const p = `${root}list/`;
      for (const k of ['b', 'a', 'd/1', 'd/2', 'c']) await store.put(p + k, k);
      const all = await Array.fromAsync(listAll(store, { prefix: p, maxKeys: 2 }), (o) => o.key.slice(p.length));
      assert.deepEqual(all, ['a', 'b', 'c', 'd/1', 'd/2']);
      const after = await store.list({ prefix: p, startAfter: `${p}b` });
      assert.deepEqual(
        after.objects.map((o) => o.key.slice(p.length)),
        ['c', 'd/1', 'd/2'],
      );
      const shallow = await store.list({ prefix: p, delimiter: '/' });
      assert.deepEqual(
        shallow.objects.map((o) => o.key.slice(p.length)),
        ['a', 'b', 'c'],
      );
      assert.deepEqual(shallow.prefixes, [`${p}d/`]);
    });

    test('delete is idempotent', async () => {
      await store.put(`${root}gone`, 'x');
      await store.delete(`${root}gone`);
      await store.delete(`${root}gone`);
      assert.equal(await store.get(`${root}gone`), null);
    });

    const MiB = 1024 ** 2;
    const pattern = (size: number, seed: number) => Uint8Array.from({ length: size }, (_, i) => (i * 31 + seed) & 0xff);
    const streamOf = (data: Uint8Array, chunk = 1_000_003) =>
      new ReadableStream<Uint8Array>({
        start(controller) {
          for (let o = 0; o < data.byteLength; o += chunk) controller.enqueue(data.slice(o, o + chunk));
          controller.close();
        },
      });

    test('putStream: small body round-trips', async () => {
      const data = pattern(1000, 1);
      const { etag, size } = await store.putStream(`${root}stream-small`, streamOf(data, 100), { contentType: 'application/x-test' });
      const got = await store.get(`${root}stream-small`);
      assert.equal(size, 1000);
      assert.equal(got?.etag, etag);
      assert.equal(got?.contentType, 'application/x-test');
      assert.ok(Buffer.from(got!.body).equals(data));
    });

    test('putStream: multipart (>5 MiB, 3 parts) round-trips, etag matches head', async () => {
      const data = pattern(11 * MiB + 7, 2);
      const { etag, size } = await store.putStream(`${root}stream-big`, streamOf(data), { partSize: 5 * MiB, contentType: 'video/mp4' });
      assert.equal(size, data.byteLength);
      assert.match(etag, /-3"$/);
      const head = await store.head(`${root}stream-big`);
      assert.equal(head?.etag, etag);
      assert.equal(head?.size, data.byteLength);
      const got = await store.getStream(`${root}stream-big`);
      assert.equal(got?.contentType, 'video/mp4');
      assert.ok(Buffer.from(await new Response(got!.body).bytes()).equals(data));
    });

    test('putStream: conditional multipart completion (If-None-Match / If-Match)', async () => {
      const key = `${root}stream-cond`;
      const big = (seed: number) => streamOf(pattern(5 * MiB + 1, seed));
      const opts = { partSize: 5 * MiB };
      const first = await store.putStream(key, big(3), { ...opts, ifNoneMatch: '*' });
      await assert.rejects(store.putStream(key, big(4), { ...opts, ifNoneMatch: '*' }), PreconditionFailedError);
      await assert.rejects(store.putStream(key, big(5), { ...opts, ifMatch: '"0123456789abcdef0123456789abcdef-2"' }), PreconditionFailedError);
      assert.equal((await store.head(key))?.etag, first.etag);
      const second = await store.putStream(key, big(6), { ...opts, ifMatch: first.etag });
      assert.notEqual(second.etag, first.etag);
      assert.equal((await store.get(key))?.body[5], pattern(6, 6)[5]);
    });

    test('putStream: maxBytes aborts and writes nothing', async () => {
      await assert.rejects(
        store.putStream(`${root}stream-limit`, streamOf(pattern(6 * MiB, 7)), { partSize: 5 * MiB, maxBytes: 5 * MiB + 10 }),
        /exceeds the limit/,
      );
      assert.equal(await store.get(`${root}stream-limit`), null);
    });

    test('multipart primitives: complete, abort, presigned part upload', async (t) => {
      if (!store.createMultipartUpload) return t.skip('no multipart primitives');
      const key = `${root}direct`;
      const id = await store.createMultipartUpload(key, { contentType: 'text/plain' });
      const p1 = pattern(5 * MiB, 8);
      let part1: { partNumber: number; etag: string };
      if (store.presignPart) {
        const res = await fetch(await store.presignPart(key, id, 1, { expiresIn: 60 }), { method: 'PUT', body: p1 });
        assert.equal(res.status, 200, await res.text());
        part1 = { partNumber: 1, etag: res.headers.get('etag')! };
      } else {
        part1 = await store.uploadPart!(key, id, 1, p1);
      }
      const part2 = await store.uploadPart!(key, id, 2, toBytesOf('tail'));
      const { etag } = await store.completeMultipartUpload!(key, id, [part1, part2], { ifNoneMatch: '*' });
      assert.equal((await store.head(key))?.etag, etag);
      assert.equal((await store.head(key))?.size, 5 * MiB + 4);

      const abandoned = await store.createMultipartUpload(`${root}abandoned`);
      await store.uploadPart!(`${root}abandoned`, abandoned, 1, toBytesOf('x'));
      await store.abortMultipartUpload!(`${root}abandoned`, abandoned);
      await store.abortMultipartUpload!(`${root}abandoned`, abandoned);
      assert.equal(await store.head(`${root}abandoned`), null);
    });

    test('getIfNoneMatch: not-modified while the ETag holds, fresh copy after a change, null when gone', async (t) => {
      if (!store.getIfNoneMatch) return t.skip('no conditional GET');
      const key = `${root}cached`;
      const { etag } = await store.put(key, 'v1', { contentType: 'text/plain' });
      assert.equal(await store.getIfNoneMatch(key, etag), 'not-modified');
      const { etag: etag2 } = await store.put(key, 'v2', { contentType: 'text/plain' });
      const fresh = await store.getIfNoneMatch(key, etag);
      assert.ok(fresh && fresh !== 'not-modified');
      assert.equal(new TextDecoder().decode(fresh.body), 'v2');
      assert.equal(fresh.etag, etag2);
      assert.equal(fresh.contentType, 'text/plain');
      await store.delete(key);
      assert.equal(await store.getIfNoneMatch(key, etag2), null);
    });

    test('cleanup', async () => {
      for await (const { key } of listAll(store, { prefix: root })) await store.delete(key);
    });
  });
}
