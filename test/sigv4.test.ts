import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EMPTY_SHA256, presignQuery, sha256Hex, signHeaders } from '../src/s3/sigv4.ts';

// Examples from the AWS S3 SigV4 documentation.
const ctx = {
  region: 'us-east-1',
  credentials: { accessKeyId: 'AKIAIOSFODNN7EXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY' },
  at: Temporal.Instant.from('2013-05-24T00:00:00Z'),
};
const host = 'examplebucket.s3.amazonaws.com';
const sig = (headers: Record<string, string>) => headers.authorization!.split('Signature=')[1];

test('GET object with Range header', () => {
  const headers = signHeaders({ method: 'GET', host, path: '/test.txt', headers: { Range: 'bytes=0-9' }, payloadHash: EMPTY_SHA256 }, ctx);
  assert.equal(sig(headers), 'f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41');
});

test('PUT object with encoded key and extra headers', () => {
  const body = 'Welcome to Amazon S3.';
  const headers = signHeaders(
    {
      method: 'PUT',
      host,
      path: '/test%24file.text',
      headers: { Date: 'Fri, 24 May 2013 00:00:00 GMT', 'x-amz-storage-class': 'REDUCED_REDUNDANCY' },
      payloadHash: sha256Hex(body),
    },
    ctx,
  );
  assert.equal(sig(headers), '98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd');
});

test('GET bucket listing with query parameters', () => {
  const headers = signHeaders({ method: 'GET', host, path: '/', query: { 'max-keys': '2', prefix: 'J' }, payloadHash: EMPTY_SHA256 }, ctx);
  assert.equal(sig(headers), '34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7');
});

test('pre-signed GET URL', () => {
  const qs = presignQuery({ method: 'GET', host, path: '/test.txt' }, { ...ctx, expiresIn: 86400 });
  assert.equal(new URLSearchParams(qs).get('X-Amz-Signature'), 'aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404');
});
