import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeValue } from '../src/db/encoding.ts';

test('number encoding preserves numeric order', () => {
  const values = [-Infinity, -1e300, -42.5, -1, -0.001, 0, 1e-300, 0.5, 1, 2, 10, 1e15, Number.MAX_VALUE].filter(Number.isFinite);
  const shuffled = values.toSorted(() => Math.random() - 0.5);
  const byKey = shuffled.toSorted((a, b) => (encodeValue(a) < encodeValue(b) ? -1 : 1));
  assert.deepEqual(byKey, values);
  assert.equal(encodeValue(-0), encodeValue(0));
});

test('string encoding preserves UTF-8 byte order and is key-safe', () => {
  const values = ['', 'A', 'Z', 'a', 'ab', 'abc', 'b', 'é', '日本', '😀'];
  const byKey = values.toSorted(() => Math.random() - 0.5).toSorted((a, b) => (encodeValue(a) < encodeValue(b) ? -1 : 1));
  assert.deepEqual(byKey, values);
  for (const v of values) assert.match(encodeValue(v), /^s[0-9a-f]*$/);
});

test('types never interleave', () => {
  const ordered = [null, false, true, -5, 5, 'x'].map((v) => encodeValue(v)[0]);
  assert.deepEqual(ordered, ['a', 'b', 'c', 'n', 'n', 's']);
});
