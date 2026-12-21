import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { parse, type StandardSchemaV1 } from '../src/db/schema.ts';
import { ValidationError } from '../src/errors.ts';

suite('schema', () => {
  const schema = (ok: boolean, async = false): StandardSchemaV1<number> => ({
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: (value) => {
        const result = ok ? { value: Number(value) } : { issues: [{ message: 'bad' }, { message: 'worse' }] };
        return async ? Promise.resolve(result) : result;
      },
    },
  });

  test('Standard Schema success and issues (sync and async)', async () => {
    assert.equal(await parse(schema(true), '4'), 4);
    assert.equal(await parse(schema(true, true), '5'), 5);
    await assert.rejects(parse(schema(false), 1), (e) => e instanceof ValidationError && e.message === 'bad; worse' && e.issues.length === 2);
    await assert.rejects(parse(schema(false, true), 1), ValidationError);
  });

  test('parse functions: passthrough, wrapped errors and non-Error throws', async () => {
    assert.equal(await parse(undefined, 'x'), 'x');
    const own = new ValidationError('own');
    await assert.rejects(
      parse(() => {
        throw own;
      }, 1),
      (e) => e === own,
    );
    await assert.rejects(
      parse(() => {
        throw new RangeError('range');
      }, 1),
      (e) => e instanceof ValidationError && e.cause instanceof RangeError,
    );
    await assert.rejects(
      parse(() => {
        throw 'text';
      }, 1),
      (e) => e instanceof ValidationError && e.message === 'text',
    );
  });
});
