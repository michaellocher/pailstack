import assert from 'node:assert/strict';
import { suite, test } from 'node:test';
import { createLogger, parseLevel, silentLogger } from '../src/logger.ts';

suite('logger', () => {
  test('JSON lines with level filter, child fields and serialised errors', () => {
    const lines: string[] = [];
    const log = createLogger({ level: 'info', fields: { service: 's' }, write: (_l, line) => lines.push(line) });
    log.debug('hidden');
    log.child({ requestId: 'r1' }).error('failed', { error: new Error('boom', { cause: 'root' }), n: 10n });
    assert.equal(lines.length, 1);
    const entry = JSON.parse(lines[0]!);
    assert.match(entry.time, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/);
    assert.equal(entry.level, 'error');
    assert.equal(entry.service, 's');
    assert.equal(entry.requestId, 'r1');
    assert.equal(entry.error.message, 'boom');
    assert.equal(entry.error.cause, 'root');
    assert.match(entry.error.stack, /boom/);
    assert.equal(entry.n, '10');
  });

  test('default sink and level parsing', (t) => {
    const out = t.mock.method(console, 'log', () => {});
    const err = t.mock.method(console, 'error', () => {});
    const log = createLogger();
    log.info('i');
    log.warn('w');
    silentLogger.error('nothing');
    assert.equal(out.mock.callCount(), 1);
    assert.equal(err.mock.callCount(), 1);
    assert.equal(parseLevel('debug'), 'debug');
    assert.equal(parseLevel('loud'), 'info');
    assert.equal(parseLevel(undefined, 'warn'), 'warn');
  });
});
