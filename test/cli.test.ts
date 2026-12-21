import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { suite, test } from 'node:test';
import { promisify } from 'node:util';
import { LAYOUT_VERSION } from '../src/db/database.ts';

const run = promisify(execFile);

suite('cli', () => {
  const cli = (...args: string[]) => run(process.execPath, ['src/cli.ts', ...args], { env: { ...process.env, S3_ENDPOINT: 'memory:' } });

  test('doctor passes on the memory store', async () => {
    const { stdout } = await cli('doctor');
    assert.match(stdout, /All checks passed/);
    assert.doesNotMatch(stdout, /FAIL/);
  });

  test('pack and export run (empty memory bucket); named collections must exist', async () => {
    assert.equal((await cli('pack')).stdout, '');
    await assert.rejects(cli('pack', 'items'), (e: { code: number; stderr: string }) => e.code === 1 && /No such collection: items/.test(e.stderr));
    await assert.rejects(cli('export', 'items'), (e: { code: number; stderr: string }) => e.code === 1 && /No such collection: items/.test(e.stderr));
    await assert.rejects(cli('export'), (e: { code: number; stderr: string }) => e.code === 1 && /usage/.test(e.stderr));
  });

  test('init writes the manifest', async () => {
    const { stdout } = await cli('init');
    assert.match(stdout, new RegExp(`layout: ${LAYOUT_VERSION}`));
  });

  test('help works without storage configuration; unknown commands fail', async () => {
    const bare = { ...process.env, S3_ENDPOINT: '', S3_MAX_RETRIES: 'broken' };
    const { stdout } = await run(process.execPath, ['src/cli.ts', '--help'], { env: bare });
    assert.match(stdout, /pailstack <command>/);
    await assert.rejects(run(process.execPath, ['src/cli.ts', 'nope'], { env: bare }), (e: { code: number }) => e.code === 1);
  });

  test('doctor refuses to run without an explicit S3_ENDPOINT', async () => {
    const env = { ...process.env, S3_ENDPOINT: '' };
    await assert.rejects(
      run(process.execPath, ['src/cli.ts', 'doctor'], { env }),
      (e: { code: number; stderr: string }) => e.code === 1 && /S3_ENDPOINT is not set/.test(e.stderr),
    );
  });
});
