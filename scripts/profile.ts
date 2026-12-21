#!/usr/bin/env node
/**
 * CPU profile of the benchmark: runs scripts/bench.ts with `--cpu-prof` (same env as the CLI,
 * arguments passed through) and prints the functions with the most self time.
 *
 *   npm run profile -- --only get-cached,pack-2000 [--duration 5] [--top 25] [--dir /tmp/pailstack-prof]
 *   node scripts/profile.ts --analyze some.cpuprofile [--top 25]
 *
 * Open the written .cpuprofile in Chrome DevTools (Performance tab) for flame charts.
 */
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

interface ProfileNode {
  id: number;
  callFrame: { functionName: string; url: string; lineNumber: number };
}
interface Profile {
  nodes: ProfileNode[];
  samples: number[];
  timeDeltas: number[];
}

const argv = process.argv.slice(2);
const take = (flag: string): string | undefined => {
  const at = argv.indexOf(flag);
  if (at < 0) return undefined;
  const [, value] = argv.splice(at, 2);
  return value;
};
const top = Number(take('--top') ?? 25);
const analyze = take('--analyze');

function report(file: string): void {
  const profile = JSON.parse(readFileSync(file, 'utf8')) as Profile;
  const byNode = new Map(profile.nodes.map((n) => [n.id, n]));
  const self = new Map<string, number>();
  let total = 0;
  profile.samples.forEach((id, i) => {
    const dt = profile.timeDeltas[i] ?? 0;
    total += dt;
    const { functionName, url, lineNumber } = byNode.get(id)!.callFrame;
    const where = url ? `${url.replace(/^file:\/\/.*?\/(src|scripts|node_modules)\//, '$1/')}:${lineNumber + 1}` : '';
    const name = `${functionName || '(anonymous)'} ${where}`.trim();
    self.set(name, (self.get(name) ?? 0) + dt);
  });
  console.log(`\n${file}: ${(total / 1e6).toFixed(1)} s sampled\n`);
  console.log('| self ms | % | function |\n|---:|---:|---|');
  for (const [name, us] of [...self].sort((a, b) => b[1] - a[1]).slice(0, top)) {
    console.log(`| ${(us / 1000).toFixed(0)} | ${((100 * us) / total).toFixed(1)} | ${name} |`);
  }
}

if (analyze) {
  report(analyze);
} else {
  const dir = take('--dir') ?? mkdtempSync(join(tmpdir(), 'pailstack-prof-'));
  const env = ['--env-file=.env'];
  const run = spawnSync(process.execPath, [...env, '--cpu-prof', `--cpu-prof-dir=${dir}`, 'scripts/bench.ts', ...argv], { stdio: 'inherit' });
  if (run.status !== 0) process.exit(run.status ?? 1);
  for (const file of readdirSync(dir).filter((f) => f.endsWith('.cpuprofile'))) report(join(dir, file));
  console.log(`\nprofiles kept in ${dir}`);
}
