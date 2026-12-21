#!/usr/bin/env node
/**
 * Load test against the configured store (same env as the CLI). Everything runs below a fresh
 * prefix `bench-<ulid>/` that is deleted afterwards.
 *
 *   node --env-file=.env scripts/bench.ts [--concurrency 8] [--duration 5] [--writers 8]
 *                                         [--blob-mib 20] [--blobs 3] [--only create,get,...] [--memory]
 */
import { randomBytes } from 'node:crypto';
import { setImmediate as yieldToIo } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import {
  App,
  type Collection,
  ConflictError,
  createLogger,
  Database,
  listAll,
  MemoryStore,
  type ObjectStore,
  serve,
  storeFromEnv,
  ulid,
} from '../src/index.ts';

const { values: args } = parseArgs({
  options: {
    concurrency: { type: 'string', default: '8' },
    duration: { type: 'string', default: '5' },
    writers: { type: 'string', default: '8' },
    'blob-mib': { type: 'string', default: '20' },
    blobs: { type: 'string', default: '3' },
    only: { type: 'string' },
    memory: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
});
if (args.help) {
  console.log('usage: scripts/bench.ts [--concurrency N] [--duration SECONDS] [--writers N] [--blob-mib N] [--blobs N] [--only a,b] [--memory]');
  process.exit(0);
}
const positive = (name: string, raw: string) => {
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) throw new Error(`--${name} must be a positive integer`);
  return n;
};
const concurrency = positive('concurrency', args.concurrency);
const durationMs = positive('duration', args.duration) * 1000;
const writers = positive('writers', args.writers);
const blobMiB = positive('blob-mib', args['blob-mib']);
const blobCount = positive('blobs', args.blobs);
const only = args.only ? new Set(args.only.split(',').map((s) => s.trim())) : undefined;

let root: ObjectStore;
let target: string;
let basePrefix = '';
if (args.memory) {
  root = new MemoryStore();
  target = 'memory';
} else {
  if (!process.env.S3_ENDPOINT || process.env.S3_ENDPOINT === 'memory:') {
    throw new Error('Set S3_ENDPOINT (e.g. node --env-file=.env scripts/bench.ts), or pass --memory explicitly');
  }
  const config = storeFromEnv(process.env, { logger: createLogger({ level: 'warn' }) });
  root = config.store;
  basePrefix = config.prefix ? `${config.prefix.replace(/\/$/, '')}/` : '';
  target = process.env.S3_ENDPOINT;
}
const prefix = `${basePrefix}bench-${ulid().toLowerCase()}/`;
const db = new Database(root, { prefix, logger: createLogger({ level: 'error' }) });

/** Deletes everything below the bench prefix; runs on success, failure and Ctrl-C. */
let cleaning: Promise<void> | undefined;
const cleanup = () =>
  (cleaning ??= (async () => {
    let removed = 0;
    const keys = await Array.fromAsync(listAll(root, { prefix }), (o) => o.key);
    for (let i = 0; i < keys.length; i += 32) {
      await Promise.all(keys.slice(i, i + 32).map((key) => root.delete(key)));
      removed += Math.min(32, keys.length - i);
    }
    console.error(`cleaned up ${removed} objects below ${prefix}`);
  })());
// Ctrl-C stops the workers first, then the `finally` below cleans up (a second Ctrl-C kills).
const interrupted = new AbortController();
process.once('SIGINT', () => {
  console.error('\ninterrupted: stopping workers, then cleaning up ...');
  interrupted.abort(new Error('interrupted'));
});

try {
  await db.init();

  interface Item {
    group: string;
    score: number;
    n: number;
  }
  interface Account {
    balance: number;
  }
  const items: Collection<Item> = db.collection<Item>('items', {
    indexes: { group: (d) => d.group, score: { by: (d) => d.score, desc: true }, group_score: { fields: (d) => [d.group, d.score], desc: true } },
  });
  const accounts: Collection<Account> = db.collection<Account>('accounts', {});

  interface Row {
    name: string;
    ops: number;
    seconds: number;
    p50: number;
    p95: number;
    p99: number;
    errors: number;
    note: string;
  }
  const rows: Row[] = [];

  const percentile = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] ?? Number.NaN;

  /** Runs `op` from `workers` loops until the deadline (or `iterations` total), recording latencies. */
  async function measure(
    name: string,
    op: (worker: number, i: number) => Promise<unknown>,
    { workers = concurrency, iterations, note = () => '' }: { workers?: number; iterations?: number; note?: (row: Row) => string } = {},
  ): Promise<Row | undefined> {
    interrupted.signal.throwIfAborted();
    if (only && !only.has(name)) return undefined;
    const latencies: number[] = [];
    const errors = new Map<string, number>();
    const start = performance.now();
    const deadline = start + durationMs;
    let started = 0;
    await Promise.all(
      Array.from({ length: workers }, async (_, worker) => {
        for (let i = 0; !interrupted.signal.aborted && (iterations === undefined ? performance.now() < deadline : started < iterations); i++) {
          started++;
          const t = performance.now();
          try {
            await op(worker, i);
            latencies.push(performance.now() - t);
          } catch (error) {
            const kind = Error.isError(error) ? `${error.name}: ${error.message.slice(0, 80)}` : 'unknown';
            errors.set(kind, (errors.get(kind) ?? 0) + 1);
          }
        }
      }),
    );
    interrupted.signal.throwIfAborted();
    const seconds = (performance.now() - start) / 1000;
    latencies.sort((a, b) => a - b);
    const row: Row = {
      name,
      ops: latencies.length,
      seconds,
      p50: percentile(latencies, 50),
      p95: percentile(latencies, 95),
      p99: percentile(latencies, 99),
      errors: [...errors.values()].reduce((a, b) => a + b, 0),
      note: '',
    };
    row.note = [note(row), ...[...errors].map(([k, v]) => `${v}× ${k}`)].filter(Boolean).join('; ');
    rows.push(row);
    console.error(`  done: ${name} (${row.ops} ops)`);
    return row;
  }

  const pick = <T>(list: readonly T[]) => list[Math.floor(Math.random() * list.length)]!;

  console.error(`pailstack bench → ${target}, prefix ${prefix}, concurrency ${concurrency}, ${durationMs / 1000}s per scenario`);

  const ids: string[] = [];
  await measure('create', async (_, i) => {
    const doc = await items.create({ group: `g${i % 20}`, score: Math.random() * 1000, n: 0 });
    ids.push(doc.id);
  });
  if (ids.length === 0) for (let i = 0; i < 20; i++) ids.push((await items.create({ group: `g${i}`, score: i, n: 0 })).id);

  await measure('get', () => items.require(pick(ids)));

  // A second instance with the read cache and change feed, as a replica would run it.
  if (!only || only.has('get-cached') || only.has('get-cached-fresh')) {
    await using cachedDb = new Database(root, { prefix, logger: createLogger({ level: 'error' }), readCache: true });
    const cachedItems = cachedDb.collection<Item>('items', {
      indexes: { group: (d) => d.group, score: { by: (d) => d.score, desc: true }, group_score: { fields: (d) => [d.group, d.score], desc: true } },
    });
    await measure('get-cached', () => cachedItems.require(pick(ids)), {
      note: () => `readCache: ${cachedDb.cache!.stats.hits} hits, ${cachedDb.cache!.stats.misses} misses`,
    });
    // Another replica keeps writing; the feed invalidates, so some reads go to S3.
    const writes = ids.slice(0, Math.max(1, Math.floor(ids.length / 10)));
    await using writerDb = new Database(root, { prefix, logger: createLogger({ level: 'error' }), announceChanges: true });
    const writerItems = writerDb.collection<Item>('items', {
      indexes: { group: (d) => d.group, score: { by: (d) => d.score, desc: true }, group_score: { fields: (d) => [d.group, d.score], desc: true } },
    });
    let writing = true;
    let written = 0;
    const writer = (async () => {
      while (writing)
        await writerItems
          .update(pick(writes), (d) => ({ ...d, n: d.n + 1 }))
          .then(
            () => written++,
            () => {},
          );
    })();
    // Cache hits finish without I/O; yield once per read so the writer and the feed poll get turns, as in a server.
    await measure(
      'get-cached-fresh',
      async () => {
        await yieldToIo();
        return cachedItems.require(pick(ids));
      },
      {
        note: () => `${written} writes to 10% of the documents meanwhile by another instance; ${cachedDb.cache!.stats.misses} misses so far`,
      },
    );
    writing = false;
    await writer;
  }

  const hot = await items.create({ group: 'hot', score: 0, n: 0 });
  let updates = 0;
  await measure(
    'update-contended',
    async () => {
      await items.update(hot.id, (d) => ({ ...d, n: d.n + 1 }));
      updates++;
    },
    {
      workers: writers,
      note: () => `${writers} writers, one document`,
    },
  );
  if (!only || only.has('update-contended')) {
    const final = (await items.require(hot.id)).data.n;
    if (final !== updates) throw new Error(`lost updates: counter ${final}, successful updates ${updates}`);
    rows.at(-1)!.note += `; counter ${final} = successful updates ✓`;
  }

  // Two Database instances stand in for two replicas: group commit only combines within one.
  const replicas = [db, new Database(root, { prefix, logger: createLogger({ level: 'error' }) })].map((d) => d.counter('bench', { shards: 16 }));
  let adds = 0;
  await measure(
    'counter-add',
    async (worker) => {
      await replicas[worker % 2]!.add('hot');
      adds++;
    },
    { workers: writers, note: () => `${writers} writers, 2 replicas, 16 shards` },
  );
  if (!only || only.has('counter-add')) {
    const total = await replicas[0]!.value('hot');
    if (total !== adds) throw new Error(`lost adds: counter ${total}, successful adds ${adds}`);
    rows.at(-1)!.note += `; value ${total} = successful adds ✓`;
  }

  if (!only || only.has('findBy-50') || only.has('compound-range-20'))
    for (let i = 0; i < 50; i++) await items.create({ group: 'fifty', score: 2000 + i, n: 0 });
  await measure('findBy-50', async () => {
    const hits = await Array.fromAsync(items.findBy('group', 'fifty'));
    if (hits.length !== 50) throw new Error(`findBy returned ${hits.length}`);
  });

  await measure('range-desc-20', async () => {
    const hits = await Array.fromAsync(items.range('score', { gte: 0, order: 'desc', limit: 20 }));
    for (let i = 1; i < hits.length; i++) if (hits[i]!.data.score > hits[i - 1]!.data.score) throw new Error('not descending');
  });

  await measure('compound-range-20', async () => {
    const hits = await Array.fromAsync(items.range('group_score', { prefix: ['fifty'], gte: 0, order: 'desc', limit: 20 }));
    if (hits.length !== 20 || hits.some((h) => h.data.group !== 'fifty')) throw new Error(`compound range returned ${hits.length}`);
    for (let i = 1; i < hits.length; i++) if (hits[i]!.data.score > hits[i - 1]!.data.score) throw new Error('not descending');
  });

  // Bulk reads: 2000 documents, scanned per document and through a pack.
  const BULK = 2000;
  const bulkNames = ['scan-2000', 'pack-2000', 'scan-2000-packed', 'count-2000-packed', 'findBy-1000-packed'];
  const bulk: Collection<Item> = db.collection<Item>('bulk', { indexes: { group: (d) => d.group } });
  if (!only || bulkNames.some((n) => only.has(n))) {
    const queue = Array.from({ length: BULK }, (_, i) => i);
    await Promise.all(
      Array.from({ length: 32 }, async () => {
        for (let i = queue.shift(); i !== undefined; i = queue.shift()) await bulk.create({ group: i % 2 ? 'odd' : 'even', score: i, n: 0 });
      }),
    );
  }
  const scanAll = async (options?: { bulk?: boolean }) => {
    const n = (await Array.fromAsync(bulk.scan(options))).length;
    if (n !== BULK) throw new Error(`scan returned ${n}`);
  };
  await measure('scan-2000', () => scanAll({ bulk: false }), { workers: 1 });
  await measure('pack-2000', () => bulk.pack(), { workers: 1, iterations: 1, note: () => 'first pack: reads every document once' });
  await measure('scan-2000-packed', () => scanAll(), { workers: 1 });
  await measure(
    'count-2000-packed',
    async () => {
      if ((await bulk.count()) !== BULK) throw new Error('count');
    },
    { workers: 1 },
  );
  await measure(
    'findBy-1000-packed',
    async () => {
      const n = (await Array.fromAsync(bulk.findBy('group', 'odd'))).length;
      if (n !== BULK / 2) throw new Error(`findBy returned ${n}`);
    },
    { workers: 1 },
  );

  const INITIAL = 1_000_000;
  const pairs = await Promise.all(
    Array.from(
      { length: concurrency },
      async () => [(await accounts.create({ balance: INITIAL })).id, (await accounts.create({ balance: INITIAL })).id] as const,
    ),
  );
  const transfer = (from: string, to: string) =>
    db.transaction(async (tx) => {
      const a = await tx.require(accounts, from);
      const b = await tx.require(accounts, to);
      await tx.replace(accounts, from, { balance: a.data.balance - 1 });
      await tx.replace(accounts, to, { balance: b.data.balance + 1 });
    });
  const totalOf = async (list: readonly string[]) => {
    let sum = 0;
    for (const id of list) sum += (await accounts.require(id)).data.balance;
    return sum;
  };

  await measure('tx-2doc', (worker) => transfer(pairs[worker]![0], pairs[worker]![1]), {
    note: () => 'disjoint documents per worker',
  });
  const [shared0, shared1] = pairs[0]!;
  await measure('tx-2doc-contended', (worker) => (worker % 2 ? transfer(shared0, shared1) : transfer(shared1, shared0)), {
    workers: writers,
    note: () => `${writers} writers, same 2 documents`,
  });
  if (!only || only.has('tx-2doc') || only.has('tx-2doc-contended')) {
    const total = await totalOf(pairs.flat());
    if (total !== INITIAL * pairs.length * 2) throw new Error(`transactions lost money: ${total}`);
    rows.findLast((r) => r.name.startsWith('tx-'))!.note += '; total balance preserved ✓';
  }

  const chunk = randomBytes(1024 * 1024);
  async function* blobBody() {
    for (let i = 0; i < blobMiB; i++) yield chunk;
  }
  await measure(`blob-${blobMiB}MiB`, () => db.blobs.putStream(ReadableStream.from(blobBody())), {
    workers: Math.min(2, blobCount),
    iterations: blobCount,
    note: (row) => `${((row.ops * blobMiB) / row.seconds).toFixed(1)} MiB/s, ${Math.min(2, blobCount)} parallel`,
  });

  if (!only || only.has('http-get')) {
    const app = new App(db, { logger: createLogger({ level: 'error' }) }).resource('/items', items);
    const serving = await serve(app, {
      port: 0,
      host: '127.0.0.1',
      drainDelayMs: 0,
      signals: [],
      handleProcessErrors: false,
      exit: false,
    });
    const base = `http://127.0.0.1:${serving.port}`;
    await measure('http-get', async () => {
      const response = await fetch(`${base}/items/${pick(ids)}`);
      await response.arrayBuffer();
      if (response.status !== 200) throw new Error(`HTTP ${response.status}`);
    });
    await serving.shutdown('bench done');
  }

  const fmt = (ms: number) => (Number.isNaN(ms) ? '-' : ms < 10 ? ms.toFixed(1) : Math.round(ms).toString());
  const table = [
    '| scenario | ops | ops/s | p50 ms | p95 ms | p99 ms | errors | notes |',
    '|---|---:|---:|---:|---:|---:|---:|---|',
    ...rows.map(
      (r) => `| ${r.name} | ${r.ops} | ${(r.ops / r.seconds).toFixed(1)} | ${fmt(r.p50)} | ${fmt(r.p95)} | ${fmt(r.p99)} | ${r.errors} | ${r.note} |`,
    ),
  ];
  console.log(`\npailstack bench: ${target}, concurrency ${concurrency}, ${durationMs / 1000} s per scenario\n`);
  console.log(table.join('\n'));

  const conflicts = rows.reduce((n, r) => n + (r.note.includes(ConflictError.name) ? 1 : 0), 0);
  if (conflicts) console.error(`${conflicts} scenario(s) had ConflictErrors after retries (expected under heavy contention)`);
} catch (error) {
  if (!interrupted.signal.aborted) throw error;
  process.exitCode = 130;
} finally {
  await cleanup();
}
