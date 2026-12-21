import { createLogger, Database, intFromEnv, parseLevel, serve, storeFromEnv } from '../../src/index.ts';
import { createTodoApp } from './app.ts';
import { secretFromEnv } from './env.ts';
import { startPackJob } from './jobs.ts';
import { migrations } from './migrations.ts';

const env = process.env;
const logger = createLogger({ level: parseLevel(env.LOG_LEVEL), fields: { service: 'todo' } });

const { store, prefix } = storeFromEnv(env, { logger });
// readCache: hot reads come from memory; other replicas' writes show up within about a second.
// Every replica writes through this Database, so all of them announce their changes.
const db = new Database(store, { prefix, logger, readCache: true });
await db.init();

const adminToken = secretFromEnv(env, 'ADMIN_TOKEN');
if (!adminToken) logger.warn('ADMIN_TOKEN not set: /admin/* and /audit are disabled');
const writeToken = secretFromEnv(env, 'WRITE_TOKEN');
if (!writeToken) logger.warn('WRITE_TOKEN not set: the API is read-only');

const app = createTodoApp(db, {
  adminToken,
  writeToken,
  requestsPerMinute: intFromEnv(env, 'REQUESTS_PER_MINUTE', 300, { min: 0 }),
  trustProxy: intFromEnv(env, 'TRUST_PROXY', 0, { min: 0, max: 10 }),
  logger,
  corsOrigins: (env.CORS_ORIGINS ?? '')
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean),
  maxUploadBytes: intFromEnv(env, 'MAX_UPLOAD_BYTES', 100 * 1024 ** 2, { min: 1 }),
});

// After createTodoApp: migrations use the collections it defines (with their indexes).
const applied = await db.migrate(migrations);
if (applied.length) logger.info('migrations applied', { applied });

const packJob = startPackJob(db, { intervalMs: intFromEnv(env, 'PACK_INTERVAL_MINUTES', 60, { min: 0 }) * 60_000, logger });

const serving = await serve(app, {
  port: intFromEnv(env, 'PORT', 3000, { min: 0, max: 65535 }),
  drainDelayMs: intFromEnv(env, 'DRAIN_DELAY_MS', 5000, { min: 0 }),
  shutdownTimeoutMs: intFromEnv(env, 'SHUTDOWN_TIMEOUT_MS', 20_000, { min: 0 }),
  exit: false,
});
// Once the server has stopped taking requests: stop the pack job, flush the change feed, exit.
serving.server.once('close', () => {
  void (async () => {
    await serving.shutdown();
    await packJob.stop();
    await db.close();
    process.exit();
  })();
});
