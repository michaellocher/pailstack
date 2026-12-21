// Child process for production.test.ts: a server whose code loses a promise rejection.
import { Database } from '../../src/db/database.ts';
import { App } from '../../src/http/app.ts';
import { serve } from '../../src/http/serve.ts';
import { createLogger } from '../../src/logger.ts';
import { MemoryStore } from '../../src/storage/memory.ts';

const app = new App(new Database(new MemoryStore()), { logger: createLogger() });
await serve(app, { port: 0, host: '127.0.0.1', drainDelayMs: 5000, readiness: async () => {} });
void Promise.reject(new Error('lost promise'));
