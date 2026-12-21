import { type Database, LockedError, type Logger } from '../../src/index.ts';

export interface PackJob {
  /** Refresh all packs now, unless another replica holds the lock. Resolves true if this replica packed. */
  run(): Promise<boolean>;
  /** Stop the timer, abort a running pack and wait for it. */
  stop(): Promise<void>;
}

/** Refreshes all packs every `intervalMs` (0: only on `run()`); a lock lets one replica do it per round. */
export function startPackJob(db: Database, { intervalMs = 60 * 60_000, logger = db.logger }: { intervalMs?: number; logger?: Logger } = {}): PackJob {
  const stopping = new AbortController();
  let running: Promise<boolean> | undefined;

  const pack = async (): Promise<boolean> => {
    try {
      await using lock = await db.lock('pack-job', { ttlSeconds: 300 });
      const stats = await db.pack({ signal: AbortSignal.any([lock.signal, stopping.signal]) });
      logger.info('packs refreshed', { collections: Object.keys(stats).length });
      return true;
    } catch (error) {
      if (error instanceof LockedError) logger.debug('pack skipped: another replica is packing');
      else if (!stopping.signal.aborted) logger.warn('pack job failed', { error });
      return false;
    } finally {
      running = undefined;
    }
  };
  const run = (): Promise<boolean> => {
    if (stopping.signal.aborted) return Promise.resolve(false);
    running ??= pack();
    return running;
  };

  const timer = intervalMs > 0 ? setInterval(() => void run(), intervalMs) : undefined;
  timer?.unref();
  return {
    run,
    async stop() {
      clearInterval(timer);
      stopping.abort();
      await running;
    },
  };
}
