/**
 * Map `source` through `fn` with up to `window()` calls in flight (re-read before every refill),
 * yielding in source order. On early stop, in-flight results and their errors are dropped and the source is closed.
 */
export async function* ordered<A, B>(source: AsyncIterator<A>, fn: (item: A) => Promise<B>, window: () => number): AsyncGenerator<B> {
  const queue: Promise<B>[] = [];
  let exhausted = false;
  try {
    for (;;) {
      while (!exhausted && queue.length < Math.max(1, window())) {
        const step = await source.next();
        if (step.done) exhausted = true;
        else {
          const result = fn(step.value);
          result.catch(() => {}); // surfaced when it reaches the head of the queue, dropped otherwise
          queue.push(result);
        }
      }
      if (!queue.length) return;
      yield await queue.shift()!;
    }
  } finally {
    if (!exhausted) await source.return?.(undefined);
  }
}

/** Run `fn` for every item with at most `concurrency` calls in flight. Stops at the first error. */
export async function forEachConcurrent<A>(source: AsyncIterable<A>, fn: (item: A) => Promise<void>, concurrency: number): Promise<void> {
  const iterator = source[Symbol.asyncIterator]();
  let failed = false;
  let error: unknown;
  const worker = async () => {
    while (!failed) {
      const step = await iterator.next(); // async generators queue concurrent next() calls
      if (step.done) return;
      try {
        await fn(step.value);
      } catch (e) {
        if (!failed) [failed, error] = [true, e];
      }
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, concurrency) }, worker));
  if (failed) {
    await iterator.return?.(undefined);
    throw error;
  }
}
