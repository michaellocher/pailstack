import { HttpError } from './app.ts';

/** The request body as a stream that fails with 413 beyond `maxBytes` (a larger Content-Length at once); for unbuffered uploads. */
export function limitedBody(request: Request, maxBytes: number): ReadableStream<Uint8Array> {
  const tooLarge = () => new HttpError(413, `Payload too large (limit ${maxBytes} bytes)`);
  const declared = request.headers.get('content-length');
  if (declared !== null && Number(declared) > maxBytes) throw tooLarge();
  if (!request.body) return new ReadableStream({ start: (c) => c.close() });
  let size = 0;
  return request.body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        size += chunk.byteLength;
        if (size > maxBytes) controller.error(tooLarge());
        else controller.enqueue(chunk);
      },
    }),
  );
}
