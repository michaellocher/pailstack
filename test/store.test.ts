import { S3Store } from '../src/s3/client.ts';
import { MemoryStore } from '../src/storage/memory.ts';
import { storeContract } from './store-contract.ts';

storeContract('memory', () => new MemoryStore());

// Integration run against a real backend, e.g. `S3_ENDPOINT=http://localhost:9000 ... npm test`
const env = process.env;
if (env.S3_ENDPOINT && env.S3_ENDPOINT !== 'memory:') {
  storeContract(
    env.S3_ENDPOINT,
    () =>
      new S3Store({
        endpoint: env.S3_ENDPOINT!,
        region: env.S3_REGION ?? 'us-east-1',
        bucket: env.S3_BUCKET!,
        credentials: { accessKeyId: env.S3_ACCESS_KEY_ID!, secretAccessKey: env.S3_SECRET_ACCESS_KEY! },
        forcePathStyle: env.S3_FORCE_PATH_STYLE !== 'false',
      }),
  );
}
