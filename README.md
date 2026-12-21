# pailstack

**Build Node.js apps on one S3 bucket.** pailstack is a TypeScript framework for Node.js 26 that stores everything in a single S3-compatible bucket: documents, indexes, unique constraints, transactions, locks, event logs, sessions and files. No database to run, no volumes, no Redis, and zero runtime dependencies.

- **Correct under concurrency.** Every write is an S3 conditional write. Unique constraints, multi-document transactions and indexes stay exact with many replicas writing at once.
- **Fast where it counts.** A read cache serves hot reads from memory, packs turn scans and big queries into a few requests, and concurrent updates to one document are combined into one write.
- **Runs anywhere S3 does.** AWS, Cloudflare R2, Hetzner and other EU providers, or self-hosted Versity, Ceph and SeaweedFS. `pailstack doctor` checks a provider in seconds.
- **Production built in.** Retries, timeouts, rotating credentials, JSON logs, health probes, graceful shutdown, auth with MFA and OIDC, rate limiting, a distroless container and a Kubernetes example.

| Benchmark | Over a network (21 ms away) | Local gateway |
|---|---:|---:|
| `get` by id, uncached | 162/s, p50 24 ms | 15,668/s |
| `get` with `readCache` | ~693,000/s | ~774,000/s |
| 8 writers updating one document | 196/s (plain conditional writes: 37/s, 82% conflicts) | 15,331/s (plain: 1,320/s, 83% conflicts) |
| Sharded counter, 2 replicas | 95 adds/s | 5,642 adds/s |
| Scan 2,000 documents | 2.3 s, **0.32 s with a pack** | 145 ms, **24 ms with a pack** |
| Count 2,000 documents (packed) | 0.33 s | 24 ms |
| `findBy` with 1,000 hits (packed) | 0.54 s | 43 ms |
| Transaction over 2 documents | 51/s, p50 0.15 s | 1,292/s |
| HTTP GET through the example app | 363/s | 5,630/s |

Measured with `npm run bench` (8 workers, 5 s per scenario) against a Versity gateway: once on a VPS 21 ms away from the client, once locally. Latency to the bucket dominates everything uncached, so measure your own bucket.

**Contents:** [Quick start](#quick-start) · [Concepts](#concepts) · [Guide](#guide) · [How consistency works](#how-consistency-works) · [Production](#production) · [CLI](#cli) · [Bucket layout](#bucket-layout) · [Known limits](#known-limits)

## Quick start

### In your project

Requires Node.js 26. pailstack isn't on the npm registry yet; install it from GitHub (npm 12 needs `--allow-git` for git dependencies, and builds the package on install):

```sh
npm install --allow-git=root github:michaellocher/pailstack          # latest main
npm install --allow-git=root github:michaellocher/pailstack#0.1.0    # a release tag
npx pailstack init --create-bucket     # reads S3_* from the environment, see .env.example
npx pailstack doctor                   # verify your storage
```

### Try the example app

Requires Node.js 26 and Docker.

```sh
git clone https://github.com/michaellocher/pailstack && cd pailstack
npm install
npm run s3:up                            # local S3 (Versity gateway), or point .env at AWS / R2 / Ceph ...
cp .env.example .env
npm run cli -- init --create-bucket      # create the bucket and write the layout manifest
npm run cli -- doctor                    # verify the backend supports everything pailstack needs
npm run dev                              # example app on :3000, see examples/todo/README.md
```

Without `S3_ENDPOINT`, the app uses an in-memory store, which is handy for quick experiments. With `NODE_ENV=production` it refuses to start without `S3_ENDPOINT`.

Development commands:

```sh
npm test                 # unit and contract tests (in-memory)
npm run test:coverage    # same, fails below 95% lines / 90% branches / 95% functions
npm run test:s3          # storage contract tests against the bucket in .env
npm run bench            # load test against the bucket in .env (cleans up after itself)
npm run profile          # same with CPU profiling, prints the most expensive functions
npm run lint             # Biome: formatting and lint rules
npm run format           # apply Biome formatting and safe fixes
npm run check            # lint + typecheck + coverage gate + build (run in CI)
docker compose -p pailstack --profile app up --build   # example app container next to the local S3
```

## Concepts

- **One bucket.** Everything lives in one bucket, optionally below a prefix (`S3_PREFIX`), so several apps or environments can share it. See [Bucket layout](#bucket-layout).
- **Collections of JSON documents.** Each document is one object. It has an id (a ULID by default, so ids sort by creation time), a version, timestamps and your data, validated by a schema function or any [Standard Schema](https://standardschema.dev) (zod, valibot, arktype).
- **Indexes are object keys.** An index entry is an empty object whose key contains the encoded value. S3 lists keys in sorted order, so a listing works like a B-tree for equality and range queries. Unique constraints are claim objects created with `If-None-Match: *`.
- **Conditional writes are the lock.** Every update is `PUT If-Match: <etag>`, every create `PUT If-None-Match: *`. A writer whose view is stale fails and retries; nothing gets lost. Transactions, locks and counters are built on the same primitive.
- **The document ETag is the HTTP ETag.** REST endpoints map `If-Match` and `If-None-Match` directly onto S3's conditions.

## Guide

All examples assume:

```ts
import { App, Database, createLogger, serve, storeFromEnv } from 'pailstack';

const { store, prefix } = storeFromEnv();   // S3_* environment variables, see .env.example
const db = new Database(store, { prefix });
await db.init();                            // idempotent: writes or checks the layout manifest
```

### Collections and queries

```ts
interface User { email: string; age: number; roles: string[]; team: string }

const users = db.collection<User>('users', {
  schema: parseUser,                                    // (input: unknown) => User, or any Standard Schema
  indexes: {
    role: (u) => u.roles,                               // an array indexes the document under each value
    age: { by: (u) => u.age, desc: true },              // desc: true also allows descending ranges
    by_team: { fields: (u) => [u.team, u.age] },        // compound: team, then age
  },
  unique: { email: (u) => u.email.toLowerCase() },
});

const doc = await users.create({ email: 'a@example.com', age: 30, roles: ['admin'] });
await users.update(doc.id, (u) => ({ ...u, age: u.age + 1 }));   // read-modify-write, retried on conflict
await users.replace(doc.id, { ...doc.data, age: 40 }, { ifMatch: doc.etag });   // fails if changed meanwhile
await users.delete(doc.id);

await users.get(id);                                    // Doc or null; require(id) throws NotFoundError
await users.findOne('role', 'admin');
for await (const u of users.findBy('role', 'admin', { limit: 100 })) { … }
const adults = await Array.fromAsync(users.range('age', { gte: 18, limit: 50 }));
const oldest = await Array.fromAsync(users.range('age', { order: 'desc', limit: 10 }));
for await (const u of users.scan({ after: lastId, limit: 100 })) { … }   // id order = creation order
users.findBy('by_team', ['core']);                      // compound prefix: whole team, ordered by age
users.range('by_team', { prefix: ['core'], gte: 30, limit: 20 });   // range on the next component
users.findBy('role', 'admin', { where: (u) => u.age > 40, limit: 10 });   // filter; limit counts matches
```

- A `Doc<T>` has `id`, `version`, `etag`, `createdAt`, `updatedAt` and `data`.
- Range bounds are `gt`, `gte`, `lt`, `lte`; all bounds must have the same type, and `null` is a real bound (it sorts first). Without bounds you get the whole index.
- Queries fetch documents with overlapping requests while keeping order and `limit`. `concurrency` defaults to 32 and can be set per collection or per query.
- **Compound indexes** (`{ fields: (d) => [a, b], desc?, arity? }`) sort by each component in turn. Query an exact tuple or a prefix with `findBy`, and range over the next component with `range(index, { prefix, gte, … })`. Return an array of tuples to index a document several times. Keep the tuples of one index the same length, or set `arity: n` to enforce it; without it, a shorter tuple is a prefix of longer ones and shows up in their prefix queries. Compound unique constraints work the same way: `unique: { email: (u) => [u.tenant, u.email] }`.
- **`where`** filters `scan`, `findBy`, `range`, `findOne` and `count` on current data before `limit`. It doesn't save reads, so narrow with an index first; with a pack, filtered scans read unchanged documents in bulk.
- `candidateIds()` and `rangeCandidateIds()` read only the index: they never miss a match but may include stale ids.
- Index values are validated before anything is written. NaN, Infinity or values longer than about 255 bytes fail with `ValidationError`.
- Changed an index definition? `collection.reindex({ signal })` rebuilds it; run it under a lock or as a migration.

### Bulk reads, packs and reporting

Without a pack, every document a scan or query returns costs one GET. A pack is a snapshot of a collection in a few large objects. With one, a scan lists the documents (1,000 per request, which also returns each ETag), takes every document whose ETag matches from the pack, and GETs only the ones changed since.

```ts
await db.pack();                         // all collections; run it periodically, e.g. hourly
await users.pack();                      // one collection; returns PackStats
await users.dropPack();

const total = await users.count();                                   // exact
const admins = await users.count('role', 'admin');
const adults = await users.count('age', { range: { gte: 18 } });
const [a, b] = await users.getMany([idA, idB]);                      // input order, null if missing

const byRole = await users.aggregate({
  groupBy: (u) => u.roles[0] ?? null,
  values: { age: (u) => u.age },
});                                     // [{ key, count, values: { age: { count, sum, min, max, avg } } }]

for await (const [order, customer] of join(orders.scan(), customers, (o) => o.customerId)) { … }

await users.export().pipeTo(Writable.toWeb(process.stdout));         // NDJSON, one document per line
```

- **Results are always current.** A packed copy is used only if its ETag equals the one the listing reports now; anything else is read normally.
- **Packs are incremental.** Only documents changed since the previous pack are read, and only changed segments are uploaded. Old segments are deleted after 30 minutes, so running readers never lose them.
- **Automatic choice.** `scan()` uses the pack when one exists and the limit is at least 256. `findBy()` and `range()` switch to it when they have many hits relative to the collection size. `{ bulk: true | false }` on any query overrides the choice.
- `aggregate()` and `join()` also work on any query result (`source`, or the standalone `aggregate(docs, …)`). `join()` fetches referenced documents in batches with `getMany()` and reads each one once.
- **SQL on your data.** `await orders.exportTo({ gzip: true })`, `db.exportAll()` or `pailstack export --all --gzip` from a cron job writes `exports/<collection>.ndjson.gz` into the bucket. It reads through packs, streams via multipart and replaces the previous export atomically; `exports/_meta/<key>.json` records the count and time. The CLI then prints DuckDB statements to query the exports in place:

  ```sql
  INSTALL httpfs; LOAD httpfs;
  CREATE SECRET pailstack (TYPE s3, KEY_ID '…', SECRET '…', REGION 'eu-central-1', ENDPOINT 'fsn1.your-objectstorage.com', URL_STYLE 'path', USE_SSL true);
  SELECT data.status, count(*), sum(data.total) FROM read_json('s3://bucket/exports/orders.ndjson.gz') GROUP BY 1;
  ```

  An export always reads current data (never the read cache) and is a snapshot as of `exportedAt`; refresh it as often as your reports need. For a quick local look, `pailstack export orders > orders.ndjson` writes to stdout.

  **Exports and secrets.** `exportAll()` and `pailstack export --all` skip `auth_*` and `_*` collections, which hold password and recovery-code hashes, sealed TOTP seeds, emails and session IPs. Pick collections with `include` / `exclude` (`--exclude <name>`); exporting a sensitive one needs `allowSensitive: true` (`--include-secrets`). Give DuckDB its own read-only key, limited to the exports, and never the application's key:

  ```json
  { "Version": "2012-10-17", "Statement": [
    { "Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::BUCKET/PREFIX/exports/*" },
    { "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::BUCKET",
      "Condition": { "StringLike": { "s3:prefix": "PREFIX/exports/*" } } } ] }
  ```

### Hot documents and counters

Concurrent `update()` calls for the same document in one process are combined into one write (group commit): one conditional PUT applies all queued changes in call order.

- Each caller gets the document as written by its round, which may include changes queued with it. The version grows by one per round.
- A change that throws or fails validation fails only its own caller. A unique conflict falls back to one write per change, so only the offending caller fails.
- Calls with `ifMatch` are never combined.

Across replicas, writers to one document still conflict and retry. For values many replicas change at once (likes, views, quotas), use a sharded counter:

```ts
const likes = db.counter('likes', { shards: 16 });
await likes.add(postId);           // or add(postId, n)
await likes.value(postId);         // one LIST plus one GET per shard
await likes.reset(postId);
```

Adds go to a random shard, so throughput grows with the shard count. Every add counts exactly once, also when it is retried after a timeout. If `add()` throws after its retries ran out on an unclear outcome, the add may or may not have been applied. `value()` is not a snapshot across shards, and `reset()` is not atomic with concurrent adds.

### Read cache

```ts
const db = new Database(store, { prefix, readCache: true });   // or readCache: { maxStaleMs, pollMs, ... }
```

- `get`, `scan` and query results are served from memory; `count()`, `export()`, `exportTo()` and `aggregate()` always read current data. Only documents are cached, not claims, locks, manifests or pack segments. Every write publishes the changed document keys to a change feed (`_changes/`, batched every 100 ms), and every instance lists the feed once a second and drops those keys.
- Other instances' writes are visible within about 1 s. If an announcement is lost (crash, failed append), they are visible after `maxStaleMs` (default 30 s) at the latest. Your own writes are visible at once. If the process was suspended (laptop sleep, paused VM), the cache is cleared on wake-up.
- Writes, transactions, unique constraints and index maintenance always check S3 and never act on a cached copy. Index listings are never cached, so a query may return an older version of a document but never misses a moved value.
- Every instance that writes needs `readCache` or `announceChanges: true`; otherwise cached instances see its writes only after `maxStaleMs`.
- `db.cache` gives stats and `clear()`, `db.syncChanges()` publishes and applies changes immediately, and `db.close()` (or `await using db = ...`) stops the feed.
- Options: `maxStaleMs` (30,000), `feed` (true), `pollMs` (1,000), `flushMs` (100), `lookbackMs` (15,000), `retentionMs` (10 min), `maxBytes`, `maxEntries`.
- Alternatively, wrap the store in `CachedStore` yourself: it revalidates every read with a conditional GET (304 costs no body transfer), or serves without a request for `ttlMs`. Under a `Database`, its `ttlMs` applies only to public reads.

### Transactions

```ts
await db.transaction(async (tx) => {
  const from = await tx.require(accounts, a);
  const to = await tx.require(accounts, b);
  await tx.replace(accounts, a, { ...from.data, balance: from.data.balance - 10 });
  await tx.replace(accounts, b, { ...to.data, balance: to.data.balance + 10 });
}, { retries: 5, timeoutSeconds: 30 });
```

- Atomic and serializable across any documents of any collections: readers see all of a transaction's writes or none, and write skew is impossible.
- `tx` has `get`, `require`, `create`, `replace`, `update` and `delete`. Unique values can be swapped between documents within one transaction.
- The callback re-runs on conflicts, so keep side effects out of it.
- Cost: about 4 + 2n requests for n documents. A transaction that writes one document and reads no others is a plain conditional write.
- `db.recoverTransactions()` finishes transactions whose client crashed; readers also do it lazily. Run it from a periodic job to keep `_tx/` empty.

### Event log and consumers

```ts
const audit = db.log<{ action: string }>('audit');
await audit.append({ action: 'login' });
for await (const entry of audit.read({ after: cursor, limit: 100 })) { … }

await using worker = audit.consume('mailer', async (entries, { signal }) => { … });   // durable, background
await audit.consumeOnce('mailer', handler);                                           // one batch, e.g. from a cron job
```

- Entry ids are ULIDs from the S3 server's clock, so entries from different instances sort consistently.
- A consumer runs on one replica at a time under a lease, delivers at least once, commits its cursor with conditional writes and backs off on handler errors.
- Entries are delivered as soon as they are listed, usually within about 1 s. Appends from other replicas can become visible out of order, so every poll also re-lists a `lookbackMs` window (15 s) and delivers late entries in a later batch. An append slower than 5 s is re-announced under a fresh id (`copyOf` points at the original), so the window covers every late entry.

### Locks and migrations

```ts
await using lock = await db.lock('nightly-job', { ttlSeconds: 60, waitMs: 0 });
await users.reindex({ signal: lock.signal });    // stops if the lease is lost

await db.migrate([
  { id: '2026-12-21-backfill', up: async (db, signal) => { … } },   // once per bucket, in order
]);
```

- Leases renew themselves every ttl/3 and abort `lock.signal` when lost. They run on the S3 server's clock, not the hosts' clocks.
- Migrations run under the `migrations` lock and write one marker per applied id. `up` must be idempotent: it runs again if the process dies before the marker is written. Never edit or reorder applied migrations.

### Blobs and uploads

```ts
const { id, size } = await db.blobs.putStream(limitedBody(request, 50 << 30), { contentType, maxBytes: 50 << 30 });
const blob = await db.blobs.stream(id);                       // { body: ReadableStream, etag, contentType, size }
const url = await db.blobs.url(id, { method: 'PUT' });        // pre-signed URL for a direct upload

const { uploadId } = await db.blobs.startUpload({ id });      // browsers upload big files in parts
const partUrl = await db.blobs.partUrl(id, uploadId, 1);
await db.blobs.completeUpload(id, uploadId, parts);
```

- `putStream` sends bodies up to one part (8 MiB) as a single PUT and larger ones as multipart, with bounded memory and parts that grow so objects up to about 2.5 TiB fit. Any failure aborts the upload.
- `limitedBody(request, maxBytes)` streams a request body and fails with 413 past the limit.
- Also: `put`, `get`, `delete`, `abortUpload`.

### HTTP app

```ts
const app = new App(db, { logger: createLogger(), trustProxy: 1 })
  .use(accessLog())
  .use(securityHeaders())
  .use(cors({ origins: ['https://app.example.com'] }))
  .resource('/users', users)
  .get('/hello/:name', ({ params }) => ({ hi: params['name'] }));

await serve(app, { port: 3000 });   // probes, timeouts, graceful shutdown
```

- Routes use `URLPattern`. Handlers get a `Context` with `request`, `url`, `params`, `db`, `log`, `ip`, `requestId`, `state` and `json()`, and return a `Response` or any JSON value.
- `resource(path, collection)` gives REST endpoints: `GET path` (`?limit`, `?after`, or `?by=<index>&value=<JSON>`; a JSON array is a tuple prefix on compound indexes and a literal string otherwise), `POST path`, and `GET`, `PUT`, `PATCH`, `DELETE` on `path/:id`. `If-Match` gives 412 on conflict and `If-None-Match` gives 304.
- Errors become RFC 9457 problem responses without internals; the details go to the log. Every response carries `x-request-id`.
- `app.fetch(request)` works without a socket, for tests and other runtimes.
- Behind a proxy, set `trustProxy` to the number of hops so `ctx.ip` is the client, not the ingress.

**Security helpers:**

- `readBytes(request, { maxBytes })` reads a body with a hard limit, counted while it streams. `ctx.json()` uses it with 1 MiB.
- `requireBearer(request, token)` is a constant-time bearer-token check: 401 for a missing or wrong token, 403 when no token is configured, so protected endpoints are closed by default.
- `safeContentType()` and `userContentResponse()` handle user uploads. Only inert types (images, PDF, plain text) are kept; everything else is stored and served as an `application/octet-stream` attachment. Responses always carry `nosniff` and `Content-Security-Policy: default-src 'none'; sandbox`. Sanitize the type at upload time too, because pre-signed URLs serve the stored type without going through the app.

### Authentication and rate limiting

Built in, with zero dependencies, stored in the same bucket:

```ts
const accounts = new Accounts(db, {
  notify: (message) => mailer.send(message),        // verification and reset tokens; delivery is yours
  secretsKey: env.SECRETS_KEY,                       // 32 bytes base64, encrypts TOTP seeds (required for MFA)
  recordClientInfo: false,                           // don't store IP / user agent on sessions
});
const oidc = new OidcVerifier({ issuer: 'https://id.example.eu/realms/main', audience: 'my-api' });
const login = new OidcLogin({ verifier: oidc, accounts, clientId: 'my-app', redirectUri: 'https://app.example.eu/auth/oidc/callback' });

app
  .use(rateLimit({ limiter: new MemoryLimiter({ capacity: 100, windowSeconds: 60 }) }))
  .use(authenticate({ accounts, oidc, allowedOrigins: ['https://app.example.eu'] }));
authRoutes(app, accounts, { registration: true });  // /auth/login, /auth/password/reset, /auth/mfa/totp/..., /auth/me
oidcRoutes(app, accounts, login);                     // /auth/oidc/login + /callback (code flow with PKCE)
app.get('/admin/stats', (ctx) => { requireRole(ctx, 'admin'); … });
```

- **Passwords:** scrypt (PHC format, parameters upgradable; weak hashes are rehashed on login). Login answers the same for unknown, wrong and disabled accounts, does the same work, and is throttled per account and per address.
- **Sessions:** 32 random bytes, stored only as a SHA-256 hash, with idle and absolute expiry. Delivered as a bearer token or a `__Host-` cookie (HttpOnly, Secure, SameSite=Lax). Cookie-authenticated state changes need a same-origin request or an allowed `Origin` (CSRF protection). Password changes, resets and "log out everywhere" revoke every session.
- **Email verification and password reset:** single-use, expiring tokens, stored hashed and delivered through `notify`. Requests for unknown addresses look identical.
- **MFA:** TOTP (RFC 6238) with replay protection and hashed recovery codes; login becomes two-step. Needs `secretsKey` (or `allowPlaintextSecrets: true` for tests).
- **OIDC:** access and ID token verification against any issuer (JWKS cached, refetched on key rotation; RS/PS/ES/EdDSA; `none` and HMAC are refused), plus the browser login (authorization code with PKCE, state and nonce). Identities are linked by issuer and subject, never by email alone (`linkVerifiedEmail` needs a verified local email). An unreachable provider gives 503, not 401.
- **Rate limiting:** `rateLimit()` with one of three limiters. Responses carry `RateLimit` and `RateLimit-Policy` headers; 429 comes with `Retry-After`.
  - `MemoryLimiter`: a token bucket per replica, with bounded memory.
  - `SharedLimiter`: one budget across all replicas. Each replica decides locally and syncs with the bucket every second, about one GET and one PUT per active key per second. It can overshoot by at most `replicas × localAllowance` per window and by default denies requests when the bucket is unreachable.
  - `BucketLimiter`: exact, but a GET and a PUT per request; keep it for low-volume endpoints.

## How consistency works

S3 is strongly consistent for read-after-write and supports conditional writes. Everything is built on those two properties:

| Need | Mechanism |
|---|---|
| No lost updates | `PUT If-Match: <etag>`; `update()` retries with jitter and combines concurrent calls in one process |
| Create-only, unique ids | `PUT If-None-Match: *` |
| Unique constraints | Claim object written with `If-None-Match: *`, recording the writer. A stuck update's claim is taken over at once by fencing that writer (bumping the document version so its write can't land). Values given up by updates and deletes are free immediately. A create that never landed blocks its value for `claimGraceSeconds` (default 5 s); then the next contender writes a tombstone at the stalled document key, so the create's `If-None-Match: *` can never land. |
| Transactions | `_tx` record plus per-document intents (`If-Match`), read-set validation after the intents, commit by one conditional flip of the record. Any reader rolls a crashed transaction forward or back. |
| Locks, leader election | Lease object with expiry, renewed every ttl/3, taken over with `If-Match` after expiry |
| Migrations | Run under the `migrations` lock, one marker object per applied id |
| Counters | Shards written with `If-Match` / `If-None-Match: *`; each shard remembers its last write ids, so a retried add counts once |
| HTTP concurrency | The document ETag is the HTTP ETag: `If-Match` returns 412, `If-None-Match` returns 304 |

**Queries never miss a committed document and never return a wrong one.** Every document version carries an index generation. A write that changes index entries writes all entries of the new version under a fresh generation before the document, and deletes the old generation only afterwards. If an index write fails, the document write doesn't happen. Leftover entries from failed or crashed writers can only be superfluous: every hit is re-checked against the document, queries remove dead entries lazily, and `reindex()` cleans up completely.

**Stalled writes are provably dead after a bounded time.** Creates are signed with their claim time, and S3 rejects requests signed more than 15 minutes ago, so a create stuck in the network can't land later. Deletes leave a small tombstone for 30 minutes for the same reason. `pailstack doctor` checks that the provider enforces this.

**One clock.** Every S3 response's `Date` header calibrates a process-wide `Clock`. Leases, sessions, tokens, unique claims, transaction expiry and log ids all use it, so instances with skewed host clocks still agree. If an app talks to two S3 servers, give the second store its own `new Clock()`.

## Production

### Backend requirements

Any S3 API with SigV4 works if it has:

- **atomic** conditional `PUT` (`If-Match` and `If-None-Match: *`),
- conditional `DELETE` (`If-Match`),
- multipart upload,
- rejection of requests signed more than 15 minutes ago (standard SigV4 behaviour).

Conditions on `CompleteMultipartUpload` are needed for conditional streaming writes. `GET If-None-Match` (304) makes the read cache cheaper, and LIST returning current ETags makes packs work. Support differs between providers and versions, so **run `pailstack doctor` against every new provider or bucket before going live**. `npm run test:s3` runs the full storage contract suite.

**Local dev and test backends** (evaluated 2026-12-21):

| Server | License | Result |
|---|---|---|
| **Versity S3 Gateway** v1.12.0 (used in `compose.yaml`) | Apache-2.0 | passes everything, verifies signatures, about 117 MB image |
| SeaweedFS 4.58 | Apache-2.0 | passes everything, heavier (about 1 GB image) |
| RustFS | Apache-2.0 | passes everything, younger project |
| Adobe S3Mock | Apache-2.0 | concurrent conditional writes are not atomic (several writers win) |
| Garage v2.1.0 | AGPL-3.0 | ignores `If-Match` / `If-None-Match` |
| Zenko CloudServer | Apache-2.0 | ignores `If-Match` / `If-None-Match` |
| LocalStack | proprietary | requires an account token since 2026 |
| MinIO | AGPL-3.0 | no public container images anymore |

### Providers

All S3-compatible services are configured the same way; only the endpoint, region and path style differ. The endpoints below are examples: check your provider's documentation and **verify with `pailstack doctor`**. These providers have not been tested, only the local servers above.

| Provider | `S3_ENDPOINT` (example) | `S3_REGION` | Credentials |
|---|---|---|---|
| Self-hosted (Versity, Ceph RGW, SeaweedFS, RustFS) | `http://versitygw.storage.svc:7070` | `us-east-1` | static keys or `*_FILE` |
| Hetzner Object Storage | `https://fsn1.your-objectstorage.com` | `fsn1` | static keys or `*_FILE` |
| IONOS, OVHcloud, Scaleway, other EU providers | provider endpoint | provider region | static keys or `*_FILE` |
| Cloudflare R2 | `https://<account>.r2.cloudflarestorage.com` | `auto` | static keys |
| AWS S3 | `https://s3.eu-central-1.amazonaws.com` | `eu-central-1` | static keys, EKS IRSA, EKS Pod Identity, ECS task role |

All settings come from environment variables; see `src/config.ts` and `.env.example`. Invalid values stop the process at startup.

### Bucket setup checklist

- **One bucket per environment**, or one bucket with an `S3_PREFIX` per environment. Never share a prefix between staging and production.
- **Least-privilege key:** `GetObject`, `PutObject`, `DeleteObject` and `ListBucket` on this bucket (and prefix) only. `pailstack init --create-bucket` also needs `CreateBucket`, so run it once with an admin key.
- **Enable versioning** if the provider supports it, with a lifecycle rule that expires noncurrent versions after, say, 30 days. This is your backup and undo. For disaster recovery, add replication to a second location.
- **Lifecycle rule `AbortIncompleteMultipartUpload`** (e.g. after 1 day), in case aborting a failed upload itself fails.
- **Block public access.** Pre-signed URLs keep working.
- **Run `pailstack doctor`** with the production credentials before the first deploy.
- **Periodic jobs:** `pailstack pack` (e.g. hourly) if you scan or run big queries, and `db.recoverTransactions()` if you use transactions.

### Resilience built in

- **S3 client:**
  - Per-attempt timeout (`S3_TIMEOUT_MS`), growing with the body size.
  - Retries with full-jitter backoff on 429, 5xx, timeouts and network errors (`S3_MAX_RETRIES`), honouring `Retry-After` up to 30 s.
  - Clock-skew correction from the server's `Date` header.
  - A conditional PUT whose response got lost is resolved by reading the object back.
  - Errors carry `ambiguous: true` when an earlier attempt may have landed. The data layer then keeps claims and index entries rather than risk losing them; leftovers are cleaned up once provably dead.
  - Retries are logged as `s3 retry`.
- **Credentials:** static keys; `*_FILE` secrets, re-read every 60 s so key rotation needs no restart; AWS web identity (IRSA) and container credentials (ECS, EKS Pod Identity), refreshed before they expire.
- **Locks:** long jobs (`reindex({ signal })`, migrations) stop when their lease is lost instead of running unprotected.
- **HTTP:** request bodies are size-limited while streaming; errors never leak internals.

### Running in containers

`serve(app, options)` is the production entrypoint:

- **Probes:** `/healthz` (liveness) answers while the process runs. `/readyz` (readiness) checks the bucket, cached for 5 s, and returns 503 while shutting down. Probes bypass middleware, so they are not authenticated or access-logged.
- **Timeouts:** keep-alive 65 s, longer than typical load-balancer idle timeouts. Header and request timeouts are 60 s.
- **Graceful shutdown on SIGTERM/SIGINT:**
  1. Report not-ready.
  2. Keep serving for `drainDelayMs` (5 s) so the load balancer stops sending traffic.
  3. Stop accepting connections.
  4. Let in-flight requests finish, up to `shutdownTimeoutMs` (20 s).
  5. Cut whatever is left, then exit.

  Set `terminationGracePeriodSeconds` higher than the sum (the example uses 30).
- **Crashes:** an unhandled rejection or uncaught exception is logged, triggers the same graceful shutdown, and exits with code 1 so the orchestrator restarts the pod.
- **Logs:** JSON lines on stdout/stderr (`LOG_LEVEL`), with `time` as an ISO 8601 instant, `level`, `msg`, `requestId` and serialised errors.

The `Dockerfile` builds a distroless, non-root image (about 260 MB, no shell). It works with a read-only root filesystem, because the app writes nothing locally. `deploy/kubernetes.yaml` shows a Deployment with probes, secrets mounted as files, a hardened `securityContext`, a Service and a PodDisruptionBudget.

### Publishing the package

`npm run build` emits `dist/` (ES modules, `.d.ts`, source maps), and `npm pack` runs it automatically. Inside this repo, Node runs the `.ts` sources directly. Before publishing to your internal registry, choose a scope (for example `@your-org/pailstack`), set `publishConfig.registry`, and remove `"private": true`. `private` is set on purpose so nothing reaches the public npm registry by accident. Versions and git tags follow semver without a `v` prefix (`0.1.0`); see [CHANGELOG.md](CHANGELOG.md).

## CLI

`pailstack <command>` (in this repo: `npm run cli -- <command>`). Configuration comes from the `S3_*` environment variables.

| Command | What it does |
|---|---|
| `init [--create-bucket]` | Create the bucket (optional) and write the layout manifest. Idempotent. |
| `doctor` | Verify the backend: conditional PUT and DELETE, a race of 10 create-only writers, read-after-write, LIST and its ETags, multipart uploads and their conditions, conditional GET, and rejection of requests signed 20 minutes ago. |
| `pack [collection...]` | Refresh the packs of all or some collections. Run it periodically, e.g. hourly. |
| `export <collection>` | Write all documents as NDJSON to stdout. |
| `export <collection...> --to-bucket [--gzip]` | Write NDJSON exports to `exports/` in the bucket and print DuckDB statements to query them. |
| `export --all [--gzip] [--exclude <name>]` | The same for every collection except `auth_*` and `_*` (add `--include-secrets` to export those). |
| `--help`, `-h` | Show the help. |

## Bucket layout

```
_meta/manifest.json                        layout version (written by init)
_meta/migrations/<id>.json                 applied migrations
_meta/consumers/<stream>/<name>.json       event-log consumer cursors
_locks/<name>                              leases {owner, expiresAt}
_tx/<id>.json                              records of running (or crashed) transactions
_ratelimit/<name>/<hash>                   shared rate-limit state (SharedLimiter, BucketLimiter)
_changes/<ulid>…                           change feed for readCache (batched document keys, pruned after 10 min)
c/<collection>/d/<id>.json                 documents, transaction intents, or tombstones (removed after 30 min)
c/<collection>/i/<index>/<value>/<id>/<gen>   ascending index entries
c/<collection>/r/<index>/<value>/<id>/<gen>   descending index entries (inverted encoding)
c/<collection>/u/<unique>/<value>          unique claims, fenced by writer
c/<collection>/p/current.json, p/<pack>/…  packs: bulk snapshots of the documents (optional)
c/auth_users, auth_sessions, auth_tokens, auth_identities, ...   accounts (regular collections)
counters/<name>/<key>/<shard>.json         sharded counters
exports/<collection>.ndjson[.gz]           NDJSON exports for SQL tools
exports/_meta/<key>.json                   export metadata (count, time, ETag)
log/<stream>/<ulid>.json                   event log entries
blobs/<id>                                 binary objects
```

Ids are ULIDs, so listing order is creation order. Index values use an order-preserving encoding (`src/db/encoding.ts`).

## Known limits

These come from S3 itself:

- **Request model:** without a pack, each query hit is one GET; with a pack, bulk reads cost about one LIST per 1,000 documents plus GETs of documents changed since the last pack. Uncached reads are a round trip to the bucket.
- **No query planner:** indexes answer equality and range lookups. Joins are batched lookups (`join`, `getMany`); for SQL, export to DuckDB or a warehouse.
- **Hot documents across replicas:** group commit combines writes within one process; replicas writing the same document still conflict and retry. Use counters for hot values.
- **Transactions are request-heavy:** about 4 + 2n requests for n documents, and an undecided transaction makes writers to its documents wait until it commits or expires. Keep `timeoutSeconds` below 15 minutes (the default is 30 s).
- **Creates that never landed** block their unique value for `claimGraceSeconds` (default 5 s) before they are fenced by a tombstone.
- **Deletes leave tombstones:** about 40 bytes per deleted document, removed after 30 minutes by `get`, `scan` or `reindex`. Their safety rests on S3 rejecting requests signed more than 15 minutes ago; a provider that doesn't enforce it is unsupported.
- **Event-log consumers** deliver at least once, not in strict order: late entries arrive in a later batch than their neighbours. Each poll re-lists the 15 s window.
- **Per-replica state:** with `readCache`, other instances' writes are visible after about 1 s (at most `maxStaleMs` if an announcement is lost). `SharedLimiter` can overshoot its budget by at most `replicas × localAllowance` per window.
- **Clocks:** all instances follow the S3 server's clock. If that clock is badly wrong, OIDC `exp` checks are off by the same amount.

## Platform features in use

Native TypeScript type stripping (`erasableSyntaxOnly`), `Temporal` (all time handling is in `src/time.ts`), `URLPattern` routing, `await using` / `Symbol.asyncDispose` for locks, servers and databases, `AsyncLocalStorage`, `Promise.withResolvers`, `Array.fromAsync`, iterator helpers, Set methods, `Map#getOrInsertComputed`, `Uint8Array#toHex`, `RegExp.escape`, `Error.isError`, `Response.json` and `fetch`, `--env-file`, `node:test` and `parseArgs`.

## License

[Apache-2.0](LICENSE)
