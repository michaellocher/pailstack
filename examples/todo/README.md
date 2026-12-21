# Example: todo API

A small REST API on pailstack that shows the main building blocks working together:

- a collection with a schema, indexes (`done`, `tag`, `priority`, and the compound `[done, priority]`) and a unique constraint (case-insensitive title),
- REST endpoints with ETags and conditional requests (`app.resource()`), served through the read cache (`readCache: true`),
- range queries (`/todos-by-priority`, and `/todos-by-status` on the compound index),
- a counter for likes (`db.counter()`), which absorbs many concurrent increments without conflicts,
- streaming file uploads and downloads of any size (`blobs.putStream`, `userContentResponse`),
- an audit trail in an event log,
- a reindex job under a distributed lock, a periodic pack job (one replica per round) and a migration,
- an export of all todos as gzipped NDJSON for reporting tools (`exportTo()`),
- safe defaults: bearer tokens for writes and admin endpoints, per-client rate limiting, security headers, CORS, probes and graceful shutdown.

| File            | Contents                                                                                                                                                               |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `app.ts`        | `createTodoApp(db, options)`: the collection, middleware and routes. Tests use it with an in-memory store.                                                             |
| `server.ts`     | Reads the environment, runs `db.init()` and the migrations, starts the pack job, then `serve()`. On shutdown it drains requests, stops the job and calls `db.close()`. |
| `jobs.ts`       | `startPackJob(db)`: refreshes the packs under the `pack-job` lock on an unref'd timer.                                                                                 |
| `env.ts`        | `secretFromEnv(env, name)`: reads `NAME` or the file named by `NAME_FILE`.                                                                                             |
| `migrations.ts` | Migrations applied once per bucket.                                                                                                                                    |

## Run it

From the repository root, with Node.js 26 and Docker:

```sh
npm run s3:up                                  # local S3 (Versity gateway) on :9000
cp .env.example .env
npm run cli -- init --create-bucket
export WRITE_TOKEN=$(openssl rand -hex 32) ADMIN_TOKEN=$(openssl rand -hex 32)
npm run dev                                    # :3000, restarts on file changes
```

`npm start` runs it without watching. Without `S3_ENDPOINT` the app uses an in-memory store, so `npm run dev` also works without Docker.

As a container next to the local S3 (the image is built from the repository's `Dockerfile`):

```sh
WRITE_TOKEN=$(openssl rand -hex 32) ADMIN_TOKEN=$(openssl rand -hex 32) \
  docker compose -p pailstack --profile app up --build
```

## Configuration

| Variable                                                                    | Default             | Meaning                                                                                                                                                                                |
| --------------------------------------------------------------------------- | ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `S3_ENDPOINT`, `S3_REGION`, `S3_BUCKET`, `S3_PREFIX`, `S3_FORCE_PATH_STYLE` | see `.env.example`  | Storage. Without `S3_ENDPOINT`: in memory (refused with `NODE_ENV=production`).                                                                                                        |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` (or `*_FILE`)                    |                     | Credentials; `*_FILE` secrets are re-read every 60 s. AWS roles work too.                                                                                                              |
| `S3_TIMEOUT_MS`, `S3_MAX_RETRIES`, `S3_PUBLIC_ENDPOINT`                     |                     | S3 client tuning, and the host used in pre-signed URLs.                                                                                                                                |
| `WRITE_TOKEN` (or `WRITE_TOKEN_FILE`)                                       | unset               | Bearer token for writes to `/todos` and `/files`, at least 32 characters. Unset: the API is read-only and writes answer 403.                                                           |
| `ADMIN_TOKEN` (or `ADMIN_TOKEN_FILE`)                                       | unset               | Bearer token for `/admin/*` and `/audit`, at least 32 characters. Unset: those answer 403. Token files are read once at startup; setting both a variable and its `*_FILE` is an error. |
| `PACK_INTERVAL_MINUTES`                                                     | 60                  | How often the pack job runs; 0 disables it.                                                                                                                                            |
| `REQUESTS_PER_MINUTE`                                                       | 300                 | Per client address and replica; 0 disables rate limiting.                                                                                                                              |
| `TRUST_PROXY`                                                               | 0                   | Proxy hops whose `X-Forwarded-For` is trusted; 1 behind an ingress.                                                                                                                    |
| `CORS_ORIGINS`                                                              | none                | Comma-separated browser origins allowed to call the API.                                                                                                                               |
| `MAX_UPLOAD_BYTES`                                                          | 104857600 (100 MiB) | Upload limit for `POST /files`. Uploads stream to S3, so this is a policy, not a memory bound.                                                                                         |
| `PORT`                                                                      | 3000                |                                                                                                                                                                                        |
| `LOG_LEVEL`                                                                 | info                | `debug`, `info`, `warn` or `error`; logs are JSON lines.                                                                                                                               |
| `DRAIN_DELAY_MS`, `SHUTDOWN_TIMEOUT_MS`                                     | 5000, 20000         | Graceful shutdown timing.                                                                                                                                                              |

## Routes

```sh
T="Authorization: Bearer $WRITE_TOKEN"
A="Authorization: Bearer $ADMIN_TOKEN"
```

**Todos** (from `app.resource('/todos', todos)`; reads are public, writes need `WRITE_TOKEN`):

```sh
# create: 201 with Location and ETag; a duplicate title (any case) is 409
curl -i -X POST localhost:3000/todos -H "$T" -H 'content-type: application/json' \
  -d '{"title":"Buy milk","tags":["home"],"priority":2}'

curl localhost:3000/todos?limit=20                       # list in creation order; follow with ?after=<next>
curl 'localhost:3000/todos?by=tag&value="home"'          # index lookup; value is JSON (true, 2, "home")
curl 'localhost:3000/todos?by=done&value=false'
curl localhost:3000/todos-by-priority?min=2              # range query, up to 100 results
curl 'localhost:3000/todos-by-status?done=false&min=2'   # compound index: open todos, highest priority first

curl -i localhost:3000/todos/<id>                        # 200 with ETag
curl -i localhost:3000/todos/<id> -H 'If-None-Match: "<etag>"'   # 304 if unchanged

# partial update; with If-Match it fails with 412 if someone changed it meanwhile
curl -X PATCH localhost:3000/todos/<id> -H "$T" -H 'If-Match: "<etag>"' \
  -H 'content-type: application/json' -d '{"done":true}'
curl -X PUT localhost:3000/todos/<id> -H "$T" -H 'content-type: application/json' \
  -d '{"title":"Buy oat milk"}'                          # full replace
curl -X DELETE localhost:3000/todos/<id> -H "$T"         # 204, or 404

curl -X POST localhost:3000/todos/<id>/like -H "$T"      # 204; 404 for an unknown todo
curl localhost:3000/todos/<id>/likes                     # {"likes":3}
```

Reads go through the read cache, so another replica's write usually shows up within about a second (the change feed's poll interval) and at the latest after 30 s (`maxStaleMs`). Conditional writes (`If-Match`) are always checked against the bucket.

**Files** (uploads need `WRITE_TOKEN`):

```sh
curl -X POST localhost:3000/files -H "$T" -H 'content-type: image/png' --data-binary @photo.png   # {"id","size"}
curl -O -J localhost:3000/files/<id>
```

Only inert content types (images, PDF, plain text) are kept; anything else is stored and served as an `application/octet-stream` attachment, always with `nosniff` and a sandboxing Content-Security-Policy.

**Admin** (need `ADMIN_TOKEN`):

```sh
curl -X POST localhost:3000/admin/reindex -H "$A"        # rebuilds the todo indexes under the "reindex" lock
curl -X POST localhost:3000/admin/export -H "$A"         # writes exports/todos.ndjson.gz; returns key, documents, bytes
curl localhost:3000/audit -H "$A"                        # write requests, oldest first, 100 per page; ?after=<id>
curl "localhost:3000/audit?minutes=60" -H "$A"           # the last hour (or ?since=2026-12-21T09:00:00Z); page on with ?after=<last id>
```

**Health:** `/healthz` (liveness) and `/readyz` (readiness, checks the bucket) come from `serve()`.

Every write request to `/todos` and `/files` (and every successful write elsewhere) is appended to the `requests` event log, and every response carries `server-timing` and `x-request-id` headers.

## Deploy

- `Dockerfile` (repository root) builds a distroless, non-root image that runs with a read-only root filesystem.
- `deploy/kubernetes.yaml` has a Secret (S3 keys and the admin and write tokens mounted as files), a Deployment with probes, a hardened `securityContext` and `TRUST_PROXY`, a Service and a PodDisruptionBudget. Replace the `CHANGE_ME` values and the image name (`registry.example.com/todo:0.1.0`).
- Run `pailstack doctor` with the production credentials before the first deploy, and see [Production](../../README.md#production) in the main README.

For real users, replace the tokens with `Accounts` and `authenticate()`; see [Authentication and rate limiting](../../README.md#authentication-and-rate-limiting).
