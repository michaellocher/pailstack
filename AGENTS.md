# AGENTS.md

Guide for coding agents working on pailstack. Read README.md for what the framework does and how it is used.

## Project

pailstack is a TypeScript framework for Node.js 26 whose only backend is one S3-compatible bucket. Documents, indexes, transactions, sessions, event logs and files all live in that bucket.

- **Zero runtime dependencies.** Only devDependencies (TypeScript, @types/node, Biome) are allowed. Use Node built-ins (`fetch`, `node:crypto`, `node:zlib`, `Temporal`, `AsyncLocalStorage`) and write small helpers instead of adding packages.
- **Node runs the `.ts` sources directly** (type stripping). Only erasable syntax: no `enum`, `namespace` or parameter properties. Use `import type` for types, and include the `.ts` extension in relative imports.
- **Correctness first.** The data layer relies on S3 conditional writes (`If-Match`, `If-None-Match: *`, conditional DELETE). Every change to a write path must keep the invariants described at the top of `src/db/collection.ts` and in README "How consistency works".

## Layout

```
src/s3/        S3 client: SigV4, credentials, XML, retries
src/storage/   ObjectStore interface, in-memory store, read cache, prefix scoping
src/db/        Database, collections, indexes, packs, transactions, event log, counters, export
src/http/      App, router, middleware, rate limiting, serve()
src/auth/      accounts, sessions, passwords, TOTP, OIDC
src/time.ts    the shared time helper (see below)
src/cli.ts     pailstack CLI: init, doctor, pack, export
src/index.ts   public API; everything exported here is documented in README.md
examples/todo  example app (also used by tests and the Dockerfile)
scripts/       bench.ts, profile.ts
test/          node:test suites; store-contract.ts runs against memory and real S3
site/          static marketing site (GitHub Pages), no JavaScript, dark only
deploy/        Kubernetes example
```

## Commands

```sh
npm test               # all tests, in-memory, no network
npm run lint           # Biome format + lint check
npm run format         # apply Biome formatting and safe fixes
npm run check          # lint + typecheck + tests with coverage gate + build (what CI runs)
npm run s3:up          # local Versity S3 gateway (Docker); then cp .env.example .env
npm run test:s3        # storage contract tests against the bucket in .env
npm run cli -- doctor  # verify an S3 backend
npm run bench          # load test against the bucket in .env
npm run profile        # bench with CPU profiling
```

Before you report a task as done, run `npm run check` and make sure it passes. For changes to `src/s3` or `src/storage`, also run `npm run test:s3` against the local gateway.

## Conventions

- **Formatting:** Biome (`biome.jsonc`): 2 spaces, single quotes, line width 160. Don't add `biome-ignore` comments without a reason after the colon.
- **Comments:** only for what the code can't say: a non-obvious why, an invariant, a protocol quirk, a security reason. Public API gets a short JSDoc (1–2 lines). Don't narrate code, and don't mention history or older versions.
- **Errors:** throw the typed errors from `src/errors.ts` (`ConflictError`, `NotFoundError`, `ValidationError`, ...). HTTP status codes come from them.
- **Time:** all calendar-day and wall-clock logic goes through `src/time.ts` (Temporal). Users are in Europe/Berlin, and servers run in UTC. Timestamps are ISO 8601 with `Z` or an offset. Don't add separate time zone code anywhere else. Code that needs "now" takes the clock from the store (`clockOf(store)`) so tests can control it.
- **Secrets:** never log credentials, tokens or password hashes. Exports skip `auth_*` and `_*` collections unless explicitly allowed. Config values ending in `_FILE` are read from files.
- **Tests:** add a test for every bug fix and feature, preferably against `MemoryStore` (fault injection helpers in `test/helpers.ts`). Coverage gates: 95% lines, 90% branches, 95% functions. Put tests in the file for the matching topic instead of creating new files.
- **Bucket layout:** a change to the stored format needs a bump of `LAYOUT_VERSION` in `src/db/database.ts`, an upgrade path for existing buckets in `init()` (today it refuses any other layout), and upgrade notes in the CHANGELOG.

## Docs to keep in sync

- `README.md`: public API, CLI, bucket layout, known limits, benchmark table (only real measurements).
- `CHANGELOG.md`: one entry per release, written for users.
- `site/index.html`: claims and numbers must match the README.
- `examples/todo/README.md` when the example app changes.

## Git and releases

- **Trunk-based:** `main` is the trunk. Work happens in feature branches off `main`. Releases get their own branches, which are never merged back into `main`. A hotfix is a commit on `main` that is cherry-picked into the release branch. Don't create hotfix branches.
- **Tags:** semver without a `v` prefix (`0.1.0`).
- **Commit messages:** Conventional Commits, one short English subject line (`feat: …`, `fix: …`, `docs: …`), no trailers.
- **Commits** use the author email `17722361+michaellocher@users.noreply.github.com`, set in the repo's local git config.
- **Never commit or push without the user's review.** Never commit `.env` or other secrets.
