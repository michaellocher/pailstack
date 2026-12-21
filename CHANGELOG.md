# Changelog

Versions follow [semantic versioning](https://semver.org); git tags have no `v` prefix.

## 0.1.0

First release.

- **Documents:** collections with schemas, secondary, descending and compound indexes, unique constraints, `findBy`, `range`, `where`, `count`, `getMany` and conditional writes. Indexes never miss a committed document.
- **Hot documents:** concurrent `update()` calls on one document are combined into one write; sharded counters with exactly-once adds.
- **Bulk reads and reporting:** packs (`pailstack pack`) for fast scans, `aggregate`, `join`, NDJSON export, and `pailstack export --to-bucket` for querying in place with DuckDB.
- **Read cache:** `readCache: true` serves reads from memory; other replicas' writes become visible within about a second.
- **Transactions** across documents, **event logs** with consumers, **locks** and **migrations**.
- **Blobs:** streaming uploads and downloads, multipart for large files.
- **HTTP app:** router, validation, security headers, rate limiting (per replica or across replicas), health probes, graceful shutdown.
- **Authentication:** passwords (scrypt), sessions, email verification, password reset, TOTP MFA, OIDC login and token verification.
- **S3 client:** hand-written SigV4, retries with backoff, timeouts, keep-alive; needs a provider with conditional writes; tested with Versity, RustFS and SeaweedFS.
- **CLI:** `init`, `doctor` (15 storage checks), `pack`, `export`.
- **Tooling:** Biome for formatting and linting; CI runs lint, typecheck, tests with coverage, build, and the storage contract tests against a Versity gateway.
- **Example app** (`examples/todo`) with Dockerfile, compose profile and Kubernetes manifest.
