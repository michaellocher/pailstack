# syntax=docker/dockerfile:1
# Image for the example app, and a template for apps built on pailstack.
# Zero runtime dependencies: no npm install, Node runs the TypeScript sources directly.
# Distroless: no shell or package manager; runs as uid 65532 and works with a read-only root filesystem.
# Pin the digest in CI (FROM ...@sha256:...) for reproducible builds.
FROM gcr.io/distroless/nodejs26-debian13:nonroot

ENV NODE_ENV=production
WORKDIR /app
COPY package.json ./
COPY src ./src
COPY examples ./examples

EXPOSE 3000
STOPSIGNAL SIGTERM
# The distroless entrypoint is node.
CMD ["examples/todo/server.ts"]
