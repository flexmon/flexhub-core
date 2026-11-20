---
name: configuration
description: How FlexHub crates are configured — environment variables and catalog files. There is no repo-root config file.
---

# Configuration

FlexHub is a standalone Cargo workspace. Unlike a deployment repository, it
carries no environment file: there are no project IDs, bucket names or cluster
names checked in anywhere, and nothing in this repo needs them to build or to
run its tests.

> [!IMPORTANT]
> Do not go looking for a `config.yaml` at the repo root. There isn't one, and
> a skill or workflow that tells you to read one is out of date.

Everything a running service needs is supplied from outside, by one of two
mechanisms.

## 1. Environment variables

Read at process start. The full set differs per service; these are the ones
shared across crates.

| Variable | Meaning |
|---|---|
| `RUST_LOG` | `tracing_subscriber` filter, e.g. `info,flexdb=debug` |
| `PORT` | HTTP listen port for services that serve one |

`flexdb` adds its own, documented in `crates/flexdb/.agents/skills/flexdb/SKILL.md`:
`FLEXDB_CATALOG`, `FLEXDB_DATA_DIR`, `FLEXDB_CACHE_MB`, `FLEXDB_DISK_CACHE_DIR`,
`FLEXDB_DISK_CACHE_TTL_SECS`, `FLEXDB_CATALOG_RELOAD_SECS`,
`FLEXDB_MAX_CONCURRENT_QUERIES`.

## 2. Catalog and pipeline files

Passed by path, never hardcoded. `flexdb` takes `--catalog <path>`; `flexstream`
takes a pipeline YAML. Both are data, not code, and both live outside this
repo — which is why the integration tests that need them are behind the
`integration-tests` cargo feature and excluded from a normal build.

## Storage URIs

Object-store paths are supplied at runtime as URIs (`gs://…`, `s3://…`, or a
local filesystem path). No bucket name is compiled in. When a skill or a test
needs an example, use an obvious placeholder such as `gs://my-bucket/…` rather
than a real one.
