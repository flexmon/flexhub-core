# FlexHub — Agent Skills & Workflows

This `.agents` folder contains the workspace-wide AI skills and workflows for **FlexHub** — the Cargo workspace that builds all Flex platform services.

## What is FlexHub?

FlexHub is one Cargo workspace holding the whole Flex platform: the binary formats, the streaming engine, the query engine, the log/RCA agent and the Python bindings.

- **Source code**: all crates built in one Cargo workspace
- **Docker images**: *not* built here. This repo tests; a private distribution overlay merges this workspace with its own crates and builds the images. See the `versioning` skill.
- **Configuration**: nothing environment-specific is checked in. There is no `config.yaml` at the repo root — see the `configuration` skill in any crate.
- **Agent skills**: each crate has its own `.agents/` directory with crate-specific skills and workflows

For how the pieces fit together and how downstream repos plug in (deployment repos, catalogs, pipeline repos), see [`docs/ecosystem-guide.md`](../docs/ecosystem-guide.md).

---

## Crate Skills

Each crate has its own skills under `crates/<name>/.agents/skills/`. Load the relevant skill when working on that crate:

| Crate | Skill | What it covers |
|---|---|---|
| `flex-format` | `crates/flex-format/.agents/skills/metricflex-format` | MFB format and the shared SHD4 shard container |
| `flex-format` | `crates/flex-format/.agents/skills/dgflex-format` | DGF (DGFlex) arbitrary-polygon grid format |
| `flex-format` | `crates/flex-format/.agents/skills/geoflex-format` | GFB (GeoFlex) point/line geometry format |
| `flex-format` | `crates/flex-format/.agents/skills/h3flex-format` | H3F (H3Flex) hexagonal-grid format |

| `flexdb` | `crates/flexdb/.agents/skills/flexdb` | DataFusion architecture, shard cache, UDFs, auto-tuner |
| `flexdb` | `crates/flexdb/.agents/skills/query-remote-flexdb` | Querying a live flexdb via HTTP, virtual time columns |
| `flexstream` | `crates/flexstream/.agents/skills/flexstream` | Kafka-to-Flex pipeline engine, declarative YAML config |
| `flexstream` | `crates/flexstream/.agents/skills/flexstream-metrics` | Prometheus metrics and dashboard conventions |
| `flexstream` | `crates/flexstream/.agents/skills/flexstream-performance` | Zero-copy hot path, throughput standards |
| `flexlog` | `crates/flexlog/.agents/skills/flexlog-architecture` | Log ingest, ORT classification, RCA stage pipeline |
| `flexlog` | `crates/flexlog/.agents/skills/flexlog-autonomous-rca` | The governing RCA design philosophy |
| `pyflex` | `crates/pyflex/.agents/skills/pyflex` | PyO3 bindings, maturin build, encode/decode API |

All four formats store their data in **SHD4** shards (`.shd4`): 64-byte aligned Arrow buffers stored uncompressed without column-level compression to eliminate decoder memory inflation, with validity bitmaps that keep nulls. Byte layout: [`docs/architecture/formats/shd4.md`](../docs/architecture/formats/shd4.md).

Every crate also carries a `configuration` skill. They are copies of the same
document — read whichever one is nearest to the code you are in.

---

## Workspace-Wide Skills

### `docker-cross-compilation`
**File:** [`skills/docker-cross-compilation/SKILL.md`](./skills/docker-cross-compilation/SKILL.md)

Pass `--platform linux/amd64` when building images on an ARM workstation, or the pod fails to start with `ImagePullBackOff`. Applies to all three service images.

### `versioning`
**File:** [`skills/versioning/SKILL.md`](./skills/versioning/SKILL.md)

This repo's `[workspace.package] version` is the **engine** version and moves only on an open-source publish. Why release branches are not cut here, what each branch triggers, and how the `engine-X.Y.Z` tag gate works.

---

## Workspace-Wide Workflows

### `/flex-performance-review`
**File:** [`workflows/flex-performance-review.md`](./workflows/flex-performance-review.md)

Deep performance code review of any Flex crate. Enforces zero-copy architecture, zero type-downcast anti-patterns, and throughput standards. Eight-phase process: context → hot-path map → zero-copy audit → downcast audit → memory leak audit → optimizations → structured report → apply & test.

**Usage:** `/flex-performance-review flexstream` or any crate name.

---

## Crate Workflows

| Crate | Workflow | What it does |
|---|---|---|
| `flexstream` | `crates/flexstream/.agents/workflows/flex-create-streaming-job.md` | Scaffold a new pipeline YAML end to end |
| `flexstream` | `crates/flexstream/.agents/workflows/flex-stream-parameterize-job.md` | Turn a hardcoded pipeline into an env-aware template |
| `flexstream` | `crates/flexstream/.agents/workflows/flex-create-dashboard.md` | Generate and deploy a monitoring dashboard |
| `flexstream` | `crates/flexstream/.agents/workflows/flex-update-dashboards.md` | Update existing dashboards from the shared template |
| `flex-format` | `crates/flex-format/.agents/workflows/describe-flex.md` | Inspect and describe a flex binary file |
| `flex-format` | `crates/flex-format/.agents/workflows/generate-flex-ingest.md` | Generate an ingest pipeline for a new data source |
| `pyflex` | `crates/pyflex/.agents/workflows/flex-query.md` | Query a flexdb instance from Python |

---

## Docker Images

Images are built by CI — you don't build them locally except for testing. The build pattern is the same for all three services:

```bash
# Build from the workspace root (not from inside the crate)
docker build -f crates/flexdb/Dockerfile      -t flexdb:local .
docker build -f crates/flexstream/Dockerfile  -t flexstream:local .
docker build -f crates/flexlog/Dockerfile     -t flexlog:local .
```

On an ARM workstation, add `--platform linux/amd64` — see the `docker-cross-compilation` skill.

Each of these Dockerfiles has a `<name>.dockerignore` beside it that defines its
build context. BuildKit reads that file *instead of* the repo-root
`.dockerignore`, and a plain `.dockerignore` inside a crate directory is never
read at all.

Dependency caching is cargo-chef. The `planner` stage derives a dependency-only
recipe from the manifests and the `builder` stage cooks it before any source is
copied, so ordinary code edits reuse the compiled dependency graph.

For a local build, thin LTO is much faster and needs far less memory than the
`lto = "fat"` workspace default, which a stock Docker Desktop VM cannot link:

```bash
docker build --build-arg CARGO_PROFILE_RELEASE_LTO=thin \
             --build-arg CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
             -f crates/flexdb/Dockerfile -t flexdb:local .
```

The registry, project and tag scheme are deployment-specific and are supplied to CI as variables; nothing is hardcoded here.

---

## CI/CD Pipeline

CI runs in GitHub Actions (`.github/workflows/github-actions.yml`). The pipeline:

1. **detect** — diffs changed files, marks affected crates. A change to `.github/` or the root `Cargo.toml`/`Cargo.lock` triggers a full rebuild.
2. **test-\*** — one job per crate (`test-flex-format`, `test-flexdb`, `test-flexstream`, …) running `cargo test -p <crate>` inside `rust:bookworm` containers. Each job's `if:` mirrors the workspace dependency graph, so a shared-library change fans out to its consumers.
3. **hygiene / verify-public-tree** — the forbidden-terms gate over this tree, and over the stripped tree that would actually be published. Both run unconditionally on every push.
4. **notify-overlay** — on a push to `develop*` **only**, and only when `hygiene` succeeded and no test job failed, dispatches to the distribution overlay, which builds and pushes the images. A push to `preprod` or `release` runs every check and stops there.
5. **publish-opensource-branch** — manual, from `main` only. Stages the stripped tree on the `opensource` branch and tags it `engine-X.Y.Z`.

**This repo builds no images and deploys nothing.** For which version number moves when, and why the image tag differs from `--version` output, read the `versioning` skill.

Large crates (flexdb, flexstream, flexlog) use the `mold` linker and `RUSTFLAGS="-C debuginfo=0"` to avoid OOM and disk exhaustion on the runners.

GCP auth uses Workload Identity Federation — no service-account key is stored in secrets.

---

## Testing Conventions

### Unit tests (run in CI by default)

All inline `#[test]` / `#[tokio::test]` functions without `#[ignore]` run on every CI push. These must:
- Require no external services (no Kafka, no FlexDB server, no cloud credentials)
- Require no files from outside this repo
- Require no pre-generated binary fixture data

### Integration tests (`integration-tests` feature flag)

Tests requiring external dependencies are gated behind the `integration-tests` cargo feature in `flexdb` and `flexstream`. They are excluded from the build entirely — not just skipped at runtime — so CI never sees them.

```bash
# Unit tests only (what CI does)
cargo test -p flexdb
cargo test -p flexstream

# Full suite including integration tests (local, with environment set up)
cargo test -p flexdb --features integration-tests
cargo test -p flexstream --features integration-tests
```

What each test tier needs:

| Dependency | What to set up |
|---|---|
| Live FlexDB at `localhost:8090` | Run `flexdb` locally first |
| Pre-generated fixture data | Run the generator test (`gen_dgf_test_data` etc.) |
| Pipeline YAML or Avro schemas | Check out your pipeline repository alongside this one |
| Live cloud credentials | Authenticate with your cloud provider's CLI |

### When adding a new test

- New test **file** that is all-integration: add `#![cfg(feature = "integration-tests")]` as the first line.
- Single test **function** in a mixed file: add `#[cfg(feature = "integration-tests")]` before `#[test]`.
- Self-contained test (inline data, no I/O): no gate needed — it runs in CI.
- Do not use `#[ignore]` for environment-dependent tests — use the feature gate instead.
- Do not use `include_str!` for files outside this repo — use `std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/path"))`, so the crate still compiles when the file is absent. `include_str!` is expanded before the feature gate can exclude the function.
