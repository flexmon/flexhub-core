---
name: versioning
description: Use when bumping a version, cutting a branch, publishing an open-source release, or working out which version number a change should move in flexhub-core. Explains why this repo's version is the ENGINE version and why release branches do not live here.
---

# Versioning — flexhub-core

## The one rule

**This repository's `[workspace.package] version` in the root `Cargo.toml` is the
ENGINE version, and it moves on exactly one occasion: an open-source publish.**

Nothing else bumps it. Not a feature landing on `develop`. Not a downstream
product release. Not a hotfix. If you are reaching for that line for any reason
other than "we are publishing the engine", stop — you want a different number,
in a different repository.

The engine line starts at **1.0.0**. It deliberately does not continue the 2.x
numbering of the private product that this code was extracted from: the two are
now separate artifacts on separate cadences, and starting the public line at 1.0.0
is the honest way to say so. Expect the engine number to be *lower* than the
product number for a long time — that is the design, not drift.

## Why it is the engine version

The shipped images are not built here. A private distribution overlay builds
them from a **merged** workspace: this tree is copied in first, then the
overlay's own crates land beside it. The merged root `Cargo.toml` is **this
repo's** — the overlay's is discarded.

All crates in the merged workspace declare `version.workspace = true`, so they
all inherit that one number, and it is what `env!("CARGO_PKG_VERSION")` expands
to at every call site:

| Call site | What the version does there |
|---|---|
| `crates/flexstream/src/cli.rs` | `--version` output |
| `crates/flexlog/src/receiver.rs` | reported in the agent handshake |
| `crates/flexlog/src/sink/flexstream.rs` | stamped on emitted records |
| `crates/flexstream/src/engine/auto_tuner.rs` | **cache key** for persisted tuning state |

That last one is behavioural, not cosmetic. `auto_tuner` compares the stored
`flexstream_version` against `env!("CARGO_PKG_VERSION")` and discards its
persisted tuning state when they differ. Keying that to anything other than the
engine build would either throw away valid state on a release that did not touch
the engine, or silently keep stale state across an engine change. Hence: this
number tracks the engine, and only the engine.

## Branches

| Branch | Purpose | Lifetime |
|---|---|---|
| `develop-<user>[-<suffix>]` | Personal work | Until merged |
| `develop` | Integration | Permanent |
| `preprod` | The stabilising engine line | **Permanent** |
| `release` | The shipped engine line | **Permanent** |
| `main` | Cumulative production history | Permanent |

> [!IMPORTANT]
> There is **no `preprod-X.Y.Z` and no `release-X.Y.Z` in this repo.** Those
> names belong to the distribution overlay, because a product release is a
> product decision. Here, `preprod` and `release` are permanent lines that the
> overlay's per-release branches resolve *against*.

## What CI does with each branch

Every push to any branch runs the full check set: the forbidden-terms hygiene
gate, the publishable-tree verification, and the per-crate test jobs.

**Only a push to `develop*` additionally notifies the overlay to build images.**
A push to `preprod` or `release` tests and stops. That is deliberate — cutting a
product release is the overlay's call, and core advancing its `preprod` line
must not silently mint a preprod image.

The notify job requires the hygiene gate to have *succeeded*, not merely "not
failed". Without that, a forbidden-terms leak turned the run red while the image
still got built and pushed from the leaking commit.

## Publishing the engine

`publish-opensource-branch` is `workflow_dispatch` from `main` only. It builds
the stripped public tree, scans it, and stages it as an orphan-rooted commit on
the `opensource` branch.

It also enforces the one rule. Every published tree is tagged `engine-X.Y.Z`. If
the stripped tree has changed but that tag already exists, the job fails:

```
::error::engine-1.0.0 is already published, but the stripped tree has changed.
Bump [workspace.package] version in Cargo.toml on main, then re-run this workflow.
```

An unchanged tree exits early and does nothing, so a re-run is always safe.

So the sequence for an engine release is:

1. Merge what you want to publish into `main`.
2. Bump `[workspace.package] version` in the root `Cargo.toml` on `main`.
3. Run the `publish-opensource-branch` workflow.
4. It tags `engine-X.Y.Z` on the public commit — not on `main`, so the tag can
   travel to a public mirror without dragging internal history with it.

## Where the other numbers live

You will see version numbers that are not this one. They are not drifting; they
are different things:

| Number | Owned by | Meaning |
|---|---|---|
| `engine-X.Y.Z` / this `Cargo.toml` | here | What the binaries report |
| The product version | the distribution overlay | What a release branch and an image tag are named |
| Deployment train versions | each deployment repo | Independent cadence, deliberately |

An image carries both of the first two as OCI labels, so you never have to infer
one from the other. See the overlay's `versioning` skill for the full picture.

### Asking a running container

Labels need registry access. A running container will tell you directly:

| Service | Where |
|---|---|
| flexdb | `GET /health` → `{"status":"ok","engine_version":"…","product_version":"…"}` |
| flexstream | startup log: `FlexStream v<engine> (product <product>)` |
| flexlog | startup log: `FlexLog Agent starting engine=<engine> product=<product>` |

`product_version` is absent (and the flexstream suffix omitted) when there is no
product version — a plain build of this repository has none, and inventing one
would be worse than leaving it out. It is supplied by the packaging build as the
`FLEXHUB_PRODUCT_VERSION` environment variable; see `product_version()` in
`crates/flexdb/src/lib.rs`.

## Common mistakes

| Mistake | What to do instead |
|---|---|
| Bumping this version for a product release | Bump the overlay's version; this one is the engine |
| Creating `release-1.7.0` here | Push to the permanent `release` line; the versioned branch is the overlay's |
| Expecting a push to `preprod` to build an image | It won't. Only `develop*` notifies the overlay |
| Publishing without bumping | The `engine-X.Y.Z` tag check fails the job |
| Assuming an image tag matches `--version` output | They are different numbers by design; read the labels, or ask the container (`/health`, startup log) |
| Reading the version with `grep -A5 '[workspace.package]'` | The comment above it is longer than that, so you get an empty string. Parse the section to its next `[header]` |
