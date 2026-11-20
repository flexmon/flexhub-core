# Build context must be the flexhub repo root:
#   docker build -f crates/flexdb/Dockerfile -t flexdb .
#
# Context filtering lives in crates/flexdb/Dockerfile.dockerignore, which
# BuildKit reads in place of the repo-root .dockerignore.
#
# ── On dependency caching ─────────────────────────────────────────────────
# This used to hand-write stub source files so `cargo build || true` would warm
# a dependency layer. It never worked. The stub list drifted from the manifests
# (crates/flexdb declares a `region_loader` bin that was never stubbed), so
# cargo aborted during target resolution with exit 101 before compiling a single
# crate, and `|| true` swallowed it. Measured: 0 units compiled, no target/ dir,
# and 372 dependency crates rebuilt from scratch on every single image build.
#
# cargo-chef replaces it. It derives the dependency-only build plan from the
# manifests themselves, so the list cannot drift, and it never builds workspace
# members during the cook step — which also removes the stale-fingerprint hazard
# the old `touch` lines were papering over.

ARG RUST_VERSION=1.98-slim-bookworm

# ── Optimisation profile ──────────────────────────────────────────────────
# Defaults reproduce the workspace release profile exactly (lto = "fat",
# codegen-units = 1), so a plain build produces the same binary it always did.
#
# Those defaults need more than 8 GB to link. On a stock Docker Desktop VM
# (7.7 GB measured) rustc is SIGKILLed partway through the fat-LTO step, which
# is why flex-local-demo used to carry its own forked copy of this Dockerfile.
# That fork is gone; pass the args instead:
#   docker build --build-arg CARGO_PROFILE_RELEASE_LTO=thin \
#                --build-arg CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 ...
# Thin LTO keeps most cross-crate optimisation and links in a fraction of the
# time and memory.
ARG CARGO_PROFILE_RELEASE_LTO=fat
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1

# ─── Stage 0: toolchain shared by planner and builder ─────────────────────
FROM rust:${RUST_VERSION} AS chef
# pkg-config + libssl-dev: openssl-sys, reached through reqwest's default TLS.
# No cmake here — flexdb has no C dependency that needs it.
RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo install cargo-chef --locked --version ^0.1
WORKDIR /workspace

# ─── Stage 1: plan ────────────────────────────────────────────────────────
# Emits a recipe describing only the external dependency graph. The recipe
# changes when Cargo.toml/Cargo.lock change, not when source changes — that is
# what makes the cook layer below a cache hit across ordinary code edits.
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path /recipe.json

# ─── Stage 2: build ───────────────────────────────────────────────────────
FROM chef AS builder
# Set before BOTH cargo invocations. Cooked artifacts are keyed on the profile,
# so a mismatch between cook and build would silently discard the whole cache.
ARG CARGO_PROFILE_RELEASE_LTO
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}

COPY --from=planner /recipe.json /recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release -p flexdb --recipe-path /recipe.json

COPY . .
# Binaries are stripped by the workspace release profile (strip = true in the
# root Cargo.toml), so there is no separate strip step.
#
# The size guard is not paranoia. `cargo chef cook` compiles a dummy stand-in
# for each workspace member, and if cargo ever judged that dummy fresher than
# the real source it would be copied into the runtime image and the container
# would start, serve nothing, and exit 0. A real flexdb is tens of MB; the
# dummy is ~330 KB.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo build --release -p flexdb && \
    for b in flexdb region_loader; do \
      sz=$(stat -c%s "target/release/$b"); \
      [ "$sz" -gt 2000000 ] || { echo "✗ target/release/$b is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; \
    done

# ─── Stage 3: Runtime ─────────────────────────────────────────────────────
# Distroless: no shell, no apt, no perl — only glibc, libssl3, libgcc and
# ca-certificates. Bookworm-based (glibc 2.36 / libssl3) matches the builder,
# so the OpenSSL-linked binary runs unmodified. Eliminates the perl-base CVE
# surface entirely (perl-base is an Essential package on Debian/Ubuntu and
# cannot be removed without breaking dpkg, so we drop the Debian base instead).
FROM gcr.io/distroless/cc-debian12:nonroot

# Binaries from the builder. ca-certificates ship with the distroless base.
COPY --from=builder /workspace/target/release/flexdb /usr/local/bin/flexdb

# `cargo build -p flexdb` already produces this alongside the server; copying it
# costs a few MB and is the only practical way to run it, since the boundary
# tables have to be written by the same encoder the server reads. Not the
# entrypoint — override it to use the loader:
#   docker run --rm -v "$PWD:/work" --entrypoint /usr/local/bin/region_loader \
#     <image> --input /work/regions.geojson --out /work/out ...
COPY --from=builder /workspace/target/release/region_loader /usr/local/bin/region_loader

# Catalog is loaded from GCS at runtime via FLEXDB_CATALOG (nothing baked in).
WORKDIR /

ENV PORT=8090
ENV FLEXDB_DATA_DIR=/data
ENV RUST_LOG=flexdb=info

EXPOSE 8090

# NOTE: no Docker HEALTHCHECK — distroless has no shell/curl. Kubernetes uses
# its own httpGet liveness/readiness probes against /health instead.

# Runs as the distroless nonroot user (uid 65532) by default.
ENTRYPOINT ["/usr/local/bin/flexdb"]
