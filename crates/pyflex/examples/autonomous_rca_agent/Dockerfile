# Autonomous RCA agent example.
# Build context must be the flexhub repo root:
#   docker build -f crates/pyflex/examples/autonomous_rca_agent/Dockerfile -t rca-agent .
#
# Context filtering lives alongside this file in Dockerfile.dockerignore.
#
# Builder and runtime must share the same Python minor version: the pyflex wheel
# is a non-abi3 CPython extension, so a 3.11 wheel will not install on 3.12.

ARG RUST_VERSION=1.98-slim-bookworm
ARG PYTHON_VERSION=3.11-slim-bookworm

# Thin LTO, not the workspace default of fat: Docker Desktop's VM cannot link
# this crate graph with lto = "fat" and codegen-units = 1 without being OOM
# killed. Thin keeps most of the cross-crate optimisation.
ARG CARGO_PROFILE_RELEASE_LTO=thin
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16

FROM rust:${RUST_VERSION} AS rust-toolchain

# ─── Stage 0: toolchain shared by planner and builder ─────────────────────
# Was `python:3.11` — the full buildpack-deps variant, roughly 1 GB — plus a
# rustup download over the network. Both are gone: the slim image matches the
# runtime, and the Rust toolchain is copied from the official rust image that
# the other Dockerfiles in this repo already pull.
FROM python:${PYTHON_VERSION} AS chef
# gcc + libc6-dev: rustc drives the system linker, and `gcc` does not pull
#   libc6-dev under --no-install-recommends.
# patchelf: maturin's rpath fixup. Installed as a system package rather than
#   through the `maturin[patchelf]` extra, so it never enters a Python env.
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc libc6-dev make pkg-config libssl-dev patchelf \
    && rm -rf /var/lib/apt/lists/*

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH
COPY --from=rust-toolchain /usr/local/rustup /usr/local/rustup
COPY --from=rust-toolchain /usr/local/cargo  /usr/local/cargo

RUN pip install --no-cache-dir "maturin>=1.5"
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo install cargo-chef --locked --version ^0.1
WORKDIR /app

# ─── Stage 1: plan ────────────────────────────────────────────────────────
# The whole crates/ tree is copied because `cargo metadata` validates every
# workspace member. This replaces the old scheme of copying three manifests and
# writing stub `src/lib.rs` files for them, which drifted out of step with the
# manifests every time a member gained a target.
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo chef prepare --recipe-path /recipe.json

# ─── Stage 2: build the wheel ─────────────────────────────────────────────
FROM chef AS builder
# Set before BOTH cargo invocations — cooked artifacts are keyed on the profile,
# so a mismatch would silently discard the whole dependency cache.
ARG CARGO_PROFILE_RELEASE_LTO
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}

COPY --from=planner /recipe.json /recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release -p pyflex --recipe-path /recipe.json

COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
# The old build capped CARGO_BUILD_JOBS at 2 to survive fat LTO. With thin LTO
# that cap only slows the build down, so it is gone.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    maturin build --release --compatibility linux -m crates/pyflex/Cargo.toml --out /wheels && \
    whl=$(ls /wheels/*.whl) && sz=$(stat -c%s "$whl") && \
    { [ "$sz" -gt 5000000 ] || { echo "✗ $whl is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; }

# ─── Stage 3: Runtime ─────────────────────────────────────────────────────
FROM python:${PYTHON_VERSION} AS runtime

# The old runtime did `COPY --from=builder /venv /venv`, which carried maturin,
# patchelf and the whole build-time toolchain into the shipped image. Here the
# build environment stays in the builder and only the wheel crosses over.
#
# The wheel is bind-mounted rather than COPYed: a COPY writes a 25 MB layer that
# a later `rm` cannot reclaim, since a deleted file still occupies the layer
# that added it.
#
# `requests` was in the old install list but nothing imports it; google-cloud-
# storage pulls it in transitively anyway. pytest was also installed into the
# runtime and is only used by the test modules.
#
# The pyarrow trim drops tests, headers, Cython sources and Arrow Flight
# (~29 MB). libarrow_substrait.so stays: pyarrow.lib carries a hard DT_NEEDED on
# it, so removing it breaks `import pyarrow`. The import check at the end is
# what proves the rest is safe to remove.
RUN --mount=type=bind,from=builder,source=/wheels,target=/wheels \
    set -eu; \
    pip install --no-cache-dir /wheels/*.whl \
        numpy google-cloud-storage google-genai; \
    SP=$(python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])'); \
    PA="$SP/pyarrow"; \
    rm -rf "$PA/tests" "$PA/include"; \
    find "$PA" -name '*.pyx' -o -name '*.pxd' -o -name '*.pxi' | xargs -r rm -f; \
    rm -f "$PA"/_pyarrow_cpp_tests*.so; \
    rm -f "$PA"/libarrow_flight.so* "$PA"/libarrow_python_flight.so* \
          "$PA"/_flight*.so "$PA"/flight.py; \
    rm -rf "$SP"/pip "$SP"/pip-*.dist-info /usr/local/bin/pip /usr/local/bin/pip3*; \
    find "$SP" -name '__pycache__' -type d -prune -exec rm -rf {} +; \
    python -c "import pyflex, polars, numpy, pyarrow, pyarrow.parquet, pyarrow.dataset; \
               from google.cloud import storage; from google import genai; print('✓ imports OK')"

WORKDIR /app

# Agent scripts live alongside this Dockerfile in the monorepo.
COPY crates/pyflex/examples/autonomous_rca_agent/app/ /app/app/

ENV PYTHONUNBUFFERED=1

CMD ["python", "/app/app/autonomous_rca.py"]
