# flex-local-demo pyflex image — builds the maturin/PyO3 extension and installs it.
# BUILD CONTEXT = repo root (flexhub-core); pyflex path-deps flex-format and
# inherits the workspace Cargo.toml.
#   docker build -f flex-local-demo/pyflex/Dockerfile -t flex-demo-pyflex:latest .
#
# Context filtering lives in flex-local-demo/pyflex/Dockerfile.dockerignore.
# This used to `COPY . .`, which shipped the whole 724 MB context (including the
# 711 MB flex-local-demo/data/ tree) into the builder layer.
#
# Builder and runtime must share the same Python minor version: the wheel is a
# non-abi3 CPython extension, so a 3.12 wheel will not install on 3.11.

ARG RUST_VERSION=1.98-slim-bookworm
ARG PYTHON_VERSION=3.12-slim-bookworm

# The old builder was `python:3.12-bookworm` (the full buildpack-deps variant,
# ~1 GB) plus a rustup download. Both are avoided: the slim Python image is the
# same one the runtime uses, and the Rust toolchain is copied out of the
# official rust image, which every other Dockerfile here already pulls.
ARG CARGO_PROFILE_RELEASE_LTO=thin
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16

FROM rust:${RUST_VERSION} AS rust-toolchain

# ─── Stage 0: toolchain shared by planner and builder ─────────────────────
FROM python:${PYTHON_VERSION} AS chef
# gcc + libc6-dev: rustc drives the system linker. `gcc` alone does not pull
#   libc6-dev under --no-install-recommends, so it is named explicitly.
# make: some -sys build scripts exec it directly.
# pkg-config + libssl-dev: openssl-sys, reached through reqwest's default TLS.
# patchelf: maturin uses it to fix up the extension module's rpath.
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
WORKDIR /build

# ─── Stage 1: plan ────────────────────────────────────────────────────────
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
RUN cargo chef prepare --recipe-path /recipe.json

# ─── Stage 2: build the wheel ─────────────────────────────────────────────
FROM chef AS builder
# Set before BOTH cargo invocations — cooked artifacts are keyed on the profile,
# so a mismatch would silently discard the whole dependency cache.
#
# The previous file set CARGO_PROFILE_RELEASE_LTO=false and CARGO_BUILD_JOBS=2.
# Thin LTO keeps most cross-crate optimisation at a small fraction of fat LTO's
# memory, and the jobs cap is gone so the build uses every available core.
ARG CARGO_PROFILE_RELEASE_LTO
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}

COPY --from=planner /recipe.json /recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release -p pyflex --recipe-path /recipe.json

COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
# The size guard catches a cargo-chef dummy leaking through: cook compiles a
# stand-in for each workspace member, and a dummy wheel would import cleanly and
# export nothing.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    maturin build --release --compatibility linux -m crates/pyflex/Cargo.toml --out /wheels && \
    whl=$(ls /wheels/*.whl) && sz=$(stat -c%s "$whl") && \
    { [ "$sz" -gt 5000000 ] || { echo "✗ $whl is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; }

# ─── Stage 3: Runtime ─────────────────────────────────────────────────────
FROM python:${PYTHON_VERSION} AS runtime

# The wheel is bind-mounted rather than COPYed. `COPY --from=builder /wheels`
# writes a 25 MB layer that the later `rm` cannot reclaim, because a deleted
# file still occupies the layer it was added in.
#
# The trim afterwards drops what this image provably never loads:
#   pyarrow/tests, pyarrow/include, the Cython sources (.pyx/.pxd/.pxi, only
#   needed to compile *against* pyarrow), Arrow Flight (~29 MB of RPC
#   transport) and pip.
# The import check below is what makes that safe: it fails the build if any
# removal broke a module the demo actually uses.
#
# libarrow_substrait.so (5.3 MB) stays. It looks just as unused as Flight, but
# pyarrow.lib carries a hard DT_NEEDED on it, so removing it breaks `import
# pyarrow` outright. The check caught that.
RUN --mount=type=bind,from=builder,source=/wheels,target=/wheels \
    set -eu; \
    pip install --no-cache-dir /wheels/*.whl; \
    SP=$(python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])'); \
    PA="$SP/pyarrow"; \
    rm -rf "$PA/tests" "$PA/include"; \
    find "$PA" -name '*.pyx' -o -name '*.pxd' -o -name '*.pxi' | xargs -r rm -f; \
    rm -f "$PA"/_pyarrow_cpp_tests*.so; \
    rm -f "$PA"/libarrow_flight.so* "$PA"/libarrow_python_flight.so* \
          "$PA"/_flight*.so "$PA"/flight.py; \
    rm -rf "$SP"/pip "$SP"/pip-*.dist-info /usr/local/bin/pip /usr/local/bin/pip3*; \
    find "$SP" -name '__pycache__' -type d -prune -exec rm -rf {} +; \
    python -c "import pyflex, polars, pyarrow, pyarrow.parquet, pyarrow.dataset, pyarrow.compute; print('✓ imports OK')"

COPY flex-local-demo/pyflex/scripts /scripts
WORKDIR /scripts
ENTRYPOINT ["python"]
