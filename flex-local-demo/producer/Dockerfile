# flex-local-demo producer image.
# BUILD CONTEXT = repo root (flexhub-core), because this crate path-depends on
# crates/flexstream-kafka-client.
#   docker build -f flex-local-demo/producer/Dockerfile -t flex-demo-producer .
# (docker compose sets the context to the repo root automatically.)
#
# Context filtering lives in flex-local-demo/producer/Dockerfile.dockerignore.
# This used to `COPY . .`, which shipped the whole 724 MB context into the
# builder layer and made a docs typo invalidate the entire Rust compile.
#
# Note this crate declares its own `[workspace]`, so it is deliberately NOT a
# member of the flexhub-core workspace and carries its own lockfile and release
# profile. That is why it gets its own cargo-chef plan rather than sharing one.

ARG RUST_VERSION=1.98-slim-bookworm

# Defaults reproduce this crate's own [profile.release], which sets only
# opt-level and therefore leaves LTO off. Declared so the shared build scripts
# can pass the same profile arguments to every image:
#   --build-arg CARGO_PROFILE_RELEASE_LTO=thin
ARG CARGO_PROFILE_RELEASE_LTO=false
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16

# ─── Stage 0: toolchain shared by planner and builder ─────────────────────
FROM rust:${RUST_VERSION} AS chef
# cmake + g++: rdkafka's `cmake-build` feature compiles librdkafka, whose
# CMakeLists enables the CXX language. The slim base has gcc but no c++.
# make: some -sys build scripts exec it directly.
# libcurl4-openssl-dev: HEADERS ONLY. librdkafka's rdkafka_conf.c includes
# curl/curl.h under `#ifdef WITH_OAUTHBEARER_OIDC`, and `#cmakedefine01` always
# defines that macro, so the header is needed even with OIDC off. Nothing links
# libcurl; the staging step asserts it.
# libsasl2-modules: PLAIN/SCRAM plugins, dlopen()ed so invisible to ldd.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake g++ make pkg-config libssl-dev libsasl2-dev libsasl2-modules \
        libcurl4-openssl-dev \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo install cargo-chef --locked --version ^0.1
WORKDIR /build/flex-local-demo/producer

# ─── Stage 1: plan ────────────────────────────────────────────────────────
# The repo-root Cargo.toml is required even though this crate is not a member of
# that workspace: its path dependency flexstream-kafka-client inherits version,
# edition and most of its dependency versions from the root [workspace] tables,
# so cargo cannot load that manifest without it. The whole crates/ tree comes
# along for the same reason the other images take it — the root workspace
# validates every declared member. What is excluded is the rest of the repo,
# including the 711 MB flex-local-demo/data/ tree the old `COPY . .` shipped.
FROM chef AS planner
COPY Cargo.toml Cargo.lock      /build/
COPY crates/                    /build/crates/
COPY flex-local-demo/producer/  /build/flex-local-demo/producer/
RUN cargo chef prepare --recipe-path /recipe.json

# ─── Stage 2: build ───────────────────────────────────────────────────────
FROM chef AS builder
# Set before BOTH cargo invocations — cooked artifacts are keyed on the profile,
# so a mismatch would silently discard the whole dependency cache.
ARG CARGO_PROFILE_RELEASE_LTO
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}

COPY --from=planner /recipe.json /recipe.json

# cargo-chef's recipe only describes the workspace it was prepared in, and this
# crate's workspace is just itself. Its path dependency lives outside that
# workspace, so `cook` cannot synthesise a skeleton for it — the real manifests
# have to be on disk before cook runs, or cargo fails with "failed to load
# manifest for dependency flexstream-kafka-client".
#
# The cost is that editing anything under crates/ invalidates this dependency
# layer. Editing the producer's own source does not, which is the common case
# and the reason the cook step exists.
COPY Cargo.toml Cargo.lock /build/
COPY crates/               /build/crates/
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release --recipe-path /recipe.json

COPY flex-local-demo/producer/  /build/flex-local-demo/producer/
# src/main.rs embeds the Avro schema with include_str!("../../schemas/…"), and
# src/hawkeye the HawkEye scenario with include_bytes!("…/hawkeye/scenario.json.gz").
COPY flex-local-demo/schemas/   /build/flex-local-demo/schemas/
COPY flex-local-demo/hawkeye/scenario.json.gz /build/flex-local-demo/hawkeye/
# src/skywatch embeds the Skywatch world (skywatch/world.json.gz).
COPY flex-local-demo/skywatch/world.json.gz   /build/flex-local-demo/skywatch/
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo build --release && \
    sz=$(stat -c%s target/release/flex-demo-producer) && \
    { [ "$sz" -gt 1000000 ] || { echo "✗ producer is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; }

# This crate's own [profile.release] does not set strip, unlike the workspace
# root, so it is stripped explicitly here.
RUN strip target/release/flex-demo-producer

# Stage the shared objects the runtime base does not already provide, derived
# from the binary rather than hand-listed.
RUN set -eu; \
    mkdir -p /staging; \
    PROVIDED='libc.so.6 libm.so.6 libdl.so.2 libpthread.so.0 librt.so.1 \
              libutil.so.1 libresolv.so.2 libnsl.so.1 libanl.so.1 \
              libgcc_s.so.1 libstdc++.so.6 libgomp.so.1 \
              libssl.so.3 libcrypto.so.3'; \
    ldd target/release/flex-demo-producer | awk '/=> \//{print $3}' | while read -r so; do \
      case " $PROVIDED " in *" $(basename "$so") "*) continue ;; esac; \
      cp -L --parents "$so" /staging/; \
    done; \
    ! ldd target/release/flex-demo-producer | grep -q libcurl \
      || { echo "✗ libcurl is back in the link closure — rdkafka regained its curl feature" >&2; exit 1; }; \
    cp -rL --parents /usr/lib/*-linux-gnu/sasl2 /staging/; \
    # Normalise before the COPY: COPY applies the staged directories' ownership
    # and modes to the matching directories in the runtime image, so a stray
    # 0700 here would remove the nonroot user's read access to libraries that
    # were already present.
    chown -R 0:0 /staging; \
    find /staging -type d -exec chmod 0755 {} +; \
    find /staging -type f -exec chmod a+r {} +; \
    echo '── staged into the runtime image ──'; find /staging -type f | sort

# ─── Stage 3: Runtime ─────────────────────────────────────────────────────
# distroless/cc instead of debian:bookworm-slim, which spent 124 MB of base and
# apt layers to carry a 10 MB binary.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /staging/ /
COPY --from=builder /build/flex-local-demo/producer/target/release/flex-demo-producer \
     /usr/local/bin/flex-demo-producer
ENTRYPOINT ["/usr/local/bin/flex-demo-producer"]
