# Build context must be the flexhub repo root:
#   docker build --platform linux/amd64 \
#     -f crates/flexstream/Dockerfile \
#     -t YOUR_REGISTRY/YOUR_PROJECT/flexstream:latest .
#
# Context filtering lives in crates/flexstream/Dockerfile.dockerignore. The old
# crates/flexstream/.dockerignore was never read by Docker (a plain
# .dockerignore only applies at the context root), which meant 711 MB of
# flex-local-demo/data/ was uploaded to the daemon on every build.
#
# Dependency caching is cargo-chef; see the long note in crates/flexdb/Dockerfile
# for what it replaced and why the previous stub-file scheme compiled nothing.

ARG RUST_VERSION=1.98-slim-bookworm

# Defaults reproduce the workspace release profile (lto = "fat",
# codegen-units = 1). Override for a much faster, much less memory-hungry link:
#   --build-arg CARGO_PROFILE_RELEASE_LTO=thin
#   --build-arg CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
ARG CARGO_PROFILE_RELEASE_LTO=fat
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1

# ─── Stage 0: toolchain shared by planner and builder ─────────────────────
FROM rust:${RUST_VERSION} AS chef
# cmake + g++: rdkafka's `cmake-build` feature compiles librdkafka. The slim
# base ships gcc but no C++ compiler, and librdkafka's CMakeLists enables the
# CXX language, so configure aborts with `ToolNotFound: failed to find tool
# "c++"` without g++. The old Dockerfile used the full `rust:bookworm` image,
# which bundles g++ via buildpack-deps — this adds back just that one package
# instead of the ~700 MB of everything else that came with it.
# make: tikv-jemalloc-sys (crates/flexstream/Cargo.toml) builds jemalloc with
# its bundled autotools output, and its build.rs execs `make` directly. Not in
# the slim base either; without it the build panics with "failed to execute
# command: No such file or directory".
# libsasl2-modules: the PLAIN/SCRAM mechanism plugins. libsasl2 dlopen()s these
# at runtime, so they are invisible to ldd and have to be staged by hand below.
# libcurl4-openssl-dev: HEADERS ONLY, and only in the builder. librdkafka's
# rdkafka_conf.c does `#ifdef WITH_OAUTHBEARER_OIDC / #include <curl/curl.h>`,
# but its config.h.in declares that macro with `#cmakedefine01`, which always
# emits a definition — 0 or 1. So `#ifdef` is true even when OIDC is off and the
# header is required to compile. Nothing links against libcurl: rdkafka-sys
# passes -DWITH_CURL=0 with its `curl` feature disabled, so librdkafka's
# target_link_libraries(CURL::libcurl) is never reached. The staging step below
# asserts that, so the runtime image cannot silently regain the libcurl closure.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake g++ make pkg-config libssl-dev libsasl2-dev libsasl2-modules \
        libcurl4-openssl-dev \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo install cargo-chef --locked --version ^0.1
WORKDIR /workspace

# ─── Stage 1: plan ────────────────────────────────────────────────────────
FROM chef AS planner
COPY . .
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
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release -p flexstream --bin flexstream --recipe-path /recipe.json

COPY . .
# Stripped by the workspace release profile (strip = true in the root Cargo.toml).
# The size guard catches a cargo-chef dummy binary leaking through: cook builds
# a ~330 KB stand-in for each workspace member, and shipping that would give a
# container that starts, does nothing, and exits 0.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo build --release -p flexstream --bin flexstream && \
    sz=$(stat -c%s target/release/flexstream) && \
    { [ "$sz" -gt 2000000 ] || { echo "✗ flexstream is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; }

# Stage the shared objects the runtime base does not already provide.
# Derived from the binary itself rather than hand-listed, so it cannot drift.
RUN set -eu; \
    mkdir -p /staging; \
    # Everything gcr.io/distroless/cc-debian12 already ships.
    PROVIDED='libc.so.6 libm.so.6 libdl.so.2 libpthread.so.0 librt.so.1 \
              libutil.so.1 libresolv.so.2 libnsl.so.1 libanl.so.1 \
              libgcc_s.so.1 libstdc++.so.6 libgomp.so.1 \
              libssl.so.3 libcrypto.so.3'; \
    ldd target/release/flexstream | awk '/=> \//{print $3}' | while read -r so; do \
      case " $PROVIDED " in *" $(basename "$so") "*) continue ;; esac; \
      cp -L --parents "$so" /staging/; \
    done; \
    ! ldd target/release/flexstream | grep -q libcurl \
      || { echo "✗ libcurl is back in the link closure — rdkafka regained its curl feature" >&2; exit 1; }; \
    # dlopen()ed at runtime, so ldd cannot see them.
    cp -rL --parents /usr/lib/*-linux-gnu/sasl2 /staging/; \
    # Normalise before the COPY. COPY applies the staged directories' ownership
    # and modes to the matching directories in the runtime image, so a stray
    # 0700 here silently removes the nonroot user's read access to libraries
    # that were already present. flexlog hit exactly that.
    chown -R 0:0 /staging; \
    find /staging -type d -exec chmod 0755 {} +; \
    find /staging -type f -exec chmod a+r {} +; \
    echo '── staged into the runtime image ──'; find /staging -type f | sort

# ─── Stage 3: Runtime ─────────────────────────────────────────────────────
# distroless/cc, not debian:bookworm-slim. The old comment said distroless meant
# "whack-a-mole" chasing transitive .so deps, and it was right — while rdkafka
# had its `curl` feature on, libcurl pulled in gnutls, krb5, openldap, librtmp,
# libssh2, nghttp2, brotli and about twenty more. That feature is now off (it
# only ever served librdkafka's built-in OIDC path, which this codebase never
# selects), and what remains is libsasl2, its plugins, and zlib.
FROM gcr.io/distroless/cc-debian12:nonroot

# Absolute paths were preserved by `cp --parents`, so this lands each library in
# its correct multiarch directory on any architecture.
COPY --from=builder /staging/ /

COPY --from=builder /workspace/target/release/flexstream /usr/local/bin/flexstream

# Runs as the distroless nonroot user (uid 65532) by default.
ENTRYPOINT ["/usr/local/bin/flexstream"]
