# Build context must be the flexhub repo root:
#   docker build --platform linux/amd64 \
#     -f crates/flexlog/Dockerfile \
#     -t YOUR_REGISTRY/YOUR_PROJECT/flexlog-agent:latest .
#
# Context filtering lives in crates/flexlog/Dockerfile.dockerignore. The old
# crates/flexlog/.dockerignore was never read by Docker (a plain .dockerignore
# only applies at the context root), so 711 MB of flex-local-demo/data/ was
# uploaded to the daemon on every build.
#
# Dependency caching is cargo-chef; see the long note in crates/flexdb/Dockerfile
# for what it replaced and why the previous stub-file scheme compiled nothing.
#
# ── Why ONNX Runtime is here ──────────────────────────────────────────────
# flexlog depends on fastembed, which executes BGE-small-en-v1.5 through the
# `ort` crate. That is the semantic-similarity engine behind RCA correlation
# (src/rca/daemon.rs), and `bge` is the default embedding_method, so it is on
# the default path for flexlog-agent — not optional at runtime. It is also
# flexlog-only: no other image in this repo links it.

ARG RUST_VERSION=1.98-slim-bookworm
ARG ORT_VERSION=1.28.0

# Defaults reproduce the workspace release profile (lto = "fat",
# codegen-units = 1). Override for a much faster, much less memory-hungry link:
#   --build-arg CARGO_PROFILE_RELEASE_LTO=thin
#   --build-arg CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
ARG CARGO_PROFILE_RELEASE_LTO=fat
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1

# ─── Stage 0: toolchain shared by every later stage ───────────────────────
FROM rust:${RUST_VERSION} AS chef
# cmake + g++  — rdkafka's `cmake-build` feature compiles librdkafka, whose
#                CMakeLists enables the CXX language. The slim base has gcc but
#                no c++, so configure aborts without g++.
# protobuf-compiler — build.rs runs tonic-build over proto/flexlog.proto.
# libsasl2-modules  — PLAIN/SCRAM plugins, dlopen()ed so invisible to ldd.
# make        — some -sys build scripts exec it directly.
# curl        — fetches the ONNX Runtime release below.
# libcurl4-openssl-dev — HEADERS ONLY. librdkafka's rdkafka_conf.c does
#               `#ifdef WITH_OAUTHBEARER_OIDC / #include <curl/curl.h>`, and its
#               config.h.in declares that macro with `#cmakedefine01`, which
#               always emits a definition (0 or 1). So the header is needed to
#               compile even with OIDC off. Nothing links libcurl — rdkafka-sys
#               passes -DWITH_CURL=0 — and the staging step asserts that.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake g++ make pkg-config libssl-dev libsasl2-dev libsasl2-modules \
        libcurl4-openssl-dev protobuf-compiler curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo install cargo-chef --locked --version ^0.1
WORKDIR /workspace

# ─── Stage 1: ONNX Runtime ────────────────────────────────────────────────
# Runs before any source is copied, so editing flexlog no longer re-triggers
# the download. It previously sat *after* the source COPY, which meant every
# code change refetched and re-extracted the release.
#
# ort-sys would normally pull this from cdn.pyke.io, which corporate proxies
# block, so we take it from Microsoft's GitHub releases instead — or from
# crates/flexlog/ort-libs/lib if the developer has dropped it into the context.
FROM chef AS ort
ARG ORT_VERSION
ARG TARGETARCH
# Optional offline drop. Cargo.toml is listed only to guarantee the COPY has at
# least one matching source; the bracket glob makes ort-libs/lib tolerated when
# it is absent.
COPY crates/flexlog/Cargo.toml crates/flexlog/ort-lib[s]/lib/ /ort-context/
RUN --mount=type=cache,target=/ort-cache,sharing=locked \
    set -eu; \
    mkdir -p /ort/lib; \
    if ls /ort-context/libonnxruntime.so* >/dev/null 2>&1; then \
      echo "▶ using ort-libs from the build context"; \
      cp -a /ort-context/libonnxruntime.so* /ort/lib/; \
    else \
      case "$TARGETARCH" in \
        amd64)  ORT_ARCH=x64 ;; \
        arm64)  ORT_ARCH=aarch64 ;; \
        *) echo "✗ no ONNX Runtime release for TARGETARCH=$TARGETARCH" >&2; exit 1 ;; \
      esac; \
      echo "▶ ONNX Runtime ${ORT_VERSION} for ${ORT_ARCH}"; \
      TGZ="/ort-cache/onnxruntime-linux-${ORT_ARCH}-${ORT_VERSION}.tgz"; \
      [ -s "$TGZ" ] || curl -fsSL \
        "https://github.com/microsoft/onnxruntime/releases/download/v${ORT_VERSION}/onnxruntime-linux-${ORT_ARCH}-${ORT_VERSION}.tgz" \
        -o "$TGZ"; \
      tar -xzf "$TGZ" -C /tmp; \
      cp -a "/tmp/onnxruntime-linux-${ORT_ARCH}-${ORT_VERSION}/lib/"libonnxruntime.so* /ort/lib/; \
    fi; \
    [ -e /ort/lib/libonnxruntime.so ] || \
      ln -s "$(ls /ort/lib/libonnxruntime.so.* | head -1 | xargs basename)" /ort/lib/libonnxruntime.so; \
    ls -l /ort/lib

# ─── Stage 2: plan ────────────────────────────────────────────────────────
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path /recipe.json

# ─── Stage 3: build ───────────────────────────────────────────────────────
FROM chef AS builder

# Install ONNX Runtime into the multiarch system library directory so that the
# linker, ldd, and the staging step below all resolve it the same way on both
# amd64 and arm64. The previous Dockerfile hardcoded x86_64-linux-gnu and the
# x64 tarball, which silently produced a broken arm64 image.
COPY --from=ort /ort/lib/ /ort-lib/
RUN set -eu; \
    TRIPLET="$(gcc -dumpmachine)"; \
    cp -a /ort-lib/libonnxruntime.so* "/usr/lib/${TRIPLET}/"; \
    ldconfig; \
    echo "ORT_LIB_LOCATION=/usr/lib/${TRIPLET}" > /ort.env
ENV ORT_PREFER_DYNAMIC_LINK=1

# Set before BOTH cargo invocations — cooked artifacts are keyed on the profile,
# so a mismatch would silently discard the whole dependency cache.
ARG CARGO_PROFILE_RELEASE_LTO
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO} \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}

COPY --from=planner /recipe.json /recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    . /ort.env && export ORT_LIB_LOCATION && \
    cargo chef cook --release -p flexlog --bin flexlog-agent --recipe-path /recipe.json

COPY . .
# Stripped by the workspace release profile (strip = true in the root Cargo.toml).
# The size guard catches a cargo-chef dummy binary leaking through: cook builds
# a ~330 KB stand-in for each workspace member, and shipping that would give a
# container that starts, does nothing, and exits 0.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    . /ort.env && export ORT_LIB_LOCATION && \
    cargo build --release -p flexlog --bin flexlog-agent && \
    sz=$(stat -c%s target/release/flexlog-agent) && \
    { [ "$sz" -gt 2000000 ] || { echo "✗ flexlog-agent is only ${sz}B — cargo-chef dummy leaked into the build" >&2; exit 1; }; }

# Stage the shared objects the runtime base does not already provide. Derived
# from the binary rather than hand-listed, so it cannot drift. libonnxruntime is
# picked up here automatically because it is a DT_NEEDED of the binary.
RUN set -eu; \
    mkdir -p /staging; \
    PROVIDED='libc.so.6 libm.so.6 libdl.so.2 libpthread.so.0 librt.so.1 \
              libutil.so.1 libresolv.so.2 libnsl.so.1 libanl.so.1 \
              libgcc_s.so.1 libstdc++.so.6 libgomp.so.1 \
              libssl.so.3 libcrypto.so.3'; \
    ldd target/release/flexlog-agent | awk '/=> \//{print $3}' | while read -r so; do \
      case " $PROVIDED " in *" $(basename "$so") "*) continue ;; esac; \
      cp -L --parents "$so" /staging/; \
    done; \
    ! ldd target/release/flexlog-agent | grep -q libcurl \
      || { echo "✗ libcurl is back in the link closure — rdkafka regained its curl feature" >&2; exit 1; }; \
    # The unversioned symlink is not a DT_NEEDED but ort resolves through it.
    cp -a --parents /usr/lib/*-linux-gnu/libonnxruntime.so /staging/ 2>/dev/null || true; \
    # dlopen()ed at runtime, so ldd cannot see them.
    cp -rL --parents /usr/lib/*-linux-gnu/sasl2 /staging/; \
    # Normalise before the COPY. `cp -a` carries the ONNX Runtime tarball's own
    # uid/gid across, and the staged /usr/lib/<triplet> directory came out 0700.
    # COPY applies those attributes to the matching directory in the runtime
    # image, so the nonroot user (uid 65532) lost read access to everything
    # already there — the image failed at startup with
    # "libssl.so.3: cannot open shared object file: Permission denied".
    chown -R 0:0 /staging; \
    find /staging -type d -exec chmod 0755 {} +; \
    find /staging -type f -exec chmod a+r {} +; \
    echo '── staged into the runtime image ──'; find /staging \( -type f -o -type l \) | sort

# ─── Stage 4: Runtime ─────────────────────────────────────────────────────
# distroless/cc replaces debian:bookworm-slim. The old comment justified Debian
# as avoiding "distroless whack-a-mole", and while rdkafka's `curl` feature was
# on that was fair — libcurl dragged in gnutls, krb5, openldap, librtmp,
# libssh2, nghttp2, brotli and about twenty more. With `curl` off, the closure
# is libsasl2, its plugins, zlib and libonnxruntime. distroless/cc already ships
# libstdc++ and libgomp, which ONNX Runtime needs.
FROM gcr.io/distroless/cc-debian12:nonroot

# Absolute paths were preserved by `cp --parents`, so each library lands in its
# correct multiarch directory on any architecture.
COPY --from=builder /staging/ /

COPY --from=builder /workspace/target/release/flexlog-agent /usr/local/bin/flexlog-agent

# Runs as the distroless nonroot user (uid 65532) by default.
ENTRYPOINT ["/usr/local/bin/flexlog-agent"]
