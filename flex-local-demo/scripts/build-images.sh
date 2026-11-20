#!/usr/bin/env bash
# Build the flex demo images LOCALLY (current architecture) and tag them per the
# .env IMAGE_PREFIX/IMAGE_TAG. Use this for local runs; use publish-images.sh to
# push multi-arch images to a registry. Run from anywhere.
#
# Knobs (all optional, all via the environment):
#   BUILD_PARALLEL=N   how many images to build at once. Default 2.
#                      Each Rust build already saturates the cores it is given,
#                      and a stock Docker Desktop VM has ~8 GB, so 4 at once
#                      tends to get rustc OOM-killed rather than finish sooner.
#                      Set BUILD_PARALLEL=1 to serialise, or higher on a big box.
#   LTO=fat            build with the workspace's production release profile.
#                      Default is thin, which links in a fraction of the time
#                      and memory and keeps most cross-crate optimisation.
#                      Fat LTO needs more than 8 GB and will be SIGKILLed on a
#                      default Docker Desktop VM.
#   ONLY="a b"         build only these images, e.g. ONLY=flexstream after a
#                      change to the flexstream crate.
set -euo pipefail

# ── worker mode ────────────────────────────────────────────────────────────
# Re-entrant: xargs below calls this script back with --build-one so that the
# parallel fan-out works on bash 3.2 (macOS system bash), which has no `wait -n`.
if [ "${1:-}" = "--build-one" ]; then
  name="$2"; dockerfile="$3"
  log="$(mktemp -t "flexbuild-${name}")"
  if docker build \
        --build-arg "CARGO_PROFILE_RELEASE_LTO=${LTO}" \
        --build-arg "CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CODEGEN_UNITS}" \
        -f "${ROOT}/${dockerfile}" \
        -t "${PREFIX}${name}:${TAG}" \
        "${ROOT}" >"$log" 2>&1; then
    echo "✓ ${PREFIX}${name}:${TAG}"
    rm -f "$log"
  else
    echo "✗ ${PREFIX}${name}:${TAG} FAILED — last 40 lines:"
    tail -40 "$log" | sed 's/^/    /'
    echo "  full log: $log"
    exit 1
  fi
  exit 0
fi

# ── driver mode ────────────────────────────────────────────────────────────
cd "$(dirname "$0")/.."                      # flex-local-demo/
set -a; [ -f .env ] && . ./.env; set +a
ROOT="$(cd .. && pwd)"                        # repo root (flexhub-core)
PREFIX="${IMAGE_PREFIX:-}"
TAG="${IMAGE_TAG:-latest}"
BUILD_PARALLEL="${BUILD_PARALLEL:-2}"
LTO="${LTO:-thin}"
if [ "$LTO" = "fat" ]; then CODEGEN_UNITS="${CODEGEN_UNITS:-1}"
else                        CODEGEN_UNITS="${CODEGEN_UNITS:-16}"; fi
export ROOT PREFIX TAG LTO CODEGEN_UNITS

# image name : Dockerfile (relative to repo root)
#
# flexdb builds from crates/flexdb/Dockerfile. It used to build from a forked
# copy at flex-local-demo/flexdb/Dockerfile whose only difference was disabling
# LTO; that fork is deleted and the LTO knob above replaces it.
IMAGES="
flexstream|crates/flexstream/Dockerfile
flexdb|crates/flexdb/Dockerfile
flex-demo-producer|flex-local-demo/producer/Dockerfile
flex-demo-pyflex|flex-local-demo/pyflex/Dockerfile
"

if [ -n "${ONLY:-}" ]; then
  IMAGES="$(echo "$IMAGES" | grep -E "^($(echo "$ONLY" | tr ' ,' '||'))\|" || true)"
  [ -n "$IMAGES" ] || { echo "✗ ONLY=${ONLY}: no such image" >&2; exit 1; }
fi
COUNT="$(echo "$IMAGES" | grep -c .)"
echo "▶ building ${COUNT} image(s)  [lto=${LTO} codegen-units=${CODEGEN_UNITS} parallel=${BUILD_PARALLEL}]"

echo "$IMAGES" | tr -d ' ' | grep . | tr '|' '\n' \
  | xargs -P "${BUILD_PARALLEL}" -n 2 "$0" --build-one

echo "✓ images built:"
docker images --format '  {{.Repository}}:{{.Tag}} {{.Size}}' \
  | grep -E "${PREFIX}(flexstream|flexdb|flex-demo-producer|flex-demo-pyflex):${TAG}" || true
