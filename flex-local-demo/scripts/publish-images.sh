#!/usr/bin/env bash
# Build and PUSH multi-arch (amd64 + arm64) flex demo images to a registry.
#
# Publishing to GHCR:
#   1. Create a GitHub PAT with `write:packages`.
#   2. echo $PAT | docker login ghcr.io -u <github-user> --password-stdin
#   3. In .env set:  IMAGE_PREFIX=ghcr.io/flexmon/flexhub-core/   IMAGE_TAG=latest
#   4. ./scripts/publish-images.sh
#   Packages are created PRIVATE by default. Flip each to Public in GitHub:
#   github.com/orgs/flexmon/packages → package → Settings → Change visibility.
#
# Public release (Docker Hub):
#   docker login ; set IMAGE_PREFIX=docker.io/flexmon/flexhub-core/  IMAGE_TAG=latest ; re-run.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; [ -f .env ] && . ./.env; set +a
ROOT="$(cd .. && pwd)"
PREFIX="${IMAGE_PREFIX:-}"
TAG="${IMAGE_TAG:-latest}"
PLATFORMS="${PLATFORMS:-linux/amd64,linux/arm64}"

# Thin LTO by default. Fat LTO (the workspace release profile) needs more than
# the ~8 GB a stock Docker Desktop VM gives rustc, and under QEMU emulation the
# link step was measured at 5.7x native. Set LTO=fat on a large native runner.
LTO="${LTO:-thin}"
if [ "$LTO" = "fat" ]; then CODEGEN_UNITS="${CODEGEN_UNITS:-1}"
else                        CODEGEN_UNITS="${CODEGEN_UNITS:-16}"; fi

# Registry-backed layer cache. buildx's docker-container driver keeps no cache
# between invocations of a fresh builder and CI runners start empty every time,
# so without this each publish recompiles every dependency crate from scratch.
# mode=max exports intermediate stages too, which is what makes the cargo-chef
# cook layer reusable. Set CACHE=0 to disable (e.g. a registry that rejects the
# extra :buildcache tag).
CACHE="${CACHE:-1}"

if [ -z "${PREFIX}" ]; then
  echo "✗ IMAGE_PREFIX is empty. Set it in .env (e.g. ghcr.io/<org>/) before publishing." >&2
  exit 1
fi

# Ensure a buildx builder that supports multi-platform.
if ! docker buildx inspect flexbuilder >/dev/null 2>&1; then
  echo "▶ creating buildx builder 'flexbuilder' (docker-container driver)"
  docker buildx create --name flexbuilder --driver docker-container --use
else
  docker buildx use flexbuilder
fi
docker buildx inspect --bootstrap >/dev/null

publish() {
  local name="$1" dockerfile="$2"
  local cache_args=()
  if [ "${CACHE}" = "1" ]; then
    cache_args=(
      --cache-from "type=registry,ref=${PREFIX}${name}:buildcache"
      --cache-to   "type=registry,ref=${PREFIX}${name}:buildcache,mode=max"
    )
  fi
  echo "▶ pushing ${PREFIX}${name}:${TAG}  [${PLATFORMS}] lto=${LTO}"
  docker buildx build --platform "${PLATFORMS}" \
    --build-arg "CARGO_PROFILE_RELEASE_LTO=${LTO}" \
    --build-arg "CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CODEGEN_UNITS}" \
    ${cache_args[@]+"${cache_args[@]}"} \
    -f "${ROOT}/${dockerfile}" \
    -t "${PREFIX}${name}:${TAG}" \
    --push "${ROOT}"
}

# flexdb builds from crates/flexdb/Dockerfile. The former
# flex-local-demo/flexdb/Dockerfile was a fork whose only difference was
# disabling LTO; it is deleted and the LTO variable above replaces it.
publish flexstream          crates/flexstream/Dockerfile
publish flexdb              crates/flexdb/Dockerfile
publish flex-demo-producer  flex-local-demo/producer/Dockerfile
publish flex-demo-pyflex    flex-local-demo/pyflex/Dockerfile

echo "✓ pushed 4 images to ${PREFIX}*:${TAG} (${PLATFORMS})"
echo "  consumers: set the same IMAGE_PREFIX/IMAGE_TAG in .env, 'docker login' if private, then 'make demo'."
