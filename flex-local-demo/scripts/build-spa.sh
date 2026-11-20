#!/usr/bin/env bash
# Rebuild the prebuilt Globe Trotter SPA, dist/globe-trotter.html, from a Globe
# Trotter checkout (`make spa`). The demo itself never builds it: the globe
# targets copy dist/globe-trotter.html into ui/site/, so no checkout, Node or
# network is needed at demo time.
#
#   ./scripts/build-spa.sh [checkout]    default: $GT_DIR, else ../../globe-trotter
#
# Builds in a node:20 container. The checkout's .env* files (API tokens) are
# never copied in, so the bundle carries no keys; the Google Maps key goes only
# into the generated, git-ignored globe configs (from .env.local).
set -euo pipefail
cd "$(dirname "$0")/.."

GT_DIR="${1:-${GT_DIR:-../../globe-trotter}}"
if [[ ! -f "$GT_DIR/package.json" ]]; then
  echo "✗ Globe Trotter checkout not found at $GT_DIR" >&2
  exit 1
fi
GT_DIR="$(cd "$GT_DIR" && pwd)"
GT_REV="$(git -C "$GT_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
if ! git -C "$GT_DIR" diff --quiet HEAD 2>/dev/null; then
  GT_REV="$GT_REV-dirty.$(git -C "$GT_DIR" diff HEAD | shasum | cut -c1-8)"
fi

mkdir -p dist
echo "building the Globe Trotter single-file SPA from $GT_DIR ($GT_REV) ..."
docker run --rm \
  -v "$GT_DIR":/src:ro \
  -v "$PWD/dist":/out \
  node:20-bookworm-slim sh -euc '
    mkdir /build
    cd /src
    tar --exclude=./node_modules --exclude=./dist --exclude=./public \
        --exclude="./.env*" --exclude=./.git -cf - . | tar -xf - -C /build
    cd /build
    # A checkout without a lockfile may pin a host-specific rolldown binding
    # (e.g. darwin-arm64) that npm refuses on Linux; vite pulls the right one
    # as an optional dependency, so drop the pins.
    for b in $(node -p "Object.keys(require(\"./package.json\").devDependencies||{}).filter(k=>k.startsWith(\"@rolldown/binding-\")).join(\" \")"); do
      npm pkg delete "devDependencies.$b"
    done
    if [ -f package-lock.json ]; then
      npm ci --no-audit --no-fund --loglevel=error
    else
      npm install --no-audit --no-fund --legacy-peer-deps --loglevel=error
    fi
    SINGLE=true npx vite build --logLevel warn
    cp dist/index.html /out/globe-trotter.html
  '
echo "$GT_REV" > dist/globe-trotter.version
echo "✓ dist/globe-trotter.html ($(du -h dist/globe-trotter.html | cut -f1)), Globe Trotter $GT_REV"
