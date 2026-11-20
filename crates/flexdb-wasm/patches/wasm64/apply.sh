#!/usr/bin/env bash
# Prepare patched copies of the crates that don't build for wasm64-unknown-unknown
# yet, and print the cargo --config overrides that point the build at them.
# Used by `./build.sh --wasm64`; the wasm32 and native builds never see these.
#
#   patches/wasm64/<crate>-<version>.patch   unified diff against the crates.io source
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
out="${1:?usage: apply.sh <out-dir>}"
registry=$(ls -d "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/ | head -1)
mkdir -p "$out"
for patch in "$here"/*.patch; do
  name=$(basename "$patch" .patch)           # e.g. arrow-buffer-54.3.1
  crate=${name%-*}                            # arrow-buffer
  src="$registry$name"
  [ -d "$src" ] || { cargo fetch --quiet >/dev/null 2>&1 || true; }
  [ -d "$src" ] || { echo "missing $src (run cargo fetch)" >&2; exit 1; }
  rm -rf "$out/$name"
  cp -R "$src" "$out/$name"
  patch -s -p1 -d "$out/$name" < "$patch" >&2 || { echo "patch $name failed" >&2; exit 1; }
  printf -- "--config 'patch.crates-io.%s.path=\"%s\"' " "$crate" "$out/$name"
done
