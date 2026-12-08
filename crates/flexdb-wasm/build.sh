#!/usr/bin/env bash
# Build flexdb-wasm into ./pkg (wasm + JS bindings + package.json) and link sample
# flex data for the www/ demo.
#
#   ./build.sh                                   # release build → pkg/
#   ./build.sh --threads                         # also the shared-memory build → pkg-threads/
#   ./build.sh --package                         # both builds, assembled as one npm package → npm/
#                                                #   (what a host app ships; see npm/README.md)
#   cargo test --target "$(rustc -vV | sed -n 's/host: //p')"   # native tests
#   (cd tests/browser && npm install && npm run smoke)           # headless-Chrome smoke test
#   python3 -m http.server 8787                  # demo: http://localhost:8787/www/
#
# The www/ demo and bench/ need FLEX_DATA containing mobile-demand-sim/
# (globe-trotter: `npm run generate`); the tests do not.
set -euo pipefail
cd "$(dirname "$0")"
THREADS=0
PACKAGE=0
for arg in "$@"; do
  case "$arg" in
    --threads) THREADS=1 ;;
    --package) THREADS=1; PACKAGE=1 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

rustup target list --installed | grep -q wasm32-unknown-unknown || rustup target add wasm32-unknown-unknown

# C codecs for SHD4 need a clang that targets wasm (Apple's doesn't): Homebrew LLVM,
# LLVM_BIN pointing at any LLVM bin directory, or zig (mise.toml). Without one, the
# pure-Rust codecs are used (correct, but much slower ZSTD decode).
LLVM_BIN=${LLVM_BIN:-$( (brew --prefix llvm 2>/dev/null || true) | sed 's|$|/bin|')}
FEATURES=()
if [ -x "$LLVM_BIN/clang" ] && "$LLVM_BIN/clang" --target=wasm32-unknown-unknown -x c -c /dev/null -o /dev/null 2>/dev/null; then
  export CC_wasm32_unknown_unknown="$LLVM_BIN/clang" AR_wasm32_unknown_unknown="$LLVM_BIN/llvm-ar"
  FEATURES=(--features codec-c)
  echo "SHD4 codecs: C (LZ4/ZSTD via $LLVM_BIN/clang)"
elif command -v zig >/dev/null; then
  # cc-rs wants single executables and passes clang's triple, which zig spells
  # wasm32-freestanding.
  mkdir -p .tools/zig
  cat > .tools/zig/cc <<'SH'
#!/usr/bin/env bash
exec zig cc "${@/#--target=wasm32-unknown-unknown/--target=wasm32-freestanding}"
SH
  printf '#!/bin/sh\nexec zig ar "$@"\n' > .tools/zig/ar
  chmod +x .tools/zig/cc .tools/zig/ar
  export CC_wasm32_unknown_unknown="$PWD/.tools/zig/cc" AR_wasm32_unknown_unknown="$PWD/.tools/zig/ar"
  FEATURES=(--features codec-c)
  echo "SHD4 codecs: C (LZ4/ZSTD via zig $(zig version))"
else
  echo "warning: no wasm-capable clang (brew install llvm, set LLVM_BIN, or install zig) — SHD4 uses pure-Rust codecs" >&2
fi
cargo build --release "${FEATURES[@]}"

# wasm-bindgen CLI must match the wasm-bindgen crate version exactly.
WB_VERSION=$(awk '/^name = "wasm-bindgen"$/ { getline; gsub(/[^0-9.]/, ""); print }' Cargo.lock)
WB=.tools/bin/wasm-bindgen
if ! "$WB" --version 2>/dev/null | grep -q "$WB_VERSION"; then
  cargo install wasm-bindgen-cli --version "$WB_VERSION" --locked --root .tools
fi
"$WB" --target web --out-dir pkg target/wasm32-unknown-unknown/release/flexdb_wasm.wasm

# Metadata for pkg/ on its own (a local link target). Not published: --package
# assembles the published package, @globe-trotter/flexdb-wasm, in npm/.
VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
cat > pkg/package.json <<JSON
{
  "name": "flexdb-wasm",
  "version": "$VERSION",
  "description": "FlexDB's SQL engine (DataFusion) compiled to WebAssembly for in-browser queries over flex data",
  "private": true,
  "type": "module",
  "main": "flexdb_wasm.js",
  "module": "flexdb_wasm.js",
  "types": "flexdb_wasm.d.ts",
  "files": ["flexdb_wasm.js", "flexdb_wasm_bg.wasm", "flexdb_wasm.d.ts", "flexdb_wasm_bg.wasm.d.ts"],
  "sideEffects": false
}
JSON

if command -v wasm-opt >/dev/null; then
  wasm-opt -O3 pkg/flexdb_wasm_bg.wasm -o pkg/flexdb_wasm_bg.wasm
fi

if [ "$THREADS" = 1 ]; then
  # Threads build for FlexWorkerEngine (js/flexdb-client.js): atomics and a shared,
  # imported memory with the full 4 GiB maximum, so the engine and decode workers
  # share one heap and the main thread reads views without running wasm. std must be
  # rebuilt with atomics, which needs nightly + rust-src. RUSTFLAGS replaces the
  # config's flags, so they are repeated here.
  RUSTFLAGS='--cfg getrandom_backend="wasm_js" -C target-feature=+simd128,+atomics,+bulk-memory,+mutable-globals
    -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=4294967296
    -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size
    -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' \
    CFLAGS_wasm32_unknown_unknown="-matomics -mbulk-memory" \
    cargo +nightly build --release "${FEATURES[@]}" -Z build-std=std,panic_abort --target wasm32-unknown-unknown --target-dir target/threads
  rm -rf pkg-threads
  "$WB" --target web --out-dir pkg-threads target/threads/wasm32-unknown-unknown/release/flexdb_wasm.wasm
  cp js/flexdb-client.js js/flexdb-worker.js pkg-threads/
  cat > pkg-threads/package.json <<JSON
{
  "name": "flexdb-wasm-threads",
  "version": "$VERSION",
  "description": "flexdb-wasm on shared memory: engine and shard decoding in workers (needs a cross-origin isolated page)",
  "private": true,
  "type": "module",
  "main": "flexdb-client.js",
  "module": "flexdb-client.js",
  "files": ["flexdb-client.js", "flexdb-worker.js", "flexdb_wasm.js", "flexdb_wasm_bg.wasm", "flexdb_wasm.d.ts", "flexdb_wasm_bg.wasm.d.ts"],
  "sideEffects": false
}
JSON
  ls -l pkg-threads/flexdb_wasm_bg.wasm | awk '{ printf "wasm (threads): %.2f MB raw\n", $5 / 1e6 }'
fi

if [ "$PACKAGE" = 1 ]; then
  # One package with both builds: hosts serve pkg/ and pkg-threads/ as static files
  # (the threads build needs a cross-origin isolated page; pkg/ is the fallback).
  rm -rf npm && mkdir -p npm
  for d in pkg pkg-threads; do
    mkdir -p "npm/$d"
    cp $d/*.js $d/*.wasm $d/*.d.ts "npm/$d/"
  done
  # Scoped, so a host's registry routing for the scope picks it up and an unscoped
  # public package can't shadow it. The registry is the publisher's choice
  # (`npm publish --registry …`); nothing here names one.
  cat > npm/package.json <<JSON
{
  "name": "@globe-trotter/flexdb-wasm",
  "version": "$VERSION",
  "description": "FlexDB's SQL engine and FlexStore in the browser: single-thread (pkg/) and shared-memory worker (pkg-threads/) builds",
  "type": "module",
  "license": "Apache-2.0",
  "files": ["pkg", "pkg-threads", "README.md"],
  "exports": {
    "./pkg/*": "./pkg/*",
    "./pkg-threads/*": "./pkg-threads/*",
    "./package.json": "./package.json"
  },
  "sideEffects": false
}
JSON
  cat > npm/README.md <<'MD'
# @globe-trotter/flexdb-wasm

FlexDB's SQL engine (DataFusion) and the FlexStore, compiled to WebAssembly.

- `pkg/` — single-thread build: `import init, { FlexEngine } from "@globe-trotter/flexdb-wasm/pkg/flexdb_wasm.js"`.
- `pkg-threads/` — shared-memory build: `import { FlexWorkerEngine } from "@globe-trotter/flexdb-wasm/pkg-threads/flexdb-client.js"`.
  The engine runs in a worker; needs a cross-origin isolated page (COOP `same-origin`,
  COEP `credentialless` or `require-corp`).

Globe Trotter apps don't import it directly: `@globe-trotter/core`'s Vite plugin
(`@globe-trotter/core/vite`) ships both builds and `createFlexStore()` loads them.

`encodeShard(columns, epochCount, entityCount, codec)` (single-thread build) writes SHD4
shards with the same encoder as the native writers; Globe Trotter's data SDK uses it.
Each column is `{ name, type, data, dictionary?, validity? }`: `validity` is a
`Uint8Array` with one byte per row (0 = null, e.g. a missing sample), stored as the
column's validity bitmap (a float column's null slots hold NaN); any column type,
combined with a dictionary column's null code.

Serve both directories as static files, next to each other, and load them at runtime
(the worker and wasm are resolved relative to the module). Serve `.wasm` compressed
(gzip or brotli): it is ~40 MB raw, ~8.5 MB gzipped.
MD
  echo "npm package: $(du -sh npm | cut -f1) in npm/ (@globe-trotter/flexdb-wasm@$VERSION)"
fi

DATA=${FLEX_DATA:-../../../globe-trotter/public/data}
if [ -d "$DATA/mobile-demand-sim" ]; then
  ln -sfn "$(cd "$DATA" && pwd)" www/data
else
  echo "warning: $DATA/mobile-demand-sim not found — set FLEX_DATA (globe-trotter: npm run generate)" >&2
fi

ls -l pkg/flexdb_wasm_bg.wasm | awk '{ printf "wasm: %.2f MB raw\n", $5 / 1e6 }'
gzip -c pkg/flexdb_wasm_bg.wasm | wc -c | awk '{ printf "wasm: %.2f MB gzip\n", $1 / 1e6 }'
