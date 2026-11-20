#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# Regression test: Autonomous execution suite simulating live streaming.
# Generates datasets natively, spins up flexdb explicitly on port 8094,
# functionally verifies the exact payload returns, gracefully exits.
# ─────────────────────────────────────────────────────────────
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
cd "$DIR/.."

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║      AUTONOMOUS E2E REGRESSION TEST SUITE                  ║"
echo "╚══════════════════════════════════════════════════════════════╝"

echo "⚙️ Regenerating test data explicitly bounding SystemTime::now()..."
cargo test --test gen_mfb_test_data > /dev/null 2>&1
cargo test --test gen_gfb_test_data > /dev/null 2>&1
cargo test --test gen_h3f_test_data > /dev/null 2>&1
cargo test --test generate_streaming_test_data > /dev/null 2>&1

echo "⚙️ Launching test flexdb background node on port 8094..."
sed 's/8090/8094/g' catalogs/catalog-local.yaml > catalogs/catalog-test.yaml || cp catalogs/catalog-local.yaml catalogs/catalog-test.yaml
cargo build --release > /dev/null 2>&1
PORT=8094 ./target/release/flexdb --catalog catalogs/catalog-test.yaml > /dev/null 2>&1 &
FLEX_PID=$!

function cleanup {
    echo "⚙️ Terminating background flexdb node (PID: $FLEX_PID)..."
    kill -9 $FLEX_PID 2>/dev/null || true
    rm -f catalogs/catalog-test.yaml
}
trap cleanup EXIT

# Wait for flexdb to wake up
echo "⚙️ Waiting for API healthcheck..."
for i in {1..30}; do
    if curl -s http://localhost:8094/health > /dev/null; then
        break
    fi
    sleep 1
done

echo ""
"$DIR/e2e_test_mfb.sh" "http://localhost:8094"
"$DIR/e2e_test_gfb.sh" "http://localhost:8094"
"$DIR/e2e_test_h3f.sh" "http://localhost:8094"

echo ""
echo "🎉 All Format-Specific Suites Passed!"
