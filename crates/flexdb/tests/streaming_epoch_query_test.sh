#!/bin/bash
# ─────────────────────────────────────────────────────────────
# FlexDB Streaming Epoch Query Verification
# ─────────────────────────────────────────────────────────────
# Tests _epoch, _epoch_start, _epoch_end virtual columns against
# streaming test datasets. Verifies shard pruning and epoch expansion.
#
# Prerequisites:
#   cargo test --test generate_streaming_test_data -- --nocapture
#   cargo run --release --bin flexdb -- --catalog catalogs/catalog-streaming-local.yaml
#
# Usage:
#   ./tests/streaming_epoch_query_test.sh [FLEXDB_URL]
#
# Default FLEXDB_URL: http://localhost:8090
# ─────────────────────────────────────────────────────────────

FLEXDB_BASE="${1:-http://localhost:8090}"
FLEXDB="$FLEXDB_BASE/query"
RESULTS=""
PASS=0
FAIL=0

# Constants matching generate_streaming_test_data.rs
START_TS=1774312800
EPOCH_INTERVAL=60
NUM_EPOCHS=30
MFB_ENTITIES=30
GFB_FEATURES=20
H3F_CELLS=50
EPOCHS_PER_SHARD=1

# Derived timestamps
EPOCH5_TS=$((START_TS + 5 * EPOCH_INTERVAL))      # epoch 5
EPOCH2_TS=$((START_TS + 2 * EPOCH_INTERVAL))      # epoch 2
EPOCH7_END=$((START_TS + 8 * EPOCH_INTERVAL))     # epoch_end for epoch 7

query() {
    local label="$1"
    local sql="$2"
    local expected_min="${3:-}"
    local expected_max="${4:-}"
    echo "──────────────────────────────────────────"
    echo "TEST: $label"
    echo "SQL:  $sql"

    START=$(python3 -c "import time; print(int(time.time()*1000))")
    RESP=$(curl -s -w "\n%{http_code}" -X POST "$FLEXDB" \
        -H "Content-Type: application/json" \
        -d "{\"sql\": \"$sql\", \"format\": \"json\"}" \
        --max-time 120 2>&1)
    END=$(python3 -c "import time; print(int(time.time()*1000))")

    HTTP_CODE=$(echo "$RESP" | tail -1)
    BODY=$(echo "$RESP" | sed '$d')
    ELAPSED=$(( END - START ))

    if [ "$HTTP_CODE" = "200" ]; then
        ROW_COUNT=$(echo "$BODY" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    if isinstance(data, dict) and 'rows' in data:
        print(len(data['rows']))
    elif isinstance(data, dict) and 'row_count' in data:
        print(data['row_count'])
    elif isinstance(data, list):
        print(len(data))
    else:
        print('?')
except:
    print('error')
" 2>/dev/null)
        # Validate row count range if specified
        local valid="true"
        if [ -n "$expected_min" ] && [ "$ROW_COUNT" != "?" ] && [ "$ROW_COUNT" != "error" ]; then
            if [ "$ROW_COUNT" -lt "$expected_min" ] 2>/dev/null; then
                valid="false"
            fi
        fi
        if [ -n "$expected_max" ] && [ "$ROW_COUNT" != "?" ] && [ "$ROW_COUNT" != "error" ]; then
            if [ "$ROW_COUNT" -gt "$expected_max" ] 2>/dev/null; then
                valid="false"
            fi
        fi

        if [ "$valid" = "true" ]; then
            echo "STATUS: ✅ OK (${ELAPSED}ms, rows=$ROW_COUNT)"
            RESULTS+="| $label | ✅ OK | ${ELAPSED}ms | $ROW_COUNT |\n"
            ((PASS++))
        else
            echo "STATUS: ⚠️  UNEXPECTED ROWS (${ELAPSED}ms, rows=$ROW_COUNT, expected=$expected_min-$expected_max)"
            RESULTS+="| $label | ⚠️ rows=$ROW_COUNT | ${ELAPSED}ms | $ROW_COUNT |\n"
            ((FAIL++))
        fi
        # Print first 2 rows for debugging
        echo "$BODY" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    if isinstance(data, dict) and 'rows' in data:
        for r in data['rows'][:2]:
            print('  →', r)
except:
    pass
" 2>/dev/null
    else
        ERROR=$(echo "$BODY" | head -c 200)
        echo "STATUS: ❌ FAIL (HTTP $HTTP_CODE, ${ELAPSED}ms)"
        echo "ERROR:  $ERROR"
        RESULTS+="| $label | ❌ FAIL ($HTTP_CODE) | ${ELAPSED}ms | - |\n"
        ((FAIL++))
    fi
    echo ""
}

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  FlexDB Streaming Epoch Query Verification                  ║"
echo "║  $(date -u +%Y-%m-%dT%H:%M:%SZ)                                          ║"
echo "║  Target: $FLEXDB_BASE                                       ║"
echo "║  Start TS: $START_TS  Interval: ${EPOCH_INTERVAL}s  Epochs: $NUM_EPOCHS     ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

# ═══════════════════════════════════════════════════════════════
# 1. streaming_metrics (MFB) — 30 entities × 10 epochs = 300 rows
# ═══════════════════════════════════════════════════════════════
echo "━━━ STREAMING MFB (streaming_metrics) ━━━"

query "mfb: full scan COUNT" \
    "SELECT COUNT(*) AS total_rows FROM streaming_metrics" \
    "1" ""

query "mfb: _epoch values" \
    "SELECT _epoch, COUNT(*) AS cnt FROM streaming_metrics GROUP BY _epoch ORDER BY _epoch" \
    "$NUM_EPOCHS" "$NUM_EPOCHS"

query "mfb: _epoch = 5" \
    "SELECT _epoch, device_name, throughput FROM streaming_metrics WHERE _epoch = 5 LIMIT 5" \
    "1" "5"

query "mfb: _epoch BETWEEN 2 AND 7" \
    "SELECT COUNT(*) AS cnt FROM streaming_metrics WHERE _epoch BETWEEN 2 AND 7" \
    "1" ""

query "mfb: _epoch_start >= ts (epoch 5+)" \
    "SELECT COUNT(*) AS cnt FROM streaming_metrics WHERE _epoch_start >= CAST($EPOCH5_TS AS TIMESTAMP)" \
    "1" ""

query "mfb: virtual cols SELECT" \
    "SELECT _epoch, _epoch_start, _epoch_end, device_name FROM streaming_metrics WHERE _epoch = 0 LIMIT 3" \
    "1" "3"

query "mfb: category GROUP BY with epoch" \
    "SELECT category, COUNT(*) AS cnt FROM streaming_metrics WHERE _epoch = 3 GROUP BY category ORDER BY cnt DESC" \
    "1" ""

# ═══════════════════════════════════════════════════════════════
# 2. streaming_tracks (GFB) — 20 features × 10 epochs = 200 rows
# ═══════════════════════════════════════════════════════════════
echo "━━━ STREAMING GFB (streaming_tracks) ━━━"

query "gfb: full scan COUNT" \
    "SELECT COUNT(*) AS total_rows FROM streaming_tracks" \
    "1" ""

query "gfb: _epoch values" \
    "SELECT _epoch, COUNT(*) AS cnt FROM streaming_tracks GROUP BY _epoch ORDER BY _epoch" \
    "$NUM_EPOCHS" "$NUM_EPOCHS"

query "gfb: _epoch = 3" \
    "SELECT _epoch, longitude, latitude, speed, label FROM streaming_tracks WHERE _epoch = 3 LIMIT 5" \
    "1" "5"

query "gfb: _epoch BETWEEN 0 AND 4" \
    "SELECT COUNT(*) AS cnt FROM streaming_tracks WHERE _epoch BETWEEN 0 AND 4" \
    "1" ""

query "gfb: _epoch_start filter" \
    "SELECT COUNT(*) AS cnt FROM streaming_tracks WHERE _epoch_start >= CAST($EPOCH2_TS AS TIMESTAMP)" \
    "1" ""

query "gfb: label GROUP BY with epoch" \
    "SELECT label, AVG(speed) AS avg_speed FROM streaming_tracks WHERE _epoch = 0 GROUP BY label ORDER BY avg_speed DESC LIMIT 5" \
    "1" "5"

# ═══════════════════════════════════════════════════════════════
# 3. streaming_hexes (H3F) — 50 cells × 10 epochs = 500 rows
# ═══════════════════════════════════════════════════════════════
echo "━━━ STREAMING H3F (streaming_hexes) ━━━"

query "h3f: full scan COUNT" \
    "SELECT COUNT(*) AS total_rows FROM streaming_hexes" \
    "1" ""

query "h3f: _epoch values" \
    "SELECT _epoch, COUNT(*) AS cnt FROM streaming_hexes GROUP BY _epoch ORDER BY _epoch" \
    "$NUM_EPOCHS" "$NUM_EPOCHS"

query "h3f: _epoch = 9" \
    "SELECT _epoch, h3_cell_id, demand, revenue FROM streaming_hexes WHERE _epoch = 9 LIMIT 5" \
    "1" "5"

query "h3f: _epoch BETWEEN 3 AND 6" \
    "SELECT COUNT(*) AS cnt FROM streaming_hexes WHERE _epoch BETWEEN 3 AND 6" \
    "1" ""

query "h3f: _epoch_start filter" \
    "SELECT COUNT(*) AS cnt FROM streaming_hexes WHERE _epoch_start >= CAST($EPOCH5_TS AS TIMESTAMP)" \
    "1" ""

query "h3f: category GROUP BY with epoch" \
    "SELECT category, SUM(demand) AS total_demand FROM streaming_hexes WHERE _epoch BETWEEN 0 AND 2 GROUP BY category ORDER BY total_demand DESC" \
    "1" ""

# ═══════════════════════════════════════════════════════════════
# CROSS-FORMAT: Virtual column correctness
# ═══════════════════════════════════════════════════════════════
echo "━━━ CROSS-FORMAT VIRTUAL COLUMN VALIDATION ━━━"

query "cross: mfb epoch timestamps" \
    "SELECT DISTINCT _epoch, _epoch_start, _epoch_end FROM streaming_metrics ORDER BY _epoch LIMIT 3" \
    "3" "3"

query "cross: gfb epoch timestamps" \
    "SELECT DISTINCT _epoch, _epoch_start, _epoch_end FROM streaming_tracks ORDER BY _epoch LIMIT 3" \
    "3" "3"

query "cross: h3f epoch timestamps" \
    "SELECT DISTINCT _epoch, _epoch_start, _epoch_end FROM streaming_hexes ORDER BY _epoch LIMIT 3" \
    "3" "3"

# ═══════════════════════════════════════════════════════════════
# SUMMARY
# ═══════════════════════════════════════════════════════════════

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║                     SUMMARY TABLE                           ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""
echo "| Test | Status | Latency | Rows |"
echo "|------|--------|---------|------|"
echo -e "$RESULTS"
echo ""
echo "Total: $PASS passed, $FAIL failed out of $((PASS+FAIL)) tests."

if [ "$FAIL" -gt 0 ]; then
    exit 1
fi
