#!/bin/bash
# ─────────────────────────────────────────────────────────────────
# FlexDB Streaming Dataset Verification Script
# ─────────────────────────────────────────────────────────────────
# Tests all 4 streaming datasets with simple SELECT, COUNT(*),
# and GROUP BY queries.  Produces a markdown summary table.
#
# Usage:
#   ./tests/streaming_dataset_verification.sh [FLEXDB_URL]
#
# Default FLEXDB_URL: http://localhost:8090
# ─────────────────────────────────────────────────────────────────

FLEXDB_BASE="${1:-http://localhost:8090}"
FLEXDB="$FLEXDB_BASE/query"
RESULTS=""
PASS=0
FAIL=0

query() {
    local label="$1"
    local sql="$2"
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
    if isinstance(data, list):
        print(len(data))
    elif isinstance(data, dict) and 'rows' in data:
        print(len(data['rows']))
    else:
        print('?')
except:
    print('binary/ipc')
" 2>/dev/null)
        echo "STATUS: ✅ OK (${ELAPSED}ms, rows=$ROW_COUNT)"
        RESULTS+="| $label | ✅ OK | ${ELAPSED}ms | $ROW_COUNT |\n"
        ((PASS++))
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
echo "║  FlexDB Streaming Dataset Verification                      ║"
echo "║  $(date -u +%Y-%m-%dT%H:%M:%SZ)                                          ║"
echo "║  Target: $FLEXDB_BASE                                       ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""

# ─── Dataset 1: level1-metrics-stream-flq (MFB streaming) ───
query "metrics-flq: SELECT" \
    "SELECT realm, terminal_type, bytes_count FROM \\\"level1-metrics-stream-flq\\\" LIMIT 5"

query "metrics-flq: COUNT" \
    "SELECT COUNT(*) AS total_rows FROM \\\"level1-metrics-stream-flq\\\""

query "metrics-flq: GROUP BY" \
    "SELECT realm, COUNT(*) AS cnt FROM \\\"level1-metrics-stream-flq\\\" GROUP BY realm"

# ─── Dataset 2: level1-metrics-stream-rlq (MFB streaming) ───
query "metrics-rlq: SELECT" \
    "SELECT realm, terminal_type, bytes_count FROM \\\"level1-metrics-stream-rlq\\\" LIMIT 5"

query "metrics-rlq: COUNT" \
    "SELECT COUNT(*) AS total_rows FROM \\\"level1-metrics-stream-rlq\\\""

query "metrics-rlq: GROUP BY" \
    "SELECT realm, COUNT(*) AS cnt FROM \\\"level1-metrics-stream-rlq\\\" GROUP BY realm"

# ─── Dataset 3: level2-ipfix-usage-metrics-us (MFB streaming) ───
query "ipfix: SELECT" \
    "SELECT * FROM \\\"level2-ipfix-usage-metrics-us\\\" LIMIT 5"

query "ipfix: COUNT" \
    "SELECT COUNT(*) AS total_rows FROM \\\"level2-ipfix-usage-metrics-us\\\""

# ─── Dataset 4: level1-ndr-flight-tracks (GFB streaming) ───
query "ndr-tracks: SELECT" \
    "SELECT realm, longitude, latitude, altitude FROM \\\"level1-ndr-flight-tracks\\\" LIMIT 5"

query "ndr-tracks: COUNT" \
    "SELECT COUNT(*) AS total_rows FROM \\\"level1-ndr-flight-tracks\\\""

query "ndr-tracks: GROUP BY" \
    "SELECT realm, COUNT(*) AS cnt FROM \\\"level1-ndr-flight-tracks\\\" GROUP BY realm"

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
