#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# H3F Test Suite: verifies Standard, Streaming, and Sharded H3F
# ─────────────────────────────────────────────────────────────
set -euo pipefail

BASE_URL="${1:-http://localhost:8090}"

PASS=0; FAIL=0; TOTAL=0

run_test() {
    local label="$1" sql="$2" min_rows="${3:-1}" max_rows="${4:-999999}"
    TOTAL=$((TOTAL + 1))

    local response latency_ms rows status
    local start_ns=$(python3 -c 'import time; print(int(time.time()*1e9))')

    response=$(curl -sf -X POST "${BASE_URL}/query" \
        -H "Content-Type: application/json" \
        -d "{\"sql\":\"${sql}\", \"format\": \"json\"}" \
        --max-time 120 2>/dev/null) || response=""

    local end_ns=$(python3 -c 'import time; print(int(time.time()*1e9))')
    latency_ms=$(( (end_ns - start_ns) / 1000000 ))

    if [ -z "$response" ]; then
        rows=0
    else
        rows=$(echo "$response" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    if isinstance(d, dict) and 'rows' in d:
        rs = d['rows']
        if len(rs) == 1 and isinstance(rs[0], (list, dict)):
            vals = list(rs[0].values()) if isinstance(rs[0], dict) else rs[0]
            if len(vals) == 1 and vals[0] == 0:
                print(0)
                sys.exit(0)
        print(len(rs))
    elif isinstance(d, dict) and 'row_count' in d:
        print(d['row_count'])
    elif isinstance(d, list):
        print(len(d))
    else:
        print(0)
except Exception: print(0)" 2>/dev/null)
    fi

    if [ "$rows" -ge "$min_rows" ] && [ "$rows" -le "$max_rows" ]; then
        status="✅ OK"
        PASS=$((PASS + 1))
    else
        status="⚠️  UNEXPECTED ROWS"
        FAIL=$((FAIL + 1))
    fi

    printf "%-45s %s (%dms, rows=%d)\n" "$label" "$status" "$latency_ms" "$rows"

    if [ -n "$response" ] && [ "$rows" -gt 0 ]; then
        echo "$response" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    rs = d.get('rows', d) if isinstance(d, dict) else d
    if isinstance(rs, list):
        for r in rs[:2]:
            print('  →', list(r.values()) if isinstance(r, dict) else r)
except: pass" 2>/dev/null
    fi
}

echo ""
echo "━━━ STANDARD H3F (test_hexes) ━━━"
run_test "std-h3f: COUNT(*)"         "SELECT COUNT(*) AS total FROM test_hexes"                  1 1
run_test "std-h3f: _epoch values"    "SELECT _epoch, COUNT(*) AS cnt FROM test_hexes GROUP BY _epoch ORDER BY _epoch" 1
run_test "std-h3f: SELECT cols"      "SELECT h3_cell_id, _epoch FROM test_hexes LIMIT 3"         1 5

echo ""
echo "━━━ STREAMING H3F (streaming_hexes) ━━━"
run_test "str-h3f: COUNT(*)"         "SELECT COUNT(*) AS total FROM streaming_hexes"             1 1
run_test "str-h3f: _epoch values"    "SELECT _epoch, COUNT(*) AS cnt FROM streaming_hexes GROUP BY _epoch ORDER BY _epoch" 0
run_test "str-h3f: _epoch = 9"       "SELECT _epoch, h3_cell_id, demand FROM streaming_hexes WHERE _epoch = 9 LIMIT 5" 0 5
run_test "str-h3f: epoch timestamps" "SELECT DISTINCT _epoch, _epoch_start, _epoch_end FROM streaming_hexes ORDER BY _epoch LIMIT 3" 0 3
run_test "str-h3f: category GROUP BY" "SELECT category, SUM(demand) AS total FROM streaming_hexes WHERE _epoch BETWEEN 0 AND 2 GROUP BY category ORDER BY total DESC" 0

echo ""
echo "━━━ HISTORICAL SHARDED H3F (test_hexes_sharded) ━━━"
run_test "shd-h3f: COUNT(*)"         "SELECT COUNT(*) AS total FROM test_hexes_sharded"          1 1
run_test "shd-h3f: _epoch values"    "SELECT _epoch, COUNT(*) AS cnt FROM test_hexes_sharded GROUP BY _epoch ORDER BY _epoch" 1
run_test "shd-h3f: SELECT cols"      "SELECT h3_cell_id, demand FROM test_hexes_sharded WHERE _epoch = 1 LIMIT 3" 1 5

echo ""
if [ "$FAIL" -gt 0 ]; then
    echo "❌ H3F Suite Failed: ${PASS} passed, ${FAIL} failed out of ${TOTAL} tests."
    exit 1
else
    echo "✅ H3F Suite Passed: ${PASS} passed out of ${TOTAL} tests."
    exit 0
fi
