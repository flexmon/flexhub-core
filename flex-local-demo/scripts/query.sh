#!/usr/bin/env bash
# Query the running local FlexDB instance using curl.
#
# Usage:
#   ./scripts/query.sh "SELECT storm_band, MIN(sea_level_pressure_hpa) FROM l1_iot GROUP BY storm_band"
#   ./scripts/query.sh --tables
#   ./scripts/query.sh --health

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Resolve host port from .env if present, otherwise default to 18090
HOST_PORT="18090"
if [[ -f "${DEMO_DIR}/.env" ]]; then
  PORT_FROM_ENV=$(grep -E '^HOST_FLEXDB_PORT=' "${DEMO_DIR}/.env" | cut -d '=' -f2 | tr -d ' "[:space:]' || true)
  if [[ -n "${PORT_FROM_ENV}" ]]; then
    HOST_PORT="${PORT_FROM_ENV}"
  fi
fi

ENDPOINT="${FLEXDB_ENDPOINT:-http://localhost:${HOST_PORT}}"

if [[ $# -eq 0 ]]; then
  echo "Usage:"
  echo "  $0 \"<SQL query>\""
  echo "  $0 --tables"
  echo "  $0 --health"
  echo ""
  echo "Example:"
  echo "  $0 \"SELECT storm_band, MIN(sea_level_pressure_hpa) AS pressure_min FROM l1_iot GROUP BY storm_band ORDER BY pressure_min\""
  exit 1
fi

case "$1" in
  --health)
    curl -sS "${ENDPOINT}/health" | { which jq >/dev/null && jq . || python3 -m json.tool 2>/dev/null || cat; }
    echo ""
    ;;
  --tables)
    curl -sS "${ENDPOINT}/tables" | { which jq >/dev/null && jq . || python3 -m json.tool 2>/dev/null || cat; }
    echo ""
    ;;
  *)
    SQL="$1"
    # Safely format JSON with Python if available, or fallback
    if which python3 >/dev/null 2>&1; then
      JSON_PAYLOAD=$(printf '%s' "${SQL}" | python3 -c 'import json,sys; print(json.dumps({"sql": sys.stdin.read(), "format": "json"}))')
    else
      # Escape quotes and backslashes for basic bash JSON
      ESCAPED_SQL=$(printf '%s' "${SQL}" | sed 's/\\/\\\\/g; s/"/\\"/g')
      JSON_PAYLOAD="{\"sql\":\"${ESCAPED_SQL}\",\"format\":\"json\"}"
    fi

    echo "Querying ${ENDPOINT}/query ..."
    RESPONSE=$(curl -sS -X POST "${ENDPOINT}/query" \
      -H 'Content-Type: application/json' \
      -H 'Accept: application/json' \
      -d "${JSON_PAYLOAD}")

    if which jq >/dev/null 2>&1; then
      echo "${RESPONSE}" | jq .
    elif which python3 >/dev/null 2>&1; then
      echo "${RESPONSE}" | python3 -m json.tool
    else
      echo "${RESPONSE}"
    fi
    ;;
esac
