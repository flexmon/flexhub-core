#!/usr/bin/env bash
# Small health-gating helper used by the Makefile and demo automation.
#
#   wait-for.sh health <service> [timeout_secs]   # wait for compose healthcheck
#   wait-for.sh http   <url>     [timeout_secs]   # wait for HTTP 2xx/3xx/4xx
#   wait-for.sh file   <path>    [timeout_secs]   # wait for a file/glob to appear
set -euo pipefail

MODE="${1:?usage: wait-for.sh <health|http|file> <target> [timeout]}"
TARGET="${2:?missing target}"
TIMEOUT="${3:-120}"
COMPOSE="docker compose"
deadline=$(( $(date +%s) + TIMEOUT ))

case "$MODE" in
  health)
    while : ; do
      status="$($COMPOSE ps --format '{{.Health}}' "$TARGET" 2>/dev/null | head -1 || true)"
      [[ "$status" == "healthy" ]] && { echo "✓ $TARGET healthy"; exit 0; }
      (( $(date +%s) >= deadline )) && { echo "✗ timeout waiting for $TARGET (last: ${status:-none})"; $COMPOSE logs --tail=30 "$TARGET" || true; exit 1; }
      sleep 3
    done ;;
  http)
    while : ; do
      code="$(curl -s -o /dev/null -w '%{http_code}' "$TARGET" 2>/dev/null || echo 000)"
      [[ "$code" =~ ^[23] ]] && { echo "✓ $TARGET ($code)"; exit 0; }
      (( $(date +%s) >= deadline )) && { echo "✗ timeout waiting for $TARGET (last: $code)"; exit 1; }
      sleep 3
    done ;;
  file)
    while : ; do
      compgen -G "$TARGET" >/dev/null 2>&1 && { echo "✓ found $TARGET"; exit 0; }
      (( $(date +%s) >= deadline )) && { echo "✗ timeout waiting for file $TARGET"; exit 1; }
      sleep 3
    done ;;
  *) echo "unknown mode: $MODE"; exit 2 ;;
esac
