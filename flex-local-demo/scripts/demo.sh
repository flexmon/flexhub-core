#!/usr/bin/env bash
# One-command flex ecosystem demo: preflight -> images -> Redpanda -> producer ->
# flexstream -> flexdb -> sample query + pyflex (l1_iot). Idempotent; safe to re-run.
set -euo pipefail
cd "$(dirname "$0")/.."                       # flex-local-demo/
set -a; [ -f .env ] && . ./.env; set +a

# Prefer `docker compose` (v2 plugin); fall back to `docker-compose` (v1 / standalone).
if docker compose version >/dev/null 2>&1; then
  C="docker compose"
elif docker-compose version >/dev/null 2>&1; then
  C="docker-compose"
else
  printf '\033[31m✗\033[0m Docker Compose not found — run: make preflight\n' >&2; exit 1
fi

step() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }

step "Preflight (reuse any running Docker daemon)"
./scripts/preflight.sh

step "Images"
PREFIX="${IMAGE_PREFIX:-}"; TAG="${IMAGE_TAG:-latest}"
imgs="${PREFIX}flexstream:${TAG} ${PREFIX}flexdb:${TAG} ${PREFIX}flex-demo-producer:${TAG} ${PREFIX}flex-demo-pyflex:${TAG}"
if [ -n "${PREFIX}" ]; then
  echo "pulling ${PREFIX}*:${TAG} ..."
  $C --profile tools pull || {
    echo "✗ pull failed. If these repos are private:  docker login $(echo "$PREFIX" | cut -d/ -f1)"; exit 1; }
elif docker image inspect $imgs >/dev/null 2>&1; then
  echo "✓ local images present (run 'make build-images' to rebuild)"
else
  echo "building images locally (first run is slow; later runs use cache) ..."
  ./scripts/build-images.sh
fi

step "Redpanda (Kafka + Schema Registry)"
$C up -d redpanda
./scripts/wait-for.sh health redpanda 180
./scripts/create-topic.sh
./scripts/register-schemas.sh

step "Producer (hurricane sensor swarm: sensor position + storm measurements)"
$C up -d producer
./scripts/wait-for.sh http "http://localhost:${HOST_SR_PORT}/subjects/${TOPIC}-value/versions/latest" 90

# FlexStream runs as UID 65532 (nonroot); ensure it can write output shards.
mkdir -p data/flexout && chmod o+w data/flexout

step "flexstream L1 (l1_iot: flatten + stateful lag, one row per sensor per 10 s epoch, GFB)"
$C up -d flexstream-l1
echo "waiting for the first flex-format shard ..."
./scripts/wait-for.sh file "data/flexout/l1_iot/*.shd[34]" 180

step "flexdb (SQL over the flex-format shards, and the browser UIs)"
./scripts/build-ui.sh
$C up -d flexdb
./scripts/wait-for.sh http "http://localhost:${HOST_FLEXDB_PORT}/health" 90

step "Sample query — the swarm by mission state: sensors, lowest pressure, strongest wind, last 5 minutes (time-scoped)"
curl -sS -X POST "http://localhost:${HOST_FLEXDB_PORT}/query" \
  -H 'Content-Type: application/json' \
  -d "{\"sql\":\"SELECT mission_state, COUNT(DISTINCT sensor_id) AS sensors, ROUND(MIN(sea_level_pressure_hpa),1) AS pressure_min_hpa, ROUND(MAX(wind_speed_ms),1) AS wind_max_ms FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '5 minutes' AND mission_state IS NOT NULL GROUP BY mission_state ORDER BY mission_state\",\"format\":\"json\"}"
echo

step "pyflex — query the same data from Python (Arrow IPC via FlexDB)"
$C run --rm pyflex query_flexdb.py || true

cat <<EOF

$(printf '\033[1;32m✓ Demo is up.\033[0m')
  flexdb SQL      : http://localhost:${HOST_FLEXDB_PORT}    (try: make query SQL="SELECT ...")
  demo queries    : sql/demo_queries.sql
  Redpanda console: make console   -> http://localhost:${HOST_CONSOLE_PORT}
  L2 + checks     : make jobs   then, after ~5 min, make checks
  pyflex (local)  : make pyflex      (l1_iot read off disk, works now)
  pyflex (l2 agg) : make pyflex-l2  (l2_iot aggregated, after make jobs ~5 min)
  pyflex (flexdb) : make pyflex-db   (l1_iot via FlexDB Arrow IPC)
  cache stats     : make cache
  tear down       : make down      (keep data)  |  make clean  (wipe data)
EOF
