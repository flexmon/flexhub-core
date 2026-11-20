#!/usr/bin/env bash
# Create the demo Kafka topics inside the running Redpanda container (idempotent).
#   TOPIC            raw telemetry (producer → L1)
#   TOPIC_L1         L1 loopback   (L1 → L2, geo jobs)
#   TOPIC_L2         L2 loopback   (L2 → decision engine)
#   TOPIC_DECISIONS  decisions     (decision engine → audit / FlexDB)
# The three downstream topics get a bounded retention so the broker disk stays small.
#
#   create-topic.sh hawkeye   creates the HawkEye topics instead (HAWKEYE-PLAN.md):
#   drone telemetry, thermal readings, ground truth — an hour's retention each.
#   create-topic.sh skywatch  creates the Skywatch topics (SKYWATCH-PLAN.md):
#   detections, sensor health, ground truth, and the fusion's tracks and
#   contacts — an hour's retention each.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; [[ -f .env ]] && . ./.env; set +a
TOPIC="${TOPIC:-iot.telemetry}"
TOPIC_L1="${TOPIC_L1:-iot.telemetry.l1}"
TOPIC_L2="${TOPIC_L2:-iot.metrics.l2}"
TOPIC_DECISIONS="${TOPIC_DECISIONS:-iot.decisions}"
PARTITIONS="${TOPIC_PARTITIONS:-4}"
RETENTION_MS="${LOOPBACK_RETENTION_MS:-7200000}"

create() {  # create <topic> [rpk topic-config args...]
  local t="$1"; shift
  if docker compose exec -T redpanda rpk topic create "$t" \
       --partitions "$PARTITIONS" --replicas 1 "$@" >/dev/null 2>&1; then
    echo "✓ created topic $t ($PARTITIONS partitions)"
  else
    echo "• topic $t already exists (ok)"
  fi
}

if [[ "${1:-}" == "skywatch" ]]; then
  for t in "${SKYWATCH_TOPIC_DETECTIONS:-skywatch.sensor.detections}" \
           "${SKYWATCH_TOPIC_HEALTH:-skywatch.sensor.health}" \
           "${SKYWATCH_TOPIC_TRUTH:-skywatch.truth.threats}" \
           "${SKYWATCH_TOPIC_TRACKS:-skywatch.tracks}" \
           "${SKYWATCH_TOPIC_CONTACTS:-skywatch.contacts}"; do
    create "$t" --topic-config "retention.ms=${SKYWATCH_RETENTION_MS:-3600000}" \
                --topic-config "segment.bytes=67108864"
  done
  docker compose exec -T redpanda rpk topic list | grep -E '^(NAME|skywatch)'
  exit 0
fi

if [[ "${1:-}" == "hawkeye" ]]; then
  # Small segments: retention deletes whole segments, and ≈ 1 MB/s per topic
  # would otherwise take more than the retention to fill a default one.
  for t in "${HAWKEYE_TOPIC_TELEMETRY:-hawkeye.drone.telemetry}" \
           "${HAWKEYE_TOPIC_READINGS:-hawkeye.thermal.readings}" \
           "${HAWKEYE_TOPIC_TRUTH:-hawkeye.truth.targets}" \
           "${HAWKEYE_TOPIC_FIXES:-hawkeye.thermal.fixes}"; do
    create "$t" --topic-config "retention.ms=${HAWKEYE_RETENTION_MS:-3600000}" \
                --topic-config "segment.bytes=67108864"
  done
  docker compose exec -T redpanda rpk topic list | grep -E '^(NAME|hawkeye)'
  exit 0
fi

create "$TOPIC"
for t in "$TOPIC_L1" "$TOPIC_L2" "$TOPIC_DECISIONS"; do
  create "$t" --topic-config "retention.ms=${RETENTION_MS}"
done

echo "── topics ──"
docker compose exec -T redpanda rpk topic list
