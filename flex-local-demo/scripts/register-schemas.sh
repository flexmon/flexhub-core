#!/usr/bin/env bash
# Register every topic's Avro value schema with the Schema Registry (idempotent).
#
# FlexStream fetches the latest "<topic>-value" schema at startup and fails if
# the subject does not exist, so registering all four up front removes any
# start-order dependency between the producer and the jobs downstream of it.
# Re-registering an identical schema returns the existing id; nothing changes.
#
#   register-schemas.sh hawkeye   registers the HawkEye topics' schemas instead
#   (the HawkEye producer also registers them when it starts).
#   register-schemas.sh skywatch  registers the Skywatch topics' schemas (likewise).
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; [[ -f .env ]] && . ./.env; set +a
SR="${SCHEMA_REGISTRY_HOST_URL:-http://localhost:${HOST_SR_PORT:-18081}}"

register() {  # register <topic> <schema-file>
  local topic="$1" file="$2" body resp
  body=$(python3 -c 'import json,sys; print(json.dumps({"schema": open(sys.argv[1]).read(), "schemaType": "AVRO"}))' "$file")
  if ! resp=$(curl -sS -f -X POST "${SR}/subjects/${topic}-value/versions" \
                -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d "$body"); then
    echo "✗ ${topic}-value: registration failed (is Redpanda up? make up)" >&2
    return 1
  fi
  echo "✓ ${topic}-value  ← ${file}  ${resp}"
}

if [[ "${1:-}" == "skywatch" ]]; then
  register "${SKYWATCH_TOPIC_DETECTIONS:-skywatch.sensor.detections}" schemas/skywatch_detection.avsc
  register "${SKYWATCH_TOPIC_HEALTH:-skywatch.sensor.health}"         schemas/skywatch_sensor_health.avsc
  register "${SKYWATCH_TOPIC_TRUTH:-skywatch.truth.threats}"          schemas/skywatch_truth_threat.avsc
  register "${SKYWATCH_TOPIC_TRACKS:-skywatch.tracks}"                schemas/skywatch_track.avsc
  register "${SKYWATCH_TOPIC_CONTACTS:-skywatch.contacts}"            schemas/skywatch_contact.avsc
  exit 0
fi

if [[ "${1:-}" == "hawkeye" ]]; then
  register "${HAWKEYE_TOPIC_TELEMETRY:-hawkeye.drone.telemetry}" schemas/hawkeye_drone_telemetry.avsc
  register "${HAWKEYE_TOPIC_READINGS:-hawkeye.thermal.readings}" schemas/hawkeye_thermal_reading.avsc
  register "${HAWKEYE_TOPIC_TRUTH:-hawkeye.truth.targets}"       schemas/hawkeye_truth_target.avsc
  register "${HAWKEYE_TOPIC_FIXES:-hawkeye.thermal.fixes}"       schemas/hawkeye_thermal_fix.avsc
  exit 0
fi

register "${TOPIC:-iot.telemetry}"              schemas/iot_telemetry.avsc
register "${TOPIC_L1:-iot.telemetry.l1}"        schemas/iot_l1.avsc
register "${TOPIC_L2:-iot.metrics.l2}"          schemas/iot_metrics_l2.avsc
register "${TOPIC_DECISIONS:-iot.decisions}"    schemas/iot_decision.avsc

echo "── subjects ──"
curl -sS "${SR}/subjects"; echo
