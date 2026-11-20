#!/usr/bin/env bash
# Download the latest N windows of a gfb-streaming table for the bench's streaming
# section (data/streaming/: manifest, window files, index.json). Needs gcloud access.
#
#   ./fetch-streaming-sample.sh [gs://bucket/data/<table>/<table>.manifest.json] [N]
#
# Default: the last 60 one-minute windows of l2-srm-modem-supply-1min from the prod
# bucket (the files FlexDB serves as capacity_supply_silver.l2_srm_modem_supply_1min).
set -euo pipefail
cd "$(dirname "$0")"
MANIFEST=${1:-gs://globe-trotter-prod/data/l2-srm-modem-supply-1min/l2-srm-modem-supply-1min.manifest.json}
N=${2:-60}
DIR=${MANIFEST%/*}
OUT=data/streaming
rm -rf "$OUT" && mkdir -p "$OUT"
gcloud storage cp "$MANIFEST" "$OUT/manifest.json" >/dev/null
PATTERN=$(python3 -c "import json; print(json.load(open('$OUT/manifest.json'))['live']['filePattern'])")
PREFIX=${PATTERN%%\{window_start\}*}
SUFFIX=${PATTERN##*\{window_start\}}
# Live windows only (not merged/late tiers): <prefix><digits><suffix>, newest last.
FILES=$(gcloud storage ls "$DIR/$PREFIX*$SUFFIX" | grep -E "/${PREFIX##*/}[0-9]+${SUFFIX//./\\.}$" | sort | tail -n "$N")
# shellcheck disable=SC2086
gcloud storage cp $FILES "$OUT/" >/dev/null
python3 - "$OUT" "$PREFIX" "$SUFFIX" <<'PY'
import json, os, re, sys
out, prefix, suffix = sys.argv[1:]
name = re.compile(re.escape(os.path.basename(prefix)) + r"(\d+)" + re.escape(suffix) + "$")
wins = sorted(int(m.group(1)) for f in os.listdir(out) if (m := name.match(f)))
files = {w: os.path.basename(prefix) + str(w) + suffix for w in wins}
json.dump({"manifest": "manifest.json", "windows": [{"windowStart": w, "file": files[w]} for w in wins]}, open(f"{out}/index.json", "w"), indent=1)
print(f"{len(wins)} windows, {sum(os.path.getsize(f'{out}/{f}') for f in files.values()) / 1e6:.1f} MB in {out}/")
PY
