#!/usr/bin/env bash
# Assemble ui/site/ — the static files FlexDB serves next to its API
# (FLEXDB_UI_DIR=/srv/ui): the FlexDB query UI, the Globe Trotter single-file
# SPA and the one globe texture it loads.
#
#   ui/site/index.html           landing page (from ui/index.html)
#   ui/site/flexdb-query.html    FlexDB query UI (from crates/flexdb/tools)
#   ui/site/globe-trotter.html   Globe Trotter SPA, copied from dist/ (prebuilt)
#   ui/site/textures/            the January Blue Marble image (~22 MB, committed)
#   ui/site/shards/              mount point for data/flexout (the shard files)
#
# One prebuilt SPA, committed as dist/globe-trotter.html, serves every globe:
# the make targets generate the hurricane (globe.yaml), HawkEye (hawkeye.yaml)
# and Skywatch (skywatch.yaml) configs from the data and open the SPA with
# ?globeconf=. No Globe Trotter checkout, Node or network is needed at demo time
# — the way Globe Trotter is deployed in practice: one self-contained HTML file
# beside a pre-downloaded texture. The SPA carries no API keys; with
# GOOGLE_MAPS_API_KEY in .env.local the generated configs add Google satellite
# imagery. `make spa` rebuilds dist/globe-trotter.html from a checkout.
set -euo pipefail
cd "$(dirname "$0")/.."

SITE=ui/site
# Must match basemap.texture (january) in the globe config generators.
TEXTURE=world.200401.3x21600x10800_january.jpg
# shards/ is the mount point for data/flexout (docker-compose.yml): Globe
# Trotter fetches the manifest and shard files (.shd4) from it as static files.
mkdir -p "$SITE/textures" "$SITE/shards"

cp ui/index.html "$SITE/"
cp ../crates/flexdb/tools/flexdb-query.html "$SITE/"
cp dist/globe-trotter.html "$SITE/"
if [[ ! -s "$SITE/textures/$TEXTURE" ]]; then
  echo "✗ Blue Marble texture missing: $SITE/textures/$TEXTURE (the globe falls back to a procedural texture)" >&2
fi
echo "✓ ui/site ready (Globe Trotter SPA from dist/, built from $(cat dist/globe-trotter.version))"
