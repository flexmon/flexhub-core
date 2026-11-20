#!/usr/bin/env node
/**
 * build-grid.mjs — the HawkEye heat layer's cells: every H3 level-12 cell in the
 * scenario area (cell edge ≈ 10.8 m, area ≈ 307 m²), with their mesh, as a flex H3F
 * dataset Globe Trotter loads as the heat layer's `grid:`.
 *
 *   GLOBE_TROTTER_DIR=../../globe-trotter node scripts/hawkeye/build-grid.mjs
 *   (make hawkeye-grid)
 *
 * The area is the coastal strip polygon in hawkeye/area.json (written by
 * build-scenario.py; ≈ 50 km², ≈ 150k cells at level 12); output goes to
 * data/flexout/hawkeye_grid/ (generated, not committed), beside the heat dataset
 * whose manifest names it (`grid: ../hawkeye_grid/heat_grid.manifest.json`). Uses Globe Trotter's data SDK and
 * h3-js from GLOBE_TROTTER_DIR, so it needs that checkout and Node.js 18+.
 * Options: --resolution N (default 12), --out DIR.
 *
 * The dataset carries one placeholder temporal column (`grid`, one epoch): the H3F
 * sharded layout the viewer's grid loader reads. Only the cells and mesh are used.
 */
import { createRequire } from 'node:module';
import { readFileSync, mkdirSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const demo = resolve(here, '../..');
const arg = (name, dflt) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : dflt;
};
const RES = Number(arg('resolution', 12));
const OUT = resolve(demo, arg('out', 'data/flexout/hawkeye_grid'));
const GT = resolve(demo, process.env.GLOBE_TROTTER_DIR || '../../globe-trotter');

const require = createRequire(resolve(GT, 'package.json'));
const { polygonToCells, cellToLatLng, cellToBoundary, getHexagonEdgeLengthAvg } = require('h3-js');
const sdk = await import(pathToFileURL(resolve(GT, 'lib/packages/data-sdk/src/index.js')).href);

const area = JSON.parse(readFileSync(resolve(demo, 'hawkeye/area.json'), 'utf8'));
if (!area.polygon) throw new Error('hawkeye/area.json has no polygon: run build-scenario.py first');
const ring = area.polygon; // [lat, lon], closed

console.log(`HawkEye grid: H3 level ${RES} (edge ≈ ${getHexagonEdgeLengthAvg(RES, 'm').toFixed(2)} m) over ${area.name}`);
const t0 = performance.now();
const cells = polygonToCells(ring, RES);
console.log(`  ${cells.length.toLocaleString()} cells (${((performance.now() - t0) / 1000).toFixed(1)}s)`);

const enc = new sdk.H3FlexEncoder({ epochCount: 1, epochInterval: 1 });
enc.setCells(cells, cells.map((c) => cellToLatLng(c)));
// Placeholder temporal column: the viewer's H3F loader reads a sharded dataset.
enc.setTemporalData('grid', new Float32Array(cells.length), 1);
mkdirSync(OUT, { recursive: true });
await enc.encode({
  output: OUT,
  baseName: 'heat_grid',
  cellToBoundary,
  sharding: { epochsPerShard: 1 },
  manifest: {
    about: `HawkEye heat-layer grid: H3 level ${RES} over ${area.name}`,
    credits: 'Area from the HawkEye scenario (data © OpenStreetMap contributors)',
  },
});
console.log(`Wrote ${OUT} in ${((performance.now() - t0) / 1000).toFixed(1)}s`);
