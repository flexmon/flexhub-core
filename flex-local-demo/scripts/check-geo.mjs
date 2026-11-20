// Headless Globe Trotter check (make check-geo).
//
// Drives Globe Trotter's own StreamingGFBLoader and decodeGFB against the
// gfb-streaming dataset FlexStream writes (l1_iot: geometry = sensor position),
// served over HTTP exactly as the browser would fetch it: manifest ->
// filePattern -> newest shard -> decode. Asserts on what the globe would render:
// entity count, epochs, geometry type, positions over the storm's region,
// altitudes in the sensors' bands, plausible motion between epochs, and
// dictionary-decoded categories. Needs fresh shards (the loader probes only the
// last few minutes), so run it while the producer is live.
//
// Runs in node:20 (fetch, Blob, DecompressionStream) with the Globe Trotter
// checkout mounted at /gt and data/flexout at /data.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { StreamingGFBLoader } from '/gt/lib/packages/core/src/layers/loaders/StreamingGFBLoader.js';
import { decodeGFB } from '/gt/lib/packages/core/src/layers/GFBDecoder.js';

const ROOT = '/data';
const server = http.createServer((req, res) => {
  const p = path.join(ROOT, decodeURIComponent(req.url.split('?')[0]));
  fs.readFile(p, (err, buf) => {
    if (err) { res.writeHead(404); return res.end(); }
    res.writeHead(200, { 'Content-Type': p.endsWith('.json') ? 'application/json' : 'application/octet-stream' });
    res.end(buf);
  });
});
await new Promise((r) => server.listen(8765, r));

let failures = 0;
const check = (cond, msg) => { console.log(`  ${cond ? '✓' : '✗'} ${msg}`); if (!cond) failures++; };

for (const [name, expectAlt, catCol] of [['l1_iot', true, 'sensor_model']]) {
  const file = name;   // pipeline name = dataset name = manifest/shard file prefix
  console.log(`=== ${name} ===`);
  // 1. The loader path GT uses for a gfb-streaming layer.
  const loader = new StreamingGFBLoader(`http://localhost:8765/${name}/${file}.manifest.json`, { ttlSeconds: 600 });
  await loader.load();
  const live = loader.manifest.live;
  const expectEpochs = live.shardEpochs || 1;
  const expectWindow = live.shardInterval || live.epochInterval;
  check(loader._shardWindowDuration === expectWindow && loader._shardEpochInterval === live.epochInterval,
        `loader grains: ${loader._shardWindowDuration}s files of ${loader._shardEpochInterval}s epochs ` +
        `(manifest shardInterval=${live.shardInterval}, epochInterval=${live.epochInterval}, shardEpochs=${live.shardEpochs})`);
  loader.stop?.(); clearInterval?.(loader._pollTimer); clearTimeout?.(loader._pollTimer);
  const ring = loader._ring || [];
  check(ring.length > 0, `loader bootstrapped ${ring.length} shard(s) from manifest filePattern`);
  const s = ring[ring.length - 1];
  if (!s) continue;
  check(s.featureCount > 0 && s.epochCount === expectEpochs,
        `newest shard w=${s.windowStart}: ${s.featureCount} entities, ${s.epochCount} epoch(s) (expected ${expectEpochs})`);
  check(s.windowStart % expectWindow === 0, `shard start aligned to ${expectWindow}s`);
  check(Array.isArray(s.entityIds) || ArrayBuffer.isView(s.entityIds)
          ? s.entityIds.length >= s.featureCount : false,
        `entity ids resolved (${s.entityIds ? s.entityIds.length : 0} for ${s.featureCount} entities)`);
  
  // 2. Decode the same shard directly to inspect raw positions and columns.
  // The shard's file name from the manifest's pattern (.shd4 or .shd3).
  const shardFile = live.filePattern.replace('{window_start}', String(s.windowStart));
  const buf = fs.readFileSync(path.join(ROOT, name, shardFile));
  const ab = (buf[0] === 0x1f && buf[1] === 0x8b)
    ? await new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer()
    : buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
  const d = await decodeGFB(ab, loader.manifest);
  const g = d.geometry || {};
  check(g.type === 'temporal_point', `decoded geometry type = ${g.type}, floatsPerPos = ${g.floatsPerPos}, hasAltitude = ${g.hasAltitude}`);
  check(!!g.hasAltitude === expectAlt, `altitude ${expectAlt ? 'present' : 'absent'} as configured`);
  // Packed RGBA32F: per epoch, texSize² texels of (lon, lat, alt, pad).
  const pos = d.geometry.packedPositions;
  const stride = (pos._texelsPerEpoch || d.geometry.featureCount) * 4;
  const fc = d.geometry.featureCount, ec = d.geometry.epochCount;
  const at = (e, i) => [pos[e * stride + i * 4], pos[e * stride + i * 4 + 1], pos[e * stride + i * 4 + 2]];
  let inBox = 0, altOk = 0, n = fc * ec;
  for (let e = 0; e < ec; e++) {
    for (let i = 0; i < fc; i++) {
      const [lon, lat, alt] = at(e, i);
      if (lon > -160 && lon < -80 && lat > 5 && lat < 25) inBox++;   // El Salvador to Hawaii
      // Parked at a launch site (0 ft), or flying in a model's band (1,000–20,000 ft).
      if (!expectAlt || alt === 0 || (alt > 900 && alt < 20100)) altOk++;
    }
  }
  check(inBox === n, `${inBox}/${n} positions inside the El Salvador–Hawaii box (all ${ec} epochs)`);
  if (expectAlt) check(altOk === n, `${altOk}/${n} altitudes on the ground (0 ft) or in the 1,000–20,000 ft bands`);
  if (ec > 1) {
    // Sensors parked at a launch site do not move. Airborne sensors fly at up
    // to ~6 km/s in simulation time (the storm itself moves ~2 km/s, and
    // stations circle it). Every step within a shard must be continuous: no
    // jumps between epochs.
    const dt = live.epochInterval;
    const hi = 8 * dt;                                        // km per epoch
    const km = (a, b) => Math.hypot((b[1] - a[1]) * 111.32, (b[0] - a[0]) * 111.32 * Math.cos(a[1] * Math.PI / 180));
    let steps = 0, plausible = 0, moving = 0, maxKm = 0;
    for (let i = 0; i < fc; i++) {
      for (let e = 1; e < ec; e++) {
        const dkm = km(at(e - 1, i), at(e, i));
        steps++; maxKm = Math.max(maxKm, dkm);
        if (dkm < hi) plausible++;
        if (dkm > 0.01) moving++;
      }
    }
    check(plausible === steps, `${plausible}/${steps} epoch-to-epoch steps are continuous (max ${maxKm.toFixed(1)} km per ${dt}s; bound ${hi} km)`);
    check(moving > 0, `${moving}/${steps} steps airborne and moving`);
  }
  const dict = d.dictionaries?.[catCol];
  const idx = d.staticColumns?.[catCol];
  check(!!dict && !!idx, `${catCol} decodes via dictionary: ${dict ? JSON.stringify(dict.slice(0, 4)) : 'MISSING'}`);
  const temporal = Object.keys(d.temporalColumns || {});
  check(['sea_level_pressure_hpa', 'wind_speed_ms'].every((c) => temporal.includes(c))
          && !temporal.some((c) => /^(lat|lng|lon|alt)/.test(c)),
        `measurements are columns; the position is only the geometry (temporal: ${temporal.join(', ')})`);
  const [lon0, lat0, alt0] = at(0, 0);
  console.log(`  sample entity 0, epoch 0: lon=${lon0.toFixed(4)} lat=${lat0.toFixed(4)} alt=${alt0.toFixed(0)}`);
}
server.close();
console.log(failures === 0 ? 'PASS' : `FAIL (${failures})`);
process.exit(failures === 0 ? 0 : 1);
