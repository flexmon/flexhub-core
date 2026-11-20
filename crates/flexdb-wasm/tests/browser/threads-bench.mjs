// Phase 3 acceptance benchmark: main-thread frame gaps during long queries, and shard
// decode throughput vs decode workers — single-thread engine (pkg/) vs FlexWorkerEngine
// (pkg-threads/). Uses the sample data in ../../www/data (globe-trotter `npm run generate`).
//
//   cd tests/browser && npm run bench:threads        (ONLY=query: skip the decode runs)
//   V4_DATA=<dir of SHD4 shards> ONLY=decode-v4 …     (SHD3 vs SHD4 decode; see flex-format shd4_convert)
//
// Each scenario runs in a fresh tab so engines never share a process's memory.

import { existsSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import puppeteer from 'puppeteer-core';
import { serveIsolated } from './isolated-server.mjs';

const crate = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const data = join(crate, 'www/data/mobile-demand-sim');
if (!existsSync(data)) {
  console.error('www/data/mobile-demand-sim not found — see build.sh (FLEX_DATA)');
  process.exit(2);
}

const PAGE = `<!doctype html><script type="module">
import { FlexWorkerEngine } from '/pkg-threads/flexdb-client.js';
import init, { FlexEngine } from '/pkg/flexdb_wasm.js';
const p = Object.fromEntries(new URLSearchParams(location.search));
const DATA = '/' + (p.dir || 'data') + '/';
const SETS = { aircraft: 'aircraft_tracks.manifest.json', demand: 'demand_metrics.manifest.json', revenue: 'airline_revenue.manifest.json' };

// Main-thread responsiveness: gaps between animation frames.
function frameMonitor() {
  const gaps = [];
  let last = performance.now(), on = true;
  const tick = (t) => { gaps.push(t - last); last = t; if (on) requestAnimationFrame(tick); };
  requestAnimationFrame(tick);
  return () => { on = false; const s = [...gaps].sort((a, b) => a - b);
    return { frames: gaps.length, maxGapMs: Math.round(s.at(-1) ?? 0), p99GapMs: Math.round(s[Math.floor(s.length * 0.99)] ?? 0), over50ms: gaps.filter((g) => g > 50).length }; };
}

async function fetchSet(set, n) {
  const manifestText = await (await fetch(DATA + SETS[set])).text();
  const m = JSON.parse(manifestText);
  const base = new Uint8Array(await (await fetch(DATA + m.base)).arrayBuffer());
  const shards = [];
  for (const s of m.shards.slice(0, n)) shards.push({ s, bytes: new Uint8Array(await (await fetch(DATA + s.file)).arrayBuffer()) });
  return { manifestText, base, shards };
}

async function engineFor(kind, decoders) {
  if (kind === 'threads') return FlexWorkerEngine.create({ decoders });
  await init();
  return new FlexEngine();
}

async function load(e, kind, name, set) {
  await e.openDataset(name, set.manifestText, set.base);
  if (kind === 'threads') {
    const rows = await Promise.all(set.shards.map(({ s, bytes }) => e.loadShard(name, { bytes: bytes.slice() }, s.epochs[0], s.epochCount)));
    return rows.reduce((a, b) => a + b, 0);
  }
  let rows = 0;
  for (const { s, bytes } of set.shards) rows += e.addShard(name, bytes, s.epochs[0]);
  return rows;
}

const QUERIES = [
  ['GROUP BY dictionary (3.6M rows)', 'SELECT airline, SUM(revenue_usd) AS r FROM revenue GROUP BY airline ORDER BY r DESC LIMIT 10'],
  ['window: top 3 per epoch', 'WITH per AS (SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue GROUP BY _epoch, airline) SELECT _epoch, airline, r FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY _epoch ORDER BY r DESC) AS rn FROM per) WHERE rn <= 3 ORDER BY _epoch, rn'],
  ['CTE join across datasets', 'WITH d AS (SELECT airline, AVG(demand_mbps) AS a FROM aircraft WHERE demand_mbps > 0 GROUP BY airline), r AS (SELECT airline, SUM(revenue_usd) AS s FROM revenue GROUP BY airline) SELECT d.airline, d.a, r.s FROM d JOIN r ON d.airline = r.airline ORDER BY r.s DESC LIMIT 10'],
  ['row-level hash join', 'SELECT COUNT(*) AS n FROM aircraft a JOIN revenue r ON a._entity_id = r._entity_id AND a._epoch = r._epoch WHERE a._epoch BETWEEN 0 AND 9 AND r._epoch BETWEEN 0 AND 9'],
];

try {
  const e = await engineFor(p.engine, Number(p.decoders || 1));
  if (p.scenario === 'decode') {
    const set = await fetchSet(p.set, Number(p.n));
    const stop = frameMonitor();
    const t = performance.now();
    const rows = await load(e, p.engine, p.set, set);
    const ms = performance.now() - t;
    await new Promise((r) => setTimeout(r, 100));
    const mb = set.shards.reduce((a, x) => a + x.bytes.byteLength, 0) / 1e6;
    window.__result = { ms: Math.round(ms), rows, shards: set.shards.length, compressedMB: Math.round(mb), ...stop() };
  } else {
    await load(e, p.engine, 'revenue', await fetchSet('revenue', 1));
    await load(e, p.engine, 'aircraft', await fetchSet('aircraft', 1));
    const stop = frameMonitor();
    const queries = {};
    for (const [label, sql] of QUERIES) {
      const times = [];
      for (let i = 0; i < 4; i++) {
        const t = performance.now();
        await e.query(sql);
        times.push(performance.now() - t);
        await new Promise((r) => setTimeout(r, 30)); // let frames through between runs
      }
      queries[label] = Math.round(times.slice(1).sort((a, b) => a - b)[1]);
    }
    window.__result = { queries, ...stop() };
  }
  if (e.terminate) e.terminate();
} catch (err) {
  window.__result = { error: String(err?.stack || err) };
}
</script>`;

const server = await serveIsolated(
  { '/pkg/': join(crate, 'pkg'), '/pkg-threads/': join(crate, 'pkg-threads'), '/data/': data, ...(process.env.V4_DATA ? { '/data-v4/': process.env.V4_DATA } : {}) },
  { '/bench.html': PAGE },
);
const browser = await puppeteer.launch({
  executablePath: process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  headless: 'new',
  args: ['--no-sandbox'],
  protocolTimeout: 600000,
});
async function run(params) {
  const page = await browser.newPage();
  page.on('pageerror', (err) => console.error('[pageerror]', err.message));
  await page.goto(`${server.url}/bench.html?${new URLSearchParams(params)}`);
  await page.waitForFunction(() => window.__result, { timeout: 600000, polling: 500 });
  const r = await page.evaluate(() => window.__result);
  await page.close();
  return r;
}

const results = { queries: {}, decode: [] };
try {
  if (process.env.ONLY === 'decode-v4') {
    for (const [set, n] of [['aircraft', 12], ['demand', 4]]) {
      for (const dir of ['data', 'data-v4']) {
        const fmt = dir === 'data' ? 'SHD3' : 'SHD4';
        results.decode.push({ set, format: fmt, engine: 'single', ...(await run({ scenario: 'decode', engine: 'single', set, n, dir })) });
        results.decode.push({ set, format: fmt, engine: 'threads×4', ...(await run({ scenario: 'decode', engine: 'threads', decoders: 4, set, n, dir })) });
      }
    }
    console.log(JSON.stringify(results, null, 1));
    await browser.close();
    server.close();
    process.exit(0);
  }
  for (const engine of ['single', 'threads']) results.queries[engine] = await run({ scenario: 'query', engine, decoders: 1 });
  for (const [set, n] of process.env.ONLY === 'query' ? [] : [['aircraft', 12], ['demand', 4]]) {
    results.decode.push({ set, engine: 'single', ...(await run({ scenario: 'decode', engine: 'single', set, n })) });
    for (const decoders of [1, 2, 4]) results.decode.push({ set, engine: `threads×${decoders}`, ...(await run({ scenario: 'decode', engine: 'threads', decoders, set, n })) });
  }
} finally {
  await browser.close();
  server.close();
}
console.log(JSON.stringify(results, null, 1));
