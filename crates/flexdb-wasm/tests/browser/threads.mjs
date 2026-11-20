// Headless-Chrome test for the threads build (../../pkg-threads, from ./build.sh --threads):
// FlexWorkerEngine — engine and shard decoding in workers on shared memory — must
// give the same answers as the single-thread engine (../../pkg), with views that
// are shared, not copied.
//
//   cd tests/browser && npm run threads
//
// Exits non-zero if any check fails.

import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import puppeteer from 'puppeteer-core';
import { serveIsolated } from './isolated-server.mjs';

const crate = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
for (const dir of ['pkg', 'pkg-threads']) {
  if (!existsSync(join(crate, dir, 'flexdb_wasm_bg.wasm'))) {
    console.error(`${dir}/ not built — run ./build.sh --threads first`);
    process.exit(2);
  }
}
const fixture = mkdtempSync(join(tmpdir(), 'flexdb-wasm-fixture-'));
const host = execFileSync('rustc', ['-vV'], { encoding: 'utf8' }).match(/host: (\S+)/)[1];
execFileSync('cargo', ['run', '-q', '--example', 'write_fixture', '--target', host, '--', fixture], { cwd: crate, stdio: 'inherit' });

const PAGE = `<!doctype html><script type="module">
import { FlexWorkerEngine } from '/pkg-threads/flexdb-client.js';
import init, { FlexEngine } from '/pkg/flexdb_wasm.js';
const checks = [];
const check = (name, ok, detail = '') => checks.push({ name, ok: !!ok, detail: String(detail) });
try {
  check('page is cross-origin isolated', crossOriginIsolated);
  const bytes = async (f) => new Uint8Array(await (await fetch('/fixture/' + f)).arrayBuffer());
  const manifest = await (await fetch('/fixture/manifest.json')).text();
  const base = await bytes('base.shd3');
  const shard = await bytes('shard-0.shd3');

  // Reference: the single-thread engine on the main thread.
  await init();
  const ref = new FlexEngine();
  ref.openDataset('revenue', manifest, base);
  ref.addShard('revenue', shard, 0, 0, 3);
  ref.addShard('revenue', shard, 0, 3, 3);

  const w = await FlexWorkerEngine.create({ decoders: 2 });
  check('memory is shared', w.memory.buffer instanceof SharedArrayBuffer);
  await w.openDataset('revenue', manifest, base);
  // Two windows of one shard decoded concurrently, in different workers.
  const rows = await Promise.all([
    w.loadShard('revenue', { bytes: shard.slice() }, 0, 3, { windowFrom: 0, windowCount: 3 }),
    w.loadShard('revenue', { url: '/fixture/shard-0.shd3' }, 0, 3, { windowFrom: 3, windowCount: 3 }),
  ]);
  check('concurrent shard loads (bytes and URL)', rows.join() === '3000,3000', rows);

  const SQL = [
    'SELECT _epoch, COUNT(*) AS n, SUM(revenue_usd) AS s FROM revenue GROUP BY _epoch ORDER BY _epoch',
    'SELECT airline, SUM(revenue_usd) AS s FROM revenue GROUP BY airline ORDER BY airline',
    "SELECT COUNT(*) AS n FROM revenue WHERE st_point_in_bbox(40.0, -74.0, 24, -125, 50, -66)",
  ];
  for (const sql of SQL) {
    const [a, b] = [await w.queryJson(sql, 100), ref.queryJson(sql, 100)];
    check('same result: ' + sql.slice(0, 48), a === b, a.slice(0, 120) + ' vs ' + b.slice(0, 120));
  }
  const ipc = await w.query(SQL[0]);
  check('Arrow IPC results arrive as private (transferred) bytes', ipc instanceof Uint8Array && !(ipc.buffer instanceof SharedArrayBuffer) && ipc.byteLength > 0);
  // Handing a result to the store transfers it (detached here), rather than copying it.
  const handed = await w.query(SQL[0]);
  const stored = await w.openArrowDataset('handed', handed, { retain: true });
  const st0 = JSON.parse(await w.call('stats')).datasets.handed;
  check('openArrowDataset transfers its bytes into the store', handed.byteLength === 0 && stored > 0 && st0.kind === 'arrow' && st0.retain === 1, JSON.stringify(st0));
  await w.closeDataset('handed');

  const view = await w.viewRange('revenue', 'revenue_usd', 0, 3);
  check('view is shared memory, not a copy', view instanceof Float32Array && view.buffer instanceof SharedArrayBuffer && view.length === 3000, view.constructor.name);
  check('view values', view[1001] === 1001 && view[2999] === 2999, view[1001] + ' ' + view[2999]);
  // Same bytes as the engine's memory: read through the shared memory at the view's offset.
  const direct = new Float32Array(w.memory.buffer, view.byteOffset, view.length);
  check('view reads the engine memory directly', direct[1001] === view[1001] && direct[2999] === view[2999] && view.buffer.byteLength >= view.byteOffset + view.byteLength);

  // A shard that fails to decode releases its reservation.
  const bad = await w.loadShard('revenue', { bytes: new Uint8Array([1, 2, 3]) }, 100, 6).then(() => 'loaded', (e) => e.message);
  const st = JSON.parse(await w.call('stats'));
  check('bad shard: error, reservation released', bad !== 'loaded' && st.pending === 0, bad.slice(0, 80) + ' pending=' + st.pending);
  check('engine still answers after a failed load', (await w.queryJson('SELECT COUNT(*) AS n FROM revenue', 1)).includes('6000'));

  // A second engine in the same worker (e.g. a planner) has its own tables.
  const planner = await w.engine('planner');
  await planner.call('openDataset', 'revenue', manifest, base);
  const used = JSON.parse(await planner.call('columnsUsed', 'SELECT airline, SUM(revenue_usd) FROM revenue GROUP BY airline'));
  check('second engine in the worker', used.revenue.join() === 'airline,revenue_usd' && (await w.queryJson('SELECT COUNT(*) AS n FROM revenue', 1)).includes('6000'), JSON.stringify(used));

  // Retained on adoption: survives a budget squeeze with no separate retain call.
  await w.openDataset('pinned', manifest, base);
  await w.loadShard('pinned', { bytes: shard.slice() }, 0, 6, { retain: true });
  await w.call('setBudget', 1);
  const pinned = await w.call('isResident', 'pinned', 0, 'revenue_usd');
  check('retain on adoption', pinned && !(await w.call('fitsShard', 'pinned', 6)), pinned);
  await w.call('closeDataset', 'pinned');
  await w.call('setBudget', 2 ** 31);
  check('fitsShard with room', await w.call('fitsShard', 'revenue', 6));

  // Budget: an ingest that can't fit is refused before decoding (nothing allocated).
  await w.call('setBudget', 1);
  const refused = await w.loadShard('revenue', { bytes: shard.slice() }, 200, 6).then(() => 'loaded', (e) => e.message);
  check('over-budget load refused up front', /budget exhausted/.test(refused), refused.slice(0, 80));
  await w.call('setBudget', 2 ** 31);

  // Streaming windows through the decode pool, and (no decoders) in the engine worker.
  const sm = await (await fetch('/fixture/stream-manifest.json')).text();
  await w.openDataset('silver.srm', sm, new Uint8Array(0));
  const sRows = await Promise.all([
    w.loadShard('silver.srm', { url: '/fixture/stream-w100.shd3' }, 100, 1, { retain: true }),
    w.loadShard('silver.srm', { bytes: await bytes('stream-w101.shd3') }, 101, 1),
  ]);
  const sq = 'SELECT _epoch, COUNT(*) AS n, SUM(speed_mbps) AS s FROM silver.srm GROUP BY _epoch ORDER BY _epoch';
  const viaPool = await w.queryJson(sq, 10);
  const solo = await FlexWorkerEngine.create({ decoders: 0 });
  await solo.openDataset('silver.srm', sm, new Uint8Array(0));
  await solo.loadShard('silver.srm', { url: '/fixture/stream-w100.shd3' }, 100, 1, { retain: true });
  await solo.loadShard('silver.srm', { bytes: await bytes('stream-w101.shd3') }, 101, 1);
  const viaEngine = await solo.queryJson(sq, 10);
  const held = JSON.parse(await solo.call('stats')).datasets['silver.srm'].shards.map((x) => x.retain).join();
  check('streaming loads: pool and engine-worker decode agree', sRows.join() === '40,25' && viaPool === viaEngine && viaPool.includes('"n":25') && held === '1,0', viaPool.slice(0, 140) + ' retain=' + held);
  solo.terminate();
  w.terminate();
} catch (err) {
  check('no exceptions', false, err?.stack || err);
}
window.__checks = checks;
</script>`;

const server = await serveIsolated({ '/pkg/': join(crate, 'pkg'), '/pkg-threads/': join(crate, 'pkg-threads'), '/fixture/': fixture }, { '/threads.html': PAGE });
const browser = await puppeteer.launch({
  executablePath: process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  headless: 'new',
  args: ['--no-sandbox'],
});
let checks = [];
try {
  const page = await browser.newPage();
  page.on('pageerror', (err) => console.error('[pageerror]', err.message));
  page.on('console', (m) => m.type() === 'error' && console.error('[console]', m.text()));
  await page.goto(`${server.url}/threads.html`);
  await page.waitForFunction(() => window.__checks, { timeout: 120000 });
  checks = await page.evaluate(() => window.__checks);
} finally {
  await browser.close();
  server.close();
}

for (const c of checks) console.log(`${c.ok ? 'PASS' : 'FAIL'}  ${c.name}${c.ok ? '' : `  — ${c.detail}`}`);
const failed = checks.filter((c) => !c.ok).length;
console.log(failed ? `\n${failed} check(s) failed` : `\nall ${checks.length} checks passed`);
process.exit(failed ? 1 : 0);
