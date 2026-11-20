// Headless-Chrome smoke test for the built package (../../pkg, from ./build.sh).
//
//   cd tests/browser && npm install && npm run smoke
//
// CHROME_PATH overrides the browser binary (default: Chrome's macOS location).
// Exits non-zero if any check fails.

import { execFileSync } from 'node:child_process';
import { createReadStream, existsSync, mkdtempSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { dirname, extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import puppeteer from 'puppeteer-core';

const crate = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const pkg = join(crate, 'pkg');
if (!existsSync(join(pkg, 'flexdb_wasm_bg.wasm'))) {
  console.error('pkg/ not built — run ./build.sh first');
  process.exit(2);
}

// Synthetic dataset, written by the same generator the native tests use.
const fixture = mkdtempSync(join(tmpdir(), 'flexdb-wasm-fixture-'));
const host = execFileSync('rustc', ['-vV'], { encoding: 'utf8' }).match(/host: (\S+)/)[1];
execFileSync('cargo', ['run', '-q', '--example', 'write_fixture', '--target', host, '--', fixture], { cwd: crate, stdio: 'inherit' });

const PAGE = `<!doctype html><script type="module">
import init, { FlexEngine, encodeShard } from '/pkg/flexdb_wasm.js';
const checks = [];
const check = (name, ok, detail = '') => checks.push({ name, ok: !!ok, detail: String(detail) });
try {
  const wasm = await init();
  const e = new FlexEngine();
  const q = (sql) => JSON.parse(e.queryJson(sql, 1000));
  check('engine boots and runs SQL', q('SELECT 1 + 1 AS two').data[0].two === 2);

  const manifest = await (await fetch('/fixture/manifest.json')).text();
  const bytes = async (f) => new Uint8Array(await (await fetch('/fixture/' + f)).arrayBuffer());
  e.createFlexTable('revenue', manifest, await bytes('base.shd3'));
  const rows = e.addShard('revenue', await bytes('shard-0.shd3'), 0);
  check('flex shards load', rows === 6000, rows);

  const v = q('SELECT revenue_usd, airline FROM revenue WHERE _epoch = 3 AND _entity_id = 1').data[0];
  check('values round-trip', v.revenue_usd === 3001 && v.airline === 'United', JSON.stringify(v));

  const ts = q('SELECT _epoch, SUM(revenue_usd) AS s FROM revenue GROUP BY _epoch ORDER BY _epoch').data;
  check('time-series GROUP BY', ts.length === 6 && ts[2].s === 2000 * 1000 + 499500, JSON.stringify(ts[2]));
  check('run aggregation planned', e.explain('SELECT _epoch_start, SUM(revenue_usd) FROM revenue GROUP BY _epoch_start').includes('RunAggregateExec'));
  check('epoch pruning', e.explain("SELECT SUM(revenue_usd) FROM revenue WHERE _epoch >= 4").includes('FlexScanExec: epochs=2,'));

  const u = q("SELECT st_point_in_bbox(40.0, -74.0, 24, -125, 50, -66) AS inside").data[0];
  check('FlexDB UDFs registered', u.inside === true);

  const empty = e.queryJson('SELECT airline, revenue_usd FROM revenue WHERE revenue_usd < 0', 10);
  check('empty result keeps its columns', JSON.parse(empty).columns.join() === 'airline,revenue_usd', empty.slice(0, 120));

  const used = JSON.parse(e.columnsUsed("SELECT airline, SUM(revenue_usd) FROM revenue r WHERE _epoch > 2 AND tail_id IN (SELECT tail_id FROM revenue WHERE airline = 'United') GROUP BY airline"));
  check('columnsUsed: aliases and subqueries', used.revenue.join() === '_epoch,airline,revenue_usd,tail_id', JSON.stringify(used));
  const cte = JSON.parse(e.columnsUsed('WITH c AS (SELECT airline, SUM(revenue_usd) AS r, MAX(_epoch) AS m FROM revenue GROUP BY airline) SELECT airline FROM c'));
  check('columnsUsed: CTE columns the result drops still count', cte.revenue.join() === '_epoch,airline,revenue_usd', JSON.stringify(cte));

  const ipc = e.query('SELECT airline, SUM(revenue_usd) AS r FROM revenue GROUP BY airline');
  const n = e.registerArrowIpc('result', ipc);
  check('Arrow IPC round-trip', n === 4 && q('SELECT COUNT(*) AS c FROM result').data[0].c === 4, n);

  // Arrow datasets: query results held in the store (budget, stats, live append/trim).
  const fetched = (where = '') => e.query('SELECT _epoch AS __epoch, airline, revenue_usd FROM revenue ' + where);
  const stored = e.openArrowDataset('fetched.view', fetched(), true);
  const ast = JSON.parse(e.stats()).datasets['fetched.view'];
  check('openArrowDataset: in the store and queryable under a qualified name',
    stored === 6000 && ast.kind === 'arrow' && ast.bytes > 0 && ast.retain === 1 && q('SELECT COUNT(*) AS c FROM fetched.view WHERE __epoch >= 3').data[0].c === 3000,
    JSON.stringify(ast));
  const trimmed = e.trimArrow('fetched.view', '__epoch', 2, 5);
  const appended = e.appendArrow('fetched.view', fetched('WHERE _epoch = 5'));
  const slid = q('SELECT COUNT(*) AS c, MIN(__epoch) AS lo, MAX(__epoch) AS hi FROM fetched.view').data[0];
  check('trimArrow + appendArrow slide the window', trimmed === 3000 && appended === 1000 && slid.c === 4000 && slid.lo === 2 && slid.hi === 5, JSON.stringify(slid));
  const placed = (sql, pred) => JSON.parse(e.filterPlacement(sql, pred)).local;
  const byAirline = 'SELECT airline, SUM(revenue_usd) AS s FROM revenue GROUP BY airline';
  check('filterPlacement: GROUP BY key local, aggregate not', placed(byAirline, "airline = 'United'") === true && placed(byAirline, 's > 1') === false);
  e.closeDataset('fetched.view');
  const closed = (() => { try { q('SELECT COUNT(*) AS c FROM fetched.view'); return 'no error'; } catch (x) { return String(x.message || x); } })();
  check('closeDataset frees an Arrow dataset', !JSON.parse(e.stats()).datasets['fetched.view'] && closed !== 'no error', closed);

  // SHD4 (Arrow buffers, LZ4/ZSTD): same answers as SHD3.
  e.openDataset('revenue4', manifest, await bytes('base.shd4'));
  e.addShard('revenue4', await bytes('shard-0.shd4'), 0);
  const same = ['SELECT _epoch, airline, SUM(revenue_usd) AS s, MIN(tail_id) AS t FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline'];
  const v3 = q(same[0]).data, v4 = q(same[0].replace('FROM revenue', 'FROM revenue4')).data;
  check('SHD4 files answer like SHD3', JSON.stringify(v3) === JSON.stringify(v4) && v4.length === 24, v4.length);
  e.closeDataset('revenue4');

  const view = e.temporalF32View('revenue', 'revenue_usd', 5);
  check('zero-copy column view', view.buffer === wasm.memory.buffer && view.length === 1000 && view[7] === 5007, view[7]);

  // ── Store ──
  // A column JS fetched and decompressed itself, handed over as raw bytes.
  e.openDataset('cols', manifest, await bytes('base.shd3'));
  const raw = new Float32Array(2 * 1000).map((_, k) => (k % 1000) + 1000 * (10 + Math.floor(k / 1000)));
  e.addColumn('cols', 10, 2, 'revenue_usd', new Uint8Array(raw.buffer));
  const r = e.viewRange('cols', 'revenue_usd', 10, 2);
  check('addColumn + viewRange', r instanceof Float32Array && r.length === 2000 && r[1001] === 11001 && r.buffer === wasm.memory.buffer, r[1001]);
  check('SQL over addColumn data', q("SELECT SUM(revenue_usd) AS s FROM cols WHERE _epoch = 11").data[0].s === 11000 * 1000 + 499500);

  const tail = e.view('cols', 'tail_id');
  const codes = e.view('cols', 'airline');
  const dict = e.dictionary('cols', 'airline');
  check('static views + dictionary', tail instanceof Uint32Array && tail[5] === 10005 && dict[codes[1]] === 'United', tail[5] + ' ' + dict[codes[1]]);

  const err = (() => { try { e.view('cols', 'revenue_usd', 30); return 'no error'; } catch (x) { return String(x.message || x); } })();
  check('views of non-resident epochs fail clearly', /not resident/.test(err), err);

  // Budget: only the retained shard survives a squeeze.
  e.retainShard('cols', 10);
  e.setBudget(1);
  const st = JSON.parse(e.stats());
  check('retained shard survives budget squeeze', e.isResident('cols', 10, 'revenue_usd') && !e.isResident('revenue', 0) && st.evictions >= 1, JSON.stringify({ evictions: st.evictions }));
  e.releaseShard('cols', 10);
  check('released shard is evicted when over budget', !e.isResident('cols', 10));
  e.setBudget(2 ** 31);

  // reserve(): memory grows once up front; later loads fit inside it.
  const before = e.generation();
  e.reserve(64 * 1024 * 1024);
  const reserved = e.generation();
  for (let i = 0; i < 20; i++) e.addColumn('cols', 100 + 2 * i, 2, 'revenue_usd', new Uint8Array(raw.buffer.slice(0)));
  check('reserve() prevents further growth', reserved === before + 1 && e.generation() === reserved, before + ' → ' + reserved + ' → ' + e.generation());

  // Streaming datasets: no base file; each window brings its own entities and
  // dictionaries. A qualified name registers under its schema, as FlexDB lists it.
  const sm = await (await fetch('/fixture/stream-manifest.json')).text();
  e.openDataset('supply_silver.srm', sm, new Uint8Array(0));
  const sr = e.addShard('supply_silver.srm', await bytes('stream-w100.shd3'), 100) + e.addShard('supply_silver.srm', await bytes('stream-w101.shd3'), 101);
  const per = q('SELECT _epoch, COUNT(*) AS n, MAX(_entity_id) AS m FROM supply_silver.srm GROUP BY _epoch ORDER BY _epoch').data;
  check('streaming shards: own entity counts, qualified name', sr === 65 && per.map((p) => p.n + '/' + p.m).join() === '40/39,25/24', JSON.stringify(per));
  const alaska = q("SELECT COUNT(*) AS n FROM supply_silver.srm WHERE airline = 'Alaska'").data[0].n;
  const dc = e.dictionaryCodes('supply_silver.srm', 'airline', 101, 1);
  check('streaming dictionaries are per shard', alaska === 7 && e.entityCount('supply_silver.srm', 101) === 25 && dc.codes instanceof Uint32Array && dc.values[dc.codes[0]] === 'Alaska' && dc.codes[4] === 0xffffffff, alaska + ' ' + JSON.stringify(dc.values));
  const reopened = e.ensureDataset('supply_silver.srm', sm, new Uint8Array(0));
  check('ensureDataset leaves an open dataset alone', reopened === false && e.isResident('supply_silver.srm', 100), reopened);
  const lon = e.view('supply_silver.srm', 'longitude', 101);
  check('streaming position views', lon instanceof Float32Array && lon.length === 25 && lon[10] === -115, lon[10]);
  e.closeDataset('supply_silver.srm');

  // Multi-epoch streaming files (6 epochs each), every format: each window loads at
  // firstEpoch = window index × 6 and brings its own entities in its own order
  // (tests/common/fixture.rs: 5 entities, then 4; entity 3's sample at epoch 8 is null).
  // (No backticks in this page: it is itself a template literal.)
  const W0 = 1791504000 / 60, F0 = W0 * 6;
  const keySql = {
    gfb: (k) => "tail = 'ent-" + k + "'",
    mfb: (k) => "tail = 'ent-" + k + "'",
    h3f: (k) => 'h3_cell_id = ' + (0x852834000000000n + BigInt(k)),
    dgf: (k) => '_dg_cell_id = ' + (1000 + k),
  };
  for (const f of ['gfb', 'h3f', 'dgf', 'mfb']) {
    const name = 'multi_' + f;
    e.openDataset(name, await (await fetch('/fixture/multi-' + f + '-manifest.json')).text(), new Uint8Array(0));
    const added = [e.addShard(name, await bytes('multi-' + f + '-w0.shd4'), F0), e.addShard(name, await bytes('multi-' + f + '-w1.shd4'), F0 + 6)];
    const per = q('SELECT _epoch, COUNT(*) AS n, COUNT(value) AS v, CAST(MIN(_epoch_start) AS BIGINT) AS t FROM ' + name + ' GROUP BY _epoch ORDER BY _epoch').data;
    const ok = added.join() === '30,24' && per.length === 12 && per.every((p, i) => p._epoch === F0 + i && p.n === (i < 6 ? 5 : 4) && p.v === p.n - (i === 8 ? 1 : 0) && p.t === 1791504000 + 10 * i);
    check('multi-epoch ' + f + ': per-epoch rows, nulls, _epoch_start', ok, JSON.stringify({ added, per: per.slice(6, 9) }));
    const val = (k, rel) => q('SELECT value FROM ' + name + ' WHERE ' + keySql[f](k) + ' AND _epoch = ' + (F0 + rel)).data.map((r) => r.value);
    const got = [val(3, 4), val(3, 7), val(3, 8), val(4, 7), val(5, 11)];
    check('multi-epoch ' + f + ': values by entity key across files', JSON.stringify(got) === '[[304],[307],[null],[],[511]]', JSON.stringify(got));
    e.closeDataset(name);
  }

  // encodeShard with per-column validity: nulls survive the store and SQL.
  const enc = encodeShard([
    { name: 'value', type: 'float32', data: new Float32Array([1, 2, 999, 4, 5, 999]), validity: new Uint8Array([1, 1, 0, 1, 1, 0]) },
    { name: 'band', type: 'dict_string', data: new Uint16Array([0, 1, 0, 1, 7, 0]), dictionary: ['Ka', 'Ku'], validity: new Uint8Array([1, 0, 1, 1, 1, 1]) },
  ], 2, 3);
  e.openDataset('enc', JSON.stringify({ format: 'mfb-streaming', live: { epochInterval: 10, shardEpochs: 2 }, columns: [{ name: 'value', type: 'float32', temporal: true }, { name: 'band', type: 'dict_string', temporal: true }] }), new Uint8Array(0));
  e.addShard('enc', enc, 0);
  const nn = q('SELECT COUNT(*) AS n, COUNT(value) AS v, SUM(value) AS s, COUNT(band) AS b FROM enc').data[0];
  check('encodeShard validity: nulls round-trip', nn.n === 6 && nn.v === 4 && nn.s === 12 && nn.b === 4, JSON.stringify(nn));
  const gaps = e.viewRange('enc', 'value', 0, 2);
  check('float nulls read as NaN in views', [...gaps].map((x) => (Number.isNaN(x) ? 'NaN' : x)).join() === '1,2,NaN,4,5,NaN', [...gaps].join());
  const badValidity = (() => { try { encodeShard([{ name: 'v', type: 'float32', data: new Float32Array(3), validity: new Uint8Array(2) }], 1, 3); return 'no error'; } catch (x) { return String(x.message || x); } })();
  check('encodeShard validity length is checked', /validity has 2 bytes/.test(badValidity), badValidity);
  e.closeDataset('enc');

  // Defaults split the 4 GiB address space: 3.25 GiB data, 512 MiB query memory.
  const d = JSON.parse(new FlexEngine().stats());
  check('default data budget + query memory', d.budget === 13 * 2 ** 28 && d.queryMemory.limit === 512 * 2 ** 20, d.budget + ' / ' + d.queryMemory.limit);

  // A query over the memory cap errors; the engine (and its data) survive.
  const small = new FlexEngine(undefined, 16 * 1024);
  small.createFlexTable('revenue', manifest, await bytes('base.shd3'));
  small.addShard('revenue', await bytes('shard-0.shd3'), 0);
  const capErr = (() => { try { small.queryJson('SELECT * FROM revenue ORDER BY revenue_usd DESC', 10); return 'no error'; } catch (x) { return String(x.message || x); } })();
  const after = JSON.parse(small.queryJson('SELECT COUNT(*) AS c FROM revenue', 1)).data[0].c;
  check('query over memory cap errors, engine survives', /Resources exhausted/.test(capErr) && after === 6000, capErr.slice(0, 120));

  // reserve() past the wasm32 limit stops short instead of aborting the module.
  const got = e.reserve(8 * 2 ** 30);
  const mem = JSON.parse(e.stats()).memoryBytes;
  check('reserve() stops at the 4 GiB limit', got > 0 && got < 4 * 2 ** 30 && mem <= 4 * 2 ** 30 && q('SELECT 1 AS one').data[0].one === 1, (got / 2 ** 30).toFixed(2) + ' GiB reserved, memory ' + (mem / 2 ** 30).toFixed(2) + ' GiB');
} catch (err) {
  check('no exceptions', false, err?.stack || err);
}
window.__smoke = checks;
</script>`;

const TYPES = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.json': 'application/json' };
const server = createServer((req, res) => {
  const url = new URL(req.url, 'http://x').pathname;
  if (url === '/smoke.html') return res.writeHead(200, { 'Content-Type': 'text/html' }).end(PAGE);
  const [root, rel] = url.startsWith('/pkg/') ? [pkg, url.slice(5)] : url.startsWith('/fixture/') ? [fixture, url.slice(9)] : [];
  const file = root && resolve(root, rel);
  if (!file || !file.startsWith(root) || !existsSync(file) || !statSync(file).isFile()) return res.writeHead(404).end();
  res.writeHead(200, { 'Content-Type': TYPES[extname(file)] || 'application/octet-stream' });
  createReadStream(file).pipe(res);
});
await new Promise((r) => server.listen(0, '127.0.0.1', r));

const browser = await puppeteer.launch({
  executablePath: process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  headless: 'new',
  args: ['--no-sandbox'],
});
let checks = [];
try {
  const page = await browser.newPage();
  page.on('pageerror', (err) => console.error('[pageerror]', err.message));
  await page.goto(`http://127.0.0.1:${server.address().port}/smoke.html`);
  await page.waitForFunction(() => window.__smoke, { timeout: 60000 });
  checks = await page.evaluate(() => window.__smoke);
} finally {
  await browser.close();
  server.close();
}

for (const c of checks) console.log(`${c.ok ? 'PASS' : 'FAIL'}  ${c.name}${c.ok ? '' : `  — ${c.detail}`}`);
const failed = checks.filter((c) => !c.ok).length;
console.log(failed ? `\n${failed} check(s) failed` : `\nall ${checks.length} checks passed`);
process.exit(failed ? 1 : 0);
