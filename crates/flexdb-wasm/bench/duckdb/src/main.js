// flexdb-wasm vs DuckDB-WASM on the same flex files, same SQL, same browser tab.
//
// Engines compared (all single-threaded per query):
//   store         flexdb-wasm FlexEngine on the main thread; flex bytes → FlexStore dataset
//                 (decoded in wasm; the table scans store arrays, FlexDB's table shape)
//   store·worker  the same, in FlexWorkerEngine (threads build): engine in a worker, shards
//                 decoded by decode workers. What pages use when cross-origin isolated; like
//                 DuckDB, every query pays a worker round trip. Needs crossOriginIsolated.
//   no store      flexdb-wasm over a plain Arrow table (registerArrowIpc): the same Arrow
//                 table DuckDB A inserts. This is how dashboards hold FlexDB query results.
//   DuckDB A      flex bytes → JS decode (globe-trotter ShardV3Decoder) → Arrow → insertArrowTable
//   DuckDB B      Parquet of the same table → CREATE TABLE AS read_parquet (DuckDB's best case)
// Query timings include returning the result to the main thread as an Arrow table.
//
// The streaming section (data/streaming, see fetch-streaming-sample.sh) loads live
// gfb-streaming windows: self-contained files, each with its own entities and
// dictionaries — the store's streaming datasets.

import * as duckdb from '@duckdb/duckdb-wasm';
import * as arrow from 'apache-arrow';
import { createTypedArray, decodeShardV3, decompress } from '../../../../../../globe-trotter/lib/packages/data-sdk/src/decoders/ShardV3Decoder.js';

const DATA = '/www/data/mobile-demand-sim/';
const STREAM = '/bench/duckdb/data/streaming/';
const DUCK = '/bench/duckdb/node_modules/@duckdb/duckdb-wasm/dist/';
const DATASETS = [
  { name: 'revenue', manifest: 'airline_revenue.manifest.json' },
  { name: 'aircraft', manifest: 'aircraft_tracks.manifest.json' },
  { name: 'demand', manifest: 'demand_metrics.manifest.json', window: [0, 2] },
];
const ENGINES = ['store', 'worker', 'mem', 'duck'];

const results = { env: {}, fetch: {}, load: {}, queries: [], memory: {} };
window.__cmp = results;
const now = () => performance.now();
const $ = (id) => document.getElementById(id);
const f1 = (n) => (n == null ? '—' : Number(n).toLocaleString(undefined, { maximumFractionDigits: 1 }));
const mb = (b) => (b == null ? '—' : `${(b / 1e6).toFixed(1)} MB`);
function row(table, cells, cls = []) {
  const tr = document.createElement('tr');
  cells.forEach((c, i) => {
    const td = document.createElement('td');
    td.textContent = c;
    if (cls[i]) td.className = cls[i];
    tr.appendChild(td);
  });
  $(table).appendChild(tr);
}
const status = (s) => ($('status').textContent = s);
const gz = (b) => b[0] === 0x1f && b[1] === 0x8b;
async function gzipSize(buf) {
  const s = new Blob([buf]).stream().pipeThrough(new CompressionStream('gzip'));
  return (await new Response(s).arrayBuffer()).byteLength;
}
const bytes = async (url) => new Uint8Array(await (await fetch(url)).arrayBuffer());

// ── 0. Fetch the flex files once (shared by every engine) ────────────────────
status('fetching flex files…');
const files = {};
for (const d of DATASETS) {
  const t = now();
  const manifestText = await (await fetch(DATA + d.manifest)).text();
  const manifest = JSON.parse(manifestText);
  const base = await bytes(DATA + manifest.base);
  const shardMeta = manifest.shards[0];
  const shard = await bytes(DATA + shardMeta.file);
  files[d.name] = { manifestText, manifest, base, shard, shardMeta };
  results.fetch[d.name] = { ms: now() - t, bytes: base.byteLength + shard.byteLength };
}
let stream = null;
try {
  const index = await (await fetch(STREAM + 'index.json')).json();
  const manifestText = await (await fetch(STREAM + index.manifest)).text();
  const windows = [];
  for (const w of index.windows) windows.push({ ...w, bytes: await bytes(STREAM + w.file) });
  stream = { manifestText, manifest: JSON.parse(manifestText), windows };
  results.fetch.supply = { bytes: windows.reduce((s, w) => s + w.bytes.byteLength, 0) };
} catch {
  results.env.streaming = 'skipped: no data/streaming (run fetch-streaming-sample.sh)';
}
// FlexDB's epoch numbering for a streaming window: (start − startTimestamp) / interval.
const streamEpoch = (w) => {
  const m = stream.manifest;
  return Math.round((w - (m.startTimestamp ?? m.start_timestamp ?? 0)) / (m.epochInterval || m.live.epochInterval));
};

// ── 1. flexdb-wasm boot (single-thread build: store + no-store engines) ──────
status('flexdb-wasm: boot…');
let t = now();
const fx = await import('/pkg/flexdb_wasm.js');
const fxWasm = await (await fetch('/pkg/flexdb_wasm_bg.wasm')).arrayBuffer();
await fx.default({ module_or_path: fxWasm });
const engine = new fx.FlexEngine();
// ?dict=0: group dictionary columns the stock DataFusion way (A/B of DictionaryGroupRule).
const DICT_GROUPING = new URLSearchParams(location.search).get('dict') !== '0';
engine.setDictionaryGrouping?.(DICT_GROUPING); // absent in engines before the rule
results.env.flexdb = { bootMs: now() - t, wasmBytes: fxWasm.byteLength, wasmGzip: await gzipSize(fxWasm) };
const heap = () => engine.memoryBytes(); // one module, one heap: measured as deltas

// ── 2. store: flex bytes → FlexStore datasets ───────────────────────────────
status('store: load…');
let h0 = heap();
for (const d of DATASETS) {
  const f = files[d.name];
  t = now();
  engine.openDataset(d.name, f.manifestText, f.base);
  engine.addShard(d.name, f.shard, f.shardMeta.epochs[0], d.window?.[0], d.window?.[1]);
  results.load[d.name] = { storeMs: now() - t, rows: JSON.parse(engine.tables())[d.name].rows };
}
if (stream) {
  t = now();
  engine.openDataset('supply', stream.manifestText, new Uint8Array(0));
  for (const w of stream.windows) engine.addShard('supply', w.bytes, streamEpoch(w.windowStart));
  results.load.supply = { storeMs: now() - t, rows: JSON.parse(engine.tables()).supply.rows };
}
results.memory.store = { data: JSON.parse(engine.stats()).bytes, heapGrowth: heap() - h0 };
{
  const ds = JSON.parse(engine.stats()).datasets;
  for (const name of Object.keys(results.load)) {
    results.load[name].storeBytes = ds[name].bytes;
    results.load[name].storeColumns = arrow.tableFromIPC(engine.query(`SELECT * FROM ${name} LIMIT 0`)).schema.fields.length;
  }
}

// ── 3. store·worker: FlexWorkerEngine (threads build) ────────────────────────
let wk = null;
if (crossOriginIsolated) {
  status('store·worker: boot + load…');
  t = now();
  const { FlexWorkerEngine } = await import('/pkg-threads/flexdb-client.js');
  wk = await FlexWorkerEngine.create();
  await wk.call('setDictionaryGrouping', DICT_GROUPING).catch(() => {});
  results.env.worker = { bootMs: now() - t, decoders: wk._pool.length };
  // Copies: bytes are transferred to decode workers.
  for (const d of DATASETS) {
    const f = files[d.name];
    t = now();
    await wk.openDataset(d.name, f.manifestText, f.base.slice());
    const win = d.window ? { windowFrom: d.window[0], windowCount: d.window[1] } : {};
    await wk.loadShard(d.name, { bytes: f.shard.slice() }, f.shardMeta.epochs[0], d.window?.[1] ?? f.shardMeta.epochCount, win);
    results.load[d.name].workerMs = now() - t;
  }
  if (stream) {
    t = now();
    await wk.openDataset('supply', stream.manifestText, new Uint8Array(0));
    const epochs = stream.manifest.live?.shardEpochs || 1;
    await Promise.all(stream.windows.map((w) => wk.loadShard('supply', { bytes: w.bytes.slice() }, streamEpoch(w.windowStart), epochs)));
    results.load.supply.workerMs = now() - t;
  }
  const wst = JSON.parse(await wk.call('stats'));
  results.memory.worker = { data: wst.bytes };
  for (const name of Object.keys(results.load)) results.load[name].workerBytes = wst.datasets[name].bytes;
} else {
  results.env.worker = 'skipped: page not cross-origin isolated';
}

// ── 4. DuckDB-WASM boot ──────────────────────────────────────────────────────
status('DuckDB: boot…');
t = now();
const bundle = await duckdb.selectBundle({
  mvp: { mainModule: DUCK + 'duckdb-mvp.wasm', mainWorker: DUCK + 'duckdb-browser-mvp.worker.js' },
  eh: { mainModule: DUCK + 'duckdb-eh.wasm', mainWorker: DUCK + 'duckdb-browser-eh.worker.js' },
});
const worker = new Worker(bundle.mainWorker);
const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING), worker);
await db.instantiate(bundle.mainModule);
const conn = await db.connect();
const duckWasm = await (await fetch(bundle.mainModule)).arrayBuffer();
results.env.duckdb = {
  bootMs: now() - t,
  bundle: bundle.mainModule.split('/').pop(),
  version: (await conn.query('SELECT version() AS v')).toArray()[0].v,
  wasmBytes: duckWasm.byteLength,
  wasmGzip: await gzipSize(duckWasm),
};

// ── 5. Arrow tables (FlexDB table shape) for DuckDB A and no-store ───────────
function buildArrow(fmt, manifest, base, shard, window) {
  const N = shard.entityCount;
  const [w0, wc] = window ?? [0, shard.epochCount];
  // The decoder returns raw ArrayBuffers + a types map; wrap them as typed-array views.
  const col = (d, name) => createTypedArray(d.types.get(name), d.columns.get(name));
  const rows = N * wc;
  const repeat = (a) => {
    const out = new a.constructor(rows);
    for (let e = 0; e < wc; e++) out.set(a.subarray(0, N), e * N);
    return out;
  };
  const temporal = (name) => arrow.makeVector(col(shard, name).subarray(w0 * N, (w0 + wc) * N));
  const dict = (name) =>
    arrow.makeVector(
      arrow.makeData({
        type: new arrow.Dictionary(new arrow.Utf8(), new arrow.Uint32()),
        length: rows,
        nullCount: 0,
        data: repeat(col(base, name)),
        dictionary: arrow.vectorFromArray(base.dictionaries.get(name), new arrow.Utf8()),
      })
    );
  const cols = {};
  if (fmt === 'h3f') cols.h3_cell_id = arrow.makeVector(repeat(col(base, 'h3_cell_id')));
  else {
    const ids = new Uint32Array(rows);
    for (let i = 0; i < rows; i++) ids[i] = i % N;
    cols._entity_id = arrow.makeVector(ids);
  }
  if (fmt === 'gfb') for (const g of ['longitude', 'latitude', 'altitude']) cols[g] = temporal(g);
  for (const c of manifest.columns.filter((c) => !c.temporal && !(c.name in cols))) {
    cols[c.name] = base.dictionaries.has(c.name) ? dict(c.name) : arrow.makeVector(repeat(col(base, c.name)));
  }
  for (const c of manifest.columns.filter((c) => c.temporal && !(c.name in cols))) cols[c.name] = temporal(c.name);
  const epoch = new Uint32Array(rows);
  const startTs = new BigInt64Array(rows);
  const endTs = new BigInt64Array(rows);
  for (let e = 0; e < wc; e++) {
    const ge = (manifest.shards[0].epochs[0] ?? 0) + w0 + e;
    const s = BigInt(manifest.startTimestamp + ge * manifest.epochInterval);
    epoch.fill(ge, e * N, (e + 1) * N);
    startTs.fill(s, e * N, (e + 1) * N);
    endTs.fill(s + BigInt(manifest.epochInterval), e * N, (e + 1) * N);
  }
  cols._epoch = arrow.makeVector(epoch);
  cols._epoch_start = arrow.makeVector(arrow.makeData({ type: new arrow.TimestampSecond(), length: rows, nullCount: 0, data: startTs }));
  cols._epoch_end = arrow.makeVector(arrow.makeData({ type: new arrow.TimestampSecond(), length: rows, nullCount: 0, data: endTs }));
  return new arrow.Table(cols);
}

// Streaming windows → an Arrow table shaped like FlexDB's own result for the same
// rows: one record batch per window, dictionary columns as Dictionary<Uint16, Utf8>
// with each window's own dictionary (what a dashboard's no-store copy holds).
const STREAM_COLS = {
  modem_mac: 'dict',
  ndr_nspnairealm: 'dict',
  win_start: 'i64',
  ndr_satellite_id: 'i32',
  srm_fl_total_expected_speed_mbps: 'f64',
  srm_rl_total_expected_speed_mbps: 'f64',
  latitude: 'f32',
  longitude: 'f32',
};
async function buildStreamArrow() {
  const ARROW = { i64: new arrow.Int64(), i32: new arrow.Int32(), f64: new arrow.Float64(), f32: new arrow.Float32() };
  const TYPED = { i64: BigInt64Array, i32: Int32Array, f64: Float64Array, f32: Float32Array };
  // One Dictionary type (and id) per column, shared by every batch: later windows
  // replace the dictionary, as in an IPC stream.
  const types = { _entity_id: new arrow.Uint32() };
  let id = 0;
  for (const [name, kind] of Object.entries(STREAM_COLS)) {
    types[name] = kind === 'dict' ? new arrow.Dictionary(new arrow.Utf8(), new arrow.Uint16(), id++) : ARROW[kind];
  }
  types._epoch = new arrow.Uint32();
  types._epoch_start = new arrow.TimestampSecond();
  const schema = new arrow.Schema(Object.entries(types).map(([n, t]) => new arrow.Field(n, t, true)));
  const wanted = new Set(Object.keys(STREAM_COLS));
  const batches = [];
  for (const w of stream.windows) {
    const buf = gz(w.bytes) ? await decompress(w.bytes.buffer) : w.bytes.buffer.slice(w.bytes.byteOffset, w.bytes.byteOffset + w.bytes.byteLength);
    const d = await decodeShardV3(buf, wanted);
    const n = d.entityCount;
    const children = [arrow.makeData({ type: types._entity_id, length: n, data: Uint32Array.from({ length: n }, (_, i) => i) })];
    for (const [name, kind] of Object.entries(STREAM_COLS)) {
      const raw = createTypedArray(d.types.get(name), d.columns.get(name), n);
      if (kind === 'dict') {
        // SHD3 marks a null code as 0xFFFF: a validity bitmap instead.
        const keys = Uint16Array.from(raw, (k) => (k === 0xffff ? 0 : k));
        const valid = new Uint8Array(Math.ceil(n / 8));
        let nulls = 0;
        raw.forEach((k, i) => (k === 0xffff ? nulls++ : (valid[i >> 3] |= 1 << (i & 7))));
        const dictionary = arrow.vectorFromArray(d.dictionaries.get(name), new arrow.Utf8());
        children.push(arrow.makeData({ type: types[name], length: n, nullCount: nulls, nullBitmap: valid, data: keys, dictionary }));
      } else {
        const data = kind === 'i64' ? BigInt64Array.from(raw, (x) => BigInt(x)) : TYPED[kind].from(raw);
        children.push(arrow.makeData({ type: types[name], length: n, data }));
      }
    }
    children.push(arrow.makeData({ type: types._epoch, length: n, data: new Uint32Array(n).fill(streamEpoch(w.windowStart)) }));
    children.push(arrow.makeData({ type: types._epoch_start, length: n, data: new BigInt64Array(n).fill(BigInt(w.windowStart)) }));
    const struct = arrow.makeData({ type: new arrow.Struct(schema.fields), length: n, children });
    batches.push(new arrow.RecordBatch(schema, struct));
  }
  return new arrow.Table(schema, batches);
}

async function duckMemory() {
  try {
    return Number((await conn.query('SELECT SUM(memory_usage_bytes)::BIGINT AS b FROM duckdb_memory()')).toArray()[0].b);
  } catch {
    return null;
  }
}

const fmtOf = (m) => (m.format.startsWith('gfb') ? 'gfb' : m.format.startsWith('h3') ? 'h3f' : 'mfb');
const mem = new fx.FlexEngine(); // no-store engine: same module, plain Arrow tables
mem.setDictionaryGrouping?.(DICT_GROUPING);
results.env.dictionaryGrouping = DICT_GROUPING;
h0 = heap();
let memHeap = 0;
async function loadArrow(name, build) {
  status(`no store + DuckDB: load ${name} (flex → Arrow)…`);
  const t0 = now();
  const { table, decodeMs } = await build();
  const arrowMs = now() - t0 - decodeMs;
  const duck0 = await duckMemory();
  let t1 = now();
  await conn.insertArrowTable(table, { name, create: true });
  const insertMs = now() - t1;
  const duckBytes = (await duckMemory()) - duck0;
  t1 = now();
  const h = heap();
  const ipc = arrow.tableToIPC(table, 'stream');
  mem.registerArrowIpc(name, ipc);
  const registerMs = now() - t1;
  memHeap += heap() - h;
  Object.assign(results.load[name], {
    arrowColumns: table.schema.fields.length,
    ipcBytes: ipc.byteLength, // ≈ the no-store table's resident Arrow buffers
    memHeapGrowth: heap() - h, // wasm heap growth (includes the IPC copy handed to wasm)
    duckBytes,
    decodeMs,
    arrowMs,
    duckInsertMs: insertMs,
    duckAMs: decodeMs + arrowMs + insertMs,
    memRegisterMs: registerMs,
    memMs: decodeMs + arrowMs + registerMs,
  });
}
for (const d of DATASETS) {
  const f = files[d.name];
  await loadArrow(d.name, async () => {
    const t0 = now();
    const baseBuf = gz(f.base) ? await decompress(f.base.buffer) : f.base.buffer;
    const base = await decodeShardV3(baseBuf);
    const wanted = new Set(f.manifest.columns.filter((c) => c.temporal).map((c) => c.name).concat(['longitude', 'latitude', 'altitude']));
    const shardBuf = gz(f.shard) ? await decompress(f.shard.buffer) : f.shard.buffer;
    const shard = await decodeShardV3(shardBuf, wanted);
    const decodeMs = now() - t0;
    return { table: buildArrow(fmtOf(f.manifest), f.manifest, base, shard, d.window), decodeMs };
  });
}
if (stream) {
  await loadArrow('supply', async () => {
    // Decode and Arrow building are interleaved per window: all counted as decode.
    const t0 = now();
    const table = await buildStreamArrow();
    return { table, decodeMs: now() - t0 };
  });
}
results.memory.mem = { heapGrowth: memHeap };
results.memory.duckdb = await duckMemory();

// H3 functions come from DuckDB's community extension (downloaded at runtime).
let duckH3 = false;
try {
  await conn.query('INSTALL h3 FROM community');
  await conn.query('LOAD h3');
  duckH3 = true;
} catch (e) {
  results.env.duckdbH3Error = String(e.message || e).slice(0, 160);
}

// ── 6. Queries: same SQL unless DuckDB needs its own spelling ────────────────
const start = files.revenue.manifest.startTimestamp;
const ts = new Date((start + 50 * 60) * 1000).toISOString().slice(0, 19);
const QUERIES = [
  { label: 'COUNT(*) 3.6M rows', sql: 'SELECT COUNT(*) AS n FROM revenue' },
  { label: 'SUM 3.6M rows', sql: 'SELECT SUM(revenue_usd) AS revenue FROM revenue' },
  { label: 'GROUP BY airline (dictionary)', sql: 'SELECT airline, SUM(revenue_usd) AS revenue FROM revenue GROUP BY airline ORDER BY revenue DESC LIMIT 10' },
  { label: 'GROUP BY integer key', sql: 'SELECT tail_id % 40 AS k, SUM(revenue_usd) AS revenue FROM revenue GROUP BY k ORDER BY k' },
  { label: 'time series GROUP BY _epoch_start', sql: 'SELECT _epoch_start, SUM(revenue_usd) AS revenue FROM revenue GROUP BY _epoch_start ORDER BY _epoch_start' },
  {
    label: 'window: top 3 airlines per epoch',
    sql: `WITH per AS (SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue GROUP BY _epoch, airline)
          SELECT _epoch, airline, r FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY _epoch ORDER BY r DESC) AS rn FROM per) t
          WHERE rn <= 3 ORDER BY _epoch, rn`,
  },
  {
    label: 'CTE join across datasets',
    sql: `WITH d AS (SELECT airline, AVG(demand_mbps) AS avg_demand FROM aircraft WHERE demand_mbps > 0 GROUP BY airline),
          r AS (SELECT airline, SUM(revenue_usd) AS revenue FROM revenue GROUP BY airline)
          SELECT d.airline, d.avg_demand, r.revenue FROM d JOIN r ON d.airline = r.airline ORDER BY r.revenue DESC LIMIT 10`,
  },
  {
    label: 'row-level hash join 600k × 600k',
    sql: `SELECT COUNT(*) AS n, SUM(r.revenue_usd) AS revenue FROM aircraft a JOIN revenue r
          ON a._entity_id = r._entity_id AND a._epoch = r._epoch WHERE a._epoch BETWEEN 0 AND 9 AND r._epoch BETWEEN 0 AND 9`,
  },
  {
    label: 'p95 by airline (approximate)',
    sql: 'SELECT airline, approx_percentile_cont(demand_mbps, 0.95) AS p95 FROM aircraft WHERE demand_mbps > 0 GROUP BY airline ORDER BY airline',
    duck: 'SELECT airline, approx_quantile(demand_mbps, 0.95) AS p95 FROM aircraft WHERE demand_mbps > 0 GROUP BY airline ORDER BY airline',
    approx: true,
  },
  {
    label: 'bbox filter (one epoch)',
    sql: 'SELECT COUNT(*) AS n FROM aircraft WHERE _epoch = 30 AND st_point_in_bbox(latitude, longitude, 24, -125, 50, -66)',
    duck: 'SELECT COUNT(*) AS n FROM aircraft WHERE _epoch = 30 AND latitude BETWEEN 24 AND 50 AND longitude BETWEEN -125 AND -66',
  },
  {
    label: 'H3 parent rollup (3M rows)',
    sql: 'SELECT h3_parent(h3_cell_id, 2) AS parent, SUM(demand_mbps) AS demand FROM demand WHERE demand_mbps > 0 GROUP BY parent ORDER BY demand DESC LIMIT 10',
    duck: duckH3 ? 'SELECT h3_cell_to_parent(h3_cell_id, 2) AS parent, SUM(demand_mbps) AS demand FROM demand WHERE demand_mbps > 0 GROUP BY parent ORDER BY demand DESC LIMIT 10' : null,
  },
  {
    label: 'time filter (last 10 of 60 epochs)',
    sql: `SELECT SUM(revenue_usd) AS revenue FROM revenue WHERE _epoch_start >= TIMESTAMP '${ts}Z'`,
    duck: `SELECT SUM(revenue_usd) AS revenue FROM revenue WHERE _epoch_start >= TIMESTAMP '${ts.replace('T', ' ')}'`,
  },
];
if (stream) {
  const last = streamEpoch(stream.windows.at(-1).windowStart);
  // The busiest realm in the sample, so the query doesn't name a dataset-specific value.
  const realm = String(
    (await conn.query("SELECT ndr_nspnairealm AS r FROM supply WHERE ndr_nspnairealm IS NOT NULL GROUP BY 1 ORDER BY COUNT(*) DESC, 1 LIMIT 1")).toArray()[0]?.r ?? ''
  ).replaceAll("'", "''");
  QUERIES.push(
    { stream: true, label: 'terminals per minute (COUNT DISTINCT)', sql: 'SELECT win_start, COUNT(DISTINCT modem_mac) AS n FROM supply GROUP BY win_start ORDER BY win_start' },
    { stream: true, label: 'GROUP BY realm (per-window dictionaries)', sql: 'SELECT ndr_nspnairealm, COUNT(*) AS n, SUM(srm_fl_total_expected_speed_mbps) AS fl FROM supply GROUP BY ndr_nspnairealm ORDER BY ndr_nspnairealm NULLS LAST' },
    {
      stream: true,
      label: 'capacity by minute × satellite',
      sql: `SELECT win_start, ndr_satellite_id, ROUND(SUM(srm_fl_total_expected_speed_mbps) / 1000.0, 3) AS fl_gbps,
              ROUND(SUM(srm_rl_total_expected_speed_mbps) / 1000.0, 3) AS rl_gbps
            FROM supply GROUP BY win_start, ndr_satellite_id ORDER BY win_start, ndr_satellite_id NULLS LAST`,
    },
    { stream: true, label: 'top 20 terminals by avg FL speed', sql: 'SELECT modem_mac, AVG(srm_fl_total_expected_speed_mbps) AS fl FROM supply GROUP BY modem_mac ORDER BY fl DESC, modem_mac LIMIT 20' },
    { stream: true, label: 'one realm, per minute', sql: `SELECT _epoch_start, COUNT(*) AS n FROM supply WHERE ndr_nspnairealm = '${realm}' GROUP BY _epoch_start ORDER BY _epoch_start` },
    { stream: true, label: 'last 10 minutes (epoch filter)', sql: `SELECT COUNT(*) AS n, AVG(srm_fl_total_expected_speed_mbps) AS fl FROM supply WHERE _epoch > ${last - 10}` },
    {
      stream: true,
      label: 'bbox CONUS, one minute',
      sql: `SELECT COUNT(*) AS n FROM supply WHERE _epoch = ${last} AND st_point_in_bbox(latitude, longitude, 24, -125, 50, -66)`,
      duck: `SELECT COUNT(*) AS n FROM supply WHERE _epoch = ${last} AND latitude BETWEEN 24 AND 50 AND longitude BETWEEN -125 AND -66`,
    }
  );
}

const RUN = {
  store: (sql) => arrow.tableFromIPC(engine.query(sql)),
  worker: wk ? async (sql) => arrow.tableFromIPC(await wk.query(sql)) : null,
  mem: (sql) => arrow.tableFromIPC(mem.query(sql)),
  duck: (sql) => conn.query(sql),
};
async function bench(run, sql) {
  await run(sql); // warm-up
  const times = [];
  let last;
  for (let i = 0; i < 5; i++) {
    const t0 = now();
    last = await run(sql);
    times.push(now() - t0);
  }
  return { ms: times.sort((a, b) => a - b)[2], table: last };
}
const norm = (v) => (typeof v === 'bigint' ? Number(v) : v instanceof Date ? v.getTime() : v);
const rowsOf = (tbl) => tbl.toArray().map((r) => Object.values(r.toJSON()).map(norm));
function sameResult(a, b) {
  const ra = rowsOf(a);
  const rb = rowsOf(b);
  if (ra.length !== rb.length) return `row count ${ra.length} vs ${rb.length}`;
  for (let i = 0; i < ra.length; i++) {
    for (let j = 0; j < ra[i].length; j++) {
      const x = ra[i][j];
      const y = rb[i][j];
      if (typeof x === 'number' && typeof y === 'number') {
        if (Math.abs(x - y) > 1e-6 * Math.max(1, Math.abs(x), Math.abs(y)) + 1e-9) return `row ${i} col ${j}: ${x} vs ${y}`;
      } else if (String(x) !== String(y)) return `row ${i} col ${j}: ${x} vs ${y}`;
    }
  }
  return 'same';
}

for (const q of QUERIES) {
  status(`query: ${q.label}`);
  const r = { label: q.label, stream: !!q.stream, ms: {}, match: {} };
  for (const e of ENGINES) {
    const run = RUN[e];
    const sql = e === 'duck' && q.duck !== undefined ? q.duck : q.sql;
    if (!run || !sql) continue;
    try {
      const b = await bench(run, sql);
      r.ms[e] = b.ms;
      if (e === 'store') {
        r.rows = b.table.numRows;
        r.ref = b.table;
      } else {
        r.match[e] = q.approx && e === 'duck' ? 'approx' : sameResult(r.ref, b.table);
      }
    } catch (err) {
      r.match[e] = 'error: ' + String(err.message || err).slice(0, 160);
    }
  }
  if (q.duck === null) r.match.duck = 'n/a (h3 extension unavailable)';
  delete r.ref;
  results.queries.push(r);
}

// ── 7. DuckDB load path B: Parquet (DuckDB's native best case) ───────────────
status('DuckDB: load from Parquet…');
for (const name of [...DATASETS.map((d) => d.name), ...(stream ? ['supply'] : [])]) {
  await db.registerEmptyFileBuffer(`${name}.parquet`); // COPY TO only buffers pre-registered files
  await conn.query(`COPY ${name} TO '${name}.parquet' (FORMAT parquet)`);
  const pq = await db.copyFileToBuffer(`${name}.parquet`);
  const parquetBytes = pq.byteLength; // registerFileBuffer transfers (detaches) the buffer
  await conn.query(`DROP TABLE ${name}`);
  await db.registerFileBuffer(`in_${name}.parquet`, pq);
  const t0 = now();
  await conn.query(`CREATE TABLE ${name} AS SELECT * FROM read_parquet('in_${name}.parquet')`);
  const duckBMs = now() - t0;
  const n = Number((await conn.query(`SELECT COUNT(*) AS n FROM ${name}`)).toArray()[0].n);
  if (n !== results.load[name].rows) throw new Error(`parquet reload of ${name}: ${n} rows, expected ${results.load[name].rows}`);
  Object.assign(results.load[name], { duckBMs, parquetBytes });
}

// ── 8. Render ────────────────────────────────────────────────────────────────
const e = results.env;
const m = results.memory;
row('env', ['engine', 'flexdb-wasm (DataFusion 46)', `DuckDB-WASM ${e.duckdb.version} (${e.duckdb.bundle})`]);
row('env', ['wasm download', `${mb(e.flexdb.wasmBytes)} raw / ${mb(e.flexdb.wasmGzip)} gzip`, `${mb(e.duckdb.wasmBytes)} raw / ${mb(e.duckdb.wasmGzip)} gzip`]);
row('env', ['boot (compile + init)', `${f1(e.flexdb.bootMs)} ms (store·worker: ${typeof e.worker === 'object' ? `${f1(e.worker.bootMs)} ms, ${e.worker.decoders} decoders` : e.worker})`, `${f1(e.duckdb.bootMs)} ms`]);
row('env', ['memory after load',
  `store: ${mb(m.store.data)} decoded data (heap grew ${mb(m.store.heapGrowth)}) · no store: heap grew ${mb(m.mem.heapGrowth)}${m.worker ? ` · store·worker: ${mb(m.worker.data)}` : ''}`,
  m.duckdb ? `${mb(m.duckdb)} (duckdb_memory: buffer manager only)` : '—']);
if (e.streaming) row('env', ['streaming section', e.streaming, '']);

const tot = { store: 0, worker: 0, mem: 0, a: 0, b: 0 };
for (const name of Object.keys(results.load)) {
  const l = results.load[name];
  for (const [k, v] of [['store', l.storeMs], ['worker', l.workerMs], ['mem', l.memMs], ['a', l.duckAMs], ['b', l.duckBMs]]) tot[k] += v ?? 0;
  row('load', [name, f1(l.rows), mb(results.fetch[name].bytes), f1(l.storeMs), f1(l.workerMs),
    `${f1(l.memMs)}  (decode ${f1(l.decodeMs)} + arrow ${f1(l.arrowMs)} + register ${f1(l.memRegisterMs)})`,
    `${f1(l.duckAMs)}  (… + insert ${f1(l.duckInsertMs)})`,
    `${f1(l.duckBMs)}  (${mb(l.parquetBytes)} parquet)`], ['', 'n', 'n', 'n', 'n', 'n', 'n', 'n']);
}
row('load', ['total', '', '', f1(tot.store), wk ? f1(tot.worker) : '—', f1(tot.mem), f1(tot.a), f1(tot.b)], ['b', '', '', 'n b', 'n b', 'n b', 'n b', 'n b']);

for (const r of results.queries) {
  const ratio = r.ms.store && r.ms.duck ? r.ms.duck / r.ms.store : null;
  const bad = Object.values(r.match).filter((v) => v !== 'same' && v !== 'approx' && !v.startsWith('n/a'));
  const cls = ratio == null ? '' : ratio >= 1 ? 'ok' : 'warn';
  row(r.stream ? 'squeries' : 'queries', [r.label, f1(r.rows), f1(r.ms.store), f1(r.ms.worker), f1(r.ms.mem), f1(r.ms.duck), ratio ? `${ratio.toFixed(2)}×` : '—',
    bad.length ? Object.entries(r.match).filter(([, v]) => v !== 'same').map(([k, v]) => `${k}: ${v}`).join('; ') : Object.values(r.match).includes('approx') ? 'same (DuckDB approximate)' : 'all same'],
    ['', 'n', 'n', 'n', 'n', 'n', `n ${cls}`, bad.length ? 'bad' : '']);
}
status('done');
results.done = true;
