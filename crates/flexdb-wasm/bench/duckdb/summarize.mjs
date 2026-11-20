// Means (± standard deviation) over repeated bench runs, as Markdown.
//
//   node summarize.mjs now.json [before.json] [--median]
//
// Cells are mean ± standard deviation over runs; with --median, the median over runs
// (robust to runs slowed by other load on the machine).
//
// now.json / before.json: `run.mjs --runs N` output. "store before" comes from
// before.json's store column (e.g. an older engine via --engine-dir); every other
// column comes from now.json.
import { readFileSync } from 'node:fs';

const files = process.argv.slice(2).filter((a) => !a.startsWith('--'));
const MEDIAN = process.argv.includes('--median');
const [nowFile, beforeFile] = files;
const read = (f) => [JSON.parse(readFileSync(f, 'utf8'))].flat();
const now = read(nowFile);
const before = beforeFile ? read(beforeFile) : null;

const stats = (xs) => {
  const v = xs.filter((x) => typeof x === 'number' && Number.isFinite(x));
  if (!v.length) return null;
  const avg = v.reduce((a, b) => a + b, 0) / v.length;
  const sd = Math.sqrt(v.reduce((a, b) => a + (b - avg) ** 2, 0) / Math.max(1, v.length - 1));
  const sorted = [...v].sort((a, b) => a - b);
  const median = sorted.length % 2 ? sorted[(sorted.length - 1) / 2] : (sorted[sorted.length / 2 - 1] + sorted[sorted.length / 2]) / 2;
  return { mean: MEDIAN ? median : avg, sd, n: v.length };
};
const ms = (s) => {
  if (!s) return '—';
  const d = s.mean < 10 ? 2 : 1;
  return MEDIAN ? s.mean.toFixed(d) : `${s.mean.toFixed(d)} ± ${s.sd.toFixed(d)}`;
};
const mbs = (s) => (s ? `${(s.mean / 1e6).toFixed(1)} MB` : '—');
const ratio = (a, b) => (a && b ? `${(b.mean / a.mean).toFixed(2)}×` : '—');
const pick = (runs, f) => stats(runs.map(f));

const env = now[0].env;
console.log(`# flexdb-wasm vs DuckDB-WASM — ${MEDIAN ? 'medians' : 'means ± sd'} over ${now.length} runs${before ? ` (store before: ${before.length} runs)` : ''}\n`);
console.log(`flexdb-wasm wasm ${(env.flexdb.wasmBytes / 1e6).toFixed(1)} MB raw / ${(env.flexdb.wasmGzip / 1e6).toFixed(1)} MB gzip · ` +
  `DuckDB-WASM ${env.duckdb.version} (${env.duckdb.bundle}) ${(env.duckdb.wasmBytes / 1e6).toFixed(1)} MB raw / ${(env.duckdb.wasmGzip / 1e6).toFixed(1)} MB gzip · ` +
  `store·worker: ${typeof env.worker === 'object' ? `${env.worker.decoders} decoders` : env.worker}\n`);

console.log('## Boot (ms)\n');
console.log('| | flexdb-wasm | store·worker | DuckDB-WASM |\n|---|---|---|---|');
console.log(`| compile + init | ${ms(pick(now, (r) => r.env.flexdb.bootMs))} | ${ms(pick(now, (r) => r.env.worker?.bootMs))} | ${ms(pick(now, (r) => r.env.duckdb.bootMs))} |\n`);

const names = Object.keys(now[0].load);
console.log('## Datasets\n');
console.log('| dataset | rows | flex bytes (fetched) | store columns | no-store / DuckDB columns | Parquet |\n|---|---|---|---|---|---|');
for (const n of names) {
  const l = now[0].load[n];
  console.log(`| ${n} | ${l.rows.toLocaleString()} | ${(now[0].fetch[n].bytes / 1e6).toFixed(1)} MB | ${l.storeColumns ?? '—'} | ${l.arrowColumns ?? '—'} | ${l.parquetBytes ? `${(l.parquetBytes / 1e6).toFixed(1)} MB` : '—'} |`);
}

console.log('\n## Load time (ms, fetch excluded)\n');
console.log('| dataset |' + (before ? ' store before |' : '') + ' store now | store·worker | no store (decode + Arrow + register) | DuckDB A (decode + Arrow + insert) | DuckDB B (Parquet) |');
console.log('|---|' + (before ? '---|' : '') + '---|---|---|---|---|');
for (const n of names) {
  const col = (runs, k) => ms(pick(runs, (r) => r.load[n]?.[k]));
  console.log(`| ${n} |` + (before ? ` ${col(before, 'storeMs')} |` : '') + ` ${col(now, 'storeMs')} | ${col(now, 'workerMs')} | ${col(now, 'memMs')} | ${col(now, 'duckAMs')} | ${col(now, 'duckBMs')} |`);
}

console.log('\n## Memory footprint after load\n');
console.log('| dataset |' + (before ? ' store before |' : '') + ' store now (decoded data) | store·worker | no store (Arrow data) | DuckDB (buffer manager growth) |');
console.log('|---|' + (before ? '---|' : '') + '---|---|---|---|');
for (const n of names) {
  const col = (runs, k) => mbs(pick(runs, (r) => r.load[n]?.[k]));
  console.log(`| ${n} |` + (before ? ` ${col(before, 'storeBytes')} |` : '') + ` ${col(now, 'storeBytes')} | ${col(now, 'workerBytes')} | ${col(now, 'ipcBytes')} | ${col(now, 'duckBytes')} |`);
}
const tot = (runs, f) => mbs(pick(runs, f));
console.log(`| **total** |` + (before ? ` ${tot(before, (r) => r.memory.store.data)} |` : '') + ` ${tot(now, (r) => r.memory.store.data)} | ${tot(now, (r) => r.memory.worker?.data)} | ${tot(now, (r) => names.reduce((s, n) => s + (r.load[n].ipcBytes ?? 0), 0))} | ${tot(now, (r) => r.memory.duckdb)} (total) |`);

for (const streamSection of [false, true]) {
  const labels = now[0].queries.filter((q) => q.stream === streamSection).map((q) => q.label);
  if (!labels.length) continue;
  console.log(`\n## Queries${streamSection ? ' — streaming dataset (live gfb-streaming windows)' : ''} (ms, ${MEDIAN ? 'median' : 'mean ± sd'} over runs of each run's median of 5)\n`);
  console.log('| query |' + (before ? ' store before |' : '') + ' store now | store·worker | no store | DuckDB | DuckDB ÷ store now | results |');
  console.log('|---|' + (before ? '---|' : '') + '---|---|---|---|---|---|');
  for (const label of labels) {
    const q = (runs, e) => pick(runs, (r) => r.queries.find((x) => x.label === label)?.ms[e]);
    const s = q(now, 'store');
    const matches = now.flatMap((r) => Object.values(r.queries.find((x) => x.label === label).match));
    const bad = matches.filter((m) => m !== 'same' && m !== 'approx' && !m.startsWith('n/a'));
    console.log(`| ${label} |` + (before ? ` ${ms(q(before, 'store'))} |` : '') +
      ` ${ms(s)} | ${ms(q(now, 'worker'))} | ${ms(q(now, 'mem'))} | ${ms(q(now, 'duck'))} | ${ratio(s, q(now, 'duck'))} | ${bad.length ? `**${bad.length} mismatches**` : matches.includes('approx') ? 'same (DuckDB approx.)' : 'all same'} |`);
  }
}
