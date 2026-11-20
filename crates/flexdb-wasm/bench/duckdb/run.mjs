// Run the bench headless and print the results as JSON (+ a screenshot).
//
//   npm install && npm run build && node run.mjs [options] > results.json
//
//   --runs N               run N times, each in a fresh browser (output: a JSON array)
//   --engine-dir DIR       serve /pkg/ and /pkg-threads/ from DIR (another build, e.g. an
//                          older commit's crates/flexdb-wasm) instead of this crate's
//   --no-dict-grouping     stock DataFusion dictionary GROUP BY (A/B of DictionaryGroupRule)
//   --no-isolation         no COOP/COEP (the store·worker column is skipped)
//   --screenshot out.png   screenshot of the (last) run
//
// Serves the flexdb-wasm crate (pkg/, pkg-threads/, www/data, bench/) with COOP/COEP so
// the store·worker column (shared memory) runs; COEP `credentialless` keeps DuckDB's
// community h3 extension download working. CHROME_PATH overrides the browser.
import { createReadStream, existsSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, extname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import puppeteer from 'puppeteer-core';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const arg = (name) => {
  const i = process.argv.indexOf(name);
  return i > 0 ? process.argv[i + 1] : undefined;
};
const isolate = !process.argv.includes('--no-isolation');
const runs = Number(arg('--runs') ?? 1);
const engineDir = arg('--engine-dir') ? resolve(arg('--engine-dir')) : root;
const shot = arg('--screenshot');
const TYPES = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.json': 'application/json', '.html': 'text/html' };
const headers = isolate ? { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'credentialless' } : {};

const server = createServer((req, res) => {
  const path = '.' + decodeURIComponent(new URL(req.url, 'http://x').pathname);
  const base = /^\.\/pkg(-threads)?\//.test(path) ? engineDir : root;
  const file = resolve(base, path);
  if (!file.startsWith(base) || !existsSync(file) || !statSync(file).isFile()) return res.writeHead(404, headers).end();
  res.writeHead(200, { ...headers, 'Content-Type': TYPES[extname(file)] || 'application/octet-stream' });
  createReadStream(file).pipe(res);
});
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const query = process.argv.includes('--no-dict-grouping') ? '?dict=0' : '';
const url = `http://127.0.0.1:${server.address().port}/bench/duckdb/index.html${query}`;

async function once(n) {
  const browser = await puppeteer.launch({
    executablePath: process.env.CHROME_PATH || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    headless: 'new',
    args: ['--window-size=1500,1600'],
    defaultViewport: { width: 1500, height: 1600 },
    protocolTimeout: 1800000,
  });
  const page = await browser.newPage();
  const logs = [];
  page.on('console', (m) => {
    if (['error', 'warn'].includes(m.type())) logs.push(`[${m.type()}] ${m.text()}`);
  });
  page.on('pageerror', (e) => logs.push(`[pageerror] ${e.message}`));
  await page.goto(url, { waitUntil: 'load' });
  let last = '';
  for (let i = 0; i < 1800; i++) {
    const s = await page.evaluate(() => ({ done: window.__cmp?.done, status: document.getElementById('status').textContent }));
    if (s.status !== last) process.stderr.write(`[run ${n}] ${(last = s.status)}\n`);
    if (s.done || logs.some((l) => l.startsWith('[pageerror]'))) break;
    await new Promise((r) => setTimeout(r, 1000));
  }
  const results = await page.evaluate(() => window.__cmp);
  if (shot) await page.screenshot({ path: shot, fullPage: true });
  await browser.close();
  if (!results?.done) throw new Error(`run ${n} did not finish: ${logs.filter((l) => l.includes('pageerror')).join('; ')}`);
  return { isolated: isolate, engineDir, ...results, logs };
}

const all = [];
for (let n = 1; n <= runs; n++) all.push(await once(n));
console.log(JSON.stringify(runs === 1 ? all[0] : all, null, 1));
server.close();
