# flexdb-wasm vs DuckDB-WASM

Same flex files, same SQL, same browser tab. Columns:

| Column | What it is |
|---|---|
| store | flexdb-wasm over FlexStore datasets, on the main thread (flex bytes decoded in wasm; FlexDB's table shape) |
| store·worker | the same in `FlexWorkerEngine` (engine in a worker, shards decoded by decode workers); needs a cross-origin isolated page |
| no store | flexdb-wasm over a plain Arrow table (`registerArrowIpc`), as dashboards hold FlexDB query results |
| DuckDB A / B | DuckDB-WASM 1.32 in its worker: the same Arrow table inserted, or reloaded from Parquet |

Queries run single-threaded; times are medians of 5 after a warm-up and include
returning an Arrow table to the main thread. Every result is checked against the store column.

```bash
npm install && npm run build
./fetch-streaming-sample.sh   # optional: last 60 live windows of l2-srm-modem-supply-1min (gcloud)
node run.mjs --screenshot /tmp/bench.png > /tmp/bench.json
node run.mjs --no-dict-grouping > /tmp/bench-off.json   # A/B: stock DataFusion dictionary GROUP BY
```

Repeated runs and before/after comparisons (each run in a fresh browser):

```bash
node run.mjs --runs 10 > now.json
# another engine build, e.g. an older commit in a worktree (./build.sh --threads there):
node run.mjs --runs 10 --engine-dir /path/to/old/crates/flexdb-wasm > before.json
node summarize.mjs now.json before.json > summary.md   # means ± sd: queries, load, memory, sizes
```

Memory columns: store = decoded data in the FlexStore (static columns held once, not
per epoch); no store = the Arrow table's bytes (IPC size; every column materialized per
row, as in a FlexDB result); DuckDB = growth of `duckdb_memory()` per table insert. Run
with nothing else loading the machine: a background build skews every column.

`run.mjs` serves the crate (`pkg/`, `pkg-threads/` from `../../build.sh --threads`, and
`www/data/mobile-demand-sim` from globe-trotter's `npm run generate`) with COOP/COEP and
drives headless Chrome (`CHROME_PATH` overrides). The streaming section runs only when
`data/streaming/` exists. Its no-store and DuckDB tables are shaped like FlexDB's own
results: one batch per window, with `Dictionary<Uint16, Utf8>` and each window's dictionary.
