# FlexStore — Single-Copy Browser Data Platform: Implementation Plan

**Status:** Phases 0–1, 3 and 4 implemented; Phase 2 in progress (query routing, live increments, GFB on the store and packaging done; MFB and the CI/hosting steps for packaging open). Not yet merged (2026-10-09) · **Spans:** flexhub-core, globe-trotter, flexops-dashboards · **Prototype:** [`crates/flexdb-wasm`](../../crates/flexdb-wasm)

## 1. Goal

Hold **one decoded copy** of flex data in the browser and serve every consumer from it:

- **Globe Trotter** — GPU rendering of H3F / GFB / DGF layers
- **SQL** — FlexDB's own engine (DataFusion, same dialect, schema and functions as the server)
- **Dashboard panels** — charts, tables, stats, topology in flexops-dashboards

Target browser: **Chrome only** for now.

The only other copy allowed is the GPU's: WebGPU cannot render from CPU memory, so on-screen epochs are uploaded to GPU buffers. Everything else lives once.

## 2. Starting point

**Today there are two CPU copies and repeated server scans.**

- Globe Trotter decodes flex shards in JS into its own typed arrays.
- A SQL engine would decode them again.
- flexops-dashboards sends every panel's SQL to FlexDB, so one prod dashboard re-scans the same shared view 7 times per refresh.

**The prototype (`crates/flexdb-wasm`) proves the engine side.** It compiles DataFusion 46 + `flex-format` to wasm32, with FlexDB's table shape, epoch pruning and UDFs compiled from FlexDB's own source. Measured in Chrome against DuckDB-WASM 1.32 (DuckDB v1.4.3), both single-threaded, on the same flex files and SQL:

| | flexdb-wasm | DuckDB-WASM |
|---|---|---|
| Load 3 tables (10.3M rows) | **0.41 s** | 1.96 s (via Arrow) / 1.29 s (from Parquet) |
| Memory after load | **222 MB** | 745 MB |
| Engine boot | **0.13 s** | 0.45 s |
| Download (gzip) | 8.2 MB | 7.7 MB |
| Time-series GROUP BY `_epoch_start` | **3.9 ms** | 22 ms |
| Time filter (10 of 60 epochs) | **1.9 ms** | 22 ms |
| Hash GROUP BY / hash join | 65–182 ms | 27–128 ms (1.2–1.9× faster) |

All exact-result queries return identical answers in both engines.

**Store vs no store vs DuckDB** (`bench/duckdb`, re-run 2026-10-10; medians, ms; every result identical across engines):

| Query | store | store·worker | no store (Arrow table) | DuckDB |
|---|---|---|---|---|
| GROUP BY airline (dictionary), 3.6M rows | 137.7 → **54.3** with code grouping | 54.3 | 55.3 | 108.5 |
| GROUP BY integer key | 65.6 | 66.2 | 66.5 | 35.7 |
| Time series GROUP BY `_epoch_start` | **4.0** | 4.5 | 67.3 | 22.8 |
| Bbox, one epoch | 2.7 | 2.9 | 49.6 | 1.6 |
| Time filter (10 of 60 epochs) | **1.8** | 2.3 | 6.1 | 22.8 |
| Row-level hash join 600k × 600k | 60.3 | 58.3 | 71.7 | 30.6 |
| Streaming (60 live vs3 windows, 35k rows): COUNT DISTINCT per minute | 8.0 → 3.9 | 4.6 | 5.1 | 2.2 |
| Streaming: top 20 terminals | 4.5 → 2.0 | 2.7 | 3.2 | 1.2 |
| Streaming: bbox, one minute | 1.1 | 1.6 | 1.7 | 0.7 |

- **The store costs nothing on engine-bound queries.** Store, worker and no-store are within a few percent of each other. The worker adds 0.3–0.7 ms per query (the round trip DuckDB also pays).
- **The store wins where its metadata applies.** Epoch ordering (run aggregation) and epoch pruning are unavailable to a plain Arrow table: 17× on the time series, 18× on the one-epoch bbox, 3× on the time filter.
- **Memory:** store 205 MB of decoded data. No store grew the heap by 634 MB (IPC bytes plus the MemTable); DuckDB holds 753 MB.
- **Streaming:** store and no-store are within 10–20% of each other. DuckDB is 1.5–3× faster on these small queries. The gap is DataFusion 46's grouping on dictionary columns, not the store: on the same rows, one dictionary batch vs 60 changes little, while plain strings group about 2× faster. Casting to strings is no general fix, because it is 1.6–2× *slower* on large shared-dictionary tables (75.6 vs 121.6 ms for GROUP BY airline natively). The fix is grouping on dictionary codes (the Phase 2 engine item), plus unifying a streaming dataset's per-window dictionaries at ingest so every batch shares one.
- **Benchmark caveat:** an earlier draft built the streaming no-store table with plain strings, which flattered it. FlexDB returns these columns as `Dictionary<Uint16, Utf8>`, so the bench now builds them that way.

## 3. Decisions

**D1 — wasm32 now; wasm64 later.**

- Chrome 155 supports 64-bit wasm memory up to **16 GiB**. It grew past 4 GiB, read/write at byte 6×10⁹ worked from wasm and JS, and memory-bound kernels showed no measurable slowdown versus wasm32.
- What blocks it today is the Rust toolchain. `wasm64-unknown-unknown` is a tier-3 target (nightly + `-Z build-std`), and the dependency graph needs patches:
  - `getrandom` 0.3 — use the custom backend
  - `chrono` — `wasmbind` is gated on `wasm32`
  - `arrow-buffer` 54 — no `ALIGNMENT` for `wasm64`
  - `object_store` 0.11 — local-filesystem module not excluded on `wasm64`
  - Further crates are likely; the audit was not completed.
- Consequence: a **4 GiB address space** for everything in the store. APIs must still use 64-bit-safe sizes, so the Phase 5 upgrade is a build change, not an API change.
- How the 4 GiB is split (defaults, both overridable in the `FlexEngine` constructor):
  - **3.25 GiB of decoded data** (the store budget). That is 4 shards of the api-demo Demand layer: active, next and two of look-ahead.
  - **512 MiB of query working memory.** This is DataFusion's memory pool with spilling disabled. A query over the cap fails with "Resources exhausted" instead of exhausting wasm memory, which would abort the module and lose every dataset.
  - **~256 MiB** for the module, allocator overhead and untracked allocations.
- Hosts `reserve()` the 3.75 GiB once at startup, so memory never grows and views never detach. Reserving stops short at the limit rather than aborting.
- Sizes use overflow-safe arithmetic, because `usize` is 32 bits on wasm32.

**D2 — The store lives in flexdb-wasm's linear memory, and JS borrows views.**

- Wasm code can only address its own memory.
- JS can view wasm memory for free, and `GPUQueue.writeBuffer` accepts those views.
- So ownership in wasm is the only single-copy arrangement.

**D3 — Main thread first; shared memory + workers in Phase 3.**

- Sharing memory with Workers needs cross-origin isolation (COOP/COEP).
- It also needs a threads build of the engine, which, like wasm64, requires nightly `build-std`.
- Doing both together in Phase 3 pays the toolchain cost once.

**D4 — One SQL engine version on server and browser.**

- The browser engine pins the same DataFusion version as FlexDB.
- FlexDB's functions, schema mapping and epoch pruning are used by the browser engine as a normal dependency on `flexdb`, built with its `server` feature off. No new crate and no `#[path]` includes.

## 4. Target architecture

```
                 ┌─────────────────────────── flexdb-wasm (wasm32 linear memory) ───────────────────────────┐
  fetch shards → │  Load API ──► FlexStore                                                                  │
                 │              ├─ dataset catalog (manifests)                                              │
                 │              ├─ column chunks: one column × one epoch, 64-byte-aligned Arrow buffers     │
                 │              ├─ leases (refcount per shard) · budget · LRU eviction · stats              │
                 │              └─ events: loaded / evicted                                                 │
                 │  SQL API ───► DataFusion over FlexTable (reads chunks; no copies)                        │
                 │  View API ──► typed-array views of chunks (no copies)                                    │
                 └────────────────┬──────────────────────────────┬───────────────────────────────────────────┘
                                  │ views at upload time          │ SQL results (small) / result views
                      Globe Trotter renderers              charts · tables · stats panels
                      └─► GPUQueue.writeBuffer (the only other copy: CPU → GPU)
```

**Memory model:**

- **Column chunk = one column × one epoch** (base columns are one chunk each). This matches the scan batch (one epoch), the GPU upload unit (one epoch) and eviction granularity.
- **Leases.** `lease(dataset, epochRange)` returns a handle and `release(handle)` drops it. Shards with no leases are evictable, least recently used first, when decoded bytes exceed the budget. Base files are pinned while their dataset is open.
- **View lifetime.** A view is valid until the next store call that may allocate. The store exposes a `generation` counter that increments whenever memory grows. Clients re-acquire views at upload time and never cache them.
- **Budget.** Configurable; the default is 2.5 GiB of decoded data on wasm32. `store.stats()` reports bytes by dataset, the high-water mark and the wasm memory size.

## 5. Phases

### Phase 0 — Productionise the prototype (flexhub-core)

| Task | Detail | Status |
|---|---|---|
| `server` feature on `flexdb` | Default-on feature gating the HTTP API, storage, catalog loading, caches, CLI/REPL and their dependencies. With it off, `flexdb` exposes only the SQL surface (UDFs, schema mapping, epoch pruning, manifests). `flexdb-wasm` depends on `flexdb = { default-features = false }`, which removes the `#[path]` mounts. | Done |
| Keep the planner work | Scan ordering declaration + `RunAggregateRule` (hash-free time grouping) | Done |
| Planner work in the server | Evaluate adopting the ordering declaration and `RunAggregateRule` in the FlexDB server providers | Open |
| Package | `build.sh` produces `pkg/` with wasm, JS bindings, `.d.ts` and `package.json` (`private` until the registry is chosen; see open questions) | Done |
| Native tests | `tests/engine.rs`: table shape, value round-trip, epoch windows, pruning, run aggregation vs DataFusion hash aggregation (including the multi-key fallback), FlexDB UDFs. Synthetic data from flex-format's own encoder. | Done (14 tests, with the Phase 1 store and memory-cap tests) |
| Browser smoke test | `tests/browser/smoke.mjs`: headless Chrome against `pkg/`. Covers load, values, time grouping, pruning, UDFs, Arrow IPC round-trip and zero-copy views. | Done (22 checks, with the store, memory-cap and `columnsUsed` checks) |
| CI jobs | Run the native tests, the browser smoke test and a no-`server` `flexdb` check | Deferred: [`TODO-flexdb-wasm-ci.md`](../../TODO-flexdb-wasm-ci.md) |
| Benchmark job | `bench/duckdb` comparison as a scheduled job (needs sample data in CI) | Open. The bench now has a headless runner (`run.mjs`), the store·worker and no-store columns, and a streaming section (`fetch-streaming-sample.sh`). |

**Acceptance:**

- `cargo test -p flexdb` passes with the default features (120 tests).
- `flexdb` builds with `--no-default-features`.
- flexdb-wasm's native tests and browser smoke test pass.
- CI runs all of the above on changes to flex-format, flexdb or flexdb-wasm.

### Phase 1 — FlexStore core + first Globe Trotter client (flexhub-core, globe-trotter)

| Task | Detail | Status |
|---|---|---|
| Store core | Dataset catalog, per-epoch column chunks, leases, budget + LRU eviction, `stats()`, events | Done, except events. Chunks are per shard (`firstEpoch` key). Leases are `retainShard`/`releaseShard`. `makeRoom(bytes)` evicts before an ingest and refuses rather than overcommit (a refusal evicts nothing), because exhausting wasm memory aborts the module. `fits(bytes)` checks without evicting. |
| Decode into place | Inflate directly into aligned Arrow buffers, removing today's bytes→typed-`Vec` copy. Halves peak load memory. | Done for `addShard(bytes)`. The Globe Trotter path still decodes in JS and copies the result in with `addColumn`; moving it to `addShard` is Phase 2. |
| Load API | `openDataset(manifest)`, `loadEpochs(dataset, from, to)`. JS fetches and passes bytes; the store decodes. | `openDataset(name, manifest, base)`, `addShard`, `addColumn`, `isResident`. JS fetches. Store-side `loadEpochs` waits on open question 2. |
| View API | `view(dataset, column, epoch)` for every numeric type and dictionary indices; `dictionary(dataset, column)`; `generation` | Done (`view`, `viewRange`, `dictionary`, `generation`, `reserve`) |
| SQL over the store | Datasets auto-register as FlexDB-shaped tables reading store chunks | Done. The scan is a streaming `FlexScanExec`: data columns are zero-copy slices, and the epoch columns are built one batch at a time. The earlier eager scan grew wasm memory by 1.1 GB on a 120-epoch query. |
| Globe Trotter | Optional `flexStore` engine option. The H3F sharded layer is backed by the store, and the renderer uploads each epoch's metric from a view. The existing loaders remain when no store is given. | Done: `H3FlexStoreShards`, registered as `h3f-store`, plus the `storeTable` layer option. The active and next shards are retained; look-ahead prefetch runs only when it fits without evicting. A base the store cannot open (one not written as a shard) falls back to JS storage. |

**Acceptance:**

- An H3F layer plus SQL over the same dataset uses **one decoded copy**, measured as JS heap + wasm memory versus today.
- Epoch-scrub latency and frame time are no worse than today.
- SQL results match the standalone engine.
- 100 load/evict cycles leave the high-water mark flat.

**Results:**

Measured with the api-demo Demand layer (H3F, 1.53M cells × 1440 epochs, 24 shards of ~730 MB) in headless Chrome. Store mode is compared with today's setup (the globe's JS shards plus a separate SQL copy).

| Acceptance | Result |
|---|---|
| One decoded copy | Met. The globe's JS temporal copy is 0 MB (vs 2,197 MB); its arrays are views of the store's buffers. Renderer phys footprint is 6,963 MB vs 9,127 MB. |
| Frame time | Met. p50 / p99 / max: 16.7 / 16.8 / 33 ms vs 16.7 / 33.3 / 550 ms. |
| Scrub latency | Met within the active and next shard (~20 ms, same as today). A jump further ahead re-fetches (~0.9–1.2 s). Today it sometimes hits the JS look-ahead cache: two shards fill the 2 GiB budget, which leaves no room for look-ahead. Raising the budget is a tuning knob (open question 1). |
| SQL matches | Met. For epochs 60–119, the globe's view and SQL agree exactly (721,907 cells, identical sum). Native tests compare run aggregation with DataFusion hash aggregation. |
| High-water flat | Met. Native: 100 load/evict cycles. Browser: a walk across 6 shards with 5 evictions leaves store bytes, high-water (1,489 MB) and wasm memory (1,883 MB, no growth) unchanged. |

### Phase 2 — Dashboards on the store (flexops-dashboards, globe-trotter)

| Task | Detail | Status |
|---|---|---|
| One store per dashboard page | YAML `views` and panel SQL run locally; filter and time changes re-query locally | Done (`LocalViews`, opt-in with `local_query: true`). Each view that reads a FlexDB table is fetched once per time range into a **FlexStore dataset** (`openArrowDataset`: budget, holds, `stats()`; decoded in place). Any shape works (GROUP BY, joins); a dashboard may fetch several views, including one per panel. Views over views are inlined as CTEs over the datasets. A view's `source:` picks `flexdb` (default), `local` or `stream`. |
| Query routing | If the requested epochs are resident, run locally. Otherwise load them from shards, or send the **same SQL** to FlexDB. | Done for FlexDB-fed views: each view is fetched with only the columns the dashboard uses, found by the engine's planner (`columnsUsed`). Each active filter is placed per view by `filterPlacement`: applied locally when filtering the view's output equals FlexDB's scan-level injection, else **pushed down** — the view is fetched again with the filter injected, into a variant dataset keyed by those filters and shared by the panels needing it (a panel's own emitted filters are left out). Any local failure re-runs the panel on FlexDB. Loading from shards comes with the GFB/MFB layers below. |
| Remaining layers | MFB (charts). GFB with **columnar positions**: the shader binds lon/lat/alt buffers, removing the packed-RGBA copy. Streaming GFB: the live ring becomes store leases. | GFB done; MFB open.
- **Columnar positions:** geometry may be `columns: { lon, lat, alt }` (store views). `GFBRenderer` packs one epoch at a time into its upload scratch, and picking, bbox filters and the spatial index read the columns (`layers/gfbPositions.js`). There is no full-shard RGBA copy.
- **Sharded GFB:** `GFBStoreShards`, chosen automatically with a `flexStore`. Shards decode into the store, in decode workers with `FlexWorkerEngine`. Every shard the loader holds is leased. The JS base decode remains only for static columns and dictionaries.
- **Streaming GFB:** `StreamingGFBStoreLoader`. flexdb-wasm gained *streaming datasets*: no base file, and each shard self-contained with its own entity count, statics and dictionaries, as FlexDB reads `gfb-streaming`. The table registers under a qualified name (`schema.table`, schema created on demand). The ring holds a lease per window; dictionary columns are remapped to stable per-column dictionaries (`dictionaryCodes`).
- **Shared with the dashboards:** `ensureDataset` opens a table once for several consumers. A column already resident is never replaced, so a racing second load can't free memory another consumer's views read. flexops-dashboards finds the streaming tables its globes show (`streamSources.js`) and loads their windows into the store under FlexDB's table name (`StreamStore`). `LocalViews` then defines a base view over that table as a local SQL view, with no fetched copy. A cold range is fetched from FlexDB first while the windows load, then switched over. The globe panel gets the same engine and table names. |
| Engine performance | Per-epoch grouping for `GROUP BY _epoch, <dimension>` (extends run aggregation). Grouping on dictionary codes. | Grouping on dictionary codes: done.
- **Why it was slow:** DataFusion 46 groups a dictionary column through its row format, which rebuilds every row's string ("dictionaries are hydrated to their underlying values"), then hashes and compares bytes.
- **The rule:** `DictionaryGroupRule` (`src/dict_group.rs`) regroups on the codes. Below the aggregate, `AppendCodesExec` adds the UInt32 codes, against one dictionary merged per query. Batches sharing a dictionary pass their codes through; any other dictionary is remapped through a lookup built once, and duplicate values collapse to one code. The aggregate groups integers, then a projection turns codes back into `Dictionary<K, Utf8>` once per group, so the output schema is unchanged. The codes input declares no ordering, so `GROUP BY _epoch, airline` hash-groups instead of DataFusion's slower partially sorted mode.
- **Streaming ingest:** datasets now merge each window's dictionary onto one per column (`SharedDictionary`), so every batch shares it.
- **A/B:** `setDictionaryGrouping(false)`; the bench takes `--no-dict-grouping`.
- **Results (browser):** GROUP BY airline 137 → 54 ms (DuckDB 109); window top-3 per epoch 187 → 102 ms (DuckDB 123); CTE join 165 → 69 ms (DuckDB 171); streaming top terminals 4.8 → 2.0 ms and COUNT DISTINCT per minute 8.6 → 3.9 ms.
- **Still open:** per-epoch grouping, and the remaining gaps in generic hash aggregation (integer key 62 vs 34 ms) and hash join (44 vs 25 ms). |
| Decode into the store | Globe Trotter's H3F loader hands compressed shards to `addShard`, so the store decodes them directly. Today JS decodes, then copies the result into the store with `addColumn`. | Open. This removes the main-thread hitches seen with look-ahead prefetch: a 700 ms worst frame vs 550 ms in today's baseline. |
| `_epoch` dialect | Store tables number `_epoch` from the dataset start; FlexDB uses absolute epoch numbers (Unix minutes for 1-minute data) | Done; this was a misdiagnosis. Both number epochs as the manifest shard's first epoch plus the offset, from `startTimestamp`. Streaming manifests have no `startTimestamp`, which makes the epochs absolute on both sides. Remaining divergence, fixed: the store now takes `startTimestamp` and the interval from FlexDB's own manifest parsing (`effective_epoch_interval`, which falls back to the `live` block). FlexDB's H3F/DGF providers now use that fallback too, as GFB/MFB already did. Loaders must key shards by the manifest's epoch numbers, as the H3F loaders do. |
| Live increments | On a live tick, fetch only the new minute and drop the oldest, instead of re-fetching the window | Done.
- Base views that are a single SELECT over `$EPOCH_FROM`/`$EPOCH_TO` are fetched with FlexDB's `_epoch` as a hidden `__epoch` column into dataset `<view>__data`; panels see `<view>`, a CTE over it without that column.
- A forward-sliding, overlapping window fetches only the new epochs (re-fetching the last resident one, in case it was still filling); the dataset trims the epochs that left the window and appends the new ones in the store (`trimArrow` + `appendArrow`), with nothing copied out of wasm. Anything else fetches in full.
- Live tick on `vs3-srm-modem-supply`: **69 KB** instead of ~1.9 MB. All 42 panel × filter comparisons still match the server after an increment. |
| Packaging | Ship flexdb-wasm with the dashboards build (today: a dev symlink under `public/vendor`) | Done in code; publishing waits on open question 4. `build.sh --package` assembles one npm package with both builds. The dashboards' Vite plugin takes it from the installed package or `FLEXDB_WASM_DIR`, serves it in dev, and copies it into `dist/vendor/` on build. Default engine URLs now include the app's base path. A production build under the CDN base path loads the threads engine from `dist/vendor` and runs all panels locally. CI publishing, the dashboards dependency, compressed upload of the 39 MB wasm (8.4 MB gzipped) and the CDN isolation headers are listed in `TODO-flexdb-wasm-ci.md`. |

**Acceptance:**

- `vs3-srm-modem-supply` issues 1 server scan per refresh instead of 7, and 0 when the data is resident.
- One decoded copy shared by globe, charts and tables.

**Results so far** (`vs3-srm-modem-supply`, dev FlexDB cluster, headless Chrome):

| | Local queries | Server only (today) |
|---|---|---|
| Initial load | 3.3 s: 1 schema query + 1 view fetch (35k rows, 13 of 45 columns, 3 MB) | 3.3 s: 7 panel scans |
| Filter change | 0.4 s, **0 FlexDB requests** | 1.7 s, 7 panel scans |
| Live tick (new minute) | **1** view fetch | 7 panel scans |
| Per-panel query | 5–28 ms in the browser | 0.2–1.4 s on FlexDB |

Correctness: every SQL panel was run both ways under six filter states, for 42 comparisons in total. The states were none, airline, satellite, `modem_mac` (with the table's self-exclusion), bbox, and airline + bbox. All 42 match the server row for row, with floats compared to 10 significant digits.

*Correction (2026-10-09):* the first runs of that harness never applied the filter states. A local `window` helper shadowed the global the filters are read from, so all six states ran unfiltered. With that fixed, the row counts change per state as expected (for example 18,350 / 1,007 / 12,437 rows for none / airline / satellite), and all 42 comparisons still match. They also match with `srm_base` served from the store.

Fetching the whole view instead of only the used columns took 5.7–6.3 s for 25 MB, which is why column pruning matters.

Both acceptance criteria are met on `vs3-srm-modem-supply`. The globe's streaming layer and the dashboard's `srm_base` read one store table (`capacity_supply_silver.l2_srm_modem_supply_1min`). Windows held by both show two leases. Live ticks load one window file and make no FlexDB data requests.

**GFB on the store** (headless Chrome):

| | JS heap | Store | Frame p99 during shard switches |
|---|---|---|---|
| Aircraft (60k tracks, sharded), baseline | 1,268 MB | — | 133 ms |
| … store on the main thread | 119 MB | 605 MB (7 shards) | 250 ms (decode in wasm on the main thread) |
| … `FlexWorkerEngine` | 118 MB | 605 MB | **16.7 ms** |

- **Streaming (vs3 modem supply, live):** SQL over a window matches the rendered data (rows, averages, realm and MAC per entity). Picking works. Scrubbing back loads older windows on demand.
- **Dashboard, cold start:** first panels arrive in 4.6 s from FlexDB, then the view switches to the store.
- **Dashboard, store fill time:** loading 60 windows directly as the first answer took 36–45 s in dev. That is because the dev server's six HTTP/1.1 connections are saturated by about 250 slow mesh-tile requests (6 s each through the dev GCS proxy), not by the store: the 60 windows decode in 0.33 s in total. Production behind HTTP/2 should be far faster; the hourly `merged` files could also cover a range in one or two fetches.
- **Data source:** dev and prod buckets hold *different* files for the same window (separate pipelines). FlexDB dev serves the prod files, so the store must load the URLs the catalog names (`/globe-trotter-prod/…`). The dashboards' dev proxy doesn't route that path, so in dev the vs3 globe showed nothing before this change; a verification wrapper routed it.

### Phase 3 — Off main thread + shared memory (all repos)

| Task | Detail | Status |
|---|---|---|
| Cross-origin isolation | COOP `same-origin` + COEP `credentialless` on dashboard hosting. Audit tile providers, fonts and embeds. | Done in the dev servers (globe-trotter, flexops-dashboards; `CROSS_ORIGIN_ISOLATION=false` opts out). Audit: Google tiles (800+ requests per page), Google Fonts, textures and FlexDB/GCS proxies all load; nothing blocked. Mapbox not exercised (no token). **Production hosting still needs the headers** (Cloud CDN custom response headers; open question 3). Without them, pages fall back to the main-thread engine. |
| Threads build | nightly `build-std` with atomics, giving a shared `WebAssembly.Memory` | Done: `./build.sh --threads` → `pkg-threads/`. The linker flags (`--shared-memory --import-memory --max-memory=4GiB` and the TLS exports) are explicit, because current nightlies no longer add them for `+atomics`. |
| Workers | Decode workers (native `DecompressionStream`) write into the store; the engine runs in a worker; renderers read views on the main thread | Done: `FlexWorkerEngine` (`js/flexdb-client.js`). The engine worker owns the store and SQL; decode workers run flex-format's Rust decoder (`ShardDecoder`, one code path with the engine) and hand over decoded arrays by pointer, without copying. Room is reserved before decoding (`beginIngest`), so concurrent decodes can't exhaust memory. The main thread runs no wasm. Views of shared memory never detach, so the `generation()` re-acquisition isn't needed. Native `DecompressionStream` wasn't needed: the Rust decoder already scales with workers. |
| Globe Trotter | H3F layers decode in workers | Done: `H3FlexWorkerShards`, picked automatically when `flexStore` is a `FlexWorkerEngine`. Shards are fetched and decoded by URL in decode workers, which also completes Phase 2's "decode into the store" for this path. Every shard with views is retained; views are dropped before release. |
| Dashboards | Local queries in a worker | Done: `LocalEngine` uses `FlexWorkerEngine` (with a planner engine in the same worker) on isolated pages, else the main-thread build. |
| wasm64 decision | Same toolchain, so re-run the wasm64 ecosystem audit here (see D1) | Deferred, as decided. |

**Acceptance:**

- Queries of 100 ms or more drop no frames.
- Decode throughput scales with cores.

**Results** (Chrome, 10-core M-series; `tests/browser/threads-bench.mjs`, the api-demo and `vs3-srm-modem-supply`):

| | Single-thread (main) | Workers on shared memory |
|---|---|---|
| Worst frame while queries run (137–183 ms queries) | 200 ms, 12 frames > 50 ms | **17 ms, none dropped** |
| Query time | 137 / 183 / 163 / 50 ms | 137 / 182 / 162 / 53 ms (the worker hop is free) |
| Decode 12 GFB shards (43M rows) | 3.36 s, main thread frozen 3.35 s | 3.44 / 1.76 / **0.94 s** with 1 / 2 / 4 decoders |
| Decode 4 H3F shards (366M rows) | 3.86 s, frozen 3.87 s | 3.91 / 2.07 / **1.18 s** |
| api-demo playback with look-ahead prefetch, worst frame | 550 ms | **33 ms** |
| api-demo SQL during playback, worst frame | 450 ms | **17 ms** |

Both acceptance criteria are met. Globe-vs-SQL agreement is exact in worker mode as well, and `vs3-srm-modem-supply` runs all 7 panels on the worker engine with no fallbacks.

### Phase 4 — Flex format v4 (flex-format, FlexStream, all readers)

| Task | Detail | Status |
|---|---|---|
| Correctness | Validity bitmaps for numeric columns (nulls are lost today) | Done: **SHD4** ([spec](formats/shd4.md)) stores a validity bitmap for any node with nulls. |
| Zero-copy layout | 64-byte-aligned column payloads + an offset table; optional uncompressed / LZ4 columns (HTTP compression covers the wire) | Done, with a different codec choice, measured on production and sample shards. Columns are Arrow buffers; every buffer is 64-byte aligned and stored raw, LZ4 or ZSTD level 1, chosen per buffer: LZ4 unless ZSTD is ≥30% smaller, raw when neither saves 10%. Raw buffers decode zero-copy. Rejected: Arrow IPC per column (schema overhead, no per-buffer codec choice) and byte shuffle (larger and slower on this data). |
| Compatibility | Versioned; readers in Rust, JS and Python | Done. Magic `SHD4` plus `version` in the header. flex-format's index and decode functions (`flex_format::shard`: `read_shard_index`, `load_columns_selective`, `decode_column_payload`, `read_flex_base`) dispatch on the magic, so FlexDB, pyflex and the H3F/GFB/MFB/DGF readers needed no changes of their own. Globe Trotter's JS reader decodes SHD4 (its own LZ4 decoder, ZSTD via `fzstd`). Every writer produces SHD4: `encode_shard`, `encode_record_batch` and `encode_multi_epoch_shard`, and FlexStream's `output.shard_format` defaults to `shd4`. `encode_shard_v4` with `EncodeOptionsV4` picks the `CodecPolicy`. |
| Store ingest | Stream the fetch body straight into store buffers, so loading becomes a single copy. This makes the "network-to-VRAM" path in [zero-copy-architecture.md](zero-copy-architecture.md) literally true. | Deferred. With LZ4/ZSTD buffers, decode allocates the Arrow buffers anyway, so streaming saves only one copy of the compressed bytes. It matters for datasets written raw (`--codec none`). flexdb-wasm already copies each column once into an aligned buffer and decodes raw buffers in place. |

**Acceptance:**

- Decode cost is approximately a memcpy.
- FlexDB, pyflex and JS readers pass the shard conformance tests.

**Results** (native, single thread, auto codecs; every column verified to decode identically):

| Shard | Size | Decode |
|---|---|---|
| SRM modem supply (prod, 564 rows) | 0.20 MB | 1.0 ms |
| IPFIX traffic (prod, 199k rows) | 8.30 MB | 24 ms |
| airline revenue (3.6M rows) | 0.65 MB | 2.4 ms |
| aircraft tracks (3.6M rows) | 9.60 MB | 30 ms |
| Demand H3F (91.5M rows) | 56.8 MB | 87 ms |

- **Decode cost.** With `--codec none` decode is a memcpy (Demand: 24 ms), at 3–15× the file size.
- **Browser.** flexdb-wasm compiles the C LZ4/ZSTD to wasm (feature `codec-c`). It needs a wasm-capable clang (Homebrew LLVM; Apple's clang has no wasm32 target), which `build.sh` detects; without one it falls back to the pure-Rust codecs. In Chrome:

  | | Pure-Rust codecs | C codecs |
  |---|---|---|
  | 12 aircraft shards, 1 thread | 2,066 ms | **638 ms** |
  | 12 aircraft shards, 4 workers | 609 ms | **214 ms** |
  | 4 Demand shards, 1 thread | 2,407 ms | **1,049 ms** |
  | 4 Demand shards, 4 workers | 832 ms | **520 ms** |
- **Conformance.** `crates/flex-format/tests/conformance/` holds golden SHD4 files (every codec policy) with `expected.json`. Rust (`tests/conformance.rs`), pyflex (`tests/test_conformance.py`) and Globe Trotter (`tests/shardConformance.test.js`) all pass.
- **Bugs the suite found and fixed:**
  - pyflex's MFB decode (`decode_mfb_to_batch`) rejected ms/us/ns timestamp columns and `List<Struct>` columns.
  - Globe Trotter's JS reader decoded Rust's `list_u_int*` values as bytes, and didn't recognise `dict_list_float16`.
- **Decision (2026-10-09):** SHD4 is **not** ported to the standalone flex-format repository. Instead, FlexStream should depend on flexhub-core's `crates/flex-format` (the in-workspace `crates/flexstream` already does). Production builds currently take the standalone repo; switching them is a separate change.
- **Not done:**
  - a JS SHD4 writer;
  - a dictionary-encoded on-disk form for `list_string`, which would trim the small-shard overhead.

### Phase 5 — wasm64

**Parked (2026-10-09).** Groundwork and findings are recorded in [`TODO-flexdb-wasm-ci.md`](../../TODO-flexdb-wasm-ci.md#wasm64-groundwork-parked-phase-5). wasm-bindgen now supports wasm64. Small crate patches are needed whichever DataFusion version is used, since Arrow 60 still lacks a wasm64 alignment constant.

Move to `wasm64-unknown-unknown`, either by upgrading DataFusion/Arrow to versions that support it or by carrying the D1 patches. Raise the store budget toward Chrome's 16 GiB limit.

## 6. Metrics to track

| Metric | Baseline (prototype) |
|---|---|
| Decoded copies of a dataset in the page | 2 (globe + SQL); 1 with the store (Phase 1) |
| Load: 3 tables / 10.3M rows | 0.41 s |
| wasm memory after load | 222 MB (151 MB of data) |
| Time-series GROUP BY (3.6M rows) | 3.9 ms |
| Hash GROUP BY dictionary / integer (3.6M rows) | 137 / 65 ms |
| Server scans per dashboard refresh (`vs3-srm-modem-supply`) | 7 |
| Globe frame time / epoch scrub latency | p99 33.3 ms / ~20 ms (prefetched) today; p99 16.8 ms / ~20 ms with the store (Phase 1) |

## 7. Risks

| Risk | Mitigation |
|---|---|
| Stale views after memory growth | `generation` counter; debug-build assertions; renderers never cache views |
| 4 GiB ceiling (one full H3F shard is 366 MB per float column) | Epoch windows, leases and eviction now; Phase 5 for headroom |
| Long queries block the UI in Phases 1–2 | Route heavy queries to FlexDB above a cost threshold; Phase 3 moves the engine off the main thread |
| Dialect drift between browser and server | One source for UDFs, schema mapping and pruning (`flexdb` without `server`, Phase 0), the same DataFusion version, SQL conformance tests run against both |
| COEP breaks third-party content | `credentialless` mode; audit before Phase 3 |
| Hash aggregation 1.2–1.9× slower than DuckDB | Phase 2 engine work; Phase 3 parallelism |

## 8. Open questions

1. Default store budget, and eviction priority when panels compete.
2. Who fetches shards — the store (recommended, one cache) or each Globe Trotter loader.
3. Whether the flexops portal hosting can serve COOP/COEP headers (gates Phase 3).
4. Where the npm package is published and versioned alongside the FlexDB server.
