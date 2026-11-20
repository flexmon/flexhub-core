# FlexLattice — Auto-Managed Aggregate Pyramids

**Status:** design proposal, 2026-11-03. Not implemented. **Spans:** `flex-format` (file format), `flexdb` (query, build, control plane). **Reads:** FlexStream output (read-only). **Plan:** [FlexLattice implementation plan](../../superpowers/plans/2026-11-03-flexlattice-implementation.md)

FlexLattice lets FlexDB answer queries over weeks, months and years of a very large time-series dataset without scanning the raw shards. A user declares which rollups they want in a few lines of configuration. FlexDB builds and maintains them on serverless workers, stores all of them for one time window in a **single file**, and presents the result as one dataset that the planner routes queries through.

---

## 1. Problem and goals

A dataset producing 1 billion rows per hour is about 10 TB per week and 43 TB per month at an assumed 60 bytes per row (an assumption; the real schema will change the numbers). Raw shards are stored uncompressed, which is right for the hot path ([SHD4](../formats/shd4.md)) but means a week-long aggregate reads terabytes. FlexDB executes each query on one node, so more pods raise concurrency, not the speed of one query. The `live` and `merged` tiers also expire (the manifest example uses 168 h and 720 h), so quarter-over-quarter and year-over-year queries are impossible once raw data is gone.

**Goals**

1. **Zero-development rollups.** Rollups come from configuration. No ETL code.
2. **Automatic lifecycle.** Windows are built when their data arrives, retried on failure, and alert DevOps when something needs attention.
3. **Scalable by construction.** Build work fans out across windows, across shards within a window, and across grains, on serverless workers, with no central queue.
4. **One dataset to the user.** All rollups appear as a tree of child datasets under the parent, with transparent query routing.
5. **Compact and fast.** Dimensions are stored once, aggregates are stored as mergeable states, and one query reads a few contiguous byte ranges.
6. **Long-term retention.** The pyramid outlives the raw shards.
7. **Agent-friendly.** Configuration is declarative and small, so an agent can propose, simulate and publish it.

**Non-goals (v1)**

- Exact `COUNT(DISTINCT …)`, exact percentiles, and joins inside rollups. Approximate equivalents are supported (section 4.8), and small code-to-value lookups are supported (section 6.1).
- Rewriting source datasets or changing how FlexStream writes.
- Sub-hour grains.

---

## 2. Ownership

| | FlexStream owns | FlexDB owns |
|---|---|---|
| Data | Raw shards (the lowest grain), the manifest, TTLs | The pyramid under `{table}.pyramid/`, the dimension base, the pyramid manifest |
| Timing | When a window's shard is written | Everything downstream of "this shard exists" |
| Config | Pipeline config, including window and watermark settings | The `pyramid:` block in `catalog.yaml` |

FlexDB only reads FlexStream's output. It never writes into FlexStream's namespace and never reads the watermark configuration. **The only progress signal is the epoch in a shard's filename** (section 7.1).

---

## 3. Concepts

- **Grain.** A time bucket size: `1h`, `1d`, `1mo`. UTC unless the pyramid declares a timezone. Month boundaries use a calendar function.
- **Window.** One bucket at one grain, for example `1h` starting at `2026-11-03T14:00Z`.
- **Lattice file.** One file per (grain, window). It holds every configured rollup for that window.
- **Dimension.** A grouping attribute (region, beam, `h3(5)`).
- **Cuboid.** A set of dimensions (`{region, model}`, `{beam}`, `{}`), the grouping of one rollup. The empty set is the grand total.
- **State.** A mergeable partial aggregate (section 4.8). `avg`, `p50` and `p90` are *answers*; sum, count and a quantile sketch are the *states* they come from.
- **Base measure.** An aggregate over a *row-level expression* (columns, constants, lookups), evaluated during the build and stored as a state: `sum(fl_bytes)`, or `sum(fl_bytes * 8 / lookup(bits_per_symbol, fl_mod_code_pt))`.
- **Derived measure.** A formula over base measures, constants and window variables, evaluated at read time from merged states and never stored: `fl_mbps`, `total_msps_avg` (section 6.1).
- **Lookup.** A small, versioned code-point-to-value table used inside base-measure expressions, such as bits per symbol by mod code point.
- **Group.** One row of a cuboid: a specific combination of dimension values.

---

## 4. The FlexLattice file

### 4.1 Container

A FlexLattice file is an **SHD4 file** with a `lattice` block added to the JSON header. Group keys and states are ordinary SHD4 columns, named by convention (`c0.keys`, `c0.latency_ms.sum`, …). Columns may have different lengths in SHD4 already, which is what a lattice needs.

- Existing readers see ordinary columns. The Rust `ShardV4Header` has no `deny_unknown_fields`, so an extra header key does not break it (verified in `crates/flex-format/src/shard_v4.rs`).
- **Not verified:** the Globe Trotter JS decoder (`ShardV4Decoder.js`, outside this repo) and the pyflex reader must also tolerate the extra key. The conformance suite in `crates/flex-format/tests/conformance` should cover this.
- All SHD4 properties hold: 64-byte-aligned spans, raw Arrow buffers, one range read per column. Lattice files are already orders of magnitude smaller than the source data, so raw (uncompressed) columns are the starting default. Section 14 records the open question of light encodings, which would trade SHD4-reader compatibility for size.

### 4.2 Group key and the ALL marker

Every group is a single `u64` bit-field, one field per dimension, in a layout declared once per dataset:

```
key = [ region:6 | model:6 | beam:10 | h3_r7:29 | … ]      value 0 in a field = ALL
```

- **A cuboid is a mask.** Which fields are non-zero says which cuboid a key belongs to, so one key space holds the entire lattice.
- **Enumerated dimensions** use permanent ids starting at 1 (0 is reserved for ALL).
- **Computed hierarchical dimensions** (H3) store the digit-trimmed index plus one, so 0 stays ALL. An H3 index has a 7-bit base cell plus 3 bits per resolution digit, so resolution 7 needs 28 bits (29 with the offset). A parent is a shift, and all children of a parent are contiguous in sorted order.
- **Filters become integer compares:** `(key & mask) == value`.
- **Keys are comparable across files** because the layout is dataset-wide, so merging windows needs no id remapping.
- The layout carries a `version`. Widening a field bumps it. Files record their layout version and old files stay readable by promotion. Layouts should reserve headroom.
- If the combined width exceeds 64 bits, the config is rejected in v1 (a two-word key is a future extension).

### 4.3 Dimension base

A separate, append-only file `dims/base-v{N}.shd4`, shared by every lattice file in the dataset:

- Enumerated dimension members, with permanent ids. A new member gets the next id. Ids are never reused or renumbered, so existing lattice files never need rewriting.
- **Hierarchies** as dense parent arrays (`beam → region`). H3 and time need no dictionary because they are arithmetic.
- Dimension strings exist once per dataset. Query output returns group columns as Arrow dictionary arrays whose values buffer is the base's own buffer, so no strings are materialized until the final output.

Base versions are written with create-if-absent semantics. Concurrent appenders conflict safely and retry, so an id can never be assigned twice.

### 4.4 Cuboids, group directory and tiles

Each file has a single time bucket, so every state column has one value per group:

- **Group directory:** the sorted `u64` keys for the cuboid (`c0.keys`). Because they are sorted and clustered, they bit-pack and delta-code well.
- **State columns:** one per (measure, state field), each the same length as the group directory.
- Each cuboid carries only the measure sets it was configured with (`avg` and `p90` of latency by H3 cell; `sum(bytes)` by beam). It does not carry the cross product of all measures.
- Because one file holds one time bucket, dimensions are stored once per group per file and the time column does not exist at all.

### 4.5 Projection maps

A cuboid that can be derived from a finer one has a `u32` **projection map**: finer group index to coarser group index.

- Rolling up is a gather and scatter-merge, with no hashing and no string work.
- The same arrays record lineage, so the planner can answer a non-materialized cuboid from its nearest ancestor within the same file.
- Maps are stored only for the derivation tree the solver chose, not for all pairs.

### 4.5.1 The key cuboid, and what to store versus derive

A stream has a natural **key**: one row per key per epoch. For `terminal_usage_1min` it is `(macaddr, bsid)`. Declaring the key as a rollup (`by: [macaddr, bsid]`) makes it the **base cuboid**. Every coarsening of it (`{macaddr}`, `{bsid}`, the grand total) is derivable through projection maps, and queries that cross the key's dimensions (`bsid = 4001` grouped by `macaddr`) are answerable from it, which no pair of single-dimension cuboids can do. The leaf task computes it with one hash aggregation and derives the rest.

**Store or derive.** A cuboid derivable from a stored parent is stored only when reading the parent would be wasteful: when `parent_groups / child_groups` exceeds a threshold (default 8, to be tuned by measurement), or when the config says `store: true`. For `terminal_usage`, `{macaddr}` (about 1.3× smaller than the key cuboid) is derived on read, while `{bsid}` and `{vno_id}` (hundreds of times smaller) are stored. Cuboids with a row-level input that is not in the parent, such as `{fl_mod_code_pt}`, are never derivable and are always computed from raw.

**Static attributes as hierarchies.** If the dimension base records that an attribute is fixed per key dimension (for example `vno_id` and `terminal_type` per `macaddr`), cuboids over that attribute derive from the key cuboid through a hierarchy map. This is exact only when the attribute cannot change inside the window, so it is opt-in per attribute.

### 4.6 Header directory

```json
"lattice": {
  "version": 1,
  "dataset": "sat_metrics",
  "grain": "1h",
  "window_start": 1792616400, "window_end": 1792620000,
  "key_layout": { "version": 3, "fields": [
      { "dim": "region", "kind": "enum", "bits": 6 },
      { "dim": "model",  "kind": "enum", "bits": 6 },
      { "dim": "h3_r7",  "kind": "h3",   "bits": 29, "res": 7 } ] },
  "dim_base": { "uri": "dims/base-v41.shd4", "version": 41 },
  "measures": [
    { "name": "latency_ms", "states": ["count","sum","min","max","ddsketch"],
      "ddsketch": { "alpha": 0.01 } },
    { "name": "bytes", "states": ["sum"] },
    { "name": "fl_symbols", "agg": "sum",
      "expr": "fl_bytes * 8 / lookup(bits_per_symbol, fl_mod_code_pt)",
      "expr_hash": "sha256:…",
      "lookups": [ { "name": "bits_per_symbol", "hash": "sha256:…" } ] } ],
  "cuboids": [
    { "id": 0, "dims": ["region","model"], "groups": 600,
      "keys": "c0.keys",
      "states": { "latency_ms.count": "c0.latency_ms.count", "latency_ms.sum": "c0.latency_ms.sum" },
      "derive_from": null, "projection": null,
      "totals": { "latency_ms.count": 3.1e8, "latency_ms.sum": 4.2e10 },
      "hash": "sha256:…" } ],
  "present_epochs": { "expected": 60, "bitmap": "<base64>" },
  "provenance": { "spec_hash": "…", "inputs_hash": "…", "attempt": 1 }
}
```

- Every (cuboid, state field) is one SHD4 column: one contiguous span, one range read.
- **Per-cuboid totals live in the header.** A grand total over a month is answerable from the headers alone.
- **`present_epochs`** is a bitmap at **epoch** resolution recording which source epochs contributed: 60 bits for an hour of 1-minute epochs (more when epochs are shorter), and the 24 hourly bitmaps concatenated for a day (about 180 bytes at 1-minute epochs). Month files record per-day expected and present counts instead. A consumer can tell that a window is undercounted without consulting the ledger. This field is optional.
- Sketch columns are stored as a list-of-bytes column (the exact SHD4 type name comes from the type table in [SHD4](../formats/shd4.md)), with Arrow offsets.
- Each cuboid carries a content hash, for integrity checks.

### 4.7 Physical layout

```
"SHD4" | header_len | JSON header (columns[] + lattice{}) | pad to 64
data section (each column on a 64-byte boundary):
  c0.keys │ c0.latency_ms.count │ .sum │ .min │ .max │ .ddsketch.offsets │ .ddsketch.data
  c0.proj (if derived)
  c1.keys │ c1.latency_ms.count │ .sum
  c2.keys │ c2.bytes.sum
  …
```

### 4.8 State algebra

Every measure maps to states with an associative, commutative merge, so tree shape, order and parallelism do not change the answer.

| State | Merge | Answers |
|---|---|---|
| count, sum | add | count, sum, avg (with the other) |
| min, max | min / max | min, max |
| moments (n, mean, M2) | Chan's parallel update | variance, stddev |
| last, arg_max (with timestamp) | keep the larger timestamp | last value, value at max |
| HyperLogLog | register-wise max | `approx_distinct` |
| DDSketch | add bucket counts | `approx_percentile` (p50, p90, p99) with relative error α |
| Expression sum, `sum(expr(row))` | add | Any additive quantity that needs a per-row, non-linear computation, such as symbols = bytes × 8 / bits_per_symbol(mod code point) |

- **Exact `COUNT(DISTINCT)` and exact percentiles are never answered from the lattice.** Approximate functions are, and results carry an error bound.
- **Determinism.** Floating-point addition is not associative, so merge order must be fixed. Leaf task boundaries are determined by the spec (fixed shard groups), and merges run in epoch order. With that, identical inputs give byte-identical output regardless of worker or thread count. This is a tested invariant (MRG-S3). The commit protocol does not depend on it for correctness, only the integrity hashes do.
- Merging states with different parameters (HLL precision, DDSketch α) is an error.
- **Expression sums** accumulate in f64 with compensated summation in the canonical merge order, so they stay deterministic. A base measure may declare `exact: true` to accumulate scaled integers instead, when the expression's values have a known precision.
- A merge also requires that both states have the same `expr_hash` and lookup hashes. Files built from different definitions of the "same" measure are never combined silently (MSR-E5).
- A sketch per cell can dominate file size, so sketches attach per cuboid. High-cardinality cuboids default to scalar states.

### 4.9 Merge

- **Hash-free.** Keys are sorted `u64` in every cuboid segment, so merging windows (a day from 24 hours) is a streaming k-way merge of sorted runs, with state-merge on equal keys. Memory is bounded by the number of inputs, not the number of groups.
- **Leaf tasks do need hashing.** Going from raw rows to groups uses a hash aggregation, because the source rows are not grouped. The leaf runs one scan and one aggregation per *maximal* cuboid (a cuboid not derivable from another configured one), and derives the rest through projection maps.

---

## 5. The pyramid dataset tree

```
{table}.pyramid/
  manifest.json                  pyramid manifest: spec, spec_hash, key layout versions, node list
  dims/base-v{N}.shd4            dimension base (append-only)
  1h/w{window_start}.shd4        lattice files, one per window
  1d/w{window_start}.shd4
  1mo/w{window_start}.shd4
  _ledger/{grain}/w{start}.json  build state per window
  _claims/{grain}/w{start}.claim worker claims
```

- The manifest changes only when the spec changes. Coverage is derived from deterministic paths plus the ledger, so there is no per-window manifest write and no contention.
- FlexDB exposes each (cuboid, grain) as a **virtual child table** (a `TableProvider` over spans of the files), for example `sat_metrics@region.model.1h`. A flattening export path can write any node as a conventional table.
- The parent `sat_metrics` is what users query. The planner routes (section 8). `GET /tables/{name}/pyramid` returns the tree with coverage, lag and size per node.
- A header cache in each query node, and optional compact index objects per period, avoid opening hundreds of files to answer a year-long query.

---

## 6. Configuration

Pyramids attach to a dataset in FlexDB's `catalog.yaml`:

```yaml
datasets:
  - name: sat_metrics
    path: gs://telemetry/sat_metrics
    format: mfb
    pyramid:
      grains: [1h, 1d, 1mo]
      rollups:
        - by: [h3(5)]          measures: [avg(latency_ms), p50(latency_ms), p90(latency_ms)]
        - by: [beam]           measures: [sum(bytes)]
        - by: [region, model]  measures: [avg(latency_ms), approx_distinct(terminal_id)]
      retry:  { max_attempts: 4 }
      alerts: { to: [pagerduty:flex-sre] }
      executor: cloud_run
```

From this the system derives: state families, the key layout, hierarchies, maximal cuboids and the derivation tree, task templates, worker sizing from source shard sizes, and the child tree. `pyramid: auto` with a `freshness` and `budget` is valid, and defaults cover everything else. The source tier defaults to the finest one present (`live`).

Publishing uses the existing `POST /catalog/reload`. **Validation at publish rejects:** unknown measure functions; a grain chain that does not nest (`1d` without `1h`); rollups whose estimated group count approaches the source row count; a raw TTL shorter than twice the pyramid's lag budget; key layouts wider than 64 bits.

The tolerance and watermark settings stay in the FlexStream job config and do not appear here.

### 6.1 Measures: base, derived and lookups

Users list what they want to *read*. The system works out what to *store*.

```yaml
pyramid:
  grains: [1h, 1d, 1mo]
  constants:
    bits_per_byte: 8
    mega: 1.0e6
  lookups:
    bits_per_symbol:                 # code point -> bits per symbol; small and dense
      on_miss: alert                 # alert (default) | error | { default: 1.0 }
      values: { 4: 2.0, 7: 3.0, 9: 4.0, 2: 1.0, 3: 2.0 }
  measures:                          # base measures: aggregates over row expressions
    fl_bytes:   sum(fl_bytes)
    rl_bytes:   sum(rl_bytes)
    fl_symbols: sum(fl_bytes * bits_per_byte / lookup(bits_per_symbol, fl_mod_code_pt))
    rl_symbols: sum(rl_bytes * bits_per_byte / lookup(bits_per_symbol, rl_mod_code_pt))
    rows:       count()
  derived:                           # formulas over base measures; evaluated at read time
    fl_mbps:        { expr: "fl_bytes * bits_per_byte / epoch_seconds / mega / rows", unit: Mbps }
    total_msps_avg: { expr: "(fl_symbols + rl_symbols) / epoch_seconds / mega / rows", unit: Msps }
    fl_msps_window: { expr: "fl_symbols / window_seconds / mega", unit: Msps }
  rollups:
    - by: [macaddr]   measures: [fl_bytes, rl_bytes, fl_mbps, total_msps_avg]
    - by: [bsid]      measures: [fl_bytes, rl_bytes, fl_mbps, total_msps_avg]
```

**Base measures** are `agg(expression)` over a single raw row. The expression may use source columns, constants, lookups and the arithmetic and function whitelist below. Because it is evaluated *before* grouping, a lookup on a row-level column (`fl_mod_code_pt`) is exact in every cuboid, including cuboids that do not contain that column.

**Derived measures** are formulas over base measures, constants and reserved variables. They are evaluated per group from the stored (and merged) states at read time, using DataFusion expressions, and they are never stored. A derived formula may not reference raw columns or lookups. That rule prevents the classic error of applying a non-linear function after aggregation.

**Reserved variables.** `epoch_seconds` is the seconds covered by **one source row's epoch** (the manifest tier's `epoch_step()`), not the length of the shard file. For 1-minute epochs, one per shard, it is 60. With 10-second epochs in 1-minute shards it is 10, not 60. It is never hard-coded, so a change in the pipeline interval, or confusing shard length with epoch length, cannot silently corrupt results. `window_seconds` is the lattice file's window length.

**Dependency inference.** Listing a derived measure in a rollup stores exactly the base states it needs, once per cuboid, shared across every measure that uses them. Above, `macaddr` stores `fl_bytes`, `rl_bytes`, `rows`, `fl_symbols` and `rl_symbols`.

**Normalization.**
- `avg(x)` is sugar for `sum(x) / count()`.
- Constant factors are pulled out of aggregates (`sum(8 * x)` becomes `8 * sum(x)`), so `fl_mbps` needs only `sum(fl_bytes)` and `rows`, not a separate float state.
- Equal canonical expressions share one state, identified by the expression hash.

**Why both kinds exist.** The average per-row rate is `sum(rate) / count`, so it is a ratio of merged states, and merging hourly averages directly would be wrong. Symbols depend on a per-row mod code point, so they cannot be computed from `sum(bytes)` once the mod code is no longer in the group.

**Editing.** Derived measures are free to add or change, because no file contains them. They live in the pyramid manifest. Adding a derived measure whose base states already exist is instant. If it needs a base state that is not stored, only that state is backfilled as an overlay. Changing a base measure's expression or a lookup changes its hash. That is a spec change: new files use the new hash, old files keep theirs, and the planner never mixes the two inside one answer (MSR-E5).

**Function whitelist (v1):** `+ - * /`, parentheses, `abs`, `sqrt`, `ln`, `log10`, `pow`, `least`, `greatest`, `coalesce`, `nullif`, and `lookup(name, column)`. Everything must be deterministic. Division by zero yields NULL.

**Lookups** are small dense arrays (up to 65,536 entries) indexed by code point, applied as a vectorized gather. They are hash-pinned in the spec. A miss (an unseen code point) follows `on_miss`: by default the row contributes 0 and the miss is counted and alerted. General joins are not supported inside rollups.

---

## 7. Build system

### 7.1 Trigger

FlexDB listens for shard-created events on the dataset's write location and parses the epoch from each filename. Most pipelines write one epoch per shard, but the format allows 1..n epochs per file (for example six 10-second epochs in a 1-minute shard). The filename stamps the **shard's** window start, so the rule works at shard granularity either way. Each window has a **sentinel**, the last source shard of the window (the shard starting at `:59:00` for an hour of 1-minute shards). The rule:

> A window is ready when any shard exists whose window start ≥ its sentinel shard's window start.

Normally the sentinel itself triggers. If the sentinel is missing, any later shard does. For day and month grains, readiness is based on lattice files (7.2).

- The dispatcher enumerates every window from the last committed one up to the event's epoch, so a gap of several windows readies them all at once.
- Events for committed windows, duplicate events and out-of-order events are no-ops.
- If the stream stops entirely, the final window stays unbuilt and queries use the raw tail.
- For union manifests with several sources, each source applies the rule to its own filenames.

### 7.2 Task graph

- **Leaf task (1h):** reads the source shards for a fixed group of epochs through the dataset's own `TableProvider`, so every Flex format is supported, and writes a partial lattice.
- **Merge task:** merges partials (for the hour) or lower-grain files (24 hourly files for a day, the days for a month) into the window's lattice file.
- A day is ready when the hour-23 lattice (or any later one) exists **and every one of its 24 hourly windows is in a terminal state**: committed, or `DEAD` and acknowledged. A `DEAD` hour blocks the day until an operator requeues it. The only exception to write-once is an explicit, operator-triggered rebuild. Months follow the same rule.
- Large hours fan out into N leaf tasks plus one merge. Wall-clock time is the slowest leaf plus the merge.

### 7.3 Dispatcher

A stateless function. Given the spec and the observed object set, it computes which tasks are ready (task derivation is pure and deterministic). It runs as a small cloud function or a low-priority thread in any FlexDB pod. Firing twice is harmless.

### 7.4 Workers, claims and commit

The worker is the FlexDB binary in `pyramid-worker` mode, run on Cloud Run Jobs, Lambda or a Kubernetes Job through an executor interface (plus an in-process executor for development and tests).

1. **Claim:** conditional create of `_claims/{grain}/w{start}.claim` with a TTL. If a live claim exists, exit.
2. **Build:** write output to a temporary path.
3. **Verify:** conservation check (7.6) and structural validation.
4. **Commit:** publish with a create-if-absent write. The first commit wins and a duplicate is a no-op.
5. **Release** the claim.

Correctness comes from the commit being create-if-absent and the output being valid whichever worker wins. Claims only avoid wasted work and recover from crashed workers through TTL expiry. Temporary objects are never visible to readers.

### 7.5 State machine

```
PENDING → READY → SUBMITTED → RUNNING → VERIFYING → COMMITTED
                      │           │          │
                      └───────────┴──────────┴──► FAILED → (retry) → READY
                                                     └─► DEAD (retries exhausted)
```

Each transition is recorded in the ledger. A heartbeat plus lease expiry lets the reaper resubmit stuck work.

### 7.6 Retries, verification and audit

**Retry policy.** Exponential backoff with jitter, `max_attempts` default 4. Errors are classified: transient (timeout, throttling, preemption, lost worker) retry normally; out-of-memory retries one memory tier higher; deterministic (schema mismatch, corrupt shard) are not retried and escalate immediately.

**Conservation check.** The rollup's total count for a window must equal the row count of the source shards it read. A mismatch discards the output and fails the build.

**Audit.** Audit has two levels. When a window becomes ready, the expected shard filenames are derived and checked. Then, for each shard present, the leaf task compares the epoch count in the SHD4 header (and the `_epoch` values) with the manifest's `shard_epochs`, so a shard holding 5 of 6 epochs is detected. A missing shard or a missing epoch is a **data gap**: it raises an alert with the exact missing list, and the lattice is built anyway, with `present_epochs` recording what contributed. A missing sentinel is a gap with its own alert code. A failed audit probe (store error) retries and is never treated as "missing".

**Anti-entropy sweep.** A periodic job compares the expected windows with the committed ones, using deterministic paths and no `LIST`, to catch lost events.

---

## 8. Query planning

A query on the parent dataset is rewritten to the pyramid when all of these hold:

1. **Dimensions.** Every `GROUP BY` dimension is in a cuboid, or derivable from one through a hierarchy or projection map.
2. **Predicates.** Filters touch only dimensions (mapped to key masks) and time. Every dimension a query references, whether grouped or filtered, must be in one cuboid or in a finer cuboid it derives from. A query that crosses dimensions no single cuboid contains reads raw, as it would against any flat rollup table. Adding the cuboid is a one-line config change that backfills automatically, and the missed-opportunity log shows which cuboids are worth adding.
3. **Aggregates.** Each aggregate derives from stored states (`avg` from sum and count, `p90` from the sketch, `approx_distinct` from HLL). Derived measures are evaluated on the merged states after all files are combined, never averaged across files. Exact `COUNT(DISTINCT)` and exact percentiles never rewrite.
4. **Coverage.** The ledger shows committed windows for the range.

**Calendar-aligned decomposition.** The planner covers the time range with the coarsest files that fit (months, then days, then hours) and reads raw shards for ragged edges, the open tail, and any uncovered, `DEAD` or still-building windows. The result is the pyramid answer unioned with the raw answer for the remainder, so the stitched answer equals the raw-only answer for exact measures (PLN-S3).

- If a lattice file is missing or corrupt at query time, the query falls back to raw for that range, an alert fires, and the query still succeeds.
- `EXPLAIN PYRAMID` shows the chosen nodes. Result metadata includes `served_by` and, for approximate measures, `approx: true` with the error bound.
- Pausing a pyramid disables rewrites. The raw path is unchanged.

---

## 9. Observability and alerts

| Event | Severity | Content |
|---|---|---|
| Retry required | Warning | Attempt n of N, error class, worker and log link |
| Retries exhausted (`DEAD`) | Page | Dataset, grain, window, last error |
| Data gap | Warning | Missing epoch list, expected vs. present |
| Sentinel missing | Warning | Built from a later shard |
| Stuck claim reaped | Warning | Lost worker detected and task resubmitted |
| Conservation check failed | Page | Output discarded |
| Freshness lag breach | Warning | Committed coverage behind target |
| Lattice unreadable at query time | Warning | Fell back to raw |

- One alert per (window, incident), updated on each retry and resolved automatically on commit.
- Alert delivery failure never fails a build.
- **Metrics** (Prometheus, alongside the existing `/metrics`): windows by state, lag, retries, bytes read, build seconds, rewrite hit rate.
- **System tables:** the ledger is queryable, for example `SELECT * FROM system.pyramid_windows WHERE state <> 'COMMITTED'`.
- Operator commands: requeue, rebuild, pause, acknowledge.

---

## 10. Retention guard

Raw TTL belongs to FlexStream. FlexDB does not write metadata onto FlexStream's objects. Instead it validates at publish that `raw_ttl ≥ 2 × the pyramid's lag budget` and alerts when pyramid lag approaches the raw TTL. Pyramid files have their own retention per grain (for example 90 days of hours, 5 years of days).

---

## 11. Scalability

- Fan-out across windows, across leaf tasks within a window, and across grains.
- No central queue or scheduler. Shared state is one claim and one ledger object per task, so there are no hot keys. Workers scale with the number of ready tasks.
- Deterministic paths mean no directory listing on the hot path.
- Backfill uses the same machinery, newest windows first, throttled by `max_parallel` and a cost cap.
- Raw data is re-read once per rollup change. Adding a cuboid later is an overlay file for the window, built from the nearest ancestor where possible.

---

## 12. Failure modes

| Failure | Behavior |
|---|---|
| Worker crash mid-build | No partial object visible; claim expires; retried |
| Two workers race | One commit wins; the other detects it and exits cleanly |
| Duplicate or lost event | Duplicate: no-op. Lost: anti-entropy sweep |
| Object store error during audit | Retried; never treated as a missing epoch |
| Out-of-memory | Retried with a larger memory tier |
| Corrupt shard in source | Deterministic failure; escalates without retries |
| Conservation check fails | Output discarded; paged |
| Hour `DEAD` | Day blocked until operator acts |
| Lattice file corrupt at query time | Query falls back to raw; alert |
| Alert sink down | Build unaffected; failure surfaced as a metric |

---

## 13. Decisions made

1. One lattice file per (grain, window). Hour, day and month files are separate.
2. FlexStream owns the lowest grain. FlexDB owns the pyramid and builds the first level from raw shards.
3. Closure is determined from shard filenames: any shard with epoch ≥ the window's sentinel readies it. No published frontier, no wall-clock fallback.
4. Windows are write-once. Missing raw data is a data gap that alerts and does not block the build.
5. Failed build jobs retry, and every retry alerts.
6. A `DEAD` hourly window blocks the day build until an operator acts.
7. The tolerance and watermark configuration stay in FlexStream.
8. Measures are split into stored **base measures** (aggregates over row expressions and lookups) and read-time **derived measures** (formulas over base measures). The configuration defines both.
9. Cross-dimension queries are answered only when a cuboid containing all their dimensions exists (or one they derive from). This matches any flat rollup structure. Declaring the stream's key as a cuboid answers every coarsening of it, and adding any other cuboid is a one-line change.
10. Streams are assumed to be one row per key per epoch. The format and rules also support 1..n epochs per shard file.

## 14. Open items and risks

- **Unverified assumptions.** The JS and pyflex readers tolerate an extra header key. FlexStream writes shards atomically and in epoch order (violations show up as gap alerts). `object_store` conditional create works on GCS, S3 and local filesystem at the pinned version.
- **Optional settle delay** after the sentinel appears, to absorb ordering skew between parallel writers.
- **Sketch bloat** and the dense-versus-sparse choice for very high-cardinality cuboids. To be measured in the spike.
- **Calendar and timezone grains** (month lengths, week starts, DST for non-UTC pyramids).
- **Small coarse-grain files.** A target size and packing policy.
- **Key width.** Dimension sets over 64 bits need a two-word key.
- **Lookups that change over time.** A modulation table can change with firmware. v1 pins one version per spec, so a change is a rebuild. Time-versioned lookups are a future extension.
- **Expression-sum precision.** f64 with compensated summation is the default. `exact: true` scaled integers need a defined precision per expression.
- **Lookup size limit** (65,536 entries) and the function whitelist may need to grow.
- **Size versus tuned Parquet.** Raw lattice columns are probably larger than dictionary-plus-zstd Parquet rollups, because Parquet compresses sums and keys that raw columns store at full width. The lattice's structural savings (dimension strings once per dataset, dense ids, derived cuboids not stored, one object per window) are real but modest in bytes. Light encodings (delta and bit-packed sorted keys, frame-of-reference integer states, scaled-integer expression sums, decoded block-wise into a scratch buffer) are expected to bring the file to roughly 1.3× to 1.7× below tuned Parquet. They would break SHD4-reader compatibility (FMT-S1), so encoded files would carry their own version number. Decide after the spike measures it.
- **Planner correctness** is the highest-risk component and is covered by differential testing against raw queries.
- **Spike.** A throwaway encoder compares FlexLattice with separate SHD4 tables and tuned Parquet on bytes, object count, build cost and query latency. Pass criteria are agreed before the run (Phase 0 of the plan).

---

## Appendix A — Requirement IDs

Tests cite these IDs (`S` = success path, `E` = exception path). The test reviewer checks that every ID has at least one test.

| ID | Requirement |
|---|---|
| FMT-S1 | File is valid SHD4; existing readers decode the raw columns and ignore `lattice` |
| FMT-S2 | Encode then decode round-trips exactly for all cuboids and states |
| FMT-S3 | Every (cuboid, field) is one contiguous 64-byte-aligned span |
| FMT-S4 | Header totals match recomputed totals |
| FMT-S5 | `present_epochs` bitmap round-trips |
| FMT-E1 | Unknown lattice version rejected clearly; unknown extra fields ignored |
| FMT-E2 | Truncated file, short header or bad offsets return an error, never a panic |
| FMT-E3 | Out-of-range, overlapping or misaligned spans rejected at parse |
| FMT-E4 | Key layout mismatch with the dataset names the dimension |
| FMT-E5 | Corrupt content hash detected on verify |
| KEY-S1 | Pack and unpack round-trip for all dimensions; 0 is ALL |
| KEY-S2 | Cuboid derivable from the key mask |
| KEY-S3 | H3 parent by shift equals the library parent |
| KEY-S4 | Children of a parent are contiguous in sort order |
| KEY-E1 | Value wider than its field errors, never truncates |
| KEY-E2 | Member id 0 rejected |
| KEY-E3 | Layout over 64 bits rejected at config time |
| DIM-S1 | Ids are stable across base versions |
| DIM-S2 | Hierarchy parent arrays are total and acyclic |
| DIM-S3 | Output dimension columns share the base values buffer (zero-copy) |
| DIM-E1 | Member newer than the base version errors clearly |
| DIM-E2 | Concurrent base appends never reuse an id |
| DIM-E3 | Hierarchy cycle rejected |
| STA-S1 | Merge is associative and commutative for every state type (property test) |
| STA-S2 | `avg`, `p50`, `p90`, `approx_distinct` stay within declared error |
| STA-S3 | Merging with an empty state is the identity |
| STA-E1 | Merging states with different parameters errors |
| STA-E2 | Null, NaN and infinity follow the documented policy |
| STA-E3 | Count and sum overflow follow the documented policy |
| MRG-S1 | Streaming merge equals a reference hash merge |
| MRG-S2 | Merge memory is independent of group count |
| MRG-S3 | Canonical order gives byte-identical output for any worker or thread count |
| MRG-S4 | Projection-map rollup equals a direct group-by on raw |
| MRG-E1 | Unsorted input detected |
| MRG-E2 | Duplicate keys within one input run detected |
| MRG-E3 | Mismatched key layout versions error unless promotable |
| TRG-S1 | Sentinel arithmetic correct for 1h, 1d, 1mo including month lengths and leap years |
| TRG-S2 | A shard at the sentinel epoch readies the window |
| TRG-S3 | A later shard readies the window when the sentinel is missing |
| TRG-S4 | A gap across several windows readies all of them |
| TRG-S5 | Union manifests apply the rule per source |
| TRG-S6 | With multi-epoch shards, the sentinel is the last shard (by shard window start), not the last epoch |
| TRG-E1 | Filenames that do not match the pattern are ignored |
| TRG-E2 | Events for committed windows are no-ops |
| TRG-E3 | Duplicate and out-of-order events are harmless |
| TRG-E4 | Epochs before the pyramid start are ignored |
| AUD-S1 | A complete window raises no alert |
| AUD-S2 | Missing epochs raise a gap alert with the exact list, and the lattice is still built |
| AUD-S3 | A missing sentinel raises a distinct alert code |
| AUD-S4 | A shard holding fewer epochs than `shard_epochs` is reported as an intra-shard gap, and `present_epochs` records which epochs are missing |
| AUD-E1 | An audit store error retries and is never treated as missing |
| TSK-S1 | Task derivation is pure and deterministic |
| TSK-S2 | Leaf plus merge equals a single-task reference build |
| TSK-S3 | Day readiness requires all 24 hourly windows terminal; months likewise |
| TSK-S4 | Claims are exclusive; expired claims are reclaimable |
| TSK-S5 | Commit is create-if-absent; a duplicate commit is a no-op |
| TSK-E1 | Two racing workers: one commits, the other exits cleanly |
| TSK-E2 | A crash mid-build leaves no visible partial object |
| TSK-E3 | Temporary objects are never visible to readers |
| TSK-E4 | A `DEAD` hour blocks the day build; requeue unblocks it |
| RTY-S1 | Transient failures retry with backoff and jitter and then succeed |
| RTY-S2 | Out-of-memory escalates the memory tier |
| RTY-S3 | Each retry alerts; commit resolves the alert |
| RTY-E1 | Deterministic errors are not retried and alert immediately |
| RTY-E2 | Exhausted retries move to `DEAD` and page |
| RTY-E3 | A conservation failure discards the output and pages |
| RTY-E4 | A lost worker is reaped and resubmitted |
| PLN-S1 | Rewrite matches subset dimensions and derives through projection |
| PLN-S2 | Calendar-aligned decomposition covers the range exactly with the fewest files |
| PLN-S3 | Stitched pyramid and raw-tail answer equals the raw-only answer (differential) |
| PLN-S4 | `EXPLAIN PYRAMID` and result metadata report the nodes used |
| PLN-S5 | Approximate measures carry the flag and error bound |
| PLN-E1 | Exact `COUNT(DISTINCT)` and exact percentiles are not rewritten |
| PLN-E2 | A predicate on a non-dimension column prevents rewrite |
| PLN-E3 | Uncovered, `DEAD` or building windows fall back to raw |
| PLN-E4 | A corrupt or missing lattice file falls back to raw with an alert; the query succeeds |
| PLN-E5 | A paused pyramid leaves the raw path unchanged |
| CFG-S1 | A minimal config derives states, layout and tasks; `pyramid: auto` defaults apply |
| CFG-S2 | Catalog reload picks up a new rollup and schedules backfill newest-first |
| CFG-E1 | Unknown measure functions rejected with a clear message |
| CFG-E2 | Cardinality and raw-TTL guard violations rejected at publish |
| CFG-E3 | A grain chain that does not nest is rejected |
| CFG-E4 | A layout-changing spec edit bumps the version; old files stay readable |
| MSR-S1 | A base measure `sum(expr)` with a lookup is evaluated per row and merges additively |
| MSR-S2 | Constant factors are pulled out of aggregates; `sum(8*x)` shares the state of `sum(x)` |
| MSR-S3 | A derived measure computed from merged states equals the direct computation on raw (differential), including the average-of-averages case |
| MSR-S4 | Listing a derived measure in a rollup stores exactly its base states, shared states once |
| MSR-S5 | Editing or adding a derived measure needs no rebuild; a missing base state schedules an overlay backfill |
| MSR-S6 | Lookups are hash-pinned; identical inputs give identical output |
| MSR-S7 | `epoch_seconds` is the manifest's per-epoch step (60 s for 1-minute single-epoch shards, 10 s for 10-second epochs in 1-minute shards), never the shard length; `window_seconds` comes from the file |
| MSR-E1 | A derived formula that references a raw column or lookup is rejected |
| MSR-E2 | A cyclic or undefined measure reference is rejected |
| MSR-E3 | Division by zero in a derived measure yields NULL, not an error or infinity |
| MSR-E4 | A lookup miss follows `on_miss` (alert, error or default) and is counted |
| MSR-E5 | Files with different expression or lookup hashes for the same measure are never mixed in one answer |
| MSR-E6 | A function outside the whitelist, or a non-deterministic one, is rejected |
| MSR-E7 | NaN and overflow in expression sums follow the documented policy |
| OBS-S1 | Ledger queryable as a system table; metrics exported |
| OBS-S2 | Freshness lag computed correctly |
| OBS-E1 | Alert sink failure does not fail the build and is surfaced as a metric |
