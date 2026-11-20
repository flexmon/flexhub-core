# Changelog

Notable changes to the **engine** — the crates in this workspace.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

This file is keyed to the **engine version** in the root `Cargo.toml`, which every
crate shares via `version.workspace = true`. That number moves on exactly one
occasion: an open-source publish. It is not a release number, so this file does
not gain an entry per shipped release — most releases carry engine changes under
an unchanged engine version.

> **Looking for release notes?** They are not here. A distribution's release
> notes live with the distribution, which owns the release numbering and pins the
> engine commit it shipped. This file is the engine's own history, for people
> consuming the engine directly.

---

## [Unreleased]

### Added

- **flexdb-wasm Arrow datasets** — `openArrowDataset(name, ipcBytes, retain?)`
  stores a query result (e.g. a FlexDB `/query` Arrow IPC response) in the
  FlexStore as a SQL table under the store's budget, eviction, holds and
  `stats()`. A stream payload is decoded in place, so the only copy is the one
  into wasm. `appendArrow` and `trimArrow` slide a live window inside the store
  without re-registering the table; `retainArrowDataset` / `releaseArrowDataset`
  hold it. `closeDataset` frees either kind. `FlexWorkerEngine.openArrowDataset`
  / `appendArrow` (and `callTransfer`) transfer the bytes to the worker instead
  of copying them. `registerArrowIpc` now creates the schema of a qualified name.
- **flexdb-wasm `filterPlacement(sql, predicate)`** — whether filtering a
  query's output selects the same rows as injecting the predicate at its tables'
  scans, decided by DataFusion's optimizer (pass-through columns and GROUP BY
  keys pass; aggregated, computed and windowed outputs do not). Queries with a
  LIMIT are always refused: DataFusion 46 pushes filters below a top-N sort.

- **flexstream `acoustic_locate`** — new stage: locates and tracks sound sources
  from many fixed acoustic sensors' detections (arrival time on a shared clock,
  level, frequency, classifier) per slot of event time. Fixes by time difference
  of arrival in 3D (linearised minimal sets from the sensors nearest the first
  hearing, weighted least squares, leave-one-out outliers), checked against
  negative evidence (working sensors nearby that heard nothing) and the Doppler
  shifts of one moving source, which also give a new track its velocity. Kalman
  tracks claim their own sounds first from their predicted position — what keeps
  a dense stream of sources apart — and are classed (drone / decoy / missile by
  speed, classifier vote and Doppler-corrected source frequency) with a predicted
  target and ETA. Emits `tracks` (tentative, tracking, coasting), `contacts`
  (sensor → track) and/or `fixes`.
- **flexstream `thermal_triangulate`** — new stage: fuses the heat peaks of many
  moving thermal sensors into located fixes per slot of event time (3D ray
  association and least-squares intersection with per-ray noise), classifies
  them, scores anomalies from GeoJSON zones and per-place state (stationary,
  growing fire, crowd, unclassified), and emits fixes and/or one row per H3 cell
  (`h3_cell_id` UInt64) for `window_assign` → H3F. Per-place dwell counts only a
  steady presence, so passing traffic is not a stationary source; classes can
  require a dwell (`min_dwell_s`; fire: 5 s).
- **flexstream `anomaly_score`** — new stage: per-key statistical baselines on
  numeric columns (exponentially weighted mean/variance in event time or per
  sample), scoring each row before it is learned: z, one-sided CUSUM for slow
  drifts, and a peer-group z (`peer.key`, e.g. every unit on the same ship).
  Appends `<metric>_z` / `_cusum` / `_peer_z`, `anomaly_score` (0..1) and
  `anomaly_reason`; `skip_when` / `settle_when` conditions; `emit: anomalous`
  keeps only flagged rows. Departures are learned clipped to the threshold.
- **Fix: one-epoch GFB files had no geometry** — a GFB output with one epoch per
  file (`shard_period` = `epoch_interval`, and the unmerged per-partition path)
  wrote its batch without building `longitude` / `latitude` [/ `altitude`] from
  `geometry.position_columns`, so FlexDB read every position as (0, 0) and Globe
  Trotter found none. The one-epoch path now adds them as the multi-epoch path
  does (`flex_format::encode::encode_record_batch_with_geometry_as`); a missing
  position column is an error.
- **flexstream `track_behaviour`: open alerts restate every `repeat`** — a sweep
  restates any open alert its rule has not re-evaluated (e.g. a lane departure only
  re-checks on entering a new cell), so windowed consumers see each open alert in
  every window.
- **flexstream `h3_enrich` `format: uint64`** — a level can be written as the
  64-bit index (`UInt64`) instead of the hex string: the H3F key (`h3_cell_id`)
  and a `window_assign` group key, so positions can be counted per cell into H3F.
- **flexstream `track_behaviour`** — new stage: behaviour rules over moving
  entities, emitting alert rows (`start` / `active` every `repeat` / `end`):
  dark periods scored by learned per-cell coverage and receiver-network zones;
  loitering and encounters (spatial hash) outside excluded zones; GeoJSON zone
  rules by type and status; lane departures against charted lanes and learned
  transits; position jumps (a one-report glitch is dropped, a consistent
  displaced track is raised); identity changes. Zones from GeoJSON polygons or
  points with a radius.
- `derive` `CONCAT` takes any number of arguments (at least 2), mixing columns
  and quoted literals in any order: `CONCAT(site, ':', unit, ':', slot)`. This
  builds a single key column from several columns, e.g. for `entity_key`.
  Quoted literals may contain `,` or `)`. Columns may be of any type castable to
  text, including dictionary-encoded strings. The result is null if any column
  is null. `CONCAT('mcast_', sdfid)` works as before; the one change is that an
  unquoted argument is now always a column name (previously an unquoted first
  argument was read as a literal).

- FlexDB query attribution: `/metrics` gains `flexdbq_query_total{table,user,status}`
  (queries per referenced table, caller and outcome) and each query logs the
  tables it read. The caller is the `X-User` request header (sanitized, at most
  64 characters) or `anonymous`; `Authorization` is never read, so no credential
  reaches logs or metrics. `--enable-query-attribution=false` turns it off (the
  SQL is then not planned a second time to find tables), `--attribution-user-mode
  anonymous` ignores request headers, and `--attribution-max-cardinality`
  (default 10000) bounds the number of tracked (table, user, status) series;
  queries past the bound are counted in `flexdbq_dropped_total`. Table names come from DataFusion's own plan walk,
  including subqueries.
- FlexStream Kafka property passthrough: an optional `kafka:` block on any
  source (`source`, `sources`, `union_sources`) or `loopback` entry passes
  native librdkafka properties straight to the client — `connection:` for every
  client, `consumer:` for sources, `producer:` for loopbacks — so a new Kafka
  setting needs no code change. `kafka.tls_verify` overrides the auth
  provider's TLS certificate verification per source or loopback; when unset,
  the provider's setting is kept. The block is optional and changes nothing
  when absent or empty. Passthrough is for tuning: keys owned by the auth
  provider (`bootstrap.servers`/`metadata.broker.list`, `sasl.*`, `ssl.*`,
  `security.*`), by a dedicated pipeline field (`group.id`, `auto.offset.reset`,
  the fetch keys, the loopback producer keys and their aliases), by the engine
  (offset commit) or by the per-pod `group.instance.id` are rejected at load,
  at every level.
- Loopback `queue_max_messages` overrides the producer queue depth (default
  5M), ported from the standalone flexstream repository.
- SHD4 shard format (`flex_format::shard_v4`, spec in
  `docs/architecture/formats/shd4.md`), the shard format every writer
  produces: FlexStream, FlexLog, pyflex, and flex-format's `encode_shard`,
  `encode_record_batch` and `encode_multi_epoch_shard` (files named `.shd4`;
  FlexStream's `output.shard_format` defaults to `shd4`). Columns are stored as
  64-byte-aligned Arrow buffers, each raw, LZ4 or ZSTD, and numeric nulls
  survive. `encode_shard_v4` with `EncodeOptionsV4` / `CodecPolicy` controls
  the codecs. The format-neutral API lives in `flex_format::shard`
  (`read_flex_base`, `read_shard_index`, `load_columns_selective`,
  `decode_column_payload`, `ShardIndex`, `ShardVersion`), which FlexDB, pyflex
  and flexdb-wasm read through.
- Shards store `List<Struct<..>>` columns by shredding them into one `list_*`
  column per struct member plus a `struct_groups` header entry, so a
  `shape: struct` pipeline can write to BigQuery and GCS at the same time.
  Readers predating the change ignore `struct_groups`, see the flat member
  columns, and keep working. Streaming manifests declare the column as
  `list_struct` with a structural `fields[]` member list.
- `json_unnest` column paths accept bracket-quoted keys, `$["a.b"]` or `$['a.b']`,
  which address one object key verbatim even when it contains dots or other path
  characters, e.g. `$["access_network.name"]` or `$.nested["k.d"]`. Plain dotted paths
  and array indices resolve exactly as before. A quote not closed by `]` is not a
  quoted segment. Only column paths accept them; `array_path` is unchanged.
- `json_unnest` column paths accept array indices, e.g.
  `$.data.stats.devParams.stats[0].rfPower`. Paths without brackets resolve
  exactly as before. An out-of-range index, or an index on a non-array, yields
  NULL.
- FlexStream writes multi-epoch GFB shards: GFB output with `shard_period`
  longer than `epoch_interval` (e.g. 60 s shards of 10 s epochs) assembles the
  epoch windows into one epoch-major file per shard, instead of one file per
  window. Readers interpolate positions across a shard's epochs. The
  `gfb-streaming` manifest gains `live.shardInterval` (seconds per file);
  `live.epochInterval` remains the epoch. Limitation: with `late_records`
  enabled, late data for a multi-epoch dataset is written as single-epoch late
  files, which FlexDB's multi-epoch discovery does not read.
- The multi-epoch transposer writes the entity-key column, and carries
  positions over for entities silent in an epoch: forward from the previous
  epoch (or the previous shard), back-filled for leading epochs. An entity no
  longer sits at (0, 0) before its first report in a shard.
- Multi-epoch streaming files in every format. FlexStream assembles MFB and
  H3F output into multi-epoch files as it does GFB (H3F keys entities on
  `h3_cell_id`; multi-epoch MFB requires `entity_key` and names it as the
  manifest's `entityKey`). FlexDB's streaming discovery expands
  `live.shardEpochs` for MFB, H3F and DGF as well as GFB, through one shared
  helper. The timing contract (`epochInterval` per epoch, `shardEpochs` per
  file, `shardInterval` per file, entity order per file, missing sample = null)
  is written up in `docs/architecture/formats/flex-manifest-architecture.md`.
- `h3f_to_record_batch_with_count` and `dgf_to_record_batch_with_count` take
  the shard's entity count from the caller (the SHD4 header's `entity_count`).
- FlexStream writes DGF (DGGRID polygon cell) streaming output: `output.format:
  dgf`, single- or multi-epoch like H3F, one `{prefix}-w{window_start}.shd4`
  file per window keyed by `_dg_cell_id` (uint64). The cell id is read from the
  data (`output.dgf.cell_id_column`, default `_dg_cell_id`) — FlexStream does not
  compute DGGRID cells — and config validation rejects a conflicting
  `entity_key`, `geometry`, or a non-uint64 / temporal key; a batch without the
  cell id fails the write. The `dgf-streaming` manifest names `entityKey:
  {"name": "_dg_cell_id", "type": "uint64"}` and, from `output.dgf.grid`, the
  cells' geometry dataset as a top-level `grid`. H3F output passes
  `output.h3f.grid` / `output.h3f.mesh` through to its manifest the same way.
  No base or mesh file is written.

### Changed

- The multi-epoch transposer names GFB position columns `longitude`,
  `latitude`, `altitude` (was `_longitude`, `_latitude`, `_altitude`), the names
  flex-format's own GFB reader looks up.
- FlexStream writes `live.shardEpochs` / `live.shardInterval` only when the
  multi-epoch assembler is active (GFB, MFB, H3F or DGF with `merge_partitions` on
  and `shard_period` longer than `epoch_interval`). A GFB pipeline with
  `merge_partitions: false` wrote them although its files hold one epoch each.
  Pipeline configs are validated at load (and by `--dry-run`).
- SHD4 writers put NaN in the value slots of a float column's null rows (the
  validity bitmap is unchanged), so a reader viewing the values alone sees "no
  data".
- FlexDB's `effective_epoch_interval()` follows the legacy rule for streaming
  manifests: `live.shardEpochs > 1` without `live.shardInterval` means
  `live.epochInterval` is the file length, and the epoch step is
  `epochInterval / shardEpochs`. Manifests with `shardInterval`, or without
  `shardEpochs`, are read as before.

### Fixed

<<<<<<< HEAD
- FlexStream `window_assign` groups by UInt64 columns (e.g. an H3 cell id a
  stage computed); such a key used to read as NULL and collapse every row of a
  window into one group.
- FlexStream `window_assign` and `expression` read Float32 columns (Avro
  `float`); their values used to read as 0.
- FlexStream `type_cast` casts UInt64 to Int64 (same bits), for sinks with no
  unsigned 64-bit type such as Avro `long`.
- FlexDB serves `h3f-streaming` and `dgf-streaming` tables with the H3F / DGF
  providers (`h3_cell_id` and all); they used to be read as MFB.
=======
- FlexLog receiver mode writes `<pipeline>.manifest.json` beside the first
  shard it flushes, if none exists. A pipeline served only by a receiver (the
  distributed agent → receiver topology) wrote shards but no manifest, and
  FlexDB skips a table with no manifest, so its logs were not queryable. An
  existing manifest is never overwritten (`GcsWriter::ensure_manifest`).

>>>>>>> develop
- FlexDB's catalog matches `h3f-streaming` and `dgf-streaming` manifests (the
  formats FlexStream writes) to the `h3f` / `dgf` catalog formats; directory
  discovery skipped them.
- The streaming manifest no longer declares an unrecognised list inner type as
  `list_string`, which had silently mistyped struct-array columns.
- FlexDB `now()` is Stable and folds to the query start time at planning, so
  `_epoch_start >= now() - INTERVAL …` is pushed into the scan and prunes
  shards. It was Volatile, never folded, and every time-scoped query read the
  whole dataset. Every `now()` in one query now returns the same value.
- FlexStream's `lag` stage honours `state_ttl` in seconds, as documented. The
  eviction threshold subtracted the raw value from a millisecond epoch, so
  `state_ttl: 1200` retained state for 1.2 s: any entity reporting less often
  lost its previous value and its next delta was emitted as 0 — silently
  undercounting every counter derived by `lag`. (`array_collect`,
  `stateful_pivot` and `table_join` subtract their `state_ttl` the same way and
  should be checked against their documented units.)
- The multi-epoch transposer accepts a dictionary-encoded entity key (an
  `enum32` column, which a key needs past 65,535 distinct values) instead of
  rejecting anything but Utf8.
- FlexStream publishes its Kafka partition count for consumers that do not
  seek at startup (`startup_mode: earliest-offset`, no checkpoint), and after
  rebalances. The count had been published only by the startup seek path, so
  such pipelines reported 0 partitions, the merge writer's per-window quorum
  never completed, and every merged window waited for its 2 × `shard_period`
  timeout before being written.
- FlexDB's shard prefetch depth is configurable (`FLEXDB_SHARD_PREFETCH`,
  default 64 — unchanged). Each in-flight shard is held decoded, so scan memory
  grows with prefetch × decoded shard size; lower it where memory is tight.
- FlexDB serves static files when `FLEXDB_UI_DIR` is set: any path no API
  route claims is served from that directory, so browser UIs (the FlexDB query
  UI, a WebGPU globe bundle) can be hosted on the same origin as `/query`.
  API routes always take precedence; unset, behaviour is unchanged.
- The FlexDB query UI defaults its endpoint to its own origin when served over
  HTTP.
- FlexDB reads multi-epoch GFB shards: streaming discovery uses the manifest's
  `shardEpochs` so each epoch gets its own `_epoch`; static and entity-key
  columns are sliced per epoch; and a `COUNT(*)`-only projection counts one row
  per entity per epoch.
- H3F and DGF streaming shards with several epochs and no base file are read
  with the file's entity count; the readers had inferred it as rows /
  (epoch index + 1), which is right only for single-epoch files. FlexDB's MFB
  provider divides a multi-epoch file's rows by its epoch count (also in the
  `COUNT(*)`-only path), and H3F reads static columns stored in a streaming
  shard instead of only the base file's.
- An MFB manifest whose `entityKey` is also declared as a temporal column no
  longer produces a duplicate field in FlexDB.

---

## [1.0.0] — not yet published

The engine's public numbering starts here.

### Changed

- **Version reset to 1.0.0.** The workspace previously carried `2.3.0`, inherited
  from the single-version scheme it was extracted from. That numbering belonged to
  a product, not to this engine, and continuing it would have implied a lineage
  and a compatibility story this engine has not made. The engine now numbers
  itself from 1.0.0 and moves only when it is published.

  This is a renumbering, not a rollback: no code was reverted. The version is
  compared for **equality, never ordering** (`engine/auto_tuner.rs`), so moving
  "down" is safe — the one effect is that persisted auto-tuning profiles are
  invalidated and every pipeline re-calibrates once on next start.

### Added

- **Runtime version reporting.** `flexdb::ENGINE_VERSION` and
  `flexdb::product_version()`; `GET /health` returns `engine_version` and, when the
  binary was packaged into a distribution, `product_version`. `flexstream` and
  `flexlog` report both on their startup lines. The product version is read from
  `FLEXHUB_PRODUCT_VERSION` at runtime — it cannot be compiled in, because a
  packaged build roots its workspace here.

### Engine work since the extraction (2026-09-03)

Carried in the 1.0.0 tree; listed for readers tracking the engine rather than a
release.

- **Geometry** — GeoArrow polygon and multipolygon column types in `flex-format`;
  canonical region boundaries stored as multipolygons; flexdb UDFs for exact
  containment and re-polyfill over stored geometry; dual-type H3 cell arguments;
  coordinate range-checking before h3o.
- **flexstream `table_join`** — new stage: accumulates rows, detects key
  completeness, builds a merged batch with deterministic column order, evicts
  incomplete keys on epoch flush, honours TTL, and validates its config at startup.
- **flexstream `array_collect`** — all 16 element types; `mode: batch`, `carry:`
  and `shape: struct` for BigQuery; groups on timestamp and dictionary keys while
  preserving key/carry types; passes through sub-tables that lack key/carry columns.
- **flexstream sinks** — `bq_sink` auto-creates REPEATED and RECORD columns;
  BigQuery Storage Write API row errors are logged; merged `List` columns stay
  native instead of being stringified to JSON; `late_records` on/off with one
  `-late/` shard per epoch.
- **flexdb** — multi-tier caching with affinity routing and REST observability;
  `FixedSizeList` columns serialize over the JSON query API; table-named manifests
  are allow-listed in the catalog file set; multi-tab query editor with boundary
  and H3-cell plotting.
- **flexlog** — the suppression engine handles numbers and dates.
- **CI** — hygiene gate required before dispatch; publishable tree assembled with
  `tar` rather than `rsync`; the diff base failing open; the full test matrix on
  every branch with a branch-keyed concurrency group.

---

## Pre-extraction history

The entries below predate this repository. They use the **old single-version
numbering** — the one this engine deliberately stopped continuing at 1.0.0 — and
describe the combined tree the engine was extracted from. Kept for reference; do
not read them as engine versions.

---

## [2.0.0] - 2026-08-14

### Platform

- **Monorepo consolidation** — `flex-format`, `flex-rca`, `flexdb`,
  `pyflex`, `flexlog`, and `flexstream` unified into a single Cargo workspace.
  All cross-crate path dependencies are now resolved within the workspace; no external
  repo clones are needed to build any crate.
- **Single platform version** — all crates share the version defined in the workspace
  root `Cargo.toml`. Bump it once; every crate moves together.
- **Unified CI** (`.github/workflows/github-actions.yml`) — a single workflow detects which crates
  changed and runs only the affected tests, respecting the full dependency graph.
  A change to `flex-format` automatically triggers downstream tests for `flexdb`,
  `pyflex`, `flexlog`, and `flexstream`.
- **Deployment separation** — Kubernetes manifests, chaos scripts, and generated
  data artifacts removed from the source tree. See `docs/deployment-separation.md`.

---

## Pre-monorepo history

The entries below summarise the last release of each crate before the monorepo
consolidation. They are included here for reference; the individual changelogs in the
original repos remain the authoritative history for those releases.

### flex-format 1.1.0 (2026-07-27)

- **List / repeated column support in SHD3** — `list_<type>` columns (e.g. `list_int32`,
  `list_string`) decode to Arrow `List<inner>`. Null lists and null elements supported.
  Surfaced through all four read projections: MFB, GFB, H3F, DGF.
- `source: Option<String>` on `ColumnTypeSpec` for column renames.
- Roundtrip test suites for list columns across all four format types.

### flexdb 1.1.0 (2026-07-31)

- **Schema-qualified tables** — `schema.table` addressing with per-catalog schema isolation.
- **Catalog include + hot-reload** — `include:` composable catalogs; live reload on file
  change without restart.
- **Union multi-source shards** — `filePatterns` + `baseDir` for UNION ALL across multiple
  feeds from a single manifest entry.
- **SQL views** — `views:` block in catalog YAML; `for_each` template expansion.
- **`GET /catalog/tree`** — full catalog include hierarchy as JSON.
- **PyFlex SHD3 snapshot support** — multi-shard static datasets via wildcard paths.

### flexstream 2.1.0 (2026-08-04, develop-2.0.1 → preprod-2.1.0)

- **`union_sources` restored** — multi-topic Kafka union consumption with per-source
  schema routing via `source_index`.
- **`INT()` cast expression** — new expression function for numeric-to-integer casts.
- **List/REPEATED type support** — GCS, BigQuery, and Kafka sinks handle `List<T>` columns.
- **General-purpose L1 stages** — reusable L1 pipeline stages added to engine core.
- **BQ metrics for L1 pipelines** — BigQuery Storage Write API row metrics exposed.
- Bug fixes: `array_enrich` JSON-encoded arrays, Utf8→List coercion before writes,
  source renames before GCS encoding, stream join list column type inference,
  secondary consumer schema_id decode, Avro array type decode, shard `window_start`
  epoch-grid alignment, streaming manifest rebuild at startup.
- `FLEXHUB_TAG` is now declared in `envs/{dev,preprod,prod}/global.env`.
