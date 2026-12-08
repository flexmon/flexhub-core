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

### Changed

- A librdkafka `BrokerTransportFailure` global error (one broker dropped its connections — a rolling
  broker restart — and librdkafka reconnects on its own) logs at `warn` instead of `error`. Every other
  global error, including `AllBrokersDown` and authentication failures, still logs at `error`.

### Added

- `derive` has `JSON_SET(json_col, 'key', value_col)`: sets a string key in a JSON-object
  column. A new key is appended to the original text (key order and formatting kept); a
  null value leaves the row unchanged, a null JSON becomes a one-key object, and text that
  is not a JSON object passes through.
- Per-source consumer stall detection. Every Kafka consumer (primary, union and
  join sources) tracks its own progress, and `/healthz` returns 503 when a source
  is stuck: its consumer exited or hit a fatal librdkafka error (e.g.
  FencedInstanceId), it has had no partitions for longer than
  `STUCK_THRESHOLD_SECS`, or it has received nothing for longer than that while
  the broker reports unread messages for it (`fetch_watermarks`, asked only of an
  idle source, at most once a minute), or it is idle and that broker query has
  itself been failing for longer than the threshold (librdkafka 2.12+ can drop
  every broker and stop re-bootstrapping after a Metadata response listing no
  brokers, confluentinc/librdkafka#5301). A consumer that exited or hit a fatal error (also while still waiting for its
  first assignment) fails `/healthz` at once, without the 300 s warm-up. Waiting on a full channel (backpressure)
  and quiet topics count as healthy. New gauges `flexstream_source_seconds_since_message`,
  `flexstream_source_assigned_partitions`, `flexstream_source_unread_messages` and
  `flexstream_source_stuck`, labelled by `{source, topic}`. Test hook
  `FLEXSTREAM_TEST_PAUSE_SOURCE=<source>[:after_secs]` pauses one consumer, where `<source>` is the
  gauge label (`0`, `1`.., or `join:<alias>` for join sources).
  `STUCK_THRESHOLD_SECS=0` turns the restart off (`/healthz` stays 200 and logs the
  stuck source as a warning; the gauges keep reporting), an escape for a job that
  restarts in a loop.
- A source with no partitions for 60 s compares the group's members subscribed to
  its topic with the topic's partition count, and warns when there are more members
  than partitions (those members never get a partition, so the liveness check would
  restart them repeatedly). Checked at most every 5 min; classic group protocol only.
- `KAFKA_CLIENT_RACK` sets the consumers' `client.rack` (fetch from the in-zone
  replica, leader or follower). `auto` reads the node's zone from the GCE metadata
  server on every process start (e.g. `us-east4-a`, matching brokers that use
  `topology.kubernetes.io/zone` as `broker.rack`); a lookup failure logs a warning
  and leaves it unset. Unset keeps the previous behaviour.
- `KAFKA_GROUP_INSTANCE_ID=none` (or empty) turns static group membership off.
  Recommended with `group.protocol=consumer`, which fences a member rejoining with a
  still-registered id (`UNRELEASED_INSTANCE_ID`).
- Checkpoints record an event-time watermark per `(topic, partition)`
  (`kafka_topic_watermarks`). On restart each latest-offset source is judged
  against its own `max_replay_seconds`: only the stale partitions seek to End and
  the fresh sources replay from their checkpoint offsets
  (`checkpoint_recovery_total{result="stale_seek_end_source"}`). Checkpoints
  without the field use the previous job-wide decision.

- `state_bootstrap` can read from BigQuery: `source: bigquery` with `project` and
  `schema` (the dataset) instead of `url`. Tables are read as
  `` `project.dataset.table` ``; `where` is passed through as BigQuery SQL.
- `direct_state_update` `updates:` entries take `source_index`, which matches the
  batch's `__source_index__` (0 = primary source, N = `union_sources[N-1]`), so an
  event source in a union can keep a state table current. New
  `pass_through_unmatched: true` forwards batches no update matches instead of
  dropping them, so the primary source can flow on to `enrich`.
- `startup_replay_seconds` on any source starts the consumer that many seconds
  back (`offsets_for_times`) instead of at the tail, to cover the gap between a
  `state_bootstrap` snapshot and consumer start.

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
- `direct_state_update` per-batch diagnostics log at `debug` instead of `warn`.

### Fixed

- `/healthz` never failed: its stuck check read `last_consumed_at` and
  `startup_at`, which nothing wrote. It now uses the per-source check above, with
  `STUCK_THRESHOLD_SECS` defaulting to 180 s (was 600 s). Detection plus three
  failed probes and the restart add ~75 s, so the restart lands at ~255 s, below
  the default `max_replay_seconds` (300 s), and replays instead of seeking to End.
- Restarting a union job after one source stalled replayed that source's whole
  backlog into windows already written. The checkpoint watermark was keyed by
  partition only, so with single-partition topics the job looked as fresh as the
  last source to send a batch.
- `state_enrich` logged per-batch diagnostics at WARN (every call, every state
  field, and a ~5 KB full-schema dump per batch) and `type_cast` logged every cast
  at INFO: ~3.5 MB/min on a mach3 job, so pod logs rotated within a minute or two.
  They are now `debug` (schema dump `trace`), and the every-500-calls state-map
  coverage scan only runs when debug logging is on.
- The "Consumer IDLE" log now reports the topic, the source index and the
  assigned partition count; its `partitions` field counts only partitions with
  buffered rows.

- FlexStream no longer drops a whole JSON document because it contains an
  integer wider than 64 bits (e.g. `18446744073709552000`, a u64 sentinel
  rounded through a double). Such values now parse as `f64`, in `json_unnest`
  and every other simd-json stage. Rows that still fail to parse are logged at
  `warn` and counted in `flexstream_warnings_total{category="json_unnest_parse"}`
  instead of being skipped with only a debug log.
- FlexStream's per-table manifest for a `json_unnest` sub-table names that
  table's files. A sub-table manifest is cloned from the pipeline-level one and
  only `table` was replaced, so `live.filePattern` stayed `{pipeline}-w…`
  while the shards are `{pipeline}-{table}-w…`: readers built file names that do
  not exist and found no data (FlexDB returned 0 rows for such tables).
  `StreamingManifest::retarget_table` recomputes
  both patterns, and the one-shot column backfill now applies it to an existing
  per-table manifest too, so manifests already written wrong are repaired on the
  next start of the pipeline.
- FlexLog receiver mode writes `<pipeline>.manifest.json` beside the first
  shard it flushes, if none exists. A pipeline served only by a receiver (the
  distributed agent → receiver topology) wrote shards but no manifest, and
  FlexDB skips a table with no manifest, so its logs were not queryable. An
  existing manifest is never overwritten (`GcsWriter::ensure_manifest`).

- FlexDB's catalog matches `h3f-streaming` and `dgf-streaming` manifests (the
  formats FlexStream writes) to the `h3f` / `dgf` catalog formats; directory
  discovery skipped them.

- Rows from window groups restored after a restart keep their text Last/First
  values (e.g. `source_type`), their Mid value and their COUNT DISTINCT sets. The
  SIGTERM checkpoint only stored numeric accumulator fields, so those came back
  NULL / reset on every restart of a windowed job. They are now written to a
  `window-extras` sidecar file and applied right after the window restore; older
  checkpoints restore as before and older images ignore the file (CPENG-1281).
- The shared state behind `slot_window_state_update`, `direct_state_update` and
  `state_enrich` is saved with every checkpoint and loaded back on restart. It
  was memory-only, so each restart left state-enriched fields NULL until every
  key reported again. Pipelines without those stages write no extra file.
- `shared_state_ttl_secs` is applied: every 60 s, shared-state entries not
  updated within the TTL are evicted, and entries already that old are skipped
  on restore. It was documented but never used, so the maps only grew. `0`
  (the default) still means no eviction.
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
