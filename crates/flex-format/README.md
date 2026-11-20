# flex-format

The `flex-format` crate provides the encoders and decoders for all file formats in the Flex ecosystem.

Whenever data is serialized or deserialized across the platform, this library handles the conversion between in-memory Apache Arrow record batches and the on-disk binary format:

- **Encoding:**
  - [FlexStream](../flexstream/README.md) consumes live telemetry from Apache Kafka, groups events into time windows, and uses this library's encoders to write `.shd4` binary files to cloud storage.
  - [FlexLog](../flexlog/README.md) harvests Kubernetes container and host logs at the node level, normalizes message patterns, and uses this library's encoders to serialize structured log records and neural vector embeddings into LogFlex (`.shd4`) files.
  - [PyFlex](../pyflex/README.md) exposes Python encoding functions (`pyflex.encode_shard()`), allowing data science pipelines and ETL notebooks to convert Polars DataFrames and PyArrow Tables directly into SHD4 shard bytes.
- **Decoding:**
  - [FlexDB](../flexdb/README.md) reads `.shd4` files from cloud object storage or local disk, decoding them directly into Apache Arrow arrays to execute vectorized SQL queries using Apache DataFusion.
  - [PyFlex](../pyflex/README.md) embeds this library's decoders within its native Rust extension to read `.shd4` files directly into memory, transferring buffer pointers to [Polars](https://pola.rs/) DataFrames and [PyArrow](https://arrow.apache.org/) Tables via the Arrow C Data Interface without copying.

---

## Supported Formats

All recurring time-series shards across the Flex platform use one columnar shard format, **SHD4** (`.shd4`). Each format represents a domain specialization with its own schema rules, coordinate representations, and indexing contracts:

| Format | Manifest `format` | Data Model | Typical Use |
|---|---|---|---|
| **MetricFlex** | `mfb-streaming` | Pure scalar time-series arrays | System metrics, bandwidth counters, interface telemetry |
| **GeoFlex** | `gfb-streaming` | Trajectory kinematics & coordinate deltas ($dX, dY$) | Aircraft flight paths, vessel tracks, vehicle fleets |
| **H3Flex** | `h3f` / `h3flex-sharded` | Hexagonal spatial grids (Uber H3 cell indices) | Regional heatmaps, coverage maps, spatial demand aggregation |
| **DGFlex** | `dgf` / `dgflex` | Discrete Global Grid Systems (DGGRID / ISEA) | Equal-area global cells, atmospheric models, environmental grids |
| **LogFlex** | `logflex-streaming` | Structural templates & dense vector embeddings | Cluster log harvesting and automated incident correlation |

### Geospatial Meshes & Base Files
- **Client GPU Meshes (`.h3f.gz`, `.dgf.gz`):** Discrete global grid formats (H3Flex and DGFlex) represent cells as 64-bit integers (`uint64`). Their geometric cell boundaries do not live in data shards; they are stored in separate pre-tessellated mesh files referenced by the manifest (`mesh` field) for direct WebGPU and map rendering. Note that `flex-format` encodes and decodes tabular telemetry data, not GPU meshes.
- **Base Files:** In trajectory datasets (GeoFlex), unchanging feature metadata or static station attributes can be stored in an optional base file referenced by the manifest (`base` field; a `.gz` name is gunzipped on read), allowing recurring shards to carry only changing kinematic or metric columns. A base file is itself an SHD4 shard (`shard::read_flex_base` reads it).

---

## How the Binary Encoding Works

The SHD4 shard format is built around three concrete design decisions:

1. **Header-First Layout:** The file begins with an 8-byte preamble: 4 magic bytes (`b"SHD4"`) and a 32-bit Little-Endian integer giving the length of the JSON header that follows (`version: 4`, `epoch_count`, `entity_count`, `arrow_schema`, `columns`). Because the metadata sits at byte offset zero rather than at the end of the file (unlike Parquet or ORC footers), a client reading from cloud storage can fetch the header in a single HTTP range request without first needing to query the file size. The header records each column's offset and length, so one further range request fetches any column.
2. **Decoupling Static Topologies from Temporal Shards:** By moving spatial meshes and static entity metadata to external mesh or base references, recurring temporal shards (`.shd4`) store only time-varying metric and coordinate arrays, eliminating geometric duplication across time windows.
3. **Arrow-Layout Buffers:** Each column is stored as the buffers of its Arrow array (validity, offsets, values, children; a dictionary-encoded string column stores its dictionary values as a child). Every buffer starts on a 64-byte boundary and is stored uncompressed as raw Arrow memory. By avoiding column-level compression, decoders avoid allocating decompression destination buffers that inflate memory usage, enabling zero-copy in-place array mapping across FlexDB, PyFlex, and GPU vertex pipelines. Validity bitmaps keep nulls for every type.

Full specification: [SHD4](../../docs/architecture/formats/shd4.md).

Writing, from Rust (all in `flex_format::shard`):

- `encode_shard(batch, epoch_count, entity_count, ShardVersion::Shd4)`, `encode_record_batch(batch, declared_columns)` for a one-epoch shard, and `encode_multi_epoch_shard(...)` to transpose a series of epoch batches into one shard.
- `encode_shard_v4(batch, epoch_count, entity_count, &EncodeOptionsV4::default())` directly (also `encode_shard_v4_columns` and `encode_shard_v4_with_bloom`). With `CodecPolicy::None`, column buffers are stored raw and uncompressed.

Reading: `read_shard_index` (header only, via an `AsyncShardReader`), `load_column(s)_selective` and `load_column(s)_selective_with_index` (range-read only the columns a query needs), `decode_column_payload`, and `read_flex_base` (decode a whole shard held in memory).

---

## Canonical Documentation

For detailed architectural specifications and design rationale, refer to the documentation in the root `docs/` directory:

- **Shared Foundation:** [Flex Format Architecture](../../docs/architecture/formats/flex-format-architecture.md) — Shard framing, offset calculation formulas, selective range fetching, and dictionary interning.
- **Manifest Contracts:** [Flex Manifest Architecture](../../docs/architecture/formats/flex-manifest-architecture.md) — Temporal indexing and $O(1)$ epoch resolution mathematics.
- **Format Specifications:**
  - [MetricFlex (`.mfb`)](../../docs/architecture/formats/metricflex-binary-architecture.md) — Scalar time-series specification.
  - [GeoFlex (`.gfb`)](../../docs/architecture/formats/geoflex-binary-architecture.md) — Kinematic trajectory delta packing and entity tracking.
  - [H3Flex (`.h3f`)](../../docs/architecture/formats/h3flex-binary-architecture.md) — Hexagonal discrete global grids and GPU mesh decoupling.
  - [DGFlex (`.dgf`)](../../docs/architecture/formats/dgflex-binary-architecture.md) — DGGRID cells and arbitrary polygon tessellations.
  - [LogFlex](../../docs/architecture/formats/logflex-binary-architecture.md) — Columnar log events, AST masking, and ONNX embeddings.
- **Developer Guide:** [Flex Format Developer Guide](../../docs/developers/flex-format-guide.md) — Code templates, schema evolution rules, and agent prompt engineering cheatsheets.
- **Comparisons & Trade-Offs:** [Data File Format Landscape](../../docs/architecture/formats/data-file-format-landscape.md) · [Format Cost Comparison](../../docs/cost-comparisons/format-cost-comparison.md)

---

## Developer Workflows

### Prerequisites
- [Rust Toolchain](https://rustup.rs/) (latest stable, or $\ge$ 1.75) and a C toolchain: the default `codec-c` feature builds the C LZ4 and ZSTD libraries used by SHD4. Build with `--no-default-features` (e.g. for wasm32) to use the pure-Rust codecs instead (much slower ZSTD decode; LZ4-only SHD4 encode).

### Build and Test
```bash
# Build the release library
cargo build --release -p flex-format

# Run all unit and integration tests
cargo test -p flex-format

# Run the binary roundtrip encoding and decoding tests
cargo test -p flex-format --test format_roundtrip

# SHD4 encode/decode roundtrips
cargo test -p flex-format --test shd4_roundtrip

# Verify that all formats consistently use the .shd4 shard extension
cargo test -p flex-format -- test_all_formats_use_shard_extension
```

### Ingestion Workflow: Converting Time-Series Parquet via `/generate-flex-ingest`

When converting existing time-series datasets into zero-copy Flex shards, the `/generate-flex-ingest` workflow automates schema analysis, categorical dictionary interning, columnar transposition, and manifest generation.

#### Hypothetical Dataset: Edge Router Telemetry
Consider a directory containing 24 hourly Parquet files covering one day of network metrics:
- **Location:** `data/router_telemetry/router-2026-03-23-h00.parquet` ... `router-2026-03-23-h23.parquet`
- **Schema:**
  - `timestamp_s` (`Int64`): Epoch timestamp in seconds.
  - `router_id` (`Utf8`): Network hardware device identifier (500 unique routers).
  - `pop_region` (`Utf8`): Point-of-presence code (e.g., `iad-1`, `ord-2`, `sfo-1`).
  - `ingress_gbps` (`Float32`): Inbound link bandwidth.
  - `egress_gbps` (`Float32`): Outbound link bandwidth.
  - `packet_loss_rate` (`Float32`): Ratio of dropped packets.
  - `cpu_utilization` (`Float32`): Average CPU load percentage.

#### The Slash Command Prompt
Initiate the ingestion workflow by specifying the source directory, target format, and column interning requirements:

```text
/generate-flex-ingest We have 24 hourly Parquet files in data/router_telemetry/ representing one full day of router telemetry. Please inspect the schema, map `timestamp_s` as the temporal index, intern `router_id` and `pop_region` as 16-bit dictionary keys (`dict_string16`), and encode the metric columns into contiguous 64-byte aligned Float32 arrays. Emit 1-hour MetricFlex shards (`router-w{epoch}.shd4`) under `./output/router_telemetry/` alongside a valid `router.manifest.json`. Execute the conversion and verify the resulting shards with /describe-flex.
```

#### What the Workflow Executes
1. **Schema Inspection & Column Classification:** Scans the source Parquet file metadata to identify the time index, maps repetitive string columns (`router_id`, `pop_region`) to dictionary interning tables, and classifies numeric telemetry metrics.
2. **Columnar Encoding:** Reads each Parquet file into memory and calls `flex-format`'s `shard::encode_shard()` to serialize the Arrow batch into an immutable `.shd4` binary shard: an embedded JSON header followed by 64-byte-aligned Arrow buffers.
3. **Manifest Creation:** Writes `{table}.manifest.json` documenting the time grain (`epochInterval: 3600`), column data types, and deterministic shard discovery pattern (`router-w{window_start}.shd4`).
4. **Verification via `/describe-flex`:** Runs `/describe-flex` against the generated shards to confirm header integrity, verify column offset calculations, and check dictionary compression efficiency.

### Rust Code Example: Low-Level Encoding and Decoding
```rust
use std::sync::Arc;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::shard::{encode_shard, read_flex_base, ShardVersion};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Construct an Apache Arrow RecordBatch in memory
    let schema = Arc::new(Schema::new(vec![
        Field::new("throughput_mbps", DataType::Float32, false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from(vec![125.4, 230.1, 89.6]))
    ])?;

    // 2. Encode the batch into an SHD4 shard (1 epoch x 3 entities) with an embedded JSON header
    let binary_shard = encode_shard(&batch, 1, 3, ShardVersion::Shd4)?;

    // 3. Decode the shard back into Arrow arrays
    let decoded = read_flex_base(&binary_shard, None)?;
    assert_eq!(decoded.arrays.len(), 1);
    Ok(())
}
```

---

## Rules for Contributors

1. **Avoid Downcasting:** Operations on Arrow arrays should use typed compute kernels (`arrow::compute`) or pattern matching on `DataType`. Dynamic downcasting with `downcast_ref` adds unnecessary runtime overhead and is not permitted in hot decoding paths.
2. **Fixed Header Layout:** The 8-byte preamble (4 magic bytes, u32 LE header length) must remain fixed. Each column's offset and length are recorded in the JSON header; there is no separate index block.
3. **Repository Hygiene:** Run `./.github/scan-forbidden-terms.sh` before submitting changes to ensure no private terms or internal URLs are included in open-source crates.
