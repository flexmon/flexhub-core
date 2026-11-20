---
description: Generate a Rust ingestion pipeline that converts raw source data (Parquet, BigQuery, GeoJSON) into Flex formats (MFB, GFB, H3F, DGB) using the flex-format library.
---

# Generate Flex Ingestion Pipeline

This workflow automates the creation of high-throughput Rust data ingestion pipelines. When a user requests to convert a source file/database into a Flex format, follow these exact steps to scaffold a robust, zero-copy Rust ingestor.

## Execution Steps

### 1. Source Introspection
First, analyze the source data the user wants to ingest to determine the target schema.
- **Parquet / Arrow**: Use duckdb or a quick python script to dump the native Arrow schema.
- **BigQuery**: Read the BQ table schema via `gcloud bg show` or `gbq` python tool to ascertain fields.
- **GeoJSON / Shapefile**: Sample the geometry properties. Ascertain if it's Poly, Line, or Point logic.

### 2. Format & Type Mapping
Once you have the schema, determine the target Flex encoding:
- **Spatial Geometry**: Map to GeoFlex (**GFB**). Native coords become `Float32` columns (`longitude`, `latitude`, `altitude`).
- **H3 Aggregation**: Map to H3Flex (**H3F**). The H3 index string MUST be mapped to the `UInt64` natively.
- **Discrete Global Grids**: Map to dgFlex (**DGB**).
- **Time-Series / Telemetry**: Map to MetricFlex (**MFB**). 
- **Strings**: Almost ALL string attributes (e.g. `airline_name`) should be explicitly mapped into `flex_format` Enums (`Enum32` or `Dictionary(UInt32, Utf8)`) to gain drastic compression.
- **Repeated / array fields**: Multi-value columns map to **list** types — build an Arrow `List<inner>` column and declare it as `list_<type>` (e.g. `list_int32`, `list_string`). Supported for every scalar element type; null lists and null elements are fine. Nested lists / `FixedSizeList` / `LargeList` are not supported.
- **Temporal Metrics**: Numeric columns modifying over time must be grouped appropriately.

### 3. Scaffold the Rust Workspace
Create an independent Rust ingestion binary. If the user does not specify a specific path, initialize a new workspace using `cargo new <dataset_name>_ingestor`.
- **Dependencies**: Add `flex-format` as a path-dependency `path = "../flex-format"`. Also add `arrow`, `parquet` (if applicable), `tokio`, and `geozero` (for GeoJSON).

### 4. Generate the Ingestion Code
Write the `src/main.rs` file. Your Rust code MUST do the following:
1. **Initialize Arrow Builders**: Pre-allocate Arrow array builders based on the parsed Schema.
2. **Chunked Reading**: Read the source data in iterable chunks (do not load massive gigabyte parquets natively into RAM at once).
3. **RecordBatch Construction**: Build `RecordBatch` instances.
4. **Encoding**: Pass the batches directly to the Flex binary encoder:
   ```rust
   use flex_format::shard::{encode_shard, ShardVersion};
   // SHD4 shard: epoch_count = 1, entity_count = rows in the batch.
   let payload = encode_shard(&batch, 1, row_count, ShardVersion::Shd4).unwrap();
   ```
5. **Output**: Write the resulting `.shd4` shard payloads natively to disk alongside a minimal `*.manifest.json` describing the `format` type.

### 5. Finalize
Verify the code compiles (`cargo check`) and present the finished ingestion codebase to the user for execution.
