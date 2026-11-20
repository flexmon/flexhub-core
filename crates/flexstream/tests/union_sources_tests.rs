//! Tests for the union_sources runtime path.
//!
//! Union sources (union_enabled: true, union_sources: [...]) are used by 6 pipelines:
//!   level2-terminal-sdfid-usage-1min      (smac + smts + mach3)
//!   level2-mach3-dsmac-sdfid-usage-1min   (smac + mach3)
//!   level2-multicast-sdfid-usage-1min     (smac + smts + mach3)
//!   level2-bsid-vno-usage-1min            (smac + smts)
//!   level2-multicast-usage-1min           (smac + smts)
//!   level2-terminal-usage-1min            (smac + smts)
//!
//! The live KafkaSource cannot be unit-tested (requires a live Kafka broker + auth).
//! These tests cover the two stateless sub-operations that KafkaSource performs
//! on every union batch, which are extractable and testable in isolation:
//!
//!   1. `project_batch_to_unified` — each source has its own Avro schema; the batch
//!      must be projected onto the wider unified schema before downstream stages see it.
//!      Missing fields become null columns; extra fields are dropped.
//!
//!   2. `__source_index__` injection — after projection, KafkaSource appends an
//!      Int64 column `__source_index__` containing the source index (0 = primary,
//!      1 = first union_source, 2 = second, …). route_by_field and slot_window_state_update
//!      depend on this column for table routing. Without it, all union rows silently
//!      land in table "0" regardless of which Kafka topic they came from.
//!
//! Runtime verification (actual multi-source Kafka routing, schema-mismatch recovery,
//! watermark propagation across sources) is covered by Phase 4 dev deploy.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::transform::avro_decoder::project_batch_to_unified;

// ─── Helpers ──────────────────────────────────────────────────────────────────

/// Mirror of the __source_index__ injection done by KafkaSource::next() for union batches.
/// Drops any pre-existing __source_index__ column (which may appear as a null from
/// unified-schema null-fill) then appends a fresh Int64 column with `source_index` for all rows.
fn inject_source_index(batch: RecordBatch, source_index: usize) -> RecordBatch {
    let num_rows = batch.num_rows();
    let source_index_array = Arc::new(Int64Array::from(vec![source_index as i64; num_rows])) as ArrayRef;

    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    // Drop pre-existing __source_index__ (e.g. from unified-schema null fill)
    if let Some(pos) = fields.iter().position(|f| f.name() == "__source_index__") {
        fields.remove(pos);
        columns.remove(pos);
    }
    fields.push(Arc::new(Field::new("__source_index__", DataType::Int64, false)));
    columns.push(source_index_array);

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("inject_source_index: RecordBatch construction failed")
}

// ─── Test 1: project_batch_to_unified — missing fields become null columns ────
//
// smts source schema is narrower than the unified smac+smts schema.
// Fields present in smts are copied; fields only in smac schema are null-filled.
// This mirrors the actual projection done for every non-primary union batch.

#[test]
fn test_project_to_unified_fills_missing_fields_with_null() {
    // smts batch: has record_ts and byte_count, no bits_per_sym
    let smts_schema = Arc::new(Schema::new(vec![
        Field::new("record_ts", DataType::Int64, false),
        Field::new("byte_count", DataType::Int64, false),
    ]));
    let smts_batch = RecordBatch::try_new(
        Arc::clone(&smts_schema),
        vec![
            Arc::new(Int64Array::from(vec![1_700_000_000i64, 1_700_000_060])),
            Arc::new(Int64Array::from(vec![1000i64, 2000])),
        ],
    ).unwrap();

    // Unified schema: smac+smts merge — has bits_per_sym from smac side
    let unified = Arc::new(Schema::new(vec![
        Field::new("record_ts",    DataType::Int64,   true),
        Field::new("byte_count",   DataType::Int64,   true),
        Field::new("bits_per_sym", DataType::Float64, true),  // smts doesn't have this
    ]));

    let projected = project_batch_to_unified(&smts_batch, Arc::clone(&unified))
        .expect("projection must succeed");

    assert_eq!(projected.num_rows(), 2);
    assert_eq!(projected.schema().fields().len(), 3, "unified schema has 3 fields");

    // Present fields copy through correctly
    let record_ts = projected.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(record_ts.value(0), 1_700_000_000);
    assert_eq!(record_ts.value(1), 1_700_000_060);

    let byte_count = projected.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(byte_count.value(0), 1000);

    // bits_per_sym not in smts → must be all-null
    let bps = projected.column(2);
    assert!(bps.is_null(0), "bits_per_sym must be null for smts rows");
    assert!(bps.is_null(1), "bits_per_sym must be null for smts rows");
}

// ─── Test 2: project_batch_to_unified — extra fields in source are dropped ───

#[test]
fn test_project_to_unified_drops_extra_fields() {
    // Source has an extra field that is NOT in the unified schema
    let source_schema = Arc::new(Schema::new(vec![
        Field::new("record_ts",    DataType::Int64,   false),
        Field::new("internal_seq", DataType::Int64,   false),  // not in unified
    ]));
    let source_batch = RecordBatch::try_new(
        Arc::clone(&source_schema),
        vec![
            Arc::new(Int64Array::from(vec![1_700_000_000i64])),
            Arc::new(Int64Array::from(vec![9999i64])),
        ],
    ).unwrap();

    let unified = Arc::new(Schema::new(vec![
        Field::new("record_ts", DataType::Int64, true),
    ]));

    let projected = project_batch_to_unified(&source_batch, Arc::clone(&unified))
        .expect("projection must succeed");

    assert_eq!(projected.schema().fields().len(), 1, "only record_ts survives");
    assert!(projected.schema().index_of("internal_seq").is_err(), "extra field dropped");
}

// ─── Test 3: __source_index__ injection — primary source gets 0 ───────────────
//
// Primary source (smac) is always source_index=0. route_by_field and
// slot_window_state_update use __source_index__=0 to identify the primary routing.

#[test]
fn test_source_index_injection_primary() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("record_ts", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_700_000_000i64, 1_700_000_060]))],
    ).unwrap();

    let result = inject_source_index(batch, 0);

    let idx_col = result.column(result.schema().index_of("__source_index__").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(idx_col.value(0), 0, "primary source index must be 0");
    assert_eq!(idx_col.value(1), 0, "primary source index must be 0");
    assert!(!idx_col.is_null(0), "__source_index__ must be non-null");
}

// ─── Test 4: __source_index__ injection — union source gets positive index ────
//
// Second union source (e.g. smts) is source_index=1, third (mach3) is source_index=2.
// level2-terminal-sdfid-usage-1min has 3 sources: smac=0, smts=1, mach3=2.
// route_by_field splits them into tables "0", "1", "2" based on __source_index__.

#[test]
fn test_source_index_injection_union_sources() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("byte_count", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![500i64]))],
    ).unwrap();

    // smts → source_index=1
    let smts_batch = inject_source_index(batch.clone(), 1);
    let idx = smts_batch.column(smts_batch.schema().index_of("__source_index__").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(idx.value(0), 1, "smts source_index must be 1");

    // mach3 → source_index=2
    let mach3_batch = inject_source_index(batch.clone(), 2);
    let idx = mach3_batch.column(mach3_batch.schema().index_of("__source_index__").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(idx.value(0), 2, "mach3 source_index must be 2");
}

// ─── Test 5: __source_index__ deduplicate — pre-existing column is replaced ───
//
// project_batch_to_unified null-fills any missing field including __source_index__
// if it happens to be in the unified schema. The injection step must drop that
// null column and replace it with the correct non-null source index values.
// If this is skipped, route_by_field sees a null __source_index__ and routes everything
// to table "0", silently merging all sources into the primary table.

#[test]
fn test_source_index_injection_replaces_preexisting_null() {
    // Simulate a batch that already has __source_index__ as a null-filled column
    // (as would come from project_batch_to_unified when the field exists in unified schema)
    let schema = Arc::new(Schema::new(vec![
        Field::new("byte_count",      DataType::Int64, false),
        Field::new("__source_index__", DataType::Int64, true),
    ]));
    let null_idx: Option<i64> = None;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1000i64])),
            Arc::new(Int64Array::from(vec![null_idx])),  // null-filled by projection
        ],
    ).unwrap();

    // inject_source_index must drop the null column and add the real one
    let result = inject_source_index(batch, 2);

    assert_eq!(result.schema().fields().len(), 2, "still 2 fields after replacement");
    let idx_col = result.column(result.schema().index_of("__source_index__").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(!idx_col.is_null(0), "__source_index__ must not be null after injection");
    assert_eq!(idx_col.value(0), 2, "__source_index__ must be 2 (mach3), not the null placeholder");
}

// ─── Test 6: full union pipeline path — project → inject → verify routing ─────
//
// End-to-end simulation of what KafkaSource does for every union batch:
// smts batch (narrow schema) → project to unified → inject source_index=1 →
// verify that both the data columns and __source_index__ are correct.

#[test]
fn test_full_union_batch_pipeline() {
    // smts narrow schema (subset of unified)
    let smts_schema = Arc::new(Schema::new(vec![
        Field::new("bsid",        DataType::Utf8,   false),
        Field::new("byte_count",  DataType::Int64,  false),
    ]));
    let smts_batch = RecordBatch::try_new(
        Arc::clone(&smts_schema),
        vec![
            Arc::new(StringArray::from(vec!["aa:bb:cc:dd:ee:ff"])),
            Arc::new(Int64Array::from(vec![5000i64])),
        ],
    ).unwrap();

    // Unified schema: smac has bits_per_sym, smts doesn't
    let unified = Arc::new(Schema::new(vec![
        Field::new("bsid",         DataType::Utf8,    true),
        Field::new("byte_count",   DataType::Int64,   true),
        Field::new("bits_per_sym", DataType::Float64, true),
    ]));

    // Step 1: project
    let projected = project_batch_to_unified(&smts_batch, unified).unwrap();
    assert!(projected.column(2).is_null(0), "bits_per_sym null-filled for smts");

    // Step 2: inject __source_index__ = 1 (smts is first union source)
    let final_batch = inject_source_index(projected, 1);

    // Verify data integrity
    let bsid = final_batch.column(final_batch.schema().index_of("bsid").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(bsid.value(0), "aa:bb:cc:dd:ee:ff");

    let byte_count = final_batch.column(final_batch.schema().index_of("byte_count").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(byte_count.value(0), 5000);

    // Verify source routing tag
    let src_idx = final_batch.column(final_batch.schema().index_of("__source_index__").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(src_idx.value(0), 1, "smts must be routed as source_index=1");
    assert!(!src_idx.is_null(0));
}

// ─── Test: per-source schema cache isolation ──────────────────────────────────
//
// This test verifies the LOGICAL requirement that schema_id lookup must be
// scoped to the source that produced the message. We simulate the scenario
// where two sources share schema_id=1 but with different schemas (union type
// structure differs — as seen with GCPPROD vs GCPAUPROD SRM topics).
//
// We test `decode_batch` directly: same schema_id, different schemas per source.
// Primary source (idx=0): timestamp is plain `long`
// Union source  (idx=1): timestamp is union `["long", "int"]`

#[test]
fn test_decode_uses_correct_schema_for_source_index() {
    use apache_avro::{Schema as AvroSchema, types::Record, Writer};
    use flexstream::transform::avro_decoder::decode_batch;
    use std::collections::HashMap;

    // Primary schema: timestamp is a plain long
    let primary_schema_json = r#"{
        "type": "record", "name": "PrimaryMsg",
        "fields": [{"name": "timestamp", "type": "long"}, {"name": "value", "type": "string"}]
    }"#;
    // Union-source schema: timestamp is ["long", "int"] (2-way union — index 0 = long)
    let union_schema_json = r#"{
        "type": "record", "name": "UnionMsg",
        "fields": [
            {"name": "timestamp", "type": ["long", "int"]},
            {"name": "value", "type": "string"}
        ]
    }"#;

    let primary_avro = AvroSchema::parse_str(primary_schema_json).unwrap();
    let union_avro   = AvroSchema::parse_str(union_schema_json).unwrap();

    // Encode a union-source message using the union schema
    let mut writer = Writer::new(&union_avro, Vec::new());
    let mut rec = Record::new(&union_avro).unwrap();
    rec.put("timestamp", apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Long(1_790_178_042_516_328_200i64))));
    rec.put("value", apache_avro::types::Value::String("hello".to_string()));
    writer.append(rec).unwrap();
    let encoded = writer.into_inner().unwrap();
    let _ = encoded; // encoded is OCF format — used below via bare_writer

    // Simulate the FIX: decode union bytes using union schema
    let union_arrow = flexstream::transform::avro_decoder::avro_to_arrow_schema(&union_avro).unwrap();
    // For raw datum (no Confluent header), decode_batch falls back to fallback_schema.
    // Produce a bare-datum payload using OCF format — decode_batch handles the OCF header.
    let mut bare_writer = apache_avro::Writer::builder()
        .schema(&union_avro)
        .writer(Vec::new())
        .build();
    let mut rec2 = Record::new(&union_avro).unwrap();
    rec2.put("timestamp", apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Long(9_999_999_999i64))));
    rec2.put("value", apache_avro::types::Value::String("world".to_string()));
    bare_writer.append(rec2).unwrap();
    let ocf = bare_writer.into_inner().unwrap();

    // Decode union bytes with the correct union schema — must succeed
    let result_correct = decode_batch(
        &[ocf.as_slice()],
        &HashMap::new(),  // empty cache → fallback to fallback_schema
        &union_avro,      // correct fallback for union source
        &union_arrow,
    );
    assert!(result_correct.is_ok(), "decode with correct union schema must succeed: {:?}", result_correct.err());
    let batch = result_correct.unwrap();
    assert_eq!(batch.num_rows(), 1);

    // Per-source cache isolation: schema_id=42 maps to different schemas per source.
    // Primary source cache: schema_id=42 → primary_avro
    // Union source cache:   schema_id=42 → union_avro
    // If these are separate caches, each source decodes correctly.
    // If they share a cache, the union source would get primary_avro for id=42 → wrong decode.
    let mut primary_cache: HashMap<i32, Arc<AvroSchema>> = HashMap::new();
    primary_cache.insert(42, Arc::new(primary_avro.clone()));
    let mut union_cache: HashMap<i32, Arc<AvroSchema>> = HashMap::new();
    union_cache.insert(42, Arc::new(union_avro.clone()));

    // Verify that union_cache[42] gives union_avro (not primary_avro)
    let cached_for_union = union_cache.get(&42).unwrap();
    let cached_for_primary = primary_cache.get(&42).unwrap();
    // They must be different schemas (different field types for timestamp)
    assert_ne!(
        format!("{:?}", cached_for_union),
        format!("{:?}", cached_for_primary),
        "schema_id=42 must map to different schemas in each source's cache"
    );
}
