//! Tests for dictionary-encoding normalization (src/provider/schema_compat.rs).
//!
//! The implementation widens ALL dictionary key types to UInt32 — the widest
//! unsigned integer — so that heterogeneous sources (e.g., one writes
//! Dictionary(UInt16, Utf8), another writes Dictionary(UInt32, Utf8)) can
//! always be merged without overflow. The docstring on the implementation
//! explains the rationale: "UInt16 → UInt32 always succeeds; UInt32 → UInt16
//! can overflow at high cardinality."
//!
//! Run: cargo test --test schema_compat_test

use std::sync::Arc;

use arrow::array::{Array, DictionaryArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema, UInt16Type, UInt32Type};
use arrow::record_batch::RecordBatch;

use flexdb::provider::schema_compat::{
    normalize_dictionary_encoding, normalize_schema_dictionary_types,
};

#[test]
fn normalize_schema_widens_all_dicts_to_uint32() {
    let schema = Schema::new(vec![
        Field::new("d32", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
        Field::new("d16", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), false),
        Field::new("plain", DataType::Int32, false),
    ]);

    let out = normalize_schema_dictionary_types(&schema);

    assert_eq!(
        out.field(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        "UInt32 dict key stays UInt32",
    );
    assert_eq!(
        out.field(1).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        "UInt16 dict key must be widened to UInt32",
    );
    assert_eq!(out.field(2).data_type(), &DataType::Int32, "non-dict column unchanged");
}

#[test]
fn normalize_encoding_casts_data_and_preserves_values() {
    // Build a batch with a Dictionary(UInt16, Utf8) column.
    let dict: DictionaryArray<UInt16Type> =
        vec![Some("a"), Some("b"), Some("a"), Some("c")].into_iter().collect();
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("k", dict.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(src_schema.clone(), vec![Arc::new(dict)]).unwrap();

    // normalize_schema_dictionary_types widens UInt16 → UInt32.
    let target = normalize_schema_dictionary_types(src_schema.as_ref());
    assert_eq!(
        target.field(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
    );

    let out = normalize_dictionary_encoding(batch, &target).expect("normalize encoding");

    // Schema now uses UInt32 keys.
    assert_eq!(
        out.schema().field(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
    );
    // The actual key array is UInt32.
    let casted = out.column(0).as_any().downcast_ref::<DictionaryArray<UInt32Type>>()
        .expect("UInt32-keyed dictionary after cast");
    assert_eq!(casted.len(), 4);

    // Values are preserved (decode to plain Utf8 and compare).
    let values = arrow::compute::cast(out.column(0), &DataType::Utf8).expect("cast to Utf8");
    let values = values.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        (0..values.len()).map(|i| values.value(i)).collect::<Vec<_>>(),
        vec!["a", "b", "a", "c"],
    );
}

#[test]
fn normalize_encoding_is_noop_when_keys_already_match() {
    // A UInt32 dict with a target that is already UInt32 → returned unchanged.
    let dict: DictionaryArray<UInt32Type> =
        vec![Some("x"), Some("y")].into_iter().collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", dict.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(dict)]).unwrap();

    let out = normalize_dictionary_encoding(batch, schema.as_ref()).expect("noop normalize");
    assert_eq!(out.num_rows(), 2);
    assert_eq!(
        out.schema().field(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
    );
}
