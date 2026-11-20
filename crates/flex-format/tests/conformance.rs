//! Cross-language conformance fixtures (tests/conformance/, written by
//! `cargo run -p flex-format --example conformance -- tests/conformance`).
//!
//! * The committed files must keep decoding to the committed expected values.
//! * SHD4's expected values must equal the source batch (not just the reader's
//!   own output): nulls included.
//! * Regenerating must not change the expected values.

mod common;

use std::path::PathBuf;

use common::conformance::{batch, column_json, decoded_json, write_fixtures, FILES};
use serde_json::{json, Value};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/conformance")
}

fn expected() -> Value {
    serde_json::from_slice(&std::fs::read(dir().join("expected.json")).unwrap()).unwrap()
}

#[test]
fn committed_fixtures_decode_to_expected() {
    let exp = expected();
    for (name, _) in FILES {
        let bytes = std::fs::read(dir().join(name)).unwrap();
        assert_eq!(Value::Object(decoded_json(&bytes)), exp[name], "{name}");
    }
}

#[test]
fn shd4_values_are_the_source_values() {
    let exp = expected();
    let b = batch();
    for (name, policy) in FILES {
        if policy.is_none() {
            continue; // SHD3 drops scalar nulls by design
        }
        let cols = exp[name].as_object().unwrap();
        for (field, arr) in b.schema().fields().iter().zip(b.columns()) {
            if field.name() == "metrics" {
                continue; // stored as its members, checked below
            }
            assert_eq!(cols[field.name()]["values"], Value::Array(column_json(arr.as_ref())), "{name}: {}", field.name());
        }
        assert_eq!(cols["metrics.sym"]["values"], json!([[1.0, 2.0], [], [3.0], [4.0], [], []]), "{name}");
        assert_eq!(cols["metrics.band"]["values"], json!([[10, 20], [], [30], [40], [], []]), "{name}");
    }
    // And SHD3 really does lose them, which is why its expected values differ.
    assert_eq!(exp["conformance.shd3"]["f32"]["values"][1], json!(0.0));
    assert_eq!(exp["conformance.shd4"]["f32"]["values"][1], Value::Null);
}

#[test]
fn regenerating_keeps_the_expected_values() {
    let tmp = std::env::temp_dir().join(format!("flex-conformance-{}", std::process::id()));
    write_fixtures(&tmp).unwrap();
    let fresh: Value = serde_json::from_slice(&std::fs::read(tmp.join("expected.json")).unwrap()).unwrap();
    std::fs::remove_dir_all(&tmp).ok();
    assert_eq!(fresh, expected(), "encoder output changed: regenerate tests/conformance and update every reader");
}
