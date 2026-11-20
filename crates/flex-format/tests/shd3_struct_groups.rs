//! The SHD3 header's struct_groups field must be additive: shards written
//! before it existed must still parse, and shards with no structs must
//! serialize exactly as they did before.

use flex_format::shard_v3_types::{ShardV3Schema, StructGroup};

#[test]
fn header_without_struct_groups_still_parses() {
    // Byte-identical to a header written before this change.
    let json = r#"{"epoch_count":1,"entity_count":3,"columns":[]}"#;
    let schema: ShardV3Schema = serde_json::from_str(json).unwrap();
    assert_eq!(schema.entity_count, 3);
    assert!(schema.struct_groups.is_empty());
}

#[test]
fn empty_struct_groups_is_omitted_from_json() {
    let schema = ShardV3Schema {
        epoch_count: 1,
        entity_count: 3,
        columns: vec![],
        bloom_filter: None,
        bloom_fp_rate: None,
        struct_groups: vec![],
    };
    let json = serde_json::to_string(&schema).unwrap();
    assert!(
        !json.contains("struct_groups"),
        "a shard with no structs must serialize exactly as before, got: {json}"
    );
}

#[test]
fn struct_groups_roundtrip() {
    let schema = ShardV3Schema {
        epoch_count: 1,
        entity_count: 3,
        columns: vec![],
        bloom_filter: None,
        bloom_fp_rate: None,
        struct_groups: vec![StructGroup {
            name: "metrics".into(),
            members: vec!["metrics.sym_rate".into(), "metrics.band".into()],
        }],
    };
    let json = serde_json::to_string(&schema).unwrap();
    let back: ShardV3Schema = serde_json::from_str(&json).unwrap();
    assert_eq!(back.struct_groups.len(), 1);
    assert_eq!(back.struct_groups[0].name, "metrics");
    assert_eq!(
        back.struct_groups[0].members,
        vec!["metrics.sym_rate", "metrics.band"]
    );
}
