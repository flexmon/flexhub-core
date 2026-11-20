//! *Flex binary format encoders and decoders.
//!
//! Single source of truth for all *Flex format code: H3F, GFB, MFB, DGF.
//! Used by FlexDB (decode), FlexStream (encode), and PyFlex (decode + SQL).

// ── Schema contract (shared across all producers and consumers) ──
pub mod schema;

// ── GeoArrow geometry types (constructed here and nowhere else) ──
pub mod geometry;

// ── Decoders ──
pub mod common;
pub mod h3flex;
pub mod dgflex;
pub mod gfb;
pub mod mfb;

// ── Encoders ──
pub mod encode;
pub mod encode_transposer;

// ── Type coercion (pre-encode guardrail) ──
pub mod coerce;

// ── Shard storage format (SHD4; docs/architecture/formats/shd4.md) ──
pub mod shard_v4;
pub mod base_reader;
pub mod struct_group;
// Implementation modules. Their `v3` names are historical: the readers in
// `decode_shard_v3` and `base_reader` dispatch on the file magic and read every
// shard format. Prefer the format-neutral names in [`shard`].
pub mod shard_v3_types;
pub mod encode_shard_v3;
pub mod decode_shard_v3;

/// Format-neutral shard API: read any shard (selected by its magic) and write SHD4.
pub mod shard {
    pub use crate::base_reader::{read_flex_base, FlexBaseData};
    pub use crate::decode_shard_v3::{
        decode_column_payload, load_column_selective, load_column_selective_with_index,
        load_columns_selective, load_columns_selective_with_index, read_shard_index, AsyncShardReader,
    };
    pub use crate::encode::{encode_record_batch, encode_shard, ShardVersion};
    pub use crate::encode_transposer::encode_multi_epoch_shard;
    pub use crate::shard_v3_types::{FlexDataType, ShardColumnConfig, StructGroup};
    pub use crate::shard_v4::{
        encode_shard_v4, encode_shard_v4_columns, encode_shard_v4_with_bloom, CodecPolicy, EncodeOptionsV4,
    };

    /// Index of a shard's columns (offsets, types, struct groups), from [`read_shard_index`].
    pub type ShardIndex = crate::shard_v3_types::ShardV3Index;
    /// One column's entry in a [`ShardIndex`].
    pub type ShardColumnInfo = crate::shard_v3_types::ShardV3ColumnInfo;
}
