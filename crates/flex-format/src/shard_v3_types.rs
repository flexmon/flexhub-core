use serde::{Deserialize, Serialize};

pub const SHARD_V3_MAGIC: &[u8; 4] = b"SHD3";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlexDataType {
    Float32,
    Float64,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    #[serde(alias = "bool")]  // Accept "bool" as alias for "boolean" (dailysync compatibility)
    Boolean,
    #[serde(alias = "string")]  // Accept "string" as alias for "utf8" (dailysync compatibility)
    Utf8,
    DictString, // Dictionary-encoded string (u16 keys)
    DictString32, // Dictionary-encoded string (u32 keys)
    DictListFloat16, // Dictionary-encoded FixedSizeList(f16, 384) (u32 keys)
    TimestampS,
    TimestampMs,
    TimestampUs,
    TimestampNs,

    // ── Repeated (list/array) variants — serialized as `list_<type>` ──
    ListInt8,
    ListInt16,
    ListInt32,
    ListInt64,
    ListUInt8,
    ListUInt16,
    ListUInt32,
    ListUInt64,
    ListFloat32,
    ListFloat64,
    ListBoolean,
    ListString,
    ListTimestampS,
    ListTimestampMs,
    ListTimestampUs,
    ListTimestampNs,

    // ── GeoArrow geometry variants (wire codes 5 and 6) ──
    /// `List<List<FixedSizeList<f64, 2>>>`, GeoArrow native polygon.
    Polygon,
    /// `List<List<List<FixedSizeList<f64, 2>>>>`, GeoArrow native multipolygon.
    MultiPolygon,

    /// Graceful-skip fallback for any `data_type` string this reader does not
    /// recognize. Never produced by the encoder; decoded as a NullArray.
    #[serde(other)]
    Unknown,
}

impl FlexDataType {
    pub fn byte_size(&self) -> usize {
        match self {
            Self::Float32 | Self::Int32 | Self::UInt32 | Self::DictString32 | Self::DictListFloat16 => 4,
            Self::Float64 | Self::Int64 | Self::UInt64 | Self::TimestampS | Self::TimestampMs | Self::TimestampUs | Self::TimestampNs => 8,
            Self::Int16 | Self::UInt16 | Self::DictString => 2,
            Self::Int8 | Self::UInt8 | Self::Boolean => 1,
            Self::Utf8 => 0, // Variable
            Self::ListInt8
            | Self::ListInt16
            | Self::ListInt32
            | Self::ListInt64
            | Self::ListUInt8
            | Self::ListUInt16
            | Self::ListUInt32
            | Self::ListUInt64
            | Self::ListFloat32
            | Self::ListFloat64
            | Self::ListBoolean
            | Self::ListString
            | Self::ListTimestampS
            | Self::ListTimestampMs
            | Self::ListTimestampUs
            | Self::ListTimestampNs
            | Self::Polygon
            | Self::MultiPolygon
            | Self::Unknown => 0, // Variable / opaque
        }
    }

    /// True for any repeated/list variant.
    pub fn is_list(&self) -> bool {
        matches!(
            self,
            Self::ListInt8
                | Self::ListInt16
                | Self::ListInt32
                | Self::ListInt64
                | Self::ListUInt8
                | Self::ListUInt16
                | Self::ListUInt32
                | Self::ListUInt64
                | Self::ListFloat32
                | Self::ListFloat64
                | Self::ListBoolean
                | Self::ListString
                | Self::ListTimestampS
                | Self::ListTimestampMs
                | Self::ListTimestampUs
                | Self::ListTimestampNs
        )
    }

    /// True for the nested GeoArrow geometry variants.
    ///
    /// Separate from [`Self::is_list`] on purpose: a flat list can be
    /// byte-sliced by a fixed element width, and geometry cannot. Callers that
    /// mean "variable-width, offset-based, do not byte-slice" must test both.
    pub fn is_geometry(&self) -> bool {
        matches!(self, Self::Polygon | Self::MultiPolygon)
    }
}

/// JSON-serializable definition of a column in the SHD3 header.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardColumnConfig {
    pub name: String,
    pub data_type: FlexDataType,
    pub nullable: bool,
    pub compressed_len: u32,
    pub decompressed_len: u32,
}

/// Declares that several flat `list_*` columns are the shredded members of one
/// logical `List<Struct<..>>` column.
///
/// An `ARRAY<STRUCT<a, b>>` is physically two arrays sharing one offsets
/// buffer, so SHD3 stores it as two ordinary list columns plus this grouping.
/// Readers that predate this field ignore it and see valid flat columns —
/// which is why this is additive metadata rather than a new wire type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StructGroup {
    /// Logical column name, e.g. `metrics`.
    pub name: String,
    /// Physical column names, in struct field order, e.g.
    /// `["metrics.sym_rate", "metrics.band"]`.
    pub members: Vec<String>,
}

/// The complete JSON schema embedded in the SHD3 file header.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardV3Schema {
    pub epoch_count: u32,
    pub entity_count: u32,
    pub columns: Vec<ShardColumnConfig>,

    /// Optional Bloom filter for message token membership.
    /// Base64-encoded bytes for compact JSON embedding.
    /// Written by FlexLog; no reader in this workspace consults it yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bloom_filter: Option<String>,

    /// False positive rate of the Bloom filter, if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bloom_fp_rate: Option<f64>,

    /// Shredded `List<Struct<..>>` columns, if any. Absent from the JSON when
    /// empty so that shards without structs are byte-identical to pre-change
    /// output.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub struct_groups: Vec<StructGroup>,
}

/// In-memory parsed column index for SHD3, matching SHD2's ShardColumnInfo but with the String name and native enum.
#[derive(Debug, Clone)]
pub struct ShardV3ColumnInfo {
    pub name: String,
    pub data_type: FlexDataType,
    pub nullable: bool,
    pub offset: u64,
    pub compressed_len: u32,
    pub decompressed_len: u32,
    /// SHD4 only: the column's Arrow field and buffer tree. `offset` and
    /// `compressed_len` then give its whole span (one range read).
    pub v4: Option<std::sync::Arc<crate::shard_v4::ColumnV4>>,
}

/// In-memory index of a SHD3 or SHD4 file.
#[derive(Debug, Clone)]
pub struct ShardV3Index {
    /// 3 for SHD3, 4 for SHD4.
    pub version: u32,
    pub epoch_count: u32,
    pub entity_count: u32,
    pub header_size: usize,
    pub columns: Vec<ShardV3ColumnInfo>,
    /// Struct column groups declared in the shard header.
    /// Empty for every shard written before struct support existed.
    pub struct_groups: Vec<StructGroup>,
}

impl ShardV3Index {
    pub fn select_columns<'a>(&'a self, wanted_names: &[&str]) -> Vec<&'a ShardV3ColumnInfo> {
        self.columns.iter().filter(|c| wanted_names.contains(&c.name.as_str())).collect()
    }
}
