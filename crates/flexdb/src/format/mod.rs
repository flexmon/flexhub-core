//! *Flex binary format readers — re-exported from the shared `flex-format` crate.

pub use flex_format::common;
pub use flex_format::h3flex;
pub use flex_format::dgflex;
pub use flex_format::mfb;
pub use flex_format::gfb;
/// Shard reader for SHD3 and SHD4: `read_shard_index` and the column loaders
/// dispatch on the file magic (spec: docs/architecture/formats/shd4.md).
pub mod decode_shard_v3 {
    pub use flex_format::decode_shard_v3::*;
}
