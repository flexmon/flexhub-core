//! Write the cross-language conformance fixtures for SHD3 and SHD4.
//!
//!   cargo run -p flex-format --example conformance -- <dir>
//!
//! Writes `conformance.shd3`, `conformance.shd4` (auto codecs) and
//! `conformance-{raw,lz4,zstd}.shd4`, plus `expected.json`: per format, per physical
//! column, the flex type and the value of every row (nulls as `null`; 64-bit
//! integers and timestamps as strings, so JSON number precision can't change them).
//! SHD3 loses scalar nulls, so its expected values differ from SHD4's.
//!
//! Every reader (Rust, Python, JS) must decode every file to its expected values.
//! The committed copy lives in `crates/flex-format/tests/conformance/`.

#[path = "../tests/common/conformance.rs"]
mod conformance;

fn main() -> anyhow::Result<()> {
    let dir = std::env::args().nth(1).ok_or_else(|| anyhow::anyhow!("usage: conformance <dir>"))?;
    conformance::write_fixtures(std::path::Path::new(&dir))
}
