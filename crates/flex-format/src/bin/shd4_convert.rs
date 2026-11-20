//! Rewrite an SHD3 shard as SHD4 and check it: every column must decode to the
//! same Arrow array, and the sizes and decode times of both files are reported.
//!
//!   shd4_convert <in.shd3> [out.shd4] [--codec auto|lz4|zstd|none]
//!
//! Row counts, struct groups and the bloom filter carry over. Without `out`, the
//! SHD4 bytes are only measured.

use std::collections::HashMap;
use std::io::Read;
use std::time::Instant;

use anyhow::{bail, ensure, Context, Result};
use arrow::array::ArrayRef;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use flex_format::decode_shard_v3::{decode_column_payload, read_shard_index, AsyncShardReader};
use flex_format::shard_v3_types::{ShardV3Index, ShardV3Schema};
use flex_format::shard_v4::{encode_shard_v4_columns, CodecPolicy, EncodeOptionsV4};

struct Mem(Vec<u8>);

#[async_trait::async_trait]
impl AsyncShardReader for Mem {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        Ok(self.0[offset as usize..(offset + len) as usize].to_vec())
    }
}

/// Every physical column, in file order.
fn decode_all(bytes: &[u8]) -> Result<(ShardV3Index, Vec<(String, ArrayRef)>)> {
    let mem = Mem(bytes.to_vec());
    let idx = futures::executor::block_on(read_shard_index(&mem, ""))?;
    let rows = idx.entity_count as usize * idx.epoch_count.max(1) as usize;
    let cols = idx
        .columns
        .iter()
        .map(|c| {
            let payload = bytes[c.offset as usize..c.offset as usize + c.compressed_len as usize].to_vec();
            Ok((c.name.clone(), decode_column_payload(c, payload, rows).with_context(|| c.name.clone())?))
        })
        .collect::<Result<_>>()?;
    Ok((idx, cols))
}

fn best_ms(mut f: impl FnMut() -> Result<()>) -> Result<f64> {
    let mut best = f64::MAX;
    for _ in 0..3 {
        let t = Instant::now();
        f()?;
        best = best.min(t.elapsed().as_secs_f64() * 1e3);
    }
    Ok(best)
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut codec = CodecPolicy::Auto;
    let mut paths = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--codec" {
            codec = match it.next().map(String::as_str) {
                Some("auto") => CodecPolicy::Auto,
                Some("lz4") => CodecPolicy::Lz4,
                Some("zstd") => CodecPolicy::Zstd,
                Some("none") => CodecPolicy::None,
                other => bail!("--codec auto|lz4|zstd|none, got {other:?}"),
            };
        } else {
            paths.push(a.clone());
        }
    }
    let Some(input) = paths.first() else { bail!("usage: shd4_convert <in.shd3> [out.shd4] [--codec auto|lz4|zstd|none]") };

    let mut v3 = std::fs::read(input)?;
    if v3.starts_with(&[0x1f, 0x8b]) {
        let mut raw = Vec::new();
        flate2::read::GzDecoder::new(&v3[..]).read_to_end(&mut raw)?;
        v3 = raw;
    }
    ensure!(v3.starts_with(b"SHD3"), "{input} is not an SHD3 file");
    let (idx, cols) = decode_all(&v3)?;
    let json_len = u32::from_le_bytes(v3[4..8].try_into()?) as usize;
    let header: ShardV3Schema = serde_json::from_slice(&v3[8..8 + json_len])?;

    // Struct members back into their List<Struct>, at the first member's position.
    let mut by_name: HashMap<String, ArrayRef> = cols.iter().cloned().collect();
    flex_format::struct_group::regroup_structs(&mut by_name, &idx.struct_groups)?;
    let mut logical = Vec::new();
    for (name, _) in &cols {
        let group = idx.struct_groups.iter().find(|g| g.members.contains(name));
        let key = group.map_or(name.clone(), |g| g.name.clone());
        if let Some(arr) = by_name.remove(&key) {
            logical.push((key, arr));
        }
    }
    let nullable: HashMap<&str, bool> = idx.columns.iter().map(|c| (c.name.as_str(), c.nullable)).collect();
    let rows = idx.entity_count as usize * idx.epoch_count.max(1) as usize;
    // Columns can differ in length (a per-entity id beside per-epoch values).
    let columns: Vec<_> = logical.into_iter().map(|(n, a)| { let nl = *nullable.get(n.as_str()).unwrap_or(&true); (n, a, nl) }).collect();

    let opts = EncodeOptionsV4 { codec, zstd_level: 1 };
    let bloom = match (&header.bloom_filter, header.bloom_fp_rate) {
        (Some(b64), Some(fp)) => Some((STANDARD.decode(b64)?, fp)),
        _ => None,
    };
    let t = Instant::now();
    let v4 = encode_shard_v4_columns(&columns, idx.epoch_count, idx.entity_count, bloom.as_ref().map(|(b, fp)| (b.as_slice(), *fp)), &opts)?;
    let encode_ms = t.elapsed().as_secs_f64() * 1e3;

    // Same arrays, column by column.
    let (_, back) = decode_all(&v4)?;
    ensure!(back.len() == cols.len(), "column count {} vs {}", back.len(), cols.len());
    for ((name, a), (name4, b)) in cols.iter().zip(&back) {
        ensure!(name == name4, "column order: {name} vs {name4}");
        ensure!(a.data_type() == b.data_type(), "{name}: {} vs {}", a.data_type(), b.data_type());
        ensure!(a.to_data() == b.to_data(), "{name}: values differ");
    }

    let v3_ms = best_ms(|| decode_all(&v3).map(drop))?;
    let v4_ms = best_ms(|| decode_all(&v4).map(drop))?;
    println!(
        "{}: {} cols, {} rows · SHD3 {:.2} MB, decode {:.1} ms · SHD4 {:.2} MB ({:+.0}%), decode {:.1} ms ({:.1}x), encode {:.0} ms · identical",
        std::path::Path::new(input).file_name().unwrap().to_string_lossy(),
        cols.len(),
        rows,
        v3.len() as f64 / 1e6,
        v3_ms,
        v4.len() as f64 / 1e6,
        (v4.len() as f64 / v3.len() as f64 - 1.0) * 100.0,
        v4_ms,
        v3_ms / v4_ms,
        encode_ms,
    );
    if let Some(out) = paths.get(1) {
        std::fs::write(out, &v4)?;
    }
    Ok(())
}
