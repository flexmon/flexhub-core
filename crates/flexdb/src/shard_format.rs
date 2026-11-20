//! Column-indexed shard format v2 (SHD2).
//!
//! Layout:
//!   [Header 16B] [Column Index N×24B] [Column 0 data] [Column 1 data] ...
//!
//! Each column is independently gzip-compressed, enabling HTTP Range Requests
//! for selective column fetching. Only the columns needed by a query are
//! downloaded from GCS — the rest are never transferred.
//!
//! Zero-copy: decompressed column buffer IS the typed array (f32/u64/etc),
//! read directly as Arrow arrays with no further copies.

use std::io::Write;

use anyhow::Result;

// ── Constants ──

/// Magic bytes for shard format v2
#[allow(dead_code)]
pub const SHARD_V2_MAGIC: &[u8; 4] = b"SHD2";

/// Header size is fixed at 16 bytes
#[allow(dead_code)]
pub const HEADER_SIZE: usize = 16;

/// Each column index entry is 24 bytes
#[allow(dead_code)]
pub const COLUMN_INDEX_ENTRY_SIZE: usize = 24;

/// Column flag: data is gzip-compressed
#[allow(dead_code)]
pub const FLAG_COMPRESSED: u8 = 0x01;

// ── Types ──

/// Parsed shard v2 index — the result of reading just the header + column index
/// (typically < 1 KB, fetched with a single HTTP Range request).
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ShardIndex {
    pub version: u16,
    pub column_count: u16,
    pub epoch_count: u32,
    pub entity_count: u32,
    pub columns: Vec<ShardColumnEntry>,
}

/// One column's metadata in the shard index.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ShardColumnEntry {
    /// FNV-1a hash of column name (for fast matching without string comparison)
    pub name_hash: u32,
    /// Type code (matches *Flex type codes: 0x01=f32, 0x02=f64, etc.)
    pub type_code: u8,
    /// Whether this column's data is gzip-compressed
    pub compressed: bool,
    /// Absolute byte offset of this column's data in the file
    pub offset: u64,
    /// Size of the data block in the file (compressed size if compressed)
    pub compressed_len: u32,
    /// Size of the decompressed data (enables exact pre-allocation)
    pub decompressed_len: u32,
}

#[allow(dead_code)]
impl ShardIndex {
    /// Total bytes for header + column index (the "index region" to range-read).
    pub fn index_size(&self) -> usize {
        HEADER_SIZE + self.columns.len() * COLUMN_INDEX_ENTRY_SIZE
    }

    /// Find columns matching the given name hashes.
    /// Returns entries in the same order as `wanted_hashes`.
    pub fn select_columns(&self, wanted_hashes: &[u32]) -> Vec<&ShardColumnEntry> {
        wanted_hashes.iter()
            .filter_map(|h| self.columns.iter().find(|c| c.name_hash == *h))
            .collect()
    }

    /// Get the byte ranges needed for the selected columns.
    /// Returns `(column_entry, Range<u64>)` pairs suitable for `read_ranges()`.
    pub fn column_ranges(&self, wanted_hashes: &[u32]) -> Vec<(&ShardColumnEntry, std::ops::Range<u64>)> {
        self.select_columns(wanted_hashes).into_iter()
            .map(|c| (c, c.offset..c.offset + c.compressed_len as u64))
            .collect()
    }
}

// ── Parsing ──

/// Parse a shard v2 index from the header + index bytes.
/// Input must be at least `HEADER_SIZE` bytes; the column index follows.
#[allow(dead_code)]
pub fn parse_shard_index(bytes: &[u8]) -> Result<ShardIndex> {
    if bytes.len() < HEADER_SIZE {
        anyhow::bail!("Shard v2: buffer too small for header ({} < {})", bytes.len(), HEADER_SIZE);
    }

    // Validate magic
    if &bytes[0..4] != SHARD_V2_MAGIC {
        anyhow::bail!(
            "Shard v2: invalid magic {:?}, expected {:?}",
            &bytes[0..4], SHARD_V2_MAGIC,
        );
    }

    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    let column_count = u16::from_le_bytes([bytes[6], bytes[7]]);
    let epoch_count = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let entity_count = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);

    let index_bytes_needed = column_count as usize * COLUMN_INDEX_ENTRY_SIZE;
    let total_needed = HEADER_SIZE + index_bytes_needed;

    if bytes.len() < total_needed {
        anyhow::bail!(
            "Shard v2: buffer too small for column index ({} < {})",
            bytes.len(), total_needed,
        );
    }

    let mut columns = Vec::with_capacity(column_count as usize);
    for i in 0..column_count as usize {
        let base = HEADER_SIZE + i * COLUMN_INDEX_ENTRY_SIZE;
        let name_hash = u32::from_le_bytes([bytes[base], bytes[base + 1], bytes[base + 2], bytes[base + 3]]);
        let type_code = bytes[base + 4];
        let flags = bytes[base + 5];
        // bytes[base+6..base+8] = reserved
        let offset = u64::from_le_bytes([
            bytes[base + 8], bytes[base + 9], bytes[base + 10], bytes[base + 11],
            bytes[base + 12], bytes[base + 13], bytes[base + 14], bytes[base + 15],
        ]);
        let compressed_len = u32::from_le_bytes([
            bytes[base + 16], bytes[base + 17], bytes[base + 18], bytes[base + 19],
        ]);
        let decompressed_len = u32::from_le_bytes([
            bytes[base + 20], bytes[base + 21], bytes[base + 22], bytes[base + 23],
        ]);

        columns.push(ShardColumnEntry {
            name_hash,
            type_code,
            compressed: flags & FLAG_COMPRESSED != 0,
            offset,
            compressed_len,
            decompressed_len,
        });
    }

    Ok(ShardIndex {
        version,
        column_count,
        epoch_count,
        entity_count,
        columns,
    })
}

/// High-level API to fetch specific columns from a shard v2 file via range requests.
///
/// This handles:
/// 1. Reading the header and column index (one range read).
/// 2. Parsing the index to find the byte ranges for the requested `wanted_hashes`.
/// 3. Fetching just the required column data (one multi-range read).
/// 4. Decompressing each column independently.
///
/// Returns the decompressed column buffers in the same order as `wanted_hashes`.
#[allow(dead_code)]
pub async fn fetch_shard_columns(
    shard_path: &str,
    store: &crate::storage::FlexStore,
    wanted_hashes: &[u32],
) -> Result<Vec<Vec<u8>>> {
    // 1. Read header to get column count
    let header_bytes = store.read_range(shard_path, 0..HEADER_SIZE as u64).await
        .map_err(|e| anyhow::anyhow!("Failed to read shard v2 header: {}", e))?;

    let col_count = u16::from_le_bytes([header_bytes[6], header_bytes[7]]) as usize;
    let index_size = HEADER_SIZE + col_count * COLUMN_INDEX_ENTRY_SIZE;

    // 2. Read full index
    let index_bytes = store.read_range(shard_path, 0..index_size as u64).await
        .map_err(|e| anyhow::anyhow!("Failed to read shard v2 index: {}", e))?;

    let index = parse_shard_index(&index_bytes)?;

    // 3. Identify ranges for wanted columns
    let selected_ranges = index.column_ranges(wanted_hashes);
    if selected_ranges.is_empty() {
        return Ok(vec![]);
    }

    // 4. Multi-range fetch
    let ranges: Vec<std::ops::Range<u64>> = selected_ranges.iter().map(|(_, r)| r.clone()).collect();
    let compressed_blocks = store.read_ranges(shard_path, &ranges).await
        .map_err(|e| anyhow::anyhow!("Failed to read shard v2 column data: {}", e))?;

    // 5. Decompress
    let mut results = Vec::with_capacity(selected_ranges.len());
    for (i, (col, _)) in selected_ranges.iter().enumerate() {
        let decompressed = decompress_column(
            &compressed_blocks[i], col.decompressed_len as usize,
        )?;
        results.push(decompressed);
    }

    Ok(results)
}

/// Same as fetch_shard_columns, but returns a map from name_hash to decompressed data.
#[allow(dead_code)]
pub async fn fetch_shard_column_map(
    shard_path: &str,
    store: &crate::storage::FlexStore,
    wanted_hashes: &[u32],
) -> Result<std::collections::HashMap<u32, Vec<u8>>> {
    let columns = fetch_shard_columns(shard_path, store, wanted_hashes).await?;
    let mut map = std::collections::HashMap::with_capacity(wanted_hashes.len());
    for (i, &hash) in wanted_hashes.iter().enumerate() {
        if i < columns.len() {
            map.insert(hash, columns[i].clone());
        }
    }
    Ok(map)
}

/// Detect if raw bytes are a shard v2 file (by checking magic).
/// Works on the first 4 bytes of any file.
#[allow(dead_code)]
pub fn is_shard_v2(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && &bytes[0..4] == SHARD_V2_MAGIC
}

pub use flex_format::common::fnv1a_hash;

// ── Encoding ──

/// Encode columns into a shard v2 file.
///
/// Each `(name, data)` pair is a column name and its raw typed array bytes.
/// All columns are gzip-compressed independently.
///
/// Returns the complete shard v2 file bytes.
#[allow(dead_code)]
pub fn encode_shard(
    columns: &[(&str, u8, &[u8])], // (name, type_code, raw_bytes)
    epoch_count: u32,
    entity_count: u32,
) -> Result<Vec<u8>> {
    let column_count = columns.len() as u16;
    let index_region_size = HEADER_SIZE + columns.len() * COLUMN_INDEX_ENTRY_SIZE;

    // Compress each column and track offsets
    let mut compressed_columns: Vec<Vec<u8>> = Vec::with_capacity(columns.len());
    let mut entries: Vec<(u32, u8, u32, u32)> = Vec::with_capacity(columns.len()); // (hash, type, compressed_len, decompressed_len)

    for (name, type_code, data) in columns {
        let hash = fnv1a_hash(name);
        let compressed = gzip_compress(data)?;
        entries.push((hash, *type_code, compressed.len() as u32, data.len() as u32));
        compressed_columns.push(compressed);
    }

    // Calculate offsets (columns laid out sequentially after the index region)
    let mut current_offset = index_region_size as u64;
    let mut offsets: Vec<u64> = Vec::with_capacity(columns.len());
    for col in &compressed_columns {
        offsets.push(current_offset);
        current_offset += col.len() as u64;
    }

    // Build the file
    let total_size = current_offset as usize;
    let mut buf = Vec::with_capacity(total_size);

    // Header (16 bytes)
    buf.extend_from_slice(SHARD_V2_MAGIC);
    buf.extend_from_slice(&2u16.to_le_bytes()); // version
    buf.extend_from_slice(&column_count.to_le_bytes());
    buf.extend_from_slice(&epoch_count.to_le_bytes());
    buf.extend_from_slice(&entity_count.to_le_bytes());

    // Column index (N × 24 bytes)
    for (i, (hash, type_code, compressed_len, decompressed_len)) in entries.iter().enumerate() {
        buf.extend_from_slice(&hash.to_le_bytes());       // name_hash: u32
        buf.push(*type_code);                               // type_code: u8
        buf.push(FLAG_COMPRESSED);                          // flags: u8
        buf.extend_from_slice(&0u16.to_le_bytes());        // reserved: u16
        buf.extend_from_slice(&offsets[i].to_le_bytes());  // offset: u64
        buf.extend_from_slice(&compressed_len.to_le_bytes()); // compressed_len: u32
        buf.extend_from_slice(&decompressed_len.to_le_bytes()); // decompressed_len: u32
    }

    // Column data blocks
    for col in &compressed_columns {
        buf.extend_from_slice(col);
    }

    debug_assert_eq!(buf.len(), total_size);
    Ok(buf)
}

/// Decompress a single column's data from its compressed bytes.
/// Pre-allocates exact output buffer from `decompressed_len`.
#[allow(dead_code)]
pub fn decompress_column(compressed: &[u8], decompressed_len: usize) -> Result<Vec<u8>> {
    use flate2::read::GzDecoder;
    use std::io::Read;

    let mut decoder = GzDecoder::new(compressed);
    let mut output = Vec::with_capacity(decompressed_len);
    decoder.read_to_end(&mut output)?;

    if output.len() != decompressed_len {
        anyhow::bail!(
            "Shard v2 decompress: expected {} bytes, got {}",
            decompressed_len, output.len(),
        );
    }

    Ok(output)
}

// ── Hash ──
// (Re-exported from flex_format::common above)

// ── Compression helpers ──

#[allow(dead_code)]
fn gzip_compress(data: &[u8]) -> Result<Vec<u8>> {
    use flate2::write::GzEncoder;
    use flate2::Compression;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

// ── Tests ──

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fnv1a_hash_deterministic() {
        assert_eq!(fnv1a_hash("demand_mbps"), fnv1a_hash("demand_mbps"));
        assert_ne!(fnv1a_hash("demand_mbps"), fnv1a_hash("sinr"));
    }

    #[test]
    fn test_fnv1a_hash_known_values() {
        // FNV-1a for empty string
        assert_eq!(fnv1a_hash(""), 0x811c9dc5);
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let col_a: Vec<f32> = vec![1.0, 2.0, 3.0, 4.0];
        let col_b: Vec<f32> = vec![10.0, 20.0, 30.0, 40.0];
        let col_a_bytes = bytemuck::cast_slice::<f32, u8>(&col_a);
        let col_b_bytes = bytemuck::cast_slice::<f32, u8>(&col_b);

        let encoded = encode_shard(
            &[("demand_mbps", 0x01, col_a_bytes), ("sinr", 0x01, col_b_bytes)],
            2, // epoch_count
            2, // entity_count
        ).unwrap();

        // Parse the index
        let index = parse_shard_index(&encoded).unwrap();
        assert_eq!(index.version, 2);
        assert_eq!(index.column_count, 2);
        assert_eq!(index.epoch_count, 2);
        assert_eq!(index.entity_count, 2);
        assert_eq!(index.columns.len(), 2);

        // Verify column entries
        assert_eq!(index.columns[0].name_hash, fnv1a_hash("demand_mbps"));
        assert_eq!(index.columns[1].name_hash, fnv1a_hash("sinr"));
        assert_eq!(index.columns[0].type_code, 0x01);
        assert!(index.columns[0].compressed);
        assert_eq!(index.columns[0].decompressed_len, col_a_bytes.len() as u32);
        assert_eq!(index.columns[1].decompressed_len, col_b_bytes.len() as u32);

        // Decompress column A
        let c0 = &index.columns[0];
        let compressed_a = &encoded[c0.offset as usize..(c0.offset + c0.compressed_len as u64) as usize];
        let decompressed_a = decompress_column(compressed_a, c0.decompressed_len as usize).unwrap();
        let values_a: &[f32] = bytemuck::cast_slice(&decompressed_a);
        assert_eq!(values_a, &[1.0, 2.0, 3.0, 4.0]);

        // Decompress column B
        let c1 = &index.columns[1];
        let compressed_b = &encoded[c1.offset as usize..(c1.offset + c1.compressed_len as u64) as usize];
        let decompressed_b = decompress_column(compressed_b, c1.decompressed_len as usize).unwrap();
        let values_b: &[f32] = bytemuck::cast_slice(&decompressed_b);
        assert_eq!(values_b, &[10.0, 20.0, 30.0, 40.0]);
    }

    #[test]
    fn test_is_shard_v2_detection() {
        let mut v2_bytes = Vec::new();
        v2_bytes.extend_from_slice(SHARD_V2_MAGIC);
        v2_bytes.extend_from_slice(&[0u8; 12]);
        assert!(is_shard_v2(&v2_bytes));

        // MFB v1 magic — should NOT be detected as v2
        let mut v1_bytes = Vec::new();
        v1_bytes.extend_from_slice(b"MFB1");
        v1_bytes.extend_from_slice(&[0u8; 12]);
        assert!(!is_shard_v2(&v1_bytes));

        // Too short
        assert!(!is_shard_v2(&[0, 1, 2]));
    }

    #[test]
    fn test_select_columns_by_hash() {
        let col_a = vec![1.0f32; 100];
        let col_b = vec![2.0f32; 100];
        let col_c = vec![3.0f32; 100];
        let a_bytes = bytemuck::cast_slice::<f32, u8>(&col_a);
        let b_bytes = bytemuck::cast_slice::<f32, u8>(&col_b);
        let c_bytes = bytemuck::cast_slice::<f32, u8>(&col_c);

        let encoded = encode_shard(
            &[("alpha", 0x01, a_bytes), ("beta", 0x01, b_bytes), ("gamma", 0x01, c_bytes)],
            1, 100,
        ).unwrap();

        let index = parse_shard_index(&encoded).unwrap();

        // Select only "beta" — should return exactly 1 column
        let wanted = vec![fnv1a_hash("beta")];
        let selected = index.select_columns(&wanted);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].name_hash, fnv1a_hash("beta"));

        // Verify range
        let ranges = index.column_ranges(&wanted);
        assert_eq!(ranges.len(), 1);
        let (entry, range) = &ranges[0];
        assert_eq!(range.start, entry.offset);
        assert_eq!(range.end - range.start, entry.compressed_len as u64);
    }

    #[test]
    fn test_index_size_calculation() {
        let index = ShardIndex {
            version: 2,
            column_count: 5,
            epoch_count: 60,
            entity_count: 1000,
            columns: vec![ShardColumnEntry {
                name_hash: 0,
                type_code: 0x01,
                compressed: true,
                offset: 0,
                compressed_len: 0,
                decompressed_len: 0,
            }; 5],
        };

        assert_eq!(index.index_size(), 16 + 5 * 24); // 136 bytes
    }

    #[test]
    fn test_selective_read_fetches_only_needed_bytes() {
        // ═══════════════════════════════════════
        // PROOF: Selective read only fetches the exact column bytes needed,
        // NOT the entire file. This is the core of the SHD2 advantage.
        // ═══════════════════════════════════════

        // Create a shard with 10 large columns (1000 rows × 4 bytes = 4KB each)
        let rows = 1000usize;
        let mut columns: Vec<(&str, u8, Vec<u8>)> = Vec::new();
        let col_names = [
            "col_a", "col_b", "col_c", "col_d", "col_e",
            "col_f", "col_g", "col_h", "col_i", "col_j",
        ];
        for (i, name) in col_names.iter().enumerate() {
            let data: Vec<f32> = (0..rows).map(|r| (r * 10 + i) as f32).collect();
            columns.push((name, 0x01, bytemuck::cast_slice::<f32, u8>(&data).to_vec()));
        }

        let col_refs: Vec<(&str, u8, &[u8])> = columns.iter()
            .map(|(name, tc, data)| (*name, *tc, data.as_slice()))
            .collect();

        let encoded = encode_shard(&col_refs, 1, rows as u32).unwrap();
        let total_file_size = encoded.len();

        // Parse the index (this is the "metadata-only" read — no column data)
        let index = parse_shard_index(&encoded).unwrap();
        let index_bytes = index.index_size();

        // Request only 2 out of 10 columns
        let wanted = vec![fnv1a_hash("col_c"), fnv1a_hash("col_h")];
        let ranges = index.column_ranges(&wanted);

        assert_eq!(ranges.len(), 2, "Should find exactly 2 columns");

        // Calculate total bytes that would be fetched via Range Requests
        let selective_bytes: u64 = ranges.iter().map(|(_, r)| r.end - r.start).sum();
        let total_fetch_bytes = index_bytes as u64 + selective_bytes;

        println!("═══════════════════════════════════════════════");
        println!(" Selective Read Proof");
        println!("═══════════════════════════════════════════════");
        println!("  Total file size:        {} bytes", total_file_size);
        println!("  Index-only read:        {} bytes", index_bytes);
        println!("  Selective column bytes:  {} bytes (2 of 10 columns)", selective_bytes);
        println!("  Total selective fetch:   {} bytes", total_fetch_bytes);
        println!("  Savings:                 {:.1}% of file NOT transferred",
            (1.0 - total_fetch_bytes as f64 / total_file_size as f64) * 100.0);
        println!("═══════════════════════════════════════════════");

        // PROOF: selective fetch should be MUCH less than total file
        assert!(
            total_fetch_bytes < total_file_size as u64 / 2,
            "Selective fetch ({} bytes) should be less than half the file ({} bytes). \
             We requested 2/10 columns, so ~20% expected.",
            total_fetch_bytes, total_file_size
        );

        // PROOF: index-only read is tiny
        assert!(
            index_bytes < total_file_size / 10,
            "Index-only read ({} bytes) should be <10% of file ({} bytes)",
            index_bytes, total_file_size
        );

        // PROOF: the column data we DO fetch is correct
        for (entry, range) in &ranges {
            let compressed_data = &encoded[range.start as usize..range.end as usize];
            let decompressed = decompress_column(compressed_data, entry.decompressed_len as usize).unwrap();
            let values: &[f32] = bytemuck::cast_slice(&decompressed);
            assert_eq!(values.len(), rows, "Column should have {} rows", rows);
        }

        // Verify specific column values
        let col_c_entry = index.columns.iter().find(|c| c.name_hash == fnv1a_hash("col_c")).unwrap();
        let col_c_data = &encoded[col_c_entry.offset as usize..(col_c_entry.offset + col_c_entry.compressed_len as u64) as usize];
        let col_c_values: Vec<f32> = bytemuck::cast_slice::<u8, f32>(
            &decompress_column(col_c_data, col_c_entry.decompressed_len as usize).unwrap()
        ).to_vec();
        assert_eq!(col_c_values[0], 2.0);  // col_c index=2, row 0 → 0*10+2=2.0
        assert_eq!(col_c_values[1], 12.0); // row 1 → 1*10+2=12.0
    }
}
