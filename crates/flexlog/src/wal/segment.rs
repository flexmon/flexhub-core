//! WAL segment — a single Arrow IPC file with sequence metadata.
//!
//! Each segment is a self-contained Arrow IPC file containing one or more
//! RecordBatches, prefixed with a small metadata header for sequence tracking.
//!
//! On-disk layout:
//! ```text
//! [FWAL magic: 4 bytes]
//! [sequence: u64 LE]
//! [timestamp_ns: i64 LE]
//! [row_count: u32 LE]
//! [ipc_len: u32 LE]
//! [Arrow IPC file bytes...]
//! ```

use anyhow::{Context, Result, ensure};
use arrow::ipc::writer::FileWriter;
use arrow::ipc::reader::FileReader;
use arrow::record_batch::RecordBatch;
use std::io::Cursor;
use std::path::{Path, PathBuf};

/// Magic bytes identifying a FlexLog WAL segment.
pub const WAL_MAGIC: &[u8; 4] = b"FWAL";
/// Header size: magic(4) + sequence(8) + timestamp_ns(8) + row_count(4) + ipc_len(4) = 28
pub const WAL_HEADER_SIZE: usize = 28;

/// Metadata about a WAL segment (extracted from filename or header).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentMeta {
    /// Monotonic sequence number.
    pub sequence: u64,
    /// Creation timestamp (nanoseconds since epoch).
    pub timestamp_ns: i64,
    /// Number of rows in this segment.
    pub row_count: u32,
}

/// Generate the filename for a WAL segment.
pub fn segment_filename(sequence: u64) -> String {
    format!("seg-{:010}.wal", sequence)
}

/// Extract the sequence number from a segment filename.
pub fn parse_segment_filename(filename: &str) -> Option<u64> {
    let stem = Path::new(filename).file_stem()?.to_str()?;
    let seq_str = stem.strip_prefix("seg-")?;
    seq_str.parse::<u64>().ok()
}

/// Write a RecordBatch as a WAL segment file.
pub fn write_segment(
    dir: &Path,
    sequence: u64,
    timestamp_ns: i64,
    batch: &RecordBatch,
) -> Result<PathBuf> {
    let row_count = batch.num_rows() as u32;

    // Encode batch to Arrow IPC
    let mut ipc_buf = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut ipc_buf, &batch.schema())
            .context("Failed to create Arrow IPC writer")?;
        writer.write(batch).context("Failed to write batch to IPC")?;
        writer.finish().context("Failed to finish IPC writer")?;
    }

    let ipc_len = ipc_buf.len() as u32;

    // Build segment file
    let mut file_buf = Vec::with_capacity(WAL_HEADER_SIZE + ipc_buf.len());
    file_buf.extend_from_slice(WAL_MAGIC);
    file_buf.extend_from_slice(&sequence.to_le_bytes());
    file_buf.extend_from_slice(&timestamp_ns.to_le_bytes());
    file_buf.extend_from_slice(&row_count.to_le_bytes());
    file_buf.extend_from_slice(&ipc_len.to_le_bytes());
    file_buf.extend_from_slice(&ipc_buf);

    let path = dir.join(segment_filename(sequence));
    std::fs::write(&path, &file_buf)
        .context(format!("Failed to write WAL segment: {:?}", path))?;

    Ok(path)
}

/// Read and parse a WAL segment file, returning metadata + RecordBatch.
pub fn read_segment(path: &Path) -> Result<(SegmentMeta, RecordBatch)> {
    let data = std::fs::read(path)
        .context(format!("Failed to read WAL segment: {:?}", path))?;

    parse_segment_bytes(&data)
}

/// Parse segment bytes (for testing without disk).
pub fn parse_segment_bytes(data: &[u8]) -> Result<(SegmentMeta, RecordBatch)> {
    ensure!(data.len() >= WAL_HEADER_SIZE, "WAL segment too small");
    ensure!(&data[..4] == WAL_MAGIC, "Invalid WAL magic");

    let sequence = u64::from_le_bytes(data[4..12].try_into().unwrap());
    let timestamp_ns = i64::from_le_bytes(data[12..20].try_into().unwrap());
    let row_count = u32::from_le_bytes(data[20..24].try_into().unwrap());
    let ipc_len = u32::from_le_bytes(data[24..28].try_into().unwrap()) as usize;

    ensure!(
        data.len() >= WAL_HEADER_SIZE + ipc_len,
        "WAL segment truncated: expected {} bytes, got {}",
        WAL_HEADER_SIZE + ipc_len,
        data.len()
    );

    let ipc_data = &data[WAL_HEADER_SIZE..WAL_HEADER_SIZE + ipc_len];

    // Decode Arrow IPC
    let cursor = Cursor::new(ipc_data);
    let reader = FileReader::try_new(cursor, None)
        .context("Failed to create Arrow IPC reader")?;

    let batches: Vec<RecordBatch> = reader
        .into_iter()
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("Failed to read batches from IPC")?;

    ensure!(!batches.is_empty(), "WAL segment contains no batches");

    // We write one batch per segment
    let batch = batches.into_iter().next().unwrap();

    let meta = SegmentMeta {
        sequence,
        timestamp_ns,
        row_count,
    };

    Ok((meta, batch))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;
    use tempfile::TempDir;

    fn test_batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let ts = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
        let msg = StringArray::from(
            (0..rows).map(|i| format!("log line {}", i)).collect::<Vec<_>>(),
        );
        RecordBatch::try_new(schema, vec![Arc::new(ts), Arc::new(msg)]).unwrap()
    }

    #[test]
    fn test_segment_filename_format() {
        assert_eq!(segment_filename(0), "seg-0000000000.wal");
        assert_eq!(segment_filename(42), "seg-0000000042.wal");
        assert_eq!(segment_filename(999999), "seg-0000999999.wal");
    }

    #[test]
    fn test_parse_segment_filename() {
        assert_eq!(parse_segment_filename("seg-0000000042.wal"), Some(42));
        assert_eq!(parse_segment_filename("seg-0000000000.wal"), Some(0));
        assert_eq!(parse_segment_filename("not-a-segment.txt"), None);
    }

    #[test]
    fn test_write_and_read_segment() {
        let tmpdir = TempDir::new().unwrap();
        let batch = test_batch(100);

        let path = write_segment(tmpdir.path(), 1, 1712160000_000000000, &batch).unwrap();
        assert!(path.exists());

        let (meta, read_batch) = read_segment(&path).unwrap();
        assert_eq!(meta.sequence, 1);
        assert_eq!(meta.timestamp_ns, 1712160000_000000000);
        assert_eq!(meta.row_count, 100);
        assert_eq!(read_batch.num_rows(), 100);
        assert_eq!(read_batch.num_columns(), 2);

        // Verify data integrity
        let ts_col = read_batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ts_col.value(0), 0);
        assert_eq!(ts_col.value(99), 99);

        let msg_col = read_batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(msg_col.value(0), "log line 0");
        assert_eq!(msg_col.value(99), "log line 99");
    }

    #[test]
    fn test_segment_magic_validation() {
        let mut bad_data = vec![0u8; 100];
        bad_data[..4].copy_from_slice(b"BAAD");

        let result = parse_segment_bytes(&bad_data);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Invalid WAL magic"));
    }

    #[test]
    fn test_segment_truncation_detection() {
        let result = parse_segment_bytes(&[0u8; 10]);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too small"));
    }
}
