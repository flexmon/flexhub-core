//! Write-Ahead Log (WAL) for crash-safe log buffering.
//!
//! Writes Arrow IPC batches to sequenced segment files on local disk.
//! Supports ACK-based cleanup, overflow policies, and replay-on-reconnect
//! for guaranteed delivery to FlexStream.
//!
//! ## Lifecycle
//!
//! 1. **Normal**: write batch → WAL segment → ship to sink → ACK → delete segment
//! 2. **Outage**: continue writing segments to disk, bounded by `max_disk_bytes`
//! 3. **Recovery**: replay all unACK'd segments in sequence order, then resume live
//!
//! ## Overflow Policies
//!
//! - `drop_oldest`: evict oldest segments to stay within disk budget (default)
//! - `block`: apply backpressure — block new writes until space is available

pub mod segment;

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::{debug, info, warn};

use crate::config::WalConfig;
use segment::{SegmentMeta, read_segment, write_segment, parse_segment_filename};

/// Overflow policy when WAL exceeds disk budget.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OverflowPolicy {
    /// Drop oldest segments to make room (default).
    DropOldest,
    /// Block new writes until space is available.
    Block,
}

impl From<&str> for OverflowPolicy {
    fn from(s: &str) -> Self {
        match s {
            "block" => Self::Block,
            _ => Self::DropOldest,
        }
    }
}

/// WAL writer — appends Arrow batches as sequenced segment files.
pub struct WalWriter {
    /// Directory containing WAL segment files.
    dir: PathBuf,
    /// Next sequence number to assign.
    next_sequence: AtomicU64,
    /// Maximum disk usage in bytes.
    max_disk_bytes: u64,
    /// Maximum segment age in seconds.
    max_age_secs: u64,
    /// Overflow policy.
    overflow_policy: OverflowPolicy,
    /// Current disk usage tracking (approximate).
    current_disk_bytes: u64,
    /// Track live segments: sequence → (path, size_bytes, timestamp_ns).
    segments: BTreeMap<u64, SegmentRecord>,
}

/// Internal record of a WAL segment.
#[derive(Debug, Clone)]
struct SegmentRecord {
    path: PathBuf,
    size_bytes: u64,
    timestamp_ns: i64,
}

impl WalWriter {
    /// Create a new WAL writer, recovering any existing segments from disk.
    pub fn new(config: &WalConfig) -> Result<Self> {
        let dir = PathBuf::from(&config.path);
        std::fs::create_dir_all(&dir)
            .context(format!("Failed to create WAL directory: {:?}", dir))?;

        let overflow_policy = OverflowPolicy::from(config.overflow_policy.as_str());

        let mut wal = Self {
            dir,
            next_sequence: AtomicU64::new(0),
            max_disk_bytes: config.max_disk_bytes,
            max_age_secs: config.max_age_secs,
            overflow_policy,
            current_disk_bytes: 0,
            segments: BTreeMap::new(),
        };

        wal.recover()?;

        info!(
            dir = %wal.dir.display(),
            segments = wal.segments.len(),
            disk_bytes = wal.current_disk_bytes,
            next_seq = wal.next_sequence.load(Ordering::Relaxed),
            overflow_policy = ?wal.overflow_policy,
            "WAL initialized"
        );

        Ok(wal)
    }

    /// Create a WAL writer with a custom directory (for testing).
    pub fn with_dir(dir: &Path, max_disk_bytes: u64, max_age_secs: u64, overflow_policy: OverflowPolicy) -> Result<Self> {
        std::fs::create_dir_all(dir)
            .context(format!("Failed to create WAL directory: {:?}", dir))?;

        let mut wal = Self {
            dir: dir.to_path_buf(),
            next_sequence: AtomicU64::new(0),
            max_disk_bytes,
            max_age_secs,
            overflow_policy,
            current_disk_bytes: 0,
            segments: BTreeMap::new(),
        };

        wal.recover()?;
        Ok(wal)
    }

    /// Write a RecordBatch to the WAL.
    ///
    /// Returns the sequence number assigned to this segment.
    pub fn write(&mut self, batch: &RecordBatch, timestamp_ns: i64) -> Result<u64> {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);

        // Enforce overflow policy before writing
        self.enforce_limits()?;

        let path = write_segment(&self.dir, sequence, timestamp_ns, batch)?;

        let size = std::fs::metadata(&path)
            .map(|m| m.len())
            .unwrap_or(0);

        self.segments.insert(sequence, SegmentRecord {
            path: path.clone(),
            size_bytes: size,
            timestamp_ns,
        });
        self.current_disk_bytes += size;

        debug!(
            sequence,
            rows = batch.num_rows(),
            size_bytes = size,
            total_segments = self.segments.len(),
            total_disk_bytes = self.current_disk_bytes,
            "WAL segment written"
        );

        Ok(sequence)
    }

    /// Acknowledge a sequence — the segment has been successfully delivered.
    ///
    /// Deletes the segment file from disk and removes it from tracking.
    pub fn ack(&mut self, sequence: u64) -> Result<()> {
        if let Some(record) = self.segments.remove(&sequence) {
            if record.path.exists() {
                std::fs::remove_file(&record.path)
                    .context(format!("Failed to delete ACK'd segment: {:?}", record.path))?;
            }
            self.current_disk_bytes = self.current_disk_bytes.saturating_sub(record.size_bytes);
            debug!(sequence, "WAL segment ACK'd and deleted");
        }
        Ok(())
    }

    /// Acknowledge all segments up to and including the given sequence.
    pub fn ack_up_to(&mut self, sequence: u64) -> Result<()> {
        let to_ack: Vec<u64> = self.segments.keys()
            .take_while(|&&s| s <= sequence)
            .cloned()
            .collect();

        for seq in to_ack {
            self.ack(seq)?;
        }
        Ok(())
    }

    /// Get all unacknowledged segments in sequence order for replay.
    pub fn pending_segments(&self) -> Vec<u64> {
        self.segments.keys().cloned().collect()
    }

    /// Read a specific segment by sequence number.
    pub fn read_segment(&self, sequence: u64) -> Result<(SegmentMeta, RecordBatch)> {
        let record = self.segments.get(&sequence)
            .context(format!("Segment {} not found in WAL", sequence))?;

        read_segment(&record.path)
    }

    /// Replay all pending segments in order, calling the handler for each.
    ///
    /// Returns the number of segments replayed.
    pub fn replay<F>(&self, mut handler: F) -> Result<usize>
    where
        F: FnMut(u64, &RecordBatch) -> Result<()>,
    {
        let sequences = self.pending_segments();
        let count = sequences.len();

        for seq in &sequences {
            let (meta, batch) = self.read_segment(*seq)?;
            handler(meta.sequence, &batch)?;
        }

        Ok(count)
    }

    /// Number of pending (unACK'd) segments.
    pub fn pending_count(&self) -> usize {
        self.segments.len()
    }

    /// Current disk usage in bytes.
    pub fn disk_usage(&self) -> u64 {
        self.current_disk_bytes
    }

    /// Get the highest committed sequence number.
    pub fn highest_sequence(&self) -> Option<u64> {
        self.segments.keys().last().cloned()
    }

    /// Get the lowest pending sequence number.
    pub fn lowest_sequence(&self) -> Option<u64> {
        self.segments.keys().next().cloned()
    }

    /// Recover existing segments from the WAL directory.
    fn recover(&mut self) -> Result<()> {
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };

        let mut max_seq = 0u64;

        for entry in entries {
            let entry = entry?;
            let path = entry.path();

            if let Some(filename) = path.file_name().and_then(|f| f.to_str()) {
                if let Some(seq) = parse_segment_filename(filename) {
                    let size = entry.metadata().map(|m| m.len()).unwrap_or(0);

                    let timestamp_ns = match read_segment_timestamp(&path) {
                        Ok(ts) => ts,
                        Err(e) => {
                            warn!(path = %path.display(), error = %e, "Skipping corrupt WAL segment");
                            continue;
                        }
                    };

                    self.segments.insert(seq, SegmentRecord {
                        path,
                        size_bytes: size,
                        timestamp_ns,
                    });
                    self.current_disk_bytes += size;

                    if seq >= max_seq {
                        max_seq = seq + 1;
                    }
                }
            }
        }

        self.next_sequence.store(max_seq, Ordering::Relaxed);
        Ok(())
    }

    /// Enforce disk limits via overflow policy.
    fn enforce_limits(&mut self) -> Result<()> {
        self.evict_expired();

        if self.current_disk_bytes >= self.max_disk_bytes {
            match self.overflow_policy {
                OverflowPolicy::DropOldest => {
                    self.evict_oldest()?;
                }
                OverflowPolicy::Block => {
                    anyhow::bail!(
                        "WAL disk budget exceeded ({} >= {}) and overflow_policy = block",
                        self.current_disk_bytes,
                        self.max_disk_bytes
                    );
                }
            }
        }
        Ok(())
    }

    /// Evict the oldest segment to free space.
    fn evict_oldest(&mut self) -> Result<()> {
        while self.current_disk_bytes >= self.max_disk_bytes {
            if let Some((&oldest_seq, _)) = self.segments.iter().next() {
                warn!(sequence = oldest_seq, "WAL overflow — dropping oldest segment");
                self.ack(oldest_seq)?;
            } else {
                break;
            }
        }
        Ok(())
    }

    /// Evict segments that exceed max_age.
    fn evict_expired(&mut self) {
        if self.max_age_secs == 0 {
            return;
        }

        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let max_age_ns = self.max_age_secs as i64 * 1_000_000_000;
        let cutoff_ns = now_ns - max_age_ns;

        let expired: Vec<u64> = self.segments.iter()
            .filter(|(_, rec)| rec.timestamp_ns < cutoff_ns)
            .map(|(&seq, _)| seq)
            .collect();

        for seq in expired {
            if let Some(rec) = self.segments.remove(&seq) {
                if rec.path.exists() {
                    let _ = std::fs::remove_file(&rec.path);
                }
                self.current_disk_bytes = self.current_disk_bytes.saturating_sub(rec.size_bytes);
                debug!(sequence = seq, "WAL segment expired and evicted");
            }
        }
    }
}

/// Read just the timestamp from a segment header (for recovery).
fn read_segment_timestamp(path: &Path) -> Result<i64> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut header = [0u8; segment::WAL_HEADER_SIZE];
    file.read_exact(&mut header)?;

    if &header[..4] != segment::WAL_MAGIC {
        anyhow::bail!("Invalid WAL magic in {:?}", path);
    }

    Ok(i64::from_le_bytes(header[12..20].try_into().unwrap()))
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
            Field::new("id", DataType::Int64, false),
            Field::new("msg", DataType::Utf8, false),
        ]));
        let ids = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
        let msgs = StringArray::from(
            (0..rows).map(|i| format!("message {}", i)).collect::<Vec<_>>(),
        );
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(msgs)]).unwrap()
    }

    fn now_ns() -> i64 {
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    }

    #[test]
    fn test_wal_write_and_read_segments() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        let ts = now_ns();
        for i in 0..5 {
            let batch = test_batch(10);
            let seq = wal.write(&batch, ts + i * 1_000_000_000).unwrap();
            assert_eq!(seq, i as u64);
        }

        assert_eq!(wal.pending_count(), 5);
        assert_eq!(wal.pending_segments(), vec![0, 1, 2, 3, 4]);

        for seq in 0..5u64 {
            let (meta, batch) = wal.read_segment(seq).unwrap();
            assert_eq!(meta.sequence, seq);
            assert_eq!(meta.row_count, 10);
            assert_eq!(batch.num_rows(), 10);
        }
    }

    #[test]
    fn test_wal_ack_deletes_segment() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        let ts = now_ns();
        for i in 0..5 {
            wal.write(&test_batch(10), ts + i).unwrap();
        }
        assert_eq!(wal.pending_count(), 5);

        wal.ack(2).unwrap();
        assert_eq!(wal.pending_count(), 4);
        assert_eq!(wal.pending_segments(), vec![0, 1, 3, 4]);

        let seg2_path = tmpdir.path().join(segment::segment_filename(2));
        assert!(!seg2_path.exists());

        assert!(tmpdir.path().join(segment::segment_filename(0)).exists());
        assert!(tmpdir.path().join(segment::segment_filename(4)).exists());
    }

    #[test]
    fn test_wal_ack_up_to() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        let ts = now_ns();
        for i in 0..5 {
            wal.write(&test_batch(10), ts + i).unwrap();
        }

        wal.ack_up_to(2).unwrap();
        assert_eq!(wal.pending_count(), 2);
        assert_eq!(wal.pending_segments(), vec![3, 4]);
    }

    #[test]
    fn test_wal_replay_after_crash() {
        let tmpdir = TempDir::new().unwrap();
        let ts = now_ns();

        {
            let mut wal = WalWriter::with_dir(
                tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
            ).unwrap();

            for i in 0..5 {
                wal.write(&test_batch(10 + i), ts + i as i64).unwrap();
            }
            wal.ack(0).unwrap();
            wal.ack(1).unwrap();
        }

        let wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        assert_eq!(wal.pending_count(), 3);
        assert_eq!(wal.pending_segments(), vec![2, 3, 4]);

        let mut replayed = Vec::new();
        wal.replay(|seq, batch| {
            replayed.push((seq, batch.num_rows()));
            Ok(())
        }).unwrap();

        assert_eq!(replayed.len(), 3);
        assert_eq!(replayed[0], (2, 12));
        assert_eq!(replayed[1], (3, 13));
        assert_eq!(replayed[2], (4, 14));
    }

    #[test]
    fn test_wal_overflow_drops_oldest() {
        let tmpdir = TempDir::new().unwrap();
        let batch = test_batch(100);
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 1, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        let ts = now_ns();
        wal.write(&batch, ts).unwrap();
        wal.write(&batch, ts + 1).unwrap();
        wal.write(&batch, ts + 2).unwrap();

        assert_eq!(wal.pending_count(), 1);
        assert_eq!(wal.pending_segments(), vec![2]);
    }

    #[test]
    fn test_wal_block_policy_returns_error() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 1, 0, OverflowPolicy::Block,
        ).unwrap();

        let ts = now_ns();
        wal.write(&test_batch(10), ts).unwrap();

        let result = wal.write(&test_batch(10), ts + 1);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("overflow_policy = block"));
    }

    #[test]
    fn test_wal_sequence_numbering_is_monotonic() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        let ts = now_ns();
        let mut sequences = Vec::new();
        for i in 0..10 {
            let seq = wal.write(&test_batch(5), ts + i).unwrap();
            sequences.push(seq);
        }

        for i in 1..sequences.len() {
            assert!(sequences[i] > sequences[i - 1]);
        }
    }

    #[test]
    fn test_wal_recovery_continues_sequence() {
        let tmpdir = TempDir::new().unwrap();
        let ts = now_ns();

        {
            let mut wal = WalWriter::with_dir(
                tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
            ).unwrap();
            for i in 0..5 {
                wal.write(&test_batch(5), ts + i).unwrap();
            }
        }

        {
            let mut wal = WalWriter::with_dir(
                tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
            ).unwrap();

            let seq = wal.write(&test_batch(5), ts + 100).unwrap();
            assert_eq!(seq, 5, "After recovery, next sequence should be 5");
            assert_eq!(wal.pending_count(), 6);
        }
    }

    #[test]
    fn test_wal_disk_usage_tracking() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
        ).unwrap();

        assert_eq!(wal.disk_usage(), 0);

        let ts = now_ns();
        wal.write(&test_batch(100), ts).unwrap();
        let usage_after_1 = wal.disk_usage();
        assert!(usage_after_1 > 0);

        wal.write(&test_batch(100), ts + 1).unwrap();
        let usage_after_2 = wal.disk_usage();
        assert!(usage_after_2 > usage_after_1);

        wal.ack(0).unwrap();
        let usage_after_ack = wal.disk_usage();
        assert!(usage_after_ack < usage_after_2);
        assert_eq!(usage_after_ack, usage_after_2 - usage_after_1);
    }

    #[test]
    fn test_wal_max_age_eviction() {
        let tmpdir = TempDir::new().unwrap();
        let mut wal = WalWriter::with_dir(
            tmpdir.path(), 100 * 1024 * 1024, 1, OverflowPolicy::DropOldest,
        ).unwrap();

        let old_ts = now_ns() - 10_000_000_000;
        wal.write(&test_batch(10), old_ts).unwrap();

        wal.write(&test_batch(10), now_ns()).unwrap();

        assert_eq!(wal.pending_count(), 1);
        assert_eq!(wal.pending_segments(), vec![1]);
    }
}
