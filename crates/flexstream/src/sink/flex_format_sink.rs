use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::collections::HashMap;

use crate::engine::stage::StageBatch;
use crate::sink::factory::Sink;
use crate::sink::gcs_writer::GcsWriter;
use crate::engine::merge::{MergeCollector, MergeBatch};
use crate::sink::flex_encoder::{ShardOutput, apply_source_renames, require_cell_id};
use flex_format::encode::ColumnTypeSpec;

pub struct FlexFormatSink {
    merge_collector: Option<MergeCollector>,
    gcs_writer: Arc<GcsWriter>,
    pipeline_name: String,
    output_format: ShardOutput,
    declared_columns: Vec<ColumnTypeSpec>,
    partition_shards: Mutex<HashMap<i32, u32>>,
    /// Seconds-per-epoch grid used to align shard `window_start` timestamps.
    /// Equals the pipeline's `epoch_interval` — the same value declared as the
    /// manifest's live `epochInterval`, so FlexDB's deterministic (zero-LIST)
    /// reconstruction can address every file this path writes.
    epoch_grid_secs: u64,
}

impl FlexFormatSink {
    pub fn new(
        merge_collector: Option<MergeCollector>,
        gcs_writer: Arc<GcsWriter>,
        pipeline_name: String,
        output_format: ShardOutput,
        declared_columns: Vec<ColumnTypeSpec>,
        epoch_grid_secs: u64,
    ) -> Self {
        Self {
            merge_collector,
            gcs_writer,
            pipeline_name,
            output_format,
            declared_columns,
            partition_shards: Mutex::new(HashMap::new()),
            epoch_grid_secs,
        }
    }

    /// Snap a raw event epoch (max Kafka message timestamp, in **milliseconds**;
    /// see `kafka_source::next_batch`) to the `epoch_interval` grid, in **seconds**.
    ///
    /// The windowed aggregate path already emits grid-aligned second-based
    /// `window_start` values (`wk.start`); this non-windowed passthrough path must
    /// match that convention or its filenames (`{prefix}-w{window_start}.shd3`)
    /// never line up with FlexDB's reconstructed candidates → 404 → zero rows.
    fn align_epoch_ms_to_grid(epoch_ms: i64, grid_secs: u64) -> i64 {
        let secs = epoch_ms / 1000;
        let g = grid_secs.max(1) as i64;
        (secs / g) * g
    }
}

#[async_trait]
impl Sink for FlexFormatSink {
    async fn write(&self, batch: &StageBatch, partition: i32) -> Result<()> {
        // Fall back to the pipeline name (not "default") so non-windowed (L1)
        // shard filenames match the manifest's filePattern, which is keyed on the
        // pipeline name. Mirrors the windowed aggregate path's table resolution.
        let table_name = batch.table_name.clone().unwrap_or_else(|| self.pipeline_name.clone());
        
        // For shard_idx, increment per partition
        let mut shards = self.partition_shards.lock().await;
        let shard_idx = *shards.entry(partition).and_modify(|e| *e += 1).or_insert(0);

        // Align the raw event epoch (ms) to the epoch_interval grid (s) so the
        // passthrough shard timestamp matches the manifest's live `epochInterval`.
        let window_start = Self::align_epoch_ms_to_grid(batch.epoch, self.epoch_grid_secs);

        if let Some(ref collector) = self.merge_collector {
            // Merged mode
            let mb = MergeBatch {
                window_start,
                shard_idx,
                partition,
                table_name,
                batch: batch.batch.clone(),
                row_count: batch.batch.num_rows() as u32,
                // Passthrough sink writes one batch per partition per shard —
                // a real completion signal for this window.
                is_completion_signal: true,
            };
            collector.submit(mb).await?;
        } else {
            // Partition-based (unmerged) mode
            let renamed = apply_source_renames(&batch.batch, &self.declared_columns)?;
            require_cell_id(&renamed, &self.output_format.format)?;
            let encoded = self.output_format.encode_one_epoch(&renamed, &self.declared_columns)?;

            let ext = self.output_format.extension().to_string();
            let prefix = crate::engine::pipeline::shard_file_prefix(&self.pipeline_name, &table_name);
            let shard_path = GcsWriter::shard_filename(&prefix, partition, window_start, shard_idx, &ext);

            self.gcs_writer.write(&shard_path, encoded).await?;
        }
        
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_align_epoch_ms_to_grid_snaps_to_seconds_grid() {
        // 1784906517516 ms = 1784906517.516 s → floor to 60s grid = 1784906460.
        // (This is exactly the unaligned-ms value that was leaking into filenames.)
        assert_eq!(FlexFormatSink::align_epoch_ms_to_grid(1784906517516, 60), 1784906460);

        // 10s grid: same ms floors to 1784906510.
        assert_eq!(FlexFormatSink::align_epoch_ms_to_grid(1784906517516, 10), 1784906510);

        // Exact boundary stays put.
        assert_eq!(FlexFormatSink::align_epoch_ms_to_grid(1784906460000, 60), 1784906460);

        // Result is always seconds, never the raw ms value.
        assert_ne!(FlexFormatSink::align_epoch_ms_to_grid(1784906517516, 60), 1784906517516);
    }

    #[test]
    fn test_align_epoch_ms_to_grid_zero_grid_is_safe() {
        // grid_secs=0 must not divide-by-zero; falls back to a 1s grid.
        assert_eq!(FlexFormatSink::align_epoch_ms_to_grid(1784906517516, 0), 1784906517);
    }
}
