use anyhow::Result;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use crate::engine::stage::StageBatch;
use crate::metrics::prometheus::FlexStreamMetrics;

pub struct SourceBatch {
    pub batch: StageBatch,
    // Add partition, offset, etc as needed by the engine
    pub partition: i32,
    pub offset: i64,
    /// Kafka topic this batch came from. Union jobs read several topics that
    /// all have a partition 0, so checkpoint offsets are keyed by
    /// (topic, partition), never by partition alone.
    pub topic: Arc<str>,
    /// Index of the source that produced this batch (0 = primary, 1+ = union
    /// sources, in `union_sources` order). Exported as the `source_index` label
    /// on `flexstream_records_consumed_total` so DQ can alert per source.
    pub source_index: usize,
}

#[async_trait]
pub trait Source: Send + Sync {
    /// Wait for and return the next batch of data from the source.
    async fn next_batch(&mut self) -> Result<Option<SourceBatch>>;
    
    /// Get the current state/cursors for checkpointing.
    fn get_cursors(&self) -> HashMap<i32, String>;
    
    /// Seek to the given cursors (used during resume).
    fn seek(&mut self, cursors: HashMap<i32, String>) -> Result<()>;
}

pub struct SourceFactory;

impl SourceFactory {
    pub async fn build(
        config: &crate::config::pipeline::PipelineConfig,
        auth: &crate::config::pipeline::ResolvedAuth,
        partition_count: Arc<AtomicUsize>,
        metrics: Arc<FlexStreamMetrics>,
        checkpoint_offsets: HashMap<String, Vec<(i32, i64)>>,
    ) -> Result<Box<dyn Source>> {
        let source = crate::source::kafka_source::KafkaSource::build(config, auth, partition_count, metrics, checkpoint_offsets).await?;
        Ok(Box::new(source))
    }
}
