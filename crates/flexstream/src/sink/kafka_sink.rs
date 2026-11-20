use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use crate::engine::stage::StageBatch;
use crate::sink::factory::Sink;
use crate::sink::kafka_producer::ManagedProducer;
use crate::engine::stages::lag::CompiledFilter;
use crate::metrics::prometheus::FlexStreamMetrics;

pub struct KafkaSink {
    producer: Arc<ManagedProducer>,
    /// When set, only fan_out batches whose `table_name` matches this value are
    /// published to Kafka. This is required for loopbacks configured under a
    /// `loopback.table:` key — without it every KafkaSink receives ALL fan_out
    /// sub-batches (smac_stats, mmlb_rl, carrierd_slot) and publishes them all
    /// to the same topic, causing wrong-table batches with mismatched column sets
    /// to land in the wrong topic. Batches whose table_name doesn't match are
    /// silently skipped so the correct batch still goes to the right sink.
    table_name: Option<String>,
    filter: Option<CompiledFilter>,
    metrics: Arc<FlexStreamMetrics>,
}

impl KafkaSink {
    pub fn new(
        producer: Arc<ManagedProducer>,
        table_name: Option<String>,
        filter: Option<CompiledFilter>,
        metrics: Arc<FlexStreamMetrics>,
    ) -> Self {
        Self { producer, table_name, filter, metrics }
    }
}

#[async_trait]
impl Sink for KafkaSink {
    async fn write(&self, batch: &StageBatch, _partition: i32) -> Result<()> {
        // Skip batches that don't belong to this loopback's table.
        // fan_out produces N named sub-batches; each KafkaSink must only consume
        // the one matching its `loopback.table:` config key.
        if let Some(ref expected) = self.table_name {
            let actual = batch.table_name.as_deref().unwrap_or("");
            if actual != expected.as_str() {
                return Ok(());
            }
        }

        let mut emit_batch = batch.batch.clone();

        if let Some(f) = &self.filter {
            let indices = f.matches_batch(&emit_batch)?;
            if indices.is_empty() {
                return Ok(());
            }
            emit_batch = arrow::compute::take_record_batch(&emit_batch, &indices)?;
        }

        let published = self.producer.publish_batch(&emit_batch).await?;
        let table = batch.table_name.as_deref().unwrap_or("default");
        self.metrics.loopback_published.with_label_values(&[table]).inc_by(published);
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}
