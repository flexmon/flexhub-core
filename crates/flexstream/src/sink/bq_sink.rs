use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::engine::stage::StageBatch;
use crate::sink::factory::Sink;
use crate::sink::bq_writer::BqWriterPool;

/// A Sink that writes batches to BigQuery.
pub struct BqSink {
    pool: Arc<Mutex<BqWriterPool>>,
    metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
}

impl BqSink {
    pub fn new(pool: Arc<Mutex<BqWriterPool>>, metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>) -> Self {
        Self { pool, metrics }
    }
}

#[async_trait]
impl Sink for BqSink {
    async fn write(&self, batch: &StageBatch, _partition: i32) -> Result<()> {
        let table_name = batch.table_name.clone().unwrap_or_else(|| "default".to_string());

        let mut pool = self.pool.lock().await;
        // Ensure table is registered before appending
        pool.register_table(&table_name, batch.batch.schema().as_ref()).await?;
        let n = pool.append_batch(&table_name, &batch.batch).await?;
        if n > 0 {
            let bq_table = pool.resolve_table(&table_name)
                .unwrap_or_else(|| table_name.clone());
            self.metrics.bq_rows_written.with_label_values(&[&bq_table]).inc_by(n as u64);
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        // BqWriterPool append_batch handles submission immediately
        Ok(())
    }
}
