use anyhow::Result;
use async_trait::async_trait;
use crate::engine::stage::StageBatch;

#[async_trait]
pub trait Sink: Send + Sync {
    /// Write the batch to the sink. The batch is borrowed, supporting zero-copy multiplexing.
    async fn write(&self, batch: &StageBatch, partition: i32) -> Result<()>;
    
    /// Flush any pending state.
    async fn flush(&self) -> Result<()>;
}

use flexstream_kafka_client::kafka_auth_provider;
use std::sync::atomic::AtomicUsize;
use tokio::sync::mpsc;
use crate::engine::merge::{MergeCollector, MergeBatch, merge_writer_loop};
use crate::sink::flex_format_sink::FlexFormatSink;
use crate::sink::bq_sink::BqSink;
use crate::sink::kafka_sink::KafkaSink;
use crate::sink::gcs_writer::GcsWriter;
use crate::sink::bq_writer::BqWriterPool;
use crate::sink::kafka_producer::ManagedProducer;
use crate::engine::stages::lag::CompiledFilter;
use crate::config::pipeline::PipelineConfig;
use std::sync::Arc;

pub struct SinkFactory;

impl SinkFactory {
    pub async fn build_sinks(
        config: &PipelineConfig,
        partition_count: Arc<AtomicUsize>,
        metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
        auth_username: &str,
        auth_password: &str,
        // ===== BEGIN 06/25/2025 L2 window flush fix — new param =====
        // When true, this is a windowed-aggregation (L2) pipeline whose GCS/BQ output
        // is produced by the AggregateStage flush ticker (wired in engine/pipeline.rs),
        // not by per-batch sink multiplexing. The per-batch FlexFormatSink/BqSink would
        // never receive data (AggregateStage::process returns no batches), so they are
        // skipped here to avoid duplicate idle writers. When false (L1 / raw-window
        // pipelines) the `.filter(..)` guards below are no-ops — behavior is unchanged.
        uses_window_agg: bool,
        // ===== END 06/25/2025 L2 window flush fix =====
    ) -> Result<Vec<Box<dyn Sink>>> {
        let auth = crate::config::pipeline::ResolvedAuth {
            username: auth_username.to_string(),
            password: auth_password.to_string(),
        };
        let mut sinks: Vec<Box<dyn Sink>> = Vec::new();

        // 1. FlexFormatSink (GCS + Merge)
        // 06/25/2025 L2 window flush fix — added `.filter(|_| !uses_window_agg)` (was `&config.output.gcs_bucket`).
        if let Some(bucket) = config.output.gcs_bucket.as_ref().filter(|_| !uses_window_agg) {
            let gcs_writer = Arc::new(GcsWriter::new(bucket).await?);
            let output_format = crate::sink::flex_encoder::ShardOutput::from_output_config(&config.output)?;

            // Static then temporal; DGF adds its `_dg_cell_id` key (renamed from
            // `dgf.cell_id_column`, uint64) when the config leaves it out.
            let declared_columns = config.output.declared_columns();

            let merge_collector = if config.output.merge_partitions {
                let (merge_tx, merge_rx) = mpsc::channel::<MergeBatch>(256);
                let merge_gcs = gcs_writer.clone();
                let merge_format = output_format.clone();
                let compress_str = config.output.compress.to_lowercase();
                let merge_compress = compress_str == "true" || compress_str == "gzip";
                let merge_pipeline = config.name.clone();
                let merge_partition_count = partition_count.clone();
                let merge_shard_period = config.output.shard_period_secs();
                let merge_metrics = metrics.clone();
                let merge_bq_pool = None;
                let merge_declared_columns = declared_columns.clone();
                let merge_late_records = config.output.late_records_enabled();
                let merge_multi_epoch = crate::engine::merge::MultiEpochShards::from_output_config(&config.output);

                tokio::spawn(async move {
                    merge_writer_loop(
                        merge_rx,
                        merge_gcs,
                        merge_format,
                        merge_compress,
                        merge_pipeline,
                        merge_partition_count,
                        merge_shard_period,
                        merge_metrics,
                        merge_bq_pool,
                        merge_declared_columns,
                        merge_late_records,
                        0, // 0 = no key_watermark: original merge behaviour (see `per_key` in merge.rs)
                        merge_multi_epoch,
                    )
                    .await;
                });

                Some(MergeCollector::new(merge_tx))
            } else {
                None
            };

            sinks.push(Box::new(FlexFormatSink::new(
                merge_collector,
                gcs_writer,
                config.name.clone(),
                output_format,
                declared_columns,
                config.output.epoch_interval_secs(),
            )));
        }

        // 2. BqSink
        // 06/25/2025 L2 window flush fix — added `.filter(|_| !uses_window_agg)` (was `config.output.bq_sink.clone()`).
        if let Some(bq_cfg) = config.output.bq_sink.clone().filter(|_| !uses_window_agg) {
            // Prefer an explicit bq_sink.partition_field; otherwise fall back to the
            // source event watermark (see pipeline.rs L2 window path for rationale).
            let watermark_field = bq_cfg.partition_field.clone()
                .or_else(|| config.source.event_watermark.clone());
            let cluster_fields: Vec<String> = config.output.static_columns.iter()
                .filter(|c| c.col_type.contains("dict") || c.col_type.contains("enum") || c.col_type.contains("string"))
                .map(|c| c.name.clone())
                .collect();
            
            let pool = BqWriterPool::new(bq_cfg, watermark_field, cluster_fields).await?;
            sinks.push(Box::new(BqSink::new(Arc::new(tokio::sync::Mutex::new(pool)), metrics.clone())));
        }

        // 3. Kafka Loopbacks — resolve each loopback connection via the registered provider.
        for loopback in &config.loopback {
            let mut lb_conn = kafka_auth_provider().resolve(&loopback.target(&auth)).await?;
            let lb_config = loopback.client_config(&lb_conn.connection_config);
            let lb_oauth = lb_conn.build_context();

            let producer = ManagedProducer::new(
                &lb_config,
                &loopback.topic_id,
                &loopback.topic_name,
                lb_oauth,
                loopback.avro_schema_path.as_deref(),
                lb_conn.schema_registry_url.as_deref(),
                loopback.timestamp_columns.clone(),
            ).await?;

            let filter = loopback.filter.as_ref().and_then(|f| CompiledFilter::parse(f));
            let table_name = loopback.table.clone();
            sinks.push(Box::new(KafkaSink::new(Arc::new(producer), table_name, filter, metrics.clone())));
        }

        Ok(sinks)
    }
}
