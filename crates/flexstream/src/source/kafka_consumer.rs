//! Kafka consumer with partition-parallel processing lanes.
//!
//! Each partition is an independent processing lane with its own:
//! - LAG state (HashMap per partition)
//! - Window accumulators
//! - Independent GCS shard writes
//!
//! No cross-partition state. No distributed coordination.

use anyhow::{Context, Result};
use futures::stream::StreamExt;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::TopicPartitionList;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use flexstream_kafka_client::OAuthContext;
use prometheus::IntGauge;

/// A batch of Kafka messages for columnar processing.
#[derive(Debug, Clone)]
pub struct KafkaBatch {
    pub partition: i32,
    pub messages: Vec<KafkaRecord>,
    pub high_watermark_offset: i64,
    /// Index of the source that produced this batch (0 = primary, 1+ = union sources).
    /// Used to select the correct Avro/Arrow schema for decoding.
    pub source_index: usize,
}

/// A single Kafka record with raw payload.
#[derive(Debug, Clone)]
pub struct KafkaRecord {
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub partition: i32,
}

/// Managed Kafka consumer that emits batches for columnar processing.
pub struct ManagedConsumer {
    consumer: StreamConsumer<OAuthContext>,
    topic: String,
    batch_size: usize,
    batch_timeout_ms: u64,
    /// When true, seek to end of all partitions on startup (startup_mode: latest-offset).
    seek_to_latest: bool,
    /// Source index for UNION support — tags every emitted KafkaBatch so the decoder
    /// knows which Avro/Arrow schema to use. 0 = primary source, 1+ = union sources.
    source_index: usize,
    /// Replay window on startup: when Some(N) and no checkpoint offsets are supplied,
    /// seek every assigned partition to the offset corresponding to (now - N seconds)
    /// via `offsets_for_times`. Takes precedence over `seek_to_latest`. Used by the
    /// TemporalJoin consumer to rebuild per-key history on restart.
    replay_seconds: Option<u64>,
    /// Shared partition count for the merge loop (AtomicUsize) and Prometheus gauge.
    partition_count_atomic: Arc<AtomicUsize>,
    partition_count_gauge: IntGauge,
}

impl ManagedConsumer {
    /// Create a new managed consumer with OAuthContext for OAUTHBEARER callback.
    /// `source_index` defaults to 0 (primary source).
    pub fn new(
        config: &ClientConfig,
        topic: &str,
        context: OAuthContext,
        batch_size: usize,
        batch_timeout_ms: u64,
        seek_to_latest: bool,
        partition_count_atomic: Arc<AtomicUsize>,
        partition_count_gauge: IntGauge,
    ) -> Result<Self> {
        Self::with_source_index(config, topic, context, batch_size, batch_timeout_ms, seek_to_latest, 0, partition_count_atomic, partition_count_gauge)
    }

    /// Create a managed consumer with an explicit source index for UNION support.
    pub fn with_source_index(
        config: &ClientConfig,
        topic: &str,
        context: OAuthContext,
        batch_size: usize,
        batch_timeout_ms: u64,
        seek_to_latest: bool,
        source_index: usize,
        partition_count_atomic: Arc<AtomicUsize>,
        partition_count_gauge: IntGauge,
    ) -> Result<Self> {
        let consumer: StreamConsumer<OAuthContext> = config
            .create_with_context(context)
            .context("Failed to create Kafka consumer")?;

        consumer
            .subscribe(&[topic])
            .context("Failed to subscribe to topic")?;

        info!(topic = topic, batch_size, batch_timeout_ms, seek_to_latest, source_index, "Kafka consumer subscribed");

        Ok(Self {
            consumer,
            topic: topic.to_string(),
            batch_size,
            batch_timeout_ms,
            seek_to_latest,
            source_index,
            replay_seconds: None,
            partition_count_atomic,
            partition_count_gauge,
        })
    }

    /// Enable a startup replay window. On startup (when no checkpoint offsets are
    /// provided), each assigned partition is seeked to the offset whose timestamp
    /// is closest to (now - secs). Takes precedence over `seek_to_latest`. Used by
    /// the TemporalJoin consumer to rebuild per-key history on restart.
    pub fn with_replay_seconds(mut self, secs: u64) -> Self {
        self.replay_seconds = Some(secs);
        self
    }

    /// Override seek-to-latest behavior after construction but before `run()`.
    ///
    /// Set to `false` to let rdkafka fall back to Kafka-committed offsets (auto-committed
    /// every 5s) instead of seeking to the end of the topic. Used by the pipeline when
    /// a crash checkpoint is too stale to replay but Kafka committed offsets are available.
    pub fn set_seek_to_latest(&mut self, seek: bool) {
        self.seek_to_latest = seek;
    }

    /// Run the consumer loop, emitting batches to the provided channel.
    ///
    /// Each batch contains up to `batch_size` messages from a single partition.
    /// Batches are emitted when either the batch is full or the timeout fires.
    ///
    /// If `checkpoint_offsets` is provided, seek to those offsets after partition
    /// assignment (checkpoint-aware restart). Otherwise, fall back to seek-to-end
    /// when `seek_to_latest` is true (cold start).
    pub async fn run(&self, tx: mpsc::Sender<KafkaBatch>, checkpoint_offsets: Option<Vec<(i32, i64)>>) -> Result<()> {
        info!(topic = %self.topic, batch_size = self.batch_size, "Consumer loop started");

        // ─── Seek behavior on startup ──────────────────────────────────────────────────
        //
        // should_seek=true triggers manual seeking after partition assignment.
        // should_seek=false skips all manual seeking; rdkafka falls back to its
        // auto-committed consumer group offsets (≤5s stale), or auto.offset.reset
        // if no committed offsets exist for this consumer group.
        //
        // Two paths:
        //   checkpoint_offsets=Some → seek to checkpoint positions (at-least-once replay)
        //   checkpoint_offsets=None + seek_to_latest=true  → seek to End
        //
        // For latest-offset pipelines: seek to End occurs on cold start (no checkpoint)
        // and when the event_time_watermark shows the checkpoint offsets are too stale
        // (event_time_lag > max_replay_seconds). Kafka committed offsets are not used as
        // a fallback for latest-offset — they are equally stale when the pipeline was behind.
        // ──────────────────────────────────────────────────────────────────────────────
        let should_seek = self.seek_to_latest || checkpoint_offsets.is_some() || self.replay_seconds.is_some();
        if should_seek {
            let seek_mode = if checkpoint_offsets.is_some() {
                "checkpoint_offsets"
            } else if self.replay_seconds.is_some() {
                "replay_seconds"
            } else {
                "latest"
            };
            info!(seek_mode, "Waiting for partition assignment...");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
            loop {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    self.consumer.recv(),
                ).await;
                match self.consumer.assignment() {
                    Ok(tpl) if tpl.count() > 0 => {
                        let count = tpl.count();
                        // Publish partition count to merge loop + Prometheus gauge
                        self.partition_count_atomic.store(count, Ordering::Relaxed);
                        self.partition_count_gauge.set(count as i64);
                        info!(partitions = count, "Partition assignment received");

                        if let Some(ref offsets) = checkpoint_offsets {
                            // Seek to checkpoint offsets
                            self.seek_to_offsets(&tpl, offsets);
                            info!(partitions = count, offsets = offsets.len(), "Seeked to checkpoint offsets — replaying from last checkpoint");
                        } else if let Some(replay_secs) = self.replay_seconds {
                            // Time-based seek: rebuild N seconds of history on startup.
                            // Build a TPL with each (topic, partition) set to (now - replay_secs)
                            // in milliseconds, then ask the broker for the corresponding offsets.
                            let now_ms: i64 = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_millis() as i64)
                                .unwrap_or(0);
                            let target_ms = now_ms - (replay_secs as i64) * 1000;
                            let mut req_tpl = rdkafka::TopicPartitionList::new();
                            for tp in tpl.elements() {
                                let _ = req_tpl.add_partition_offset(
                                    tp.topic(),
                                    tp.partition(),
                                    rdkafka::Offset::Offset(target_ms),
                                );
                            }
                            match self.consumer.offsets_for_times(req_tpl, std::time::Duration::from_secs(10)) {
                                Ok(resp_tpl) => {
                                    let mut seeked = 0;
                                    for elem in resp_tpl.elements() {
                                        match elem.offset() {
                                            rdkafka::Offset::Offset(o) => {
                                                if let Err(e) = self.consumer.seek(
                                                    elem.topic(),
                                                    elem.partition(),
                                                    rdkafka::Offset::Offset(o),
                                                    std::time::Duration::from_secs(5),
                                                ) {
                                                    warn!(partition = elem.partition(), error = %e, "Failed to seek partition by time");
                                                } else {
                                                    seeked += 1;
                                                }
                                            }
                                            _ => {
                                                // No offset found at-or-after the target — seek to end
                                                if let Err(e) = self.consumer.seek(
                                                    elem.topic(),
                                                    elem.partition(),
                                                    rdkafka::Offset::End,
                                                    std::time::Duration::from_secs(5),
                                                ) {
                                                    warn!(partition = elem.partition(), error = %e, "Failed to seek partition to end (no offset for timestamp)");
                                                }
                                            }
                                        }
                                    }
                                    info!(partitions = count, seeked, replay_secs, target_ms, "Seeked to (now - replay_secs) timestamp — replaying history");
                                }
                                Err(e) => {
                                    warn!(error = %e, "offsets_for_times failed — falling back to seek-to-end");
                                    for tp in tpl.elements() {
                                        let _ = self.consumer.seek(
                                            tp.topic(),
                                            tp.partition(),
                                            rdkafka::Offset::End,
                                            std::time::Duration::from_secs(5),
                                        );
                                    }
                                }
                            }
                        } else {
                            // Seek to end (cold start / latest mode)
                            for tp in tpl.elements() {
                                if let Err(e) = self.consumer.seek(
                                    tp.topic(),
                                    tp.partition(),
                                    rdkafka::Offset::End,
                                    std::time::Duration::from_secs(5),
                                ) {
                                    warn!(partition = tp.partition(), error = %e, "Failed to seek partition to end");
                                } else {
                                    debug!(partition = tp.partition(), "Seeked to end");
                                }
                            }
                            info!(partitions = count, "All partitions seeked to end — consuming real-time data");
                        }

                        // Drain any pre-seek messages from the internal queue
                        for _ in 0..10 {
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_millis(100),
                                self.consumer.recv(),
                            ).await;
                        }
                        break;
                    }
                    _ => {
                        if std::time::Instant::now() > deadline {
                            warn!("Timed out waiting for partition assignment — starting without seek");
                            break;
                        }
                    }
                }
            }
        }

        let mut partition_batches: std::collections::HashMap<i32, Vec<KafkaRecord>> =
            std::collections::HashMap::new();
        let flush_interval = std::time::Duration::from_millis(self.batch_timeout_ms);
        let mut last_flush = std::time::Instant::now();
        let mut total_received: u64 = 0;

        // Throughput tracking
        let mut throughput_start = std::time::Instant::now();
        let mut throughput_count: u64 = 0;
        let mut throughput_batches: u64 = 0;

        let mut stream = self.consumer.stream();

        loop {
            // Wait for next message (with timeout so we can flush even when idle)
            let msg_result = tokio::time::timeout(flush_interval, stream.next()).await;

            match msg_result {
                Ok(Some(Ok(msg))) => {
                    let partition = msg.partition();
                    Self::push_message(&msg, &mut partition_batches);
                    total_received += 1;
                    throughput_count += 1;

                    // Emit full batches immediately
                    if let Some(batch) = partition_batches.get(&partition) {
                        if batch.len() >= self.batch_size {
                            let records = std::mem::take(
                                partition_batches.get_mut(&partition).unwrap(),
                            );
                            let kafka_batch = KafkaBatch {
                                partition,
                                messages: records,
                                high_watermark_offset: msg.offset(),
                                source_index: self.source_index,
                            };
                            throughput_batches += 1;
                            if tx.send(kafka_batch).await.is_err() {
                                warn!("Batch channel closed, stopping consumer");
                                return Ok(());
                            }
                        }
                    }
                }
                Ok(Some(Err(e))) => {
                    error!(error = %e, "Kafka consumer error");
                }
                Ok(None) => {
                    warn!("Kafka stream ended unexpectedly");
                    break;
                }
                Err(_) => {
                    // Timeout — no messages within flush_interval, just fall through to flush
                }
            }

            // ─── Flush partial batches when interval expires ───
            // This runs after EVERY message AND on timeout, so batches never starve.
            if last_flush.elapsed() >= flush_interval {
                self.publish_partition_count();
                let mut flushed = 0usize;
                for (partition, batch) in partition_batches.iter_mut() {
                    if !batch.is_empty() {
                        let records = std::mem::take(batch);
                        let offset = records.last().map(|r| r.offset).unwrap_or(0);
                        let count = records.len();
                        let kafka_batch = KafkaBatch {
                            partition: *partition,
                            messages: records,
                            high_watermark_offset: offset,
                            source_index: self.source_index,
                        };
                        flushed += count;
                        throughput_batches += 1;
                        if tx.send(kafka_batch).await.is_err() {
                            warn!("Batch channel closed during flush");
                            return Ok(());
                        }
                    }
                }
                if flushed > 0 {
                    debug!(flushed, total_received, "Consumer batch flush");
                }
                last_flush = std::time::Instant::now();
            }

            // Throughput logging every 5 seconds
            let elapsed = throughput_start.elapsed();
            if elapsed.as_secs() >= 5 {
                let msgs_per_sec = throughput_count as f64 / elapsed.as_secs_f64();
                let partitions_active = partition_batches.len();
                let buffered: usize = partition_batches.values().map(|b| b.len()).sum();
                if throughput_count > 0 {
                    info!(
                        msgs_per_sec = format!("{:.0}", msgs_per_sec),
                        total = total_received,
                        batches = throughput_batches,
                        partitions = partitions_active,
                        buffered,
                        "Consumer throughput"
                    );
                } else {
                    warn!(
                        total = total_received,
                        idle_secs = elapsed.as_secs(),
                        partitions = partitions_active,
                        buffered,
                        "Consumer IDLE — no messages received"
                    );
                }
                throughput_start = std::time::Instant::now();
                throughput_count = 0;
                throughput_batches = 0;
            }
        }

        Ok(())
    }

    /// Publish the primary source's current partition assignment to the merge
    /// writer's quorum counter and the Prometheus gauge.
    ///
    /// The startup seek path publishes the count once, but a consumer that does
    /// not seek (startup_mode earliest-offset, no checkpoint) never reached it,
    /// leaving the count at 0 — and with an expected count of 0 the merge
    /// writer's quorum never completes, so every window waited for its
    /// 2 × shard_period timeout. Re-reading the assignment on every flush tick
    /// also tracks rebalances. Additional (join) sources share the counter, so
    /// only the primary source publishes.
    fn publish_partition_count(&self) {
        if self.source_index != 0 {
            return;
        }
        if let Ok(tpl) = self.consumer.assignment() {
            let count = tpl.count();
            if self.partition_count_atomic.swap(count, Ordering::Relaxed) != count {
                self.partition_count_gauge.set(count as i64);
                info!(partitions = count, "Partition assignment published");
            }
        }
    }

    /// Push a borrowed Kafka message into the partition batch map.
    fn push_message(
        msg: &rdkafka::message::BorrowedMessage<'_>,
        partition_batches: &mut std::collections::HashMap<i32, Vec<KafkaRecord>>,
    ) {
        let partition = msg.partition();
        let record = KafkaRecord {
            key: msg.key().map(|k| k.to_vec()),
            payload: msg.payload().unwrap_or_default().to_vec(),
            offset: msg.offset(),
            timestamp_ms: msg.timestamp().to_millis().unwrap_or(0),
            partition,
        };
        partition_batches.entry(partition).or_default().push(record);
    }

    /// Seek assigned partitions to specific offsets (checkpoint-aware restart).
    ///
    /// `offsets` holds the LAST processed offset per partition, and that
    /// message is already counted in the restored state, so seek to the one
    /// after it (same as `commit_offset`). If a partition has no entry, seek
    /// to end (handles partition count changes since the checkpoint was taken).
    fn seek_to_offsets(&self, assignment: &TopicPartitionList, offsets: &[(i32, i64)]) {
        let offset_map: std::collections::HashMap<i32, i64> = offsets.iter().cloned().collect();
        for tp in assignment.elements() {
            let partition = tp.partition();
            if let Some(&offset) = offset_map.get(&partition) {
                match self.consumer.seek(
                    tp.topic(),
                    partition,
                    rdkafka::Offset::Offset(offset + 1),
                    std::time::Duration::from_secs(5),
                ) {
                    Ok(_) => info!(topic = tp.topic(), partition, offset = offset + 1, "Seeked to checkpoint offset"),
                    Err(e) => warn!(topic = tp.topic(), partition, offset = offset + 1, error = %e, "Failed to seek to checkpoint offset — will use default"),
                }
            } else {
                // Partition not in checkpoint (maybe added after last checkpoint)
                match self.consumer.seek(
                    tp.topic(),
                    partition,
                    rdkafka::Offset::End,
                    std::time::Duration::from_secs(5),
                ) {
                    Ok(_) => info!(topic = tp.topic(), partition, "No checkpoint offset — seeked to end"),
                    Err(e) => warn!(partition, error = %e, "Failed to seek new partition to end"),
                }
            }
        }
    }

    /// Commit offsets for a specific partition.
    pub fn commit_offset(&self, partition: i32, offset: i64) -> Result<()> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&self.topic, partition, rdkafka::Offset::Offset(offset + 1))
            .context("Failed to add partition offset")?;
        self.consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Async)
            .context("Failed to commit offset")?;
        debug!(partition = partition, offset = offset, "Offset committed");
        Ok(())
    }
}
