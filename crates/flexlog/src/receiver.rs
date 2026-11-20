//! FlexLog Receiver — gRPC server that accepts Arrow IPC batches from remote agents.
//!
//! This is designed to be embedded as a FlexStream source or run standalone.
//! It receives compressed Arrow IPC batches, decompresses, decodes, and
//! forwards them to the pipeline for further processing and shard writing.

use anyhow::Result;
use arrow::record_batch::RecordBatch;
use ahash::AHashMap as HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex};
use tonic::{Request, Response, Status};
use tracing::{debug, info, warn};

use crate::proto::flexlog::{
    flex_log_receiver_server::{FlexLogReceiver, FlexLogReceiverServer},
    BatchAck, BatchEnvelope, HandshakeRequest, HandshakeResponse,
};
use crate::sink::flexstream::{decode_batch_from_ipc, decompress_payload};

/// Per-agent state tracked by the receiver.
#[derive(Debug)]
#[allow(dead_code)]
struct AgentState {
    /// Pipeline name.
    pipeline: String,
    /// Last ACK'd sequence for this agent (None = no sequences ACK'd yet).
    last_acked_sequence: Option<u64>,
    /// Last seen time for TTL eviction.
    last_seen: Instant,
}

/// Received batch ready for pipeline processing.
#[derive(Debug)]
pub struct ReceivedBatch {
    /// Agent that sent this batch.
    pub agent_id: String,
    /// Pipeline name.
    pub pipeline: String,
    /// Sequence number from the agent's WAL.
    pub sequence: u64,
    /// Timestamp when the batch was created.
    pub timestamp_ns: i64,
    /// Decoded Arrow RecordBatch.
    pub batch: RecordBatch,
}

/// FlexLog Receiver implementation.
pub struct FlexLogReceiverService {
    /// Per-agent tracking state.
    agents: Arc<Mutex<HashMap<String, AgentState>>>,
    /// Channel to send received batches downstream.
    batch_sender: mpsc::Sender<ReceivedBatch>,
    /// Receiver version.
    version: String,
    /// Preferred compression codec.
    preferred_compression: String,
}

impl FlexLogReceiverService {
    /// Create a new receiver service.
    pub fn new(batch_sender: mpsc::Sender<ReceivedBatch>) -> Self {
        let agents = Arc::new(Mutex::new(HashMap::<String, AgentState>::new()));
        
        // Spawn background eviction task to prevent memory leaks from churning node IDs
        let agents_clone = agents.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(300));
            loop {
                interval.tick().await;
                let mut agents_lock = agents_clone.lock().await;
                let before = agents_lock.len();
                agents_lock.retain(|_, state| state.last_seen.elapsed() < Duration::from_secs(3600)); // 1 hour TTL
                let after = agents_lock.len();
                if before > after {
                    debug!(evicted = before - after, "Evicted stale receiver states");
                }
            }
        });

        Self {
            agents,
            batch_sender,
            version: env!("CARGO_PKG_VERSION").to_string(),
            preferred_compression: "zstd".to_string(),
        }
    }

    /// Build a tonic gRPC server from this service.
    pub fn into_server(self) -> FlexLogReceiverServer<Self> {
        FlexLogReceiverServer::new(self)
    }
}

#[tonic::async_trait]
impl FlexLogReceiver for FlexLogReceiverService {
    type StreamBatchesStream = tokio_stream::wrappers::ReceiverStream<Result<BatchAck, Status>>;

    async fn handshake(
        &self,
        request: Request<HandshakeRequest>,
    ) -> Result<Response<HandshakeResponse>, Status> {
        let req = request.into_inner();

        info!(
            agent_id = %req.agent_id,
            pipeline = %req.pipeline,
            agent_version = %req.version,
            "Agent handshake received"
        );

        let mut agents = self.agents.lock().await;
        let last_acked = agents
            .get(&req.agent_id)
            .and_then(|s| s.last_acked_sequence);

        agents.insert(req.agent_id.clone(), AgentState {
            pipeline: req.pipeline,
            last_acked_sequence: last_acked,
            last_seen: Instant::now(),
        });

        Ok(Response::new(HandshakeResponse {
            accepted: true,
            last_acked_sequence: last_acked.unwrap_or(0),
            version: self.version.clone(),
            preferred_compression: self.preferred_compression.clone(),
        }))
    }

    async fn send_batch(
        &self,
        request: Request<BatchEnvelope>,
    ) -> Result<Response<BatchAck>, Status> {
        let envelope = request.into_inner();

        debug!(
            agent_id = %envelope.agent_id,
            pipeline = %envelope.pipeline,
            sequence = envelope.sequence,
            rows = envelope.row_count,
            compression = %envelope.compression,
            bytes = envelope.arrow_ipc.len(),
            "Batch received"
        );

        // Decompress
        let ipc_data = match decompress_payload(&envelope.arrow_ipc, &envelope.compression) {
            Ok(data) => data,
            Err(e) => {
                warn!(error = %e, sequence = envelope.sequence, "Decompression failed");
                return Ok(Response::new(BatchAck {
                    sequence: envelope.sequence,
                    accepted: false,
                    error: format!("Decompression failed: {}", e),
                }));
            }
        };

        // Decode Arrow IPC
        let batch = match decode_batch_from_ipc(&ipc_data) {
            Ok(batch) => batch,
            Err(e) => {
                warn!(error = %e, sequence = envelope.sequence, "IPC decode failed");
                return Ok(Response::new(BatchAck {
                    sequence: envelope.sequence,
                    accepted: false,
                    error: format!("IPC decode failed: {}", e),
                }));
            }
        };

        // Check for sequence deduplication
        {
            let mut agents = self.agents.lock().await;
            if let Some(state) = agents.get_mut(&envelope.agent_id) {
                state.last_seen = Instant::now(); // Update TTL
                if let Some(last_acked) = state.last_acked_sequence {
                    if envelope.sequence <= last_acked {
                        debug!(
                            sequence = envelope.sequence,
                            last_acked,
                            "Duplicate sequence — skipping (idempotent ACK)"
                        );
                        return Ok(Response::new(BatchAck {
                            sequence: envelope.sequence,
                            accepted: true,
                            error: String::new(),
                        }));
                    }
                }
            }
        }

        // Forward batch downstream
        let received = ReceivedBatch {
            agent_id: envelope.agent_id.clone(),
            pipeline: envelope.pipeline.clone(),
            sequence: envelope.sequence,
            timestamp_ns: envelope.timestamp_ns,
            batch,
        };

        if let Err(e) = self.batch_sender.send(received).await {
            return Ok(Response::new(BatchAck {
                sequence: envelope.sequence,
                accepted: false,
                error: format!("Pipeline queue full: {}", e),
            }));
        }

        // Update agent state
        {
            let mut agents = self.agents.lock().await;
            if let Some(state) = agents.get_mut(&envelope.agent_id) {
                state.last_acked_sequence = Some(envelope.sequence);
            }
        }

        Ok(Response::new(BatchAck {
            sequence: envelope.sequence,
            accepted: true,
            error: String::new(),
        }))
    }

    async fn stream_batches(
        &self,
        request: Request<tonic::Streaming<BatchEnvelope>>,
    ) -> Result<Response<Self::StreamBatchesStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(128);
        let agents = self.agents.clone();
        let batch_sender = self.batch_sender.clone();

        tokio::spawn(async move {
            while let Some(result) = inbound.message().await.transpose() {
                match result {
                    Ok(envelope) => {
                        debug!(
                            sequence = envelope.sequence,
                            rows = envelope.row_count,
                            "Streaming batch received"
                        );

                        // Decompress + decode
                        let ack = match decompress_and_decode(&envelope) {
                            Ok(batch) => {
                                let received = ReceivedBatch {
                                    agent_id: envelope.agent_id.clone(),
                                    pipeline: envelope.pipeline.clone(),
                                    sequence: envelope.sequence,
                                    timestamp_ns: envelope.timestamp_ns,
                                    batch,
                                };

                                match batch_sender.send(received).await {
                                    Ok(_) => {
                                        let mut ag = agents.lock().await;
                                        if let Some(state) = ag.get_mut(&envelope.agent_id) {
                                            state.last_acked_sequence = Some(envelope.sequence);
                                        }
                                        BatchAck {
                                            sequence: envelope.sequence,
                                            accepted: true,
                                            error: String::new(),
                                        }
                                    }
                                    Err(e) => BatchAck {
                                        sequence: envelope.sequence,
                                        accepted: false,
                                        error: format!("Pipeline full: {}", e),
                                    }
                                }
                            }
                            Err(e) => BatchAck {
                                sequence: envelope.sequence,
                                accepted: false,
                                error: e.to_string(),
                            }
                        };

                        if tx.send(Ok(ack)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "Stream error from agent");
                        break;
                    }
                }
            }
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }
}

/// Decompress and decode a batch envelope into a RecordBatch.
fn decompress_and_decode(envelope: &BatchEnvelope) -> Result<RecordBatch> {
    let ipc_data = decompress_payload(&envelope.arrow_ipc, &envelope.compression)?;
    decode_batch_from_ipc(&ipc_data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::flexstream::encode_batch_to_ipc;
    use arrow::array::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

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

    #[tokio::test]
    async fn test_receiver_send_batch() {
        let (tx, mut rx) = mpsc::channel(16);
        let svc = FlexLogReceiverService::new(tx);

        // Build envelope
        let batch = test_batch(50);
        let ipc = encode_batch_to_ipc(&batch).unwrap();

        let envelope = BatchEnvelope {
            pipeline: "test-pipeline".into(),
            sequence: 1,
            timestamp_ns: 1000,
            row_count: 50,
            compression: "none".into(),
            arrow_ipc: ipc,
            agent_id: "test-agent".into(),
        };

        let response = svc.send_batch(Request::new(envelope)).await.unwrap();
        let ack = response.into_inner();
        assert!(ack.accepted);
        assert_eq!(ack.sequence, 1);

        // Verify the batch was forwarded
        let received = rx.recv().await.unwrap();
        assert_eq!(received.agent_id, "test-agent");
        assert_eq!(received.pipeline, "test-pipeline");
        assert_eq!(received.sequence, 1);
        assert_eq!(received.batch.num_rows(), 50);
    }

    #[tokio::test]
    async fn test_receiver_handshake() {
        let (tx, _rx) = mpsc::channel(16);
        let svc = FlexLogReceiverService::new(tx);

        let request = HandshakeRequest {
            agent_id: "agent-01".into(),
            pipeline: "gke-logs".into(),
            version: "0.1.0".into(),
            capabilities: vec!["zstd".into()],
        };

        let response = svc.handshake(Request::new(request)).await.unwrap();
        let hs = response.into_inner();
        assert!(hs.accepted);
        assert_eq!(hs.last_acked_sequence, 0);
        assert_eq!(hs.preferred_compression, "zstd");
    }

    #[tokio::test]
    async fn test_receiver_sequence_deduplication() {
        let (tx, mut rx) = mpsc::channel(16);
        let svc = FlexLogReceiverService::new(tx);

        // Register agent via handshake
        let hs_req = HandshakeRequest {
            agent_id: "agent-01".into(),
            pipeline: "test".into(),
            version: "0.1.0".into(),
            capabilities: vec![],
        };
        svc.handshake(Request::new(hs_req)).await.unwrap();

        let batch = test_batch(10);
        let ipc = encode_batch_to_ipc(&batch).unwrap();

        // Send sequence 1
        let env1 = BatchEnvelope {
            pipeline: "test".into(),
            sequence: 1,
            timestamp_ns: 1000,
            row_count: 10,
            compression: "none".into(),
            arrow_ipc: ipc.clone(),
            agent_id: "agent-01".into(),
        };
        let ack1 = svc.send_batch(Request::new(env1)).await.unwrap().into_inner();
        assert!(ack1.accepted);
        let _ = rx.recv().await; // consume

        // Send duplicate sequence 1 — should be ACK'd but not forwarded
        let env1_dup = BatchEnvelope {
            pipeline: "test".into(),
            sequence: 1,
            timestamp_ns: 1000,
            row_count: 10,
            compression: "none".into(),
            arrow_ipc: ipc,
            agent_id: "agent-01".into(),
        };
        let ack_dup = svc.send_batch(Request::new(env1_dup)).await.unwrap().into_inner();
        assert!(ack_dup.accepted, "Duplicate should be idempotently ACK'd");

        // Channel should be empty — duplicate was not forwarded
        assert!(rx.try_recv().is_err(), "Duplicate batch should not be forwarded");
    }

    #[tokio::test]
    async fn test_receiver_compressed_batch() {
        let (tx, mut rx) = mpsc::channel(16);
        let svc = FlexLogReceiverService::new(tx);

        let batch = test_batch(100);
        let ipc = encode_batch_to_ipc(&batch).unwrap();
        let compressed = zstd::encode_all(ipc.as_slice(), 3).unwrap();

        let envelope = BatchEnvelope {
            pipeline: "test".into(),
            sequence: 1,
            timestamp_ns: 1000,
            row_count: 100,
            compression: "zstd".into(),
            arrow_ipc: compressed,
            agent_id: "agent-zstd".into(),
        };

        let ack = svc.send_batch(Request::new(envelope)).await.unwrap().into_inner();
        assert!(ack.accepted);

        let received = rx.recv().await.unwrap();
        assert_eq!(received.batch.num_rows(), 100);
    }
}
