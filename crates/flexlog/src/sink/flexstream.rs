//! FlexStream gRPC client sink — ships Arrow IPC batches to a remote receiver.
//!
//! Used in distributed mode: FlexLog Agent (edge) → FlexStream Receiver (cloud).
//! Integrates with the WAL for guaranteed delivery with sequence-based ACKs.

use anyhow::{Context, Result};
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use tonic::transport::Channel;
use tracing::{debug, info};

use crate::proto::flexlog::{
    flex_log_receiver_client::FlexLogReceiverClient,
    BatchEnvelope, HandshakeRequest,
};

/// gRPC client sink for shipping batches to a remote FlexStream instance.
pub struct FlexStreamSink {
    /// gRPC client.
    client: FlexLogReceiverClient<Channel>,
    /// Pipeline name.
    pipeline: String,
    /// Agent identifier.
    agent_id: String,
    /// Compression codec.
    compression: String,
    /// Highest sequence ACK'd by the remote receiver.
    last_acked_sequence: u64,
}

impl FlexStreamSink {
    /// Connect to a remote FlexStream receiver.
    pub async fn connect(
        endpoint: &str,
        pipeline: &str,
        agent_id: &str,
        compression: &str,
    ) -> Result<Self> {
        let channel = Channel::from_shared(endpoint.to_string())
            .context("Invalid gRPC endpoint")?
            .connect()
            .await
            .context(format!("Failed to connect to FlexStream at {}", endpoint))?;

        let client = FlexLogReceiverClient::new(channel);

        info!(
            endpoint = %endpoint,
            pipeline = %pipeline,
            agent_id = %agent_id,
            "Connected to FlexStream receiver"
        );

        Ok(Self {
            client,
            pipeline: pipeline.to_string(),
            agent_id: agent_id.to_string(),
            compression: compression.to_string(),
            last_acked_sequence: 0,
        })
    }

    /// Perform handshake with the receiver to discover resumption point.
    ///
    /// Returns the last ACK'd sequence for WAL replay optimization.
    pub async fn handshake(&mut self) -> Result<u64> {
        let request = tonic::Request::new(HandshakeRequest {
            agent_id: self.agent_id.clone(),
            pipeline: self.pipeline.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            capabilities: vec!["zstd".into(), "arrow-ipc".into()],
        });

        let response = self.client
            .handshake(request)
            .await
            .context("Handshake failed")?
            .into_inner();

        if !response.accepted {
            anyhow::bail!("Receiver rejected handshake");
        }

        self.last_acked_sequence = response.last_acked_sequence;

        info!(
            last_acked = self.last_acked_sequence,
            receiver_version = %response.version,
            preferred_compression = %response.preferred_compression,
            "Handshake complete"
        );

        // Adopt receiver's preferred compression if available
        if !response.preferred_compression.is_empty() {
            self.compression = response.preferred_compression;
        }

        Ok(self.last_acked_sequence)
    }

    /// Send a single batch to the receiver.
    ///
    /// Returns the ACK'd sequence number.
    pub async fn send_batch(
        &mut self,
        sequence: u64,
        timestamp_ns: i64,
        batch: &RecordBatch,
    ) -> Result<u64> {
        let row_count = batch.num_rows() as u32;

        // Encode batch to Arrow IPC bytes
        let arrow_ipc = encode_batch_to_ipc(batch)?;

        // Optionally compress
        let (final_bytes, compression) = compress_payload(&arrow_ipc, &self.compression)?;
        let payload_bytes = final_bytes.len();

        let envelope = BatchEnvelope {
            pipeline: self.pipeline.clone(),
            sequence,
            timestamp_ns,
            row_count,
            compression,
            arrow_ipc: final_bytes,
            agent_id: self.agent_id.clone(),
        };

        let response = self.client
            .send_batch(tonic::Request::new(envelope))
            .await
            .context(format!("Failed to send batch seq={}", sequence))?
            .into_inner();

        if !response.accepted {
            anyhow::bail!("Batch seq={} rejected: {}", sequence, response.error);
        }

        self.last_acked_sequence = response.sequence;

        debug!(
            sequence = response.sequence,
            rows = row_count,
            bytes = payload_bytes,
            "Batch delivered and ACK'd"
        );

        Ok(response.sequence)
    }

    /// Get the last ACK'd sequence.
    pub fn last_acked_sequence(&self) -> u64 {
        self.last_acked_sequence
    }
}

/// Encode a RecordBatch to Arrow IPC file format bytes.
pub fn encode_batch_to_ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = FileWriter::try_new(&mut buf, &batch.schema())
        .context("Failed to create IPC writer")?;
    writer.write(batch).context("Failed to write batch")?;
    writer.finish().context("Failed to finish IPC")?;
    Ok(buf)
}

/// Decode a RecordBatch from Arrow IPC file format bytes.
pub fn decode_batch_from_ipc(data: &[u8]) -> Result<RecordBatch> {
    use arrow::ipc::reader::FileReader;
    use std::io::Cursor;

    let cursor = Cursor::new(data);
    let reader = FileReader::try_new(cursor, None)
        .context("Failed to create IPC reader")?;

    let batches: Vec<RecordBatch> = reader
        .into_iter()
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("Failed to read IPC batches")?;

    batches.into_iter().next()
        .context("No batches in IPC data")
}

/// Compress payload with the specified codec.
fn compress_payload(data: &[u8], codec: &str) -> Result<(Vec<u8>, String)> {
    match codec {
        "zstd" => {
            let compressed = zstd::encode_all(data, 3)
                .context("zstd compression failed")?;
            Ok((compressed, "zstd".into()))
        }
        "gzip" => {
            use flate2::write::GzEncoder;
            use flate2::Compression;
            use std::io::Write;

            let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
            encoder.write_all(data)?;
            let compressed = encoder.finish()?;
            Ok((compressed, "gzip".into()))
        }
        _ => {
            // No compression
            Ok((data.to_vec(), "none".into()))
        }
    }
}

/// Decompress payload with the specified codec.
pub fn decompress_payload(data: &[u8], codec: &str) -> Result<Vec<u8>> {
    match codec {
        "zstd" => {
            zstd::decode_all(data)
                .context("zstd decompression failed")
        }
        "gzip" => {
            use flate2::read::GzDecoder;
            use std::io::Read;

            let mut decoder = GzDecoder::new(data);
            let mut decompressed = Vec::new();
            decoder.read_to_end(&mut decompressed)?;
            Ok(decompressed)
        }
        "none" | "" => Ok(data.to_vec()),
        _ => anyhow::bail!("Unknown compression codec: {}", codec),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            (0..rows).map(|i| format!("log line {}", i)).collect::<Vec<_>>(),
        );
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(msgs)]).unwrap()
    }

    #[test]
    fn test_ipc_roundtrip() {
        let batch = test_batch(100);
        let encoded = encode_batch_to_ipc(&batch).unwrap();
        let decoded = decode_batch_from_ipc(&encoded).unwrap();

        assert_eq!(decoded.num_rows(), 100);
        assert_eq!(decoded.num_columns(), 2);

        let ids = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.value(0), 0);
        assert_eq!(ids.value(99), 99);

        let msgs = decoded.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(msgs.value(0), "log line 0");
    }

    #[test]
    fn test_zstd_compression_roundtrip() {
        let batch = test_batch(500);
        let ipc = encode_batch_to_ipc(&batch).unwrap();

        let (compressed, codec) = compress_payload(&ipc, "zstd").unwrap();
        assert_eq!(codec, "zstd");
        assert!(compressed.len() < ipc.len(), "zstd should compress IPC data");

        let decompressed = decompress_payload(&compressed, "zstd").unwrap();
        assert_eq!(decompressed, ipc);

        let decoded = decode_batch_from_ipc(&decompressed).unwrap();
        assert_eq!(decoded.num_rows(), 500);
    }

    #[test]
    fn test_gzip_compression_roundtrip() {
        let batch = test_batch(500);
        let ipc = encode_batch_to_ipc(&batch).unwrap();

        let (compressed, codec) = compress_payload(&ipc, "gzip").unwrap();
        assert_eq!(codec, "gzip");

        let decompressed = decompress_payload(&compressed, "gzip").unwrap();
        assert_eq!(decompressed, ipc);
    }

    #[test]
    fn test_no_compression_passthrough() {
        let data = b"hello world";
        let (result, codec) = compress_payload(data, "none").unwrap();
        assert_eq!(codec, "none");
        assert_eq!(result, data);
    }

    #[test]
    fn test_batch_envelope_construction() {
        let batch = test_batch(50);
        let ipc = encode_batch_to_ipc(&batch).unwrap();
        let (compressed, codec) = compress_payload(&ipc, "zstd").unwrap();

        let envelope = BatchEnvelope {
            pipeline: "gke-logs".into(),
            sequence: 42,
            timestamp_ns: 1712160000_000000000,
            row_count: 50,
            compression: codec,
            arrow_ipc: compressed,
            agent_id: "agent-node-001".into(),
        };

        assert_eq!(envelope.pipeline, "gke-logs");
        assert_eq!(envelope.sequence, 42);
        assert_eq!(envelope.row_count, 50);
        assert!(!envelope.arrow_ipc.is_empty());
    }
}
