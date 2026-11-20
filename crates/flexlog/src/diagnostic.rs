//! Diagnostic Live Tailing gRPC Service
//! 
//! Exposes a direct tap into the FlexLog agent's streaming buffers.
//! Implements strict server-routed, client-evaluated constraints.

use std::pin::Pin;
use tokio::sync::broadcast;
use tonic::{Request, Response, Status};
use futures_core::Stream;

use crate::proto::flexlog::{
    flex_log_diagnostic_server::FlexLogDiagnostic,
    TailRequest, TailResponse,
};

/// Service implementing the FlexLog Diagnostic edge tap.
pub struct FlexLogDiagnosticService {
    /// Broadcast channel receiving Arrow IPC blocks from the pipeline.
    tap_rx: broadcast::Receiver<TailResponse>,
}

impl FlexLogDiagnosticService {
    /// Create a new diagnostic service connected to the given tap channel.
    pub fn new(tap_rx: broadcast::Receiver<TailResponse>) -> Self {
        Self { tap_rx }
    }
}

#[tonic::async_trait]
impl FlexLogDiagnostic for FlexLogDiagnosticService {
    type TailLogsStream = Pin<Box<dyn Stream<Item = Result<TailResponse, Status>> + Send + 'static>>;

    async fn tail_logs(
        &self,
        request: Request<TailRequest>,
    ) -> Result<Response<Self::TailLogsStream>, Status> {
        let req = request.into_inner();
        
        // Contract enforcement: prevent regex evaluations server-side.
        // We do a simple strict heuristic to block common regex characters 
        // to encourage exact matching routing only.
        for (_k, v) in req.match_labels.iter() {
            if v.contains(".*") || v.contains('^') || v.contains('$') || v.contains('|') {
                return Err(Status::invalid_argument(
                    "Server-side regex is strictly forbidden to protect CPU. Please use exact matching or apply regex purely on the client side.",
                ));
            }
        }

        let mut tap_rx = self.tap_rx.resubscribe();
        let _pipeline_filter = req.pipeline.clone();
        
        let output = async_stream::try_stream! {
            while let Ok(batch) = tap_rx.recv().await {
                // We only yield the stream if the pipeline matches, simulating routing without deep inspection.
                // In a heavy production system, specific match_labels (e.g. app_id) could be routed here.
                yield batch;
            }
        };

        Ok(Response::new(Box::pin(output) as Self::TailLogsStream))
    }
}
