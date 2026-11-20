//! Tumbling window accumulator.
//!
//! Groups records by timestamp into fixed-size non-overlapping windows.
//! When a window closes (watermark advances past window end), the accumulated
//! records are emitted as a single RecordBatch for aggregation and encoding.

use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
use tracing::debug;

/// A tumbling window accumulator.
pub struct TumblingWindow {
    /// Window size in seconds.
    window_size_secs: i64,
    /// Watermark tolerance in seconds (how late records are accepted).
    watermark_tolerance_secs: i64,
    /// Active windows: window_start_epoch → accumulated batches.
    windows: BTreeMap<i64, Vec<RecordBatch>>,
    /// Current watermark (latest event time minus tolerance).
    current_watermark: i64,
}

impl TumblingWindow {
    pub fn new(window_size_secs: i64, watermark_tolerance_secs: i64) -> Self {
        Self {
            window_size_secs,
            watermark_tolerance_secs,
            windows: BTreeMap::new(),
            current_watermark: 0,
        }
    }

    /// Parse duration string like "60s", "1m", "5m" into seconds.
    pub fn parse_duration(s: &str) -> i64 {
        let s = s.trim();
        if let Some(secs) = s.strip_suffix('s') {
            secs.parse::<i64>().unwrap_or(60)
        } else if let Some(mins) = s.strip_suffix('m') {
            mins.parse::<i64>().unwrap_or(1) * 60
        } else if let Some(hrs) = s.strip_suffix('h') {
            hrs.parse::<i64>().unwrap_or(1) * 3600
        } else {
            s.parse::<i64>().unwrap_or(60)
        }
    }

    /// Add a RecordBatch to the appropriate window(s).
    ///
    /// The timestamp column is used to determine which window each row belongs to.
    /// Returns any windows that have closed (watermark advanced past window end).
    pub fn add_batch(
        &mut self,
        batch: RecordBatch,
        max_event_time: i64,
    ) -> Vec<ClosedWindow> {
        // Determine the window for this batch
        let window_start = self.window_start(max_event_time);

        self.windows
            .entry(window_start)
            .or_default()
            .push(batch);

        // Advance watermark
        let new_watermark = max_event_time - self.watermark_tolerance_secs;
        if new_watermark > self.current_watermark {
            self.current_watermark = new_watermark;
        }

        // Collect closed windows
        self.collect_closed_windows()
    }

    /// Force-close all open windows (for shutdown).
    pub fn flush_all(&mut self) -> Vec<ClosedWindow> {
        let all_starts: Vec<i64> = self.windows.keys().cloned().collect();
        let mut closed = Vec::new();

        for start in all_starts {
            if let Some(batches) = self.windows.remove(&start) {
                let end = start + self.window_size_secs;
                closed.push(ClosedWindow {
                    window_start: start,
                    window_end: end,
                    batches,
                });
            }
        }

        closed
    }

    /// Calculate the window start for a given event time.
    fn window_start(&self, event_time_secs: i64) -> i64 {
        (event_time_secs / self.window_size_secs) * self.window_size_secs
    }

    /// Collect any windows where the watermark has advanced past the window end.
    fn collect_closed_windows(&mut self) -> Vec<ClosedWindow> {
        let mut closed = Vec::new();
        let cutoff = self.current_watermark;

        // Collect all windows that have ended before the watermark
        let closed_starts: Vec<i64> = self
            .windows
            .keys()
            .filter(|&&start| start + self.window_size_secs <= cutoff)
            .cloned()
            .collect();

        for start in closed_starts {
            if let Some(batches) = self.windows.remove(&start) {
                let end = start + self.window_size_secs;
                debug!(
                    window_start = start,
                    window_end = end,
                    batches = batches.len(),
                    "Window closed"
                );
                closed.push(ClosedWindow {
                    window_start: start,
                    window_end: end,
                    batches,
                });
            }
        }

        closed
    }

    /// Number of active (open) windows.
    pub fn active_window_count(&self) -> usize {
        self.windows.len()
    }

    /// Estimated total rows across all active windows.
    pub fn total_buffered_rows(&self) -> usize {
        self.windows
            .values()
            .flat_map(|batches| batches.iter())
            .map(|b| b.num_rows())
            .sum()
    }
}

/// A window that has closed and is ready for aggregation.
#[derive(Debug)]
pub struct ClosedWindow {
    pub window_start: i64,
    pub window_end: i64,
    pub batches: Vec<RecordBatch>,
}
