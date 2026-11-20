import sys

def main():
    with open('src/engine/pipeline.rs', 'r') as f:
        lines = f.readlines()

    start_idx = -1
    end_idx = -1
    for i, line in enumerate(lines):
        if line.startswith('<<<<<<< ours'):
            start_idx = i
        elif line.startswith('>>>>>>> theirs'):
            end_idx = i
            break

    if start_idx == -1 or end_idx == -1:
        print("Conflict markers not found")
        return

    replacement = """                // Progress logging (every 10 batches per partition)
                if state.batches_in_shard % 10 == 0 && state.batches_in_shard > 0 {
                    let current_shard_end = state.current_shard_start + period;
                    let shard_elapsed = max_event_time - state.current_shard_start;
                    let remaining = (current_shard_end - max_event_time).max(0);
                    let produced_summary: String = state.shard_produced.iter()
                        .map(|(t, c)| format!("{}={}", t, c))
                        .collect::<Vec<_>>()
                        .join(" ");
                    let total_processing_ms = profile.batch_recv + profile.arrow_decode + profile.json_extract + profile.lag_delta;
                    info!(
                        partition,
                        batch = state.batches_in_shard,
                        consumed = state.shard_consumed,
                        watermark = max_event_time,
                        win_start = state.current_shard_start,
                        win_end = current_shard_end,
                        event_progress_pct = format!("{:.0}", (shard_elapsed as f64 / period as f64) * 100.0),
                        remaining_secs = remaining,
                        produced = %produced_summary,
                        recv_ms = profile.batch_recv,
                        arrow_ms = profile.arrow_decode,
                        total_ms = total_processing_ms,
                        "Partition progress"
                    );
                    profile.batch_recv = 0; profile.arrow_decode = 0; profile.json_extract = 0; profile.lag_delta = 0; profile.loopback = 0;
                }

                // Flush shards when watermark crosses period boundary + lateness
                let lateness = shared.config.output.allowed_lateness_secs();
                loop {
                    let current_shard_end = state.current_shard_start + period;
                    let is_lateness_exceeded = max_event_time >= current_shard_end + lateness;
                    let should_flush = is_lateness_exceeded
                        || shared.config.output.flush_mode == "rolling";

                    if should_flush {
                        if !state.shard_buffers.is_empty() {
                            debug!(
                                partition,
                                watermark = max_event_time,
                                win_start = state.current_shard_start,
                                win_end = current_shard_end,
                                lateness,
                                "Shard flushing (lateness window exceeded)"
                            );
                            if let Err(e) = flush_shard(&shared, &mut state).await {
                                error!(partition, error = ?e, "Shard flush failed");
                            }
                        } else if is_lateness_exceeded {
                            state.current_shard_start = ((state.current_shard_start / period) + 1) * period;
                        } else {
                            break;
                        }
                        // Drain overflow rows into the new shard's buffer
                        if !state.shard_overflow.is_empty() {
                            let mut total_overflow = 0usize;
                            for (table, batches) in state.shard_overflow.drain() {
                                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                                total_overflow += rows;
                                *state.shard_produced.entry(table.clone()).or_insert(0) += rows;
                                state.shard_buffers.entry(table).or_default().extend(batches);
                            }
                            if total_overflow > 0 {
"""
    
    new_lines = lines[:start_idx] + [replacement] + lines[end_idx+1:]
    with open('src/engine/pipeline.rs', 'w') as f:
        f.writelines(new_lines)
    print("Replaced conflict block!")

main()
