# FlexStream Pipeline Examples

This directory contains example FlexStream pipeline configurations for testing the visualizer.

## Examples

### iot-counters.yaml

A simple Level 1 (L1) pipeline demonstrating:
- Basic Kafka source configuration
- Column selection to flatten Avro
- Stateful `lag` stage for delta calculation
- GCS/MFB output

**Use case:** Device telemetry with cumulative counter deltas

**Complexity:** Low (2 stages, single table)

### multi-table.yaml

A complex multi-table pipeline demonstrating:
- `route_by_field` to split stream into 3 sub-tables
- Different processing per table:
  - **metrics:** Window aggregation
  - **logs:** Bloom filter indexing
  - **traces:** KV array extraction
- Multiple output sinks

**Use case:** Multi-type telemetry routing and processing

**Complexity:** Medium (7 stages, 3 tables + fallback)

## How to Use

1. Open `../index.html` in your browser
2. Drag and drop one of these YAML files onto the visualizer
3. Explore the pipeline visualization
4. Try editing stages and re-exporting

## Creating Your Own

To create your own example:

1. Start with a template (copy one of these)
2. Modify stages as needed
3. Load in visualizer to validate
4. Export to save changes
