// Stage categories for color coding
const CATEGORIES = {
  SOURCE: { color: '#6b7280', label: 'Source' },
  STATELESS: { color: '#3b82f6', label: 'Stateless' },
  STATEFUL: { color: '#10b981', label: 'Stateful' },
  ENRICHMENT: { color: '#8b5cf6', label: 'Enrichment' },
  AI: { color: '#f59e0b', label: 'AI/Analytics' },
  OUTPUT: { color: '#ef4444', label: 'Output' },
  UNKNOWN: { color: '#9ca3af', label: 'Unknown' }
};

// Field type definitions for form generation
const FIELD_TYPES = {
  STRING: 'string',
  NUMBER: 'number',
  BOOLEAN: 'boolean',
  ARRAY: 'array',        // Array of strings
  OBJECT: 'object',      // Key-value pairs
  COLUMN_MAP: 'column_map',  // { source, output } mappings
  DURATION: 'duration'   // e.g., "60s", "2h"
};

// Core stage definitions (24+ types from spec)
const CORE_STAGES = {
  // Source (virtual node)
  source: {
    name: 'source',
    category: 'SOURCE',
    description: 'Kafka source',
    icon: '📥',
    fields: [
      { name: 'type', label: 'Type', type: FIELD_TYPES.STRING, required: true },
      { name: 'topic_id', label: 'Topic ID', type: FIELD_TYPES.STRING, required: true },
      { name: 'topic_name', label: 'Topic Name', type: FIELD_TYPES.STRING, required: true },
      { name: 'consumer_group', label: 'Consumer Group', type: FIELD_TYPES.STRING, required: true },
      { name: 'event_watermark', label: 'Event Watermark', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Output (virtual node)
  output: {
    name: 'output',
    category: 'OUTPUT',
    description: 'GCS output sink',
    icon: '📤',
    fields: [
      { name: 'format', label: 'Format', type: FIELD_TYPES.STRING, required: true },
      { name: 'gcs_bucket', label: 'GCS Bucket', type: FIELD_TYPES.STRING, required: true },
      { name: 'shard_period', label: 'Shard Period', type: FIELD_TYPES.DURATION, required: true }
    ]
  },

  // Stage type 1: avro_decode
  avro_decode: {
    name: 'avro_decode',
    category: 'STATELESS',
    description: 'Decode Avro from Kafka',
    icon: '📦',
    fields: []  // No configurable fields
  },

  // Stage type 2: column_select
  column_select: {
    name: 'column_select',
    category: 'STATELESS',
    description: 'Project/filter columns',
    icon: '🔽',
    fields: [
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'columns', label: 'Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'error_on_missing', label: 'Error on Missing', type: FIELD_TYPES.BOOLEAN, required: false, default: false }
    ]
  },

  // Stage type 3: lag
  lag: {
    name: 'lag',
    category: 'STATEFUL',
    description: 'Stateful delta calculation',
    icon: '🔧',
    fields: [
      { name: 'key', label: 'Key Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'floor_at_zero', label: 'Floor at Zero', type: FIELD_TYPES.BOOLEAN, required: false, default: true },
      { name: 'state_ttl', label: 'State TTL (seconds)', type: FIELD_TYPES.NUMBER, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'columns', label: 'Column Mappings', type: FIELD_TYPES.COLUMN_MAP, required: true }
    ]
  },

  // Stage type 4: map_extract
  map_extract: {
    name: 'map_extract',
    category: 'STATELESS',
    description: 'Extract values from Avro MAP fields',
    icon: '🗺️',
    fields: [
      { name: 'source', label: 'Source Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'columns', label: 'Extracted Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'null_sentinel', label: 'Null Sentinel', type: FIELD_TYPES.STRING, required: false },
      { name: 'table', label: 'Table Guard', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 5: json_unnest
  json_unnest: {
    name: 'json_unnest',
    category: 'STATELESS',
    description: 'Unnest JSON arrays',
    icon: '🌳',
    fields: [
      { name: 'unnests', label: 'Unnests', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 6: window_assign
  window_assign: {
    name: 'window_assign',
    category: 'STATEFUL',
    description: 'Tumbling/hopping window aggregation',
    icon: '📊',
    fields: [
      // `window` is a nested block (type/size/slide/timestamp_field/group_by/…),
      // not a set of flat fields. See WindowConfig in config/pipeline.rs.
      { name: 'window', label: 'Window', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'aggregations', label: 'Aggregations', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 7: window_flush
  window_flush: {
    name: 'window_flush',
    category: 'STATEFUL',
    description: 'Flush completed windows',
    icon: '⏱️',
    fields: [
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 8: route_by_field
  route_by_field: {
    name: 'route_by_field',
    category: 'STATELESS',
    description: 'Route to sub-tables by field value',
    icon: '🔀',
    fields: [
      { name: 'field', label: 'Routing Field', type: FIELD_TYPES.STRING, required: true },
      { name: 'known_values', label: 'Known Values', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'fallback', label: 'Fallback Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'also_emit_unified', label: 'Also Emit Unified', type: FIELD_TYPES.STRING, required: false },
      { name: 'target_table', label: 'Table Guard', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 9: enrich
  enrich: {
    name: 'enrich',
    category: 'ENRICHMENT',
    description: 'Pre-aggregation BigQuery dimension enrichment',
    icon: '🔍',
    // An enrich stage is a flattened JoinConfig (config/pipeline.rs). The
    // dimension it reads is either `project.dataset.table` or, when `query` is
    // set, whatever that SQL selects from.
    //
    // `on` is the join-key list. Note the spelling: YAML 1.1 parsers read a bare
    // `on:` key as the boolean true, so anything reading these configs outside
    // js-yaml (which is YAML 1.2) sees `True` rather than `on`.
    //
    // With `state_table`, it reads a pipeline-level named state table instead,
    // and the BQ fields must be absent.
    fields: [
      { name: 'state_table', label: 'State Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'dataset', label: 'BQ Dataset', type: FIELD_TYPES.STRING, required: false },
      { name: 'table', label: 'BQ Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'project', label: 'GCP Project', type: FIELD_TYPES.STRING, required: false },
      { name: 'alias', label: 'Alias', type: FIELD_TYPES.STRING, required: false },
      { name: 'query', label: 'Custom Query', type: FIELD_TYPES.STRING, required: false },
      { name: 'on', label: 'Join Keys', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'select', label: 'Select Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'key', label: 'Composite Key', type: FIELD_TYPES.OBJECT, required: false },
      { name: 'refresh_interval', label: 'Refresh Interval', type: FIELD_TYPES.DURATION, required: false },
      { name: 'startup_timeout', label: 'Startup Timeout', type: FIELD_TYPES.DURATION, required: false },
      { name: 'location', label: 'BQ Location', type: FIELD_TYPES.STRING, required: false },
      { name: 'column_types', label: 'Column Type Overrides', type: FIELD_TYPES.OBJECT, required: false }
    ]
  },

  // Stage type 10: join
  join: {
    name: 'join',
    category: 'STATEFUL',
    description: 'Stream-to-stream join',
    icon: '🔗',
    // A list of JoinConfig entries — the same shape `enrich` flattens inline.
    fields: [
      { name: 'joins', label: 'Joins', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 11: derive
  derive: {
    name: 'derive',
    category: 'STATELESS',
    description: 'Compute derived columns',
    icon: '🧮',
    fields: [
      { name: 'columns', label: 'Derived Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 12: h3_enrich
  h3_enrich: {
    name: 'h3_enrich',
    category: 'STATELESS',
    description: 'Add H3 spatial index columns',
    icon: '🌐',
    fields: [
      { name: 'lat_column', label: 'Latitude Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'lon_column', label: 'Longitude Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'levels', label: 'Levels', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 13: expression
  expression: {
    name: 'expression',
    category: 'STATELESS',
    description: 'Pre/post aggregation expressions',
    icon: '🧪',
    fields: [
      { name: 'columns', label: 'Expressions', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 14: column_transform
  column_transform: {
    name: 'column_transform',
    category: 'STATELESS',
    description: 'String transformations',
    icon: '✏️',
    fields: [
      { name: 'transforms', label: 'Transforms', type: FIELD_TYPES.OBJECT, required: true }
    ]
  },

  // Stage type 15: kv_array_extract
  kv_array_extract: {
    name: 'kv_array_extract',
    category: 'STATELESS',
    description: 'Extract KV arrays from JSON',
    icon: '🔑',
    fields: [
      { name: 'source_column', label: 'Source Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'mappings', label: 'Field Mappings', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'emit_encrypted_columns', label: 'Emit Encrypted', type: FIELD_TYPES.BOOLEAN, required: false }
    ]
  },

  // Stage type 16: array_collect
  array_collect: {
    name: 'array_collect',
    category: 'STATEFUL',
    description: 'Build arrays from scalar values',
    icon: '📚',
    fields: [
      { name: 'key', label: 'Key Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'collect', label: 'Collections', type: FIELD_TYPES.OBJECT, required: true }
    ]
  },

  // Stage type 17: row_filter
  row_filter: {
    name: 'row_filter',
    category: 'STATELESS',
    description: 'Filter rows by predicate',
    icon: '🔍',
    fields: [
      { name: 'filter', label: 'Filter Predicate', type: FIELD_TYPES.STRING, required: true },
      { name: 'target_table', label: 'Table Guard', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 18: log_bloom
  log_bloom: {
    name: 'log_bloom',
    category: 'STATELESS',
    description: 'Generate Bloom filter for log search',
    icon: '🌸',
    fields: [
      { name: 'message_column', label: 'Message Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'false_positive_rate', label: 'False Positive Rate', type: FIELD_TYPES.NUMBER, required: false }
    ]
  },

  // Stage type 19: log_embed
  log_embed: {
    name: 'log_embed',
    category: 'AI',
    description: 'Generate semantic embeddings',
    icon: '🤖',
    fields: [
      { name: 'message_column', label: 'Message Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'model', label: 'Embedding Model', type: FIELD_TYPES.STRING, required: true }
    ]
  },

  // Stage type 20: log_anomaly
  log_anomaly: {
    name: 'log_anomaly',
    category: 'AI',
    description: 'Detect anomalies with EWMA',
    icon: '⚠️',
    fields: [
      { name: 'group_by', label: 'Group By', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'threshold', label: 'Z-Score Threshold', type: FIELD_TYPES.NUMBER, required: true }
    ]
  },

  // Stage type 21: log_alert
  log_alert: {
    name: 'log_alert',
    category: 'STATEFUL',
    description: 'Trigger alerts on conditions',
    icon: '🔔',
    fields: [
      { name: 'rules', label: 'Alert Rules', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 22: table_merge
  table_merge: {
    name: 'Table Merge',
    category: 'STATELESS',
    description: 'Merge multiple tables back into one (opposite of route_by_field)',
    icon: '🔀',
    fields: [
      { name: 'source_tables', label: 'Source Tables', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 23: type_cast
  type_cast: {
    name: 'Type Cast',
    category: 'STATELESS',
    description: 'Explicit type conversions (Bool→Int32, Utf8→Int64, etc.)',
    icon: '🔄',
    fields: [
      { name: 'casts', label: 'Type Casts', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 24: temporal_join
  temporal_join: {
    name: 'Temporal Join',
    category: 'STATEFUL',
    description: 'Point-in-time join - matches each row to the reference record nearest its timestamp, or the latest one at or before it (match_mode), within max_lag_secs',
    icon: '⏱️',
    fields: [
      { name: 'joins', label: 'Joins', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'source', label: 'Source', type: FIELD_TYPES.STRING, required: false },
      { name: 'alias', label: 'Alias', type: FIELD_TYPES.STRING, required: false },
      { name: 'on', label: 'Join Keys', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'select', label: 'Select Columns', type: FIELD_TYPES.ARRAY, required: false },
      { name: 'left_ts_field', label: 'Left Timestamp Field', type: FIELD_TYPES.STRING, required: false },
      { name: 'right_ts_field', label: 'Right Timestamp Field (default record_ts)', type: FIELD_TYPES.STRING, required: false },
      { name: 'match_mode', label: 'Match Mode (nearest | at_or_before, default nearest)', type: FIELD_TYPES.STRING, required: false },
      { name: 'max_lag_secs', label: 'Max Lag (seconds, default 300)', type: FIELD_TYPES.NUMBER, required: false },
      { name: 'max_history_secs', label: 'Max History (seconds, default 900)', type: FIELD_TYPES.NUMBER, required: false },
      { name: 'ttl_secs', label: 'Key TTL (seconds, default 3600)', type: FIELD_TYPES.NUMBER, required: false },
      { name: 'prefer_match', label: 'Prefer Match ({ left, right }, nearest only)', type: FIELD_TYPES.OBJECT, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 25: linear_interpolate
  linear_interpolate: {
    name: 'Linear Interpolate',
    category: 'STATELESS',
    description: 'Distribute delta values linearly across time buckets - spreads accumulated changes evenly over time intervals for smoother time-series data',
    icon: '📈',
    fields: [
      { name: 'columns', label: 'Columns to Interpolate', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'time_column', label: 'Time Column', type: FIELD_TYPES.STRING, required: false },
      { name: 'interval', label: 'Interval', type: FIELD_TYPES.DURATION, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 26: conditional_column
  conditional_column: {
    name: 'Conditional Column',
    category: 'STATELESS',
    description: 'Compute new columns based on if/else conditions - creates boolean or string columns based on conditional logic',
    icon: '❓',
    fields: [
      { name: 'rules', label: 'Conditional Rules', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 27: fan_out
  fan_out: {
    name: 'Fan Out',
    category: 'STATELESS',
    description: 'Split stream into multiple named tables - each target becomes a separate table',
    icon: '🔀',
    fields: [
      { name: 'targets', label: 'Target Tables', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 28: value_map
  value_map: {
    name: 'Value Map',
    category: 'STATELESS',
    description: 'Map values from one domain to another - like a lookup table for value transformation',
    icon: '🗺️',
    fields: [
      { name: 'column', label: 'Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'mappings', label: 'Value Mappings', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'default', label: 'Default Value', type: FIELD_TYPES.STRING, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 29: array_aggregate
  array_aggregate: {
    name: 'Array Aggregate',
    category: 'STATEFUL',
    description: 'Aggregate array elements with functions like sum, avg, min, max',
    icon: '📊',
    fields: [
      { name: 'aggregations', label: 'Aggregations', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 30: array_enrich
  array_enrich: {
    name: 'Array Enrich',
    category: 'ENRICHMENT',
    description: 'Enrich array elements with dimension data from BigQuery',
    icon: '🔍',
    fields: [
      { name: 'array_column', label: 'Array Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'dataset', label: 'BQ Dataset', type: FIELD_TYPES.STRING, required: false },
      { name: 'table', label: 'BQ Table', type: FIELD_TYPES.STRING, required: false },
      { name: 'on', label: 'Join Keys', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'select', label: 'Select Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 31: array_filter
  array_filter: {
    name: 'Array Filter',
    category: 'STATELESS',
    description: 'Filter array elements based on predicate',
    icon: '🔍',
    fields: [
      { name: 'array_column', label: 'Array Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'filter', label: 'Filter Predicate', type: FIELD_TYPES.STRING, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 32: table_join
  table_join: {
    name: 'Table Join',
    category: 'STATEFUL',
    description: 'Join two tables in the pipeline',
    icon: '🔗',
    fields: [
      { name: 'left_table', label: 'Left Table', type: FIELD_TYPES.STRING, required: true },
      { name: 'right_table', label: 'Right Table', type: FIELD_TYPES.STRING, required: true },
      { name: 'on', label: 'Join Keys', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'join_type', label: 'Join Type', type: FIELD_TYPES.STRING, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 33: melt
  melt: {
    name: 'Melt',
    category: 'STATELESS',
    description: 'Unpivot wide-format data to long-format - converts columns to rows',
    icon: '🔄',
    fields: [
      { name: 'id_vars', label: 'ID Variables', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'value_vars', label: 'Value Variables', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'var_name', label: 'Variable Name Column', type: FIELD_TYPES.STRING, required: false },
      { name: 'value_name', label: 'Value Name Column', type: FIELD_TYPES.STRING, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 34: array_transform
  array_transform: {
    name: 'Array Transform',
    category: 'STATELESS',
    description: 'Transform array elements with expressions',
    icon: '🧪',
    fields: [
      { name: 'array_column', label: 'Array Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'expression', label: 'Transform Expression', type: FIELD_TYPES.STRING, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 35: map_to_array
  map_to_array: {
    name: 'Map to Array',
    category: 'STATELESS',
    description: 'Convert map/dictionary to array of key-value pairs',
    icon: '🗺️',
    fields: [
      { name: 'source_column', label: 'Source Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'output_column', label: 'Output Column', type: FIELD_TYPES.STRING, required: false },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // Stage type 36: state_enrich
  state_enrich: {
    name: 'State Enrich',
    category: 'STATEFUL',
    description: 'Enrich with stateful lookups from in-memory state',
    icon: '🔍',
    fields: [
      { name: 'key', label: 'Key Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'select', label: 'Select Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },

  // State table (pipeline-level shared in-memory table)
  state_table: {
    name: 'State Table',
    category: 'STATEFUL',
    description: 'Shared in-memory lookup table — declared at pipeline level, read/written by stages',
    icon: '🗄️',
    fields: [
      { name: 'name', label: 'Table Name', type: FIELD_TYPES.STRING, required: true },
      { name: 'key', label: 'Key Columns (composite)', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'columns', label: 'Data Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'column_types', label: 'Column Types', type: FIELD_TYPES.OBJECT, required: false },
      { name: 'ttl_secs', label: 'TTL (seconds, 0=never)', type: FIELD_TYPES.NUMBER, required: false }
    ]
  },

  // State bootstrap (pipeline-level cold-start loader)
  state_bootstrap: {
    name: 'State Bootstrap',
    category: 'SOURCE',
    description: 'Cold-start loader — pre-populates state tables and stages from FlexDB/BigQuery before stream starts',
    icon: '🚀',
    fields: [
      { name: 'source', label: 'Source Type', type: FIELD_TYPES.STRING, required: true },
      { name: 'url', label: 'Source URL', type: FIELD_TYPES.STRING, required: true },
      { name: 'schema', label: 'Schema/Dataset', type: FIELD_TYPES.STRING, required: false },
      { name: 'loads', label: 'Load Configs', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },

  // Stage type 37: stateful_pivot
  stateful_pivot: {
    name: 'Stateful Pivot',
    category: 'STATEFUL',
    description: 'Pivot data with stateful aggregation - converts rows to columns maintaining state',
    icon: '🔄',
    fields: [
      { name: 'key', label: 'Key Columns', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'pivot_column', label: 'Pivot Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'value_column', label: 'Value Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  }

  // Overlay-specific stages (e.g. ai_causal_clustering, webhook_dispatch,
  // regional_incident_flatten, avro_translate) live in the private overlay
  // repo's custom-stages.js. Copy that file here to enable full rendering.
  //
  // Absent the file, the visualizer still works; unknown stage types render
  // as generic boxes with a warning toast.
};

// Source node types (not actual pipeline stages)
const SOURCE_NODES = {
  source: {
    name: 'Kafka Source',
    category: 'SOURCE',
    description: 'Primary Kafka topic source',
    icon: '📥',
    fields: [
      { name: 'topic_name', label: 'Topic Name', type: FIELD_TYPES.STRING, required: false },
      { name: 'topic_id', label: 'Topic ID', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  union_source: {
    name: 'Union Source',
    category: 'SOURCE',
    description: 'Union source - contributes rows to primary stream',
    icon: '📥',
    fields: [
      { name: 'topic_name', label: 'Topic Name', type: FIELD_TYPES.STRING, required: false },
      { name: 'topic_id', label: 'Topic ID', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  bq_source: {
    name: 'BigQuery Table',
    category: 'SOURCE',
    description: 'BigQuery enrichment dimension table source',
    icon: '🗄️',
    fields: [
      { name: 'dataset', label: 'Dataset', type: FIELD_TYPES.STRING, required: true },
      { name: 'table', label: 'Table', type: FIELD_TYPES.STRING, required: true },
      { name: 'project', label: 'Project', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  secondary_source: {
    name: 'Join Source',
    category: 'STATEFUL',
    description: 'Secondary source for stream join',
    icon: '🔗',
    fields: [
      { name: 'alias', label: 'Alias', type: FIELD_TYPES.STRING, required: false },
      { name: 'source', label: 'Source', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  temporal_source: {
    name: 'Temporal Join Source',
    category: 'SOURCE',
    description: 'Point-in-time join source',
    icon: '⏱️',
    fields: [
      { name: 'alias', label: 'Alias', type: FIELD_TYPES.STRING, required: false },
      { name: 'source', label: 'Source', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  output: {
    name: 'Output',
    category: 'OUTPUT',
    description: 'Pipeline output destination',
    icon: '📤',
    fields: []
  }
};

// Initialize global registry
window.STAGE_REGISTRY = {...CORE_STAGES, ...SOURCE_NODES};

// Plugin loader
window.loadCustomStages = function(customStages) {
  Object.assign(window.STAGE_REGISTRY, customStages);
  console.log(`Loaded ${Object.keys(customStages).length} custom stage definitions`);
};

// Helper: Get stage definition
window.getStageDefinition = function(stageType) {
  return window.STAGE_REGISTRY[stageType] || {
    name: stageType,
    category: 'UNKNOWN',
    description: 'Unknown stage type',
    icon: '❓',
    fields: []
  };
};

// Helper: Get category info
window.getCategoryInfo = function(category) {
  return CATEGORIES[category] || CATEGORIES.UNKNOWN;
};

console.log(`Loaded ${Object.keys(window.STAGE_REGISTRY).length} stage definitions`);
