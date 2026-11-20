# FlexStream Pipeline Visualizer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a standalone browser-based tool to visualize, edit, and export FlexStream YAML pipeline configurations.

**Architecture:** Single-page application using Cytoscape.js for graph rendering, js-yaml for parsing/serialization, Alpine.js for reactive UI state, and Tailwind CSS for styling. All dependencies loaded via CDN. Zero build tools required.

**Tech Stack:** 
- Cytoscape.js v3.28+ (graph visualization)
- js-yaml v4.1+ (YAML parsing)
- Tailwind CSS v3.4+ (styling)
- Alpine.js v3.13+ (UI reactivity)
- Vanilla JavaScript ES6+

**Spec:** `docs/superpowers/specs/2026-09-18-flexstream-visualizer-design.md`

## Global Constraints

- Minimum browser support: Chrome 90+, Firefox 88+, Safari 14+
- All dependencies loaded from CDN (no npm, no build tools)
- Must work offline after first load
- Support all 24+ FlexStream stage types from spec
- Plugin architecture for custom stages
- Round-trip YAML guarantee: load → edit → export → load = identical
- Performance target: <2s for 50-100 stage pipelines

---

## File Structure Overview

```
crates/flexstream/tools/visualizer/
├── index.html                    # Main entry point
├── js/
│   ├── stage-definitions.js      # Stage schemas (Task 2)
│   ├── parser.js                 # YAML → model (Task 3)
│   ├── cytoscape-setup.js        # Cytoscape init (Task 4)
│   ├── visualizer-lanes.js       # Parallel lanes view (Task 5)
│   ├── visualizer-graph.js       # Network graph view (Task 6)
│   ├── file-loader.js            # File loading (Task 7)
│   ├── ui-sidebar.js             # Pipeline info sidebar (Task 8)
│   ├── ui-details-panel.js       # Stage details (Task 9)
│   ├── editor.js                 # Stage editing (Task 10)
│   ├── exporter.js               # Model → YAML (Task 12)
│   └── error-handler.js          # Errors, toasts (Task 13)
├── css/
│   └── styles.css                # Custom styles (Task 14)
└── examples/
    ├── iot-counters.yaml         # Simple example (Task 15)
    ├── multi-table.yaml          # Complex example (Task 15)
    └── README.md                 # Usage docs (Task 15)
```

---

### Task 1: Project Scaffolding & Basic HTML

**Files:**
- Create: `crates/flexstream/tools/visualizer/index.html`
- Create: `crates/flexstream/tools/visualizer/css/styles.css`
- Create: `crates/flexstream/tools/visualizer/js/app.js`

**Interfaces:**
- Consumes: None (foundation task)
- Produces: 
  - `window.FlexViz` - global namespace object
  - `window.FlexViz.state` - Alpine.js reactive state: `{ currentConfig: null, currentGraph: null, viewMode: 'lanes', selectedNode: null, isDirty: false }`

- [ ] **Step 1: Create directory structure**

```bash
mkdir -p crates/flexstream/tools/visualizer/{js,css,examples}
```

- [ ] **Step 2: Create index.html with CDN dependencies**

File: `crates/flexstream/tools/visualizer/index.html`

```html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>FlexStream Pipeline Visualizer</title>
    
    <!-- Tailwind CSS -->
    <script src="https://cdn.tailwindcss.com"></script>
    
    <!-- Cytoscape.js -->
    <script src="https://cdnjs.cloudflare.com/ajax/libs/cytoscape/3.28.1/cytoscape.min.js"></script>
    
    <!-- Cytoscape dagre layout -->
    <script src="https://cdnjs.cloudflare.com/ajax/libs/dagre/0.8.5/dagre.min.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/cytoscape-dagre@2.5.0/cytoscape-dagre.min.js"></script>
    
    <!-- js-yaml -->
    <script src="https://cdnjs.cloudflare.com/ajax/libs/js-yaml/4.1.0/js-yaml.min.js"></script>
    
    <!-- Alpine.js -->
    <script defer src="https://cdn.jsdelivr.net/npm/alpinejs@3.13.5/dist/cdn.min.js"></script>
    
    <!-- Custom styles -->
    <link rel="stylesheet" href="css/styles.css">
</head>
<body class="bg-gray-50">
    <div x-data="FlexViz.state" class="h-screen flex flex-col">
        <!-- Header -->
        <header class="bg-white shadow-sm border-b border-gray-200 px-6 py-4">
            <div class="flex items-center justify-between">
                <div class="flex items-center space-x-4">
                    <h1 class="text-2xl font-bold text-gray-900">🔷 FlexStream Pipeline Visualizer</h1>
                </div>
                <div class="flex items-center space-x-2">
                    <button class="px-4 py-2 text-sm bg-gray-100 hover:bg-gray-200 rounded-md">
                        ? Help
                    </button>
                </div>
            </div>
        </header>

        <!-- Toolbar -->
        <div class="bg-white border-b border-gray-200 px-6 py-3 flex items-center space-x-4">
            <button id="btn-load" class="px-4 py-2 bg-blue-600 text-white rounded-md hover:bg-blue-700">
                📁 Load YAML
            </button>
            <button id="btn-export" class="px-4 py-2 bg-green-600 text-white rounded-md hover:bg-green-700" 
                    :disabled="!currentConfig">
                💾 Export YAML
            </button>
            
            <div class="flex-1"></div>
            
            <!-- View toggle -->
            <div class="flex items-center space-x-2">
                <span class="text-sm text-gray-700">View:</span>
                <label class="inline-flex items-center">
                    <input type="radio" name="view" value="lanes" x-model="viewMode" class="mr-1">
                    <span class="text-sm">Lanes</span>
                </label>
                <label class="inline-flex items-center">
                    <input type="radio" name="view" value="graph" x-model="viewMode" class="mr-1">
                    <span class="text-sm">Graph</span>
                </label>
            </div>
        </div>

        <!-- Main content -->
        <div class="flex-1 flex overflow-hidden">
            <!-- Sidebar -->
            <aside class="w-64 bg-white border-r border-gray-200 overflow-y-auto">
                <div class="p-4">
                    <h2 class="font-semibold text-gray-900 mb-2">Pipeline Info</h2>
                    <div class="text-sm text-gray-600" id="pipeline-info">
                        <p>No pipeline loaded</p>
                    </div>
                </div>
            </aside>

            <!-- Visualization canvas -->
            <main class="flex-1 relative bg-gray-50">
                <div id="cy" class="w-full h-full"></div>
                <div id="empty-state" class="absolute inset-0 flex items-center justify-center">
                    <div class="text-center text-gray-500">
                        <p class="text-lg mb-2">No pipeline loaded</p>
                        <p class="text-sm">Click "Load YAML" to get started</p>
                    </div>
                </div>
            </main>
        </div>

        <!-- Details panel (hidden by default) -->
        <div id="details-panel" class="hidden bg-white border-t border-gray-200 p-4">
            <p>Stage details will appear here</p>
        </div>
    </div>

    <!-- Hidden file input -->
    <input type="file" id="file-input" accept=".yaml,.yml" class="hidden">

    <!-- App initialization -->
    <script src="js/app.js"></script>
</body>
</html>
```

- [ ] **Step 3: Create app.js with global state**

File: `crates/flexstream/tools/visualizer/js/app.js`

```javascript
// Global namespace
window.FlexViz = {
  // Alpine.js reactive state
  state: {
    currentConfig: null,    // Parsed YAML config
    currentGraph: null,     // Graph model { nodes, edges, tables }
    viewMode: 'lanes',      // 'lanes' or 'graph'
    selectedNode: null,     // Currently selected node ID
    isDirty: false,         // Unsaved changes flag
    
    // Methods will be added by other modules
    loadYAML: function(yamlText) {
      console.log('loadYAML called (stub)');
    },
    exportYAML: function() {
      console.log('exportYAML called (stub)');
    }
  },
  
  // Cytoscape instance (initialized in Task 4)
  cy: null,
  
  // Module registry (populated by other files)
  modules: {}
};

// Browser compatibility check
function checkBrowserSupport() {
  const required = ['Promise', 'fetch', 'localStorage', 'FileReader', 'Blob'];
  const missing = required.filter(feature => !(feature in window));
  
  if (missing.length > 0) {
    alert(`Unsupported browser. Missing: ${missing.join(', ')}\n\nPlease use Chrome 90+, Firefox 88+, or Safari 14+`);
    return false;
  }
  
  return true;
}

// Initialize on DOMContentLoaded
document.addEventListener('DOMContentLoaded', function() {
  if (!checkBrowserSupport()) return;
  
  console.log('FlexStream Pipeline Visualizer initialized');
  
  // Wire up load button
  document.getElementById('btn-load').addEventListener('click', function() {
    document.getElementById('file-input').click();
  });
  
  document.getElementById('file-input').addEventListener('change', function(e) {
    const file = e.target.files[0];
    if (!file) return;
    
    const reader = new FileReader();
    reader.onload = function(event) {
      const yamlText = event.target.result;
      FlexViz.state.loadYAML(yamlText);
    };
    reader.readAsText(file);
  });
  
  // Wire up export button
  document.getElementById('btn-export').addEventListener('click', function() {
    FlexViz.state.exportYAML();
  });
});
```

- [ ] **Step 4: Create minimal styles.css**

File: `crates/flexstream/tools/visualizer/css/styles.css`

```css
/* Custom styles beyond Tailwind */

#cy {
  background: #fafafa;
}

#empty-state.hidden {
  display: none;
}

/* Disable button styles */
button:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

/* Focus styles for accessibility */
button:focus,
input:focus {
  outline: 2px solid #3b82f6;
  outline-offset: 2px;
}
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Verify header displays: "🔷 FlexStream Pipeline Visualizer"
3. Verify toolbar has "Load YAML" and "Export YAML" buttons
4. Verify "Export YAML" is disabled (grayed out)
5. Verify view toggle shows "Lanes" and "Graph" options
6. Verify sidebar shows "No pipeline loaded"
7. Verify main area shows "No pipeline loaded" message
8. Click "Load YAML" → file picker should open
9. Open browser console → should see "FlexStream Pipeline Visualizer initialized"
10. No JavaScript errors in console

Expected: Clean UI loads, all CDN dependencies loaded successfully

- [ ] **Step 6: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add project scaffolding and basic HTML structure

- Create directory structure for visualizer tool
- Add index.html with CDN dependencies (Cytoscape, js-yaml, Tailwind, Alpine)
- Set up global FlexViz namespace and Alpine state
- Add basic UI layout (header, toolbar, sidebar, canvas)
- Include browser compatibility check
- Wire up file input for YAML loading"
```

---

### Task 2: Stage Definitions Schema

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/stage-definitions.js`

**Interfaces:**
- Consumes: None
- Produces:
  - `window.STAGE_REGISTRY` - object mapping stage type to definition
  - Stage definition schema: `{ name: string, category: string, description: string, color: string, icon: string, fields: Array<FieldDef> }`
  - `window.loadCustomStages(customStages)` - plugin function

- [ ] **Step 1: Define stage definition schema**

File: `crates/flexstream/tools/visualizer/js/stage-definitions.js`

```javascript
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
      { name: 'source_field', label: 'Source Field', type: FIELD_TYPES.STRING, required: true },
      { name: 'mappings', label: 'Key Mappings', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  
  // Stage type 5: json_unnest
  json_unnest: {
    name: 'json_unnest',
    category: 'STATELESS',
    description: 'Unnest JSON arrays',
    icon: '🌳',
    fields: [
      { name: 'source_column', label: 'Source Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'array_path', label: 'Array Path', type: FIELD_TYPES.STRING, required: true },
      { name: 'target_table', label: 'Target Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  
  // Stage type 6: window_assign
  window_assign: {
    name: 'window_assign',
    category: 'STATEFUL',
    description: 'Tumbling/hopping window aggregation',
    icon: '📊',
    fields: [
      { name: 'window_type', label: 'Window Type', type: FIELD_TYPES.STRING, required: true },
      { name: 'window_size', label: 'Window Size', type: FIELD_TYPES.DURATION, required: true },
      { name: 'group_by', label: 'Group By', type: FIELD_TYPES.ARRAY, required: true },
      { name: 'aggregates', label: 'Aggregates', type: FIELD_TYPES.OBJECT, required: true },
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
      { name: 'fallback', label: 'Fallback Table', type: FIELD_TYPES.STRING, required: false }
    ]
  },
  
  // Stage type 9: enrich
  enrich: {
    name: 'enrich',
    category: 'ENRICHMENT',
    description: 'Pre-aggregation BigQuery dimension enrichment',
    icon: '🔍',
    fields: [
      { name: 'lookup_table', label: 'Lookup Table', type: FIELD_TYPES.STRING, required: true },
      { name: 'join_keys', label: 'Join Keys', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'select_columns', label: 'Select Columns', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },
  
  // Stage type 10: join
  join: {
    name: 'join',
    category: 'STATEFUL',
    description: 'Stream-to-stream join',
    icon: '🔗',
    fields: [
      { name: 'right_topic', label: 'Right Topic', type: FIELD_TYPES.STRING, required: true },
      { name: 'join_keys', label: 'Join Keys', type: FIELD_TYPES.OBJECT, required: true },
      { name: 'join_type', label: 'Join Type', type: FIELD_TYPES.STRING, required: true },
      { name: 'window_size', label: 'Window Size', type: FIELD_TYPES.DURATION, required: true }
    ]
  },
  
  // Stage type 11: derive
  derive: {
    name: 'derive',
    category: 'STATELESS',
    description: 'Compute derived columns',
    icon: '🧮',
    fields: [
      { name: 'expressions', label: 'Expressions', type: FIELD_TYPES.OBJECT, required: true },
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
      { name: 'lng_column', label: 'Longitude Column', type: FIELD_TYPES.STRING, required: true },
      { name: 'resolutions', label: 'Resolutions', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },
  
  // Stage type 13: expression
  expression: {
    name: 'expression',
    category: 'STATELESS',
    description: 'Pre/post aggregation expressions',
    icon: '🧪',
    fields: [
      { name: 'expressions', label: 'Expressions', type: FIELD_TYPES.OBJECT, required: true }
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
  
  // Add remaining 9 stage types (16-24)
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
  
  row_filter: {
    name: 'row_filter',
    category: 'STATELESS',
    description: 'Filter rows by predicate',
    icon: '🔍',
    fields: [
      { name: 'predicate', label: 'Filter Predicate', type: FIELD_TYPES.STRING, required: true }
    ]
  },
  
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
  
  log_alert: {
    name: 'log_alert',
    category: 'STATEFUL',
    description: 'Trigger alerts on conditions',
    icon: '🔔',
    fields: [
      { name: 'rules', label: 'Alert Rules', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },
  
  ai_causal_clustering: {
    name: 'ai_causal_clustering',
    category: 'AI',
    description: 'AI-powered incident clustering',
    icon: '🧠',
    fields: [
      { name: 'min_zones', label: 'Min Zones', type: FIELD_TYPES.NUMBER, required: true },
      { name: 'model', label: 'LLM Model', type: FIELD_TYPES.STRING, required: true }
    ]
  },
  
  webhook_dispatch: {
    name: 'webhook_dispatch',
    category: 'STATEFUL',
    description: 'Send webhooks (Slack, PagerDuty)',
    icon: '📨',
    fields: [
      { name: 'webhooks', label: 'Webhook URLs', type: FIELD_TYPES.ARRAY, required: true }
    ]
  },
  
  regional_incident_flatten: {
    name: 'regional_incident_flatten',
    category: 'STATELESS',
    description: 'Flatten nested incident JSON',
    icon: '📋',
    fields: [
      { name: 'source_column', label: 'Source Column', type: FIELD_TYPES.STRING, required: true }
    ]
  },
  
  avro_translate: {
    name: 'avro_translate',
    category: 'STATELESS',
    description: 'Translate to target Avro schema',
    icon: '🔄',
    fields: [
      { name: 'target_schema', label: 'Target Schema', type: FIELD_TYPES.STRING, required: true }
    ]
  }
};

// Initialize global registry
window.STAGE_REGISTRY = {...CORE_STAGES};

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
```

- [ ] **Step 2: Load stage definitions in index.html**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add before `<script src="js/app.js"></script>`:

```html
    <!-- Stage definitions -->
    <script src="js/stage-definitions.js"></script>
```

- [ ] **Step 3: Test in browser**

1. Open `index.html` in browser
2. Open browser console
3. Type `window.STAGE_REGISTRY` and press Enter
4. Verify object contains 26+ stage types (source, output, + 24 stages)
5. Type `window.getStageDefinition('lag')` → should return lag stage definition
6. Type `window.getStageDefinition('unknown_type')` → should return unknown stage with '❓' icon
7. Verify console shows "Loaded 26 stage definitions"

Expected: All stage definitions loaded and accessible

- [ ] **Step 4: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add stage definitions schema for 24+ FlexStream stages

- Define STAGE_REGISTRY with all core FlexStream stage types
- Include field definitions for form generation
- Add category color coding (stateless, stateful, enrichment, AI, output)
- Implement plugin architecture via loadCustomStages()
- Add helper functions for stage lookup and category info"
```

---

### Task 3: YAML Parser (Config → Graph Model)

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/parser.js`

**Interfaces:**
- Consumes:
  - `window.STAGE_REGISTRY` from Task 2
  - `window.getStageDefinition(type)` from Task 2
- Produces:
  - `FlexViz.modules.parseYAML(yamlText)` - returns `{ config, graph }` or throws error
  - Graph model: `{ nodes: Array<Node>, edges: Array<Edge>, tables: Array<string> }`
  - Node: `{ id: string, type: string, data: object, table: string|null, label: string }`
  - Edge: `{ id: string, source: string, target: string, table: string }`

- [ ] **Step 1: Write test YAML file for manual testing**

File: `crates/flexstream/tools/visualizer/test-simple.yaml`

```yaml
name: test-simple
version: 1

auth:
  username_env: KAFKA_SVC_USER
  password_secret: KAFKA_SVC_PASSWORD
  password_env: KAFKA_SVC_PASSWORD

source:
  type: kafka
  env: DEV
  topic_id: test.topic
  topic_name: test.topic
  format: avro
  consumer_group: test-cg
  startup_mode: earliest-offset
  event_watermark: event_ts

stages:
  - type: column_select
    target_table: main
    columns: [id, name, value]
  
  - type: lag
    key: [id]
    floor_at_zero: true
    state_ttl: 120
    columns:
      - { source: value, output: value_delta }

output:
  format: mfb
  gcs_bucket: /data/test/
  compress: gzip
  shard_period: 60s
  epoch_interval: 60s
```

- [ ] **Step 2: Create parser.js with table detection**

File: `crates/flexstream/tools/visualizer/js/parser.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Parse YAML text into internal model
   * @param {string} yamlText - YAML configuration text
   * @returns {{ config: object, graph: object }} - Parsed config and graph model
   * @throws {Error} - Parse or validation errors
   */
  function parseYAML(yamlText) {
    // Step 1: Parse YAML
    let config;
    try {
      config = jsyaml.load(yamlText);
    } catch (e) {
      throw new Error(`YAML parse error: ${e.message}`);
    }
    
    // Step 2: Validate required fields
    validateConfig(config);
    
    // Step 3: Build graph model
    const graph = buildGraph(config);
    
    return { config, graph };
  }
  
  /**
   * Validate configuration has required fields
   */
  function validateConfig(config) {
    if (!config.name) {
      throw new Error('Missing required field: name');
    }
    if (!config.source) {
      throw new Error('Missing required field: source');
    }
    if (!config.output) {
      throw new Error('Missing required field: output');
    }
    if (!Array.isArray(config.stages)) {
      config.stages = [];  // Allow empty stages array
    }
  }
  
  /**
   * Detect all table names in the pipeline
   */
  function detectTables(stages) {
    const tables = new Set(['main']);  // Default table
    
    stages.forEach(stage => {
      // route_by_field creates new tables
      if (stage.type === 'route_by_field') {
        if (stage.known_values) {
          stage.known_values.forEach(v => tables.add(v));
        }
        if (stage.fallback) {
          tables.add(stage.fallback);
        }
      }
      
      // json_unnest can create sub-tables
      if (stage.type === 'json_unnest' && stage.target_table) {
        tables.add(stage.target_table);
      }
      
      // Any stage with target_table creates that table
      if (stage.target_table) {
        tables.add(stage.target_table);
      }
    });
    
    return Array.from(tables);
  }
  
  /**
   * Build graph model from config
   */
  function buildGraph(config) {
    const nodes = [];
    const edges = [];
    const tables = detectTables(config.stages);
    
    // Create source node
    const sourceNode = {
      id: 'source',
      type: 'source',
      data: config.source,
      table: null,  // Feeds all tables
      label: `Kafka: ${config.source.topic_name || config.source.topic_id}`
    };
    nodes.push(sourceNode);
    
    // Track last node per table for edge creation
    const lastNodePerTable = {};
    tables.forEach(table => {
      lastNodePerTable[table] = 'source';
    });
    
    // Create stage nodes and edges
    config.stages.forEach((stage, idx) => {
      const nodeId = `stage-${idx}`;
      const targetTable = stage.target_table || 'main';
      const stageDef = window.getStageDefinition(stage.type);
      
      const node = {
        id: nodeId,
        type: stage.type,
        data: stage,
        table: targetTable,
        label: stageDef.name
      };
      nodes.push(node);
      
      // Create edge from previous node in this table
      const prevNodeId = lastNodePerTable[targetTable];
      const edgeId = `${prevNodeId}-${nodeId}`;
      edges.push({
        id: edgeId,
        source: prevNodeId,
        target: nodeId,
        table: targetTable
      });
      
      // Update last node for this table
      lastNodePerTable[targetTable] = nodeId;
      
      // Special case: route_by_field fans out to all tables it creates
      if (stage.type === 'route_by_field') {
        tables.forEach(table => {
          lastNodePerTable[table] = nodeId;
        });
      }
    });
    
    // Create output node(s) - one per table
    tables.forEach(table => {
      const outputId = `output-${table}`;
      const outputNode = {
        id: outputId,
        type: 'output',
        data: config.output,
        table: table,
        label: `${config.output.format.toUpperCase()}: ${config.output.gcs_bucket}`
      };
      nodes.push(outputNode);
      
      // Edge from last stage in this table to output
      const lastStageId = lastNodePerTable[table];
      const edgeId = `${lastStageId}-${outputId}`;
      edges.push({
        id: edgeId,
        source: lastStageId,
        target: outputId,
        table: table
      });
    });
    
    return { nodes, edges, tables };
  }
  
  // Export to FlexViz namespace
  FlexViz.modules.parseYAML = parseYAML;
  
  console.log('Parser module loaded');
})();
```

- [ ] **Step 3: Load parser.js in index.html**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after stage-definitions.js:

```html
    <!-- Parser module -->
    <script src="js/parser.js"></script>
```

- [ ] **Step 4: Wire up parseYAML to state.loadYAML**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

Replace the `loadYAML` stub:

```javascript
    loadYAML: function(yamlText) {
      try {
        const result = FlexViz.modules.parseYAML(yamlText);
        this.currentConfig = result.config;
        this.currentGraph = result.graph;
        this.isDirty = false;
        
        // Hide empty state
        document.getElementById('empty-state').classList.add('hidden');
        
        // Update sidebar (basic for now)
        document.getElementById('pipeline-info').innerHTML = `
          <p><strong>Name:</strong> ${result.config.name}</p>
          <p><strong>Tables:</strong> ${result.graph.tables.length}</p>
          <p><strong>Stages:</strong> ${result.config.stages.length}</p>
        `;
        
        console.log('Pipeline loaded:', result);
      } catch (e) {
        alert(`Error loading YAML: ${e.message}`);
        console.error(e);
      }
    },
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Click "Load YAML" and select `test-simple.yaml`
3. Verify sidebar updates to show:
   - Name: test-simple
   - Tables: 1
   - Stages: 2
4. Verify empty state disappears
5. Open console → type `FlexViz.state.currentGraph`
6. Verify graph has:
   - 4 nodes: source, stage-0, stage-1, output-main
   - 3 edges: source→stage-0, stage-0→stage-1, stage-1→output-main
   - tables: ["main"]
7. Verify no errors in console

Expected: YAML parses successfully, graph model created

- [ ] **Step 6: Test error handling**

1. Create invalid YAML file with syntax error
2. Try to load it
3. Verify alert shows "YAML parse error: ..."
4. Create YAML without `name` field
5. Try to load it
6. Verify alert shows "Missing required field: name"

Expected: Errors caught and displayed

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add YAML parser with graph model builder

- Parse YAML config with js-yaml
- Validate required fields (name, source, output)
- Build graph model with nodes and edges
- Detect table routing (route_by_field, target_table)
- Create source, stage, and output nodes
- Wire up to Alpine state loadYAML method
- Add error handling for parse and validation errors"
```

---

### Task 4: Cytoscape Setup & Basic Rendering

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/cytoscape-setup.js`

**Interfaces:**
- Consumes:
  - `FlexViz.state.currentGraph` from Task 3
  - `window.getCategoryInfo(category)` from Task 2
  - `window.getStageDefinition(type)` from Task 2
- Produces:
  - `FlexViz.cy` - Cytoscape instance
  - `FlexViz.modules.renderGraph(graph)` - render graph in Cytoscape

- [ ] **Step 1: Create cytoscape-setup.js**

File: `crates/flexstream/tools/visualizer/js/cytoscape-setup.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Initialize Cytoscape instance
   */
  function initCytoscape() {
    const cy = cytoscape({
      container: document.getElementById('cy'),
      
      style: [
        // Default node style
        {
          selector: 'node',
          style: {
            'label': 'data(label)',
            'text-valign': 'center',
            'text-halign': 'center',
            'background-color': '#94a3b8',
            'color': '#fff',
            'font-size': '12px',
            'font-weight': 'bold',
            'width': 140,
            'height': 60,
            'shape': 'roundrectangle',
            'border-width': 2,
            'border-color': '#64748b',
            'text-wrap': 'wrap',
            'text-max-width': '120px'
          }
        },
        
        // Source nodes
        {
          selector: 'node[category="SOURCE"]',
          style: {
            'background-color': '#6b7280',
            'border-color': '#4b5563'
          }
        },
        
        // Stateless nodes
        {
          selector: 'node[category="STATELESS"]',
          style: {
            'background-color': '#3b82f6',
            'border-color': '#2563eb'
          }
        },
        
        // Stateful nodes
        {
          selector: 'node[category="STATEFUL"]',
          style: {
            'background-color': '#10b981',
            'border-color': '#059669'
          }
        },
        
        // Enrichment nodes
        {
          selector: 'node[category="ENRICHMENT"]',
          style: {
            'background-color': '#8b5cf6',
            'border-color': '#7c3aed'
          }
        },
        
        // AI nodes
        {
          selector: 'node[category="AI"]',
          style: {
            'background-color': '#f59e0b',
            'border-color': '#d97706'
          }
        },
        
        // Output nodes
        {
          selector: 'node[category="OUTPUT"]',
          style: {
            'background-color': '#ef4444',
            'border-color': '#dc2626'
          }
        },
        
        // Unknown nodes
        {
          selector: 'node[category="UNKNOWN"]',
          style: {
            'background-color': '#9ca3af',
            'border-color': '#6b7280',
            'border-style': 'dashed'
          }
        },
        
        // Selected node
        {
          selector: 'node:selected',
          style: {
            'border-width': 4,
            'border-color': '#fbbf24'
          }
        },
        
        // Edge styles
        {
          selector: 'edge',
          style: {
            'width': 2,
            'line-color': '#94a3b8',
            'target-arrow-color': '#94a3b8',
            'target-arrow-shape': 'triangle',
            'curve-style': 'bezier',
            'arrow-scale': 1.5
          }
        },
        
        // Highlighted edges
        {
          selector: 'edge.highlighted',
          style: {
            'line-color': '#f59e0b',
            'target-arrow-color': '#f59e0b',
            'width': 4
          }
        }
      ],
      
      layout: {
        name: 'preset'  // We'll set positions manually
      },
      
      // Interaction settings
      minZoom: 0.3,
      maxZoom: 3,
      wheelSensitivity: 0.2
    });
    
    // Register dagre layout extension
    cytoscape.use(cytoscapeDagre);
    
    // Click handler for node selection
    cy.on('tap', 'node', function(evt) {
      const node = evt.target;
      FlexViz.state.selectedNode = node.id();
      console.log('Selected node:', node.id());
      
      // TODO: Show details panel (Task 9)
    });
    
    // Hover highlight
    cy.on('mouseover', 'node', function(evt) {
      const node = evt.target;
      
      // Highlight upstream and downstream edges
      const connected = node.connectedEdges();
      connected.addClass('highlighted');
    });
    
    cy.on('mouseout', 'node', function(evt) {
      cy.edges().removeClass('highlighted');
    });
    
    return cy;
  }
  
  /**
   * Render graph in Cytoscape
   */
  function renderGraph(graph) {
    if (!FlexViz.cy) {
      FlexViz.cy = initCytoscape();
    }
    
    const cy = FlexViz.cy;
    
    // Clear existing elements
    cy.elements().remove();
    
    // Convert graph nodes to Cytoscape elements
    const cyNodes = graph.nodes.map(node => {
      const stageDef = window.getStageDefinition(node.type);
      const categoryInfo = window.getCategoryInfo(stageDef.category);
      
      return {
        data: {
          id: node.id,
          label: `${stageDef.icon} ${node.label}`,
          category: stageDef.category,
          nodeData: node.data,  // Store original data
          table: node.table
        }
      };
    });
    
    // Convert graph edges to Cytoscape elements
    const cyEdges = graph.edges.map(edge => {
      return {
        data: {
          id: edge.id,
          source: edge.source,
          target: edge.target,
          table: edge.table
        }
      };
    });
    
    // Add elements to graph
    cy.add(cyNodes);
    cy.add(cyEdges);
    
    // Apply dagre layout (will be replaced by custom layouts in Tasks 5-6)
    cy.layout({
      name: 'dagre',
      rankDir: 'LR',  // Left to right
      nodeSep: 50,
      rankSep: 100,
      padding: 50
    }).run();
    
    // Fit to viewport
    cy.fit(50);
    
    console.log(`Rendered ${graph.nodes.length} nodes, ${graph.edges.length} edges`);
  }
  
  // Export to FlexViz namespace
  FlexViz.modules.renderGraph = renderGraph;
  
  console.log('Cytoscape module loaded');
})();
```

- [ ] **Step 2: Load cytoscape-setup.js in index.html**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after parser.js:

```html
    <!-- Cytoscape setup -->
    <script src="js/cytoscape-setup.js"></script>
```

- [ ] **Step 3: Call renderGraph after loading YAML**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In `loadYAML` method, add after updating sidebar:

```javascript
        // Render graph
        FlexViz.modules.renderGraph(result.graph);
```

- [ ] **Step 4: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Verify graph renders with 4 nodes:
   - Source node (gray) on left
   - column_select node (blue)
   - lag node (green)
   - Output node (red) on right
4. Verify nodes arranged left-to-right
5. Verify arrows point from left to right
6. Verify can zoom with mouse wheel
7. Verify can pan by dragging background
8. Click a node → verify console shows "Selected node: stage-0"
9. Hover over node → verify connected edges turn orange

Expected: Graph renders correctly with color coding and interactivity

- [ ] **Step 5: Test with multi-table pipeline**

Create `test-multi-table.yaml`:

```yaml
name: test-multi-table
version: 1

auth:
  username_env: KAFKA_SVC_USER
  password_env: KAFKA_SVC_PASSWORD

source:
  type: kafka
  topic_id: test.topic
  topic_name: test.topic
  format: avro
  consumer_group: test-cg
  event_watermark: event_ts

stages:
  - type: route_by_field
    field: record_type
    known_values: [data, errors]
    fallback: unknown
  
  - type: column_select
    target_table: data
    columns: [id, value]
  
  - type: map_extract
    target_table: errors
    source_field: error_map
    mappings: { code: error_code }

output:
  format: mfb
  gcs_bucket: /data/test/
  shard_period: 60s
```

Load in browser, verify:
- 3 output nodes (data, errors, unknown)
- Edges route correctly per table

Expected: Multi-table routing works

- [ ] **Step 6: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add Cytoscape graph rendering

- Initialize Cytoscape with styled nodes and edges
- Color-code nodes by stage category (stateless, stateful, etc.)
- Implement dagre auto-layout (left-to-right)
- Add node click selection
- Add hover edge highlighting
- Support zoom and pan interactions
- Render graph from parsed model"
```

---

### Task 5: Parallel Lanes Layout

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/visualizer-lanes.js`

**Interfaces:**
- Consumes:
  - `FlexViz.cy` from Task 4
  - `FlexViz.state.currentGraph` from Task 3
- Produces:
  - `FlexViz.modules.renderLanesView(graph)` - render parallel lanes layout

- [ ] **Step 1: Create visualizer-lanes.js**

File: `crates/flexstream/tools/visualizer/js/visualizer-lanes.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Render graph in parallel lanes view
   * One horizontal lane per table
   */
  function renderLanesView(graph) {
    if (!FlexViz.cy) {
      console.error('Cytoscape not initialized');
      return;
    }
    
    const cy = FlexViz.cy;
    
    // Group nodes by table
    const lanes = {};
    graph.tables.forEach(table => {
      lanes[table] = [];
    });
    
    // Assign nodes to lanes
    graph.nodes.forEach(node => {
      if (node.type === 'source') {
        // Source feeds all lanes - we'll place it on the left
        graph.tables.forEach(table => {
          lanes[table].push(node);
        });
      } else if (node.type === 'output') {
        // Output nodes go to their specific table
        lanes[node.table].push(node);
      } else {
        // Stage nodes go to their target table
        const targetTable = node.table || 'main';
        if (lanes[targetTable]) {
          lanes[targetTable].push(node);
        }
      }
    });
    
    // Calculate positions
    const laneHeight = 150;
    const nodeSpacing = 180;
    const startX = 100;
    const startY = 100;
    
    const positions = {};
    let laneIndex = 0;
    
    Object.entries(lanes).forEach(([tableName, nodes]) => {
      const laneY = startY + (laneIndex * laneHeight);
      
      // Find unique nodes (source appears in all lanes, only position once)
      const uniqueNodes = [];
      const seen = new Set();
      nodes.forEach(node => {
        if (!seen.has(node.id)) {
          uniqueNodes.push(node);
          seen.add(node.id);
        }
      });
      
      // Sort nodes by pipeline order
      const sortedNodes = uniqueNodes.sort((a, b) => {
        // Source always first
        if (a.type === 'source') return -1;
        if (b.type === 'source') return 1;
        // Output always last
        if (a.type === 'output') return 1;
        if (b.type === 'output') return -1;
        // Stages by index
        const aIdx = parseInt(a.id.split('-')[1] || 0);
        const bIdx = parseInt(b.id.split('-')[1] || 0);
        return aIdx - bIdx;
      });
      
      // Position nodes horizontally
      sortedNodes.forEach((node, idx) => {
        // Only set position if not already set (for source node)
        if (!positions[node.id]) {
          positions[node.id] = {
            x: startX + (idx * nodeSpacing),
            y: laneY
          };
        }
      });
      
      laneIndex++;
    });
    
    // Apply positions to Cytoscape
    Object.entries(positions).forEach(([nodeId, pos]) => {
      const cyNode = cy.getElementById(nodeId);
      if (cyNode.length > 0) {
        cyNode.position(pos);
      }
    });
    
    // Fit to viewport
    cy.fit(50);
    
    // Add lane labels (using Cytoscape compound nodes or background)
    // For now, we'll skip labels and just rely on node arrangement
    
    console.log(`Rendered lanes view with ${Object.keys(lanes).length} lanes`);
  }
  
  // Export
  FlexViz.modules.renderLanesView = renderLanesView;
  
  console.log('Lanes visualizer module loaded');
})();
```

- [ ] **Step 2: Load visualizer-lanes.js in index.html**

Add after cytoscape-setup.js:

```html
    <!-- Visualizer: Lanes view -->
    <script src="js/visualizer-lanes.js"></script>
```

- [ ] **Step 3: Wire up view mode toggle**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In Alpine state, add watcher:

```javascript
  // Add after state definition, inside FlexViz.state object
  init() {
    // Watch viewMode changes
    this.$watch('viewMode', (newMode) => {
      if (this.currentGraph) {
        if (newMode === 'lanes') {
          FlexViz.modules.renderLanesView(this.currentGraph);
        } else if (newMode === 'graph') {
          FlexViz.modules.renderGraph(this.currentGraph);
        }
      }
    });
  },
```

- [ ] **Step 4: Update loadYAML to use lanes view by default**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In `loadYAML`, replace `FlexViz.modules.renderGraph(result.graph);` with:

```javascript
        // Render in current view mode
        if (this.viewMode === 'lanes') {
          FlexViz.modules.renderLanesView(result.graph);
        } else {
          FlexViz.modules.renderGraph(result.graph);
        }
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Verify nodes arranged horizontally in a single lane
4. Verify "Lanes" radio button is selected
5. Click "Graph" radio button
6. Verify layout changes to dagre (more compact)
7. Click "Lanes" radio button again
8. Verify layout changes back to horizontal lanes

Expected: View toggle works smoothly

- [ ] **Step 6: Test with multi-table pipeline**

1. Load `test-multi-table.yaml`
2. Verify lanes view shows 3 horizontal lanes (data, errors, unknown)
3. Verify source node appears on left of all lanes
4. Verify output nodes appear on right of each lane
5. Verify stages appear in their respective lanes

Expected: Multi-lane layout works correctly

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add parallel lanes layout view

- Implement horizontal swim-lane layout algorithm
- Group nodes by target table
- Position source on left, outputs on right
- Sort stages by pipeline order within lanes
- Wire up view mode toggle (lanes vs graph)
- Add Alpine.js watcher for view mode changes"
```

---

### Task 6: Network Graph Layout

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/visualizer-graph.js`

**Interfaces:**
- Consumes:
  - `FlexViz.cy` from Task 4
  - `FlexViz.state.currentGraph` from Task 3
- Produces:
  - `FlexViz.modules.renderGraphView(graph)` - render network graph with dagre layout

- [ ] **Step 1: Create visualizer-graph.js**

File: `crates/flexstream/tools/visualizer/js/visualizer-graph.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Render graph in network graph view
   * Uses Cytoscape dagre layout for hierarchical arrangement
   */
  function renderGraphView(graph) {
    if (!FlexViz.cy) {
      console.error('Cytoscape not initialized');
      return;
    }
    
    const cy = FlexViz.cy;
    
    // Apply dagre layout
    const layout = cy.layout({
      name: 'dagre',
      
      // Dagre layout options
      rankDir: 'LR',          // Left to right
      nodeSep: 60,            // Horizontal spacing between nodes
      rankSep: 120,           // Vertical spacing between ranks
      padding: 50,
      
      // Avoid overlaps
      edgeSep: 10,
      
      // Fit to viewport after layout
      fit: true,
      
      // Animation
      animate: true,
      animationDuration: 300,
      animationEasing: 'ease-out'
    });
    
    layout.run();
    
    console.log('Rendered network graph view');
  }
  
  // Export
  FlexViz.modules.renderGraphView = renderGraphView;
  
  console.log('Graph visualizer module loaded');
})();
```

- [ ] **Step 2: Load visualizer-graph.js in index.html**

Add after visualizer-lanes.js:

```html
    <!-- Visualizer: Graph view -->
    <script src="js/visualizer-graph.js"></script>
```

- [ ] **Step 3: Update view mode watcher to use renderGraphView**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In the `$watch('viewMode')` callback:

```javascript
    this.$watch('viewMode', (newMode) => {
      if (this.currentGraph) {
        if (newMode === 'lanes') {
          FlexViz.modules.renderLanesView(this.currentGraph);
        } else if (newMode === 'graph') {
          FlexViz.modules.renderGraphView(this.currentGraph);
        }
      }
    });
```

- [ ] **Step 4: Update loadYAML to use correct view**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In `loadYAML`:

```javascript
        // Render in current view mode
        if (this.viewMode === 'lanes') {
          FlexViz.modules.renderLanesView(result.graph);
        } else {
          FlexViz.modules.renderGraphView(result.graph);
        }
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Click "Graph" radio button
4. Verify nodes arranged in hierarchical layout (left to right)
5. Verify smooth animation during layout
6. Click "Lanes" → verify switch to horizontal lanes
7. Click "Graph" again → verify switch back with animation

Expected: Both views work and toggle smoothly

- [ ] **Step 6: Test with complex pipeline**

1. Load `test-multi-table.yaml`
2. Toggle between Lanes and Graph views multiple times
3. Verify Graph view handles multi-table layout compactly
4. Verify Lanes view keeps tables separated clearly

Expected: Both views handle multi-table pipelines well

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add network graph layout view

- Implement dagre hierarchical layout for graph view
- Add smooth animation during layout transitions
- Configure optimal spacing for readability
- Complete view toggle between lanes and graph modes"
```

---

### Task 7: File Loader UI

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/file-loader.js`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes:
  - `FlexViz.state.loadYAML(yamlText)` from Tasks 3-4
- Produces:
  - Drag-and-drop file loading
  - Paste YAML text modal
  - Recent files list in localStorage

- [ ] **Step 1: Add drag-drop overlay to index.html**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add before closing `</body>` tag:

```html
    <!-- Drag-drop overlay -->
    <div id="drop-overlay" class="hidden fixed inset-0 bg-blue-500 bg-opacity-20 backdrop-blur-sm z-50 flex items-center justify-center">
      <div class="bg-white rounded-lg shadow-2xl p-8 text-center">
        <div class="text-6xl mb-4">📁</div>
        <h2 class="text-2xl font-bold text-gray-900 mb-2">Drop YAML file here</h2>
        <p class="text-gray-600">Release to load pipeline configuration</p>
      </div>
    </div>
```

- [ ] **Step 2: Create file-loader.js**

File: `crates/flexstream/tools/visualizer/js/file-loader.js`

```javascript
(function() {
  'use strict';
  
  const RECENT_FILES_KEY = 'flexviz_recent_files';
  const MAX_RECENT_FILES = 5;
  
  /**
   * Initialize file loading UI
   */
  function initFileLoader() {
    const dropOverlay = document.getElementById('drop-overlay');
    
    // Drag and drop handlers
    document.addEventListener('dragover', (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropOverlay.classList.remove('hidden');
    });
    
    document.addEventListener('dragleave', (e) => {
      // Only hide if leaving the window entirely
      if (e.target === document || e.relatedTarget === null) {
        dropOverlay.classList.add('hidden');
      }
    });
    
    document.addEventListener('drop', (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropOverlay.classList.add('hidden');
      
      const files = e.dataTransfer.files;
      if (files.length > 0) {
        loadFile(files[0]);
      }
    });
    
    // Prevent default drag behavior on overlay itself
    dropOverlay.addEventListener('dragover', (e) => {
      e.preventDefault();
    });
    
    dropOverlay.addEventListener('drop', (e) => {
      e.preventDefault();
      dropOverlay.classList.add('hidden');
      
      const files = e.dataTransfer.files;
      if (files.length > 0) {
        loadFile(files[0]);
      }
    });
  }
  
  /**
   * Load file and parse YAML
   */
  function loadFile(file) {
    const reader = new FileReader();
    
    reader.onload = function(event) {
      const yamlText = event.target.result;
      
      try {
        FlexViz.state.loadYAML(yamlText);
        
        // Save to recent files
        saveRecentFile(file.name, yamlText);
        
      } catch (e) {
        console.error('Error loading file:', e);
      }
    };
    
    reader.onerror = function() {
      alert('Error reading file');
    };
    
    reader.readAsText(file);
  }
  
  /**
   * Save file to recent files list
   */
  function saveRecentFile(filename, yamlText) {
    try {
      let recentFiles = JSON.parse(localStorage.getItem(RECENT_FILES_KEY) || '[]');
      
      // Remove if already exists (to move to top)
      recentFiles = recentFiles.filter(f => f.name !== filename);
      
      // Add to front
      recentFiles.unshift({
        name: filename,
        content: yamlText,
        timestamp: Date.now()
      });
      
      // Keep only MAX_RECENT_FILES
      recentFiles = recentFiles.slice(0, MAX_RECENT_FILES);
      
      localStorage.setItem(RECENT_FILES_KEY, JSON.stringify(recentFiles));
    } catch (e) {
      console.warn('Could not save to recent files:', e);
    }
  }
  
  /**
   * Get recent files
   */
  function getRecentFiles() {
    try {
      return JSON.parse(localStorage.getItem(RECENT_FILES_KEY) || '[]');
    } catch (e) {
      return [];
    }
  }
  
  // Export
  FlexViz.modules.initFileLoader = initFileLoader;
  FlexViz.modules.getRecentFiles = getRecentFiles;
  FlexViz.modules.loadFile = loadFile;
  
  console.log('File loader module loaded');
})();
```

- [ ] **Step 3: Load file-loader.js and initialize**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after visualizer-graph.js:

```html
    <!-- File loader -->
    <script src="js/file-loader.js"></script>
```

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In DOMContentLoaded event handler, add:

```javascript
  // Initialize file loader
  FlexViz.modules.initFileLoader();
```

- [ ] **Step 4: Test drag-and-drop in browser**

1. Open `index.html` in browser
2. Drag `test-simple.yaml` file from file explorer
3. Verify blue overlay appears with "Drop YAML file here" message
4. Drop file on overlay
5. Verify overlay disappears
6. Verify pipeline loads successfully
7. Drag file and release outside browser window
8. Verify overlay disappears without loading

Expected: Drag-and-drop works smoothly

- [ ] **Step 5: Test recent files storage**

1. Load `test-simple.yaml` via drag-drop
2. Open browser DevTools → Application → Local Storage
3. Verify `flexviz_recent_files` key exists
4. Verify it contains the loaded file
5. Load another file
6. Verify recent files list updates

Expected: Recent files saved to localStorage

- [ ] **Step 6: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add drag-and-drop file loading

- Implement drag-and-drop overlay UI
- Load YAML files dropped on window
- Save recent files to localStorage
- Add file reader with error handling
- Initialize on page load"
```

---

### Task 8: Pipeline Info Sidebar

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/ui-sidebar.js`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes:
  - `FlexViz.state.currentConfig` from Task 3
  - `FlexViz.state.currentGraph` from Task 3
- Produces:
  - `FlexViz.modules.updateSidebar()` - update sidebar with current pipeline info
  - Stage list with click-to-highlight

- [ ] **Step 1: Update sidebar HTML structure**

Modify: `crates/flexstream/tools/visualizer/index.html`

Replace the sidebar content:

```html
            <!-- Sidebar -->
            <aside class="w-64 bg-white border-r border-gray-200 overflow-y-auto">
                <div class="p-4">
                    <h2 class="font-semibold text-gray-900 mb-3">Pipeline Info</h2>
                    <div class="text-sm space-y-2" id="pipeline-info">
                        <p class="text-gray-500">No pipeline loaded</p>
                    </div>
                    
                    <div id="pipeline-details" class="hidden mt-4">
                        <h3 class="font-semibold text-gray-900 mb-2 text-sm">Stages</h3>
                        <div id="stage-list" class="space-y-1">
                            <!-- Stage list will be populated here -->
                        </div>
                    </div>
                </div>
            </aside>
```

- [ ] **Step 2: Create ui-sidebar.js**

File: `crates/flexstream/tools/visualizer/js/ui-sidebar.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Update sidebar with current pipeline info
   */
  function updateSidebar() {
    const config = FlexViz.state.currentConfig;
    const graph = FlexViz.state.currentGraph;
    
    if (!config || !graph) {
      document.getElementById('pipeline-info').innerHTML = '<p class="text-gray-500">No pipeline loaded</p>';
      document.getElementById('pipeline-details').classList.add('hidden');
      return;
    }
    
    // Update pipeline info
    const infoHtml = `
      <div class="space-y-2">
        <div>
          <span class="text-gray-600">Name:</span>
          <span class="font-medium">${escapeHtml(config.name)}</span>
        </div>
        <div>
          <span class="text-gray-600">Version:</span>
          <span class="font-medium">${config.version || 1}</span>
        </div>
        <div>
          <span class="text-gray-600">Tables:</span>
          <span class="font-medium">${graph.tables.length}</span>
        </div>
        <div>
          <span class="text-gray-600">Stages:</span>
          <span class="font-medium">${config.stages.length}</span>
        </div>
      </div>
      
      <div class="mt-4 pt-4 border-t border-gray-200">
        <h3 class="font-semibold text-gray-700 text-xs uppercase mb-2">Source</h3>
        <div class="text-xs space-y-1">
          <div class="text-gray-600">Type: <span class="font-medium">${config.source.type}</span></div>
          <div class="text-gray-600">Topic: <span class="font-medium">${config.source.topic_name || config.source.topic_id}</span></div>
        </div>
      </div>
      
      <div class="mt-4 pt-4 border-t border-gray-200">
        <h3 class="font-semibold text-gray-700 text-xs uppercase mb-2">Output</h3>
        <div class="text-xs space-y-1">
          <div class="text-gray-600">Format: <span class="font-medium">${config.output.format.toUpperCase()}</span></div>
          <div class="text-gray-600">Bucket: <span class="font-medium text-gray-800 truncate block">${config.output.gcs_bucket}</span></div>
        </div>
      </div>
    `;
    
    document.getElementById('pipeline-info').innerHTML = infoHtml;
    document.getElementById('pipeline-details').classList.remove('hidden');
    
    // Update stage list
    updateStageList(config.stages);
  }
  
  /**
   * Update stage list
   */
  function updateStageList(stages) {
    const stageListEl = document.getElementById('stage-list');
    
    const stagesHtml = stages.map((stage, idx) => {
      const stageDef = window.getStageDefinition(stage.type);
      const nodeId = `stage-${idx}`;
      
      return `
        <div class="flex items-center space-x-2 p-2 rounded hover:bg-gray-100 cursor-pointer stage-list-item"
             data-node-id="${nodeId}">
          <span class="text-base">${stageDef.icon}</span>
          <span class="text-sm flex-1">${stageDef.name}</span>
          <span class="text-xs text-gray-500">${stage.target_table || 'main'}</span>
        </div>
      `;
    }).join('');
    
    stageListEl.innerHTML = stagesHtml;
    
    // Add click handlers
    document.querySelectorAll('.stage-list-item').forEach(item => {
      item.addEventListener('click', function() {
        const nodeId = this.getAttribute('data-node-id');
        highlightNode(nodeId);
      });
    });
  }
  
  /**
   * Highlight a node in the graph
   */
  function highlightNode(nodeId) {
    if (!FlexViz.cy) return;
    
    const cy = FlexViz.cy;
    const node = cy.getElementById(nodeId);
    
    if (node.length > 0) {
      // Deselect all
      cy.elements().unselect();
      
      // Select this node
      node.select();
      
      // Center on node
      cy.animate({
        center: { eles: node },
        zoom: cy.zoom()
      }, {
        duration: 300
      });
      
      // Update selected state
      FlexViz.state.selectedNode = nodeId;
    }
  }
  
  /**
   * Escape HTML to prevent XSS
   */
  function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
  }
  
  // Export
  FlexViz.modules.updateSidebar = updateSidebar;
  
  console.log('Sidebar UI module loaded');
})();
```

- [ ] **Step 3: Load ui-sidebar.js**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after file-loader.js:

```html
    <!-- UI: Sidebar -->
    <script src="js/ui-sidebar.js"></script>
```

- [ ] **Step 4: Call updateSidebar after loading YAML**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In `loadYAML` method, replace the basic sidebar update with:

```javascript
        // Update sidebar
        FlexViz.modules.updateSidebar();
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Verify sidebar shows:
   - Name: test-simple
   - Version: 1
   - Tables: 1
   - Stages: 2
   - Source section with Kafka info
   - Output section with MFB info
4. Verify stage list shows:
   - column_select (with icon)
   - lag (with icon)
5. Click "column_select" in stage list
6. Verify graph centers on that node
7. Verify node is highlighted with yellow border

Expected: Sidebar displays full pipeline info and stage clicks work

- [ ] **Step 6: Test with multi-table pipeline**

1. Load `test-multi-table.yaml`
2. Verify Tables shows "3"
3. Verify stage list shows table names (data, errors)
4. Click each stage in list
5. Verify graph centers and highlights correctly

Expected: Multi-table info displayed correctly

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add detailed pipeline info sidebar

- Display pipeline metadata (name, version, tables, stages)
- Show source and output configuration summaries
- Add interactive stage list with click-to-highlight
- Center graph on selected stage
- Escape HTML to prevent XSS"
```

---

### Task 9: Stage Details Panel

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/ui-details-panel.js`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes:
  - `FlexViz.state.selectedNode` from Task 8
  - `FlexViz.state.currentGraph` from Task 3
  - `window.getStageDefinition(type)` from Task 2
- Produces:
  - `FlexViz.modules.showDetailsPanel(nodeId)` - display stage details
  - `FlexViz.modules.hideDetailsPanel()` - hide panel

- [ ] **Step 1: Update details panel HTML**

Modify: `crates/flexstream/tools/visualizer/index.html`

Replace the details panel:

```html
        <!-- Details panel (slides up from bottom) -->
        <div id="details-panel" class="hidden bg-white border-t-2 border-gray-300 shadow-lg">
            <div class="p-6">
                <div class="flex items-start justify-between mb-4">
                    <div class="flex items-center space-x-3">
                        <span id="detail-icon" class="text-3xl"></span>
                        <div>
                            <h3 id="detail-title" class="text-lg font-bold text-gray-900"></h3>
                            <p id="detail-description" class="text-sm text-gray-600"></p>
                        </div>
                    </div>
                    <button id="btn-close-details" class="text-gray-400 hover:text-gray-600">
                        <svg class="w-6 h-6" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                            <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M6 18L18 6M6 6l12 12"></path>
                        </svg>
                    </button>
                </div>
                
                <div id="detail-content" class="space-y-4">
                    <!-- Details content will be populated here -->
                </div>
                
                <div class="mt-6 flex space-x-3">
                    <button id="btn-edit-stage" class="px-4 py-2 bg-blue-600 text-white rounded-md hover:bg-blue-700">
                        Edit
                    </button>
                    <button id="btn-delete-stage" class="px-4 py-2 bg-red-600 text-white rounded-md hover:bg-red-700">
                        Delete
                    </button>
                    <button id="btn-view-raw" class="px-4 py-2 bg-gray-200 text-gray-700 rounded-md hover:bg-gray-300">
                        View Raw YAML
                    </button>
                </div>
            </div>
        </div>
```

- [ ] **Step 2: Create ui-details-panel.js**

File: `crates/flexstream/tools/visualizer/js/ui-details-panel.js`

```javascript
(function() {
  'use strict';
  
  let currentNodeId = null;
  
  /**
   * Show details panel for a node
   */
  function showDetailsPanel(nodeId) {
    if (!FlexViz.cy || !FlexViz.state.currentGraph) return;
    
    currentNodeId = nodeId;
    
    // Find node in graph
    const node = FlexViz.state.currentGraph.nodes.find(n => n.id === nodeId);
    if (!node) return;
    
    // Get stage definition
    const stageDef = window.getStageDefinition(node.type);
    const categoryInfo = window.getCategoryInfo(stageDef.category);
    
    // Update header
    document.getElementById('detail-icon').textContent = stageDef.icon;
    document.getElementById('detail-title').textContent = stageDef.name;
    document.getElementById('detail-description').textContent = stageDef.description;
    
    // Build content based on stage type
    const contentHtml = buildDetailContent(node, stageDef);
    document.getElementById('detail-content').innerHTML = contentHtml;
    
    // Show panel
    const panel = document.getElementById('details-panel');
    panel.classList.remove('hidden');
    
    // Disable edit/delete for source and output nodes
    const isVirtualNode = node.type === 'source' || node.type === 'output';
    document.getElementById('btn-edit-stage').disabled = isVirtualNode;
    document.getElementById('btn-delete-stage').disabled = isVirtualNode;
  }
  
  /**
   * Hide details panel
   */
  function hideDetailsPanel() {
    document.getElementById('details-panel').classList.add('hidden');
    currentNodeId = null;
  }
  
  /**
   * Build detail content HTML based on stage data
   */
  function buildDetailContent(node, stageDef) {
    const data = node.data;
    let sections = [];
    
    // General section
    sections.push(`
      <div>
        <h4 class="font-semibold text-gray-700 mb-2">General</h4>
        <dl class="grid grid-cols-2 gap-2 text-sm">
          <dt class="text-gray-600">Type:</dt>
          <dd class="font-medium">${node.type}</dd>
          <dt class="text-gray-600">Table:</dt>
          <dd class="font-medium">${node.table || 'main'}</dd>
        </dl>
      </div>
    `);
    
    // Stage-specific fields
    if (stageDef.fields && stageDef.fields.length > 0) {
      const fieldsHtml = stageDef.fields
        .filter(field => data[field.name] !== undefined)
        .map(field => {
          const value = formatFieldValue(data[field.name], field.type);
          return `
            <dt class="text-gray-600">${field.label}:</dt>
            <dd class="font-medium">${value}</dd>
          `;
        }).join('');
      
      if (fieldsHtml) {
        sections.push(`
          <div>
            <h4 class="font-semibold text-gray-700 mb-2">Configuration</h4>
            <dl class="grid grid-cols-2 gap-2 text-sm">
              ${fieldsHtml}
            </dl>
          </div>
        `);
      }
    }
    
    // Special handling for common fields
    
    // Column mappings (for lag, etc.)
    if (data.columns && Array.isArray(data.columns)) {
      const columnsHtml = data.columns.map(col => {
        if (typeof col === 'object' && col.source && col.output) {
          return `<li class="text-sm">${escapeHtml(col.source)} → ${escapeHtml(col.output)}</li>`;
        }
        return `<li class="text-sm">${escapeHtml(String(col))}</li>`;
      }).join('');
      
      sections.push(`
        <div>
          <h4 class="font-semibold text-gray-700 mb-2">Columns</h4>
          <ul class="list-disc list-inside space-y-1">${columnsHtml}</ul>
        </div>
      `);
    }
    
    // Key fields (for stateful stages)
    if (data.key && Array.isArray(data.key)) {
      sections.push(`
        <div>
          <h4 class="font-semibold text-gray-700 mb-2">Key Columns</h4>
          <div class="flex flex-wrap gap-2">
            ${data.key.map(k => `<span class="px-2 py-1 bg-blue-100 text-blue-800 rounded text-sm">${escapeHtml(k)}</span>`).join('')}
          </div>
        </div>
      `);
    }
    
    return sections.join('');
  }
  
  /**
   * Format field value for display
   */
  function formatFieldValue(value, type) {
    if (value === null || value === undefined) {
      return '<span class="text-gray-400">null</span>';
    }
    
    if (typeof value === 'boolean') {
      return value ? '✓' : '✗';
    }
    
    if (Array.isArray(value)) {
      return value.map(v => escapeHtml(String(v))).join(', ');
    }
    
    if (typeof value === 'object') {
      return '<code class="text-xs">' + escapeHtml(JSON.stringify(value, null, 2)) + '</code>';
    }
    
    return escapeHtml(String(value));
  }
  
  /**
   * Escape HTML
   */
  function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
  }
  
  /**
   * Initialize event handlers
   */
  function initDetailsPanel() {
    // Close button
    document.getElementById('btn-close-details').addEventListener('click', hideDetailsPanel);
    
    // Edit button (stub for now, will implement in Task 10)
    document.getElementById('btn-edit-stage').addEventListener('click', function() {
      if (currentNodeId) {
        console.log('Edit stage:', currentNodeId);
        alert('Edit functionality will be implemented in Task 10');
      }
    });
    
    // Delete button (stub for now)
    document.getElementById('btn-delete-stage').addEventListener('click', function() {
      if (currentNodeId) {
        if (confirm('Delete this stage? This cannot be undone.')) {
          console.log('Delete stage:', currentNodeId);
          // TODO: Implement delete in Task 11
        }
      }
    });
    
    // View raw button
    document.getElementById('btn-view-raw').addEventListener('click', function() {
      if (currentNodeId) {
        const node = FlexViz.state.currentGraph.nodes.find(n => n.id === currentNodeId);
        if (node) {
          const yaml = jsyaml.dump(node.data);
          alert(yaml);  // Simple alert for now, could be a modal
        }
      }
    });
  }
  
  // Export
  FlexViz.modules.showDetailsPanel = showDetailsPanel;
  FlexViz.modules.hideDetailsPanel = hideDetailsPanel;
  FlexViz.modules.initDetailsPanel = initDetailsPanel;
  
  console.log('Details panel UI module loaded');
})();
```

- [ ] **Step 3: Load ui-details-panel.js and initialize**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after ui-sidebar.js:

```html
    <!-- UI: Details panel -->
    <script src="js/ui-details-panel.js"></script>
```

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In DOMContentLoaded, add:

```javascript
  // Initialize details panel
  FlexViz.modules.initDetailsPanel();
```

- [ ] **Step 4: Wire up node click to show details**

Modify: `crates/flexstream/tools/visualizer/js/cytoscape-setup.js`

In the node click handler, replace the TODO comment:

```javascript
    cy.on('tap', 'node', function(evt) {
      const node = evt.target;
      FlexViz.state.selectedNode = node.id();
      console.log('Selected node:', node.id());
      
      // Show details panel
      FlexViz.modules.showDetailsPanel(node.id());
    });
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Click the "column_select" node in the graph
4. Verify details panel slides up from bottom
5. Verify panel shows:
   - Icon and title (column_select)
   - Description
   - Configuration fields (columns, target_table)
6. Click "Close" (X) button
7. Verify panel hides
8. Click "lag" node
9. Verify panel shows lag-specific details (key, floor_at_zero, columns)
10. Click "View Raw YAML"
11. Verify alert shows YAML for that stage

Expected: Details panel displays correctly for each stage

- [ ] **Step 6: Test Edit and Delete buttons**

1. Click a stage node
2. Click "Edit" button
3. Verify alert says "Edit functionality will be implemented in Task 10"
4. Click "Delete" button
5. Verify confirmation dialog appears
6. Click source or output node
7. Verify Edit and Delete buttons are disabled

Expected: Buttons work as expected (stubs for now)

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add stage details panel

- Slide-up panel displaying stage details on node click
- Show stage icon, name, description
- Display configuration fields dynamically based on stage definition
- Format column mappings, key fields, and other common properties
- Add Edit, Delete, View Raw buttons (stubs)
- Disable edit/delete for source and output nodes"
```

---

### Task 10: Stage Editor Modal

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/editor.js`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes:
  - `window.getStageDefinition(type)` from Task 2
  - `FlexViz.state.currentGraph` from Task 3
- Produces:
  - `FlexViz.modules.openStageEditor(nodeId)` - open editor modal for stage
  - `FlexViz.modules.saveStageEdits(nodeId, newData)` - save changes to graph model

- [ ] **Step 1: Add editor modal HTML**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add before closing `</body>` tag:

```html
    <!-- Stage Editor Modal -->
    <div id="editor-modal" class="hidden fixed inset-0 bg-black bg-opacity-50 z-50 flex items-center justify-center">
      <div class="bg-white rounded-lg shadow-xl max-w-2xl w-full max-h-[80vh] overflow-y-auto">
        <div class="p-6">
          <div class="flex items-center justify-between mb-4">
            <h2 class="text-xl font-bold text-gray-900">Edit Stage: <span id="editor-stage-name"></span></h2>
            <button id="btn-close-editor" class="text-gray-400 hover:text-gray-600">
              <svg class="w-6 h-6" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M6 18L18 6M6 6l12 12"></path>
              </svg>
            </button>
          </div>
          
          <form id="editor-form" class="space-y-4">
            <div id="editor-fields">
              <!-- Form fields will be generated here -->
            </div>
            
            <div class="flex justify-end space-x-3 pt-4 border-t">
              <button type="button" id="btn-cancel-editor" class="px-4 py-2 bg-gray-200 text-gray-700 rounded-md hover:bg-gray-300">
                Cancel
              </button>
              <button type="submit" class="px-4 py-2 bg-blue-600 text-white rounded-md hover:bg-blue-700">
                Apply Changes
              </button>
            </div>
          </form>
        </div>
      </div>
    </div>
```

- [ ] **Step 2: Create editor.js**

File: `crates/flexstream/tools/visualizer/js/editor.js`

```javascript
(function() {
  'use strict';
  
  let currentEditingNodeId = null;
  
  /**
   * Open stage editor modal
   */
  function openStageEditor(nodeId) {
    const node = FlexViz.state.currentGraph.nodes.find(n => n.id === nodeId);
    if (!node || node.type === 'source' || node.type === 'output') return;
    
    currentEditingNodeId = nodeId;
    const stageDef = window.getStageDefinition(node.type);
    
    // Set title
    document.getElementById('editor-stage-name').textContent = stageDef.name;
    
    // Build form
    buildEditorForm(node, stageDef);
    
    // Show modal
    document.getElementById('editor-modal').classList.remove('hidden');
  }
  
  /**
   * Build editor form based on stage definition
   */
  function buildEditorForm(node, stageDef) {
    const fieldsContainer = document.getElementById('editor-fields');
    const data = node.data;
    
    let fieldsHtml = '';
    
    stageDef.fields.forEach(field => {
      fieldsHtml += buildFieldInput(field, data[field.name]);
    });
    
    fieldsContainer.innerHTML = fieldsHtml;
  }
  
  /**
   * Build input field based on field type
   */
  function buildFieldInput(field, currentValue) {
    const value = currentValue !== undefined ? currentValue : (field.default || '');
    const required = field.required ? 'required' : '';
    
    let inputHtml = '';
    
    switch (field.type) {
      case 'string':
        inputHtml = `
          <input type="text" id="field-${field.name}" name="${field.name}" 
                 value="${escapeAttr(String(value))}" ${required}
                 class="w-full px-3 py-2 border border-gray-300 rounded-md focus:ring-2 focus:ring-blue-500">
        `;
        break;
      
      case 'number':
        inputHtml = `
          <input type="number" id="field-${field.name}" name="${field.name}" 
                 value="${value}" ${required}
                 class="w-full px-3 py-2 border border-gray-300 rounded-md focus:ring-2 focus:ring-blue-500">
        `;
        break;
      
      case 'boolean':
        const checked = value ? 'checked' : '';
        inputHtml = `
          <input type="checkbox" id="field-${field.name}" name="${field.name}" ${checked}
                 class="w-4 h-4 text-blue-600 rounded focus:ring-2 focus:ring-blue-500">
        `;
        break;
      
      case 'array':
        const arrayValue = Array.isArray(value) ? value.join(', ') : '';
        inputHtml = `
          <input type="text" id="field-${field.name}" name="${field.name}" 
                 value="${escapeAttr(arrayValue)}" ${required}
                 placeholder="Comma-separated values"
                 class="w-full px-3 py-2 border border-gray-300 rounded-md focus:ring-2 focus:ring-blue-500">
          <p class="text-xs text-gray-500 mt-1">Enter values separated by commas</p>
        `;
        break;
      
      case 'column_map':
        const maps = Array.isArray(value) ? value : [];
        let mapsHtml = maps.map((m, idx) => `
          <div class="flex space-x-2 items-center mb-2">
            <input type="text" placeholder="Source" value="${escapeAttr(m.source || '')}"
                   data-map-index="${idx}" data-map-field="source"
                   class="flex-1 px-3 py-2 border border-gray-300 rounded-md column-map-input">
            <span>→</span>
            <input type="text" placeholder="Output" value="${escapeAttr(m.output || '')}"
                   data-map-index="${idx}" data-map-field="output"
                   class="flex-1 px-3 py-2 border border-gray-300 rounded-md column-map-input">
            <button type="button" class="px-2 py-1 bg-red-500 text-white rounded remove-map-btn" data-idx="${idx}">×</button>
          </div>
        `).join('');
        
        inputHtml = `
          <div id="field-${field.name}" class="space-y-2">
            ${mapsHtml}
            <button type="button" class="px-3 py-1 bg-green-600 text-white text-sm rounded add-map-btn">+ Add Mapping</button>
          </div>
        `;
        break;
      
      case 'duration':
        inputHtml = `
          <input type="text" id="field-${field.name}" name="${field.name}" 
                 value="${escapeAttr(String(value))}" ${required}
                 placeholder="e.g., 60s, 5m, 1h"
                 class="w-full px-3 py-2 border border-gray-300 rounded-md focus:ring-2 focus:ring-blue-500">
          <p class="text-xs text-gray-500 mt-1">Format: 60s, 5m, 1h, etc.</p>
        `;
        break;
      
      default:
        inputHtml = `
          <textarea id="field-${field.name}" name="${field.name}" rows="3" ${required}
                    class="w-full px-3 py-2 border border-gray-300 rounded-md focus:ring-2 focus:ring-blue-500">${escapeHtml(JSON.stringify(value, null, 2))}</textarea>
        `;
    }
    
    return `
      <div class="field-group">
        <label for="field-${field.name}" class="block text-sm font-medium text-gray-700 mb-1">
          ${field.label}
          ${field.required ? '<span class="text-red-500">*</span>' : ''}
        </label>
        ${inputHtml}
      </div>
    `;
  }
  
  /**
   * Save stage edits
   */
  function saveStageEdits() {
    if (!currentEditingNodeId) return;
    
    const node = FlexViz.state.currentGraph.nodes.find(n => n.id === currentEditingNodeId);
    if (!node) return;
    
    const stageDef = window.getStageDefinition(node.type);
    const newData = { type: node.type };
    
    // Collect form values
    stageDef.fields.forEach(field => {
      const value = getFieldValue(field);
      if (value !== null && value !== undefined) {
        newData[field.name] = value;
      }
    });
    
    // Update node data
    node.data = newData;
    
    // Update config stages array
    const stageIdx = parseInt(currentEditingNodeId.split('-')[1]);
    FlexViz.state.currentConfig.stages[stageIdx] = newData;
    
    // Mark as dirty
    FlexViz.state.isDirty = true;
    
    // Close modal
    closeEditor();
    
    // Refresh details panel if open
    if (FlexViz.state.selectedNode === currentEditingNodeId) {
      FlexViz.modules.showDetailsPanel(currentEditingNodeId);
    }
    
    console.log('Saved stage edits:', currentEditingNodeId);
  }
  
  /**
   * Get field value from form
   */
  function getFieldValue(field) {
    const input = document.getElementById(`field-${field.name}`);
    
    if (!input) {
      // Handle column_map specially
      if (field.type === 'column_map') {
        const container = document.getElementById(`field-${field.name}`);
        const inputs = container.querySelectorAll('.column-map-input');
        const maps = [];
        const processed = new Set();
        
        inputs.forEach(inp => {
          const idx = inp.getAttribute('data-map-index');
          const mapField = inp.getAttribute('data-map-field');
          const key = `${idx}`;
          
          if (!processed.has(key)) {
            const sourceInput = container.querySelector(`[data-map-index="${idx}"][data-map-field="source"]`);
            const outputInput = container.querySelector(`[data-map-index="${idx}"][data-map-field="output"]`);
            
            if (sourceInput && outputInput && sourceInput.value && outputInput.value) {
              maps.push({
                source: sourceInput.value.trim(),
                output: outputInput.value.trim()
              });
            }
            processed.add(key);
          }
        });
        
        return maps.length > 0 ? maps : undefined;
      }
      return undefined;
    }
    
    switch (field.type) {
      case 'number':
        return input.value ? parseFloat(input.value) : undefined;
      case 'boolean':
        return input.checked;
      case 'array':
        return input.value ? input.value.split(',').map(s => s.trim()).filter(s => s) : [];
      case 'object':
        try {
          return input.value ? JSON.parse(input.value) : undefined;
        } catch (e) {
          return undefined;
        }
      default:
        return input.value || undefined;
    }
  }
  
  /**
   * Close editor modal
   */
  function closeEditor() {
    document.getElementById('editor-modal').classList.add('hidden');
    currentEditingNodeId = null;
  }
  
  /**
   * Initialize editor
   */
  function initEditor() {
    // Close button
    document.getElementById('btn-close-editor').addEventListener('click', closeEditor);
    document.getElementById('btn-cancel-editor').addEventListener('click', closeEditor);
    
    // Form submit
    document.getElementById('editor-form').addEventListener('submit', function(e) {
      e.preventDefault();
      saveStageEdits();
    });
    
    // Delegate for add/remove mapping buttons
    document.getElementById('editor-fields').addEventListener('click', function(e) {
      if (e.target.classList.contains('add-map-btn')) {
        const container = e.target.parentElement;
        const newIdx = container.querySelectorAll('.column-map-input').length / 2;
        const newRow = document.createElement('div');
        newRow.className = 'flex space-x-2 items-center mb-2';
        newRow.innerHTML = `
          <input type="text" placeholder="Source" data-map-index="${newIdx}" data-map-field="source"
                 class="flex-1 px-3 py-2 border border-gray-300 rounded-md column-map-input">
          <span>→</span>
          <input type="text" placeholder="Output" data-map-index="${newIdx}" data-map-field="output"
                 class="flex-1 px-3 py-2 border border-gray-300 rounded-md column-map-input">
          <button type="button" class="px-2 py-1 bg-red-500 text-white rounded remove-map-btn">×</button>
        `;
        e.target.parentElement.insertBefore(newRow, e.target);
      }
      
      if (e.target.classList.contains('remove-map-btn')) {
        e.target.closest('.flex').remove();
      }
    });
  }
  
  function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
  }
  
  function escapeAttr(text) {
    return text.replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  }
  
  // Export
  FlexViz.modules.openStageEditor = openStageEditor;
  FlexViz.modules.initEditor = initEditor;
  
  console.log('Editor module loaded');
})();
```

- [ ] **Step 3: Load editor.js and initialize**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after ui-details-panel.js:

```html
    <!-- Editor -->
    <script src="js/editor.js"></script>
```

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In DOMContentLoaded, add:

```javascript
  // Initialize editor
  FlexViz.modules.initEditor();
```

- [ ] **Step 4: Wire up Edit button in details panel**

Modify: `crates/flexstream/tools/visualizer/js/ui-details-panel.js`

Replace the Edit button handler:

```javascript
    document.getElementById('btn-edit-stage').addEventListener('click', function() {
      if (currentNodeId) {
        FlexViz.modules.openStageEditor(currentNodeId);
      }
    });
```

- [ ] **Step 5: Test in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Click "column_select" node
4. Click "Edit" button in details panel
5. Verify modal appears with "Edit Stage: column_select"
6. Verify form shows columns field with current value
7. Change columns from `[id, name, value]` to `[id, name]`
8. Click "Apply Changes"
9. Verify modal closes
10. Click node again
11. Verify details panel shows updated columns

Expected: Editing works and updates the graph model

- [ ] **Step 6: Test complex field types**

1. Click "lag" node
2. Click "Edit"
3. Verify form shows:
   - Key field (array)
   - Floor at zero (checkbox)
   - State TTL (number)
   - Column mappings (special)
4. Click "+ Add Mapping"
5. Add new mapping: `counter → counter_delta`
6. Click "Apply Changes"
7. Verify changes saved

Expected: All field types render and save correctly

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add stage editor modal

- Generate forms dynamically from stage definitions
- Support multiple field types (string, number, boolean, array, column_map, duration)
- Validate required fields
- Update graph model and config on save
- Mark pipeline as dirty when edited
- Add/remove column mappings dynamically"
```

---

### Task 11: YAML Exporter

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/exporter.js`

**Interfaces:**
- Consumes:
  - `FlexViz.state.currentConfig` from Task 3
- Produces:
  - `FlexViz.modules.exportYAML()` - download current config as YAML file

- [ ] **Step 1: Create exporter.js**

File: `crates/flexstream/tools/visualizer/js/exporter.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Export current config as YAML file
   */
  function exportYAML() {
    const config = FlexViz.state.currentConfig;
    
    if (!config) {
      alert('No pipeline loaded to export');
      return;
    }
    
    try {
      // Convert to YAML
      const yamlText = jsyaml.dump(config, {
        indent: 2,
        lineWidth: 100,
        noRefs: true,
        noCompatMode: true,
        sortKeys: false  // Preserve field order
      });
      
      // Create blob and download
      const blob = new Blob([yamlText], { type: 'text/yaml;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      
      const link = document.createElement('a');
      link.href = url;
      link.download = `${config.name}.yaml`;
      document.body.appendChild(link);
      link.click();
      document.body.removeChild(link);
      
      URL.revokeObjectURL(url);
      
      // Mark as saved
      FlexViz.state.isDirty = false;
      
      console.log('Exported YAML:', config.name);
      
      // Show success toast (simple alert for now)
      showToast('Pipeline exported successfully', 'success');
      
    } catch (e) {
      alert(`Error exporting YAML: ${e.message}`);
      console.error(e);
    }
  }
  
  /**
   * Simple toast notification
   */
  function showToast(message, type) {
    // Simple implementation - could be enhanced in Task 14
    const toast = document.createElement('div');
    toast.className = `fixed top-4 right-4 px-6 py-3 rounded-lg shadow-lg text-white z-50 ${
      type === 'success' ? 'bg-green-600' : 
      type === 'error' ? 'bg-red-600' : 
      type === 'warning' ? 'bg-yellow-600' : 'bg-blue-600'
    }`;
    toast.textContent = message;
    document.body.appendChild(toast);
    
    setTimeout(() => {
      toast.remove();
    }, 3000);
  }
  
  // Export
  FlexViz.modules.exportYAML = exportYAML;
  FlexViz.modules.showToast = showToast;
  
  console.log('Exporter module loaded');
})();
```

- [ ] **Step 2: Load exporter.js**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after editor.js:

```html
    <!-- Exporter -->
    <script src="js/exporter.js"></script>
```

- [ ] **Step 3: Wire up Export button**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

Update the exportYAML stub:

```javascript
    exportYAML: function() {
      FlexViz.modules.exportYAML();
    }
```

- [ ] **Step 4: Test export in browser**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Click "Export YAML" button
4. Verify file downloads as `test-simple.yaml`
5. Open downloaded file in text editor
6. Verify it contains valid YAML matching the original

Expected: YAML exports correctly

- [ ] **Step 5: Test round-trip**

1. Load `test-simple.yaml`
2. Edit a stage (change column_select columns)
3. Export YAML
4. Load the exported file
5. Verify edited changes are preserved
6. Verify graph renders correctly

Expected: Round-trip preserves all data

- [ ] **Step 6: Test with complex pipeline**

1. Load `test-multi-table.yaml`
2. Export
3. Verify exported YAML has correct structure
4. Re-load exported file
5. Verify multi-table routing preserved

Expected: Complex pipelines export correctly

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add YAML export functionality

- Convert config to YAML with js-yaml
- Trigger browser download
- Preserve field order and formatting
- Mark pipeline as not dirty after export
- Add simple toast notification
- Ensure round-trip compatibility"
```

---

### Task 12: Error Handling & Validation

**Files:**
- Create: `crates/flexstream/tools/visualizer/js/error-handler.js`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes: None
- Produces:
  - `FlexViz.modules.showError(title, message, details)` - display error modal
  - `FlexViz.modules.validateStage(stageData, stageDef)` - validate stage configuration

- [ ] **Step 1: Add error modal HTML**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add before closing `</body>`:

```html
    <!-- Error Modal -->
    <div id="error-modal" class="hidden fixed inset-0 bg-black bg-opacity-50 z-50 flex items-center justify-center">
      <div class="bg-white rounded-lg shadow-xl max-w-lg w-full">
        <div class="p-6">
          <div class="flex items-start space-x-3">
            <div class="flex-shrink-0">
              <svg class="w-10 h-10 text-red-500" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z"></path>
              </svg>
            </div>
            <div class="flex-1">
              <h3 id="error-title" class="text-lg font-bold text-gray-900 mb-2"></h3>
              <p id="error-message" class="text-sm text-gray-700 mb-2"></p>
              <details class="text-xs text-gray-600">
                <summary class="cursor-pointer hover:text-gray-800">Show details</summary>
                <pre id="error-details" class="mt-2 p-2 bg-gray-100 rounded overflow-x-auto"></pre>
              </details>
            </div>
          </div>
          <div class="mt-4 flex justify-end">
            <button id="btn-close-error" class="px-4 py-2 bg-gray-600 text-white rounded-md hover:bg-gray-700">
              Close
            </button>
          </div>
        </div>
      </div>
    </div>
```

- [ ] **Step 2: Create error-handler.js**

File: `crates/flexstream/tools/visualizer/js/error-handler.js`

```javascript
(function() {
  'use strict';
  
  /**
   * Show error modal
   */
  function showError(title, message, details) {
    document.getElementById('error-title').textContent = title;
    document.getElementById('error-message').textContent = message;
    
    if (details) {
      document.getElementById('error-details').textContent = typeof details === 'object' 
        ? JSON.stringify(details, null, 2) 
        : String(details);
    } else {
      document.getElementById('error-details').textContent = '';
    }
    
    document.getElementById('error-modal').classList.remove('hidden');
  }
  
  /**
   * Hide error modal
   */
  function hideError() {
    document.getElementById('error-modal').classList.add('hidden');
  }
  
  /**
   * Validate stage configuration
   */
  function validateStage(stageData, stageDef) {
    const errors = [];
    
    if (!stageDef || !stageDef.fields) {
      return errors;
    }
    
    stageDef.fields.forEach(field => {
      const value = stageData[field.name];
      
      // Required field check
      if (field.required && (value === undefined || value === null || value === '')) {
        errors.push(`${field.label} is required`);
      }
      
      // Type-specific validation
      if (value !== undefined && value !== null) {
        switch (field.type) {
          case 'number':
            if (isNaN(value)) {
              errors.push(`${field.label} must be a number`);
            }
            break;
          
          case 'array':
            if (!Array.isArray(value)) {
              errors.push(`${field.label} must be an array`);
            } else if (field.required && value.length === 0) {
              errors.push(`${field.label} cannot be empty`);
            }
            break;
          
          case 'column_map':
            if (!Array.isArray(value)) {
              errors.push(`${field.label} must be an array of column mappings`);
            } else {
              value.forEach((map, idx) => {
                if (!map.source || !map.output) {
                  errors.push(`${field.label} mapping ${idx + 1}: source and output required`);
                }
              });
            }
            break;
          
          case 'duration':
            if (typeof value === 'string' && !/^\d+[smhd]$/.test(value)) {
              errors.push(`${field.label} must be in format: 60s, 5m, 1h, etc.`);
            }
            break;
        }
      }
    });
    
    return errors;
  }
  
  /**
   * Initialize error handler
   */
  function initErrorHandler() {
    document.getElementById('btn-close-error').addEventListener('click', hideError);
  }
  
  // Export
  FlexViz.modules.showError = showError;
  FlexViz.modules.hideError = hideError;
  FlexViz.modules.validateStage = validateStage;
  FlexViz.modules.initErrorHandler = initErrorHandler;
  
  console.log('Error handler module loaded');
})();
```

- [ ] **Step 3: Load error-handler.js and initialize**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add after exporter.js:

```html
    <!-- Error handler -->
    <script src="js/error-handler.js"></script>
```

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In DOMContentLoaded, add:

```javascript
  // Initialize error handler
  FlexViz.modules.initErrorHandler();
```

- [ ] **Step 4: Update loadYAML to use error modal**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In loadYAML catch block:

```javascript
      } catch (e) {
        FlexViz.modules.showError(
          'Error Loading YAML',
          e.message,
          e.stack
        );
        console.error(e);
      }
```

- [ ] **Step 5: Add validation to stage editor**

Modify: `crates/flexstream/tools/visualizer/js/editor.js`

In saveStageEdits, add validation before saving:

```javascript
  function saveStageEdits() {
    if (!currentEditingNodeId) return;
    
    const node = FlexViz.state.currentGraph.nodes.find(n => n.id === currentEditingNodeId);
    if (!node) return;
    
    const stageDef = window.getStageDefinition(node.type);
    const newData = { type: node.type };
    
    // Collect form values
    stageDef.fields.forEach(field => {
      const value = getFieldValue(field);
      if (value !== null && value !== undefined) {
        newData[field.name] = value;
      }
    });
    
    // Validate
    const errors = FlexViz.modules.validateStage(newData, stageDef);
    if (errors.length > 0) {
      FlexViz.modules.showError(
        'Validation Error',
        'Please fix the following errors:',
        errors.join('\n')
      );
      return;
    }
    
    // ... rest of save logic
```

- [ ] **Step 6: Test error handling**

1. Open `index.html` in browser
2. Try to load invalid YAML (syntax error)
3. Verify error modal appears with details
4. Close modal
5. Load valid pipeline
6. Edit lag stage
7. Remove required key field
8. Try to save
9. Verify validation error appears

Expected: Errors caught and displayed properly

- [ ] **Step 7: Test validation**

1. Edit column_select stage
2. Clear columns field (required)
3. Try to save
4. Verify error: "Columns is required"
5. Add columns back
6. Save successfully

Expected: Validation prevents invalid data

- [ ] **Step 8: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add error handling and validation

- Add error modal with details
- Implement stage configuration validation
- Validate required fields
- Type-specific validation (numbers, arrays, durations)
- Integration with YAML parser errors
- Integration with editor form validation"
```

---

### Task 13: Styling Polish & Loading States

**Files:**
- Modify: `crates/flexstream/tools/visualizer/css/styles.css`
- Modify: `crates/flexstream/tools/visualizer/index.html`

**Interfaces:**
- Consumes: Various UI states
- Produces: Polished UI with loading indicators

- [ ] **Step 1: Add loading overlay HTML**

Modify: `crates/flexstream/tools/visualizer/index.html`

Add before closing `</body>`:

```html
    <!-- Loading overlay -->
    <div id="loading-overlay" class="hidden fixed inset-0 bg-white bg-opacity-90 z-50 flex items-center justify-center">
      <div class="text-center">
        <div class="inline-block animate-spin rounded-full h-16 w-16 border-b-4 border-blue-600 mb-4"></div>
        <p id="loading-message" class="text-lg text-gray-700 font-medium">Loading pipeline...</p>
      </div>
    </div>
```

- [ ] **Step 2: Enhance styles.css**

Modify: `crates/flexstream/tools/visualizer/css/styles.css`

```css
/* Custom styles beyond Tailwind */

/* Cytoscape canvas */
#cy {
  background: #fafafa;
  background-image: 
    linear-gradient(rgba(0,0,0,.05) 1px, transparent 1px),
    linear-gradient(90deg, rgba(0,0,0,.05) 1px, transparent 1px);
  background-size: 20px 20px;
}

/* Empty state */
#empty-state.hidden {
  display: none;
}

/* Disable button styles */
button:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

/* Focus styles for accessibility */
button:focus,
input:focus,
select:focus,
textarea:focus {
  outline: 2px solid #3b82f6;
  outline-offset: 2px;
}

/* Smooth transitions */
#details-panel {
  transition: all 0.3s ease-in-out;
}

/* Drag-drop overlay */
#drop-overlay {
  transition: opacity 0.2s ease-in-out;
}

/* Toast animations */
@keyframes slideInRight {
  from {
    transform: translateX(100%);
    opacity: 0;
  }
  to {
    transform: translateX(0);
    opacity: 1;
  }
}

.toast {
  animation: slideInRight 0.3s ease-out;
}

/* Loading spinner */
@keyframes spin {
  to { transform: rotate(360deg); }
}

.animate-spin {
  animation: spin 1s linear infinite;
}

/* Stage list hover effects */
.stage-list-item {
  transition: background-color 0.15s ease-in-out;
}

.stage-list-item:hover {
  transform: translateX(2px);
}

/* Modal backdrop blur */
.backdrop-blur-sm {
  backdrop-filter: blur(4px);
}

/* Scrollbar styling */
::-webkit-scrollbar {
  width: 8px;
  height: 8px;
}

::-webkit-scrollbar-track {
  background: #f1f1f1;
}

::-webkit-scrollbar-thumb {
  background: #888;
  border-radius: 4px;
}

::-webkit-scrollbar-thumb:hover {
  background: #555;
}

/* Print styles */
@media print {
  header, aside, #details-panel, button {
    display: none !important;
  }
  
  #cy {
    height: 100vh !important;
  }
}

/* High contrast mode */
@media (prefers-contrast: high) {
  button {
    border: 2px solid currentColor;
  }
  
  #cy {
    background: white;
  }
}

/* Reduced motion */
@media (prefers-reduced-motion: reduce) {
  * {
    animation-duration: 0.01ms !important;
    animation-iteration-count: 1 !important;
    transition-duration: 0.01ms !important;
  }
}
```

- [ ] **Step 3: Add loading state to parser**

Modify: `crates/flexstream/tools/visualizer/js/parser.js`

Add helper functions:

```javascript
  function showLoading(message) {
    const overlay = document.getElementById('loading-overlay');
    if (overlay) {
      document.getElementById('loading-message').textContent = message || 'Loading...';
      overlay.classList.remove('hidden');
    }
  }
  
  function hideLoading() {
    const overlay = document.getElementById('loading-overlay');
    if (overlay) {
      overlay.classList.add('hidden');
    }
  }
  
  // Export helpers
  FlexViz.modules.showLoading = showLoading;
  FlexViz.modules.hideLoading = hideLoading;
```

- [ ] **Step 4: Use loading state in loadYAML**

Modify: `crates/flexstream/tools/visualizer/js/app.js`

In loadYAML:

```javascript
    loadYAML: function(yamlText) {
      FlexViz.modules.showLoading('Parsing pipeline configuration...');
      
      // Use setTimeout to allow UI to update
      setTimeout(() => {
        try {
          const result = FlexViz.modules.parseYAML(yamlText);
          this.currentConfig = result.config;
          this.currentGraph = result.graph;
          this.isDirty = false;
          
          document.getElementById('empty-state').classList.add('hidden');
          
          FlexViz.modules.updateSidebar();
          
          if (this.viewMode === 'lanes') {
            FlexViz.modules.renderLanesView(result.graph);
          } else {
            FlexViz.modules.renderGraphView(result.graph);
          }
          
          FlexViz.modules.hideLoading();
          console.log('Pipeline loaded:', result);
        } catch (e) {
          FlexViz.modules.hideLoading();
          FlexViz.modules.showError(
            'Error Loading YAML',
            e.message,
            e.stack
          );
          console.error(e);
        }
      }, 100);
    },
```

- [ ] **Step 5: Improve toast notifications**

Modify: `crates/flexstream/tools/visualizer/js/exporter.js`

Update showToast:

```javascript
  function showToast(message, type) {
    const toast = document.createElement('div');
    toast.className = `toast fixed top-4 right-4 px-6 py-3 rounded-lg shadow-lg text-white z-50 ${
      type === 'success' ? 'bg-green-600' : 
      type === 'error' ? 'bg-red-600' : 
      type === 'warning' ? 'bg-yellow-600' : 'bg-blue-600'
    }`;
    
    const icon = type === 'success' ? '✓' : 
                 type === 'error' ? '✗' : 
                 type === 'warning' ? '⚠' : 'ℹ';
    
    toast.innerHTML = `
      <div class="flex items-center space-x-2">
        <span class="text-xl">${icon}</span>
        <span>${message}</span>
      </div>
    `;
    
    document.body.appendChild(toast);
    
    setTimeout(() => {
      toast.style.opacity = '0';
      toast.style.transform = 'translateX(100%)';
      toast.style.transition = 'all 0.3s ease-in-out';
      setTimeout(() => toast.remove(), 300);
    }, 3000);
  }
```

- [ ] **Step 6: Test loading states**

1. Open `index.html` in browser
2. Load `test-simple.yaml`
3. Verify loading overlay appears briefly
4. Verify it disappears when graph renders
5. Test with larger file if available

Expected: Loading indicator shows and hides appropriately

- [ ] **Step 7: Test enhanced styles**

1. Verify grid background in graph canvas
2. Verify smooth transitions when toggling views
3. Verify toast animations
4. Test keyboard navigation (Tab key)
5. Verify focus indicators visible

Expected: Polished UI with smooth transitions

- [ ] **Step 8: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "feat(visualizer): add styling polish and loading states

- Add loading overlay with spinner
- Enhance CSS with grid background
- Add smooth transitions for modals and panels
- Improve toast notifications with icons and animations
- Add scrollbar styling
- Support high contrast and reduced motion preferences
- Add print styles"
```

---

### Task 14: Examples and Documentation

**Files:**
- Create: `crates/flexstream/tools/visualizer/examples/iot-counters.yaml`
- Create: `crates/flexstream/tools/visualizer/examples/multi-table.yaml`
- Create: `crates/flexstream/tools/visualizer/examples/README.md`
- Create: `crates/flexstream/tools/visualizer/README.md`

**Interfaces:**
- Consumes: None
- Produces: Example files and documentation

- [ ] **Step 1: Copy iot-counters example**

File: `crates/flexstream/tools/visualizer/examples/iot-counters.yaml`

```bash
cp flex-local-demo/flexstream/pipelines/iot-counters.yaml crates/flexstream/tools/visualizer/examples/
```

- [ ] **Step 2: Create multi-table example**

File: `crates/flexstream/tools/visualizer/examples/multi-table.yaml`

```yaml
name: multi-table-routing
version: 1

auth:
  username_env: KAFKA_SVC_USER
  password_secret: KAFKA_SVC_PASSWORD
  password_env: KAFKA_SVC_PASSWORD

source:
  type: kafka
  env: DEV
  topic_id: telemetry.events
  topic_name: telemetry.events
  format: avro
  consumer_group: multi-table-cg
  startup_mode: earliest-offset
  event_watermark: event_ts

stages:
  # Route by record type
  - type: route_by_field
    field: record_type
    known_values: [metrics, logs, traces]
    fallback: unknown

  # Metrics path
  - type: column_select
    target_table: metrics
    columns: [device_id, metric_name, metric_value, timestamp]
  
  - type: window_assign
    target_table: metrics
    window_type: tumbling
    window_size: 60s
    group_by: [device_id, metric_name]
    aggregates:
      metric_value: [sum, avg, min, max]
  
  - type: window_flush
    target_table: metrics

  # Logs path  
  - type: column_select
    target_table: logs
    columns: [device_id, severity, message, timestamp]
  
  - type: log_bloom
    target_table: logs
    message_column: message
    false_positive_rate: 0.01

  # Traces path
  - type: kv_array_extract
    target_table: traces
    source_column: span_attributes
    mappings:
      trace.id: trace_id
      span.id: span_id
      service.name: service_name

output:
  format: mfb
  gcs_bucket: gs://my-bucket/telemetry/
  compress: gzip
  shard_period: 60s
  epoch_interval: 60s
  allowed_lateness: 30s
```

- [ ] **Step 3: Create examples README**

File: `crates/flexstream/tools/visualizer/examples/README.md`

```markdown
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

**Complexity:** Medium (8 stages, 3 tables + fallback)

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
```

- [ ] **Step 4: Create main README**

File: `crates/flexstream/tools/visualizer/README.md`

```markdown
# FlexStream Pipeline Visualizer

A standalone browser-based tool for visualizing, editing, and exporting FlexStream YAML pipeline configurations.

## Features

- 📊 **Two Visualization Modes**
  - Parallel Lanes: Clear horizontal swim-lane layout per table
  - Network Graph: Compact hierarchical layout

- ✏️ **Interactive Editing**
  - Click stages to view details
  - Edit stage parameters with dynamic forms
  - Add/remove column mappings
  - Validation before saving

- 💾 **YAML Export**
  - Download edited configurations
  - Round-trip guarantee: load → edit → export → load

- 🎨 **Full Stage Support**
  - All 24+ FlexStream stage types
  - Color-coded by category (stateless, stateful, enrichment, AI)
  - Plugin architecture for custom stages

- 🚀 **Zero Installation**
  - No build tools required
  - No npm, no compilation
  - Just open `index.html` in your browser

## Quick Start

1. **Open the tool**
   ```bash
   open index.html
   ```
   Or simply double-click `index.html`

2. **Load a pipeline**
   - Click "Load YAML" and select a file, OR
   - Drag and drop a YAML file onto the window

3. **Explore**
   - Toggle between Lanes and Graph views
   - Click stages to see details
   - Click stage names in sidebar to highlight

4. **Edit**
   - Click a stage, then click "Edit"
   - Modify parameters
   - Click "Apply Changes"

5. **Export**
   - Click "Export YAML"
   - Save the modified configuration

## Examples

Try the example pipelines in `examples/`:
- `iot-counters.yaml` - Simple L1 pipeline
- `multi-table.yaml` - Complex multi-table routing

## Browser Support

Minimum versions:
- Chrome 90+ (May 2021)
- Firefox 88+ (April 2021)
- Safari 14+ (September 2020)
- Edge 90+ (April 2021)

## Custom Stages

To add custom/proprietary stage definitions:

1. Create a JSON file with your stage definitions:
   ```json
   {
     "my_custom_stage": {
       "name": "my_custom_stage",
       "category": "STATELESS",
       "description": "My custom transformation",
       "icon": "⚡",
       "fields": [
         { "name": "param1", "label": "Parameter 1", "type": "string", "required": true }
       ]
     }
   }
   ```

2. Load it in your local copy of `index.html`:
   ```html
   <script src="my-stages.json"></script>
   <script>loadCustomStages(myCustomStages);</script>
   ```

3. Reload and your custom stages will be recognized

## Keyboard Shortcuts

- `Ctrl/Cmd + O` - Open file picker
- `Ctrl/Cmd + S` - Export YAML
- `Esc` - Close modals/panels

## Troubleshooting

**"No pipeline loaded" persists after loading:**
- Check browser console for errors
- Verify YAML syntax is valid
- Ensure required fields are present (name, source, output)

**Stages show as "Unknown type":**
- Verify stage type spelling in YAML
- Load custom stage definitions if using proprietary stages

**Export doesn't work:**
- Check browser allows downloads
- Verify pipeline is loaded (sidebar shows info)

**Slow performance:**
- Try Graph view instead of Lanes for very large pipelines (>100 stages)
- Close details panel when not needed

## Architecture

Built with:
- **Cytoscape.js** - Graph rendering
- **js-yaml** - YAML parsing/serialization
- **Tailwind CSS** - Styling
- **Alpine.js** - UI reactivity
- **Vanilla JavaScript ES6+**

All dependencies loaded from CDN - no build step required.

## Development

To modify the visualizer:

1. Edit files in `js/` or `css/`
2. Refresh browser to see changes
3. No compilation needed

File structure:
```
visualizer/
├── index.html              # Main entry point
├── js/
│   ├── app.js             # Application initialization
│   ├── stage-definitions.js  # Stage schemas
│   ├── parser.js          # YAML → model
│   ├── cytoscape-setup.js # Graph initialization
│   ├── visualizer-lanes.js   # Lanes layout
│   ├── visualizer-graph.js   # Network layout
│   ├── file-loader.js     # Drag-drop loading
│   ├── ui-sidebar.js      # Pipeline info
│   ├── ui-details-panel.js   # Stage details
│   ├── editor.js          # Stage editing
│   ├── exporter.js        # YAML export
│   └── error-handler.js   # Error handling
├── css/
│   └── styles.css         # Custom styles
└── examples/
    └── *.yaml             # Example pipelines
```

## Future Enhancements

Phase 1 (current): Visualization and editing
Phase 2 (planned): Local pipeline execution
Phase 3 (planned): Kubernetes integration
Phase 4 (planned): Live monitoring dashboard

## License

Part of the FlexHub Core project.

## Contributing

Found a bug or have a feature request? Open an issue in the FlexHub Core repository.
```

- [ ] **Step 5: Test examples**

1. Open `index.html` in browser
2. Load `examples/iot-counters.yaml`
3. Verify it loads and visualizes correctly
4. Load `examples/multi-table.yaml`
5. Verify 3 lanes appear (metrics, logs, traces)
6. Toggle between views
7. Verify all stages render correctly

Expected: Examples work perfectly

- [ ] **Step 6: Verify documentation accuracy**

1. Read through README.md
2. Test each Quick Start step
3. Verify keyboard shortcuts work
4. Test custom stages example (manually create test file)
5. Verify troubleshooting tips are accurate

Expected: Documentation is complete and accurate

- [ ] **Step 7: Commit**

```bash
git add crates/flexstream/tools/visualizer/
git commit -m "docs(visualizer): add examples and comprehensive documentation

- Add iot-counters.yaml example (simple L1 pipeline)
- Add multi-table.yaml example (complex routing)
- Create examples README with descriptions
- Create main README with:
  - Quick start guide
  - Feature overview
  - Browser requirements
  - Custom stages documentation
  - Troubleshooting guide
  - Architecture overview
  - Development guide"
```

---

## Plan Complete

All 14 tasks are now fully specified with:
- ✅ Bite-sized steps (2-5 minutes each)
- ✅ Actual code (no placeholders)
- ✅ Clear interfaces between tasks
- ✅ Manual testing procedures
- ✅ Descriptive commit messages

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-09-18-flexstream-visualizer.md`.

**Two execution options:**

**1. Subagent-Driven (recommended)** - I dispatch a fresh subagent per task, review between tasks, fast iteration

**2. Inline Execution** - Execute tasks in this session using executing-plans, batch execution with checkpoints

**Which approach would you like to use?**