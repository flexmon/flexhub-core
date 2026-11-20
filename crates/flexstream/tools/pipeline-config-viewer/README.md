# FlexStream Pipeline Config Viewer

A standalone browser-based tool for inspecting FlexStream YAML pipeline configurations as an interactive graph. Read-only — shows static configuration, not live pipeline state.

## Features

- **Graph Visualization** — Hierarchical left-to-right layout showing the full pipeline flow
- **All Source Types** — Primary Kafka source, secondary sources (with aliases), union sources, and BigQuery enrichment sources
- **Branching Support** — `route_by_field` branches shown as labeled edges; `table_merge` reconnects branches
- **Edge Labels** — Arrow lines show which table branch they carry after splits
- **Color-coded Stages** — Each category has a distinct color:
  - Teal — Sources (all Kafka and BQ sources)
  - Blue — Stateless transforms
  - Green — Stateful stages (windows, joins, lag)
  - Purple — Enrichment (BQ enrich)
  - Amber — AI/Analytics
  - Red — Outputs
- **Click-to-Inspect** — Click any node to see its full configuration in a details panel
- **View YAML** — View the raw YAML block for any stage, or the full pipeline YAML with one-click copy
- **Sidebar Navigation** — Lists all sources, stages, and outputs in YAML order; click to highlight in graph
- **Expandable Mapper Stages** — Any stage with a `mappers:` array renders as a dashed compound node; click to expand named mappers as child nodes, click a child to see its traversal as a mini-graph plus its column map
- **State Tables & Bootstrap** — `state_tables:` and `state_bootstrap:` pipeline blocks (if present) render as their own nodes — cylinders for tables, a hexagon for bootstrap — with edges to the stages that read/write them
- **Zero Installation** — No build tools, no npm. Just open `index.html` in a browser.

## Quick Start

1. Open `index.html` in Chrome, Firefox, Edge, or Safari — no server or build step needed
2. Click **Load YAML** or drag-and-drop a pipeline `.yaml` file
3. Click any node to inspect its configuration
4. For a mapper stage (dashed purple), click it to expand its named mappers; click a named mapper to see its traversal graph and column map
5. Use the **View Full YAML** button to see the complete pipeline config, or **View Raw YAML** in a node's details panel to see just that node

To serve it over HTTP instead of opening the file directly (e.g. to avoid browser `file://` restrictions):

```bash
cd crates/flexstream/tools/pipeline-config-viewer
python3 -m http.server 8000
# open http://localhost:8000
```

## Custom Stages

Organization-specific stage definitions live in `js/custom-stages.js`, which is gitignored in this repo. To use organization-specific custom stages:

```bash
# Copy from your overlay repository
cp /path/to/your-overlay-repo/custom-stages.js js/
```

The visualizer loads it automatically if present. Without it, only core FlexStream stages are recognized.

## Browser Support

- Chrome 90+
- Firefox 88+
- Safari 14+
- Edge 90+

## Troubleshooting

**Stages show as "Unknown type"**
- Check stage type spelling in YAML
- Copy `custom-stages.js` from your org repo for proprietary stages

**Graph not updating after edits to JS files**
- Browser caches aggressively — do a hard refresh (`Ctrl+Shift+R` / `Cmd+Shift+R`) or close and reopen the tab

**"No pipeline loaded" after dropping a file**
- Check browser console for errors
- Verify YAML has required top-level fields: `name`, `source`, `output`

## Architecture

```
pipeline-config-viewer/
├── index.html               # Entry point — loads all modules
├── js/
│   ├── app.js               # FlexViz namespace + initialization
│   ├── stage-definitions.js # All core stage schemas and categories
│   ├── custom-stages.js     # (gitignored) Org-specific stage definitions
│   ├── parser.js            # YAML → graph model (nodes, edges, tables)
│   ├── cytoscape-setup.js   # Cytoscape instance, styles, event handlers
│   ├── visualizer-graph.js  # Dagre layout rendering
│   ├── visualizer-lanes.js  # (unused) Lane layout
│   ├── file-loader.js       # File picker + drag-and-drop
│   ├── ui-sidebar.js        # Sources / Stages / Outputs / State Tables / Bootstrap sidebar
│   ├── ui-details-panel.js  # Stage detail panel + mapper traversal mini-graph
│   ├── editor.js            # (stub)
│   ├── exporter.js          # (stub)
│   └── error-handler.js     # Error modal
├── css/
│   └── styles.css
└── examples/
    └── *.yaml               # Example pipelines
```

Dependencies loaded from CDN (no build step):
- **Cytoscape.js** + **cytoscape-dagre** — graph rendering and layout
- **js-yaml** — YAML parsing and serialization
- **Tailwind CSS** — styling
- **Alpine.js** — UI reactivity
