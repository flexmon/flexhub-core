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

        // Source nodes (teal/cyan color)
        {
          selector: 'node[category="SOURCE"]',
          style: {
            'background-color': '#14b8a6',
            'border-color': '#0d9488'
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

        // Mapper compound parent — collapsed
        {
          selector: 'node[?isMapper]',
          style: {
            'background-color': '#7c3aed',
            'border-color': '#6d28d9',
            'border-width': 3,
            'border-style': 'dashed',
            'color': '#fff',
            'cursor': 'pointer'
          }
        },

        // Mapper compound parent — expanded (has children)
        {
          selector: 'node[?isMapper][?expanded]',
          style: {
            'background-color': '#f5f3ff',
            'border-color': '#7c3aed',
            'border-width': 3,
            'border-style': 'dashed',
            'color': '#4c1d95',
            'text-valign': 'top',
            'text-halign': 'center',
            'padding': '30px',
            'width': 'label',
            'height': 'label'
          }
        },

        // Mapper child nodes (named mappers inside compound)
        {
          selector: 'node[category="MAPPER_CHILD"]',
          style: {
            'background-color': '#8b5cf6',
            'border-color': '#7c3aed',
            'border-width': 2,
            'color': '#fff',
            'font-size': '11px',
            'width': 140,
            'height': 60,
            'shape': 'roundrectangle',
            'text-wrap': 'wrap',
            'text-max-width': '120px',
            'cursor': 'pointer'
          }
        },

        // Mapper child — selected/hover
        {
          selector: 'node[category="MAPPER_CHILD"]:selected',
          style: {
            'border-width': 4,
            'border-color': '#fbbf24'
          }
        },

        // Union sources (same teal as primary source)
        {
          selector: 'node[type="union_source"]',
          style: {
            'background-color': '#14b8a6',
            'border-color': '#0d9488',
            'shape': 'rectangle',
            'width': 180,
            'height': 80
          }
        },

        // BigQuery enrichment sources (same teal as other sources)
        {
          selector: 'node[type="bq_source"]',
          style: {
            'background-color': '#14b8a6',
            'border-color': '#0d9488',
            'shape': 'barrel',
            'width': 160,
            'height': 80
          }
        },

        // Secondary sources for joins (same teal as primary source)
        {
          selector: 'node[type="secondary_source"]',
          style: {
            'background-color': '#14b8a6',
            'border-color': '#0d9488',
            'shape': 'ellipse',
            'width': 140,
            'height': 70
          }
        },

        // Temporal join sources (same teal as primary source)
        {
          selector: 'node[type="temporal_source"]',
          style: {
            'background-color': '#14b8a6',
            'border-color': '#0d9488',
            'shape': 'ellipse',
            'width': 140,
            'height': 70
          }
        },

        // State tables (shared in-memory tables)
        {
          selector: 'node[type="state_table"]',
          style: {
            'background-color': '#f59e0b',
            'border-color': '#d97706',
            'shape': 'cylinder',
            'width': 160,
            'height': 90,
            'color': '#fff',
            'font-size': '10px',
            'text-wrap': 'wrap',
            'text-max-width': '140px'
          }
        },

        // State bootstrap (cold-start loader)
        {
          selector: 'node[type="state_bootstrap"]',
          style: {
            'background-color': '#8b5cf6',
            'border-color': '#7c3aed',
            'shape': 'hexagon',
            'width': 160,
            'height': 80,
            'color': '#fff'
          }
        },

        // Increase size for stage nodes
        {
          selector: 'node[type^="stage"]',
          style: {
            'width': 180,
            'height': 80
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
            'width': 3,
            'line-color': '#94a3b8',
            'target-arrow-color': '#94a3b8',
            'target-arrow-shape': 'triangle',
            'curve-style': 'bezier',
            'arrow-scale': 1.5,
            'label': 'data(label)',
            'font-size': '11px',
            'font-weight': 'bold',
            'text-rotation': 'autorotate',
            'text-margin-y': -10,
            'color': '#475569',
            'text-background-color': '#ffffff',
            'text-background-opacity': 0.95,
            'text-background-padding': '2px'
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
        },

        // Union edges (from union sources - teal)
        {
          selector: 'edge[edgeType="union"]',
          style: {
            'line-color': '#14b8a6',
            'target-arrow-color': '#14b8a6',
            'width': 3
          }
        },

        // Enrichment edges (from BigQuery sources - teal dotted to show it's enrichment)
        {
          selector: 'edge[edgeType="enrichment"]',
          style: {
            'line-color': '#14b8a6',
            'target-arrow-color': '#14b8a6',
            'line-style': 'dotted',
            'width': 2
          }
        },

        // Join edges (from secondary sources - teal dashed)
        {
          selector: 'edge[edgeType="join"]',
          style: {
            'line-color': '#14b8a6',
            'target-arrow-color': '#14b8a6',
            'line-style': 'dashed',
            'width': 2
          }
        },

        // Temporal join edges (teal dashed)
        {
          selector: 'edge[edgeType="temporal_join"]',
          style: {
            'line-color': '#14b8a6',
            'target-arrow-color': '#14b8a6',
            'line-style': 'dashed',
            'width': 2
          }
        },

        // State table edges (orange dotted - bidirectional read/write)
        {
          selector: 'edge[edgeType="state_table"]',
          style: {
            'line-color': '#f59e0b',
            'target-arrow-color': '#f59e0b',
            'line-style': 'dotted',
            'width': 2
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

      // Mapper parent — toggle expand/collapse
      if (node.data('isMapper')) {
        if (node.data('expanded')) {
          collapseMapper(node);
        } else {
          expandMapper(node);
        }
        return;
      }

      // Mapper child — show traversal details
      if (node.data('category') === 'MAPPER_CHILD') {
        FlexViz.state.selectedNode = node.id();
        FlexViz.modules.showDetailsPanel(node.id());
        return;
      }

      // Normal node
      FlexViz.state.selectedNode = node.id();
      console.log('Selected node:', node.id());
      FlexViz.modules.showDetailsPanel(node.id());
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
   * Populate Cytoscape with graph elements (nodes and edges)
   * Does NOT apply layout - that's done by view-specific renderers
   */
  function populateGraph(graph) {
    if (!FlexViz.cy) {
      FlexViz.cy = initCytoscape();
    }

    const cy = FlexViz.cy;

    // Clear existing elements
    cy.elements().remove();

    // Reset mapper config stores
    FlexViz.mapperConfigs = new Map();
    FlexViz.mapperChildConfigs = new Map();

    // Convert graph nodes to Cytoscape elements
    const cyNodes = graph.nodes.map(node => {
      const stageDef = window.getStageDefinition(node.type);

      const cyData = {
        id: node.id,
        label: `${stageDef.icon} ${node.label}`,
        category: stageDef.category,
        nodeData: node.data,
        table: node.table,
        isMapper: node.isMapper || false,
        expanded: false
      };

      // Stash mapper configs in a side-channel (complex objects, not for Cytoscape serialization)
      if (node.isMapper && node.mappers) {
        FlexViz.mapperConfigs.set(node.id, node.mappers);
      }

      return { data: cyData };
    });

    // Convert graph edges to Cytoscape elements
    const cyEdges = graph.edges.map(edge => {
      return {
        data: {
          id: edge.id,
          source: edge.source,
          target: edge.target,
          table: edge.table,
          label: edge.label || '',
          edgeType: edge.edgeType || ''
        }
      };
    });

    // Add elements to graph
    cy.add(cyNodes);
    cy.add(cyEdges);

    console.log(`Populated ${graph.nodes.length} nodes, ${graph.edges.length} edges`);
  }

  /**
   * Render graph in Cytoscape (legacy - calls populateGraph + dagre layout)
   */
  function renderGraph(graph) {
    populateGraph(graph);

    const cy = FlexViz.cy;

    // Apply dagre layout
    cy.layout({
      name: 'dagre',
      rankDir: 'LR',  // Left to right
      nodeSep: 50,
      rankSep: 100,
      padding: 50
    }).run();

    // Fit to viewport
    cy.fit(50);
  }

  /**
   * Re-run dagre layout on current Cytoscape elements
   */
  function runLayout() {
    FlexViz.cy.layout({
      name: 'dagre',
      rankDir: 'LR',
      nodeSep: 60,
      rankSep: 120,
      padding: 50,
      animate: true,
      animationDuration: 300,
      animationEasing: 'ease-out'
    }).run();
  }

  /**
   * Expand a mapper node — adds named mapper children as compound nodes.
   * Children are positioned manually to avoid re-running the full layout
   * (which would rotate/shuffle the entire graph).
   */
  function expandMapper(mapperNode) {
    const cy = FlexViz.cy;
    const nodeId = mapperNode.id();
    const mappers = FlexViz.mapperConfigs?.get(nodeId) || [];
    const pos = mapperNode.position();

    const childSpacing = 80;
    const totalHeight = (mappers.length - 1) * childSpacing;

    const childNodes = mappers.map((mapper, idx) => {
      const childId = `${nodeId}-mapper-child-${idx}`;
      FlexViz.mapperChildConfigs.set(childId, mapper);

      const triggerCount = mapper.trigger_types?.length || 0;
      const traversalCount = mapper.traversal?.length || 0;
      return {
        data: {
          id: childId,
          parent: nodeId,
          label: `🗺️ ${mapper.name}\n${triggerCount} triggers · ${traversalCount} steps`,
          category: 'MAPPER_CHILD',
          isMapperChild: true
        },
        position: {
          x: pos.x,
          y: pos.y - totalHeight / 2 + idx * childSpacing
        }
      };
    });

    cy.add(childNodes);
    mapperNode.data('expanded', true);
    mapperNode.data('label', mapperNode.data('label').replace('▶', '▼'));
    // Just adjust viewport — don't re-layout the whole graph
    cy.fit(50);
  }

  /**
   * Collapse a mapper node — removes compound children without re-layouting
   */
  function collapseMapper(mapperNode) {
    const nodeId = mapperNode.id();

    FlexViz.cy.elements(`[parent = "${nodeId}"]`).forEach(child => {
      FlexViz.mapperChildConfigs.delete(child.id());
    });
    FlexViz.cy.remove(`[parent = "${nodeId}"]`);

    mapperNode.data('expanded', false);
    mapperNode.data('label', mapperNode.data('label').replace('▼', '▶'));
    cy.fit(50);
  }

  // Export to FlexViz namespace
  FlexViz.modules.populateGraph = populateGraph;
  FlexViz.modules.renderGraph = renderGraph;
  FlexViz.modules.runLayout = runLayout;

  console.log('Cytoscape module loaded');
})();
