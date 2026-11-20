(function() {
  'use strict';

  /**
   * Render graph in parallel lanes view
   * One horizontal lane per table
   */
  function renderLanesView(graph) {
    // Populate Cytoscape with graph elements
    FlexViz.modules.populateGraph(graph);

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
