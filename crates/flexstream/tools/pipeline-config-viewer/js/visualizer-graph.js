(function() {
  'use strict';

  /**
   * Render graph in network graph view
   * Uses Cytoscape dagre layout for hierarchical arrangement
   */
  function renderGraphView(graph) {
    // Populate Cytoscape with graph elements
    FlexViz.modules.populateGraph(graph);

    const cy = FlexViz.cy;

    // Apply dagre layout for network graph view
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
