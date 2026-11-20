// Global namespace
window.FlexViz = {
  // Alpine.js reactive state
  state: {
    currentConfig: null,    // Parsed YAML config
    currentGraph: null,     // Graph model { nodes, edges, tables }
    selectedNode: null,     // Currently selected node ID
    isDirty: false,         // Unsaved changes flag

    init() {
      // Initialization hook for Alpine.js
    },

    // Methods will be added by other modules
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

          // Always render graph view
          FlexViz.modules.renderGraphView(result.graph);

          // Enable View Full YAML button
          document.getElementById('btn-view-full-yaml').disabled = false;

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
    exportYAML: function() {
      FlexViz.modules.exportYAML();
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

  // Initialize file loader
  FlexViz.modules.initFileLoader();

  // Initialize details panel
  FlexViz.modules.initDetailsPanel();

  // Initialize editor
  FlexViz.modules.initEditor();

  // Initialize error handler
  FlexViz.modules.initErrorHandler();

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

  // Wire up full YAML viewer button
  document.getElementById('btn-view-full-yaml').addEventListener('click', function() {
    if (!FlexViz.state.currentConfig) return;

    const yamlText = jsyaml.dump(FlexViz.state.currentConfig, { lineWidth: -1 });
    document.getElementById('full-yaml-content').textContent = yamlText;
    document.getElementById('full-yaml-modal').classList.remove('hidden');
  });

  document.getElementById('btn-close-full-yaml').addEventListener('click', function() {
    document.getElementById('full-yaml-modal').classList.add('hidden');
  });

  document.getElementById('btn-copy-yaml').addEventListener('click', function() {
    const yamlText = document.getElementById('full-yaml-content').textContent;
    navigator.clipboard.writeText(yamlText).then(() => {
      alert('YAML copied to clipboard!');
    });
  });

  console.log('All initialization complete');
});
