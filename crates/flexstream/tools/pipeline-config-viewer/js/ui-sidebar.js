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
    `;

    document.getElementById('pipeline-info').innerHTML = infoHtml;
    document.getElementById('pipeline-details').classList.remove('hidden');

    // Update bootstrap info
    updateBootstrapInfo(config);

    // Update state tables list
    updateStateTableList(config);

    // Update source list
    updateSourceList(config);

    // Update stage list
    updateStageList(config.stages);

    // Update output list
    updateOutputList(config);
  }

  /**
   * Update source list
   */
  function updateSourceList(config) {
    const sourceListEl = document.getElementById('source-list');
    if (!sourceListEl) return;

    const sources = [];

    // Primary source
    if (config.source) {
      const topicName = config.source.topic_name || config.source.topic_id || 'Primary Source';
      const alias = config.source.alias;
      const displayName = alias ? `${alias}\n${topicName}` : topicName;

      sources.push({
        id: 'source-primary',
        icon: '📥',
        name: displayName,
        type: 'primary'
      });
    }

    // Secondary sources (from sources: array) in order
    if (config.sources && Array.isArray(config.sources)) {
      config.sources.forEach((source, idx) => {
        if (source.alias) {
          const topicName = source.topic_name || source.topic_id || '';
          const displayName = topicName ? `${source.alias}\n${topicName}` : source.alias;

          sources.push({
            id: `source-secondary-${source.alias}`,
            icon: '📥',
            name: displayName,
            type: 'secondary'
          });
        }
      });
    }

    // Union sources in order
    if (config.union_sources && Array.isArray(config.union_sources)) {
      config.union_sources.forEach((unionSource, idx) => {
        const topicName = unionSource.topic_name || unionSource.topic_id || `Union ${idx + 1}`;
        const alias = unionSource.alias;
        const displayName = alias ? `${alias}\n${topicName}` : topicName;

        sources.push({
          id: `source-union-${idx}`,
          icon: '📥',
          name: displayName,
          type: 'union'
        });
      });
    }

    const sourcesHtml = sources.map(source => `
      <div class="flex items-start space-x-2 p-2 rounded hover:bg-gray-100 cursor-pointer stage-list-item"
           data-node-id="${source.id}">
        <span class="text-base">${source.icon}</span>
        <span class="text-sm flex-1 whitespace-pre-line leading-tight">${escapeHtml(source.name)}</span>
      </div>
    `).join('');

    sourceListEl.innerHTML = sourcesHtml;

    // Add click handlers
    sourceListEl.querySelectorAll('.stage-list-item').forEach(item => {
      item.addEventListener('click', function() {
        const nodeId = this.getAttribute('data-node-id');
        highlightNode(nodeId);
      });
    });
  }

  /**
   * Update output list
   */
  function updateOutputList(config) {
    const outputListEl = document.getElementById('output-list');
    if (!outputListEl) return;

    const outputs = [];
    const activeTables = FlexViz.state.currentGraph?.tables || ['main'];

    // Collect output types per table
    activeTables.forEach(table => {
      if (config.output?.gcs_bucket) {
        outputs.push({
          id: `output-${table}-gcs`,
          icon: '💾',
          name: `GCS`,
          table: table
        });
      }

      if (config.output?.bq_sink && config.output.bq_sink.enabled) {
        outputs.push({
          id: `output-${table}-bigquery`,
          icon: '📊',
          name: `BigQuery`,
          table: table
        });
      }

      if (config.loopback && Array.isArray(config.loopback)) {
        config.loopback.forEach(lb => {
          if (lb.table === table || !lb.table) {
            outputs.push({
              id: `output-${table}-kafka`,
              icon: '📤',
              name: `Kafka`,
              table: table
            });
          }
        });
      }
    });

    // Remove duplicates
    const uniqueOutputs = outputs.filter((v, i, a) =>
      a.findIndex(t => t.id === v.id) === i
    );

    const outputsHtml = uniqueOutputs.map(output => `
      <div class="flex items-center space-x-2 p-2 rounded hover:bg-gray-100 cursor-pointer stage-list-item"
           data-node-id="${output.id}">
        <span class="text-base">${output.icon}</span>
        <span class="text-sm flex-1">${escapeHtml(output.name)}</span>
        <span class="text-xs text-gray-500">${escapeHtml(output.table)}</span>
      </div>
    `).join('');

    outputListEl.innerHTML = outputsHtml;

    // Add click handlers
    outputListEl.querySelectorAll('.stage-list-item').forEach(item => {
      item.addEventListener('click', function() {
        const nodeId = this.getAttribute('data-node-id');
        highlightNode(nodeId);
      });
    });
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
          <span class="text-xs text-gray-500">${escapeHtml(stage.target_table || 'main')}</span>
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
   * Update bootstrap info
   */
  function updateBootstrapInfo(config) {
    const bootstrapEl = document.getElementById('bootstrap-info');
    if (!bootstrapEl) return;

    if (!config.state_bootstrap) {
      bootstrapEl.classList.add('hidden');
      return;
    }

    const bootstrap = config.state_bootstrap;
    const loadCount = (bootstrap.loads || []).length;
    const tableLoads = (bootstrap.loads || []).filter(l => l.target_table).length;
    const stageLoads = (bootstrap.loads || []).filter(l => l.target && !l.target_table).length;

    const html = `
      <div class="text-xs">
        <div class="flex items-center space-x-1 mb-1">
          <span class="text-lg">🚀</span>
          <span class="font-semibold text-purple-700">State Bootstrap</span>
        </div>
        <div class="text-gray-600 pl-6 space-y-0.5">
          <div>Source: <span class="font-mono text-purple-600">${escapeHtml(bootstrap.source)}</span></div>
          <div>Loads: <span class="font-medium">${loadCount}</span></div>
          ${tableLoads > 0 ? `<div class="text-xs text-gray-500">→ ${tableLoads} state table${tableLoads !== 1 ? 's' : ''}</div>` : ''}
          ${stageLoads > 0 ? `<div class="text-xs text-gray-500">→ ${stageLoads} stage${stageLoads !== 1 ? 's' : ''}</div>` : ''}
        </div>
      </div>
    `;

    bootstrapEl.innerHTML = html;
    bootstrapEl.classList.remove('hidden');
  }

  /**
   * Update state tables list
   */
  function updateStateTableList(config) {
    const stateTableEl = document.getElementById('state-table-list');
    const stateTableSection = document.getElementById('state-table-section');
    if (!stateTableEl || !stateTableSection) return;

    if (!config.state_tables || config.state_tables.length === 0) {
      stateTableSection.classList.add('hidden');
      return;
    }

    const items = config.state_tables.map((table, idx) => {
      const keyStr = Array.isArray(table.key) ? table.key.join(', ') : String(table.key || '');
      const colCount = Array.isArray(table.columns) ? table.columns.length : 0;

      return `
        <div class="text-xs border-l-2 border-orange-300 pl-2 py-1">
          <div class="font-semibold text-orange-700 flex items-center space-x-1">
            <span>🗄️</span>
            <span>${escapeHtml(table.name)}</span>
          </div>
          <div class="text-gray-600 text-xs mt-0.5 space-y-0.5">
            <div>Key: <span class="font-mono text-xs">[${escapeHtml(keyStr)}]</span></div>
            <div>Columns: <span class="font-medium">${colCount}</span></div>
            ${table.ttl_secs ? `<div class="text-xs text-gray-500">TTL: ${table.ttl_secs}s</div>` : ''}
          </div>
        </div>
      `;
    }).join('');

    stateTableEl.innerHTML = items;
    stateTableSection.classList.remove('hidden');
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
