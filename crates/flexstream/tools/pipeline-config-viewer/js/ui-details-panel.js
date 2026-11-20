(function() {
  'use strict';

  let currentNodeId = null;

  /**
   * Show details panel for a node
   */
  function showDetailsPanel(nodeId) {
    if (!FlexViz.cy || !FlexViz.state.currentGraph) return;

    currentNodeId = nodeId;

    // Mapper child node — show traversal + column_map details
    if (FlexViz.mapperChildConfigs?.has(nodeId)) {
      showMapperChildDetails(FlexViz.mapperChildConfigs.get(nodeId));
      return;
    }

    // Find node in graph
    const node = FlexViz.state.currentGraph.nodes.find(n => n.id === nodeId);
    if (!node) return;

    // Get stage definition
    const stageDef = window.getStageDefinition(node.type);

    // Update header
    document.getElementById('detail-icon').textContent = stageDef.icon;
    document.getElementById('detail-title').textContent = stageDef.name;
    document.getElementById('detail-description').textContent = stageDef.description;

    // Build content based on stage type
    const contentHtml = buildDetailContent(node, stageDef);
    document.getElementById('detail-content').innerHTML = contentHtml;

    // Show panel (reset height in case it was expanded for a mapper)
    const panel = document.getElementById('details-panel');
    panel.style.maxHeight = '';
    panel.classList.remove('hidden');
  }

  /**
   * Hide details panel
   */
  function hideDetailsPanel() {
    const panel = document.getElementById('details-panel');
    panel.classList.add('hidden');
    panel.style.maxHeight = '';  // Reset to CSS default
    if (FlexViz.traversalCy) {
      FlexViz.traversalCy.destroy();
      FlexViz.traversalCy = null;
    }
    currentNodeId = null;
  }

  /**
   * Build detail content HTML based on stage data
   */
  function buildDetailContent(node, stageDef) {
    const data = node.data;
    let sections = [];

    // Only show table if not 'main' (since it's redundant for most stages)
    if (node.table && node.table !== 'main') {
      sections.push(`
        <div class="mb-2">
          <span class="text-xs font-semibold text-gray-600">Table: </span>
          <span class="text-xs font-medium text-blue-600">${escapeHtml(node.table)}</span>
        </div>
      `);
    }

    // Stage-specific fields
    if (stageDef.fields && stageDef.fields.length > 0) {
      const configItems = stageDef.fields
        .filter(field => data[field.name] !== undefined)
        .map(field => ({
          label: field.label,
          value: data[field.name],
          type: field.type
        }));

      if (configItems.length > 0) {
        const configHtml = configItems.map(item => {
          const value = formatFieldValue(item.value, item.type);
          const isBlock = value.startsWith('<pre');

          if (isBlock) {
            // Full-width for complex values
            return `
              <div class="mb-3">
                <div class="text-gray-600 text-xs mb-1">${escapeHtml(item.label)}:</div>
                ${value}
              </div>
            `;
          } else {
            // Two-column grid for simple values
            return `
              <dt class="text-gray-600">${escapeHtml(item.label)}:</dt>
              <dd class="font-medium">${value}</dd>
            `;
          }
        });

        // Separate simple and complex fields
        const simpleFields = configHtml.filter(h => !h.includes('<div class="mb-3">'));
        const complexFields = configHtml.filter(h => h.includes('<div class="mb-3">'));

        let configSection = '<div><h4 class="font-semibold text-gray-700 mb-2">Configuration</h4>';

        if (simpleFields.length > 0) {
          configSection += `<dl class="grid grid-cols-2 gap-2 text-sm mb-3">${simpleFields.join('')}</dl>`;
        }

        if (complexFields.length > 0) {
          configSection += complexFields.join('');
        }

        configSection += '</div>';
        sections.push(configSection);
      }
    }

    // Show ALL fields from the actual stage data (catches fields not in definition)
    const definedFieldNames = new Set(stageDef.fields ? stageDef.fields.map(f => f.name) : []);
    const allDataFields = Object.keys(data).filter(key =>
      !definedFieldNames.has(key) &&
      key !== 'type' &&
      key !== 'target_table' &&
      key !== 'columns' &&
      key !== 'key' &&
      data[key] !== undefined &&
      data[key] !== null
    );

    if (allDataFields.length > 0) {
      let additionalHtml = '<div><h4 class="font-semibold text-gray-700 mb-2">Additional Fields</h4>';
      const simpleAdditional = [];
      const complexAdditional = [];

      allDataFields.forEach(fieldName => {
        const value = formatFieldValue(data[fieldName]);
        const isBlock = value.startsWith('<pre');
        const label = fieldName.replace(/_/g, ' ').replace(/\b\w/g, l => l.toUpperCase());

        if (isBlock) {
          complexAdditional.push(`
            <div class="mb-3">
              <div class="text-gray-600 text-xs mb-1">${escapeHtml(label)}:</div>
              ${value}
            </div>
          `);
        } else {
          simpleAdditional.push(`
            <dt class="text-gray-600">${escapeHtml(label)}:</dt>
            <dd class="font-medium">${value}</dd>
          `);
        }
      });

      if (simpleAdditional.length > 0) {
        additionalHtml += `<dl class="grid grid-cols-2 gap-2 text-sm mb-3">${simpleAdditional.join('')}</dl>`;
      }

      if (complexAdditional.length > 0) {
        additionalHtml += complexAdditional.join('');
      }

      additionalHtml += '</div>';
      sections.push(additionalHtml);
    }

    // Special handling for common fields - but don't duplicate if already shown in Configuration
    const shownInConfig = stageDef.fields && stageDef.fields.some(f => f.name === 'columns');

    // Column mappings (for lag, avro_decode, derive, type_cast, etc.)
    if (data.columns && Array.isArray(data.columns) && !shownInConfig) {
      // Check if all columns are simple strings
      const allStrings = data.columns.every(col => typeof col === 'string');

      if (allStrings) {
        // Simple string list
        const columnsHtml = data.columns.map(col =>
          `<li class="text-sm">${escapeHtml(col)}</li>`
        ).join('');
        sections.push(`
          <div>
            <h4 class="font-semibold text-gray-700 mb-2">Columns</h4>
            <ul class="list-disc list-inside space-y-1">${columnsHtml}</ul>
          </div>
        `);
      } else {
        // Complex objects - use formatFieldValue
        const formattedValue = formatFieldValue(data.columns);
        sections.push(`
          <div>
            <h4 class="font-semibold text-gray-700 mb-2">Columns</h4>
            ${formattedValue}
          </div>
        `);
      }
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
      // Arrays of objects are the common case, not the exception: join keys,
      // unnests, aggregations, h3 levels and derived columns are all lists of
      // maps. String(v) on those yields a row of "[object Object]", so only the
      // all-scalar case gets the compact comma-joined form.
      if (value.every(v => v === null || typeof v !== 'object')) {
        return value.map(v => escapeHtml(String(v))).join(', ');
      }
      return block(JSON.stringify(value, null, 2));
    }

    if (typeof value === 'object') {
      return block(JSON.stringify(value, null, 2));
    }

    // A dimension enrich carries its whole BigQuery query here. Rendered inline
    // it overflows the two-column grid and loses its line breaks.
    const text = String(value);
    if (text.includes('\n') || text.length > 120) return block(text);

    return escapeHtml(text);
  }

  /**
   * Render a multi-line value that must keep its own formatting.
   */
  function block(text) {
    return '<pre class="text-xs whitespace-pre-wrap break-all bg-gray-50 rounded p-2 mt-1 max-h-64 overflow-auto">'
      + escapeHtml(text) + '</pre>';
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
   * Parse traversal steps into a graph model for rendering
   */
  function parseTraversalToGraph(traversal) {
    const nodesMap = new Map();
    const edges = [];

    function ensureNode(id, entityType) {
      if (!nodesMap.has(id)) {
        nodesMap.set(id, { id, entityType, extractedFields: [], isAlias: false });
      }
      return nodesMap.get(id);
    }

    traversal.forEach(step => {
      if (step.op === 'extract_field') {
        const node = ensureNode(step.from, step.from);
        const fieldLabel = step.alias ? `${step.field} → ${step.alias}` : step.field;
        node.extractedFields.push(fieldLabel);
      } else if ((step.op || '').startsWith('follow_')) {
        ensureNode(step.from, step.from);
        const targetId = step.alias || step.to;
        const targetNode = ensureNode(targetId, step.to);
        if (step.alias && step.alias !== step.to) {
          targetNode.isAlias = true;
        }

        const opShort = step.op.replace('follow_', '').replace(/_/g, ' ');
        let edgeLabel = opShort;
        if (step.where_field) edgeLabel += `\n[${step.where_value || ''}]`;
        if (step.where_context) edgeLabel += `\n[${step.where_context}]`;

        edges.push({
          id: `e-${step.from}-${targetId}-${edges.length}`,
          source: step.from,
          target: targetId,
          label: edgeLabel
        });
      }
    });

    return { nodes: Array.from(nodesMap.values()), edges };
  }

  /**
   * Render a mini Cytoscape traversal graph inside a container element
   */
  function renderTraversalMiniGraph(mapper, containerId) {
    // Destroy previous instance
    if (FlexViz.traversalCy) {
      FlexViz.traversalCy.destroy();
      FlexViz.traversalCy = null;
    }

    const { nodes, edges } = parseTraversalToGraph(mapper.traversal || []);

    const cyNodes = nodes.map(n => {
      let label = n.isAlias ? `${n.id}\n(${n.entityType})` : n.id;
      if (n.extractedFields.length > 0) label += `\n📤 ${n.extractedFields.length} fields`;
      return {
        data: { id: n.id, label, isAlias: n.isAlias, fieldCount: n.extractedFields.length },
        // Store fields for tooltip/click
        scratch: { fields: n.extractedFields }
      };
    });

    const cyEdges = edges.map(e => ({
      data: { id: e.id, source: e.source, target: e.target, label: e.label }
    }));

    FlexViz.traversalCy = cytoscape({
      container: document.getElementById(containerId),
      elements: [...cyNodes, ...cyEdges],
      style: [
        {
          selector: 'node',
          style: {
            'label': 'data(label)',
            'background-color': '#7c3aed',
            'color': '#fff',
            'font-size': '10px',
            'font-weight': 'bold',
            'text-wrap': 'wrap',
            'text-max-width': '110px',
            'text-valign': 'center',
            'text-halign': 'center',
            'width': 130,
            'height': 55,
            'shape': 'roundrectangle',
            'border-width': 2,
            'border-color': '#6d28d9'
          }
        },
        {
          selector: 'node[?isAlias]',
          style: {
            'background-color': '#a78bfa',
            'border-color': '#8b5cf6',
            'border-style': 'dashed'
          }
        },
        {
          selector: 'node[fieldCount > 0]',
          style: {
            'background-color': '#5b21b6',
            'border-color': '#4c1d95'
          }
        },
        {
          selector: 'edge',
          style: {
            'width': 2,
            'line-color': '#94a3b8',
            'target-arrow-color': '#94a3b8',
            'target-arrow-shape': 'triangle',
            'curve-style': 'bezier',
            'arrow-scale': 1.2,
            'label': 'data(label)',
            'font-size': '9px',
            'color': '#475569',
            'text-background-color': '#ffffff',
            'text-background-opacity': 0.9,
            'text-background-padding': '2px',
            'text-wrap': 'wrap',
            'text-max-width': '70px',
            'text-rotation': 'autorotate',
            'text-margin-y': -8
          }
        }
      ],
      layout: {
        name: 'dagre',
        rankDir: 'LR',
        nodeSep: 35,
        rankSep: 90,
        padding: 15
      }
    });

    // Click on traversal node to show extracted fields
    FlexViz.traversalCy.on('tap', 'node', function(evt) {
      const node = evt.target;
      const fields = node.scratch('fields') || [];
      if (fields.length > 0) {
        const fieldEl = document.getElementById('traversal-field-detail');
        if (fieldEl) {
          fieldEl.innerHTML = `<strong>${node.id()}</strong> extracts: ${fields.map(f => `<code class="text-xs bg-purple-50 px-1 rounded">${escapeHtml(f)}</code>`).join(', ')}`;
          fieldEl.classList.remove('hidden');
        }
      }
    });
  }

  /**
   * Show details for a named mapper (traversal graph + column_map)
   */
  function showMapperChildDetails(mapper) {
    document.getElementById('detail-icon').textContent = '🗺️';
    document.getElementById('detail-title').textContent = mapper.name;
    document.getElementById('detail-description').textContent =
      `Graph traversal — ${mapper.trigger_types?.length || 0} trigger types · ${mapper.traversal?.length || 0} steps · ${Object.keys(mapper.column_map || {}).length} output columns`;

    // Expand the details panel to show the graph
    const panel = document.getElementById('details-panel');
    panel.style.maxHeight = '75vh';

    let sections = [];

    // Trigger types
    if (mapper.trigger_types?.length) {
      const chips = mapper.trigger_types.map(t =>
        `<span class="inline-block px-2 py-0.5 bg-purple-100 text-purple-800 rounded text-xs mr-1 mb-1">${escapeHtml(t)}</span>`
      ).join('');
      sections.push(`<div><h4 class="font-semibold text-gray-700 mb-2">Trigger Types</h4><div class="flex flex-wrap">${chips}</div></div>`);
    }

    // Traversal mini-graph
    if (mapper.traversal?.length) {
      sections.push(`
        <div>
          <h4 class="font-semibold text-gray-700 mb-1">
            Traversal Graph
            <span class="text-gray-400 font-normal text-xs ml-1">(${mapper.traversal.length} steps · click a node to see extracted fields · dashed = alias)</span>
          </h4>
          <div id="traversal-mini-graph" style="height: 320px; border: 1px solid #e5e7eb; border-radius: 6px; background: #faf5ff;"></div>
          <div id="traversal-field-detail" class="hidden mt-1 p-2 bg-purple-50 rounded text-xs text-purple-900"></div>
        </div>
      `);
    }

    // Column map
    if (mapper.column_map && Object.keys(mapper.column_map).length) {
      const rows = Object.entries(mapper.column_map).map(([output, source]) => {
        const srcStr = Array.isArray(source) ? source.join(', ') : String(source);
        return `<tr class="border-b border-gray-100 hover:bg-gray-50">
          <td class="py-1 px-2 text-xs font-mono text-blue-700 whitespace-nowrap">${escapeHtml(output)}</td>
          <td class="py-1 px-2 text-xs text-gray-400">←</td>
          <td class="py-1 px-2 text-xs text-gray-700">${escapeHtml(srcStr)}</td>
        </tr>`;
      }).join('');

      sections.push(`
        <div>
          <h4 class="font-semibold text-gray-700 mb-2">Column Map <span class="text-gray-400 font-normal">(${Object.keys(mapper.column_map).length} columns)</span></h4>
          <div class="overflow-auto max-h-44 border border-gray-200 rounded">
            <table class="w-full text-left">
              <thead class="sticky top-0 bg-gray-50">
                <tr class="text-xs text-gray-500 uppercase">
                  <th class="py-1 px-2">output column</th>
                  <th class="py-1 px-2"></th>
                  <th class="py-1 px-2">source alias / field</th>
                </tr>
              </thead>
              <tbody>${rows}</tbody>
            </table>
          </div>
        </div>
      `);
    }

    document.getElementById('detail-content').innerHTML = sections.join('');
    panel.classList.remove('hidden');

    // Render traversal graph after DOM is updated
    if (mapper.traversal?.length) {
      requestAnimationFrame(() => renderTraversalMiniGraph(mapper, 'traversal-mini-graph'));
    }
  }

  /**
   * Initialize event handlers
   */
  function initDetailsPanel() {
    // Close button
    document.getElementById('btn-close-details').addEventListener('click', hideDetailsPanel);

    // View raw button - shows just this node's YAML
    document.getElementById('btn-view-raw').addEventListener('click', function() {
      if (!currentNodeId) return;

      const node = FlexViz.state.currentGraph.nodes.find(n => n.id === currentNodeId);
      if (!node) return;

      const yamlText = jsyaml.dump(node.data, { lineWidth: -1 });
      document.getElementById('full-yaml-content').textContent = yamlText;
      document.getElementById('full-yaml-modal').classList.remove('hidden');
    });
  }

  // Export
  FlexViz.modules.showDetailsPanel = showDetailsPanel;
  FlexViz.modules.hideDetailsPanel = hideDetailsPanel;
  FlexViz.modules.initDetailsPanel = initDetailsPanel;

  console.log('Details panel UI module loaded');
})();
