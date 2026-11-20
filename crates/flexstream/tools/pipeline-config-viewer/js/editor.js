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
