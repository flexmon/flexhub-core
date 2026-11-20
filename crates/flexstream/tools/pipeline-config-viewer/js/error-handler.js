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
