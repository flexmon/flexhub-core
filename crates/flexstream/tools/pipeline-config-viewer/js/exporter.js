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
   * Toast notification with icons and animations
   */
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

  // Export
  FlexViz.modules.exportYAML = exportYAML;
  FlexViz.modules.showToast = showToast;

  console.log('Exporter module loaded');
})();
