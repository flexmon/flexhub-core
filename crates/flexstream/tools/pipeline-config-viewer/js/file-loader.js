(function() {
  'use strict';

  const RECENT_FILES_KEY = 'flexviz_recent_files';
  const MAX_RECENT_FILES = 5;

  /**
   * Initialize file loading UI
   */
  function initFileLoader() {
    const dropOverlay = document.getElementById('drop-overlay');

    // Drag and drop handlers
    document.addEventListener('dragover', (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropOverlay.classList.remove('hidden');
    });

    document.addEventListener('dragleave', (e) => {
      // Only hide if leaving the window entirely
      if (e.target === document || e.relatedTarget === null) {
        dropOverlay.classList.add('hidden');
      }
    });

    document.addEventListener('drop', (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropOverlay.classList.add('hidden');

      const files = e.dataTransfer.files;
      if (files.length > 0) {
        loadFile(files[0]);
      }
    });

    // Prevent default drag behavior on overlay itself
    dropOverlay.addEventListener('dragover', (e) => {
      e.preventDefault();
    });

    dropOverlay.addEventListener('drop', (e) => {
      e.preventDefault();
      dropOverlay.classList.add('hidden');

      const files = e.dataTransfer.files;
      if (files.length > 0) {
        loadFile(files[0]);
      }
    });
  }

  /**
   * Load file and parse YAML
   */
  function loadFile(file) {
    const reader = new FileReader();

    reader.onload = function(event) {
      const yamlText = event.target.result;

      try {
        FlexViz.state.loadYAML(yamlText);

        // Save to recent files
        saveRecentFile(file.name, yamlText);

      } catch (e) {
        console.error('Error loading file:', e);
      }
    };

    reader.onerror = function() {
      alert('Error reading file');
    };

    reader.readAsText(file);
  }

  /**
   * Save file to recent files list
   */
  function saveRecentFile(filename, yamlText) {
    try {
      let recentFiles = JSON.parse(localStorage.getItem(RECENT_FILES_KEY) || '[]');

      // Remove if already exists (to move to top)
      recentFiles = recentFiles.filter(f => f.name !== filename);

      // Add to front
      recentFiles.unshift({
        name: filename,
        content: yamlText,
        timestamp: Date.now()
      });

      // Keep only MAX_RECENT_FILES
      recentFiles = recentFiles.slice(0, MAX_RECENT_FILES);

      localStorage.setItem(RECENT_FILES_KEY, JSON.stringify(recentFiles));
    } catch (e) {
      console.warn('Could not save to recent files:', e);
    }
  }

  /**
   * Get recent files
   */
  function getRecentFiles() {
    try {
      return JSON.parse(localStorage.getItem(RECENT_FILES_KEY) || '[]');
    } catch (e) {
      return [];
    }
  }

  // Export
  FlexViz.modules.initFileLoader = initFileLoader;
  FlexViz.modules.getRecentFiles = getRecentFiles;
  FlexViz.modules.loadFile = loadFile;

  console.log('File loader module loaded');
})();
