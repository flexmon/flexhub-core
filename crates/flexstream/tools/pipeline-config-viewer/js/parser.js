(function() {
  'use strict';

  /**
   * Parse YAML text into internal model
   * @param {string} yamlText - YAML configuration text
   * @returns {{ config: object, graph: object }} - Parsed config and graph model
   * @throws {Error} - Parse or validation errors
   */
  function parseYAML(yamlText) {
    // Step 1: Parse YAML
    let config;
    try {
      config = jsyaml.load(yamlText);
    } catch (e) {
      throw new Error(`YAML parse error: ${e.message}`);
    }

    // Step 2: Validate required fields
    validateConfig(config);

    // Step 3: Build graph model
    const graph = buildGraph(config);

    return { config, graph };
  }

  /**
   * Validate configuration has required fields
   */
  function validateConfig(config) {
    if (!config.name) {
      throw new Error('Missing required field: name');
    }
    if (!config.source) {
      throw new Error('Missing required field: source');
    }
    if (!config.output) {
      throw new Error('Missing required field: output');
    }
    if (!Array.isArray(config.stages)) {
      config.stages = [];  // Allow empty stages array
    }
  }

  /**
   * Detect all table names in the pipeline
   */
  function detectTables(stages) {
    const tables = new Set(['main']);  // Default table

    stages.forEach(stage => {
      // route_by_field creates new tables
      if (stage.type === 'route_by_field') {
        if (stage.known_values) {
          stage.known_values.forEach(v => tables.add(v));
        }
        if (stage.fallback) {
          tables.add(stage.fallback);
        }
      }

      // fan_out creates new tables
      if (stage.type === 'fan_out' && stage.targets) {
        stage.targets.forEach(t => {
          if (t.name) tables.add(t.name);
        });
      }

      // json_unnest can create sub-tables
      if (stage.type === 'json_unnest' && stage.target_table) {
        tables.add(stage.target_table);
      }

      // Any stage with target_table creates that table
      if (stage.target_table) {
        tables.add(stage.target_table);
      }
    });

    return Array.from(tables);
  }

  /**
   * Build graph model from config
   */
  function buildGraph(config) {
    const nodes = [];
    const edges = [];
    const tables = detectTables(config.stages);

    // Track which tables are currently active (contributing rows)
    const activeTables = new Set(['main']);

    // Create primary source node
    const sourceNode = {
      id: 'source-primary',
      type: 'source',
      data: config.source,
      table: null,  // Feeds all tables
      label: config.source.topic_name || config.source.topic_id || 'Kafka Source'
    };
    nodes.push(sourceNode);

    // Create union source nodes (contribute rows to primary stream)
    let unionSourceNodes = [];
    if (config.union_sources && Array.isArray(config.union_sources)) {
      config.union_sources.forEach((unionSource, idx) => {
        const unionId = `source-union-${idx}`;
        const unionNode = {
          id: unionId,
          type: 'union_source',
          data: unionSource,
          table: null,
          label: unionSource.topic_name || unionSource.topic_id || `Union ${idx+1}`
        };
        nodes.push(unionNode);
        unionSourceNodes.push(unionId);
      });
    }

    // Create secondary source nodes (from sources: array - for joins, not union)
    // These are Kafka sources with aliases that get referenced in join stages
    const secondarySourceMap = new Map();
    if (config.sources && Array.isArray(config.sources)) {
      config.sources.forEach((source, idx) => {
        if (source.alias) {
          const sourceId = `source-secondary-${source.alias}`;
          const label = source.alias + (source.topic_name ? `\n(${source.topic_name})` : '');
          const secondaryNode = {
            id: sourceId,
            type: 'secondary_source',
            data: source,
            table: null,
            label: label
          };
          nodes.push(secondaryNode);
          secondarySourceMap.set(source.alias, sourceId);
        }
      });
    }

    // Track last node per table for edge creation
    const lastNodePerTable = {};
    activeTables.forEach(table => {
      lastNodePerTable[table] = 'source-primary';
    });

    let stageCounter = 0;

    // Create stage nodes and edges
    config.stages.forEach((stage, idx) => {
      const nodeId = `stage-${stageCounter++}`;
      const targetTable = stage.target_table || (activeTables.size === 1 ? Array.from(activeTables)[0] : 'main');
      const stageDef = window.getStageDefinition(stage.type) || { name: stage.type, icon: '❓' };

      // Build label (no icon to avoid clutter - icon shows in details panel)
      let label = stageDef.name;

      // Add key config to label
      const isMapper = !!(stage.mappers && Array.isArray(stage.mappers));
      if (isMapper) {
        label += `\n${stage.mappers.length} mapper${stage.mappers.length !== 1 ? 's' : ''} ▶`;
      } else if (stage.type === 'table_merge' && stage.source_tables) {
        label += `\n${stage.source_tables.join(' + ')}`;
      } else if (stage.type === 'route_by_field' && stage.field) {
        label += `\nby ${stage.field}`;
      } else if (stage.type === 'column_select' && stage.columns) {
        label += `\n${stage.columns.length} cols`;
      } else if (stage.type === 'map_extract' && stage.source) {
        label += `\nfrom ${stage.source}`;
      } else if (stage.type === 'avro_decode' && stage.avro_fields) {
        label += `\n${stage.avro_fields.length} fields`;
      } else if (stage.type === 'enrich' && stage.alias) {
        label += `\n← ${stage.alias}`;
      } else if (stage.type === 'join' && stage.joins && stage.joins.length > 0) {
        label += `\n→ ${stage.joins[0].alias || 'join'}`;
      } else if (stage.type === 'fan_out' && stage.targets) {
        label += `\n→ ${stage.targets.length} tables`;
      }

      const node = {
        id: nodeId,
        type: stage.type,
        data: stage,
        table: targetTable,
        label: label,
        isMapper: isMapper,
        mappers: isMapper ? stage.mappers : null
      };
      nodes.push(node);

      // Connect union sources to first stage (usually avro_decode)
      if (idx === 0 && unionSourceNodes.length > 0) {
        unionSourceNodes.forEach(unionId => {
          edges.push({
            id: `${unionId}-${nodeId}`,
            source: unionId,
            target: nodeId,
            table: 'main',
            edgeType: 'union'
          });
        });
      }

      // Create edge from previous node(s)
      // Special handling for table_merge - it merges multiple tables into one
      if (stage.type === 'table_merge' && stage.source_tables && Array.isArray(stage.source_tables)) {
        // Connect from all source tables to this merge node
        stage.source_tables.forEach(sourceTable => {
          const prevNodeId = lastNodePerTable[sourceTable];
          if (prevNodeId) {
            const showLabel = stage.source_tables.length > 1;
            edges.push({
              id: `${prevNodeId}-${nodeId}-${sourceTable}`,
              source: prevNodeId,
              target: nodeId,
              table: sourceTable,
              label: showLabel ? `[${sourceTable}]` : ''
            });
          }
        });
      }
      // If stage has target_table, only connect to that specific table
      else if (targetTable && activeTables.has(targetTable)) {
        // This stage operates on a specific table only
        const prevNodeId = lastNodePerTable[targetTable];
        if (prevNodeId) {
          // Show label when we have multiple branches (activeTables.size > 1)
          const showLabel = activeTables.size > 1 && targetTable !== 'main';
          edges.push({
            id: `${prevNodeId}-${nodeId}`,
            source: prevNodeId,
            target: nodeId,
            table: targetTable,
            label: showLabel ? `[${targetTable}]` : ''
          });
        }
      } else if (!targetTable || targetTable === 'main') {
        // This stage operates on all active tables
        activeTables.forEach(table => {
          const prevNodeId = lastNodePerTable[table];
          if (prevNodeId) {
            const edgeId = `${prevNodeId}-${nodeId}-${table}`;
            // Show label when we have multiple branches
            const showLabel = activeTables.size > 1 && table !== 'main';
            edges.push({
              id: edgeId,
              source: prevNodeId,
              target: nodeId,
              table: table,
              label: showLabel ? `[${table}]` : ''
            });
          }
        });
      }

      // Update activeTables based on stage type
      if (stage.type === 'table_merge' && stage.source_tables) {
        // table_merge merges multiple tables into one target table
        activeTables.clear();
        const mergedTable = stage.target_table || 'main';
        activeTables.add(mergedTable);
        lastNodePerTable[mergedTable] = nodeId;
      } else if (stage.type === 'route_by_field') {
        // route_by_field creates new tables and branches the flow
        if (stage.target_table) {
          // This route_by_field operates on ONE specific table only
          // Remove that table and add the new split tables
          activeTables.delete(stage.target_table);
          if (stage.known_values) {
            stage.known_values.forEach(v => activeTables.add(v));
          }
          if (stage.fallback) {
            activeTables.add(stage.fallback);
          }
          // Update last node for new tables only
          const newTables = new Set(stage.known_values || []);
          if (stage.fallback) newTables.add(stage.fallback);
          newTables.forEach(table => {
            lastNodePerTable[table] = nodeId;
          });
        } else {
          // This route_by_field operates on ALL active tables (usually just 'main')
          activeTables.clear();
          if (stage.known_values) {
            stage.known_values.forEach(v => activeTables.add(v));
          }
          if (stage.fallback) {
            activeTables.add(stage.fallback);
          }
          // Update last node for all new tables
          activeTables.forEach(table => {
            lastNodePerTable[table] = nodeId;
          });
        }
      } else if (stage.type === 'fan_out' && stage.targets) {
        // fan_out creates new tables
        activeTables.clear();
        stage.targets.forEach(t => {
          if (t.name) {
            activeTables.add(t.name);
            lastNodePerTable[t.name] = nodeId;
          }
        });
      } else if (stage.target_table && activeTables.has(stage.target_table)) {
        // This stage operates on a specific branch only
        // Update last node for just that table
        lastNodePerTable[stage.target_table] = nodeId;
      } else if (stage.target_table && !activeTables.has(stage.target_table)) {
        // This is a table rename/assignment (not route_by_field branching)
        // Replace 'main' with the new table name
        if (activeTables.has('main') && activeTables.size === 1) {
          activeTables.delete('main');
          activeTables.add(stage.target_table);
          lastNodePerTable[stage.target_table] = nodeId;
        }
      } else {
        // Regular stage without target_table - operates on all active tables
        activeTables.forEach(table => {
          lastNodePerTable[table] = nodeId;
        });
      }

      // Add secondary source nodes for enrichments
      if (stage.type === 'enrich' || stage.type === 'array_enrich') {
        const dataset = stage.dataset || 'unknown';
        const table = stage.table || 'unknown';
        const sourceId = `bq-source-${dataset}-${table}-${idx}`;

        const bqNode = {
          id: sourceId,
          type: 'bq_source',
          data: { dataset, table, project: stage.project },
          table: null,
          label: `${dataset}.${table}`
        };
        nodes.push(bqNode);

        // Connect BigQuery source to enrich stage
        edges.push({
          id: `${sourceId}-${nodeId}`,
          source: sourceId,
          target: nodeId,
          table: null,
          edgeType: 'enrichment'
        });
      }

      // Add secondary source nodes for joins
      if (stage.type === 'join' && stage.joins) {
        stage.joins.forEach((join, joinIdx) => {
          if (join.alias || join.source) {
            const alias = join.alias || join.source;
            // Check if this source already exists from the sources: array
            let sourceId = secondarySourceMap.get(alias);

            if (!sourceId) {
              // Create a new secondary source node (for inline join sources)
              sourceId = `join-source-${alias}-${idx}-${joinIdx}`;
              const joinNode = {
                id: sourceId,
                type: 'secondary_source',
                data: join,
                table: null,
                label: alias
              };
              nodes.push(joinNode);
            }

            edges.push({
              id: `${sourceId}-${nodeId}`,
              source: sourceId,
              target: nodeId,
              table: null,
              edgeType: 'join'
            });
          }
        });
      }

      // Add temporal join sources (supports both formats)
      if (stage.type === 'temporal_join') {
        // Format 1: joins array (like regular join)
        if (stage.joins && Array.isArray(stage.joins)) {
          stage.joins.forEach((join, joinIdx) => {
            if (join.alias || join.source) {
              const alias = join.alias || join.source;
              // Check if this source already exists from the sources: array
              let sourceId = secondarySourceMap.get(alias);

              if (!sourceId) {
                // Create a new temporal source node (for inline temporal join sources)
                sourceId = `temporal-source-${alias}-${idx}-${joinIdx}`;
                const tjNode = {
                  id: sourceId,
                  type: 'temporal_source',
                  data: join,
                  table: null,
                  label: alias
                };
                nodes.push(tjNode);
              }

              edges.push({
                id: `${sourceId}-${nodeId}`,
                source: sourceId,
                target: nodeId,
                table: null,
                edgeType: 'temporal_join'
              });
            }
          });
        }
        // Format 2: top-level source/alias
        else if (stage.source || stage.alias) {
          const alias = stage.alias || stage.source;
          // Check if this source already exists from the sources: array
          let sourceId = secondarySourceMap.get(alias);

          if (!sourceId) {
            // Create a new temporal source node
            sourceId = `temporal-source-${alias}-${idx}`;
            const tjNode = {
              id: sourceId,
              type: 'temporal_source',
              data: stage,
              table: null,
              label: alias
            };
            nodes.push(tjNode);
          }

          edges.push({
            id: `${sourceId}-${nodeId}`,
            source: sourceId,
            target: nodeId,
            table: null,
            edgeType: 'temporal_join'
          });
        }
      }
    });

    // Create output nodes
    const outputNodes = [];
    const outputEdges = [];

    activeTables.forEach(table => {
      const lastNode = lastNodePerTable[table];
      if (lastNode) {
        // Create one output node per output type
        const outputTypes = [];

        if (config.output.gcs_bucket) {
          outputTypes.push({ type: 'gcs', label: '💾 GCS' });
        }

        if (config.output.bq_sink && config.output.bq_sink.enabled) {
          outputTypes.push({ type: 'bigquery', label: '📊 BigQuery' });
        }

        if (config.loopback && Array.isArray(config.loopback)) {
          config.loopback.forEach(lb => {
            if (lb.table === table || !lb.table) {
              outputTypes.push({ type: 'kafka', label: '📤 Kafka' });
            }
          });
        }

        // Remove duplicates
        const uniqueOutputs = outputTypes.filter((v, i, a) =>
          a.findIndex(t => t.type === v.type) === i
        );

        uniqueOutputs.forEach(output => {
          const outputId = `output-${table}-${output.type}`;

          // Check if this output node already exists
          if (!outputNodes.find(n => n.id === outputId)) {
            outputNodes.push({
              id: outputId,
              type: 'output',
              data: { table, outputType: output.type },
              table: table,
              label: `[${table}]\n${output.label}`
            });

            const showLabel = Array.from(activeTables).length > 1 && table !== 'main';
            outputEdges.push({
              id: `${lastNode}-${outputId}`,
              source: lastNode,
              target: outputId,
              table: table,
              label: showLabel ? `[${table}]` : ''
            });
          }
        });
      }
    });

    // Create state table nodes
    const stateTableNodes = [];
    const stateTableMap = new Map();  // name → nodeId
    if (config.state_tables && Array.isArray(config.state_tables)) {
      config.state_tables.forEach((table, idx) => {
        const tableId = `state-table-${table.name}`;
        stateTableMap.set(table.name, tableId);

        const keyStr = Array.isArray(table.key) ? table.key.join(', ') : String(table.key || '');
        const colStr = Array.isArray(table.columns) ? table.columns.join(', ') : String(table.columns || '');

        stateTableNodes.push({
          id: tableId,
          type: 'state_table',
          data: table,
          table: null,
          label: `${table.name}\nkey: [${keyStr}]\ncolumns: [${colStr}]`
        });
      });
    }

    // Create state bootstrap node
    let bootstrapNode = null;
    const bootstrapEdges = [];
    if (config.state_bootstrap) {
      const bootstrapId = 'state-bootstrap';
      bootstrapNode = {
        id: bootstrapId,
        type: 'state_bootstrap',
        data: config.state_bootstrap,
        table: null,
        label: `Bootstrap\n${config.state_bootstrap.source} → ${(config.state_bootstrap.loads || []).length} loads`
      };

      // Create edges from bootstrap to state tables (for loads with target_table)
      if (config.state_bootstrap.loads && Array.isArray(config.state_bootstrap.loads)) {
        config.state_bootstrap.loads.forEach((load, idx) => {
          if (load.target_table && stateTableMap.has(load.target_table)) {
            const targetId = stateTableMap.get(load.target_table);
            bootstrapEdges.push({
              id: `${bootstrapId}-${targetId}`,
              source: bootstrapId,
              target: targetId,
              table: null,
              label: (load.tables && load.tables.length) ? `${load.tables.length} tables` : ''
            });
          }
          // For loads with target (stage name), we'll create an edge to the stage
          if (load.target && !load.target_table) {
            // Find the stage node whose type matches the load target
            const targetStage = nodes.find(n => n.type === load.target);
            if (targetStage) {
              bootstrapEdges.push({
                id: `${bootstrapId}-${targetStage.id}`,
                source: bootstrapId,
                target: targetStage.id,
                table: null,
                label: load.role ? `${load.role}` : ''
              });
            }
          }
        });
      }
    }

    // Create edges from stages to state tables (when stages reference them)
    const stateTableEdges = [];
    nodes.forEach(node => {
      if (node.data) {
        // a stage referencing a state table via `resource_table`
        if (node.data.resource_table && stateTableMap.has(node.data.resource_table)) {
          const tableId = stateTableMap.get(node.data.resource_table);
          stateTableEdges.push({
            id: `${tableId}-${node.id}`,
            source: tableId,
            target: node.id,
            table: null,
            label: 'resources',
            edgeType: 'state_table'
          });
        }
        // a stage referencing a state table via `relationship_table`
        if (node.data.relationship_table && stateTableMap.has(node.data.relationship_table)) {
          const tableId = stateTableMap.get(node.data.relationship_table);
          stateTableEdges.push({
            id: `${tableId}-${node.id}-rel`,
            source: tableId,
            target: node.id,
            table: null,
            label: 'relationships',
            edgeType: 'state_table'
          });
        }
        // enrich.state_table
        if (node.data.state_table && stateTableMap.has(node.data.state_table)) {
          const tableId = stateTableMap.get(node.data.state_table);
          stateTableEdges.push({
            id: `${tableId}-${node.id}`,
            source: tableId,
            target: node.id,
            table: null,
            label: 'read',
            edgeType: 'state_table'
          });
        }
      }
    });

    // Add state table and bootstrap nodes
    if (bootstrapNode) nodes.push(bootstrapNode);
    nodes.push(...stateTableNodes);
    edges.push(...bootstrapEdges);
    edges.push(...stateTableEdges);

    // Add output nodes and edges
    nodes.push(...outputNodes);
    edges.push(...outputEdges);

    // Debug: log edges with labels
    const edgesWithLabels = edges.filter(e => e.label);
    console.log(`Parser created ${edges.length} edges, ${edgesWithLabels.length} have labels`);
    if (edgesWithLabels.length > 0) {
      console.log('Edges with labels:', edgesWithLabels.map(e => ({ id: e.id, label: e.label })));
    }

    return { nodes, edges, tables };
  }

  function showLoading(message) {
    const overlay = document.getElementById('loading-overlay');
    if (overlay) {
      document.getElementById('loading-message').textContent = message || 'Loading...';
      overlay.classList.remove('hidden');
    }
  }

  function hideLoading() {
    const overlay = document.getElementById('loading-overlay');
    if (overlay) {
      overlay.classList.add('hidden');
    }
  }

  // Export to FlexViz namespace
  FlexViz.modules.parseYAML = parseYAML;
  FlexViz.modules.showLoading = showLoading;
  FlexViz.modules.hideLoading = hideLoading;

  console.log('Parser module loaded');
})();
