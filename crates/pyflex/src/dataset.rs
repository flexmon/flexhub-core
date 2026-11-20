//! FlexDataset — the main Python-facing class.
//!
//! Represents an opened Flex dataset with lazy evaluation.
//! Supports time-range filtering, column projection, and conversion
//! to PyArrow Tables (which Python-side wraps into Polars DataFrames).

use arrow::array::RecordBatch;
use once_cell::sync::Lazy;
use pyo3::prelude::*;
use pyo3::exceptions::PyRuntimeError;

use crate::manifest::*;

/// Global Tokio runtime — created once, shared across all .collect()/.sql()/flexdb() calls.
pub(crate) static RUNTIME: Lazy<tokio::runtime::Runtime> = Lazy::new(|| {
    tokio::runtime::Runtime::new().expect("Failed to create Tokio runtime")
});

/// FlexDataset — lazy handle to a Flex data source.
///
/// Call `.collect()` to materialize as a PyArrow Table,
/// or use `.time_range()` / `.select()` to filter first.
// Not extractable by value from Python (pyo3 ≥0.28 makes that opt-in).
#[pyclass(skip_from_py_object)]
#[derive(Clone)]
pub struct FlexDataset {
    manifest: FlexManifest,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: object_store::path::Path,
    time_filter: Option<(u64, u64)>,
    column_filter: Option<Vec<String>>,
}

impl FlexDataset {
    pub fn new(path: &str) -> anyhow::Result<Self> {
        let (store, prefix) = build_object_store(path)?;

        let rt = tokio::runtime::Runtime::new()?;
        let manifest = rt.block_on(FlexManifest::discover(path, store.clone(), &prefix))?;

        Ok(FlexDataset {
            manifest,
            store,
            prefix,
            time_filter: None,
            column_filter: None,
        })
    }
}

#[pymethods]
impl FlexDataset {
    /// Filter by time range. Accepts epoch seconds (int/str) or ISO dates ("2026-03-15").
    /// This prunes the file list using filename timestamps — zero data is read.
    #[pyo3(signature = (start, end))]
    fn time_range(&self, start: &str, end: &str) -> PyResult<FlexDataset> {
        let start_ts = parse_timestamp(start)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let end_ts = parse_timestamp(end)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let pruned = self.manifest.time_range(start_ts, end_ts);
        Ok(FlexDataset {
            manifest: pruned,
            store: self.store.clone(),
            prefix: self.prefix.clone(),
            time_filter: Some((start_ts, end_ts)),
            column_filter: self.column_filter.clone(),
        })
    }

    /// Select specific columns (projection pushdown).
    #[pyo3(signature = (*columns))]
    fn select(&self, columns: Vec<String>) -> FlexDataset {
        FlexDataset {
            manifest: self.manifest.clone(),
            store: self.store.clone(),
            prefix: self.prefix.clone(),
            time_filter: self.time_filter,
            column_filter: Some(columns),
        }
    }

    /// Return a query plan estimate WITHOUT executing.
    /// Shows file count, estimated size, and recommendations.
    fn explain(&self) -> String {
        let est = self.manifest.estimate();
        let mut out = format!("QueryPlan:\n");
        out += &format!("  Files to scan:  {} ({:.1} GB)\n", est.file_count,
            est.total_bytes as f64 / 1_073_741_824.0);
        out += &format!("  Est. memory:    ~{:.1} GB (after decompression)\n",
            est.est_memory_bytes as f64 / 1_073_741_824.0);

        if let Some((min_ts, max_ts)) = est.time_span {
            let days = (max_ts as f64 - min_ts as f64) / 86400.0;
            out += &format!("  Time span:      {:.0} days ({} → {})\n", days, min_ts, max_ts);
        }

        if self.time_filter.is_none() && est.file_count > 2000 {
            out += "  ⚠️  WARNING: No time filter — scanning full dataset\n";
            out += "  💡 Tip: Add .time_range(\"YYYY-MM-DD\", \"YYYY-MM-DD\") to limit scan\n";
        }

        if let Some(ref cols) = self.column_filter {
            out += &format!("  Columns:        {}\n", cols.join(", "));
        }

        out
    }

    /// Execute the query and return a PyArrow Table.
    /// Python-side wrapper converts this to a Polars DataFrame (zero-copy).
    #[pyo3(signature = (allow_full_scan=false))]
    fn to_arrow(&self, py: Python<'_>, allow_full_scan: bool) -> PyResult<Py<PyAny>> {
        let est = self.manifest.estimate();

        // Safety guardrail
        if !allow_full_scan && self.time_filter.is_none() && est.file_count > 10_000 {
            return Err(PyRuntimeError::new_err(format!(
                "Query would scan {} files ({:.1} GB). Use .time_range() to filter, \
                 or pass allow_full_scan=True to override.",
                est.file_count,
                est.total_bytes as f64 / 1_073_741_824.0,
            )));
        }

        let batches = self.read_batches()?;

        if batches.is_empty() {
            return Err(PyRuntimeError::new_err("No data files found"));
        }

        // Convert Vec<RecordBatch> → PyArrow Table
        let schema = batches[0].schema();
        let py_batches: Vec<Py<PyAny>> = batches.iter()
            .map(|b| crate::arrow_bridge::batch_to_py(py, &b))
            .collect::<Result<_, _>>()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let py_schema = crate::arrow_bridge::schema_to_py(py, &schema)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        let pyarrow = py.import("pyarrow")?;
        let table = pyarrow.getattr("Table")?
            .call_method1("from_batches", (py_batches, py_schema))?;

        Ok(table.into())
    }

    /// Execute and return a Polars DataFrame (convenience wrapper).
    /// Calls to_arrow() internally then converts via Polars.
    #[pyo3(signature = (allow_full_scan=false))]
    fn collect(&self, py: Python<'_>, allow_full_scan: bool) -> PyResult<Py<PyAny>> {
        let arrow_table = self.to_arrow(py, allow_full_scan)?;

        let polars = py.import("polars")?;
        let df = polars.call_method1("from_arrow", (arrow_table,))?;
        Ok(df.into())
    }

    /// Get the Arrow schema of this dataset (reads one file header).
    fn schema(&self) -> PyResult<String> {
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        if let Some(first_file) = self.manifest.files.first() {
            let store = self.store.clone();
            let path = object_store::path::Path::from(first_file.path.as_str());

            let bytes = rt.block_on(async {
                let result = store.get(&path).await?;
                result.bytes().await
            }).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            // Shard files are not gzip-compressed at the file level
            let raw = bytes.as_ref();
            let batch = flex_format::encode::decode_mfb_to_batch(raw)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(format!("{:?}", batch.schema()))
        } else {
            Err(PyRuntimeError::new_err("No files in dataset"))
        }
    }

    /// Efficiently retrieve the row counts for each partition by parsing their JSON headers natively.
    /// Bypasses the DataFusion decompression/evaluation engine, rendering counts essentially instantaneously.
    /// Returns a Polars DataFrame `["_epoch_start", "count"]`.
    #[pyo3(signature = ())]
    fn epoch_counts(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let store = self.store.clone();
        let files = self.manifest.files.clone();
        
        // Spawn async execution blocking on the static Tokio runtime thread
        let counts: Vec<(u64, u64)> = RUNTIME.block_on(async {
            use futures::StreamExt;
            
            // Concurrency limited to 50 concurrent fetch loops to avoid HTTP socket exhaustion
            let mut stream = futures::stream::iter(files).map(|file| {
                let s = store.clone();
                let ts = file.win_start.unwrap_or(0);
                async move {
                    let path = object_store::path::Path::from(file.path.as_str());
                    
                    // Fetch first 8 bytes (shard magic + json length; the header carries entity_count)
                    let header = match s.get_range(&path, 0_u64..8_u64).await {
                        Ok(b) => b,
                        Err(_) => return (ts, 0),
                    };
                    if header.len() < 8 || !matches!(&header[0..4], b"SHD3" | b"SHD4") {
                        return (ts, 0);
                    }
                    
                    use byteorder::{ByteOrder, LittleEndian};
                    let json_len = LittleEndian::read_u32(&header[4..8]) as u64;
                    
                    let json_bytes = match s.get_range(&path, 8_u64..(8_u64 + json_len)).await {
                        Ok(b) => b,
                        Err(_) => return (ts, 0),
                    };
                    
                    match serde_json::from_slice::<serde_json::Value>(&json_bytes) {
                        Ok(val) => {
                            let cnt = val["entity_count"].as_u64().unwrap_or(0);
                            (ts, cnt)
                        },
                        Err(_) => (ts, 0),
                    }
                }
            }).buffer_unordered(50);
            
            let mut res = Vec::new();
            while let Some(pair) = stream.next().await {
                res.push(pair);
            }
            res.sort_by_key(|a| a.0);
            res
        });

        // Pack directly into an Arrow batch bridging it into PyArrow then Polars
        let mut ts_builder = arrow::array::UInt64Builder::with_capacity(counts.len());
        let mut cnt_builder = arrow::array::UInt64Builder::with_capacity(counts.len());
        
        for (ts, count) in counts {
            ts_builder.append_value(ts);
            cnt_builder.append_value(count);
        }
        
        let ts_array = std::sync::Arc::new(ts_builder.finish()) as std::sync::Arc<dyn arrow::array::Array>;
        let cnt_array = std::sync::Arc::new(cnt_builder.finish()) as std::sync::Arc<dyn arrow::array::Array>;
        
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("_epoch_start", arrow::datatypes::DataType::UInt64, false),
            arrow::datatypes::Field::new("count", arrow::datatypes::DataType::UInt64, false),
        ]));
        
        let batch = arrow::record_batch::RecordBatch::try_new(schema.clone(), vec![ts_array, cnt_array])
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            
        let py_batches = vec![crate::arrow_bridge::batch_to_py(py, &batch).map_err(|e| PyRuntimeError::new_err(e.to_string()))?];
        let py_schema = crate::arrow_bridge::schema_to_py(py, &schema).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        
        let pyarrow = py.import("pyarrow")?;
        let table = pyarrow.getattr("Table")?.call_method1("from_batches", (py_batches, py_schema))?;
        
        let polars = py.import("polars")?;
        let df = polars.call_method1("from_arrow", (table,))?;
        Ok(df.into())
    }

    /// Dataset summary information (shown in Jupyter/REPL).
    fn __repr__(&self) -> String {
        let gb = self.manifest.total_bytes as f64 / 1_073_741_824.0;
        let mut out = format!(
            "FlexDataset: {}\n  Files: {} ({:.1} GB)",
            self.manifest.path,
            self.manifest.files.len(), gb,
        );
        if let Some((min, max)) = self.manifest.time_span {
            let days = (max as f64 - min as f64) / 86400.0;
            out += &format!("\n  Span:  {} → {} ({:.0} days)", min, max, days);
        }
        if let Some(ref tf) = self.time_filter {
            out += &format!("\n  Filter: {} → {}", tf.0, tf.1);
        }
        out
    }

    /// Number of files in the (possibly filtered) dataset.
    #[getter]
    fn file_count(&self) -> usize {
        self.manifest.files.len()
    }

    /// Total compressed bytes in the (possibly filtered) dataset.
    #[getter]
    fn total_bytes(&self) -> u64 {
        self.manifest.total_bytes
    }

    /// Time span as (min_epoch, max_epoch) tuple, or None.
    #[getter]
    fn time_span(&self) -> Option<(u64, u64)> {
        self.manifest.time_span
    }

    /// Execute a DataFusion SQL query against this dataset.
    /// The data is registered as a table named "data".
    ///
    /// When backend="flexdb", the query is delegated to a remote FlexDB instance
    /// for server-side execution with cached shards.
    ///
    /// Example: ds.sql("SELECT airline, SUM(incoming_octets) FROM data GROUP BY airline")
    /// Example: ds.sql("...", backend="flexdb", endpoint="http://flexdb:8090")
    #[pyo3(signature = (query, allow_full_scan=false, backend=None, endpoint=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: &str,
        allow_full_scan: bool,
        backend: Option<&str>,
        endpoint: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        // Route to FlexDB if requested
        if backend == Some("flexdb") {
            return crate::flexdb_client::flexdb_query_impl(py, query, None, endpoint);
        }

        let est = self.manifest.estimate();

        if !allow_full_scan && self.time_filter.is_none() && est.file_count > 10_000 {
            return Err(PyRuntimeError::new_err(format!(
                "Query would scan {} files ({:.1} GB). Use .time_range() to filter, \
                 or pass allow_full_scan=True to override.",
                est.file_count,
                est.total_bytes as f64 / 1_073_741_824.0,
            )));
        }

        let batches = self.read_batches()?;

        if batches.is_empty() {
            return Err(PyRuntimeError::new_err("No data files found"));
        }

        let schema = batches[0].schema();
        RUNTIME.block_on(async {
            use datafusion::prelude::*;
            use datafusion::datasource::MemTable;
            use std::sync::Arc;

            let ctx = SessionContext::new();
            crate::spatial_udfs::register_spatial_udfs(&ctx);
            let table = MemTable::try_new(schema.clone(), vec![batches])
                .map_err(|e| PyRuntimeError::new_err(format!("Table error: {}", e)))?;
            ctx.register_table("data", Arc::new(table))
                .map_err(|e| PyRuntimeError::new_err(format!("Register error: {}", e)))?;

            let df = ctx.sql(query).await
                .map_err(|e| PyRuntimeError::new_err(format!("SQL error: {}", e)))?;
            let result_batches = df.collect().await
                .map_err(|e| PyRuntimeError::new_err(format!("SQL execution error: {}", e)))?;

            if result_batches.is_empty() {
                // Return empty Polars DataFrame
                let polars = py.import("polars")?;
                let df = polars.getattr("DataFrame")?.call0()?;
                return Ok(df.into());
            }

            let result_schema = result_batches[0].schema();
            let py_batches: Vec<Py<PyAny>> = result_batches.iter()
                .map(|b| crate::arrow_bridge::batch_to_py(py, &b))
                .collect::<Result<_, _>>()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let py_schema = crate::arrow_bridge::schema_to_py(py, &result_schema)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let pyarrow = py.import("pyarrow")?;
            let table = pyarrow.getattr("Table")?
                .call_method1("from_batches", (py_batches, py_schema))?;

            // Convert to Polars DataFrame
            let polars = py.import("polars")?;
            let df = polars.call_method1("from_arrow", (table,))?;
            Ok(df.into())
        })
    }
}

// ── Internal: read and decode files ──

impl FlexDataset {
    fn read_batches(&self) -> PyResult<Vec<RecordBatch>> {
        let files = &self.manifest.files;
        let store = self.store.clone();

        // Read files concurrently with bounded parallelism
        let batches: Vec<RecordBatch> = RUNTIME.block_on(async {
            let mut all_batches = Vec::new();
            // println!("PyFlex dataset reading... files count: {}", files.len());

            let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(32));
            let mut handles = Vec::new();

            for file_entry in files {
                let store = store.clone();
                let path = object_store::path::Path::from(file_entry.path.as_str());
                let sem = semaphore.clone();

                let handle = tokio::spawn(async move {
                    let _permit = sem.acquire().await.unwrap();
                    let result = store.get(&path).await?;
                    let bytes = result.bytes().await?;

                    // Shard — universal columnar decoder
                    let batch = flex_format::encode::decode_mfb_to_batch(&bytes)?;
                    Ok::<Vec<RecordBatch>, anyhow::Error>(vec![batch])
                });

                handles.push(handle);
            }

            for handle in handles {
                match handle.await {
                    Ok(Ok(batches)) => all_batches.extend(batches),
                    Ok(Err(e)) => {
                        println!("Error reading file: {:?}", e);
                    }
                    Err(e) => {
                        println!("Task join error: {:?}", e);
                    }
                }
            }

            Ok::<Vec<RecordBatch>, anyhow::Error>(all_batches)
        }).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        Ok(batches)
    }
}
