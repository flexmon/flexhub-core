//! FlexDB remote client — sends SQL to FlexDB, receives Arrow IPC, returns Polars DataFrame.
//!
//! Zero-copy data path: FlexDB RecordBatch → Arrow IPC → reqwest bytes → ArrowReader → PyArrow → Polars
//! Exactly one copy (Arrow IPC decode). All subsequent conversions are pointer transfers.

use arrow::array::RecordBatch;
use arrow::ipc::reader::StreamReader;
use pyo3::prelude::*;
use pyo3::exceptions::PyRuntimeError;
use std::io::Cursor;

use crate::dataset::RUNTIME;

/// Default FlexDB endpoint
const DEFAULT_ENDPOINT: &str = "http://localhost:8090";

/// Query FlexDB and return a Polars DataFrame via Arrow IPC zero-copy.
///
/// Data path: FlexDB → Arrow IPC bytes → StreamReader → RecordBatch → PyArrow → Polars
pub fn flexdb_query_impl(py: Python<'_>, sql: &str, params: Option<Py<PyAny>>, endpoint: Option<&str>) -> PyResult<Py<PyAny>> {
    let url = format!("{}/query", endpoint.unwrap_or(DEFAULT_ENDPOINT));

    let mut params_ipc_b64 = None;
    if let Some(p) = params {
        use base64::{Engine as _, engine::general_purpose};
        use arrow::ipc::writer::StreamWriter;

        // Try downcasting to PyAny and calling from_pyarrow
        let bound = p.into_bound(py);
        let batch = crate::arrow_bridge::batch_from_py(&bound)
            .map_err(|e| PyRuntimeError::new_err(format!("Params must be a PyArrow RecordBatch: {}", e)))?;
        
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batch.schema())
                .map_err(|e| PyRuntimeError::new_err(format!("IPC init error: {}", e)))?;
            writer.write(&batch)
                .map_err(|e| PyRuntimeError::new_err(format!("IPC write error: {}", e)))?;
            writer.finish()
                .map_err(|e| PyRuntimeError::new_err(format!("IPC finish error: {}", e)))?;
        }
        params_ipc_b64 = Some(general_purpose::STANDARD.encode(&buf));
    }

    let batches = RUNTIME.block_on(async {
        let client = reqwest::Client::new();
        
        let mut body = serde_json::json!({
            "sql": sql,
            "format": "arrow",
        });
        if let Some(b64) = params_ipc_b64 {
            body.as_object_mut().unwrap().insert("params_ipc_b64".to_string(), serde_json::Value::String(b64));
        }

        let resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/vnd.apache.arrow.stream")
            .json(&body)
            .send()
            .await
            .map_err(|e| PyRuntimeError::new_err(format!("FlexDB connection error: {}", e)))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PyRuntimeError::new_err(format!(
                "FlexDB query error (HTTP {}): {}",
                status, body,
            )));
        }

        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| PyRuntimeError::new_err(format!("FlexDB read error: {}", e)))?;

        // If FlexDB returned JSON (e.g., empty result), handle gracefully
        if content_type.contains("application/json") {
            return Err(PyRuntimeError::new_err(
                "FlexDB returned JSON instead of Arrow IPC — query may have returned no results",
            ));
        }

        // Decode Arrow IPC stream → RecordBatches
        let cursor = Cursor::new(bytes.as_ref());
        let reader = StreamReader::try_new(cursor, None)
            .map_err(|e| PyRuntimeError::new_err(format!("Arrow IPC decode error: {}", e)))?;

        let batches: Vec<RecordBatch> = reader
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PyRuntimeError::new_err(format!("Arrow batch read error: {}", e)))?;

        Ok(batches)
    })?;

    if batches.is_empty() {
        let polars = py.import("polars")?;
        let df = polars.getattr("DataFrame")?.call0()?;
        return Ok(df.into());
    }

    // RecordBatch → PyArrow → Polars (zero-copy via C FFI)
    let schema = batches[0].schema();
    let py_batches: Vec<Py<PyAny>> = batches
        .iter()
        .map(|b| crate::arrow_bridge::batch_to_py(py, &b))
        .collect::<Result<_, _>>()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    let py_schema = crate::arrow_bridge::schema_to_py(py, &schema)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    let pyarrow = py.import("pyarrow")?;
    let table = pyarrow
        .getattr("Table")?
        .call_method1("from_batches", (py_batches, py_schema))?;

    let polars = py.import("polars")?;
    let df = polars.call_method1("from_arrow", (table,))?;
    Ok(df.into())
}

pub fn flexdb_query_arrow_impl(py: Python<'_>, sql: &str, params: Option<Py<PyAny>>, endpoint: Option<&str>) -> PyResult<Py<PyAny>> {
    let url = format!("{}/query", endpoint.unwrap_or(DEFAULT_ENDPOINT));

    let mut params_ipc_b64 = None;
    if let Some(p) = params {
        use base64::{Engine as _, engine::general_purpose};
        use arrow::ipc::writer::StreamWriter;

        // Try downcasting to PyAny and calling from_pyarrow
        let bound = p.into_bound(py);
        let batch = crate::arrow_bridge::batch_from_py(&bound)
            .map_err(|e| PyRuntimeError::new_err(format!("Params must be a PyArrow RecordBatch: {}", e)))?;
        
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batch.schema())
                .map_err(|e| PyRuntimeError::new_err(format!("IPC init error: {}", e)))?;
            writer.write(&batch)
                .map_err(|e| PyRuntimeError::new_err(format!("IPC write error: {}", e)))?;
            writer.finish()
                .map_err(|e| PyRuntimeError::new_err(format!("IPC finish error: {}", e)))?;
        }
        params_ipc_b64 = Some(general_purpose::STANDARD.encode(&buf));
    }

    let batches = RUNTIME.block_on(async {
        let client = reqwest::Client::new();
        
        let mut body = serde_json::json!({
            "sql": sql,
            "format": "arrow",
        });
        if let Some(b64) = params_ipc_b64 {
            body.as_object_mut().unwrap().insert("params_ipc_b64".to_string(), serde_json::Value::String(b64));
        }

        let resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/vnd.apache.arrow.stream")
            .json(&body)
            .send()
            .await
            .map_err(|e| PyRuntimeError::new_err(format!("FlexDB connection error: {}", e)))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PyRuntimeError::new_err(format!(
                "FlexDB query error (HTTP {}): {}",
                status, body,
            )));
        }

        let bytes = resp.bytes().await
            .map_err(|e| PyRuntimeError::new_err(format!("FlexDB read error: {}", e)))?;

        let cursor = Cursor::new(bytes.as_ref());
        let reader = StreamReader::try_new(cursor, None)
            .map_err(|e| PyRuntimeError::new_err(format!("Arrow IPC decode error: {}", e)))?;

        let batches: Vec<RecordBatch> = reader
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PyRuntimeError::new_err(format!("Arrow batch error: {}", e)))?;

        Ok(batches)
    })?;

    if batches.is_empty() {
        let pyarrow = py.import("pyarrow")?;
        let empty_table = pyarrow.getattr("table")?.call1(({},))?;
        return Ok(empty_table.into());
    }

    let schema = batches[0].schema();
    let py_batches: Vec<Py<PyAny>> = batches
        .iter()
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
