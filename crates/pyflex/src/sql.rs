//! Embedded DataFusion SQL interface for PyFlex.
//!
//! Provides `pyflex.execute_sql()` which registers Flex data sources
//! as DataFusion tables and returns results as PyArrow Tables.

use datafusion::prelude::*;
use pyo3::prelude::*;
use pyo3::exceptions::PyRuntimeError;

/// Execute a SQL query against Flex data and return a PyArrow Table.
pub fn execute_sql(py: Python<'_>, query: &str) -> PyResult<Py<PyAny>> {
    let rt = tokio::runtime::Runtime::new()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    rt.block_on(async {
        let ctx = SessionContext::new();

        let df = ctx.sql(query).await
            .map_err(|e| PyRuntimeError::new_err(format!("SQL error: {}", e)))?;

        let batches = df.collect().await
            .map_err(|e| PyRuntimeError::new_err(format!("SQL execution error: {}", e)))?;

        if batches.is_empty() {
            return Err(PyRuntimeError::new_err("Query returned no results"));
        }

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
    })
}
