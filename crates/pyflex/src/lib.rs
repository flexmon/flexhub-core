//! PyFlex — Zero-copy Python SDK for *Flex binary formats.
//!
//! Decodes MFB, GFB, and H3F files from GCS or local paths into
//! Arrow RecordBatches, exposed to Python via PyArrow interop.
//! Python-side wrapper converts to Polars DataFrames (zero-copy).
//!
//! Also provides a zero-copy FlexDB remote client that receives
//! Arrow IPC responses and converts directly to Polars.

use pyo3::prelude::*;

mod arrow_bridge;

pub mod manifest;
pub mod dataset;
mod sql;
mod config;
mod spatial_udfs;
mod flexdb_client;
mod encode;
mod decode;

/// Open a Flex dataset from a GCS or local path.
///
/// Returns a FlexDataset handle for lazy query building.
/// No data is read until `.collect()` or `.to_arrow()` is called.
///
/// Examples:
///     ds = pyflex.open("gs://my-bucket/data/level2-ipfix-usage-metrics-us/")
///     ds = pyflex.open("/local/path/to/data/")
#[pyfunction]
fn open(path: &str) -> PyResult<dataset::FlexDataset> {
    dataset::FlexDataset::new(path)
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))
}

/// Execute a SQL query against Flex data.
///
/// Uses DataFusion as the query engine.
///
/// Examples:
///     table = pyflex.execute_sql("SELECT * FROM flex('gs://...') WHERE _epoch_start >= 1700000000 LIMIT 10")
#[pyfunction]
fn execute_sql(py: Python<'_>, query: &str) -> PyResult<Py<PyAny>> {
    sql::execute_sql(py, query)
}

/// Query a remote FlexDB instance and return a Polars DataFrame.
///
/// Sends SQL to FlexDB via HTTP, receives Arrow IPC stream (zero-copy),
/// and converts to Polars DataFrame via C FFI.
///
/// Examples:
///     df = pyflex.flexdb("SELECT * FROM aircraft_tracks LIMIT 10")
///     df = pyflex.flexdb("SELECT * FROM demand LIMIT 10", endpoint="http://flexdb:8090")
#[pyfunction]
#[pyo3(signature = (sql, params=None, endpoint=None))]
fn flexdb(py: Python<'_>, sql: &str, params: Option<Py<PyAny>>, endpoint: Option<&str>) -> PyResult<Py<PyAny>> {
    flexdb_client::flexdb_query_impl(py, sql, params, endpoint)
}

/// Query a remote FlexDB instance and return a PyArrow Table.
///
/// Same as flexdb() but returns PyArrow Table instead of Polars DataFrame,
/// useful when you want Arrow-level control or plan to use with other Arrow
/// consumers.
#[pyfunction]
#[pyo3(signature = (sql, params=None, endpoint=None))]
fn flexdb_arrow(py: Python<'_>, sql: &str, params: Option<Py<PyAny>>, endpoint: Option<&str>) -> PyResult<Py<PyAny>> {
    flexdb_client::flexdb_query_arrow_impl(py, sql, params, endpoint)
}

/// PyFlex Python module.
#[pymodule]
fn pyflex(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(open, m)?)?;
    m.add_function(wrap_pyfunction!(execute_sql, m)?)?;
    m.add_function(wrap_pyfunction!(flexdb, m)?)?;
    m.add_function(wrap_pyfunction!(flexdb_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(encode::encode_mfb, m)?)?;
    m.add_function(wrap_pyfunction!(encode::encode_shard, m)?)?;
    m.add_function(wrap_pyfunction!(decode::decode_mfb, m)?)?;
    m.add_function(wrap_pyfunction!(decode::decode_h3f, m)?)?;
    m.add_function(wrap_pyfunction!(decode::decode_gfb, m)?)?;
    m.add_function(wrap_pyfunction!(decode::decode_dgf, m)?)?;
    m.add_class::<dataset::FlexDataset>()?;
    m.add_class::<config::PyFlexConfig>()?;
    Ok(())
}
