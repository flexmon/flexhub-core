use pyo3::prelude::*;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::types::PyBytes;

/// Encode a PyArrow RecordBatch as a one-epoch MFB shard (SHD4).
#[pyfunction]
pub fn encode_mfb(py: Python<'_>, py_batch: Py<PyAny>) -> PyResult<Py<PyAny>> {
    let batch = crate::arrow_bridge::batch_from_py(py_batch.bind(py))
        .map_err(|e| PyValueError::new_err(format!("Invalid PyArrow RecordBatch: {}", e)))?;

    let bytes = flex_format::encode::encode_mfb_from_batch(&batch)
        .map_err(|e| PyRuntimeError::new_err(format!("MFB encode failed: {}", e)))?;

    let pybytes = PyBytes::new(py, &bytes);
    Ok(pybytes.into())
}

/// Encode a PyArrow RecordBatch as a shard (SHD4; docs/architecture/formats/shd4.md).
///
/// `epoch_count` and `entity_count` describe the rows (`epoch_count × entity_count`,
/// epoch-major), e.g. 1 epoch vs 60 epochs.
#[pyfunction]
#[pyo3(signature = (py_batch, epoch_count, entity_count, version=4))]
pub fn encode_shard(py: Python<'_>, py_batch: Py<PyAny>, epoch_count: u32, entity_count: u32, version: u8) -> PyResult<Py<PyAny>> {
    let batch = crate::arrow_bridge::batch_from_py(py_batch.bind(py))
        .map_err(|e| PyValueError::new_err(format!("Invalid PyArrow RecordBatch: {}", e)))?;

    let bytes = match version {
        4 => flex_format::shard::encode_shard(&batch, epoch_count, entity_count, flex_format::shard::ShardVersion::Shd4),
        3 => flex_format::shard::encode_shard(&batch, epoch_count, entity_count, flex_format::shard::ShardVersion::Shd3),
        v => return Err(PyValueError::new_err(format!("shard version must be 4 (or 3), got {v}"))),
    }
    .map_err(|e| PyRuntimeError::new_err(format!("SHD{version} shard encode failed: {e}")))?;

    let pybytes = PyBytes::new(py, &bytes);
    Ok(pybytes.into())
}
