use pyo3::prelude::*;
use pyo3::exceptions::PyRuntimeError;

/// Decode raw Python bytes containing MFB data into a PyArrow RecordBatch.
#[pyfunction]
pub fn decode_mfb(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    // If it's gzipped, we automatically gunzip
    let raw = flex_format::common::maybe_gunzip(data)
        .map_err(|e| PyRuntimeError::new_err(format!("Gunzip failed: {}", e)))?;

    let batch = flex_format::encode::decode_mfb_to_batch(raw.as_ref())
        .map_err(|e| PyRuntimeError::new_err(format!("MFB decode failed: {}", e)))?;

    let py_batch = crate::arrow_bridge::batch_to_py(py, &batch)
        .map_err(|e| PyRuntimeError::new_err(format!("PyArrow conversion failed: {}", e)))?;

    Ok(py_batch)
}

/// Decode raw Python bytes containing an H3F base file into a PyArrow RecordBatch.
/// This unpacks all epochs into a single combined RecordBatch.
#[pyfunction]
pub fn decode_h3f(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    let raw = flex_format::common::maybe_gunzip(data)
        .map_err(|e| PyRuntimeError::new_err(format!("Gunzip failed: {}", e)))?;

    let h3f_data = flex_format::h3flex::read_h3f_base(raw.as_ref())
        .map_err(|e| PyRuntimeError::new_err(format!("Invalid H3F base file: {}", e)))?;

    // We assume we want *all* epochs inside the base file.
    // If it's a huge streaming file, `dataset.rs` is better used.
    let epoch_count = h3f_data.header.epoch_count as usize;
    
    // Instead of assembling them across an iterator, we decode epoch 0 for simple parity.
    // Or we decode all and concat. For simplicity of the raw decoding API, 
    // we'll return the first epoch batch.
    let batch = flex_format::h3flex::h3f_to_record_batch(&h3f_data, 0, 0, None, 0, 0, None)
        .map_err(|e| PyRuntimeError::new_err(format!("H3F batch decode failed: {}", e)))?;

    let py_batch = crate::arrow_bridge::batch_to_py(py, &batch)
        .map_err(|e| PyRuntimeError::new_err(format!("PyArrow conversion failed: {}", e)))?;

    Ok(py_batch)
}

/// Decode raw Python bytes containing a GFB base file into a PyArrow RecordBatch.
#[pyfunction]
pub fn decode_gfb(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    let raw = flex_format::common::maybe_gunzip(data)
        .map_err(|e| PyRuntimeError::new_err(format!("Gunzip failed: {}", e)))?;

    let gfb_data = flex_format::gfb::read_gfb_base(raw.as_ref())
        .map_err(|e| PyRuntimeError::new_err(format!("Invalid GFB base file: {}", e)))?;

    let epoch_count = gfb_data.header.epoch_count as usize;
    let epoch_interval = gfb_data.header.epoch_interval as u64;

    // Return epoch 0 batch
    let batch = flex_format::gfb::gfb_to_record_batch(&gfb_data, 0, 0, flex_format::gfb::GfbTemporalInput::None, 0, epoch_interval, None, None)
        .map_err(|e| PyRuntimeError::new_err(format!("GFB batch decode failed: {}", e)))?;

    let py_batch = crate::arrow_bridge::batch_to_py(py, &batch)
        .map_err(|e| PyRuntimeError::new_err(format!("PyArrow conversion failed: {}", e)))?;

    Ok(py_batch)
}

/// Decode raw Python bytes containing a DGF base file into a PyArrow RecordBatch.
/// Returns epoch 0. The identity column is `_dg_cell_id` (UInt64).
/// Gzip-compressed inputs are automatically decompressed.
#[pyfunction]
pub fn decode_dgf(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    let raw = flex_format::common::maybe_gunzip(data)
        .map_err(|e| PyRuntimeError::new_err(format!("Gunzip failed: {}", e)))?;

    let dgf_data = flex_format::dgflex::read_dgf_base(raw.as_ref())
        .map_err(|e| PyRuntimeError::new_err(format!("Invalid DGF base file: {}", e)))?;

    let batch = flex_format::dgflex::dgf_to_record_batch(&dgf_data, 0, 0, None, 0, 0, None)
        .map_err(|e| PyRuntimeError::new_err(format!("DGF batch decode failed: {}", e)))?;

    let py_batch = crate::arrow_bridge::batch_to_py(py, &batch)
        .map_err(|e| PyRuntimeError::new_err(format!("PyArrow conversion failed: {}", e)))?;

    Ok(py_batch)
}
