//! Arrow ↔ pyarrow through the Arrow C Data Interface, without arrow's `pyarrow`
//! feature — which pins pyo3 to the version arrow (and so DataFusion) was built
//! with. This keeps pyo3 free to track new Python releases.
//!
//! * Rust → Python: batches go through the C stream interface (as arrow's own
//!   exporter does; a single exported struct array can lose schema metadata,
//!   apache/arrow#37669), schemas through the C schema interface.
//! * Python → Rust: the PyCapsule interface (`__arrow_c_array__`, pyarrow ≥ 14 and
//!   other Arrow libraries).

use std::ptr::addr_of;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchOptions, RecordBatchReader, StructArray};
use arrow::datatypes::{DataType, Schema};
use arrow::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods, PyTuple};

fn to_py_err(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(e.to_string())
}

/// A `pyarrow.RecordBatch` holding `batch` (shared, not copied).
pub fn batch_to_py(py: Python<'_>, batch: &RecordBatch) -> PyResult<Py<PyAny>> {
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
    let reader = reader_to_py(py, Box::new(reader))?;
    Ok(reader.call_method0("read_next_batch")?.unbind())
}

/// A `pyarrow.RecordBatchReader` over `reader`.
pub fn reader_to_py<'py>(py: Python<'py>, reader: Box<dyn RecordBatchReader + Send>) -> PyResult<Bound<'py, PyAny>> {
    let mut stream = FFI_ArrowArrayStream::new(reader);
    let ptr = &mut stream as *mut FFI_ArrowArrayStream;
    // pyarrow moves the stream out of `stream` (leaving it released).
    py.import("pyarrow")?.getattr("RecordBatchReader")?.call_method1("_import_from_c", (ptr as usize,))
}

/// A `pyarrow.Schema` equal to `schema`.
pub fn schema_to_py(py: Python<'_>, schema: &Schema) -> PyResult<Py<PyAny>> {
    let c_schema = FFI_ArrowSchema::try_from(schema).map_err(to_py_err)?;
    let ptr = addr_of!(c_schema) as usize;
    Ok(py.import("pyarrow")?.getattr("Schema")?.call_method1("_import_from_c", (ptr,))?.unbind())
}

/// A `RecordBatch` from any object implementing `__arrow_c_array__` with a struct
/// type (a `pyarrow.RecordBatch`, a Polars frame's batches, …). Shares the buffers.
pub fn batch_from_py(value: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    if !value.hasattr("__arrow_c_array__")? {
        return Err(PyTypeError::new_err("expected an Arrow record batch (an object with __arrow_c_array__, e.g. pyarrow.RecordBatch)"));
    }
    let tuple = value.call_method0("__arrow_c_array__")?;
    let tuple = tuple.cast::<PyTuple>().map_err(|_| PyTypeError::new_err("__arrow_c_array__ must return a tuple"))?;
    let schema_capsule = tuple.get_item(0)?;
    let array_capsule = tuple.get_item(1)?;
    // pointer_checked verifies each capsule's name (Arrow PyCapsule interface).
    let schema_ptr = schema_capsule.cast::<PyCapsule>()?.pointer_checked(Some(c"arrow_schema"))?;
    let array_ptr = array_capsule.cast::<PyCapsule>()?.pointer_checked(Some(c"arrow_array"))?;

    // SAFETY: the named capsules hold an ArrowSchema / ArrowArray. `from_raw` moves
    // the array out, leaving the capsule's copy released, so the producer's
    // destructor won't free it twice.
    let schema = unsafe { schema_ptr.cast::<FFI_ArrowSchema>().as_ref() };
    let array = unsafe { FFI_ArrowArray::from_raw(array_ptr.cast().as_ptr()) };
    let mut data = unsafe { from_ffi(array, schema) }.map_err(to_py_err)?;
    if !matches!(data.data_type(), DataType::Struct(_)) {
        return Err(PyTypeError::new_err("expected a struct-typed Arrow array (a record batch)"));
    }
    data.align_buffers(); // some producers hand over unaligned buffers
    let rows = data.len();
    let (_, columns, nulls) = StructArray::from(data).into_parts();
    if nulls.is_some_and(|n| n.null_count() > 0) {
        return Err(PyValueError::new_err("a record batch's top-level struct can't have nulls"));
    }
    // The struct array drops schema metadata: take the schema from the capsule.
    let schema = Arc::new(Schema::try_from(schema).map_err(to_py_err)?);
    RecordBatch::try_new_with_options(schema, columns, &RecordBatchOptions::new().with_row_count(Some(rows))).map_err(to_py_err)
}
