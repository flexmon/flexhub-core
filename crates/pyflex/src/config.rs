//! Query guardrails — configurable safety limits for scan operations.

use pyo3::prelude::*;

/// PyFlex global configuration.
///
/// Controls safety limits for unbounded queries and interactive prompts.
///
/// Examples:
///     import pyflex
///     pyflex.config.max_scan_files = 20_000
///     pyflex.config.interactive = False
// Not extractable by value from Python (pyo3 ≥0.28 makes that opt-in).
#[pyclass(skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyFlexConfig {
    /// Maximum files to scan without `allow_full_scan=True`. Default: 10,000
    #[pyo3(get, set)]
    pub max_scan_files: usize,

    /// Maximum scan size in GB without override. Default: 50.0
    #[pyo3(get, set)]
    pub max_scan_gb: f64,

    /// File count above which a warning is printed. Default: 2,000
    #[pyo3(get, set)]
    pub warn_threshold_files: usize,

    /// Whether to show interactive prompts (auto-detected from tty/Jupyter). Default: true
    #[pyo3(get, set)]
    pub interactive: bool,
}

#[pymethods]
impl PyFlexConfig {
    #[new]
    fn new() -> Self {
        PyFlexConfig {
            max_scan_files: 10_000,
            max_scan_gb: 50.0,
            warn_threshold_files: 2_000,
            interactive: true,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "PyFlexConfig(max_scan_files={}, max_scan_gb={:.1}, warn_threshold={}, interactive={})",
            self.max_scan_files, self.max_scan_gb, self.warn_threshold_files, self.interactive,
        )
    }
}
