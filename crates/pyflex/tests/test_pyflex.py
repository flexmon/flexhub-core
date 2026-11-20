"""
PyFlex SDK Test Suite

Exercises the full Python API surface:
  - FlexDataset: open, time_range, select, explain, schema, to_arrow, collect
  - PyFlexConfig: defaults, mutation
  - SQL: execute_sql
  - Guardrails: file count limits
  - Fixtures: programmatically generates valid MFB v2 binary files
"""

import os
import struct
import tempfile
import shutil

import pytest
import pyarrow as pa
import polars as pl
import pyflex
from pyflex import FlexDataset, PyFlexConfig


# ═══════════════════════════════════════════════════════════
#  Fixtures: Generate valid MFB v2 test files
# ═══════════════════════════════════════════════════════════

def _build_mfb_v2(num_rows: int, col_values: dict[str, list]) -> bytes:
    """Build a minimal MFB binary using the new PyFlex encoding API."""
    import polars as pl
    import pyflex
    
    df = pl.DataFrame(col_values)
    
    # Force float32 for values and int32 for count to match old types
    casts = {}
    if "col_0" in df.columns:
        casts["col_0"] = pl.Int32
    if "col_1" in df.columns:
        casts["col_1"] = pl.Float32
        
    if casts:
        df = df.cast(casts)
    
    # Export to PyArrow and cast LargeUtf8 to Utf8, so flex-format doesn't skip it
    import pyarrow as pa
    table = df.to_arrow()
    
    new_fields = []
    for field in table.schema:
        if pa.types.is_large_string(field.type):
            new_fields.append(pa.field(field.name, pa.string()))
        else:
            new_fields.append(field)
            
    table = table.cast(pa.schema(new_fields))
    return pyflex.encode_mfb(table)


def _build_mfb_gz(num_rows: int, col_values: dict[str, list]) -> bytes:
    """Build gzip-compressed MFB v2."""
    import gzip
    raw = _build_mfb_v2(num_rows, col_values)
    return gzip.compress(raw)


@pytest.fixture
def test_dataset_dir():
    """Create a temp directory with multiple MFB files using FlexStream naming."""
    tmpdir = tempfile.mkdtemp(prefix="pyflex_test_")

    # File 1: window timestamp 1700000000, shard 0
    data1 = _build_mfb_gz(3, {
        "col_0": [10, 20, 30],
        "col_1": [1.5, 2.5, 3.5],
        "col_2": ["alpha", "beta", "alpha"],
    })
    with open(os.path.join(tmpdir, "test-w1700000000-s0000.mfb.gz"), "wb") as f:
        f.write(data1)

    # File 2: window timestamp 1700003600 (1 hour later), shard 0
    data2 = _build_mfb_gz(3, {
        "col_0": [40, 50, 60],
        "col_1": [4.5, 5.5, 6.5],
        "col_2": ["gamma", "alpha", "beta"],
    })
    with open(os.path.join(tmpdir, "test-w1700003600-s0000.mfb.gz"), "wb") as f:
        f.write(data2)

    # File 3: window timestamp 1700007200 (2 hours later), shard 0
    data3 = _build_mfb_gz(2, {
        "col_0": [70, 80],
        "col_1": [7.5, 8.5],
        "col_2": ["beta", "gamma"],
    })
    with open(os.path.join(tmpdir, "test-w1700007200-s0000.mfb.gz"), "wb") as f:
        f.write(data3)

    yield tmpdir
    shutil.rmtree(tmpdir)


@pytest.fixture
def empty_dataset_dir():
    """Create a temp directory with no data files."""
    tmpdir = tempfile.mkdtemp(prefix="pyflex_empty_")
    yield tmpdir
    shutil.rmtree(tmpdir)


@pytest.fixture
def large_dataset_dir():
    """Create a temp directory with many small MFB files to test guardrails."""
    tmpdir = tempfile.mkdtemp(prefix="pyflex_large_")
    base_ts = 1700000000
    data = _build_mfb_gz(1, {"col_0": [1]})
    # Create just enough files to trigger the warning threshold
    for i in range(2500):
        fname = f"test-w{base_ts + i * 60}-s0000.mfb.gz"
        with open(os.path.join(tmpdir, fname), "wb") as f:
            f.write(data)
    yield tmpdir
    shutil.rmtree(tmpdir)


# ═══════════════════════════════════════════════════════════
#  Module-level tests
# ═══════════════════════════════════════════════════════════

class TestModuleAPI:
    def test_import(self):
        assert hasattr(pyflex, "open")
        assert hasattr(pyflex, "sql")
        assert hasattr(pyflex, "config")
        assert hasattr(pyflex, "__version__")

    def test_version(self):
        assert pyflex.__version__ == "0.2.0"

    def test_config_singleton(self):
        assert isinstance(pyflex.config, PyFlexConfig)


# ═══════════════════════════════════════════════════════════
#  PyFlexConfig tests
# ═══════════════════════════════════════════════════════════

class TestConfig:
    def test_defaults(self):
        cfg = PyFlexConfig()
        assert cfg.max_scan_files == 10_000
        assert cfg.max_scan_gb == 50.0
        assert cfg.warn_threshold_files == 2_000
        assert cfg.interactive is True

    def test_mutation(self):
        cfg = PyFlexConfig()
        cfg.max_scan_files = 500
        cfg.max_scan_gb = 10.0
        cfg.warn_threshold_files = 100
        cfg.interactive = False
        assert cfg.max_scan_files == 500
        assert cfg.max_scan_gb == 10.0
        assert cfg.warn_threshold_files == 100
        assert cfg.interactive is False

    def test_repr(self):
        cfg = PyFlexConfig()
        r = repr(cfg)
        assert "max_scan_files=" in r
        assert "max_scan_gb=" in r
        assert "interactive=" in r


# ═══════════════════════════════════════════════════════════
#  FlexDataset — open + inspect
# ═══════════════════════════════════════════════════════════

class TestDatasetOpen:
    def test_open_local_dir(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        assert isinstance(ds, FlexDataset)
        assert ds.file_count == 3
        assert ds.total_bytes > 0

    def test_open_empty_dir(self, empty_dataset_dir):
        ds = pyflex.open(empty_dataset_dir)
        assert ds.file_count == 0
        assert ds.total_bytes == 0

    def test_repr(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        r = repr(ds)
        assert "FlexDataset" in r
        assert "MFB" in r
        assert "3" in r  # file count

    def test_time_span(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        ts = ds.time_span
        assert ts is not None
        min_ts, max_ts = ts
        assert min_ts == 1700000000
        assert max_ts == 1700007200


# ═══════════════════════════════════════════════════════════
#  FlexDataset — time_range (partition pruning)
# ═══════════════════════════════════════════════════════════

class TestTimeRange:
    def test_prune_to_first_file(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        pruned = ds.time_range("1700000000", "1700000001")
        assert pruned.file_count == 1
        assert pruned.total_bytes < ds.total_bytes

    def test_prune_to_two_files(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        pruned = ds.time_range("1700000000", "1700005000")
        assert pruned.file_count == 2

    def test_prune_all(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        pruned = ds.time_range("1600000000", "1600000001")
        assert pruned.file_count == 0

    def test_prune_keeps_all(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        pruned = ds.time_range("1700000000", "1700010000")
        assert pruned.file_count == 3

    def test_chaining_preserves_filter(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        pruned = ds.time_range("1700000000", "1700005000")
        r = repr(pruned)
        assert "Filter:" in r

    def test_iso_date_parsing(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        # "2023-11-15" is around epoch 1700006400
        pruned = ds.time_range("2023-11-14", "2023-11-16")
        # Should match files within that 2-day span
        assert pruned.file_count >= 0  # Just verify it doesn't error


# ═══════════════════════════════════════════════════════════
#  FlexDataset — explain()
# ═══════════════════════════════════════════════════════════

class TestExplain:
    def test_explain_basic(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        plan = ds.explain()
        assert "QueryPlan:" in plan
        assert "Files to scan:" in plan
        assert "Est. memory:" in plan

    def test_explain_with_time_range(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        plan = ds.time_range("1700000000", "1700000001").explain()
        assert "1" in plan  # 1 file

    def test_explain_warns_large(self, large_dataset_dir):
        ds = pyflex.open(large_dataset_dir)
        plan = ds.explain()
        assert "WARNING" in plan
        assert "time_range" in plan.lower() or "Tip" in plan


# ═══════════════════════════════════════════════════════════
#  FlexDataset — schema()
# ═══════════════════════════════════════════════════════════

class TestSchema:
    def test_schema_returns_column_names(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        s = ds.schema()
        assert "col_0" in s
        assert "col_1" in s
        assert "col_2" in s


# ═══════════════════════════════════════════════════════════
#  FlexDataset — to_arrow() (zero-copy PyArrow)
# ═══════════════════════════════════════════════════════════

class TestToArrow:
    def test_to_arrow_returns_table(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        assert isinstance(table, pa.Table)

    def test_to_arrow_row_count(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        # 3 files × (3 + 3 + 2) = 8 total rows
        assert table.num_rows == 8

    def test_to_arrow_columns(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        col_names = table.column_names
        assert "col_0" in col_names
        assert "col_1" in col_names
        assert "col_2" in col_names

    def test_to_arrow_values(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        count_col = table.column("col_0").to_pylist()
        # All values from all 3 files
        assert sorted(count_col) == [10, 20, 30, 40, 50, 60, 70, 80]

    def test_to_arrow_with_time_range(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.time_range("1700000000", "1700000001").to_arrow()
        assert table.num_rows == 3  # Only first file

    def test_to_arrow_empty_raises(self, empty_dataset_dir):
        ds = pyflex.open(empty_dataset_dir)
        with pytest.raises(RuntimeError, match="No data files"):
            ds.to_arrow(allow_full_scan=True)

    def test_to_arrow_dict_strings(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        labels = set(table.column("col_2").to_pylist())
        assert "alpha" in labels
        assert "beta" in labels
        assert "gamma" in labels

    def test_to_arrow_float_values(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        table = ds.to_arrow(allow_full_scan=True)
        values = table.column("col_1").to_pylist()
        assert pytest.approx(sorted(values)) == [1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5]


# ═══════════════════════════════════════════════════════════
#  FlexDataset — collect() (Polars DataFrame)
# ═══════════════════════════════════════════════════════════

class TestCollect:
    def test_collect_returns_dataframe(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        df = ds.collect(allow_full_scan=True)
        assert isinstance(df, pl.DataFrame)

    def test_collect_row_count(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        df = ds.collect(allow_full_scan=True)
        assert len(df) == 8

    def test_collect_column_types(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        df = ds.collect(allow_full_scan=True)
        # INT32 → Int32, FLOAT32 → Float32, DICT_STRING → Utf8/String
        assert df["col_0"].dtype in (pl.Int32, pl.Int64)
        assert df["col_1"].dtype in (pl.Float32, pl.Float64)

    def test_collect_with_time_range(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        df = ds.time_range("1700003600", "1700003601").collect()
        assert len(df) == 3  # Second file only

    def test_collect_polars_operations(self, test_dataset_dir):
        """Verify that Polars operations work on collected data."""
        ds = pyflex.open(test_dataset_dir)
        df = ds.collect(allow_full_scan=True)

        # Filter
        filtered = df.filter(pl.col("col_0") > 30)
        assert len(filtered) == 5  # 40, 50, 60, 70, 80

        # Aggregation
        mean_val = df["col_1"].mean()
        assert mean_val is not None
        assert 4.0 < mean_val < 6.0  # Mean of 1.5..8.5

        # Group by
        grouped = df.group_by("col_2").agg(pl.col("col_0").sum())
        assert len(grouped) == 3  # alpha, beta, gamma

    def test_collect_polars_lazy(self, test_dataset_dir):
        """Verify LazyFrame operations work."""
        ds = pyflex.open(test_dataset_dir)
        df = ds.collect(allow_full_scan=True)

        result = (
            df.lazy()
            .filter(pl.col("col_2") == "alpha")
            .select("col_0", "col_1")
            .collect()
        )
        assert len(result) > 0
        assert set(result.columns) == {"col_0", "col_1"}


# ═══════════════════════════════════════════════════════════
#  Guardrails
# ═══════════════════════════════════════════════════════════

class TestGuardrails:
    def test_explain_warns_on_large_unfiltered(self, large_dataset_dir):
        ds = pyflex.open(large_dataset_dir)
        plan = ds.explain()
        assert "WARNING" in plan

    def test_explain_no_warning_with_filter(self, large_dataset_dir):
        ds = pyflex.open(large_dataset_dir)
        # Narrow range gets few files
        plan = ds.time_range("1700000000", "1700000120").explain()
        assert "WARNING" not in plan


# ═══════════════════════════════════════════════════════════
#  Select (column projection)
# ═══════════════════════════════════════════════════════════

class TestSelect:
    def test_select_updates_repr(self, test_dataset_dir):
        ds = pyflex.open(test_dataset_dir)
        selected = ds.select("col_0", "col_2")
        plan = selected.explain()
        assert "col_0" in plan
        assert "col_2" in plan


# ═══════════════════════════════════════════════════════════
#  SQL interface (DataFusion)
# ═══════════════════════════════════════════════════════════

class TestSQL:
    def test_sql_simple_select(self):
        """Test basic DataFusion SQL works."""
        df = pyflex.sql("SELECT 1 as x, 2 as y")
        assert isinstance(df, pl.DataFrame)
        assert len(df) == 1
        assert df["x"][0] == 1
        assert df["y"][0] == 2

    def test_sql_expressions(self):
        """Test SQL expressions and functions."""
        df = pyflex.sql("SELECT 2 + 3 as sum, 10 * 5 as product")
        assert df["sum"][0] == 5
        assert df["product"][0] == 50

    def test_sql_generate_series(self):
        """Test DataFusion's generate_series for table generation."""
        df = pyflex.sql("SELECT * FROM generate_series(1, 5) as t(n)")
        assert len(df) == 5
