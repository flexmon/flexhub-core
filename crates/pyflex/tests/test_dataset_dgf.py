"""Tests for Spec 4: Dataset-level loading of DGF data via FlexDataset."""
import os
import pytest
import pyarrow as pa
import polars as pl
import pyflex
from pyflex import FlexDataset
from conftest import _build_dgf_shard, _build_dgf_dataset


class TestDatasetOpenDgf:
    def test_open_dgf_directory(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        assert isinstance(ds, FlexDataset)

    def test_dgf_dataset_file_count(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        assert ds.file_count == 3

    def test_dgf_dataset_total_bytes(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        assert ds.total_bytes > 0

    def test_dgf_dataset_time_span(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        ts = ds.time_span
        assert ts is not None
        assert ts[0] == 1700000000
        assert ts[1] == 1700007200

    def test_dgf_time_range_prunes_files(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        pruned = ds.time_range("1700000000", "1700000001")
        assert pruned.file_count == 1

    def test_dgf_collect_returns_dataframe(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        df = ds.collect(allow_full_scan=True)
        assert isinstance(df, pl.DataFrame)

    def test_dgf_collect_has_dg_cell_id(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        df = ds.collect(allow_full_scan=True)
        assert "_dg_cell_id" in df.columns

    def test_dgf_collect_dg_cell_id_is_uint64(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        df = ds.collect(allow_full_scan=True)
        assert df["_dg_cell_id"].dtype == pl.UInt64

    def test_dgf_collect_row_count(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        df = ds.collect(allow_full_scan=True)
        assert df.shape[0] == 15  # 5 cells x 3 files

    def test_dgf_to_arrow_returns_table(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        table = ds.to_arrow(allow_full_scan=True)
        assert isinstance(table, pa.Table)

    def test_dgf_select_works(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        selected = ds.select("_dg_cell_id", "demand_mbps")
        plan = selected.explain()
        assert "_dg_cell_id" in plan or "demand_mbps" in plan

    def test_dgf_explain_no_warning_with_time_filter(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir).time_range("1700000000", "1700000001")
        plan = ds.explain()
        assert "WARNING" not in plan

    def test_dgf_epoch_counts_returns_dataframe(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        df = ds.epoch_counts()
        assert isinstance(df, pl.DataFrame)
        assert "_epoch_start" in df.columns
        assert "count" in df.columns

    def test_dgf_sql_simple_query(self, dgf_multi_shard_dir):
        ds = pyflex.open(dgf_multi_shard_dir)
        result = ds.sql("SELECT _dg_cell_id, demand_mbps FROM data LIMIT 5", allow_full_scan=True)
        assert isinstance(result, pl.DataFrame)
        assert "_dg_cell_id" in result.columns

    def test_dgf_guardrail_fires_without_time_filter(self, tmp_path):
        """Full-scan guardrail applies to DGF datasets."""
        data = _build_dgf_shard([1001], {"v": [1.0]})
        for i in range(11000):
            ts = 1700000000 + i * 60
            with open(os.path.join(str(tmp_path), f"data-w{ts}-s0000.shd4"), "wb") as f:
                f.write(data)
        ds = pyflex.open(str(tmp_path))
        with pytest.raises(RuntimeError, match="allow_full_scan"):
            ds.collect()
