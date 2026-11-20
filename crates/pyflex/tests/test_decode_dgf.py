"""Tests for pyflex.decode_dgf — Spec 1: Raw Bytes Decoder."""
import gzip
import pytest
import pyarrow as pa
import polars as pl
import pyflex
from conftest import _build_dgf_shard, _build_dgf_shard_gz


class TestDecodeDgfExists:
    def test_decode_dgf_is_callable(self):
        assert callable(pyflex.decode_dgf)

    def test_decode_dgf_shd4_magic_accepted(self, dgf_single_shard):
        # Shard magic is b"SHD4"
        assert dgf_single_shard[:4] == b"SHD4"


class TestDecodeDgfReturnsDataFrame:
    def test_decode_dgf_returns_polars_dataframe(self, dgf_single_shard):
        """Result must be a Polars DataFrame."""
        result = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert isinstance(result, pl.DataFrame)

    def test_decode_dgf_gzipped_returns_polars_dataframe(self, dgf_single_shard_gz):
        """Gzip-compressed input must also return a Polars DataFrame."""
        result = pyflex.decode_dgf(dgf_single_shard_gz)  # raises NotImplementedError → FAIL
        assert isinstance(result, pl.DataFrame)

    def test_decode_dgf_row_count(self, dgf_single_shard):
        """Result must contain exactly one row per cell (5 cells in fixture)."""
        result = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert len(result) == 5

    def test_decode_dgf_identity_col_is_dg_cell_id(self, dgf_single_shard):
        """_dg_cell_id column must be present as UInt64."""
        df = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert "_dg_cell_id" in df.columns
        assert df["_dg_cell_id"].dtype == pl.UInt64

    def test_decode_dgf_no_h3_cell_id_column(self, dgf_single_shard):
        """h3_cell_id must NOT be present in result columns."""
        df = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert "h3_cell_id" not in df.columns

    def test_decode_dgf_cell_ids_are_uint64_not_hex_string(self, dgf_single_shard):
        """Cell IDs must be stored as UInt64, not as hex strings."""
        df = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert df["_dg_cell_id"].dtype == pl.UInt64

    def test_decode_dgf_returns_epoch_0(self):
        """Returns one row per cell even if shard has multiple epochs."""
        shard = _build_dgf_shard([1001, 1002], {"val": [1.0, 2.0]}, epoch_count=5)
        df = pyflex.decode_dgf(shard)  # raises NotImplementedError → FAIL
        assert len(df) == 2  # Not 10

    def test_decode_dgf_attribute_columns_present(self, dgf_multi_col_shard):
        """Attribute columns from the shard must appear in the result."""
        df = pyflex.decode_dgf(dgf_multi_col_shard)  # raises NotImplementedError → FAIL
        assert "demand_mbps" in df.columns
        assert "region" in df.columns

    def test_decode_dgf_virtual_epoch_columns_present(self, dgf_single_shard):
        """Virtual epoch columns _epoch, _epoch_start, _epoch_end must be present."""
        df = pyflex.decode_dgf(dgf_single_shard)  # raises NotImplementedError → FAIL
        assert "_epoch" in df.columns
        assert "_epoch_start" in df.columns
        assert "_epoch_end" in df.columns
