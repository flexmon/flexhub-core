"""Tests for Spec 5: encode_shard works for DGF data (no DGF-specific encoder needed)."""
import struct
import json
import pytest
import pyarrow as pa
import polars as pl
import pyflex
from conftest import _build_dgf_shard


def test_encode_shard_with_dg_cell_id_produces_bytes():
    result = _build_dgf_shard([1001, 1002, 1003], {"demand_mbps": [1.0, 2.0, 3.0]})
    assert isinstance(result, bytes)
    assert len(result) > 0


def test_encode_shard_dgf_has_shd4_magic():
    result = _build_dgf_shard([1001, 1002], {"val": [10.0, 20.0]})
    assert result[:4] == b"SHD4"


def test_encode_shard_dgf_schema_contains_dg_cell_id():
    """Verify _dg_cell_id appears in the shard's JSON header."""
    result = _build_dgf_shard([1001, 1002], {"val": [1.0, 2.0]})
    json_len = struct.unpack_from("<I", result, 4)[0]
    schema = json.loads(result[8:8 + json_len])
    col_names = [c["name"] for c in schema["columns"]]
    assert "_dg_cell_id" in col_names


def test_encode_shard_dgf_entity_count_correct():
    result = _build_dgf_shard([1001, 1002, 1003], {"val": [1.0, 2.0, 3.0]})
    json_len = struct.unpack_from("<I", result, 4)[0]
    schema = json.loads(result[8:8 + json_len])
    assert schema["entity_count"] == 3


def test_encode_shard_dgf_multiple_column_types():
    result = _build_dgf_shard(
        [1001, 1002],
        {"demand": [1.0, 2.0], "region": ["north", "south"], "count": [10, 20]},
    )
    assert result[:4] == b"SHD4"


def test_encode_shard_dgf_large_cell_ids():
    large_ids = [0x8528342bfffffff, 0x8528340ffffffff]
    result = _build_dgf_shard(large_ids, {"val": [1.0, 2.0]})
    assert result[:4] == b"SHD4"


def test_encode_shard_no_dgf_specific_encoder_needed():
    """encode_shard is format-agnostic — works for DGF without any DGF-specific code."""
    batch = pa.record_batch({
        "_dg_cell_id": pa.array([999], type=pa.uint64()),
        "metric": pa.array([42.0], type=pa.float32()),
    })
    result = pyflex.encode_shard(batch, 1, 1)
    assert result[:4] == b"SHD4"
