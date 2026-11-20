"""Tests for Spec 8: Existing MFB/GFB/H3F decode functions unaffected by DGF addition."""
import pytest
import pyarrow as pa
import polars as pl
import pyflex
import gzip


def _build_mfb_bytes():
    """Build minimal MFB bytes using encode_mfb."""
    batch = pa.record_batch({"count": pa.array([1, 2, 3], type=pa.int32())})
    return pyflex.encode_mfb(batch)


def _build_h3f_bytes():
    """Build minimal H3F shard bytes with h3_cell_id."""
    batch = pa.record_batch({
        "h3_cell_id": pa.array([0x8528342bfffffff], type=pa.uint64()),
        "value": pa.array([42.0], type=pa.float32()),
    })
    return pyflex.encode_shard(batch, 0, 1)


def test_decode_mfb_unaffected():
    data = _build_mfb_bytes()
    result = pyflex.decode_mfb(data)
    assert isinstance(result, pl.DataFrame)
    assert "count" in result.columns


def test_decode_h3f_still_works():
    """decode_h3f is implemented — verify it returns a Polars DataFrame with h3_cell_id."""
    data = _build_h3f_bytes()
    result = pyflex.decode_h3f(data)
    assert isinstance(result, pl.DataFrame)
    assert "h3_cell_id" in result.columns


def test_decode_gfb_still_callable():
    assert callable(pyflex.decode_gfb)


def test_open_shard_dataset_unaffected(tmp_path):
    """FlexDataset discovers .shd4 shard files."""
    # Write a valid shard to verify open() discovers it
    batch = pa.record_batch({"h3_cell_id": pa.array([1], type=pa.uint64())})
    data = pyflex.encode_shard(batch, 1, 1)
    fname = tmp_path / "mfb-w1700000000-s0000.shd4"
    fname.write_bytes(data)
    ds = pyflex.open(str(tmp_path))
    assert ds.file_count == 1


def test_encode_mfb_unaffected():
    batch = pa.record_batch({"x": pa.array([1.0, 2.0], type=pa.float32())})
    result = pyflex.encode_mfb(batch)
    assert result[:4] == b"SHD4"


def test_encode_shard_unaffected():
    batch = pa.record_batch({"h3_cell_id": pa.array([123], type=pa.uint64())})
    result = pyflex.encode_shard(batch, 1, 1)
    assert result[:4] == b"SHD4"


def test_pyflex_version_unchanged():
    assert pyflex.__version__ == "0.2.0"


def test_decode_dgf_different_from_all_others():
    """decode_dgf is a distinct callable, not an alias of any existing decoder."""
    assert pyflex.decode_dgf is not pyflex.decode_mfb
    assert pyflex.decode_dgf is not pyflex.decode_h3f
    assert pyflex.decode_dgf is not pyflex.decode_gfb
