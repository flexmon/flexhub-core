"""
Shared fixtures for PyFlex DGF test suite.

All DGF test data is built in-memory using pyflex.encode_shard —
no GCS or FlexDB required.
"""
import os
import gzip as gzip_module

import pytest
import pyarrow as pa
import pyflex


def _build_dgf_shard(
    cell_ids: list,
    columns: dict,
    epoch_count: int = 1,
    epoch_ts: int = 1700000000,
) -> bytes:
    """Build shard bytes (SHD4) representing one DGF shard.

    Always includes _dg_cell_id as UInt64. Other columns are inferred from values.
    Returns the raw shard bytes.
    """
    arrays = {"_dg_cell_id": pa.array(cell_ids, type=pa.uint64())}
    arrays.update({k: pa.array(v) for k, v in columns.items()})
    table = pa.table(arrays)
    batch = table.combine_chunks().to_batches()[0]
    entity_count = len(cell_ids)
    return pyflex.encode_shard(batch, epoch_count, entity_count)


def _build_dgf_dataset(
    shards: list,
    tmp_path: str,
) -> str:
    """Write DGF shard bytes to a temp directory with standard filenames.

    Files are named: data-w{epoch_ts}-s0000.shd4
    Returns the directory path.
    """
    os.makedirs(tmp_path, exist_ok=True)
    for epoch_ts, shard_bytes in shards:
        fname = f"data-w{epoch_ts}-s0000.shd4"
        with open(os.path.join(tmp_path, fname), "wb") as f:
            f.write(shard_bytes)
    return tmp_path


def _build_dgf_shard_gz(cell_ids, columns, epoch_count=1, epoch_ts=1700000000) -> bytes:
    """Same as _build_dgf_shard but gzip-compressed."""
    raw = _build_dgf_shard(cell_ids, columns, epoch_count, epoch_ts)
    return gzip_module.compress(raw)


@pytest.fixture
def dgf_cell_ids():
    return [1001, 1002, 1003, 1004, 1005]


@pytest.fixture
def dgf_single_shard(dgf_cell_ids):
    """Single DGF shard with 5 cells and one float32 metric column."""
    return _build_dgf_shard(
        dgf_cell_ids,
        {"demand_mbps": [10.0, 20.0, 30.0, 40.0, 50.0]},
    )


@pytest.fixture
def dgf_single_shard_gz(dgf_cell_ids):
    """Gzip-compressed DGF shard."""
    return _build_dgf_shard_gz(
        dgf_cell_ids,
        {"demand_mbps": [10.0, 20.0, 30.0, 40.0, 50.0]},
    )


@pytest.fixture
def dgf_multi_shard_dir(tmp_path, dgf_cell_ids):
    """Temp directory with 3 DGF shards at different timestamps."""
    timestamps = [1700000000, 1700003600, 1700007200]
    shards = [
        (ts, _build_dgf_shard(dgf_cell_ids, {"demand_mbps": [float(i + j) for j in range(5)]}))
        for i, ts in enumerate(timestamps)
    ]
    return _build_dgf_dataset(shards, str(tmp_path))


@pytest.fixture
def dgf_multi_col_shard(dgf_cell_ids):
    """DGF shard with multiple column types."""
    return _build_dgf_shard(
        dgf_cell_ids,
        {
            "demand_mbps": [10.0, 20.0, 30.0, 40.0, 50.0],
            "capacity_mbps": [100.0, 200.0, 300.0, 400.0, 500.0],
            "region": ["north", "south", "east", "west", "central"],
        },
    )
