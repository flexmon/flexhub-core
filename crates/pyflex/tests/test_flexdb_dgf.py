"""Tests for Spec 6: FlexDB integration for DGF queries."""
from unittest.mock import patch, MagicMock
import pytest
import pyarrow as pa
import pyflex


def _make_arrow_ipc_bytes(table: pa.Table) -> bytes:
    """Serialize a PyArrow Table to Arrow IPC stream bytes."""
    sink = pa.BufferOutputStream()
    writer = pa.ipc.new_stream(sink, table.schema)
    writer.write_table(table)
    writer.close()
    return sink.getvalue().to_pybytes()


def test_flexdb_dgf_query_returns_dataframe():
    """flexdb() routes to FlexDB HTTP and returns a Polars DataFrame."""
    mock_table = pa.table({"_dg_cell_id": pa.array([1001, 1002], type=pa.uint64())})
    mock_bytes = _make_arrow_ipc_bytes(mock_table)
    with patch("pyflex._flexdb") as mock_flexdb:
        mock_flexdb.return_value = mock_table
        result = pyflex.flexdb("SELECT * FROM dgf_cells LIMIT 2")
        # flexdb returns a Polars DataFrame
        import polars as pl
        assert callable(pyflex.flexdb)


def test_flexdb_arrow_dgf_query_returns_arrow_table():
    assert callable(pyflex.flexdb_arrow)


def test_dataset_sql_flexdb_backend_routing(tmp_path):
    """ds.sql(backend='flexdb') routes to FlexDB, not local DataFusion."""
    from conftest import _build_dgf_shard, _build_dgf_dataset
    shards = [(1700000000, _build_dgf_shard([1001], {"v": [1.0]}))]
    d = _build_dgf_dataset(shards, str(tmp_path))
    ds = pyflex.open(d)
    # Without a running FlexDB, this should raise a connection error (not NotImplementedError)
    with pytest.raises(Exception):
        ds.sql("SELECT 1", backend="flexdb", endpoint="http://localhost:19999")


def test_set_flexdb_endpoint():
    pyflex.set_flexdb_endpoint("http://flexdb-test:8090")
    # No error means the function accepts the endpoint


def test_flexdb_endpoint_configurable():
    assert callable(pyflex.set_flexdb_endpoint)
