"""
PyFlex — Zero-copy Python SDK for *Flex binary formats.

Read MFB, GFB, H3F, and DGF data from GCS or local paths as Polars DataFrames
with zero-copy Arrow interop. Multi-threaded Rust decoding, lazy evaluation,
filename-based partition pruning, and embedded DataFusion SQL.

Also provides a zero-copy FlexDB remote client for server-side queries
on large time ranges with cached shard data.

Usage:
    import pyflex

    # Local: Open + inspect (instant — manifest only)
    ds = pyflex.open("gs://my-bucket/data/level2-ipfix-usage-metrics-us/")
    df = ds.time_range("2026-03-15", "2026-03-16").collect()

    # Remote: Query FlexDB (Arrow IPC zero-copy)
    df = pyflex.flexdb("SELECT * FROM aircraft_tracks LIMIT 10")
    df = pyflex.flexdb("SELECT ...", endpoint="http://flexdb:8090")

    # SQL
    df = pyflex.sql("SELECT * FROM flex('gs://...') WHERE airline != '' LIMIT 100")
"""

from .pyflex import (
    open as _open,
    execute_sql as _sql,
    flexdb as _flexdb,
    flexdb_arrow as _flexdb_arrow,
    encode_mfb as _encode_mfb,
    encode_shard as _encode_shard,
    decode_mfb as _decode_mfb,
    decode_h3f as _decode_h3f,
    decode_gfb as _decode_gfb,
    decode_dgf as _decode_dgf,
    FlexDataset,
    PyFlexConfig,
)

# Module-level config singleton
config = PyFlexConfig()

# Default FlexDB endpoint (configurable)
_flexdb_endpoint = None


def open(path: str) -> FlexDataset:
    """Open a Flex dataset from GCS or local path.

    Returns a FlexDataset handle. No data is read until .collect() is called.

    Args:
        path: GCS path (gs://bucket/prefix/) or local directory path.

    Returns:
        FlexDataset: Lazy dataset handle with .time_range(), .collect(), .explain()
    """
    return _open(path)


def sql(query: str):
    """Execute SQL against Flex data, return a Polars DataFrame.

    Args:
        query: SQL string. Use flex('gs://...') for inline data references.

    Returns:
        polars.DataFrame
    """
    import polars as pl
    arrow_table = _sql(query)
    return pl.from_arrow(arrow_table)


def flexdb(sql: str, params=None, endpoint: str = None):
    """Query a remote FlexDB instance, return a Polars DataFrame.

    Sends SQL to FlexDB via HTTP, receives Arrow IPC stream (zero-copy),
    and converts to Polars DataFrame via Arrow C FFI.

    Data path: FlexDB RecordBatch → Arrow IPC → Rust decode → PyArrow → Polars
    (exactly one copy — the IPC decode)

    Args:
        sql: SQL query string.
        params: Optional Arrow RecordBatch representing query parameters.
        endpoint: FlexDB HTTP endpoint (default: http://localhost:8090).

    Returns:
        polars.DataFrame
    """
    return _flexdb(sql, params=params, endpoint=endpoint or _flexdb_endpoint)


def flexdb_arrow(sql: str, params=None, endpoint: str = None):
    """Query a remote FlexDB instance, return a PyArrow Table.

    Same as flexdb() but returns raw PyArrow Table for Arrow-level control.

    Args:
        sql: SQL query string.
        params: Optional Arrow RecordBatch representing query parameters.
        endpoint: FlexDB HTTP endpoint.

    Returns:
        pyarrow.Table
    """
    return _flexdb_arrow(sql, params=params, endpoint=endpoint or _flexdb_endpoint)


def set_flexdb_endpoint(endpoint: str):
    """Set the default FlexDB endpoint for all flexdb() calls.

    Args:
        endpoint: HTTP URL (e.g., "http://flexdb:8090")
    """
    global _flexdb_endpoint
    _flexdb_endpoint = endpoint


def encode_mfb(df) -> bytes:
    import polars as pl
    import pyarrow as pa
    if isinstance(df, pl.DataFrame):
        df = df.to_arrow()
    if isinstance(df, pa.Table):
        # MFB encoder requires a single RecordBatch. We combine table chunks.
        df = df.combine_chunks().to_batches()[0]
    return _encode_mfb(df)


def encode_shard(df, epoch_count: int, entity_count: int, version: int = 4) -> bytes:
    """Encode a frame as a shard (SHD4): rows are `epoch_count × entity_count`, epoch-major."""
    import polars as pl
    import pyarrow as pa
    if isinstance(df, pl.DataFrame):
        df = df.to_arrow()
    if isinstance(df, pa.Table):
        df = df.combine_chunks().to_batches()[0]
    return _encode_shard(df, epoch_count, entity_count, version)


def decode_mfb(data: bytes):
    import polars as pl
    py_batch = _decode_mfb(data)
    # PyArrow RecordBatch -> PyArrow Table -> Polars DataFrame (zero-copy)
    import pyarrow as pa
    table = pa.Table.from_batches([py_batch])
    return pl.from_arrow(table)


def decode_h3f(data: bytes):
    import polars as pl
    py_batch = _decode_h3f(data)
    import pyarrow as pa
    table = pa.Table.from_batches([py_batch])
    return pl.from_arrow(table)


def decode_gfb(data: bytes):
    import polars as pl
    py_batch = _decode_gfb(data)
    import pyarrow as pa
    table = pa.Table.from_batches([py_batch])
    return pl.from_arrow(table)


def decode_dgf(data: bytes):
    """Decode raw DGF base file bytes (a shard) into a Polars DataFrame.

    Returns epoch 0 of the base file as a Polars DataFrame.
    The identity column is '_dg_cell_id' (UInt64).
    Gzip compression is detected and handled automatically.

    Args:
        data: Raw bytes of a DGF base file (.dgf.gz or an uncompressed shard).

    Returns:
        polars.DataFrame with _dg_cell_id, attribute columns, and virtual epoch columns.
    """
    import polars as pl
    py_batch = _decode_dgf(data)
    import pyarrow as pa
    table = pa.Table.from_batches([py_batch])
    return pl.from_arrow(table)


__all__ = [
    "open", "sql", "flexdb", "flexdb_arrow", "set_flexdb_endpoint",
    "encode_mfb", "encode_shard", "decode_mfb", "decode_h3f", "decode_gfb", "decode_dgf",
    "config", "FlexDataset", "PyFlexConfig",
]
__version__ = "0.2.0"
