"""The Rust ↔ pyarrow bridge (src/arrow_bridge.rs): record batches cross the
boundary through the Arrow C Data Interface (PyCapsule in, C stream out), with
values, nulls, offsets and types intact."""

import datetime as dt

import pyarrow as pa
import pytest

import pyflex


def roundtrip(batch: pa.RecordBatch, version: int = 4) -> pa.RecordBatch:
    """pyarrow → Rust (encode) → bytes → Rust (decode) → pyarrow. SHD4 by default,
    because it keeps the nulls the bridge carries; SHD3 drops scalar nulls."""
    data = pyflex.encode_shard(batch, 1, batch.num_rows, version=version)
    return pyflex._decode_mfb(data)


def sample(n: int = 5) -> pa.RecordBatch:
    return pa.record_batch(
        {
            "i64": pa.array([1, None, -3, 2**62, 0][:n], pa.int64()),
            "f32": pa.array([1.5, 2.5, None, -0.0, 3.0][:n], pa.float32()),
            "u8": pa.array([0, 255, 7, None, 1][:n], pa.uint8()),
            "flag": pa.array([True, None, False, True, False][:n], pa.bool_()),
            "name": pa.array(["a", "b", None, "a", "ü"][:n], pa.string()),
            "ts": pa.array([0, 1_700_000_000, None, 5, 6][:n], pa.timestamp("s", tz="UTC")),
            "tags": pa.array([[1, 2], None, [], [3], [None]][:n], pa.list_(pa.int32())),
        }
    )


def test_values_and_nulls_roundtrip():
    src = sample()
    out = roundtrip(src)
    assert out.num_rows == src.num_rows
    for name in src.schema.names:
        assert out.column(name).to_pylist() == src.column(name).to_pylist(), name


def test_shd3_drops_scalar_nulls_shd4_keeps_them():
    assert roundtrip(sample(), version=3).column("i64").to_pylist()[1] == 0
    assert roundtrip(sample(), version=4).column("i64").to_pylist()[1] is None
    with pytest.raises(ValueError, match="must be 4"):
        pyflex.encode_shard(sample(), 1, 5, version=5)


def test_exported_types_keep_units_and_time_zone():
    out = roundtrip(sample())
    assert out.schema.field("ts").type == pa.timestamp("s", tz="UTC")
    assert out.schema.field("tags").type.value_type == pa.int32()
    assert isinstance(out, pa.RecordBatch)


def test_sliced_input_uses_the_slice():
    src = sample().slice(1, 3)  # non-zero offsets in every buffer
    out = roundtrip(src)
    assert out.column("i64").to_pylist() == [None, -3, 2**62]
    assert out.column("tags").to_pylist() == [None, [], [3]]


def test_empty_and_large_batches():
    assert roundtrip(sample(0)).num_rows == 0
    n = 1_000_000
    big = pa.record_batch({"v": pa.array(range(n), pa.int64()), "x": pa.array([i * 0.5 for i in range(n)], pa.float64())})
    out = roundtrip(big)
    assert out.num_rows == n
    assert out.column("v")[n - 1].as_py() == n - 1
    assert out.column("x")[123_456].as_py() == 61_728.0


def test_pyarrow_table_via_the_python_wrapper():
    table = pa.Table.from_batches([sample()])
    data = pyflex.encode_shard(table, 1, table.num_rows)
    assert pyflex._decode_mfb(data).num_rows == table.num_rows


def test_non_arrow_input_is_rejected_clearly():
    with pytest.raises(ValueError, match="__arrow_c_array__"):
        pyflex._encode_shard({"not": "arrow"}, 1, 1, 3)


def test_timestamp_values_survive_as_datetimes():
    out = roundtrip(sample())
    assert out.column("ts")[1].as_py() == dt.datetime(2023, 11, 14, 22, 13, 20, tzinfo=dt.timezone.utc)
