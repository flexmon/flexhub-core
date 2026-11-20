"""pyflex against the cross-language SHD3/SHD4 conformance fixtures.

The fixtures live in crates/flex-format/tests/conformance (written by
`cargo run -p flex-format --example conformance`). Every reader must decode every
file to the values in expected.json: nulls as None, 64-bit integers and timestamps
as strings. SHD3 drops scalar nulls by design, so its expected values differ.
"""

import json
from pathlib import Path

import pyarrow as pa
import pytest

import pyflex

DIR = Path(__file__).resolve().parents[2] / "flex-format" / "tests" / "conformance"
EXPECTED = json.loads((DIR / "expected.json").read_text())
FILES = [
    "conformance.shd3",
    "conformance.shd4",
    "conformance-raw.shd4",
    "conformance-lz4.shd4",
    "conformance-zstd.shd4",
]
BIG = {"int64", "u_int64", "timestamp_s", "timestamp_ms", "timestamp_us", "timestamp_ns"}


def values(column: pa.Array, flex_type: str) -> list:
    """A column as expected.json writes it."""
    if flex_type.startswith("timestamp"):
        column = column.cast(pa.int64())
    if flex_type in BIG:
        return [None if v is None else str(v) for v in column.to_pylist()]
    return column.to_pylist()


def decode(name: str) -> pa.RecordBatch:
    # The native decoder's Arrow batch (pyflex.decode_mfb wraps it in a Polars DataFrame).
    return pyflex._decode_mfb((DIR / name).read_bytes())


@pytest.mark.parametrize("name", FILES)
def test_decodes_to_expected(name):
    batch = decode(name)
    expected = EXPECTED[name]
    for column, spec in expected.items():
        if "." in column:
            # A shredded struct member: pyflex regroups it into List<Struct>.
            parent, member = column.split(".", 1)
            rows = batch.column(batch.schema.get_field_index(parent)).to_pylist()
            got = [None if r is None else [s[member] for s in r] for r in rows]
        else:
            got = values(batch.column(batch.schema.get_field_index(column)), spec["type"])
        assert got == spec["values"], f"{name}: {column}"


def test_shd4_keeps_the_scalar_nulls_shd3_loses():
    assert decode("conformance.shd3").column("f32").to_pylist()[1] == 0.0
    assert decode("conformance.shd4").column("f32").to_pylist()[1] is None


@pytest.mark.parametrize("name", ["ramp.shd3", "ramp.shd4"])
def test_compressed_buffers_decode(name):
    batch = decode(name)
    for column, summary in EXPECTED[name].items():
        got = values(batch.column(batch.schema.get_field_index(column)), summary["type"])
        assert len(got) == summary["rows"]
        assert sum(v is None for v in got) == summary["nulls"]
        assert got[:3] == summary["first"]
        assert got[-1] == summary["last"]
