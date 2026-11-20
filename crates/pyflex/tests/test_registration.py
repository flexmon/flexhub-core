"""Tests for Spec 2: PyO3 module registration of decode_dgf."""
import pyflex


def test_decode_dgf_registered_in_module():
    assert hasattr(pyflex, "decode_dgf")


def test_decode_dgf_is_not_none():
    assert pyflex.decode_dgf is not None


def test_decode_dgf_alongside_decode_h3f_and_decode_gfb():
    assert hasattr(pyflex, "decode_h3f")
    assert hasattr(pyflex, "decode_gfb")
    assert hasattr(pyflex, "decode_dgf")
