"""Tests for Spec 3: Python package __init__.py exports."""
import pyflex


def test_decode_dgf_in_all():
    assert "decode_dgf" in pyflex.__all__


def test_decode_dgf_callable_from_top_level():
    assert callable(pyflex.decode_dgf)


def test_decode_dgf_has_docstring():
    assert pyflex.decode_dgf.__doc__ is not None
    assert len(pyflex.decode_dgf.__doc__) > 10


def test_module_docstring_mentions_dgf():
    assert "DGF" in (pyflex.__doc__ or "")


def test_decode_dgf_not_same_as_decode_h3f():
    assert pyflex.decode_dgf is not pyflex.decode_h3f


def test_decode_dgf_not_same_as_decode_gfb():
    assert pyflex.decode_dgf is not pyflex.decode_gfb
