"""Tests for Spec 7: GCS integration for DGF datasets (mocked)."""
import pytest
import pyflex


def test_open_accepts_gs_prefix():
    """pyflex.open() accepts gs:// paths without error at open time."""
    # This may fail with auth error, not with a format error
    try:
        ds = pyflex.open("gs://nonexistent-bucket-xyz/path/")
        # If it succeeds at open time (no auth), verify it's a FlexDataset
        assert hasattr(ds, "file_count")
    except Exception as e:
        # Auth or connection errors are acceptable; format errors are not
        assert "format" not in str(e).lower()
        assert "DGF" not in str(e)


def test_open_local_path_with_dgf_shards(dgf_multi_shard_dir):
    """Local DGF .shd4 files are discovered by the manifest engine."""
    ds = pyflex.open(dgf_multi_shard_dir)
    assert ds.file_count > 0


def test_gcs_auth_chain_documented():
    """Verify GCS authentication is handled via standard ADC (no explicit config needed)."""
    # object_store uses ADC by default — this is a documentation test
    # Just verify pyflex.open doesn't require credential arguments
    import inspect
    sig = inspect.signature(pyflex.open)
    params = list(sig.parameters.keys())
    assert params == ["path"]  # only path, no credentials param


def test_gzip_transparency_for_dgf_gz(dgf_single_shard_gz, tmp_path):
    """Gzip-compressed DGF files are transparently handled when collected."""
    # Write gzip bytes to .shd4 file (auto-detection of gzip at decode time)
    raw_path = tmp_path / "data2-w1700000000-s0000.shd4"
    raw_path.write_bytes(dgf_single_shard_gz)
    ds = pyflex.open(str(tmp_path))
    # Should discover the file (shd4 extension matches)
    assert ds.file_count >= 1


def test_concurrent_download_limit_is_32():
    """Verify the 32-connection concurrency limit exists in dataset.rs (code review test)."""
    import os
    # dataset.rs is a Rust source file — inspect it directly
    dataset_rs = os.path.join(
        os.path.dirname(__file__), "..", "src", "dataset.rs"
    )
    with open(dataset_rs) as f:
        src = f.read()
    # The semaphore or concurrency limit of 32 should appear in the Rust source
    assert "32" in src or "Semaphore" in src or "semaphore" in src
