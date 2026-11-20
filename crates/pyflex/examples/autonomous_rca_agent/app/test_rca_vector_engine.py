"""
Unit tests for the RCA Vector Engine.

Tests cosine similarity, dictionary-level optimization, threshold filtering,
and edge cases — all with synthetic data, no GCS or FlexDB dependency.
"""

import numpy as np
import polars as pl
import pytest

from rca_vector_engine import (
    cosine_similarity_matrix,
    extract_embeddings,
    find_correlated_events,
)


EMBEDDING_DIM = 384


def random_embedding(seed: int = 0) -> list[float]:
    """Generate a deterministic random 384-dim embedding."""
    rng = np.random.RandomState(seed)
    vec = rng.randn(EMBEDDING_DIM).astype(np.float32)
    return vec.tolist()


def build_test_df(
    n_rows: int,
    n_unique_messages: int,
    severity_pattern: list[int] | None = None,
) -> pl.DataFrame:
    """
    Build a synthetic DataFrame mimicking PyFlex output from SHD3 shards.

    Simulates dictionary encoding: n_unique_messages templates repeated
    across n_rows, with embeddings only on severity <= 3.
    """
    messages = [f"Error template {i}" for i in range(n_unique_messages)]
    embeddings = {msg: random_embedding(seed=i) for i, msg in enumerate(messages)}

    rows_messages = [messages[i % n_unique_messages] for i in range(n_rows)]

    if severity_pattern is None:
        # Default: 80% info (6), 20% error (3)
        severity_pattern = [6 if i % 5 != 0 else 3 for i in range(n_rows)]
    else:
        severity_pattern = severity_pattern[:n_rows]
        while len(severity_pattern) < n_rows:
            severity_pattern.append(6)

    # Embeddings are null for severity > 3 (matching FlexLog's severity gate)
    row_embeddings = []
    for i in range(n_rows):
        if severity_pattern[i] <= 3:
            row_embeddings.append(embeddings[rows_messages[i]])
        else:
            row_embeddings.append(None)

    return pl.DataFrame({
        "timestamp_ns": [1700000000000000000 + (i * 1000) for i in range(n_rows)],
        "host": [f"node-{i % 3}" for i in range(n_rows)],
        "severity": pl.Series("severity", severity_pattern, dtype=pl.UInt8),
        "message": rows_messages,
        "embedding": row_embeddings,
    })


# ═══════════════════════════════════════════════════════════
# cosine_similarity_matrix tests
# ═══════════════════════════════════════════════════════════

class TestCosineSimilarity:
    def test_identical_vectors_score_1(self):
        """Identical vectors should produce cosine similarity = 1.0."""
        vec = np.random.randn(EMBEDDING_DIM).astype(np.float32)
        matrix = vec.reshape(1, -1)
        scores = cosine_similarity_matrix(matrix, vec)
        assert scores.shape == (1,)
        assert abs(scores[0] - 1.0) < 1e-5, f"Expected 1.0, got {scores[0]}"

    def test_orthogonal_vectors_score_0(self):
        """Orthogonal vectors should produce cosine similarity = 0.0."""
        a = np.zeros(EMBEDDING_DIM, dtype=np.float32)
        b = np.zeros(EMBEDDING_DIM, dtype=np.float32)
        a[0] = 1.0
        b[1] = 1.0
        matrix = a.reshape(1, -1)
        scores = cosine_similarity_matrix(matrix, b)
        assert abs(scores[0]) < 1e-5, f"Expected 0.0, got {scores[0]}"

    def test_opposite_vectors_score_neg1(self):
        """Opposite vectors should produce cosine similarity = -1.0."""
        vec = np.random.randn(EMBEDDING_DIM).astype(np.float32)
        matrix = (-vec).reshape(1, -1)
        scores = cosine_similarity_matrix(matrix, vec)
        assert abs(scores[0] + 1.0) < 1e-5, f"Expected -1.0, got {scores[0]}"

    def test_zero_vector_scores_0(self):
        """Zero vector should produce similarity = 0.0 (no div-by-zero)."""
        zero_vec = np.zeros(EMBEDDING_DIM, dtype=np.float32)
        target = np.random.randn(EMBEDDING_DIM).astype(np.float32)
        matrix = zero_vec.reshape(1, -1)
        scores = cosine_similarity_matrix(matrix, target)
        assert scores[0] == 0.0, f"Expected 0.0 for zero vector, got {scores[0]}"

    def test_zero_target_scores_0(self):
        """Zero target should produce similarity = 0.0 for all embeddings."""
        matrix = np.random.randn(5, EMBEDDING_DIM).astype(np.float32)
        zero_target = np.zeros(EMBEDDING_DIM, dtype=np.float32)
        scores = cosine_similarity_matrix(matrix, zero_target)
        assert np.all(scores == 0.0), "All scores should be 0.0 for zero target"

    def test_batch_multiple_vectors(self):
        """Batch of K vectors should return K scores."""
        K = 50
        matrix = np.random.randn(K, EMBEDDING_DIM).astype(np.float32)
        target = np.random.randn(EMBEDDING_DIM).astype(np.float32)
        scores = cosine_similarity_matrix(matrix, target)
        assert scores.shape == (K,)
        # All scores should be in [-1, 1]
        assert np.all(scores >= -1.0 - 1e-5) and np.all(scores <= 1.0 + 1e-5)

    def test_dimension_mismatch_raises(self):
        """Mismatched dimensions should raise ValueError."""
        matrix = np.random.randn(5, 384).astype(np.float32)
        target = np.random.randn(256).astype(np.float32)  # wrong dim
        with pytest.raises(ValueError, match="Dimension mismatch"):
            cosine_similarity_matrix(matrix, target)

    def test_wrong_shape_raises(self):
        """Wrong tensor shapes should raise ValueError."""
        # 1D embeddings
        with pytest.raises(ValueError):
            cosine_similarity_matrix(
                np.random.randn(384).astype(np.float32),
                np.random.randn(384).astype(np.float32),
            )


# ═══════════════════════════════════════════════════════════
# extract_embeddings tests
# ═══════════════════════════════════════════════════════════

class TestExtractEmbeddings:
    def test_extracts_unique_templates(self):
        """Should return only K unique templates, not N rows."""
        df = build_test_df(n_rows=1000, n_unique_messages=10)
        messages, matrix = extract_embeddings(df)
        # Only templates with severity <= 3 (non-null embeddings) should appear
        assert len(messages) <= 10
        assert matrix.shape[1] == EMBEDDING_DIM

    def test_null_embeddings_filtered(self):
        """Templates with only null embeddings (severity > 3) should be excluded."""
        # All severity=6 → no embeddings
        df = build_test_df(
            n_rows=50,
            n_unique_messages=5,
            severity_pattern=[6] * 50,
        )
        messages, matrix = extract_embeddings(df)
        assert len(messages) == 0
        assert matrix.shape == (0, 384)

    def test_float32_output(self):
        """Embedding matrix should be float32."""
        df = build_test_df(n_rows=100, n_unique_messages=5, severity_pattern=[3] * 100)
        _, matrix = extract_embeddings(df)
        assert matrix.dtype == np.float32

    def test_missing_column_raises(self):
        """Missing embedding column should raise ValueError."""
        df = pl.DataFrame({"message": ["hello"], "other": [1]})
        with pytest.raises(ValueError, match="not found"):
            extract_embeddings(df)


# ═══════════════════════════════════════════════════════════
# find_correlated_events tests
# ═══════════════════════════════════════════════════════════

class TestFindCorrelatedEvents:
    def test_self_correlation_is_highest(self):
        """An anomaly's own template should be the highest-scoring match."""
        df = build_test_df(n_rows=500, n_unique_messages=20, severity_pattern=[3] * 500)
        target = random_embedding(seed=0)  # matches "Error template 0"

        result = find_correlated_events(df, target, threshold=0.5)
        assert result.height > 0
        # Top result should be the exact same template
        top_message = result.get_column("message")[0]
        assert top_message == "Error template 0"
        top_score = result.get_column("sim_score")[0]
        assert abs(top_score - 1.0) < 1e-4

    def test_threshold_filtering(self):
        """Only results above threshold should be returned."""
        df = build_test_df(n_rows=200, n_unique_messages=10, severity_pattern=[3] * 200)
        target = random_embedding(seed=0)

        result = find_correlated_events(df, target, threshold=0.99)
        # With random vectors, only the identical template should pass 0.99
        for score in result.get_column("sim_score").to_list():
            assert score > 0.99

    def test_limit_cap(self):
        """Results should be capped at the limit."""
        df = build_test_df(n_rows=1000, n_unique_messages=100, severity_pattern=[3] * 1000)
        target = random_embedding(seed=0)

        result = find_correlated_events(df, target, threshold=0.0, limit=10)
        assert result.height <= 10

    def test_sorted_descending(self):
        """Results should be sorted by sim_score descending."""
        df = build_test_df(n_rows=500, n_unique_messages=20, severity_pattern=[3] * 500)
        target = random_embedding(seed=0)

        result = find_correlated_events(df, target, threshold=0.0)
        scores = result.get_column("sim_score").to_list()
        assert scores == sorted(scores, reverse=True)

    def test_empty_df_returns_empty(self):
        """Empty DataFrame should return empty result."""
        df = build_test_df(n_rows=50, n_unique_messages=5, severity_pattern=[6] * 50)
        target = random_embedding(seed=0)

        result = find_correlated_events(df, target)
        assert result.height == 0
        assert "sim_score" in result.columns

    def test_dictionary_optimization_efficiency(self):
        """
        1,000,000 rows with 500 unique templates should compute
        exactly 500 similarities — not 1,000,000.
        """
        # Build large DF with severe duplication
        n_unique = 500
        n_rows = 10_000  # Use 10K for test speed (logic is identical at 1M)
        df = build_test_df(n_rows=n_rows, n_unique_messages=n_unique, severity_pattern=[3] * n_rows)

        messages, matrix = extract_embeddings(df)
        assert len(messages) == n_unique, (
            f"Dictionary optimization failed: expected {n_unique} unique templates, "
            f"got {len(messages)}"
        )
        assert matrix.shape == (n_unique, EMBEDDING_DIM)

    def test_accepts_list_target(self):
        """Target embedding should accept both list and numpy array."""
        df = build_test_df(n_rows=50, n_unique_messages=5, severity_pattern=[3] * 50)
        target_list = random_embedding(seed=0)
        target_np = np.array(target_list, dtype=np.float32)

        result_list = find_correlated_events(df, target_list, threshold=0.0)
        result_np = find_correlated_events(df, target_np, threshold=0.0)

        assert result_list.height == result_np.height

    def test_result_columns(self):
        """Result should have exactly: host, severity, message, sim_score."""
        df = build_test_df(n_rows=100, n_unique_messages=5, severity_pattern=[3] * 100)
        target = random_embedding(seed=0)

        result = find_correlated_events(df, target, threshold=0.0)
        assert set(result.columns) == {"timestamp_ns", "host", "severity", "message", "sim_score"}
