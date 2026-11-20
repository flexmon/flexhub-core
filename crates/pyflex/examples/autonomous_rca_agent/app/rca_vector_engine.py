"""
RCA Vector Engine — In-process cosine similarity for FlexLog embeddings.

Replaces the FlexDB SIMILARITY UDF with a self-contained NumPy implementation
that operates directly on dictionary-encoded embedding arrays from PyFlex.

Key design:
- Dictionary-level optimization: compute similarity once per unique template,
  then map back to N rows via O(1) index lookups
- BLAS-accelerated via NumPy's @ operator
- Float16 → Float32 upcasting handled transparently
"""

import logging
from typing import Optional

import numpy as np

try:
    import polars as pl
except ImportError:
    raise ImportError("polars is required: pip install polars")

logger = logging.getLogger(__name__)


def cosine_similarity_matrix(embeddings: np.ndarray, target: np.ndarray) -> np.ndarray:
    """
    Vectorized cosine similarity between a matrix of embeddings and a single target vector.

    Args:
        embeddings: (K, D) float32 matrix — K unique template embeddings of dimension D
        target: (D,) float32 vector — the anomaly embedding to compare against

    Returns:
        (K,) float32 array of cosine similarity scores in [-1, 1]
    """
    if embeddings.ndim != 2 or target.ndim != 1:
        raise ValueError(
            f"Expected embeddings (K, D) and target (D,), "
            f"got {embeddings.shape} and {target.shape}"
        )

    if embeddings.shape[1] != target.shape[0]:
        raise ValueError(
            f"Dimension mismatch: embeddings have {embeddings.shape[1]} dims, "
            f"target has {target.shape[0]} dims"
        )

    # BLAS-accelerated dot product: O(K * D)
    dot = embeddings @ target

    # Norms
    emb_norms = np.linalg.norm(embeddings, axis=1)
    target_norm = np.linalg.norm(target)

    # Denominator with zero-division protection
    denom = emb_norms * target_norm
    denom[denom == 0.0] = 1.0  # zero vectors → score 0.0

    return dot / denom


def extract_embeddings(df: "pl.DataFrame", column: str = "embedding") -> tuple[list[str], np.ndarray]:
    """
    Extract unique message templates and their embedding vectors from a Polars DataFrame.

    Handles the Dictionary(UInt32, FixedSizeList(Float16, 384)) encoding by:
    1. Grouping by message to get unique templates
    2. Extracting the first non-null embedding per template
    3. Upcasting Float16 → Float32 for NumPy compatibility

    Args:
        df: Polars DataFrame with 'message' and embedding columns
        column: Name of the embedding column

    Returns:
        Tuple of (template_messages, embedding_matrix) where:
        - template_messages: list of unique message strings
        - embedding_matrix: (K, 384) float32 numpy array
    """
    if column not in df.columns:
        raise ValueError(f"Column '{column}' not found in DataFrame")

    # Get unique message/embedding pairs (dictionary-level dedup)
    unique = df.select("message", column).unique(subset=["message"])

    # Filter out rows where embedding is null (severity > 3 logs)
    unique = unique.filter(pl.col(column).is_not_null())

    if unique.height == 0:
        return [], np.empty((0, 384), dtype=np.float32)

    messages = unique.get_column("message").to_list()

    # Extract embedding vectors — handle Float16 → Float32
    raw_embeddings = unique.get_column(column).to_list()
    vectors = []
    for emb in raw_embeddings:
        if emb is None:
            continue
        vec = np.array(emb, dtype=np.float32)
        vectors.append(vec)

    if not vectors:
        return [], np.empty((0, 384), dtype=np.float32)

    embedding_matrix = np.vstack(vectors)
    return messages, embedding_matrix


def find_correlated_events(
    df: "pl.DataFrame",
    target_embedding: list | np.ndarray,
    threshold: float = 0.85,
    limit: int = 50,
) -> "pl.DataFrame":
    """
    Find log events semantically correlated with a target anomaly embedding.

    This replicates the FlexDB SIMILARITY UDF's dictionary-level optimization:
    1. Extract unique message templates and their embeddings (K vectors)
    2. Compute cosine similarity for K templates (not N rows)
    3. Map scores back to all N rows via a Polars join
    4. Filter by threshold and return top results

    Args:
        df: Polars DataFrame with columns: host, severity, message, embedding
        target_embedding: The anomaly's embedding vector (384-dim)
        threshold: Minimum cosine similarity score (default 0.85)
        limit: Maximum number of correlated events to return (default 50)

    Returns:
        Polars DataFrame with columns: host, severity, message, sim_score
        Sorted by sim_score descending, capped at `limit` rows
    """
    if isinstance(target_embedding, list):
        target = np.array(target_embedding, dtype=np.float32)
    else:
        target = target_embedding.astype(np.float32)

    # Step 1: Dictionary-level extraction
    messages, emb_matrix = extract_embeddings(df)

    if len(messages) == 0:
        logger.warning("No embeddings found in DataFrame — returning empty result")
        return pl.DataFrame(schema={"host": pl.Utf8, "severity": pl.UInt8, "message": pl.Utf8, "sim_score": pl.Float32})

    logger.debug(
        f"Vector engine: {df.height} rows → {len(messages)} unique templates. "
        f"Computing {len(messages)} similarities (not {df.height})."
    )

    # Step 2: Compute K similarities (BLAS-accelerated)
    scores = cosine_similarity_matrix(emb_matrix, target)

    # Step 3: Build a lookup table of message → score
    score_df = pl.DataFrame({
        "message": messages,
        "sim_score": scores.tolist(),
    })

    # Step 4: Join back to all rows, filter, sort, limit
    result = (
        df.select("timestamp_ns", "host", "severity", "message")
        .with_columns(pl.col("message").cast(pl.String))
        .join(score_df.with_columns(pl.col("message").cast(pl.String)), on="message", how="inner")
        .filter(pl.col("sim_score") > threshold)
        .sort("sim_score", descending=True)
        .head(limit)
    )

    return result
