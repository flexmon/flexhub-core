"""
Autonomous RCA Agent Loop — Self-Contained Edition.

This standalone agent polls GCS directly for FlexLog SHD3 shards,
detects semantic anomalies (severity <= 3), and computes in-process
vector similarity to root-cause outages.

ZERO FlexDB dependency. The only external requirement is GCS read access
to the cluster_logs shard directory.

Architecture:
  1. Epoch discovery via wall-clock + GCS HEAD probes (not listing)
  2. Single-shard download for anomaly detection
  3. Rolling window scan for vector correlation (60 epochs = 60 minutes)
  4. In-process NumPy cosine similarity with dictionary-level optimization
  5. Incident dispatch to PagerDuty / Slack webhooks
"""

import os
import sys
import time
import json
import logging

import numpy as np

try:
    import polars as pl
except ImportError:
    print("FATAL: polars not installed", file=sys.stderr)
    sys.exit(1)

try:
    import pyflex
except ImportError:
    logging.warning("pyflex not importable — will fail on GCS operations")

try:
    from google.cloud import storage as gcs_storage
except ImportError:
    gcs_storage = None
    logging.warning("google-cloud-storage not installed — cannot run")

from rca_vector_engine import find_correlated_events

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════
# Configuration — derived from the FlexLog manifest
# ═══════════════════════════════════════════════════════════

GCS_BUCKET   = os.environ.get("RCA_GCS_BUCKET", "my-bucket")
GCS_PREFIX   = os.environ.get("RCA_GCS_PREFIX", "data/cluster_logs")
PIPELINE     = os.environ.get("RCA_PIPELINE", "cluster_logs")
EPOCH_INTERVAL = int(os.environ.get("RCA_EPOCH_INTERVAL", "60"))

# Correlation parameters
SIMILARITY_THRESHOLD = float(os.environ.get("RCA_SIMILARITY_THRESHOLD", "0.85"))
CORRELATION_WINDOW   = int(os.environ.get("RCA_CORRELATION_WINDOW", "60"))  # epochs
MAX_CORRELATED       = int(os.environ.get("RCA_MAX_CORRELATED", "50"))

# ═══════════════════════════════════════════════════════════
# Vertex AI Gemini Configuration
# ═══════════════════════════════════════════════════════════
os.environ["GOOGLE_GENAI_USE_VERTEXAI"] = "1"
os.environ["GOOGLE_CLOUD_LOCATION"] = "us-east4"
os.environ["GOOGLE_CLOUD_PROJECT"] = os.environ.get("GOOGLE_CLOUD_PROJECT", "my-gcp-project")

try:
    from google import genai
    from google.genai import types
except ImportError:
    genai = None
    logging.warning("google-genai not installed - Generative AI disabled")

# Polling interval
POLL_INTERVAL_SECS = int(os.environ.get("RCA_POLL_INTERVAL", "10"))

# Webhook endpoints
WEBHOOK_SLACK = os.environ.get("SLACK_WEBHOOK", "mock")
WEBHOOK_PD    = os.environ.get("PAGERDUTY_WEBHOOK", "mock")

# ═══════════════════════════════════════════════════════════
# Semantic Suppression & Leaky Bucket State
# ═══════════════════════════════════════════════════════════

class SuppressionManager:
    def __init__(self, bucket_name: str, config_prefix: str = "config/suppressions.json"):
        self.bucket_name = bucket_name
        self.config_prefix = config_prefix
        self.suppressions = []
        self.matrix = None
        self.limits = None
        self.max_freqs = None
        self._counts = {}
        self._last_etag = None
        self._client = None
    
    def _get_client(self):
        if self._client is None and gcs_storage is not None:
            self._client = gcs_storage.Client()
        return self._client

    def sync(self):
        try:
            client = self._get_client()
            if not client:
                return
            bucket = client.bucket(self.bucket_name)
            blob = bucket.blob(self.config_prefix)
            blob.reload()
            if blob.etag != self._last_etag:
                data = json.loads(blob.download_as_string())
                self.suppressions = data.get("suppressions", [])
                if self.suppressions:
                    matrix = []
                    limits = []
                    max_freqs = []
                    for s in self.suppressions:
                        vec = np.array(s["vector"], dtype=np.float32)
                        norm = np.linalg.norm(vec)
                        if norm > 0:
                            vec = vec / norm
                        matrix.append(vec)
                        limits.append(s.get("similarity_limit", 0.95))
                        max_freqs.append(s.get("max_frequency_per_hr", 1000))
                    
                    self.matrix = np.array(matrix, dtype=np.float32)
                    self.limits = np.array(limits, dtype=np.float32)
                    self.max_freqs = np.array(max_freqs, dtype=np.int32)
                    logger.info(f"Loaded {len(self.suppressions)} suppression vectors from GCS")
                else:
                    self.matrix = None
                self._last_etag = blob.etag
        except Exception as e:
            if "404" in str(e):
                pass
            else:
                logger.warning(f"Failed to sync suppressions from GCS: {e}")

    def evaluate(self, anomaly_vector) -> tuple[bool, str]:
        if self.matrix is None or anomaly_vector is None:
            return False, ""
        
        vec = np.array(anomaly_vector, dtype=np.float32)
        norm = np.linalg.norm(vec)
        if norm > 0:
            vec = vec / norm
        else:
            return False, ""

        similarities = np.dot(self.matrix, vec)
        triggered_idx = np.where(similarities > self.limits)[0]
        
        if len(triggered_idx) > 0:
            best_idx = triggered_idx[np.argmax(similarities[triggered_idx])]
            sup_def = self.suppressions[best_idx]
            sup_id = sup_def.get("id", f"sup_{best_idx}")
            
            now = time.time()
            if sup_id not in self._counts:
                self._counts[sup_id] = []
            self._counts[sup_id] = [t for t in self._counts[sup_id] if now - t < 3600]
            
            self._counts[sup_id].append(now)
            freq = len(self._counts[sup_id])
            max_freq = self.max_freqs[best_idx]
            
            if freq >= max_freq:
                return False, f"BREACH: Suppression {sup_id} exceeded {max_freq}/hr limit!"
            else:
                return True, f"Silenced by suppression {sup_id} (sim: {similarities[best_idx]:.3f}, freq: {freq}/{max_freq})"
            
        return False, ""

suppression_manager = SuppressionManager(bucket_name=GCS_BUCKET)

# ═══════════════════════════════════════════════════════════
# Shard Addressing — Deterministic filename construction
# ═══════════════════════════════════════════════════════════

def shard_filename(window_start: int) -> str:
    """Construct the deterministic shard filename from the manifest file_pattern."""
    return f"{PIPELINE}-w{window_start}.shd3"


def shard_gcs_path(window_start: int) -> str:
    """Full GCS object path for a shard."""
    return f"{GCS_PREFIX}/{shard_filename(window_start)}"


def shard_uri(window_start: int) -> str:
    """Full gs:// URI for a single shard file."""
    return f"gs://{GCS_BUCKET}/{shard_gcs_path(window_start)}"


# ═══════════════════════════════════════════════════════════
# Epoch Discovery — Wall-clock + HEAD probes
# ═══════════════════════════════════════════════════════════

def _extract_timestamp(filename: str) -> int:
    """Extract the window timestamp from a shard filename like 'cluster_logs-w1775403242.shd3'."""
    try:
        w_idx = filename.index("-w") + 2
        dot_idx = filename.index(".", w_idx)
        return int(filename[w_idx:dot_idx])
    except (ValueError, IndexError):
        return 0


def poll_max_epoch(gcs_client) -> int:
    """
    Declarative epoch discovery via wall-clock + GCS HEAD probes.

    Strategy:
    1. Compute the current epoch boundary from wall clock
    2. Probe backwards from now in EPOCH_INTERVAL steps
    3. The first shard that EXISTS is the latest available epoch
    4. Maximum 5 probes (5 minutes of lookback)

    Fallback: if no aligned shards exist (transition period before FlexLog
    alignment fix is deployed), do a one-time prefix listing to find the
    max timestamp from any shard file.

    Cost: O(1) to O(5) HEAD requests normally. O(N) listing only as fallback.
    """
    now = int(time.time())
    current_window = (now // EPOCH_INTERVAL) * EPOCH_INTERVAL

    bucket = gcs_client.bucket(GCS_BUCKET)

    # Fast path: aligned HEAD probes
    for i in range(5):
        candidate_ts = current_window - (i * EPOCH_INTERVAL)
        blob_path = shard_gcs_path(candidate_ts)
        blob = bucket.blob(blob_path)
        if blob.exists():
            return candidate_ts

    # Fallback: prefix listing for legacy non-aligned shards
    logger.debug("HEAD probes missed — falling back to prefix listing (legacy shards)")
    prefix = f"{GCS_PREFIX}/{PIPELINE}-w"
    max_ts = 0
    for blob in bucket.list_blobs(prefix=prefix):
        name = blob.name.rsplit("/", 1)[-1]
        ts = _extract_timestamp(name)
        if ts > max_ts:
            max_ts = ts

    return max_ts


# ═══════════════════════════════════════════════════════════
# Anomaly Detection — Single shard download + severity filter
# ═══════════════════════════════════════════════════════════

def check_anomalies(epoch_ts: int) -> dict | None:
    """
    Download a single shard by its deterministic filename,
    decode it, and check for severity <= 3 anomalies.

    Returns the first anomaly row as a dict, or None if the epoch is clean.
    """
    uri = shard_uri(epoch_ts)

    try:
        ds = pyflex.open(uri)
        df = ds.collect()
    except Exception as e:
        msg = str(e)
        if "No data files found" in msg or "404" in msg:
            logger.debug(f"Epoch {epoch_ts} is empty (no logs written).")
        else:
            logger.warning(f"Failed to read shard at epoch {epoch_ts}: {e}")
        return None

    # Strip agent self-events before anomaly detection
    df = strip_self_events(df)

    # Severity gate: only care about Error (3), Critical (2), Alert (1), Emergency (0)
    anomalies = df.filter(
        (pl.col("severity") <= 3)
    )

    if anomalies.height > 0:
        for row in anomalies.iter_rows(named=True):
            emb = row.get("embedding")
            is_suppressed, reason = suppression_manager.evaluate(emb)
            if is_suppressed:
                logger.info(f"[SUPPRESSED] Epoch {epoch_ts}: {reason}")
                return None
            elif "BREACH" in reason:
                logger.error(f"[SUPPRESSION BREACH] {reason} dispatching instantly.")
                new_row = dict(row)
                original_msg = new_row.get("message", "")
                new_row["message"] = f"[SUPPRESSION BREACH] {reason} | Original: {original_msg}"
                return new_row
                
        return anomalies.row(0, named=True)
    return None


# ═══════════════════════════════════════════════════════════
# Vector Correlation — Rolling window + in-process similarity
# ═══════════════════════════════════════════════════════════

import gc

# ── Phase 2: Self-Event Exclusion Filter ──
# The agent's own log output gets captured by FlexLog and re-ingested.
# Strip these meta-events before any correlation to prevent feedback loops.
_SELF_EVENT_PATTERNS = [
    "ALERT TRIGGERED:",
    "DEDUCED ROOT CAUSE",
    "[SLACK STUB]",
    "[PAGERDUTY STUB]",
    "Dispatching webhook:",
    "Dispatching incident:",
    "Vector engine found",
    "Vector engine:",
    "Autonomous RCA Agent",
    "New data:",
    "Semantic anomaly at epoch",
]


def strip_self_events(df: pl.DataFrame) -> pl.DataFrame:
    """Remove the agent's own log output from the DataFrame.
    
    FlexLog captures everything written to stdout/stderr, including the
    agent's own ALERT TRIGGERED, DEDUCED ROOT CAUSE, and webhook dispatch
    messages. These meta-events pollute the correlation window and create
    recursive nested chains. Strip them before any processing.
    """
    if "message" not in df.columns:
        return df
    
    msg_col = pl.col("message").cast(pl.String)
    mask = pl.lit(True)
    for pattern in _SELF_EVENT_PATTERNS:
        mask = mask & ~msg_col.str.contains(pattern, literal=True)
    
    before = df.height
    result = df.filter(mask)
    dropped = before - result.height
    if dropped > 0:
        logger.debug(f"Self-event filter: stripped {dropped}/{before} meta-events")
    return result



def find_root_cause(epoch_ts: int, anomaly: dict) -> pl.DataFrame:
    """
    Multi-Anchor Fan-Out Correlation with Streaming Shard Processing.

    Instead of loading the entire 60-minute window into memory (which fails at
    high volume), this incrementally streams each shard, runs the K vector searches,
    extracts the Top N local matches, and discards the shard immediately.
    Memory footprint never exceeds a single 1-minute epoch.
    """
    window_secs = CORRELATION_WINDOW * EPOCH_INTERVAL
    logger.info(
        f"Streaming {window_secs}s window for multi-anchor correlation "
        f"({time.ctime(epoch_ts - window_secs)} \u2192 {time.ctime(epoch_ts)})"
    )

    # ── Collect ALL unique anomaly anchors from the trigger epoch ──
    trigger_uri = shard_uri(epoch_ts)
    anchors = []
    try:
        trigger_ds = pyflex.open(trigger_uri)
        trigger_df = strip_self_events(trigger_ds.collect())
        anomaly_sigs = (
            trigger_df
            .filter(pl.col("severity") <= 3)
            .filter(pl.col("embedding").is_not_null())
            .unique(subset=["message"])
        )
        for row in anomaly_sigs.iter_rows(named=True):
            emb = row.get("embedding")
            if emb is not None:
                anchors.append(emb)
    except Exception as e:
        logger.warning(f"Could not load trigger shard for multi-anchor: {e}")

    if not anchors:
        target_embedding = anomaly.get("embedding")
        if target_embedding is None:
            logger.warning("Anomaly has no embedding \u2014 cannot run vector correlation")
            return pl.DataFrame()
        anchors = [target_embedding]

    logger.info(f"Multi-anchor fan-out: {len(anchors)} unique anomaly anchors")

    # ── Run K similarity searches Incrementally per Shard (Map Stage) ──
    all_correlated = []
    per_anchor_limit = max(10, MAX_CORRELATED // len(anchors))
    lower_threshold = max(0.75, SIMILARITY_THRESHOLD - 0.05)
    
    loaded_shards = 0
    total_scanned_rows = 0

    for i in range(CORRELATION_WINDOW):
        ts = epoch_ts - (i * EPOCH_INTERVAL)
        uri = shard_uri(ts)
        try:
            ds = pyflex.open(uri)
            frame = ds.collect()
            if frame.height == 0:
                continue
                
            projected = frame.select("timestamp_ns", "host", "severity", "message", "embedding").clone()
            clean_shard = strip_self_events(projected)
            total_scanned_rows += clean_shard.height
            
            # Immediately correlate against this chunk
            for j, anchor_emb in enumerate(anchors):
                try:
                    correlated = find_correlated_events(
                        clean_shard,
                        anchor_emb,
                        threshold=lower_threshold,
                        limit=per_anchor_limit,
                    )
                    if correlated.height > 0:
                        all_correlated.append(correlated)
                except Exception as e:
                    pass
            
            loaded_shards += 1
            
            # Very aggressive memory freeing
            del clean_shard
            del projected
            del frame
            del ds
            
        except Exception:
            continue
            
        if i % 10 == 0:
            gc.collect()
            
    logger.info(f"Streamed {loaded_shards}/{CORRELATION_WINDOW} shards for correlation window")

    if not all_correlated:
        logger.warning("No correlated events found across any anchor")
        return pl.DataFrame(schema={
            "host": pl.Utf8,
            "severity": pl.UInt8,
            "message": pl.Utf8,
            "sim_score": pl.Float32,
        })

    # ── Final Global Merge and Deduplicate (Reduce Stage) ──
    merged = pl.concat(all_correlated)
    deduplicated = (
        merged
        .sort("sim_score", descending=True)
        .unique(subset=["timestamp_ns", "message"], keep="first")
        .sort("timestamp_ns")
        .head(MAX_CORRELATED)
    )

    logger.info(
        f"Multi-anchor result: {deduplicated.height} unique correlated events "
        f"from {len(anchors)} anchors (scanned {total_scanned_rows} rows)"
    )

    return deduplicated


import re

# Precompile host extraction patterns (hot path)
_RE_JSON_HOST = re.compile(r'"host"\s*:\s*"([^"]+)"')
_RE_LOGFMT_HOST = re.compile(r'\bhost=([\w.:-]+)')
_RE_PLAINTEXT_HOST = re.compile(
    r'\[(?:EMERGENCY|ALERT|CRITICAL|ERROR|WARNING|INFO|DEBUG)\]\s+'
    r'([\w.:-]+)\s+[\w.:-]+:'
)


def extract_origin_host(msg: str, fallback: str = "") -> str:
    """Extract the true originating host from inside a log message.
    
    FlexLog DaemonSet agents flatten all events to their own pod name
    (e.g. flexlog-agent-l857f). The real source host is embedded in the
    message body in one of three formats:
      - JSON:      {"host": "kafka-broker-2", ...}
      - logfmt:    host=kafka-broker-2 svc=kafka ...
      - plaintext: 2026-04-05T... [CRITICAL] kafka-broker-2 kafka: ...
    
    Returns the extracted host, or `fallback` if extraction fails.
    """
    if not isinstance(msg, str):
        return fallback
    
    # Try JSON format first (most structured)
    m = _RE_JSON_HOST.search(msg)
    if m:
        return m.group(1)
    
    # Try logfmt format
    m = _RE_LOGFMT_HOST.search(msg)
    if m:
        return m.group(1)
    
    # Try plaintext format: [LEVEL] hostname service:
    m = _RE_PLAINTEXT_HOST.search(msg)
    if m:
        return m.group(1)
    
    return fallback


def enrich_origin_hosts(df: pl.DataFrame) -> pl.DataFrame:
    """Add an 'origin_host' column to a DataFrame by extracting the real host
    from the message text. Falls back to the existing 'host' column if
    extraction fails for a given row.
    """
    origins = []
    hosts = df.get_column("host").to_list()
    messages = df.get_column("message").to_list()
    for host, msg in zip(hosts, messages):
        extracted = extract_origin_host(msg, fallback=host)
        origins.append(extracted)
    return df.with_columns(pl.Series("origin_host", origins))


def enrich_error_signatures(df: pl.DataFrame) -> pl.DataFrame:
    """Add an 'error_sig' column containing the cleaned error signature
    for each row. This normalizes raw messages (which differ by timestamp,
    partition number, order_id, etc.) into canonical error categories.
    """
    sigs = [extract_error_signature(m) for m in df.get_column("message").to_list()]
    return df.with_columns(pl.Series("error_sig", sigs))


# Precompile dependency extraction patterns
_RE_DEP_FROM = re.compile(r'from\s+([\w-]+)', re.IGNORECASE)
_RE_DEP_UPSTREAM = re.compile(r'upstream\s+([\w.-]+)', re.IGNORECASE)
_RE_DEP_CONNECT = re.compile(r'(?:connection|connect)\s+(?:to|with)\s+([\w.-]+)', re.IGNORECASE)
_RE_DEP_LOOKUP = re.compile(r'lookup\s+(?:failed\s+for\s+)?([\w.-]+)', re.IGNORECASE)


def extract_service_dependency(msg: str) -> str | None:
    """Extract the upstream service that an error references.
    
    Parses dependency references like:
      - 'HTTP 504 from payment-service'      → payment-service
      - 'upstream ingress-controller-0:443'   → ingress-controller-0
      - 'connection to postgres-primary'      → postgres-primary
      - 'DNS lookup failed for postgres-primary.database.svc' → postgres-primary
    """
    if not isinstance(msg, str):
        return None
    
    for pattern in [_RE_DEP_UPSTREAM, _RE_DEP_FROM, _RE_DEP_CONNECT, _RE_DEP_LOOKUP]:
        m = pattern.search(msg)
        if m:
            dep = m.group(1).split(':')[0].split('.')[0]  # strip port/FQDN
            # Filter out noise words
            if dep.lower() not in ('the', 'a', 'an', 'it', 'this', 'that', 'null', 'error'):
                return dep
    return None


def build_dependency_chain(correlated_df: pl.DataFrame) -> str:
    """Build a multi-tier causal dependency chain from the correlated events.
    
    Scans error messages for references to upstream services, then constructs
    a chain: ServiceA → depends on → ServiceB → depends on → ServiceC.
    This gives the LLM the cross-tier topology it needs for cascade reasoning.
    """
    host_col = "origin_host" if "origin_host" in correlated_df.columns else "host"
    sig_col = "error_sig" if "error_sig" in correlated_df.columns else "message"
    
    # Build edges: (origin_host) --depends-on--> (upstream_service)
    edges = {}  # origin → set of upstream deps
    messages = correlated_df.get_column("message").to_list()
    origins = correlated_df.get_column(host_col).to_list()
    
    for origin, msg in zip(origins, messages):
        dep = extract_service_dependency(msg)
        if dep and dep != origin:
            # Normalize to service base name (strip pod suffix like -1, -2, -3)
            origin_base = re.sub(r'-\d+$', '', origin)
            dep_base = re.sub(r'-\d+$', '', dep)
            if origin_base != dep_base:
                edges.setdefault(origin_base, set()).add(dep_base)
    
    if not edges:
        return ""
    
    # Build chain lines
    chain_lines = []
    for origin, deps in sorted(edges.items()):
        for dep in sorted(deps):
            chain_lines.append(f"  {origin} → depends on → {dep}")
    
    return "Upstream Dependency Graph:\n" + "\n".join(chain_lines)


def extract_error_signature(msg: str, max_len: int = 120) -> str:
    """Extract a concise error signature from a raw log message.
    
    Strips structured K8s metadata, JSON payloads, and Go struct dumps
    down to the actionable error text that an SRE would care about.
    """
    if not isinstance(msg, str):
        return str(msg)[:max_len]
    
    # Strip common structured prefixes (Go log format, JSON wrapper)
    # Remove leading Go-style log prefix: I0405 21:11:51.486839  1 file.go:199]
    msg = re.sub(r'^[IWEF]\d{4}\s+[\d:.]+\s+\d+\s+\S+\]\s*', '', msg)
    # Remove leading JSON wrapper keys
    msg = re.sub(r'^\{.*?"msg"\s*:\s*"', '', msg)
    msg = msg.rstrip('"}'  )
    # Remove Go struct dumps: map[...], &Pod{...}, VolumeSource{...}
    msg = re.sub(r'(map\[|&\w+\{).*', '', msg)
    
    result = msg.strip()
    if len(result) > max_len:
        return result[:max_len] + "\u2026"
    return result if result else msg[:max_len]



def mine_temporal_edges(df: pl.DataFrame, max_edges: int = 5) -> str:
    """Lightweight Granger-like temporal precedence mining.
    
    Finds error signatures that consistently precede other signatures
    within a 1-15 second window. If error A on host X consistently
    appears before error B on host Y, that's a causal edge.
    
    Returns a formatted string for the LLM profile, or empty string
    if no causal edges are found.
    """
    host_col = "origin_host" if "origin_host" in df.columns else "host"
    sig_col = "error_sig" if "error_sig" in df.columns else "message"
    
    # Get unique signatures with their timestamps and first host
    sigs = (
        df
        .group_by(sig_col)
        .agg([
            pl.col("timestamp_ns").sort().alias("times"),
            pl.col(host_col).first().alias("first_host"),
        ])
        .filter(pl.col("times").list.len() >= 1)
    )
    
    if sigs.height < 2:
        return ""
    
    sig_list = sigs.to_dicts()
    edges = []
    
    for i, a in enumerate(sig_list):
        a_times = a["times"]
        for b in sig_list[i+1:]:
            b_times = b["times"]
            
            # Count how many times A precedes B by 1-15 seconds
            a_before_b = 0
            b_before_a = 0
            for at in a_times[:5]:   # limit inner iterations
                for bt in b_times[:5]:
                    delta_s = (bt - at) / 1_000_000_000  # ns to seconds
                    if 1.0 < delta_s < 15.0:
                        a_before_b += 1
                    elif 1.0 < -delta_s < 15.0:
                        b_before_a += 1
            
            if a_before_b >= 2:
                median_delta = 0
                deltas = []
                for at in a_times[:5]:
                    for bt in b_times[:5]:
                        d = (bt - at) / 1_000_000_000
                        if 1.0 < d < 15.0:
                            deltas.append(d)
                if deltas:
                    median_delta = sorted(deltas)[len(deltas) // 2]
                
                edges.append({
                    "cause_sig": a[sig_col][:80],
                    "cause_host": a["first_host"],
                    "effect_sig": b[sig_col][:80],
                    "effect_host": b["first_host"],
                    "confidence": a_before_b,
                    "delta_s": round(median_delta, 1),
                })
            
            if b_before_a >= 2:
                deltas = []
                for bt in b_times[:5]:
                    for at in a_times[:5]:
                        d = (at - bt) / 1_000_000_000
                        if 1.0 < d < 15.0:
                            deltas.append(d)
                median_delta = sorted(deltas)[len(deltas) // 2] if deltas else 0
                
                edges.append({
                    "cause_sig": b[sig_col][:80],
                    "cause_host": b["first_host"],
                    "effect_sig": a[sig_col][:80],
                    "effect_host": a["first_host"],
                    "confidence": b_before_a,
                    "delta_s": round(median_delta, 1),
                })
    
    if not edges:
        return ""
    
    # Sort by confidence and take top N
    edges.sort(key=lambda e: e["confidence"], reverse=True)
    edges = edges[:max_edges]
    
    lines = ["Temporal Causality Edges (by confidence):"]
    for e in edges:
        lines.append(
            f"  [{e['confidence']}x] {e['cause_sig']}"
            f"  \u2192({e['delta_s']}s)\u2192  {e['effect_sig']}"
        )
    
    return "\n".join(lines)


def build_statistical_profile(correlated_df: pl.DataFrame) -> str:
    """Pre-digest the correlation window into a compact statistical profile.
    
    Groups by error_sig (canonical error signature) instead of raw message,
    which collapses timestamp-differentiated duplicates into meaningful
    frequency distributions. Also builds an upstream dependency graph.
    """
    total = correlated_df.height
    host_col = "origin_host" if "origin_host" in correlated_df.columns else "host"
    sig_col = "error_sig" if "error_sig" in correlated_df.columns else "message"
    hosts = correlated_df.get_column(host_col).unique().sort().to_list()
    
    # \u2500\u2500 Error Pattern Distribution (top 5 by frequency) \u2500\u2500
    error_dist = (
        correlated_df
        .group_by(sig_col)
        .agg([
            pl.len().alias("count"),
            pl.col(host_col).n_unique().alias("hosts_affected"),
            pl.col("severity").min().alias("max_severity"),
        ])
        .sort("count", descending=True)
        .head(5)
    )
    
    freq_lines = []
    for row in error_dist.iter_rows(named=True):
        pct = (row["count"] / total) * 100
        freq_lines.append(
            f"  [{pct:5.1f}%] {row['count']:>3}x across {row['hosts_affected']} host(s), "
            f"sev={row['max_severity']}: {row[sig_col]}"
        )
    
    # \u2500\u2500 Temporal Cascade (earliest appearance per unique error signature) \u2500\u2500
    temporal = (
        correlated_df
        .group_by(sig_col)
        .agg([
            pl.col("timestamp_ns").min().alias("first_seen"),
            pl.col(host_col).first().alias("first_host"),
        ])
        .sort("first_seen")
        .head(5)
    )
    
    cascade_lines = []
    for i, row in enumerate(temporal.iter_rows(named=True), 1):
        cascade_lines.append(f"  {i}. [{row['first_host']}] {row[sig_col]}")
    
    # \u2500\u2500 Severity Breakdown \u2500\u2500
    sev_dist = (
        correlated_df
        .group_by("severity")
        .agg(pl.len().alias("count"))
        .sort("severity")
    )
    sev_parts = [f"sev{r['severity']}={r['count']}" for r in sev_dist.iter_rows(named=True)]
    
    # \u2500\u2500 Dependency Chain \u2500\u2500
    dep_chain = build_dependency_chain(correlated_df)
    
    # \u2500\u2500 Temporal Causality Edges \u2500\u2500
    causal_edges = mine_temporal_edges(correlated_df)
    
    # \u2500\u2500 Compose Profile \u2500\u2500
    sections = [
        f"Correlation Window: {total} events across {len(hosts)} hosts",
        f"Hosts: {', '.join(hosts[:8])}{'...' if len(hosts) > 8 else ''}",
        f"Severity Mix: {', '.join(sev_parts)}",
        "",
        "Error Frequency Distribution:",
        "\n".join(freq_lines),
        "",
        "Temporal Cascade (earliest \u2192 latest):",
        "\n".join(cascade_lines),
    ]
    if dep_chain:
        sections.append("")
        sections.append(dep_chain)
    if causal_edges:
        sections.append("")
        sections.append(causal_edges)
    
    return "\n".join(sections)




def deduce_root_cause(anomaly: dict, correlated_df: pl.DataFrame) -> dict:
    """
    Two-stage RCA engine:
      Stage 1 (Polars): Deterministic statistical extraction — error distributions,
                         host blast radius, temporal cascade, severity breakdown.
      Stage 2 (Gemini): Natural language synthesis from the pre-digested profile.
    
    Returns a structured dict:
      - narrative:    Human-readable root cause (LLM or heuristic fallback)
      - profile:      Deterministic statistical profile (Polars-computed)
      - spark_host:   Host where the first error appeared
      - spark_error:  First error signature
      - fire_host:    Host with the dominant error pattern
      - fire_error:   Dominant error signature
      - fire_pct:     Dominant error frequency percentage
      - hosts:        List of all affected hosts
      - source:       'llm' or 'heuristic' — which engine produced the narrative
    """
    if correlated_df.height == 0:
        return {
            "narrative": "Unknown System Anomaly - no correlations found.",
            "profile": "",
            "source": "none",
        }
    
    # ── Stage 0: Enrich origin hosts and error signatures from message text ──
    correlated_df = enrich_origin_hosts(correlated_df)
    correlated_df = enrich_error_signatures(correlated_df)
    host_col = "origin_host"
    sig_col = "error_sig"
    
    # ── Stage 1: Deterministic Statistical Extraction (Polars) ──
    sorted_df = correlated_df.sort("timestamp_ns")
    
    # Temporal Precursor (The Spark) — chronologically first event
    precursor = sorted_df.row(0, named=True)
    spark_host = precursor[host_col]
    spark_error = precursor[sig_col]
    
    # Volume Dominant Driver (The Fire) — highest frequency pattern
    grouped = (
        correlated_df
        .group_by([host_col, sig_col])
        .agg(pl.len().alias("count"))
        .sort("count", descending=True)
    )
    top_cause = grouped.row(0)
    fire_host = top_cause[0]
    fire_error = top_cause[1]
    fire_count = top_cause[2]
    fire_pct = (fire_count / correlated_df.height) * 100
    
    # Build the full statistical profile
    profile = build_statistical_profile(correlated_df)
    affected_hosts = correlated_df.get_column(host_col).unique().sort().to_list()
    
    # Base result with all deterministic fields
    result = {
        "profile": profile,
        "spark_host": spark_host,
        "spark_error": spark_error,
        "fire_host": fire_host,
        "fire_error": fire_error,
        "fire_pct": round(fire_pct, 1),
        "hosts": affected_hosts,
    }
    
    # Heuristic fallback (always available)
    heuristic_rca = (
        f"RCA: '{spark_error}' on {spark_host} preceded a cascade where "
        f"'{fire_error}' dominated {fire_pct:.1f}% of {correlated_df.height} "
        f"correlated events across {len(affected_hosts)} hosts."
    )
    
    # ── Stage 2: Vertex AI Gemini Natural Language Synthesis ──
    if genai is None:
        result["narrative"] = heuristic_rca
        result["source"] = "heuristic"
        return result

    try:
        client = genai.Client()
        
        system_instruction = (
            "You are an AIOps Site Reliability Engineer. Given a pre-computed statistical profile "
            "of a cluster anomaly, write a concise root cause analysis suitable for a Slack incident "
            "channel. State the root cause, the blast radius, and the recommended action. "
            "No markdown formatting, no greetings, just the analysis."
        )
        
        contents = (
            f"TEMPORAL SPARK (first error): {spark_error} on {spark_host}\n"
            f"DOMINANT SYMPTOM ({fire_pct:.1f}%): {fire_error} on {fire_host}\n\n"
            f"{profile}"
        )
        
        response = client.models.generate_content(
            model='gemini-2.5-flash',
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction,
                temperature=0.2,
                max_output_tokens=256,
            )
        )
        
        output_text = response.text.strip()
        if output_text:
            result["narrative"] = output_text
            result["source"] = "gemini"
            return result
            
    except Exception as e:
        logger.error(f"Vertex AI Gemini synthesis failed (falling back to heuristics): {e}")
        
    result["narrative"] = heuristic_rca
    result["source"] = "heuristic"
    return result

# ═══════════════════════════════════════════════════════════
# Incident Dispatch
# ═══════════════════════════════════════════════════════════

def send_webhooks(anomaly: dict, correlated_df: pl.DataFrame):
    """Dispatch incident to PagerDuty and Slack webhooks."""
    safe_msg = str(anomaly.get("message", ""))[:2000]
    logger.info(f"🚨 ALERT TRIGGERED: {safe_msg}")

    rca = deduce_root_cause(anomaly, correlated_df)
    safe_narrative = rca.get('narrative', '').replace('\n', ' | ')
    logger.info(f"🔍 DEDUCED ROOT CAUSE [{rca.get('source', '?')}]: {safe_narrative}")

    payload = {
        "incident": safe_msg,
        "severity": anomaly.get("severity", -1),
        "correlated_events_count": correlated_df.height,
        # ── Human-readable narrative (LLM or heuristic) ──
        "root_cause_analysis": rca.get("narrative", ""),
        "rca_source": rca.get("source", "unknown"),
        # ── Deterministic statistical profile (Polars-computed) ──
        "statistical_profile": rca.get("profile", ""),
        "spark": {
            "host": rca.get("spark_host", ""),
            "error": rca.get("spark_error", ""),
        },
        "dominant_symptom": {
            "host": rca.get("fire_host", ""),
            "error": rca.get("fire_error", ""),
            "frequency_pct": rca.get("fire_pct", 0),
        },
        "blast_radius": {
            "hosts": rca.get("hosts", []),
            "host_count": len(rca.get("hosts", [])),
        },
    }

    if WEBHOOK_SLACK == "mock":
        logger.info(f"[SLACK STUB] Dispatching webhook: {str(payload)}")

    if WEBHOOK_PD == "mock":
        logger.info(f"[PAGERDUTY STUB] Dispatching incident: {str(payload)}")


# ═══════════════════════════════════════════════════════════
# Main Agent Loop
# ═══════════════════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("Autonomous RCA Agent — Self-Contained Edition")
    logger.info(f"  Bucket:     gs://{GCS_BUCKET}/{GCS_PREFIX}/")
    logger.info(f"  Pipeline:   {PIPELINE}")
    logger.info(f"  Interval:   {EPOCH_INTERVAL}s")
    logger.info(f"  Window:     {CORRELATION_WINDOW} epochs ({CORRELATION_WINDOW * EPOCH_INTERVAL}s)")
    logger.info(f"  Threshold:  {SIMILARITY_THRESHOLD}")
    logger.info(f"  Poll every: {POLL_INTERVAL_SECS}s")
    logger.info(f"  FlexDB:     NOT REQUIRED (self-contained)")
    logger.info("=" * 60)

    # Initialize GCS client for HEAD probes
    if gcs_storage is None:
        logger.error("google-cloud-storage is required — install with: pip install google-cloud-storage")
        sys.exit(1)

    gcs_client = gcs_storage.Client()
    logger.info("Using google-cloud-storage for HEAD probes")

    last_epoch = poll_max_epoch(gcs_client)
    logger.info(f"Initial epoch: {last_epoch} ({time.ctime(last_epoch)})")

    consecutive_failures = 0
    cooldown_cache: dict[str, int] = {}
    COOLDOWN_SECONDS = CORRELATION_WINDOW * EPOCH_INTERVAL

    while True:
        time.sleep(POLL_INTERVAL_SECS)
        suppression_manager.sync()

        try:
            curr = poll_max_epoch(gcs_client)
            consecutive_failures = 0
        except Exception as e:
            consecutive_failures += 1
            if consecutive_failures > 3:
                logger.error(f"Persistent GCS connectivity failure after {consecutive_failures} attempts: {e}")
            else:
                logger.warning(f"Transient GCS poll glitch (attempt {consecutive_failures}/3): {e}")
            continue

        if curr > last_epoch:
            # Process all new aligned epochs since last check
            new_epochs = []
            ts = last_epoch + EPOCH_INTERVAL
            while ts <= curr:
                new_epochs.append(ts)
                ts += EPOCH_INTERVAL

            logger.info(
                f"New data: {len(new_epochs)} epochs "
                f"({time.ctime(last_epoch)} → {time.ctime(curr)})"
            )

            for epoch_ts in new_epochs:
                # Prune old incident signatures
                cutoff_ts = epoch_ts - COOLDOWN_SECONDS
                cooldown_cache = {k: v for k, v in cooldown_cache.items() if v > cutoff_ts}

                anomaly = check_anomalies(epoch_ts)
                if anomaly:
                    msg = anomaly.get("message", "")
                    if msg in cooldown_cache:
                        child_payload = {
                            "incident": msg,
                            "severity": anomaly.get("severity"),
                            "update_type": "child_thread",
                            "status": "ongoing"
                        }
                        if WEBHOOK_SLACK == "mock":
                            logger.info(f"[SLACK STUB] Dispatching webhook (THREAD UPDATE): {str(child_payload)}")
                        if WEBHOOK_PD == "mock":
                            logger.info(f"[PAGERDUTY STUB] Dispatching incident update (CHILD): {str(child_payload)}")
                        
                        # Slide the cooldown window forward since it's still occurring
                        cooldown_cache[msg] = epoch_ts
                        continue

                    logger.info(
                        f"Semantic anomaly at epoch {epoch_ts} "
                        f"(severity={anomaly.get('severity')}). "
                        f"Invoking Vector Engine..."
                    )
                    try:
                        correlated = find_root_cause(epoch_ts, anomaly)
                        send_webhooks(anomaly, correlated)
                        cooldown_cache[msg] = epoch_ts
                    except Exception as exc:
                        logger.error(f"Vector correlation failed: {exc}")
                else:
                    logger.info(f"Verified epoch {epoch_ts} (cluster healthy, 0 anomalies)")

            last_epoch = curr


if __name__ == "__main__":
    main()
# Build: 1775403931
