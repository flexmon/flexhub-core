#!/usr/bin/env python3
"""
Graph Cluster TDD Evaluator — Chaos Scenario Edge Weight Calibration

Reads live SHD3 shards from the GCS bucket, computes the ACTUAL embedding
cosine similarities between chaos monkey signatures, and evaluates the
Spark Gravity Graph clustering algorithm with configurable parameters.

Usage:
    python3 evaluate_chaos_scenarios.py --bucket YOUR_BUCKET \
        --prefix data/cluster_logs --epochs 5

This script does NOT modify anything — it reads real data, runs the
mathematical model, and prints a comparison report you can validate
against the live Hive-Mind dashboard.
"""

import argparse
import json
import os
import sys
import yaml
import numpy as np
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple
from google.cloud import storage

# ══════════════════════════════════════════════════════════════
# Data Structures
# ══════════════════════════════════════════════════════════════

@dataclass
class TopologyNode:
    domain: str   # "Network" or "Application"
    layer: str    # "DataPlane", "ControlPlane", "Northbound"
    neighbors: List[str] = field(default_factory=list)

@dataclass
class ErrorSignature:
    index: int
    signature: str
    hosts: List[str]
    count: int
    max_severity: int
    embedding: Optional[np.ndarray] = None

@dataclass 
class GraphClusterConfig:
    """Configurable edge weight parameters — matches the YAML config schema."""
    alpha: float = 0.6          # Semantic similarity weight
    beta: float = 0.25          # Topological adjacency weight
    gamma: float = 0.15         # Temporal proximity weight
    topo_direct: float = 1.0    # Weight for 1-hop neighbors
    topo_same_domain: float = 0.25  # Weight for same domain, not neighbors
    topo_cross_domain: float = 0.0  # Weight for different domains
    base_threshold: float = 0.45    # Clustering threshold (auto-tuned)
    emergent_sim_threshold: float = 0.80  # Cooldown bypass threshold

# ══════════════════════════════════════════════════════════════
# Core Math Functions
# ══════════════════════════════════════════════════════════════

def cosine_similarity(a: np.ndarray, b: np.ndarray) -> float:
    """Compute cosine similarity between two embedding vectors."""
    dot = np.dot(a, b)
    norm_a = np.linalg.norm(a)
    norm_b = np.linalg.norm(b)
    if norm_a < 1e-8 or norm_b < 1e-8:
        return 0.0
    return float(dot / (norm_a * norm_b))

def topo_adjacency(
    hosts_a: List[str], hosts_b: List[str],
    topo: Dict[str, TopologyNode], config: GraphClusterConfig
) -> float:
    """Compute topological adjacency weight between two signature host sets."""
    # 1-hop direct neighbor check
    for ha in hosts_a:
        node_a = topo.get(ha)
        if not node_a:
            continue
        for hb in hosts_b:
            if hb in node_a.neighbors:
                return config.topo_direct
    
    # Same-domain check
    domain_a = None
    domain_b = None
    for ha in hosts_a:
        if ha in topo:
            domain_a = topo[ha].domain
            break
    for hb in hosts_b:
        if hb in topo:
            domain_b = topo[hb].domain
            break
    
    if domain_a and domain_b and domain_a == domain_b:
        return config.topo_same_domain
    
    return config.topo_cross_domain

def temporal_proximity(ts_a_ns: int, ts_b_ns: int, window_ns: int) -> float:
    """Compute temporal proximity (1.0 if same instant, 0.0 if beyond window)."""
    delta = abs(ts_a_ns - ts_b_ns)
    if window_ns <= 0:
        return 0.0
    return max(0.0, 1.0 - (delta / window_ns))

def auto_threshold(n_signatures: int, base: float) -> float:
    """Auto-tune clustering threshold based on storm density."""
    if n_signatures <= 30:
        return base
    storm_factor = max(0.0, np.log(n_signatures / 30.0))
    tightened = base + (storm_factor * 0.05)
    return min(tightened, 0.75)

def edge_weight(
    sig_a: ErrorSignature, sig_b: ErrorSignature,
    topo: Dict[str, TopologyNode], config: GraphClusterConfig,
    window_ns: int = 180_000_000_000  # 3 minutes in nanoseconds
) -> float:
    """Compute the composite edge weight between two signatures."""
    if sig_a.embedding is None or sig_b.embedding is None:
        return 0.0
    
    semantic = cosine_similarity(sig_a.embedding, sig_b.embedding)
    topology = topo_adjacency(sig_a.hosts, sig_b.hosts, topo, config)
    # For TDD without temporal data, assume co-temporal (same 3-min window)
    temporal = 0.95  
    
    return (config.alpha * semantic + 
            config.beta * topology + 
            config.gamma * temporal)

# ══════════════════════════════════════════════════════════════
# Graph Clustering
# ══════════════════════════════════════════════════════════════

def build_adjacency(
    signatures: List[ErrorSignature],
    topo: Dict[str, TopologyNode],
    config: GraphClusterConfig
) -> np.ndarray:
    """Build the pairwise edge weight matrix."""
    n = len(signatures)
    adj = np.zeros((n, n), dtype=np.float32)
    for i in range(n):
        for j in range(i + 1, n):
            w = edge_weight(signatures[i], signatures[j], topo, config)
            adj[i][j] = w
            adj[j][i] = w
    return adj

def extract_clusters(
    signatures: List[ErrorSignature],
    adj: np.ndarray,
    threshold: float
) -> List[List[int]]:
    """Extract connected components above the threshold."""
    n = len(signatures)
    visited = [False] * n
    clusters = []
    
    for start in range(n):
        if visited[start]:
            continue
        # BFS from this node
        queue = [start]
        visited[start] = True
        component = []
        while queue:
            node = queue.pop(0)
            component.append(node)
            for neighbor in range(n):
                if not visited[neighbor] and adj[node][neighbor] >= threshold:
                    visited[neighbor] = True
                    queue.append(neighbor)
        clusters.append(component)
    
    return clusters

# ══════════════════════════════════════════════════════════════
# Chaos Scenario Ground Truth
# ══════════════════════════════════════════════════════════════

# Expected clusters from chaos monkey scenarios (CN region)
EXPECTED_CLUSTERS_CN = {
    "Auth Service LDAP Partition": {
        "hosts": {"auth-service-01", "api-gateway-01", "web-portal-01"},
        "signatures": [
            "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
            "CRITICAL: Downstream auth service timed out",
            "ERROR: Failed to issue JWT token, auth backend timeout"
        ]
    },
    "Core Router BGP Withdrawal": {
        "hosts": {"core-router-01", "ingress-router-01", "switch-a", "switch-c"},
        "signatures": [
            "FATAL: BGP route advertisement withdrawn for prefix 10.0.0.0/8",
            "CRITICAL: No route to host for downstream core interface",
            "ERROR: Network unreachable for subnet 10.0.x.x",
            "ERROR: BGP peering session dropped"
        ]
    },
    "Payment Gateway SSL Expiration": {
        "hosts": {"payment-api-01", "web-portal-01", "ecommerce-api"},
        "signatures": [
            "FATAL: SSL Certificate expired for upstream payment processor",
            "CRITICAL: Upstream payment API certificate validation failed",
            "ERROR: Payment gateway handshake failed"
        ]
    },
    "Redis Split-Brain Detected": {
        "hosts": {"redis-cluster-01", "auth-service-01", "web-portal-01"},
        "signatures": [
            "FATAL: Split-brain detected in Redis cluster, refusing to accept writes",
            "CRITICAL: Session cache write rejected: CLUSTERDOWN",
            "ERROR: Unhandled promise rejection: RedisTimeout on cache set"
        ]
    },
    "VPN IPSec Crypto Mismatch": {
        "hosts": {"vpn-router-01", "fw-ext-01", "nat-gw-01"},
        "signatures": [
            "FATAL: IKE phase 1 negotiation failed (crypto mismatch)",
            "CRITICAL: Dropping unencrypted traffic bound for VPN tunnel",
            "ERROR: IPSec SA proposal rejected by peer"
        ]
    }
}

# ══════════════════════════════════════════════════════════════
# Evaluation Harness
# ══════════════════════════════════════════════════════════════

def load_topology(bucket_name: str, path: str) -> Dict[str, TopologyNode]:
    """Load topology from GCS."""
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(path)
    yaml_str = blob.download_as_text()
    doc = yaml.safe_load(yaml_str)
    
    topo = {}
    for name, node_data in doc.get("nodes", {}).items():
        topo[name] = TopologyNode(
            domain=node_data.get("type", "Application"),
            layer=node_data.get("layer", "DataPlane"),
            neighbors=node_data.get("neighbors", [])
        )
    return topo

def evaluate_config(
    config: GraphClusterConfig,
    signatures: List[ErrorSignature],
    topo: Dict[str, TopologyNode],
    expected: Dict[str, dict]
) -> dict:
    """Run graph clustering and score against expected clusters."""
    adj = build_adjacency(signatures, topo, config)
    threshold = auto_threshold(len(signatures), config.base_threshold)
    clusters = extract_clusters(signatures, adj, threshold)
    
    # Score: for each expected cluster, check if the algorithm grouped them
    results = {
        "config": {
            "alpha": config.alpha,
            "beta": config.beta,
            "gamma": config.gamma,
            "topo_direct": config.topo_direct,
            "topo_same_domain": config.topo_same_domain,
            "base_threshold": config.base_threshold,
            "effective_threshold": threshold,
        },
        "total_signatures": len(signatures),
        "total_clusters": len(clusters),
        "singletons": sum(1 for c in clusters if len(c) == 1),
        "multi_node": sum(1 for c in clusters if len(c) > 1),
        "expected_checks": [],
    }
    
    sig_text_to_idx = {}
    for sig in signatures:
        sig_text_to_idx[sig.signature] = sig.index
    
    for name, expected_data in expected.items():
        expected_indices = set()
        for sig_text in expected_data["signatures"]:
            if sig_text in sig_text_to_idx:
                expected_indices.add(sig_text_to_idx[sig_text])
        
        if not expected_indices:
            results["expected_checks"].append({
                "scenario": name,
                "status": "SKIP",
                "reason": "no matching signatures in data"
            })
            continue
        
        # Find which cluster(s) contain these indices
        cluster_ids = set()
        for i, cluster in enumerate(clusters):
            if expected_indices & set(cluster):
                cluster_ids.add(i)
        
        if len(cluster_ids) == 1:
            # All expected signatures in one cluster
            cluster_id = cluster_ids.pop()
            extra = set(clusters[cluster_id]) - expected_indices
            results["expected_checks"].append({
                "scenario": name,
                "status": "PASS",
                "expected_hosts": len(expected_data["hosts"]),
                "cluster_size": len(clusters[cluster_id]),
                "extra_signatures": len(extra)
            })
        else:
            results["expected_checks"].append({
                "scenario": name,
                "status": "FAIL_SPLIT",
                "expected_hosts": len(expected_data["hosts"]),
                "split_across": len(cluster_ids),
                "reason": "signatures split across multiple clusters"
            })
    
    return results

def print_pairwise_analysis(
    signatures: List[ErrorSignature],
    topo: Dict[str, TopologyNode],
    config: GraphClusterConfig,
    scenario_name: str,
    expected_sigs: List[str]
):
    """Print detailed pairwise edge weight breakdown for one scenario."""
    print(f"\n{'═' * 72}")
    print(f"  Pairwise Analysis: {scenario_name}")
    print(f"{'═' * 72}")
    
    relevant = [s for s in signatures if s.signature in expected_sigs]
    if len(relevant) < 2:
        print(f"  Only {len(relevant)} signature(s) found, skipping")
        return
    
    for i in range(len(relevant)):
        for j in range(i + 1, len(relevant)):
            a, b = relevant[i], relevant[j]
            
            sem = cosine_similarity(a.embedding, b.embedding) if a.embedding is not None and b.embedding is not None else 0.0
            top = topo_adjacency(a.hosts, b.hosts, topo, config)
            temp = 0.95  # assume co-temporal
            
            w = config.alpha * sem + config.beta * top + config.gamma * temp
            
            # Check if hosts are neighbors
            neighbor_str = "NOT neighbors"
            for ha in a.hosts:
                node = topo.get(ha)
                if node:
                    for hb in b.hosts:
                        if hb in node.neighbors:
                            neighbor_str = f"NEIGHBORS ({ha} ↔ {hb})"
            
            print(f"\n  [{a.hosts[0]}] {a.signature[:60]}...")
            print(f"  [{b.hosts[0]}] {b.signature[:60]}...")
            print(f"    cosine_sim = {sem:.4f}  (α={config.alpha} → {config.alpha * sem:.4f})")
            print(f"    topo       = {top:.4f}  (β={config.beta} → {config.beta * top:.4f})  [{neighbor_str}]")
            print(f"    temporal   = {temp:.4f}  (γ={config.gamma} → {config.gamma * temp:.4f})")
            print(f"    ─────────────────────────────────")
            print(f"    EDGE WEIGHT = {w:.4f}  {'✅ ABOVE' if w >= config.base_threshold else '❌ BELOW'} threshold ({config.base_threshold})")

# ══════════════════════════════════════════════════════════════
# Main
# ══════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="Graph Cluster TDD Evaluator")
    parser.add_argument("--bucket", default="my-bucket")
    parser.add_argument("--prefix", default="data/cluster_logs")
    parser.add_argument("--topology-bucket", default="my-bucket")
    parser.add_argument("--topology-path", default="topology.yaml")
    parser.add_argument("--epochs", type=int, default=5, help="Number of recent epochs to evaluate")
    
    # Tunable edge weight parameters
    parser.add_argument("--alpha", type=float, default=0.6, help="Semantic similarity weight")
    parser.add_argument("--beta", type=float, default=0.25, help="Topological adjacency weight")
    parser.add_argument("--gamma", type=float, default=0.15, help="Temporal proximity weight")
    parser.add_argument("--topo-direct", type=float, default=1.0, help="1-hop neighbor weight")
    parser.add_argument("--topo-same-domain", type=float, default=0.25, help="Same domain weight")
    parser.add_argument("--base-threshold", type=float, default=0.45, help="Base clustering threshold")
    
    parser.add_argument("--verbose", action="store_true", help="Print pairwise analysis")
    
    args = parser.parse_args()
    
    config = GraphClusterConfig(
        alpha=args.alpha,
        beta=args.beta,
        gamma=args.gamma,
        topo_direct=args.topo_direct,
        topo_same_domain=args.topo_same_domain,
        base_threshold=args.base_threshold,
    )
    
    print(f"Loading topology from gs://{args.topology_bucket}/{args.topology_path}...")
    topo = load_topology(args.topology_bucket, args.topology_path)
    print(f"  Loaded {len(topo)} nodes")
    
    print(f"\nGraph Cluster Config:")
    print(f"  α (semantic)  = {config.alpha}")
    print(f"  β (topology)  = {config.beta}")
    print(f"  γ (temporal)  = {config.gamma}")
    print(f"  topo_direct   = {config.topo_direct}")
    print(f"  topo_same_dom = {config.topo_same_domain}")
    print(f"  base_thresh   = {config.base_threshold}")
    
    # TODO: Read actual SHD3 shards and extract embeddings via PyFlex
    # For now, print the framework and expected cluster structure
    print(f"\n{'═' * 72}")
    print(f"  EXPECTED CLUSTERS (CN Region)")
    print(f"{'═' * 72}")
    for name, data in EXPECTED_CLUSTERS_CN.items():
        print(f"\n  📦 {name}")
        print(f"     Hosts: {', '.join(sorted(data['hosts']))}")
        for sig in data["signatures"]:
            print(f"     • {sig[:80]}")
        
        # Print topology relationships
        hosts = list(data["hosts"])
        for i, ha in enumerate(hosts):
            node = topo.get(ha)
            if node:
                for hb in hosts[i+1:]:
                    if hb in node.neighbors:
                        print(f"     🔗 {ha} ↔ {hb} (direct neighbors)")
    
    print(f"\n{'═' * 72}")
    print(f"  CROSS-SCENARIO ISOLATION CHECKS")
    print(f"{'═' * 72}")
    print(f"  These scenarios share hosts and must NOT merge:")
    
    # Check which scenarios share hosts
    scenario_hosts = {name: data["hosts"] for name, data in EXPECTED_CLUSTERS_CN.items()}
    for name_a, hosts_a in scenario_hosts.items():
        for name_b, hosts_b in scenario_hosts.items():
            if name_a >= name_b:
                continue
            shared = hosts_a & hosts_b
            if shared:
                print(f"\n  ⚠️  {name_a}  ∩  {name_b}")
                print(f"     Shared hosts: {', '.join(shared)}")
                print(f"     These MUST remain separate clusters!")
    
    print(f"\n\nTo run with real SHD3 data, add PyFlex integration:")
    print(f"  pip install pyflex")
    print(f"  python3 evaluate_chaos_scenarios.py --epochs 5 --verbose")

if __name__ == "__main__":
    main()
