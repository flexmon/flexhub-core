---
name: flexlog-autonomous-rca
description: "The governing architectural philosophy for FlexLog: engineering the physical foundation for autonomous, self-managing infrastructure through multi-stage incident orchestration (pruning, similarity computation, and post-process grooming)."
---

# FlexLog Autonomous RCA: Core Philosophy

Whenever you are architecting, coding, investigating, or modifying the `FlexLog`, `flex-format`, or `FlexStream` ecosystem, you **MUST** evaluate your decisions against the Autonomous RCA Thesis:

> **"We are fundamentally engineering the physical foundation for autonomous, self-managing infrastructure."**

FlexLog is NOT a "slightly better logging tool." It is a replacement for human telemetry triage, designed to allow AI agents to parse infrastructure natively through mathematics (embeddings), operate at zero-copy latency, and scale to infinity for pennies.

## Strict Sequential RCA Pipeline Orchestration

The autonomous pipeline is not simply "shove logs into an LLM." It is a highly-rigid, deterministic sequence composed of early pruning cascades, multi-inference computations, and downstream payload grooming.

### Stage 0: Edge Ingestion & Dictionary Masking
Before logs even reach the batch builder, the agent strips highly dynamic structures (UUIDs, IP Addresses, Pod Hashes) using a Zero-Copy `MaskingEngine`.
- **`masking_rules` Configuration:** DevOps Engineers agentically manage `masking_rules` arrays inside the Kubernetes ConfigMaps (`k8s/agent-cn.yaml`, `k8s/agent-ppn.yaml`) specifically designed to swap these highly volatile IDs into stable structural tokens like `<UUID>` and `<IP>`.
- **Automated Mining:** You can scan datasets dynamically using `scripts/mine_masking_rules.py` to continuously unearth and propose new tokens the Ops team may have missed.

### Stage 1: Pruning, Isolation & Self-Awareness
Before any heavy mathematical inference occurs, the agent explicitly shrinks the computational scope dynamically:
1. **Severity Gating:** Logs `severity > 3` (Warning, Info, Debug) are completely ignored.
2. **Recursive Loop Prevention (Self-Event Pruning):** The agent strictly bounds its own telemetry (and the Forwarder's telemetry) through `SELF_EVENT_PATTERNS`. If it ingests its own correlation errors, it will hallucinate synthetic incidents and crash the cluster.
3. **Novelty Isolation:** The remaining high-severity lines are aggregated into unique anomalous "Sparks" tied definitively to an originating host and epoch.

### Stage 2: Temporal Cooldown & Suppression
Before we invoke deep mathematical bounds graphing, we execute historical context-awareness:
1. **Noise Suppression Check:** We evaluate the Spark's topological footprint against known false-positive network behavior patterns downloaded from GCS.
2. **Ongoing Chaining (Semantic Dedup):** Instead of primitive regex alert "cooldowns", the agent pulls the cached incident states for the active temporal sliding window. If a new Spark vector intersects the hypersphere (crosses the Euclidean boundary) of an *already processing* incident, it is gracefully absorbed into the Ongoing Incident chain, natively silencing replication noise across epochs.

### Stage 3: Harmonized ML→AI Causal Clustering
If an anomaly proves to be wholly independent, we construct the regional correlation context using the unified `flex-rca` shared pipeline:
1. **Phase 1: Bayesian ML Pre-Filter:** The sliding window of logs is evaluated using `bayesian_edge_weight`. This computes a pairwise affinity matrix based on linguistic cosine similarity (via `fastembed`) and topological hop distance (via CMDB graph traversal). A high-recall Union-Find algorithm clusters errors that cross the `P >= 0.15` threshold.
2. **Phase 2: AI Causal Evaluator (Vertex AI Gemini):** The mathematically generated sub-graphs are passed to the `GeminiCausalEvaluator`. Gemini acts as a strict semantic partitioner, instructed to split sub-graphs unless there is explicit architectural evidence of causal propagation. It receives the calculated `llr_propagation` scores to ground its reasoning.
3. **Graceful Degradation:** If Vertex AI fails or yields unparseable JSON, the pipeline falls back to the deterministic ML-generated clusters, ensuring zero downtime for critical P1 alerts.

### Stage 4: Post-Processing & Payload Grooming
Once the deterministic fault domain is clustered by the LLM, the pipeline applies structured metadata logic:
1. **Contextual Enrichment:** We extract the chronological Temporal Cascade and the Absolute Blast Radius (unique hosts impacted within the cluster) from the grouped signature IDs.
2. **Groomed Alert Dispatch:** The agent constructs a heavily-structured, high-density Slack Block Kit structure, weaving in the LLM's causal narrative, cascading error bounds, and statistical profiles to ensure humans (or downstream orchestrators) have flawless deterministic diagnostic evidence immediately.

## Agent Instructions: Keep the Autonomous RCA Principles in Mind
When the USER gives you an assignment related to the Root Cause Analysis engine, always recognize and respect the staged isolation. Do not suggest skipping straight to AI extraction, and actively maintain the rigid mathematical prerequisites (Thresholds, Sigmoids, Ongoing Incident Deduplication).
