# FlexLog & Autonomous RCA Technical Architecture

FlexLog and Autonomous RCA form a unified Kubernetes log harvesting, incident correlation, and automated root-cause analysis platform. Deployed directly into Kubernetes clusters, the system combines a lightweight DaemonSet log forwarder (`flexlog`) that harvests all container and native cluster logs into columnar SHD4 shards with an in-cluster monitoring daemon (`rca-agent`). The `rca-agent` continuously correlates errors across jobs, detects underlying infrastructure failures, and leverages **Google Gemini** to generate contextual incident narratives (summaries) and actionable remediation steps. The resulting enriched alerts and operational heartbeats are dispatched directly to team monitoring and incident management systems—primarily **Slack** and **xMatters**, with native webhook support for **PagerDuty**.

---

## 1. System Overview & Kubernetes Deployment Topology

In containerized Kubernetes environments running high-throughput streaming pipelines (such as FlexStream jobs), microservices, and cluster controllers, log volumes easily reach tens of thousands of lines per second. Traditional logging architectures aggregate raw text or JSON records into centralized search clusters, consuming significant CPU on text indexing and generating uncoordinated alert storms when underlying infrastructure dependencies fail.

FlexLog and Autonomous RCA replace centralized indexing with an in-cluster, columnar log pipeline coupled with a semantic incident correlation engine:

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                              Kubernetes Cluster Logging & RCA Topology                                 │
│                                                                                                        │
│  [Kubernetes Worker Nodes]                                                                             │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │ Node 1..M (Running Pods & System Services)                                                       │  │
│  │                                                                                                  │  │
│  │  ┌────────────────────────┐  ┌────────────────────────┐  ┌────────────────────────────────────┐  │  │
│  │  │ FlexStream Job 1 Pod   │  │ FlexStream Job N Pod   │  │ Native K8s Logs (Kubelet, Node)    │  │  │
│  │  │ (stdout / stderr)      │  │ (stdout / stderr)      │  │ (/var/log/pods, journald)          │  │  │
│  │  └───────────┬────────────┘  └───────────┬────────────┘  └─────────────────┬──────────────────┘  │  │
│  │              │                           │                                 │                     │  │
│  │              └───────────────────────────┼─────────────────────────────────┘                     │  │
│  │                                          ▼                                                       │  │
│  │                      ┌───────────────────────────────────────┐                                   │  │
│  │                      │   flexlog DaemonSet (One per Node)    │                                   │  │
│  │                      │   - Regex AST Masking & Normalization │                                   │  │
│  │                      │   - In-Memory dict_string32 Interning │                                   │  │
│  │                      │   - On-Device ONNX Quantized Embedder │ (BGE-small-en-v1.5)               │  │
│  │                      │   - Local Write-Ahead Log (WAL)       │                                   │  │
│  │                      └───────────────────┬───────────────────┘                                   │  │
│  └──────────────────────────────────────────┼───────────────────────────────────────────────────────┘  │
│                                             │ Flush 60s Columnar Shards (.shd4)                        │
│                                             ▼                                                          │
│  [Storage Tier]                  ┌──────────────────────┐                                              │
│                                  │ Cloud Object Storage │ (Immutable SHD4 Columnar Shards)             │
│                                  │ (GCS / S3 / Ceph)    │ {pipeline}.manifest.json                     │
│                                  └──────────┬───────────┘                                              │
│                                             │                                                          │
│  [In-Cluster RCA Subsystem]                 ▼ O(1) Storage Probes (HEAD / Byte-Range GET)              │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │ rca-agent Pod (Kubernetes Deployment)                                                            │  │
│  │                                                                                                  │  │
│  │  ┌──────────────────────┐    ┌──────────────────────┐    ┌────────────────────────────────────┐  │  │
│  │  │ Anomaly Detector     │ ──▶│ Vector Correlator    │ ──▶│ Statistical Profiler (Polars)      │  │  │
│  │  │ (Severity <= 3 Gate) │    │ (Cosine Sim in R^384)│    │ - The Spark (Precursor Event)      │  │  │
│  │  └──────────────────────┘    └──────────────────────┘    │ - The Fire (Dominant Driver)       │  │  │
│  │                                                          │ - Blast Radius (Job / Host List)   │  │  │
│  │                                                          └─────────────────┬──────────────────┘  │  │
│  │                                                                            │                     │  │
│  │  ┌─────────────────────────────────────────────────────────────────────────┼──────────────────┐  │  │
│  │  │ Stateful Suppression Manager & Incident State Machine                   ▼                  │  │  │
│  │  │ - Cooldown Cache: Has an alert already been dispatched for this error cluster?             │  │  │
│  │  │ - New Incident: Invoke Gemini synthesis & dispatch high-severity alerts                    │  │  │
│  │  │ - Reoccurring Error: Suppress pager storm, emit throttled heartbeat / thread update        │  │  │
│  │  └────────────────────────────────────┬───────────────────────────────────────────────────────┘  │  │
│  └───────────────────────────────────────┼──────────────────────────────────────────────────────────┘  │
│                                          │                                                             │
│                                          ▼ Dispatch Webhooks (dispatch.rs)                             │
│  [Notification & Incident Management Services]                                                         │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │  Slack Incident Channels        xMatters On-Call Operations        PagerDuty Events API v2       │  │
│  │  - Primary: Rich Block Kit      - Primary: Injects event & pages   - Primary: Structured incident│  │
│  │    incident alert                 on-call roster                     payload with dedup key      │  │
│  │  - Recurring: Child thread      - Recurring: Suppresses page,      - Recurring: Resolves or      │  │
│  │    heartbeat status               updates open incident stats        appends event notes         │  │
│  └──────────────────────────────────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

The system operates as two coordinated tiers:
1. **The Harvesting Tier (`flexlog` DaemonSet):** Runs as a lightweight pod on every cluster node. It tails all container log paths (`/var/log/pods/*/*/*.log`) as well as native node-level logs, structurally normalizes message templates, interns strings into compact Arrow arrays, generates semantic vectors for warning/error templates, and commits 60-second `.shd4` binary shards to object storage.
2. **The Incident Correlation Tier (`rca-agent`):** Runs as an in-cluster controller. It polls storage via $O(1)$ HTTP `HEAD` probes, monitors for severity $\le 3$ anomalies, correlates errors across multiple running jobs, invokes **Gemini** (on Google Vertex AI) strictly to synthesize human-readable root-cause narratives and recommended remediations, and manages stateful alert dispatch and suppression across **Slack**, **xMatters**, and **PagerDuty**.

---

## 2. Cluster Log Harvesting & Forwarding Subsystem (`flexlog`)

The `flexlog` daemon executes on each Kubernetes node to harvest log streams at the source.

### 2.1 Kubernetes Log Ingestion & Structural AST Masking
Container runtimes (containerd/CRI-O) write container logs to `/var/log/pods` with standard metadata prefixes:
```
2026-03-23T16:15:02.148293Z stderr F [ERROR] Failed to authenticate SASL client to kafka-broker-2.kafka.svc:9092: Authentication failed: Invalid credentials
```

The forwarder parses these streams with high-performance regex kernels, separating dynamic variable arguments from static structural templates:
1. **Variable Token Extraction:** Dynamic tokens are masked with canonical placeholders:
   - Numerical values, ports, IDs $\to$ `<NUM>`
   - IP addresses (IPv4 / IPv6) $\to$ `<IP>`
   - Hostnames and FQDNs $\to$ `<HOST>`
   - UUIDs / GUIDs $\to$ `<UUID>`
   - Timestamps and dates $\to$ `<DATE>`
2. **Infinite Dictionary Table (`dict_string32`):** Masked templates are interned into a local hash dictionary. Instead of repeating identical strings across thousands of log lines, each row in the columnar Arrow array stores only a 32-bit unsigned integer key (`u32`).
3. **Container Context Enrichment:** The daemon annotates each log line with native Kubernetes labels: `pod_name`, `namespace`, `container_name`, `job_id`, and `node_name`.

### 2.2 Local Write-Ahead Log (WAL) & Decoupled Workers
To ensure container log tailing never blocks on downstream model inference or cloud storage commits, `flexlog` employs a decoupled worker architecture:
- **Write-Ahead Log (`WalWriter`):** Raw parsed records are written immediately to local disk in rolling 8 MB append-only WAL segments on node storage (`/var/log/flexlog/wal`). If a node or pod restarts, uncommitted records are replayed automatically.
- **Window Assignment (`PendingEpoch`):** Every 60 seconds (or upon reaching 250,000 rows), the active batch is submitted over a bounded MPSC channel to the background processing worker.

### 2.3 On-Device Quantized Transformer Embeddings
The background worker applies semantic vector embeddings using a quantized local model:
- **Local ONNX Runtime:** Uses `BGE-small-en-v1.5` running locally via the Rust `ort` library, requiring zero cloud API calls for embedding generation.
- **Severity Gating:** Informational and debug logs (`INFO`, `DEBUG`, severity $> 3$) bypass the neural model entirely, receiving null vector slots.
- **Template-Level Inference:** Forward passes are executed **once per unique masked template string** in the dictionary. If an error message occurs 40,000 times across 15 pods during a single minute, model inference runs exactly once. The resulting 384-dimensional $f16$ vector is mapped by reference across all 40,000 Arrow record slots.
- **Shard Commit:** The finalized `RecordBatch` is serialized into an SHD4 shard (`{pipeline}-w{window_start}.shd4`) and written to cloud storage.

---

## 3. Autonomous Incident Correlation & Root-Cause Analysis (`rca-agent`)

The `rca-agent` runs in the cluster as an autonomous controller that inspects newly published shards and correlates errors across jobs.

### 3.1 Database-less Shard Inspection via $O(1)$ Probes
Rather than maintaining an indexed database cluster or executing full table scans:
1. The agent discovers new 60-second epochs using wall-clock time and targeted HTTP `HEAD` probes against `{pipeline}.manifest.json` in object storage.
2. When a new epoch is detected, the agent reads the column index from the SHD4 header ($< 4\text{ KB}$) and retrieves only the severity flags, pod metadata, and vector embeddings using HTTP `Range` requests.
3. If no records have severity $\le 3$ (Error, Critical, Alert, Emergency), the epoch is marked healthy in $< 10\text{ ms}$ with zero column payload decompression.

### 3.2 High-Dimensional Vector Correlation in $\mathbb{R}^{384}$
When an anomaly (severity $\le 3$) is identified, the agent scans a rolling correlation window (default: 60 minutes) to find semantically and temporally related events.

Because vector embeddings are unit-normalized Euclidean coordinates in $\mathbb{R}^{384}$, semantic similarity between two error signatures $\mathbf{u}$ and $\mathbf{v}$ is evaluated via dot product:

$$\text{Similarity}(\mathbf{u}, \mathbf{v}) = \mathbf{u} \cdot \mathbf{v} = \sum_{i=1}^{384} u_i v_i$$

Using SIMD intrinsics (AVX-512 / ARM NEON), the agent scans millions of candidate log vectors in milliseconds. Events with similarity scores above the threshold (typically $\ge 0.82$) are grouped into a candidate incident batch.

### 3.3 Two-Stage Root-Cause Deduction
Once candidate events are gathered, the agent executes a two-stage analysis pipeline:

#### Stage 1: Deterministic Statistical Profiling (Polars Engine)
Before calling any language models, the agent computes an exact statistical breakdown of the incident using vectorized Polars operations:
- **The Spark (Temporal Precursor):** The chronologically first error signature and the originating pod/host that initiated the cascade.
- **The Fire (Dominant Driver):** The error signature with the highest volume and frequency percentage during the incident window.
- **Blast Radius:** The complete list of affected Kubernetes pods, namespaces, and FlexStream job identifiers.
- **Temporal Cascade:** The step-by-step chronology tracing how the error propagated across services over time.

#### Stage 2: Causal Synthesis via Gemini (Narrative & Remediation Generation)
The pre-computed statistical profile, causal dependency graph, and sample error signatures are compiled into a compact prompt evaluated by **Gemini** (`gemini-2.5-flash` via Vertex AI).

> [!NOTE]
> **Strict Operational Scoping of Gemini:**
> Gemini does not route, format, or send alerts to Slack, xMatters, or PagerDuty. Its responsibility is strictly scoped to two analytical outputs:
> 1. **Incident Narrative (Root Cause Summary):** Synthesizes a plain-English explanation of *why* the failure occurred from the disparate log signatures.
> 2. **Actionable Remediation Guidance:** Generates concrete, step-by-step remediation procedures (e.g., specific `kubectl` commands, secret validation, configuration parameter adjustments).
> 
> The `rca-agent` native dispatch engine (`dispatch.rs`) takes Gemini's text outputs, wraps them into structured payloads (e.g., Slack Block Kit, xMatters incident events, or PagerDuty Events API v2 JSON), and executes the network dispatch to the external monitoring systems.

---

## 4. Production Operational Scenarios & Real-World Alert Payload Anatomy

### 4.1 Real-World Production Incident Payload Anatomy (5-Job Correlated Outage)

Below is an authentic, production-generated incident alert dispatched by `rca-agent` to Slack. In this scenario, 5 distinct FlexStream streaming pipelines experience simultaneous Kafka consumer timeouts within the same 6-second window. The alert illustrates how `rca-agent` groups all 5 jobs into a single event and how Gemini recognizes a shared infrastructure-level degradation rather than an isolated application bug:

```text
flexlog-prod-gke [8:36 AM]
FlexLog RCA — gke-prod Regional Incident
Region: gke-prod | Correlated Scope: 5 Hosts across 5 Streaming Jobs | Time: 2026-09-23T15:34:00Z
Correlation ID: flexlog-rca-kafka-poll-exceeded-group-gke-prod-1790177640
[ERROR] 5 host(s) affected across 5 jobs — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Local: Maximum application poll interval (max.poll.interval.ms) exceeded)

Root Cause Analysis (gemini):
**Root Cause:** Synchronized Kafka consumer timeout ('PollExceeded') occurring simultaneously across 5 distinct FlexStream pipelines. Because multiple independent jobs and worker hosts failed within the exact same 6-second window, this is not an isolated application deadlock or individual job processing bottleneck. Rather, it indicates a shared cluster-level degradation on Kafka cluster 'kafka-prod.internal:9092'. Probable root causes include a cluster-wide partition rebalance storm, broker disk I/O stall during log segment roll, or an upstream network partition between the GKE node pool and Kafka brokers that prevented consumer group heartbeats from completing within the configured max.poll.interval.ms (300000ms).
**Blast Radius:** Wide impact across 5 production streaming pipelines (5 pods affected in namespace stream-prod).
**Recommended Action:** 
1. Check Shared Kafka Cluster Health: Inspect broker latency, active controller status, and disk I/O metrics on Kafka cluster kafka-prod.internal:9092. Check broker logs for active partition rebalances or under-replicated partitions: `kubectl logs -n kafka -l app.kubernetes.io/name=kafka --tail=100`.
2. Inspect Consumer Group Coordination: Verify whether broker-side coordinator stalls are forcing rebalances across consumer groups: `kafka-consumer-groups.sh --bootstrap-server kafka-prod:9092 --describe --group <group_name>`.
3. Verify GKE-to-Kafka Network Path: Check for egress packet drops, NAT gateway saturation, or cross-subnet latency spikes between GKE worker nodes and the broker network.
4. Individual Job Assessment: Once broker health is confirmed, verify whether jobs are caught in downstream backpressure pauses. If broker rebalance recovery is slow, stagger consumer restarts or temporarily increase max.poll.interval.ms during backlog drain.

• Spark Trigger: flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Local: Maximum application poll interval (max.poll.interval.ms) exceeded)
• Dominant Symptom: flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Local: Maximum application poll interval (max.poll.interval.ms) exceeded) (50%)
• Correlated Events: 20

Correlation Math
• Cosine Similarity Threshold: 0.85
• Mean Cosine Similarity: 96% (min 89%, max 100%)
• Unique Templates Evaluated: 2
• Events Above Threshold: 20

Blast Radius: 5 Host(s) across 5 Job(s)
• flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 (job: telemetry-stats)
• flexstream-billing-worker-prod-7d8fb9cb56-2m9qa (job: billing-worker)
• flexstream-spatial-indexer-prod-6f779dc9bc-8vpx1 (job: spatial-indexer)
• flexstream-metrics-l1-prod-5b9c676d49-z7n4w (job: metrics-l1)
• flexstream-alert-forwarder-prod-7c4fd97f5-q9krt (job: alert-forwarder)

Severity Mix: sev3=20
FlexLog RCA Agent • gke-prod

Top Correlated Events
1. flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 — <DATE> ERROR rdkafka::client: librdkafka: Global error: PollExceeded (Local: Maximum application poll interval (max.poll… (Confidence: 100%)
2. flexstream-billing-worker-prod-7d8fb9cb56-2m9qa — <DATE> ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Loc… (Confidence: 100%)
3. flexstream-spatial-indexer-prod-6f779dc9bc-8vpx1 — <DATE> ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Loc… (Confidence: 98%)
4. flexstream-metrics-l1-prod-5b9c676d49-z7n4w — <DATE> ERROR rdkafka::client: librdkafka: Global error: PollExceeded (Local: Maximum application poll interval (max.poll… (Confidence: 97%)
5. flexstream-alert-forwarder-prod-7c4fd97f5-q9krt — <DATE> ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Loc… (Confidence: 97%)

Error Frequency Distribution
• [50.0%] 10x across 5 host(s), sev=3: ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
• [50.0%] 10x across 5 host(s), sev=3: ERROR rdkafka::client: librdkafka: Global error: PollExceeded (Local: Maximum application poll inter…

Failure Cascade (earliest → latest)
1. [15:34:00Z] flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
2. [15:34:02Z] flexstream-billing-worker-prod-7d8fb9cb56-2m9qa — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
3. [15:34:03Z] flexstream-spatial-indexer-prod-6f779dc9bc-8vpx1 — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
4. [15:34:05Z] flexstream-metrics-l1-prod-5b9c676d49-z7n4w — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
5. [15:34:06Z] flexstream-alert-forwarder-prod-7c4fd97f5-q9krt — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
```

#### Structural Decomposition: How Gemini Distinguishes Infrastructure vs. Application Failures
This alert illustrates the critical architectural synergy between in-cluster vector correlation and Gemini causal analysis:
1. **Multi-Job Infrastructure Inference:** When an isolated job encounters `PollExceeded`, the probable cause is local application processing latency or an unoptimized consumer poll interval. However, when **5 independent streaming pipelines** with separate codebases fail with identical timeouts in the same 6-second window, Gemini deduces that independent applications do not fail simultaneously by coincidence. It correctly attributes the failure to their shared dependency: the Kafka cluster itself.
2. **Actionable Infrastructure-First Guidance:** Instead of directing engineers to review 5 separate application repositories, Gemini prioritizes inspecting the Kafka cluster (broker health, consumer group coordinator state, and cross-subnet network egress).
3. **Deterministic Mathematical Grounding:** The correlation metrics (mean cosine similarity of 96%, 20 correlated events across 5 hosts) and the step-by-step failure cascade give engineers mathematical proof of the incident's progression without hallucination.
4. **Single Unified Alert Dispatch:** Rather than firing 5 separate Slack alerts and triggering 5 separate on-call pages in xMatters or PagerDuty, `dispatch.rs` sends a single unified notification that summarizes the entire multi-job blast radius.

---

### 4.2 Scenario 1: Cross-Job Infrastructure Correlation (e.g., Kafka Authentication Outage)

#### The Problem
In an enterprise cluster running dozens of streaming pipelines, multiple FlexStream jobs ingest from or sink to an external or in-cluster Kafka cluster. If an authentication failure occurs—such as an expired SASL/SCRAM credential, rotated Kerberos keytab, or corrupted Vault service account token:
- 10 to 50 independent FlexStream job pods across multiple namespaces begin throwing authentication and broker disconnect errors simultaneously:
  ```
  [ERROR] flexstream-billing-worker-0: SASL authentication failed: invalid user credentials for broker-1:9092
  [ERROR] flexstream-metrics-l1-6d78b-x821: GroupCoordinatorRequest failed: Unauthorized to join consumer group
  [ERROR] flexstream-spatial-indexer-2: Failed to commit offsets: SASL authorization rejected
  ```
- In conventional alerting systems, this triggers dozens of individual alerts across multiple Slack channels and repeatedly pages the on-call engineer in xMatters for every individual job.

#### The FlexLog RCA Resolution
`rca-agent` ingests the error streams from all nodes, identifies the semantic convergence in $\mathbb{R}^{384}$, and evaluates the incident holistically:
1. **Cross-Job Grouping:** Detects that 15 separate FlexStream jobs across 4 namespaces began failing within the same 60-second window with identical SASL authentication error signatures ($\text{similarity} > 0.94$).
2. **Unified Incident Alert:** Instead of sending 15 separate alerts, `rca-agent` dispatches a **single correlated alert** to Slack and xMatters.
3. **Comprehensive Incident Payload:**
   - **Root Cause Summary:** *"Correlated Kafka SASL Authentication Outage affecting 15 FlexStream streaming jobs."*
   - **Affected Job Inventory:** Explicitly lists every impacted pipeline (`flexstream-billing`, `flexstream-metrics-l1`, `flexstream-spatial-indexer`, etc.) along with affected pod counts.
   - **Occurrence Statistics:** Reports total error volume (e.g., 3,420 errors across 15 pods), error velocity, and initial onset timestamp.
   - **Gemini Causal Synthesis & Remediation:** Gemini diagnoses the issue and provides remediation:
     > *"Root Cause: SASL authentication failure across shared Kafka cluster broker-*.kafka.svc. All affected jobs share the `kafka-client-credentials` Secret in namespace `stream-prod`.*
     > *Remediation:*
     > *1. Verify Vault secret synchronization: `kubectl get secret kafka-client-credentials -n stream-prod`.*
     > *2. Check broker-side ACL logs for authorization rejections.*
     > *3. To trigger credential reload across affected pods: `kubectl rollout restart deployment/flexstream-billing -n stream-prod`."*

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ [SLACK / xMATTERS ALERT] 🚨 CORRELATED INCIDENT: Kafka SASL Authentication Failure                    │
├────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Severity: CRITICAL | Impact: 15 Streaming Jobs (38 Pods) | Error Velocity: 3,420 errors/min            │
│ Primary Symptom: SASL authentication failed: invalid user credentials                                  │
│ Spark: flexstream-billing-worker-0 (namespace: stream-prod) at 16:15:02 UTC                            │
├────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Affected Jobs:                                                                                         │
│  • flexstream-billing (8 pods)          • flexstream-metrics-l1 (12 pods)                              │
│  • flexstream-spatial-indexer (6 pods)  • flexstream-alert-forwarder (4 pods)                          │
│  • flexstream-telemetry-sink (8 pods)                                                                  │
├────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ 🔍 Root-Cause Analysis (Gemini):                                                                       │
│ Shared credential expiration on Kafka cluster kafka-prod.internal. All 15 jobs share Secret           │
│ 'kafka-client-credentials'. SASL handshake failed at broker-1:9092.                                    │
│                                                                                                        │
│ Recommended Remediation:                                                                               │
│ 1. Validate Secret expiration: kubectl get secret -n stream-prod kafka-client-credentials -o yaml       │
│ 2. Trigger Vault credential sync or renew client certificate                                           │
│ 3. Restart stream consumers: kubectl rollout restart deployment -l app.kubernetes.io/part-of=flexstream│
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

### 4.3 Scenario 2: Stateful Error Suppression & Reoccurring Error Management

#### The Problem
High-velocity streaming pipelines frequently encounter transient or sustained degraded states (e.g., Kafka rebalances, temporary database connection pool exhaustion, or downstream backpressure retries). 

If an error recurs continuously across consecutive minutes, alerting on every batch or pod causes:
- Hundreds of repetitive messages flooding Slack incident channels.
- Repeated on-call pages in xMatters or PagerDuty every 60 seconds, leading directly to engineer alert fatigue and missed notifications.

#### The FlexLog RCA Resolution
`rca-agent` incorporates a **Stateful Incident Lifecycle & Suppression Manager** (`cooldown_cache`):

```
       Incoming Error Cluster Detected
                     │
                     ▼
       ┌───────────────────────────┐
       │ In Cooldown Cache?        │
       └─────────────┬─────────────┘
                     │
         ┌───────────┴───────────┐
         │ No                    │ Yes
         ▼                       ▼
┌──────────────────┐    ┌──────────────────────────────────────────────┐
│ New Incident     │    │ Suppress High-Severity Alert                 │
├──────────────────┤    ├──────────────────────────────────────────────┤
│ 1. Full Gemini   │    │ 1. Bypass Gemini API call (Zero cost)        │
│    synthesis     │    │ 2. Slack: Emit compact child thread update   │
│ 2. Broadcast to  │    │ 3. xMatters / PagerDuty: Suppress page;      │
│    Slack Channel │    │    update incident notes & stats with dedup  │
│ 3. Trigger new   │    │ 4. Slide cooldown window forward             │
│    incident page │    └──────────────────────────────────────────────┘
│ 4. Register in   │
│    cooldown cache│
└──────────────────┘
```

1. **First Occurrence (Initial Alert):**
   - The error signature is identified. Because it is not in the `cooldown_cache`, the agent executes full analysis, invokes Gemini for the incident narrative and recommended remediations, broadcasts the primary alert to the designated Slack channel, and triggers an on-call incident in xMatters and PagerDuty.
   - The incident key is registered in the in-memory cooldown state machine with a sliding TTL (default: 60 minutes).
2. **Subsequent Occurrences (Suppression & Ongoing Incident Heartbeats):**
   - When subsequent 60-second shards arrive containing the continuing error, the agent matches the incident signature in `cooldown_cache`.
   - **Suppresses Root Channel Floods & Paging:** It bypasses triggering new high-severity `@channel` pings in the root Slack channel and completely suppresses creating duplicate incident tickets or sending audible phone/SMS pages in xMatters or PagerDuty.
   - **Bypasses LLM Cost:** Because the root cause has already been synthesized, Gemini inference is skipped, eliminating redundant token costs and latency.
   - **Ongoing Incident Chained Alert:** Dispatches a structured **Ongoing Incident Chained** notification directly into the parent incident's Slack discussion thread (`thread_ts`), updating occurrence counts and correlation math:

```text
flexlog-prod-gke  [8:42 AM]
⚪ FlexLog RCA — gke-prod Ongoing Incident Chained
📍 Region: gke-prod  |  💻 Hosts: 5 Streaming Jobs  |  🕒 Time: 2026-09-23T15:40:00Z
🔗 Correlation ID: flexlog-rca-kafka-poll-exceeded-group-gke-prod-1790177640
[ERROR] 5 host(s) affected across 5 jobs — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Local: Maximum application poll interval (max.poll.interval.ms) exceeded)

📐 Correlation Math
• Cosine Similarity Threshold: 0.85
• Mean Cosine Similarity: 97% (min 91%, max 100%)
• Unique Templates Evaluated: 2
• Events Above Threshold: 48 (Accumulated: 68 events)
FlexLog RCA Agent • gke-prod

🔗 Top Correlated Events
1. flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 — <DATE> ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: PollExceeded (Confidence: 100%)
2. flexstream-billing-worker-prod-7d8fb9cb56-2m9qa — <DATE> ERROR rdkafka::client: librdkafka: Global error: PollExceeded (Local: Maximum application poll interval (max.poll… (Confidence: 100%)

📊 Error Frequency Distribution
• [50.0%] 24x across 5 host(s), sev=3: ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
• [50.0%] 24x across 5 host(s), sev=3: ERROR rdkafka::client: librdkafka: Global error: PollExceeded (Local: Maximum application poll inter…

⏱️ Failure Cascade (earliest → latest)
1. [15:34:00Z] flexstream-telemetry-stats-prod-54fbcb5b56-4kpt2 — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
2. [15:34:02Z] flexstream-billing-worker-prod-7d8fb9cb56-2m9qa — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
3. [15:40:00Z] flexstream-spatial-indexer-prod-6f779dc9bc-8vpx1 — ERROR flexstream::source::kafka_consumer: Kafka consumer error error=Message consumption error: Poll…
```

   - **xMatters & PagerDuty Incident Enrichment:** Appends the cumulative error statistics and status update directly to the existing active ticket using `dedup_key: SHA256(canonical_cluster_id : fingerprint)`.
   - **Sliding Cooldown Window:** Advances the expiration timestamp as long as the failure persists. Once the cluster recovers and logs return to normal for the duration of the cooldown window, the state machine clears the entry, ready to catch future novel incidents.

---

## 5. Configuration Specification

The Kubernetes deployment is configured via declarative ConfigMaps:

### 5.1 `flexlog` DaemonSet Configuration (`/etc/flexlog/config.json`)

```json
{
  "pipeline": "cluster-logs",
  "source": {
    "type": "container_logs",
    "name": "k8s-pod-collector",
    "protocol": "file",
    "path": "/var/log/pods/*/*/*.log",
    "parser": {
      "format": "cri-o",
      "masking": {
        "enable_core_numbers": true,
        "enable_core_ip": true,
        "enable_core_mac": true,
        "enable_core_uuid": true,
        "enable_core_dates": true,
        "custom_rules": [
          {
            "description": "Mask SASL tokens and passwords",
            "pattern": "(password|secret|token|sasl_key)=[^\\s]+",
            "replace_with": "$1=<MASKED>"
          }
        ]
      }
    }
  },
  "columns": [
    { "name": "timestamp_ns", "type": "int64" },
    { "name": "namespace", "type": "dict_string" },
    { "name": "pod_name", "type": "dict_string32" },
    { "name": "container_name", "type": "dict_string" },
    { "name": "severity", "type": "uint8" },
    { "name": "message_template", "type": "dict_string32" },
    { "name": "embedding", "type": "fixed_size_list_f16_384" }
  ],
  "sink": {
    "type": "gcs",
    "bucket": "company-telemetry-analytics",
    "path": "data/k8s-cluster-logs/"
  },
  "wal": {
    "enabled": true,
    "path": "/var/log/flexlog/wal",
    "max_disk_bytes": 2147483648,
    "segment_size": 8388608
  },
  "window_interval_secs": 60,
  "max_batch_rows": 250000
}
```

### 5.2 `rca-agent` Deployment Configuration

Configured through environment variables in the Kubernetes Deployment manifest:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: flex-rca-agent
  namespace: flex-system
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: rca-agent
          image: flexhub/rca-agent:latest
          env:
            - name: RCA_GCS_BUCKET
              value: "company-telemetry-analytics"
            - name: RCA_GCS_PREFIX
              value: "data/k8s-cluster-logs"
            - name: RCA_PIPELINE
              value: "cluster-logs"
            - name: RCA_EPOCH_INTERVAL
              value: "60"
            - name: RCA_SIMILARITY_THRESHOLD
              value: "0.82"
            - name: RCA_CORRELATION_WINDOW
              value: "60"
            - name: GOOGLE_GENAI_USE_VERTEXAI
              value: "1"
            - name: GOOGLE_CLOUD_LOCATION
              value: "us-east4"
            - name: GOOGLE_CLOUD_PROJECT
              value: "prod-telemetry-analytics"
            - name: SLACK_WEBHOOK
              valueFrom:
                secretKeyRef:
                  name: rca-alerting-secrets
                  key: slack-webhook-url
            - name: XMATTERS_URL
              valueFrom:
                secretKeyRef:
                  name: rca-alerting-secrets
                  key: xmatters-url
            - name: XMATTERS_API_KEY
              valueFrom:
                secretKeyRef:
                  name: rca-alerting-secrets
                  key: xmatters-api-key
            - name: XMATTERS_SECRET
              valueFrom:
                secretKeyRef:
                  name: rca-alerting-secrets
                  key: xmatters-secret
            - name: PAGERDUTY_WEBHOOK
              valueFrom:
                secretKeyRef:
                  name: rca-alerting-secrets
                  key: pagerduty-webhook-url
```

---

## 6. Observability & Operational Metrics

Both `flexlog` and `rca-agent` expose Prometheus metrics for monitoring harvesting performance and alert governance:

| Metric Name | Type | Description |
|---|---|---|
| `flexlog_ingest_records_total` | Counter | Total container and Kubernetes log records ingested per node. |
| `flexlog_dictionary_unique_templates` | Gauge | Count of unique structural templates interned in `dict_string32`. |
| `flexlog_compression_ratio` | Gauge | In-memory compression ratio achieved via template dictionary interning. |
| `flexlog_onnx_inference_duration_ms` | Histogram | Latency distribution of local ONNX forward passes per template batch. |
| `flexlog_shards_committed_total` | Counter | Total `.shd4` binary shards committed to cloud storage. |
| `flexlog_rca_anomalies_detected_total` | Counter | Total severity $\le 3$ anomalies detected across evaluated epochs. |
| `flexlog_rca_incidents_correlated_total` | Counter | Count of multi-job correlated incident clusters formed. |
| `flexlog_rca_alerts_suppressed_total` | Counter | Repeated error occurrences suppressed by the cooldown state machine. |
| `flexlog_rca_slack_dispatches_total` | Counter | Total primary incident notifications and thread updates sent to Slack. |
| `flexlog_rca_xmatters_dispatches_total` | Counter | Total incident events dispatched to xMatters. |
| `flexlog_rca_pagerduty_dispatches_total` | Counter | Total incident events dispatched to PagerDuty. |
| `flexlog_rca_gemini_duration_ms` | Histogram | Latency of Vertex AI Gemini root-cause synthesis requests. |

---
