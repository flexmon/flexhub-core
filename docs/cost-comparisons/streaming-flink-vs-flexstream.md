# Streaming Compute Cost Comparison: FlexStream (Rust) vs. Apache Flink on EKS

*Empirical production benchmark and infrastructure cost modeling comparing single-pod Rust streaming against a multi-pod Apache Flink cluster.*

> **Key Finding:** **$64/month vs. $3,539/month &mdash; 55× cheaper compute, 1 single pod instead of 21–41 Flink pods.**
>
> **Validation Baseline:** Production telemetry benchmark (Global Mobility Network Telemetry), **100.0% exact row match** across 26M+ rows between FlexStream and Cloud Warehouse Gold tables over 21 consecutive settled epochs.

---

## 1. Workload & Pipeline Profile

The benchmark pipeline evaluates stateful sliding/tumbling window aggregations, schema flattening, and entity tracking across a high-velocity event stream:

| Workload Dimension | Value / Specification |
|---|---|
| **Input Ingestion Bus** | Apache Kafka (16 partitions) |
| **Peak Input Rate** | ~4,200,000 records/minute (~70,000 msgs/sec) |
| **Trough Input Rate** | ~450,000 records/minute (~7,500 msgs/sec) |
| **Peak-to-Trough Dynamic Ratio** | ~9.3× diurnal variation |
| **Aggregated Output Rate** | ~667,000 rows/minute |
| **Aggregation Reduction Ratio** | 6.3:1 (input events to output window records) |
| **Group-by Dimensions** | 14 composite entity and spatial keys |
| **Window Functions** | 6 × `SUM` accumulators + 2 × derived rate/throughput metrics |
| **Validation Volume** | 26,235,140 rows evaluated over 21 consecutive epochs |

---

## 2. Infrastructure & Compute Cost Breakdown

### Apache Flink on AWS EKS (Production Baseline)

Flink requires deploying separate JobManager coordinators and horizontal TaskManager worker pools backed by RocksDB state serialization and S3 checkpointing:

| Component | vCPU | Memory | Pod Instances |
|---|---|---|---|
| **JobManager Coordinator** | 2 vCPU | 4.6 GiB | 1 |
| **TaskManager Workers** | 2 vCPU | 16.6 GiB | 20 – 40 (Horizontal Autoscaler) |
| **Total (Low-Traffic / 20 Parallelism)** | **42 vCPU** | **336 GiB RAM** | **21 pods** |
| **Total (Peak-Traffic / 40 Parallelism)** | **82 vCPU** | **668 GiB RAM** | **41 pods** |

#### Monthly AWS EKS Bill (Flink)
- **TaskManager Nodes (9 × `r5.2xlarge`):** 9 instances × $0.504/hr × 730 hrs = **$3,311.28**
- **JobManager Node (1 × `m5.large`):** $0.096/hr × 730 hrs = **$70.08**
- **EKS Cluster Management Fee:** $0.10/hr × 730 hrs = **$73.00**
- **S3 State Checkpointing (~50 GB/day):** $0.023/GB = **$34.50**
- **CloudWatch Ingestion & Logging (~100 GB):** $0.50/GB = **$50.00**
- **Total Flink Monthly Cost:** **~$3,538.86 / month**

---

### FlexStream on Kubernetes (GKE / EKS Single-Pod)

FlexStream runs as a self-contained, single-process native Rust binary with in-memory window state stores (`SharedWindowStore`):

| Component | vCPU Allocation | Memory Allocation | Pod Instances |
|---|---|---|---|
| **FlexStream Worker Pod** | 1 vCPU (request) / 4 vCPU (limit) | 2 GiB (request) / 11 GiB (limit) | **1** |

*Observed Resource Consumption:* Stable at **5.5–6.0 GiB RAM** during maximum 70K msgs/sec peak traffic (`max_open_windows=3`).

#### Monthly Kubernetes Bill (FlexStream)
- **vCPU (1 core requested baseline):** $0.0350/hr × 730 hrs = **$25.55**
- **Memory (2 GiB requested baseline):** $0.00382/GB-hr × 2 × 730 hrs = **$5.58**
- **Object Storage Writes (~55 GB/day):** $0.02/GB × 1,650 GB = **$33.00**
- **Total FlexStream Monthly Cost:** **~$64.13 / month**

---

## 3. Head-to-Head Compute Comparison

| Architectural Dimension | Apache Flink (JVM on EKS) | FlexStream (Rust on K8s) | Efficiency Factor |
|---|:---:|:---:|:---:|
| **vCPU Footprint (Steady-State)** | 42 – 82 vCPU | **1 vCPU** | **42× – 82× reduction** |
| **Memory Footprint** | 336 – 668 GiB RAM | **2 GiB (req) / 6 GiB (peak)** | **56× – 112× reduction** |
| **Kubernetes Pod Count** | 21 – 41 pods | **1 pod** | **21× – 41× reduction** |
| **Monthly Compute Cost** | ~$3,539 / mo | **~$64 / mo** | **55× cheaper compute** |
| **Annualized Compute Savings** | — | — | **$41,700 saved / year** |

---

## 4. Storage & Serialization Economics: MetricFlex vs. Data Warehouse

### Per-Epoch Output Size (1-Minute Window, ~1.26M Output Rows)

| Output Format | File / Table Size | Effective Bytes / Row | vs. Compressed Flex |
|---|:---:|:---:|:---:|
| **MetricFlex (`.mfb.gz`)** | **38.0 MB** | **30.2 Bytes** | **1.0× (Baseline)** |
| **MetricFlex (Uncompressed)** | 175.3 MB | 139.4 Bytes | 4.6× |
| **Cloud Warehouse Managed Table** | 647.0 MB | 514.5 Bytes | **17.0× larger** |

### Why Flex Output is 17× More Compact
1. **Inline Dictionary Encoding:** High-cardinality categorical strings are interned once into 2-byte or 4-byte index columns (`dict_string16`/`dict_string32`).
2. **Columnar Alignment for Compression:** Contiguous typed float and integer arrays compress 4.6× better than mixed row records.
3. **Zero Metastore Overhead:** Compact 4-byte hash headers eliminate heavy relational schema definitions and table metadata.
4. **Zero Partition Bloat:** Eliminates internal partition indexing and hidden tombstone tracking.

### Monthly Persistent Storage Cost

| Storage Layer | Data Volume / Day | Data Volume / Month | Monthly Cost |
|---|:---:|:---:|:---:|
| **MetricFlex on Cloud Storage (S3/GCS)** | 54.7 GB / day | 1.64 TB / mo | **$33.00 / mo** |
| **Cloud Warehouse Logical Storage** | 931.7 GB / day | 27.95 TB / mo | **$559.00 / mo** |
| **Net Storage Savings** | — | — | **17× cheaper ($526/mo savings)** |

---

## 5. Total End-to-End Pipeline Economics

| Cost Category | Flink + Cloud Data Warehouse Stack | FlexStream + Flex Format Stack | Net Savings |
|---|:---:|:---:|:---:|
| **Stream Processing Compute** | $3,539 / mo | **$64 / mo** | **55× cheaper** |
| **Output Persistent Storage** | $559 / mo | **$33 / mo** | **17× cheaper** |
| **Downstream Query Serving** | $2,165 / mo | **$62 / mo** (FlexDB) | **35× cheaper** |
| **Checkpoint & State Storage** | $35 / mo | **$0 / mo** (In-memory) | **100% eliminated** |
| **Logging & Monitoring Ingestion** | $50 / mo | **$0 / mo** (Native Prometheus) | **100% eliminated** |
| **Total Monthly Spend** | **$6,348 / mo** | **$159 / mo** | **40× cheaper** |
| **Total Annualized Spend** | **$76,176 / yr** | **$1,908 / yr** | **$74,268 / year savings** |

### Unit Economics: Cost per Million Output Rows
Based on ~51.8 billion output window rows per month:
- **Flink + Data Warehouse Pipeline:** **$0.123 per million rows**
- **FlexStream + Flex Format Pipeline:** **$0.0031 per million rows (40× reduction)**

---

## 6. Operational Engineering Comparison

| Engineering Dimension | Apache Flink on EKS | FlexStream on Kubernetes |
|---|---|---|
| **Runtime Language** | Java / Python (PyFlink) | **Native Rust** |
| **State Management** | RocksDB on NVMe + S3 checkpoints | **In-memory cache-line structs** |
| **Recovery Mechanism** | 2–5 min restore from S3 checkpoint barriers | **~2 seconds (Instant Kafka offset replay)** |
| **Workload Dynamic Scaling** | Autoscaler scales 20 to 40 TaskManagers | **Fixed 1 pod handles 10× peak-to-trough range** |
| **Container Image Size** | 500 – 1,200 MB (JVM + dependencies) | **~30 MB (Statically linked musl binary)** |
| **Cold Start / Initialization** | 30 – 60 seconds (JIT warmup) | **< 1 second** |
| **Local Development** | `docker-compose` with 4–6 heavy containers | **`cargo run --release` (Native workstation)** |

---

## 7. Data Quality & Parity Verification

To confirm that radical resource reduction does not compromise analytical precision, the benchmark suite executed an exact-match validation against production warehouse tables:

| Verification Metric | Production Result |
|---|---|
| **Consecutive Epochs Compared** | 21 continuous settled 1-minute windows |
| **Total Rows Cross-Validated** | **26,235,140 rows** |
| **Row Match Accuracy** | **100.0% exact match** (0 mismatches across all 26M rows) |
| **Aggregation Parity** | **Bit-identical** sums across all numeric metric columns |
