# FlexLog

FlexLog is a log collection and incident analysis system designed for Kubernetes clusters. It consists of two components:

1. **Edge Harvester Daemon (`flexlog`):** Runs on every node in the cluster as a DaemonSet. It collects container logs from `/var/log/pods` and host system logs, normalizes them, and encodes them directly into columnar `.shd4` binary shards (`{pipeline}-w{window_start}.shd4`) in cloud storage.
2. **Analysis Agent (`rca-agent`):** Runs as a cluster-level service. It monitors incoming log shards, computes vector embeddings for error messages, correlates related failures across multiple jobs or hosts, and generates human-readable incident summaries.

---

## How Log Processing Works

1. **Template Normalization and Dictionaries:** Rather than treating log messages as arbitrary strings, the harvester daemon masks out dynamic variables (such as timestamps, IP addresses, and UUIDs) using regular expression patterns. The resulting message templates are stored in a dictionary table, reducing log storage requirements by replacing repeated strings with integer references.
2. **Two-Stage Root Cause Analysis:** When an error occurs, the analysis agent first evaluates mathematical similarity in vector space ($\mathbb{R}^{384}$) using local ONNX embeddings (`BGE-small-en-v1.5`). It identifies which hosts and containers experienced the same failure, tracks the chronological sequence of events, and computes statistical distributions. Only after this deterministic analysis is complete is an LLM (Vertex AI Gemini) invoked to draft an incident narrative and recommend remediation steps.
3. **Suppression and Threaded Updates:** To prevent alert fatigue during ongoing outages, an in-memory state machine tracks active incidents. When the same failure repeats, the agent suppresses new top-level notifications and instead posts status updates into the original alert thread in Slack or updates the existing incident in xMatters and PagerDuty.

---

## Canonical Documentation

For detailed architectural specifications and design rationale, refer to the documentation in the root `docs/` directory:

- **System Architecture:** [FlexLog & Autonomous RCA Architecture](../../docs/architecture/components/flexlog-rca.md) — Node harvesting, local write-ahead log, vector embeddings, statistical profiling, real-world incident payloads, cooldown suppression, and webhook routing.
- **Format Specification:** [LogFlex Binary Architecture](../../docs/architecture/formats/logflex-binary-architecture.md) — The LogFlex (`.shd4`) binary layout, categorical dictionary strings, vector embedding columns, and Bloom filters.
- **Zero-Copy Architecture:** [Zero-Copy Architecture](../../docs/architecture/zero-copy-architecture.md) — Arrow memory alignment across the platform.
- **Deployment Blueprints:** [Cloud Deployment Blueprints](../../docs/architecture/cloud-deployment-blueprints.md) — Kubernetes manifests, RBAC roles, and Secret configuration.

---

## Operational Modes

The same binary can be run in two modes using command-line flags:

| Mode | Deployment Type | Role |
|---|---|---|
| `--mode standalone` | **DaemonSet** (`flexlog-agent`) | Runs on every node. Harvests `/var/log/pods` and `/var/log/syslog`, normalizes text into dictionaries, and writes `.shd4` files to object storage. |
| `--mode rca` | **Deployment** (`rca-agent`) | Runs as a cluster service. Analyzes error shards, computes vector similarity, correlates incidents across hosts, and sends alerts. |

---

## Developer Workflows

### Prerequisites
- [Rust Toolchain](https://rustup.rs/) (latest stable, or $\ge$ 1.75).
- Docker with Buildx support.

### Build and Test
```bash
# Build the release binary
cargo build --release -p flexlog

# Run all unit tests
cargo test -p flexlog
```

### Docker and Cross-Compilation
> [!IMPORTANT]
> When building Docker images on an ARM machine for deployment to an x86_64 / `amd64` Kubernetes cluster, always pass `--platform linux/amd64`. See the [docker-cross-compilation](../../.agents/skills/docker-cross-compilation/SKILL.md) skill.

```bash
# Build amd64 image for Kubernetes deployment
docker build --platform linux/amd64 -t flexlog-agent:latest -f Dockerfile .
```

---

## Alerting Configuration

The analysis agent sends incident notifications to external monitoring systems using the following environment variables:

| Variable | Purpose |
|---|---|
| `SLACK_WEBHOOK_URL` | Incoming webhook URL for posting incident cards and parent-thread updates. |
| `XMATTERS_WEBHOOK_URL` | xMatters Event API endpoint for team notifications. |
| `PAGERDUTY_ROUTING_KEY` | PagerDuty Events API v2 routing key for critical incidents. |
| `GEMINI_API_KEY` | Vertex AI / Gemini API key used to generate human-readable incident summaries and remediation recommendations. |
