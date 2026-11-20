# Flex Ecosystem — Local Demos

This directory contains three self-contained streaming IoT scenarios that demonstrate the full [flexhub-core](..) ecosystem operating locally: **Skywatch**, **Hurricane**, and **HawkEye**.

Each scenario pairs a high-throughput synthetic data generator (the *producer*) with the production Flex software stack. Instead of toy examples with ten records per second, these simulations generate between 5,000 and 24,000 events per second. They run entirely within Docker on a single laptop without cloud dependencies, writing immutable columnar files directly to your local filesystem while serving low-latency SQL queries and WebGPU geospatial visualisations.

---

## Architectural Foundation

Every demo shares a common dataflow architecture based on append-only event logs, stateful stream processing, and immutable columnar storage:

```
┌────────────────────────┐
│  Synthetic Generator   │  Avro records over TCP
│  (Rust producer)       │
└───────────┬────────────┘
            │
            ▼
┌────────────────────────┐
│  Redpanda Broker       │  Kafka-compatible event log
│  + Schema Registry     │  Enforces checked-in Avro schemas
└───────────┬────────────┘
            │
            ▼
┌────────────────────────┐
│  FlexStream Engine     │  Stateful pipelined stream jobs
│  (Windowing / Fusion)  │  Loopback streams written back to Redpanda
└───────────┬────────────┘
            │
            ▼  Immutable SHD4 / GFB / H3F files + manifests
┌────────────────────────┐     (written to ./data/flexout/<dataset>/)
│  Storage Layer (Disk)  │
└─────┬──────────────┬───┘
      │              │
      ▼              ▼
┌───────────┐  ┌──────────────┐  ┌────────────────┐
│  FlexDB   │  │    pyFlex    │  │  Globe Trotter │
│  (SQL API)│  │ (Python SDK) │  │ (WebGPU 3D UI) │
└───────────┘  └──────────────┘  └────────────────┘
```

### Core Design Patterns

1. **The Loopback Stream Pattern**: Complex stream processing pipelines are factored into decoupled stages. When an upstream job cleans a raw stream or computes a spatial fusion, it writes the result to persistent columnar storage *and* simultaneously produces an event back to a derived topic in Redpanda. Downstream stages consume this clean, structured stream directly without duplicating upstream transformation logic.
2. **Unified Columnar Storage (SHD4)**: FlexDB, pyFlex, and Globe Trotter all read identical binary files from disk (`data/flexout/`). There is no ETL conversion, translation layer, or separate database ingestion step. The files use the SHD4 format—contiguous 64-byte aligned Apache Arrow buffers stored uncompressed without column-level compression. Eliminating column compression prevents decoder memory inflation caused by decompressing column buffers, enabling true zero-copy deserialisation in Python (via in-place slices and memory mapping) and direct DMA buffer uploads to the GPU in the browser.
3. **Partition Pruning via Manifests**: Alongside each dataset, FlexStream maintains a `.manifest.json` index tracking time intervals (`_epoch_start`, `_epoch_end`) and spatial bounding boxes for each file. Readers evaluate temporal SQL predicates (e.g., `WHERE _epoch_start >= now() - INTERVAL '5 minutes'`) against the manifest to prune unneeded files before performing any disk I/O.

---

## The Three Demo Scenarios

Run only **one demo at a time** on an 8 GB or 16 GB laptop. Between scenarios, run `make down` or `make clean` to stop active containers and release memory.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Scenario Matrix                                   │
├───────────┬──────────────┬───────────────┬───────────────────┬──────────────┤
│ Scenario  │ Ingest Rate  │ Scale         │ Core Processing   │ Output Types │
├───────────┼──────────────┼───────────────┼───────────────────┼──────────────┤
│ Skywatch  │  5,000 msg/s │ 24,838 sensors│ TDoA multilater-  │ Points,      │
│           │              │  270 threats  │ ation + Kalman    │ Tracks (GFB) │
├───────────┼──────────────┼───────────────┼───────────────────┼──────────────┤
│ Hurricane │ 10,000 msg/s │100,000 drifters 5-min sliding     │ Wide tables, │
│           │              │  Cat 1 → Cat 5│ windows, rollups  │ Trajectories │
├───────────┼──────────────┼───────────────┼───────────────────┼──────────────┤
│ HawkEye   │ 24,000 msg/s │ 10,000 drones │ Multi-ray thermal │ H3 Grid Res12│
│           │              │  1 town model │ triangulation     │ Heat + Fixes │
└───────────┴──────────────┴───────────────┴───────────────────┴──────────────┘
```

---

### 1. Skywatch — Acoustic Airspace Surveillance

Skywatch simulates a nationwide network of 24,838 ground-based acoustic stations monitoring airspace for low-altitude cruise missiles, attack drones, and decoys across Ukraine. 

Individual sensors cannot determine distance or direction; they report only high-precision arrival timestamps ($t_i$), sound pressure levels, and frequency characteristics. FlexStream ingests these uncoordinated detections, computes Time Difference of Arrival (TDoA) hyperbolic multilateration across overlapping sensor groups, and tracks multiple moving targets using Kalman filtering.

👉 **Complete Technical Guide:** [SKYWATCH-README.md](SKYWATCH-README.md)

#### Execution Sequence & Timing

| Step | Time | Command | Operational Rationale |
|:---:|:---|:---|:---|
| **1** | $T+0\text{ min}$ | `make skywatch` | Starts Redpanda, registers Avro schemas, launches 4 FlexStream jobs, the acoustic generator, and FlexDB. Blocks until the first track file is committed to disk (~1–2 min). |
| **2** | $T+1\text{ min}$ | `make skywatch-globe` | Opens Globe Trotter in your browser (requires Chrome or Edge with WebGPU). Renders moving targets, heading vectors, and sensor detection halos. |
| **3** | $T+1\text{ min}$ | `make skywatch-score` | Evaluates tracker accuracy against the generator's internal ground truth (detection rate, localization error in meters, track initiation latency). |
| **4** | $T+2\text{ min}$ | `make skywatch-queries` | Runs analytical queries against FlexDB. Requires at least 1–2 minutes of elapsed data to display meaningful traffic counts. |
| **5** | $T+2\text{ min}$ | `make skywatch-pyflex` | Reads raw track shards directly into Python Polars DataFrames using zero-copy Arrow memory buffers. |
| **6** | $T+10\text{ min}$| `make skywatch-score` | Re-run scoring at the peak of the raid (~270 concurrent targets over Ukraine). The attack wave subsides by $T+16\text{ min}$. |
| **7** | Teardown | `make skywatch-down` | Stops and removes Skywatch containers while preserving the underlying Redpanda and FlexDB instances. |

---

### 2. Hurricane — Massive IoT Ingestion & Multi-Tier Aggregation

The Hurricane demo simulates a swarm of 100,000 airborne meteorological sondes released into an intensifying Category 1 to Category 5 hurricane transiting the Pacific basin from Central America toward Hawaii.

This scenario demonstrates lossless ingestion at scale (10,000 events/sec, 600,000 events/min). A Level 1 pipeline flattens complex nested telemetry and normalises rebooting cumulative counters into exact per-epoch deltas. A Level 2 pipeline consumes Level 1's clean loopback stream and computes tumbling and sliding 5-minute aggregations grouped by storm band and sonde altitude tier.

👉 **Complete Technical Guide:** [HURRICANE-README.md](HURRICANE-README.md)

#### Execution Sequence & Timing

| Step | Time | Command | Operational Rationale |
|:---:|:---|:---|:---|
| **1** | $T+0\text{ min}$ | `make demo` | Initializes the Redpanda broker, registers schemas, boots FlexDB, and starts the 100k-sonde generator along with the Level 1 ingestion job (`l1_iot`). |
| **2** | $T+0\text{ min}$ | `make jobs` | **Run immediately after Step 1.** Starts the Level 2 sliding-window aggregation job (`l2_iot`), which consumes Level 1's loopback topic. |
| **3** | $T+1\text{ min}$ | `make query SQL="..."` | Runs ad-hoc SQL against FlexDB over Level 1 telemetry (`l1_iot`). Raw shards are written every 10 seconds, so data is immediately queryable. |
| **4** | $T+1\text{ min}$ | `make pyflex` | Reads the latest minute of raw Level 1 data directly from disk into Polars without passing through an intermediate database server. |
| **5** | $T+3\text{ min}$ | `make globe` | Opens Globe Trotter to visualize 100,000 sondes moving through the hurricane wind field, colored by instantaneous velocity and altitude. |
| **6** | $T+6\text{ min}$ | `make pyflex-l2` | **Requires waiting $\ge 5$ minutes.** The Level 2 pipeline computes 5-minute sliding windows. Attempting to read Level 2 before the first 5-minute window closes will return an error because no shards exist yet. |
| **7** | $T+7\text{ min}$ | `make checks` | **Requires waiting $\ge 6$–$7$ minutes.** Runs `sql/lifecycle_checks.sql` against FlexDB to mathematically prove that Level 2 aggregations equal the exact sum of raw Level 1 records across all completed windows. |
| **8** | Teardown | `make down` | Halts all containers and releases allocated system memory. |

---

### 3. HawkEye — Drone Swarm Triangulation & Thermal Anomaly Detection

HawkEye simulates 10,000 survey drones flying grid lanes 150 meters above Carlsbad, California, each carrying a low-resolution $32 \times 24$ microbolometer thermal sensor pointing downward.

Individual drones report directional angular bearings toward heat peaks within their field of view, but have no depth perception. FlexStream intersects overlapping lines of sight from multiple drones in real time, triangulates the coordinates of ground heat emitters (pedestrians, vehicles, passenger trains, fires), quantizes the observations onto an Uber H3 Resolution 12 discrete global grid ($\approx 10\text{ m}$ hexagons), and triggers spatio-temporal anomaly rules.

👉 **Complete Technical Guide:** [HAWKEYE-README.md](HAWKEYE-README.md)

#### Execution Sequence & Timing

| Step | Time | Command | Operational Rationale |
|:---:|:---|:---|:---|
| **1** | $T+0\text{ min}$ | `make hawkeye` | Creates topics, boots FlexDB, launches the 10k-drone generator (~24k msg/s), and starts 3 FlexStream jobs. Waits for the first 1-minute files to commit to disk. |
| **2** | $T+1\text{ min}$ | `make hawkeye-peek` | Inspects live raw decoded Avro records from Redpanda (drone poses, raw thermal detections, ground truth, and triangulated fixes). |
| **3** | $T+2\text{ min}$ | `make hawkeye-globe` | Opens Globe Trotter in your browser. Renders the 10,000 survey drones overhead and the dynamic H3 thermal grid below, with anomaly highlights. |
| **4** | $T+2\text{ min}$ | `make hawkeye-queries` | Runs analytical queries against `hawkeye_drones` and `hawkeye_heat`. **Note:** HawkEye files close every 60 seconds; queries should look back at least 2 minutes. |
| **5** | $T+2\text{ min}$ | `make hawkeye-pyflex` | Analyzes drone radio link quality and thermal anomalies using pyFlex and Polars. |
| **6** | $T+2\text{ min}$ | `make hawkeye-score` | Evaluates triangulation accuracy against the simulator's ground truth coordinates. |
| **7** | $T+4.5\text{–}20\text{m}$ | *Observe timeline* | Scripted anomalies trigger across a 48-minute cycle (dumpster fire at $T+4.5\text{m}$, stalled vehicle on I-5 at $T+7\text{m}$, midnight rail trespasser at $T+11\text{m}$). |
| **8** | $T+7\text{ min}$ | `make hawkeye-checks` | **Requires waiting $\ge 6$–$7$ minutes.** Runs pipeline invariant checks over the last 5 complete minutes of data (coverage, 60s epoch counts, multi-drone quorum). |
| **9** | Teardown | `make hawkeye-down` | Halts HawkEye services while keeping shared broker state intact. |

---

## System Requirements & Prerequisites

- **Operating System**: macOS (Apple Silicon or Intel) or Linux (x86_64 or arm64).
- **Docker Engine**: Docker Desktop, OrbStack, Colima, or native Docker Engine with Compose v2 (`docker compose version`).
- **Memory Allocation**:
  - Minimum Docker memory: **4 GB** to run any single scenario (allocate **8 GB** during first-time source compilation).
  - Peak observed memory consumption:
    - Skywatch: $\approx 1.4\text{ GB}$
    - Hurricane: $\approx 2.4\text{ GB}$
    - HawkEye: $\approx 4.0\text{ GB}$
- **Free Disk Space**: At least 8 GB free (12 GB for HawkEye).
- **Web Browser**: Google Chrome or Microsoft Edge with WebGPU enabled (required for Globe Trotter 3D rendering).
- **Optional Satellite Base Map**: Place a Google Maps Platform API key (with Map Tiles API enabled) in `.env.local` to enable satellite imagery on the globe. If omitted, the globe falls back to the NASA Blue Marble texture.
  ```bash
  echo 'GOOGLE_MAPS_API_KEY=<your_api_key>' >> .env.local
  ```

---

## Shared Services & Network Ports

All host ports are mapped into the `18000–19999` range to prevent collisions with existing local development services:

| Component | Host Port | Protocol / Description | Memory Limit |
|---|---|---|---|
| **Redpanda** | `19092` | Kafka wire protocol | 896 MiB |
| **Schema Registry** | `18081` | Confluent-compatible Schema Registry | (shared) |
| **Redpanda Admin** | `19644` | Cluster management & broker metrics | (shared) |
| **FlexDB** | `18090` | HTTP SQL API, table metadata, web assets | 1,216 MiB |
| **Redpanda Console** | `18080` | Web UI for topics, schemas, and consumer lag | Optional (`make console`) |

---

## Global Management Commands

These utility commands apply across all scenarios:

```bash
make status          # Displays running containers, cluster health, and registered schemas
make console         # Launches the Redpanda Console at http://localhost:18080
make ui              # Opens the FlexDB interactive query editor at http://localhost:18090/flexdb-query.html
make tables          # Lists all relational tables currently registered in FlexDB
make shards          # Lists all immutable columnar files written to disk under data/flexout/
make logs SVC=<name> # Tails logs for a specific service (e.g., make logs SVC=flexstream-l1)
make down            # Gracefully terminates all demo containers without removing data
make clean           # Stops all containers and purges all data directories and Kafka volumes
```

---

## Operational Diagnostics & FAQ

### Docker Compose command not found
If `docker compose` is missing on Linux distributions using legacy package managers, install the v2 CLI plugin binary directly:
```bash
mkdir -p ~/.docker/cli-plugins
curl -SL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 \
  -o ~/.docker/cli-plugins/docker-compose
chmod +x ~/.docker/cli-plugins/docker-compose
```

### Queries return empty results or FlexDB restarts
1. **Missing temporal filters**: Always specify a time predicate on `_epoch_start` (e.g., `WHERE _epoch_start >= now() - INTERVAL '5 minutes'`). Without a time filter, FlexDB scans every file on disk, which can trigger container memory exhaustion.
2. **File flush boundaries**: Files land on disk periodically (every 10 seconds for Skywatch/Hurricane, every 60 seconds for HawkEye). If you query data produced in the last 10 seconds, it may still reside in the producer's write buffer. Query with a lookback of at least 1–2 minutes.

### The 3D Globe renders a blank black sphere
Verify that hardware acceleration and WebGPU are enabled in your browser:
- In Chrome: navigate to `chrome://gpu` and verify that **WebGPU** is listed as *Hardware accelerated*.
- Ensure you access the application via `http://localhost:18090` rather than `http://127.0.0.1:18090`, as WebGPU origin policies require secure contexts or `localhost`.
