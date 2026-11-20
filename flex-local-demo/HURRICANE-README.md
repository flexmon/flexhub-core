# Hurricane: Massive IoT Telemetry & Stream Aggregation (Simulation)

The Hurricane demo simulates a large-scale meteorological observation swarm deployed into a severe tropical cyclone. It models 100,000 autonomous airborne sensor drifters transiting across the Eastern and Central Pacific into an intensifying hurricane that deepens from Category 1 to Category 5.

Every 10 seconds, each active sensor transmits a high-resolution telemetry report containing atmospheric observations, geospatial coordinates, and hardware health metrics. This produces a continuous ingestion load of 10,000 records per second (600,000 records per minute).

The scenario demonstrates high-volume stream ingestion, schema normalization, counter reset reconciliation, and decoupled sliding-window aggregations without data loss.

---

## Make Commands Reference

Run all commands from the `flex-local-demo` directory. Ensure any previous demo has been terminated with `make down` before starting this scenario.

### Primary Execution Sequence

| Step & Timing | Command / Syntax | Expected Behavior & Output |
|:---|:---|:---|
| **Step 1**<br>`T + 0 min` | `make demo` | **Initializes the Level 1 streaming pipeline.**<br>• Starts Redpanda and creates `iot_raw` topic.<br>• Registers the `iot_raw.avsc` schema.<br>• Boots `flexstream-l1`, the 100k-sonde generator, and FlexDB.<br>• Generates raw 10-second GFB files in `data/flexout/l1_iot/`. |
| **Step 2**<br>`T + 0 min` | `make jobs` | **Starts the Level 2 sliding-window aggregation job.**<br>• Launches `flexstream-l2`, which subscribes to Level 1's clean loopback stream.<br>• Aggregates 5-minute sliding windows advanced every 60 seconds.<br>• Reloads FlexDB catalog to serve the `l2_iot` table. |
| **Step 3**<br>`T + 1 min` | `make query SQL="..."` | **Executes analytical SQL over raw Level 1 data.**<br>• Example:<br>`make query SQL="SELECT storm_band, COUNT(*) AS sensors, ROUND(AVG(sea_level_pressure_hpa), 1) AS pres, ROUND(AVG(wind_speed_ms), 1) AS wind FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '5 minutes' AND mission_state = 'tracking' GROUP BY storm_band ORDER BY pres"`<br>• Immediate output: Lowest pressure in the eye, peak wind in the eyewall. |
| **Step 4**<br>`T + 1 min` | `make pyflex`<br>`make pyflex-db` | **Reads Level 1 telemetry directly into Python Polars.**<br>• `make pyflex`: Scans the newest 60 seconds of `l1_iot` files directly from disk without passing through an intermediate database server.<br>• `make pyflex-db`: Executes push-down aggregations in FlexDB and streams Arrow IPC tables into Python. |
| **Step 5**<br>`T + 3 min` | `make globe` | **Visualizes 100,000 drifters on the 3D WebGPU globe.**<br>• Generates `ui/site/globe.yaml` from files on disk.<br>• Opens Chrome/Edge at `http://localhost:18090/globe-trotter.html?globeconf=/globe.yaml`.<br>• Renders each drifter as a point colored by wind speed and positioned at true barometric altitude. |
| **Step 6**<br>`T + 6 min` | `make pyflex-l2` | **Reads Level 2 sliding-window aggregates into Polars.**<br>• **Timing critical:** Requires waiting $\ge 5$ minutes for the first 5-minute sliding window to close. Attempting to run this earlier will report that no L2 shards exist yet.<br>• Summarizes pressure, wind, and battery health per storm band. |
| **Step 7**<br>`T + 7 min` | `make checks` | **Verifies end-to-end data lifecycle invariants.**<br>• **Timing critical:** Runs `sql/lifecycle_checks.sql` against FlexDB.<br>• Compares Level 2 window aggregates against recomputed raw Level 1 rows. Proves mathematically that zero records were lost or corrupted. Checks pass when returning `true` or zero discrepancy rows. |
| **Step 8**<br>`Teardown` | `make down` | **Stops the demo.**<br>• Gracefully stops all active containers while preserving data directories on disk. |

---

### Utility & Diagnostic Commands

| Command / Syntax | Purpose & Description |
|:---|:---|
| `make check-geo` | Decodes the live `l1_iot` dataset using Globe Trotter's native streaming GFB loader to verify binary buffer alignment. |
| `make ui` | Opens the FlexDB interactive SQL interface at `http://localhost:18090/flexdb-query.html`. |
| `make pyquery SQL="..."` | Executes SQL against FlexDB from Python and outputs an ASCII-formatted table. |
| `make tables` | Lists all relational tables currently registered in FlexDB (`l1_iot`, `l2_iot`). |
| `make shards` | Displays the inventory of `.shd4` columnar shard files written to disk under `data/flexout/`. |
| `make cache` | Displays FlexDB multi-tier cache hits, misses, and buffer allocations. |
| `make console` | Launches the Redpanda Console at `http://localhost:18080` to inspect message throughput. |
| `make clean` | Stops all containers and purges all Kafka topics and disk shards. |

---

## Scenario Anatomy & Simulation Mechanics

### 1. Sensor Swarm Model & Telemetry Schema

The simulation deploys 100,000 airborne weather drifters across three distinct altitude tiers:
1. **Low-Level Fleet (1,000–3,000 ft)**: Injected into the boundary layer to observe sea-surface friction, surface pressure minimums, and localized storm surges.
2. **Mid-Level Fleet (5,000–10,000 ft)**: Traverses the core inflow layer to measure thermodynamic moisture transport and vertical wind shear.
3. **Upper-Level Fleet (12,000–20,000 ft)**: Samples the upper tropospheric exhaust plume and eye outflow dynamics.

Each sensor publishes a nested Avro record every 10 seconds:
- **Kinematic & Geospatial**: Latitude, longitude, GPS altitude, and barometric altitude.
- **Meteorological Observations**: Sea-level pressure ($P_{\text{slp}}$ in hPa), wind velocity ($u, v$ vectors and total speed in m/s), air temperature ($^\circ\text{C}$), relative humidity ($RH$), and instantaneous precipitation rate (mm/h).
- **Hardware Health**: Battery voltage, radio link margin, cumulative hardware sample counter, and an array of internal housekeeping temperatures.

At 100,000 sensors reporting every 10 seconds, the cluster ingests 10,000 messages per second. Over a 60-minute simulation run, this generates 36 million events.

---

### 2. The Two-Tier Stream Architecture

Rather than performing expensive multi-minute aggregations directly on raw message streams, FlexStream employs a two-tier architectural design:

```
                  ┌───────────────────────────┐
                  │ 100k Sensors (10k msg/s)  │
                  └─────────────┬─────────────┘
                                │  iot_raw topic
                                ▼
                  ┌───────────────────────────┐
                  │   flexstream-l1 (L1 Job)  │
                  │  • Normalise counter deltas│
                  │  • Flatten nested schemas │
                  └──────┬─────────────┬──────┘
                         │             │
          Writes L1 GFB  │             │  Loops back clean stream
          columnar files │             │  to iot_l1_clean topic
                         ▼             ▼
       data/flexout/l1_iot/   ┌───────────────────────────┐
                              │   flexstream-l2 (L2 Job)  │
                              │  • 5-min sliding windows  │
                              │  • Group by storm band    │
                              └────────────┬──────────────┘
                                           │
                                           ▼  Writes L2 files
                                 data/flexout/l2_iot/
```

#### Level 1: Full-Fidelity Ingestion (`l1_iot`)
Level 1 preserves the raw event stream without discarding records. It performs two critical streaming transformations:
- **Schema Flattening**: Transforms nested JSON/Avro arrays into a wide, strongly typed relational record batch suitable for SIMD-vectorized columnar execution.
- **Counter Delta Reconciliation**: Physical sensors track total samples via a monotonic hardware register. When a sensor reboots due to power brownouts or radio reset, the register resets to zero. Level 1 tracks previous state per sensor and calculates a per-report `samples_delta` that remains strictly positive and accurate across resets.

Level 1 commits immutable 10-second GFB files to `data/flexout/l1_iot/` and publishes clean, normalized events back to Redpanda on the `iot_l1_clean` topic.

#### Level 2: Stateful Sliding-Window Aggregations (`l2_iot`)
Level 2 subscribes to `iot_l1_clean`. Because upstream cleaning has already occurred, Level 2 does not need to parse nested payloads or handle reboot anomalies.

Every 60 seconds, Level 2 calculates a 300-second (5-minute) sliding window partitioned by `(storm_band, sensor_model)`:
- Computes minimum sea-level pressure, maximum gust wind speed, mean wind velocity, and aggregate precipitation.
- Calculates the proportion of active sensors recording hurricane-force winds ($> 33\text{ m/s}$).
- Identifies the minimum battery voltage across each operational group.

Level 2 writes its output to `data/flexout/l2_iot/`.

---

### 3. Why Timing Matters for Level 2 & Lifecycle Checks

Understanding stream windowing semantics explains why specific commands require waiting:

- **Level 1 data is available immediately ($T+0\text{ to }1\text{ min}$)**: Level 1 closes files on a 10-second tumbling epoch. Within 15 seconds of starting `make demo`, multiple `.shd4` files are already indexed in the manifest and visible to FlexDB.
- **Level 2 requires waiting $\ge 5$ minutes ($T+6\text{ min}$)**: Level 2 operates on a 5-minute sliding window ($300\text{ seconds}$). The first window cannot close until 300 seconds of real-world event time have elapsed. Attempting to query `l2_iot` or run `make pyflex-l2` at minute 2 will fail because no closed window shards exist on disk.
- **Lifecycle checks require waiting $\ge 6$–$7$ minutes ($T+7\text{ min}$)**: `make checks` verifies correctness by comparing Level 2 window aggregates against raw Level 1 rows. To avoid race conditions at the live ingestion edge, the check evaluates the newest window that closed at least 3 minutes ago. Running `make checks` before $T+7\text{ min}$ will find no eligible closed comparison windows.

---

### 4. Storm Simulation Timeline

The simulation executes an meteorological transit across approximately one hour:

```
0m             15m                     40m                     60m
├──────────────┼───────────────────────┼───────────────────────┤
 Initial        Rapid Cyclogenesis      Peak Intensity          Dissipation
 Deployment     Pressure drops to 960   Cat 5 (>75 m/s, 915 hPa)& Ocean Impact
 Central Amer.  Hawaii wave launches    Eyewall fully formed    Batteries exhaust
```

- **Minutes 0–15 (Deployment & Initial Tracking)**:
  Sensors launch from Pacific coastal stations in Costa Rica, Guatemala, and southern Mexico. The tropical system is initially disorganized (Category 1, central pressure $\approx 990\text{ hPa}$, maximum sustained winds $\approx 35\text{ m/s}$). In Globe Trotter, drifter tracks spread westward across the tropical ocean.
- **Minutes 15–40 (Rapid Intensification & Second Wave)**:
  The hurricane encounters warm sea surface temperatures and low vertical wind shear, triggering explosive deepening. Central pressure plunges below $940\text{ hPa}$ and eyewall winds exceed $60\text{ m/s}$ (Category 4). A second wave of upper-altitude drifters launches from Hilo, Hawaii, flying eastward to intercept the advancing storm front.
- **Minutes 40–60 (Peak Intensity & Landfall)**:
  The cyclone attains Category 5 intensity. Minimum barometric pressure drops below $915\text{ hPa}$ and peak eyewall winds exceed $75\text{ m/s}$ ($168\text{ mph}$). In FlexDB, queries over `l2_iot` show that over $85\%$ of eyewall drifters report hurricane-force winds. The simulation concludes after 60 minutes as sensors exhaust battery reserves or impact the ocean.

---

### 5. Verification & Mathematical Correctness

The hurricane demo demonstrates that high-throughput stream aggregations can be made strictly verifiable. 

When you run `make checks`, FlexDB executes `sql/lifecycle_checks.sql` to validate three fundamental data engineering invariants:

1. **Window Cadence Invariant**: Verifies that every Level 2 row has an exact duration of 300 seconds, that consecutive window start times are spaced exactly 60 seconds apart without gaps, and that group counts per window are constant.
2. **Mathematical Equivalence ($\sum L_1 \equiv L_2$)**: Recomputes the minimum pressure, peak wind, and sample counts directly from the billions of raw Level 1 rows within each closed window interval, and asserts that they match the Level 2 pre-aggregated table bit-for-bit.
3. **Monotonic Counter Integrity**: Asserts that every per-epoch sample delta in Level 1 is strictly positive, verifying that sensor reboot resets were handled without producing negative sample spikes.

If all invariants hold, `make checks` outputs `true` or zero discrepancy rows.

---

## Operational Troubleshooting

- **`make pyflex-l2` fails with "No L2 shards yet"**: You ran the command before the first 5-minute sliding window closed. Wait until at least 5–6 minutes after `make jobs` and run the command again.
- **FlexDB container restarts during a query**: The query omitted a time-window filter and attempted to load all historical shards into memory simultaneously. Always qualify queries with `_epoch_start >= now() - INTERVAL '...'`.
- **`make checks` fails immediately after startup**: Completed comparison windows require at least 7 minutes of elapsed simulation time. Wait until $T+7\text{ min}$ before executing checks.
- **Schema registry conflict after modifying schemas**: If you edit Avro schemas in `schemas/`, reset the Redpanda Schema Registry by running `make clean`.
