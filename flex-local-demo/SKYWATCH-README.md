# Skywatch: Acoustic Airspace Surveillance (Simulation)

Skywatch models a nationwide passive air defense network inspired by distributed acoustic monitoring arrays. It simulates 24,838 battery-powered acoustic sensor stations distributed on an approximate 2.7 km hexagonal grid across Ukraine. Each station contains a microphone array, a local DSP, and a GNSS-disciplined clock.

Low-flying cruise missiles, attack drones, and decoys travel below the radar horizon to evade traditional early warning systems, but emit distinct, continuous acoustic signatures. Individual acoustic stations cannot determine the distance, bearing, or coordinates of an acoustic source. Instead, each station publishes a timestamped detection whenever sound energy crosses an amplitude threshold. 

FlexStream ingests these uncoordinated detection events at rates reaching 5,000 events per second, solves hyperbolic multilateration equations via Time Difference of Arrival (TDoA), and maintains kinematic state vectors for hundreds of airborne targets using Kalman filtering.

---

## Make Commands Reference

Run all commands from the `flex-local-demo` directory. Ensure any previous demo has been stopped with `make down` before starting Skywatch.

### Primary Execution Sequence

| Step & Timing | Command / Syntax | Expected Behavior & Output |
|:---|:---|:---|
| **Step 1**<br>`T + 0 min` | `make skywatch` | **Initializes the end-to-end pipeline.**<br>• Boots Redpanda and creates topics (`skywatch_detections`, `skywatch_health`, `skywatch_truth`, `skywatch_tracks`, `skywatch_contacts`).<br>• Starts 4 FlexStream jobs and the synthetic generator.<br>• Launches FlexDB at `http://localhost:18090`.<br>• Blocks until the first 10-second track shard appears in `data/flexout/skywatch_tracks/`.<br>• Prints: `✓ Skywatch running (SIMULATION)`. |
| **Step 2**<br>`T + 1 min` | `make skywatch-globe` | **Launches the 3D WebGPU visualizer.**<br>• Generates `skywatch.yaml` configuration from files on disk.<br>• Opens Chrome/Edge at `http://localhost:18090/globe-trotter.html?globeconf=/skywatch.yaml`.<br>• Displays targets with heading chevrons (amber for drones, red for cruise missiles, pale for decoys) and colored halos around active stations. |
| **Step 3**<br>`T + 1 min` | `make skywatch-score` | **Evaluates tracking accuracy against ground truth.**<br>• Compares tracker estimates against the simulator's true emitter coordinates over the last 60 seconds.<br>• Outputs an operational air picture, active threat alerts, localization RMSE, time-to-acquire, and classification confusion matrix. |
| **Step 4**<br>`T + 2 min` | `make skywatch-queries` | **Executes analytical SQL batch against FlexDB.**<br>• Runs [sql/skywatch_queries.sql](sql/skywatch_queries.sql).<br>• Summarizes current threat counts by state, predicted target cities, imminent ETAs, and sensor activity levels. |
| **Step 5**<br>`T + 2 min` | `make skywatch-pyflex`<br>`make skywatch-pyflex-db` | **Executes Python / Polars analysis.**<br>• `make skywatch-pyflex`: Reads local track shards directly from disk into Polars DataFrames via zero-copy Arrow memory.<br>• `make skywatch-pyflex-db`: Executes push-down aggregations inside FlexDB and streams Arrow IPC record batches into Python. |
| **Step 6**<br>`T + 10 min` | `make skywatch-score` | **Assesses performance at raid crescendo.**<br>• Re-evaluates tracker performance at peak raid volume (~270 concurrent airborne targets across the country). |
| **Step 7**<br>`Teardown` | `make skywatch-down` | **Stops the scenario.**<br>• Stops and removes the Skywatch producer and FlexStream containers while keeping Redpanda and FlexDB running for subsequent tests. |

---

### Utility & Diagnostic Commands

| Command / Syntax | Purpose & Description |
|:---|:---|
| `make skywatch-score SECS=180` | Evaluates tracker performance over an extended 180-second window instead of the default 60 seconds. |
| `make skywatch-dry MIN=13 SECS=60` | Simulates a 60-second slice at minute 13 locally without Kafka, printing a summary of what the network heard. |
| `make skywatch-preview` | Generates a static 2D visual snapshot of one simulated second into `skywatch/sim-preview.png`. |
| `make skywatch-stop` | Pauses the simulator and FlexStream jobs without removing their Docker containers. |
| `make skywatch-clean` | Completely removes Skywatch containers, deletes Redpanda topics, and wipes output directories under `data/flexout/`. |
| `make ui` | Opens the FlexDB interactive query editor at `http://localhost:18090/flexdb-query.html`. |
| `make query SQL="..."` | Executes an ad-hoc SQL query via `curl` against FlexDB. (Always include `WHERE _epoch_start >= now() - INTERVAL '...'`). |
| `make console` | Opens the Redpanda web console at `http://localhost:18080` to inspect raw message payloads and partition offsets. |

---

## Scenario Anatomy & Simulation Mechanics

### 1. The Physical Model and Acoustic Sensing

Acoustic sensors cannot detect range or azimuth from an isolated measurement. Each physical station consists of a weatherized microphone on a pole or rooftop. Stations are synchronized to UTC within microseconds via GNSS PPS (Pulse Per Second) signals.

```
                    Target (Acoustic Emitter)
                              ▲
                             /│\
                            / │ \  Sound propagation
                           /  │  \ (c ≈ 343 m/s)
                          /   │   \
                         ▼    ▼    ▼
                     Station Station Station
                        A       B       C
                     (t_A)   (t_B)   (t_C)
```

When an airborne threat traverses an area, its acoustic wave propagates spherically at the local speed of sound ($c \approx 343\text{ m/s}$). For every detection above ambient noise, a station emits a telemetry packet containing:
- High-precision arrival timestamp ($t_i$).
- Sound Pressure Level (SPL in dB) and Signal-to-Noise Ratio (SNR).
- Fundamental acoustic frequency ($f_0$ in Hz).
- On-board heuristic classification estimate (e.g., piston-engine drone, gas turbine cruise missile, jet decoy).
- Periodic 60-second health heartbeats (battery state, ambient noise floor, GNSS lock status).

At the height of an attack, thousands of stations report detections simultaneously, generating approximately 5,000 raw events per second into Redpanda.

### 2. Stream Processing Architecture & Decoupled Loopbacks

The dataflow uses four cooperating FlexStream streaming jobs:

```
                  ┌────────────────────────┐
                  │   skywatch_detections  │
                  └───────────┬────────────┘
                              │
                              ▼
                  ┌────────────────────────┐
                  │ flexstream-skywatch-   │
                  │ locate (TDoA + Kalman) │
                  └──────┬──────────┬──────┘
                         │          │
        skywatch_tracks  │          │  skywatch_contacts
        (derived stream) │          │  (derived stream)
                         ▼          ▼
            ┌────────────────────────────┐
            │ FlexStream Shard Writers   │  Writes 10-second GFB files
            │ (tracks, contacts, truth)  │  to disk with manifests
            └─────────────┬──────────────┘
                          │
                          ▼
            ┌────────────────────────────┐
            │   FlexDB / Globe Trotter   │
            └────────────────────────────┘
```

1. **`skywatch_locate` (Level 2 Fusion)**: Consumes raw detections from `skywatch_detections`. It groups detections into spatial and temporal clusters. When four or more stations record a shared acoustic wave front, it solves the system of non-linear hyperbolic equations:
   $$\sqrt{(x - x_i)^2 + (y - y_i)^2 + (z - z_i)^2} - \sqrt{(x - x_j)^2 + (y - y_j)^2 + (z - z_j)^2} = c \cdot (t_i - t_j)$$
   Candidate positions initialize a Kalman filter that estimates target velocity, heading, and projected flight path toward defended assets. The tracker outputs two derived loopback streams back to Redpanda: `skywatch_tracks` (kinematic target states) and `skywatch_contacts` (the specific stations observing each target).
2. **Columnar Writers (`tracks`, `contacts`, `truth`)**: Three lightweight FlexStream jobs consume the derived topics and the generator's ground-truth topic (`skywatch_truth`), writing immutable 10-second GFB (Geographic Flex Binary) files to disk. Each file contains columnar Arrow buffers indexed with spatial bounds and epoch timestamps in `.manifest.json`.

---

### 3. Simulation Progression Timeline

The synthetic generator executes a coordinated, multi-wave aerial attack scenario over a 16-minute window:

```
0m               5m              10m              14m             16m
├────────────────┼────────────────┼────────────────┼────────────────┤
 Launch & Ingress    Raid Crescendo   Peak Saturation   Interceptions    All Targets
 Wave crosses border ~120 targets     ~270 targets      & Terminal       Impacted or
 First tracks form   Corridors light  Heavy TDoA load   Impacts          Destroyed
```

- **Minutes 0–5 (Launch & Ingress)**:
  Threat waves launch from multiple staging vectors outside the border. Low-altitude Shahed-136 drones proceed at 180 km/h along river valleys; cruise missiles ingress at high subsonic speeds (800 km/h); high-speed jet decoys fly unguided trajectories to confuse tracking algorithms. As targets cross the perimeter, individual border stations record initial detections. Tracker state progresses from `tentative` to `tracking` within 15–20 seconds.
- **Minutes 5–10 (Raid Crescendo & Peak Load)**:
  Threat vectors converge toward urban centers (Kharkiv, Dnipro, Kyiv, Odesa). Over 270 simultaneous targets operate in the airspace. Sensor activation reaches its peak: in Globe Trotter, concentric acoustic halos illuminate flight corridors. The message broker sustains 5,000 messages per second, while FlexStream executes continuous Kalman state projections and target classification.
- **Minutes 10–14 (Terminal Phase & Interceptions)**:
  Simulated surface-to-air missile batteries and mobile air defense teams engage targets along defended corridors. Threats transition in the ground truth stream from `transit` to `destroyed` (interception) or `terminal` / `impact`. Track counts on the globe and in FlexDB steadily decline.
- **Minutes 14–16 (Quiet State)**:
  All threats have terminated. Airspace telemetry returns to baseline ambient noise and routine 60-second station health heartbeats. To restart the scenario from the beginning, run `make skywatch-down && make skywatch`. To jump directly into the peak raid volume, run `make skywatch SKYWATCH_START_MINUTES=10`.

---

### 4. Verification & Ground Truth Scoring

To prove that the streaming fusion pipeline produces mathematically accurate trajectories from uncoordinated arrival times, `make skywatch-score` benchmarks the live tracker against `skywatch_truth`:

- **Detection Recall**: Percentage of true airborne targets actively tracked by the system (target: $> 95\%$).
- **Localization Error**: Root Mean Square Error (RMSE) between estimated track coordinates and true physical position (target: $< 50\text{ meters}$).
- **Latency to Acquire**: Elapsed simulated seconds from target border crossing to confirmed track state (target: $< 20\text{ seconds}$).
- **Classification Accuracy**: Confusion matrix measuring whether propeller-driven drones, jet cruise missiles, and decoys are accurately distinguished based on acoustic fundamental frequency ($f_0$) and Doppler velocity.
- **Ghost / False Track Rate**: Total number of spurious tracks synthesized from background noise or uncorrelated acoustic reflections.

---

## Operational Troubleshooting

- **Globe Trotter renders few or no targets**: The 16-minute attack wave has concluded. Reset the simulation by running `make skywatch-down && make skywatch`.
- **Globe loads but remains static**: When starting a fresh run, re-run `make skywatch-globe` to synchronize the browser's temporal viewport with the newest file epochs written to disk.
- **`make skywatch-score` reports no data**: The simulation has just started and the initial detections have not yet passed through the 15-second Kalman initialization window. Wait 60 seconds after `make skywatch` and retry.
- **FlexDB fails to return query results**: Ensure queries include a time-filter predicate (e.g., `WHERE _epoch_start >= now() - INTERVAL '5 minutes'`). Files close in 10-second intervals; without a time window, queries scan the entire dataset history.
