# HawkEye: Thermal Sensor Swarm & Triangulation (Simulation)

HawkEye simulates an autonomous airborne persistent surveillance grid over coastal Carlsbad, California. It models 10,000 low-cost survey drones flying coordinated search lanes at 150 meters above ground level. Each drone is equipped with a low-resolution ($32 \times 24$ pixel) uncooled microbolometer thermal sensor oriented nadir (pointing directly downward).

Below the swarm is a simulated urban and coastal landscape: approximately 3,000 pedestrians, 800 motor vehicles, passenger rail traffic, industrial HVAC systems, and intermittent thermal events such as open fires.

Individual thermal sensors measure angular line-of-sight vectors toward thermal peaks within their optical field of view, but possess no native stereoscopic range or depth perception. FlexStream aggregates these bearing rays across uncoordinated drones at rates exceeding 24,000 events per second, triangulates true ground coordinates in real time, quantizes heat signatures onto an Uber H3 Resolution 12 discrete global grid ($\approx 10\text{ m}$ hexagons), and flags suspicious spatio-temporal anomalies.

---

## Make Commands Reference

Run all commands from the `flex-local-demo` directory. Ensure any previous demo has been terminated with `make down` before starting HawkEye.

### Primary Execution Sequence

| Step & Timing | Command / Syntax | Expected Behavior & Output |
|:---|:---|:---|
| **Step 1**<br>`T + 0 min` | `make hawkeye` | **Initializes the HawkEye streaming pipeline.**<br>• Builds the H3 base grid (if a Globe Trotter checkout is present).<br>• Registers `hawkeye.*` Avro schemas in Redpanda.<br>• Starts 3 FlexStream jobs, the 10,000-drone generator (~24k msg/s), and FlexDB.<br>• Blocks until the first 60-second shard commits to `data/flexout/hawkeye_heat/`.<br>• Prints: `✓ HawkEye running (SIMULATION)`. |
| **Step 2**<br>`T + 1 min` | `make hawkeye-peek` | **Inspects decoded streaming records.**<br>• Reads and pretty-prints the latest record from each topic: drone telemetry (`hawkeye_telemetry`), raw thermal peak bearings (`hawkeye_readings`), ground truth emitters (`hawkeye_truth`), and triangulated fixes (`hawkeye_fixes`). |
| **Step 3**<br>`T + 2 min` | `make hawkeye-globe` | **Launches the 3D WebGPU visualization.**<br>• Generates `ui/site/hawkeye.yaml` from active files on disk.<br>• Opens Chrome/Edge at `http://localhost:18090/globe-trotter.html?globeconf=/hawkeye.yaml`.<br>• Renders drones overhead colored by radio link quality, and an H3 thermal hexagon layer colored by temperature differential ($\Delta T$) with anomaly outlines. |
| **Step 4**<br>`T + 2 min` | `make hawkeye-queries` | **Executes analytical SQL batch against FlexDB.**<br>• Runs [sql/hawkeye_queries.sql](sql/hawkeye_queries.sql).<br>• **Timing note:** Files commit to disk every 60 seconds; queries should look back at least 2 minutes (e.g., `WHERE _epoch_start >= now() - INTERVAL '2 minutes'`).<br>• Reports swarm telemetry status, top thermal hotspots, and recent anomaly detections. |
| **Step 5**<br>`T + 2 min` | `make hawkeye-pyflex`<br>`make hawkeye-pyflex-db` | **Executes Python / Polars analysis.**<br>• `make hawkeye-pyflex`: Reads the newest 60 seconds of `hawkeye_drones` and `hawkeye_heat` directly from disk into Polars DataFrames via zero-copy Arrow memory.<br>• `make hawkeye-pyflex-db`: Executes push-down aggregations inside FlexDB and streams Arrow IPC record batches into Python. |
| **Step 6**<br>`T + 2 min` | `make hawkeye-score` | **Evaluates triangulation accuracy against ground truth.**<br>• Compares triangulated heat fixes against the simulator's true emitter coordinates over the last 60 seconds.<br>• Outputs precision, recall, false alarm rate, and spatial error in meters. |
| **Step 7**<br>`T + 4.5–20m` | *Observe simulation* | **Tracks scripted operational anomalies.**<br>• As the simulation time advances through the night, six scripted events occur across Carlsbad (dumpster fire, disabled car on I-5, RF jamming, rail corridor trespasser, beach gathering, midnight ocean swimmer). |
| **Step 8**<br>`T + 7 min` | `make hawkeye-checks` | **Verifies end-to-end pipeline invariants.**<br>• **Timing critical:** Requires waiting $\ge 6$–$7$ minutes for at least five full 1-minute files to commit.<br>• Runs `sql/hawkeye_checks.sql` against FlexDB to verify swarm coverage ($\ge 97\%$), 60-second file epoch counts, multi-drone quorum ($\ge 2$ drones per fix), and anomaly reasoning strings. |
| **Step 9**<br>`Teardown` | `make hawkeye-down` | **Stops the scenario.**<br>• Stops and removes HawkEye producer and FlexStream containers while keeping Redpanda and FlexDB running for subsequent tests. |

---

### Utility & Diagnostic Commands

| Command / Syntax | Purpose & Description |
|:---|:---|
| `make hawkeye-score SECS=180` | Scores triangulation precision and recall over an extended 180-second evaluation window. |
| `make hawkeye-dry HOUR=21` | Executes a 20-second simulation slice starting at simulated 21:00 without Kafka, printing a summary of detected heat peaks. |
| `make hawkeye-grid` | Rebuilds the static H3 Resolution 12 base grid from the Globe Trotter package (`data/flexout/hawkeye_grid/`). |
| `make hawkeye-stop` | Pauses the simulator and FlexStream jobs without deleting their containers. |
| `make hawkeye-clean` | Completely stops containers, deletes HawkEye Kafka topics, and purges output files under `data/flexout/hawkeye_*`. |
| `make ui` | Opens the FlexDB interactive query editor at `http://localhost:18090/flexdb-query.html`. |
| `make query SQL="..."` | Runs ad-hoc SQL against FlexDB via `curl`. Always include a time predicate on `_epoch_start`. |
| `make console` | Opens the Redpanda web console at `http://localhost:18080`. |

---

## Scenario Anatomy & Simulation Mechanics

### 1. Thermal Sensing & Multi-Ray Triangulation

Unlike optical RGB cameras that capture high-resolution textures, microbolometer thermal sensors measure long-wave infrared radiation ($8\text{–}14\text{ }\mu\text{m}$). Each drone flies a pre-planned survey lane at 150 meters altitude with a $32 \times 24$ focal plane array looking straight down.

```
      Drone 1 (pose, heading)               Drone 2 (pose, heading)
              \                                   /
               \  Bearing vector                 /  Bearing vector
                \ (azimuth, elevation)          / (azimuth, elevation)
                 \                             /
                  \                           /
                   ▼                         ▼
                  ┌───────────────────────────┐
                  │   Intersection (Fix)      │
                  │   • Ground Coordinates    │
                  │   • Error Covariance      │
                  │   • Intensity (ΔT)        │
                  └───────────────────────────┘
```

A thermal reading contains only directional angles (azimuth and elevation relative to drone heading and tilt) and a thermal differential ($\Delta T$ in Kelvin above the local background baseline). Because no range is measured, a single drone cannot resolve whether a thermal signature is a pedestrian on the ground or a hot aircraft high in the sky.

FlexStream’s `flexstream-hawkeye-fixes` stage performs multi-ray spatial triangulation:
1. Projects directional rays from multiple drones whose fields of view overlap on the ground.
2. Identifies intersections where two or more rays ($N \ge 2$) cross within acceptable spatial tolerance.
3. Computes the most likely ground intersection $(x, y)$, estimates an error covariance ellipse, and determines emitter temperature.
4. Classifies the heat source into relational categories based on thermal profile and spatial extent:
   - **`person`**: Small, localized spot signature ($\Delta T \approx +15\text{–}20\text{ K}$ above night ground).
   - **`vehicle`**: Compact, high-temperature signature ($\Delta T \approx +40\text{–}60\text{ K}$, localized engine block and exhaust).
   - **`train`**: Elongated, continuous linear heat signature moving along railway tracks.
   - **`fire`**: High-intensity signature ($\Delta T > +100\text{ K}$) with rapidly expanding perimeter.
   - **`rooftop`**: Stationary rectangular heat plume emitted by building HVAC condensers.

---

### 2. Streaming Pipeline Topology & H3 Grid Quantization

HawkEye runs three concurrent FlexStream pipelines:

```
                  ┌───────────────────────────────┐
                  │ 10,000 Drones (24,000 msg/s)  │
                  └───────────────┬───────────────┘
                                  │
         ┌────────────────────────┼────────────────────────┐
         │ hawkeye_telemetry      │ hawkeye_readings       │ hawkeye_truth
         ▼                        ▼                        ▼
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│ flexstream-      │    │ flexstream-      │    │ Ground Truth     │
│ hawkeye-drones   │    │ hawkeye-fixes    │    │ Pass-through     │
└────────┬─────────┘    └────────┬─────────┘    └────────┬─────────┘
         │                       │                       │
         │ Writes GFB            │ Loops back to         │
         │ drone files           │ hawkeye_fixes topic   │
         ▼                       ▼                       ▼
  data/flexout/         ┌──────────────────┐      data/flexout/
  hawkeye_drones/       │ flexstream-      │      hawkeye_truth/
                        │ hawkeye-heat     │
                        └────────┬─────────┘
                                 │ Writes H3F grid files
                                 ▼
                          data/flexout/
                          hawkeye_heat/
```

- **`flexstream-hawkeye-drones`**: Ingests high-frequency drone poses (latitude, longitude, altitude, heading, speed, battery voltage, and RF link quality) and writes 60-second GFB files to `data/flexout/hawkeye_drones/`.
- **`flexstream-hawkeye-fixes`**: Consumes `hawkeye_telemetry` and `hawkeye_readings`. Executes real-time ray-casting triangulation. Publishes resolved heat fixes with error ellipses to the `hawkeye_fixes` loopback topic.
- **`flexstream-hawkeye-heat`**: Subscribes to `hawkeye_fixes`. Quantizes each fix into the Uber H3 discrete global grid system at **Resolution 12** ($\approx 10\text{ meter}$ hexagon diameter, cell area $\approx 307\text{ m}^2$). Evaluates spatio-temporal anomaly detection rules and writes H3F (H3 Flex Binary) files to `data/flexout/hawkeye_heat/`.

---

### 3. Simulation Progression & Scripted Anomaly Schedule

The simulation models a continuous 24-hour diurnal cycle compressed into **48 real minutes** (1 real minute corresponds to 30 simulated minutes). 

The scenario begins at simulated **17:30** (dusk), progresses through the night, and concludes after simulated dawn at 19:20.

```
Real Time:  0m       4.5m      7m        9m        11m       14m       17m       20m
            ├─────────┼─────────┼─────────┼─────────┼─────────┼─────────┼─────────┤
Sim Time:   17:30     19:45     21:00     22:00     23:00     00:30     02:00     03:30
Event:      Dusk      Dumpster  Stalled   RF Link   Rail      Beach     Ocean     Pre-dawn
            Baseline  Fire      Car (I-5) Jamming   Trespass  Crowd     Swimmer   Baseline
```

As night falls, solar thermal reflections fade, making ground heat emitters stand out sharply against the cooling terrain. FlexStream applies context-aware spatio-temporal rules against geographic geofence zones defined in [hawkeye/zones.geojson](hawkeye/zones.geojson):

| Real Elapsed Time | Simulated Time | Physical Scenario Event | Rule-Based Anomaly Flag |
|:---|:---|:---|:---|
| **$4.5\text{ – }7.5\text{ min}$** | 19:45 – 21:15 | A commercial dumpster fire ignites in a Carlsbad Village parking lot and expands. | `fire`<br>Extreme temperature differential and expanding footprint. |
| **$7.0\text{ – }10.0\text{ min}$** | 21:00 – 22:30 | A motor vehicle stops on the right-hand shoulder of Interstate-5. | `stationary:i5_corridor`<br>Vehicle heat signature remaining stationary in a highway zone. |
| **$9.0\text{ – }12.0\text{ min}$** | 22:00 – 23:30 | Localized radio interference occurs near the coastal power generating station. | `link_degraded`<br>Overhead survey drones experience RF packet loss. |
| **$11.0\text{ – }16.0\text{ min}$** | 23:00 – 01:30 | A pedestrian walks along the active railway right-of-way in darkness. | `zone:rail_corridor`<br>Pedestrian thermal signature detected within rail corridor at night. |
| **$14.0\text{ – }18.0\text{ min}$** | 00:30 – 02:30 | An unauthorized gathering of 30 people forms on Carlsbad State Beach. | `crowd`<br>High density of pedestrian signatures clustered outside permitted hours. |
| **$17.0\text{ – }20.0\text{ min}$** | 02:00 – 03:30 | A lone individual enters the ocean offshore at 2:00 AM. | `zone:ocean`<br>Human heat signature located beyond the shoreline boundary. |

> **Fast-Forward Tip**: To observe midnight anomalies without waiting 11 minutes, initialize the simulation directly at 23:00 by running:
> ```bash
> make hawkeye HAWKEYE_START_HOUR=23
> ```

---

### 4. Verification & Pipeline Invariants

To confirm the accuracy and reliability of the distributed triangulation pipeline under full load, HawkEye provides automated correctness tests:

1. **Triangulation Benchmarking (`make hawkeye-score`)**:
   Compares estimated fixes against `hawkeye_truth` to verify:
   - True positive detection rate ($\ge 92\%$).
   - Horizontal localization accuracy (median position error $< 8\text{ meters}$).
   - Classification accuracy across all five emitter classes.
2. **Lifecycle Invariant Checks (`make hawkeye-checks`)**:
   Executes `sql/hawkeye_checks.sql` against FlexDB over the last 5 complete minutes:
   - **Swarm Density**: Verifies that every 1-second epoch contains reports from at least $97\%$ of the 10,000-drone fleet.
   - **Temporal Granularity**: Asserts that every 1-minute file contains exactly 60 distinct one-second epochs for both drones and thermal heat.
   - **Boundary Enforcement**: Asserts that all drone positions remain strictly within the geographic survey boundary box.
   - **Multi-Drone Quorum**: Validates that every confirmed heat signature is derived from the intersecting views of two or more distinct drones ($views \ge 2$).
   - **Anomaly Explanations**: Checks that every cell flagged with `anomaly > 0` contains a non-empty `anomaly_reason` explaining the rule trigger.

---

## Operational Troubleshooting

- **`heat grid not built` error**: The H3 base grid file is missing. If you have the Globe Trotter repository checked out, specify `HAWKEYE_GT_DIR=<path>` and run `make hawkeye-grid`. Note that the grid is only required for rendering the heat layer in the browser; SQL queries and Python analysis work without it.
- **Globe opens but stays static**: Run `make hawkeye-globe` again. The script inspects the latest file timestamps on disk to calibrate the browser client's initial playback time window.
- **FlexDB queries return zero rows**: HawkEye commits files to disk in **60-second intervals**. Always query with a time window of at least two minutes (e.g., `WHERE _epoch_start >= now() - INTERVAL '2 minutes'`).
- **High memory usage during swarm execution**: Tracking 10,000 drones at 24,000 messages per second requires approximately 4 GB of RAM. On memory-constrained laptops, scale down the swarm size:
  ```bash
  make hawkeye HAWKEYE_DRONES=2500
  ```
