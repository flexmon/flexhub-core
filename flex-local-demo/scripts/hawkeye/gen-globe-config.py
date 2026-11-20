#!/usr/bin/env python3
"""Generate the HawkEye Globe Trotter config (ui/site/hawkeye.yaml) — SIMULATION.

Run by `make hawkeye-globe` while HawkEye runs. Writes a git-ignored config:

  basemap     Google satellite imagery when GOOGLE_MAPS_API_KEY is set in .env (the
              key goes only into this generated file), else the Blue Marble texture
              shipped with the demo — fine for a look, useless at street level
  layers      Heat signatures (h3f-streaming over the H3 level-12 grid) and the
              drones (gfb-streaming). As for the hurricane globe, the window is the
              current run: window_start = its first file, ttl = its length (measured
              once the producer has finished; estimated from its progress and
              HAWKEYE_MAX_PRODUCE_BYTES while it runs). The globe opens at the newest
              epoch and follows live; drag back and press play to replay the run, and
              it still opens on the recorded run after the producer has stopped.
  memory      the whole run is scrubbable but only max_files files are held at once
              (the rest load again on demand): HAWKEYE_GLOBE_HEAT_FILES of heat
              (sparse, ≈ 13 MB a file) and HAWKEYE_GLOBE_DRONE_FILES of drones
              (≈ 58 MB a file: 10,000 drones × 60 seconds)
  colours     fixed from the scenario's physics, not from the data so far, so a
              colour means the same thing in every run
  banner      SIMULATION — HawkEye, always on screen

Settings (.env or the environment):
  GOOGLE_MAPS_API_KEY     Google Maps Platform key (Map Tiles API enabled)
  HAWKEYE_GLOBE_HEAT_FILES   1-minute heat files held in the browser (default 10)
  HAWKEYE_GLOBE_DRONE_FILES  1-minute drone files held in the browser (default 4)
"""
import datetime as dt
import json
import math
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT = os.path.join(ROOT, "ui", "site", "hawkeye.yaml")
FLEXOUT = os.path.join(ROOT, "data", "flexout")
KEY = os.environ.get("GOOGLE_MAPS_API_KEY", "").strip()
HEAT_FILES = int(os.environ.get("HAWKEYE_GLOBE_HEAT_FILES", "10"))
DRONE_FILES = int(os.environ.get("HAWKEYE_GLOBE_DRONE_FILES", "4"))
# Carlsbad Village, looking over the coast.
CAMERA = {"center": [33.158, -117.352], "altitude": 4, "tilt": 50, "heading": 330}
# H3F class ids (thermal_triangulate).
CLASSES = {0: "unknown", 1: "person", 2: "vehicle", 3: "train", 4: "fire", 5: "rooftop"}


def fail(msg):
    sys.exit(f"✗ {msg}")


def run_start(dataset):
    """Window start of the current run's first file: the newest stretch of files
    without a gap of more than two file lengths."""
    d = os.path.join(FLEXOUT, dataset)
    mpath = os.path.join(d, f"{dataset}.manifest.json")
    if not os.path.exists(mpath):
        fail(f"no {dataset} manifest in {d} — start HawkEye first (make hawkeye)")
    live = json.load(open(mpath)).get("live") or {}
    step = live.get("shardInterval") or live.get("epochInterval") or 60
    pat = re.compile("^" + re.escape(live["filePattern"]).replace(r"\{window_start\}", r"(\d+)") + "$")
    windows = sorted(int(m.group(1)) for f in os.listdir(d) if (m := pat.match(f)))
    if not windows:
        fail(f"no {dataset} files yet — they land once a minute; try again shortly")
    start = windows[-1]
    for w in reversed(windows[:-1]):
        if start - w > 2 * step:
            break
        start = w
    return start, windows[-1], len(windows)


def parse_bytes(s):
    s = (s or "0").strip()
    mult = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30}.get(s[-1:].upper(), 1)
    return float(s[:-1] if mult > 1 else s) * mult


def producer_run(span_sec):
    """(running?, run length in seconds, how it was determined), as for the hurricane
    globe: measured once the producer has stopped; estimated from its progress and
    HAWKEYE_MAX_PRODUCE_BYTES while it runs."""
    state = subprocess.run(["docker", "inspect", "-f", "{{.State.Status}}", "flex-hawkeye-producer"],
                           capture_output=True, text=True).stdout.strip()
    if state != "running":
        return False, span_sec, "measured: the producer is not running"
    logs = subprocess.run(["docker", "logs", "--tail", "50", "flex-hawkeye-producer"], capture_output=True, text=True)
    text = re.sub(r"\x1b\[[0-9;]*m", "", logs.stdout + logs.stderr)
    found = re.findall(r'telemetry=(\d+) readings=(\d+) truth=(\d+) rate="(\d+)/s".*?mb="([\d.]+)"', text)
    cap = parse_bytes(os.environ.get("HAWKEYE_MAX_PRODUCE_BYTES", "0"))
    if found and cap > 0:
        tel, rd, tr, rate, mb = found[-1]
        records = int(tel) + int(rd) + int(tr)
        per_record = float(mb) * 1e6 / max(records, 1)
        est = cap / per_record / max(int(rate), 1)
        return True, max(est, span_sec), "estimated: HAWKEYE_MAX_PRODUCE_BYTES at the producer's rate (still running)"
    return True, max(span_sec, 2 * 3600), "fallback: two hours (no producer progress yet)"


def y(v):
    return json.dumps(v, ensure_ascii=False)  # JSON scalars and arrays are valid YAML


def main():
    heat_start, heat_last, _ = run_start("hawkeye_heat")
    drones_start, drones_last, _ = run_start("hawkeye_drones")
    start = min(heat_start, drones_start)
    span = max(heat_last, drones_last) + 60 - start
    running, run_sec, run_how = producer_run(span)
    ttl_min = math.ceil(run_sec / 60) + 2  # margin for the last file's write latency
    if not os.path.exists(os.path.join(FLEXOUT, "hawkeye_grid", "heat_grid.manifest.json")):
        fail("the heat layer's grid is missing — make hawkeye-grid (needs HAWKEYE_GT_DIR)")
    iso = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")

    out = []
    w = out.append
    w("# HawkEye Globe Trotter config (SIMULATION) — GENERATED by `make hawkeye-globe`")
    w("# (scripts/hawkeye/gen-globe-config.py). Git-ignored: it may carry the Google Maps key.")
    w(f"#   run start   {iso(start)} (heat {iso(heat_start)}, drones {iso(drones_start)})")
    w(f"#   newest file heat {iso(heat_last)}, drones {iso(drones_last)}")
    w(f"#   run length  {run_sec / 60:.1f} min — {run_how}")
    w("")
    w("basemap:")
    if KEY:
        w("  provider: google")
        w("  style: google-satellite")
        w(f"  googleApiKey: {y(KEY)}")
        w("  geocoderProvider: google")
    else:
        w("  # No GOOGLE_MAPS_API_KEY in .env: Blue Marble, which is too coarse for street")
        w("  # level. Add a Google Maps Platform key (Map Tiles API) and re-run make hawkeye-globe.")
        w("  texture: january")
    w("")
    w("camera:")
    for k, v in CAMERA.items():
        w(f"  {k}: {y(v)}")
    w("")
    w("time:")
    w("  enabled: true")
    w("  autoplay: true")
    w("  speed: 1   # one second of data per second; the time bar's menu speeds up a replay")
    w("")
    w("layers:")
    # Heat: contrast with the ground, °C — people ≈ 10–17 at night (colder than hot
    # asphalt by day: negative), vehicles ≈ 40–60, trains and fires far above.
    w("  - name: Heat signatures")
    w("    type: h3f-streaming")
    w("    url: /shards/hawkeye_heat/hawkeye_heat.manifest.json   # the grid comes from its manifest")
    w(f"    window_start: {heat_start}   # the run's first file ({iso(heat_start)}); opens at the newest")
    w(f"    ttl: {ttl_min}m   # the run's length, plus margin: the whole run is scrubbable")
    w(f"    max_files: {HEAT_FILES}   # files held at once (≈ 13 MB each); the rest load on demand")
    w("    poll_interval: 10s")
    w("    noDataColor: transparent   # cells with no heat this second")
    w("    extrusionScale: 0")
    w("    activeMetric: delta_t_c")
    w("    # The metrics loaded (each is cells × 60 epochs × 4 B per file, ≈ 35 MB), with")
    w("    # a style each; switch between them in the layer panel.")
    w("    metrics:")
    w("      delta_t_c:")
    w("        style:")
    w("          type: ramp")
    w("          attribute: delta_t_c")
    w("          domain: [-20, 100]")
    w("          stops: ['#2f6bff', '#6a3dc8', '#c02d9a', '#f0503a', '#ff9a28', '#ffe050', '#ffffff']")
    w("          opacity: 0.9")
    w("      anomaly:")
    w("        style:")
    w("          type: ramp")
    w("          attribute: anomaly")
    w("          domain: [0, 1]")
    w("          stops: ['#40404080', '#ffd02080', '#ff6020', '#ff0000']")
    w("          opacity: 0.95")
    w("      views:")
    w("        style: { type: ramp, attribute: views, domain: [2, 16], stops: ['#3050a0', '#30c0c0', '#e0f040'], opacity: 0.9 }")
    w("      class_id:")
    w("        style: { type: ramp, attribute: class_id, domain: [0, 5], stops: ['#888888', '#ffe050', '#ff8a30', '#40c0ff', '#ff2020', '#a070ff'], opacity: 0.9 }")
    w("      signatures: {}")
    w("    interaction:")
    w("      hover: true")
    w("      click: false")
    w("      popup:")
    w("        title: Heat signature (H3 cell)")
    w("        fields:")
    w(f"          - {{ name: class_id, label: Class, valueMap: {y({str(k): v for k, v in CLASSES.items()})} }}")
    w("          - { name: delta_t_c, label: Contrast, format: number, decimals: 1, unit: °C }")
    w("          - { name: signatures, label: Signatures, format: integer }")
    w("          - { name: views, label: Drones that saw it, format: integer }")
    w("          - { name: anomaly, label: Anomaly score, format: number, decimals: 2 }")
    w("")
    w("  - name: HawkEye drones")
    w("    type: gfb-streaming")
    w("    url: /shards/hawkeye_drones/hawkeye_drones.manifest.json")
    w(f"    window_start: {drones_start}   # the run's first file ({iso(drones_start)})")
    w(f"    ttl: {ttl_min}m")
    w(f"    max_files: {DRONE_FILES}   # files held at once (≈ 58 MB each: 10,000 drones × 60 s)")
    w("    poll_interval: 10s")
    w("    extrusionScale: 1   # true altitude: 150 m")
    w("    # A 20 m dot at every height (half-size 1.6e-6 globe units, no zoom attenuation).")
    w("    symbol: { type: 3, size: 0.0000016, blend: alpha, zoomAttenuation: { minScale: 1 } }")
    w("    # Link quality: cyan in good contact; red inside the interference area.")
    w("    style:")
    w("      type: ramp")
    w("      attribute: link_quality")
    w("      domain: [0.1, 1]")
    w("      stops: ['#ff2020', '#ffb020', '#20e0ff']")
    w("    interaction:")
    w("      hover: true")
    w("      click: false")
    w("      popup:")
    w("        title: HawkEye drone")
    w("        fields:")
    w("          - { name: drone_id, label: Drone }")
    w("          - { name: status, label: Status }")
    w("          - { name: lane, label: Lane, format: integer }")
    w("          - { name: battery_pct, label: Battery, format: number, decimals: 0, unit: '%' }")
    w("          - { name: link_quality, label: Link quality, format: number, decimals: 2 }")
    w("          - { name: scenario_hour, label: Simulated hour, format: number, decimals: 2 }")
    w("          - { name: sun_elev_deg, label: Sun elevation, format: number, decimals: 0, unit: '°' }")
    w("")
    w("charts:")
    w("  - name: Signatures")
    w("    type: time-series")
    w("    source: Heat signatures")
    w("    attribute: signatures")
    w("    aggregation: sum")
    w("    position: top-right")
    w("    size: [400, 160]")
    w("    style: { title: 'Heat signatures located, per second', yLabel: signatures }")
    w("  - name: Simulated time")
    w("    type: time-series")
    w("    source: HawkEye drones")
    w("    attribute: scenario_hour")
    w("    aggregation: mean")
    w("    position: top-right")
    w("    size: [400, 140]")
    w("    style: { title: 'Simulated time of day (hour)', yLabel: hour }")
    w("")
    w("ui:")
    w("  banner: { text: 'SIMULATION — HawkEye' }")
    w(f"  geocoder: {y(bool(KEY))}")
    w(f"  basemap: {y(bool(KEY))}")

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as fh:
        fh.write("\n".join(out) + "\n")
    os.chmod(OUT, 0o644)
    print(f"✓ generated ui/site/hawkeye.yaml: {'Google satellite' if KEY else 'Blue Marble (no GOOGLE_MAPS_API_KEY)'}, "
          f"the run from {iso(start)} ({span / 60:.0f} min so far), opening at its newest epoch")
    if not running:
        print("• HawkEye isn't running: the globe replays the recorded run (drag back, press play). "
              "For live data: make hawkeye, then make hawkeye-globe again.")


if __name__ == "__main__":
    main()
