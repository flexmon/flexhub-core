#!/usr/bin/env python3
"""Generate the Globe Trotter config (ui/site/globe.yaml) from the data on disk.

Run by `make globe`, after `make demo` has produced data. Nothing in the config
is hand-written; each value comes from the generated dataset:

  layer url, popup fields   the dataset's streaming manifest
  window_start              the first shard file of the run (its window start)
  ttl                       the run's length: measured when the producer has
                            finished; estimated from its throughput and
                            MAX_PRODUCE_BYTES while it is still running
  camera                    the bounding box of every position so far
  altitude exaggeration     the data's extent and its highest altitude, so the
                            highest points stand at ~5% of the extent
  colour / chart domains    min and max of those columns over the run so far

Statistics come from one SQL query to FlexDB, at generation time only; Globe
Trotter itself reads the shard files directly. Which column colours the points
and which get charts is configuration (.env), not data:

  GLOBE_DATASET     dataset directory under data/flexout (default l1_iot)
  GLOBE_COLOR_BY    column for the colour ramp (default wind_speed_ms)
  GLOBE_CHARTS      comma-separated columns to histogram
                    (default wind_speed_ms,sea_level_pressure_hpa)
  GLOBE_TIMESERIES  column for the time-series chart
                    (default sea_level_pressure_hpa)
  GLOBE_TIMESERIES_AGG  how the time-series combines all sensors at each
                    epoch: min | max | mean | sum | count (default min — the
                    lowest pressure any sensor reads, i.e. the eye, so the
                    line traces the storm deepening from Cat 1 → Cat 5)
  GLOBE_POINT_SIZE  point size in globe units (default 0.0012, ~8 km)
  GLOBE_SPEED       replay speed multiplier (default 60 = 1 min/s)
  GLOBE_ALTITUDE_SCALE  altitude exaggeration (default: derived from the data)
  GLOBE_TILT        camera tilt in degrees, 0 = straight down (default 45), so
                    altitude differences are visible
  GOOGLE_MAPS_API_KEY  Google Maps Platform key (Map Tiles API) in .env.local:
                    Google satellite imagery instead of the Blue Marble texture.
                    The key goes only into this git-ignored config.

Re-run `make globe` later in a run to widen the domains and window to the
data generated since.
"""
import datetime as dt
import glob
import json
import math
import os
import re
import subprocess
import sys
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "ui", "site", "globe.yaml")
DATASET = os.environ.get("GLOBE_DATASET", "l1_iot")
COLOR_BY = os.environ.get("GLOBE_COLOR_BY", "wind_speed_ms")
CHARTS = [c.strip() for c in os.environ.get("GLOBE_CHARTS", "wind_speed_ms,sea_level_pressure_hpa").split(",") if c.strip()]
TIMESERIES = os.environ.get("GLOBE_TIMESERIES", "sea_level_pressure_hpa")
TIMESERIES_AGG = os.environ.get("GLOBE_TIMESERIES_AGG", "min")
AGG_WORDS = {"min": "Lowest", "max": "Highest", "mean": "Mean", "sum": "Total", "count": "Count of"}
POINT_SIZE = float(os.environ.get("GLOBE_POINT_SIZE", "0.0012"))
SPEED = int(os.environ.get("GLOBE_SPEED", "60"))
ALT_SCALE = os.environ.get("GLOBE_ALTITUDE_SCALE", "").strip()
TILT = float(os.environ.get("GLOBE_TILT", "45"))
KEY = os.environ.get("GOOGLE_MAPS_API_KEY", "").strip()
FT_PER_KM = 3280.84
FLEXDB = f"http://localhost:{os.environ.get('HOST_FLEXDB_PORT', '18090')}"

# Display units from column-name suffixes (e.g. sea_level_pressure_hpa → hPa).
UNITS = {"hpa": "hPa", "ms": "m/s", "km": "km", "deg": "°", "c": "°C", "pct": "%", "mmh": "mm/h", "ft": "ft"}
INT_TYPES = {"i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "int32", "int64", "uint32", "uint64"}
SKIP_POPUP = {"event_ts"}  # raw epoch seconds; the time bar shows time


def fail(msg):
    sys.exit(f"✗ {msg}")


def parse_bytes(s):
    s = s.strip()
    mult = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30}.get(s[-1:].upper(), 1)
    return float(s[:-1] if mult > 1 else s) * mult


def label_and_unit(name):
    parts = name.split("_")
    unit = UNITS.get(parts[-1]) if len(parts) > 1 else None
    words = parts[:-1] if unit else parts
    return " ".join(words).capitalize(), unit


def flexdb(sql):
    req = urllib.request.Request(f"{FLEXDB}/query", data=json.dumps({"sql": sql, "format": "json"}).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return json.load(r)
    except Exception as e:  # noqa: BLE001 — report any failure the same way
        fail(f"FlexDB query failed at {FLEXDB} ({e}). Is the demo running (make demo)?")


def producer_run_seconds(span_sec):
    """(run length in seconds, how it was determined)."""
    state = subprocess.run(["docker", "inspect", "-f", "{{.State.Status}}", "flex-producer"],
                           capture_output=True, text=True).stdout.strip()
    if state == "exited":
        return span_sec, "measured: the producer has finished"
    logs = subprocess.run(["docker", "logs", "flex-producer"], capture_output=True, text=True)
    lines = re.findall(r'emitted=(\d+) mb="([\d.]+)" rate="(\d+)/s"',
                       re.sub(r"\x1b\[[0-9;]*m", "", logs.stdout + logs.stderr))
    cap = parse_bytes(os.environ.get("MAX_PRODUCE_BYTES", "0") or "0")
    if lines and cap > 0:
        emitted, mb, rate = int(lines[-1][0]), float(lines[-1][1]), int(lines[-1][2])
        bytes_per_record = mb * 1e6 / max(emitted, 1)
        est = cap / bytes_per_record / max(rate, 1)
        return max(est, span_sec), (f"estimated: MAX_PRODUCE_BYTES / ({bytes_per_record:.0f} B/record "
                                    f"× {rate:,} records/s) — the producer is still running")
    minutes = float(os.environ.get("STORM_TRANSIT_MINUTES", "60"))
    return max(minutes * 60, span_sec), "fallback: STORM_TRANSIT_MINUTES (no producer progress found)"


def nice_domain(lo, hi):
    """Round outward to a readable step."""
    if lo is None or hi is None:
        return None
    span = max(hi - lo, 1e-9)
    step = 10 ** math.floor(math.log10(span / 5))
    return [math.floor(lo / step) * step, math.ceil(hi / step) * step]


def yval(v):
    return json.dumps(v, ensure_ascii=False)  # JSON scalars and arrays are valid YAML


def main():
    data_dir = os.path.join(ROOT, "data", "flexout", DATASET)
    manifests = glob.glob(os.path.join(data_dir, "*.manifest.json"))
    if not manifests:
        fail(f"no manifest in {data_dir} — run make demo first")
    manifest_path = manifests[0]
    m = json.load(open(manifest_path))
    live = m.get("live") or {}
    if m.get("format") != "gfb-streaming":
        fail(f"{DATASET} is {m.get('format')}; Globe Trotter's live layer needs gfb-streaming")
    shard_sec = live.get("shardInterval") or live.get("epochInterval")

    # Shard files of the run, by window start (from the manifest's filePattern).
    pat = re.compile("^" + re.escape(live["filePattern"]).replace(r"\{window_start\}", r"(\d+)") + "$")
    windows = sorted(int(mt.group(1)) for f in os.listdir(data_dir) if (mt := pat.match(f)))
    if not windows:
        fail(f"no shard files in {data_dir} yet — wait for the first minute of data")
    first, last = windows[0], windows[-1]
    span_sec = last + shard_sec - first
    run_sec, run_how = producer_run_seconds(span_sec)
    ttl_min = math.ceil(run_sec / 60) + 2  # margin for the last file's write latency

    columns = {c["name"]: c for c in m.get("columns", [])}
    for col in [COLOR_BY, *CHARTS, TIMESERIES]:
        if col not in columns:
            fail(f"column {col!r} is not in {DATASET} (columns: {', '.join(columns)})")

    # Statistics over every report so far. A GFB file has a row per entity per
    # epoch; a missing report leaves string columns NULL (and numerics 0), so
    # filter on a temporal string column to read reports only.
    report_col = next((n for n, c in columns.items() if c.get("temporal") and str(c.get("type", "")).startswith("enum")), None)
    stat_cols = list(dict.fromkeys([COLOR_BY, *CHARTS, TIMESERIES]))
    has_alt = bool(m.get("hasAltitude"))
    sel = ["MIN(CAST(latitude AS DOUBLE))", "MAX(CAST(latitude AS DOUBLE))",
           "MIN(CAST(longitude AS DOUBLE))", "MAX(CAST(longitude AS DOUBLE))",
           "MAX(CAST(altitude AS DOUBLE))" if has_alt else "0"]
    sel += [f"MIN({c}), MAX({c})" for c in stat_cols]
    start_ts = dt.datetime.fromtimestamp(first, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    where = f"_epoch_start >= TIMESTAMP '{start_ts}'" + (f" AND {report_col} IS NOT NULL" if report_col else "")
    row = flexdb(f"SELECT {', '.join(sel)} FROM {DATASET} WHERE {where}")["rows"][0]
    lat0, lat1, lng0, lng1, max_alt_ft = row[:5]
    stats = {c: (row[5 + 2 * i], row[6 + 2 * i]) for i, c in enumerate(stat_cols)}

    # Camera over the bounding box; altitude from its diagonal.
    lat_c, lng_c = (lat0 + lat1) / 2, (lng0 + lng1) / 2
    diag_km = math.hypot((lat1 - lat0) * 111.32, (lng1 - lng0) * 111.32 * math.cos(math.radians(lat_c)))
    altitude = int(min(15000, max(2500, diag_km * 1.3)))

    # Altitude exaggeration: at true scale (1×) 20,000 ft is ~6 km — invisible
    # beside an extent of thousands of km. Scale so the highest point stands at
    # ~5% of the extent.
    if ALT_SCALE:
        alt_scale, alt_how = float(ALT_SCALE), "GLOBE_ALTITUDE_SCALE"
    elif has_alt and max_alt_ft and max_alt_ft > 0:
        alt_scale = max(1, round(0.05 * diag_km / (max_alt_ft / FT_PER_KM)))
        alt_how = f"highest point {max_alt_ft:,.0f} ft → {max_alt_ft / FT_PER_KM * alt_scale:,.0f} km, ~5% of the {diag_km:,.0f} km extent"
    else:
        alt_scale, alt_how = None, None

    url = f"/shards/{DATASET}/{os.path.basename(manifest_path)}"
    iso = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat().replace("+00:00", "Z")
    c_domain = nice_domain(*stats[COLOR_BY])
    c_label, c_unit = label_and_unit(COLOR_BY)

    def field(name, col_type):
        label, unit = label_and_unit(name)
        f = {"name": name, "label": label}
        if str(col_type) in INT_TYPES:
            f["format"] = "integer"
        elif not str(col_type).startswith("enum"):
            f.update(format="number", decimals=1)
        if unit:
            f["unit"] = unit
        return f

    static_fields = [{"name": m["entityKey"]["name"]}] if m.get("entityKey") else []
    static_fields += [field(n, c["type"]) for n, c in columns.items() if not c.get("temporal") and n not in SKIP_POPUP]
    if m.get("hasAltitude"):
        static_fields.append({"name": "altitude", "label": "Altitude", "format": "integer", "unit": "ft"})
    temporal_fields = [field(n, c["type"]) for n, c in columns.items() if c.get("temporal") and n not in SKIP_POPUP]

    out = []
    w = out.append
    w("# Globe Trotter config — GENERATED by `make globe` (scripts/gen-globe-config.py)")
    w(f"# from data/flexout/{DATASET} at {iso(int(dt.datetime.now(dt.timezone.utc).timestamp()))}. Do not edit;")
    w("# re-run `make globe` to regenerate from the data produced since. Git-ignored: it may")
    w("# carry the Google Maps key.")
    w("#")
    w(f"#   data start   {iso(first)}  (first file: {live['filePattern'].replace('{window_start}', str(first))})")
    w(f"#   files so far {len(windows)} × {shard_sec}s, newest {iso(last)}")
    w(f"#   run length   {run_sec / 60:.1f} min — {run_how}")
    w(f"#   bbox         lat {lat0:.2f}..{lat1:.2f}, lng {lng0:.2f}..{lng1:.2f}")
    if alt_scale:
        w(f"#   altitude     ×{alt_scale:g}: {alt_how}")
    for c in stat_cols:
        w(f"#   {c:<12} {stats[c][0]:.2f}..{stats[c][1]:.2f}")
    w("")
    w("basemap:")
    if KEY:
        w("  provider: google")
        w("  style: google-satellite")
        w(f"  googleApiKey: {yval(KEY)}")
        w("  geocoderProvider: google")
    else:
        w("  # No GOOGLE_MAPS_API_KEY in .env.local: the Blue Marble image shipped in")
        w("  # ui/site/textures/. Add a Google Maps Platform key (Map Tiles API) for imagery.")
        w("  texture: january")
    w("")
    w("camera:")
    w(f"  center: {yval([round(lat_c, 2), round(lng_c, 2)])}   # [lat, lon] of the data's bounding box")
    w(f"  altitude: {altitude}   # km, from the bounding box diagonal")
    w(f"  tilt: {TILT:g}   # degrees from straight down, so altitude differences show")
    w("  heading: 0")
    w("")
    w("time:")
    w("  enabled: true")
    w("  autoplay: true")
    w(f"  speed: {SPEED}   # replay speed: {SPEED}x ({SPEED / 60:g} min of data per second)")
    w("")
    w("layers:")
    w(f"  - name: {yval(DATASET)}")
    w("    type: gfb-streaming")
    w(f"    url: {url}   # the shard files, served as static files")
    w(f"    window_start: {first}   # first file: {iso(first)}; the window grows from here, live")
    w(f"    ttl: {ttl_min}m   # the run's length, plus margin")
    w("    poll_interval: 10s")
    w("    # Alpha blending draws each point in its own ramp colour; additive (the")
    w("    # default) sums overlapping points, and a dense swarm saturates to white.")
    w(f"    symbol: {{ type: 3, size: {POINT_SIZE}, blend: alpha }}   # plain circle (no heading data)")
    if alt_scale:
        w(f"    extrusionScale: {alt_scale:g}   # altitude exaggeration (1 = true scale)")
    w("    style:")
    w("      type: ramp")
    w(f"      attribute: {COLOR_BY}")
    w(f"      domain: {yval(c_domain)}   # {COLOR_BY} min..max so far")
    w("      stops: ['#0D1A80', '#0D73BF', '#1ABF59', '#D9D91A', '#F28C19', '#F23319', '#B000B0']")
    w("    interaction:")
    w("      hover: true    # the hover popup shows every field and updates live")
    w("      click: false   # one popup is enough")
    w("      popup:")
    w(f"        title: {yval(DATASET)}")
    w("        layout: grid")
    w("        groups:")
    w("          - label: Identity")
    w("            fields:")
    for f in static_fields:
        w(f"              - {yval(f)}")
    w("          - label: Measured")
    w("            fields:")
    for f in temporal_fields:
        w(f"              - {yval(f)}")
    w("")
    w("charts:")
    # All charts stack in the top-right column (bottom-right is where Globe
    # Trotter's chart toggle and compass sit). The title bar shows style.title;
    # `name` is only the chart's id.
    for c in CHARTS:
        label, unit = label_and_unit(c)
        title = f"{label} ({unit})" if unit else label
        w(f"  - name: {yval(label)}")
        w("    type: histogram")
        w(f"    source: {yval(DATASET)}")
        w(f"    attribute: {c}")
        w("    position: top-right")
        w("    size: [400, 180]")
        w(f"    style: {{ title: {yval(title + ' — now')}, domain: {yval(nice_domain(*stats[c]))}, binCount: 32, yScale: log, xLabel: {yval(unit or label)} }}")
    # One line: all sensors combined per epoch (TIMESERIES_AGG) over the whole
    # run; the y axis fits the data.
    ts_label, ts_unit = label_and_unit(TIMESERIES)
    ts_title = f"{AGG_WORDS.get(TIMESERIES_AGG, TIMESERIES_AGG)} {ts_label.lower()}" + (f" ({ts_unit})" if ts_unit else "")
    w(f"  - name: {yval(ts_label + ' over time')}")
    w("    type: time-series")
    w(f"    source: {yval(DATASET)}")
    w(f"    attribute: {TIMESERIES}")
    w("    position: top-right")
    w("    size: [400, 160]")
    w(f"    aggregation: {TIMESERIES_AGG}")
    w(f"    style: {{ title: {yval(ts_title + ' — over time')}, yLabel: {yval(ts_unit or ts_label)} }}")
    w("")
    w("ui:")
    w(f"  geocoder: {yval(bool(KEY))}")
    w(f"  basemap: {yval(bool(KEY))}")

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as fh:
        fh.write("\n".join(out) + "\n")
    print(f"✓ generated ui/site/globe.yaml from {DATASET}: data start {iso(first)}, "
          f"{len(windows)} files so far, window up to {ttl_min} min ({run_how.split(':')[0]}), "
          f"{COLOR_BY} {c_domain[0]}..{c_domain[1]}{' ' + c_unit if c_unit else ''}")


if __name__ == "__main__":
    main()
