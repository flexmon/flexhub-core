#!/usr/bin/env python3
"""Skywatch situation and performance report (SIMULATION).

    make skywatch-score            # the last SECS=60 real seconds (10 simulated minutes)
    python3 scripts/skywatch/score.py --seconds 120
    python3 scripts/skywatch/score.py --json      # the figures, for scripts and notebooks

Reads the last N seconds of skywatch.tracks and skywatch.contacts (the
skywatch_locate job) and skywatch.truth.threats (the simulator) from Redpanda and
reports, for a first-time reader:

  AIR PICTURE NOW   threats in the air, over the network, located (by class), and the
                    sensors hearing them
  ALERTS            cruise missiles located; drones and missiles near defended cities
                    (the four most urgent: distance, time to arrive at their speed);
                    threats located for the first time; threats shot down (were they
                    being tracked?); threats over the network not located
  HOW WELL IT WORKS detection, accuracy, speed, reliability and class against the
                    demo's targets (✓ / ✗), scored against the simulator's truth

Standard library only; runs rpk inside the Redpanda container (via the HawkEye
scorer's decoder).
"""
import argparse
import gzip
import importlib.util
import json
import math
import os
import statistics
import subprocess
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DEMO = os.path.dirname(os.path.dirname(HERE))
_spec = importlib.util.spec_from_file_location("hawkeye_score", os.path.join(DEMO, "scripts", "hawkeye", "score.py"))
hk = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(hk)
R = 6_371_008.8
NEAR_CITY_KM = 20.0   # alert radius round a defended city
LOCATED_M = 1500.0    # a threat is "located" with a confirmed track this close
FALSE_M = 3000.0      # a track with no threat this close is false
CLASS_NAMES = {"drone": "drones", "decoy": "decoys", "missile": "cruise missiles"}


def ground(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * R * math.asin(min(1.0, math.sqrt(h)))


def consume_timed(topic, seconds, registry):
    """(Kafka timestamp ms, record) for the last `seconds` on `topic`."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "consume", topic,
         "-o", f"@-{seconds}s:end", "-f", "%d %v{hex}\\n"],
        cwd=DEMO, capture_output=True, check=True,
    ).stdout.decode()
    recs = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 2:
            recs.append((int(parts[0]), registry.decode(bytes.fromhex(parts[1]))))
    return recs


def load_world():
    world = json.loads(gzip.open(os.path.join(DEMO, "skywatch", "world.json.gz")).read())
    rings = world["boundary"]

    def inside(lat, lon):
        ins = False
        for r in rings:
            n = len(r)
            for i in range(n):
                (x1, y1), (x2, y2) = r[i], r[(i + 1) % n]
                if (y1 > lat) != (y2 > lat) and lon < x1 + (lat - y1) * (x2 - x1) / (y2 - y1):
                    ins = not ins
        return ins
    cities = [(t["name"], t["lat"], t["lon"]) for t in world["targets"]]
    return inside, cities, len(world["sensors"]["id"])


def pct(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, int(round((len(v) - 1) * q)))] if v else None


def fmt_m(m):
    return "—" if m is None else (f"{m / 1000:.1f} km" if m >= 1000 else f"{m:.0f} m")


def fmt_clock(sec):
    m = int(sec // 60)
    return f"{m // 60}:{m % 60:02d}"


def by_nearest_city(points, cities):
    """'Kharkiv (4), Dnipro (2)' — where a set of positions are, by nearest city."""
    c = Counter(min(cities, key=lambda k: ground(la, lo, k[1], k[2]))[0] for la, lo in points)
    return ", ".join(f"{name} ({n})" for name, n in c.most_common(3))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--json", action="store_true", help="print the figures as JSON")
    a = ap.parse_args()

    registry = hk.Registry(f"http://localhost:{hk.env('HOST_SR_PORT', '18081')}")
    try:
        tracks = consume_timed(hk.env("SKYWATCH_TOPIC_TRACKS", "skywatch.tracks"), a.seconds, registry)
        truth = hk.consume(hk.env("SKYWATCH_TOPIC_TRUTH", "skywatch.truth.threats"), a.seconds + 90, registry)
        contacts = hk.consume(hk.env("SKYWATCH_TOPIC_CONTACTS", "skywatch.contacts"), 5, registry)
    except subprocess.CalledProcessError:
        sys.exit("✗ cannot read the skywatch topics — is Skywatch running? (make skywatch)")
    if not tracks:
        sys.exit("✗ no tracks in the window — is the skywatch_locate job running? (make skywatch)")
    compression = float(hk.env("SKYWATCH_COMPRESSION", "10"))
    wave_s = float(hk.env("SKYWATCH_WAVE_HOURS", "4")) * 3600
    inside, cities, n_sensors = load_world()

    # ── truth per threat, by simulated time ──
    by_threat = defaultdict(list)
    for t in truth:
        by_threat[t["threat_id"]].append(t)
    for v in by_threat.values():
        v.sort(key=lambda t: t["sim_ts"])

    def at(v, ts):
        """(lat, lon, record) of a flying threat at simulated time ts, or None."""
        lo, hi = 0, len(v)
        while lo < hi:
            mid = (lo + hi) // 2
            if v[mid]["sim_ts"] < ts:
                lo = mid + 1
            else:
                hi = mid
        if lo == 0 or lo >= len(v) or v[lo]["sim_ts"] - v[lo - 1]["sim_ts"] > 15:
            return None
        p, q = v[lo - 1], v[lo]
        if p["phase"] in ("destroyed", "impact"):
            return None
        f = (ts - p["sim_ts"]) / max(q["sim_ts"] - p["sim_ts"], 1e-9)
        return p["lat"] + (q["lat"] - p["lat"]) * f, p["lon"] + (q["lon"] - p["lon"]) * f, p

    def nearest_threat(lat, lon, ts):
        best = None
        for v in by_threat.values():
            p = at(v, ts)
            if p:
                d = ground(lat, lon, p[0], p[1])
                if best is None or d < best[0]:
                    best = (d, p[2])
        return best

    # ── tracks by slot ──
    by_slot = defaultdict(list)
    lag = []
    for ms, r in tracks:
        by_slot[r["event_ts"]].append(r)
        lag.append(ms / 1000.0 - (r["event_ts"] + 1))
    slots = sorted(by_slot)
    t_first = by_slot[slots[0]][0]["sim_ts"]
    now_rows = [r for r in by_slot[slots[-1]] if r["state"] != "dropped"]
    t_now = by_slot[slots[-1]][0]["sim_ts"]
    confirmed_now = [r for r in now_rows if r["state"] in ("tracking", "coasting")]

    # ── air picture now ──
    flying = [(v, p) for v in by_threat.values() if (p := at(v, t_now))]
    over = [(v, p) for v, p in flying if inside(p[0], p[1])]
    located_by_class = Counter(r["class"] for r in confirmed_now)
    newest_contacts = max((c["event_ts"] for c in contacts), default=None)
    hearing = len({c["sensor_id"] for c in contacts if c["event_ts"] == newest_contacts and c["track_hue"] > 0})
    waves = [p[2].get("wave", 0) for _, p in flying]
    wave = Counter(waves).most_common(1)[0][0] if waves else 0
    wave_clock = t_now - wave * wave_s

    # ── alerts ──
    alerts = []  # (rank, text)
    for name, clat, clon in cities:
        near = []
        for r in confirmed_now:
            d = ground(r["lat"], r["lon"], clat, clon)
            if d <= NEAR_CITY_KM * 1000:
                near.append((d, r))
        if near:
            near.sort(key=lambda x: x[0])
            d, r = near[0]
            kinds = Counter(CLASS_NAMES.get(x[1]["class"], x[1]["class"]) for x in near)
            what = " + ".join(f"{n} {k if n > 1 else k.rstrip('s')}" for k, n in kinds.most_common())
            eta = d / 1000 / max(r["speed_kmh"], 1) * 60
            rank = 0 if any(x[1]["class"] == "missile" for x in near) else 1
            alerts.append((rank, d, f"! {what} within {NEAR_CITY_KM:.0f} km of {name} — nearest {d / 1000:.0f} km, ≈ {eta:.0f} min away"))
    missiles = [r for r in confirmed_now if r["class"] == "missile"]
    if missiles:
        where = by_nearest_city([(r["lat"], r["lon"]) for r in missiles], cities)
        alerts.append((0, 0, f"! {len(missiles)} cruise missile{'s' * (len(missiles) > 1)} located — near {where}"))
    # Threats located for the first time in this window (not already in its first
    # 10 s), and threats shot down over the network — were they being tracked?
    def located_at(v, ts, rows):
        p = at(v, ts)
        return p and any(ground(r["lat"], r["lon"], p[0], p[1]) < LOCATED_M for r in rows)
    confirmed_by_slot = {s_: [r for r in by_slot[s_] if r["state"] in ("tracking", "coasting")] for s_ in slots}
    new_pts = []
    for v in by_threat.values():
        first = next((s_ for s_ in slots if located_at(v, by_slot[s_][0]["sim_ts"], confirmed_by_slot[s_])), None)
        if first is not None and first > slots[0] + 10 and (p := at(v, by_slot[first][0]["sim_ts"])):
            new_pts.append((p[0], p[1]))
    if new_pts:
        alerts.append((2, 0, f"▲ {len(new_pts)} threats located for the first time — near {by_nearest_city(new_pts, cities)}"))
    shot, tracked_when_shot = [], 0
    for v in by_threat.values():
        end = next((t for t in v if t["phase"] == "destroyed"), None)
        if not end or not (t_first <= end["sim_ts"] <= t_now) or not inside(end["lat"], end["lon"]):
            continue
        shot.append((end["lat"], end["lon"]))
        s_ = max((x for x in slots if by_slot[x][0]["sim_ts"] <= end["sim_ts"] - 5), default=None)
        if s_ is not None and located_at(v, by_slot[s_][0]["sim_ts"], confirmed_by_slot[s_]):
            tracked_when_shot += 1
    if shot:
        alerts.append((3, 0, f"· {len(shot)} threats shot down over the network — {tracked_when_shot} were being tracked "
                             f"(near {by_nearest_city(shot, cities)})"))
    unlocated = [p for v, p in over if not any(ground(r["lat"], r["lon"], p[0], p[1]) < LOCATED_M for r in confirmed_now)]
    if unlocated:
        alerts.append((3, 0, f"· {len(unlocated)} threats over the network not located — near {by_nearest_city([(p[0], p[1]) for p in unlocated], cities)}"))
    alerts.sort(key=lambda x: (x[0], x[1]))
    city = [x for x in alerts if x[2].startswith("! ") and " within " in x[2]]
    if len(city) > 4:
        more = len(city) - 4
        alerts = [x for x in alerts if x not in city[4:]]
        alerts.insert(alerts.index(city[3]) + 1, (1, 0, f"! … and threats near {more} more cities"))

    # ── how well it works ──
    errs, false_rows, n_conf, classes = [], 0, 0, Counter()
    for s in slots:
        for r in by_slot[s]:
            if r["state"] != "tracking":
                continue
            n_conf += 1
            best = nearest_threat(r["lat"], r["lon"], r["sim_ts"])
            if best is None or best[0] >= FALSE_M:
                false_rows += 1
                continue
            errs.append(best[0])
            classes[best[1]["class"] == r["class"]] += 1
    covered = total = 0
    for s in slots:
        rs = [r for r in by_slot[s] if r["state"] in ("tracking", "coasting")]
        ts = by_slot[s][0]["sim_ts"]
        for v in by_threat.values():
            p = at(v, ts)
            if p and inside(p[0], p[1]):
                total += 1
                covered += any(ground(r["lat"], r["lon"], p[0], p[1]) < LOCATED_M for r in rs)
    # Speed: threats that crossed into the network during the window, to their first track.
    shown_rows = [(by_slot[s][0]["sim_ts"], r) for s in slots for r in by_slot[s] if r["state"] != "dropped"]
    speeds = []
    for v in by_threat.values():
        crossed = None
        for p, q in zip(v, v[1:]):
            if q["phase"] in ("destroyed", "impact"):
                break
            if not inside(p["lat"], p["lon"]) and inside(q["lat"], q["lon"]):
                crossed = q["sim_ts"]
        if crossed is None or not (t_first + 30 <= crossed <= t_now - 120):
            continue
        for ts, r in shown_rows:
            if ts >= crossed - 60 and (p := at(v, ts)) and ground(r["lat"], r["lon"], p[0], p[1]) < LOCATED_M:
                speeds.append(max(0.0, ts - crossed))
                break
        else:
            speeds.append(float("inf"))

    coverage = covered / total if total else None
    typical, ninety = pct(errs, 0.5), pct(errs, 0.9)
    speed = pct(speeds, 0.5) if speeds else None
    false_share = false_rows / n_conf if n_conf else None
    class_ok = classes[True] / sum(classes.values()) if classes else None
    delay = statistics.median(lag) * compression if lag else None

    figures = {
        "window_real_s": a.seconds, "window_sim_min": round(a.seconds * compression / 60, 1),
        "wave": wave, "wave_clock": fmt_clock(wave_clock),
        "air_picture": {"in_the_air": len(flying), "over_the_network": len(over),
                        "located": dict(located_by_class), "located_total": len(confirmed_now),
                        "sensors_hearing": hearing, "sensors": n_sensors},
        "alerts": [t for _, _, t in alerts],
        "performance": {"coverage": coverage, "typical_error_m": typical, "error_90_m": ninety,
                        "time_to_track_s": None if speed is None or math.isinf(speed) else speed,
                        "threats_entering": len(speeds), "pipeline_delay_sim_s": delay,
                        "false_track_share": false_share, "class_correct": class_ok},
    }
    if a.json:
        print(json.dumps(figures, indent=2))
        return

    def check(value, ok):
        return " " if value is None else ("✓" if ok else "✗")

    print("SKYWATCH — acoustic drone detection (SIMULATION)")
    print(f"Last {a.seconds * compression / 60:.0f} simulated minutes ({a.seconds} s of real time) · "
          f"wave {wave}, {fmt_clock(wave_clock)} into the wave")
    print()
    print("AIR PICTURE NOW")
    print(f"  Threats in the air ............ {len(flying):4}   (over the network: {len(over)})")
    kinds = " · ".join(f"{CLASS_NAMES[k]} {located_by_class.get(k, 0)}" for k in ("drone", "decoy", "missile"))
    print(f"  Located by the sensors ........ {len(confirmed_now):4}   {kinds}")
    print(f"  Sensors hearing them .......... {hearing:4,}   of {n_sensors:,}")
    print()
    print("ALERTS")
    for _, _, text in alerts or [(0, 0, "none")]:
        print(f"  {text}")
    print()
    print(f"HOW WELL THE NETWORK IS DOING{'target':>27}{'result':>11}")
    rows = [
        ("Detection", "threats over the network located", "≥ 75%",
         "—" if coverage is None else f"{100 * coverage:.0f}%", check(coverage, coverage is not None and coverage >= 0.75)),
        ("Accuracy", "typical position error", "≤ 500 m", fmt_m(typical), check(typical, typical is not None and typical <= 500)),
        ("", "9 in 10 located within", "≤ 1.5 km", fmt_m(ninety), check(ninety, ninety is not None and ninety <= 1500)),
        ("Speed", f"crossing the border → located ({len(speeds)})", "≤ 30 s",
         "—" if speed is None else ("not yet" if math.isinf(speed) else ("at once" if speed == 0 else f"{speed:.0f} s")),
         check(speed, speed is not None and speed <= 30)),
        ("", "pipeline delay (sound → map)", "", "—" if delay is None else f"{delay:.0f} s", " "),
        ("Reliability", "false tracks", "≤ 5%",
         "—" if false_share is None else f"{100 * false_share:.1f}%", check(false_share, false_share is not None and false_share <= 0.05)),
        ("Class", "drone / decoy / missile right", "≥ 90%",
         "—" if class_ok is None else f"{100 * class_ok:.0f}%", check(class_ok, class_ok is not None and class_ok >= 0.9)),
    ]
    for group, what, target, result, mark in rows:
        print(f"  {group:<12}{what:<34}{target:>9}{result:>10}  {mark}")
    if speed is None:
        print("  (speed: no threat crossed into the network in this window — try SECS=180)")
    print()
    for line in (
        'What these mean: "located" = a confirmed track within 1.5 km of the real threat (the',
        "simulator's truth). Error = distance from a track to the threat's true position at the",
        "same moment. A false track has no threat within 3 km. Speed = typical time from a threat",
        "crossing into the network (how many crossed, in brackets) to its track; \"at once\" means",
        f"border sensors heard it coming. All times are simulated ({compression:g}× real time).",
    ):
        print(line)


if __name__ == "__main__":
    main()
