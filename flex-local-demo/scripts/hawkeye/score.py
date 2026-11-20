#!/usr/bin/env python3
"""Score HawkEye's triangulation against the simulator's ground truth (SIMULATION).

    make hawkeye-score            # the last SECS=60 of both topics
    python3 scripts/hawkeye/score.py --seconds 120

Reads the last N seconds of hawkeye.thermal.fixes (the hawkeye_fixes job) and
hawkeye.truth.targets (the simulator) from Redpanda, decodes them with the Schema
Registry's schemas, and matches each fix to the nearest warm source of the same
second. Reports:

  - accuracy: horizontal error of matched fixes, by number of views
  - precision: share of fixes with a source within MATCH metres
  - recall by class: share of source-seconds with a fix within MATCH metres
    (sources the swarm can't see — people in the afternoon heat, under trees in
    the model's eyes — count as misses)
  - classification: the fix's class against the source's
  - anomalies: per scripted anomaly, the seconds it was out and the seconds a fix
    flagged it

Standard library only; runs rpk inside the Redpanda container.
"""
import argparse
import json
import math
import os
import statistics
import struct
import subprocess
import sys
import urllib.request
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DEMO = os.path.dirname(os.path.dirname(HERE))


def env(name, default):
    path = os.path.join(DEMO, ".env")
    if os.path.exists(path):
        for line in open(path):
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip()
    return default


# ── a minimal Avro decoder (primitives, unions, arrays and records: the HawkEye schemas) ──
def _varint(b, i):
    s = sh = 0
    while True:
        x = b[i]
        i += 1
        s |= (x & 0x7F) << sh
        sh += 7
        if not x & 0x80:
            return (s >> 1) ^ -(s & 1), i


def _decode(t, b, i):
    if isinstance(t, list):  # union: branch index, then the branch
        k, i = _varint(b, i)
        return (None, i) if t[k] == "null" else _decode(t[k], b, i)
    if isinstance(t, dict) and t.get("type") == "array":
        out = []
        while True:
            n, i = _varint(b, i)
            if n == 0:
                return out, i
            if n < 0:
                n = -n
                _, i = _varint(b, i)  # block size
            for _ in range(n):
                v, i = _decode(t["items"], b, i)
                out.append(v)
    if isinstance(t, dict) and t.get("type") == "record":
        rec = {}
        for f in t["fields"]:
            rec[f["name"]], i = _decode(f["type"], b, i)
        return rec, i
    if t == "string":
        n, i = _varint(b, i)
        return b[i:i + n].decode(), i + n
    if t in ("long", "int"):
        return _varint(b, i)
    if t == "double":
        return struct.unpack_from("<d", b, i)[0], i + 8
    if t == "float":
        return struct.unpack_from("<f", b, i)[0], i + 4
    if t == "boolean":
        return b[i] != 0, i + 1
    raise ValueError(f"unsupported Avro type {t!r}")


class Registry:
    def __init__(self, url):
        self.url = url
        self.cache = {}

    def fields(self, schema_id):
        if schema_id not in self.cache:
            body = json.load(urllib.request.urlopen(f"{self.url}/schemas/ids/{schema_id}"))
            self.cache[schema_id] = json.loads(body["schema"])["fields"]
        return self.cache[schema_id]

    def decode(self, payload):
        if len(payload) < 5 or payload[0] != 0:
            raise ValueError("not Confluent-framed")
        i, rec = 5, {}
        for f in self.fields(struct.unpack(">I", payload[1:5])[0]):
            rec[f["name"]], i = _decode(f["type"], payload, i)
        return rec


def consume(topic, seconds, registry):
    """Records of the last `seconds` on `topic` (all partitions)."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "consume", topic,
         "-o", f"@-{seconds}s:end", "-f", "%v{hex}\\n"],
        cwd=DEMO, capture_output=True, check=True,
    ).stdout.decode()
    return [registry.decode(bytes.fromhex(line)) for line in out.split() if line]


def metres(lat0):
    ky = 111_195.0
    return ky * math.cos(math.radians(lat0)), ky


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--match", type=float, default=5.0, help="match radius, metres (default 5)")
    a = ap.parse_args()

    registry = Registry(f"http://localhost:{env('HOST_SR_PORT', '18081')}")
    fixes = consume(env("HAWKEYE_TOPIC_FIXES", "hawkeye.thermal.fixes"), a.seconds, registry)
    truth = consume(env("HAWKEYE_TOPIC_TRUTH", "hawkeye.truth.targets"), a.seconds + 5, registry)
    if not fixes:
        sys.exit("no fixes in the window — is the hawkeye_fixes job running? (make hawkeye)")
    seconds = sorted({f["event_ts"] for f in fixes})
    # Score the seconds both topics cover completely.
    lo, hi = seconds[1] if len(seconds) > 2 else seconds[0], seconds[-2] if len(seconds) > 2 else seconds[-1]
    fixes = [f for f in fixes if lo <= f["event_ts"] <= hi]
    truth = [t for t in truth if lo <= t["event_ts"] <= hi]
    kx, ky = metres(fixes[0]["lat"])

    # Truth per second on a 20 m grid.
    grid = defaultdict(list)
    for k, t in enumerate(truth):
        t["x"], t["y"] = t["lon"] * kx, t["lat"] * ky
        grid[(t["event_ts"], int(t["x"] // 20), int(t["y"] // 20))].append(k)

    errors_by_views = defaultdict(list)
    matched_truth = set()
    confusion = Counter()
    flagged = defaultdict(set)  # anomaly -> seconds a fix flagged one of its sources
    matched = 0
    for f in fixes:
        x, y = f["lon"] * kx, f["lat"] * ky
        gx, gy = int(x // 20), int(y // 20)
        best, best_d = None, a.match
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for k in grid.get((f["event_ts"], gx + dx, gy + dy), ()):
                    d = math.hypot(truth[k]["x"] - x, truth[k]["y"] - y)
                    if d < best_d:
                        best, best_d = k, d
        if best is None:
            continue
        matched += 1
        t = truth[best]
        matched_truth.add(best)
        v = f["views"]
        errors_by_views["2" if v < 3 else "3–4" if v < 5 else "5–9" if v < 10 else "10+"].append(best_d)
        confusion[(t["class"], f["class"])] += 1
        if t["anomaly"] and f["anomaly"] >= 0.5:
            flagged[t["anomaly"]].add(f["event_ts"])

    n_sec = hi - lo + 1
    print(f"HawkEye triangulation vs ground truth (SIMULATION): {n_sec} s, "
          f"{len(fixes):,} fixes, {len(truth):,} source-seconds, match within {a.match:g} m")
    print(f"  precision: {matched / len(fixes):.1%} of fixes have a source within {a.match:g} m")
    all_err = sorted(e for es in errors_by_views.values() for e in es)
    if all_err:
        print(f"  accuracy: median {statistics.median(all_err):.2f} m, "
              f"90th percentile {all_err[int(len(all_err) * 0.9)]:.2f} m")
        for b in ("2", "3–4", "5–9", "10+"):
            es = errors_by_views.get(b)
            if es:
                print(f"    {b:>4} views: median {statistics.median(es):.2f} m  (n={len(es):,})")
    print("  recall by class (source-seconds with a fix):")
    by_class = Counter(t["class"] for t in truth)
    hit_class = Counter(truth[k]["class"] for k in matched_truth)
    for c, n in by_class.most_common():
        print(f"    {c:15} {hit_class[c] / n:6.1%}  of {n / n_sec:,.0f}/s")
    print("  classification (source → fix class, matched fixes):")
    for c in [c for c, _ in by_class.most_common()]:
        row = {fc: n for (tc, fc), n in confusion.items() if tc == c}
        tot = sum(row.values())
        if tot:
            print(f"    {c:15} " + "  ".join(f"{fc} {n / tot:.0%}" for fc, n in sorted(row.items(), key=lambda kv: -kv[1])))
    anomalies = defaultdict(set)
    for t in truth:
        if t["anomaly"]:
            anomalies[t["anomaly"]].add(t["event_ts"])
    if anomalies:
        print("  scripted anomalies (seconds out → seconds flagged by a fix with anomaly ≥ 0.5):")
        for name, secs in sorted(anomalies.items()):
            print(f"    {name:15} {len(secs):4} s out, {len(flagged[name]):4} s flagged")
    else:
        print("  scripted anomalies: none out in this window (see HAWKEYE-PLAN.md §6 for their hours)")


if __name__ == "__main__":
    main()
