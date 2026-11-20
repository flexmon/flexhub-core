#!/usr/bin/env python3
"""Render a Skywatch simulator snapshot (SIMULATION) to a PNG, to check by eye what
the network hears.

    producer --scenario skywatch --skywatch-start-minutes 13 --dry-run-secs 10 \\
             --dry-run-dump /tmp/skywatch-snap.json        (make skywatch-preview)
    python3 scripts/skywatch/preview-sim.py /tmp/skywatch-snap.json /tmp/skywatch-snap.png

The sensor network is dim grey (dead sensors red); threats are drawn by class
(drone amber, decoy pale, cruise missile red) and the sensors that heard each one in
that second share its colour; false alarms are white. Needs Pillow. Optional:
--zoom LAT,LON,KM crops to a box around a point.
"""
import argparse
import colorsys
import gzip
import json
import math
import zlib
from pathlib import Path

from PIL import Image, ImageDraw

DEMO = Path(__file__).resolve().parents[2]
CLASS_COLOURS = {"drone": (255, 176, 32), "decoy": (230, 230, 210), "missile": (255, 45, 85)}


def hue(key):
    h = (zlib.crc32(key.encode()) % 360) / 360.0
    r, g, b = colorsys.hsv_to_rgb(h, 0.85, 1.0)
    return int(r * 255), int(g * 255), int(b * 255)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("snapshot")
    ap.add_argument("png")
    ap.add_argument("--width", type=int, default=1800)
    ap.add_argument("--zoom", help="LAT,LON,KM: crop to a KM-wide box around a point")
    a = ap.parse_args()
    snap = json.load(open(a.snapshot))
    world = json.loads(gzip.open(DEMO / "skywatch" / "world.json.gz").read())

    if a.zoom:
        lat_c, lon_c, km = (float(v) for v in a.zoom.split(","))
        half_lat = km / 2 / 111.2
        lat0, lat1 = lat_c - half_lat, lat_c + half_lat
        k = math.cos(math.radians(lat_c))
        half_lon = km / 2 / (111.2 * k)
        lon0, lon1 = lon_c - half_lon, lon_c + half_lon
    else:
        lon0, lon1, lat0, lat1 = 21.5, 44.0, 43.8, 53.0
        k = math.cos(math.radians(48.5))
    W = a.width
    H = int(W * (lat1 - lat0) / ((lon1 - lon0) * k))
    sx = lambda lon: (lon - lon0) / (lon1 - lon0) * W
    sy = lambda lat: (lat1 - lat) / (lat1 - lat0) * H
    img = Image.new("RGB", (W, H), (8, 14, 26))
    d = ImageDraw.Draw(img)
    for ring in world["boundary"]:
        d.line([(sx(x), sy(y)) for x, y in ring + ring[:1]], fill=(90, 110, 130), width=2)
    s = world["sensors"]
    dot = 2 if not a.zoom else 3
    for la, lo in zip(s["lat"], s["lon"]):
        x, y = sx(lo), sy(la)
        if 0 <= x < W and 0 <= y < H:
            d.rectangle([x, y, x + dot - 1, y + dot - 1], fill=(70, 82, 96))
    for la, lo in snap["dead_sensors"]:
        x, y = sx(lo), sy(la)
        d.line([(x - 3, y - 3), (x + 3, y + 3)], fill=(200, 40, 40))
        d.line([(x - 3, y + 3), (x + 3, y - 3)], fill=(200, 40, 40))
    r = 2 if not a.zoom else 4
    for la, lo, tid, _snr in snap["detections"]:
        x, y = sx(lo), sy(la)
        col = hue(tid) if tid else (255, 255, 255)
        d.ellipse([x - r, y - r, x + r, y + r], fill=col)
    for t in world["targets"]:
        x, y = sx(t["lon"]), sy(t["lat"])
        d.polygon([(x, y - 7), (x + 7, y), (x, y + 7), (x - 7, y)], outline=(255, 255, 255))
        d.text((x + 10, y - 6), t["name"], fill=(255, 255, 255))
    rr = 4 if not a.zoom else 7
    for tid, cls, la, lo, alt, phase, target in snap["threats"]:
        x, y = sx(lo), sy(la)
        d.ellipse([x - rr, y - rr, x + rr, y + rr], fill=CLASS_COLOURS.get(cls, (255, 255, 255)), outline=hue(tid), width=2)
        if a.zoom:
            d.text((x + rr + 3, y - 6), f"{tid} {cls} {alt:.0f} m -> {target}", fill=(220, 220, 220))
    h = snap["wave_clock_h"]
    n_cls = {}
    for t in snap["threats"]:
        n_cls[t[1]] = n_cls.get(t[1], 0) + 1
    false = sum(1 for x in snap["detections"] if not x[2])
    lines = [
        f"SKYWATCH simulator (SIMULATION) - wave clock {int(h)}:{int(h % 1 * 60):02d}",
        f"threats in the air: {', '.join(f'{v} {k}' for k, v in sorted(n_cls.items()))}",
        f"detections this second: {len(snap['detections'])} ({false} false alarms, white)",
    ]
    for i, line in enumerate(lines):
        d.text((16, 14 + 16 * i), line, fill=(230, 235, 240))
    img.save(a.png)
    print(f"✓ {a.png}")


if __name__ == "__main__":
    main()
