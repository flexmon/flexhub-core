#!/usr/bin/env python3
"""Render a HawkEye simulator snapshot (SIMULATION) to a PNG, to check the swarm
and the ground truth by eye.

    producer --scenario hawkeye --hawkeye-start-hour 21 --dry-run-secs 20 \\
             --dry-run-dump /tmp/hawkeye-snap.json
    python3 scripts/hawkeye/preview-sim.py /tmp/hawkeye-snap.json /tmp/hawkeye-snap.png

Drones are grey dots (red: sensor fault, orange: link degraded, none in turns);
warm sources are coloured by class, ringed when no drone saw them, and scripted
anomalies are labelled. Needs Pillow. Optional: --zoom LAT,LON,KM crops to a box
around a point.
"""
import argparse
import json
import math

from PIL import Image, ImageDraw

CLASS_COLOURS = {
    "person": (255, 230, 60),
    "vehicle": (255, 120, 40),
    "parked_vehicle": (200, 90, 40),
    "train": (80, 200, 255),
    "fire": (255, 40, 40),
    "hvac": (190, 120, 255),
}
STATUS_COLOURS = {"survey": (120, 120, 120), "sensor_fault": (230, 40, 40), "link_degraded": (255, 160, 0)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("snapshot")
    ap.add_argument("png")
    ap.add_argument("--width", type=int, default=1400)
    ap.add_argument("--zoom", help="LAT,LON,KM: crop to a KM-wide box around a point")
    a = ap.parse_args()
    snap = json.load(open(a.snapshot))

    if a.zoom:
        lat, lon, km = (float(v) for v in a.zoom.split(","))
        dlat = km / 2 / 111.2
        dlon = dlat / math.cos(math.radians(lat))
        s, n, w, e = lat - dlat, lat + dlat, lon - dlon, lon + dlon
    else:
        lats = [p[0] for p in snap["area"]]
        lons = [p[1] for p in snap["area"]]
        s, n, w, e = min(lats), max(lats), min(lons), max(lons)
    kx = math.cos(math.radians((s + n) / 2))
    scale = a.width / ((e - w) * kx)
    height = int((n - s) * scale)
    img = Image.new("RGB", (a.width, height), (14, 18, 28))
    d = ImageDraw.Draw(img)

    def xy(lat, lon):
        return ((lon - w) * kx * scale, (n - lat) * scale)

    d.line([xy(*p) for p in snap["area"]], fill=(70, 90, 120), width=2)
    d.line([xy(*p) for p in snap["rail"]], fill=(60, 60, 80), width=2)
    r_drone = max(1, a.width // 900)
    for lat, lon, status, _peaks in snap["drones"]:
        if status == "turn":
            continue
        x, y = xy(lat, lon)
        c = STATUS_COLOURS.get(status, (120, 120, 120))
        d.ellipse([x - r_drone, y - r_drone, x + r_drone, y + r_drone], fill=c)
    r = max(2, a.width // 500)
    for lat, lon, cls, delta, views, anomaly in snap["sources"]:
        x, y = xy(lat, lon)
        c = CLASS_COLOURS.get(cls, (255, 255, 255))
        if delta < 0:  # colder than the ground
            c = tuple(v // 2 for v in c)
        d.ellipse([x - r, y - r, x + r, y + r], fill=c)
        if views == 0:
            d.ellipse([x - r - 2, y - r - 2, x + r + 2, y + r + 2], outline=(255, 255, 255))
        if anomaly:
            d.text((x + r + 3, y - 6), anomaly, fill=(255, 255, 255))

    h = snap["scenario_hour"]
    d.text((10, 10), f"HawkEye — SIMULATION   scenario {int(h):02d}:{int(h % 1 * 60):02d}   "
                     f"sun {snap['sun_elev_deg']:.0f}°   {len(snap['drones'])} drones   "
                     f"{len(snap['sources'])} warm sources", fill=(255, 255, 255))
    y = 28
    for cls, c in CLASS_COLOURS.items():
        d.ellipse([10, y, 18, y + 8], fill=c)
        d.text((24, y - 2), cls, fill=(220, 220, 220))
        y += 14
    img.save(a.png)
    print(f"wrote {a.png} ({a.width}×{height})")


if __name__ == "__main__":
    main()
