#!/usr/bin/env python3
"""Build the Skywatch world (SIMULATION) from public geography.

    python3 scripts/skywatch/build-world.py              # write skywatch/ (make skywatch-world)
    python3 scripts/skywatch/build-world.py --sensors 50000 --seed 11

Natural Earth (public domain) is only an input: the national boundary decides where
the fictional sensors may stand, populated places where they cluster and which sites
are urban, and eight public city locations are the wave's targets. Everything else —
the sensor sites, their environment class and noise floor, the gaps in the network,
the launch areas beyond the border — is invented. The output is committed so the demo
runs offline and deterministically; rerun this only to change the world.

Writes (under flex-local-demo/skywatch/):
  world.json.gz       the world the simulator runs: boundary, targets, launch areas,
                      coverage gaps and the sensors (columnar: id, lat, lon, env,
                      noise floor, serial)
  sensors.geojson     the sensor network, the globe's static layer
  targets.geojson     the defended cities
  world-preview.png   a picture of the network and its coverage (needs Pillow;
                      skipped if it isn't installed)

Sensors: a fine candidate lattice inside the boundary, thinned to --sensors with a
density that is higher in the east (where most threats come through) and round towns
and cities, lower in the west; then --gaps patches of sites not yet installed. Each
site gets an environment class — urban (inside a town), forest (synthetic patches,
more in the north), rural — which sets its night-time noise floor.

Python 3.9+, standard library only (Pillow optional). Downloads are cached in
data/skywatch-cache/.
"""
import argparse
import gzip
import json
import math
import os
import random
import sys
import urllib.request
from pathlib import Path

DEMO = Path(__file__).resolve().parents[2]
OUT = DEMO / "skywatch"
CACHE = DEMO / "data" / "skywatch-cache"
NE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/"
R_KM = 6371.0088
LATTICE_KM = 3.0  # candidate sites this far apart, thinned to the sensor count
HEARING_KM = {"drone": 7.0, "missile": 11.0}  # the simulator's ranges (SKYWATCH-PLAN.md §5)

# Defended cities: display name → Natural Earth name (coordinates and population from it).
TARGETS = [
    ("Kyiv", "Kyiv"),
    ("Kharkiv", "Kharkiv"),
    ("Dnipro", "Dnipro"),
    ("Odesa", "Odessa"),
    ("Lviv", "Lviv"),
    ("Zaporizhzhia", "Zaporizhzhya"),
    ("Kryvyi Rih", "Kryvyy Rih"),
    ("Mykolaiv", "Mykolayiv"),
]
# Abstract launch areas beyond the border or offshore — not real sites.
LAUNCH_AREAS = [
    ("north-east", 51.9, 36.4),
    ("east", 49.6, 41.2),
    ("south-east", 46.3, 37.8),
    ("south", 44.7, 32.8),
    ("north", 52.4, 30.2),
]
# Night-time noise floor by environment, dB(A): traffic and generators in towns; wind
# in the trees; quiet fields.
NOISE_DB = {"urban": 42.0, "forest": 31.0, "rural": 28.0}


def fetch(name):
    """A Natural Earth GeoJSON file, downloaded once into the cache."""
    CACHE.mkdir(parents=True, exist_ok=True)
    path = CACHE / name
    if not path.exists():
        print(f"fetching Natural Earth {name} (once) ...")
        with urllib.request.urlopen(NE + name, timeout=120) as resp:
            path.write_bytes(resp.read())
    return json.loads(path.read_text())


def dist_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * R_KM * math.asin(min(1.0, math.sqrt(h)))


class Grid:
    """Points bucketed in 0.1° cells, for 'everything within r km' queries."""

    def __init__(self, pts):
        self.pts = pts
        self.cells = {}
        for i, (lat, lon) in enumerate(pts):
            self.cells.setdefault((int(math.floor(lat * 10)), int(math.floor(lon * 10))), []).append(i)

    def near(self, lat, lon, km):
        out = []
        dl = int(math.ceil(km / 11.1)) + 1
        dlo = int(math.ceil(km / (11.1 * max(math.cos(math.radians(lat)), 0.2)))) + 1
        la, lo = int(math.floor(lat * 10)), int(math.floor(lon * 10))
        for a in range(la - dl, la + dl + 1):
            for b in range(lo - dlo, lo + dlo + 1):
                for i in self.cells.get((a, b), ()):
                    d = dist_km(lat, lon, *self.pts[i])
                    if d <= km:
                        out.append((i, d))
        return out


def row_spans(rings, lat):
    """Longitude intervals inside the boundary along one latitude (even-odd rule)."""
    xs = []
    for ring in rings:
        for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]):
            if (y1 > lat) != (y2 > lat):
                xs.append(x1 + (lat - y1) * (x2 - x1) / (y2 - y1))
    xs.sort()
    return list(zip(xs[0::2], xs[1::2]))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--sensors", type=int, default=int(os.environ.get("SKYWATCH_SENSORS", 25000)))
    ap.add_argument("--seed", type=int, default=int(os.environ.get("SKYWATCH_SEED", 7)))
    ap.add_argument("--gaps", type=int, default=40, help="patches of sites not yet installed")
    ap.add_argument("--no-preview", action="store_true")
    args = ap.parse_args()
    rng = random.Random(args.seed)

    # ── public geography ──
    countries = fetch("ne_50m_admin_0_countries.geojson")
    ua = next(f for f in countries["features"] if f["properties"].get("ADM0_A3") == "UKR")
    geom = ua["geometry"]
    polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
    rings = [p[0] for p in polys]
    places = fetch("ne_10m_populated_places_simple.geojson")
    towns = [
        (p["name"], p["latitude"], p["longitude"], p["pop_max"])
        for p in (f["properties"] for f in places["features"])
        if p.get("adm0_a3") == "UKR"
    ]
    by_name = {t[0]: t for t in towns}
    missing = [ne for _, ne in TARGETS if ne not in by_name]
    if missing:
        sys.exit(f"✗ not in Natural Earth populated places: {missing}")
    targets = []
    for name, ne in TARGETS:
        _, lat, lon, pop = by_name[ne]
        targets.append({"name": name, "lat": round(lat, 4), "lon": round(lon, 4), "population": pop})
    wsum = sum(math.sqrt(t["population"]) for t in targets)
    for t in targets:  # how often the wave aims at it: ∝ √population (Kyiv most, not all)
        t["weight"] = round(math.sqrt(t["population"]) / wsum, 4)
    town_grid = Grid([(t[1], t[2]) for t in towns])

    # ── candidate sites: a jittered lattice inside the boundary ──
    lats = [y for r in rings for _, y in r]
    lat0, lat1 = min(lats), max(lats)
    step_lat = LATTICE_KM / 111.2
    cands = []
    row = 0
    lat = lat0 + step_lat / 2
    while lat < lat1:
        step_lon = LATTICE_KM / (111.2 * math.cos(math.radians(lat)))
        for x0, x1 in row_spans(rings, lat):
            lon = x0 + (row % 2) * step_lon / 2 + step_lon / 4
            while lon < x1:
                jl = lat + rng.gauss(0, 0.25) * step_lat
                jo = lon + rng.gauss(0, 0.25) * step_lon
                cands.append((jl, jo))
                lon += step_lon
        lat += step_lat
        row += 1

    def density(lat, lon):
        d = 1.0
        if lon > 33:
            d *= 1.35  # the east: most threats come through it
        if lon < 27:
            d *= 0.55  # the west: thinner, gaps show
        for i, km in town_grid.near(lat, lon, 45):
            r = 12 + 20 * math.sqrt(towns[i][3] / 1e6)  # Kyiv ≈ 45 km, a 250k town ≈ 22 km
            if km < r:
                d *= 1 + 1.5 * (1 - km / r)
        return d

    # ── gaps: patches of sites not installed yet (cut before thinning, so the
    # network still has --sensors sites) ──
    gaps = []
    cand_grid = Grid(cands)
    removed = set()
    for _ in range(args.gaps):
        clat, clon = cands[rng.randrange(len(cands))]
        r = 6 + rng.random() * 12
        gaps.append({"lat": round(clat, 4), "lon": round(clon, 4), "radius_km": round(r, 1)})
        removed.update(i for i, _ in cand_grid.near(clat, clon, r))
    open_sites = [c for i, c in enumerate(cands) if i not in removed]

    dens = [density(lat, lon) for lat, lon in open_sites]
    total = sum(dens)
    sites = [c for c, w in zip(open_sites, dens) if rng.random() < w / total * args.sensors]

    # ── environment class and noise floor ──
    # Forest: synthetic patches — clusters of overlapping round woods, more in the
    # north (Polissia) and the Carpathian west.
    woods = []
    for _ in range(70):
        if rng.random() < 0.5:
            clat, clon = rng.uniform(50.4, 52.2), rng.uniform(23.5, 34.0)  # the north
        elif rng.random() < 0.3:
            clat, clon = rng.uniform(47.8, 49.3), rng.uniform(22.5, 25.5)  # the west
        else:
            clat, clon = cands[rng.randrange(len(cands))]
        for _ in range(rng.randint(2, 6)):
            woods.append((clat + rng.gauss(0, 0.12), clon + rng.gauss(0, 0.18), rng.uniform(4, 16)))
    wood_grid = Grid([(w[0], w[1]) for w in woods])

    def in_forest(lat, lon):
        return any(km < woods[i][2] for i, km in wood_grid.near(lat, lon, 16))

    sensors = {"id": [], "lat": [], "lon": [], "env": [], "noise_db": [], "serial": []}
    serials = set()
    for k, (lat, lon) in enumerate(sites):
        urban = any(km < 3 + 6 * math.sqrt(towns[i][3] / 1e6) for i, km in town_grid.near(lat, lon, 20))
        env = "urban" if urban else "forest" if in_forest(lat, lon) else "rural"
        serial = f"SKW-{rng.getrandbits(32):08X}"
        while serial in serials:
            serial = f"SKW-{rng.getrandbits(32):08X}"
        serials.add(serial)
        sensors["id"].append(f"S{k + 1:05d}")
        sensors["lat"].append(round(lat, 5))
        sensors["lon"].append(round(lon, 5))
        sensors["env"].append(env)
        sensors["noise_db"].append(round(NOISE_DB[env] + rng.gauss(0, 2.5), 1))
        sensors["serial"].append(serial)
    n = len(sites)

    # ── coverage: sensors in earshot across the country (a ≈ 5 km grid) ──
    live = Grid(list(zip(sensors["lat"], sensors["lon"])))
    cells = []
    lat = lat0 + 0.0225
    while lat < lat1:
        dlon = 0.045 / math.cos(math.radians(lat))
        for x0, x1 in row_spans(rings, lat):
            lon = x0 + dlon / 2
            while lon < x1:
                cells.append((lat, lon, len(live.near(lat, lon, HEARING_KM["drone"])), len(live.near(lat, lon, HEARING_KM["missile"]))))
                lon += dlon
        lat += 0.045
    drone = sorted(c[2] for c in cells)
    covered = sum(1 for c in cells if c[2] >= 3) / len(cells)
    covered_m = sum(1 for c in cells if c[3] >= 3) / len(cells)
    nn = []
    for i in range(0, n, max(1, n // 2000)):  # nearest-neighbour spacing, sampled
        d = sorted(km for j, km in live.near(sensors["lat"][i], sensors["lon"][i], 15) if j != i)
        if d:
            nn.append(d[0])
    nn.sort()
    env_share = {e: round(sensors["env"].count(e) / n, 3) for e in NOISE_DB}
    stats = {
        "sensors": n,
        "candidate_sites": len(cands),
        "gaps": len(gaps),
        "nearest_neighbour_km_median": round(nn[len(nn) // 2], 2),
        "drone_in_earshot_median": drone[len(drone) // 2],
        "area_drone_located_pct": round(100 * covered, 1),
        "area_missile_located_pct": round(100 * covered_m, 1),
        "env_share": env_share,
    }

    # ── write ──
    OUT.mkdir(exist_ok=True)
    world = {
        "name": "skywatch",
        "simulation": True,
        "note": "SIMULATION: fictional sensor network; public geography only places it",
        "sources": ["Natural Earth 1:50m admin-0 countries, 1:10m populated places (public domain)"],
        "seed": args.seed,
        "hearing_km": HEARING_KM,
        "noise_db": NOISE_DB,
        "boundary": [[[round(x, 4), round(y, 4)] for x, y in r] for r in rings],
        "targets": targets,
        "launch_areas": [{"name": a, "lat": la, "lon": lo} for a, la, lo in LAUNCH_AREAS],
        "gaps": gaps,
        "sensors": sensors,
        "stats": stats,
    }
    raw = json.dumps(world, separators=(",", ":")).encode()
    with open(OUT / "world.json.gz", "wb") as fh:  # mtime 0: the same world, the same bytes
        with gzip.GzipFile(fileobj=fh, mode="wb", mtime=0, compresslevel=9) as gz:
            gz.write(raw)
    feats = [
        {
            "type": "Feature",
            "properties": {"sensor_id": sid, "env": env},
            "geometry": {"type": "Point", "coordinates": [round(lo, 4), round(la, 4)]},
        }
        for sid, la, lo, env in zip(sensors["id"], sensors["lat"], sensors["lon"], sensors["env"])
    ]
    (OUT / "sensors.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": feats}, separators=(",", ":")))
    (OUT / "targets.geojson").write_text(json.dumps({
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"name": t["name"], "population": t["population"], "role": "defended city"},
                "geometry": {"type": "Point", "coordinates": [t["lon"], t["lat"]]},
            }
            for t in targets
        ],
    }, separators=(",", ":")))

    print(f"✓ skywatch/world.json.gz: {n:,} sensors (from {len(cands):,} candidate sites, {len(gaps)} gaps), "
          f"{len(targets)} targets, {len(LAUNCH_AREAS)} launch areas")
    print(f"  spacing (nearest neighbour, median) {stats['nearest_neighbour_km_median']} km; "
          f"sensors within {HEARING_KM['drone']:g} km of a point (median) {stats['drone_in_earshot_median']}")
    print(f"  area where ≥ 3 sensors hear a drone {stats['area_drone_located_pct']} %, "
          f"a cruise missile {stats['area_missile_located_pct']} %")
    print(f"  environment: {', '.join(f'{e} {100 * s:.0f} %' for e, s in env_share.items())}")
    if not args.no_preview:
        preview(world, cells, OUT / "world-preview.png")


def preview(world, cells, path):
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        print("  (no Pillow: world-preview.png skipped)")
        return
    lon0, lon1, lat0, lat1 = 21.5, 44.0, 43.8, 53.0
    k = math.cos(math.radians(48.5))
    W = 1800
    H = int(W * (lat1 - lat0) / ((lon1 - lon0) * k))
    sx = lambda lon: (lon - lon0) / (lon1 - lon0) * W
    sy = lambda lat: (lat1 - lat) / (lat1 - lat0) * H
    img = Image.new("RGB", (W, H), (8, 14, 26))
    d = ImageDraw.Draw(img)
    # Coverage: where fewer than 3 sensors hear a drone (cannot be located) — red.
    cw = 0.045 / (lon1 - lon0) * W / k + 1
    ch = 0.045 / (lat1 - lat0) * H + 1
    for lat, lon, nd, _ in cells:
        x, y = sx(lon), sy(lat)
        col = (120, 24, 30) if nd < 3 else (18, 40, 52) if nd < 6 else (20, 52, 62)
        d.rectangle([x - cw / 2, y - ch / 2, x + cw / 2, y + ch / 2], fill=col)
    for ring in world["boundary"]:
        d.line([(sx(x), sy(y)) for x, y in ring + ring[:1]], fill=(150, 170, 190), width=2)
    colours = {"urban": (255, 196, 60), "forest": (70, 170, 90), "rural": (190, 205, 220)}
    s = world["sensors"]
    for la, lo, env in zip(s["lat"], s["lon"], s["env"]):
        x, y = sx(lo), sy(la)
        d.rectangle([x, y, x + 1, y + 1], fill=colours[env])
    for t in world["targets"]:
        x, y = sx(t["lon"]), sy(t["lat"])
        d.polygon([(x, y - 8), (x + 8, y), (x, y + 8), (x - 8, y)], fill=(255, 255, 255))
        d.text((x + 11, y - 7), t["name"], fill=(255, 255, 255))
    for a in world["launch_areas"]:
        x, y = sx(a["lon"]), sy(a["lat"])
        d.polygon([(x, y - 9), (x + 8, y + 6), (x - 8, y + 6)], fill=(255, 60, 60))
        d.text((x + 11, y - 6), f"launch area: {a['name']}", fill=(255, 120, 120))
    st = world["stats"]
    lines = [
        "SKYWATCH world (SIMULATION) - fictional acoustic sensor network",
        f"{st['sensors']:,} sensors, {st['gaps']} gaps; nearest neighbour {st['nearest_neighbour_km_median']} km (median)",
        f"red: fewer than 3 sensors within {world['hearing_km']['drone']:g} km (a drone cannot be located) - "
        f"{100 - st['area_drone_located_pct']:.1f} % of the area",
        "sensors: yellow urban, green forest, grey rural",
    ]
    for i, line in enumerate(lines):
        d.text((16, 14 + 16 * i), line, fill=(230, 235, 240))
    img.save(path)
    print(f"  preview: {path.relative_to(DEMO)}")


if __name__ == "__main__":
    main()
