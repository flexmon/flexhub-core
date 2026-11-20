#!/usr/bin/env python3
"""Build the HawkEye scenario for Carlsbad Village from OpenStreetMap.

    python3 scripts/hawkeye/build-scenario.py            # fetch OSM, write hawkeye/
    python3 scripts/hawkeye/build-scenario.py --osm FILE # reuse a saved Overpass response
    python3 scripts/hawkeye/build-scenario.py --zones-only  # rebuild zones.geojson from the committed scenario

OpenStreetMap is only an input here: it decides where the simulated cars drive,
where people walk, where trains run, which views buildings block, and where the
water starts. Nothing from it is drawn in the viewer. The output is committed so the
demo runs offline and deterministically; rerun this only to change the area.

Writes (under flex-local-demo/hawkeye/):
  scenario.json.gz     the world the simulator runs: road and walk graphs, rail,
                       buildings with heights, water, beaches, parks, parking,
                       points of interest — in local metres (x east, y north) from
                       the area's origin, so the simulator needs no projection maths
  zones.geojson        anomaly zones (lat/lon) for the triangulation stage
  area.json            gains the traced strip polygon and its bbox
  scenario-preview.png a quick picture of the scenario (needs Pillow; skipped if
                       it isn't installed)

Scenario data © OpenStreetMap contributors (ODbL). Python 3.9+, standard library
only (Pillow optional).
"""
import argparse
import json
import math
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DEMO = Path(__file__).resolve().parents[2]
OUT = DEMO / "hawkeye"
AREA_FILE = OUT / "area.json"
AREA = json.loads(AREA_FILE.read_text())
SOUTH, WEST, NORTH, EAST = AREA["fetch_bbox"]
LAT0 = (SOUTH + NORTH) / 2
LON0 = (WEST + EAST) / 2
R = 6_371_008.8
KX = math.radians(1) * R * math.cos(math.radians(LAT0))  # metres per degree lon
KY = math.radians(1) * R  # metres per degree lat
MARGIN_M = 300  # keep road geometry this far past the area, so routes can leave it
OVERPASS = "https://overpass-api.de/api/interpreter"
USER_AGENT = "flex-local-demo-hawkeye/0.1 (scenario builder)"

ROAD_CLASSES = {
    # class: (default lanes, default speed m/s, car traffic weight)
    "motorway": (4, 29.0, 8.0),
    "motorway_link": (1, 18.0, 2.0),
    "trunk": (2, 22.0, 4.0),
    "primary": (2, 15.6, 3.0),
    "primary_link": (1, 11.0, 1.0),
    "secondary": (2, 13.4, 2.0),
    "secondary_link": (1, 11.0, 1.0),
    "tertiary": (2, 11.2, 1.5),
    "tertiary_link": (1, 9.0, 0.5),
    "residential": (2, 11.2, 0.6),
    "unclassified": (2, 11.2, 0.5),
    "living_street": (1, 4.5, 0.3),
    "service": (1, 6.7, 0.2),
}
WALK_CLASSES = {"footway", "pedestrian", "path", "steps", "cycleway", "living_street", "track"}
# Roads people walk beside (sidewalks), i.e. everything but the motorway and its ramps.
SIDEWALK_ROADS = set(ROAD_CLASSES) - {"motorway", "motorway_link", "trunk"}
GATHERING = {"restaurant", "cafe", "bar", "pub", "fast_food", "ice_cream", "biergarten"}


def xy(lat, lon):
    return (round((lon - LON0) * KX, 1), round((lat - LAT0) * KY, 1))


def latlon(x, y):
    return (LAT0 + y / KY, LON0 + x / KX)


HALF_W = (EAST - WEST) * KX / 2
HALF_H = (NORTH - SOUTH) * KY / 2


def near_area(p, margin=MARGIN_M):
    return abs(p[0]) <= HALF_W + margin and abs(p[1]) <= HALF_H + margin


def fetch_osm():
    q = (
        f"[out:json][timeout:270][bbox:{SOUTH},{WEST},{NORTH},{EAST}];"
        '(way["highway"];way["railway"];way["building"];relation["building"];'
        'way["natural"];relation["natural"];way["leisure"];way["landuse"];'
        'way["amenity"="parking"];node["amenity"];node["tourism"];'
        'way["tourism"="theme_park"];relation["tourism"="theme_park"];);out geom;'
    )
    req = urllib.request.Request(
        OVERPASS,
        data=urllib.parse.urlencode({"data": q}).encode(),
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=300) as resp:
        return json.load(resp)


def num(v, default=None):
    try:
        return float(str(v).split(";")[0].split()[0])
    except (TypeError, ValueError, IndexError):
        return default


def speed_mps(tags, default):
    v = tags.get("maxspeed")
    if not v:
        return default
    n = num(v)
    if n is None:
        return default
    return round(n * 0.44704 if "mph" in v else n / 3.6, 1)  # OSM: km/h unless "mph"


def polygon_area(ring):
    a = 0.0
    for (x1, y1), (x2, y2) in zip(ring, ring[1:]):
        a += x1 * y2 - x2 * y1
    return abs(a) / 2


def building_height(tags, area):
    h = num(tags.get("height"))
    if h:
        return round(h, 1)
    levels = num(tags.get("building:levels"))
    if levels:
        return round(levels * 3.2 + 1.0, 1)
    kind = tags.get("building", "yes")
    by_kind = {"house": 6.5, "detached": 6.5, "residential": 7.0, "apartments": 10.5,
               "commercial": 8.0, "retail": 6.0, "hotel": 14.0, "garage": 3.0,
               "garages": 3.0, "shed": 2.5, "roof": 4.0, "church": 10.0,
               "school": 7.0, "industrial": 8.0, "train_station": 7.0}
    if kind in by_kind:
        return by_kind[kind]
    return 5.5 if area < 150 else 7.0 if area < 600 else 9.0


def offset_polygon_band(pts, half_width):
    """Rectangles around each segment of a polyline: a corridor as a MultiPolygon."""
    polys = []
    for (x1, y1), (x2, y2) in zip(pts, pts[1:]):
        dx, dy = x2 - x1, y2 - y1
        n = math.hypot(dx, dy) or 1.0
        ox, oy = -dy / n * half_width, dx / n * half_width
        ring = [(x1 + ox, y1 + oy), (x2 + ox, y2 + oy), (x2 - ox, y2 - oy), (x1 - ox, y1 - oy)]
        ring.append(ring[0])
        polys.append(ring)
    return polys


def stitch(lines):
    """Join polylines that share endpoints (OSM coastline pieces) into one list of points."""
    lines = [list(l) for l in lines if len(l) >= 2]
    if not lines:
        return []
    out = lines.pop(0)
    changed = True
    while lines and changed:
        changed = False
        for i, l in enumerate(lines):
            if l[0] == out[-1]:
                out += l[1:]
            elif l[-1] == out[0]:
                out = l[:-1] + out
            elif l[-1] == out[-1]:
                out += l[::-1][1:]
            elif l[0] == out[0]:
                out = l[::-1][:-1] + out
            else:
                continue
            lines.pop(i)
            changed = True
            break
    return out


def shoreline(coast_lines, step_m):
    """The outer shoreline as x by latitude band: the westernmost coastline point in
    each band (so lagoon inlets don't pull it inland), bands step_m apart, gaps filled
    from neighbours. Returns [(x, y)] north → south."""
    pts = [p for line in coast_lines for p in line]
    if not pts:
        return []
    top, bottom = max(p[1] for p in pts), min(p[1] for p in pts)
    bands = {}
    for x, y in pts:
        b = int((top - y) // step_m)
        if b not in bands or x < bands[b]:
            bands[b] = x
    n = int((top - bottom) // step_m) + 1
    out = []
    for b in range(n):
        x = bands.get(b)
        if x is None:  # nearest neighbour band
            near = min(bands, key=lambda k: abs(k - b))
            x = bands[near]
        out.append((round(x, 1), round(top - (b + 0.5) * step_m, 1)))
    return out


def strip_polygon(shore, south_y, north_y, offshore_m, inland_m):
    """The area: offshore_m out to sea to inland_m inland of the shoreline, between
    two latitudes. Returns a closed ring (x, y), clockwise from the north-west."""
    line = [p for p in shore if south_y <= p[1] <= north_y]
    if not line:
        raise SystemExit("shoreline does not reach the strip's latitudes")
    west = [(x - offshore_m, y) for x, y in line]
    east = [(x + inland_m, y) for x, y in line]
    top = [(west[0][0], north_y), (east[0][0], north_y)]
    bottom = [(east[-1][0], south_y), (west[-1][0], south_y)]
    ring = [top[0], top[1]] + east + bottom + west[::-1]
    ring.append(ring[0])
    return [(round(x, 1), round(y, 1)) for x, y in ring]


def ocean_polygon(shore, margin_x):
    """The sea: everything west of the shoreline line, out to margin_x."""
    if not shore:
        return None
    ring = list(shore) + [(margin_x, shore[-1][1]), (margin_x, shore[0][1])]
    ring.append(ring[0])
    return ring


def point_in_ring(p, ring):
    x, y = p
    inside = False
    for (x1, y1), (x2, y2) in zip(ring, ring[1:]):
        if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
            inside = not inside
    return inside


def stitch_rings(lines):
    """Close outer member ways of a multipolygon into rings (best effort)."""
    rings, rest = [], [list(l) for l in lines if len(l) >= 2]
    while rest:
        ring = stitch([rest.pop(0)] + rest)
        used = set()
        # drop the pieces stitch() consumed
        rest = [l for l in rest if not (l[0] in ring and l[-1] in ring)]
        if len(ring) >= 4 and ring[0] == ring[-1]:
            rings.append(ring)
        del used
    return rings


def build(osm):
    els = osm["elements"]
    node_xy = {}  # OSM node id → (x, y), from way geometries
    roads, walks, rails, buildings = [], [], [], []
    water, beaches, parks, parking, platforms, stations, pois = [], [], [], [], [], [], []
    attractions = []
    coast_lines = []

    for e in els:
        tags = e.get("tags", {})
        if e["type"] == "node":
            p = xy(e["lat"], e["lon"])
            if not near_area(p, 0):
                continue
            if tags.get("amenity") in GATHERING:
                pois.append({"kind": tags["amenity"], "name": tags.get("name"), "p": p})
            continue
        geom = e.get("geometry")
        if e["type"] == "relation":
            outers = [[xy(g["lat"], g["lon"]) for g in m["geometry"]]
                      for m in e.get("members", []) if m.get("role") == "outer" and m.get("geometry")]
            if tags.get("natural") == "water":
                for ring in stitch_rings(outers):
                    water.append({"kind": tags.get("water", "water"), "name": tags.get("name"), "ring": ring})
                continue
            if tags.get("tourism") == "theme_park":
                for ring in stitch_rings(outers):
                    attractions.append({"kind": "theme_park", "name": tags.get("name"), "ring": ring})
                continue
            # Building multipolygons: their outer members as separate footprints.
            if "building" in tags:
                for m in e.get("members", []):
                    if m.get("role") == "outer" and m.get("geometry"):
                        ring = [xy(g["lat"], g["lon"]) for g in m["geometry"]]
                        if len(ring) >= 4 and ring[0] == ring[-1]:
                            a = polygon_area(ring)
                            buildings.append({"h": building_height(tags, a), "ring": ring})
            continue
        if not geom:
            continue
        pts = [xy(g["lat"], g["lon"]) for g in geom]
        nodes = e.get("nodes", [])
        for nid, p in zip(nodes, pts):
            node_xy[nid] = p
        closed = len(pts) >= 4 and pts[0] == pts[-1]
        hw = tags.get("highway")
        if hw in ROAD_CLASSES and tags.get("area") != "yes":
            lanes_d, speed_d, weight = ROAD_CLASSES[hw]
            roads.append({
                "id": e["id"], "class": hw, "name": tags.get("name"),
                "lanes": int(num(tags.get("lanes"), lanes_d)),
                "oneway": tags.get("oneway") in ("yes", "1", "true") or hw in ("motorway", "motorway_link"),
                "speed": speed_mps(tags, speed_d), "weight": weight,
                "sidewalk": hw in SIDEWALK_ROADS, "nodes": nodes,
            })
        elif hw in WALK_CLASSES:
            walks.append({"id": e["id"], "class": hw, "nodes": nodes, "area": closed and tags.get("area") == "yes"})
        elif tags.get("railway") in ("rail", "light_rail") and tags.get("service") not in ("yard", "siding", "spur"):
            rails.append({"id": e["id"], "nodes": nodes})
        elif "building" in tags and closed:
            a = polygon_area(pts)
            buildings.append({"h": building_height(tags, a), "ring": pts})
        elif tags.get("railway") == "platform" and closed:
            platforms.append({"ring": pts})
        elif tags.get("railway") == "station":
            stations.append({"name": tags.get("name"), "ring": pts if closed else None,
                             "p": pts[len(pts) // 2]})
        elif tags.get("natural") == "coastline":
            coast_lines.append(pts)
        elif tags.get("natural") == "water" and closed:
            water.append({"kind": tags.get("water", "water"), "name": tags.get("name"), "ring": pts})
        elif tags.get("tourism") == "theme_park" and closed:
            attractions.append({"kind": "theme_park", "name": tags.get("name"), "ring": pts})
        elif tags.get("natural") == "beach" and closed:
            beaches.append({"name": tags.get("name"), "ring": pts})
        elif tags.get("leisure") in ("park", "playground", "pitch") or tags.get("landuse") == "grass":
            if closed:
                parks.append({"kind": tags.get("leisure") or "grass", "ring": pts})
        elif tags.get("amenity") == "parking" and closed:
            parking.append({"ring": pts, "area": round(polygon_area(pts))})

    strip_cfg = AREA["strip"]
    shore = shoreline(coast_lines, strip_cfg["step_m"])
    south_y = (strip_cfg["lat_south"] - LAT0) * KY
    north_y = (strip_cfg["lat_north"] - LAT0) * KY
    area_ring = strip_polygon(shore, south_y, north_y, strip_cfg["offshore_m"], strip_cfg["inland_m"])
    ocean = ocean_polygon(shore, -HALF_W - MARGIN_M)
    if ocean:
        water.insert(0, {"kind": "ocean", "name": "Pacific Ocean", "ring": ocean})

    # Keep what's inside the area (+ margin for roads; buildings and places inside).
    def inside(p, pad=0.0):
        if point_in_ring(p, area_ring):
            return True
        return pad > 0 and any(point_in_ring((p[0] + dx, p[1] + dy), area_ring)
                               for dx, dy in ((pad, 0), (-pad, 0), (0, pad), (0, -pad)))
    buildings[:] = [b for b in buildings if inside(b["ring"][0])]
    pois[:] = [p for p in pois if inside(p["p"])]
    parking[:] = [p for p in parking if inside(p["ring"][0])]
    parks[:] = [p for p in parks if inside(p["ring"][0])]

    # Graph vertices: every node a road / walk / rail uses, near the area, indexed.
    used = []
    index = {}

    def ref(nid):
        if nid not in index:
            index[nid] = len(used)
            used.append(node_xy[nid])
        return index[nid]

    def trimmed(nodes):
        """Node indices of a way, cut to the area + margin (keeps the longest run inside)."""
        best, run = [], []
        for nid in nodes:
            if nid in node_xy and near_area(node_xy[nid]):
                run.append(nid)
            else:
                if len(run) > len(best):
                    best = run
                run = []
        if len(run) > len(best):
            best = run
        return [ref(n) for n in best] if len(best) >= 2 else []

    for group in (roads, walks, rails):
        kept = []
        for w in group:
            w["nodes"] = trimmed(w["nodes"])
            if w["nodes"]:
                kept.append(w)
        group[:] = kept

    zones = build_zones(rails, roads, used, water, walks, platforms)
    # Write the traced strip back to area.json (the grid builder and simulator use it).
    poly_ll = [list(map(lambda v: round(v, 6), latlon(*p))) for p in area_ring]
    lats = [p[0] for p in poly_ll]
    lons = [p[1] for p in poly_ll]
    AREA["polygon"] = poly_ll
    AREA["bbox"] = [min(lats), min(lons), max(lats), max(lons)]
    AREA_FILE.write_text(json.dumps(AREA, indent=2) + "\n")
    scenario = {
        "name": AREA["name"],
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "osm_timestamp": osm.get("osm3s", {}).get("timestamp_osm_base"),
        "credits": "Scenario data © OpenStreetMap contributors (ODbL)",
        "bbox": AREA["bbox"],
        "area": area_ring,
        "origin": {"lat": LAT0, "lon": LON0},
        "projection": "local equirectangular: x = (lon − lon0)·kx, y = (lat − lat0)·ky (metres)",
        "kx": KX,
        "ky": KY,
        "half_extent_m": [round(HALF_W, 1), round(HALF_H, 1)],
        "vertices": used,
        "roads": roads,
        "walks": walks,
        "rail": rails,
        "stations": stations,
        "platforms": platforms,
        "buildings": buildings,
        "water": water,
        "beaches": beaches,
        "parks": parks,
        "parking": parking,
        "pois": pois,
        "attractions": attractions,
        "zones": [z["properties"] | {"rings": z["rings"]} for z in zones],
    }
    return scenario, zones


def crossing_index(ways, verts, cell=50.0):
    """Road / footpath segments on a coarse grid, to find where they cross the rail line."""
    grid = {}
    for w in ways:
        pts = [verts[i] for i in w["nodes"]]
        for a, b in zip(pts, pts[1:]):
            for gx in range(int(min(a[0], b[0]) // cell), int(max(a[0], b[0]) // cell) + 1):
                for gy in range(int(min(a[1], b[1]) // cell), int(max(a[1], b[1]) // cell) + 1):
                    grid.setdefault((gx, gy), []).append((a, b))
    return grid, cell


def seg_dist(p, a, b):
    vx, vy = b[0] - a[0], b[1] - a[1]
    l2 = vx * vx + vy * vy
    t = max(0.0, min(1.0, ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / l2)) if l2 else 0.0
    return math.hypot(p[0] - a[0] - t * vx, p[1] - a[1] - t * vy)


def in_ring(p, ring):
    inside, j = False, len(ring) - 1
    for i in range(len(ring)):
        (xi, yi), (xj, yj) = ring[i], ring[j]
        if (yi > p[1]) != (yj > p[1]) and p[0] < (xj - xi) * (p[1] - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def build_zones(rails, roads, verts, water, walks=(), platforms=()):
    """Anomaly zones: the rail corridor and the I-5 corridor (any time), the ocean and
    the lagoon (at night). Corridors are bands of segment rectangles. The rail
    corridor leaves gaps at road and footpath crossings and beside the platforms:
    crossing the tracks there, or waiting for a train, is not an anomaly. (Not the
    whole station: OpenStreetMap's station area runs hundreds of metres along the
    line.)"""
    zones = []
    rail_rings = []
    grid, cell = crossing_index(list(roads) + list(walks), verts)
    stops = [r["ring"] for r in platforms if r.get("ring")]

    def at_crossing(p):
        gx, gy = int(p[0] // cell), int(p[1] // cell)
        if any(in_ring(p, ring) or any(seg_dist(p, a, b) < 10.0 for a, b in zip(ring, ring[1:]))
               for ring in stops):
            return True
        return any(seg_dist(p, a, b) < 10.0
                   for dx in (-1, 0, 1) for dy in (-1, 0, 1) for a, b in grid.get((gx + dx, gy + dy), ()))

    for r in rails:
        pts = [verts[i] for i in r["nodes"]]
        # 10 m pieces, so a crossing only cuts out its own stretch.
        run = []
        for a, b in zip(pts, pts[1:]):
            n = max(1, int(math.hypot(b[0] - a[0], b[1] - a[1]) // 10))
            for k in range(n):
                p = (a[0] + (b[0] - a[0]) * k / n, a[1] + (b[1] - a[1]) * k / n)
                q = (a[0] + (b[0] - a[0]) * (k + 1) / n, a[1] + (b[1] - a[1]) * (k + 1) / n)
                mid = ((p[0] + q[0]) / 2, (p[1] + q[1]) / 2)
                if at_crossing(mid):
                    if len(run) >= 2:
                        rail_rings += offset_polygon_band(run, 8.0)
                    run = []
                else:
                    if not run:
                        run = [p]
                    run.append(q)
        if len(run) >= 2:
            rail_rings += offset_polygon_band(run, 8.0)
    if rail_rings:
        zones.append({"properties": {"name": "rail_corridor", "label": "Rail corridor", "active": "always"},
                      "rings": rail_rings})
    # Each carriageway's lanes and shoulders (a stopped vehicle sits on the shoulder).
    i5 = []
    for r in roads:
        if r["class"] == "motorway":
            half = r.get("lanes", 4) * 3.5 / 2 + 4.5
            i5 += offset_polygon_band([verts[i] for i in r["nodes"]], half)
    if i5:
        zones.append({"properties": {"name": "i5_corridor", "label": "I-5 roadway", "active": "always",
                                     "rule": "stationary"}, "rings": i5})
    for w in water:
        if w["kind"] == "ocean":
            zones.append({"properties": {"name": "ocean", "label": "Ocean", "active": "night"},
                          "rings": [w["ring"]]})
        elif w["kind"] == "lagoon":
            # Kayaks and paddleboards by day; anyone out on a lagoon at night is notable.
            zones.append({"properties": {"name": "lagoon", "label": w.get("name") or "Lagoon",
                                         "active": "night"}, "rings": [w["ring"]]})
    return zones


def zones_geojson(zones):
    feats = []
    for z in zones:
        polys = [[[list(reversed(latlon(*p))) for p in ring]] for ring in z["rings"]]
        feats.append({"type": "Feature", "properties": z["properties"],
                      "geometry": {"type": "MultiPolygon", "coordinates": polys}})
    return {"type": "FeatureCollection",
            "credits": "Derived from data © OpenStreetMap contributors (ODbL)",
            "features": feats}


def preview(scn, path):
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        print("  (Pillow not installed: no preview)")
        return
    W, H = scn["half_extent_m"]
    S = 1600 / (2 * H)
    img = Image.new("RGB", (int(2 * W * S), 1600), (24, 28, 34))
    d = ImageDraw.Draw(img)

    def px(p):
        return ((p[0] + W) * S, (H - p[1]) * S)

    def poly(ring, fill, outline=None):
        if len(ring) >= 3:
            d.polygon([px(p) for p in ring], fill=fill, outline=outline)

    v = scn["vertices"]
    for w in scn["water"]:
        poly(w["ring"], (24, 60, 110))
    for b in scn["beaches"]:
        poly(b["ring"], (150, 130, 90))
    for p in scn["parks"]:
        poly(p["ring"], (40, 80, 45))
    for p in scn["parking"]:
        poly(p["ring"], (60, 60, 64))
    for b in scn["buildings"]:
        g = int(90 + min(b["h"], 20) * 6)
        poly(b["ring"], (g, g, g))
    colours = {"motorway": (230, 120, 40), "primary": (230, 200, 60), "secondary": (220, 220, 120)}
    for r in scn["roads"]:
        c = colours.get(r["class"].replace("_link", ""), (200, 200, 200))
        wid = 5 if r["class"] == "motorway" else 3 if r["class"] in colours else 1
        d.line([px(v[i]) for i in r["nodes"]], fill=c, width=wid)
    for w in scn["walks"]:
        d.line([px(v[i]) for i in w["nodes"]], fill=(120, 200, 140), width=1)
    for r in scn["rail"]:
        d.line([px(v[i]) for i in r["nodes"]], fill=(255, 80, 200), width=3)
    for z in scn["zones"]:
        for ring in z["rings"][:2000]:
            d.line([px(p) for p in ring], fill=(255, 60, 60), width=1)
    for p in scn["pois"]:
        x, y = px(p["p"])
        d.ellipse([x - 3, y - 3, x + 3, y + 3], fill=(255, 170, 0))
    for a in scn["attractions"]:
        d.polygon([px(p) for p in a["ring"]], outline=(255, 120, 255))
    d.line([px(p) for p in scn["area"]], fill=(255, 255, 255), width=3)
    d.text((8, 8), f"{scn['name']} - HawkEye scenario (data (c) OpenStreetMap contributors)", fill=(255, 255, 255))
    img.save(path)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--osm", help="a saved Overpass JSON response (skips the fetch)")
    ap.add_argument("--save-osm", help="also save the Overpass response here")
    ap.add_argument("--zones-only", action="store_true",
                    help="rebuild only the anomaly zones, from the committed scenario.json.gz")
    args = ap.parse_args()
    import gzip
    if args.zones_only:
        path = OUT / "scenario.json.gz"
        scn = json.loads(gzip.decompress(path.read_bytes()))
        zones = build_zones(scn["rail"], scn["roads"], scn["vertices"], scn["water"], scn["walks"],
                            scn.get("platforms", []))
        scn["zones"] = [z["properties"] | {"rings": z["rings"]} for z in zones]
        path.write_bytes(gzip.compress(json.dumps(scn, separators=(",", ":")).encode(), 9))
        (OUT / "zones.geojson").write_text(json.dumps(zones_geojson(zones), separators=(",", ":")))
        print(f"Wrote {OUT / 'zones.geojson'}: {[z['properties']['name'] for z in zones]}")
        return 0
    if args.osm:
        osm = json.loads(Path(args.osm).read_text())
    else:
        print(f"Fetching OpenStreetMap data for {AREA['name']} …")
        osm = fetch_osm()
        if args.save_osm:
            Path(args.save_osm).write_text(json.dumps(osm))
    scn, zones = build(osm)
    OUT.mkdir(exist_ok=True)
    (OUT / "scenario.json.gz").write_bytes(gzip.compress(json.dumps(scn, separators=(",", ":")).encode(), 9))
    (OUT / "zones.geojson").write_text(json.dumps(zones_geojson(zones), separators=(",", ":")))
    preview(scn, OUT / "scenario-preview.png")
    counts = {k: len(scn[k]) for k in ("vertices", "roads", "walks", "rail", "buildings", "water",
                                       "beaches", "parks", "parking", "pois", "attractions", "zones")}
    print(f"Wrote {OUT / 'scenario.json.gz'}: {counts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
