//! Boundary parsing, H3 polyfill and caching for the polygon UDFs.
//!
//! Everything here is UDF-agnostic: `geo_udfs.rs` and `h3_udfs.rs` hold the
//! DataFusion surface, this holds the geometry.
//!
//! The hybrid containment strategy lives in [`PreparedRegion`]. A polygon is
//! tiled twice, at the caller's resolution:
//!
//! * **interior** — cells whose entire boundary is inside the polygon
//!   ([`ContainmentMode::ContainsBoundary`]). A point in one of these is inside
//!   the polygon by construction, with no geometry math.
//! * **fringe** — the covering set ([`ContainmentMode::Covers`]) minus the
//!   interior. A point here straddles the edge and needs an exact test.
//!
//! A point in neither is outside: `Covers` is a complete cover, so a cell that
//! is not in it does not touch the polygon at all. The result is exact, and the
//! per-vertex cost is paid only on the boundary ring.
//!
//! ## Where "exact" stops: the antimeridian and the poles
//!
//! The two halves of the hybrid disagree about what a polygon *edge* is. h3o
//! reads an edge as a geodesic on the sphere; `geo`'s `Contains` reads it as a
//! straight line in lng/lat space. Over the small and medium regions these UDFs
//! are for, at low and middle latitudes, the gap between those two curves is
//! orders of magnitude below one cell and the two agree.
//!
//! It widens with latitude and with edge length. Far enough north or south, a
//! cell h3o places in the *interior* — because the geodesic edge clears it — can
//! hold points that the planar reading puts outside. The hybrid answers those
//! from the interior set without an exact test, so it says inside where
//! `st_point_in_polygon` says outside. **Near the poles the two predicates can
//! disagree, and the promise that they never do holds only away from them.**
//!
//! Two mitigations, in order of effect: densify long edges before querying, so
//! the straight line and the geodesic stay close; or raise the resolution, which
//! shrinks the interior cells and leaves less room inside any one of them for
//! the two readings to differ.
//!
//! A polygon that *encloses* a pole is refused outright rather than answered
//! badly — such a ring spans the full 360 degrees of longitude, so it trips the
//! same span check as an antimeridian crossing.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::common::{exec_err, Result};
use geo::{BoundingRect, Contains, Geometry, MultiPolygon, Point};
use h3o::geom::{ContainmentMode, TilerBuilder};
use h3o::{CellIndex, LatLng, Resolution};
use wkt::TryFromWkt;

use super::on_globe;

/// Refuse to materialise a polyfill larger than this.
///
/// A continent at resolution 9 is billions of cells; without a ceiling a typo in
/// the resolution argument is an OOM rather than an error message. `h3o` gives an
/// upper bound before allocating, so this is checked in advance and never
/// half-builds the set.
pub const MAX_POLYFILL_CELLS: usize = 1_000_000;

/// Distinct boundaries kept per cache map. See [`RegionCache`].
const MAX_CACHE_ENTRIES: usize = 16;

// ─── Parsing ───

/// Parse a boundary literal into a `MultiPolygon`.
///
/// GeoJSON is sniffed on the leading `{` and everything else is treated as WKT.
/// WKT is the primary form — it is what BigQuery and PostGIS speak and it is
/// short enough to paste into a query — but boundaries usually leave map tooling
/// as GeoJSON, and telling the two apart costs one character comparison.
///
/// Only `Polygon` and `MultiPolygon` are accepted; a `Polygon` is promoted so
/// callers have one type to handle. Anything else is an error rather than an
/// empty region, because it is always a mistake in the query rather than data.
pub fn parse_boundary(boundary: &str) -> Result<MultiPolygon<f64>> {
    let trimmed = boundary.trim();
    if trimmed.is_empty() {
        return exec_err!("boundary is empty; expected a WKT or GeoJSON polygon");
    }

    let geometry = if trimmed.starts_with('{') {
        let gj: geojson::GeoJson = trimmed
            .parse()
            .map_err(|e| exec_datafusion_err(format!("invalid GeoJSON boundary: {e}")))?;
        Geometry::<f64>::try_from(gj)
            .map_err(|e| exec_datafusion_err(format!("unsupported GeoJSON boundary: {e}")))?
    } else {
        Geometry::<f64>::try_from_wkt_str(trimmed)
            .map_err(|e| exec_datafusion_err(format!("invalid WKT boundary: {e}")))?
    };

    let multi = match geometry {
        Geometry::Polygon(p) => MultiPolygon::new(vec![p]),
        Geometry::MultiPolygon(mp) => mp,
        other => {
            return exec_err!(
                "boundary must be a Polygon or MultiPolygon, got {}",
                geometry_kind(&other)
            )
        }
    };

    if multi.0.is_empty() {
        return exec_err!("boundary contains no polygons");
    }
    reject_antimeridian(&multi)?;
    Ok(multi)
}

/// Reject any polygon whose longitude span exceeds 180 degrees.
///
/// Such a polygon is ambiguous: the vertices alone do not say whether the
/// interior is the short way round or the long way, and GeoJSON (RFC 7946
/// §3.1.9) says to split at the antimeridian rather than write one. `geo`'s
/// `Contains` resolves the ambiguity one way (planar, so "the long way") and
/// `h3o`'s tiler resolves it the other (its transmeridian heuristic assumes the
/// short way), so accepting these would make `st_point_in_polygon` and
/// `st_point_in_polygon_h3` disagree — the one thing that must not happen.
///
/// The check is per polygon, not over the whole `MultiPolygon`. A multipolygon
/// with parts either side of the Pacific is perfectly well defined; it is a
/// single ring stretched across the join that is not.
///
/// Public because the boundary importer applies the same rule. A region tiled
/// into `region_cells` and the same boundary passed to `st_point_in_polygon`
/// have to agree, so both paths must refuse the same geometries — the importer
/// builds its `MultiPolygon` from parsed GeoJSON rather than from a literal, so
/// it calls this directly instead of going through [`parse_boundary`].
pub fn reject_antimeridian(multi: &MultiPolygon<f64>) -> Result<()> {
    for polygon in &multi.0 {
        let Some(rect) = polygon.bounding_rect() else { continue };
        if rect.width() > 180.0 {
            return exec_err!(
                "boundary polygon spans {:.1} degrees of longitude ({:.1} to {:.1}). A span over \
                 180 degrees is ambiguous — it usually means the polygon crosses the antimeridian, \
                 and a ring enclosing a pole spans the full 360 and lands here too. Split an \
                 antimeridian crossing at +/-180 into a MultiPolygon; a pole-enclosing region is \
                 not supported.",
                rect.width(),
                rect.min().x,
                rect.max().x
            );
        }
    }
    Ok(())
}

fn geometry_kind(g: &Geometry<f64>) -> &'static str {
    match g {
        Geometry::Point(_) => "Point",
        Geometry::Line(_) => "Line",
        Geometry::LineString(_) => "LineString",
        Geometry::Polygon(_) => "Polygon",
        Geometry::MultiPoint(_) => "MultiPoint",
        Geometry::MultiLineString(_) => "MultiLineString",
        Geometry::MultiPolygon(_) => "MultiPolygon",
        Geometry::GeometryCollection(_) => "GeometryCollection",
        Geometry::Rect(_) => "Rect",
        Geometry::Triangle(_) => "Triangle",
    }
}

fn exec_datafusion_err(msg: String) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution(msg)
}

// ─── Polyfill ───

/// Tile a boundary into H3 cells at `resolution` under `mode`.
///
/// Coordinates go in as degrees: `TilerBuilder` converts to radians itself
/// unless told not to, and h3o's own doctests pass degrees.
pub fn polyfill_cells(
    geom: &MultiPolygon<f64>,
    resolution: Resolution,
    mode: ContainmentMode,
) -> Result<Vec<CellIndex>> {
    let mut tiler = TilerBuilder::new(resolution).containment_mode(mode).build();
    for polygon in &geom.0 {
        tiler
            .add(polygon.clone())
            .map_err(|e| exec_datafusion_err(format!("cannot tile boundary: {e}")))?;
    }

    let hint = tiler.coverage_size_hint();
    if hint > MAX_POLYFILL_CELLS {
        return exec_err!(
            "polyfill at resolution {} would produce up to {} cells, over the {} limit. Use a \
             coarser resolution or a smaller boundary.",
            u8::from(resolution),
            hint,
            MAX_POLYFILL_CELLS
        );
    }
    Ok(tiler.into_coverage().collect())
}

// ─── Prepared region ───

/// A boundary parsed once and tiled once, ready for repeated point tests.
#[derive(Debug)]
pub(crate) struct PreparedRegion {
    geom: MultiPolygon<f64>,
    interior: HashSet<CellIndex>,
    fringe: HashSet<CellIndex>,
    resolution: Resolution,
}

impl PreparedRegion {
    pub(crate) fn prepare(geom: &MultiPolygon<f64>, resolution: Resolution) -> Result<Self> {
        // Two passes because `into_coverage` consumes its tiler. `Covers` rather
        // than `IntersectsBoundary`: the latter returns nothing when the whole
        // geometry fits inside one cell, which is exactly the small-region case.
        let interior: HashSet<CellIndex> =
            polyfill_cells(geom, resolution, ContainmentMode::ContainsBoundary)?
                .into_iter()
                .collect();
        let fringe: HashSet<CellIndex> = polyfill_cells(geom, resolution, ContainmentMode::Covers)?
            .into_iter()
            .filter(|c| !interior.contains(c))
            .collect();

        Ok(Self { geom: geom.clone(), interior, fringe, resolution })
    }

    /// Exact point-in-polygon, with the cell lookup short-circuiting the common
    /// cases. Returns `None` for a coordinate that is not on the globe — NaN,
    /// infinite, or outside +/-90 / +/-180 — which the callers turn into SQL
    /// NULL. The range check is ours, not h3o's: see [`on_globe`].
    pub(crate) fn contains_point(&self, lat: f64, lng: f64) -> Option<bool> {
        if !on_globe(lat, lng) {
            return None;
        }
        let cell = LatLng::new(lat, lng).ok()?.to_cell(self.resolution);
        if self.interior.contains(&cell) {
            return Some(true);
        }
        if !self.fringe.contains(&cell) {
            return Some(false);
        }
        // geo works in x/y, so longitude first.
        Some(self.geom.contains(&Point::new(lng, lat)))
    }

    #[cfg(test)]
    pub(crate) fn cell_counts(&self) -> (usize, usize) {
        (self.interior.len(), self.fringe.len())
    }

    #[cfg(test)]
    pub(crate) fn cell_sets(&self) -> (&HashSet<CellIndex>, &HashSet<CellIndex>) {
        (&self.interior, &self.fringe)
    }
}

// ─── Caching ───

/// Parsed boundaries and prepared regions, shared across queries.
///
/// `invoke_with_args` runs once per batch, so without this a scan re-parses the
/// WKT and re-runs the polyfill for every batch — on a large scan with a
/// thousand-vertex boundary that is the whole query cost. `Volatility::Immutable`
/// lets DataFusion constant-fold the literal but does not remove the per-batch
/// call.
///
/// Two maps because the two entry points need different work: `geometry` is all
/// `st_point_in_polygon` needs, while `prepared` additionally tiles and so is
/// keyed by resolution as well.
///
/// Batches are evaluated in parallel, so the rule is that **the lock is only ever
/// held for a map lookup or a map insert, never across a parse or a polyfill**.
/// Two threads that miss the same cold key both compute it and the second insert
/// wins; that is cheaper than the per-key locking needed to prevent it.
#[derive(Debug, Default)]
pub(crate) struct RegionCache {
    geoms: Mutex<Lru<String, MultiPolygon<f64>>>,
    regions: Mutex<Lru<(String, u8), PreparedRegion>>,
}

impl RegionCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn geometry(&self, boundary: &str) -> Result<Arc<MultiPolygon<f64>>> {
        if let Some(hit) = lock(&self.geoms).get(boundary) {
            return Ok(hit);
        }
        let parsed = Arc::new(parse_boundary(boundary)?);
        lock(&self.geoms).insert(boundary.to_string(), Arc::clone(&parsed));
        Ok(parsed)
    }

    pub(crate) fn prepared(
        &self,
        boundary: &str,
        resolution: Resolution,
    ) -> Result<Arc<PreparedRegion>> {
        let key = (boundary.to_string(), u8::from(resolution));
        if let Some(hit) = lock(&self.regions).get(&key) {
            return Ok(hit);
        }
        let geom = self.geometry(boundary)?;
        let prepared = Arc::new(PreparedRegion::prepare(&geom, resolution)?);
        lock(&self.regions).insert(key, Arc::clone(&prepared));
        Ok(prepared)
    }
}

/// A cache entry is only ever read, so a poisoned lock holds nothing invalid —
/// recover from it rather than propagating someone else's panic.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Fixed-capacity map with insertion-order eviction.
#[derive(Debug)]
struct Lru<K, V> {
    map: HashMap<K, Arc<V>>,
    order: VecDeque<K>,
}

impl<K, V> Default for Lru<K, V> {
    fn default() -> Self {
        Self { map: HashMap::new(), order: VecDeque::new() }
    }
}

impl<K: std::hash::Hash + Eq + Clone, V> Lru<K, V> {
    fn get<Q>(&self, key: &Q) -> Option<Arc<V>>
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ?Sized,
    {
        self.map.get(key).map(Arc::clone)
    }

    fn insert(&mut self, key: K, value: Arc<V>) {
        if self.map.insert(key.clone(), value).is_none() {
            self.order.push_back(key);
            while self.order.len() > MAX_CACHE_ENTRIES {
                if let Some(evicted) = self.order.pop_front() {
                    self.map.remove(&evicted);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use geo::Intersects;

    use super::*;

    /// A 2x2 degree square with its lower-left corner on the equator/prime
    /// meridian. Small enough to tile quickly, big enough to have an interior.
    const SQUARE: &str = "POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))";

    #[test]
    fn parses_wkt_polygon() {
        let g = parse_boundary(SQUARE).unwrap();
        assert_eq!(g.0.len(), 1);
        assert!(g.contains(&Point::new(1.0, 1.0)));
        assert!(!g.contains(&Point::new(3.0, 3.0)));
    }

    #[test]
    fn parses_wkt_multipolygon() {
        let g = parse_boundary(
            "MULTIPOLYGON(((0 0, 1 0, 1 1, 0 1, 0 0)), ((5 5, 6 5, 6 6, 5 6, 5 5)))",
        )
        .unwrap();
        assert_eq!(g.0.len(), 2);
        assert!(g.contains(&Point::new(0.5, 0.5)));
        assert!(g.contains(&Point::new(5.5, 5.5)));
        assert!(!g.contains(&Point::new(3.0, 3.0)));
    }

    #[test]
    fn parses_geojson_polygon() {
        let g = parse_boundary(
            r#"{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}"#,
        )
        .unwrap();
        assert!(g.contains(&Point::new(1.0, 1.0)));
    }

    #[test]
    fn parses_geojson_feature() {
        // Map tooling exports a Feature far more often than a bare geometry.
        let g = parse_boundary(
            r#"{"type":"Feature","properties":{},"geometry":
               {"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}}"#,
        )
        .unwrap();
        assert!(g.contains(&Point::new(1.0, 1.0)));
    }

    #[test]
    fn wkt_and_geojson_agree() {
        let a = parse_boundary(SQUARE).unwrap();
        let b = parse_boundary(
            r#"{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}"#,
        )
        .unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn rejects_non_polygon_geometry() {
        let err = parse_boundary("POINT(1 1)").unwrap_err().to_string();
        assert!(err.contains("Polygon or MultiPolygon"), "{err}");
        assert!(parse_boundary("LINESTRING(0 0, 1 1)").is_err());
    }

    #[test]
    fn rejects_malformed_input() {
        assert!(parse_boundary("").is_err());
        assert!(parse_boundary("   ").is_err());
        assert!(parse_boundary("POLYGON((0 0, 1").is_err());
        assert!(parse_boundary("{not json").is_err());
        assert!(parse_boundary("{\"type\":\"Nonsense\"}").is_err());
    }

    #[test]
    fn rejects_antimeridian_crossing_polygon() {
        // The short way across the Pacific, written as one ring: 170E to 170W.
        let err = parse_boundary("POLYGON((170 0, -170 0, -170 10, 170 10, 170 0))")
            .unwrap_err()
            .to_string();
        assert!(err.contains("antimeridian"), "{err}");
    }

    #[test]
    fn accepts_multipolygon_split_at_the_antimeridian() {
        // The same region written the way RFC 7946 asks for it.
        let g = parse_boundary(
            "MULTIPOLYGON(((170 0, 180 0, 180 10, 170 10, 170 0)), \
             ((-180 0, -170 0, -170 10, -180 10, -180 0)))",
        )
        .unwrap();
        assert_eq!(g.0.len(), 2);
    }

    #[test]
    fn prepared_region_classifies_interior_and_fringe() {
        let geom = parse_boundary(SQUARE).unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Five).unwrap();
        let (interior, fringe) = region.cell_counts();
        assert!(interior > 0, "a 2-degree square must have interior cells at res 5");
        assert!(fringe > 0, "a polygon edge must produce fringe cells");
        // The fringe is a ring around the interior, so it is much smaller.
        assert!(fringe < interior, "interior {interior}, fringe {fringe}");

        // Counts alone would pass for two sets that had drifted apart, so check
        // what the sets are actually supposed to mean. This is the property the
        // short-circuits in `contains_point` rely on: an interior hit returns
        // true without consulting the geometry, and a miss on both returns
        // false the same way.
        let (interior, fringe) = region.cell_sets();
        assert!(interior.is_disjoint(fringe), "a cell cannot be both interior and fringe");
        for cell in interior {
            let centre = LatLng::from(*cell);
            assert!(
                geom.contains(&Point::new(centre.lng(), centre.lat())),
                "interior cell {cell} has its centre outside the polygon"
            );
        }
        for cell in fringe {
            assert!(
                geom.intersects(&geo::Polygon::from(*cell)),
                "fringe cell {cell} does not touch the polygon"
            );
        }
    }

    #[test]
    fn prepared_region_agrees_with_planar_contains() {
        // The load-bearing test: the hybrid must return exactly what a plain
        // point-in-polygon returns, including along the boundary where the two
        // code paths differ. An L-shape gives a concavity as well as edges.
        let wkt = "POLYGON((0 0, 3 0, 3 1, 1 1, 1 3, 0 3, 0 0))";
        let geom = parse_boundary(wkt).unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Six).unwrap();

        let mut checked = 0;
        let mut inside = 0;
        // 0.05-degree grid over the shape and a margin around it.
        for i in -5..=70 {
            for j in -5..=70 {
                let lng = f64::from(i) * 0.05;
                let lat = f64::from(j) * 0.05;
                let expected = geom.contains(&Point::new(lng, lat));
                let actual = region.contains_point(lat, lng).unwrap();
                assert_eq!(
                    actual, expected,
                    "disagreement at lat {lat} lng {lng}: hybrid {actual}, planar {expected}"
                );
                checked += 1;
                inside += usize::from(expected);
            }
        }
        // Guard against the assertion passing because everything was outside.
        assert!(inside > 100, "only {inside} of {checked} sample points were inside");
    }

    #[test]
    fn a_point_in_a_concavity_is_outside() {
        // The same L-shape. (2, 2) sits in the bay between the two arms: inside
        // the bounding box, outside the polygon. A naive bbox test says true, so
        // this is the shape of bug the grid test would catch in bulk and this
        // one names.
        let geom = parse_boundary("POLYGON((0 0, 3 0, 3 1, 1 1, 1 3, 0 3, 0 0))").unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Six).unwrap();
        assert_eq!(region.contains_point(2.0, 2.0), Some(false), "in the bay");
        assert_eq!(region.contains_point(0.5, 2.0), Some(true), "in the horizontal arm");
        assert_eq!(region.contains_point(2.0, 0.5), Some(true), "in the vertical arm");
    }

    #[test]
    fn a_point_on_a_vertex_matches_the_planar_answer() {
        // A vertex always lands in a fringe cell — the cell around it necessarily
        // pokes outside the polygon, so it cannot be in the interior set — which
        // means the hybrid delegates to the same planar test the reference uses
        // and the two cannot disagree. That is the property being pinned here,
        // not any particular verdict on boundary points.
        let geom = parse_boundary(SQUARE).unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Six).unwrap();
        for (lat, lng) in [(0.0, 0.0), (0.0, 2.0), (2.0, 2.0), (2.0, 0.0), (0.0, 1.0)] {
            assert_eq!(
                region.contains_point(lat, lng),
                Some(geom.contains(&Point::new(lng, lat))),
                "boundary point lat {lat} lng {lng}"
            );
        }
    }

    #[test]
    fn cell_boundary_wkt_round_trips() {
        // cell -> WKT -> parse -> centroid -> same cell. Catches a lat/lng swap
        // in `h3_boundary_wkt`, which would otherwise produce perfectly valid
        // WKT describing a hexagon on the other side of the world.
        use geo::Centroid as _;
        use wkt::ToWkt as _;

        let cell = LatLng::new(37.7749, -122.4194).unwrap().to_cell(Resolution::Nine);
        let wkt = geo::Polygon::from(cell).wkt_string();
        let parsed = parse_boundary(&wkt).unwrap();
        let centroid = parsed.centroid().expect("a hexagon has a centroid");
        let back = LatLng::new(centroid.y(), centroid.x()).unwrap().to_cell(Resolution::Nine);
        assert_eq!(back, cell);
    }

    #[test]
    fn prepared_region_honours_holes() {
        // A square with a square hole punched out of the middle.
        let wkt = "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 3 1, 3 3, 1 3, 1 1))";
        let geom = parse_boundary(wkt).unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Six).unwrap();
        assert_eq!(region.contains_point(0.5, 0.5), Some(true), "in the ring");
        assert_eq!(region.contains_point(2.0, 2.0), Some(false), "in the hole");
        assert_eq!(region.contains_point(5.0, 5.0), Some(false), "outside entirely");
    }

    #[test]
    fn prepared_region_rejects_impossible_coordinates() {
        // h3o only rejects non-finite values — `LatLng::new(91.0, 0.0)` succeeds
        // and wraps onto a cell somewhere else entirely, so the range check has
        // to be ours. `st_point_in_polygon` applies the same one, which is what
        // keeps the two predicates from disagreeing here.
        let geom = parse_boundary(SQUARE).unwrap();
        let region = PreparedRegion::prepare(&geom, Resolution::Five).unwrap();
        for (lat, lng) in [
            (91.0, 0.0),
            (-90.5, 0.0),
            (0.0, 181.0),
            (0.0, -180.5),
            (f64::NAN, 0.0),
            (0.0, f64::NAN),
            (f64::INFINITY, 0.0),
        ] {
            assert_eq!(region.contains_point(lat, lng), None, "lat {lat} lng {lng}");
        }
        // The poles and the antimeridian are on the globe, so they answer.
        for (lat, lng) in [(90.0, 0.0), (-90.0, 0.0), (0.0, 180.0), (0.0, -180.0)] {
            assert_eq!(region.contains_point(lat, lng), Some(false), "lat {lat} lng {lng}");
        }
    }

    #[test]
    fn polyfill_refuses_an_oversized_request() {
        // A 20-degree box at resolution 12 is far past the ceiling, and the
        // size hint means we find that out without allocating anything.
        let geom = parse_boundary("POLYGON((0 0, 20 0, 20 20, 0 20, 0 0))").unwrap();
        let err = polyfill_cells(&geom, Resolution::Twelve, ContainmentMode::ContainsCentroid)
            .unwrap_err()
            .to_string();
        assert!(err.contains("over the"), "{err}");
    }

    #[test]
    fn cache_returns_the_same_instance_for_a_repeated_boundary() {
        let cache = RegionCache::new();
        let a = cache.prepared(SQUARE, Resolution::Five).unwrap();
        let b = cache.prepared(SQUARE, Resolution::Five).unwrap();
        assert!(Arc::ptr_eq(&a, &b), "second call should have hit the cache");

        // A different resolution is a different entry, not a stale hit.
        let c = cache.prepared(SQUARE, Resolution::Six).unwrap();
        assert!(!Arc::ptr_eq(&a, &c));
    }

    #[test]
    fn cache_propagates_a_parse_error_every_time() {
        // Failures must not be cached as successes, nor swallowed on retry.
        let cache = RegionCache::new();
        assert!(cache.geometry("POINT(1 1)").is_err());
        assert!(cache.geometry("POINT(1 1)").is_err());
    }

    #[test]
    fn cache_evicts_in_insertion_order() {
        let cache = RegionCache::new();
        let boundary = |i: usize| format!("POLYGON((0 0, {i} 0, {i} {i}, 0 {i}, 0 0))");
        let first = boundary(1);
        cache.geometry(&first).unwrap();
        for i in 2..=(MAX_CACHE_ENTRIES + 1) {
            cache.geometry(&boundary(i)).unwrap();
        }
        assert_eq!(lock(&cache.geoms).map.len(), MAX_CACHE_ENTRIES);
        assert!(lock(&cache.geoms).get(first.as_str()).is_none(), "oldest should be gone");
        let newest = boundary(MAX_CACHE_ENTRIES + 1);
        assert!(lock(&cache.geoms).get(newest.as_str()).is_some());
    }
}
