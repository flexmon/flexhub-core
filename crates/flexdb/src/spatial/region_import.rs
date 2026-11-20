//! Boundary import: a GeoJSON FeatureCollection becomes named regions, and
//! named regions become H3 cell coverage.
//!
//! Source-agnostic by construction. Any boundary source that can be expressed
//! as `Vec<ImportedRegion>` — a beam plan, a shapefile conversion, an ad-hoc
//! file in a bucket — reaches storage through the same path.

use std::collections::HashSet;

use anyhow::{Context, Result, anyhow, bail};
use geo::MultiPolygon;
use geojson::{GeoJson, Value as GeoJsonValue};
use h3o::Resolution;
use h3o::geom::ContainmentMode;

use crate::spatial::region::{polyfill_cells, reject_antimeridian};
use crate::spatial::region_data::RegionCells;

/// One named region with its canonical geometry, before polyfill.
#[derive(Debug)]
pub struct ImportedRegion {
    pub region_id: String,
    pub name: String,
    pub geometry: MultiPolygon<f64>,
}

/// Parse a GeoJSON `FeatureCollection` into regions.
///
/// `id_property` names the feature property holding the stable region id;
/// `name_property` the human-readable label, falling back to the id.
/// `Polygon` and `MultiPolygon` are accepted and both normalise to
/// `MultiPolygon`; anything else is an error.
pub fn regions_from_geojson(
    source: &str,
    id_property: &str,
    name_property: Option<&str>,
) -> Result<Vec<ImportedRegion>> {
    let parsed: GeoJson = source.parse().context("input is not valid GeoJSON")?;

    let collection = match parsed {
        GeoJson::FeatureCollection(fc) => fc,
        GeoJson::Feature(_) => bail!("expected a FeatureCollection, found a single Feature"),
        GeoJson::Geometry(_) => {
            bail!("expected a FeatureCollection, found a bare Geometry with no properties")
        }
    };

    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::with_capacity(collection.features.len());

    for (i, feature) in collection.features.into_iter().enumerate() {
        let props = feature
            .properties
            .as_ref()
            .with_context(|| format!("feature {i} has no properties"))?;

        let region_id = props
            .get(id_property)
            .and_then(|v| v.as_str())
            .with_context(|| format!("feature {i} has no string property '{id_property}'"))?
            .to_string();

        if !seen.insert(region_id.clone()) {
            bail!("duplicate region id '{region_id}' — ids must be unique within a set");
        }

        let name = name_property
            .and_then(|p| props.get(p))
            .and_then(|v| v.as_str())
            .unwrap_or(&region_id)
            .to_string();

        let geometry = feature
            .geometry
            .as_ref()
            .with_context(|| format!("region '{region_id}' has no geometry"))?;

        // Match on a *reference*: the catch-all arm binds by value, and moving
        // out of `geometry.value` there would conflict with the `.clone()` the
        // other arms do. `&` keeps every arm borrowing.
        let multi: MultiPolygon<f64> = match &geometry.value {
            GeoJsonValue::Polygon(_) => {
                let p: geo::Polygon<f64> = geometry
                    .value
                    .clone()
                    .try_into()
                    .with_context(|| format!("region '{region_id}': bad Polygon"))?;
                MultiPolygon::new(vec![p])
            }
            GeoJsonValue::MultiPolygon(_) => geometry
                .value
                .clone()
                .try_into()
                .with_context(|| format!("region '{region_id}': bad MultiPolygon"))?,
            other => bail!(
                "region '{region_id}' is a {other:?}; only Polygon and MultiPolygon are areal"
            ),
        };

        // The same rule `parse_boundary` applies to a query literal. A region
        // whose ring spans more than 180 degrees is ambiguous, and h3o's tiler
        // and `geo`'s `Contains` resolve that ambiguity opposite ways — so
        // without this an imported region would tile into `region_cells` one
        // way while `st_point_in_polygon` answered the other, and the fringe
        // refinement documented in region-boundaries.md would contradict the
        // join it is meant to refine. Rejecting at import is the only place
        // this can be caught: by the time it is a cell list the geometry is
        // gone.
        reject_antimeridian(&multi)
            .map_err(|e| anyhow!("region '{region_id}': {e}"))?;

        out.push(ImportedRegion { region_id, name, geometry: multi });
    }

    if out.is_empty() {
        bail!("FeatureCollection contains no features");
    }
    Ok(out)
}

/// Expand each region to its H3 cell coverage at `resolution`.
///
/// Uses the same tiler the polygon UDFs use, so a cell in a region table and a
/// cell from `h3_polyfill` over the same boundary agree exactly.
///
/// `ContainmentMode::Covers` — every cell the boundary touches, including
/// partial ones. A region table must not drop rows near an edge; over-inclusion
/// at the fringe is correctable by the caller with `st_point_in_polygon`, and
/// `Covers` is also what `PreparedRegion::prepare` uses for its outer set, so
/// the two stay consistent.
///
/// Cells are sorted and deduplicated: the table is a join target, and a stable
/// order makes two runs of the loader byte-comparable.
pub fn cells_for_regions(
    regions: &[ImportedRegion],
    set_id: &str,
    resolution: Resolution,
) -> Result<Vec<RegionCells>> {
    let mut out = Vec::with_capacity(regions.len());

    for r in regions {
        // `polyfill_cells` returns a `datafusion::common::Result`; `with_context`
        // converts the `DataFusionError` into an anyhow chain.
        let cells = polyfill_cells(&r.geometry, resolution, ContainmentMode::Covers)
            .with_context(|| {
                format!(
                    "region '{}' could not be tiled at resolution {}",
                    r.region_id,
                    u8::from(resolution)
                )
            })?;

        if cells.is_empty() {
            bail!(
                "region '{}' polyfilled to zero cells at resolution {} — the region is \
                 smaller than one cell; use a finer resolution",
                r.region_id,
                u8::from(resolution)
            );
        }

        let mut cells: Vec<u64> = cells.into_iter().map(u64::from).collect();
        cells.sort_unstable();
        cells.dedup();

        tracing::info!(
            "region '{}': {} cells at resolution {}",
            r.region_id,
            cells.len(),
            u8::from(resolution)
        );

        out.push(RegionCells {
            set_id: set_id.to_string(),
            region_id: r.region_id.clone(),
            cells,
        });
    }

    Ok(out)
}
