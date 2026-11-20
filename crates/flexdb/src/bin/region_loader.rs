//! Expand boundary geometry to H3 cells and land it as FlexDB region tables.
//!
//! Runs offline, once per boundary revision. Writes four MFB static snapshots
//! into `--out`, then prints the catalog YAML to paste.
//!
//! A revision is a NEW set, never an edit of an existing one — historical
//! telemetry must keep resolving against the boundaries that were in force when
//! it was collected. See Wrinkle 2 in the region-boundary-data spec.
//!
//! ```text
//! region_loader \
//!   --input ne_110m_land.geojson \
//!   --set-id ne_continents_2026 \
//!   --set-name "Natural Earth continents (2026)" \
//!   --source naturalearthdata.com \
//!   --resolution 5 \
//!   --id-property id --name-property label \
//!   --valid-from 2026-01-01T00:00:00Z \
//!   --out ./regions
//! ```

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use clap::Parser;
use h3o::Resolution;

use flexdb::spatial::region_data::{
    Region, RegionGeometry, RegionSet, region_cells_batch, region_geometry_batch,
    region_sets_batch, regions_batch, write_static_mfb,
};
use flexdb::spatial::region_import::{cells_for_regions, regions_from_geojson};

#[derive(Parser)]
#[command(
    name = "region_loader",
    about = "Expand boundaries to H3 cells as FlexDB region tables"
)]
struct Args {
    /// GeoJSON FeatureCollection to import.
    #[arg(long)]
    input: PathBuf,

    /// Stable id for this region set. A revision gets a NEW id.
    #[arg(long)]
    set_id: String,

    /// Human-readable name for the set.
    #[arg(long)]
    set_name: String,

    /// Where the boundaries came from, for provenance.
    #[arg(long)]
    source: String,

    /// H3 resolution. Continents want 4-5; beam footprints want 7-8.
    #[arg(long)]
    resolution: u8,

    /// Feature property holding each region's stable id.
    #[arg(long, default_value = "id")]
    id_property: String,

    /// Feature property holding each region's display name. Defaults to the id.
    #[arg(long)]
    name_property: Option<String>,

    /// RFC 3339 instant from which this set is authoritative.
    #[arg(long)]
    valid_from: DateTime<Utc>,

    /// RFC 3339 instant after which it is not. Omit for open-ended.
    #[arg(long)]
    valid_to: Option<DateTime<Utc>>,

    /// Output directory. Upload its contents to GCS and register them.
    #[arg(long)]
    out: PathBuf,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    if let Some(to) = args.valid_to {
        if to <= args.valid_from {
            bail!("--valid-to ({to}) must be after --valid-from ({})", args.valid_from);
        }
    }

    let resolution = Resolution::try_from(args.resolution)
        .map_err(|_| anyhow::anyhow!("--resolution must be 0-15, got {}", args.resolution))?;

    let source_text = std::fs::read_to_string(&args.input)
        .with_context(|| format!("cannot read {}", args.input.display()))?;

    let imported =
        regions_from_geojson(&source_text, &args.id_property, args.name_property.as_deref())?;
    tracing::info!("imported {} regions from {}", imported.len(), args.input.display());

    let coverage = cells_for_regions(&imported, &args.set_id, resolution)?;
    let total_cells: usize = coverage.iter().map(|c| c.cells.len()).sum();

    let sets = vec![RegionSet {
        set_id: args.set_id.clone(),
        name: args.set_name.clone(),
        source: args.source.clone(),
        resolution: args.resolution,
        valid_from: args.valid_from.timestamp(),
        valid_to: args.valid_to.map(|t| t.timestamp()),
    }];
    let regions: Vec<Region> = imported
        .iter()
        .map(|r| Region {
            set_id: args.set_id.clone(),
            region_id: r.region_id.clone(),
            name: r.name.clone(),
        })
        .collect();
    // The cells are a lossy H3 approximation; this is the boundary itself, kept
    // so a query can re-polyfill at another resolution or test exact containment.
    let geometries: Vec<RegionGeometry> = imported
        .iter()
        .map(|r| RegionGeometry {
            set_id: args.set_id.clone(),
            region_id: r.region_id.clone(),
            geometry: r.geometry.clone(),
        })
        .collect();

    write_static_mfb(&args.out, "region_sets", &region_sets_batch(&sets)?)?;
    write_static_mfb(&args.out, "regions", &regions_batch(&regions)?)?;
    write_static_mfb(&args.out, "region_cells", &region_cells_batch(&coverage)?)?;
    write_static_mfb(&args.out, "region_geometry", &region_geometry_batch(&geometries)?)?;

    println!();
    println!("Wrote {} regions / {total_cells} cells to {}", regions.len(), args.out.display());
    println!();
    println!("Upload the directory contents to GCS, then add to the catalog:");
    println!();
    println!("datasets:");
    for table in ["region_sets", "regions", "region_cells", "region_geometry"] {
        println!("  - name: {table}");
        println!("    path: gs://<bucket>/<prefix>");
        println!("    format: mfb");
    }
    println!();
    println!("Query it with:");
    println!();
    println!("  SELECT g.*");
    println!("  FROM gfb_data g");
    println!(
        "  JOIN region_cells r ON h3_from_latlng_u64(g.latitude, g.longitude, {}) = r.cell",
        args.resolution
    );
    println!("  WHERE r.set_id = '{}'", args.set_id);
    println!("    AND r.region_id = '<region>';");
    println!();
    println!(
        "  On an H3F/DGF table the join key is h3_parent(g.h3_cell_id, {}) instead.",
        args.resolution
    );

    Ok(())
}
