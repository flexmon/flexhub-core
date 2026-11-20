use anyhow::{Context, Result};
use arrow::ipc::reader::FileReader;
use flex_format::encode::encode_mfb_from_batch;
use std::env;
use std::fs::File;
use std::io::Write;
use std::path::Path;

fn convert_arrow_to_mfb(input_path: &str, output_path: &str) -> Result<()> {
    let file = File::open(input_path).context("Failed to open Arrow file")?;
    let mut reader = FileReader::try_new(file, None).context("Failed to create Arrow reader")?;
    
    // Read the first batch (we assume it's just one batch for topology data)
    let batch = reader.next().context("No batches in Arrow file")??;
    
    let mfb_bytes = encode_mfb_from_batch(&batch).context("Failed to encode MFB")?;
    
    let mut out_file = File::create(output_path).context("Failed to create output MFB file")?;
    out_file.write_all(&mfb_bytes)?;
    
    println!("Converted {} to {} ({} bytes)", input_path, output_path, mfb_bytes.len());
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 4 {
        eprintln!("Usage: encode_topology_mfb <nodes.arrow> <edges.arrow> <out_dir>");
        std::process::exit(1);
    }
    
    let nodes_arrow = &args[1];
    let edges_arrow = &args[2];
    let out_dir = &args[3];
    
    std::fs::create_dir_all(out_dir)?;
    
    let nodes_mfb = Path::new(out_dir).join("topology_nodes.mfb");
    let edges_mfb = Path::new(out_dir).join("topology_edges.mfb");
    
    convert_arrow_to_mfb(nodes_arrow, nodes_mfb.to_str().unwrap())?;
    convert_arrow_to_mfb(edges_arrow, edges_mfb.to_str().unwrap())?;
    
    // Build nodes manifest
    let mut node_cols = vec![
        serde_json::json!({ "name": "entity_id", "type": "string", "temporal": false })
    ];
    for emb_idx in 0..64 {
        node_cols.push(serde_json::json!({
            "name": format!("e{}", emb_idx),
            "type": "float32",
            "temporal": false
        }));
    }

    let nodes_manifest = serde_json::json!({
        "format": "mfb",
        "entity_key": {
            "name": "entity_id",
            "type": "string"
        },
        "columns": node_cols
    });

    // Build edges manifest
    let edges_manifest = serde_json::json!({
        "format": "mfb",
        "columns": [
            { "name": "a_node", "type": "string", "temporal": false },
            { "name": "z_node", "type": "string", "temporal": false },
            { "name": "edge_type", "type": "string", "temporal": false }
        ]
    });

    let nodes_manifest_path = Path::new(out_dir).join("topology_nodes.manifest.json");
    let edges_manifest_path = Path::new(out_dir).join("topology_edges.manifest.json");

    let mut nodes_manifest_file = File::create(&nodes_manifest_path)?;
    nodes_manifest_file.write_all(serde_json::to_string_pretty(&nodes_manifest)?.as_bytes())?;

    let mut edges_manifest_file = File::create(&edges_manifest_path)?;
    edges_manifest_file.write_all(serde_json::to_string_pretty(&edges_manifest)?.as_bytes())?;
    
    println!("Successfully generated MFB topology package in {}", out_dir);
    
    Ok(())
}
