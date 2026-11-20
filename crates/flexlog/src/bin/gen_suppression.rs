//! Generate or update suppression vectors for the FlexLog RCA agent.
//!
//! Reads a JSON definitions file (--defs) containing rule IDs and representative
//! example log texts, applies the same masking pipeline as the RCA daemon
//! (MaskingConfig::default → strip_and_extract), embeds the masked texts with
//! BGE-small-en-v1.5, and writes a complete suppressions.json to stdout.
//!
//! Pass --base to merge with an existing suppressions.json — rules not present
//! in --defs keep their existing vectors unchanged.
//!
//! Usage:
//!   gen_suppression --defs suppression-defs.json [--base existing.json] > suppressions.json

use flexlog::config::MaskingConfig;
use flexlog::embed::LogEmbedder;
use flexlog::parser::masking::MaskingEngine;
use flexlog::rca::profiler::{clean_json_envelope, strip_and_extract};

use anyhow::{Context, Result};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    about = "Generate suppression vectors from example log texts. Output is written to stdout."
)]
struct Args {
    #[arg(long, help = "Path to suppression-defs.json")]
    defs: PathBuf,

    #[arg(
        long,
        help = "Optional path to existing suppressions.json — rules absent from --defs keep their existing vector"
    )]
    base: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
struct RuleDef {
    id: String,
    example_text: String,
    #[serde(default = "default_sim_limit")]
    similarity_limit: f64,
    #[serde(default = "default_max_freq")]
    max_frequency_per_hr: u64,
}

fn default_sim_limit() -> f64 { 0.90 }
fn default_max_freq() -> u64 { 10 }

#[derive(Debug, Deserialize)]
struct DefsFile {
    rules: Vec<RuleDef>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct SuppressionEntry {
    id: String,
    vector: Vec<f32>,
    similarity_limit: f64,
    max_frequency_per_hr: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct SuppressionsFile {
    suppressions: Vec<SuppressionEntry>,
}

fn mask_text(text: &str, masker: &MaskingEngine) -> String {
    let cleaned = clean_json_envelope(text);
    let (masked, _) = masker.mask(&cleaned);
    strip_and_extract(masked.as_ref())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let defs_raw = std::fs::read_to_string(&args.defs)
        .with_context(|| format!("Failed to read defs file: {}", args.defs.display()))?;
    let defs: DefsFile = serde_json::from_str(&defs_raw)
        .with_context(|| "Failed to parse defs JSON")?;

    let base_map: HashMap<String, SuppressionEntry> = match args.base {
        Some(ref path) => {
            let raw = std::fs::read_to_string(path)
                .with_context(|| format!("Failed to read base file: {}", path.display()))?;
            let base: SuppressionsFile = serde_json::from_str(&raw)
                .with_context(|| "Failed to parse base suppressions JSON")?;
            base.suppressions.into_iter().map(|e| (e.id.clone(), e)).collect()
        }
        None => HashMap::new(),
    };

    let masker = MaskingEngine::new(&MaskingConfig::default());
    let embedder = LogEmbedder::new().context("Failed to initialize BGE embedder")?;

    let masked_texts: Vec<String> = defs.rules.iter()
        .map(|r| mask_text(&r.example_text, &masker))
        .collect();

    eprintln!("Embedding {} rules...", masked_texts.len());
    for (i, (rule, masked)) in defs.rules.iter().zip(masked_texts.iter()).enumerate() {
        eprintln!("  [{}] {} → {:?}", i + 1, rule.id, &masked[..masked.len().min(80)]);
    }

    let text_refs: Vec<&str> = masked_texts.iter().map(|s| s.as_str()).collect();
    let embeddings = embedder.embed_batch(&text_refs)
        .context("Failed to embed masked texts")?;

    let mut new_entries: HashMap<String, SuppressionEntry> = defs.rules.iter()
        .zip(embeddings.iter())
        .map(|(rule, vec)| {
            (rule.id.clone(), SuppressionEntry {
                id: rule.id.clone(),
                vector: vec.clone(),
                similarity_limit: rule.similarity_limit,
                max_frequency_per_hr: rule.max_frequency_per_hr,
            })
        })
        .collect();

    // Merge: base rules not in defs keep their existing vectors
    for (id, entry) in base_map {
        new_entries.entry(id).or_insert(entry);
    }

    // Preserve defs ordering first, then base-only rules appended
    let mut output_rules: Vec<SuppressionEntry> = defs.rules.iter()
        .filter_map(|r| new_entries.remove(&r.id))
        .collect();
    let mut remaining: Vec<SuppressionEntry> = new_entries.into_values().collect();
    remaining.sort_by(|a, b| a.id.cmp(&b.id));
    output_rules.extend(remaining);

    let output = SuppressionsFile { suppressions: output_rules };
    println!("{}", serde_json::to_string_pretty(&output)?);

    Ok(())
}
