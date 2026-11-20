//! Write the synthetic test dataset to a directory (used by tests/browser/smoke.mjs).
//!
//!   cargo run --example write_fixture --target "$(rustc -vV | sed -n 's/host: //p')" -- <dir>

#[path = "../tests/common/fixture.rs"]
mod fixture;

fn main() -> std::io::Result<()> {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).expect("output directory"));
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("manifest.json"), fixture::manifest())?;
    std::fs::write(dir.join("base.shd3"), fixture::base_file())?;
    std::fs::write(dir.join("shard-0.shd3"), fixture::shard_file())?;
    std::fs::write(dir.join("base.shd4"), fixture::base_file_v4())?;
    std::fs::write(dir.join("shard-0.shd4"), fixture::shard_file_v4())?;
    // Streaming: no base, self-contained windows with their own entities and dictionaries.
    std::fs::write(dir.join("stream-manifest.json"), fixture::stream_manifest())?;
    std::fs::write(dir.join("stream-w100.shd3"), fixture::stream_file(100, 40, 1, &["Delta", "United"]))?;
    std::fs::write(dir.join("stream-w101.shd3"), fixture::stream_file(101, 25, 1, &["Alaska", "Delta", "JetBlue"]))?;
    // Sharded GFB: base + two shards of positions and a metric.
    std::fs::write(dir.join("gfb-manifest.json"), fixture::gfb_manifest())?;
    std::fs::write(dir.join("gfb-base.shd3"), fixture::gfb_base_file())?;
    std::fs::write(dir.join("gfb-s0.shd3"), fixture::gfb_shard_file(0))?;
    std::fs::write(dir.join("gfb-s1.shd3"), fixture::gfb_shard_file(1))?;
    // Multi-epoch streaming, every format: two SHD4 windows of 6 epochs each.
    for format in fixture::MULTI_FORMATS {
        std::fs::write(dir.join(format!("multi-{format}-manifest.json")), fixture::multi_manifest(format))?;
        for w in 0..2 {
            std::fs::write(dir.join(format!("multi-{format}-w{w}.shd4")), fixture::multi_file(format, w))?;
        }
    }
    println!("wrote fixture to {}", dir.display());
    Ok(())
}
