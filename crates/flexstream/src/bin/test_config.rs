use std::env;
use flexstream::config::pipeline::PipelineConfig;

fn main() {
    let args: Vec<String> = env::args().collect();
    for path in &args[1..] {
        let config = PipelineConfig::from_file(path).expect(&format!("Failed to parse {}", path));
        println!("Successfully parsed {} with {} stages", path, config.resolve_stages().len());
    }
}
