use flexstream::config::pipeline::PipelineConfig;
use std::fs;

fn main() {
    let yaml = fs::read_to_string("/tmp/pipe.yaml").unwrap();
    let config: PipelineConfig = serde_yaml::from_str(&yaml).expect("Failed to parse pipeline config");
    println!("Parsed BQ Sink: {:?}", config.output.bq_sink);
    if let Some(bq) = &config.output.bq_sink {
        println!("Enabled: {}", bq.enabled);
        println!("Project: {}", bq.project);
        println!("Dataset: {}", bq.dataset);
        println!("Tables: {:?}", bq.tables);
    }
}
