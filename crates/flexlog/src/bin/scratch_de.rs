use flexlog::config::ScenarioConfig;
fn main() {
    let s = std::fs::read_to_string("tmp/smac_extract/2026-05-01_incident/rca_scenario.yaml").unwrap();
    let config: ScenarioConfig = serde_yaml::from_str(&s).unwrap();
    println!("Tuning is some: {}", config.tuning.is_some());
}
