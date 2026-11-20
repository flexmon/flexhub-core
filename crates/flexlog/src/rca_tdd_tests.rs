#[cfg(test)]
mod rca_tdd_phase_2 {
    use super::*;
    use std::fs::File;
    use std::io::Read;

    #[test]
    fn test_phase2_ppn_shard_anomaly_extraction() {
        // Load the exactly identical 19 KB shard produced by the PPN cluster during Scenario 15
        let path = "ppn_cluster_logs-w1777007640.shd3";
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(_) => return, // Skip if running in generic CI without the fixture
        };
        
        let mut data = Vec::new();
        file.read_to_end(&mut data).unwrap();
        
        // Decode the production shard
        let batch = crate::rca::epoch::decode_shard_to_batch(&data).expect("Failed to decode PPN shard");
        
        // Assert we have actual rows inside the batch
        assert!(batch.num_rows() > 0, "PPN batch should contain rows");
        
        // Run the find_sparks pipeline natively
        let embedder = crate::embed::LogEmbedder::new().unwrap();
        let sparks = crate::rca::anomaly::find_sparks(&batch, &embedder);
        
        // Assert that the pipeline discovered anomalies. 
        // If this fails (sparks.is_empty()), we have reproduced the "0 anomalies" bug!
        assert!(!sparks.is_empty(), "RCA Agent completely missed the severity=3 logs in the PPN shard!");
        
        // Check if web-portal-02 is in the candidates
        let mut found_portal = false;
        for spark in sparks {
            if spark.message.contains("web-portal-02") || spark.message.contains("api-gateway-02") {
                found_portal = true;
            }
        }
        assert!(found_portal, "RCA Agent suppressed the CDN Cache Storm symptoms from PPN");
    }
}
