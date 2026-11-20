#[cfg(test)]
mod daemonset_tests {
    use super::*;
    use tempfile::TempDir;
    use std::fs::File;
    use std::io::Write;
    use crate::reader::k8s::ContainerMeta;

    #[test]
    fn test_daemonset_k8s_filename_parsing() {
        // Assert flexlog-agent correctly extracts meta without tripping on chaos-generator names
        let valid_chaos_pod = "flexlog-chaos-canary-ppn-54bd47796f-xl9wv_default_chaos-generator-fadea018744bbe21ffbb39a5ff7eb10b62cb930c8948104aed0ffe2fff2b5ec9.log";
        let meta = crate::reader::k8s::parse_container_filename(valid_chaos_pod).unwrap();
        assert_eq!(meta.pod_name, "flexlog-chaos-canary-ppn-54bd47796f-xl9wv");
        assert_eq!(meta.namespace, "default");
        assert_eq!(meta.container_name, "chaos-generator");
    }

    #[test]
    fn test_daemonset_json_severity_unboxing() {
        // Validating the root issue: CN and PPN JSON severity extraction from Docker escapes
        let docker_json_cn = r#"{"log":"{\"time\": \"2026-04-24T05:10:00Z\", \"level\": \"error\", \"host\": \"api-gateway-01\", \"msg\": \"ERROR: ARP cache flooded\"}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}"#;
        let docker_json_ppn = r#"{"log":"{\"time\": \"2026-04-24T05:10:00Z\", \"level\": \"error\", \"host\": \"spine-sw-02\", \"msg\": \"ERROR: High CPU interrupt rate\"}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}"#;
        
        let sev_cn = infer_severity(docker_json_cn);
        let sev_ppn = infer_severity(docker_json_ppn);
        
        // Both CN and PPN formats MUST yield severity = 3
        assert_eq!(sev_cn, 3, "CN json should extract severity 3");
        assert_eq!(sev_ppn, 3, "PPN json should extract severity 3");
    }

    #[tokio::test]
    async fn test_daemonset_file_discovery() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("flexlog-chaos-canary-ppn-123_default_chaos-abc.log");
        let mut f = File::create(&log_path).unwrap();
        writeln!(f, r#"{{"log":"{{\"level\": \"error\", \"host\": \"web-portal-02\"}}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}}"#).unwrap();

        // Ensure parser can discover files inside a custom container logs directory mock
        let entries: Vec<_> = std::fs::read_dir(dir.path()).unwrap().filter_map(|e| e.ok()).collect();
        assert_eq!(entries.len(), 1);
        
        // Assert the pipeline successfully reads the data
        let mut buffer = String::new();
        let (pos, lines) = read_new_lines(&log_path, 0, &mut buffer).unwrap();
        assert_eq!(lines, 1);
        assert!(buffer.contains("web-portal-02"));
    }
}
