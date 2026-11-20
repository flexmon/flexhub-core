#[cfg(test)]
mod reader_test {
    use super::*;
    #[test]
    fn test_docker_json() {
        let docker_json = r#"{"log":"{\"time\": \"2026-04-24T05:10:00Z\", \"level\": \"error\", \"host\": \"api-gateway-01\", \"msg\": \"ERROR: ARP cache flooded\"}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}"#;
        let parsed = crate::reader::k8s::parse_container_log_line(docker_json).unwrap();
        println!("PARSED MESSAGE: {}", parsed.message);
        assert!(parsed.message.contains("error"));
    }
}
