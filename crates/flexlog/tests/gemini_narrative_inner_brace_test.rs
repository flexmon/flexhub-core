#![cfg(feature = "integration-tests")]
use flexlog::rca::daemon::parse_gemini_narrative;

#[test]
fn test_parse_gemini_narrative_inner_brace_truncation() {
    let raw_response = r#"{
  "canonical_fault": "Network Degradation",
  "severity_mix_json": {"sev1": 5},
  "slack_narrative": "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause"#;

    let (fault, narrative, severity, _) = parse_gemini_narrative(raw_response, "Unknown Fault");

    // Before the fix, the rfind('}') would truncate the string at the } in severity_mix_json,
    // causing the narrative to NOT be found, and narrative would fall back to the entire
    // truncated string `{ "canonical_fault": "Network Degradation", ... {"sev1": 5}`.
    assert_eq!(narrative, "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause");
}
