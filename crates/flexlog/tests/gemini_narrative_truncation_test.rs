#![cfg(feature = "integration-tests")]
use flexlog::rca::daemon::parse_gemini_narrative;

#[test]
fn test_parse_gemini_narrative_truncated() {
    let raw_response = r#"{
  "canonical_fault": "Network Degradation",
  "slack_narrative": "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause"#;

    let (fault, narrative, severity, _osi) = parse_gemini_narrative(raw_response, "Unknown Fault");

    assert_eq!(fault, "Network Degradation");
    assert_eq!(narrative, "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause");
    assert_eq!(severity, 4);
}

#[test]
fn test_parse_gemini_narrative_clean() {
    let raw_response = r#"```json
{
  "canonical_fault": "BGP Route Flap",
  "slack_narrative": "BGP session went down.\n\nRoot Cause: Link cut.",
  "severity": 2
}
```"#;

    let (fault, narrative, severity, _osi) = parse_gemini_narrative(raw_response, "Unknown Fault");

    assert_eq!(fault, "BGP Route Flap");
    assert_eq!(narrative, "BGP session went down.\n\nRoot Cause: Link cut.");
    assert_eq!(severity, 2);
}
