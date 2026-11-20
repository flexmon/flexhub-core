//! Vertex AI Gemini Narrative Synthesis
//!
//! Rust port of Stage 2 from `autonomous_rca.py:deduce_root_cause()`.
//! Uses Google Cloud Vertex AI API to generate human-readable narratives
//! from deterministic statistical profiles.

use anyhow::{Context, Result};
use gcp_auth::TokenProvider;
use reqwest::Client;
use serde::Deserialize;
use tracing::debug;
use std::sync::Arc;

use super::profiler::StatisticalProfile;
use super::anomaly::Anomaly;

#[derive(Debug, Clone)]
pub struct GeminiConfig {
    pub project_id: String,
    pub location: String,
    pub model: String,
    /// If false, bypasses Gemini and relies solely on heuristic narratives.
    pub enabled: bool,
}

impl Default for GeminiConfig {
    fn default() -> Self {
        Self {
            project_id: "".into(),
            location: "us-central1".into(),
            model: "gemini-2.5-flash".into(),
            enabled: true,
        }
    }
}

impl GeminiConfig {
    pub fn from_env() -> Self {
        Self {
            project_id: std::env::var("GEMINI_PROJECT_ID").unwrap_or_else(|_| "".into()),
            location: std::env::var("GEMINI_LOCATION").unwrap_or_else(|_| "us-central1".into()),
            model: std::env::var("GEMINI_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".into()),
            enabled: std::env::var("GEMINI_ENABLED").map(|v| v.to_lowercase() == "true").unwrap_or(true),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct IncidentCluster {
    pub incident_name: String,
    pub signature_ids: Vec<usize>,
    #[serde(default)]
    pub max_llr_propagation: f32,
    #[serde(default)]
    pub osi_layer_classification: Option<String>,
    /// Mean pairwise linguistic cosine similarity across all edges in the cluster
    #[serde(default)]
    pub mean_cosine: f32,
    /// Mean pairwise log-likelihood ratio (spatio-temporal propagation) across all edges
    #[serde(default)]
    pub mean_llr: f32,
    /// Mean pairwise Bayesian posterior P(correlated) across all edges
    #[serde(default)]
    pub mean_bayes_prob: f32,
    /// Number of pairwise edges in the cluster (0 for single-signature incidents)
    #[serde(default)]
    pub edge_count: u32,
}

/// Abstract narrative generator trait for test mocking.
#[async_trait::async_trait]
pub trait NarrativeEngine: Send + Sync {
    /// Generate a narrative from a statistical profile and anomaly spark.
    async fn generate_narrative(
        &self,
        spark: &Anomaly,
        profile: &StatisticalProfile,
    ) -> Result<String>;

    /// Group anomalies into causal incidents based on enriched logs.
    async fn cluster_anomalies(&self, enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>>;
    
    /// Downcast to Any for type checking
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Vertex AI Gemini implementation of the narrative engine.
#[allow(dead_code)]
pub struct VertexGeminiEngine {
    client: Client,
    auth: Arc<dyn TokenProvider>,
    config: GeminiConfig,
    endpoint_url: String,
}

impl VertexGeminiEngine {
    pub async fn new(config: GeminiConfig) -> Result<Self> {
        // Load ADC provider
        let auth = gcp_auth::provider().await
            .context("Failed to load GCP TokenProvider for Vertex AI")?;

        let endpoint_url = format!(
            "https://{}-aiplatform.googleapis.com/v1/projects/{}/locations/{}/publishers/google/models/{}:generateContent",
            config.location, config.project_id, config.location, config.model
        );

        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .context("Failed to build HTTP client with timeout")?;

        Ok(Self {
            client,
            auth,
            config,
            endpoint_url,
        })
    }
}

#[async_trait::async_trait]
impl NarrativeEngine for VertexGeminiEngine {
    fn as_any(&self) -> &dyn std::any::Any { self }

    async fn cluster_anomalies(&self, enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>> {
        let system_instruction = "You are an AI Incident Commander for a large-scale distributed enterprise system. Your primary job is to find causal links between concurrent regional errors and group them into incident clusters.\n\n\
            PARTITIONING RULES:\n\
            1. DEFAULT IS COHESION (TRUST THE MATH). The candidate errors provided in the payload have already been highly correlated by a high-precision spatio-temporal and semantic Bayesian mathematical engine using strict thresholds. You must START with the assumption that all active errors belong to a SINGLE, unified incident cluster. Do NOT partition them into separate clusters unless you have definitive, unambiguous evidence proving that they cannot possibly be related.\n\
            2. ONLY SPLIT WITH DEFINITIVE EVIDENCE. You may ONLY split or isolate an error from the group if you have definitive evidence of absolute independence. For instance, when analyzing cross-layer errors (e.g. a Layer 2 network fault vs. a Layer 7 application fault), you must use your Prometheus tool to check if there is a temporal spike or packet loss correlation. If you do not query the tool or if the tool confirms correlation, keep them grouped together!\n\
            3. BEHAVIORAL NOISE ISOLATION: Distinguish between 'Data Plane/Runtime Failures' and 'Telemetry/Pipeline Failures'. A telemetry/pipeline failure (such as monitoring agent failures, Prometheus scrape errors, log forwarder misconfigurations, or telemetry data schema errors) must NEVER be grouped with an active Data Plane application or network fault. You MUST isolate pipeline configuration errors into their own standalone incident clusters.\n\
            4. OSI LAYER CLASSIFICATION: For each incident cluster, classify the failure domain into an architectural layer (e.g. 'Layer 3 - Network Routing', 'Layer 7 - Application Gateway', 'Layer 4 - TCP Load Balancing', 'Database Consensus'). Do not default to Layer 7 unless it is an application error.\n\n\
            AGENTIC VERIFICATION: You have access to a Prometheus tool. If you need to verify if a network issue caused an application issue, output EXACTLY the following text: `TOOL_CALL: query_prometheus(query)` where query is the PromQL string. Do NOT output anything else. I will reply with the metric data. You may do this multiple times. Once you have enough proof, or if you don't need tools, output the final JSON.\n\
            Output format (when finished):\n\
            [ { \"incident_name\": \"...\", \"osi_layer_classification\": \"Layer 7 - Database Consensus\", \"signature_ids\": [0, 1, 2] } ]\n\
            Only return valid JSON or a TOOL_CALL.";

        let mut current_user_content = format!("Below is a JSON object containing `active_errors` and a `topological_neighbors` adjacency map:\n{}", enriched_sparks_json);
        let _ = std::fs::write("gemini_payload.json", &current_user_content);
        
        let mut loop_count = 0;
        loop {
            if loop_count > 3 {
                tracing::warn!("ReAct loop exceeded 3 iterations, forcing exit");
                break;
            }
            loop_count += 1;

            let token = self.auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await
                .context("Failed to get GCP token for Vertex AI")?;

            // Note: Vertex AI responseMimeType="application/json" forces JSON output. 
            // If we allow TOOL_CALL text, we must remove the JSON constraint so the model can output free text tool calls.
            let request_body = serde_json::json!({
                "systemInstruction": {
                    "role": "system",
                    "parts": [{ "text": system_instruction }]
                },
                "contents": [{
                    "role": "user",
                    "parts": [{ "text": current_user_content }]
                }],
                "generationConfig": {
                    "temperature": 0.1,
                    "maxOutputTokens": 8192
                }
            });

            let mut retry_count = 0;
            let res = loop {
                match self.client.post(&self.endpoint_url)
                    .bearer_auth(token.as_str())
                    .json(&request_body)
                    .send()
                    .await {
                    Ok(resp) => {
                        if resp.status().is_success() {
                            break resp;
                        }
                        if retry_count >= 3 || (!resp.status().is_server_error() && resp.status().as_u16() != 429) {
                            let status = resp.status();
                            let body = resp.text().await.unwrap_or_default();
                            anyhow::bail!("Vertex API error {}: {}", status, body);
                        }
                        retry_count += 1;
                        tracing::warn!("Vertex API {} error, retrying {}/3", resp.status(), retry_count);
                        tokio::time::sleep(std::time::Duration::from_millis(500 * (1 << retry_count))).await;
                    }
                    Err(e) => {
                        if retry_count >= 3 {
                            return Err(anyhow::anyhow!("Vertex AI HTTP request failed: {}", e));
                        }
                        retry_count += 1;
                        tracing::warn!("Vertex API network error: {}, retrying {}/3", e, retry_count);
                        tokio::time::sleep(std::time::Duration::from_millis(500 * (1 << retry_count))).await;
                    }
                }
            };

            let resp_json: VertexResponse = res.json().await
                .context("Failed to parse Vertex AI response")?;

            let text = resp_json.candidates.into_iter()
                .next()
                .map(|c| c.content.parts.into_iter().map(|p| p.text).collect::<Vec<_>>().join(""))
                .map(|p| p.trim().to_string())
                .unwrap_or_default();

            if text.contains("TOOL_CALL: query_prometheus(") {
                if let Some(start) = text.find("TOOL_CALL: query_prometheus(") {
                    let rest = &text[start + "TOOL_CALL: query_prometheus(".len()..];
                    let mut depth = 1;
                    let mut end = None;
                    for (idx, ch) in rest.char_indices() {
                        if ch == '(' {
                            depth += 1;
                        } else if ch == ')' {
                            depth -= 1;
                            if depth == 0 {
                                end = Some(idx);
                                break;
                            }
                        }
                    }
                    if let Some(end_idx) = end {
                        let query = &rest[..end_idx];
                        let result = crate::telemetry::prometheus::query_prometheus(query).await?;
                        current_user_content.push_str(&format!("\n\nTOOL RESULT from `{}`:\n{}", query, result));
                        continue;
                    }
                }
            }

            let mut clean_text = text.trim().to_string();
            if let Some(start) = clean_text.find("```json") {
                if let Some(end) = clean_text[start + 7..].rfind("```") {
                    clean_text = clean_text[start + 7..start + 7 + end].trim().to_string();
                } else {
                    clean_text = clean_text[start + 7..].trim().to_string();
                }
            } else if let Some(start) = clean_text.find('[') {
                if let Some(end) = clean_text.rfind(']') {
                    clean_text = clean_text[start..=end].trim().to_string();
                }
            }
            tracing::info!("Gemini raw output for clustering: {}", clean_text);

            let clusters: Vec<IncidentCluster> = match serde_json::from_str(&clean_text) {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("Failed to parse Gemini JSON: {}. Attempting truncation recovery...", e);
                    if let Some(last_brace) = clean_text.rfind('}') {
                        let recovered = format!("{}]", &clean_text[..=last_brace]);
                        serde_json::from_str(&recovered)
                            .with_context(|| format!("Recovery failed. Text was: {}", clean_text))?
                    } else {
                        anyhow::bail!("Failed to parse Gemini JSON, and recovery failed: {}", clean_text);
                    }
                }
            };

            return Ok(clusters);
        }
        anyhow::bail!("ReAct loop failed to yield JSON")
    }

    async fn generate_narrative(
        &self,
        _spark: &Anomaly,
        profile: &StatisticalProfile,
    ) -> Result<String> {
        let system_instruction = "You are an AIOps Site Reliability Engineer. Given a pre-computed statistical profile \
            of a cluster anomaly, write a concise root cause analysis suitable for a Slack incident \
            channel. State the root cause, the blast radius, and the recommended action. \
            Additionally, classify the severity of the incident on a scale of 1 to 5 based on standard ITIL / SRE guidelines:\n\
            - SEV-1 (Critical): Catastrophic failure or complete service outage. Requires immediate, all-hands response.\n\
            - SEV-2 (High/Major): Significant degradation or partial outage affecting major functionality.\n\
            - SEV-3 (Moderate): Noticeable disruption or inconvenience, but workarounds exist and core services remain operational.\n\
            - SEV-4 (Low/Minor): Minor incident with minimal business impact. E.g., Metric publishing delays, cosmetic UI issues.\n\
            - SEV-5 (Informational): Routine system warnings, successful failover events, or capacity threshold alerts.\n\n\
            CRITICAL INSTRUCTION: You are a strict diagnostic parser. You MUST rely exclusively on the exact numerical values, metrics, and error states provided in the raw logs. Do not extrapolate, invert, or hallucinate quantitative data. If the logs report a specific percentage, threshold, or capacity state, quote it exactly as given without altering its mathematical or diagnostic meaning.\n\n\
            CRITICAL HEURISTIC: OSI LAYER CLASSIFICATION: For the incident, classify the failure domain into an architectural layer (e.g. 'Layer 3 - Network Routing', 'Layer 7 - Application Gateway', 'Layer 4 - TCP Load Balancing', 'Database Consensus'). Do not default to Layer 7 unless it is an application error.\n\n\
            You MUST return exactly valid JSON in the following format (do not use markdown formatting):\n\
            {\n  \"canonical_fault\": \"The concise 3-word summary of the fault\",\n  \"root_cause\": \"Detailed explanation of the failure. You MUST incorporate the Top Error Frequency Distribution Signatures and their occurrence/host counts to provide a comprehensive systemic view, rather than just focusing on the spark error.\",\n  \"blast_radius\": \"A short summary of the impact using ONLY the exact TOTAL HOSTS IMPACTED count from the statistical profile below. This narrative may be regenerated as the incident evolves, so always reference the exact host count given — never invent or carry over old numbers.\",\n  \"recommended_action\": \"Exact steps to mitigate based on the top error signatures\",\n  \"severity\": 4,\n  \"osi_layer_classification\": \"Classified layer here, e.g. Layer 3 - Network Routing\" \n}";

        let user_content = format!(
            "TEMPORAL SPARK (first error): {} on {}\n\
             DOMINANT SYMPTOM ({:.1}%): {} on {}\n\
             TOTAL HOSTS IMPACTED: {}\n\n\
             {}\n\n\
             Please ensure your narrative incorporates the Error Frequency Distribution to describe the systemic scope of the issue.",
            profile.masked_spark_error,
            profile.spark_host,
            profile.fire_pct,
            profile.masked_fire_error,
            profile.fire_host,
            profile.hosts.len(),
            profile.to_text()
        );

        // Fetch auth token
        let token = self.auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await
            .context("Failed to get GCP token for Vertex AI")?;

        tracing::info!("Narrative Engine Payload: {} bytes", user_content.len());

        let request_body = serde_json::json!({
            "systemInstruction": {
                "role": "system",
                "parts": [
                    { "text": system_instruction }
                ]
            },
            "contents": [
                {
                    "role": "user",
                    "parts": [
                        { "text": user_content }
                    ]
                }
            ],
            "generationConfig": {
                "temperature": 0.2,
                "maxOutputTokens": 8192
            }
        });

        debug!("Dispatching narrative request to Vertex AI Gemini...");

        let mut retry_count = 0;
        let res = loop {
            match self.client.post(&self.endpoint_url)
                .bearer_auth(token.as_str())
                .json(&request_body)
                .send()
                .await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        break resp;
                    }
                    if retry_count >= 3 || (!resp.status().is_server_error() && resp.status().as_u16() != 429) {
                        let status = resp.status();
                        let body = resp.text().await.unwrap_or_default();
                        anyhow::bail!("Vertex API error {}: {}", status, body);
                    }
                    retry_count += 1;
                    tracing::warn!("Vertex API {} error in narrative, retrying {}/3", resp.status(), retry_count);
                    tokio::time::sleep(std::time::Duration::from_millis(500 * (1 << retry_count))).await;
                }
                Err(e) => {
                    if retry_count >= 3 {
                        return Err(anyhow::anyhow!("Vertex AI HTTP request failed: {}", e));
                    }
                    retry_count += 1;
                    tracing::warn!("Vertex API network error in narrative: {}, retrying {}/3", e, retry_count);
                    tokio::time::sleep(std::time::Duration::from_millis(500 * (1 << retry_count))).await;
                }
            }
        };

        let resp_json: VertexResponse = res.json().await
            .context("Failed to parse Vertex AI response")?;

        let text = resp_json.candidates.into_iter()
            .next()
            .map(|c| c.content.parts.into_iter().map(|p| p.text).collect::<Vec<_>>().join(""))
            .map(|p| p.trim().to_string())
            .unwrap_or_default();

        tracing::info!("Raw Gemini Narrative Response: {}", text);

        Ok(text)
    }
}

/// Fallback heuristic engine if Gemini fails or is disabled
pub struct HeuristicEngine;

#[async_trait::async_trait]
impl NarrativeEngine for HeuristicEngine {
    fn as_any(&self) -> &dyn std::any::Any { self }

    async fn cluster_anomalies(&self, _enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>> {
        anyhow::bail!("Heuristic clustering not supported");
    }

    async fn generate_narrative(
        &self,
        _spark: &Anomaly,
        profile: &StatisticalProfile,
    ) -> Result<String> {
        let msg = format!(
            r#"{{
  "canonical_fault": "{}",
  "root_cause": "[HEURISTIC] '{}' on {} preceded a cascade where '{}' dominated {:.1}% of {} correlated events across {} hosts.",
  "blast_radius": "{} hosts",
  "recommended_action": "Investigate {} immediately.",
  "severity": 2
}}"#,
            profile.spark_error.replace('"', "\\\""),
            profile.spark_error.replace('"', "\\\""),
            profile.spark_host,
            profile.fire_error.replace('"', "\\\""),
            profile.fire_pct,
            profile.total_events,
            profile.hosts.len(),
            profile.hosts.len(),
            profile.spark_host
        );
        Ok(msg)
    }
}

// ── JSON Response Structs ──

#[derive(Deserialize)]
struct VertexResponse {
    candidates: Vec<Candidate>,
}

#[derive(Deserialize)]
struct Candidate {
    content: Content,
}

#[derive(Deserialize)]
struct Content {
    parts: Vec<Part>,
}

#[derive(Deserialize)]
struct Part {
    text: String,
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use std::collections::HashMap;

    fn test_profile() -> StatisticalProfile {
        let mut severity_mix = ahash::AHashMap::new();
        severity_mix.insert(3, 10);
        severity_mix.insert(2, 2);

        StatisticalProfile {
            spark_error: "ERROR: Failed to connect to DB".to_string(),
            spark_host: "auth-service-01".to_string(),
            masked_spark_error: String::new(),
            fire_error: "CRITICAL: Database connection pool exhausted".to_string(),
            fire_host: "auth-service-01".to_string(),
            masked_fire_error: String::new(),
            fire_pct: 85.5,
            total_events: 50,
            severity_mix,
            error_distribution: vec![],
            temporal_cascade: vec![],
            hosts: vec!["auth-service-01".to_string()],
            topological_neighbors: vec![],
        }
    }

    fn test_anomaly() -> Anomaly {
        Anomaly {
            message: "Something failed".into(),
            severity: 3,
            embedding: vec![],
            timestamp_ns: 1000,
            host: "host-a".into(),
            signature: "Something failed".into(),
        }
    }

    #[tokio::test]
    async fn test_heuristic_fallback_engine() {
        let engine = HeuristicEngine;
        let profile = test_profile();
        let anomaly = test_anomaly();

        let narrative = engine.generate_narrative(&anomaly, &profile).await.unwrap();

        assert!(narrative.contains("[HEURISTIC] 'ERROR: Failed to connect to DB' on auth-service-01 preceded a cascade where 'CRITICAL: Database connection pool exhausted' dominated 85.5% of 50 correlated events across 1 hosts."));
    }

    struct MockEngine {
        expected: String,
    }

    #[async_trait::async_trait]
    impl NarrativeEngine for MockEngine {
    fn as_any(&self) -> &dyn std::any::Any { self }
    async fn cluster_anomalies(&self, _json: &str) -> anyhow::Result<Vec<crate::rca::gemini::IncidentCluster>> { Ok(vec![]) }
        async fn generate_narrative(&self, _s: &Anomaly, _p: &StatisticalProfile) -> Result<String> {
            Ok(self.expected.clone())
        }
    }

    #[tokio::test]
    async fn test_mock_engine() {
        let engine = MockEngine { expected: "Simulated Gemini response".into() };
        let res = engine.generate_narrative(&test_anomaly(), &test_profile()).await.unwrap();
        assert_eq!(res, "Simulated Gemini response");
    }
}
