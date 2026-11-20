use anyhow::{Context, Result};
use gcp_auth::TokenProvider;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct GeminiConfig {
    pub project_id: String,
    pub location: String,
    pub model: String,
    pub timeout_secs: u64,
}

impl Default for GeminiConfig {
    fn default() -> Self {
        Self {
            project_id: std::env::var("GEMINI_PROJECT_ID").unwrap_or_else(|_| "".into()),
            location: std::env::var("GEMINI_LOCATION").unwrap_or_else(|_| "us-central1".into()),
            model: std::env::var("GEMINI_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".into()),
            timeout_secs: std::env::var("GEMINI_TIMEOUT_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(180),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct CausalSubGraph {
    pub incident_indices: Vec<usize>,
    pub confidence_score: f32,
    #[serde(default)]
    pub root_cause_region: String,
    #[serde(default)]
    pub reasoning: String,
    #[serde(default)]
    pub osi_layer_classification: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct CausalVerdict {
    pub causal_scenarios: Vec<CausalSubGraph>,
}

pub struct GeminiCausalEvaluator {
    client: Client,
    auth: Arc<dyn TokenProvider>,
    endpoint_url: String,
}

impl GeminiCausalEvaluator {
    pub async fn new(config: GeminiConfig) -> Result<Self> {
        let mut retry_count = 0;
        let auth = loop {
            match gcp_auth::provider().await {
                Ok(provider) => break provider,
                Err(e) => {
                    if retry_count >= 6 {
                        anyhow::bail!("Failed to load GCP TokenProvider for Vertex AI after 6 retries: {}", e);
                    }
                    // Sleep 2s, 4s, 8s, 16s, 32s, 64s
                    let backoff = std::time::Duration::from_secs(2u64.pow(retry_count as u32));
                    eprintln!("GCP auth provider failed to initialize, retrying in {}s... (err: {})", backoff.as_secs(), e);
                    tokio::time::sleep(backoff).await;
                    retry_count += 1;
                }
            }
        };

        let endpoint_url = format!(
            "https://{}-aiplatform.googleapis.com/v1/projects/{}/locations/{}/publishers/google/models/{}:generateContent",
            config.location, config.project_id, config.location, config.model
        );

        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(config.timeout_secs)) // Uses dynamically configured timeout
            .build()?;

        Ok(Self {
            client,
            auth,
            endpoint_url,
        })
    }

    pub async fn evaluate_causal_chain(&self, grounding_payload_json: &str) -> Result<CausalVerdict> {
        let system_instruction = r#"You are a Causal Subgraph Partitioner for a globally distributed enterprise system.
You receive a set of candidate incidents from an ML pre-filter. Your task is to partition
them into the MINIMUM number of causally connected subgraphs. Each subgraph must contain
ONLY incidents linked by explicit causal evidence.

PARTITIONING RULES (strictly enforced):
1. DEFAULT IS SEPARATION. Two incidents are in SEPARATE scenarios unless you can
   articulate a specific, directional causal mechanism linking them (e.g., "Service A
   depends on Service B, and B's failure causes A's error signature").
2. CONCURRENT TIMING IS NOT CAUSATION. Incidents happening at the same time in
   different regions are independent unless there is a shared upstream dependency
   (e.g., a common authentication provider, a shared database, or a cross-region
   network link).
3. SAME ERROR ≠ SAME CAUSE. Identical error messages in different regions may indicate
   independent failures triggered by the same deployment or configuration change —
   these are still separate scenarios unless a propagation path exists.
4. TOPOLOGY CONSTRAINT. The ML engine provides a 'topological_path_exists' boolean.
   When false, you need strong architectural reasoning to link incidents.
5. NOISE ISOLATION. Observability failures (scrape errors, metric export failures,
   log pipeline issues) are NEVER grouped with data-plane or application faults.
6. EACH SCENARIO MUST HAVE A ROOT CAUSE. If you cannot identify a single root cause
   that explains all incidents in a scenario via a concrete propagation chain, the
   scenario must be split further.

Output EXACTLY ONE JSON object matching this schema:
{
  "causal_scenarios": [
    {
      "incident_indices": [integer, integer], // The IDs of the candidate incidents that form this scenario
      "confidence_score": float,
      "root_cause_region": string,
      "reasoning": string, // Detailed explanation of the causal chain
      "osi_layer_classification": string // The OSI architectural layer of the failure (e.g. 'Layer 3 - Network Routing', 'Layer 7 - Application Gateway')
    }
  ]
}"#;

        if std::env::var("HIVE_MIND_TEST_MODE").as_deref() == Ok("echo_prompt") {
            // Mock mode: Gemini perfectly splits the math clusters back into original scenarios.
            // Supports both compact payload ("incidents") and legacy payload ("candidate_incidents").
            let mut groups: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
            if let Ok(payload) = serde_json::from_str::<serde_json::Value>(grounding_payload_json) {
                // Try compact format first, then legacy
                let json_arr = payload.get("incidents").and_then(|v| v.as_array())
                    .or_else(|| payload.get("candidate_incidents").and_then(|v| v.as_array()));
                if let Some(arr) = json_arr {
                    for inc in arr {
                        if let Some(local_idx) = inc.get("id").and_then(|v| v.as_u64()).map(|v| v as usize) {
                            // Use correlation_id for grouping (legacy), or mock_scenario_id (compact test hook)
                            let scenario_id = if let Some(corr_id) = inc.get("correlation_id").and_then(|v| v.as_str()) {
                                let parts: Vec<&str> = corr_id.split('-').collect();
                                parts.last().unwrap_or(&"0").to_string()
                            } else if let Some(mock_id) = inc.get("_scenario").and_then(|v| v.as_str()) {
                                mock_id.to_string()
                            } else {
                                // Default: each incident is its own scenario
                                local_idx.to_string()
                            };
                            groups.entry(scenario_id).or_default().push(local_idx);
                        }
                    }
                }
            }
            
            let mut scenarios = Vec::new();
            for (_, indices) in groups {
                scenarios.push(CausalSubGraph {
                    incident_indices: indices,
                    confidence_score: 0.99,
                    root_cause_region: "mock-region".to_string(),
                    reasoning: "Mock scenario via echo_prompt".to_string(),
                    osi_layer_classification: Some("Layer 7 - Mock".to_string()),
                });
            }
            return Ok(CausalVerdict { causal_scenarios: scenarios });
        }

        let token = self.auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await?;

        let request_body = serde_json::json!({
            "systemInstruction": {
                "role": "system",
                "parts": [{ "text": system_instruction }]
            },
            "contents": [{
                "role": "user",
                "parts": [{ "text": grounding_payload_json }]
            }],
            "generationConfig": {
                "temperature": 0.0,
                "responseMimeType": "application/json"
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
                    if resp.status().is_success() { break resp; }
                    if retry_count >= 3 { anyhow::bail!("Vertex API error {}", resp.status()); }
                    retry_count += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1000 * (1 << retry_count))).await; // Increased backoff base
                }
                Err(e) => {
                    if retry_count >= 3 { return Err(anyhow::anyhow!("Vertex API error: {}", e)); }
                    retry_count += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1000 * (1 << retry_count))).await; // Increased backoff base
                }
            }
        };

        #[derive(Deserialize)]
        struct VertexResponse { candidates: Vec<Candidate> }
        #[derive(Deserialize)]
        struct Candidate { content: Content }
        #[derive(Deserialize)]
        struct Content { parts: Vec<Part> }
        #[derive(Deserialize)]
        struct Part { text: String }

        let resp_json: VertexResponse = res.json().await?;
        let text = resp_json.candidates.into_iter()
            .next().and_then(|c| c.content.parts.into_iter().next())
            .map(|p| p.text).unwrap_or_default();

        let verdict: CausalVerdict = serde_json::from_str(&text)
            .context(format!("Failed to parse JSON from Gemini: {}", text))?;

        Ok(verdict)
    }

    pub async fn generate_incident_narrative(&self, payload_json: &str) -> Result<String> {
        let system_instruction = r#"You are an Expert Incident Commander for a globally distributed enterprise system.
You are receiving a set of regional incidents that have ALREADY been mathematically verified to be causally linked into a single global incident.
Your task is NOT to verify causality, but to write a concise, one-paragraph diagnostic narrative summarizing the failure mode across the regions.

RULES:
1. Synthesize the errors into a clear technical narrative explaining what is failing across the impacted zones.
2. Explicitly cite the "bayesian_math_trace" (Probability, Linguistic Cosine, and Spatio-Temporal LLR) from the payload as the mathematical evidence confirming the linkage.
3. Keep it to a single paragraph. Be direct and technical.
4. Output EXACTLY ONE JSON object matching this schema:
{
  "narrative": "Your concise paragraph here."
}"#;

        if std::env::var("HIVE_MIND_TEST_MODE").as_deref() == Ok("echo_prompt") {
            return Ok("Mock narrative via echo_prompt (Auto-accepted)".to_string());
        }

        let token = self.auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await?;

        let request_body = serde_json::json!({
            "systemInstruction": {
                "role": "system",
                "parts": [{ "text": system_instruction }]
            },
            "contents": [{
                "role": "user",
                "parts": [{ "text": payload_json }]
            }],
            "generationConfig": {
                "temperature": 0.0,
                "responseMimeType": "application/json"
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
                    if resp.status().is_success() { break resp; }
                    if retry_count >= 3 { anyhow::bail!("Vertex API error {}", resp.status()); }
                    retry_count += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1000 * (1 << retry_count))).await;
                }
                Err(e) => {
                    if retry_count >= 3 { return Err(anyhow::anyhow!("Vertex API error: {}", e)); }
                    retry_count += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1000 * (1 << retry_count))).await;
                }
            }
        };

        #[derive(Deserialize)]
        struct VertexResponse { candidates: Vec<Candidate> }
        #[derive(Deserialize)]
        struct Candidate { content: Content }
        #[derive(Deserialize)]
        struct Content { parts: Vec<Part> }
        #[derive(Deserialize)]
        struct Part { text: String }

        let resp_json: VertexResponse = res.json().await?;
        let text = resp_json.candidates.into_iter()
            .next().and_then(|c| c.content.parts.into_iter().next())
            .map(|p| p.text).unwrap_or_default();

        #[derive(Deserialize)]
        struct NarrativeVerdict {
            narrative: String,
        }

        let verdict: NarrativeVerdict = serde_json::from_str(&text)
            .context(format!("Failed to parse JSON from Gemini: {}", text))?;

        Ok(verdict.narrative)
    }
}
