import re

with open('gemini.rs', 'r') as f:
    text = f.read()

cluster_func = '''
#[derive(Debug, Deserialize)]
pub struct IncidentCluster {
    pub incident_name: String,
    pub signatures: Vec<String>,
}

#[async_trait::async_trait]
pub trait ClusteringEngine: Send + Sync {
    async fn cluster_anomalies(&self, enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>>;
}

#[async_trait::async_trait]
impl ClusteringEngine for VertexGeminiEngine {
    async fn cluster_anomalies(&self, enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>> {
        let system_instruction = "You are an AIOps Site Reliability Engineer. Group concurrent regional errors into causal distributed systems incidents based on their signatures and host metadata. Return a JSON array mapping incident names to the signatures that belong to them.\\n\
            Output format:\\n\
            [ { \"incident_name\": \"...\", \"signatures\": [\"...\", \"...\"] } ]\\n\
            Only return valid JSON.";

        let user_content = format!("Active Regional Errors:\\n{}", enriched_sparks_json);

        let token = self.auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await
            .context("Failed to get GCP token for Vertex AI")?;

        let request_body = serde_json::json!({
            "systemInstruction": {
                "role": "system",
                "parts": [{ "text": system_instruction }]
            },
            "contents": [{
                "role": "user",
                "parts": [{ "text": user_content }]
            }],
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
                "maxOutputTokens": 1024
            }
        });

        let res = self.client.post(&self.endpoint_url)
            .bearer_auth(token.as_str())
            .json(&request_body)
            .send()
            .await
            .context("Vertex AI HTTP request failed")?;

        if !res.status().is_success() {
            let status = res.status();
            let body = res.text().await.unwrap_or_default();
            anyhow::bail!("Vertex API error {}: {}", status, body);
        }

        let resp_json: VertexResponse = res.json().await
            .context("Failed to parse Vertex AI response")?;

        let text = resp_json.candidates.into_iter()
            .next()
            .and_then(|c| c.content.parts.into_iter().next())
            .map(|p| p.text.trim().to_string())
            .unwrap_or_default();

        let clusters: Vec<IncidentCluster> = serde_json::from_str(&text)
            .context("Failed to parse Gemini JSON output into IncidentCluster")?;

        Ok(clusters)
    }
}

#[async_trait::async_trait]
impl ClusteringEngine for HeuristicEngine {
    async fn cluster_anomalies(&self, _enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>> {
        anyhow::bail!("Heuristic clustering not supported");
    }
}
'''

# Insert after NarrativeEngine implementations
insert_idx = text.find('// ── JSON Response Structs ──')
new_text = text[:insert_idx] + cluster_func + '\n' + text[insert_idx:]

with open('gemini.rs', 'w') as f:
    f.write(new_text)

print("gemini.rs updated.")
