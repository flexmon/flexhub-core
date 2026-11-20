use anyhow::Result;
use reqwest::Client;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let auth = gcp_auth::provider().await?;
    let token = auth
        .token(&["https://www.googleapis.com/auth/cloud-platform"])
        .await?;

    let project_id = "my-gcp-project";

    let url = format!(
        "https://us-central1-aiplatform.googleapis.com/v1/projects/{}/locations/us-central1/\
         publishers/google/models/gemini-2.5-flash:generateContent",
        project_id
    );

    let prompt = "Hi, this is a test.";
    let payload = serde_json::json!({
        "contents": [{ "role": "user", "parts": [{ "text": prompt }] }],
        "generationConfig": {
            "temperature": 0.1,
            "maxOutputTokens": 100,
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "OBJECT",
                "properties": {
                    "clusters": { "type": "ARRAY", "items": { "type": "STRING" } }
                }
            }
        }
    });

    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
    println!("Sending request to URL: {}", url);
    match client.post(&url).header("Authorization", format!("Bearer {}", token.as_str())).json(&payload).send().await {
        Ok(resp) => {
            let status = resp.status();
            let body = resp.text().await?;
            println!("Status: {}\nBody: {}", status, body);
        }
        Err(e) => {
            println!("Reqwest Error: {:?}", e);
        }
    }
    Ok(())
}
