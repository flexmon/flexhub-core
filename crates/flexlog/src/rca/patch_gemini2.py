import re

with open('gemini.rs', 'r') as f:
    text = f.read()

# 1. Add `as_any` and `cluster_anomalies` to NarrativeEngine trait
trait_pattern = r'pub trait NarrativeEngine: Send \+ Sync \{.*?\n\}'
new_trait = '''pub trait NarrativeEngine: Send + Sync {
    /// Generate a narrative from a statistical profile and anomaly spark.
    async fn generate_narrative(
        &self,
        spark: &Anomaly,
        profile: &StatisticalProfile,
    ) -> Result<String>;

    async fn cluster_anomalies(&self, enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>>;
    
    fn as_any(&self) -> &dyn std::any::Any;
}'''
text = re.sub(trait_pattern, new_trait, text, flags=re.DOTALL)

# 2. Add as_any to VertexGeminiEngine and HeuristicEngine
# Note: They already have cluster_anomalies from the previous patch, but under impl ClusteringEngine
# Let's remove impl ClusteringEngine and move them under impl NarrativeEngine

# For VertexGeminiEngine
v_gemini_impl_pattern = r'(impl NarrativeEngine for VertexGeminiEngine \{)'
text = re.sub(v_gemini_impl_pattern, r'\1\n    fn as_any(&self) -> &dyn std::any::Any { self }', text)

# For HeuristicEngine
h_engine_impl_pattern = r'(impl NarrativeEngine for HeuristicEngine \{)'
text = re.sub(h_engine_impl_pattern, r'\1\n    fn as_any(&self) -> &dyn std::any::Any { self }\n    async fn cluster_anomalies(&self, _enriched_sparks_json: &str) -> Result<Vec<IncidentCluster>> { anyhow::bail!("Heuristic clustering not supported"); }', text)

# Remove the ClusteringEngine trait and impls from the end
text = re.sub(r'#\[async_trait::async_trait\]\npub trait ClusteringEngine.*?\}', '', text, flags=re.DOTALL)
text = re.sub(r'#\[async_trait::async_trait\]\nimpl ClusteringEngine for HeuristicEngine.*?\}', '', text, flags=re.DOTALL)

# Move the cluster_anomalies into impl NarrativeEngine for VertexGeminiEngine
v_gemini_cluster_pattern = r'#\[async_trait::async_trait\]\nimpl ClusteringEngine for VertexGeminiEngine \{(.*?)\}\n'
match = re.search(v_gemini_cluster_pattern, text, re.DOTALL)
if match:
    cluster_func_body = match.group(1)
    # inject into NarrativeEngine
    text = text.replace('        Ok(text)\n    }', f'        Ok(text)\n    }\n{cluster_func_body}')
    # remove the ClusteringEngine impl block
    text = text.replace(match.group(0), '')

with open('gemini.rs', 'w') as f:
    f.write(text)

print("gemini.rs updated again.")
