use flexlog::embed::LogEmbedder;
use flexlog::rca::correlation::cosine_similarity;

fn main() {
    let embedder = LogEmbedder::new().unwrap();
    
    let msg1 = "CRITICAL: Downstream connection pool exhausted trying to reconnect to failed cache node";
    let msg2 = "CRITICAL: Sentinel quorum lost resulting in split-brain master promotion";
    
    let emb1 = embedder.embed_batch(&[msg1]).unwrap().pop().unwrap();
    let emb2 = embedder.embed_batch(&[msg2]).unwrap().pop().unwrap();
    
    let sim = cosine_similarity(&emb1, &emb2);
    println!("Cosine similarity: {}", sim);
}
