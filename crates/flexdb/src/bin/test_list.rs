use object_store::local::LocalFileSystem;
use object_store::ObjectStore;
use futures::StreamExt;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    let root = std::path::PathBuf::from("test-data/streaming-metrics");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&root).unwrap());
    let mut list = store.list(None);
    while let Some(meta) = list.next().await {
        println!("Found: {}", meta.unwrap().location.as_ref());
    }
}
