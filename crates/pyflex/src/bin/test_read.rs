#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = "gs://my-bucket/data/cluster_logs/cluster_logs-w1775405700.shd3";
    let (store, prefix) = pyflex::manifest::build_object_store(uri).unwrap();
    
    println!("Store list with prefix: {:?}", prefix);
    let mut list_stream = object_store::ObjectStore::list(store.as_ref(), Some(&prefix));
    use futures::StreamExt;
    let mut found = 0;
    while let Some(meta) = list_stream.next().await {
        println!("Found object: {:?}", meta);
        found += 1;
    }
    println!("Total objects listed: {}", found);
    Ok(())
}
