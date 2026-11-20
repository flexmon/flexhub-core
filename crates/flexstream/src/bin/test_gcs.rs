use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use bytes::Bytes;
use std::env;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Force GCP project environment variable (often required by object_store)
    env::set_var("GOOGLE_CLOUD_PROJECT", "my-gcp-project");

    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name("my-bucket")
        .build()?;
    
    let path = ObjectPath::from("data/level1-smac-stats-metrics/test.txt");
    let data = Bytes::from("hello world");
    
    match store.put(&path, data.into()).await {
        Ok(_) => println!("Success!"),
        Err(e) => println!("Error putting object: {:?}", e),
    }
    
    Ok(())
}
