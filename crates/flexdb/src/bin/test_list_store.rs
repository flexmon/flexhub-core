use flexdb::storage::FlexStore;

#[tokio::main]
async fn main() {
    let store = FlexStore::from_uri("test-data/streaming-metrics").unwrap();
    let timestamps = vec![1774313100];
    let prefix = "streaming-metrics-w";
    let files = store.list_by_timestamps("", prefix, &timestamps, "shard").await.unwrap();
    println!("Found {} files via list_by_timestamps", files.len());
    for f in files {
        println!("File: {}", f);
    }
}
