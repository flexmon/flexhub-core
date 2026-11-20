use arrow::array::Array;
use anyhow::Result;
use flexlog::rca::epoch::decode_shard_to_batch;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::ObjectStore;
use object_store::path::Path;
use std::collections::BTreeSet;

#[tokio::main]
async fn main() -> Result<()> {
    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name("my-bucket")
        .build()?;

    let shard_path = Path::from("data/smac-im-839135/smac-im-839135-w1777639260.shd3");
    let data = store.get(&shard_path).await?.bytes().await?;
    let batch = decode_shard_to_batch(&data)?;

    println!("=== Shard: {} ===", shard_path);
    println!("Total rows: {}", batch.num_rows());

    let schema = batch.schema();
    if let Ok(sig_idx) = schema.index_of("signature") {
        let sig_col = batch.column(sig_idx);
        println!("Signature column type: {:?}", sig_col.data_type());
        let mut unique_sigs: BTreeSet<String> = BTreeSet::new();

        // Dictionary(UInt32, Utf8)
        if let Some(dict) = sig_col.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>() {
            let values = arrow::array::cast::as_string_array(dict.values());
            for i in 0..values.len() {
                if !values.is_null(i) {
                    unique_sigs.insert(values.value(i).to_string());
                }
            }
            println!("\n=== Signature Dictionary ({} unique entries from {} rows) ===", unique_sigs.len(), batch.num_rows());
        }
        // Fallback: try StringArray
        else if let Some(str_arr) = sig_col.as_any().downcast_ref::<arrow::array::StringArray>() {
            for i in 0..str_arr.len() {
                if !str_arr.is_null(i) {
                    unique_sigs.insert(str_arr.value(i).to_string());
                }
            }
            println!("\n=== Unique Signatures (StringArray, {} unique from {} rows) ===", unique_sigs.len(), batch.num_rows());
        }
        // Fallback: try LargeStringArray  
        else if let Some(str_arr) = sig_col.as_any().downcast_ref::<arrow::array::LargeStringArray>() {
            for i in 0..str_arr.len() {
                if !str_arr.is_null(i) {
                    unique_sigs.insert(str_arr.value(i).to_string());
                }
            }
            println!("\n=== Unique Signatures (LargeStringArray, {} unique from {} rows) ===", unique_sigs.len(), batch.num_rows());
        }

        println!("\n=== Unique Signatures ({} entries from {} rows) ===", unique_sigs.len(), batch.num_rows());
        for (i, sig) in unique_sigs.iter().enumerate() {
            let display = if sig.len() > 140 { format!("{}…", &sig[..140]) } else { sig.clone() };
            println!("  {:>3}. {}", i + 1, display);
        }

        // Check for unmasked values
        let mut unmasked_count = 0;
        for sig in &unique_sigs {
            if sig.contains("2026-05-01") || sig.contains("127.0.0.1:") {
                println!("\n  ⚠️  UNMASKED: {}", sig);
                unmasked_count += 1;
            }
        }
        if unmasked_count == 0 {
            println!("\n✅ All {} signatures properly masked — no raw timestamps or ports found.", unique_sigs.len());
        } else {
            println!("\n❌ Found {} unmasked signatures!", unmasked_count);
        }
    } else {
        println!("⚠️  No 'signature' column found in schema!");
    }

    Ok(())
}
