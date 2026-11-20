#![cfg(feature = "integration-tests")]
use std::fs::File;
use std::io::Read;
use std::path::Path;
use serde_json::Value;
use flex_format::common::{gunzip, read_column_data_v2, FlexType};
use byteorder::{ByteOrder, LittleEndian};

/// Read a file into a byte vector.
fn read_file(path: &str) -> Vec<u8> {
    let mut file = File::open(path).unwrap_or_else(|_| panic!("Failed to open {}", path));
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).expect("Failed to read file");
    buf
}

#[test]
fn test_mfb_completeness() {
    let base_dir = "/tmp/standardization/test_mfb";
    
    // 1. Check Manifest
    let manifest_path = format!("{}/test_mfb.manifest.json", base_dir);
    assert!(Path::new(&manifest_path).exists(), "Manifest missing");
    let manifest_bytes = read_file(&manifest_path);
    let manifest: Value = serde_json::from_slice(&manifest_bytes).expect("Invalid JSON");
    
    assert_eq!(manifest["format"].as_str().unwrap(), "metricflex");
    assert_eq!(manifest["version"].as_u64().unwrap(), 1);
    assert_eq!(manifest["base"].as_str().unwrap(), "base.mfb.gz");
    assert!(manifest["shards"].as_array().unwrap().len() > 0, "No shards in manifest");
    
    println!("✓ Manifest correctly defines format, version, base, and shards.");

    // 2. Check Base File
    let base_path = format!("{}/base.mfb.gz", base_dir);
    assert!(Path::new(&base_path).exists(), "Base file missing");
    let base_compressed = read_file(&base_path);
    let base_bytes = gunzip(&base_compressed).expect("Failed to gunzip base file");
    
    // Header for SHD2 is 16 bytes
    assert!(base_bytes.len() >= 16, "Base file too small");
    let magic = &base_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Base file must be SHD2 magic");
    
    let col_count = LittleEndian::read_u16(&base_bytes[6..8]) as usize;
    let data_count = LittleEndian::read_u32(&base_bytes[12..16]) as usize;
    println!("✓ Base file SHD2: col_count={}, data_count={}", col_count, data_count);
    
    // Check SHD2 index
    let mut pos = 16;
    let mut names = Vec::new();
    for _ in 0..col_count {
        let name_hash = LittleEndian::read_u32(&base_bytes[pos..pos+4]);
        let type_code = base_bytes[pos+4];
        let data_offset = LittleEndian::read_u64(&base_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&base_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= base_bytes.len(), "Column out of bounds");
        names.push((name_hash, type_code, data_offset, data_length));
        pos += 24;
    }
    assert_eq!(names.len(), col_count, "Index parsed successfully");
    println!("✓ Base file column index valid. Found {} columns.", col_count);

    // 3. Check Shard File
    let shard_info = manifest["shards"][0].as_object().unwrap();
    let shard_filename = shard_info["file"].as_str().unwrap();
    let shard_path = format!("{}/{}", base_dir, shard_filename);
    assert!(Path::new(&shard_path).exists(), "Shard file missing: {}", shard_path);
    
    let shard_bytes = read_file(&shard_path);
    assert!(shard_bytes.len() >= 16, "Shard file too small");
    let magic = &shard_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Shard file must be SHD2 magic");
    
    let shard_col_count = LittleEndian::read_u16(&shard_bytes[6..8]) as usize;
    let shard_data_count = LittleEndian::read_u32(&shard_bytes[12..16]) as usize;
    let shard_epoch_count = LittleEndian::read_u32(&shard_bytes[8..12]) as usize;
    
    println!("✓ Shard file SHD2: col_count={}, epoch_count={}, data_count={}", shard_col_count, shard_epoch_count, shard_data_count);
    
    // Check SHD2 index for shard
    let mut pos = 16;
    for i in 0..shard_col_count {
        let name_hash = LittleEndian::read_u32(&shard_bytes[pos..pos+4]);
        let type_code = shard_bytes[pos+4];
        let data_offset = LittleEndian::read_u64(&shard_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&shard_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= shard_bytes.len(), "Shard column out of bounds");
        
        let col_compressed = &shard_bytes[data_offset..data_offset+data_length];
        let col_decompressed = gunzip(col_compressed).expect("Failed to gunzip shard column");
        
        // Ensure size modulo elements matches
        let ft = FlexType::from_u8(type_code).expect("Invalid type code");
        let element_size = ft.byte_size() * shard_epoch_count * shard_data_count;
        if type_code != 6 && type_code != 7 && type_code != 11 { // Not strings
            assert_eq!(col_decompressed.len(), element_size, "Column decompressed size mismatch for hash {}", name_hash);
        }
        pos += 24;
    }
    
    println!("✓ Shard file column index and data bounds verify successfully.");
}

#[test]
fn test_gfb_completeness() {
    let base_dir = "/tmp/standardization/test_gfb";
    
    // 1. Check Manifest
    let manifest_path = format!("{}/test_gfb.manifest.json", base_dir);
    assert!(Path::new(&manifest_path).exists(), "Manifest missing");
    let manifest_bytes = read_file(&manifest_path);
    let manifest: Value = serde_json::from_slice(&manifest_bytes).expect("Invalid JSON");
    
    assert_eq!(manifest["format"].as_str().unwrap(), "gfb");
    assert_eq!(manifest["version"].as_u64().unwrap(), 1);
    assert_eq!(manifest["base"].as_str().unwrap(), "base.gfb.gz");
    assert!(manifest["shards"].as_array().unwrap().len() > 0, "No shards in manifest");
    
    println!("✓ Manifest correctly defines format, version, base, and shards.");

    // 2. Check Base File
    let base_path = format!("{}/base.gfb.gz", base_dir);
    assert!(Path::new(&base_path).exists(), "Base file missing");
    let base_compressed = read_file(&base_path);
    let base_bytes = gunzip(&base_compressed).expect("Failed to gunzip base file");
    
    let magic = &base_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Base file must be SHD2 magic");
    
    let col_count = LittleEndian::read_u16(&base_bytes[6..8]) as usize;
    println!("✓ Base file SHD2: col_count={}", col_count);
    
    let mut pos = 16;
    for _ in 0..col_count {
        let name_hash = LittleEndian::read_u32(&base_bytes[pos..pos+4]);
        let data_offset = LittleEndian::read_u64(&base_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&base_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= base_bytes.len(), "Column out of bounds");
        pos += 24;
    }
    println!("✓ Base file column index valid.");

    // 3. Check Shard File
    let shard_info = manifest["shards"][0].as_object().unwrap();
    let shard_filename = shard_info["file"].as_str().unwrap();
    let shard_path = format!("{}/{}", base_dir, shard_filename);
    assert!(Path::new(&shard_path).exists(), "Shard file missing: {}", shard_path);
    
    let shard_bytes = read_file(&shard_path);
    let magic = &shard_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Shard file must be SHD2 magic");
    
    let shard_col_count = LittleEndian::read_u16(&shard_bytes[6..8]) as usize;
    println!("✓ Shard file col_count={}", shard_col_count);
    
    let mut pos = 16;
    for _ in 0..shard_col_count {
        let data_offset = LittleEndian::read_u64(&shard_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&shard_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= shard_bytes.len(), "Shard column out of bounds");
        pos += 24;
    }
    
    println!("✓ Shard file structure is valid.");
}

#[test]
fn test_h3f_completeness() {
    let base_dir = "/tmp/standardization/test_h3f";
    
    // 1. Check Manifest
    let manifest_path = format!("{}/test_h3f.manifest.json", base_dir);
    assert!(Path::new(&manifest_path).exists(), "Manifest missing");
    let manifest_bytes = read_file(&manifest_path);
    let manifest: Value = serde_json::from_slice(&manifest_bytes).expect("Invalid JSON");
    
    assert_eq!(manifest["format"].as_str().unwrap(), "h3flex");
    assert_eq!(manifest["version"].as_u64().unwrap(), 1);
    assert_eq!(manifest["base"].as_str().unwrap(), "base.h3f.gz");
    assert!(manifest["shards"].as_array().unwrap().len() > 0, "No shards in manifest");
    
    println!("✓ Manifest correctly defines format, version, base, and shards.");

    // 2. Check Base File
    let base_path = format!("{}/base.h3f.gz", base_dir);
    assert!(Path::new(&base_path).exists(), "Base file missing");
    let base_compressed = read_file(&base_path);
    let base_bytes = gunzip(&base_compressed).expect("Failed to gunzip base file");
    
    let magic = &base_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Base file must be SHD2 magic");
    
    let col_count = LittleEndian::read_u16(&base_bytes[6..8]) as usize;
    println!("✓ Base file SHD2: col_count={}", col_count);
    
    let mut pos = 16;
    for _ in 0..col_count {
        let name_hash = LittleEndian::read_u32(&base_bytes[pos..pos+4]);
        let data_offset = LittleEndian::read_u64(&base_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&base_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= base_bytes.len(), "Column out of bounds");
        pos += 24;
    }
    println!("✓ Base file column index valid.");

    // 3. Check Shard File
    let shard_info = manifest["shards"][0].as_object().unwrap();
    let shard_filename = shard_info["file"].as_str().unwrap();
    let shard_path = format!("{}/{}", base_dir, shard_filename);
    assert!(Path::new(&shard_path).exists(), "Shard file missing: {}", shard_path);
    
    let shard_bytes = read_file(&shard_path);
    let magic = &shard_bytes[0..4];
    assert_eq!(magic, b"SHD2", "Shard file must be SHD2 magic");
    
    let shard_col_count = LittleEndian::read_u16(&shard_bytes[6..8]) as usize;
    println!("✓ Shard file col_count={}", shard_col_count);
    
    let mut pos = 16;
    for _ in 0..shard_col_count {
        let data_offset = LittleEndian::read_u64(&shard_bytes[pos+8..pos+16]) as usize;
        let data_length = LittleEndian::read_u32(&shard_bytes[pos+16..pos+20]) as usize;
        assert!(data_offset + data_length <= shard_bytes.len(), "Shard column out of bounds");
        pos += 24;
    }
    
    println!("✓ Shard file structure is valid.");
}
