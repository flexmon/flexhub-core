use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use simd_json::prelude::*;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Cast any Arrow array to a plain `DataType::Utf8` StringArray.
///
/// This is critical for columns coming from the Avro decoder, which emits strings
/// as `Dictionary(UInt16, Utf8)`. That Arrow type maps to the legacy `DictString`
/// (u16-length) storage format in flex-format, which silently truncates strings
/// longer than 65535 bytes and produces corrupt UTF-8 in the resulting shards.
///
/// By casting to `DataType::Utf8` here, the encoder routes through `DictString32`
/// (u32-length offsets), which has no practical length limit.
fn cast_to_utf8(col: &ArrayRef) -> Result<ArrayRef> {
    if col.data_type() == &DataType::Utf8 {
        return Ok(col.clone());
    }
    Ok(cast(col.as_ref(), &DataType::Utf8)
        .context("failed to cast column to Utf8")?)
}

/// Cast a List(Float32) column into a Dictionary(UInt32, FixedSizeList(Float16, 384))
/// column, which is the required storage schema for embeddings in MFB.
fn cast_embedding_to_dict_f16(col: &ArrayRef) -> Result<ArrayRef> {
    use arrow::array::*;
    use arrow::datatypes::*;
    use half::f16;
    
    // If it's already a Dictionary, return as-is
    if let DataType::Dictionary(_, _) = col.data_type() {
        return Ok(col.clone());
    }

    let list_arr = col.as_any().downcast_ref::<ListArray>()
        .context("embedding column is not a ListArray")?;
        
    let f32_values = list_arr.values().as_any().downcast_ref::<Float32Array>()
        .context("embedding values are not Float32Array")?;
        
    let num_rows = list_arr.len();
    let mut f16_builder = Float16Builder::with_capacity(num_rows * 384);
    
    for i in 0..num_rows {
        if list_arr.is_null(i) {
            for _ in 0..384 {
                f16_builder.append_null();
            }
        } else {
            let start = list_arr.value_offsets()[i] as usize;
            let end = list_arr.value_offsets()[i+1] as usize;
            let len = end - start;
            
            for j in 0..384 {
                if j < len {
                    if f32_values.is_null(start + j) {
                        f16_builder.append_null();
                    } else {
                        let val = f32_values.value(start + j);
                        f16_builder.append_value(f16::from_f32(val));
                    }
                } else {
                    f16_builder.append_value(f16::from_f32(0.0));
                }
            }
        }
    }
    
    let f16_arr = f16_builder.finish();
    let fsl_field = Arc::new(Field::new("item", DataType::Float16, true));
    let fsl_arr = FixedSizeListArray::try_new(fsl_field, 384, Arc::new(f16_arr), list_arr.nulls().cloned())?;
    
    // Create an identity dictionary where indices are 0..num_rows
    let mut keys_builder = UInt32Builder::with_capacity(num_rows);
    for i in 0..num_rows {
        if list_arr.is_null(i) {
            keys_builder.append_null();
        } else {
            keys_builder.append_value(i as u32);
        }
    }
    let keys_arr = keys_builder.finish();
    
    let dict_arr = DictionaryArray::<UInt32Type>::try_new(keys_arr, Arc::new(fsl_arr))?;
    Ok(Arc::new(dict_arr))
}

/// Flattens the nested `statistical_profile` struct from an IncidentVector
/// and serializes complex nested arrays (Option B design) to highly compressible JSON strings.
///
/// The Avro decoder emits `statistical_profile` as a Utf8 JSON string, not a StructArray.
/// This stage parses the JSON and extracts fields into top-level Arrow columns.
pub struct RegionalIncidentFlattenStage;

#[async_trait]
impl Stage for RegionalIncidentFlattenStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();
        
        let zone_id_col = batch.column(batch.schema().index_of("zone_id")?).clone();
        let epoch_col = batch.column(batch.schema().index_of("epoch")?).clone();
        let embedding_col = cast_embedding_to_dict_f16(&batch.column(batch.schema().index_of("anomaly_embedding")?).clone())?;
        let blast_radius_col = batch.column(batch.schema().index_of("blast_radius")?).clone();
        let confidence_col = batch.column(batch.schema().index_of("confidence")?).clone();
        
        // Cast Avro-decoded string columns to plain Utf8 to ensure DictString32 encoding.
        // Avro emits these as Dictionary(UInt16, Utf8) which uses u16 length offsets
        // and silently truncates any string ≥ 65536 bytes, corrupting the shard.
        let correlation_id_col = cast_to_utf8(&batch.column(batch.schema().index_of("correlation_id")?).clone())?;
        let rca_narrative_col = cast_to_utf8(&batch.column(batch.schema().index_of("rca_narrative")?).clone())?;
        let correlation_math_json_col = cast_to_utf8(&batch.column(batch.schema().index_of("correlation_math_json")?).clone())?;
        let cosine_threshold_col = batch.column(batch.schema().index_of("cosine_threshold")?).clone();
        let rerank_model_col = cast_to_utf8(&batch.column(batch.schema().index_of("rerank_model")?).clone())?;
        let rerank_threshold_col = batch.column(batch.schema().index_of("rerank_threshold")?).clone();
        let rerank_confidence_col = batch.column(batch.schema().index_of("rerank_confidence")?).clone();
        
        // statistical_profile arrives as Utf8 JSON from the Avro decoder.
        // Parse each row's JSON to extract sub-fields.
        let profile_col = batch.column(batch.schema().index_of("statistical_profile")?);
        
        let mut spark_host_b   = arrow::array::StringBuilder::new();
        let mut spark_error_b  = arrow::array::StringBuilder::new();
        let mut fire_host_b    = arrow::array::StringBuilder::new();
        let mut fire_error_b   = arrow::array::StringBuilder::new();
        let mut fire_pct_vals  = Vec::<f32>::with_capacity(num_rows);
        let mut hosts_json_b   = arrow::array::StringBuilder::new();
        let mut severity_json_b = arrow::array::StringBuilder::new();
        let mut err_dist_json_b = arrow::array::StringBuilder::new();
        let mut cascade_json_b  = arrow::array::StringBuilder::new();

        // Try StructArray first (unit-test path), then fall back to JSON string (production Avro path)
        if let Some(profile_struct) = profile_col.as_any().downcast_ref::<arrow::array::StructArray>() {
            // StructArray path — unit tests or pre-decoded schemas
            // Cast all string sub-columns to plain Utf8 to enforce DictString32 encoding.
            let spark_host_arr  = cast_to_utf8(profile_struct.column_by_name("spark_host").context("missing spark_host")?)?;
            let spark_error_arr = cast_to_utf8(profile_struct.column_by_name("spark_error").context("missing spark_error")?)?;
            let fire_host_arr   = cast_to_utf8(profile_struct.column_by_name("fire_host").context("missing fire_host")?)?;
            let fire_error_arr  = cast_to_utf8(profile_struct.column_by_name("fire_error").context("missing fire_error")?)?;
            let fire_pct_arr = profile_struct.column_by_name("fire_pct").context("missing fire_pct")?.clone();

            let hosts_affected = profile_struct.column_by_name("hosts_affected").context("missing hosts_affected")?;
            let severity_mix = profile_struct.column_by_name("severity_mix").context("missing severity_mix")?;
            let error_distribution = profile_struct.column_by_name("error_distribution").context("missing error_distribution")?;
            let temporal_cascade = profile_struct.column_by_name("temporal_cascade").context("missing temporal_cascade")?;

            // Re-use the struct columns directly — all strings declared as Utf8
            let fields = vec![
                Field::new("zone_id", zone_id_col.data_type().clone(), true),
                Field::new("epoch", epoch_col.data_type().clone(), true),
                Field::new("anomaly_embedding", embedding_col.data_type().clone(), true),
                Field::new("blast_radius", blast_radius_col.data_type().clone(), true),
                Field::new("confidence", confidence_col.data_type().clone(), true),
                Field::new("spark_host", DataType::Utf8, true),
                Field::new("spark_error", DataType::Utf8, true),
                Field::new("fire_host", DataType::Utf8, true),
                Field::new("fire_error", DataType::Utf8, true),
                Field::new("fire_pct", fire_pct_arr.data_type().clone(), true),
                Field::new("hosts_affected_json", DataType::Utf8, true),
                Field::new("severity_mix_json", DataType::Utf8, true),
                Field::new("error_distribution_json", DataType::Utf8, true),
                Field::new("temporal_cascade_json", DataType::Utf8, true),
                Field::new("correlation_id", DataType::Utf8, true),
                Field::new("rca_narrative", DataType::Utf8, true),
                Field::new("correlation_math_json", DataType::Utf8, true),
                Field::new("cosine_threshold", cosine_threshold_col.data_type().clone(), true),
                Field::new("rerank_model", DataType::Utf8, true),
                Field::new("rerank_threshold", rerank_threshold_col.data_type().clone(), true),
                Field::new("rerank_confidence", rerank_confidence_col.data_type().clone(), true),
                Field::new("correlation_math_json", correlation_math_json_col.data_type().clone(), true),
            ];

            for i in 0..num_rows {
                hosts_json_b.append_value(extract_json_str(hosts_affected, i)?);
                severity_json_b.append_value(extract_json_str(severity_mix, i)?);
                err_dist_json_b.append_value(extract_json_str(error_distribution, i)?);
                cascade_json_b.append_value(extract_json_str(temporal_cascade, i)?);
            }

            let out_schema = Arc::new(Schema::new(fields));
            let out_batch = RecordBatch::try_new(out_schema, vec![
                zone_id_col, epoch_col, embedding_col, blast_radius_col, confidence_col,
                spark_host_arr, spark_error_arr,
                fire_host_arr, fire_error_arr, fire_pct_arr,
                Arc::new(hosts_json_b.finish()) as ArrayRef,
                Arc::new(severity_json_b.finish()) as ArrayRef,
                Arc::new(err_dist_json_b.finish()) as ArrayRef,
                Arc::new(cascade_json_b.finish()) as ArrayRef,
                correlation_id_col.clone(),
                rca_narrative_col.clone(),
                correlation_math_json_col.clone(),
                cosine_threshold_col.clone(),
                rerank_model_col.clone(),
                rerank_threshold_col.clone(),
                rerank_confidence_col.clone(),
            ])?;

            return Ok(vec![StageBatch::new(out_batch, input.epoch)]);
        }

        
        // JSON string path — production Avro decoder
        let profile_str = profile_col.as_any().downcast_ref::<StringArray>()
            .context("statistical_profile is neither StructArray nor StringArray")?;

        let mut json_buf = Vec::with_capacity(4096);
        let mut tmp_buf = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if profile_str.is_null(i) {
                spark_host_b.append_value("");
                spark_error_b.append_value("");
                fire_host_b.append_value("");
                fire_error_b.append_value("");
                fire_pct_vals.push(0.0);
                hosts_json_b.append_value("null");
                severity_json_b.append_value("null");
                err_dist_json_b.append_value("null");
                cascade_json_b.append_value("null");
                continue;
            }

            json_buf.clear();
            json_buf.extend_from_slice(profile_str.value(i).as_bytes());
            
            let parsed: Result<serde_json::Value, _> = serde_json::from_slice(&json_buf);
            match parsed {
                Ok(ref val) => {
                    spark_host_b.append_value(
                        val.get("spark_host").and_then(|v| v.as_str()).unwrap_or("")
                    );
                    spark_error_b.append_value(
                        val.get("spark_error").and_then(|v| v.as_str()).unwrap_or("")
                    );
                    fire_host_b.append_value(
                        val.get("fire_host").and_then(|v| v.as_str()).unwrap_or("")
                    );
                    fire_error_b.append_value(
                        val.get("fire_error").and_then(|v| v.as_str()).unwrap_or("")
                    );
                    fire_pct_vals.push(
                        val.get("fire_pct").and_then(|v| v.as_f64()).unwrap_or(0.0) as f32
                    );
                    
                    // Complex nested fields → pass through as JSON strings
                    if let Some(v) = val.get("hosts_affected") {
                        tmp_buf.clear();
                        let _ = serde_json::to_writer(&mut tmp_buf, v);
                        hosts_json_b.append_value(std::str::from_utf8(&tmp_buf).unwrap_or("null"));
                    } else {
                        hosts_json_b.append_value("null");
                    }
                    if let Some(v) = val.get("severity_mix") {
                        tmp_buf.clear();
                        let _ = serde_json::to_writer(&mut tmp_buf, v);
                        severity_json_b.append_value(std::str::from_utf8(&tmp_buf).unwrap_or("null"));
                    } else {
                        severity_json_b.append_value("null");
                    }
                    if let Some(v) = val.get("error_distribution") {
                        tmp_buf.clear();
                        let _ = serde_json::to_writer(&mut tmp_buf, v);
                        err_dist_json_b.append_value(std::str::from_utf8(&tmp_buf).unwrap_or("null"));
                    } else {
                        err_dist_json_b.append_value("null");
                    }
                    if let Some(v) = val.get("temporal_cascade") {
                        tmp_buf.clear();
                        let _ = serde_json::to_writer(&mut tmp_buf, v);
                        cascade_json_b.append_value(std::str::from_utf8(&tmp_buf).unwrap_or("null"));
                    } else {
                        cascade_json_b.append_value("null");
                    }
                }
                Err(_) => {
                    spark_host_b.append_value("");
                    spark_error_b.append_value("");
                    fire_host_b.append_value("");
                    fire_error_b.append_value("");
                    fire_pct_vals.push(0.0);
                    hosts_json_b.append_value("null");
                    severity_json_b.append_value("null");
                    err_dist_json_b.append_value("null");
                    cascade_json_b.append_value("null");
                }
            }
        }

        let fields = vec![
            Field::new("zone_id", zone_id_col.data_type().clone(), true),
            Field::new("epoch", epoch_col.data_type().clone(), true),
            Field::new("blast_radius", blast_radius_col.data_type().clone(), true),
            Field::new("confidence", confidence_col.data_type().clone(), true),
            Field::new("spark_host", DataType::Utf8, true),
            Field::new("spark_error", DataType::Utf8, true),
            Field::new("fire_host", DataType::Utf8, true),
            Field::new("fire_error", DataType::Utf8, true),
            Field::new("fire_pct", DataType::Float32, true),
            Field::new("hosts_affected_json", DataType::Utf8, true),
            Field::new("severity_mix_json", DataType::Utf8, true),
            Field::new("error_distribution_json", DataType::Utf8, true),
            Field::new("temporal_cascade_json", DataType::Utf8, true),
            Field::new("anomaly_embedding", embedding_col.data_type().clone(), true),
            Field::new("correlation_id", correlation_id_col.data_type().clone(), true),
            Field::new("rca_narrative", rca_narrative_col.data_type().clone(), true),
            Field::new("correlation_math_json", correlation_math_json_col.data_type().clone(), true),
            Field::new("cosine_threshold", cosine_threshold_col.data_type().clone(), true),
            Field::new("rerank_model", rerank_model_col.data_type().clone(), true),
            Field::new("rerank_threshold", rerank_threshold_col.data_type().clone(), true),
            Field::new("rerank_confidence", rerank_confidence_col.data_type().clone(), true),
        ];

        let out_schema = Arc::new(Schema::new(fields));
        let out_batch = RecordBatch::try_new(out_schema, vec![
            zone_id_col, epoch_col, blast_radius_col, confidence_col,
            Arc::new(spark_host_b.finish())      as ArrayRef,
            Arc::new(spark_error_b.finish())     as ArrayRef,
            Arc::new(fire_host_b.finish())       as ArrayRef,
            Arc::new(fire_error_b.finish())      as ArrayRef,
            Arc::new(arrow::array::Float32Array::from(fire_pct_vals)) as ArrayRef,
            Arc::new(hosts_json_b.finish())      as ArrayRef,
            Arc::new(severity_json_b.finish())   as ArrayRef,
            Arc::new(err_dist_json_b.finish())   as ArrayRef,
            Arc::new(cascade_json_b.finish())    as ArrayRef,
            embedding_col,
            correlation_id_col.clone(),
            rca_narrative_col.clone(),
            correlation_math_json_col.clone(),
            cosine_threshold_col.clone(),
            rerank_model_col.clone(),
            rerank_threshold_col.clone(),
            rerank_confidence_col.clone(),
        ])?;

        Ok(vec![StageBatch::new(out_batch, input.epoch)])
    }

    fn name(&self) -> &str { "regional_incident_flatten" }
}

fn extract_json_str(arr: &Arc<dyn Array>, idx: usize) -> Result<String> {
    if arr.is_null(idx) {
        return Ok("null".to_string());
    }
    
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", arr.data_type().clone(), true)])),
        vec![arr.clone()]
    )?;
    
    let mut buf = Vec::new();
    {
        let mut writer = arrow_json::ArrayWriter::new(&mut buf);
        writer.write(&batch)?;
        writer.finish()?;
    }
    
    let json_str = String::from_utf8(buf)?;
    let parsed: serde_json::Value = serde_json::from_str(&json_str)?;
    
    if let Some(arr_val) = parsed.as_array() {
        if let Some(row_val) = arr_val.get(idx) {
            if let Some(obj) = row_val.as_object() {
                if let Some(v_val) = obj.get("v") {
                    return Ok(serde_json::to_string(v_val)?);
                }
            }
        }
    }
    Ok("null".to_string())
}
