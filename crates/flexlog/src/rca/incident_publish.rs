//! Incident Publisher — publishes generic RCA Incident Vectors to a Kafka topic.
//!
//! Connection details (bootstrap servers, TLS/SASL, OAUTHBEARER tokens, and the
//! schema-registry URL) are resolved through the registered
//! [`flexstream_kafka_client::KafkaAuthProvider`]. With no provider registered,
//! the generic provider reads the `KAFKA_*` environment variables.
use anyhow::{Context, Result};
use apache_avro::schema::Schema;
use apache_avro::types::Record;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use tracing::{error, info, warn};

use crate::config::RcaConfig;
use super::anomaly::Anomaly;
use super::profiler::StatisticalProfile;
use flexstream_kafka_client::{
    build_producer_config, kafka_auth_provider, KafkaProducerConfig, KafkaRole, KafkaTarget,
    OAuthContext,
};

pub const AVAIL_SCHEMA: &str = r#"
{
	"type": "record",
	"name": "IncidentVector",
	"namespace": "flexlog",
	"fields": [
		{ "name": "correlation_id", "type": "string", "default": "" },
		{ "name": "rca_narrative", "type": ["null", "string"], "default": null },
		{ "name": "spark_message", "type": ["null", "string"], "default": null },
		{ "name": "zone_id", "type": "string" },
		{ "name": "domain", "type": "string", "default": "Unknown" },
		{ "name": "layer", "type": "string", "default": "DataPlane" },
		{ "name": "epoch", "type": "long" },
		{ "name": "anomaly_embedding", "type": { "type": "array", "items": "float" }, "doc": "384-dimensional dense semantic float vector" },
		{
			"name": "statistical_profile",
			"type": {
				"type": "record",
				"name": "StatisticalProfile",
				"fields": [
					{ "name": "total_events", "type": "long", "default": 0 },
					{ "name": "spark_host", "type": "string" },
					{ "name": "spark_error", "type": "string" },
					{ "name": "fire_host", "type": "string" },
					{ "name": "fire_error", "type": "string" },
					{ "name": "fire_pct", "type": "float" },
					{ "name": "hosts_affected", "type": { "type": "array", "items": "string" } },
					{ "name": "severity_mix", "type": { "type": "map", "values": "long" } },
					{ "name": "error_distribution", "type": { "type": "array", "items": { "type": "record", "name": "ErrorFrequency", "fields": [ { "name": "signature", "type": "string" }, { "name": "count", "type": "long" }, { "name": "hosts_affected", "type": "long" }, { "name": "max_severity", "type": "int" }, { "name": "pct", "type": "float" } ] } } },
					{ "name": "temporal_cascade", "type": { "type": "array", "items": { "type": "record", "name": "CascadeEntry", "fields": [ { "name": "host", "type": "string" }, { "name": "signature", "type": "string" }, { "name": "first_seen_ns", "type": "long" } ] } } },
					{ "name": "dependency_graph", "type": { "type": "array", "items": "string" } },
					{ "name": "causal_edges", "type": { "type": "array", "items": "string" } }
				]
			}
		},
		{ "name": "blast_radius", "type": "int" },
		{ "name": "severity", "type": "int", "default": 4 },
		{ "name": "confidence", "type": "float" },
		{ "name": "cosine_threshold", "type": "float", "default": 0.50 },
		{ "name": "rerank_model", "type": ["null", "string"], "default": null },
		{ "name": "rerank_threshold", "type": "float", "default": 0.0 },
		{ "name": "rerank_confidence", "type": "float", "default": 0.0 },
		{ "name": "correlation_math_json", "type": ["null", "string"], "default": null }
	]
}
"#;

pub struct IncidentProducer {
    producer: Option<FutureProducer<OAuthContext>>,
    topic: String,
    schema: Schema,
    key_schema_id: Option<i32>,
    value_schema_id: Option<i32>,
    gcs_mock: Option<std::sync::Arc<dyn object_store::ObjectStore>>,
    gcs_prefix: String,
    mock_buffer: tokio::sync::Mutex<Option<(i64, Vec<serde_json::Value>)>>,
}

impl IncidentProducer {
    pub async fn new(
        env_or_brokers: &str,
        topic: &str,
        username: &str,
        password: &str,
    ) -> Result<Self> {
        // Resolve bootstrap servers, security/SASL config, OAUTHBEARER setup, and
        // the schema-registry URL through the registered provider. The core passes
        // the opaque environment/broker string and any credentials; the provider
        // interprets them (generic provider reads KAFKA_* env vars instead).
        let target = KafkaTarget {
            role: Some(KafkaRole::Sink),
            env: env_or_brokers.to_string(),
            stream_id: Some(topic.to_string()),
            topic: Some(topic.to_string()),
            username: (!username.is_empty()).then(|| username.to_string()),
            password: (!password.is_empty() && password != "mock").then(|| password.to_string()),
        };
        let mut conn = kafka_auth_provider()
            .resolve(&target)
            .await
            .context("Failed to resolve incident-bus Kafka connection")?;
        let resolved_brokers = conn.bootstrap_servers.clone();
        let schema_registry_url = conn.schema_registry_url.clone();
        let oauth_ctx = conn.build_context();

        let mut client_config = build_producer_config(
            &conn.connection_config,
            &KafkaProducerConfig {
                compression: "lz4".into(),
                batch_size_bytes: 1_000_000,
                linger_ms: 1000,
                acks: "1".into(),
                max_in_flight: 50,
                buffer_memory_bytes: 128_000_000,
                ..Default::default()
            },
        );
        client_config.set("message.timeout.ms", "5000");

        let producer: FutureProducer<OAuthContext> = client_config
            .create_with_context(oauth_ctx)
            .context("Failed to create incident-bus Kafka producer")?;

        let _schema = Schema::parse_str(AVAIL_SCHEMA).context("Failed to parse Avro SCHEMA")?;

        let mut key_schema_id = None;
        let mut value_schema_id = None;

        if let Some(registry_url) = schema_registry_url.as_deref() {
            let client = reqwest::Client::builder()
                .danger_accept_invalid_certs(true)
                .timeout(std::time::Duration::from_secs(10))
                .build()?;

            let key_url = format!("{}/subjects/{}-key/versions/latest", registry_url, topic);
            if let Ok(resp) = client.get(&key_url).send().await {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(id) = json.get("id").and_then(|v| v.as_i64()) {
                        key_schema_id = Some(id as i32);
                        info!("Resolved key schema ID: {}", id);
                    }
                }
            }

            let val_url = format!("{}/subjects/{}-value/versions/latest", registry_url, topic);
            if let Ok(resp) = client.get(&val_url).send().await {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(id) = json.get("id").and_then(|v| v.as_i64()) {
                        value_schema_id = Some(id as i32);
                        info!("Resolved value schema ID: {}", id);
                    }
                }
            }
        }
        info!("Initialized incident-bus producer (brokers: {}, topic: {})", resolved_brokers, topic);

        Ok(Self {
            producer: Some(producer),
            topic: topic.to_string(),
            schema: Schema::parse_str(AVAIL_SCHEMA)?,
            key_schema_id: key_schema_id.or(Some(1)),
            value_schema_id: value_schema_id.or(Some(2)),
            gcs_mock: None,
            gcs_prefix: String::new(),
            mock_buffer: tokio::sync::Mutex::new(None),
        })
    }

    pub fn new_mock(store: std::sync::Arc<dyn object_store::ObjectStore>, prefix: &str) -> Result<Self> {
        Ok(Self {
            producer: None,
            topic: "mock".into(),
            schema: Schema::parse_str(AVAIL_SCHEMA)?,
            key_schema_id: None,
            value_schema_id: None,
            gcs_mock: Some(store),
            gcs_prefix: prefix.to_string(),
            mock_buffer: tokio::sync::Mutex::new(None),
        })
    }

    pub async fn publish_incident(
        &self,
        correlation_id: &str,
        rca_narrative: Option<&str>,
        spark_message: Option<&str>,
        severity: i32,
        zone_id: &str,
        domain: &str,
        layer: &str,
        epoch_ts: i64,
        anomaly: &Anomaly,
        profile: &StatisticalProfile,
        config: &RcaConfig,
        correlation_math_json: Option<String>,
    ) {
        if let Some(store) = &self.gcs_mock {
        let confidence = if profile.total_events > 0 {
            (profile.fire_pct / 100.0).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let (rerank_model, rerank_threshold, rerank_confidence) = if config.rerank_enabled {
            (Some("JINA-reranker-v1-turbo-en".to_string()), config.rerank_threshold, confidence)
        } else {
            (None, 0.0, 0.0)
        };
        let anomaly_embedding_json = serde_json::to_string(&anomaly.embedding).unwrap_or_else(|_| "[]".to_string());

            let payload = serde_json::json!({
                "correlation_id": correlation_id,
                "rca_narrative": rca_narrative,
                "spark_message": spark_message,
                "severity": severity,
                "zone_id": zone_id,
                "domain": domain,
                "layer": layer,
                "epoch": epoch_ts,
                "blast_radius": profile.hosts.len() as i32,
                "confidence": confidence,
                "spark_host": profile.spark_host,
                "spark_error": profile.spark_error,
                "fire_host": profile.fire_host,
                "fire_error": profile.fire_error,
                "fire_pct": profile.fire_pct,
                "hosts_affected_json": serde_json::to_string(&profile.hosts).unwrap_or_else(|_| "[]".to_string()),
                "temporal_cascade_json": serde_json::to_string(&profile.temporal_cascade).unwrap_or_else(|_| "[]".to_string()),
                "error_distribution_json": serde_json::to_string(&profile.error_distribution).unwrap_or_else(|_| "[]".to_string()),
                "severity_mix_json": serde_json::to_string(&profile.severity_mix).unwrap_or_else(|_| "{}".to_string()),
                "anomaly_embedding": anomaly_embedding_json,
                "correlation_math_json": correlation_math_json.clone(),
                "cosine_threshold": config.graph_min_semantic_cosine,
                "rerank_model": rerank_model,
                "rerank_threshold": rerank_threshold,
                "rerank_confidence": rerank_confidence
            });

            let mut guard = self.mock_buffer.lock().await;
            let mut flush_old = false;
            
            if let Some((current_epoch, _)) = &*guard {
                if *current_epoch != epoch_ts {
                    flush_old = true;
                }
            }
            
            if flush_old {
                if let Some((old_epoch, old_records)) = guard.take() {
                    self.flush_mock_batch(store, old_epoch, old_records).await;
                }
            }
            
            if guard.is_none() {
                *guard = Some((epoch_ts, Vec::new()));
            }

            if let Some((_, records)) = guard.as_mut() {
                records.push(payload);
            }
            return;
        }

        // Attempt to encode as Avro.
        let payload = match self.encode_avro(correlation_id, rca_narrative, spark_message, severity, zone_id, domain, layer, epoch_ts, anomaly, profile, config, correlation_math_json) {
            Ok(bytes) => bytes,
            Err(e) => {
                error!("Failed to avro-encode incident vector: {}", e);
                return;
            }
        };

        // Publish to Kafka.
        let mut encoded_key = Vec::new();
        if let Some(id) = self.key_schema_id {
            if let Ok(datum) = apache_avro::to_avro_datum(&Schema::String, apache_avro::types::Value::String(zone_id.to_string())) {
                encoded_key.push(0x00);
                encoded_key.extend_from_slice(&(id as u32).to_be_bytes());
                encoded_key.extend_from_slice(&datum);
            } else {
                encoded_key.extend_from_slice(zone_id.as_bytes());
            }
        } else {
            encoded_key.extend_from_slice(zone_id.as_bytes());
        }

        let mut encoded_val = Vec::new();
        if let Some(id) = self.value_schema_id {
            encoded_val.push(0x00);
            encoded_val.extend_from_slice(&(id as u32).to_be_bytes());
            encoded_val.extend_from_slice(&payload);
        } else {
            encoded_val.extend_from_slice(&payload);
        }

        let record = FutureRecord::to(&self.topic)
            .key(&encoded_key)
            .payload(&encoded_val);

        if let Some(producer) = &self.producer {
            match producer.send(record, Duration::from_secs(0)).await {
                Ok(_) => {
                    info!("Successfully published IncidentVector to incident-bus topic: {}", self.topic);
                }
                Err((e, _)) => {
                    error!("Kafka error: failed to publish incident vector: {}", e);
                }
            }
        }
    }

    /// Publish an ongoing incident directly from a pre-built JSON payload.
    /// Used by the unified IncidentCache path — zero re-profiling.
    pub async fn publish_ongoing_from_json(
        &self,
        correlation_id: &str,
        epoch_ts: i64,
        payload: serde_json::Value,
    ) {
        if let Some(store) = &self.gcs_mock {
            let mut guard = self.mock_buffer.lock().await;
            let mut flush_old = false;

            if let Some((current_epoch, _)) = &*guard {
                if *current_epoch != epoch_ts {
                    flush_old = true;
                }
            }

            if flush_old {
                if let Some((old_epoch, old_records)) = guard.take() {
                    self.flush_mock_batch(store, old_epoch, old_records).await;
                }
            }

            if guard.is_none() {
                *guard = Some((epoch_ts, Vec::new()));
            }

            if let Some((_, records)) = guard.as_mut() {
                records.push(payload);
            }
            return;
        }

        // For Kafka publishing, we'd need Avro encoding — ongoing incidents
        // go through the same mock path for now.
        warn!("publish_ongoing_from_json: Kafka Avro path not yet implemented for ongoing incidents. correlation_id={}", correlation_id);
    }

    fn encode_avro(
        &self,
        correlation_id: &str,
        rca_narrative: Option<&str>,
        spark_message: Option<&str>,
        severity: i32,
        zone_id: &str,
        domain: &str,
        layer: &str,
        epoch_ts: i64,
        anomaly: &Anomaly,
        profile: &StatisticalProfile,
        config: &RcaConfig,
        correlation_math_json: Option<String>,
    ) -> Result<Vec<u8>> {
        let mut record = Record::new(&self.schema).unwrap();

        record.put("correlation_id", correlation_id.to_string());
        if let Some(n) = rca_narrative {
            record.put("rca_narrative", apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::String(n.to_string()))));
        } else {
            record.put("rca_narrative", apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)));
        }
        if let Some(m) = spark_message {
            record.put("spark_message", apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::String(m.to_string()))));
        } else {
            record.put("spark_message", apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)));
        }
        record.put("severity", apache_avro::types::Value::Int(severity));
        record.put("zone_id", zone_id.to_string());
        record.put("domain", domain.to_string());
        record.put("layer", layer.to_string());
        record.put("epoch", epoch_ts);

        let embedding = anomaly.embedding.iter().map(|f| apache_avro::types::Value::Float(*f)).collect::<Vec<_>>();
        record.put("anomaly_embedding", apache_avro::types::Value::Array(embedding));

        // find the inner StatisticalProfile schema.
        let mut profile_record = None;
        if let Schema::Record(schema_record) = &self.schema {
            for field in &schema_record.fields {
                if field.name == "statistical_profile" {
                    profile_record = Some(Record::new(&field.schema).unwrap());
                    break;
                }
            }
        }
        let mut profile_record = profile_record.unwrap();

        profile_record.put("total_events", profile.total_events as i64);
        profile_record.put("spark_host", profile.spark_host.clone());
        profile_record.put("spark_error", profile.spark_error.clone());
        profile_record.put("fire_host", profile.fire_host.clone());
        profile_record.put("fire_error", profile.fire_error.clone());
        profile_record.put("fire_pct", profile.fire_pct);

        let hosts = profile.hosts.iter().map(|s| apache_avro::types::Value::String(s.clone())).collect::<Vec<_>>();
        profile_record.put("hosts_affected", apache_avro::types::Value::Array(hosts));

        let mut mix_map = std::collections::HashMap::new();
        for (k, v) in &profile.severity_mix {
            mix_map.insert(format!("sev{}", k), apache_avro::types::Value::Long(*v as i64));
        }
        profile_record.put("severity_mix", apache_avro::types::Value::Map(mix_map));

        // ── error_distribution: top-5 error signatures with frequency stats ──
        let error_dist_schema = {
            if let Schema::Record(sr) = &self.schema {
                sr.fields.iter()
                    .find(|f| f.name == "statistical_profile")
                    .and_then(|f| if let Schema::Record(inner) = &f.schema {
                        inner.fields.iter().find(|ff| ff.name == "error_distribution")
                            .map(|ff| ff.schema.clone())
                    } else { None })
            } else { None }
        };

        let error_dist_avro: Vec<apache_avro::types::Value> = profile.error_distribution.iter().map(|ef| {
            let mut rec = if let Some(Schema::Array(arr_schema)) = &error_dist_schema {
                Record::new(&*arr_schema.items).unwrap()
            } else {
                return apache_avro::types::Value::Null;
            };
            rec.put("signature",     ef.signature.clone());
            rec.put("count",         apache_avro::types::Value::Long(ef.count as i64));
            rec.put("hosts_affected",apache_avro::types::Value::Long(ef.hosts_affected as i64));
            rec.put("max_severity",  apache_avro::types::Value::Int(ef.max_severity as i32));
            rec.put("pct",           apache_avro::types::Value::Float(ef.pct));
            apache_avro::types::Value::Record(rec.fields)
        }).collect();
        profile_record.put("error_distribution", apache_avro::types::Value::Array(error_dist_avro));

        // ── temporal_cascade: earliest-first ordered error appearances ──
        let cascade_schema = {
            if let Schema::Record(sr) = &self.schema {
                sr.fields.iter()
                    .find(|f| f.name == "statistical_profile")
                    .and_then(|f| if let Schema::Record(inner) = &f.schema {
                        inner.fields.iter().find(|ff| ff.name == "temporal_cascade")
                            .map(|ff| ff.schema.clone())
                    } else { None })
            } else { None }
        };

        let cascade_avro: Vec<apache_avro::types::Value> = profile.temporal_cascade.iter().map(|ce| {
            let mut rec = if let Some(Schema::Array(arr_schema)) = &cascade_schema {
                Record::new(&*arr_schema.items).unwrap()
            } else {
                return apache_avro::types::Value::Null;
            };
            rec.put("host",          ce.host.clone());
            rec.put("signature",     ce.signature.clone());
            rec.put("first_seen_ns", apache_avro::types::Value::Long(ce.first_seen_ns));
            apache_avro::types::Value::Record(rec.fields)
        }).collect();
        profile_record.put("temporal_cascade", apache_avro::types::Value::Array(cascade_avro));

        // ── dependency_graph / causal_edges: reserved, empty for now ──
        profile_record.put("dependency_graph", apache_avro::types::Value::Array(Vec::new()));
        profile_record.put("causal_edges",     apache_avro::types::Value::Array(Vec::new()));

        record.put("statistical_profile", profile_record);
        record.put("blast_radius", apache_avro::types::Value::Int(profile.hosts.len() as i32));

        // Confidence: mean pairwise similarity derived from the dominant error pct
        // (fire_pct / 100 gives a 0..1 proxy for how cohesive the cluster is)
        let confidence = if profile.total_events > 0 {
            (profile.fire_pct / 100.0).clamp(0.0, 1.0)
        } else {
            0.0
        };
        record.put("confidence", apache_avro::types::Value::Float(confidence));

        // Bayesian Spatio-Temporal threshold for regional clustering
        record.put("cosine_threshold", apache_avro::types::Value::Float(config.graph_min_semantic_cosine));
        if config.rerank_enabled {
            record.put("rerank_model", apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::String("JINA-reranker-v1-turbo-en".to_string()))));
            record.put("rerank_threshold", apache_avro::types::Value::Float(config.rerank_threshold));
            // Use fire_pct as a proxy; in the future, embed the actual mean re-rank score
            record.put("rerank_confidence", apache_avro::types::Value::Float(confidence));
        } else {
            record.put("rerank_model", apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)));
            record.put("rerank_threshold", apache_avro::types::Value::Float(0.0));
            record.put("rerank_confidence", apache_avro::types::Value::Float(0.0));
        }

        record.put("correlation_math_json", match correlation_math_json {
            Some(s) => apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::String(s))),
            None => apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
        });

        let encoded = apache_avro::to_avro_datum(&self.schema, record)?;
        Ok(encoded)
    }

    pub async fn flush_mock(&self) {
        if let Some(store) = &self.gcs_mock {
            let mut guard = self.mock_buffer.lock().await;
            if let Some((epoch_ts, records)) = guard.take() {
                self.flush_mock_batch(store, epoch_ts, records).await;
            }
        }
    }

    async fn flush_mock_batch(&self, store: &std::sync::Arc<dyn object_store::ObjectStore>, epoch_ts: i64, records: Vec<serde_json::Value>) {
        use arrow::array::*;
        use arrow::datatypes::*;
        use std::sync::Arc;

        let mut zone_id_b = StringBuilder::new();
        let mut epoch_b = Int64Builder::new();
        let mut blast_radius_b = Int32Builder::new();
        let mut spark_host_b = StringBuilder::new();
        let mut spark_error_b = StringBuilder::new();
        let mut fire_host_b = StringBuilder::new();
        let mut fire_error_b = StringBuilder::new();
        let mut fire_pct_b = Float32Builder::new();
        let mut severity_b = Int32Builder::new();
        let mut hosts_json_b = StringBuilder::new();
        let mut severity_json_b = StringBuilder::new();
        let mut err_dist_json_b = StringBuilder::new();
        let mut cascade_json_b = StringBuilder::new();
        let mut correlation_id_b = StringBuilder::new();
        let mut rca_narrative_b = StringBuilder::new();
        
        let mut confidence_b = Float32Builder::new();
        let mut anomaly_embedding_b = StringBuilder::new();
        let mut correlation_math_json_b = StringBuilder::new();
        let mut cosine_threshold_b = Float32Builder::new();
        let mut rerank_model_b = StringBuilder::new();
        let mut rerank_threshold_b = Float32Builder::new();
        let mut rerank_confidence_b = Float32Builder::new();

        for r in records {
            zone_id_b.append_value(r["zone_id"].as_str().unwrap_or(""));
            epoch_b.append_value(r["epoch"].as_i64().unwrap_or(0));
            blast_radius_b.append_value(r["blast_radius"].as_i64().unwrap_or(0) as i32);
            confidence_b.append_value(r["confidence"].as_f64().unwrap_or(0.0) as f32);
            spark_host_b.append_value(r["spark_host"].as_str().unwrap_or(""));
            spark_error_b.append_value(r["spark_error"].as_str().unwrap_or(""));
            fire_host_b.append_value(r["fire_host"].as_str().unwrap_or(""));
            fire_error_b.append_value(r["fire_error"].as_str().unwrap_or(""));
            fire_pct_b.append_value(r["fire_pct"].as_f64().unwrap_or(0.0) as f32);
            severity_b.append_value(r["severity"].as_i64().unwrap_or(4) as i32);
            hosts_json_b.append_value(r["hosts_affected_json"].as_str().unwrap_or("[]"));
            severity_json_b.append_value(r["severity_mix_json"].as_str().unwrap_or("{}"));
            err_dist_json_b.append_value(r["error_distribution_json"].as_str().unwrap_or("[]"));
            cascade_json_b.append_value(r["temporal_cascade_json"].as_str().unwrap_or("[]"));
            anomaly_embedding_b.append_value(r["anomaly_embedding"].as_str().unwrap_or("[]"));
            correlation_id_b.append_value(r["correlation_id"].as_str().unwrap_or(""));
            rca_narrative_b.append_value(r["rca_narrative"].as_str().unwrap_or(""));
            correlation_math_json_b.append_value(r["correlation_math_json"].as_str().unwrap_or("{}"));
            cosine_threshold_b.append_value(r["cosine_threshold"].as_f64().unwrap_or(0.0) as f32);
            rerank_model_b.append_value(r["rerank_model"].as_str().unwrap_or(""));
            rerank_threshold_b.append_value(r["rerank_threshold"].as_f64().unwrap_or(0.0) as f32);
            rerank_confidence_b.append_value(r["rerank_confidence"].as_f64().unwrap_or(0.0) as f32);
        }

        let fields = vec![
            Field::new("zone_id", DataType::Utf8, true),
            Field::new("epoch", DataType::Int64, true),
            Field::new("blast_radius", DataType::Int32, true),
            Field::new("confidence", DataType::Float32, true),
            Field::new("spark_host", DataType::Utf8, true),
            Field::new("spark_error", DataType::Utf8, true),
            Field::new("fire_host", DataType::Utf8, true),
            Field::new("fire_error", DataType::Utf8, true),
            Field::new("fire_pct", DataType::Float32, true),
            Field::new("severity", DataType::Int32, true),
            Field::new("hosts_affected_json", DataType::Utf8, true),
            Field::new("severity_mix_json", DataType::Utf8, true),
            Field::new("error_distribution_json", DataType::Utf8, true),
            Field::new("temporal_cascade_json", DataType::Utf8, true),
            Field::new("anomaly_embedding", DataType::Utf8, true),
            Field::new("correlation_id", DataType::Utf8, true),
            Field::new("rca_narrative", DataType::Utf8, true),
            Field::new("correlation_math_json", DataType::Utf8, true),
            Field::new("cosine_threshold", DataType::Float32, true),
            Field::new("rerank_model", DataType::Utf8, true),
            Field::new("rerank_threshold", DataType::Float32, true),
            Field::new("rerank_confidence", DataType::Float32, true),
        ];

        let schema = Arc::new(Schema::new(fields));
        let num_rows = zone_id_b.len() as u32;
        if let Ok(batch) = arrow::record_batch::RecordBatch::try_new(schema, vec![
            Arc::new(zone_id_b.finish()),
            Arc::new(epoch_b.finish()),
            Arc::new(blast_radius_b.finish()),
            Arc::new(confidence_b.finish()),
            Arc::new(spark_host_b.finish()),
            Arc::new(spark_error_b.finish()),
            Arc::new(fire_host_b.finish()),
            Arc::new(fire_error_b.finish()),
            Arc::new(fire_pct_b.finish()),
            Arc::new(severity_b.finish()),
            Arc::new(hosts_json_b.finish()),
            Arc::new(severity_json_b.finish()),
            Arc::new(err_dist_json_b.finish()),
            Arc::new(cascade_json_b.finish()),
            Arc::new(anomaly_embedding_b.finish()),
            Arc::new(correlation_id_b.finish()),
            Arc::new(rca_narrative_b.finish()),
            Arc::new(correlation_math_json_b.finish()),
            Arc::new(cosine_threshold_b.finish()),
            Arc::new(rerank_model_b.finish()),
            Arc::new(rerank_threshold_b.finish()),
            Arc::new(rerank_confidence_b.finish()),
        ]) {
            match flex_format::shard::encode_shard(&batch, 1, num_rows, Default::default()) {
                Ok(shard_data) => {
                    let pipeline_name = self.gcs_prefix.split('/').last().unwrap_or("regional_incidents");
                let filename = format!("{}/{}-w{}.{}", self.gcs_prefix, pipeline_name, epoch_ts, crate::shard::shard_extension());
                if let Err(e) = store.put(&object_store::path::Path::from(filename.as_str()), shard_data.into()).await {
                    error!("Failed to write to GCS mock: {}", e);
                } else {
                    info!("Successfully wrote incident shard to GCS mock: {}", filename);
                }
                let manifest = format!(r#"{{
  "format": "mfb",
  "version": 1,
  "pipeline": "{}",
  "description": "Mock RCA Incident MFB Shards",
  "live": {{
    "epochInterval": 60,
    "ttl": "24h",
    "filePattern": "{}-w{{window_start}}.{}"
  }},
  "columns": [
    {{ "name": "zone_id", "type": "enum16", "temporal": false }},
    {{ "name": "epoch", "type": "i64", "temporal": true }},
    {{ "name": "blast_radius", "type": "i32", "temporal": false }},
    {{ "name": "confidence", "type": "float32", "temporal": false }},
    {{ "name": "spark_host", "type": "enum16", "temporal": false }},
    {{ "name": "spark_error", "type": "enum16", "temporal": false }},
    {{ "name": "fire_host", "type": "enum16", "temporal": false }},
    {{ "name": "fire_error", "type": "enum16", "temporal": false }},
    {{ "name": "fire_pct", "type": "float32", "temporal": false }},
    {{ "name": "severity", "type": "i32", "temporal": false }},
    {{ "name": "hosts_affected_json", "type": "enum32", "temporal": false }},
    {{ "name": "severity_mix_json", "type": "enum32", "temporal": false }},
    {{ "name": "error_distribution_json", "type": "enum32", "temporal": false }},
    {{ "name": "temporal_cascade_json", "type": "enum32", "temporal": false }},
    {{ "name": "anomaly_embedding", "type": "enum32", "temporal": false }},
    {{ "name": "correlation_id", "type": "enum16", "temporal": false }},
    {{ "name": "rca_narrative", "type": "enum32", "temporal": false }},
    {{ "name": "correlation_math_json", "type": "enum32", "temporal": false }},
    {{ "name": "cosine_threshold", "type": "float32", "temporal": false }},
    {{ "name": "rerank_model", "type": "enum32", "temporal": false }},
    {{ "name": "rerank_threshold", "type": "float32", "temporal": false }},
    {{ "name": "rerank_confidence", "type": "float32", "temporal": false }}
  ]
}}"#, pipeline_name, pipeline_name, crate::shard::shard_extension());
                let manifest_path = format!("{}/{}.manifest.json", self.gcs_prefix, pipeline_name);
                let _ = store.put(&object_store::path::Path::from(manifest_path), bytes::Bytes::from(manifest).into()).await;
                }
                Err(e) => {
                    tracing::error!("🚨 encode_shard FAILED for {}: {:?}", self.gcs_prefix, e);
                }
            }
        }
    }
}
