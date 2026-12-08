//! Startup state bootstrap: seed stateful stages from snapshot tables before
//! the pipeline consumes its first record.
//!
//! ```yaml
//! state_bootstrap:
//!   source: flexdb                  # or bigquery: `project` + `schema` (the dataset), no `url`
//!   url: "http://flexdb:8090"
//!   schema: my_schema
//!   loads:
//!     - target: cmn_mapper          # stage name()
//!       role: resources             # meaning is up to the target stage
//!       where: "resource_type = '{table}'"
//!       tables: [satellite, gateway]
//!     - target: cmn_mapper
//!       role: relationships
//!       tables: [relationships]
//!     - target_table: sites         # a named state table (see `state::table`)
//!       tables: [site_snapshot]
//! ```
//!
//! Each table becomes `SELECT * FROM <schema>.<table> [WHERE <where>]`, with
//! `{table}` in `where` expanded to the table name. A `target` stage receives
//! the rows via [`Stage::seed_state`] and decides how they become state; a
//! `target_table` gets them upserted as rows.
//!
//! Config mistakes (unknown or stateless target, bad role, unknown or
//! refresh-owned table) fail startup. A
//! snapshot that can't be fetched or seeded is logged and skipped: the stage
//! then builds its state from the stream, so an empty or down store never
//! blocks the pipeline.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::engine::stage::{Stage, StageChainExecutor};
use crate::state::table::{StateTable, StateTableRegistry};

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapSource {
    /// FlexDB `POST /query` returning an Arrow IPC stream.
    Flexdb,
    /// BigQuery `jobs.query` (REST, ADC auth). `schema` is the dataset; tables
    /// are read as `` `project.dataset.table` ``.
    Bigquery,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StateBootstrapConfig {
    pub source: BootstrapSource,
    /// FlexDB base URL. Required for `flexdb`, unused for `bigquery`.
    #[serde(default)]
    pub url: String,
    /// BigQuery project that runs the query and owns the tables. Required for `bigquery`.
    #[serde(default)]
    pub project: String,
    /// BigQuery location for the query job (optional).
    #[serde(default)]
    pub location: Option<String>,
    /// Qualifier prepended to every table (`<schema>.<table>`). Empty = bare names.
    /// For `bigquery` it is the dataset and is required.
    #[serde(default)]
    pub schema: String,
    pub loads: Vec<BootstrapLoad>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_timeout_secs() -> u64 {
    60
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BootstrapLoad {
    /// `name()` of the stage to seed; must match exactly one stage.
    /// Exactly one of `target` / `target_table` is set.
    #[serde(default)]
    pub target: Option<String>,
    /// Named state table to upsert the rows into.
    #[serde(default)]
    pub target_table: Option<String>,
    /// Passed through to a `target` stage, which decides what it means.
    #[serde(default)]
    pub role: String,
    pub tables: Vec<String>,
    /// SQL predicate for every table in the load; `{table}` expands to the table name.
    #[serde(default, rename = "where")]
    pub filter: Option<String>,
}

/// Outcome of seeding one table. A failed table is recorded, not fatal.
#[derive(Debug, Clone)]
pub struct TableOutcome {
    pub target: String,
    pub role: String,
    pub table: String,
    pub rows: usize,
    pub error: Option<String>,
}

impl BootstrapLoad {
    /// `target`, or `table:<target_table>`, for logs and outcomes.
    pub fn describe(&self) -> String {
        match (&self.target, &self.target_table) {
            (Some(t), _) => t.clone(),
            (None, Some(t)) => format!("table:{}", t),
            (None, None) => "<none>".into(),
        }
    }
}

impl StateBootstrapConfig {
    pub fn validate(&self) -> Result<()> {
        match self.source {
            BootstrapSource::Flexdb if self.url.trim().is_empty() => {
                bail!("state_bootstrap: `url` must not be empty")
            }
            BootstrapSource::Bigquery => {
                if self.project.trim().is_empty() {
                    bail!("state_bootstrap: `project` is required for source: bigquery");
                }
                if self.schema.is_empty() {
                    bail!("state_bootstrap: `schema` (the dataset) is required for source: bigquery");
                }
                if !self.project.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | ':' | '.')) {
                    bail!("state_bootstrap: invalid project '{}'", self.project);
                }
            }
            _ => {}
        }
        if self.loads.is_empty() {
            bail!("state_bootstrap: `loads` must list at least one load");
        }
        if !self.schema.is_empty()
            && !self.schema.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        {
            bail!("state_bootstrap: invalid schema '{}' (allowed: letters, digits, '_', '.')", self.schema);
        }
        for load in &self.loads {
            match (&load.target, &load.target_table) {
                (Some(_), Some(_)) => bail!("state_bootstrap: a load sets both `target` and `target_table`; pick one"),
                (None, None) => bail!("state_bootstrap: a load needs `target` (a stage) or `target_table` (a state table)"),
                (None, Some(t)) if !load.role.is_empty() => {
                    bail!("state_bootstrap: load into table `{}` sets `role`, which only applies to a `target` stage", t)
                }
                _ => {}
            }
            if load.tables.is_empty() {
                bail!("state_bootstrap: load targeting `{}` lists no tables", load.describe());
            }
            // Names are spliced into SQL unquoted, so anything else would break the query.
            for t in &load.tables {
                if t.is_empty() || !t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    bail!("state_bootstrap: invalid table name '{}' (allowed: letters, digits, '_')", t);
                }
            }
        }
        Ok(())
    }

    pub fn query_for(&self, table: &str, load: &BootstrapLoad) -> String {
        let qualified = match self.source {
            BootstrapSource::Bigquery => format!("`{}.{}.{}`", self.project, self.schema, table),
            BootstrapSource::Flexdb if self.schema.is_empty() => table.to_string(),
            BootstrapSource::Flexdb => format!("{}.{}", self.schema, table),
        };
        match &load.filter {
            Some(f) => format!("SELECT * FROM {} WHERE {}", qualified, f.replace("{table}", table)),
            None => format!("SELECT * FROM {}", qualified),
        }
    }
}

enum Target<'a> {
    Stage(&'a dyn Stage),
    Table(Arc<StateTable>),
}

/// Validate every load against the stage chain and state tables, then fetch
/// and seed each table in YAML order. Returns one outcome per table.
pub async fn run_state_bootstrap(
    config: &StateBootstrapConfig,
    executor: &StageChainExecutor,
    state_tables: &StateTableRegistry,
) -> Result<Vec<TableOutcome>> {
    config.validate()?;
    let mut targets: Vec<Target> = Vec::with_capacity(config.loads.len());
    for load in &config.loads {
        if let Some(name) = &load.target_table {
            targets.push(Target::Table(state_tables.writer(name, "state_bootstrap")?));
            continue;
        }
        let target = load.target.as_deref().unwrap_or_default();
        let stage = match executor.stages_named(target).as_slice() {
            [stage] => *stage,
            [] => bail!("state_bootstrap: no stage named `{}` in this pipeline", target),
            many => bail!(
                "state_bootstrap: target `{}` is ambiguous ({} stages share that name)",
                target,
                many.len()
            ),
        };
        stage
            .check_state_seed(&load.role)
            .with_context(|| format!("state_bootstrap: load targeting `{}`", target))?;
        targets.push(Target::Stage(stage));
    }

    let client = SnapshotClient::new(config)?;
    let mut outcomes = Vec::new();
    for (load, target) in config.loads.iter().zip(targets) {
        let describe = load.describe();
        for table in &load.tables {
            let sql = config.query_for(table, load);
            let mut rows = 0;
            let result = async {
                let batch = client.query(&sql).await?;
                rows = batch.num_rows();
                match &target {
                    Target::Stage(stage) => stage.seed_state(&load.role, table, &batch).await,
                    Target::Table(t) => t.upsert_batch(&batch).map(|_| ()),
                }
            }
            .await;
            let error = match result {
                Ok(()) => {
                    info!(target = %describe, role = %load.role, table = %table, rows, "state_bootstrap: table seeded");
                    None
                }
                Err(e) => {
                    let e = format!("{:#}", e);
                    warn!(target = %describe, role = %load.role, table = %table, sql = %sql, error = %e, "state_bootstrap: table skipped");
                    Some(e)
                }
            };
            outcomes.push(TableOutcome {
                target: describe.clone(),
                role: load.role.clone(),
                table: table.clone(),
                rows,
                error,
            });
        }
    }

    let failed = outcomes.iter().filter(|o| o.error.is_some()).count();
    if failed == outcomes.len() {
        warn!(source = ?config.source, tables = failed, "state_bootstrap: every table failed — stages start empty and build state from the stream");
    } else {
        info!(
            tables = outcomes.len(),
            failed,
            rows = outcomes.iter().map(|o| o.rows).sum::<usize>(),
            "state_bootstrap: done"
        );
    }
    Ok(outcomes)
}

/// Fetches one snapshot table as an Arrow batch from the configured source.
enum SnapshotClient {
    FlexDb(FlexDbQueryClient),
    BigQuery { project: String, location: Option<String>, timeout: Duration },
}

impl SnapshotClient {
    fn new(config: &StateBootstrapConfig) -> Result<Self> {
        let timeout = Duration::from_secs(config.timeout_secs);
        Ok(match config.source {
            BootstrapSource::Flexdb => Self::FlexDb(FlexDbQueryClient::new(&config.url, timeout)?),
            BootstrapSource::Bigquery => Self::BigQuery {
                project: config.project.clone(),
                location: config.location.clone(),
                timeout,
            },
        })
    }

    async fn query(&self, sql: &str) -> Result<RecordBatch> {
        match self {
            Self::FlexDb(c) => c.query(sql).await,
            Self::BigQuery { project, location, timeout } => {
                tokio::time::timeout(*timeout, crate::engine::dimension::bq_query_batch(project, sql, location.as_deref()))
                    .await
                    .map_err(|_| anyhow::anyhow!("BigQuery snapshot query timed out after {:?}", timeout))?
                    .map_err(|e| anyhow::anyhow!(e))
            }
        }
    }
}

struct FlexDbQueryClient {
    query_url: String,
    http: reqwest::Client,
}

#[derive(Serialize)]
struct QueryRequest<'a> {
    sql: &'a str,
}

impl FlexDbQueryClient {
    fn new(base_url: &str, timeout: Duration) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .context("state_bootstrap: failed to build HTTP client")?;
        Ok(Self { query_url: format!("{}/query", base_url.trim_end_matches('/')), http })
    }

    async fn query(&self, sql: &str) -> Result<RecordBatch> {
        let resp = self
            .http
            .post(&self.query_url)
            .json(&QueryRequest { sql })
            .send()
            .await
            .with_context(|| format!("request to {} failed", self.query_url))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("FlexDB returned {}: {}", status, body);
        }
        let bytes = resp.bytes().await.context("failed to read FlexDB response body")?;
        decode_arrow_ipc(&bytes)
    }
}

/// Decode an Arrow IPC stream into one batch with dictionary strings flattened
/// to `Utf8`, so stages can downcast string columns without caring how the
/// store encoded them.
pub fn decode_arrow_ipc(data: &[u8]) -> Result<RecordBatch> {
    let reader = StreamReader::try_new(Cursor::new(data), None).context("invalid Arrow IPC stream")?;
    let schema = reader.schema();
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>().context("failed to read Arrow IPC batch")?;
    let batch = match batches.len() {
        0 => RecordBatch::new_empty(schema),
        1 => batches.into_iter().next().unwrap(),
        _ => arrow::compute::concat_batches(&schema, &batches).context("failed to concatenate batches")?,
    };
    flatten_dictionary_strings(batch)
}

fn flatten_dictionary_strings(batch: RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let is_dict_str = |dt: &DataType| {
        matches!(dt, DataType::Dictionary(_, v) if matches!(**v, DataType::Utf8 | DataType::LargeUtf8))
    };
    if !schema.fields().iter().any(|f| is_dict_str(f.data_type())) {
        return Ok(batch);
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (field, col) in schema.fields().iter().zip(batch.columns()) {
        if is_dict_str(field.data_type()) {
            columns.push(arrow::compute::cast(col, &DataType::Utf8)?);
            fields.push(Field::new(field.name(), DataType::Utf8, field.is_nullable()));
        } else {
            columns.push(col.clone());
            fields.push(field.as_ref().clone());
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::stage::{ErrorPolicy, StageBatch, StageContext};
    use arrow::array::{Array, DictionaryArray, StringArray};
    use arrow::datatypes::Int32Type;
    use arrow::ipc::writer::StreamWriter;
    use async_trait::async_trait;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Records every seeded table as (role, table, rows). Accepts roles `a` and `b`.
    struct Recorder {
        name: &'static str,
        seen: Arc<Mutex<Vec<(String, String, usize)>>>,
    }

    #[async_trait]
    impl Stage for Recorder {
        async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Ok(vec![input])
        }
        fn name(&self) -> &str {
            self.name
        }
        fn check_state_seed(&self, role: &str) -> Result<()> {
            match role {
                "a" | "b" => Ok(()),
                _ => bail!("unknown role `{}`", role),
            }
        }
        async fn seed_state(&self, role: &str, table: &str, batch: &RecordBatch) -> Result<()> {
            self.seen.lock().unwrap().push((role.into(), table.into(), batch.num_rows()));
            Ok(())
        }
    }

    struct Stateless;

    #[async_trait]
    impl Stage for Stateless {
        async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Ok(vec![input])
        }
        fn name(&self) -> &str {
            "stateless"
        }
    }

    fn chain(extra: Vec<Box<dyn Stage>>) -> (StageChainExecutor, Arc<Mutex<Vec<(String, String, usize)>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut stages: Vec<(Box<dyn Stage>, ErrorPolicy)> = vec![
            (Box::new(Stateless), ErrorPolicy::Skip),
            (Box::new(Recorder { name: "rec", seen: seen.clone() }), ErrorPolicy::Skip),
        ];
        stages.extend(extra.into_iter().map(|s| (s, ErrorPolicy::Skip)));
        (StageChainExecutor::new(stages), seen)
    }

    fn config(url: &str) -> StateBootstrapConfig {
        serde_yaml::from_str(&format!(
            r#"
source: flexdb
url: "{url}"
schema: silver
loads:
  - target: rec
    role: a
    where: "kind = '{{table}}'"
    tables: [one, two]
  - target: rec
    role: b
    tables: [three]
"#
        ))
        .unwrap()
    }

    fn tables() -> StateTableRegistry {
        StateTableRegistry::build(&[
            serde_yaml::from_str("name: sites\nkey: [kind]\ncolumns: []").unwrap(),
            serde_yaml::from_str("name: dim\nkey: [kind]\ncolumns: []\nrefresh: { source: bigquery, project: p, query: q }").unwrap(),
        ])
        .unwrap()
    }

    fn to_ipc(batch: &RecordBatch) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut w = StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        w.write(batch).unwrap();
        w.finish().unwrap();
        drop(w);
        buf
    }

    fn dict_batch(values: Vec<&str>) -> RecordBatch {
        // Dictionary strings, as FlexDB serves raw GCS tables.
        let col: DictionaryArray<Int32Type> = values.into_iter().collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("kind", col.data_type().clone(), false)])),
            vec![Arc::new(col)],
        )
        .unwrap()
    }

    /// Minimal FlexDB stand-in: answers each request by matching the SQL body.
    async fn serve(responses: fn(&str) -> (u16, Vec<u8>)) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    // Read until the full body (per Content-Length) has arrived.
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        let text = String::from_utf8_lossy(&buf);
                        if let Some(end) = text.find("\r\n\r\n") {
                            let len = text[..end]
                                .lines()
                                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap()))
                                .unwrap_or(0);
                            if buf.len() >= end + 4 + len {
                                break;
                            }
                        }
                    }
                    let text = String::from_utf8_lossy(&buf).to_string();
                    let body = &text[text.find("\r\n\r\n").unwrap() + 4..];
                    let (status, payload) = responses(body);
                    let head = format!(
                        "HTTP/1.1 {} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        status,
                        payload.len()
                    );
                    sock.write_all(head.as_bytes()).await.unwrap();
                    sock.write_all(&payload).await.unwrap();
                });
            }
        });
        format!("http://{}/", addr)
    }

    #[test]
    fn query_expands_schema_and_table_placeholder() {
        let cfg = config("http://x");
        assert_eq!(cfg.query_for("one", &cfg.loads[0]), "SELECT * FROM silver.one WHERE kind = 'one'");
        assert_eq!(cfg.query_for("three", &cfg.loads[1]), "SELECT * FROM silver.three");
    }

    #[test]
    fn validate_rejects_bad_configs() {
        let mut cfg = config("http://x");
        cfg.loads[0].tables.push("bad-name".into());
        assert!(cfg.validate().unwrap_err().to_string().contains("bad-name"));

        let mut cfg = config("http://x");
        cfg.loads[1].tables.clear();
        assert!(cfg.validate().is_err());

        let mut cfg = config("http://x");
        cfg.loads.clear();
        assert!(cfg.validate().is_err());

        let mut cfg = config("http://x");
        cfg.url = " ".into();
        assert!(cfg.validate().is_err());

        assert!(serde_yaml::from_str::<StateBootstrapConfig>("source: oracle\nurl: x\nloads: []").is_err());
    }

    fn bq_config() -> StateBootstrapConfig {
        serde_yaml::from_str(
            r#"
source: bigquery
project: my-proj
schema: silver
loads:
  - target_table: sites
    where: "kind = '{table}' AND available"
    tables: [one]
"#,
        )
        .unwrap()
    }

    #[test]
    fn bigquery_source_needs_no_url_but_needs_project_and_dataset() {
        let cfg = bq_config();
        cfg.validate().unwrap();
        assert_eq!(
            cfg.query_for("one", &cfg.loads[0]),
            "SELECT * FROM `my-proj.silver.one` WHERE kind = 'one' AND available"
        );

        let mut no_project = bq_config();
        no_project.project.clear();
        assert!(no_project.validate().unwrap_err().to_string().contains("project"));

        let mut no_dataset = bq_config();
        no_dataset.schema.clear();
        assert!(no_dataset.validate().unwrap_err().to_string().contains("dataset"));

        let mut bad_project = bq_config();
        bad_project.project = "p`; DROP".into();
        assert!(bad_project.validate().is_err());
    }

    #[test]
    fn decode_flattens_dictionaries_and_tolerates_empty_streams() {
        let decoded = decode_arrow_ipc(&to_ipc(&dict_batch(vec!["x"]))).unwrap();
        assert_eq!(decoded.schema().field(0).data_type(), &DataType::Utf8);
        let col = decoded.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(col.value(0), "x");

        let empty = RecordBatch::new_empty(dict_batch(vec!["x"]).schema());
        let decoded = decode_arrow_ipc(&to_ipc(&empty)).unwrap();
        assert_eq!(decoded.num_rows(), 0);
        assert_eq!(decoded.num_columns(), 1);
    }

    /// Target problems are config bugs: they fail before any request is made
    /// (the URL is unroutable, so reaching the network would error differently).
    #[tokio::test]
    async fn bad_targets_fail_before_fetching() {
        let unroutable = "http://127.0.0.1:1";
        let run = |mutate: fn(&mut StateBootstrapConfig), extra: Vec<Box<dyn Stage>>| async move {
            let (exec, _) = chain(extra);
            let mut cfg = config(unroutable);
            mutate(&mut cfg);
            run_state_bootstrap(&cfg, &exec, &tables()).await.err().map(|e| format!("{:#}", e)).unwrap()
        };

        let e = run(|c| c.loads[0].target = Some("missing".into()), vec![]).await;
        assert!(e.contains("no stage named `missing`"), "{}", e);

        let e = run(|c| c.loads[0].target = Some("stateless".into()), vec![]).await;
        assert!(e.contains("no state that `state_bootstrap` can seed"), "{}", e);

        let e = run(|c| c.loads[0].role = "zzz".into(), vec![]).await;
        assert!(e.contains("unknown role `zzz`"), "{}", e);

        let dup = Box::new(Recorder { name: "rec", seen: Arc::default() });
        let e = run(|_| {}, vec![dup]).await;
        assert!(e.contains("ambiguous"), "{}", e);

        let e = run(|c| c.loads[0].target_table = Some("nope".into()), vec![]).await;
        assert!(e.contains("both `target` and `target_table`"), "{}", e);

        let e = run(|c| c.loads[0].target = None, vec![]).await;
        assert!(e.contains("needs `target`"), "{}", e);

        let e = run(|c| { c.loads[1].target = None; c.loads[1].target_table = Some("sites".into()); c.loads[1].role = "b".into(); }, vec![]).await;
        assert!(e.contains("sets `role`"), "{}", e);

        let e = run(|c| { c.loads[1].target = None; c.loads[1].target_table = Some("nope".into()); c.loads[1].role.clear(); }, vec![]).await;
        assert!(e.contains("no state table named `nope`"), "{}", e);

        let e = run(|c| { c.loads[1].target = None; c.loads[1].target_table = Some("dim".into()); c.loads[1].role.clear(); }, vec![]).await;
        assert!(e.contains("filled by its `refresh:` block"), "{}", e);
    }

    #[tokio::test]
    async fn target_table_loads_upsert_rows() {
        let url = serve(|_| (200, to_ipc(&dict_batch(vec!["x", "y", "x"])))).await;
        let (exec, seen) = chain(vec![]);
        let reg = tables();
        let mut cfg = config(&url);
        cfg.loads[1].target = None;
        cfg.loads[1].target_table = Some("sites".into());
        cfg.loads[1].role.clear();

        let outcomes = run_state_bootstrap(&cfg, &exec, &reg).await.unwrap();

        assert_eq!(outcomes[2].target, "table:sites");
        assert!(outcomes.iter().all(|o| o.error.is_none()));
        assert_eq!(seen.lock().unwrap().len(), 2, "the stage still gets its own loads");
        let sites = reg.reader("sites", "test").unwrap();
        assert_eq!(sites.len(), 2);
        assert!(sites.get("x").unwrap().is_some());
    }

    #[tokio::test]
    async fn seeds_in_yaml_order_and_skips_a_failed_table() {
        let url = serve(|body| {
            if body.contains("silver.two") {
                (500, b"boom".to_vec())
            } else {
                (200, to_ipc(&dict_batch(vec!["x", "y"])))
            }
        })
        .await;
        let (exec, seen) = chain(vec![]);

        let outcomes = run_state_bootstrap(&config(&url), &exec, &tables()).await.unwrap();

        assert_eq!(
            *seen.lock().unwrap(),
            vec![("a".into(), "one".into(), 2), ("b".into(), "three".into(), 2)]
        );
        let failed: Vec<_> = outcomes.iter().filter(|o| o.error.is_some()).collect();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].table, "two");
        assert!(failed[0].error.as_ref().unwrap().contains("500"));
    }

    #[tokio::test]
    async fn store_down_is_not_fatal() {
        let url = serve(|_| (500, b"down".to_vec())).await;
        let (exec, seen) = chain(vec![]);
        let outcomes = run_state_bootstrap(&config(&url), &exec, &tables()).await.unwrap();
        assert_eq!(outcomes.len(), 3);
        assert!(outcomes.iter().all(|o| o.error.is_some()));
        assert!(seen.lock().unwrap().is_empty());
    }
}
