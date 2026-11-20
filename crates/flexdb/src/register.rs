//! Shared schema-aware registration helpers for datasets and views.
//!
//! Tables/views may be namespaced under a DataFusion schema (`schema.table`).
//! These helpers centralize (a) creating the schema on demand, (b) building a
//! possibly-qualified `TableReference`, and (c) planning a view's SQL with its
//! default schema set so unqualified table references resolve inside its own
//! namespace.

use std::sync::Arc;
use anyhow::Result;
use datafusion::prelude::{SessionContext, SessionConfig};
use datafusion::common::TableReference;
use datafusion::datasource::ViewTable;

/// Ensure a named schema exists under the default catalog. Idempotent.
///
/// Uses SQL DDL (`CREATE SCHEMA IF NOT EXISTS`) rather than
/// `ctx.catalog().register_schema()`: with `with_information_schema(true)` the
/// catalog is wrapped, and `register_schema`/`schema()` on the wrapper are
/// inconsistent — re-registering a fresh empty schema and wiping already-
/// registered tables. The DDL path lands where the query planner resolves.
pub async fn ensure_schema(ctx: &SessionContext, schema: &str) {
    if schema.is_empty() { return; }

    // Reliable existence check: query information_schema (the catalog-provider
    // wrapper's `.schema()` is inconsistent under `with_information_schema`, and
    // re-issuing `CREATE SCHEMA` replaces the schema, wiping already-registered
    // tables — so we must not create a schema that already exists).
    let q = format!(
        "SELECT 1 FROM information_schema.schemata WHERE schema_name = '{}' LIMIT 1",
        schema.replace('\'', "''"),
    );
    if let Ok(df) = ctx.sql(&q).await {
        if let Ok(batches) = df.collect().await {
            if batches.iter().any(|b| b.num_rows() > 0) {
                return; // already exists — do not recreate
            }
        }
    }

    let ident = schema.replace('"', r#""""#);
    match ctx.sql(&format!("CREATE SCHEMA \"{}\"", ident)).await {
        Ok(df) => {
            if let Err(e) = df.collect().await {
                tracing::debug!("ensure_schema '{}' collect failed: {}", schema, e);
            }
        }
        Err(e) => tracing::debug!("ensure_schema '{}' sql failed: {}", schema, e),
    }
}

/// Build a (possibly schema-qualified) table reference.
pub fn table_ref(schema: Option<&str>, name: &str) -> TableReference {
    match schema {
        Some(s) if !s.is_empty() => TableReference::partial(s.to_string(), name.to_string()),
        _ => TableReference::bare(name.to_string()),
    }
}

/// Register a view, planning its SQL with the default schema set to `schema` so
/// that unqualified table references in the view body resolve within the view's
/// own namespace. Public (no-schema) views use the context's default resolution.
pub async fn register_view(
    ctx: &SessionContext,
    schema: Option<&str>,
    name: &str,
    sql: &str,
) -> Result<()> {
    let logical_plan = match schema {
        Some(s) if !s.is_empty() => {
            ensure_schema(ctx, s).await;
            // Parse in a throwaway context whose default schema is `s` so the
            // view's unqualified table refs resolve inside its own namespace.
            // It SHARES the live catalog (read-only, for planning) — we must not
            // use SessionStateBuilder::new_from_existing here, which corrupts the
            // source context's catalog.
            let mut cfg = SessionConfig::new().with_information_schema(true);
            cfg.options_mut().catalog.default_schema = s.to_string();
            let scoped = SessionContext::new_with_config(cfg);
            if let Some(cat) = ctx.catalog("datafusion") {
                let _ = scoped.register_catalog("datafusion", cat);
            }
            crate::udfs::register_all_udfs(&scoped);
            scoped.sql(sql).await?.into_unoptimized_plan()
        }
        _ => ctx.sql(sql).await?.into_unoptimized_plan(),
    };
    // Store the original SQL as the view definition so it surfaces via
    // `information_schema.views.definition` (and tooling that reads it).
    let view = ViewTable::try_new(logical_plan, Some(sql.to_string()))?;
    ctx.register_table(table_ref(schema, name), Arc::new(view))?;
    Ok(())
}
