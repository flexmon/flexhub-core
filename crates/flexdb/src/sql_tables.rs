//! SQL table extraction for query attribution.
//!
//! Extracts referenced table names from SQL queries by walking the DataFusion
//! LogicalPlan tree to find TableScan nodes.

use std::collections::HashSet;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;

/// Extract all table names referenced in a SQL query.
///
/// Returns fully-qualified names (schema.table) when available, or bare table names.
/// Empty vector on parse failure.
pub async fn extract_tables(sql: &str, ctx: &SessionContext) -> Vec<String> {
    match ctx.sql(sql).await {
        Ok(df) => {
            let mut tables = HashSet::new();
            collect_tables_from_plan(df.logical_plan(), &mut tables);
            let mut result: Vec<String> = tables.into_iter().collect();
            result.sort();
            result
        }
        Err(e) => {
            tracing::debug!("Failed to parse SQL for table extraction: {}", e);
            Vec::new()
        }
    }
}

/// Collect the name of every `TableScan` in the plan, including scans inside
/// subqueries (`IN (SELECT ..)`, `EXISTS`, scalar subqueries).
///
/// Uses DataFusion's own tree walk instead of matching every `LogicalPlan` and
/// `Expr` variant, so it keeps working when DataFusion adds or removes variants.
fn collect_tables_from_plan(plan: &LogicalPlan, tables: &mut HashSet<String>) {
    let walked = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            tables.insert(match scan.table_name.schema() {
                Some(schema) if !schema.is_empty() => {
                    format!("{}.{}", schema, scan.table_name.table())
                }
                _ => scan.table_name.table().to_string(),
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if let Err(e) = walked {
        tracing::debug!("Failed to walk plan for table extraction: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;

    #[tokio::test]
    async fn test_extract_simple_select() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE foo (id INT, name TEXT)").await.unwrap();

        let tables = extract_tables("SELECT * FROM foo", &ctx).await;
        assert_eq!(tables, vec!["foo"]);
    }

    #[tokio::test]
    async fn test_extract_join() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE foo (id INT)").await.unwrap();
        ctx.sql("CREATE TABLE bar (id INT)").await.unwrap();

        let tables = extract_tables("SELECT * FROM foo JOIN bar ON foo.id = bar.id", &ctx).await;
        assert_eq!(tables, vec!["bar", "foo"]);
    }

    #[tokio::test]
    async fn test_extract_subquery() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE foo (id INT)").await.unwrap();
        ctx.sql("CREATE TABLE bar (id INT)").await.unwrap();

        let tables = extract_tables(
            "SELECT * FROM foo WHERE id IN (SELECT id FROM bar)",
            &ctx
        ).await;
        assert_eq!(tables, vec!["bar", "foo"]);
    }
}
