//! Filter placement: whether filtering a query's *output* gives the same rows as
//! filtering its tables' *scans*.
//!
//! Dashboards fetch a view's result once and filter it locally, but the server
//! applies the same dashboard filter at the base-table scan (before aggregation).
//! The two agree exactly when DataFusion's optimizer can push the output predicate
//! all the way down: through pass-through projections, sorts and GROUP BY keys, but
//! not past an aggregate on another column, a LIMIT, or a computed column.
//!
//! The check plans `SELECT * FROM (<sql>) WHERE <predicate>` and the same without the
//! predicate, optimizes both, and compares them scan by scan. Local filtering is
//! equivalent when
//!   - nothing new is left above the scans (the predicate was pushed entirely), and
//!   - every scan of a table that has the predicate's columns gained exactly the
//!     predicate as it plans against that table directly (`SELECT * FROM t WHERE
//!     <predicate>`), and scans of tables without them gained nothing — which is
//!     what server-side injection does.

use std::collections::{BTreeSet, HashMap};

use anyhow::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::Column;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::prelude::SessionContext;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct ScanPlacement {
    pub table: String,
    /// The table has the predicate's columns (server-side injection filters it).
    pub applicable: bool,
    /// The output predicate reached this scan exactly as injection would place it.
    pub pushed: bool,
}

#[derive(Debug, Serialize)]
pub struct Placement {
    /// Filtering the output is equivalent to filtering the scans.
    pub local: bool,
    pub scans: Vec<ScanPlacement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Placement {
    fn no(reason: impl Into<String>) -> Self {
        Self { local: false, scans: Vec::new(), reason: Some(reason.into()) }
    }
}

/// Filters found in an optimized plan: per table scan (in plan order), the
/// conjuncts applied directly to it; and conjuncts filtering anything else.
#[derive(Default)]
struct Filters {
    scans: Vec<(String, BTreeSet<String>)>,
    residual: Vec<String>,
}

pub async fn filter_placement(ctx: &SessionContext, sql: &str, predicate: &str) -> Result<Placement> {
    let without = match optimized(ctx, &format!("SELECT * FROM ({sql}) AS __placement")).await {
        Ok(plan) => {
            // DataFusion 46's PushDownFilter moves predicates below a Sort with a fetch
            // (top-N), which changes which rows survive; never trust pushdown past a limit.
            if has_limit(&plan)? {
                return Ok(Placement::no("the query has a LIMIT: filtering first selects different rows"));
            }
            filters_of(&plan)?
        }
        Err(e) => return Ok(Placement::no(format!("query does not plan: {e}"))),
    };
    let with = match optimized(ctx, &format!("SELECT * FROM ({sql}) AS __placement WHERE {predicate}")).await {
        Ok(plan) => filters_of(&plan)?,
        Err(e) => return Ok(Placement::no(format!("predicate does not apply to the output: {e}"))),
    };
    if with.scans.len() != without.scans.len() || with.scans.iter().zip(&without.scans).any(|(a, b)| a.0 != b.0) {
        return Ok(Placement::no("the predicate changed the plan's scans"));
    }

    let mut leftover: HashMap<&str, isize> = HashMap::new();
    for c in &with.residual {
        *leftover.entry(c).or_default() += 1;
    }
    for c in &without.residual {
        *leftover.entry(c).or_default() -= 1;
    }
    let mut local = !leftover.values().any(|&n| n > 0);
    let mut reason = (!local).then(|| "the predicate stays above the scans (not pushed past an aggregate, limit or computed column)".to_string());

    let mut scans = Vec::new();
    let mut reference: HashMap<String, Option<BTreeSet<String>>> = HashMap::new();
    for ((table, after), (_, before)) in with.scans.iter().zip(&without.scans) {
        if !reference.contains_key(table) {
            reference.insert(table.clone(), table_conjuncts(ctx, table, predicate).await);
        }
        let added: BTreeSet<String> = after.difference(before).cloned().collect();
        let (applicable, pushed) = match &reference[table] {
            Some(expected) => (true, added == *expected),
            None => (false, added.is_empty()),
        };
        if !pushed {
            local = false;
            reason.get_or_insert_with(|| format!("{table}: the scan's filter differs from injecting the predicate there"));
        }
        scans.push(ScanPlacement { table: table.clone(), applicable, pushed });
    }
    Ok(Placement { local, scans, reason })
}

async fn optimized(ctx: &SessionContext, sql: &str) -> datafusion::error::Result<LogicalPlan> {
    let state = ctx.state();
    let plan = state.create_logical_plan(sql).await?;
    state.optimize(&plan)
}

/// The predicate's conjuncts as injection places them on `table`; None when the
/// table lacks its columns (injection skips it).
async fn table_conjuncts(ctx: &SessionContext, table: &str, predicate: &str) -> Option<BTreeSet<String>> {
    let plan = optimized(ctx, &format!("SELECT * FROM {table} WHERE {predicate}")).await.ok()?;
    let filters = filters_of(&plan).ok()?;
    let mut out: BTreeSet<String> = filters.residual.into_iter().collect();
    for (_, conjuncts) in filters.scans {
        out.extend(conjuncts);
    }
    Some(out)
}

fn filters_of(plan: &LogicalPlan) -> Result<Filters> {
    let mut out = Filters::default();
    // Conjuncts of Filter nodes sitting directly on a scan, keyed by the scan node.
    let mut on_scan: HashMap<*const LogicalPlan, Vec<String>> = HashMap::new();
    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::Filter(filter) => {
                let conjuncts = split_conjunction(&filter.predicate).into_iter().map(normalize).collect();
                match scan_below(&filter.input) {
                    Some(scan) => on_scan.entry(scan).or_default().extend::<Vec<String>>(conjuncts),
                    None => out.residual.extend::<Vec<String>>(conjuncts),
                }
            }
            LogicalPlan::TableScan(scan) => {
                let mut conjuncts: BTreeSet<String> =
                    scan.filters.iter().flat_map(|f| split_conjunction(f)).map(normalize).collect();
                if let Some(above) = on_scan.remove(&(node as *const LogicalPlan)) {
                    conjuncts.extend(above);
                }
                out.scans.push((scan.table_name.to_quoted_string(), conjuncts));
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(out)
}

fn has_limit(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= matches!(node, LogicalPlan::Limit(_)) || matches!(node, LogicalPlan::Sort(s) if s.fetch.is_some());
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// The scan a Filter's input is (looking through aliases).
fn scan_below(input: &LogicalPlan) -> Option<*const LogicalPlan> {
    match input {
        LogicalPlan::TableScan(_) => Some(input as *const LogicalPlan),
        LogicalPlan::SubqueryAlias(alias) => scan_below(&alias.input),
        _ => None,
    }
}

/// A conjunct's text with column qualifiers removed, so the same predicate compares
/// equal whether it was written against the table, an alias or the view's output.
fn normalize(expr: &Expr) -> String {
    expr.clone()
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) => Transformed::yes(Expr::Column(Column::new_unqualified(c.name))),
                other => Transformed::no(other),
            })
        })
        .map(|t| t.data.to_string())
        .unwrap_or_else(|_| expr.to_string())
}
