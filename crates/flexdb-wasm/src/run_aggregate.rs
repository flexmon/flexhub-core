//! Hash-free aggregation for inputs already sorted on every GROUP BY key.
//!
//! A flex scan emits one batch per epoch, in epoch order, and declares that
//! ordering. DataFusion still runs a hash aggregation for `GROUP BY _epoch_start`
//! — hashing every row to rediscover groups the layout already knows. When the
//! planner reports the aggregate's input as fully sorted on its group keys
//! (`InputOrderMode::Sorted`), this rule swaps in [`RunAggregateExec`], which
//! feeds each run of equal keys straight into DataFusion's own accumulators.
//! Any aggregate function works unchanged; only the grouping strategy differs.

use std::any::Any;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::array::{new_empty_array, ArrayRef, RecordBatch};
use arrow::compute::partition;
use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Accumulator;
use arrow::compute::SortOptions;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, InputOrderMode, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt;

/// Physical optimizer rule; `enabled` lets the host A/B it at runtime.
#[derive(Debug)]
pub struct RunAggregateRule {
    pub enabled: Arc<AtomicBool>,
}

impl PhysicalOptimizerRule for RunAggregateRule {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.enabled.load(Ordering::Relaxed) {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            if let Some(agg) = node.as_any().downcast_ref::<AggregateExec>() {
                if let Some(run) = RunAggregateExec::try_new(agg) {
                    return Ok(Transformed::yes(Arc::new(run) as Arc<dyn ExecutionPlan>));
                }
            }
            Ok(Transformed::no(node))
        })
        .data()
    }

    fn name(&self) -> &str {
        "run_aggregate"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Debug)]
pub struct RunAggregateExec {
    input: Arc<dyn ExecutionPlan>,
    group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)>,
    aggr: Vec<Arc<AggregateFunctionExpr>>,
    /// Per group expression: the input columns it reads, if all of them are sorted.
    const_cols: Vec<Option<Vec<usize>>>,
    schema: SchemaRef,
    props: PlanProperties,
}

fn is_sorted(eq: &EquivalenceProperties, col: &Column) -> bool {
    [false, true].iter().flat_map(|&d| [false, true].map(move |n| (d, n))).any(|(descending, nulls_first)| {
        eq.ordering_satisfy(&LexOrdering::new(vec![PhysicalSortExpr {
            expr: Arc::new(col.clone()),
            options: SortOptions { descending, nulls_first },
        }]))
    })
}

impl RunAggregateExec {
    /// Only plain single-phase aggregates over fully sorted, single-partition input.
    fn try_new(agg: &AggregateExec) -> Option<Self> {
        let eligible = matches!(agg.mode(), AggregateMode::Single | AggregateMode::SinglePartitioned)
            && agg.group_expr().is_single()
            && !agg.group_expr().expr().is_empty()
            && *agg.input_order_mode() == InputOrderMode::Sorted
            && agg.filter_expr().iter().all(Option::is_none)
            && agg.aggr_expr().iter().all(|a| a.order_bys().is_none_or(|o| o.is_empty()))
            && agg.input().output_partitioning().partition_count() == 1;
        if !eligible {
            return None;
        }
        let props = PlanProperties::new(
            agg.properties().equivalence_properties().clone(),
            agg.properties().output_partitioning().clone(),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        // A group expression over sorted columns is constant across any run of equal
        // values in those columns, so it can be evaluated once per run instead of per row.
        let eq = agg.input().equivalence_properties();
        let const_cols = agg
            .group_expr()
            .expr()
            .iter()
            .map(|(e, _)| {
                let cols = collect_columns(e);
                cols.iter().all(|c| is_sorted(eq, c)).then(|| cols.iter().map(Column::index).collect())
            })
            .collect();
        Some(Self {
            input: agg.input().clone(),
            group_exprs: agg.group_expr().expr().to_vec(),
            aggr: agg.aggr_expr().to_vec(),
            const_cols,
            schema: agg.schema(),
            props,
        })
    }
}

impl DisplayAs for RunAggregateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let gby: Vec<_> = self.group_exprs.iter().map(|(_, n)| n.as_str()).collect();
        let aggr: Vec<_> = self.aggr.iter().map(|a| a.name()).collect();
        write!(f, "RunAggregateExec: gby=[{}], aggr=[{}]", gby.join(", "), aggr.join(", "))
    }
}

impl ExecutionPlan for RunAggregateExec {
    fn name(&self) -> &str {
        "RunAggregateExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children[0].clone(),
            group_exprs: self.group_exprs.clone(),
            aggr: self.aggr.clone(),
            const_cols: self.const_cols.clone(),
            schema: self.schema.clone(),
            props: self.props.clone(),
        }))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut input = self.input.execute(partition, context)?;
        let mut state = RunState {
            group_exprs: self.group_exprs.iter().map(|(e, _)| e.clone()).collect(),
            aggr: self.aggr.clone(),
            run_cols: self.const_cols.iter().try_fold(Vec::new(), |mut all, cols| {
                all.extend(cols.as_ref()?);
                all.sort_unstable();
                all.dedup();
                Some(all)
            }),
            schema: self.schema.clone(),
            current: None,
            accs: Vec::new(),
            keys_out: vec![Vec::new(); self.group_exprs.len()],
            aggs_out: vec![Vec::new(); self.aggr.len()],
        };
        let fut = async move {
            while let Some(batch) = input.next().await {
                state.push(&batch?)?;
            }
            state.finish()
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::once(fut))))
    }
}

struct RunState {
    group_exprs: Vec<Arc<dyn PhysicalExpr>>,
    aggr: Vec<Arc<AggregateFunctionExpr>>,
    /// Sorted input columns covering every group expression, if there are such.
    run_cols: Option<Vec<usize>>,
    schema: SchemaRef,
    current: Option<Vec<ScalarValue>>,
    accs: Vec<Box<dyn Accumulator>>,
    keys_out: Vec<Vec<ScalarValue>>,
    aggs_out: Vec<Vec<ScalarValue>>,
}

fn key_at(keys: &[ArrayRef], row: usize) -> Result<Vec<ScalarValue>> {
    keys.iter().map(|k| ScalarValue::try_from_array(k, row)).collect()
}

impl RunState {
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let inputs = self
            .aggr
            .iter()
            .map(|a| a.expressions().iter().map(|e| e.evaluate(batch)?.into_array(n)).collect::<Result<Vec<_>>>())
            .collect::<Result<Vec<_>>>()?;
        for (r, key) in self.runs(batch)? {
            if self.current.as_ref() != Some(&key) {
                self.flush()?;
                self.accs = self.aggr.iter().map(|a| a.create_accumulator()).collect::<Result<_>>()?;
                self.current = Some(key);
            }
            for (acc, cols) in self.accs.iter_mut().zip(&inputs) {
                let slice: Vec<ArrayRef> = cols.iter().map(|c| c.slice(r.start, r.len())).collect();
                acc.update_batch(&slice)?;
            }
        }
        Ok(())
    }

    /// Split a batch into runs of equal group keys, with each run's key.
    fn runs(&self, batch: &RecordBatch) -> Result<Vec<(Range<usize>, Vec<ScalarValue>)>> {
        let n = batch.num_rows();
        let same_ends = |cols: &[ArrayRef]| -> Result<bool> { Ok(key_at(cols, 0)? == key_at(cols, n - 1)?) };
        if let Some(run_cols) = &self.run_cols {
            // Every group expression reads only sorted input columns: rows with equal
            // values in those columns have equal keys, so split on the (cheap) columns
            // and evaluate the (possibly expensive) expressions once per run.
            let cols: Vec<ArrayRef> = run_cols.iter().map(|&i| batch.column(i).clone()).collect();
            let ranges = if cols.is_empty() || same_ends(&cols)? { vec![0..n] } else { partition(&cols)?.ranges() };
            return ranges
                .into_iter()
                .map(|r| {
                    let row = batch.slice(r.start, 1);
                    let key = self.group_exprs.iter().map(|e| e.evaluate(&row)?.into_array(1)).collect::<Result<Vec<_>>>()?;
                    Ok((r, key_at(&key, 0)?))
                })
                .collect();
        }
        let keys = self.group_exprs.iter().map(|e| e.evaluate(batch)?.into_array(n)).collect::<Result<Vec<_>>>()?;
        // Input is sorted on the keys, so equal first and last rows mean one run.
        let ranges = if same_ends(&keys)? { vec![0..n] } else { partition(&keys)?.ranges() };
        ranges.into_iter().map(|r| Ok((r.clone(), key_at(&keys, r.start)?))).collect()
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(key) = self.current.take() {
            for (out, v) in self.keys_out.iter_mut().zip(key) {
                out.push(v);
            }
            for (out, acc) in self.aggs_out.iter_mut().zip(self.accs.iter_mut()) {
                out.push(acc.evaluate()?);
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<RecordBatch> {
        self.flush()?;
        let fields = self.schema.fields().clone();
        let columns = self
            .keys_out
            .into_iter()
            .chain(self.aggs_out)
            .zip(fields.iter())
            .map(|(values, field)| {
                if values.is_empty() {
                    Ok(new_empty_array(field.data_type()))
                } else {
                    let arr = ScalarValue::iter_to_array(values)?;
                    Ok(if arr.data_type() == field.data_type() { arr } else { arrow::compute::cast(&arr, field.data_type())? })
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}
