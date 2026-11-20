//! GROUP BY string-dictionary columns on their codes.
//!
//! DataFusion 46 groups a dictionary column through its generic row format, which
//! hydrates every row back to its string: per row, the string bytes are copied,
//! hashed and compared — slower than grouping the plain strings, and far slower than
//! grouping integers. Yet a dictionary column already *is* its groups: equal codes
//! mean equal values (within one dictionary). This rule regroups on the codes:
//!
//! ```text
//!   ProjectionExec        codes → Dictionary<K, Utf8> again (one lookup per group)
//!     AggregateExec       gby = [.., code], integer grouping
//!       AppendCodesExec   appends `code` = the dictionary column's codes (UInt32)
//!         <input>
//! ```
//!
//! `AppendCodesExec` declares no input ordering, so the aggregate hash-groups even when
//! another key is sorted (e.g. `GROUP BY _epoch, airline`): DataFusion's partially
//! sorted grouping emits groups early to bound memory on unbounded input, which costs
//! time and buys nothing for in-memory flex data with few groups per epoch.
//!
//! The output schema is unchanged. Codes come from one dictionary per query, merged
//! as batches arrive ([`MergedDictionary`]): batches sharing a dictionary — every
//! batch of a store table, whose static columns and (merged) streaming dictionaries
//! are shared arrays — reuse their codes as they are; a batch with another
//! dictionary is remapped through a small lookup built once for that dictionary.
//! Duplicate dictionary values (possible after `concat`) map to one code, so groups
//! are always by value, exactly as before.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, PrimitiveArray, RecordBatch, RecordBatchOptions, StringArray, UInt32Array,
};
use arrow::buffer::ScalarBuffer;
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, DataType, Field, Int16Type, Int32Type, Int64Type, Int8Type, Schema, UInt16Type, UInt32Type,
    SchemaRef, UInt64Type, UInt8Type,
};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlanProperties, PlanProperties, SendableRecordBatchStream};
use futures::StreamExt;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{internal_err, DataFusionError, Result};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;

/// Physical optimizer rule; `enabled` lets the host A/B it at runtime.
#[derive(Debug)]
pub struct DictionaryGroupRule {
    pub enabled: Arc<AtomicBool>,
}

impl PhysicalOptimizerRule for DictionaryGroupRule {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.enabled.load(Ordering::Relaxed) {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            if let Some(agg) = node.as_any().downcast_ref::<AggregateExec>() {
                if let Some(plan) = regroup_on_codes(agg)? {
                    return Ok(Transformed::yes(plan));
                }
            }
            Ok(Transformed::no(node))
        })
        .data()
    }

    fn name(&self) -> &str {
        "dictionary_group"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A string dictionary type's key type, if `dt` is one this rule handles.
fn string_dictionary_key(dt: &DataType) -> Option<&DataType> {
    match dt {
        DataType::Dictionary(k, v) if **v == DataType::Utf8 && k.is_dictionary_key_type() => Some(k),
        _ => None,
    }
}

/// The rewritten plan for `agg`, or None if it groups no string-dictionary column.
fn regroup_on_codes(agg: &AggregateExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // Single-phase only: a partial aggregate's output feeds a final one by schema.
    if !matches!(agg.mode(), AggregateMode::Single | AggregateMode::SinglePartitioned) || !agg.group_expr().is_single() {
        return Ok(None);
    }
    let input = agg.input();
    let in_schema = input.schema();
    // Group expressions that are plain dictionary columns of the input.
    let targets: Vec<(usize, usize, DataType)> = agg
        .group_expr()
        .expr()
        .iter()
        .enumerate()
        .filter_map(|(g, (e, _))| {
            let col = e.as_any().downcast_ref::<Column>()?;
            let dt = in_schema.field(col.index()).data_type();
            string_dictionary_key(dt)?;
            Some((g, col.index(), dt.clone()))
        })
        .collect();
    if targets.is_empty() {
        return Ok(None);
    }

    // Below: every input column, then one code column per target.
    let mut below: Vec<(Arc<dyn PhysicalExpr>, String)> = in_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>, f.name().clone()))
        .collect();
    let mut group = agg.group_expr().expr().to_vec();
    let mut dictionaries = Vec::new();
    for (g, col, _) in &targets {
        let merged = Arc::new(Mutex::new(MergedDictionary::default()));
        let name = format!("__dict_codes_{g}");
        let codes = DictionaryCodes { input: Arc::new(Column::new(in_schema.field(*col).name(), *col)), merged: merged.clone() };
        group[*g] = (Arc::new(Column::new(&name, below.len())) as Arc<dyn PhysicalExpr>, group[*g].1.clone());
        below.push((Arc::new(codes), name));
        dictionaries.push(merged);
    }
    let below = Arc::new(AppendCodesExec::try_new(below.split_off(in_schema.fields().len()), input.clone())?);
    let regrouped = AggregateExec::try_new(
        *agg.mode(),
        PhysicalGroupBy::new_single(group),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        below.clone(),
        below.schema(),
    )?
    .with_limit(agg.limit());
    let regrouped: Arc<dyn ExecutionPlan> = Arc::new(regrouped);

    // Above: the aggregate's columns, with codes turned back into the dictionary type.
    let out = agg.schema();
    let mut above: Vec<(Arc<dyn PhysicalExpr>, String)> = out
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>, f.name().clone()))
        .collect();
    for ((g, _, dt), merged) in targets.iter().zip(dictionaries) {
        let field = out.field(*g);
        let decode = DictionaryFromCodes {
            input: Arc::new(Column::new(field.name(), *g)),
            merged,
            data_type: dt.clone(),
            nullable: field.is_nullable(),
        };
        above[*g].0 = Arc::new(decode);
    }
    let plan = Arc::new(ProjectionExec::try_new(above, regrouped)?);
    if plan.schema().fields() != out.fields() {
        return internal_err!("dictionary_group: rewritten aggregate changed its schema");
    }
    Ok(Some(plan))
}

// ── Appending the code columns (unordered, so the aggregate hash-groups) ─────

#[derive(Debug)]
struct AppendCodesExec {
    input: Arc<dyn ExecutionPlan>,
    codes: Vec<(Arc<dyn PhysicalExpr>, String)>,
    schema: SchemaRef,
    props: PlanProperties,
}

impl AppendCodesExec {
    fn try_new(codes: Vec<(Arc<dyn PhysicalExpr>, String)>, input: Arc<dyn ExecutionPlan>) -> Result<Self> {
        let in_schema = input.schema();
        let mut fields: Vec<Field> = in_schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        for (e, name) in &codes {
            fields.push(Field::new(name, e.data_type(&in_schema)?, e.nullable(&in_schema)?));
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, in_schema.metadata().clone()));
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        );
        Ok(Self { input, codes, schema, props })
    }
}

impl DisplayAs for AppendCodesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let codes: Vec<String> = self.codes.iter().map(|(e, n)| format!("{e} as {n}")).collect();
        write!(f, "AppendCodesExec: [{}]", codes.join(", "))
    }
}

impl ExecutionPlan for AppendCodesExec {
    fn name(&self) -> &str {
        "AppendCodesExec"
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
        Ok(Arc::new(Self::try_new(self.codes.clone(), children[0].clone())?))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (schema, codes) = (self.schema.clone(), self.codes.clone());
        let input = self.input.execute(partition, context)?;
        let out = input.map(move |batch| {
            let batch = batch?;
            let mut columns = batch.columns().to_vec();
            for (e, _) in &codes {
                columns.push(e.evaluate(&batch)?.into_array(batch.num_rows())?);
            }
            let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &opts)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), out)))
    }
}

// ── One merged dictionary per regrouped column, per query ────────────────────

/// The dictionary a query's codes refer to: the first dictionary seen, extended by
/// values of any other dictionary the input brings. Codes are assigned per distinct
/// value, so groups are by value even across dictionaries or with duplicate entries.
#[derive(Default)]
struct MergedDictionary {
    /// Value → code.
    codes: HashMap<Box<str>, u32>,
    /// Code → value (the merged dictionary, in code order).
    values: Vec<Option<Box<str>>>,
    /// Dictionaries already mapped: their values array and local code → merged code
    /// (`None`: identity — the first dictionary, if its values are unique).
    seen: Vec<(ArrayRef, Option<Arc<Vec<u32>>>)>,
    /// `values` as a StringArray, rebuilt only after `values` grows.
    array: Option<ArrayRef>,
}

impl MergedDictionary {
    /// Local code → merged code for `dict` (None when codes carry over unchanged).
    fn remap(&mut self, dict: &ArrayRef) -> Result<Option<Arc<Vec<u32>>>> {
        if let Some((_, map)) = self.seen.iter().find(|(d, _)| Arc::ptr_eq(d, dict) || d.to_data().ptr_eq(&dict.to_data())) {
            return Ok(map.clone());
        }
        let strings = dict.as_string_opt::<i32>().ok_or_else(|| DataFusionError::Internal("dictionary values are not Utf8".into()))?;
        let first = self.values.is_empty();
        let mut map = Vec::with_capacity(strings.len());
        for v in strings.iter() {
            // A null value gets one code of its own, decoded back to null.
            let key: Box<str> = match v {
                Some(s) => s.into(),
                None => "\u{0}__null__".into(),
            };
            let next = self.values.len() as u32;
            let code = *self.codes.entry(key).or_insert(next);
            if code == next {
                self.values.push(v.map(Into::into));
                self.array = None;
            }
            map.push(code);
        }
        let identity = first && map.iter().enumerate().all(|(i, &c)| c as usize == i);
        if identity {
            self.array = Some(dict.clone()); // decode with the original values: no copy
        }
        let map = (!identity).then(|| Arc::new(map));
        self.seen.push((dict.clone(), map.clone()));
        Ok(map)
    }

    fn values_array(&mut self) -> ArrayRef {
        self.array
            .get_or_insert_with(|| Arc::new(self.values.iter().map(|v| v.as_deref()).collect::<StringArray>()) as ArrayRef)
            .clone()
    }
}

/// Codes of a dictionary array as merged codes (nulls stay null).
fn codes_of<K: ArrowDictionaryKeyType>(arr: &dyn Array, merged: &mut MergedDictionary) -> Result<UInt32Array> {
    let dict = arr.as_any().downcast_ref::<DictionaryArray<K>>().ok_or_else(|| DataFusionError::Internal("expected a dictionary array".into()))?;
    let map = merged.remap(dict.values())?;
    let keys = dict.keys();
    let values: ScalarBuffer<u32> = match &map {
        None => keys.values().iter().map(|k| k.as_usize() as u32).collect(),
        // Null slots may hold any key: clamp so the lookup stays in bounds.
        Some(m) => keys.values().iter().map(|k| m.get(k.as_usize()).copied().unwrap_or(0)).collect(),
    };
    Ok(UInt32Array::new(values, keys.nulls().cloned()))
}

fn dictionary_codes(arr: &dyn Array, merged: &mut MergedDictionary) -> Result<UInt32Array> {
    match arr.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => codes_of::<Int8Type>(arr, merged),
            DataType::Int16 => codes_of::<Int16Type>(arr, merged),
            DataType::Int32 => codes_of::<Int32Type>(arr, merged),
            DataType::Int64 => codes_of::<Int64Type>(arr, merged),
            DataType::UInt8 => codes_of::<UInt8Type>(arr, merged),
            DataType::UInt16 => codes_of::<UInt16Type>(arr, merged),
            DataType::UInt32 => codes_of::<UInt32Type>(arr, merged),
            DataType::UInt64 => codes_of::<UInt64Type>(arr, merged),
            k => internal_err!("unsupported dictionary key type {k}"),
        },
        dt => internal_err!("expected a dictionary column, got {dt}"),
    }
}

// ── Physical expressions ─────────────────────────────────────────────────────

/// A string-dictionary column → its merged codes (UInt32).
#[derive(Debug)]
struct DictionaryCodes {
    input: Arc<dyn PhysicalExpr>,
    merged: Arc<Mutex<MergedDictionary>>,
}

/// Merged codes → the original dictionary type, over the merged dictionary.
#[derive(Debug)]
struct DictionaryFromCodes {
    input: Arc<dyn PhysicalExpr>,
    merged: Arc<Mutex<MergedDictionary>>,
    data_type: DataType,
    nullable: bool,
}

impl fmt::Debug for MergedDictionary {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "MergedDictionary({} values)", self.values.len())
    }
}

macro_rules! by_identity {
    ($t:ty) => {
        impl PartialEq for $t {
            fn eq(&self, other: &Self) -> bool {
                Arc::ptr_eq(&self.merged, &other.merged) && self.input.eq(&other.input)
            }
        }
        impl Eq for $t {}
        impl Hash for $t {
            fn hash<H: Hasher>(&self, state: &mut H) {
                (Arc::as_ptr(&self.merged) as usize).hash(state);
                self.input.hash(state);
            }
        }
    };
}
by_identity!(DictionaryCodes);
by_identity!(DictionaryFromCodes);

impl fmt::Display for DictionaryCodes {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "dictionary_codes({})", self.input)
    }
}

impl fmt::Display for DictionaryFromCodes {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "dictionary_from_codes({})", self.input)
    }
}

fn lock(m: &Mutex<MergedDictionary>) -> Result<std::sync::MutexGuard<'_, MergedDictionary>> {
    m.lock().map_err(|_| DataFusionError::Internal("merged dictionary lock poisoned".into()))
}

impl PhysicalExpr for DictionaryCodes {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::UInt32)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.input.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let arr = self.input.evaluate(batch)?.into_array(batch.num_rows())?;
        let codes = dictionary_codes(arr.as_ref(), &mut *lock(&self.merged)?)?;
        Ok(ColumnarValue::Array(Arc::new(codes)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self { input: children[0].clone(), merged: self.merged.clone() }))
    }
}

impl PhysicalExpr for DictionaryFromCodes {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(self.data_type.clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(self.nullable)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let arr = self.input.evaluate(batch)?.into_array(batch.num_rows())?;
        let codes: &PrimitiveArray<UInt32Type> = arr.as_primitive_opt().ok_or_else(|| DataFusionError::Internal("expected UInt32 codes".into()))?;
        let values = lock(&self.merged)?.values_array();
        // Codes as the column's own key type (fails only if the merged dictionary
        // outgrew it — as casting the strings back would).
        let DataType::Dictionary(key, _) = &self.data_type else { return internal_err!("not a dictionary type") };
        let keys = cast_with_options(codes, key, &CastOptions { safe: false, ..Default::default() })?;
        let dict = arrow::array::make_array(
            keys.to_data().into_builder().data_type(self.data_type.clone()).child_data(vec![values.to_data()]).build()?,
        );
        Ok(ColumnarValue::Array(dict))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            input: children[0].clone(),
            merged: self.merged.clone(),
            data_type: self.data_type.clone(),
            nullable: self.nullable,
        }))
    }
}
