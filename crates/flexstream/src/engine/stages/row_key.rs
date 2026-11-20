//! Shared composite-key handling for stateful stages.
//!
//! Stages that group rows by a composite key (`array_collect`, `table_join`)
//! need three things: a stable byte-encoding of the key for use as a HashMap
//! key, the ability to rebuild key columns on the output batch, and a clear
//! error when a key column has a type we cannot group on.
//!
//! Grouping and output are deliberately separated. Grouping reads through a
//! *widened* view of the column (every integer width and timestamp unit
//! becomes `Int64`; every string flavour and dictionary becomes `Utf8`), which
//! keeps the match arms small. Output is rebuilt from the *original* column via
//! `arrow::compute::take`, so a `Timestamp(Millisecond)` key column emits a
//! `Timestamp(Millisecond)` output column rather than a bare `Int64`.

use anyhow::{anyhow, Context, Result};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, UInt32Array,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

/// A widened, per-column reader used only for grouping.
#[derive(Debug)]
enum KeyReader {
    Str(StringArray),
    I64(Int64Array),
    F64(Float64Array),
    Bool(BooleanArray),
}

/// One resolved key column: the original array (for output) plus a widened
/// reader (for grouping).
#[derive(Debug)]
pub struct KeyColumn {
    pub name: String,
    orig: ArrayRef,
    reader: KeyReader,
}

impl KeyColumn {
    /// Extract row `row` as a standalone one-row array of the ORIGINAL type.
    ///
    /// Uses `take`, which allocates fresh buffers, so the returned array does
    /// not pin the parent batch alive. That matters for the persistent collect
    /// modes, where a key may sit in state across many batches.
    pub fn one_row(&self, row: usize) -> Result<ArrayRef> {
        one_row(&self.orig, row)
    }

    /// The original Arrow type of this key column.
    pub fn data_type(&self) -> &DataType {
        self.orig.data_type()
    }
}

/// Extract row `row` of `col` as a standalone one-row array of the same type.
pub fn one_row(col: &ArrayRef, row: usize) -> Result<ArrayRef> {
    let idx = UInt32Array::from(vec![row as u32]);
    arrow::compute::take(col.as_ref(), &idx, None)
        .map_err(|e| anyhow!("row_key: take failed: {e}"))
}

/// Concatenate one-row arrays (as produced by `one_row`) into a single column.
pub fn concat_rows(rows: &[ArrayRef]) -> Result<ArrayRef> {
    let refs: Vec<&dyn Array> = rows.iter().map(|a| a.as_ref()).collect();
    arrow::compute::concat(&refs).map_err(|e| anyhow!("row_key: concat failed: {e}"))
}

/// Resolve named key columns out of `batch`, widening each for grouping.
///
/// Errors — never silently degrades — when a column is missing or has a type
/// that cannot serve as a grouping key.
pub fn resolve_key_columns(batch: &RecordBatch, names: &[String]) -> Result<Vec<KeyColumn>> {
    let missing = names
        .iter()
        .find(|n| batch.schema().index_of(n).is_err())
        .cloned();
    match try_resolve_key_columns(batch, names)? {
        Some(cols) => Ok(cols),
        None => Err(anyhow!(
            "row_key: key column '{}' not found in batch",
            missing.unwrap_or_default()
        )),
    }
}

/// Like `resolve_key_columns`, but returns `Ok(None)` when a named column is
/// simply absent from the batch.
///
/// The distinction matters in `json_unnest` pipelines, where one stage sees
/// every named sub-table: an absent column means "this sub-table is not the one
/// I collect from", which must be a pass-through, whereas a column that is
/// present but has an ungroupable type is a config bug and stays a hard error.
pub fn try_resolve_key_columns(
    batch: &RecordBatch,
    names: &[String],
) -> Result<Option<Vec<KeyColumn>>> {
    let schema = batch.schema();
    let mut out = Vec::with_capacity(names.len());

    for name in names {
        let Ok(idx) = schema.index_of(name) else {
            return Ok(None);
        };
        let orig = batch.column(idx).clone();
        let reader = widen(&orig).with_context(|| format!("row_key: key column '{}'", name))?;
        out.push(KeyColumn {
            name: name.clone(),
            orig,
            reader,
        });
    }

    Ok(Some(out))
}

/// Cast a column into one of the four groupable representations.
///
/// `cast` is a no-op clone when the type already matches, so the common
/// `Utf8`/`Int64` cases cost nothing.
fn widen(col: &ArrayRef) -> Result<KeyReader> {
    use DataType::*;
    let dt = col.data_type();

    let target = match dt {
        Utf8 | LargeUtf8 | Utf8View => Utf8,
        Dictionary(_, value) if matches!(**value, Utf8 | LargeUtf8) => Utf8,
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => Int64,
        Date32 | Date64 | Timestamp(_, _) | Time32(_) | Time64(_) => Int64,
        Float16 | Float32 | Float64 => Float64,
        Boolean => Boolean,
        other => {
            return Err(anyhow!(
                "unsupported key column type {:?} — groupable types are string, \
                 dictionary-of-string, any integer, any timestamp/date/time, \
                 float, and boolean",
                other
            ))
        }
    };

    let cast = arrow::compute::cast(col.as_ref(), &target)
        .map_err(|e| anyhow!("cannot cast {:?} to {:?}: {e}", dt, target))?;

    Ok(match target {
        Utf8 => KeyReader::Str(cast.as_any().downcast_ref::<StringArray>().unwrap().clone()),
        Int64 => KeyReader::I64(cast.as_any().downcast_ref::<Int64Array>().unwrap().clone()),
        Float64 => KeyReader::F64(cast.as_any().downcast_ref::<Float64Array>().unwrap().clone()),
        Boolean => KeyReader::Bool(cast.as_any().downcast_ref::<BooleanArray>().unwrap().clone()),
        _ => unreachable!("target is one of the four arms above"),
    })
}

/// Append a collision-free encoding of the composite key at `row` to `buf`.
///
/// Strings are length-prefixed (`3:abc|`) so a value containing the separator
/// cannot impersonate a field boundary, and nulls use a dedicated `#|` marker
/// so `None` and `""` stay distinct.
pub fn encode_key(cols: &[KeyColumn], row: usize, buf: &mut String) {
    use std::fmt::Write;
    for col in cols {
        match &col.reader {
            KeyReader::Str(a) => {
                if a.is_null(row) {
                    buf.push_str("#|");
                } else {
                    let s = a.value(row);
                    let _ = write!(buf, "{}:{}|", s.len(), s);
                }
            }
            KeyReader::I64(a) => {
                if a.is_null(row) {
                    buf.push_str("#|");
                } else {
                    let _ = write!(buf, "{}|", a.value(row));
                }
            }
            KeyReader::F64(a) => {
                if a.is_null(row) {
                    buf.push_str("#|");
                } else {
                    let _ = write!(buf, "{}|", a.value(row));
                }
            }
            KeyReader::Bool(a) => {
                if a.is_null(row) {
                    buf.push_str("#|");
                } else {
                    let _ = write!(buf, "{}|", a.value(row));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, DictionaryArray, Int32Array, StringArray, TimestampMillisecondArray,
    };
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
    use std::sync::Arc;

    fn batch_of(fields: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let schema = Arc::new(Schema::new(
            fields
                .iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        RecordBatch::try_new(schema, fields.into_iter().map(|(_, a)| a).collect()).unwrap()
    }

    /// The bug this module exists to fix: a Timestamp key column used to fall
    /// through to a null scalar, collapsing every row into one group.
    #[test]
    fn timestamp_key_produces_distinct_groups() {
        let ts: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![100i64, 100, 200]));
        let batch = batch_of(vec![("record_ts", ts)]);
        let cols = resolve_key_columns(&batch, &["record_ts".to_string()]).unwrap();

        let mut keys = Vec::new();
        for row in 0..3 {
            let mut buf = String::new();
            encode_key(&cols, row, &mut buf);
            keys.push(buf);
        }
        assert_eq!(keys[0], keys[1], "same timestamp must share a group");
        assert_ne!(keys[0], keys[2], "different timestamps must not share a group");
    }

    /// `enum32` decodes to Dictionary(Int32, Utf8) and had the same failure mode.
    #[test]
    fn dictionary_key_produces_distinct_groups() {
        let dict: DictionaryArray<Int32Type> = vec!["bs-a", "bs-a", "bs-b"].into_iter().collect();
        let batch = batch_of(vec![("bs_id", Arc::new(dict) as ArrayRef)]);
        let cols = resolve_key_columns(&batch, &["bs_id".to_string()]).unwrap();

        let mut keys = Vec::new();
        for row in 0..3 {
            let mut buf = String::new();
            encode_key(&cols, row, &mut buf);
            keys.push(buf);
        }
        assert_eq!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
    }

    /// Composite keys must not collide: `[None, "x"]` and `["", "x"]` are different.
    #[test]
    fn null_and_empty_string_do_not_collide() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![None, Some("")]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), Some("x")]));
        let batch = batch_of(vec![("a", a), ("b", b)]);
        let cols = resolve_key_columns(&batch, &["a".to_string(), "b".to_string()]).unwrap();

        let mut k0 = String::new();
        encode_key(&cols, 0, &mut k0);
        let mut k1 = String::new();
        encode_key(&cols, 1, &mut k1);
        assert_ne!(k0, k1);
    }

    /// Separator injection must not let one value impersonate two.
    #[test]
    fn separator_in_value_does_not_collide() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("x|y"), Some("x")]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![Some("z"), Some("y|z")]));
        let batch = batch_of(vec![("a", a), ("b", b)]);
        let cols = resolve_key_columns(&batch, &["a".to_string(), "b".to_string()]).unwrap();

        let mut k0 = String::new();
        encode_key(&cols, 0, &mut k0);
        let mut k1 = String::new();
        encode_key(&cols, 1, &mut k1);
        assert_ne!(k0, k1);
    }

    /// Reconstructing an output column must preserve the ORIGINAL Arrow type,
    /// not the widened type used for grouping.
    #[test]
    fn one_row_preserves_original_type() {
        let ts: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![100i64, 200]));
        let batch = batch_of(vec![("record_ts", ts)]);
        let cols = resolve_key_columns(&batch, &["record_ts".to_string()]).unwrap();

        let r0 = cols[0].one_row(0).unwrap();
        let r1 = cols[0].one_row(1).unwrap();
        let joined = concat_rows(&[r0, r1]).unwrap();

        assert_eq!(
            joined.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None),
            "output must stay a Timestamp, not become Int64"
        );
        let vals = joined
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(vals.value(0), 100);
        assert_eq!(vals.value(1), 200);
    }

    /// An unsupported key type must be a loud error, never a silent null group.
    #[test]
    fn unsupported_key_type_is_an_error() {
        let list = arrow::array::ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2)]),
        ]);
        let batch = batch_of(vec![("bad", Arc::new(list) as ArrayRef)]);
        let err = resolve_key_columns(&batch, &["bad".to_string()]).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("bad"), "error must name the column: {msg}");
    }

    #[test]
    fn missing_key_column_is_an_error() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let batch = batch_of(vec![("a", a)]);
        let err = resolve_key_columns(&batch, &["nope".to_string()]).unwrap_err();
        assert!(format!("{err:#}").contains("nope"));
    }
}
