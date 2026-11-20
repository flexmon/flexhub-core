//! Shard encoding for JavaScript: the SHD4 writer the native writers use
//! (`flex_format::shard`), from typed-array columns.
//!
//! A column is `{ name, type, data, dictionary?, validity? }`, the shape Globe Trotter's
//! data SDK encoders already build: `type` is a flex type name, `data` the values'
//! little-endian bytes (a typed array), `dictionary` the strings a `dict_string` /
//! `dict_string32` column's codes index (code 0xFFFF / 0xFFFFFFFF = null; so is a code
//! past the end of the dictionary, which has no string to stand for). `validity` is one
//! byte per row, 0 = null (a missing sample), stored as the column's validity bitmap
//! (a float column's null slots hold NaN); a dictionary column's row is null if either
//! its code or its validity byte says so.
//! Columns may differ in length (a per-entity id next to per-epoch values).

use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use arrow::array::{
    make_array, Array, ArrayRef, BooleanArray, DictionaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, StringArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{UInt16Type, UInt32Type};
use flex_format::shard::{encode_shard_v4_columns, CodecPolicy, EncodeOptionsV4};

use crate::flex_table::nan_nulls;

/// One column to encode (see the module docs).
pub struct EncodeColumn {
    pub name: String,
    pub type_name: String,
    pub bytes: Vec<u8>,
    pub dictionary: Option<Vec<String>>,
    /// One byte per row, 0 = null.
    pub validity: Option<Vec<u8>>,
}

fn words<const N: usize, T>(bytes: &[u8], f: fn([u8; N]) -> T) -> Result<Vec<T>> {
    if bytes.len() % N != 0 {
        bail!("{} bytes is not a whole number of {N}-byte values", bytes.len());
    }
    Ok(bytes.chunks_exact(N).map(|c| f(c.try_into().unwrap())).collect())
}

/// The Arrow array for a column's bytes (the type the shard stores it as), with its
/// `validity` applied.
pub fn column_array(col: &EncodeColumn) -> Result<ArrayRef> {
    let arr = values_array(col)?;
    let Some(validity) = &col.validity else { return Ok(arr) };
    if validity.len() != arr.len() {
        bail!("column '{}': validity has {} bytes, the column has {} rows (one byte per row)", col.name, validity.len(), arr.len());
    }
    let valid = NullBuffer::from(validity.iter().map(|&v| v != 0).collect::<Vec<_>>());
    // Null where either says null (a dictionary code with no string stays null).
    let nulls = NullBuffer::union(arr.nulls(), Some(&valid));
    // A float's null slots are written as NaN, so a reader's raw view shows the gap too.
    Ok(nan_nulls(make_array(arr.to_data().into_builder().nulls(nulls).build()?)))
}

fn values_array(col: &EncodeColumn) -> Result<ArrayRef> {
    let b = &col.bytes;
    let dict = || {
        let values = col.dictionary.as_ref().ok_or_else(|| anyhow!("column '{}': {} needs a dictionary", col.name, col.type_name))?;
        Ok::<_, anyhow::Error>(Arc::new(StringArray::from_iter_values(values.iter())))
    };
    Ok(match col.type_name.as_str() {
        "float32" => Arc::new(Float32Array::from(words(b, f32::from_le_bytes)?)),
        "float64" => Arc::new(Float64Array::from(words(b, f64::from_le_bytes)?)),
        "int8" => Arc::new(Int8Array::from(words(b, i8::from_le_bytes)?)),
        "int16" => Arc::new(Int16Array::from(words(b, i16::from_le_bytes)?)),
        "int32" => Arc::new(Int32Array::from(words(b, i32::from_le_bytes)?)),
        "int64" => Arc::new(Int64Array::from(words(b, i64::from_le_bytes)?)),
        "u_int8" => Arc::new(UInt8Array::from(b.clone())),
        "u_int16" => Arc::new(UInt16Array::from(words(b, u16::from_le_bytes)?)),
        "u_int32" => Arc::new(UInt32Array::from(words(b, u32::from_le_bytes)?)),
        "u_int64" => Arc::new(UInt64Array::from(words(b, u64::from_le_bytes)?)),
        "timestamp_s" => Arc::new(TimestampSecondArray::from(words(b, i64::from_le_bytes)?).with_timezone("UTC")),
        "boolean" => Arc::new(BooleanArray::from(b.iter().map(|&v| v != 0).collect::<Vec<_>>())),
        "dict_string" => {
            let values = dict()?;
            let n = values.len();
            let keys = UInt16Array::from(
                words(b, u16::from_le_bytes)?.into_iter().map(|k| ((k as usize) < n).then_some(k)).collect::<Vec<_>>(),
            );
            Arc::new(DictionaryArray::<UInt16Type>::try_new(keys, values)?)
        }
        "dict_string32" => {
            let values = dict()?;
            let n = values.len();
            let keys = UInt32Array::from(
                words(b, u32::from_le_bytes)?.into_iter().map(|k| ((k as usize) < n).then_some(k)).collect::<Vec<_>>(),
            );
            Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values)?)
        }
        other => bail!("column '{}': unsupported type '{other}'", col.name),
    })
}

/// Encode columns as one SHD4 shard. `codec`: `auto` (default), `lz4`, `zstd`, `none`.
pub fn encode_columns(columns: &[EncodeColumn], epoch_count: u32, entity_count: u32, codec: Option<&str>) -> Result<Vec<u8>> {
    let codec = match codec.unwrap_or("auto") {
        "auto" => CodecPolicy::Auto,
        "lz4" => CodecPolicy::Lz4,
        "zstd" => CodecPolicy::Zstd,
        "none" => CodecPolicy::None,
        other => bail!("unknown codec '{other}' (auto, lz4, zstd, none)"),
    };
    let inputs = columns
        .iter()
        .map(|c| {
            let arr = column_array(c)?;
            let nullable = c.validity.is_some() || arr.null_count() > 0;
            Ok((c.name.clone(), arr, nullable))
        })
        .collect::<Result<Vec<_>>>()?;
    let opts = EncodeOptionsV4 { codec, ..Default::default() };
    Ok(encode_shard_v4_columns(&inputs, epoch_count, entity_count, None, &opts)?.to_vec())
}
