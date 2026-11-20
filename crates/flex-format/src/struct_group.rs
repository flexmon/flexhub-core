//! Reassembly of shredded `List<Struct<..>>` columns.
//!
//! The SHD3 encoder shreds a struct array into one ordinary list column per
//! member (see `encode_shard_v3::shred_struct_list`). This module puts them
//! back together. It is a no-op when a shard declares no groups, which is
//! every shard written before struct support existed.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, ListArray, StructArray};
use arrow::datatypes::{Field, Fields};

use crate::shard_v3_types::StructGroup;

/// Replace each group's member columns in `arrays` with a single regrouped
/// `List<Struct<..>>` column keyed by the group's logical name.
///
/// Returns the struct `Fields` per logical column, so callers can build an
/// Arrow schema without a `Fields`-carrying `FlexType` variant (which would
/// cost `FlexType` its `Copy`).
pub fn regroup_structs(
    arrays: &mut HashMap<String, ArrayRef>,
    groups: &[StructGroup],
) -> Result<Vec<(String, Fields)>> {
    let mut out = Vec::with_capacity(groups.len());

    for group in groups {
        // Selective reads may legitimately not have fetched this group.
        if !group.members.iter().any(|m| arrays.contains_key(m)) {
            continue;
        }

        let mut fields: Vec<Arc<Field>> = Vec::with_capacity(group.members.len());
        let mut children: Vec<ArrayRef> = Vec::with_capacity(group.members.len());
        let mut shared: Option<(
            arrow::buffer::OffsetBuffer<i32>,
            Option<arrow::buffer::NullBuffer>,
            usize,
        )> = None;

        for physical in &group.members {
            let arr = arrays.get(physical).with_context(|| {
                format!(
                    "struct column '{}' is missing member '{}'; the shard declares a group \
                     whose members were not all read",
                    group.name, physical
                )
            })?;

            let list = arr.as_any().downcast_ref::<ListArray>().with_context(|| {
                format!("struct member '{physical}' did not decode as a ListArray")
            })?;

            // Every member of a struct array shares one offsets buffer. If they
            // disagree the shard is corrupt, and trusting member 0 would
            // silently misalign every value in the column.
            match &shared {
                None => {
                    shared = Some((list.offsets().clone(), list.nulls().cloned(), list.len()))
                }
                Some((offsets, nulls, len)) => {
                    anyhow::ensure!(
                        list.len() == *len && list.offsets().as_ref() == offsets.as_ref(),
                        "struct column '{}': member '{physical}' has offsets that disagree \
                         with its siblings; the shard is corrupt",
                        group.name
                    );
                    anyhow::ensure!(
                        list.nulls().map(|n| n.iter().collect::<Vec<_>>())
                            == nulls.as_ref().map(|n| n.iter().collect::<Vec<_>>()),
                        "struct column '{}': member '{physical}' has a list-level null mask \
                         that disagrees with its siblings; the shard is corrupt",
                        group.name
                    );
                }
            }

            let member_name = physical
                .strip_prefix(&format!("{}.", group.name))
                .unwrap_or(physical.as_str());

            fields.push(Arc::new(Field::new(
                member_name,
                list.values().data_type().clone(),
                true,
            )));
            children.push(list.values().clone());
        }

        let (offsets, nulls, _) = shared.expect("at least one member was present");
        let fields: Fields = fields.into();

        // `None` struct-level validity and a non-nullable `item` mirror what
        // `array_collect` produces, so the roundtrip is faithful.
        let structs = StructArray::new(fields.clone(), children, None);
        let item = Arc::new(Field::new(
            "item",
            arrow::datatypes::DataType::Struct(fields.clone()),
            false,
        ));
        let regrouped = ListArray::new(item, offsets, Arc::new(structs), nulls);

        for physical in &group.members {
            arrays.remove(physical);
        }
        arrays.insert(group.name.clone(), Arc::new(regrouped));
        out.push((group.name.clone(), fields));
    }

    Ok(out)
}
