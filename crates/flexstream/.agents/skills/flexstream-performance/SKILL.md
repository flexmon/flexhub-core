---
name: flexstream-performance
description: FlexStream performance patterns and zero-copy architecture rules — hot path optimization, memory management, antipatterns to avoid, and concrete code patterns for maintaining world-class streaming throughput.
---

# FlexStream Performance & Zero-Copy Architecture

> [!IMPORTANT]
> **Every PR touching FlexStream hot paths must be reviewed against these rules.** A single per-row String allocation on the hot path can degrade throughput by 10×. Arrow columnar operations must stay columnar — never iterate-and-copy when a batch operation exists.

## When to Use This Skill

- Adding or modifying any pipeline stage
- Working on transform, aggregation, or encoding code
- Debugging memory growth or throughput regressions
- Reviewing FlexStream PRs for performance impact
- Building new *Flex encoders or decoders

---

## Core Rules

### Rule 1: One Copy Maximum

Data flows through FlexStream with **at most one copy**: Kafka bytes → Arrow RecordBatch. Every subsequent operation — transforms, LAG, aggregation, encoding — operates on the same Arrow buffers via `Arc<dyn Array>` zero-cost sharing.

```
❌ WRONG: Deserialize → intermediate struct → rebuild Arrow array
✅ RIGHT: Decode directly into ArrayBuilder → all stages read same Arc<Array>
```

### Rule 2: No Per-Row Heap Allocations on Hot Paths

Hot paths process 25K+ rows per batch across 4 partitions. Per-row allocations compound:

```
❌ WRONG: HashMap<String, String> per row (map_extract)
❌ WRONG: String::from() per row for composite keys
❌ WRONG: Vec::clone() per row for filter masks
✅ RIGHT: Reusable key buffer (LagState::key_buf)
✅ RIGHT: simd_json::to_borrowed_value with reusable parse buffer
✅ RIGHT: Pre-allocated ArrayBuilder::with_capacity(num_rows)
```

### Rule 3: Pre-Resolve Types Outside Row Loops

Arrow's `as_any().downcast_ref::<T>()` is a virtual dispatch + TypeId comparison. Do it once per column, not once per cell:

```rust
// ❌ WRONG: downcast inside row loop (375K dispatches/batch)
for row in 0..num_rows {
    if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
        builder.append_value(arr.value(row));
    }
}

// ✅ RIGHT: pre-resolve outside loop, dispatch by enum
enum Resolved<'a> { Str(&'a StringArray), I64(&'a Int64Array) }
let resolved = if let Some(a) = arr.downcast_ref::<StringArray>() {
    Resolved::Str(a)
} else { ... };
for row in 0..num_rows {
    match resolved {
        Resolved::Str(a) => builder.append_value(a.value(row)),
        ...
    }
}
```

### Rule 4: Column Lookup Must Be O(1)

Schema columns are referenced by name in expressions, LAG, filters. Never linear-scan:

```rust
// ❌ WRONG: O(C) per lookup — C columns × R rows × E expressions
for (name, col) in &columns {
    if name == target { return col.value(row); }
}

// ✅ RIGHT: HashMap<&str, usize> built once, O(1) per lookup
let idx = self.index.get(name)?;
self.resolved[*idx].value(row)
```

### Rule 5: Parse Filters and Expressions Once

Config strings are static — parse them at stage construction, not per-batch:

```rust
// ❌ WRONG: re-parse "cid_type < 3" every batch
fn process(&self, batch: StageBatch) {
    let parts: Vec<&str> = self.filter.splitn(3, ' ').collect();
    let value: i64 = parts[2].parse().unwrap();
}

// ✅ RIGHT: CompiledFilter parsed once in constructor
// Supports: IS NULL, IS NOT NULL, <, <=, >, >=, =, !=, AND, LENGTH(col)
pub struct CompiledFilter {
    column: String,                // column name or LENGTH(col) via parse_length_wrapper
    op: CmpOp,
    value: FilterValue,
    chain: Vec<CompiledFilter>,    // AND chain
}
impl CompiledFilter {
    pub fn parse(filter: &str) -> Option<Self> { ... }  // call once at stage init
    pub fn matches_batch(&self, batch: &RecordBatch) -> Result<UInt32Array> { ... }
}
```

`matches_batch` returns sorted row indices (matching rows) — O(N) with no allocation beyond the output `Vec<u32>`.

### Rule 6: Prefer Batch Operations Over Row Loops

Arrow provides vectorized operations. Use them when available:

```rust
// ❌ WRONG: per-row NULL column construction
let mut builder = Int64Builder::with_capacity(n);
for _ in 0..n { builder.append_null(); }

// ✅ RIGHT: single-allocation batch NULL array
arrow::array::new_null_array(&DataType::Int64, n)

// ❌ WRONG: filter_record_batch + strip + rebuild (5 intermediate batches)
// ✅ RIGHT: take_record_batch with UInt32Array indices (single operation)
let indices = UInt32Array::from(matching_rows);
let filtered = arrow::compute::take_record_batch(&batch, &indices)?;
```

### Rule 7: Build RecordBatch Once at the End

Never rebuild intermediate RecordBatches for resolver access:

```rust
// ❌ WRONG: rebuild RecordBatch per chained expression
for expr in expressions {
    let temp_batch = RecordBatch::try_new(schema.clone(), columns.clone())?;
    let resolver = ColumnResolver::from_batch(&temp_batch);
    // evaluate...
    columns.push(result);
}

// ✅ RIGHT: extend resolver incrementally
let mut resolver = ColumnResolver::from_batch(input);
for expr in expressions {
    let result = evaluate(expr, &resolver);
    resolver.add_column(name, &result);  // O(1) extend
    new_arrays.push(result);
}
// Build final batch ONCE
RecordBatch::try_new(final_schema, all_columns)?
```

---

## Memory Management Patterns

### DashMap State Eviction

LAG and GFB state use `DashMap<String, Entry>` shared across partitions. **Always implement epoch-based eviction:**

```rust
pub fn evict_before_epoch(&self, flushed_epoch: i64) -> usize {
    let before = self.state.len();
    self.state.retain(|_, entry| entry.last_seen_epoch >= flushed_epoch);
    before - self.state.len()
}
```

Call `evict_before_epoch()` after every shard flush. Consider adding a `max_entries` cap for backpressure protection.

### Shard Buffer Bounds

`PartitionState::shard_buffers` accumulates batches between flushes. Bounded by `shard_period` (default 60s). If flush fails, buffers grow. Add max-buffer guards in production.

### Arc\<dyn Array\> — Not a Deep Copy

`batch.column(i).clone()` increments Arc refcount (1 atomic increment). It does **not** copy data. This is the correct pattern for sharing columns across stages.

---

## JSON Parsing Patterns

### simd_json with Reusable Buffer

```rust
let mut json_buf: Vec<u8> = Vec::with_capacity(4096);  // allocate once

for row in 0..num_rows {
    json_buf.clear();  // reset without dealloc
    json_buf.extend_from_slice(json_str.as_bytes());
    let parsed = simd_json::to_borrowed_value(&mut json_buf)?;
    // Use borrowed values — no String allocation
    let val = parsed.get("key").and_then(|v| v.as_str());
}
```

**Never** use `serde_json::from_str::<HashMap<String, String>>()` on hot paths — it allocates owned Strings for every key and value.

---

## Proto Encoding (BQ Writer)

- Encode buffers are per-batch `Vec<Vec<u8>>` — created, serialized, dropped. No accumulation.
- `schema_to_table_descriptor` runs once per table registration, not per batch.
- **Always validate schemas for duplicate column names before BQ write** — the e2e test does this with the BQ schema validation section.

---

## Stage Implementation Checklist

When adding a new pipeline stage, verify:

- [ ] **No per-row String allocations** (use reusable buffers)
- [ ] **No per-row downcast_ref** (pre-resolve types outside loops)
- [ ] **HashMap for column lookup** (not linear scan)
- [ ] **Filters parsed once** in constructor (not per-batch)
- [ ] **NULL arrays via `new_null_array`** (not builder loops)  
- [ ] **`take_record_batch`** preferred over `filter_record_batch` for row selection
- [ ] **RecordBatch built once** at the end (not intermediate copies)
- [ ] **Arc\<dyn Array\> for column sharing** (zero-copy across stages)
- [ ] **Epoch-based eviction** for any stateful operator
- [ ] **`#[inline]` on per-row evaluation functions**

---

## Antipattern Reference

| Antipattern | Impact | Fix |
|-------------|--------|-----|
| `serde_json::from_str::<HashMap>` per row | 20K allocs/batch | `simd_json::to_borrowed_value` |
| Linear column name scan | 28M string compares/batch | `HashMap<&str, usize>` |
| `RecordBatch::try_new` per expression | 8 batch rebuilds/batch | Incremental resolver |
| `filter_record_batch` + strip + rebuild | 5 intermediate batches | `take_record_batch` + inline scatter |
| `as_any().downcast_ref` in row loop | 375K dispatches/batch | Pre-resolved enum |
| `String::parse()` filter per batch | 4 parses/batch | `CompiledFilter` at construction |
| `builder.append_null()` loop | N×M iterations | `new_null_array()` |
