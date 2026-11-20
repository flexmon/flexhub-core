---
description: Deep performance code review of any FlexHub crate — enforces zero-copy architecture, no type downcast anti-patterns, no memory leaks, and world-class throughput standards across FlexStream, FlexDB, FlexLog and flex-format
---

# Flex Performance Review

Performs a **deep, exhaustive performance code review** of the specified crate. The goal is world-class, fastest-possible throughput with zero memory leaks and strict zero-copy discipline throughout. This review is not advisory — every finding is a required fix.

---

## Usage

Invoke with the target crate:

```
/flex-performance-review <crate>
```

| Crate | Root Path | Performance Skills to Load |
|-----------|-----------|---------------------------|
| `flexstream` | `crates/flexstream` | `flexstream-performance`, `flexstream-metrics` |
| `flexdb` | `crates/flexdb` | `flexdb` skill (zero-copy + cache sections) |
| `flexlog` | `crates/flexlog` | `flexlog-architecture` (zero-copy enforcement section) |
| `flex-format` | `crates/flex-format` | `h3flex-format`, `geoflex-format`, `metricflex-format`, `dgflex-format` |

---

## Phase 1 — Load Crate Context

Before touching any code, read the relevant skills for the target crate. This step is mandatory.

Each crate carries its own `.agents/skills/` directory. Read:

- **`flexstream`** — `crates/flexstream/.agents/skills/flexstream-performance/SKILL.md`,
  the Zero-Copy Columnar Architecture section of `.../skills/flexstream/SKILL.md`,
  and `.../skills/flexstream-metrics/SKILL.md`
- **`flexdb`** — the Zero-Copy Architecture, Auto-Tuner and Shard Cache sections of
  `crates/flexdb/.agents/skills/flexdb/SKILL.md`
- **`flexlog`** — the Zero-Copy Architecture Enforcement section of
  `crates/flexlog/.agents/skills/flexlog-architecture/SKILL.md`
- **`flex-format`** — the format skill(s) for the sub-format being reviewed

---

## Phase 2 — Identify the Hot Paths

Before reviewing any code, map the hot paths — the code that executes on **every record, every batch, or every query**. Cold paths (startup, config, error handling) are exempt from the strictest rules.

| Crate | Hot Path |
|-----------|----------|
| `flexstream` | Kafka batch loop → stage chain → aggregator → encoder |
| `flexdb` | Query handler → shard decode → DataFusion execution → Arrow IPC response |
| `flexlog` | Log batch decode → embed → similarity → Bayesian scoring |
| `flex-format` | `encode_*` and `decode_*` functions in each format module |

List the specific files and functions that form the hot path **before** beginning the code review. This prevents wasting time reviewing cold-path code under hot-path rules.

---

## Phase 3 — Zero-Copy Audit

### Rule ZC-1: Single Copy Maximum

Trace the data lifecycle from ingress to egress. There must be **at most one copy** — the initial decode from wire format into Arrow/typed memory. All subsequent operations must operate on the same memory via `Arc<dyn Array>`, slice references, or raw pointer reinterpretation.

**Check for:**
- [ ] Any `clone()` of an `Array`, `RecordBatch`, or `Vec<u8>` on the hot path (Arc refcount increment is fine; `.to_vec()` is not)
- [ ] `to_owned()`, `String::from()`, or `format!()` inside batch/row loops
- [ ] Intermediate `RecordBatch::try_new()` or schema construction inside hot loops
- [ ] Any re-serialization of Arrow data before encoding to *Flex or Arrow IPC
- [ ] `extend_from_slice` used when a `from_raw_parts` pointer cast would suffice

**The canonical zero-copy encode pattern (flex-format / flexstream):**
```rust
// ✅ RIGHT: pointer reinterpretation — zero copy from Arrow to *Flex wire
let raw = arr.values();
let bytes = unsafe { std::slice::from_raw_parts(raw.as_ptr() as *const u8, n * 8) };
buffer.extend_from_slice(bytes);
```

**Flag any deviation from this for *Flex encoding.**

### Rule ZC-2: Arrow IPC Zero-Copy (FlexDB)

The DataFusion `RecordBatch` must be written to the IPC stream without intermediate materialization.

**Check for:**
- [ ] Any `collect()` that materializes all batches before streaming
- [ ] `to_json()` conversion on the hot query path (JSON only allowed on explicit `Accept: application/json`)
- [ ] Schema reconstruction inside the query handler loop

### Rule ZC-3: Embedding and Inference Off the Hot Path (FlexLog)

Model inference is CPU-bound and must never run on an async executor thread.

**Check for:**
- [ ] `fastembed` / ONNX calls not wrapped in `spawn_blocking`
- [ ] Per-log-line `String` allocation before embedding — batch instead
- [ ] Embedding vectors copied out of their `ListArray` rather than sliced

---

## Phase 4 — Type Downcast Audit

### Rule DC-1: No Downcast Inside Row Loops

`as_any().downcast_ref::<T>()` is a virtual dispatch + TypeId comparison. It must **never** appear inside a loop over rows or batches.

**Search for this pattern in the crate's `src/` directory:**
```bash
grep -rn "downcast_ref" crates/<crate>/src/ --include="*.rs"
```

For every result, verify:
1. The `downcast_ref` is **outside** any loop — called once per column, not once per row
2. The result is stored in a local variable or `enum Resolved` that is then used in the loop
3. The inner loop uses only `arr.value(row)` — a direct pointer deref

**Flag any `downcast_ref` found within a `for row in 0..num_rows` or equivalent loop body.**

**The correct pattern:**
```rust
// Pre-resolve ONCE outside the loop
let col = batch.column_by_name("bytes")
    .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
    .ok_or_else(|| anyhow!("missing 'bytes' column"))?;

// Use direct value() inside loop — zero overhead
for row in 0..col.len() {
    let v = col.value(row);  // single pointer deref
}
```

---

## Phase 5 — Memory Leak Audit

### Rule ML-1: DashMap / Stateful Operator Eviction

Any `DashMap`, `HashMap`, or in-memory state store that is updated per-record must have **epoch-based or TTL-based eviction**.

**Check for:**
- [ ] LAG state maps (`DashMap<EntityKey, LagEntry>`) — verify `evict_before_epoch()` is called after every shard flush
- [ ] Window accumulators — verify old windows are removed after flush, not just emptied
- [ ] GFB position caches — verify eviction bound
- [ ] Any `HashMap::insert` without a corresponding cleanup path

**Search:**
```bash
grep -rn "DashMap\|HashMap::new\|BTreeMap::new" crates/<crate>/src/ --include="*.rs" | grep -v "test\|#\[cfg"
```
For each result, confirm there is an eviction/cleanup path.

### Rule ML-2: Shard Buffer Bounds (FlexStream)

`PartitionState::shard_buffers` accumulates Arrow batches between flushes. Verify:
- [ ] A `max_buffer_size` or `shard_period` cap exists
- [ ] Flush failure does not cause unbounded accumulation
- [ ] The merge collector channel (capacity 256) provides backpressure

### Rule ML-3: Cache Bounds (FlexDB)

Every cache must be bounded by **bytes**, not entry count, unless every entry is provably the same size.

**Check for:**
- [ ] A moka cache built with `max_capacity(n)` and no `weigher` — that bounds entries, not memory
- [ ] Disk caches with no eviction path, or no invalidation when the backing object changes
- [ ] Cache budgets that ignore the container memory limit

### Rule ML-4: Arc Cycle Detection

`Arc<T>` with interior mutability (`Mutex`, `RwLock`) can create reference cycles that prevent deallocation.

**Check for:**
- [ ] `Arc<Mutex<T>>` where `T` itself contains an `Arc` back to the parent — classic cycle
- [ ] `Weak<T>` is used correctly where cycles are intentional
- [ ] `Arc::strong_count` > expected value in tests (indicates leaked references)

---

## Phase 6 — Performance Optimization Review

### Rule PO-1: No Linear Column Scan

Column lookup by name must be O(1). Search for linear scan patterns:

```bash
grep -rn "\.iter()\.find\|\.iter()\.position\|for.*column" crates/<crate>/src/ --include="*.rs"
```

Every column name lookup must use a pre-built `HashMap<&str, usize>` index, not a linear scan over schema fields.

### Rule PO-2: Pre-Allocate, Never Grow on Hot Path

Containers used in batch loops must be pre-allocated to their expected capacity:
- `Vec::with_capacity(num_rows)` not `Vec::new()` followed by `push()`
- `ArrayBuilder::with_capacity(num_rows)` not default construction
- Reusable scratch buffers (clear + reuse, not drop + reallocate)

**Search:**
```bash
grep -rn "Vec::new()\|HashMap::new()" crates/<crate>/src/ --include="*.rs"
```
For each result on the hot path, verify it is either pre-sized or outside the hot loop.

### Rule PO-3: Parse / Compile Once

Config expressions, filter predicates and SQL are static. They must be parsed/compiled **at construction time**, never per-batch.

**Check for:**
- [ ] `.parse().unwrap()` or `splitn` inside a process function
- [ ] DataFusion `LogicalPlan` rebuilding on every query for the same SQL template
- [ ] Regex compilation inside loops

### Rule PO-4: Batch Operations Before Row Operations

Always prefer Arrow's vectorized compute functions over row-by-row loops:

| Instead of | Use |
|-----------|-----|
| `builder.append_null()` loop | `arrow::array::new_null_array(&dtype, n)` |
| `filter_record_batch` + strip + rebuild | `take_record_batch` with pre-built index |
| Per-row `if col.is_null(row)` check | Arrow null bitmap check via `col.null_count()` first |
| Manual sort loop | `arrow::compute::sort_record_batch` |

### Rule PO-5: Inline Hot Functions

Functions called millions of times per second must be `#[inline]`:

```bash
grep -rn "pub fn value\|pub fn matches\|pub fn eval\|pub fn apply" crates/<crate>/src/ --include="*.rs" | grep -v "#\[inline\]"
```

Functions that operate per-row or per-cell are candidates.

### Rule PO-6: SIMD / AHash Usage

For high-cardinality string hashing (GROUP BY, LAG key building), verify `AHash` or `FxHashMap` is used, not the default `SipHash` `HashMap`:

```bash
grep -rn "HashMap\b" crates/<crate>/src/ --include="*.rs" | grep -v "std::collections::HashMap\|FxHashMap\|AHashMap\|DashMap"
```

Standard `HashMap` uses `SipHash` which is 3–5× slower than `AHash` for short keys.

### Rule PO-7: Index Arithmetic on `str` Must Be Char-Boundary Safe

Byte offsets computed from one string and applied to another — typically an offset
found in a `to_lowercase()` copy and then used to slice the original — panic on any
multi-byte character.

**Check for:**
- [ ] `find()` on a transformed copy, then slicing the original with that index
- [ ] Any `&s[a..b]` where `a` or `b` was not produced by `char_indices()`,
      a `str` method on the *same* string, or `is_char_boundary()`

---

## Phase 7 — Produce the Review Report

After completing all phase 2–6 checks, produce a structured report with the following sections:

### Report Format

```markdown
# Flex Performance Review: <crate>

**Reviewed:** <date>
**Hot paths identified:** <list>
**Total findings:** <N critical> / <N warnings> / <N suggestions>

---

## 🔴 Critical Findings (Must Fix)

### [ZC-N / DC-N / ML-N / PO-N] <Title>
**File:** `crates/<crate>/src/path/to/file.rs:<line>`
**Rule violated:** <rule name>
**Impact:** <quantified impact — e.g. "375K extra dispatches per batch">
**Current code:**
\`\`\`rust
// the offending code
\`\`\`
**Required fix:**
\`\`\`rust
// the corrected code
\`\`\`

---

## 🟡 Warnings (Should Fix)

[same format]

---

## 🟢 Suggestions (Consider)

[same format — architectural improvements, not rule violations]

---

## ✅ Confirmed Correct

List hot-path patterns that were reviewed and confirmed compliant (so reviewers know they were checked, not missed).
```

> [!IMPORTANT]
> Every **critical finding** must include a concrete code fix, not just a description of the problem. The fix must be implementable directly from the report without additional research.

> [!CAUTION]
> If a critical finding is in a **shared crate** (`flex-format`, `flex-rca`, `flexstream-kafka-client`) that is consumed by more than one service, flag it as affecting every consumer and ensure the fix propagates to all of them.

---

## Phase 8 — Apply Fixes

After the report is approved by the user, apply all **critical** fixes immediately. Apply **warnings** unless the user indicates otherwise.

For each fix:
1. Apply the code change
2. Run the crate's test suite to verify no regressions:

```bash
cargo test -p <crate> --release 2>&1 | tail -20
```

3. For hot-path changes, benchmark before/after if the crate has benches:

```bash
cargo bench -p <crate> 2>&1 | tail -30
```

---

## Performance Standards Reference

These are the non-negotiable benchmarks the workspace must meet or beat:

| Component | Standard |
|-----------|----------|
| FlexStream L1 passthrough | 91 MB/s on a single pod, single copy from Kafka → object store |
| FlexStream L2 windowed agg | 3 GB/s aggregate throughput (vs Flink's 16–30 GB) |
| FlexDB warm query | 2–6× speedup over cold (shard cache hit) |
| FlexDB Arrow IPC response | ~10–50× faster than the JSON equivalent |
| flex-format encode | Single `memcpy` per column — no intermediate serialization |

Any finding that would degrade a component below its standard is automatically **critical**.
