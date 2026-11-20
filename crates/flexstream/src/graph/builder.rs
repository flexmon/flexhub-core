//! In-memory property graph over two Arrow stores.
//!
//! Nodes are `(type, name)` plus properties; edges read noun → verb → noun:
//! `(from node) -[label]-> (to node)` plus properties. The rows live only in the
//! stores (shared with their `StateTable`s); the graph keeps integer indexes over
//! them. Which store column means what is given by a [`NodeLayout`] and an
//! [`EdgeLayout`], so the stores keep whatever column names the data already has.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::compute::{and, cast, filter_record_batch, is_not_null};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use smallvec::SmallVec;

use crate::state::arrow_store::{default_key_hash, ArrowStore, DeleteOutcome, RowId, StoreData, UpsertOutcome};

/// Navigate a dot-separated JSON path (e.g. "Topology.SamplingChannels") from a root value.
pub fn navigate_json_path<'a>(root: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut current = root;
    for part in path.split('.') {
        current = current.get(part)?;
    }
    Some(current)
}

/// Like `navigate_json_path` but returns an owned Value and auto-parses JSON string intermediates.
///
/// When a path segment encounters a `serde_json::Value::String` that contains JSON, it is
/// parsed and navigation continues into the parsed object, so `"value.Frequency"` reads
/// `Frequency` from a property whose `value` field is itself a JSON string.
pub fn navigate_json_path_owned(root: &serde_json::Value, path: &str) -> Option<serde_json::Value> {
    let mut current: serde_json::Value = root.clone();
    for part in path.split('.') {
        let next = match &current {
            serde_json::Value::Object(map) => map.get(part)?.clone(),
            serde_json::Value::String(s) => {
                let parsed: serde_json::Value = serde_json::from_str(s).ok()?;
                parsed.get(part)?.clone()
            }
            _ => return None,
        };
        current = next;
    }
    Some(current)
}

/// Render a JSON scalar as a string. Returns empty string for null/array/object.
pub fn json_value_as_string(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        _ => String::new(),
    }
}

/// Which node-store columns hold a node's type and name. The store key must be
/// exactly these two columns; every other column is a property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeLayout {
    pub node_type: String,
    pub name: String,
}

/// Which edge-store columns hold `(from type, from name) -[label]-> (to type, to name)`.
/// `extra_key` columns also identify an edge (e.g. a role that tells apart two
/// edges with the same endpoints and label); they may be null. The store key must
/// be exactly the five endpoint/label columns plus `extra_key`, in any order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeLayout {
    pub from_type: String,
    pub from_name: String,
    pub label: String,
    pub to_type: String,
    pub to_name: String,
    pub extra_key: Vec<String>,
}

/// An index on a value inside a JSON-valued node property, so lookups probe
/// instead of re-parsing every node of the type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropertyIndex {
    /// `property[key]` (a top-level key, taken literally even if it contains dots).
    JsonKey { node_type: String, column: String, key: String },
    /// Any element of the array at `array_path` whose `item_field` matches.
    JsonArrayItem { node_type: String, column: String, array_path: String, item_field: String },
}

impl PropertyIndex {
    pub fn node_type(&self) -> &str {
        match self {
            PropertyIndex::JsonKey { node_type, .. } | PropertyIndex::JsonArrayItem { node_type, .. } => node_type,
        }
    }

    pub fn column(&self) -> &str {
        match self {
            PropertyIndex::JsonKey { column, .. } | PropertyIndex::JsonArrayItem { column, .. } => column,
        }
    }

    /// Values this property value matches on, as strings (`json_value_as_string`).
    fn values(&self, json: &str) -> Vec<String> {
        let Ok(parsed) = serde_json::from_str::<serde_json::Value>(json) else { return Vec::new() };
        match self {
            PropertyIndex::JsonKey { key, .. } => parsed
                .get(key)
                .map(json_value_as_string)
                .filter(|s| !s.is_empty())
                .into_iter()
                .collect(),
            PropertyIndex::JsonArrayItem { array_path, item_field, .. } => navigate_json_path(&parsed, array_path)
                .and_then(|v| v.as_array())
                .map(|items| {
                    items.iter().filter_map(|i| i.get(item_field)).map(json_value_as_string).filter(|s| !s.is_empty()).collect()
                })
                .unwrap_or_default(),
        }
    }
}

/// Which edges an `out_edges` / `in_edges` call returns. Empty fields match anything.
#[derive(Debug, Clone, Default)]
pub struct EdgeFilter {
    /// Only edges with this label (the verb).
    pub label: Option<String>,
    /// Only edges whose other end has this node type.
    pub neighbor_type: Option<String>,
    /// Only edges whose property equals the value (`None` = the property is null).
    pub properties: Vec<(String, Option<String>)>,
}

impl EdgeFilter {
    pub fn any() -> Self {
        Self::default()
    }
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }
    pub fn neighbor_type(mut self, node_type: impl Into<String>) -> Self {
        self.neighbor_type = Some(node_type.into());
        self
    }
    pub fn property(mut self, column: impl Into<String>, value: Option<&str>) -> Self {
        self.properties.push((column.into(), value.map(str::to_string)));
        self
    }
}

fn h1(a: &str) -> u64 {
    default_key_hash(&[Some(a)])
}

fn h2(a: &str, b: &str) -> u64 {
    default_key_hash(&[Some(a), Some(b)])
}

/// Column positions resolved from a [`NodeLayout`].
#[derive(Debug)]
struct NodePos {
    ty: usize,
    name: usize,
    cols: HashMap<String, usize>,
}

/// Column positions resolved from an [`EdgeLayout`].
#[derive(Debug)]
struct EdgePos {
    from_ty: usize,
    from_name: usize,
    label: usize,
    to_ty: usize,
    to_name: usize,
    key_len: usize,
    cols: HashMap<String, usize>,
}

impl EdgePos {
    fn required(&self) -> [usize; 5] {
        [self.from_ty, self.from_name, self.label, self.to_ty, self.to_name]
    }
}

fn column_map(schema: &SchemaRef) -> HashMap<String, usize> {
    schema.fields().iter().enumerate().map(|(i, f)| (f.name().clone(), i)).collect()
}

fn string_column(what: &str, cols: &HashMap<String, usize>, schema: &SchemaRef, name: &str) -> anyhow::Result<usize> {
    let &i = cols.get(name).ok_or_else(|| anyhow::anyhow!("graph: {} has no column `{}`", what, name))?;
    if schema.field(i).data_type() != &DataType::Utf8 {
        anyhow::bail!("graph: {} column `{}` must be a string, got {:?}", what, name, schema.field(i).data_type());
    }
    Ok(i)
}

/// The store key must be exactly `key` (as a set): the first `key.len()` columns.
fn check_key(what: &str, store: &ArrowStore, key: &[usize]) -> anyhow::Result<()> {
    let names = |cols: &[usize]| -> Vec<String> { cols.iter().map(|&c| store.schema().field(c).name().clone()).collect() };
    let mut want: Vec<usize> = key.to_vec();
    want.sort_unstable();
    let got: Vec<usize> = (0..store.key_len()).collect();
    if want != got {
        anyhow::bail!("graph: {} key must be {:?}, got {:?}", what, names(key), names(&got));
    }
    Ok(())
}

fn resolve_nodes(store: &ArrowStore, layout: &NodeLayout) -> anyhow::Result<NodePos> {
    let schema = store.schema().clone();
    let cols = column_map(&schema);
    let ty = string_column("node store", &cols, &schema, &layout.node_type)?;
    let name = string_column("node store", &cols, &schema, &layout.name)?;
    check_key("node store", store, &[ty, name])?;
    Ok(NodePos { ty, name, cols })
}

fn resolve_edges(store: &ArrowStore, layout: &EdgeLayout) -> anyhow::Result<EdgePos> {
    let schema = store.schema().clone();
    let cols = column_map(&schema);
    let col = |n: &str| string_column("edge store", &cols, &schema, n);
    let pos = EdgePos {
        from_ty: col(&layout.from_type)?,
        from_name: col(&layout.from_name)?,
        label: col(&layout.label)?,
        to_ty: col(&layout.to_type)?,
        to_name: col(&layout.to_name)?,
        key_len: store.key_len(),
        cols: cols.clone(),
    };
    let mut key: Vec<usize> = pos.required().to_vec();
    for e in &layout.extra_key {
        key.push(col(e)?);
    }
    check_key("edge store", store, &key)?;
    Ok(pos)
}

#[derive(Default)]
struct Indexes {
    node_version: u64,
    edge_version: u64,
    by_type: HashMap<u64, Vec<RowId>>,
    by_from: HashMap<u64, SmallVec<[RowId; 4]>>,
    by_to: HashMap<u64, SmallVec<[RowId; 4]>>,
    /// Per PropertyIndex (same order as `Graph::props`): hash(value) → node rows.
    props: Vec<HashMap<u64, SmallVec<[RowId; 2]>>>,
    /// First-seen ordinal per edge, keyed by the hash of its full key.
    /// Adjacency lists are kept in ordinal order so a rebuild (compaction or an
    /// external write) reproduces the incremental order: callers that take the
    /// first edge get the same one. Two edges whose key hashes collide share an
    /// ordinal; that only affects their relative order, never which edges are returned.
    edge_ord: HashMap<u64, u64>,
    next_ord: u64,
}

fn edge_hash(d: &StoreData, p: &EdgePos, row: RowId) -> u64 {
    let parts: SmallVec<[Option<&str>; 8]> = (0..p.key_len).map(|c| d.str_at(c, row)).collect();
    default_key_hash(&parts)
}

/// Rows written outside the graph (bootstrap `StateTable::upsert_batch`) may
/// carry a null key part. The graph ignores rows missing a type or name: they
/// are never indexed, so no read can reach them.
fn valid_node(d: &StoreData, p: &NodePos, row: RowId) -> bool {
    d.str_at(p.ty, row).is_some() && d.str_at(p.name, row).is_some()
}

/// Endpoints and label are required; `extra_key` parts may be null.
fn valid_edge(d: &StoreData, p: &EdgePos, row: RowId) -> bool {
    p.required().iter().all(|&c| d.str_at(c, row).is_some())
}

impl Indexes {
    fn add_node(&mut self, d: &StoreData, p: &NodePos, props: &[(PropertyIndex, usize)], row: RowId) {
        if !valid_node(d, p, row) {
            return;
        }
        let ty = d.str_at(p.ty, row).unwrap_or("");
        self.by_type.entry(h1(ty)).or_default().push(row);
        for (i, (spec, col)) in props.iter().enumerate() {
            if spec.node_type() == ty {
                if let Some(json) = d.str_at(*col, row) {
                    for v in spec.values(json) {
                        self.props[i].entry(h1(&v)).or_default().push(row);
                    }
                }
            }
        }
    }

    fn remove_node(&mut self, d: &StoreData, p: &NodePos, props: &[(PropertyIndex, usize)], row: RowId) {
        if !valid_node(d, p, row) {
            return; // never indexed
        }
        let ty = d.str_at(p.ty, row).unwrap_or("");
        if let Some(rows) = self.by_type.get_mut(&h1(ty)) {
            rows.retain(|r| *r != row);
        }
        for (i, (spec, col)) in props.iter().enumerate() {
            if spec.node_type() == ty {
                if let Some(json) = d.str_at(*col, row) {
                    for v in spec.values(json) {
                        if let Some(rows) = self.props[i].get_mut(&h1(&v)) {
                            rows.retain(|r| *r != row);
                        }
                    }
                }
            }
        }
    }

    fn endpoints(d: &StoreData, p: &EdgePos, row: RowId) -> (u64, u64) {
        let from = h2(d.str_at(p.from_ty, row).unwrap_or(""), d.str_at(p.from_name, row).unwrap_or(""));
        let to = h2(d.str_at(p.to_ty, row).unwrap_or(""), d.str_at(p.to_name, row).unwrap_or(""));
        (from, to)
    }

    fn add_edge(&mut self, d: &StoreData, p: &EdgePos, row: RowId) {
        if !valid_edge(d, p, row) {
            return;
        }
        let (from, to) = Self::endpoints(d, p, row);
        self.by_from.entry(from).or_default().push(row);
        self.by_to.entry(to).or_default().push(row);
    }

    /// A new edge on the incremental path: it is the newest, so it goes last.
    fn insert_edge(&mut self, d: &StoreData, p: &EdgePos, row: RowId) {
        if !valid_edge(d, p, row) {
            return;
        }
        let next = &mut self.next_ord;
        self.edge_ord.entry(edge_hash(d, p, row)).or_insert_with(|| {
            *next += 1;
            *next - 1
        });
        self.add_edge(d, p, row);
    }

    /// Swap `new` in at `old`'s position in both adjacency lists (same endpoints).
    fn replace_edge(&mut self, d: &StoreData, p: &EdgePos, old: RowId, new: RowId) {
        if !valid_edge(d, p, old) {
            return; // same key as `new`, so neither is indexed
        }
        let (from, to) = Self::endpoints(d, p, old);
        for rows in [self.by_from.get_mut(&from), self.by_to.get_mut(&to)].into_iter().flatten() {
            match rows.iter().position(|r| *r == old) {
                Some(i) => rows[i] = new,
                None => rows.push(new),
            }
        }
    }

    fn remove_edge(&mut self, d: &StoreData, p: &EdgePos, row: RowId) {
        if !valid_edge(d, p, row) {
            return; // never indexed and never given an ordinal
        }
        self.edge_ord.remove(&edge_hash(d, p, row));
        let (from, to) = Self::endpoints(d, p, row);
        if let Some(rows) = self.by_from.get_mut(&from) {
            rows.retain(|r| *r != row);
        }
        if let Some(rows) = self.by_to.get_mut(&to) {
            rows.retain(|r| *r != row);
        }
    }

    fn rebuild_nodes(&mut self, d: &StoreData, p: &NodePos, props: &[(PropertyIndex, usize)]) {
        self.by_type.clear();
        self.props = vec![HashMap::new(); props.len()];
        for row in d.live_rows() {
            self.add_node(d, p, props, row);
        }
        self.node_version = d.version();
    }

    fn rebuild_edges(&mut self, d: &StoreData, p: &EdgePos) {
        self.by_from.clear();
        self.by_to.clear();
        // Edges without an ordinal (bootstrap / external writes) take one in
        // store row order; ordinals of edges no longer live are dropped.
        let mut rows: Vec<(u64, RowId)> = Vec::with_capacity(d.len());
        let mut live: HashSet<u64> = HashSet::with_capacity(d.len());
        for row in d.live_rows().filter(|&r| valid_edge(d, p, r)) {
            let h = edge_hash(d, p, row);
            let next = &mut self.next_ord;
            let ord = *self.edge_ord.entry(h).or_insert_with(|| {
                *next += 1;
                *next - 1
            });
            live.insert(h);
            rows.push((ord, row));
        }
        self.edge_ord.retain(|h, _| live.contains(h));
        rows.sort_by_key(|&(ord, _)| ord);
        for (_, row) in rows {
            self.add_edge(d, p, row);
        }
        self.edge_version = d.version();
    }
}

/// A property graph: an integer index over two Arrow stores.
pub struct Graph {
    nodes: Arc<ArrowStore>,
    edges: Arc<ArrowStore>,
    node_pos: NodePos,
    edge_pos: EdgePos,
    props: Vec<(PropertyIndex, usize)>,
    idx: RwLock<Indexes>,
}

impl Graph {
    /// A graph over existing stores (e.g. `storage: arrow` state tables), read in place.
    pub fn with_stores(
        nodes: Arc<ArrowStore>,
        node_layout: &NodeLayout,
        edges: Arc<ArrowStore>,
        edge_layout: &EdgeLayout,
        indexes: Vec<PropertyIndex>,
    ) -> anyhow::Result<Self> {
        let node_pos = resolve_nodes(&nodes, node_layout)?;
        let edge_pos = resolve_edges(&edges, edge_layout)?;
        let mut props = Vec::with_capacity(indexes.len());
        for spec in indexes {
            let col = string_column("node store", &node_pos.cols, nodes.schema(), spec.column())?;
            props.push((spec, col));
        }
        let mut idx = Indexes::default();
        idx.rebuild_nodes(&nodes.read(), &node_pos, &props);
        idx.rebuild_edges(&edges.read(), &edge_pos);
        Ok(Self { nodes, edges, node_pos, edge_pos, props, idx: RwLock::new(idx) })
    }

    /// A graph with its own stores. Key columns must come first in each schema:
    /// `[node_type, name]` for nodes, the endpoints, label and `extra_key` for edges.
    pub fn in_memory(
        node_schema: SchemaRef,
        node_layout: &NodeLayout,
        edge_schema: SchemaRef,
        edge_layout: &EdgeLayout,
        indexes: Vec<PropertyIndex>,
    ) -> anyhow::Result<Self> {
        let nodes = Arc::new(ArrowStore::new(node_schema, 2)?);
        let edges = Arc::new(ArrowStore::new(edge_schema, 5 + edge_layout.extra_key.len())?);
        Self::with_stores(nodes, node_layout, edges, edge_layout, indexes)
    }

    /// Read access for one traversal. Rebuilds the indexes first if a store
    /// was compacted or written outside the graph since they were built.
    /// Holds std read guards: never keep a view across an `.await`.
    pub fn view(&self) -> GraphView<'_> {
        loop {
            let nodes = self.nodes.read();
            let edges = self.edges.read();
            let idx = self.idx.read().unwrap_or_else(|e| e.into_inner());
            if idx.node_version == nodes.version() && idx.edge_version == edges.version() {
                return GraphView { nodes, edges, idx, node_pos: &self.node_pos, edge_pos: &self.edge_pos, props: &self.props };
            }
            drop(idx);
            let mut w = self.idx.write().unwrap_or_else(|e| e.into_inner());
            if w.node_version != nodes.version() {
                w.rebuild_nodes(&nodes, &self.node_pos, &self.props);
            }
            if w.edge_version != edges.version() {
                w.rebuild_edges(&edges, &self.edge_pos);
            }
        }
    }

    fn apply_nodes(&mut self, o: UpsertOutcome) {
        let store = self.nodes.clone();
        let d = store.read();
        let idx = self.idx.get_mut().unwrap_or_else(|e| e.into_inner());
        if o.compacted || idx.node_version != d.version() {
            idx.rebuild_nodes(&d, &self.node_pos, &self.props);
            return;
        }
        for r in o.replaced {
            idx.remove_node(&d, &self.node_pos, &self.props, r);
        }
        for r in o.inserted {
            idx.add_node(&d, &self.node_pos, &self.props, r);
        }
    }

    fn apply_edges(&mut self, o: UpsertOutcome) {
        let store = self.edges.clone();
        let d = store.read();
        let p = &self.edge_pos;
        let idx = self.idx.get_mut().unwrap_or_else(|e| e.into_inner());
        if o.compacted || idx.edge_version != d.version() {
            idx.rebuild_edges(&d, p);
            return;
        }
        // A re-upserted edge keeps its adjacency position: callers that take the
        // first edge must not see a re-delivered edge move behind its siblings.
        // `inserted` holds at most one row per key.
        let key = |row: RowId| -> SmallVec<[Option<&str>; 8]> { (0..p.key_len).map(|c| d.str_at(c, row)).collect() };
        let mut fresh: HashMap<SmallVec<[Option<&str>; 8]>, RowId> = o.inserted.iter().map(|&r| (key(r), r)).collect();
        for old in o.replaced {
            match fresh.remove(&key(old)) {
                Some(new) => idx.replace_edge(&d, p, old, new),
                None => idx.remove_edge(&d, p, old),
            }
        }
        for r in o.inserted {
            if fresh.contains_key(&key(r)) {
                idx.insert_edge(&d, p, r);
            }
        }
    }

    fn apply_node_delete(&mut self, o: DeleteOutcome) {
        let store = self.nodes.clone();
        let d = store.read();
        let idx = self.idx.get_mut().unwrap_or_else(|e| e.into_inner());
        if o.compacted || idx.node_version != d.version() {
            idx.rebuild_nodes(&d, &self.node_pos, &self.props);
        } else if let Some(r) = o.removed {
            idx.remove_node(&d, &self.node_pos, &self.props, r);
        }
    }

    fn apply_edge_delete(&mut self, o: DeleteOutcome) {
        let store = self.edges.clone();
        let d = store.read();
        let idx = self.idx.get_mut().unwrap_or_else(|e| e.into_inner());
        if o.compacted || idx.edge_version != d.version() {
            idx.rebuild_edges(&d, &self.edge_pos);
        } else if let Some(r) = o.removed {
            idx.remove_edge(&d, &self.edge_pos, r);
        }
    }

    /// Upsert node rows. Columns are matched by name and cast to the store's
    /// types; missing non-key columns become null; rows with a null type or
    /// name are skipped.
    pub fn upsert_nodes(&mut self, batch: &RecordBatch) -> anyhow::Result<()> {
        let required = [self.node_pos.ty, self.node_pos.name];
        let b = conform(batch, self.nodes.schema(), &required)?;
        let o = self.nodes.upsert_tracked(b)?;
        self.apply_nodes(o);
        Ok(())
    }

    /// Upsert edge rows, matched like [`Graph::upsert_nodes`]; rows with a null
    /// endpoint or label are skipped. Re-upserting an edge keeps its position.
    pub fn upsert_edges(&mut self, batch: &RecordBatch) -> anyhow::Result<()> {
        let required = self.edge_pos.required();
        let b = conform(batch, self.edges.schema(), &required)?;
        let o = self.edges.upsert_tracked(b)?;
        self.apply_edges(o);
        Ok(())
    }

    /// Delete a node and every edge that touches it, from the stores.
    ///
    /// Edges must go with the node: a stale edge lets a walk cross a deleted
    /// node and reach its neighbours as though it were still present.
    pub fn delete_node(&mut self, node_type: &str, name: &str) {
        let key = node_key(&self.node_pos, node_type, name);
        let o = self.nodes.delete_tracked(&key);
        self.apply_node_delete(o);

        let keys: Vec<Vec<Option<String>>> = {
            let v = self.view();
            v.in_edges(node_type, name, &EdgeFilter::any())
                .into_iter()
                .chain(v.out_edges(node_type, name, &EdgeFilter::any()))
                .map(|e| (0..self.edge_pos.key_len).map(|c| e.d.str_at(c, e.row).map(str::to_string)).collect())
                .collect()
        };
        for k in keys {
            let key: Vec<Option<&str>> = k.iter().map(|p| p.as_deref()).collect();
            let o = self.edges.delete_tracked(&key);
            self.apply_edge_delete(o);
        }
    }

    /// Delete one edge by its full key. Edges between the same nodes that differ
    /// in label or in an `extra_key` value survive. `extra` follows
    /// `EdgeLayout::extra_key` order.
    pub fn delete_edge(&mut self, from_type: &str, from_name: &str, label: &str, to_type: &str, to_name: &str, extra: &[Option<&str>]) {
        let p = &self.edge_pos;
        let mut key: Vec<Option<&str>> = vec![None; p.key_len];
        for (c, v) in [(p.from_ty, from_type), (p.from_name, from_name), (p.label, label), (p.to_ty, to_type), (p.to_name, to_name)] {
            key[c] = Some(v);
        }
        let extra_cols: Vec<usize> = (0..p.key_len).filter(|c| !p.required().contains(c)).collect();
        for (c, v) in extra_cols.into_iter().zip(extra.iter()) {
            key[c] = *v;
        }
        let o = self.edges.delete_tracked(&key);
        self.apply_edge_delete(o);
    }

    /// Store live rows, including rows the graph ignores for a missing type or name.
    pub fn node_count(&self) -> usize {
        self.nodes.read().len()
    }

    /// Store live rows, including rows the graph ignores for a missing endpoint.
    pub fn edge_count(&self) -> usize {
        self.edges.read().len()
    }
}

#[cfg(test)]
impl Graph {
    fn has_edge_ordinal(&self, key: &[Option<&str>]) -> bool {
        self.idx.read().unwrap().edge_ord.contains_key(&default_key_hash(key))
    }
}

fn node_key<'a>(p: &NodePos, node_type: &'a str, name: &'a str) -> [Option<&'a str>; 2] {
    let mut key = [None, None];
    key[p.ty] = Some(node_type);
    key[p.name] = Some(name);
    key
}

/// Project `batch` onto `schema` by column name: missing columns become nulls
/// (an error if the column is `required`), types are cast, and rows with a null
/// in any `required` column are dropped.
fn conform(batch: &RecordBatch, schema: &SchemaRef, required: &[usize]) -> anyhow::Result<RecordBatch> {
    let n = batch.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (i, f) in schema.fields().iter().enumerate() {
        let col = match batch.column_by_name(f.name()) {
            Some(c) if c.data_type() == f.data_type() => c.clone(),
            Some(c) => cast(c, f.data_type())?,
            None if required.contains(&i) => anyhow::bail!("graph: batch has no `{}` column", f.name()),
            None => arrow::array::new_null_array(f.data_type(), n),
        };
        cols.push(col);
    }
    let out = RecordBatch::try_new(schema.clone(), cols)?;
    let mut mask = BooleanArray::from(vec![true; n]);
    for &c in required {
        mask = and(&mask, &is_not_null(out.column(c))?)?;
    }
    Ok(filter_record_batch(&out, &mask)?)
}

/// Read access to a [`Graph`] for one traversal.
///
/// Holds `std::sync` read guards and is therefore `!Send`: never hold a
/// `GraphView` across an `.await`; create it in a block with no `.await`.
/// Do not call `graph.view()` again while a view of the same graph is alive on
/// the same thread: if the indexes are stale, the second call takes the index
/// write lock while the first view holds its read lock and self-deadlocks.
pub struct GraphView<'g> {
    nodes: RwLockReadGuard<'g, StoreData>,
    edges: RwLockReadGuard<'g, StoreData>,
    idx: RwLockReadGuard<'g, Indexes>,
    node_pos: &'g NodePos,
    edge_pos: &'g EdgePos,
    props: &'g [(PropertyIndex, usize)],
}

#[derive(Clone, Copy)]
pub struct NodeRef<'a> {
    d: &'a StoreData,
    p: &'a NodePos,
    row: RowId,
}

impl<'a> NodeRef<'a> {
    pub fn node_type(&self) -> &'a str { self.d.str_at(self.p.ty, self.row).unwrap_or("") }
    pub fn name(&self) -> &'a str { self.d.str_at(self.p.name, self.row).unwrap_or("") }
    /// A string property; `None` if null or there is no such column.
    pub fn property(&self, column: &str) -> Option<&'a str> {
        self.p.cols.get(column).and_then(|&c| self.d.str_at(c, self.row))
    }
    /// A boolean property; `None` if null or there is no such column.
    pub fn property_bool(&self, column: &str) -> Option<bool> {
        self.p.cols.get(column).and_then(|&c| self.d.bool_at(c, self.row))
    }
}

#[derive(Clone, Copy)]
pub struct EdgeRef<'a> {
    d: &'a StoreData,
    p: &'a EdgePos,
    row: RowId,
}

impl<'a> EdgeRef<'a> {
    pub fn from_type(&self) -> &'a str { self.d.str_at(self.p.from_ty, self.row).unwrap_or("") }
    pub fn from_name(&self) -> &'a str { self.d.str_at(self.p.from_name, self.row).unwrap_or("") }
    pub fn label(&self) -> &'a str { self.d.str_at(self.p.label, self.row).unwrap_or("") }
    pub fn to_type(&self) -> &'a str { self.d.str_at(self.p.to_ty, self.row).unwrap_or("") }
    pub fn to_name(&self) -> &'a str { self.d.str_at(self.p.to_name, self.row).unwrap_or("") }
    /// A string property, including `extra_key` columns; `None` if null or no such column.
    pub fn property(&self, column: &str) -> Option<&'a str> {
        self.p.cols.get(column).and_then(|&c| self.d.str_at(c, self.row))
    }
    pub fn property_bool(&self, column: &str) -> Option<bool> {
        self.p.cols.get(column).and_then(|&c| self.d.bool_at(c, self.row))
    }

    fn matches(&self, f: &EdgeFilter, neighbor_type: &str) -> bool {
        f.label.as_deref().map_or(true, |l| self.label() == l)
            && f.neighbor_type.as_deref().map_or(true, |t| neighbor_type == t)
            && f.properties.iter().all(|(c, v)| self.property(c) == v.as_deref())
    }
}

impl<'g> GraphView<'g> {
    pub fn node(&self, node_type: &str, name: &str) -> Option<NodeRef<'_>> {
        self.nodes
            .probe(&node_key(self.node_pos, node_type, name))
            .map(|row| NodeRef { d: &self.nodes, p: self.node_pos, row })
    }

    pub fn nodes_of_type(&self, node_type: &str) -> Vec<NodeRef<'_>> {
        self.idx
            .by_type
            .get(&h1(node_type))
            .into_iter()
            .flatten()
            .copied()
            .filter(|&row| self.nodes.is_live(row))
            .map(|row| NodeRef { d: &self.nodes, p: self.node_pos, row })
            .filter(|n| n.node_type() == node_type)
            .collect()
    }

    /// Edges where this node is `from`, in first-seen order.
    pub fn out_edges(&self, node_type: &str, name: &str, filter: &EdgeFilter) -> Vec<EdgeRef<'_>> {
        self.edges_at(self.idx.by_from.get(&h2(node_type, name)), |e| {
            e.from_type() == node_type && e.from_name() == name && e.matches(filter, e.to_type())
        })
    }

    /// Edges where this node is `to`, in first-seen order.
    pub fn in_edges(&self, node_type: &str, name: &str, filter: &EdgeFilter) -> Vec<EdgeRef<'_>> {
        self.edges_at(self.idx.by_to.get(&h2(node_type, name)), |e| {
            e.to_type() == node_type && e.to_name() == name && e.matches(filter, e.from_type())
        })
    }

    fn edges_at(&self, rows: Option<&SmallVec<[RowId; 4]>>, keep: impl Fn(&EdgeRef<'_>) -> bool) -> Vec<EdgeRef<'_>> {
        rows.into_iter()
            .flatten()
            .copied()
            .filter(|&row| self.edges.is_live(row))
            .map(|row| EdgeRef { d: &self.edges, p: self.edge_pos, row })
            .filter(|e| keep(e))
            .collect()
    }

    /// Nodes of the index's type whose JSON property matches `value`. Uses the
    /// index if the graph was built with it, otherwise scans the type.
    pub fn nodes_by_property(&self, spec: &PropertyIndex, value: &str) -> Vec<NodeRef<'_>> {
        let matches = |n: &NodeRef<'_>| n.property(spec.column()).map_or(false, |j| spec.values(j).iter().any(|v| v == value));
        match self.props.iter().position(|(s, _)| s == spec) {
            Some(i) => self.idx.props[i]
                .get(&h1(value))
                .into_iter()
                .flatten()
                .copied()
                .filter(|&row| self.nodes.is_live(row))
                .map(|row| NodeRef { d: &self.nodes, p: self.node_pos, row })
                .filter(|n| n.node_type() == spec.node_type() && matches(n))
                .collect(),
            None => self.nodes_of_type(spec.node_type()).into_iter().filter(|n| matches(n)).collect(),
        }
    }

    /// Store live rows, including rows the graph ignores for a missing type or name.
    pub fn node_count(&self) -> usize { self.nodes.len() }
    /// Store live rows, including rows the graph ignores for a missing endpoint.
    pub fn edge_count(&self) -> usize { self.edges.len() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{Field, Schema};

    // A neutral test graph: sites contain racks, racks hold servers. Edges carry
    // a `role` (part of the edge identity, may be null) and a `weight` property.

    fn node_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("kind", DataType::Utf8, true),
            Field::new("id", DataType::Utf8, true),
            Field::new("attrs", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, true),
        ]))
    }

    fn edge_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("src_kind", DataType::Utf8, true),
            Field::new("src_id", DataType::Utf8, true),
            Field::new("dst_kind", DataType::Utf8, true),
            Field::new("dst_id", DataType::Utf8, true),
            Field::new("verb", DataType::Utf8, true),
            Field::new("role", DataType::Utf8, true),
            Field::new("weight", DataType::Utf8, true),
        ]))
    }

    fn nl() -> NodeLayout {
        NodeLayout { node_type: "kind".into(), name: "id".into() }
    }

    fn el() -> EdgeLayout {
        EdgeLayout {
            from_type: "src_kind".into(),
            from_name: "src_id".into(),
            label: "verb".into(),
            to_type: "dst_kind".into(),
            to_name: "dst_id".into(),
            extra_key: vec!["role".into()],
        }
    }

    fn graph() -> Graph {
        Graph::in_memory(node_schema(), &nl(), edge_schema(), &el(), vec![]).unwrap()
    }

    fn nodes(rows: &[(Option<&str>, Option<&str>, Option<&str>)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("kind", DataType::Utf8, true),
                Field::new("id", DataType::Utf8, true),
                Field::new("attrs", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    }

    fn node(kind: &str, id: &str) -> RecordBatch {
        nodes(&[(Some(kind), Some(id), None)])
    }

    fn node_json(kind: &str, id: &str, json: &str) -> RecordBatch {
        nodes(&[(Some(kind), Some(id), Some(json))])
    }

    /// (from kind, from id, to kind, to id, verb, role)
    type E<'a> = (Option<&'a str>, Option<&'a str>, Option<&'a str>, Option<&'a str>, Option<&'a str>, Option<&'a str>);

    fn edges(rows: &[E<'_>]) -> RecordBatch {
        let parts = |r: &E<'_>| -> [Option<String>; 6] { [r.0, r.1, r.2, r.3, r.4, r.5].map(|p| p.map(str::to_string)) };
        let all: Vec<[Option<String>; 6]> = rows.iter().map(parts).collect();
        let col = |i: usize| Arc::new(StringArray::from(all.iter().map(|r| r[i].clone()).collect::<Vec<_>>())) as ArrayRef;
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("src_kind", DataType::Utf8, true),
                Field::new("src_id", DataType::Utf8, true),
                Field::new("dst_kind", DataType::Utf8, true),
                Field::new("dst_id", DataType::Utf8, true),
                Field::new("verb", DataType::Utf8, true),
                Field::new("role", DataType::Utf8, true),
            ])),
            vec![col(0), col(1), col(2), col(3), col(4), col(5)],
        )
        .unwrap()
    }

    fn edge(fk: &str, fi: &str, tk: &str, ti: &str, verb: &str, role: Option<&str>) -> RecordBatch {
        edges(&[(Some(fk), Some(fi), Some(tk), Some(ti), Some(verb), role)])
    }

    fn froms(g: &Graph, kind: &str, id: &str) -> Vec<String> {
        g.view().in_edges(kind, id, &EdgeFilter::any()).iter().map(|e| e.from_name().to_string()).collect()
    }

    fn tos(g: &Graph, kind: &str, id: &str) -> Vec<String> {
        g.view().out_edges(kind, id, &EdgeFilter::any()).iter().map(|e| e.to_name().to_string()).collect()
    }

    #[test]
    fn empty_graph() {
        let g = graph();
        assert_eq!((g.node_count(), g.edge_count()), (0, 0));
    }

    #[test]
    fn edge_reads_as_noun_verb_noun() {
        let mut g = graph();
        g.upsert_edges(&edge("site", "s1", "rack", "r1", "contains", Some("primary"))).unwrap();
        let v = g.view();
        let out = v.out_edges("site", "s1", &EdgeFilter::any());
        assert_eq!(out.len(), 1);
        let e = out[0];
        assert_eq!((e.from_type(), e.from_name(), e.label(), e.to_type(), e.to_name()), ("site", "s1", "contains", "rack", "r1"));
        assert_eq!(e.property("role"), Some("primary"));
        assert_eq!(v.in_edges("rack", "r1", &EdgeFilter::any())[0].from_name(), "s1");
    }

    #[test]
    fn filters_by_label_neighbor_type_and_property() {
        let mut g = graph();
        g.upsert_edges(&edges(&[
            (Some("rack"), Some("r1"), Some("server"), Some("a"), Some("holds"), Some("primary")),
            (Some("rack"), Some("r1"), Some("server"), Some("b"), Some("holds"), Some("spare")),
            (Some("rack"), Some("r1"), Some("pdu"), Some("p"), Some("holds"), None),
            (Some("rack"), Some("r1"), Some("server"), Some("c"), Some("cools"), None),
        ]))
        .unwrap();
        let v = g.view();
        let names = |f: EdgeFilter| -> Vec<String> { v.out_edges("rack", "r1", &f).iter().map(|e| e.to_name().to_string()).collect() };
        assert_eq!(names(EdgeFilter::any()), ["a", "b", "p", "c"]);
        assert_eq!(names(EdgeFilter::any().label("holds")), ["a", "b", "p"]);
        assert_eq!(names(EdgeFilter::any().neighbor_type("server")), ["a", "b", "c"]);
        assert_eq!(names(EdgeFilter::any().property("role", Some("spare"))), ["b"]);
        assert_eq!(names(EdgeFilter::any().label("holds").property("role", None)), ["p"]);
    }

    #[test]
    fn delete_node_also_removes_its_edges() {
        let mut g = graph();
        g.upsert_nodes(&node("site", "s1")).unwrap();
        g.upsert_nodes(&node("rack", "r1")).unwrap();
        g.upsert_edges(&edge("site", "s1", "rack", "r1", "contains", None)).unwrap();
        g.upsert_edges(&edge("region", "x", "site", "s1", "contains", Some("y"))).unwrap();
        assert_eq!(froms(&g, "rack", "r1"), ["s1"]);

        g.delete_node("site", "s1");

        assert!(froms(&g, "rack", "r1").is_empty(), "deleted node still reachable");
        assert!(tos(&g, "site", "s1").is_empty(), "deleted node still has edges");
        assert_eq!(g.edge_count(), 0, "edge rows must be deleted, not just unindexed");
        assert_eq!(g.node_count(), 1);
    }

    #[test]
    fn delete_edge_keeps_other_labels() {
        let mut g = graph();
        g.upsert_edges(&edge("rack", "r1", "server", "a", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "r1", "server", "a", "cools", None)).unwrap();
        g.delete_edge("rack", "r1", "holds", "server", "a", &[None]);
        let v = g.view();
        let left = v.in_edges("server", "a", &EdgeFilter::any());
        assert_eq!(left.len(), 1, "delete removed more than the named label");
        assert_eq!(left[0].label(), "cools");
    }

    #[test]
    fn delete_edge_keeps_other_extra_key_values() {
        let mut g = graph();
        g.upsert_edges(&edge("rack", "r1", "server", "a", "holds", Some("primary"))).unwrap();
        g.upsert_edges(&edge("rack", "r1", "server", "a", "holds", Some("spare"))).unwrap();
        g.delete_edge("rack", "r1", "holds", "server", "a", &[Some("primary")]);
        let v = g.view();
        let left = v.in_edges("server", "a", &EdgeFilter::any());
        assert_eq!(left.len(), 1, "delete ignored the extra key");
        assert_eq!(left[0].property("role"), Some("spare"));
    }

    #[test]
    fn edges_exist_without_their_nodes() {
        let mut g = graph();
        g.upsert_edges(&edge("site", "s1", "rack", "r1", "contains", None)).unwrap();
        let v = g.view();
        assert!(v.node("site", "s1").is_none());
        assert_eq!(froms(&g, "rack", "r1"), ["s1"]);
    }

    fn stores() -> (Arc<ArrowStore>, Arc<ArrowStore>) {
        (Arc::new(ArrowStore::new(node_schema(), 2).unwrap()), Arc::new(ArrowStore::new(edge_schema(), 6).unwrap()))
    }

    fn over(n: &Arc<ArrowStore>, e: &Arc<ArrowStore>, idx: Vec<PropertyIndex>) -> Graph {
        Graph::with_stores(n.clone(), &nl(), e.clone(), &el(), idx).unwrap()
    }

    #[test]
    fn external_rows_with_null_extra_key_are_edges() {
        let (n, e) = stores();
        e.upsert(conform(&edges(&[
            (Some("rack"), Some("r1"), Some("server"), Some("a"), Some("holds"), None),
            (Some("rack"), Some("r1"), Some("server"), Some("a"), Some("holds"), Some("primary")),
        ]), &edge_schema(), &[])
        .unwrap())
        .unwrap();
        let g = over(&n, &e, vec![]);
        let v = g.view();
        let mut roles: Vec<Option<&str>> = v.in_edges("server", "a", &EdgeFilter::any()).iter().map(|e| e.property("role")).collect();
        roles.sort();
        assert_eq!(roles, vec![None, Some("primary")]);
    }

    #[test]
    fn external_write_after_construction_is_seen_by_the_next_view() {
        let (n, e) = stores();
        let g = over(&n, &e, vec![]);
        assert!(froms(&g, "b", "1").is_empty());
        e.upsert(conform(&edge("a", "0", "b", "1", "x", None), &edge_schema(), &[]).unwrap()).unwrap();
        assert_eq!(froms(&g, "b", "1"), ["0"]);
    }

    #[test]
    fn lookups_are_unchanged_after_compaction() {
        let mut g = graph();
        g.upsert_nodes(&node("site", "s1")).unwrap();
        let n = crate::state::arrow_store::MAX_SEGMENTS + 5;
        for _round in 0..2 {
            // the second round overwrites the same edges, so dead rows force another compaction
            for i in 0..n {
                g.upsert_edges(&edge("site", "s1", "rack", &format!("r{}", i), "contains", None)).unwrap();
            }
        }
        let v = g.view();
        assert_eq!(v.out_edges("site", "s1", &EdgeFilter::any()).len(), n);
        assert_eq!(v.in_edges("rack", "r3", &EdgeFilter::any())[0].from_name(), "s1");
        assert_eq!(v.nodes_of_type("site").len(), 1);
    }

    #[test]
    fn property_index_matches_the_scan() {
        let specs = vec![
            PropertyIndex::JsonKey { node_type: "port".into(), column: "attrs".into(), key: "Channel".into() },
            PropertyIndex::JsonArrayItem {
                node_type: "switch".into(),
                column: "attrs".into(),
                array_path: "Topology.Ports".into(),
                item_field: "Channel".into(),
            },
        ];
        let (n, e) = stores();
        let mut indexed = over(&n, &e, specs.clone());
        let mut scanned = graph();
        for g in [&mut indexed, &mut scanned] {
            g.upsert_nodes(&node_json("port", "p1", r#"{"Channel": 11}"#)).unwrap();
            g.upsert_nodes(&node_json("port", "p2", r#"{"Channel": "22"}"#)).unwrap();
            g.upsert_nodes(&node_json("switch", "sw", r#"{"Topology": {"Ports": [{"Channel": 11}, {"Channel": 22}]}}"#)).unwrap();
        }
        for g in [&indexed, &scanned] {
            let v = g.view();
            let names = |ns: Vec<NodeRef<'_>>| {
                let mut x: Vec<String> = ns.iter().map(|n| n.name().to_string()).collect();
                x.sort();
                x
            };
            assert_eq!(names(v.nodes_by_property(&specs[0], "11")), ["p1"]);
            assert_eq!(names(v.nodes_by_property(&specs[0], "22")), ["p2"]);
            assert_eq!(names(v.nodes_by_property(&specs[1], "22")), ["sw"]);
            assert!(v.nodes_by_property(&specs[0], "33").is_empty());
        }
        // Updating a node moves it in the index.
        indexed.upsert_nodes(&node_json("port", "p1", r#"{"Channel": 33}"#)).unwrap();
        assert!(indexed.view().nodes_by_property(&specs[0], "11").is_empty());
        assert_eq!(indexed.view().nodes_by_property(&specs[0], "33").len(), 1);
    }

    #[test]
    fn json_key_is_taken_literally() {
        let spec = PropertyIndex::JsonKey { node_type: "nic".into(), column: "attrs".into(), key: "hw.mac".into() };
        let mut g = Graph::in_memory(node_schema(), &nl(), edge_schema(), &el(), vec![spec.clone()]).unwrap();
        g.upsert_nodes(&node_json("nic", "n1", r#"{"hw.mac": "00:01"}"#)).unwrap();
        g.upsert_nodes(&node_json("nic", "n2", r#"{"hw": {"mac": "00:01"}}"#)).unwrap();
        let v = g.view();
        let hits: Vec<&str> = v.nodes_by_property(&spec, "00:01").iter().map(|n| n.name()).collect();
        assert_eq!(hits, ["n1"]);
    }

    #[test]
    fn layouts_are_validated() {
        let (n, e) = stores();
        let bad_node = NodeLayout { node_type: "nope".into(), name: "id".into() };
        let err = Graph::with_stores(n.clone(), &bad_node, e.clone(), &el(), vec![]).err().unwrap().to_string();
        assert!(err.contains("no column `nope`"), "{}", err);

        let not_key = NodeLayout { node_type: "kind".into(), name: "attrs".into() };
        let err = Graph::with_stores(n.clone(), &not_key, e.clone(), &el(), vec![]).err().unwrap().to_string();
        assert!(err.contains("key must be"), "{}", err);

        let mut short = el();
        short.extra_key.clear();
        let err = Graph::with_stores(n.clone(), &nl(), e.clone(), &short, vec![]).err().unwrap().to_string();
        assert!(err.contains("edge store key must be"), "{}", err);

        let bool_col = PropertyIndex::JsonKey { node_type: "x".into(), column: "active".into(), key: "k".into() };
        let err = Graph::with_stores(n, &nl(), e, &el(), vec![bool_col]).err().unwrap().to_string();
        assert!(err.contains("must be a string"), "{}", err);
    }

    #[test]
    fn reupserted_edge_keeps_its_position_on_both_ends() {
        let mut g = graph();
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "B", "server", "s", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        assert_eq!(froms(&g, "server", "s"), ["A", "B"]);
        assert_eq!(g.edge_count(), 2);

        g.upsert_edges(&edge("rack", "r", "server", "X", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "r", "server", "Y", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "r", "server", "X", "holds", None)).unwrap();
        assert_eq!(tos(&g, "rack", "r"), ["X", "Y"]);
    }

    /// External write of an unrelated edge: bumps the version, so the next view rebuilds.
    fn force_rebuild(e: &ArrowStore) {
        e.upsert(conform(&edge("zz", "z", "zz", "z", "x", None), &edge_schema(), &[]).unwrap()).unwrap();
    }

    #[test]
    fn reupserted_edge_keeps_order_across_rebuild_and_compaction() {
        let (n, e) = stores();
        let mut g = over(&n, &e, vec![]);
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "B", "server", "s", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        force_rebuild(&e);
        assert_eq!(froms(&g, "server", "s"), ["A", "B"]);

        let mut g = graph();
        g.upsert_edges(&edge("rack", "r", "server", "X", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "r", "server", "Y", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "r", "server", "X", "holds", None)).unwrap();
        for i in 0..crate::state::arrow_store::MAX_SEGMENTS + 2 {
            g.upsert_edges(&edge("other", "o", "leaf", &format!("l{}", i), "x", None)).unwrap();
        }
        assert_eq!(tos(&g, "rack", "r"), ["X", "Y"]);
    }

    #[test]
    fn external_rows_take_store_row_order() {
        let (n, e) = stores();
        let g = over(&n, &e, vec![]);
        e.upsert(conform(&edges(&[
            (Some("rack"), Some("B"), Some("server"), Some("s"), Some("holds"), None),
            (Some("rack"), Some("A"), Some("server"), Some("s"), Some("holds"), None),
        ]), &edge_schema(), &[])
        .unwrap())
        .unwrap();
        assert_eq!(froms(&g, "server", "s"), ["B", "A"]);
    }

    #[test]
    fn deleted_and_readded_edge_goes_last_and_its_ordinal_does_not_leak() {
        let (n, e) = stores();
        let mut g = over(&n, &e, vec![]);
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        g.upsert_edges(&edge("rack", "B", "server", "s", "holds", None)).unwrap();
        g.delete_edge("rack", "A", "holds", "server", "s", &[None]);
        let a_key = [Some("rack"), Some("A"), Some("server"), Some("s"), Some("holds"), None];
        assert!(!g.has_edge_ordinal(&a_key));
        g.upsert_edges(&edge("rack", "A", "server", "s", "holds", None)).unwrap();
        assert_eq!(froms(&g, "server", "s"), ["B", "A"]);
        force_rebuild(&e);
        assert_eq!(froms(&g, "server", "s"), ["B", "A"]);

        g.delete_edge("rack", "B", "holds", "server", "s", &[None]);
        force_rebuild(&e);
        drop(g.view());
        let b_key = [Some("rack"), Some("B"), Some("server"), Some("s"), Some("holds"), None];
        assert!(!g.has_edge_ordinal(&b_key), "rebuild must drop ordinals of dead edges");
        assert!(g.has_edge_ordinal(&a_key));
    }

    fn tables() -> (crate::state::table::StateTable, crate::state::table::StateTable) {
        use crate::state::table::{StateTable, StateTableConfig};
        let cfg = |y: &str| -> StateTableConfig { serde_yaml::from_str(y).unwrap() };
        let n = StateTable::new(&cfg(
            "name: n\nstorage: arrow\nkey: [kind, id]\ncolumns: [attrs, active]\n\
             column_types: { kind: string, id: string, attrs: string, active: bool }",
        ))
        .unwrap();
        let e = StateTable::new(&cfg(
            "name: e\nstorage: arrow\nkey: [src_kind, src_id, dst_kind, dst_id, verb, role]\n\
             columns: [weight]\ncolumn_types: { src_kind: string, src_id: string, dst_kind: string, \
             dst_id: string, verb: string, role: string, weight: string }",
        ))
        .unwrap();
        (n, e)
    }

    fn graph_over_tables(n: &crate::state::table::StateTable, e: &crate::state::table::StateTable) -> Graph {
        Graph::with_stores(n.arrow_store().unwrap().clone(), &nl(), e.arrow_store().unwrap().clone(), &el(), vec![]).unwrap()
    }

    #[test]
    fn table_rows_missing_a_required_part_are_not_indexed() {
        let (n, e) = tables();
        n.upsert_batch(&RecordBatch::try_new(
            node_schema(),
            vec![
                Arc::new(StringArray::from(vec![Some("site"), Some("site"), None])),
                Arc::new(StringArray::from(vec![Some("s1"), None, Some("orphan")])),
                Arc::new(StringArray::from(vec![None::<&str>, None, None])),
                Arc::new(BooleanArray::from(vec![true, true, true])),
            ],
        )
        .unwrap())
        .unwrap();
        let col = |v: Vec<Option<&str>>| Arc::new(StringArray::from(v)) as ArrayRef;
        e.upsert_batch(&RecordBatch::try_new(
            edge_schema(),
            vec![
                col(vec![Some("site"), Some("site"), Some("site")]),
                col(vec![Some("s1"), None, Some("s1")]),
                col(vec![Some("rack"), Some("rack"), Some("rack")]),
                col(vec![Some("r1"), Some("r1"), Some("r1")]),
                col(vec![Some("contains"), Some("contains"), None]),
                col(vec![None, Some("x"), Some("x")]),
                col(vec![None, None, None]),
            ],
        )
        .unwrap())
        .unwrap();

        let g = graph_over_tables(&n, &e);
        let v = g.view();
        assert!(v.node("site", "s1").is_some());
        assert_eq!(v.nodes_of_type("site").len(), 1);
        assert!(v.nodes_of_type("").is_empty());
        let ins = v.in_edges("rack", "r1", &EdgeFilter::any());
        assert_eq!(ins.len(), 1, "only the valid (null-role) edge");
        assert_eq!((ins[0].from_name(), ins[0].property("role")), ("s1", None));
        assert!(v.out_edges("site", "", &EdgeFilter::any()).is_empty());
        // Counts report store live rows (what the StateTable holds), not indexed rows.
        assert_eq!((v.node_count(), v.edge_count()), (3, 3));
    }

    #[test]
    fn table_cast_path_dictionary_and_utf8_bool() {
        use arrow::array::{DictionaryArray, LargeStringArray};
        use arrow::datatypes::Int32Type;
        let (n, e) = tables();
        let dict = |v: Vec<&str>| Arc::new(v.into_iter().collect::<DictionaryArray<Int32Type>>()) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![
            Field::new("kind", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), true),
            Field::new("id", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), true),
            Field::new("attrs", DataType::LargeUtf8, true),
            Field::new("active", DataType::Utf8, true),
        ]));
        n.upsert_batch(&RecordBatch::try_new(
            schema,
            vec![
                dict(vec!["site", "site", "rack"]),
                dict(vec!["s1", "s2", "r1"]),
                Arc::new(LargeStringArray::from(vec![Some(r#"{"a":1}"#), None, Some("{}")])),
                Arc::new(StringArray::from(vec!["true", "false", "garbage"])),
            ],
        )
        .unwrap())
        .unwrap();
        let g = graph_over_tables(&n, &e);
        let v = g.view();
        let s1 = v.node("site", "s1").unwrap();
        assert_eq!((s1.node_type(), s1.name(), s1.property("attrs")), ("site", "s1", Some(r#"{"a":1}"#)));
        assert_eq!(s1.property_bool("active"), Some(true));
        assert_eq!(v.node("site", "s2").unwrap().property_bool("active"), Some(false));
        assert_eq!(v.node("rack", "r1").unwrap().property_bool("active"), None, "\"garbage\" casts to null");
        assert_eq!(v.node("rack", "r1").unwrap().property("nope"), None);
        assert_eq!(v.nodes_of_type("site").len(), 2);
    }
}
