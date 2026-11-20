//! Manifest parser — reads *Flex manifest JSON files.

use std::path::Path;
use anyhow::Result;
use serde::Deserialize;

fn default_format() -> String {
    "shd3".to_string()
}

fn default_version() -> u32 {
    3
}

/// Parsed *Flex manifest file (supports v1 monolithic, v2 sharded, and streaming).
#[derive(Debug, Clone, Deserialize)]
pub struct FlexManifest {
    #[serde(default = "default_format")]
    pub format: String,
    #[serde(default = "default_version")]
    pub version: u32,
    // Entity count — aliased for all formats:
    //   MFB uses entityCount, H3F uses cellCount, GFB uses featureCount, SHD3 uses total_rows
    #[serde(alias = "entityCount", alias = "cellCount", alias = "featureCount", alias = "total_rows", default)]
    pub entity_count: u64,
    // H3F row-level: rowCount is the actual data count
    #[serde(alias = "rowCount", default)]
    pub row_count: Option<u64>,
    // SHD3 fields (not used directly, but need to accept them)
    #[serde(default)]
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub schema: Option<serde_json::Value>,
    #[serde(alias = "isRowLevel", default)]
    pub is_row_level: Option<bool>,
    // epoch_count is optional — streaming manifests don't have a fixed count
    #[serde(alias = "epochCount", default)]
    pub epoch_count: u64,
    // epoch_interval is optional — streaming manifests store it inside `live` block
    #[serde(alias = "epochInterval", default)]
    pub epoch_interval: u64,
    #[serde(alias = "startTimestamp")]
    pub start_timestamp: Option<u64>,
    pub columns: Option<Vec<ManifestColumn>>,
    pub dictionary: Option<Vec<String>>,
    #[serde(alias = "entityKey")]
    pub entity_key: Option<EntityKey>,
    #[serde(alias = "rleEncoding", default)]
    pub rle_encoding: Option<bool>,

    // v1 monolithic
    pub data: Option<String>,

    // v2 sharded
    pub base: Option<String>,
    // temporalAttributes can be:
    //   MFB: [{name: "...", shards: [...]}]  (array of objects)
    //   GFB: ["demand_mbps"]                  (array of strings)
    // We parse as raw JSON to handle both.
    #[serde(alias = "temporalAttributes", default)]
    pub temporal_attributes_raw: Option<serde_json::Value>,
    // H3F uses temporalAttribute (singular string)
    #[serde(alias = "temporalAttribute", default)]
    pub temporal_attribute: Option<serde_json::Value>,
    // Top-level shards array (H3F/GFB)
    pub shards: Option<Vec<ShardEntry>>,
    /// Combined shard mode: all temporal attributes in each shard file
    #[serde(alias = "combinedShards", default)]
    pub combined_shards: Option<bool>,

    // GPU-only files (FlexDB ignores these — they're for rendering clients)
    /// Separate mesh file for H3F (e.g. "demand_metrics_mesh.h3f.gz")
    pub mesh: Option<String>,
    /// Separate geometry file for GFB (e.g. "tracks_geom.gfb.gz")
    pub geometry: Option<String>,

    // ─── Streaming manifest fields ───
    /// Pipeline name (streaming only)
    pub pipeline: Option<String>,
    /// Table name (streaming only)
    pub table: Option<String>,
    /// Live shard config (streaming manifest)
    pub live: Option<StreamingTierConfig>,
    /// Merged shard config (streaming manifest)
    pub merged: Option<StreamingTierConfig>,

    /// Directory (relative to the manifest's own folder) that shard `file`
    /// patterns resolve against. `".."` moves the shard root up one level.
    /// Defaults to the manifest's folder. Used by union manifests living in a
    /// per-resource-type subfolder whose shards sit in sibling folders of the
    /// parent (e.g. events/legacy, events/vs3).
    #[serde(alias = "baseDir", default)]
    pub base_dir: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ManifestColumn {
    pub name: String,
    #[serde(rename = "type", alias = "data_type")]
    pub col_type: String,
    #[serde(default)]
    pub temporal: bool,
    #[serde(default)]
    pub description: String,
    /// Struct member descriptors, present only when `col_type == "list_struct"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<ManifestStructField>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ManifestStructField {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EntityKey {
    pub name: String,
    #[serde(rename = "type")]
    pub key_type: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TemporalAttribute {
    pub name: String,
    pub shards: Vec<ShardEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ShardEntry {
    #[serde(default)]
    pub epochs: [u64; 2],
    #[serde(alias = "filename")]
    pub file: String,
    #[serde(alias = "epochCount", alias = "row_count", default)]
    pub epoch_count: u64,
    // SHD3 fields (not used by FlexDB, but need to accept them)
    #[serde(default)]
    pub byte_size: u64,
    #[serde(default)]
    pub row_offset: u64,
}

impl FlexManifest {
    pub fn from_file(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let manifest: Self = serde_json::from_str(&content)?;
        Ok(manifest)
    }

    /// Is this a sharded (v2) manifest?
    pub fn is_sharded(&self) -> bool {
        self.base.is_some() && (
            self.temporal_attributes_raw.is_some()
            || self.shards.is_some()
        )
    }

    /// Try to parse temporalAttributes as MFB-style objects with per-attribute shards.
    /// Returns None if the field is absent or entries lack a `shards` field (e.g. combined-shard H3F).
    pub fn parsed_temporal_attributes(&self) -> Option<Vec<TemporalAttribute>> {
        let raw = self.temporal_attributes_raw.as_ref()?;
        serde_json::from_value(raw.clone()).ok()
    }

    /// Extract just temporal attribute names from `temporalAttributes`.
    /// Works for both MFB-style `[{name, shards}]` and H3F combined-shard `[{name}]` entries.
    pub fn parsed_temporal_attribute_names(&self) -> Vec<String> {
        if let Some(ref raw) = self.temporal_attributes_raw {
            if let Some(arr) = raw.as_array() {
                return arr.iter()
                    .filter_map(|v| v.get("name").and_then(|n| n.as_str()).map(|s| s.to_string()))
                    .collect();
            }
        }
        
        // Fallback: derive from columns list if present
        if let Some(ref cols) = self.columns {
            return cols.iter()
                .filter(|c| c.temporal)
                .map(|c| c.name.clone())
                .collect();
        }
        
        vec![]
    }

    /// Is this an MFB format? (includes mfb-streaming and shd3)
    pub fn is_mfb(&self) -> bool {
        self.format.starts_with("metricflex")
            || self.format.starts_with("mfb")
            || self.format.starts_with("shd")
    }

    /// Is this a streaming manifest?
    pub fn is_streaming(&self) -> bool {
        self.live.is_some()
    }

    /// Effective epoch interval (seconds per epoch) — from top-level or live block.
    ///
    /// A streaming `live` block states `epochInterval` per epoch. The one
    /// exception is the legacy layout: `shardEpochs > 1` without `shardInterval`
    /// meant `epochInterval` was the file length, so the epoch step is
    /// `epochInterval / shardEpochs`.
    pub fn effective_epoch_interval(&self) -> u64 {
        if self.epoch_interval > 0 {
            return self.epoch_interval;
        }
        if let Some(ref live) = self.live {
            return live.epoch_step();
        }
        0
    }

    /// Epochs per streaming file (`live.shardEpochs`, default 1).
    pub fn live_shard_epochs(&self) -> u64 {
        self.live.as_ref().map(|l| l.shard_epochs()).unwrap_or(1)
    }

    /// Seconds per streaming file: `live.shardInterval`, else
    /// `effective_epoch_interval() × live_shard_epochs()`.
    pub fn live_shard_interval(&self) -> u64 {
        self.live.as_ref().and_then(|l| l.shard_interval)
            .unwrap_or_else(|| self.effective_epoch_interval() * self.live_shard_epochs())
    }

    /// Filename prefixes for the live streaming tier (multi-source aware).
    ///
    /// Each live pattern (singular `file_pattern` or plural `file_patterns`) is
    /// truncated at the first `{` to yield its filename prefix — which may include
    /// a subfolder. When no pattern is declared, falls back to `<fallback_base>-`.
    /// Returns an empty vec for non-streaming manifests.
    pub fn live_file_prefixes(&self, fallback_base: &str) -> Vec<String> {
        if !self.is_streaming() {
            return Vec::new();
        }
        if let Some(live) = self.live.as_ref() {
            let prefixes: Vec<String> = live.patterns().iter()
                .filter_map(|p| p.find('{').map(|i| p[..i].to_string()))
                .collect();
            if !prefixes.is_empty() {
                return prefixes;
            }
        }
        vec![format!("{}-", fallback_base)]
    }

    /// Is this an H3F (H3Flex) format?
    pub fn is_h3f(&self) -> bool {
        // `h3f-streaming` is what FlexStream writes (as `manifest_format_matches`
        // accepts); it used to fall through to the MFB provider.
        let f = self.format.to_lowercase();
        f.starts_with("h3flex") || f == "h3f" || f.starts_with("h3f-")
    }

    /// Is this a GFB (GeoFlex) format?
    pub fn is_gfb(&self) -> bool {
        self.format.starts_with("gfb")
    }

    /// Is this a DGF (DGFlex) format?
    pub fn is_dgf(&self) -> bool {
        let f = self.format.to_lowercase();
        f.starts_with("dgflex") || f == "dgf" || f.starts_with("dgf-")
    }

    /// Get all shard entries regardless of manifest structure.
    /// MFB uses temporalAttributes[0].shards, H3F/GFB use top-level shards.
    pub fn all_shards(&self) -> Vec<ShardEntry> {
        if let Some(ref shards) = self.shards {
            return shards.clone();
        }
        if let Some(attrs) = self.parsed_temporal_attributes() {
            if let Some(first) = attrs.into_iter().next() {
                return first.shards;
            }
        }
        vec![]
    }

    /// The actual data count per column (rowCount for row-level H3F, else entity_count).
    pub fn data_count(&self) -> u64 {
        self.row_count.unwrap_or(self.entity_count)
    }

    /// Get all shards grouped by temporal attribute name.
    /// Returns `[(attr_name, [shards...]), ...]` for multi-attribute H3F datasets.
    /// Falls back to `[("_default", top_level_shards)]` for legacy single-attribute manifests.
    pub fn all_shards_grouped(&self) -> Vec<(String, Vec<ShardEntry>)> {
        // Case 1: MFB-style — each attribute has its own shard list
        if let Some(attrs) = self.parsed_temporal_attributes() {
            if !attrs.is_empty() {
                return attrs.into_iter()
                    .map(|a| (a.name, a.shards))
                    .collect();
            }
        }

        // Case 2: Combined-shard H3F — temporalAttributes has name-only entries,
        // all attributes share the top-level shard list
        let attr_names = self.parsed_temporal_attribute_names();
        if !attr_names.is_empty() {
            if let Some(ref shards) = self.shards {
                return attr_names.into_iter()
                    .map(|name| (name, shards.clone()))
                    .collect();
            }
        }

        // Case 3: Legacy — top-level shards without attribute name
        if let Some(ref shards) = self.shards {
            vec![("_default".to_string(), shards.clone())]
        } else {
            vec![]
        }
    }

    /// Get shard files for a temporal attribute (MFB style).
    pub fn shards_for_attribute(&self, attr_name: &str) -> Vec<ShardEntry> {
        self.parsed_temporal_attributes()
            .and_then(|attrs| attrs.into_iter().find(|a| a.name == attr_name))
            .map(|a| a.shards)
            .unwrap_or_default()
    }

    /// Get shard files covering a specific epoch range.
    pub fn shards_in_range(&self, attr_name: &str, epoch_start: u64, epoch_end: u64) -> Vec<ShardEntry> {
        self.shards_for_attribute(attr_name)
            .into_iter()
            .filter(|s| s.epochs[0] <= epoch_end && s.epochs[1] >= epoch_start)
            .collect()
    }
}

/// Streaming manifest tier configuration (live or merged).
#[derive(Debug, Clone, Deserialize)]
pub struct StreamingTierConfig {
    #[serde(alias = "epochInterval")]
    pub epoch_interval: u64,
    pub ttl: Option<String>,
    /// Single-source filename pattern (existing behavior).
    #[serde(alias = "filePattern")]
    pub file_pattern: Option<String>,
    /// Multi-source union: several filename patterns, each reconstructed against
    /// the shared epoch grid and concatenated. When present and non-empty, this
    /// takes precedence over `file_pattern`. Each pattern may include a subfolder
    /// (e.g. `legacy/level1-...-w{window_start}.shd3`) so one manifest sitting in
    /// a parent directory can serve shards from sibling subfolders.
    #[serde(alias = "filePatterns", default)]
    pub file_patterns: Option<Vec<String>>,
    /// Epochs per shard file, any format. Absent means one epoch per file.
    #[serde(alias = "shardEpochs", default)]
    pub shard_epochs: Option<u64>,
    /// Seconds per shard file (`epoch_interval × shard_epochs`), when the writer
    /// states it. Its presence also marks `epoch_interval` as per-epoch; see
    /// [`StreamingTierConfig::epoch_step`].
    #[serde(alias = "shardInterval", default)]
    pub shard_interval: Option<u64>,
}

impl StreamingTierConfig {
    /// Epochs per shard file (default 1).
    pub fn shard_epochs(&self) -> u64 {
        self.shard_epochs.unwrap_or(1).max(1)
    }

    /// Seconds per epoch. `epoch_interval` is per-epoch whenever `shard_interval`
    /// is stated or a file holds one epoch; a tier with `shard_epochs > 1` and no
    /// `shard_interval` is the legacy layout, where `epoch_interval` was the file
    /// length and the epoch step is `epoch_interval / shard_epochs`.
    pub fn epoch_step(&self) -> u64 {
        let shard_epochs = self.shard_epochs();
        if self.shard_interval.is_none() && shard_epochs > 1 {
            (self.epoch_interval / shard_epochs).max(1)
        } else {
            self.epoch_interval
        }
    }

    /// All filename patterns for this tier. The plural `file_patterns` wins when
    /// present and non-empty; otherwise the singular `file_pattern` is returned as
    /// a one-element list (empty when neither is set). This is the single point
    /// that encodes the singular→plural precedence rule.
    pub fn patterns(&self) -> Vec<String> {
        match self.file_patterns.as_ref() {
            Some(v) if !v.is_empty() => v.clone(),
            _ => self.file_pattern.iter().cloned().collect(),
        }
    }

    /// The first (representative) pattern — used to derive the file extension and
    /// for logging. Returns None when the tier declares no pattern at all.
    pub fn first_pattern(&self) -> Option<String> {
        self.patterns().into_iter().next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_manifest(format: &str) -> FlexManifest {
        FlexManifest {
            format: format.to_string(),
            version: 3, entity_count: 0, row_count: None, total_bytes: None,
            schema: None, is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: None, live: None, merged: None, base_dir: None,
        }
    }

    #[test]
    fn test_is_dgf_positive() {
        let cases = [
            "dgflex-sharded",
            "dgflex",
            "dgflex-streaming",
            "DGFLEX-SHARDED",
            "dgf",
            "dgf-streaming", // what FlexStream writes
        ];
        for format in &cases {
            let m = make_manifest(format);
            assert!(m.is_dgf(), "is_dgf() must return true for format '{}'", format);
        }
    }

    #[test]
    fn test_is_h3f_matches_the_streaming_format() {
        for format in ["h3flex-sharded", "h3flex", "h3f", "h3f-streaming", "H3F-STREAMING"] {
            assert!(make_manifest(format).is_h3f(), "is_h3f() for '{format}'");
            assert!(!make_manifest(format).is_mfb(), "not MFB: '{format}'");
        }
        for format in ["gfb-streaming", "dgf-streaming", "mfb-streaming", "metricflex-binary"] {
            assert!(!make_manifest(format).is_h3f(), "!is_h3f() for '{format}'");
        }
    }

    #[test]
    fn test_is_dgf_negative() {
        let cases = [
            "h3flex-sharded",
            "h3f",
            "gfb-sharded",
            "metricflex-binary",
            "mfb-streaming",
            "shd3",
            "",
            "dg",
            "dgg",
        ];
        for format in &cases {
            let m = make_manifest(format);
            assert!(!m.is_dgf(), "is_dgf() must return false for format '{}'", format);
        }
    }

    #[test]
    fn test_is_dgf_and_is_h3f_are_mutually_exclusive() {
        let dgf_formats = ["dgflex-sharded", "dgf"];
        let h3f_formats = ["h3flex-sharded", "h3f"];

        for dgf_fmt in &dgf_formats {
            let m = make_manifest(dgf_fmt);
            assert!(!m.is_h3f(), "is_h3f() must return false for DGF format '{}'", dgf_fmt);
        }
        for h3f_fmt in &h3f_formats {
            let m = make_manifest(h3f_fmt);
            assert!(!m.is_dgf(), "is_dgf() must return false for H3F format '{}'", h3f_fmt);
        }
    }

    fn streaming(live: &str) -> FlexManifest {
        serde_json::from_str(&format!(r#"{{"format": "mfb-streaming", "live": {}}}"#, live)).unwrap()
    }

    /// The contract: `live.epochInterval` is per epoch, `shardEpochs` epochs per
    /// file, `shardInterval` seconds per file.
    #[test]
    fn test_stream_timing_with_shard_interval() {
        let m = streaming(r#"{"epochInterval": 10, "shardEpochs": 6, "shardInterval": 60}"#);
        assert_eq!(m.effective_epoch_interval(), 10);
        assert_eq!(m.live_shard_epochs(), 6);
        assert_eq!(m.live_shard_interval(), 60);
    }

    /// Legacy rule: `shardEpochs > 1` without `shardInterval` means
    /// `epochInterval` was the file length.
    #[test]
    fn test_stream_timing_legacy_file_length() {
        let m = streaming(r#"{"epochInterval": 60, "shardEpochs": 6}"#);
        assert_eq!(m.effective_epoch_interval(), 10);
        assert_eq!(m.live_shard_epochs(), 6);
        assert_eq!(m.live_shard_interval(), 60);
    }

    /// No multi-epoch fields: exactly the old meaning (one epoch per file).
    #[test]
    fn test_stream_timing_default_single_epoch() {
        let m = streaming(r#"{"epochInterval": 60}"#);
        assert_eq!(m.effective_epoch_interval(), 60);
        assert_eq!(m.live_shard_epochs(), 1);
        assert_eq!(m.live_shard_interval(), 60);

        let one = streaming(r#"{"epochInterval": 60, "shardEpochs": 1}"#);
        assert_eq!(one.effective_epoch_interval(), 60);
        assert_eq!(one.live_shard_interval(), 60);
    }

    /// A top-level `epochInterval` (sharded manifests) still wins.
    #[test]
    fn test_top_level_epoch_interval_wins() {
        let mut m = streaming(r#"{"epochInterval": 60, "shardEpochs": 6}"#);
        m.epoch_interval = 30;
        assert_eq!(m.effective_epoch_interval(), 30);
        assert_eq!(make_manifest("h3f").effective_epoch_interval(), 0);
    }
}
