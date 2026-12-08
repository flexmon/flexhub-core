//! Checkpointing and TTL eviction for the pipeline-wide shared state maps
//! (`shared_slot_state`, `shared_direct_state`) behind `slot_window_state_update`,
//! `direct_state_update` and `state_enrich`.
//!
//! These maps hold per-key values (e.g. per terminal + bsid SINR, bits per symbol,
//! channel rate) that rows are enriched with long after the update arrived. Without a
//! checkpoint every restart empties them, so enriched fields are NULL until each key
//! reports again (CPENG-1261).

use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::engine::stages::direct_state_update::StateRecord;
use crate::engine::stages::slot_window_state_update::SlotState;

pub type SlotMap = Arc<DashMap<String, SlotState>>;
pub type DirectMap = Arc<DashMap<String, StateRecord>>;

/// Point-in-time copy of both shared maps, written as JSON next to the LAG state.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct SharedStateSnapshot {
    pub slot: Vec<(String, SlotState)>,
    pub direct: Vec<(String, StateRecord)>,
}

impl SharedStateSnapshot {
    pub fn capture(slot: &SlotMap, direct: &DirectMap) -> Self {
        Self {
            slot: slot.iter().map(|e| (e.key().clone(), e.value().clone())).collect(),
            direct: direct.iter().map(|e| (e.key().clone(), e.value().clone())).collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.slot.is_empty() && self.direct.is_empty()
    }

    /// Load the snapshot into the (empty, freshly built) maps. With `ttl_secs > 0`,
    /// entries already older than the TTL are skipped, measured against the newest
    /// `last_seen_secs` in the snapshot (the snapshot's own notion of "now").
    /// Returns `(slot entries restored, direct entries restored)`.
    pub fn restore_into(self, slot: &SlotMap, direct: &DirectMap, ttl_secs: u64) -> (usize, usize) {
        let newest = self.slot.iter().map(|(_, s)| s.last_seen_secs)
            .chain(self.direct.iter().map(|(_, r)| r.last_seen_secs))
            .max()
            .unwrap_or(0);
        let cutoff = if ttl_secs > 0 { newest - ttl_secs as i64 } else { i64::MIN };
        let mut n_slot = 0;
        for (k, s) in self.slot {
            if s.last_seen_secs >= cutoff {
                slot.insert(k, s);
                n_slot += 1;
            }
        }
        let mut n_direct = 0;
        for (k, r) in self.direct {
            if r.last_seen_secs >= cutoff {
                direct.insert(k, r);
                n_direct += 1;
            }
        }
        (n_slot, n_direct)
    }
}

/// Drop entries not updated since `cutoff_secs` (epoch seconds).
/// Returns `(slot entries evicted, direct entries evicted)`.
pub fn evict_shared_state(slot: &SlotMap, direct: &DirectMap, cutoff_secs: i64) -> (usize, usize) {
    let (slot_before, direct_before) = (slot.len(), direct.len());
    slot.retain(|_, s| s.last_seen_secs >= cutoff_secs);
    direct.retain(|_, r| r.last_seen_secs >= cutoff_secs);
    (slot_before - slot.len(), direct_before - direct.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::stages::direct_state_update::StateValue;
    use std::collections::HashMap;

    fn slot(secs: i64, v: f64) -> SlotState {
        SlotState { values: HashMap::from([("fl_bits_per_sym".to_string(), v)]), last_seen_secs: secs }
    }

    fn direct(secs: i64) -> StateRecord {
        StateRecord {
            fields: HashMap::from([
                ("home_channel_rate".to_string(), StateValue::Int64(160_000_000)),
                ("fl_mcast_bits_per_sym".to_string(), StateValue::Float64(1.5)),
                ("ghost_mac_fresh_bsid".to_string(), StateValue::String("12000f0000b4".to_string())),
            ]),
            last_seen_secs: secs,
        }
    }

    fn maps() -> (SlotMap, DirectMap) {
        (Arc::new(DashMap::new()), Arc::new(DashMap::new()))
    }

    #[test]
    fn snapshot_round_trips_through_json() {
        let (s, d) = maps();
        s.insert("mac1:bsid1".into(), slot(1_000, 2.25));
        d.insert("mac1:bsid1".into(), direct(1_000));
        let json = serde_json::to_vec(&SharedStateSnapshot::capture(&s, &d)).unwrap();

        let (s2, d2) = maps();
        let snap: SharedStateSnapshot = serde_json::from_slice(&json).unwrap();
        assert_eq!(snap.restore_into(&s2, &d2, 0), (1, 1));

        assert_eq!(s2.get("mac1:bsid1").unwrap().values["fl_bits_per_sym"], 2.25);
        let r = d2.get("mac1:bsid1").unwrap();
        assert_eq!(r.last_seen_secs, 1_000);
        assert!(matches!(r.fields["home_channel_rate"], StateValue::Int64(160_000_000)));
        assert!(matches!(r.fields["fl_mcast_bits_per_sym"], StateValue::Float64(v) if v == 1.5));
        assert!(matches!(&r.fields["ghost_mac_fresh_bsid"], StateValue::String(b) if b == "12000f0000b4"));
    }

    #[test]
    fn restore_skips_entries_older_than_ttl() {
        let (s, d) = maps();
        s.insert("fresh".into(), slot(10_000, 1.0));
        s.insert("old".into(), slot(10_000 - 3_601, 1.0));
        d.insert("fresh".into(), direct(9_000));
        d.insert("old".into(), direct(1_000));
        let snap = SharedStateSnapshot::capture(&s, &d);

        let (s2, d2) = maps();
        assert_eq!(snap.restore_into(&s2, &d2, 3_600), (1, 1));
        assert!(s2.contains_key("fresh") && !s2.contains_key("old"));
        assert!(d2.contains_key("fresh") && !d2.contains_key("old"));
    }

    #[test]
    fn ttl_zero_restores_everything() {
        let (s, d) = maps();
        s.insert("a".into(), slot(1, 1.0));
        d.insert("b".into(), direct(1_000_000));
        let (s2, d2) = maps();
        assert_eq!(SharedStateSnapshot::capture(&s, &d).restore_into(&s2, &d2, 0), (1, 1));
    }

    #[test]
    fn evict_drops_only_entries_before_cutoff() {
        let (s, d) = maps();
        s.insert("keep".into(), slot(500, 1.0));
        s.insert("drop".into(), slot(499, 1.0));
        d.insert("keep".into(), direct(500));
        d.insert("drop".into(), direct(10));
        assert_eq!(evict_shared_state(&s, &d, 500), (1, 1));
        assert!(s.contains_key("keep") && !s.contains_key("drop"));
        assert!(d.contains_key("keep") && !d.contains_key("drop"));
    }
}
