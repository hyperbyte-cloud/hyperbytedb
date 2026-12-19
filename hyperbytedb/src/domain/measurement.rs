use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::domain::rollup::{MeanRollupField, RollupCombine};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MeasurementMeta {
    pub name: String,
    pub field_types: HashMap<String, u8>,
    pub tag_keys: Vec<String>,
    /// Per-field merge semantics for MV / rollup destination measurements.
    #[serde(default)]
    pub field_rollups: HashMap<String, RollupCombine>,
    /// Logical fields exposed as `mean(x)` mapped to stored sum/count columns.
    #[serde(default)]
    pub mean_fields: HashMap<String, MeanRollupField>,
    /// True when this measurement is a materialized view destination.
    /// Raw writes to materialized destinations are rejected.
    #[serde(default)]
    pub materialized: bool,
    /// When materialized, the retention policy of the MV destination.
    /// Only writes whose RP matches this value are rejected; writes to
    /// other RPs (e.g. autogen) with the same measurement name are allowed.
    /// `None` (legacy entries) conservatively rejects all RPs.
    #[serde(default)]
    pub materialized_rp: Option<String>,
}

impl MeasurementMeta {
    /// Whether a raw write to this measurement in `rp` is refused: it is a
    /// materialized-view destination there, which only its view fills.
    /// `materialized_rp: None` (entries from before it was recorded) refuses
    /// every retention policy.
    #[must_use]
    pub fn refuses_raw_writes(&self, rp: &str) -> bool {
        self.materialized && self.materialized_rp.as_deref().is_none_or(|mr| mr == rp)
    }

    /// Add `other`'s field and tag keys, rollups and mean fields that this
    /// schema lacks. Where both have one, this schema's wins: a schema learned
    /// from a peer never changes a field's type here. Returns whether anything
    /// was added.
    pub fn merge_schema(&mut self, other: &MeasurementMeta) -> bool {
        let mut changed = false;
        for (k, v) in &other.field_types {
            if !self.field_types.contains_key(k) {
                self.field_types.insert(k.clone(), *v);
                changed = true;
            }
        }
        for k in &other.tag_keys {
            if !self.tag_keys.contains(k) {
                self.tag_keys.push(k.clone());
                changed = true;
            }
        }
        if changed {
            self.tag_keys.sort();
        }
        for (k, v) in &other.field_rollups {
            if !self.field_rollups.contains_key(k) {
                self.field_rollups.insert(k.clone(), *v);
                changed = true;
            }
        }
        for (k, v) in &other.mean_fields {
            if !self.mean_fields.contains_key(k) {
                self.mean_fields.insert(k.clone(), v.clone());
                changed = true;
            }
        }
        changed
    }

    pub fn field_types_as_tuples(&self) -> Vec<(String, u8)> {
        self.field_types
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_raw_writes_only_for_its_own_rp() {
        let plain = MeasurementMeta::default();
        assert!(!plain.refuses_raw_writes("autogen"));
        let dest = MeasurementMeta {
            materialized: true,
            materialized_rp: Some("rollup".into()),
            ..Default::default()
        };
        assert!(dest.refuses_raw_writes("rollup"));
        assert!(!dest.refuses_raw_writes("autogen"));
        let legacy = MeasurementMeta {
            materialized: true,
            materialized_rp: None,
            ..Default::default()
        };
        assert!(legacy.refuses_raw_writes("autogen"));
        assert!(legacy.refuses_raw_writes("rollup"));
    }
}

#[cfg(test)]
mod merge_tests {
    use super::*;

    /// A peer's schema adds the keys this one lacks and never changes a
    /// field's type here.
    #[test]
    fn merging_adds_missing_keys_and_keeps_local_types() {
        let mut local = MeasurementMeta {
            name: "cpu".into(),
            field_types: [("value".to_string(), 0u8)].into(),
            tag_keys: vec!["host".into()],
            ..Default::default()
        };
        let peer = MeasurementMeta {
            name: "cpu".into(),
            field_types: [("value".to_string(), 1u8), ("idle".to_string(), 1u8)].into(),
            tag_keys: vec!["region".into(), "host".into()],
            ..Default::default()
        };
        assert!(local.merge_schema(&peer));
        assert_eq!(local.field_types["value"], 0, "the local type stays");
        assert_eq!(local.field_types["idle"], 1);
        assert_eq!(
            local.tag_keys,
            vec!["host".to_string(), "region".to_string()]
        );
        assert!(!local.merge_schema(&peer), "nothing new the second time");
    }
}
