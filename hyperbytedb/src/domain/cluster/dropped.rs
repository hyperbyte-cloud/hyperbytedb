//! Databases and measurements this node has applied a drop for, by Raft
//! log index: a write taken before the drop must not be stored after it.

/// Key of the dropped-measurements map.
#[must_use]
pub fn measurement_key(database: &str, rp: &str, measurement: &str) -> String {
    format!("{database}\0{rp}\0{measurement}")
}

/// The Raft state machine's dropped databases and measurements, shared with
/// the replication handlers.
#[derive(Debug, Clone, Default)]
pub struct DroppedDatabases(
    std::sync::Arc<std::sync::RwLock<std::collections::BTreeMap<String, u64>>>,
    std::sync::Arc<std::sync::RwLock<std::collections::BTreeMap<String, u64>>>,
);

impl DroppedDatabases {
    pub fn replace(&self, all: &std::collections::BTreeMap<String, u64>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = all.clone();
    }

    pub fn replace_measurements(&self, all: &std::collections::BTreeMap<String, u64>) {
        *self.1.write().unwrap_or_else(|e| e.into_inner()) = all.clone();
    }

    pub fn record(&self, database: &str, index: u64) {
        let mut map = self.0.write().unwrap_or_else(|e| e.into_inner());
        map.insert(database.to_string(), index);
    }

    pub fn record_measurement(&self, database: &str, rp: &str, measurement: &str, index: u64) {
        let mut map = self.1.write().unwrap_or_else(|e| e.into_inner());
        map.insert(measurement_key(database, rp, measurement), index);
    }

    /// Whether `measurement` was dropped after a write whose origin had
    /// applied `applied_index`. Same contract as [`Self::dropped_after`].
    #[must_use]
    pub fn measurement_dropped_after(
        &self,
        database: &str,
        rp: &str,
        measurement: &str,
        applied_index: u64,
    ) -> bool {
        if applied_index == 0 {
            return false;
        }
        let map = self.1.read().unwrap_or_else(|e| e.into_inner());
        map.get(&measurement_key(database, rp, measurement))
            .is_some_and(|&d| d > applied_index)
    }

    /// Whether any measurement drop is recorded (the apply worker skips its
    /// per-point check when none is).
    #[must_use]
    pub fn has_measurement_drops(&self) -> bool {
        !self.1.read().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// Whether `database` was dropped after a write whose origin had applied
    /// `applied_index`: the drop purged that write at its origin, so a replica
    /// that applied the drop first must not store it. False for 0 (unknown).
    #[must_use]
    pub fn dropped_after(&self, database: &str, applied_index: u64) -> bool {
        let map = self.0.read().unwrap_or_else(|e| e.into_inner());
        applied_index != 0 && map.get(database).is_some_and(|&d| d > applied_index)
    }
}

#[cfg(test)]
mod dropped_tests {
    use super::DroppedDatabases;

    #[test]
    fn only_writes_taken_before_a_drop_are_dropped() {
        let dropped = DroppedDatabases::default();
        dropped.record("db", 10);
        assert!(dropped.dropped_after("db", 9));
        assert!(!dropped.dropped_after("db", 10));
        assert!(!dropped.dropped_after("db", 11));
        assert!(!dropped.dropped_after("db", 0));
        assert!(!dropped.dropped_after("other", 9));
    }

    #[test]
    fn only_points_taken_before_a_measurement_drop_are_dropped() {
        let dropped = DroppedDatabases::default();
        assert!(!dropped.has_measurement_drops());
        dropped.record_measurement("db", "rp", "cpu", 10);
        assert!(dropped.has_measurement_drops());
        assert!(dropped.measurement_dropped_after("db", "rp", "cpu", 9));
        // Taken at or after the drop: stored.
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 10));
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 11));
        // Unknown origin index: stored.
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 0));
        // Other measurements, retention policies and databases are untouched.
        assert!(!dropped.measurement_dropped_after("db", "rp", "mem", 9));
        assert!(!dropped.measurement_dropped_after("db", "other", "cpu", 9));
        assert!(!dropped.measurement_dropped_after("other", "rp", "cpu", 9));
    }
}
