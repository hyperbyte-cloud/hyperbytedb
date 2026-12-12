use std::sync::Arc;

use openraft::{LogId, StoredMembership};

use crate::domain::cluster::membership::ClusterMembership;
use crate::domain::cluster::types::MutationRequest;
use crate::domain::database::RetentionPolicy;
use crate::ports::metadata::MetadataPort;

/// Snapshot-serializable state machine data.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct StateMachineData {
    pub last_applied_log: Option<LogId<u64>>,
    pub last_membership: StoredMembership<u64, openraft::BasicNode>,
    pub cluster_membership: ClusterMembership,
    /// Per database, the log index of the last `DROP DATABASE` applied.
    #[serde(default)]
    pub dropped_databases: std::collections::BTreeMap<String, u64>,
    /// Per `measurement_key`, the log index of the last `DROP MEASUREMENT`
    /// applied.
    #[serde(default)]
    pub dropped_measurements: std::collections::BTreeMap<String, u64>,
}

/// Key of [`StateMachineData::dropped_measurements`].
#[must_use]
pub fn measurement_key(database: &str, rp: &str, measurement: &str) -> String {
    format!("{database}\0{rp}\0{measurement}")
}

/// Apply CREATE DATABASE locally (idempotent, honors WITH retention policy on peers).
pub async fn apply_create_database(
    metadata: &Arc<dyn MetadataPort>,
    name: &str,
    rp: Option<RetentionPolicy>,
) -> Result<(), crate::error::HyperbytedbError> {
    if let Some(rp) = rp {
        let stmt =
            crate::domain::database::create_database_statement_from_rp(name.to_string(), &rp);
        metadata.create_database_with(&stmt).await
    } else {
        metadata.create_database(name).await
    }
}

/// Apply a schema mutation to the local metadata store (metadata-only fallback).
pub async fn apply_schema_mutation(
    metadata: &Arc<dyn MetadataPort>,
    mutation: MutationRequest,
) -> Result<(), crate::error::HyperbytedbError> {
    crate::application::schema_mutation_apply::apply_schema_mutation(
        crate::application::schema_mutation_apply::SchemaMutationDeps {
            metadata,
            mv_service: None,
            points_sink: None,
            wal: None,
            shard_routing: None,
            runtime_settings: None,
        },
        mutation,
    )
    .await
}

/// [`StateMachineData::dropped_databases`] and
/// [`StateMachineData::dropped_measurements`], shared with the replication
/// handlers.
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
