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

/// [`StateMachineData::dropped_databases`], shared with the replication
/// handlers.
#[derive(Debug, Clone, Default)]
pub struct DroppedDatabases(
    std::sync::Arc<std::sync::RwLock<std::collections::BTreeMap<String, u64>>>,
);

impl DroppedDatabases {
    pub fn replace(&self, all: &std::collections::BTreeMap<String, u64>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = all.clone();
    }

    pub fn record(&self, database: &str, index: u64) {
        let mut map = self.0.write().unwrap_or_else(|e| e.into_inner());
        map.insert(database.to_string(), index);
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
}
