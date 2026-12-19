use std::collections::BTreeMap;

use async_trait::async_trait;

use crate::domain::database::{Database, RetentionPolicy};
use crate::error::HyperbytedbError;

pub use crate::domain::continuous_query::ContinuousQueryDef;
pub use crate::domain::materialized_view::MaterializedViewDef;
pub use crate::domain::measurement::MeasurementMeta;
pub use crate::domain::user::StoredUser;

/// Told when this node stores a measurement schema that changed: a field or
/// tag key, rollup or mean field it did not have. Sharded clusters use it to
/// share new keys with every node, since a node otherwise learns a field only
/// from rows that land on it.
pub trait SchemaChangeListener: Send + Sync {
    /// `registration_epoch` is [`MetadataPort::registration_epoch`] after
    /// the change: when it has risen, something was dropped.
    fn measurement_changed(
        &self,
        db: &str,
        rp: &str,
        meta: &MeasurementMeta,
        registration_epoch: u64,
    );
}

#[async_trait]
pub trait MetadataPort: Send + Sync {
    /// Rises whenever measurement or series registrations are removed, so
    /// that callers caching "already registered" know to forget it.
    fn registration_epoch(&self) -> u64;

    // Database operations
    async fn create_database(&self, name: &str) -> Result<(), HyperbytedbError>;
    async fn create_database_with(
        &self,
        stmt: &crate::timeseriesql::ast::CreateDatabaseStatement,
    ) -> Result<(), HyperbytedbError>;
    async fn alter_retention_policy(
        &self,
        db: &str,
        name: &str,
        change: &crate::timeseriesql::ast::RetentionPolicyChange,
    ) -> Result<(), HyperbytedbError>;
    async fn delete_series_matching(
        &self,
        db: &str,
        rp: &str,
        measurement: Option<&str>,
        predicate_sql: &str,
    ) -> Result<usize, HyperbytedbError>;

    /// Delete series metadata rows whose `series_id` lies in `[start, end)`.
    async fn delete_series_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<usize, HyperbytedbError> {
        let _ = (db, rp, measurement, start, end);
        Ok(0)
    }
    async fn drop_database(&self, name: &str) -> Result<(), HyperbytedbError>;

    async fn list_databases(&self) -> Result<Vec<Database>, HyperbytedbError>;
    async fn get_database(&self, name: &str) -> Result<Option<Database>, HyperbytedbError>;

    // Retention policies
    async fn create_retention_policy(
        &self,
        db: &str,
        rp: RetentionPolicy,
    ) -> Result<(), HyperbytedbError>;
    async fn get_default_rp(&self, db: &str) -> Result<String, HyperbytedbError>;

    // Measurement metadata
    async fn register_measurement(
        &self,
        db: &str,
        rp: &str,
        measurement: &MeasurementMeta,
    ) -> Result<(), HyperbytedbError>;
    async fn get_measurement(
        &self,
        db: &str,
        rp: &str,
        name: &str,
    ) -> Result<Option<MeasurementMeta>, HyperbytedbError>;
    async fn list_measurements(&self, db: &str) -> Result<Vec<String>, HyperbytedbError>;

    /// List measurement names in a specific retention policy.
    async fn list_measurements_for_rp(
        &self,
        db: &str,
        rp: &str,
    ) -> Result<Vec<String>, HyperbytedbError> {
        let all = self.list_measurements(db).await?;
        let mut result = Vec::new();
        for name in all {
            if self.get_measurement(db, rp, &name).await?.is_some() {
                result.push(name);
            }
        }
        Ok(result)
    }

    // Field type validation
    async fn check_field_types(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        fields: &[(String, u8)],
    ) -> Result<(), HyperbytedbError>;

    // Tag metadata
    async fn list_tag_keys(
        &self,
        db: &str,
        rp: &str,
        measurement: Option<&str>,
    ) -> Result<Vec<String>, HyperbytedbError>;
    async fn list_tag_values(
        &self,
        db: &str,
        rp: &str,
        tag_key: &str,
        measurement: Option<&str>,
    ) -> Result<Vec<String>, HyperbytedbError>;

    /// Distinct tag value count for `SHOW TAG VALUES` cardinality and DDL.
    /// Implementations should prefer an O(1) counter when available.
    async fn count_tag_values(
        &self,
        db: &str,
        rp: &str,
        tag_key: &str,
        measurement: Option<&str>,
    ) -> Result<usize, HyperbytedbError> {
        Ok(self
            .list_tag_values(db, rp, tag_key, measurement)
            .await?
            .len())
    }

    /// Whether `(tag_key, tag_value)` is already recorded for the measurement.
    async fn tag_value_is_known(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        tag_value: &str,
    ) -> Result<bool, HyperbytedbError> {
        Ok(self
            .list_tag_values(db, rp, tag_key, Some(measurement))
            .await?
            .iter()
            .any(|v| v == tag_value))
    }

    /// Populate in-memory tag value counters from durable metadata (startup).
    async fn warm_tag_value_counts(&self) -> Result<usize, HyperbytedbError> {
        let _ = self;
        Ok(0)
    }

    async fn store_tag_value(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        tag_value: &str,
    ) -> Result<(), HyperbytedbError>;

    /// Persist multiple distinct `(tag_key, tag_value)` pairs for `SHOW TAG VALUES` (single RocksDB write batch).
    async fn store_tag_values_batch(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        entries: &[(String, String)],
    ) -> Result<(), HyperbytedbError>;

    /// Add `tags`' keys to `measurement`'s tag keys (creating it, with no
    /// fields, when unknown) and record the tag values, in one batch.
    async fn backfill_tag_keys(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tags: Vec<(String, String)>,
    ) -> Result<(), HyperbytedbError> {
        use std::collections::{BTreeSet, HashMap, HashSet};
        let mut tag_keys: BTreeSet<String> = BTreeSet::new();
        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut tag_batch: Vec<(String, String)> = Vec::new();
        for (k, v) in tags {
            tag_keys.insert(k.clone());
            if seen.insert((k.clone(), v.clone())) {
                tag_batch.push((k, v));
            }
        }
        if tag_keys.is_empty() {
            return Ok(());
        }

        let mut meas_updates: Vec<MeasurementMeta> = Vec::new();
        if let Some(mut existing) = self.get_measurement(db, rp, measurement).await? {
            let before_len = existing.tag_keys.len();
            for k in &tag_keys {
                if !existing.tag_keys.contains(k) {
                    existing.tag_keys.push(k.clone());
                }
            }
            existing.tag_keys.sort();
            if existing.tag_keys.len() != before_len {
                meas_updates.push(existing);
            }
        } else {
            meas_updates.push(MeasurementMeta {
                name: measurement.to_string(),
                field_types: HashMap::new(),
                tag_keys: tag_keys.into_iter().collect(),
                ..Default::default()
            });
        }

        let tag_entries = vec![(measurement.to_string(), tag_batch)];
        self.register_metadata_batch(db, rp, &meas_updates, &tag_entries)
            .await
    }

    /// Batch-register multiple measurements and their tag values in a single write.
    /// Default falls back to individual calls; RocksDB overrides with a single WriteBatch.
    async fn register_metadata_batch(
        &self,
        db: &str,
        rp: &str,
        measurements: &[MeasurementMeta],
        tag_entries: &[(String, Vec<(String, String)>)],
    ) -> Result<(), HyperbytedbError> {
        for m in measurements {
            self.register_measurement(db, rp, m).await?;
        }
        for (meas, tags) in tag_entries {
            self.store_tag_values_batch(db, rp, meas, tags).await?;
        }
        Ok(())
    }

    // Series metadata (series_id -> tags dimension table).
    //
    // Registration is local-deterministic — every node computes the same
    // `series_id` hash from the tag set, so this is never routed through Raft.
    // The map mirrors the chDB `<db>_<rp>_<measurement>_series` table.

    /// Register newly-seen series for a `(db, rp, measurement)` table. Idempotent:
    /// already-known `series_id`s are skipped.
    async fn register_series_batch(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        series: &[(u64, BTreeMap<String, String>)],
    ) -> Result<(), HyperbytedbError> {
        let _ = (db, rp, measurement, series);
        Ok(())
    }

    /// All registered series for `(db, rp, measurement)` as `(series_id, tags)`.
    async fn list_series(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<(u64, BTreeMap<String, String>)>, HyperbytedbError> {
        let _ = (db, rp, measurement);
        Ok(Vec::new())
    }

    /// Just the `series_id`s for `(db, rp, measurement)`, without decoding tags.
    ///
    /// Used to warm the dedup caches at startup. At high cardinality the tag
    /// maps returned by [`Self::list_series`] dominate both time and transient
    /// memory (one `BTreeMap<String, String>` per series, deserialized from
    /// JSON only to be discarded), so the warm path must avoid them. The
    /// default derives from `list_series`; adapters should override with a
    /// key-only scan.
    async fn list_series_ids(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<u64>, HyperbytedbError> {
        Ok(self
            .list_series(db, rp, measurement)
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect())
    }

    /// Count series whose `series_id` lies in `[start, end)`.
    ///
    /// Default implementation scans all IDs; RocksDB overrides with a bounded scan.
    async fn count_series_ids_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<u64, HyperbytedbError> {
        if start == 0 && end == u64::MAX {
            return Ok(self.list_series_ids(db, rp, measurement).await?.len() as u64);
        }
        Ok(self
            .list_series_ids(db, rp, measurement)
            .await?
            .into_iter()
            .filter(|id| *id >= start && *id < end)
            .count() as u64)
    }

    /// Median `series_id` in `[start, end)` from the local metadata catalog scan.
    ///
    /// Returns `None` when the range is empty; default scans all IDs.
    async fn median_series_id_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<Option<u64>, HyperbytedbError> {
        let mut ids = self.list_series_ids(db, rp, measurement).await?;
        ids.retain(|id| *id >= start && *id < end);
        if ids.is_empty() {
            return Ok(None);
        }
        ids.sort_unstable();
        Ok(Some(ids[ids.len() / 2]))
    }

    /// Resolve a single `series_id` to its tag set.
    async fn get_series(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        series_id: u64,
    ) -> Result<Option<BTreeMap<String, String>>, HyperbytedbError> {
        Ok(self
            .list_series(db, rp, measurement)
            .await?
            .into_iter()
            .find(|(id, _)| *id == series_id)
            .map(|(_, tags)| tags))
    }

    /// Populate the in-memory series dedup set from durable metadata (startup).
    async fn warm_series(&self) -> Result<usize, HyperbytedbError> {
        let _ = self;
        Ok(0)
    }

    async fn list_retention_policies(
        &self,
        db: &str,
    ) -> Result<Vec<RetentionPolicy>, HyperbytedbError>;

    async fn drop_retention_policy(&self, db: &str, name: &str) -> Result<(), HyperbytedbError>;

    // User management
    async fn create_user(
        &self,
        username: &str,
        password_hash: &str,
        admin: bool,
    ) -> Result<(), HyperbytedbError>;
    /// Write `user` whole, privileges included. `create_user` writes a new
    /// user with none, so updating an existing one through it wiped its
    /// grants.
    async fn put_user(
        &self,
        username: &str,
        user: &crate::domain::user::StoredUser,
    ) -> Result<(), HyperbytedbError>;
    async fn drop_user(&self, username: &str) -> Result<(), HyperbytedbError>;
    /// A dropped user must not come back from a peer's metadata snapshot.
    /// `create_user` clears it, so a later CREATE USER is a new user.
    async fn note_user_dropped(&self, username: &str) -> Result<(), HyperbytedbError>;
    async fn user_was_dropped(&self, username: &str) -> Result<bool, HyperbytedbError>;
    async fn clear_user_dropped(&self, username: &str) -> Result<(), HyperbytedbError>;
    async fn get_user(&self, username: &str) -> Result<Option<StoredUser>, HyperbytedbError>;
    async fn list_users(&self) -> Result<Vec<String>, HyperbytedbError>;

    async fn grant_privilege(
        &self,
        username: &str,
        database: &str,
        privilege: crate::domain::user::DatabasePrivilege,
    ) -> Result<(), HyperbytedbError>;
    async fn revoke_privilege(
        &self,
        username: &str,
        database: &str,
    ) -> Result<(), HyperbytedbError>;

    // Measurement deletion
    async fn delete_measurement(
        &self,
        db: &str,
        rp: &str,
        name: &str,
    ) -> Result<(), HyperbytedbError>;

    // Tombstone management (for DELETE statements)
    async fn store_tombstone(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        predicate_sql: &str,
    ) -> Result<String, HyperbytedbError>;
    /// Store a tombstone under the id it already has on a peer. Importing the
    /// same tombstone again overwrites it instead of adding a copy.
    async fn import_tombstone(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        id: &str,
        predicate_sql: &str,
    ) -> Result<(), HyperbytedbError>;
    async fn list_tombstones(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<(String, String)>, HyperbytedbError>;
    async fn remove_tombstone(&self, db: &str, tombstone_id: &str) -> Result<(), HyperbytedbError>;

    // Continuous query management
    /// A runtime setting override (`SET name = value`), if one is stored.
    async fn get_setting(
        &self,
        name: &str,
    ) -> Result<Option<crate::domain::setting::SettingValue>, HyperbytedbError>;

    /// Store (`Some`) or remove (`None`) a runtime setting override.
    async fn set_setting(
        &self,
        name: &str,
        value: Option<crate::domain::setting::SettingValue>,
    ) -> Result<(), HyperbytedbError>;

    async fn store_continuous_query(
        &self,
        db: &str,
        name: &str,
        definition: &ContinuousQueryDef,
    ) -> Result<(), HyperbytedbError>;
    async fn get_continuous_query(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<ContinuousQueryDef>, HyperbytedbError>;
    async fn list_continuous_queries(
        &self,
        db: &str,
    ) -> Result<Vec<ContinuousQueryDef>, HyperbytedbError>;
    async fn list_all_continuous_queries(
        &self,
    ) -> Result<Vec<ContinuousQueryDef>, HyperbytedbError>;
    async fn drop_continuous_query(&self, db: &str, name: &str) -> Result<(), HyperbytedbError>;

    // Materialized view management
    async fn store_materialized_view(
        &self,
        db: &str,
        name: &str,
        definition: &MaterializedViewDef,
    ) -> Result<(), HyperbytedbError>;
    async fn get_materialized_view(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<MaterializedViewDef>, HyperbytedbError>;
    async fn list_materialized_views(
        &self,
        db: &str,
    ) -> Result<Vec<MaterializedViewDef>, HyperbytedbError>;
    async fn list_all_materialized_views(
        &self,
    ) -> Result<Vec<MaterializedViewDef>, HyperbytedbError>;
    async fn drop_materialized_view(&self, db: &str, name: &str) -> Result<(), HyperbytedbError>;
}
