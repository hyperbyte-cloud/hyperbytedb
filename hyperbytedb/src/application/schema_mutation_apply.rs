//! Apply cluster schema mutations with full local side effects (metadata + chDB DDL).
//!
//! Used by Raft state-machine apply, `/internal/replicate-mutation`, and startup
//! metadata sync so every node converges the same way — separate from async
//! point (WAL) replication.

use std::sync::Arc;

use crate::application::materialized_view_service::MaterializedViewService;
use crate::domain::cluster::types::MutationRequest;
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::wal::WalPort;

/// The shard-map op that must accompany a schema drop, if any.
///
/// Dropping a database, retention policy or measurement must also drop its
/// shard spaces. Without Raft the query service proposes that separately; with
/// Raft the drop arrives here as a `SchemaMutation` and nothing else did it, so
/// on a real cluster the space outlived its data. The scheduler then kept
/// moving regions whose data was gone -- every transfer failed with
/// "measurement not found", every tick, on every node (seen on n3) -- and the
/// next run of the same database started from the old region count.
#[must_use]
pub fn drop_space_for(
    mutation: &MutationRequest,
) -> Option<crate::domain::sharding::ops::ShardMapOp> {
    use crate::domain::sharding::ops::ShardMapOp;
    match mutation {
        MutationRequest::DropDatabase(db) => Some(ShardMapOp::DropSpace {
            db: db.clone(),
            rp: None,
            measurement: None,
        }),
        MutationRequest::DropRetentionPolicy { db, name } => Some(ShardMapOp::DropSpace {
            db: db.clone(),
            rp: Some(name.clone()),
            measurement: None,
        }),
        MutationRequest::DropMeasurement { database, rp, name } => Some(ShardMapOp::DropSpace {
            db: database.clone(),
            rp: Some(rp.clone()),
            measurement: Some(name.clone()),
        }),
        _ => None,
    }
}

/// Dependencies required to apply schema mutations with full local side effects.
/// Apply CREATE DATABASE locally (idempotent, honors WITH retention policy on peers).
pub async fn apply_create_database(
    metadata: &Arc<dyn MetadataPort>,
    name: &str,
    rp: Option<crate::domain::database::RetentionPolicy>,
) -> Result<(), crate::error::HyperbytedbError> {
    if let Some(rp) = rp {
        let stmt =
            crate::domain::database::create_database_statement_from_rp(name.to_string(), &rp);
        metadata.create_database_with(&stmt).await
    } else {
        metadata.create_database(name).await
    }
}

pub struct SchemaMutationDeps<'a> {
    pub metadata: &'a Arc<dyn MetadataPort>,
    pub mv_service: Option<&'a MaterializedViewService>,
    pub points_sink: Option<&'a Arc<dyn PointsSinkPort>>,
    pub wal: Option<&'a Arc<dyn WalPort>>,
    /// This node's runtime settings, so a replicated `SET` applies at once.
    pub runtime_settings: Option<&'a crate::application::runtime_settings::RuntimeSettings>,
}

/// Apply a schema mutation locally, including chDB DDL where required.
pub async fn apply_schema_mutation(
    deps: SchemaMutationDeps<'_>,
    mutation: MutationRequest,
) -> Result<(), HyperbytedbError> {
    let op = schema_mutation_op_label(&mutation);
    let result = apply_schema_mutation_inner(deps, mutation).await;
    if result.is_ok() {
        metrics::counter!(
            "hyperbytedb_schema_mutations_applied_total",
            "op" => op,
        )
        .increment(1);
    }
    result
}

pub fn schema_mutation_op_label(mutation: &MutationRequest) -> &'static str {
    match mutation {
        MutationRequest::CreateDatabase { .. } => "create_database",
        MutationRequest::DropDatabase(_) => "drop_database",
        MutationRequest::CreateRetentionPolicy { .. } => "create_retention_policy",
        MutationRequest::DropRetentionPolicy { .. } => "drop_retention_policy",
        MutationRequest::CreateUser { .. } => "create_user",
        MutationRequest::DropUser(_) => "drop_user",
        MutationRequest::SetPassword { .. } => "set_password",
        MutationRequest::Delete { .. } => "delete",
        MutationRequest::CreateContinuousQuery { .. } => "create_continuous_query",
        MutationRequest::DropContinuousQuery { .. } => "drop_continuous_query",
        MutationRequest::CreateMaterializedView { .. } => "create_materialized_view",
        MutationRequest::DropMaterializedView { .. } => "drop_materialized_view",
        MutationRequest::AlterRetentionPolicy { .. } => "alter_retention_policy",
        MutationRequest::DropSeries { .. } => "drop_series",
        MutationRequest::DropMeasurement { .. } => "drop_measurement",
        MutationRequest::Grant { .. } => "grant",
        MutationRequest::Revoke { .. } => "revoke",
        MutationRequest::SetSetting { .. } => "set_setting",
    }
}

/// Apply a replicated `DELETE` / `DROP SERIES` predicate to this node's rows
/// ([`crate::application::predicate_sql::delete_rows`]).
///
/// A coordinator older than this node sends the condition with tag names
/// (it stored tombstones), which the fact table does not have; that one is
/// stored as a tombstone, as the coordinator did.
async fn delete_replicated_rows(
    metadata: &Arc<dyn MetadataPort>,
    sink: Option<&Arc<dyn PointsSinkPort>>,
    wal: Option<&Arc<dyn WalPort>>,
    db: &str,
    rp: &str,
    measurement: &str,
    predicate: &str,
) -> Result<(), HyperbytedbError> {
    if predicate.is_empty() {
        return Ok(());
    }
    if let Some(sink) = sink {
        match crate::application::predicate_sql::delete_rows(
            wal.map(|w| w.as_ref()),
            sink.as_ref(),
            db,
            rp,
            measurement,
            predicate,
        )
        .await
        {
            Err(e) if is_unknown_column(&e.to_string()) => {
                tracing::warn!(
                    db,
                    measurement,
                    error = %e,
                    "replicated delete names columns the table lacks; storing it as a tombstone"
                );
            }
            other => return other,
        }
    }
    metadata
        .store_tombstone(db, rp, measurement, predicate)
        .await
        .map(|_| ())
}

/// Apply a replicated `DROP SERIES` with no `FROM`: delete, from every
/// measurement of `rp`, the rows of the series `tag_condition` selects.
/// `tag_condition` is the condition over tag columns that the coordinator
/// sends; a measurement without one of its tags has no matching series and
/// is skipped.
async fn delete_series_rows_everywhere(
    metadata: &dyn MetadataPort,
    sink: &dyn PointsSinkPort,
    wal: Option<&Arc<dyn WalPort>>,
    db: &str,
    rp: &str,
    tag_condition: &str,
) -> Result<(), HyperbytedbError> {
    // The first delete waits for the WAL to flush; that covers every
    // measurement, so the rest do not wait again inside the Raft apply.
    let wal = wal.map(|w| w.as_ref());
    let mut waited = false;
    // One that fails must not leave the others' rows: it is reported at the end.
    let mut failed = None;
    for meas in metadata.list_measurements(db).await? {
        let series = crate::domain::chdb_naming::quoted_series_table_name(db, rp, &meas);
        let predicate = format!(
            "`series_id` IN (SELECT `series_id` FROM {} WHERE {tag_condition})",
            series.as_str()
        );
        let result = if waited {
            crate::application::predicate_sql::delete_flushed_rows(
                wal, sink, db, rp, &meas, &predicate,
            )
            .await
        } else {
            crate::application::predicate_sql::delete_rows(wal, sink, db, rp, &meas, &predicate)
                .await
        };
        waited = true;
        match result {
            Err(e) if is_unknown_column(&e.to_string()) => {}
            Err(e) => {
                failed.get_or_insert(e);
            }
            Ok(()) => {}
        }
    }
    failed.map_or(Ok(()), Err)
}

/// A chDB error for a column the table does not have.
pub(crate) fn is_unknown_column(msg: &str) -> bool {
    msg.contains("UNKNOWN_IDENTIFIER")
        || msg.contains("Unknown identifier")
        || msg.contains("Missing columns")
        || msg.contains("Code: 47.")
}

async fn apply_schema_mutation_inner(
    deps: SchemaMutationDeps<'_>,
    mutation: MutationRequest,
) -> Result<(), HyperbytedbError> {
    let SchemaMutationDeps {
        metadata,
        mv_service,
        points_sink,
        wal,
        runtime_settings,
    } = deps;
    match mutation {
        MutationRequest::CreateDatabase { name, rp } => {
            apply_create_database(metadata, &name, rp).await
        }
        MutationRequest::DropDatabase(name) => {
            let sink = points_sink.or_else(|| mv_service.map(|mv| mv.points_sink()));
            crate::application::database_drop::drop_database(metadata, mv_service, sink, wal, &name)
                .await
        }
        MutationRequest::CreateRetentionPolicy { db, rp } => {
            metadata.create_retention_policy(&db, rp).await
        }
        MutationRequest::DropRetentionPolicy { db, name } => {
            metadata.drop_retention_policy(&db, &name).await
        }
        MutationRequest::CreateUser {
            username,
            password_hash,
            admin,
        } => create_user(metadata.as_ref(), &username, &password_hash, admin).await,
        MutationRequest::DropUser(username) => metadata.drop_user(&username).await,
        MutationRequest::SetPassword {
            username,
            password_hash,
        } => set_password(metadata.as_ref(), &username, &password_hash).await,
        MutationRequest::Delete {
            database,
            rp,
            measurement,
            predicate_sql,
            condition: _,
        } => {
            let sink = points_sink.or_else(|| mv_service.map(|mv| mv.points_sink()));
            // Only this node's rows, also with sharding: every node applies
            // the entry, and one that is behind (a joiner replaying the log)
            // would otherwise delete again on the others, after later writes.
            delete_replicated_rows(
                metadata,
                sink,
                wal,
                &database,
                &rp,
                &measurement,
                &predicate_sql,
            )
            .await?;
            metadata
                .delete_series_matching(&database, &rp, Some(&measurement), &predicate_sql)
                .await?;
            Ok(())
        }
        MutationRequest::CreateContinuousQuery {
            database,
            name,
            definition,
        } => {
            metadata
                .store_continuous_query(&database, &name, &definition)
                .await
        }
        MutationRequest::DropContinuousQuery { database, name } => {
            metadata.drop_continuous_query(&database, &name).await
        }
        MutationRequest::CreateMaterializedView {
            database,
            name,
            definition,
            source_meta,
        } => {
            if let Some(mv) = mv_service {
                mv.apply_replicated_definition(&definition, source_meta.as_deref())
                    .await
            } else {
                metadata
                    .store_materialized_view(&database, &name, &definition)
                    .await
            }
        }
        MutationRequest::DropMaterializedView { database, name } => {
            if let Some(mv) = mv_service {
                mv.apply_replicated_drop(&database, &name).await
            } else {
                metadata.drop_materialized_view(&database, &name).await
            }
        }
        MutationRequest::AlterRetentionPolicy { db, name, change } => {
            metadata.alter_retention_policy(&db, &name, &change).await
        }
        MutationRequest::DropSeries {
            database,
            rp,
            measurement,
            predicate_sql,
            condition: _,
        } => {
            let sink = points_sink.or_else(|| mv_service.map(|mv| mv.points_sink()));
            if let Some(meas) = measurement.as_deref() {
                delete_replicated_rows(metadata, sink, wal, &database, &rp, meas, &predicate_sql)
                    .await?;
            } else if let Some(sink) = sink.filter(|_| !predicate_sql.is_empty()) {
                delete_series_rows_everywhere(
                    metadata.as_ref(),
                    sink.as_ref(),
                    wal,
                    &database,
                    &rp,
                    &predicate_sql,
                )
                .await?;
            }
            metadata
                .delete_series_matching(&database, &rp, measurement.as_deref(), &predicate_sql)
                .await?;
            Ok(())
        }
        MutationRequest::DropMeasurement { database, rp, name } => {
            // With Raft this apply is all that runs for the statement, so the
            // views over the measurement have to be dropped here.
            if let Some(mv) = mv_service
                && let Err(e) = mv.drop_for_source_measurement(&database, &name).await
            {
                tracing::warn!(
                    db = %database,
                    measurement = %name,
                    error = %e,
                    "failed to cascade-drop materialized views for source measurement"
                );
            }
            metadata.delete_measurement(&database, &rp, &name).await?;
            // The coordinator drops the rows it holds; a replica must too.
            if let Some(wal) = wal {
                wal.purge_measurement(&database, &rp, &name).await?;
            }
            if let Some(sink) = points_sink
                && let Err(e) = sink.drop_measurement(&database, &rp, &name).await
            {
                tracing::warn!(
                    db = %database,
                    measurement = %name,
                    error = %e,
                    "failed to drop chDB native table for replicated DROP MEASUREMENT"
                );
            }
            Ok(())
        }
        MutationRequest::Grant {
            username,
            database,
            privilege,
        } => {
            if let Some(db) = &database {
                metadata.grant_privilege(&username, db, privilege).await?;
            } else {
                set_admin(metadata.as_ref(), &username, true).await?;
            }
            Ok(())
        }
        MutationRequest::SetSetting { name, value } => {
            crate::application::runtime_settings::apply_or_store(
                runtime_settings,
                metadata.as_ref(),
                &name,
                value,
            )
            .await
        }
        MutationRequest::Revoke {
            username,
            database,
            privilege,
        } => {
            if let Some(db) = &database {
                revoke_privilege(metadata.as_ref(), &username, db, privilege).await?;
            } else {
                set_admin(metadata.as_ref(), &username, false).await?;
            }
            Ok(())
        }
    }
}

/// `CREATE USER`. On an existing user (a re-run, or a replayed entry) the
/// password and admin flag are set and its grants kept.
pub async fn create_user(
    metadata: &dyn crate::ports::metadata::MetadataPort,
    username: &str,
    password_hash: &str,
    admin: bool,
) -> Result<(), HyperbytedbError> {
    metadata.clear_user_dropped(username).await?;
    match metadata.get_user(username).await? {
        Some(mut user) => {
            user.password_hash = password_hash.to_string();
            user.admin = admin;
            metadata.put_user(username, &user).await
        }
        None => metadata.create_user(username, password_hash, admin).await,
    }
}

/// `SET PASSWORD`: a new hash, privileges and admin flag kept. A user that
/// doesn't exist is created (a replayed entry may arrive first).
pub async fn set_password(
    metadata: &dyn crate::ports::metadata::MetadataPort,
    username: &str,
    password_hash: &str,
) -> Result<(), HyperbytedbError> {
    match metadata.get_user(username).await? {
        Some(mut user) => {
            user.password_hash = password_hash.to_string();
            metadata.put_user(username, &user).await
        }
        None => metadata.create_user(username, password_hash, false).await,
    }
}

/// `GRANT` / `REVOKE ALL PRIVILEGES` without `ON`: the admin flag only,
/// per-database grants kept. No-op for a user that doesn't exist.
pub async fn set_admin(
    metadata: &dyn crate::ports::metadata::MetadataPort,
    username: &str,
    admin: bool,
) -> Result<(), HyperbytedbError> {
    if let Some(mut user) = metadata.get_user(username).await? {
        user.admin = admin;
        metadata.put_user(username, &user).await?;
    }
    Ok(())
}

/// `REVOKE <privilege> ON <db>`: clear just that privilege, so revoking
/// READ from a user with ALL leaves WRITE.
pub async fn revoke_privilege(
    metadata: &dyn crate::ports::metadata::MetadataPort,
    username: &str,
    db: &str,
    revoked: crate::domain::user::DatabasePrivilege,
) -> Result<(), HyperbytedbError> {
    let held = metadata
        .get_user(username)
        .await?
        .and_then(|u| u.privileges.get(db).copied());
    match held.and_then(|p| p.without(revoked)) {
        Some(left) => metadata.grant_privilege(username, db, left).await,
        None => metadata.revoke_privilege(username, db).await,
    }
}

#[cfg(test)]
mod unknown_column_tests {
    use super::is_unknown_column;

    /// Only code 47 is a missing column; 470-479 are other failures and a
    /// replica must report them, not store the delete as a tombstone.
    #[test]
    fn only_code_47_is_an_unknown_column() {
        assert!(is_unknown_column(
            "Code: 47. DB::Exception: Unknown expression identifier `host`. (UNKNOWN_IDENTIFIER)"
        ));
        assert!(!is_unknown_column(
            "Code: 473. DB::Exception: Possible deadlock avoided. (DEADLOCK_AVOIDED)"
        ));
    }
}

#[cfg(test)]
mod drop_space_tests {
    use super::drop_space_for;
    use crate::domain::cluster::types::MutationRequest;
    use crate::domain::sharding::ops::ShardMapOp;

    #[test]
    fn each_schema_drop_carries_its_space_drop() {
        assert_eq!(
            drop_space_for(&MutationRequest::DropDatabase("linearity".into())),
            Some(ShardMapOp::DropSpace {
                db: "linearity".into(),
                rp: None,
                measurement: None,
            })
        );
        assert_eq!(
            drop_space_for(&MutationRequest::DropRetentionPolicy {
                db: "d".into(),
                name: "r".into(),
            }),
            Some(ShardMapOp::DropSpace {
                db: "d".into(),
                rp: Some("r".into()),
                measurement: None,
            })
        );
        assert_eq!(
            drop_space_for(&MutationRequest::DropMeasurement {
                database: "d".into(),
                rp: "r".into(),
                name: "cpu".into(),
            }),
            Some(ShardMapOp::DropSpace {
                db: "d".into(),
                rp: Some("r".into()),
                measurement: Some("cpu".into()),
            })
        );
        assert_eq!(drop_space_for(&MutationRequest::DropUser("u".into())), None);
    }
}

#[cfg(test)]
mod drop_measurement_tests {
    use std::sync::Arc;

    use async_trait::async_trait;

    use super::{SchemaMutationDeps, apply_schema_mutation};
    use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
    use crate::application::materialized_view_service::MaterializedViewService;
    use crate::domain::cluster::types::MutationRequest;
    use crate::domain::materialized_view::MaterializedViewDef;
    use crate::domain::point::Point;
    use crate::error::HyperbytedbError;
    use crate::ports::metadata::MetadataPort;
    use crate::ports::points_sink::{PointsSinkPort, WriteAck};
    use crate::ports::query::{ArrowBatchStream, QueryPort, empty_arrow_stream};

    struct NoChdb;

    #[async_trait]
    impl PointsSinkPort for NoChdb {
        async fn write_points(
            &self,
            _db: &str,
            _rp: &str,
            _measurement: &str,
            _origins: &[u64],
            _ingest_seq_base: u64,
            points: &[Point],
        ) -> Result<WriteAck, HyperbytedbError> {
            Ok(WriteAck {
                min_time: 0,
                max_time: 0,
                row_count: points.len(),
            })
        }
    }

    #[async_trait]
    impl QueryPort for NoChdb {
        async fn execute_sql(&self, _sql: &str) -> Result<String, HyperbytedbError> {
            Ok(String::new())
        }

        async fn execute_sql_arrow(
            &self,
            _sql: &str,
        ) -> Result<ArrowBatchStream, HyperbytedbError> {
            Ok(empty_arrow_stream())
        }
    }

    fn view(name: &str, source: &str) -> MaterializedViewDef {
        MaterializedViewDef {
            name: name.into(),
            database: "d".into(),
            query_text: String::new(),
            source_db: "d".into(),
            source_rp: "autogen".into(),
            source_measurement: source.into(),
            dest_db: "d".into(),
            dest_rp: "autogen".into(),
            dest_measurement: format!("{name}_out"),
            ch_fact_mv_name: format!("{name}_fact"),
            ch_series_mv_name: format!("{name}_series"),
            created_at: String::new(),
            backfill_on_create: false,
        }
    }

    #[tokio::test]
    async fn a_replicated_drop_measurement_drops_the_views_over_it() {
        let dir = tempfile::tempdir().unwrap();
        let metadata: Arc<dyn MetadataPort> = Arc::new(RocksDbMetadata::open(dir.path()).unwrap());
        metadata.create_database("d").await.unwrap();
        for def in [view("over_cpu", "cpu"), view("over_mem", "mem")] {
            metadata
                .store_materialized_view("d", &def.name, &def)
                .await
                .unwrap();
        }
        let mv = MaterializedViewService::new(metadata.clone(), Arc::new(NoChdb), Arc::new(NoChdb));

        apply_schema_mutation(
            SchemaMutationDeps {
                metadata: &metadata,
                mv_service: Some(&mv),
                points_sink: None,
                wal: None,
                runtime_settings: None,
            },
            MutationRequest::DropMeasurement {
                database: "d".into(),
                rp: "autogen".into(),
                name: "cpu".into(),
            },
        )
        .await
        .unwrap();

        let left: Vec<String> = metadata
            .list_materialized_views("d")
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.name)
            .collect();
        assert_eq!(left, vec!["over_mem".to_string()]);
    }
}

#[cfg(test)]
mod drop_series_tests {
    use std::sync::Mutex;

    use super::*;
    use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
    use crate::domain::measurement::MeasurementMeta;
    use crate::domain::point::Point;
    use crate::ports::points_sink::WriteAck;

    /// Fails the delete on `bad`; records the others.
    #[derive(Default)]
    struct FailsOnBad(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl PointsSinkPort for FailsOnBad {
        async fn write_points(
            &self,
            _db: &str,
            _rp: &str,
            _measurement: &str,
            _origins: &[u64],
            _ingest_seq_base: u64,
            _points: &[Point],
        ) -> Result<WriteAck, HyperbytedbError> {
            Err(HyperbytedbError::Internal("not used".into()))
        }

        fn deletes_rows(&self) -> bool {
            true
        }

        async fn delete_rows(
            &self,
            _db: &str,
            _rp: &str,
            measurement: &str,
            _predicate: &str,
        ) -> Result<(), HyperbytedbError> {
            if measurement == "bad" {
                return Err(HyperbytedbError::Internal("delete failed".into()));
            }
            self.0.lock().unwrap().push(measurement.to_string());
            Ok(())
        }
    }

    /// `DROP SERIES` without `FROM` covers every measurement: one that fails
    /// is reported, and must not leave the others' rows.
    #[tokio::test]
    async fn a_failed_measurement_does_not_stop_the_others() {
        let dir = tempfile::tempdir().unwrap();
        let metadata = RocksDbMetadata::open(dir.path()).unwrap();
        metadata.create_database("db").await.unwrap();
        for name in ["bad", "cpu", "mem"] {
            let meta = MeasurementMeta {
                name: name.into(),
                tag_keys: vec!["host".into()],
                ..Default::default()
            };
            metadata
                .register_measurement("db", "autogen", &meta)
                .await
                .unwrap();
        }
        let sink = FailsOnBad::default();
        let result =
            delete_series_rows_everywhere(&metadata, &sink, None, "db", "autogen", "`host` = 'a'")
                .await;
        assert!(result.unwrap_err().to_string().contains("delete failed"));
        let mut deleted = sink.0.lock().unwrap().clone();
        deleted.sort();
        assert_eq!(deleted, ["cpu", "mem"]);
    }
}
