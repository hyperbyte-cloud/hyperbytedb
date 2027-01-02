use metrics::counter;
use std::sync::Arc;
use tokio::sync::watch;

use crate::domain::chdb_naming::quoted_table_name;
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::ports::query::QueryPort;

/// Deletes rows past their retention policy from this node's own store.
///
/// Every node runs it, on every table it holds: each node keeps its own
/// copy of the rows (a replica, or a sharded region it holds), and nothing
/// replicates a retention delete. It once ran only on the Raft leader, and
/// with sharding only for regions the node was primary of, so followers and
/// replicas kept expired rows forever (hyperbytedb-sim#1322). The cutoff is
/// a time, so nodes trimming independently converge.
pub struct RetentionService {
    metadata: Arc<dyn MetadataPort>,
    query: Arc<dyn QueryPort>,
    node_id: u64,
}

impl RetentionService {
    pub fn new(metadata: Arc<dyn MetadataPort>, query: Arc<dyn QueryPort>, node_id: u64) -> Self {
        Self {
            metadata,
            query,
            node_id,
        }
    }

    pub async fn run(&self, interval: std::time::Duration, mut shutdown_rx: watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        tracing::info!(
            interval = ?interval,
            node_id = self.node_id,
            "retention service started"
        );
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    tracing::debug!("retention enforcement tick");
                    match self.enforce().await {
                        Ok(()) => {
                            counter!("hyperbytedb_retention_runs_total").increment(1);
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "retention enforcement error");
                        }
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        tracing::info!("retention service received shutdown");
                        break;
                    }
                }
            }
        }
    }

    async fn enforce(&self) -> Result<(), HyperbytedbError> {
        let now_nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let databases = self.metadata.list_databases().await?;

        for db in &databases {
            let rps = match self.metadata.list_retention_policies(&db.name).await {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!(db = %db.name, error = %e, "retention: failed to list retention policies, skipping database");
                    continue;
                }
            };

            for rp in &rps {
                let duration = match rp.duration {
                    Some(d) if !d.is_zero() => d,
                    Some(_) => {
                        tracing::debug!(
                            db = %db.name,
                            rp = %rp.name,
                            "retention: duration is zero (infinite), skipping"
                        );
                        continue;
                    }
                    None => continue,
                };

                tracing::debug!(
                    db = %db.name,
                    rp = %rp.name,
                    duration_secs = duration.as_secs(),
                    "retention: enforcing finite retention policy"
                );

                let cutoff_nanos = now_nanos - (duration.as_nanos() as i64);

                let measurements = match self
                    .metadata
                    .list_measurements_for_rp(&db.name, &rp.name)
                    .await
                {
                    Ok(m) => m,
                    Err(e) => {
                        tracing::error!(
                            db = %db.name,
                            rp = %rp.name,
                            error = %e,
                            "retention: failed to list measurements for retention policy, skipping"
                        );
                        continue;
                    }
                };

                for meas in &measurements {
                    let fact_table = quoted_table_name(&db.name, &rp.name, meas);
                    // A series whose newest row is past retention has no rows
                    // left: its latest row goes too.
                    let latest_table = crate::domain::chdb_naming::unquoted_latest_table_name(
                        &db.name, &rp.name, meas,
                    )
                    .quoted();
                    // The series table has no `time` column, and keeps its series.
                    for table in [fact_table, latest_table] {
                        // The cutoff must be a time. Compared with a bare
                        // number of nanoseconds every row was older, and
                        // retention deleted the whole table.
                        let sql = format!(
                            "ALTER TABLE {table} DELETE WHERE time < fromUnixTimestamp64Nano(toInt64({cutoff_nanos}), 'UTC')"
                        );
                        match self.query.execute_sql(&sql).await {
                            Ok(_) => {
                                tracing::debug!(
                                    db = %db.name,
                                    rp = %rp.name,
                                    measurement = %meas,
                                    table = %table,
                                    "retention ALTER DELETE issued"
                                );
                                counter!("hyperbytedb_retention_delete_mutations_total")
                                    .increment(1);
                            }
                            Err(e) => {
                                tracing::warn!(
                                    db = %db.name,
                                    rp = %rp.name,
                                    measurement = %meas,
                                    table = %table,
                                    error = %e,
                                    "retention: ALTER DELETE failed (table may not exist yet)"
                                );
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;

    use super::*;
    use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
    use crate::domain::chdb_naming::{quoted_series_table_name, unquoted_latest_table_name};
    use crate::domain::database::RetentionPolicy;
    use crate::domain::measurement::MeasurementMeta;
    use crate::ports::query::{ArrowBatchStream, empty_arrow_stream};

    #[derive(Default)]
    struct RecordingQuery(Mutex<Vec<String>>);

    #[async_trait]
    impl QueryPort for RecordingQuery {
        async fn execute_sql(&self, sql: &str) -> Result<String, HyperbytedbError> {
            self.0.lock().unwrap().push(sql.to_string());
            Ok(String::new())
        }
        async fn execute_sql_arrow(&self, _: &str) -> Result<ArrowBatchStream, HyperbytedbError> {
            Ok(empty_arrow_stream())
        }
    }

    async fn one_expiring_measurement(dir: &std::path::Path) -> Arc<RocksDbMetadata> {
        let meta = Arc::new(RocksDbMetadata::open(dir).unwrap());
        meta.create_database("db").await.unwrap();
        meta.create_retention_policy(
            "db",
            RetentionPolicy {
                name: "short".into(),
                duration: Some(Duration::from_secs(3600)),
                shard_group_duration: Duration::from_secs(3600),
                replication_factor: 1,
                is_default: false,
            },
        )
        .await
        .unwrap();
        meta.register_measurement(
            "db",
            "short",
            &MeasurementMeta {
                name: "cpu".into(),
                tag_keys: vec!["host".into()],
                field_types: [("value".into(), 0_u8)].into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        meta
    }

    /// Every node holds its own copy of the rows and nothing replicates a
    /// retention delete, so a follower trims its own store too (sim #1322:
    /// the leader kept 0 of 558 expired keys, its follower all 558).
    #[tokio::test]
    async fn a_follower_trims_its_own_rows() {
        let dir = tempfile::tempdir().unwrap();
        let meta = one_expiring_measurement(dir.path()).await;
        let query = Arc::new(RecordingQuery::default());
        let follower = RetentionService::new(meta, query.clone(), 2);
        follower.enforce().await.unwrap();

        let sql = query.0.lock().unwrap().clone();
        let fact = quoted_table_name("db", "short", "cpu");
        let latest = unquoted_latest_table_name("db", "short", "cpu").quoted();
        let series = quoted_series_table_name("db", "short", "cpu");
        for table in [&fact, &latest] {
            assert!(
                sql.iter().any(|s| s.starts_with(&format!(
                    "ALTER TABLE {table} DELETE WHERE time < fromUnixTimestamp64Nano("
                ))),
                "no retention delete on {table}: {sql:?}"
            );
        }
        // The series table has no `time` column; a delete there only fails.
        assert!(
            !sql.iter().any(|s| s.contains(&series.to_string())),
            "{sql:?}"
        );
    }
}
