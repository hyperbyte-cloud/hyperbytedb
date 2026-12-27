//! Shared WHERE → SQL translation for DELETE / DROP SERIES (local + replication).

use std::sync::Arc;

use crate::domain::column_mapping::ColumnMapping;
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::timeseriesql::ast::Expr;
use crate::timeseriesql::to_clickhouse;

pub async fn build_predicate_sql(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    measurement: &str,
    cond: &Expr,
) -> Result<String, HyperbytedbError> {
    let mapping = match metadata.get_measurement(db, rp, measurement).await? {
        Some(meta) => ColumnMapping::from_measurement_meta(&meta),
        None => {
            // Coordinators that are not region peers have no local catalog
            // entry; still translate tag predicates so sharded DELETE can fan
            // out to the owner.
            ColumnMapping::from_identifiers(
                expr_identifiers(cond).filter(|id| id != "value"),
                std::iter::once("value".to_string()),
            )
        }
    };
    let mut sql = String::new();
    to_clickhouse::translate_condition(cond, &mapping, &mut sql)?;
    Ok(sql)
}

fn expr_identifiers(expr: &Expr) -> impl Iterator<Item = String> {
    let mut ids = Vec::new();
    collect_expr_identifiers(expr, &mut ids);
    ids.into_iter()
}

pub(crate) fn collect_expr_identifiers(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Identifier(name) | Expr::FieldRef { name, .. } => out.push(name.clone()),
        Expr::Call(call) => {
            for arg in &call.args {
                collect_expr_identifiers(arg, out);
            }
        }
        Expr::BinaryExpr(bin) => {
            collect_expr_identifiers(&bin.left, out);
            collect_expr_identifiers(&bin.right, out);
        }
        Expr::UnaryExpr(_, inner) => collect_expr_identifiers(inner, out),
        _ => {}
    }
}

/// The fact-table condition that selects the rows a `DELETE` or
/// `DROP SERIES` removes, for `ALTER TABLE <fact> DELETE WHERE <it>`.
///
/// Tags live in the series table, so each comparison on a tag becomes a
/// series lookup (`series_id IN (SELECT series_id FROM <series> WHERE ..)`);
/// comparisons on `time` stay as they are. No condition selects every row.
///
/// As in InfluxDB 1.x, only tags and `time` may be used: a field is refused,
/// and so is a name the measurement does not have (it was stored and then
/// failed every later query on the measurement with "Unknown identifier").
/// A coordinator with no catalog entry for the measurement (a sharded node
/// that holds none of its regions) cannot tell fields from tags and takes
/// every name but `time` to be a tag.
///
/// # Errors
/// [`HyperbytedbError::QueryParse`] for a field or an unknown name.
pub async fn build_delete_predicate(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    measurement: &str,
    cond: Option<&Expr>,
) -> Result<String, HyperbytedbError> {
    let Some(cond) = cond else {
        return Ok("1".to_string());
    };
    let mut ids = Vec::new();
    collect_expr_identifiers(cond, &mut ids);
    let mapping = match metadata.get_measurement(db, rp, measurement).await? {
        Some(meta) => {
            let mapping = ColumnMapping::from_measurement_meta(&meta);
            for id in &ids {
                if id == "time" || mapping.tag_keys.contains(id) {
                    continue;
                }
                return Err(HyperbytedbError::QueryParse(
                    if mapping.field_names.contains(id) {
                        format!(
                            "fields not supported in WHERE clause during deletion: \"{id}\" \
                             is a field of measurement \"{measurement}\""
                        )
                    } else {
                        format!("measurement \"{measurement}\" has no tag key \"{id}\"")
                    },
                ));
            }
            mapping
        }
        None => ColumnMapping::from_identifiers(
            ids.iter().filter(|id| *id != "time").cloned(),
            std::iter::empty(),
        ),
    };
    let series = crate::domain::chdb_naming::quoted_series_table_name(db, rp, measurement);
    let mut sql = String::new();
    delete_term(cond, &mapping, series.as_str(), &mut sql)?;
    Ok(sql)
}

fn delete_term(
    expr: &Expr,
    mapping: &ColumnMapping,
    series_table: &str,
    out: &mut String,
) -> Result<(), HyperbytedbError> {
    use crate::timeseriesql::ast::{BinaryOp, UnaryOp};
    match expr {
        Expr::BinaryExpr(b) if matches!(b.op, BinaryOp::And | BinaryOp::Or) => {
            out.push('(');
            delete_term(&b.left, mapping, series_table, out)?;
            out.push_str(if b.op == BinaryOp::And {
                " AND "
            } else {
                " OR "
            });
            delete_term(&b.right, mapping, series_table, out)?;
            out.push(')');
        }
        Expr::UnaryExpr(UnaryOp::Not, inner) => {
            out.push_str("NOT (");
            delete_term(inner, mapping, series_table, out)?;
            out.push(')');
        }
        other => {
            let mut ids = Vec::new();
            collect_expr_identifiers(other, &mut ids);
            if ids.iter().any(|id| mapping.tag_keys.contains(id)) {
                out.push_str("`series_id` IN (SELECT `series_id` FROM ");
                out.push_str(series_table);
                out.push_str(" WHERE ");
                to_clickhouse::translate_condition(other, mapping, out)?;
                out.push(')');
            } else {
                out.push('(');
                to_clickhouse::translate_condition(other, mapping, out)?;
                out.push(')');
            }
        }
    }
    Ok(())
}

/// What a node deletes its own rows with: its WAL (flushed first) and sink.
#[derive(Clone, Copy)]
pub struct LocalRows<'a> {
    pub wal: Option<&'a dyn crate::ports::wal::WalPort>,
    pub sink: &'a dyn crate::ports::points_sink::PointsSinkPort,
}

/// Delete the rows `predicate` (from [`build_delete_predicate`]) selects
/// from this node's copy of the measurement.
///
/// Rows still in the WAL are flushed first, up to the WAL's last entry when
/// the delete arrived, so a point written before the delete is removed with
/// the rest; one written after it is not touched. The flush runs at once, not
/// at its next interval. An empty `predicate` deletes nothing.
///
/// # Errors
/// A chDB error from the delete, or [`HyperbytedbError::Internal`] when the
/// flush did not finish within [`DELETE_FLUSH_WAIT`]: the flushed rows are
/// deleted, the others are still to come, and the delete must be repeated.
pub async fn delete_rows(
    wal: Option<&dyn crate::ports::wal::WalPort>,
    sink: &dyn crate::ports::points_sink::PointsSinkPort,
    db: &str,
    rp: &str,
    measurement: &str,
    predicate: &str,
) -> Result<(), HyperbytedbError> {
    if predicate.is_empty() || !sink.deletes_rows() {
        return Ok(());
    }
    delete_rows_within(DELETE_FLUSH_WAIT, wal, sink, db, rp, measurement, predicate).await
}

async fn delete_rows_within(
    flush_wait: std::time::Duration,
    wal: Option<&dyn crate::ports::wal::WalPort>,
    sink: &dyn crate::ports::points_sink::PointsSinkPort,
    db: &str,
    rp: &str,
    measurement: &str,
    predicate: &str,
) -> Result<(), HyperbytedbError> {
    let flushed = match wal {
        Some(wal) => wait_for_flush(wal, flush_wait).await?,
        None => true,
    };
    delete_flushed_rows(wal, sink, db, rp, measurement, predicate).await?;
    if flushed {
        Ok(())
    } else {
        Err(HyperbytedbError::Internal(
            "delete incomplete: points written just before it are not flushed yet; repeat it"
                .into(),
        ))
    }
}

/// [`delete_rows`] without the wait for the flush, for a caller that has
/// just waited. With a `wal`, a marker is kept so that a restart, which
/// flushes the kept WAL entries again, deletes the rows again.
///
/// # Errors
/// A chDB error from the delete, or a WAL error keeping the marker.
pub async fn delete_flushed_rows(
    wal: Option<&dyn crate::ports::wal::WalPort>,
    sink: &dyn crate::ports::points_sink::PointsSinkPort,
    db: &str,
    rp: &str,
    measurement: &str,
    predicate: &str,
) -> Result<(), HyperbytedbError> {
    if predicate.is_empty() || !sink.deletes_rows() {
        return Ok(());
    }
    // Read before the delete: every entry up to here is among the rows it
    // removes.
    let flushed_through = wal.map(|w| w.flushed_through());
    sink.delete_rows(db, rp, measurement, predicate).await?;
    if let (Some(wal), Some(flushed_through)) = (wal, flushed_through) {
        wal.record_delete(&crate::ports::wal::DeleteMarker {
            flushed_through,
            database: db.to_string(),
            retention_policy: rp.to_string(),
            measurement: measurement.to_string(),
            predicate: predicate.to_string(),
        })
        .await?;
    }
    Ok(())
}

/// Longest wait for the flush a delete asks for to write the WAL's current
/// entries: well inside the query timeout (30 s by default).
pub(crate) const DELETE_FLUSH_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

/// Have the WAL's current entries flushed; false when that took longer than
/// `wait`.
async fn wait_for_flush(
    wal: &dyn crate::ports::wal::WalPort,
    wait: std::time::Duration,
) -> Result<bool, HyperbytedbError> {
    let target = wal.last_sequence().await?;
    if wal.flushed_through() < target {
        wal.request_flush();
    }
    let deadline = std::time::Instant::now() + wait;
    while wal.flushed_through() < target {
        if std::time::Instant::now() >= deadline {
            tracing::warn!(
                target,
                flushed_through = wal.flushed_through(),
                "delete: WAL not flushed in time; points written just before the delete remain"
            );
            return Ok(false);
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    Ok(true)
}

#[cfg(test)]
mod delete_rows_tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::adapters::wal::rocksdb_wal::RocksDbWal;
    use crate::application::flush_service::FlushServiceImpl;
    use crate::domain::point::{FieldValue, Point};
    use crate::ports::points_sink::{PointsSinkPort, WriteAck};
    use crate::ports::wal::{WalEntry, WalPort};

    /// Rows held, and what the last delete left: a delete removes them all.
    #[derive(Default)]
    struct RowSink {
        rows: Mutex<usize>,
        deletes: Mutex<usize>,
    }

    #[async_trait::async_trait]
    impl PointsSinkPort for RowSink {
        async fn write_points(
            &self,
            _db: &str,
            _rp: &str,
            _measurement: &str,
            _origins: &[u64],
            _ingest_seq_base: u64,
            points: &[Point],
        ) -> Result<WriteAck, HyperbytedbError> {
            *self.rows.lock().unwrap() += points.len();
            Ok(WriteAck {
                min_time: 0,
                max_time: 0,
                row_count: points.len(),
            })
        }

        fn deletes_rows(&self) -> bool {
            true
        }

        async fn delete_rows(
            &self,
            _db: &str,
            _rp: &str,
            _measurement: &str,
            _predicate: &str,
        ) -> Result<(), HyperbytedbError> {
            *self.rows.lock().unwrap() = 0;
            *self.deletes.lock().unwrap() += 1;
            Ok(())
        }
    }

    async fn wal_with_one_write(dir: &tempfile::TempDir) -> Arc<dyn WalPort> {
        let wal: Arc<dyn WalPort> = Arc::new(RocksDbWal::open(dir.path()).unwrap());
        wal.append(WalEntry {
            database: "db".into(),
            retention_policy: "autogen".into(),
            points: vec![Point {
                measurement: "cpu".into(),
                tags: Default::default(),
                fields: [("v".to_string(), FieldValue::Float(1.0))].into(),
                timestamp: 1,
                series_id_cache: Default::default(),
            }],
            origin_node_id: 0,
            version: 0,
        })
        .await
        .unwrap();
        wal
    }

    /// A DELETE waited at most 15 s for the next flush and then answered 200
    /// with the unflushed rows still to come (hyperbytedb-sim#1350).
    #[tokio::test]
    async fn a_delete_does_not_wait_for_the_flush_interval() {
        let dir = tempfile::TempDir::new().unwrap();
        let wal = wal_with_one_write(&dir).await;
        let sink = Arc::new(RowSink::default());
        let flush = Arc::new(FlushServiceImpl::new(wal.clone(), 0, sink.clone()));
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let run = tokio::spawn({
            let flush = flush.clone();
            async move {
                flush
                    .run(std::time::Duration::from_secs(3600), stopped)
                    .await
            }
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            delete_rows(
                Some(wal.as_ref()),
                sink.as_ref(),
                "db",
                "autogen",
                "cpu",
                "1",
            ),
        )
        .await
        .expect("the delete makes the flush run")
        .expect("deleted");
        assert_eq!(wal.flushed_through(), 1);
        flush.flush().await.unwrap();
        assert_eq!(*sink.rows.lock().unwrap(), 0);
        run.abort();
    }

    /// With no flush (it fails, or does not run) the delete cannot cover the
    /// rows in the WAL: it removes what is stored and says so.
    #[tokio::test]
    async fn a_delete_that_cannot_flush_is_an_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let wal = wal_with_one_write(&dir).await;
        let sink = RowSink::default();
        let err = delete_rows_within(
            std::time::Duration::from_millis(100),
            Some(wal.as_ref()),
            &sink,
            "db",
            "autogen",
            "cpu",
            "1",
        )
        .await
        .expect_err("the unflushed row stays");
        assert!(err.to_string().contains("not flushed"), "{err}");
        assert_eq!(*sink.deletes.lock().unwrap(), 1);
    }
}
