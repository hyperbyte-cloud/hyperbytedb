use std::sync::Arc;

use metrics::histogram;

use crate::domain::point::Point;
use crate::error::HyperbytedbError;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::wal::{WalAppendBundle, WalEntry, WalPort};

#[allow(clippy::too_many_arguments)]
pub async fn append_points_with_prepared(
    wal: &dyn WalPort,
    sink: Option<&Arc<dyn PointsSinkPort>>,
    db: &str,
    rp: &str,
    points: Vec<Point>,
    origin_node_id: u64,
    max_points_per_request: usize,
    version: u64,
) -> Result<u64, HyperbytedbError> {
    crate::application::ingest_metadata::validate_point_count(
        points.len(),
        max_points_per_request,
    )?;
    let version = entry_version(wal, version, points.len());
    let build_start = std::time::Instant::now();
    if wal.arrow_wal_enabled()
        && let Some(sink) = sink
    {
        match tracing::Instrument::instrument(
            sink.build_prepared_wal_slot(db, rp, origin_node_id, &points),
            tracing::debug_span!(target: crate::telemetry::TARGET, "build_wal_slot"),
        )
        .await
        {
            Ok(prepared) => {
                histogram!("hyperbytedb_ingest_arrow_build_seconds")
                    .record(build_start.elapsed().as_secs_f64());
                let entry = WalEntry {
                    database: db.to_string(),
                    retention_policy: rp.to_string(),
                    points,
                    origin_node_id,
                    version,
                };
                let append_start = std::time::Instant::now();
                let seq = tracing::Instrument::instrument(
                    wal.append_bundle(WalAppendBundle {
                        entry,
                        prepared: Some(prepared),
                        columnar: None,
                    }),
                    tracing::debug_span!(
                        target: crate::telemetry::TARGET,
                        "wal_batcher",
                        queued_ms = tracing::field::Empty,
                        write_ms = tracing::field::Empty,
                        batch_len = tracing::field::Empty
                    ),
                )
                .await;
                histogram!("hyperbytedb_wal_append_bundle_seconds")
                    .record(append_start.elapsed().as_secs_f64());
                return seq;
            }
            Err(e) => {
                tracing::debug!(error = %e, "prepared WAL build failed; falling back");
            }
        }
    }

    let entry = WalEntry {
        database: db.to_string(),
        retention_policy: rp.to_string(),
        points,
        origin_node_id,
        version,
    };
    wal.append(entry).await
}

/// The version an entry of `rows` rows takes: the one it arrived with, or,
/// for 0 (a write originating here, or from a sender without versions), a new
/// one.
fn entry_version(wal: &dyn WalPort, version: u64, rows: usize) -> u64 {
    if version == 0 {
        return wal.reserve_version(rows as u64);
    }
    wal.observe_version(version.saturating_add((rows as u64).saturating_sub(1)));
    version
}

/// Parameters for appending a columnar wire batch to the WAL.
#[cfg(feature = "columnar-ingest")]
pub struct ColumnarWalAppend<'a> {
    pub db: &'a str,
    pub rp: &'a str,
    pub wire: &'a crate::application::columnar_msgpack::ColumnarMsgpackBatch,
    pub precision: Option<&'a str>,
    pub origin_node_id: u64,
    pub max_points_per_request: usize,
    /// As [`append_points_with_prepared`]'s `version`.
    pub version: u64,
}

/// Append a columnar wire batch, building a prepared WAL slot without expanding
/// to `Vec<Point>` on the hot path; the batch itself goes in the durable entry.
/// Falls back to point expansion when prepared
/// Arrow WAL is unavailable or the columnar prepared build fails.
#[cfg(feature = "columnar-ingest")]
pub async fn append_columnar_with_prepared(
    wal: &dyn WalPort,
    sink: Option<&Arc<dyn PointsSinkPort>>,
    req: &ColumnarWalAppend<'_>,
) -> Result<u64, HyperbytedbError> {
    use crate::application::columnar_msgpack::{
        ColumnarMsgpackBatch, columnar_batch_to_points, columnar_timestamps_ns,
    };

    crate::application::ingest_metadata::validate_point_count(
        req.wire.values.len(),
        req.max_points_per_request,
    )?;

    // The timestamps are settled once, in nanoseconds: the prepared slot and
    // the durable entry must hold the same ones, also when the batch has none
    // and takes the time of its arrival.
    let wire = ColumnarMsgpackBatch {
        timestamps: Some(columnar_timestamps_ns(req.wire, req.precision)?),
        measurement: req.wire.measurement.clone(),
        tags: req.wire.tags.clone(),
        field: req.wire.field.clone(),
        values: req.wire.values.clone(),
    };
    let version = entry_version(wal, req.version, wire.values.len());
    let build_start = std::time::Instant::now();
    if wal.arrow_wal_enabled()
        && let Some(sink) = sink
    {
        match sink
            .build_prepared_wal_slot_from_columnar(req.db, req.rp, req.origin_node_id, &wire, None)
            .await
        {
            Ok(prepared) => {
                histogram!("hyperbytedb_ingest_arrow_build_seconds")
                    .record(build_start.elapsed().as_secs_f64());
                let entry = WalEntry {
                    database: req.db.to_string(),
                    retention_policy: req.rp.to_string(),
                    points: Vec::new(),
                    origin_node_id: req.origin_node_id,
                    version,
                };
                return wal
                    .append_bundle(WalAppendBundle {
                        entry,
                        prepared: Some(prepared),
                        columnar: Some(wire),
                    })
                    .await;
            }
            Err(e) => {
                tracing::debug!(error = %e, "columnar prepared WAL build failed; falling back");
            }
        }
    }

    let points = columnar_batch_to_points(&wire, None)?;
    append_points_with_prepared(
        wal,
        sink,
        req.db,
        req.rp,
        points,
        req.origin_node_id,
        req.max_points_per_request,
        version,
    )
    .await
}

#[cfg(all(test, feature = "columnar-ingest"))]
mod tests {
    use super::*;
    use crate::adapters::wal::rocksdb_wal::{RocksDbWal, RocksDbWalOptions};
    use crate::application::columnar_msgpack::ColumnarMsgpackBatch;
    use crate::domain::point::FieldValue;
    use crate::domain::prepared_wal::{PreparedMeasurementBatch, PreparedWalSlot};
    use crate::ports::points_sink::WriteAck;
    use crate::ports::wal::WalFormat;

    /// Builds the prepared slot of a columnar batch, as the chDB sink does.
    struct PreparingSink;

    #[async_trait::async_trait]
    impl PointsSinkPort for PreparingSink {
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

        async fn build_prepared_wal_slot_from_columnar(
            &self,
            db: &str,
            rp: &str,
            origin_node_id: u64,
            wire: &ColumnarMsgpackBatch,
            precision: Option<&str>,
        ) -> Result<PreparedWalSlot, HyperbytedbError> {
            use arrow::array::{ArrayRef, TimestampNanosecondArray, UInt64Array};
            let times = crate::domain::columnar_batch::columnar_timestamps_ns(wire, precision)?;
            let n = times.len();
            let (min_time, max_time) = (times[0], times[n - 1]);
            let ids = || Arc::new(UInt64Array::from(vec![0_u64; n])) as ArrayRef;
            let batch = arrow::record_batch::RecordBatch::try_from_iter([
                (
                    "time",
                    Arc::new(TimestampNanosecondArray::from(times)) as ArrayRef,
                ),
                ("origin_node_id", ids()),
                ("ingest_seq", ids()),
            ])
            .expect("columns of one length");
            Ok(PreparedWalSlot {
                database: db.to_string(),
                retention_policy: rp.to_string(),
                origin_node_id,
                measurements: vec![PreparedMeasurementBatch {
                    measurement: wire.measurement.clone(),
                    table_name: "`t`".into(),
                    series_table_name: "`s`".into(),
                    batch: Arc::new(batch),
                    row_count: n,
                    min_time,
                    max_time,
                    new_series_batch: None,
                }],
            })
        }
    }

    fn wire(timestamps: Option<Vec<i64>>) -> ColumnarMsgpackBatch {
        ColumnarMsgpackBatch {
            measurement: "cpu".into(),
            tags: [("host".to_string(), "a".to_string())].into(),
            field: "v".into(),
            values: vec![1.5, 2.5],
            timestamps,
        }
    }

    async fn append(wal: &RocksDbWal, wire: &ColumnarMsgpackBatch, precision: Option<&str>) -> u64 {
        let sink: Arc<dyn PointsSinkPort> = Arc::new(PreparingSink);
        append_columnar_with_prepared(
            wal,
            Some(&sink),
            &ColumnarWalAppend {
                db: "db",
                rp: "autogen",
                wire,
                precision,
                origin_node_id: 7,
                max_points_per_request: 0,
                version: 42,
            },
        )
        .await
        .expect("append")
    }

    /// An acked columnar write was only in memory: its durable entry had no
    /// points, so a crash before the flush lost it, and a peer catching up
    /// from this WAL got an empty write (#1327).
    #[tokio::test]
    async fn a_columnar_write_is_in_the_durable_wal() {
        for wal_format in [WalFormat::Bincode, WalFormat::ArrowIpc] {
            let dir = tempfile::TempDir::new().unwrap();
            let open = || {
                RocksDbWal::open_with_options(
                    dir.path(),
                    RocksDbWalOptions {
                        wal_format,
                        arrow_wal_enabled: true,
                        compress: true,
                    },
                )
                .unwrap()
            };
            let check = |entries: Vec<(u64, WalEntry)>| {
                assert_eq!(entries.len(), 1);
                let entry = &entries[0].1;
                assert_eq!(
                    (entry.database.as_str(), entry.retention_policy.as_str()),
                    ("db", "autogen")
                );
                assert_eq!((entry.origin_node_id, entry.version), (7, 42));
                let rows: Vec<_> = entry
                    .points
                    .iter()
                    .map(|p| (p.measurement.as_str(), p.tags["host"].as_str(), p.timestamp))
                    .collect();
                assert_eq!(
                    rows,
                    [("cpu", "a", 3_000_000), ("cpu", "a", 4_000_000)],
                    "{wal_format:?}"
                );
                assert_eq!(entry.points[1].fields["v"], FieldValue::Float(2.5));
            };

            let wal = open();
            let seq = append(&wal, &wire(Some(vec![3, 4])), Some("ms")).await;
            // What a peer's catch-up reads.
            check(wal.read_range(seq, 16).await.unwrap());
            drop(wal);
            // What a restart after a crash replays.
            check(open().read_range(seq, 16).await.unwrap());
        }
    }

    /// Without timestamps the write takes the time of its arrival: the flush
    /// and a replay must store the same one, or a replay adds rows.
    #[tokio::test]
    async fn a_columnar_write_without_timestamps_replays_with_the_same_ones() {
        let dir = tempfile::TempDir::new().unwrap();
        let wal = RocksDbWal::open(dir.path()).unwrap();
        let seq = append(&wal, &wire(None), Some("s")).await;
        let durable = wal.read_range(seq, 16).await.unwrap();
        let slots = wal.take_prepared_range(seq, seq, 1).await.unwrap().unwrap();
        let times: Vec<i64> = durable[0].1.points.iter().map(|p| p.timestamp).collect();
        assert_eq!(times, [slots[0].1.measurements[0].min_time; 2]);
    }
}
