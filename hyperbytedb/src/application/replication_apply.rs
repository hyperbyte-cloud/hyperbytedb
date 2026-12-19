//! Bounded queue with parallel workers for applying replicated line-protocol
//! batches to the WAL. WAL ordering is guaranteed by the atomic sequence in the
//! WAL implementation, so multiple workers can safely call `wal.append`
//! concurrently.

use bytes::Bytes;
use metrics::{counter, histogram};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::adapters::cluster::raft::state_machine::DroppedDatabases;
use crate::application::ingest_metadata::{
    IngestCardinalityLimits, IngestSchemaCache, prepare_batch_metadata,
};
use crate::application::line_protocol::parse_line_body_to_points_limited;
use crate::application::wal_append::append_points_with_prepared;
use crate::domain::cluster::membership::SharedMembership;
use crate::error::HyperbytedbError;
use crate::ports::points_sink::PointsSinkPort;
use crate::ports::wal::WalPort;

const DEFAULT_QUEUE_DEPTH: usize = 1024;
const DEFAULT_WORKERS: usize = 8;

pub use crate::application::line_protocol::parse_line_body_to_points;

pub enum ReplicationApplyError {
    QueueFull,
    ApplyFailed(String),
    WorkerGone,
}

struct ApplyJob {
    database: String,
    retention_policy: String,
    precision: Option<String>,
    body: Bytes,
    origin_node_id: u64,
    version: u64,
    applied_index: u64,
    dropped: DroppedDatabases,
    done: oneshot::Sender<Result<u64, String>>,
}

/// Bounded queue with a pool of parallel workers for applying replicated
/// writes. Each worker independently parses, prepares metadata, and appends
/// to the WAL. The WAL's `AtomicU64` sequence ensures monotonic ordering
/// regardless of which worker runs first.
pub struct ReplicationApplyQueue {
    tx: mpsc::Sender<ApplyJob>,
}

impl ReplicationApplyQueue {
    pub fn new(
        depth: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        limits: IngestCardinalityLimits,
    ) -> Arc<Self> {
        Self::with_sink(depth, metadata, wal, None, limits, 0)
    }

    pub fn with_sink(
        depth: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        sink: Option<Arc<dyn PointsSinkPort>>,
        limits: IngestCardinalityLimits,
        max_points_per_request: usize,
    ) -> Arc<Self> {
        Self::with_sink_and_sharding(
            depth,
            metadata,
            wal,
            sink,
            limits,
            max_points_per_request,
            false,
            0,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_sink_and_sharding(
        depth: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        sink: Option<Arc<dyn PointsSinkPort>>,
        limits: IngestCardinalityLimits,
        max_points_per_request: usize,
        sharding_enabled: bool,
        node_id: u64,
        membership: Option<SharedMembership>,
    ) -> Arc<Self> {
        Self::with_workers_and_sink(
            depth,
            DEFAULT_WORKERS,
            metadata,
            wal,
            sink,
            limits,
            max_points_per_request,
            sharding_enabled,
            node_id,
            membership,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_workers_and_sink(
        depth: usize,
        num_workers: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        sink: Option<Arc<dyn PointsSinkPort>>,
        limits: IngestCardinalityLimits,
        max_points_per_request: usize,
        sharding_enabled: bool,
        node_id: u64,
        membership: Option<SharedMembership>,
    ) -> Arc<Self> {
        let ctx = ApplyContext {
            limits,
            max_points_per_request,
            sharding_enabled,
            node_id,
            membership,
        };
        Self::spawn_workers(depth, num_workers, metadata, wal, sink, ctx)
    }

    fn spawn_workers(
        depth: usize,
        num_workers: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        sink: Option<Arc<dyn PointsSinkPort>>,
        ctx: ApplyContext,
    ) -> Arc<Self> {
        let depth = depth.max(1);
        let num_workers = num_workers.max(1);
        let (tx, mut rx) = mpsc::channel::<ApplyJob>(depth);
        let sem = Arc::new(Semaphore::new(num_workers));
        let schema_cache = Arc::new(IngestSchemaCache::new());

        let dispatch_sem = sem.clone();
        tokio::spawn(async move {
            loop {
                let job = match rx.recv().await {
                    Some(j) => j,
                    None => break,
                };

                let permit = match dispatch_sem.clone().acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => break,
                };
                let meta = metadata.clone();
                let w = wal.clone();
                let sink = sink.clone();
                let sc = schema_cache.clone();
                let apply_ctx = ctx.clone();
                tokio::spawn(async move {
                    let r = apply_batch(
                        &meta,
                        &w,
                        sink.as_ref(),
                        &job.database,
                        &job.retention_policy,
                        job.precision.as_deref(),
                        &job.body,
                        job.origin_node_id,
                        job.version,
                        job.applied_index,
                        &job.dropped,
                        &apply_ctx,
                        &sc,
                    )
                    .await;
                    // An async sender was answered when the job was queued,
                    // so this is the only record of a write this node lost.
                    if let Err(ref e) = r {
                        tracing::warn!(
                            db = %job.database,
                            origin_node_id = job.origin_node_id,
                            version = job.version,
                            error = %e,
                            "replicated write not applied"
                        );
                    }
                    let _ = job.done.send(r.map_err(|e| e.to_string()));
                    drop(permit);
                });
            }
        });

        Arc::new(Self { tx })
    }

    pub fn with_workers(
        depth: usize,
        num_workers: usize,
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
        limits: IngestCardinalityLimits,
    ) -> Arc<Self> {
        Self::with_workers_and_sink(
            depth,
            num_workers,
            metadata,
            wal,
            None,
            limits,
            0,
            false,
            0,
            None,
        )
    }

    pub fn with_defaults(
        metadata: Arc<dyn crate::ports::metadata::MetadataPort>,
        wal: Arc<dyn WalPort>,
    ) -> Arc<Self> {
        Self::new(
            DEFAULT_QUEUE_DEPTH,
            metadata,
            wal,
            IngestCardinalityLimits::default(),
        )
    }

    /// Non-blocking enqueue; await the returned receiver for WAL seq or error string.
    #[allow(clippy::too_many_arguments)]
    pub fn try_enqueue(
        &self,
        database: String,
        retention_policy: String,
        precision: Option<String>,
        body: Bytes,
        origin_node_id: u64,
        version: u64,
        applied_index: u64,
        dropped: DroppedDatabases,
    ) -> Result<oneshot::Receiver<Result<u64, String>>, ReplicationApplyError> {
        let (done, out) = oneshot::channel();
        let job = ApplyJob {
            database,
            retention_policy,
            precision,
            body,
            origin_node_id,
            version,
            applied_index,
            dropped,
            done,
        };
        match self.tx.try_send(job) {
            Ok(()) => Ok(out),
            Err(mpsc::error::TrySendError::Full(_)) => Err(ReplicationApplyError::QueueFull),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(ReplicationApplyError::WorkerGone),
        }
    }
}

#[derive(Clone)]
struct ApplyContext {
    limits: IngestCardinalityLimits,
    max_points_per_request: usize,
    sharding_enabled: bool,
    node_id: u64,
    membership: Option<SharedMembership>,
}

fn replica_metadata_limits(ctx: &ApplyContext) -> IngestCardinalityLimits {
    if ctx.sharding_enabled {
        IngestCardinalityLimits::unlimited()
    } else {
        ctx.limits.clone()
    }
}

async fn verify_replication_peer(
    ctx: &ApplyContext,
    origin_node_id: u64,
) -> Result<(), HyperbytedbError> {
    if !ctx.sharding_enabled || origin_node_id == ctx.node_id {
        return Ok(());
    }
    let Some(ref m) = ctx.membership else {
        return Ok(());
    };
    let guard = m.read().await;
    if guard.get_node(origin_node_id).is_some() {
        Ok(())
    } else {
        Err(HyperbytedbError::Internal(
            format!("replicate apply rejected: unknown origin peer {origin_node_id}").into(),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_batch(
    metadata: &Arc<dyn crate::ports::metadata::MetadataPort>,
    wal: &Arc<dyn WalPort>,
    sink: Option<&Arc<dyn PointsSinkPort>>,
    database: &str,
    retention_policy: &str,
    precision: Option<&str>,
    body: &[u8],
    origin_node_id: u64,
    version: u64,
    applied_index: u64,
    dropped: &DroppedDatabases,
    ctx: &ApplyContext,
    schema_cache: &IngestSchemaCache,
) -> Result<u64, HyperbytedbError> {
    let metrics_start = std::time::Instant::now();

    if body.is_empty() {
        return wal.last_sequence().await;
    }

    verify_replication_peer(ctx, origin_node_id).await?;

    let t0 = std::time::Instant::now();
    let mut points =
        parse_line_body_to_points_limited(body, precision, ctx.max_points_per_request)?;
    histogram!("hyperbytedb_replication_apply_parse_seconds").record(t0.elapsed().as_secs_f64());
    // A DROP MEASUREMENT applied here after the origin took this write purged
    // it at the origin; storing it would bring the measurement back.
    if dropped.has_measurement_drops() {
        points.retain(|p| {
            !dropped.measurement_dropped_after(
                database,
                retention_policy,
                &p.measurement,
                applied_index,
            )
        });
    }
    if points.is_empty() {
        return wal.last_sequence().await;
    }

    let t1 = std::time::Instant::now();
    if let Err(e) = prepare_batch_metadata(
        metadata,
        database,
        retention_policy,
        &points,
        &replica_metadata_limits(ctx),
        Some(schema_cache),
    )
    .await
    {
        if let HyperbytedbError::FieldTypeConflict {
            ref field,
            ref measurement,
            ref got,
            ref expected,
        } = e
        {
            tracing::warn!(
                measurement = %measurement,
                field = %field,
                got = %got,
                expected = %expected,
                origin_node_id,
                "replicate apply field type conflict"
            );
        }
        counter!("hyperbytedb_replication_apply_errors_total").increment(1);
        return Err(e);
    }
    histogram!("hyperbytedb_replication_apply_metadata_seconds").record(t1.elapsed().as_secs_f64());

    let t2 = std::time::Instant::now();
    let result = append_points_with_prepared(
        wal.as_ref(),
        sink,
        database,
        retention_policy,
        points,
        origin_node_id,
        ctx.max_points_per_request,
        version,
    )
    .await;
    histogram!("hyperbytedb_replication_apply_wal_seconds").record(t2.elapsed().as_secs_f64());

    histogram!("hyperbytedb_replication_apply_seconds")
        .record(metrics_start.elapsed().as_secs_f64());
    match &result {
        Ok(_) => {
            counter!("hyperbytedb_replication_apply_total").increment(1);
        }
        Err(_) => {
            counter!("hyperbytedb_replication_apply_errors_total").increment(1);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
    use crate::adapters::wal::rocksdb_wal::RocksDbWal;

    /// A write the origin took before a DROP MEASUREMENT, delivered after this
    /// node applied the drop, is not stored; its batch's other measurements,
    /// and writes taken after the drop, are.
    #[tokio::test]
    async fn late_write_for_a_dropped_measurement_is_not_stored() {
        let dir = tempfile::tempdir().unwrap();
        let metadata: Arc<dyn crate::ports::metadata::MetadataPort> =
            Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        let wal: Arc<dyn WalPort> = Arc::new(RocksDbWal::open(dir.path().join("wal")).unwrap());
        metadata.create_database("db").await.unwrap();
        let queue = ReplicationApplyQueue::with_defaults(metadata, wal.clone());

        let dropped = DroppedDatabases::default();
        dropped.record_measurement("db", "autogen", "cpu", 10);

        let send = |body: &'static str, applied_index: u64| {
            let rx = queue
                .try_enqueue(
                    "db".into(),
                    "autogen".into(),
                    None,
                    Bytes::from_static(body.as_bytes()),
                    2,
                    0,
                    applied_index,
                    dropped.clone(),
                )
                .ok()
                .unwrap();
            async move { rx.await.unwrap().unwrap() }
        };
        let stored = || async {
            wal.read_from(0)
                .await
                .unwrap()
                .into_iter()
                .flat_map(|(_, e)| e.points)
                .map(|p| (p.measurement, p.timestamp))
                .collect::<Vec<_>>()
        };

        send("cpu v=1 1\nmem v=1 2", 9).await;
        assert_eq!(stored().await, vec![("mem".to_string(), 2)]);

        send("cpu v=1 3", 10).await;
        send("cpu v=1 4", 0).await;
        let mut got = stored().await;
        got.sort();
        assert_eq!(
            got,
            vec![
                ("cpu".to_string(), 3),
                ("cpu".to_string(), 4),
                ("mem".to_string(), 2)
            ]
        );
    }
}
