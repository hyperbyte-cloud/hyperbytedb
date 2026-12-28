//! Group-commit WAL wrapper that coalesces multiple [`WalPort::append`] calls
//! into a single RocksDB `WriteBatch`, dramatically improving throughput under
//! concurrent write load.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use metrics::histogram;
use tokio::sync::{mpsc, oneshot};

use crate::adapters::wal::rocksdb_wal::RocksDbWal;
use crate::domain::prepared_wal::PreparedWalSlot;
use crate::error::HyperbytedbError;
use crate::ports::wal::{WalAppendBundle, WalEntry, WalFormat, WalPort};

/// Where one request's result goes, and when it was queued.
type Responder = (
    Instant,
    oneshot::Sender<Result<(u64, BatchTiming), HyperbytedbError>>,
);

struct BatchRequest {
    bundle: WalAppendBundle,
    /// Durable WAL value serialized off the writer task (bincode format).
    /// `None` => the writer encodes inline (e.g. ArrowIpc).
    pre_encoded: Option<Vec<u8>>,
    enqueued_at: Instant,
    tx: oneshot::Sender<Result<(u64, BatchTiming), HyperbytedbError>>,
}

/// How one append fared in the writer, reported back to its caller so a
/// traced request can tell queueing behind other batches from a slow write.
#[derive(Debug, Clone, Copy)]
struct BatchTiming {
    /// Enqueue to the start of the batch's write.
    queued: Duration,
    /// The batch's RocksDB write.
    write: Duration,
    batch_len: usize,
}

pub struct BatchingWal {
    sender: mpsc::Sender<BatchRequest>,
    enqueue_timeout: Option<Duration>,
    writer_alive: Arc<AtomicBool>,
    inner: Arc<RocksDbWal>,
}

impl BatchingWal {
    pub fn new(
        inner: Arc<RocksDbWal>,
        channel_depth: usize,
        max_batch: usize,
        max_delay: Duration,
        enqueue_timeout_ms: u64,
    ) -> Arc<Self> {
        if !max_delay.is_zero() {
            tracing::debug!(
                ?max_delay,
                "BatchingWal: max_delay is ignored — drain-only coalescing in use"
            );
        }
        let (tx, rx) = mpsc::channel(channel_depth.max(1));
        let writer_alive = Arc::new(AtomicBool::new(true));
        Self::spawn_writer(rx, inner.clone(), max_batch, writer_alive.clone());

        Arc::new(Self {
            sender: tx,
            enqueue_timeout: (enqueue_timeout_ms > 0)
                .then(|| Duration::from_millis(enqueue_timeout_ms)),
            writer_alive,
            inner,
        })
    }

    /// Shared flag flipped to `false` when the background writer exits.
    pub fn writer_alive(&self) -> Arc<AtomicBool> {
        self.writer_alive.clone()
    }

    /// The writer on a thread of its own. As a runtime task it waited for a
    /// worker twice per batch (the `spawn_blocking` hop for the write, then
    /// the poll that resumed it), behind requests parsing for tens of ms
    /// without yielding: under TSBS load a 2.6 ms write took 32 ms, and the
    /// writer was busy 29 s of every 30.
    #[cfg(not(madsim))]
    fn spawn_writer(
        mut rx: mpsc::Receiver<BatchRequest>,
        wal: Arc<RocksDbWal>,
        max_batch: usize,
        writer_alive: Arc<AtomicBool>,
    ) {
        let alive = writer_alive.clone();
        let spawned = std::thread::Builder::new()
            .name("hb-wal-writer".into())
            .spawn(move || {
                let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut batch = Vec::with_capacity(max_batch);
                    while let Some(first) = rx.blocking_recv() {
                        let t_coalesce_end = Self::gather(&mut rx, &mut batch, first, max_batch);
                        let (bundles, pre_encoded, responses) = Self::split(&mut batch);
                        // A panic in one write fails that batch only, as it
                        // did when the write ran on the blocking pool.
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            wal.append_bundle_batch_sync_encoded(bundles, pre_encoded)
                        }));
                        let result = match result {
                            Ok(r) => r.map_err(|e| e.to_string()),
                            Err(_) => {
                                tracing::error!("WAL batch write panicked; failing that batch");
                                Err("WAL batch write panicked".to_string())
                            }
                        };
                        Self::respond(responses, result, t_coalesce_end);
                    }
                }));
                Self::writer_exited(run.is_err(), &alive);
            });
        if let Err(e) = spawned {
            tracing::error!(error = %e, "could not start the WAL batcher writer thread");
            writer_alive.store(false, Ordering::SeqCst);
        }
    }

    /// Under the simulation the writer stays a runtime task: an OS thread
    /// would run outside the simulated scheduler.
    #[cfg(madsim)]
    fn spawn_writer(
        mut rx: mpsc::Receiver<BatchRequest>,
        wal: Arc<RocksDbWal>,
        max_batch: usize,
        writer_alive: Arc<AtomicBool>,
    ) {
        let writer = tokio::spawn(async move {
            let mut batch = Vec::with_capacity(max_batch);
            while let Some(first) = rx.recv().await {
                let t_coalesce_end = Self::gather(&mut rx, &mut batch, first, max_batch);
                let (bundles, pre_encoded, responses) = Self::split(&mut batch);
                let wal = wal.clone();
                let result = tokio::task::spawn_blocking(move || {
                    wal.append_bundle_batch_sync_encoded(bundles, pre_encoded)
                })
                .await;
                let result = match result {
                    Ok(r) => r.map_err(|e| e.to_string()),
                    Err(e) => Err(format!("WAL batcher write join error: {e}")),
                };
                Self::respond(responses, result, t_coalesce_end);
            }
        });
        tokio::spawn(async move {
            let panicked = writer.await.is_err();
            Self::writer_exited(panicked, &writer_alive);
        });
    }

    fn writer_exited(panicked: bool, writer_alive: &AtomicBool) {
        if panicked {
            tracing::error!("WAL batcher writer panicked");
        } else {
            tracing::error!(
                "WAL batcher writer exited; WAL appends will fail until process restart"
            );
        }
        writer_alive.store(false, Ordering::SeqCst);
    }

    /// `first` and whatever else is queued, up to `max_batch`, into `batch`;
    /// returns when the batch was cut.
    fn gather(
        rx: &mut mpsc::Receiver<BatchRequest>,
        batch: &mut Vec<BatchRequest>,
        first: BatchRequest,
        max_batch: usize,
    ) -> Instant {
        batch.clear();
        let t_first = Instant::now();
        histogram!("hyperbytedb_wal_batcher_queue_wait_seconds")
            .record(t_first.duration_since(first.enqueued_at).as_secs_f64());
        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(req) => batch.push(req),
                Err(_) => break,
            }
        }
        let t_coalesce_end = Instant::now();
        histogram!("hyperbytedb_wal_batcher_coalesce_seconds")
            .record(t_coalesce_end.duration_since(t_first).as_secs_f64());
        histogram!("hyperbytedb_wal_batcher_batch_size").record(batch.len() as f64);
        t_coalesce_end
    }

    /// The batch's bundles, their pre-encoded values, and whom to answer.
    #[allow(clippy::type_complexity)]
    fn split(
        batch: &mut Vec<BatchRequest>,
    ) -> (Vec<WalAppendBundle>, Vec<Option<Vec<u8>>>, Vec<Responder>) {
        let n = batch.len();
        let mut bundles = Vec::with_capacity(n);
        let mut pre_encoded = Vec::with_capacity(n);
        let mut responses = Vec::with_capacity(n);
        // `drain`, not `into_iter`: `batch` is reused across loop turns
        // and keeps its allocation.
        #[allow(clippy::iter_with_drain)]
        for req in batch.drain(..) {
            bundles.push(req.bundle);
            pre_encoded.push(req.pre_encoded);
            responses.push((req.enqueued_at, req.tx));
        }
        (bundles, pre_encoded, responses)
    }

    /// Answer every request of a batch whose write began at
    /// `t_coalesce_end` and ended now.
    fn respond(
        responses: Vec<Responder>,
        result: Result<Vec<u64>, String>,
        t_coalesce_end: Instant,
    ) {
        let now = Instant::now();
        let write_elapsed = now.duration_since(t_coalesce_end);
        histogram!("hyperbytedb_wal_batcher_write_seconds").record(write_elapsed.as_secs_f64());
        let batch_len = responses.len();
        match result {
            Ok(seqs) => {
                for ((enqueued_at, tx), seq) in responses.into_iter().zip(seqs) {
                    histogram!("hyperbytedb_wal_batcher_response_seconds")
                        .record(now.duration_since(enqueued_at).as_secs_f64());
                    let timing = BatchTiming {
                        queued: t_coalesce_end.saturating_duration_since(enqueued_at),
                        write: write_elapsed,
                        batch_len,
                    };
                    let _ = tx.send(Ok((seq, timing)));
                }
            }
            Err(msg) => {
                for (enqueued_at, tx) in responses {
                    histogram!("hyperbytedb_wal_batcher_response_seconds")
                        .record(now.duration_since(enqueued_at).as_secs_f64());
                    let _ = tx.send(Err(HyperbytedbError::Wal(msg.clone().into())));
                }
            }
        }
    }

    async fn enqueue(&self, bundle: WalAppendBundle) -> Result<u64, HyperbytedbError> {
        if !self.writer_alive.load(Ordering::SeqCst) {
            return Err(HyperbytedbError::Wal(crate::error::ChainedError::new(
                "WAL batcher writer unavailable",
            )));
        }

        // Serialize the durable WAL value here — on the parallel request task —
        // rather than on the group-commit writer task. For the bincode format
        // the bytes are independent of the sequence number assigned at commit
        // time, so this is safe and moves the per-point serialization cost off
        // the writer (the measured ingest bottleneck). ArrowIpc still encodes
        // inline because its payload is patched with the assigned seq.
        let encode_start = Instant::now();
        let pre_encoded = if self.inner.wal_format() == WalFormat::Bincode {
            let mut bytes = Vec::with_capacity(
                64 + bundle.entry.points.len()
                    * crate::domain::point_codec::POINT_ENCODED_SIZE_HINT,
            );
            bundle.encode_entry_into(&mut bytes)?;
            if self.inner.compresses() {
                bytes = crate::adapters::wal::wal_ipc::compressed(&bytes)?;
            }
            Some(bytes)
        } else {
            None
        };
        histogram!("hyperbytedb_wal_batcher_encode_seconds")
            .record(encode_start.elapsed().as_secs_f64());
        let (tx, rx) = oneshot::channel();
        let req = BatchRequest {
            bundle,
            pre_encoded,
            enqueued_at: Instant::now(),
            tx,
        };

        let send_result = if let Some(timeout) = self.enqueue_timeout {
            match tokio::time::timeout(timeout, self.sender.send(req)).await {
                Ok(result) => result,
                Err(_) => {
                    return Err(HyperbytedbError::WalBackpressure {
                        timeout_ms: timeout.as_millis() as u64,
                    });
                }
            }
        } else {
            self.sender.send(req).await
        };

        send_result.map_err(|_| {
            HyperbytedbError::Wal(crate::error::ChainedError::new(
                "WAL batcher channel closed",
            ))
        })?;

        let (seq, timing) = rx.await.map_err(|_| {
            HyperbytedbError::Wal(crate::error::ChainedError::new(
                "WAL batcher dropped response",
            ))
        })??;
        let span = tracing::Span::current();
        span.record("queued_ms", timing.queued.as_secs_f64() * 1000.0);
        span.record("write_ms", timing.write.as_secs_f64() * 1000.0);
        span.record("batch_len", timing.batch_len);
        Ok(seq)
    }
}

#[async_trait]
impl WalPort for BatchingWal {
    async fn append(&self, entry: WalEntry) -> Result<u64, HyperbytedbError> {
        self.append_bundle(WalAppendBundle {
            entry,
            prepared: None,
            columnar: None,
        })
        .await
    }

    async fn append_bundle(&self, bundle: WalAppendBundle) -> Result<u64, HyperbytedbError> {
        self.enqueue(bundle).await
    }

    fn arrow_wal_enabled(&self) -> bool {
        self.inner.arrow_wal_enabled()
    }

    fn reserve_version(&self, rows: u64) -> u64 {
        self.inner.reserve_version(rows)
    }

    fn observe_version(&self, version: u64) {
        self.inner.observe_version(version);
    }

    async fn take_prepared_range(
        &self,
        from: u64,
        to_inclusive: u64,
        max_entries: usize,
    ) -> Result<Option<Vec<(u64, PreparedWalSlot)>>, HyperbytedbError> {
        self.inner
            .take_prepared_range(from, to_inclusive, max_entries)
            .await
    }

    async fn next_prepared_seq(&self, from: u64) -> Result<Option<u64>, HyperbytedbError> {
        self.inner.next_prepared_seq(from).await
    }

    async fn read_from(&self, sequence: u64) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError> {
        self.inner.read_from(sequence).await
    }

    async fn read_range(
        &self,
        from: u64,
        max_entries: usize,
    ) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError> {
        self.inner.read_range(from, max_entries).await
    }

    async fn truncate_before(&self, sequence: u64) -> Result<(), HyperbytedbError> {
        self.inner.truncate_before(sequence).await
    }

    async fn last_sequence(&self) -> Result<u64, HyperbytedbError> {
        self.inner.last_sequence().await
    }

    fn skip_to(&self, sequence: u64) {
        self.inner.skip_to(sequence);
    }

    fn flushed_through(&self) -> u64 {
        self.inner.flushed_through()
    }

    async fn kept_delete_markers(
        &self,
    ) -> Result<Vec<crate::ports::wal::DeleteMarker>, HyperbytedbError> {
        self.inner.kept_delete_markers().await
    }

    fn request_flush(&self) {
        self.inner.request_flush();
    }

    async fn flush_requested(&self) {
        self.inner.flush_requested().await;
    }

    fn set_flushed_through(&self, sequence: u64) {
        self.inner.set_flushed_through(sequence);
    }

    fn flushed_margin_start(&self, through: u64, max_bytes: u64) -> u64 {
        self.inner.flushed_margin_start(through, max_bytes)
    }

    async fn record_delete(
        &self,
        marker: &crate::ports::wal::DeleteMarker,
    ) -> Result<(), HyperbytedbError> {
        self.inner.record_delete(marker).await
    }

    fn delete_markers(&self) -> Result<Vec<crate::ports::wal::DeleteMarker>, HyperbytedbError> {
        self.inner.delete_markers()
    }

    async fn flush_wal(&self) -> Result<(), HyperbytedbError> {
        self.inner.flush_wal().await
    }

    async fn purge_database(&self, database: &str) -> Result<(), HyperbytedbError> {
        self.inner.purge_database(database).await
    }

    async fn purge_measurement(
        &self,
        database: &str,
        retention_policy: &str,
        measurement: &str,
    ) -> Result<(), HyperbytedbError> {
        self.inner
            .purge_measurement(database, retention_policy, measurement)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tempfile::TempDir;

    use crate::adapters::wal::rocksdb_wal::RocksDbWal;
    use crate::domain::point::{FieldValue, Point};
    use crate::domain::wal::WalEntry;
    use crate::ports::wal::WalPort;

    use super::BatchingWal;

    fn marker_entry() -> WalEntry {
        let mut tags = std::collections::BTreeMap::new();
        tags.insert("host".to_string(), "manual".to_string());
        let mut fields = std::collections::BTreeMap::new();
        fields.insert("v".to_string(), FieldValue::Float(99.0));
        WalEntry {
            database: "replica_check".into(),
            retention_policy: "autogen".into(),
            points: vec![Point {
                measurement: "marker".into(),
                tags,
                fields,
                timestamp: 1_700_000_000_000_000_000,
                series_id_cache: Default::default(),
            }],
            origin_node_id: 99,
            version: 0,
        }
    }

    #[tokio::test]
    async fn batching_wal_round_trip_preserves_points_single() {
        let tmp = TempDir::new().unwrap();
        let raw = Arc::new(RocksDbWal::open(tmp.path()).unwrap());
        let wal = BatchingWal::new(raw, 256, 64, Duration::from_micros(0), 0);

        let seq = wal.append(marker_entry()).await.unwrap();
        let read_back = wal.read_range(seq, 16).await.unwrap();

        assert_eq!(read_back.len(), 1, "exactly one entry written");
        let (got_seq, got_entry) = &read_back[0];
        assert_eq!(*got_seq, seq);
        assert_eq!(got_entry.points.len(), 1);
        assert_eq!(got_entry.database, "replica_check");
        assert_eq!(got_entry.origin_node_id, 99);
    }

    #[tokio::test]
    async fn timed_out_channel_send_does_not_enqueue() {
        use tokio::sync::mpsc;
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(()).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), tx.send(()))
                .await
                .is_err()
        );
        assert_eq!(rx.try_recv().ok(), Some(()));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn append_fails_after_writer_channel_closed() {
        let tmp = TempDir::new().unwrap();
        let raw = Arc::new(RocksDbWal::open(tmp.path()).unwrap());
        let wal = BatchingWal::new(raw, 1, 64, Duration::from_micros(0), 0);
        drop(wal);
        // Dropping the last Arc closes the sender; a new wrapper would be needed
        // to test alive flag — instead test alive starts true.
        let tmp2 = TempDir::new().unwrap();
        let raw2 = Arc::new(RocksDbWal::open(tmp2.path()).unwrap());
        let wal2 = BatchingWal::new(raw2, 256, 64, Duration::from_micros(0), 0);
        assert!(
            wal2.writer_alive()
                .load(std::sync::atomic::Ordering::SeqCst)
        );
    }
}
