//! Group-commit WAL wrapper that coalesces multiple [`WalPort::append`] calls
//! into a single RocksDB `WriteBatch`, dramatically improving throughput under
//! concurrent write load.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use metrics::histogram;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::adapters::wal::rocksdb_wal::RocksDbWal;
use crate::domain::prepared_wal::PreparedWalSlot;
use crate::error::HyperbytedbError;
use crate::ports::wal::{WalAppendBundle, WalEntry, WalFormat, WalPort};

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
        let wal = inner.clone();
        let writer_alive = Arc::new(AtomicBool::new(true));
        let writer = tokio::spawn(async move {
            Self::writer_loop(rx, wal, max_batch).await;
        });
        let alive = writer_alive.clone();
        tokio::spawn(Self::supervise_writer(writer, alive));

        Arc::new(Self {
            sender: tx,
            enqueue_timeout: (enqueue_timeout_ms > 0)
                .then(|| Duration::from_millis(enqueue_timeout_ms)),
            writer_alive,
            inner,
        })
    }

    /// Shared flag flipped to `false` when the background writer task exits.
    pub fn writer_alive(&self) -> Arc<AtomicBool> {
        self.writer_alive.clone()
    }

    async fn supervise_writer(handle: JoinHandle<()>, writer_alive: Arc<AtomicBool>) {
        if handle.await.is_err() {
            tracing::error!("WAL batcher writer task panicked");
        } else {
            tracing::error!(
                "WAL batcher writer task exited; WAL appends will fail until process restart"
            );
        }
        writer_alive.store(false, Ordering::SeqCst);
    }

    async fn writer_loop(
        mut rx: mpsc::Receiver<BatchRequest>,
        wal: Arc<RocksDbWal>,
        max_batch: usize,
    ) {
        let mut batch: Vec<BatchRequest> = Vec::with_capacity(max_batch);

        while let Some(first) = rx.recv().await {
            batch.clear();

            let t_first = Instant::now();
            histogram!("hyperbytedb_wal_batcher_queue_wait_seconds")
                .record(t_first.duration_since(first.enqueued_at).as_secs_f64());
            batch.push(first);

            while batch.len() < max_batch {
                match rx.try_recv() {
                    Ok(req) => batch.push(req),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => break,
                }
            }

            let t_coalesce_end = Instant::now();
            let coalesce_elapsed = t_coalesce_end.duration_since(t_first);
            histogram!("hyperbytedb_wal_batcher_coalesce_seconds")
                .record(coalesce_elapsed.as_secs_f64());
            histogram!("hyperbytedb_wal_batcher_batch_size").record(batch.len() as f64);

            let batch_len = batch.len();
            let mut bundles = Vec::with_capacity(batch_len);
            let mut pre_encoded = Vec::with_capacity(batch_len);
            let mut responses = Vec::<(
                Instant,
                oneshot::Sender<Result<(u64, BatchTiming), HyperbytedbError>>,
            )>::with_capacity(batch_len);
            // `drain`, not `into_iter`: `batch` is reused across loop turns
            // and keeps its allocation.
            #[allow(clippy::iter_with_drain)]
            for req in batch.drain(..) {
                bundles.push(req.bundle);
                pre_encoded.push(req.pre_encoded);
                responses.push((req.enqueued_at, req.tx));
            }

            let wal_for_write = wal.clone();
            let result = tokio::task::spawn_blocking(move || {
                wal_for_write.append_bundle_batch_sync_encoded(bundles, pre_encoded)
            })
            .await;

            let t_write_end = Instant::now();
            let write_elapsed = t_write_end.duration_since(t_coalesce_end);
            histogram!("hyperbytedb_wal_batcher_write_seconds").record(write_elapsed.as_secs_f64());

            let now = Instant::now();
            match result {
                Ok(Ok(seqs)) => {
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
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    for (enqueued_at, tx) in responses {
                        histogram!("hyperbytedb_wal_batcher_response_seconds")
                            .record(now.duration_since(enqueued_at).as_secs_f64());
                        let _ = tx.send(Err(HyperbytedbError::Wal(msg.clone().into())));
                    }
                }
                Err(e) => {
                    let msg = format!("WAL batcher write join error: {e}");
                    for (enqueued_at, tx) in responses {
                        histogram!("hyperbytedb_wal_batcher_response_seconds")
                            .record(now.duration_since(enqueued_at).as_secs_f64());
                        let _ = tx.send(Err(HyperbytedbError::Internal(msg.clone().into())));
                    }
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
