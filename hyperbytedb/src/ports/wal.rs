use async_trait::async_trait;

use crate::domain::columnar_batch::{ColumnarMsgpackBatch, columnar_batch_to_points};
use crate::domain::prepared_wal::PreparedWalSlot;
use crate::error::HyperbytedbError;

pub use crate::domain::wal::{DeleteMarker, WalEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WalFormat {
    #[default]
    Bincode,
    ArrowIpc,
}

impl WalFormat {
    pub fn from_config(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "arrow_ipc" | "arrow-ipc" | "ipc" => Self::ArrowIpc,
            _ => Self::Bincode,
        }
    }
}

/// Bundle written atomically to the durable WAL and in-memory caches.
pub struct WalAppendBundle {
    /// Legacy entry for peer sync and bincode durability.
    pub entry: WalEntry,
    /// chDB-ready slot; required when `arrow_wal_enabled` or `WalFormat::ArrowIpc`.
    pub prepared: Option<PreparedWalSlot>,
    /// The rows of a columnar write, with nanosecond timestamps. When set,
    /// `entry.points` is empty and this is what the durable WAL stores: the
    /// prepared slot is only in memory, and is gone after a crash.
    pub columnar: Option<ColumnarMsgpackBatch>,
}

impl WalAppendBundle {
    /// The durable encoding of the entry, whichever form its rows are in.
    pub fn encode_entry_into(&self, out: &mut Vec<u8>) -> Result<(), HyperbytedbError> {
        match &self.columnar {
            Some(batch) => crate::domain::wal::encode_columnar_entry_into(out, &self.entry, batch),
            None => crate::domain::wal::encode_entry_into(out, &self.entry),
        }
        .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))
    }
}

#[async_trait]
pub trait WalPort: Send + Sync {
    async fn append(&self, entry: WalEntry) -> Result<u64, HyperbytedbError>;

    /// Append with optional prepared Arrow slot for the in-memory fast path.
    async fn append_bundle(&self, bundle: WalAppendBundle) -> Result<u64, HyperbytedbError> {
        let mut entry = bundle.entry;
        if let Some(batch) = &bundle.columnar {
            entry.points = columnar_batch_to_points(batch, None)?;
        }
        self.append(entry).await
    }

    /// Like `read_range` with no entry limit; still one bounded page.
    async fn read_from(&self, sequence: u64) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError>;
    /// Read up to `max_entries` entries starting at `from`. A read may stop
    /// early to bound memory, so a short page does not mean the end of the
    /// log: only an empty result does.
    async fn read_range(
        &self,
        from: u64,
        max_entries: usize,
    ) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError>;

    /// Move prepared slots out of the in-memory Arrow cache for flush.
    ///
    /// Returns a contiguous run starting at `from`, never advancing past
    /// `to_inclusive` (the flush snapshot sequence) so slots for writes that
    /// arrived during the flush are left cached for the next one.
    async fn take_prepared_range(
        &self,
        _from: u64,
        _to_inclusive: u64,
        _max_entries: usize,
    ) -> Result<Option<Vec<(u64, PreparedWalSlot)>>, HyperbytedbError> {
        Ok(None)
    }

    /// Smallest cached prepared sequence at or after `from`, if any. Lets the
    /// flush bound a native read so a gap (an entry with no prepared slot) does
    /// not consume the prepared slots that follow it.
    async fn next_prepared_seq(&self, _from: u64) -> Result<Option<u64>, HyperbytedbError> {
        Ok(None)
    }

    fn arrow_wal_enabled(&self) -> bool {
        false
    }

    /// Reserve row versions for a write this node originates
    /// ([`WalEntry::version`]) and return the first.
    fn reserve_version(&self, rows: u64) -> u64;

    /// Note a version taken from a peer, so later local writes go above it.
    fn observe_version(&self, version: u64);

    async fn truncate_before(&self, sequence: u64) -> Result<(), HyperbytedbError>;
    async fn last_sequence(&self) -> Result<u64, HyperbytedbError>;

    /// Have the next entry appended take at least sequence `sequence`.
    fn skip_to(&self, _sequence: u64) {}

    /// Highest sequence whose entries are all in the local store, as the flush
    /// last recorded it. 0 means unknown (nothing flushed since start), and a
    /// reader must then treat every entry as possibly unflushed.
    fn flushed_through(&self) -> u64;

    /// Record that every entry up to `sequence` is in the local store.
    fn set_flushed_through(&self, sequence: u64);

    /// Ask the flush service to flush now rather than at its next interval.
    /// A request made during a flush starts another one after it.
    fn request_flush(&self) {}

    /// Resolves once [`Self::request_flush`] was called.
    async fn flush_requested(&self) {
        std::future::pending::<()>().await;
    }

    /// Where to truncate so that at most `max_bytes` of the entries up to
    /// `through` stay: the highest sequence that may go. Entries whose size
    /// is not known (written before this process started) count as over the
    /// budget.
    fn flushed_margin_start(&self, through: u64, max_bytes: u64) -> u64;

    /// Keep `marker` until the WAL is truncated past
    /// `marker.flushed_through`, so a restart can replay the delete.
    async fn record_delete(&self, marker: &DeleteMarker) -> Result<(), HyperbytedbError> {
        let _ = marker;
        Ok(())
    }

    /// The delete markers kept when the WAL was opened that it still keeps,
    /// lowest `flushed_through` first: the deletes a restart replays. Ones
    /// recorded since are not included, because the flush is already past
    /// them.
    fn delete_markers(&self) -> Result<Vec<DeleteMarker>, HyperbytedbError> {
        Ok(Vec::new())
    }

    /// Every delete marker the WAL still keeps, recorded by this process or
    /// before it: what has been deleted here since an entry was written.
    async fn kept_delete_markers(&self) -> Result<Vec<DeleteMarker>, HyperbytedbError> {
        Ok(Vec::new())
    }

    /// Remove all durable and in-memory WAL entries for `database`.
    async fn purge_database(&self, database: &str) -> Result<(), HyperbytedbError> {
        let _ = database;
        Ok(())
    }

    /// Remove every unflushed point of one measurement (`DROP MEASUREMENT`)
    /// from the durable WAL and the prepared-slot cache, so a flush after the
    /// drop does not create the table again. Other measurements in the same
    /// entries stay.
    async fn purge_measurement(
        &self,
        database: &str,
        retention_policy: &str,
        measurement: &str,
    ) -> Result<(), HyperbytedbError> {
        let _ = (database, retention_policy, measurement);
        Ok(())
    }

    /// Flush (fsync) the RocksDB WAL to physical media.
    /// Default no-op for non-RocksDB implementations.
    async fn flush_wal(&self) -> Result<(), HyperbytedbError> {
        Ok(())
    }
}
