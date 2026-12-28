use async_trait::async_trait;
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, DB, Direction, IteratorMode, Options,
    WriteBatch,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::adapters::wal::arrow_cache::WalArrowCache;
use crate::adapters::wal::wal_ipc;
use crate::domain::point::Point;
use crate::domain::prepared_wal::PreparedWalSlot;
use crate::domain::wal::{VersionClock, decode_entry};
use crate::error::HyperbytedbError;
use crate::ports::wal::{DeleteMarker, WalAppendBundle, WalEntry, WalFormat, WalPort};

const WAL_CF: &str = "wal";
const WAL_META_CF: &str = "wal_meta";
const LAST_SEQ_KEY: &[u8] = b"last_seq";
/// `wal_meta` keys of delete markers: this prefix, the marker's
/// `flushed_through` and a unique suffix, both big-endian.
const DELETE_MARKER_PREFIX: &[u8] = b"delete_marker/";
/// Encoded bytes one `read_range` call may decode. Entries expand several-fold
/// once decoded, so an entry-count limit alone let a restart's first flush
/// decode thousands of large write batches at once and OOM the pod.
const READ_MAX_BYTES: usize = 32 << 20;

/// A delete marker and its `wal_meta` key.
type DeleteMarkerEntry = (Box<[u8]>, DeleteMarker);

/// The delete markers in `wal_meta` with their keys, lowest
/// `flushed_through` first (the key order).
fn read_delete_marker_entries(db: &DB) -> Result<Vec<DeleteMarkerEntry>, HyperbytedbError> {
    let wal_meta_cf = db
        .cf_handle(WAL_META_CF)
        .ok_or_else(|| HyperbytedbError::Wal("wal_meta column family not found".into()))?;
    let mut out = Vec::new();
    let iter = db.iterator_cf(
        &wal_meta_cf,
        IteratorMode::From(DELETE_MARKER_PREFIX, rocksdb::Direction::Forward),
    );
    for item in iter {
        let (key, value) =
            item.map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;
        if !key.starts_with(DELETE_MARKER_PREFIX) {
            break;
        }
        let marker: DeleteMarker = serde_json::from_slice(&value).map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "decode delete marker",
                e,
            ))
        })?;
        out.push((key, marker));
    }
    Ok(out)
}

fn read_delete_markers(db: &DB) -> Result<Vec<DeleteMarker>, HyperbytedbError> {
    Ok(read_delete_marker_entries(db)?
        .into_iter()
        .map(|(_, m)| m)
        .collect())
}

fn u64_to_be_bytes(n: u64) -> [u8; 8] {
    n.to_be_bytes()
}

fn be_bytes_to_u64(bytes: &[u8]) -> u64 {
    let mut arr = [0u8; 8];
    arr.copy_from_slice(bytes);
    u64::from_be_bytes(arr)
}

/// Bytes in RocksDB's own log files (`*.log`) under `dir`: what it replays
/// on open. 0 for a new or unreadable directory.
fn rocksdb_log_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|x| x == "log"))
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

/// A truncation of at most this many entries uses point deletes; more take
/// one range delete. See [`WalPort::truncate_before`] on [`RocksDbWal`].
const TRUNCATE_POINT_DELETES_MAX: u64 = 1024;

/// Range deletes the WAL CF's memtable may hold before it is flushed.
const RANGE_DELETES_PER_MEMTABLE: u64 = 64;

pub struct RocksDbWal {
    versions: VersionClock,
    db: Arc<DB>,
    seq: Arc<AtomicU64>,
    flushed_through: AtomicU64,
    /// Set by [`WalPort::request_flush`], taken by the flush service.
    flush_request: tokio::sync::Notify,
    /// Every entry below this sequence has been deleted (or never existed):
    /// where the next truncation starts. See [`WalPort::truncate_before`].
    truncated_through: Arc<AtomicU64>,
    /// Range deletes written to the WAL CF since its memtable last flushed.
    range_deletes_unflushed: Arc<AtomicU64>,
    /// Delete markers kept in `wal_meta`; truncation looks for ones to drop
    /// only when there are some.
    delete_markers: Arc<AtomicU64>,
    /// Makes delete marker keys unique within one `flushed_through`.
    delete_marker_nonce: AtomicU64,
    /// The markers kept when the WAL was opened: deletes from before this
    /// process, which a restart replays.
    markers_at_open: Vec<DeleteMarker>,
    /// `(seq, encoded bytes)` of entries written by this process and not yet
    /// truncated, oldest first: what a byte-bounded margin is measured in.
    sizes: Arc<std::sync::Mutex<std::collections::VecDeque<(u64, u64)>>>,
    arrow_cache: Arc<WalArrowCache>,
    wal_format: WalFormat,
    arrow_wal_enabled: bool,
    compress: bool,
}

#[derive(Debug, Clone)]
pub struct RocksDbWalOptions {
    pub wal_format: WalFormat,
    pub arrow_wal_enabled: bool,
    /// Compress `bincode` entries (`storage.wal_compression`).
    pub compress: bool,
}

impl Default for RocksDbWalOptions {
    fn default() -> Self {
        Self {
            wal_format: WalFormat::Bincode,
            arrow_wal_enabled: true,
            compress: true,
        }
    }
}

impl RocksDbWal {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, HyperbytedbError> {
        Self::open_with_options(path, RocksDbWalOptions::default())
    }

    pub fn open_with_options<P: AsRef<Path>>(
        path: P,
        options: RocksDbWalOptions,
    ) -> Result<Self, HyperbytedbError> {
        // The WAL is a sequential write/scan workload — point lookups are
        // rare and the data is short-lived (truncated as soon as it lands
        // in a parquet flush). A small block cache is sufficient because
        // the OS page cache covers warm reads. The dominant cost is
        // memtable footprint, which we bound at 4 × 64 MiB = 256 MiB per
        // CF — large enough to absorb tens of seconds of bursty ingest at
        // our peak rates without forcing a flush, and to give the
        // group-commit batcher in `BatchingWal` enough headroom to
        // coalesce many concurrent appenders into a single
        // `db.write(WriteBatch)`.
        let cache = Cache::new_lru_cache(16 * 1024 * 1024);
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_block_cache(&cache);
        block_opts.set_block_size(16 * 1024);

        // `available_parallelism` reports logical CPUs (e.g. 48 on a
        // many-core ingest box). We previously capped background-jobs at
        // 8, which floored compaction/flush throughput on large hosts and
        // produced write stalls under sustained ingest. The cap is gone
        // — RocksDB only spawns background work when there's actually a
        // job to run, so giving it the full parallelism budget costs
        // nothing at idle and unblocks tail latency at peak.
        let parallelism = std::thread::available_parallelism()
            .map(|n| n.get() as i32)
            .unwrap_or(4)
            .max(2);

        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        // Compressed, though WAL entries live only until the next flush: the
        // bytes written are what a node is bound by on a shared disk. With
        // no compression (ec65682, to save the ~9% of CPU ZSTD compaction
        // took) n3's NVMe ran 69-75% busy at 490-540 MB/s for 6 nodes and
        // writes fell to 0.72-1.02M points/s with ~1M forwards refused at
        // capacity per run; compressed, 32-34% busy at 320-340 MB/s and
        // 1.47-1.51M points/s (interleaved A/B, fresh 6-node clusters).
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        opts.set_bottommost_compression_type(rocksdb::DBCompressionType::Zstd);
        opts.set_block_based_table_factory(&block_opts);
        // 64 MiB memtable × 4 = 256 MiB worst-case footprint. The bigger
        // memtable lets concurrent appenders accumulate writes for longer
        // before a flush, and 4 buffers (vs the old 2) means we don't
        // stall the writer when one memtable is being flushed.
        opts.set_write_buffer_size(64 * 1024 * 1024);
        opts.set_max_write_buffer_number(4);
        // Wait until at least 2 memtables are full before merging+flushing,
        // which produces fewer, larger SSTs and reduces L0 file count.
        opts.set_min_write_buffer_number_to_merge(2);
        // Group-commit + concurrent memtable writers. Lets RocksDB overlap WAL
        // append with memtable insert under load — biggest single-write win on
        // the hot WAL path. Concurrent memtable write is required for
        // pipelined write to actually parallelize writers.
        opts.set_enable_pipelined_write(true);
        opts.set_allow_concurrent_memtable_write(true);
        opts.set_enable_write_thread_adaptive_yield(true);
        // Background compaction / flush threads. We expose the full host
        // parallelism here; previously this was clamped at 8 which choked
        // compaction on 48-core ingest hosts and produced write stalls.
        opts.increase_parallelism(parallelism);
        opts.set_max_background_jobs(parallelism);
        // Leveled compaction with dynamic level sizes self-tunes the
        // L1..Ln byte budgets based on the current bottom-level size,
        // which keeps space-amplification in the ~1.1x range without
        // manual retuning as ingest rate changes.
        opts.set_level_compaction_dynamic_level_bytes(true);
        // 64 MiB SSTs strike a balance between merge cost (smaller is
        // cheaper to rewrite) and metadata overhead (larger means fewer
        // open file handles + faster scans).
        opts.set_target_file_size_base(64 * 1024 * 1024);
        opts.set_max_bytes_for_level_base(512 * 1024 * 1024);
        // Hint the OS to fsync in 1 MiB chunks instead of dumping a whole
        // SST/WAL at once, which smooths write latency tails.
        opts.set_bytes_per_sync(1024 * 1024);
        opts.set_wal_bytes_per_sync(1024 * 1024);
        // Cap RocksDB's own WAL footprint and rotation noise. Bumped
        // alongside the bigger memtable budget so a single rotation
        // covers a full memtable's worth of writes.
        opts.set_max_total_wal_size(512 * 1024 * 1024);
        opts.set_keep_log_file_num(10);
        // Bound open SSTs explicitly so file-descriptor pressure doesn't
        // surprise ops on hosts with low ulimits. -1 (the default) is
        // unbounded.
        opts.set_max_open_files(1024);

        let mut wal_cf_opts = Options::default();
        wal_cf_opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        wal_cf_opts.set_bottommost_compression_type(rocksdb::DBCompressionType::Zstd);
        wal_cf_opts.set_block_based_table_factory(&block_opts);
        wal_cf_opts.set_write_buffer_size(64 * 1024 * 1024);
        wal_cf_opts.set_max_write_buffer_number(4);
        wal_cf_opts.set_min_write_buffer_number_to_merge(2);
        wal_cf_opts.set_level_compaction_dynamic_level_bytes(true);
        wal_cf_opts.set_target_file_size_base(64 * 1024 * 1024);
        wal_cf_opts.set_max_bytes_for_level_base(512 * 1024 * 1024);
        let wal_meta_cf_opts = Options::default();
        #[cfg(madsim)]
        {
            crate::adapters::sim_rocksdb::track(path.as_ref(), &mut opts);
            crate::adapters::sim_rocksdb::tune(&mut wal_cf_opts);
        }

        let cfs = vec![
            ColumnFamilyDescriptor::new(WAL_CF, wal_cf_opts),
            ColumnFamilyDescriptor::new(WAL_META_CF, wal_meta_cf_opts),
        ];

        // RocksDB replays its log files on open, before anything else is
        // logged. Say how much, so a slow start, or one killed for memory
        // during replay (#129), can be told apart from a hang.
        let replay_bytes = rocksdb_log_bytes(path.as_ref());
        tracing::info!(
            wal_dir = %path.as_ref().display(),
            replay_mib = replay_bytes / (1024 * 1024),
            "opening the WAL; replaying its RocksDB logs"
        );
        let opened_at = std::time::Instant::now();
        let db = DB::open_cf_descriptors(&opts, path, cfs)
            .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;
        tracing::info!(
            elapsed_ms = opened_at.elapsed().as_millis() as u64,
            "WAL opened"
        );

        Self::migrate_legacy_entries(&db)?;

        let db = Arc::new(db);

        // Recover the last assigned sequence. Prefer the actual tail of the
        // WAL CF (cheap: one reverse-iterator step) so we no longer need to
        // write `last_seq` on every append. Fall back to the persisted meta
        // value, which is updated on truncate, for the case where the WAL CF
        // is empty after a `truncate_before` of every entry.
        let seq = {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;
            let mut iter = db.iterator_cf(&wal_cf, IteratorMode::End);
            match iter.next() {
                Some(Ok((key, _))) if key.len() == 8 => be_bytes_to_u64(&key),
                Some(Err(e)) => {
                    return Err(HyperbytedbError::Wal(
                        crate::error::ChainedError::from_error(e),
                    ));
                }
                _ => {
                    let wal_meta_cf = db.cf_handle(WAL_META_CF).ok_or_else(|| {
                        HyperbytedbError::Wal("wal_meta column family not found".into())
                    })?;
                    match db.get_cf(&wal_meta_cf, LAST_SEQ_KEY) {
                        Ok(Some(v)) if v.len() == 8 => be_bytes_to_u64(&v),
                        Ok(_) => 0,
                        Err(e) => {
                            return Err(HyperbytedbError::Wal(
                                crate::error::ChainedError::from_error(e),
                            ));
                        }
                    }
                }
            }
        };

        // The oldest entry left, or past the last one: no entry below it.
        let first = {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;
            let mut iter = db.iterator_cf(&wal_cf, IteratorMode::Start);
            match iter.next() {
                Some(Ok((key, _))) if key.len() == 8 => be_bytes_to_u64(&key),
                Some(Err(e)) => {
                    return Err(HyperbytedbError::Wal(
                        crate::error::ChainedError::from_error(e),
                    ));
                }
                _ => seq.saturating_add(1),
            }
        };

        let markers_at_open = read_delete_markers(&db)?;
        let delete_markers = markers_at_open.len() as u64;

        Ok(Self {
            db,
            seq: Arc::new(AtomicU64::new(seq)),
            // Only the flush truncates, so every entry below the oldest one
            // left was flushed.
            flushed_through: AtomicU64::new(first.saturating_sub(1)),
            flush_request: tokio::sync::Notify::new(),
            truncated_through: Arc::new(AtomicU64::new(first)),
            range_deletes_unflushed: Arc::new(AtomicU64::new(0)),
            delete_markers: Arc::new(AtomicU64::new(delete_markers)),
            markers_at_open,
            delete_marker_nonce: AtomicU64::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos() as u64),
            ),
            sizes: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
            arrow_cache: Arc::new(WalArrowCache::new()),
            wal_format: options.wal_format,
            arrow_wal_enabled: options.arrow_wal_enabled,
            compress: options.compress,
            versions: VersionClock::default(),
        })
    }

    pub fn wal_format(&self) -> WalFormat {
        self.wal_format
    }

    /// Whether `bincode` entries are written compressed.
    pub fn compresses(&self) -> bool {
        self.compress
    }

    pub fn arrow_wal_enabled(&self) -> bool {
        self.arrow_wal_enabled
    }

    pub fn arrow_cache(&self) -> Arc<WalArrowCache> {
        Arc::clone(&self.arrow_cache)
    }

    /// Rewrite any WAL entries that predate the `origin_node_id` field.
    ///
    /// Bincode is positional, so old 3-field entries cannot be deserialized as
    /// the current 4-field `WalEntry`. We detect them by trying the current
    /// layout first; on failure we decode the legacy 3-field shape, append
    /// `origin_node_id: 0`, re-serialize, and overwrite the key in-place.
    /// After this runs every entry matches the current schema.
    ///
    /// Only the oldest entry is checked before scanning: the format only moves
    /// forward, so if it is current, so is everything after it. Scanning and
    /// decoding every entry on every open took longer than the 10-minute
    /// startup probe on n3 (a 72 GB WAL), and the pod restarted forever.
    fn migrate_legacy_entries(db: &DB) -> Result<(), HyperbytedbError> {
        let wal_cf = db
            .cf_handle(WAL_CF)
            .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;
        let current = |value: &[u8]| {
            (value.len() >= 4 && &value[..4] == b"HBWA") || decode_entry(value).is_ok()
        };
        match db.iterator_cf(&wal_cf, IteratorMode::Start).next() {
            None => return Ok(()),
            Some(Ok((_, value))) if current(&value) => return Ok(()),
            Some(Err(e)) => {
                return Err(HyperbytedbError::Wal(
                    crate::error::ChainedError::from_error(e),
                ));
            }
            Some(Ok(_)) => {}
        }

        #[derive(serde::Deserialize)]
        struct LegacyWalEntry {
            database: String,
            retention_policy: String,
            points: Vec<Point>,
        }

        let mut batch = WriteBatch::default();
        let mut migrated = 0u64;

        let iter = db.iterator_cf_opt(
            &wal_cf,
            rocksdb::ReadOptions::default(),
            IteratorMode::Start,
        );

        for item in iter {
            let (key, value) =
                item.map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;

            if current(&value) {
                continue;
            }

            let legacy: LegacyWalEntry = bincode::deserialize(&value).map_err(|e| {
                HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                    "corrupt WAL entry",
                    e,
                ))
            })?;

            let upgraded = WalEntry {
                database: legacy.database,
                retention_policy: legacy.retention_policy,
                points: legacy.points,
                origin_node_id: 0,
                version: 0,
            };

            let new_value = bincode::serialize(&upgraded).map_err(|e| {
                HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                    "re-serialize WAL entry",
                    e,
                ))
            })?;

            batch.put_cf(&wal_cf, &key, &new_value);
            migrated += 1;
        }

        if migrated > 0 {
            db.write(batch)
                .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;
            tracing::info!(migrated, "migrated legacy WAL entries to current schema");
        }

        Ok(())
    }

    /// Synchronous group-commit append for the dedicated WAL writer thread.
    #[cfg(test)]
    pub fn append_batch_sync(&self, entries: Vec<WalEntry>) -> Result<Vec<u64>, HyperbytedbError> {
        let bundles: Vec<WalAppendBundle> = entries
            .into_iter()
            .map(|entry| WalAppendBundle {
                entry,
                prepared: None,
                columnar: None,
            })
            .collect();
        self.append_bundle_batch_sync(bundles)
    }

    /// Synchronous group-commit append with optional prepared Arrow slots.
    pub fn append_bundle_batch_sync(
        &self,
        bundles: Vec<WalAppendBundle>,
    ) -> Result<Vec<u64>, HyperbytedbError> {
        let pre_encoded = vec![None; bundles.len()];
        self.append_bundle_batch_sync_encoded(bundles, pre_encoded)
    }

    /// Like [`Self::append_bundle_batch_sync`] but with durable WAL values
    /// pre-encoded off the writer thread — one `Option<Vec<u8>>` per bundle,
    /// parallel to `bundles`. `None` entries are encoded inline as before.
    ///
    /// Moving the (bincode) serialization onto the parallel request tasks keeps
    /// the single group-commit writer from becoming a per-point serialization
    /// bottleneck under high ingest concurrency.
    pub fn append_bundle_batch_sync_encoded(
        &self,
        bundles: Vec<WalAppendBundle>,
        pre_encoded: Vec<Option<Vec<u8>>>,
    ) -> Result<Vec<u64>, HyperbytedbError> {
        write_bundle_batch(
            &self.db,
            &self.seq,
            &self.sizes,
            &self.arrow_cache,
            self.wal_format,
            self.arrow_wal_enabled,
            self.compress,
            bundles,
            pre_encoded,
        )
    }
}

type EntrySizes = std::sync::Mutex<std::collections::VecDeque<(u64, u64)>>;

#[allow(clippy::too_many_arguments)]
fn write_bundle_batch(
    db: &DB,
    seq: &Arc<AtomicU64>,
    sizes: &EntrySizes,
    arrow_cache: &WalArrowCache,
    wal_format: WalFormat,
    arrow_wal_enabled: bool,
    compress: bool,
    mut bundles: Vec<WalAppendBundle>,
    mut pre_encoded: Vec<Option<Vec<u8>>>,
) -> Result<Vec<u64>, HyperbytedbError> {
    if bundles.is_empty() {
        return Ok(Vec::new());
    }

    let count = bundles.len() as u64;
    let first_seq = seq.fetch_add(count, Ordering::Relaxed) + 1;
    let wal_cf = db
        .cf_handle(WAL_CF)
        .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;

    let mut wb = WriteBatch::default();
    let mut seqs = Vec::with_capacity(bundles.len());
    let mut lens = Vec::with_capacity(bundles.len());
    let mut prepared_slots = Vec::with_capacity(bundles.len());

    for (i, bundle) in bundles.iter_mut().enumerate() {
        let wal_seq = first_seq + i as u64;
        // ArrowIpc embeds the batch in the durable value, so its ingest_seq
        // column must be patched before encoding. Bincode slots are cached
        // unpatched and patched in `take_prepared_range` instead: the patch is
        // O(rows) and this loop runs on the single group-commit writer thread
        // (the measured ingest bottleneck), while the flush consumer has
        // plenty of headroom.
        if wal_format == WalFormat::ArrowIpc
            && let Some(ref mut slot) = bundle.prepared
        {
            // The first row's `ingest_seq`: see `WalEntry::version`.
            slot.patch_all_ingest_seqs(match bundle.entry.version {
                0 => wal_seq,
                version => version,
            })?;
        }

        // Prefer bytes serialized off the writer thread; fall back to encoding
        // inline (e.g. ArrowIpc, whose payload depends on the assigned seq).
        let value = match pre_encoded.get_mut(i).and_then(|slot| slot.take()) {
            Some(bytes) => bytes,
            None => wal_ipc::encode_wal_value(wal_format, compress, bundle)?,
        };
        lens.push(value.len() as u64);
        wb.put_cf(&wal_cf, u64_to_be_bytes(wal_seq), value);
        seqs.push(wal_seq);
        prepared_slots.push(bundle.prepared.take());
    }

    db.write(wb)
        .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;
    if let Ok(mut sizes) = sizes.lock() {
        sizes.extend(seqs.iter().copied().zip(lens));
    }

    if arrow_wal_enabled {
        for ((wal_seq, slot), bundle) in seqs.iter().zip(prepared_slots).zip(&bundles) {
            if let Some(slot) = slot {
                arrow_cache.set_version(*wal_seq, bundle.entry.version);
                arrow_cache.insert(*wal_seq, slot);
            }
        }
    }

    Ok(seqs)
}

#[async_trait]
impl WalPort for RocksDbWal {
    async fn append(&self, entry: WalEntry) -> Result<u64, HyperbytedbError> {
        self.append_bundle(WalAppendBundle {
            entry,
            prepared: None,
            columnar: None,
        })
        .await
    }

    async fn append_bundle(&self, bundle: WalAppendBundle) -> Result<u64, HyperbytedbError> {
        let db = Arc::clone(&self.db);
        let seq = Arc::clone(&self.seq);
        let sizes = Arc::clone(&self.sizes);
        let arrow_cache = Arc::clone(&self.arrow_cache);
        let wal_format = self.wal_format;
        let arrow_wal_enabled = self.arrow_wal_enabled;
        let compress = self.compress;

        let result = tokio::task::spawn_blocking(move || {
            write_bundle_batch(
                &db,
                &seq,
                &sizes,
                &arrow_cache,
                wal_format,
                arrow_wal_enabled,
                compress,
                vec![bundle],
                vec![None],
            )
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL append task panicked",
                e,
            ))
        })?;

        match result {
            Ok(seqs) => {
                let seq = *seqs.first().unwrap_or(&0);
                Ok(seq)
            }
            Err(e) => Err(e),
        }
    }

    fn arrow_wal_enabled(&self) -> bool {
        self.arrow_wal_enabled
    }

    fn reserve_version(&self, rows: u64) -> u64 {
        self.versions.reserve(rows)
    }

    fn observe_version(&self, version: u64) {
        self.versions.observe(version);
    }

    async fn take_prepared_range(
        &self,
        from: u64,
        to_inclusive: u64,
        max_entries: usize,
    ) -> Result<Option<Vec<(u64, PreparedWalSlot)>>, HyperbytedbError> {
        if !self.arrow_wal_enabled {
            return Ok(None);
        }
        let Some(mut slots) = self.arrow_cache.take_range(from, to_inclusive, max_entries) else {
            return Ok(None);
        };
        // Bincode-format slots are cached with relative ingest_seq offsets (see
        // `write_bundle_batch`); assign the absolute sequences here on the
        // flush path. ArrowIpc slots were already patched before encoding.
        if self.wal_format == WalFormat::Bincode {
            for (seq, slot) in &mut slots {
                let version = self.arrow_cache.take_version(*seq);
                slot.patch_all_ingest_seqs(version.unwrap_or(*seq))?;
            }
        }
        Ok(Some(slots))
    }

    async fn next_prepared_seq(&self, from: u64) -> Result<Option<u64>, HyperbytedbError> {
        if !self.arrow_wal_enabled {
            return Ok(None);
        }
        Ok(self.arrow_cache.next_seq_at_or_after(from))
    }

    async fn read_from(&self, sequence: u64) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError> {
        self.read_range(sequence, usize::MAX).await
    }

    async fn read_range(
        &self,
        from: u64,
        max_entries: usize,
    ) -> Result<Vec<(u64, WalEntry)>, HyperbytedbError> {
        let db = self.db.clone();
        let wal_format = self.wal_format;
        let arrow_cache = self.arrow_cache.clone();
        let arrow_wal_enabled = self.arrow_wal_enabled;

        tokio::task::spawn_blocking(move || {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;

            let mut results = Vec::new();
            let mut read_bytes = 0usize;
            let start_key = u64_to_be_bytes(from);
            let mode = IteratorMode::From(&start_key, Direction::Forward);

            let iter = db.iterator_cf_opt(&wal_cf, rocksdb::ReadOptions::default(), mode);

            for item in iter {
                if results.len() >= max_entries || read_bytes >= READ_MAX_BYTES {
                    break;
                }
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
                if key.len() != 8 {
                    return Err(HyperbytedbError::Wal(
                        format!("invalid WAL key length: expected 8, got {}", key.len()).into(),
                    ));
                }
                let seq = be_bytes_to_u64(&key);
                let (prepared, entry) = wal_ipc::decode_wal_value(wal_format, &value)?;
                // A columnar entry is 16 bytes a row until it is decoded, and
                // a compressed one a fraction of its decoded size.
                read_bytes += crate::domain::wal::decoded_len(&value)
                    .max(entry.points.len() * crate::domain::point_codec::POINT_ENCODED_SIZE_HINT);
                if arrow_wal_enabled && let Some(slot) = prepared {
                    arrow_cache.insert(seq, slot);
                }
                results.push((seq, entry));
            }

            Ok(results)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL read task panicked",
                e,
            ))
        })?
    }

    async fn truncate_before(&self, sequence: u64) -> Result<(), HyperbytedbError> {
        self.arrow_cache.truncate_before(sequence);
        if let Ok(mut sizes) = self.sizes.lock() {
            while sizes.front().is_some_and(|(s, _)| *s < sequence) {
                sizes.pop_front();
            }
        }
        let db = self.db.clone();
        // Snapshot the high-water-mark *before* the delete so a fully-
        // truncated WAL CF can still recover the last assigned seq from
        // wal_meta on the next open.
        let last_seq = self.seq.load(Ordering::Relaxed);
        let truncated_through = Arc::clone(&self.truncated_through);
        let range_deletes_unflushed = Arc::clone(&self.range_deletes_unflushed);
        let delete_markers = Arc::clone(&self.delete_markers);

        tokio::task::spawn_blocking(move || {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;
            let wal_meta_cf = db
                .cf_handle(WAL_META_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal_meta column family not found".into()))?;

            // Only what is new since the last truncation. Every flush used to
            // write a range delete over [0, sequence): on a quiet node the
            // memtable never fills, so a week of flushes left thousands of
            // overlapping range deletes in it, and replaying them on the next
            // open takes time and memory quadratic in their number (5,000:
            // 10 s and 1.8 GB; n3's shared pool needed 11 GiB and was
            // OOM-killed at 4 GiB for 19 hours). A few entries take point
            // deletes, which cost nothing to replay; a range delete is kept
            // for many, and the memtable is flushed before range deletes
            // pile up in it.
            let from = truncated_through.load(Ordering::Acquire);
            if sequence <= from {
                return Ok(());
            }
            let mut batch = WriteBatch::default();
            let ranged = sequence - from > TRUNCATE_POINT_DELETES_MAX;
            if ranged {
                batch.delete_range_cf(&wal_cf, u64_to_be_bytes(from), u64_to_be_bytes(sequence));
            } else {
                for s in from..sequence {
                    batch.delete_cf(&wal_cf, u64_to_be_bytes(s));
                }
            }
            batch.put_cf(&wal_meta_cf, LAST_SEQ_KEY, u64_to_be_bytes(last_seq));
            // A marker is needed while an entry up to its `flushed_through`
            // is left to flush again.
            let mut markers_dropped = 0u64;
            if delete_markers.load(Ordering::Acquire) > 0 {
                for (key, marker) in read_delete_marker_entries(&db)? {
                    if marker.flushed_through < sequence {
                        batch.delete_cf(&wal_meta_cf, key);
                        markers_dropped += 1;
                    }
                }
            }
            db.write(batch)
                .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))?;
            if markers_dropped > 0 {
                delete_markers.fetch_sub(markers_dropped, Ordering::AcqRel);
            }
            truncated_through.fetch_max(sequence, Ordering::AcqRel);
            if ranged
                && range_deletes_unflushed.fetch_add(1, Ordering::AcqRel) + 1
                    >= RANGE_DELETES_PER_MEMTABLE
            {
                db.flush_cf(&wal_cf).map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
                range_deletes_unflushed.store(0, Ordering::Release);
            }
            Ok(())
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL truncate task panicked",
                e,
            ))
        })?
    }

    async fn last_sequence(&self) -> Result<u64, HyperbytedbError> {
        Ok(self.seq.load(Ordering::Relaxed))
    }

    fn skip_to(&self, sequence: u64) {
        self.seq
            .fetch_max(sequence.saturating_sub(1), Ordering::Relaxed);
    }

    fn flushed_through(&self) -> u64 {
        self.flushed_through.load(Ordering::Acquire)
    }

    fn request_flush(&self) {
        self.flush_request.notify_one();
    }

    async fn flush_requested(&self) {
        self.flush_request.notified().await;
    }

    fn set_flushed_through(&self, sequence: u64) {
        self.flushed_through.store(sequence, Ordering::Release);
    }

    async fn record_delete(&self, marker: &DeleteMarker) -> Result<(), HyperbytedbError> {
        let mut key = DELETE_MARKER_PREFIX.to_vec();
        key.extend_from_slice(&u64_to_be_bytes(marker.flushed_through));
        key.extend_from_slice(&u64_to_be_bytes(
            self.delete_marker_nonce.fetch_add(1, Ordering::Relaxed),
        ));
        let value = serde_json::to_vec(marker).map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "encode delete marker",
                e,
            ))
        })?;
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let wal_meta_cf = db
                .cf_handle(WAL_META_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal_meta column family not found".into()))?;
            db.put_cf(&wal_meta_cf, key, value)
                .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL delete marker task panicked",
                e,
            ))
        })??;
        self.delete_markers.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn delete_markers(&self) -> Result<Vec<DeleteMarker>, HyperbytedbError> {
        // Truncated past: no entry up to it is left to flush again.
        let truncated_through = self.truncated_through.load(Ordering::Acquire);
        Ok(self
            .markers_at_open
            .iter()
            .filter(|m| m.flushed_through >= truncated_through)
            .cloned()
            .collect())
    }

    fn flushed_margin_start(&self, through: u64, max_bytes: u64) -> u64 {
        let Ok(sizes) = self.sizes.lock() else {
            return through;
        };
        let mut kept = 0u64;
        let mut start = through;
        for &(seq, len) in sizes.iter().rev().skip_while(|(s, _)| *s > through) {
            if kept + len > max_bytes {
                return seq;
            }
            kept += len;
            start = seq.saturating_sub(1);
        }
        // Every entry this process wrote fits; older ones, of unknown size, go.
        start
    }

    async fn flush_wal(&self) -> Result<(), HyperbytedbError> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            db.flush_wal(true)
                .map_err(|e| HyperbytedbError::Wal(crate::error::ChainedError::from_error(e)))
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL flush panicked",
                e,
            ))
        })?
    }

    async fn kept_delete_markers(&self) -> Result<Vec<DeleteMarker>, HyperbytedbError> {
        if self.delete_markers.load(Ordering::Acquire) == 0 {
            return Ok(Vec::new());
        }
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || read_delete_markers(&db))
            .await
            .map_err(|e| {
                HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                    "WAL delete marker task panicked",
                    e,
                ))
            })?
    }

    async fn purge_database(&self, database: &str) -> Result<(), HyperbytedbError> {
        self.arrow_cache.purge_database(database);
        let db = self.db.clone();
        let wal_format = self.wal_format;
        let database = database.to_string();
        tokio::task::spawn_blocking(move || {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;

            let mut batch = WriteBatch::default();
            let iter = db.iterator_cf_opt(
                &wal_cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::Start,
            );
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
                if key.len() != 8 {
                    continue;
                }
                let (_, entry) = wal_ipc::decode_wal_value(wal_format, &value)?;
                if entry.database == database {
                    batch.delete_cf(&wal_cf, key);
                }
            }
            if !batch.is_empty() {
                db.write(batch).map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
            }
            Ok(())
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL purge task panicked",
                e,
            ))
        })?
    }
    async fn purge_measurement(
        &self,
        database: &str,
        retention_policy: &str,
        measurement: &str,
    ) -> Result<(), HyperbytedbError> {
        self.arrow_cache
            .purge_measurement(database, retention_policy, measurement);
        let db = self.db.clone();
        let wal_format = self.wal_format;
        let compress = self.compress;
        let database = database.to_string();
        let retention_policy = retention_policy.to_string();
        let measurement = measurement.to_string();
        tokio::task::spawn_blocking(move || {
            let wal_cf = db
                .cf_handle(WAL_CF)
                .ok_or_else(|| HyperbytedbError::Wal("wal column family not found".into()))?;

            let mut batch = WriteBatch::default();
            let iter = db.iterator_cf_opt(
                &wal_cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::Start,
            );
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
                if key.len() != 8 {
                    continue;
                }
                let (slot, mut entry) = wal_ipc::decode_wal_value(wal_format, &value)?;
                if entry.database != database || entry.retention_policy != retention_policy {
                    continue;
                }
                let before = entry.points.len();
                entry.points.retain(|p| p.measurement != measurement);
                let slot = slot.map(|mut s| {
                    s.measurements.retain(|m| m.measurement != measurement);
                    s
                });
                let slot_changed = slot.is_some() && entry.points.len() != before;
                if entry.points.len() == before && !slot_changed {
                    continue;
                }
                let bundle = WalAppendBundle {
                    entry,
                    prepared: slot,
                    columnar: None,
                };
                let bytes = wal_ipc::encode_wal_value(wal_format, compress, &bundle)?;
                batch.put_cf(&wal_cf, key, bytes);
            }
            if !batch.is_empty() {
                db.write(batch).map_err(|e| {
                    HyperbytedbError::Wal(crate::error::ChainedError::from_error(e))
                })?;
            }
            Ok(())
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Wal(crate::error::ChainedError::with_context(
                "WAL purge task panicked",
                e,
            ))
        })?
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow::array::UInt64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use tempfile::TempDir;

    use super::*;
    use crate::domain::point::{FieldValue, Point};

    fn cpu_entry(points: usize) -> WalEntry {
        WalEntry {
            database: "db".into(),
            retention_policy: "autogen".into(),
            points: (0..points)
                .map(|i| Point {
                    measurement: "cpu".into(),
                    tags: [("host".to_string(), format!("h{i}"))].into(),
                    fields: [("v".to_string(), FieldValue::Float(1.0))].into(),
                    timestamp: i as i64,
                    series_id_cache: Default::default(),
                })
                .collect(),
            origin_node_id: 0,
            version: 0,
        }
    }

    /// Only the flush truncates the WAL, so every entry below the oldest one
    /// left was flushed. A reopened WAL says so: a DELETE on a restarted
    /// node waits for `flushed_through` to reach `last_sequence`, and with
    /// nothing left to flush it waited its full 15 s every time.
    #[tokio::test]
    async fn a_reopened_wal_reports_truncated_entries_flushed() {
        let dir = TempDir::new().unwrap();
        {
            let wal = RocksDbWal::open(dir.path()).unwrap();
            for _ in 0..5 {
                wal.append(cpu_entry(1)).await.unwrap();
            }
            wal.truncate_before(4).await.unwrap();
        }
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert_eq!(wal.flushed_through(), 3);
        // All flushed and truncated: caught up with the last sequence.
        wal.truncate_before(6).await.unwrap();
        drop(wal);
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert_eq!(wal.flushed_through(), wal.last_sequence().await.unwrap());
        assert_eq!(wal.flushed_through(), 5);
    }

    fn delete_marker(flushed_through: u64) -> DeleteMarker {
        DeleteMarker {
            flushed_through,
            database: "db".into(),
            retention_policy: "autogen".into(),
            measurement: "cpu".into(),
            predicate: "`host` = 'a'".into(),
        }
    }

    /// A restart replays a delete while an entry up to its `flushed_through`
    /// is left to flush again, and not after.
    #[tokio::test]
    async fn delete_markers_outlive_a_reopen_until_truncated_past() {
        let dir = TempDir::new().unwrap();
        {
            let wal = RocksDbWal::open(dir.path()).unwrap();
            for _ in 0..5 {
                wal.append(cpu_entry(1)).await.unwrap();
            }
            wal.record_delete(&delete_marker(4)).await.unwrap();
            wal.record_delete(&delete_marker(2)).await.unwrap();
            wal.record_delete(&delete_marker(2)).await.unwrap();
        }
        let wal = RocksDbWal::open(dir.path()).unwrap();
        let kept: Vec<u64> = wal
            .delete_markers()
            .unwrap()
            .iter()
            .map(|m| m.flushed_through)
            .collect();
        assert_eq!(kept, vec![2, 2, 4]);
        assert_eq!(wal.delete_markers().unwrap()[0], delete_marker(2));

        // Entry 2 is still there: both markers at 2 stay.
        wal.truncate_before(2).await.unwrap();
        assert_eq!(wal.delete_markers().unwrap().len(), 3);
        wal.truncate_before(3).await.unwrap();
        drop(wal);
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert_eq!(wal.delete_markers().unwrap(), vec![delete_marker(4)]);
        // One recorded since the open is not replayed by this process.
        wal.record_delete(&delete_marker(5)).await.unwrap();
        assert_eq!(wal.delete_markers().unwrap(), vec![delete_marker(4)]);
        wal.truncate_before(6).await.unwrap();
        assert!(wal.delete_markers().unwrap().is_empty());
        drop(wal);
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert!(wal.delete_markers().unwrap().is_empty());
    }

    fn memtable_counts(wal: &RocksDbWal) -> (u64, u64) {
        let cf = wal.db.cf_handle(WAL_CF).unwrap();
        let get = |p: &str| wal.db.property_int_value_cf(&cf, p).unwrap().unwrap();
        (
            get("rocksdb.num-entries-active-mem-table"),
            get("rocksdb.num-deletes-active-mem-table"),
        )
    }

    /// A quiet node flushes a few entries at a time. Each truncation used to
    /// add a range delete over [0, seq) to a memtable that never filled; a
    /// week of them took 11 GiB and minutes to replay on open (n3's shared
    /// pool, OOM-killed for 19 hours). Small truncations are point deletes.
    #[tokio::test]
    async fn small_truncations_leave_no_range_deletes() {
        let dir = TempDir::new().unwrap();
        let wal = RocksDbWal::open(dir.path()).unwrap();
        let n = 2_000;
        for _ in 0..n {
            let seq = wal.append(cpu_entry(1)).await.unwrap();
            wal.truncate_before(seq + 1).await.unwrap();
        }
        // Nothing flushed: the memtable holds the n appends, n point deletes
        // and, were there any, the range deletes.
        let (entries, deletes) = memtable_counts(&wal);
        assert_eq!(deletes, n);
        assert_eq!(entries - deletes - n, 0, "range deletes in the memtable");
        assert!(wal.read_from(0).await.unwrap().is_empty());
    }

    /// A truncation of many entries is one range delete, and the memtable is
    /// flushed before they pile up.
    #[tokio::test]
    async fn range_deletes_are_bounded_in_the_memtable() {
        let dir = TempDir::new().unwrap();
        let wal = RocksDbWal::open(dir.path()).unwrap();
        let many = TRUNCATE_POINT_DELETES_MAX + 1;
        let rounds = RANGE_DELETES_PER_MEMTABLE * 2 + 5;
        for _ in 0..rounds {
            let entries = (0..many).map(|_| cpu_entry(1)).collect();
            let seqs = wal.append_batch_sync(entries).unwrap();
            wal.truncate_before(seqs.last().unwrap() + 1).await.unwrap();
            assert!(
                wal.range_deletes_unflushed.load(Ordering::Acquire) < RANGE_DELETES_PER_MEMTABLE
            );
        }
        // Flushed twice: the memtable holds only the last 5 rounds.
        let (entries, deletes) = memtable_counts(&wal);
        assert_eq!(deletes, 0, "no point deletes for large truncations");
        assert_eq!(
            entries,
            5 * many + 5,
            "5 rounds of appends and their range deletes"
        );
        assert!(wal.read_from(0).await.unwrap().is_empty());
    }

    /// Truncation deletes exactly the entries below the sequence, also after
    /// a reopen, when it starts from the oldest entry left.
    #[tokio::test]
    async fn truncation_keeps_entries_at_and_above_the_sequence() {
        let dir = TempDir::new().unwrap();
        {
            let wal = RocksDbWal::open(dir.path()).unwrap();
            for _ in 0..10 {
                wal.append(cpu_entry(1)).await.unwrap();
            }
            wal.truncate_before(4).await.unwrap();
            wal.truncate_before(2).await.unwrap(); // behind: a no-op
            let left: Vec<u64> = wal
                .read_from(0)
                .await
                .unwrap()
                .into_iter()
                .map(|(s, _)| s)
                .collect();
            assert_eq!(left, (4..=10).collect::<Vec<_>>());
        }
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert_eq!(wal.truncated_through.load(Ordering::Acquire), 4);
        wal.truncate_before(8).await.unwrap();
        let left: Vec<u64> = wal
            .read_from(0)
            .await
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        assert_eq!(left, (8..=10).collect::<Vec<_>>());
        wal.truncate_before(11).await.unwrap();
        assert!(wal.read_from(0).await.unwrap().is_empty());
        drop(wal);
        // Empty: the next truncation starts past the last sequence.
        let wal = RocksDbWal::open(dir.path()).unwrap();
        assert_eq!(wal.last_sequence().await.unwrap(), 10);
        assert_eq!(wal.truncated_through.load(Ordering::Acquire), 11);
    }

    /// Opening a WAL looks at its oldest entry, not at every entry: decoding a
    /// 72 GB WAL on open outran a pod's startup probe, so it never started.
    /// An undecodable entry behind a current oldest one proves it: a full
    /// scan reports it as corrupt.
    #[tokio::test]
    async fn opening_a_wal_does_not_decode_every_entry() {
        let dir = TempDir::new().unwrap();
        {
            let wal = RocksDbWal::open(dir.path()).unwrap();
            wal.append(cpu_entry(3)).await.unwrap();
            let cf = wal.db.cf_handle(WAL_CF).unwrap();
            wal.db
                .put_cf(&cf, u64_to_be_bytes(1_000), b"not a wal entry")
                .unwrap();
        }
        RocksDbWal::open(dir.path()).expect("open must not decode every entry");
    }

    /// A WAL whose oldest entry predates `origin_node_id` is still migrated.
    #[tokio::test]
    async fn a_legacy_wal_is_still_migrated() {
        #[derive(serde::Serialize)]
        struct LegacyWalEntry {
            database: String,
            retention_policy: String,
            points: Vec<Point>,
        }
        let dir = TempDir::new().unwrap();
        {
            let wal = RocksDbWal::open(dir.path()).unwrap();
            let entry = cpu_entry(2);
            let legacy = bincode::serialize(&LegacyWalEntry {
                database: entry.database,
                retention_policy: entry.retention_policy,
                points: entry.points,
            })
            .unwrap();
            let cf = wal.db.cf_handle(WAL_CF).unwrap();
            wal.db.put_cf(&cf, u64_to_be_bytes(1), legacy).unwrap();
        }
        let wal = RocksDbWal::open(dir.path()).unwrap();
        let entries = wal.read_range(1, 8).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1.points.len(), 2);
        assert_eq!(entries[0].1.origin_node_id, 0);
    }

    fn seq_only_batch(n: usize) -> Arc<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ingest_seq",
            DataType::UInt64,
            false,
        )]));
        Arc::new(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(UInt64Array::from(
                    (0..n as u64).collect::<Vec<_>>(),
                ))],
            )
            .unwrap(),
        )
    }

    /// Two measurements (2 + 3 rows) so the per-measurement row offset is covered.
    fn relative_slot() -> PreparedWalSlot {
        let meas = |name: &str, n: usize| crate::domain::prepared_wal::PreparedMeasurementBatch {
            measurement: name.into(),
            table_name: format!("`db_autogen_{name}`"),
            series_table_name: format!("`db_autogen_{name}_series`"),
            batch: seq_only_batch(n),
            row_count: n,
            min_time: 1,
            max_time: n as i64,
            new_series_batch: None,
        };
        PreparedWalSlot {
            database: "db".into(),
            retention_policy: "autogen".into(),
            origin_node_id: 0,
            measurements: vec![meas("m1", 2), meas("m2", 3)],
        }
    }

    fn test_entry() -> WalEntry {
        let mut fields = BTreeMap::new();
        fields.insert("v".to_string(), FieldValue::Float(1.0));
        WalEntry {
            database: "db".into(),
            retention_policy: "autogen".into(),
            points: vec![Point {
                measurement: "m1".into(),
                tags: BTreeMap::new(),
                fields,
                timestamp: 1,
                series_id_cache: Default::default(),
            }],
            origin_node_id: 0,
            version: 0,
        }
    }

    fn assert_absolute_seqs(taken: &[(u64, PreparedWalSlot)]) {
        for (seq, slot) in taken {
            let mut row_offset = 0u64;
            for m in &slot.measurements {
                let col = m
                    .batch
                    .column_by_name("ingest_seq")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                for i in 0..col.len() {
                    assert_eq!(
                        col.value(i),
                        seq + row_offset + i as u64,
                        "measurement {} row {i} of slot seq {seq}",
                        m.measurement
                    );
                }
                row_offset += m.row_count as u64;
            }
        }
    }

    async fn append_and_take(wal: &RocksDbWal) -> Vec<(u64, PreparedWalSlot)> {
        let mut seqs = Vec::new();
        for _ in 0..2 {
            let bundle = WalAppendBundle {
                entry: test_entry(),
                prepared: Some(relative_slot()),
                columnar: None,
            };
            seqs.push(wal.append_bundle(bundle).await.unwrap());
        }
        let taken = wal
            .take_prepared_range(seqs[0], *seqs.last().unwrap(), 10)
            .await
            .unwrap()
            .expect("prepared slots cached");
        assert_eq!(taken.len(), 2);
        taken
    }

    /// Uncompressed WAL SSTs cost n3 ~40% of its write throughput at 6 nodes
    /// on a shared disk; see the comment at the compression settings.
    #[test]
    fn the_wal_column_family_is_compressed() {
        let tmp = TempDir::new().unwrap();
        drop(RocksDbWal::open(tmp.path()).unwrap());
        let options = std::fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("OPTIONS-"))
            .max_by_key(|e| e.file_name())
            .map(|e| std::fs::read_to_string(e.path()).unwrap())
            .expect("RocksDB writes an OPTIONS file");
        let wal = options
            .split("[CFOptions \"")
            .find(|section| section.starts_with("wal\""))
            .expect("wal column family section");
        // Whole lines: "compression=..." is a substring of
        // "bottommost_compression=...".
        let set = |line: &str| wal.lines().any(|l| l.trim() == line);
        assert!(set("compression=kLZ4Compression"), "{wal}");
        assert!(set("bottommost_compression=kZSTD"), "{wal}");
    }

    #[tokio::test]
    async fn bincode_slots_get_absolute_seqs_exactly_once_at_take() {
        let tmp = TempDir::new().unwrap();
        let wal = RocksDbWal::open(tmp.path()).unwrap();
        assert_eq!(wal.wal_format(), WalFormat::Bincode);
        assert_absolute_seqs(&append_and_take(&wal).await);
    }

    #[tokio::test]
    async fn arrow_ipc_slots_are_patched_at_write_not_double_patched_at_take() {
        let tmp = TempDir::new().unwrap();
        let wal = RocksDbWal::open_with_options(
            tmp.path(),
            RocksDbWalOptions {
                wal_format: WalFormat::ArrowIpc,
                arrow_wal_enabled: true,
                compress: true,
            },
        )
        .unwrap();
        assert_absolute_seqs(&append_and_take(&wal).await);
    }

    #[tokio::test]
    async fn a_large_backlog_is_read_a_bounded_page_at_a_time() {
        let tmp = TempDir::new().unwrap();
        let wal = RocksDbWal::open(tmp.path()).unwrap();
        // 1 MiB per entry, so the backlog is twice the per-read budget.
        let entries = 2 * READ_MAX_BYTES / (1 << 20);
        for _ in 0..entries {
            let mut entry = test_entry();
            entry.points[0]
                .fields
                .insert("blob".into(), FieldValue::String("x".repeat(1 << 20)));
            wal.append(entry).await.unwrap();
        }

        let first = wal.read_range(1, usize::MAX).await.unwrap();
        assert!(
            !first.is_empty() && first.len() < entries,
            "got {}",
            first.len()
        );

        // Paging until an empty read still returns every entry exactly once.
        let mut seen = first.len();
        let mut next = first.last().unwrap().0 + 1;
        loop {
            let page = wal.read_range(next, usize::MAX).await.unwrap();
            let Some((last, _)) = page.last() else { break };
            next = last + 1;
            seen += page.len();
        }
        assert_eq!(seen, entries);
    }

    #[tokio::test]
    async fn purge_database_removes_matching_wal_entries_and_cache() {
        let tmp = TempDir::new().unwrap();
        let wal = RocksDbWal::open(tmp.path()).unwrap();

        let mut other = test_entry();
        other.database = "keep".into();
        wal.append(other).await.unwrap();
        wal.append_bundle(WalAppendBundle {
            entry: test_entry(),
            prepared: Some(relative_slot()),
            columnar: None,
        })
        .await
        .unwrap();

        wal.purge_database("db").await.unwrap();

        let remaining = wal.read_from(1).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].1.database, "keep");
        assert!(
            wal.take_prepared_range(1, u64::MAX, 10)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// The startup log line counts only what RocksDB replays: its numbered
    /// `*.log` files, not its info `LOG` or the manifest.
    #[test]
    fn replay_size_counts_only_rocksdb_log_files() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("000031.log"), vec![0u8; 100]).unwrap();
        std::fs::write(dir.path().join("000036.log"), vec![0u8; 20]).unwrap();
        std::fs::write(dir.path().join("LOG"), vec![0u8; 50]).unwrap();
        std::fs::write(dir.path().join("MANIFEST-000005"), vec![0u8; 10]).unwrap();
        std::fs::write(dir.path().join("000040.sst"), vec![0u8; 7]).unwrap();
        assert_eq!(rocksdb_log_bytes(dir.path()), 120);
        assert_eq!(rocksdb_log_bytes(&dir.path().join("missing")), 0);
    }
}
