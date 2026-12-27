use async_trait::async_trait;
use parking_lot::RwLock;
use rocksdb::{BlockBasedOptions, Cache, ColumnFamilyDescriptor, IteratorMode, Options};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::domain::database::{Database, RetentionPolicy};
use crate::domain::point::FieldValue;
use crate::error::HyperbytedbError;
use crate::ports::metadata::{
    ContinuousQueryDef, MaterializedViewDef, MeasurementMeta, MetadataPort, StoredUser,
};

const META_CF: &str = "metadata";

fn db_key(name: &str) -> Vec<u8> {
    format!("db:{}", name).into_bytes()
}

fn meas_key(db: &str, rp: &str, name: &str) -> Vec<u8> {
    format!("meas:{}:{}:{}", db, rp, name).into_bytes()
}

fn meas_prefix(db: &str) -> Vec<u8> {
    format!("meas:{}:", db).into_bytes()
}

fn meas_rp_prefix(db: &str, rp: &str) -> Vec<u8> {
    format!("meas:{}:{}:", db, rp).into_bytes()
}

fn tag_val_prefix(db: &str, rp: &str, meas: Option<&str>) -> Vec<u8> {
    match meas {
        Some(m) => format!("tag_val:{}:{}:{}:", db, rp, m).into_bytes(),
        None => format!("tag_val:{}:{}:", db, rp).into_bytes(),
    }
}

fn tag_val_storage_key(
    db: &str,
    rp: &str,
    measurement: &str,
    tag_key: &str,
    tag_value: &str,
) -> String {
    format!(
        "tag_val:{}:{}:{}:{}:{}",
        db, rp, measurement, tag_key, tag_value
    )
}

/// In-memory `(db, rp, measurement, tag_key) → distinct value count`.
fn tag_count_cache_key(db: &str, rp: &str, measurement: &str, tag_key: &str) -> String {
    format!("{db}:{rp}:{measurement}:{tag_key}")
}

fn parse_tag_val_storage_key(key: &str) -> Option<(String, String, String, String)> {
    let rest = key.strip_prefix("tag_val:")?;
    let parts: Vec<&str> = rest.splitn(5, ':').collect();
    if parts.len() == 5 {
        Some((
            parts[0].to_string(),
            parts[1].to_string(),
            parts[2].to_string(),
            parts[3].to_string(),
        ))
    } else {
        None
    }
}

fn bump_tag_count_cache(
    counts: &mut HashMap<String, usize>,
    db: &str,
    rp: &str,
    measurement: &str,
    delta: usize,
    tag_key: &str,
) {
    if delta == 0 {
        return;
    }
    let ck = tag_count_cache_key(db, rp, measurement, tag_key);
    *counts.entry(ck).or_insert(0) += delta;
}

/// Adds newly stored tag values to their counts. Before the counts are
/// warmed, a count not in the cache is left out: it is computed from storage
/// when first asked for, and starting it here would cache a partial count.
fn bump_tag_counts_from_storage_keys(
    counts: &mut HashMap<String, usize>,
    storage_keys: &[String],
    warmed: bool,
) {
    let mut per_key: HashMap<String, usize> = HashMap::new();
    for key in storage_keys {
        if let Some((db, rp, meas, tag_key)) = parse_tag_val_storage_key(key) {
            let ck = tag_count_cache_key(&db, &rp, &meas, &tag_key);
            *per_key.entry(ck).or_insert(0) += 1;
        }
    }
    for (ck, delta) in per_key {
        if warmed {
            *counts.entry(ck).or_insert(0) += delta;
        } else if let Some(n) = counts.get_mut(&ck) {
            *n += delta;
        }
    }
}

/// Storage key for one series dimension row. RP-scoped because the physical
/// `<db>_<rp>_<measurement>_series` table is per-retention-policy. The id is a
/// fixed-width hex suffix so it never contains `:`.
fn series_storage_key(db: &str, rp: &str, measurement: &str, series_id: u64) -> String {
    format!("series:{db}:{rp}:{measurement}:{series_id:016x}")
}

fn series_prefix(db: &str, rp: &str, measurement: &str) -> String {
    format!("series:{db}:{rp}:{measurement}:")
}

/// The storage keys of the series this node has persisted, and how many each
/// measurement has. One structure so the counts cannot drift from the keys:
/// every insert, removal and reload goes through it. The API mirrors the
/// `HashSet` it replaces.
#[derive(Default)]
struct SeriesIndex {
    keys: HashSet<String>,
    /// `series_prefix(db, rp, measurement)` → keys with it.
    counts: HashMap<String, u64>,
}

impl SeriesIndex {
    /// The key's measurement prefix: everything up to its last `:` (the id
    /// is fixed-width hex, so it holds none).
    fn prefix_of(key: &str) -> &str {
        key.rfind(':').map_or(key, |i| &key[..=i])
    }

    fn contains(&self, key: &str) -> bool {
        self.keys.contains(key)
    }

    fn insert(&mut self, key: String) -> bool {
        let prefix = Self::prefix_of(&key).to_string();
        if !self.keys.insert(key) {
            return false;
        }
        *self.counts.entry(prefix).or_default() += 1;
        true
    }

    fn remove(&mut self, key: &str) -> bool {
        if !self.keys.remove(key) {
            return false;
        }
        Self::decrement(&mut self.counts, Self::prefix_of(key));
        true
    }

    fn retain(&mut self, mut keep: impl FnMut(&String) -> bool) {
        let counts = &mut self.counts;
        self.keys.retain(|k| {
            let kept = keep(k);
            if !kept {
                Self::decrement(counts, Self::prefix_of(k));
            }
            kept
        });
    }

    fn replace(&mut self, keys: HashSet<String>) {
        let mut counts: HashMap<String, u64> = HashMap::new();
        for k in &keys {
            *counts.entry(Self::prefix_of(k).to_string()).or_default() += 1;
        }
        self.keys = keys;
        self.counts = counts;
    }

    /// Series of the measurement whose prefix is `prefix`.
    fn count(&self, prefix: &str) -> u64 {
        self.counts.get(prefix).copied().unwrap_or(0)
    }

    fn decrement(counts: &mut HashMap<String, u64>, prefix: &str) {
        if let Some(n) = counts.get_mut(prefix) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.remove(prefix);
            }
        }
    }
}

/// What a blocking tag write needs to record the values it stores. The
/// caches are updated inside the blocking task, which runs to completion even
/// if its caller is dropped: updated after it, a dropped caller left stored
/// values uncounted, and a retry found them in storage and did not count
/// them either.
struct TagValueWriter {
    known: Arc<RwLock<HashSet<String>>>,
    counts: Arc<RwLock<HashMap<String, usize>>>,
    warmed: Arc<AtomicBool>,
    lock: Arc<parking_lot::Mutex<()>>,
}

impl TagValueWriter {
    /// Writes `batch` with the tag values among `keys` that storage does not
    /// hold yet, and records them. The cache said all of `keys` were new,
    /// but it may have been cold (after a restart) or raced by another
    /// writer; under the lock each value is found new, and counted, once.
    fn write(
        &self,
        rdb: &rocksdb::DB,
        cf: &impl rocksdb::AsColumnFamilyRef,
        mut batch: rocksdb::WriteBatch,
        keys: &[String],
    ) -> Result<(), HyperbytedbError> {
        let _held = self.lock.lock();
        let mut created = Vec::new();
        for (key, stored) in keys
            .iter()
            .zip(rdb.multi_get_cf(keys.iter().map(|k| (cf, k.as_bytes()))))
        {
            let stored = stored.map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            if stored.is_none() {
                batch.put_cf(cf, key.as_bytes(), b"1");
                created.push(key.clone());
            }
        }
        rdb.write(batch)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        self.known.write().extend(keys.iter().cloned());
        let warmed = self.warmed.load(Ordering::Acquire);
        bump_tag_counts_from_storage_keys(&mut self.counts.write(), &created, warmed);
        Ok(())
    }
}

/// Parse `series:{db}:{rp}:{measurement}:{id_hex}`. Assumes db/rp/measurement are
/// `:`-free (same assumption as [`parse_tag_val_storage_key`]).
fn parse_series_storage_key(key: &str) -> Option<(String, String, String, u64)> {
    let rest = key.strip_prefix("series:")?;
    let parts: Vec<&str> = rest.splitn(4, ':').collect();
    if parts.len() == 4 {
        let id = u64::from_str_radix(parts[3], 16).ok()?;
        Some((
            parts[0].to_string(),
            parts[1].to_string(),
            parts[2].to_string(),
            id,
        ))
    } else {
        None
    }
}

fn user_key(username: &str) -> Vec<u8> {
    format!("user:{}", username).into_bytes()
}

fn user_prefix() -> Vec<u8> {
    b"user:".to_vec()
}

fn user_dropped_key(username: &str) -> Vec<u8> {
    format!("dropped-user:{username}").into_bytes()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DbValue {
    database: Database,
}

/// Bumps a counter when dropped: after a removal, however far it got.
struct BumpOnExit<'a>(&'a AtomicU64);

impl Drop for BumpOnExit<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

pub struct RocksDbMetadata {
    db: Arc<rocksdb::DB>,
    /// Monotonic counter bumped on **structural** metadata changes only
    /// (measurement create/delete, db create/drop). Used by
    /// `meas_list_cache` to detect a stale snapshot.
    generation: AtomicU64,
    /// See [`MetadataPort::registration_epoch`].
    registration_epoch: AtomicU64,
    db_cache: RwLock<HashMap<String, Database>>,
    meas_cache: RwLock<HashMap<String, MeasurementMeta>>,
    /// Storage keys of tag values already persisted. Warmed with the counts
    /// by `warm_tag_value_counts`; a miss is checked against storage.
    tag_known: Arc<RwLock<HashSet<String>>>,
    /// `(db, measurement, tag_key)` → distinct tag value count.
    tag_count_cache: Arc<RwLock<HashMap<String, usize>>>,
    /// Whether `tag_count_cache` was warmed, so a count it lacks is zero.
    tag_counts_warmed: Arc<AtomicBool>,
    /// Held while finding which tag values are new, writing them and
    /// recording them in the two caches above.
    tag_write_lock: Arc<parking_lot::Mutex<()>>,
    /// Storage-key strings of series already persisted, for O(1) dedup on the
    /// flush path, with each measurement's count for SHOW SERIES CARDINALITY.
    /// Mirrors `tag_known`. Warmed by `warm_series`.
    series_known: RwLock<SeriesIndex>,
    /// Whether `series_known` was warmed from storage, so it holds every
    /// series and its counts can stand in for a scan.
    series_warmed: std::sync::atomic::AtomicBool,
    /// User record cache: `username → StoredUser`.
    user_cache: RwLock<HashMap<String, StoredUser>>,
    /// Generation-gated measurement list: `db → (generation, names)`.
    meas_list_cache: RwLock<HashMap<String, (u64, Vec<String>)>>,
    /// Tombstone cache: `"{db}:{rp}:{meas}" → [(id, predicate)]`.
    tombstone_cache: RwLock<HashMap<String, Vec<(String, String)>>>,
    /// CQ list cache: all continuous queries, invalidated on CQ DDL.
    cq_cache: RwLock<Option<Vec<ContinuousQueryDef>>>,
    /// MV list cache: all materialized views, invalidated on MV DDL.
    mv_cache: RwLock<Option<Vec<MaterializedViewDef>>>,
    /// Told about each measurement schema stored with a change.
    schema_listener: std::sync::OnceLock<Arc<dyn crate::ports::metadata::SchemaChangeListener>>,
}

/// Delete all but one copy of each tombstone predicate per measurement,
/// keeping the smallest key. Releases up to 0.9.4 stored a peer's whole
/// tombstone list again, under fresh ids, on every metadata resync, so a
/// cluster that restarted often holds thousands of copies; each is spliced
/// into every query on its measurement. Keeping the smallest id means nodes
/// that hold the same copies keep the same one.
fn dedup_tombstones(db: &rocksdb::DB) -> Result<(), HyperbytedbError> {
    let cf = db
        .cf_handle(META_CF)
        .ok_or_else(|| HyperbytedbError::Metadata("metadata column family not found".into()))?;
    let prefix = b"tombstone:";
    // (measurement prefix, predicate) -> smallest key holding it.
    let mut kept: BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>> = BTreeMap::new();
    let mut batch = rocksdb::WriteBatch::default();
    let mut removed = 0usize;
    let iter = db.iterator_cf_opt(
        &cf,
        rocksdb::ReadOptions::default(),
        IteratorMode::From(prefix, rocksdb::Direction::Forward),
    );
    for item in iter {
        let (key, value) = item
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        if !key.starts_with(prefix) {
            break;
        }
        // `tombstone:<db>:<rp>:<measurement>:<id>`; the id has no ':'.
        let Some(split) = key.iter().rposition(|b| *b == b':') else {
            continue;
        };
        let group = (key[..split].to_vec(), value.to_vec());
        match kept.get_mut(&group) {
            None => {
                kept.insert(group, key.to_vec());
            }
            Some(first) => {
                // Keys iterate in order, but a measurement name holding ':'
                // can interleave groups; compare to be sure.
                let drop = if key.as_ref() < first.as_slice() {
                    std::mem::replace(first, key.to_vec())
                } else {
                    key.to_vec()
                };
                batch.delete_cf(&cf, drop);
                removed += 1;
            }
        }
    }
    if removed > 0 {
        db.write(batch)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        tracing::info!(
            removed,
            kept = kept.len(),
            "removed duplicate tombstones left by an earlier release"
        );
    }
    Ok(())
}

impl RocksDbMetadata {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, HyperbytedbError> {
        // The metadata DB stores measurement schemas, catalog entries,
        // users, CQs, and tombstones — typically a few MiB up
        // to ~100 MiB at scale, with cold reads dominated by the in-process
        // `meas_cache` layer. The memtable footprint is kept
        // small (2 × 8 MiB) because writes are dominated by the in-process
        // caches, but we still enable the full set of RocksDB
        // high-concurrency knobs (concurrent memtable writes + pipelined
        // write + adaptive yield + bumped background-job budget) so that
        // bursty writes (schema migrations, retention catalog updates) don't
        // serialise on the write thread and stall every concurrent ingest call
        // sharing the process.
        let cache = Cache::new_lru_cache(16 * 1024 * 1024);
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_block_cache(&cache);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_block_size(16 * 1024);

        let parallelism = std::thread::available_parallelism()
            .map(|n| n.get() as i32)
            .unwrap_or(4)
            .max(2);

        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        opts.set_block_based_table_factory(&block_opts);
        // 2 × 8 MiB = 16 MiB worst-case memtable footprint. Even at the
        // peak metadata-write rate (retention catalog updates, DDL mutations)
        // a few hundred parquet entries per cycle), 8 MiB holds many cycles
        // worth of writes before a flush is needed.
        opts.set_max_write_buffer_number(2);
        opts.set_write_buffer_size(8 * 1024 * 1024);
        // Concurrent memtable writers + pipelined write + adaptive yield.
        // Even though the metadata workload is much lower volume than the
        // WAL, every ingest request that misses the schema cache has to
        // serialise through this DB. Without these knobs a schema-cache
        // miss storm (e.g. a fleet rolling a new measurement) becomes a
        // process-wide write-throughput cliff.
        opts.set_enable_pipelined_write(true);
        opts.set_allow_concurrent_memtable_write(true);
        opts.set_enable_write_thread_adaptive_yield(true);
        // Give the metadata DB enough background-job budget to flush
        // and compact in parallel with ingest writes. Capped at
        // `parallelism / 2` because metadata is tiny and we don't want
        // it to compete with the WAL DB for cores.
        opts.increase_parallelism((parallelism / 2).max(2));
        opts.set_max_background_jobs((parallelism / 2).max(2));
        opts.set_bytes_per_sync(1024 * 1024);
        opts.set_wal_bytes_per_sync(1024 * 1024);
        // Metadata is tiny; 64 open SSTs is overkill but cheap enough to
        // bound the FD count predictably for ops.
        opts.set_max_open_files(64);

        let mut cf_opts = Options::default();
        cf_opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        cf_opts.set_block_based_table_factory(&block_opts);
        cf_opts.set_max_write_buffer_number(2);
        cf_opts.set_write_buffer_size(8 * 1024 * 1024);
        #[cfg(madsim)]
        {
            crate::adapters::sim_rocksdb::track(path.as_ref(), &mut opts);
            crate::adapters::sim_rocksdb::tune(&mut cf_opts);
        }
        let cfs = vec![ColumnFamilyDescriptor::new(META_CF, cf_opts)];

        let db = Arc::new(
            rocksdb::DB::open_cf_descriptors(&opts, path, cfs).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?,
        );
        dedup_tombstones(&db)?;

        Ok(Self {
            db,
            generation: AtomicU64::new(0),
            registration_epoch: AtomicU64::new(0),
            db_cache: RwLock::new(HashMap::new()),
            meas_cache: RwLock::new(HashMap::new()),
            tag_known: Arc::new(RwLock::new(HashSet::new())),
            tag_count_cache: Arc::new(RwLock::new(HashMap::new())),
            tag_counts_warmed: Arc::new(AtomicBool::new(false)),
            tag_write_lock: Arc::new(parking_lot::Mutex::new(())),
            series_known: RwLock::new(SeriesIndex::default()),
            series_warmed: std::sync::atomic::AtomicBool::new(false),
            user_cache: RwLock::new(HashMap::new()),
            meas_list_cache: RwLock::new(HashMap::new()),
            tombstone_cache: RwLock::new(HashMap::new()),
            cq_cache: RwLock::new(None),
            mv_cache: RwLock::new(None),
            schema_listener: std::sync::OnceLock::new(),
        })
    }

    /// Report every measurement schema this node stores with a change to
    /// `listener` from now on. Set once.
    pub fn set_schema_listener(
        &self,
        listener: Arc<dyn crate::ports::metadata::SchemaChangeListener>,
    ) {
        let _ = self.schema_listener.set(listener);
    }

    fn schema_changed(&self, db: &str, rp: &str, meta: &MeasurementMeta) {
        if let Some(listener) = self.schema_listener.get() {
            listener.measurement_changed(db, rp, meta, self.registration_epoch());
        }
    }

    fn tag_value_writer(&self) -> TagValueWriter {
        TagValueWriter {
            known: self.tag_known.clone(),
            counts: self.tag_count_cache.clone(),
            warmed: self.tag_counts_warmed.clone(),
            lock: self.tag_write_lock.clone(),
        }
    }

    async fn scan_series_ids(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<Vec<u64>, HyperbytedbError> {
        let rdb = self.db.clone();
        let prefix = series_prefix(db, rp, measurement);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let pbytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(pbytes, rocksdb::Direction::Forward),
            );
            let mut out = Vec::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                let Ok(id) = u64::from_str_radix(&s[prefix.len()..], 16) else {
                    continue;
                };
                if id >= end {
                    break;
                }
                if id >= start {
                    out.push(id);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn count_series_ids_blocking(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<u64, HyperbytedbError> {
        let rdb = self.db.clone();
        let prefix = series_prefix(db, rp, measurement);
        let first = series_storage_key(db, rp, measurement, start);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let pbytes = prefix.as_bytes();
            // Seek to the first id in range: ids are fixed-width hex, so key
            // order is id order. Starting at the prefix walked every series
            // below `start`, for every region, on every heartbeat, and a
            // node's series count grows with the cluster.
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(first.as_bytes(), rocksdb::Direction::Forward),
            );
            let mut count = 0u64;
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                let Ok(id) = u64::from_str_radix(&s[prefix.len()..], 16) else {
                    continue;
                };
                if id >= end {
                    break;
                }
                if id >= start {
                    count = count.saturating_add(1);
                }
            }
            Ok(count)
        })
        .await
    }

    async fn nth_series_id_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
        n: u64,
    ) -> Result<Option<u64>, HyperbytedbError> {
        let rdb = self.db.clone();
        let prefix = series_prefix(db, rp, measurement);
        let first = series_storage_key(db, rp, measurement, start);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let pbytes = prefix.as_bytes();
            // Seek to the first id in range, as in `count_series_ids_blocking`.
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(first.as_bytes(), rocksdb::Direction::Forward),
            );
            let mut seen = 0u64;
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                let Ok(id) = u64::from_str_radix(&s[prefix.len()..], 16) else {
                    continue;
                };
                if id >= end {
                    break;
                }
                if id >= start {
                    if seen == n {
                        return Ok(Some(id));
                    }
                    seen = seen.saturating_add(1);
                }
            }
            Ok(None)
        })
        .await
    }
}

async fn meta_blocking<T, F>(f: F) -> Result<T, HyperbytedbError>
where
    F: FnOnce() -> Result<T, HyperbytedbError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.map_err(|e| {
        HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
            "metadata task panicked",
            e,
        ))
    })?
}

impl RocksDbMetadata {
    async fn write_user_dropped_mark(
        &self,
        username: &str,
        dropped: bool,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = user_dropped_key(username);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            if dropped {
                rdb.put_cf(&cf, key, b"1")
            } else {
                rdb.delete_cf(&cf, key)
            }
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl MetadataPort for RocksDbMetadata {
    fn registration_epoch(&self) -> u64 {
        self.registration_epoch.load(Ordering::SeqCst)
    }

    async fn create_database(&self, name: &str) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let name_owned = name.to_string();
        let key = db_key(name);
        let db = Database::new(name);
        let value = serde_json::to_vec(&DbValue {
            database: db.clone(),
        })
        .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        let created = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            if rdb
                .get_cf(&cf, &key)
                .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?
                .is_some()
            {
                return Ok(false);
            }
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(true)
        })
        .await?;
        // An existing database keeps its stored record. Caching the blank one
        // would let the next read-modify-write drop its retention policies.
        if created {
            self.db_cache.write().insert(name_owned, db);
        }
        Ok(())
    }

    async fn create_database_with(
        &self,
        stmt: &crate::timeseriesql::ast::CreateDatabaseStatement,
    ) -> Result<(), HyperbytedbError> {
        use crate::domain::database::retention_policy_from_create;

        let existing = self.get_database(&stmt.name).await?;
        if existing.is_none() {
            self.create_database(&stmt.name).await?;
        }

        let Some(rp) = retention_policy_from_create(stmt) else {
            return Ok(());
        };

        let rp_name = rp.name.clone();

        if let Some(ref db) = existing
            && let Some(existing_rp) = db.retention_policies.iter().find(|r| r.name == rp_name)
        {
            if existing_rp.duration != rp.duration
                || existing_rp.shard_group_duration != rp.shard_group_duration
                || existing_rp.replication_factor != rp.replication_factor
            {
                return Err(HyperbytedbError::QueryParse(format!(
                    "database {} already exists with different retention policy settings",
                    stmt.name
                )));
            }
            return Ok(());
        }

        let mut db_obj = self
            .get_database(&stmt.name)
            .await?
            .ok_or_else(|| HyperbytedbError::DatabaseNotFound(stmt.name.clone()))?;

        db_obj.retention_policies.retain(|r| r.name != rp_name);
        db_obj.retention_policies.push(rp);
        db_obj.default_rp = rp_name.clone();
        for r in &mut db_obj.retention_policies {
            r.is_default = r.name == db_obj.default_rp;
        }

        let rdb = self.db.clone();
        let db_name = stmt.name.clone();
        let key = db_key(&stmt.name);
        let value = serde_json::to_vec(&DbValue {
            database: db_obj.clone(),
        })
        .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.db_cache.write().insert(db_name, db_obj);
        Ok(())
    }

    async fn alter_retention_policy(
        &self,
        db: &str,
        name: &str,
        change: &crate::timeseriesql::ast::RetentionPolicyChange,
    ) -> Result<(), HyperbytedbError> {
        use crate::timeseriesql::ast::DurationUnit;

        let mut db_obj = self
            .get_database(db)
            .await?
            .ok_or_else(|| HyperbytedbError::DatabaseNotFound(db.to_string()))?;

        let rp = db_obj
            .retention_policies
            .iter_mut()
            .find(|r| r.name == name)
            .ok_or_else(|| {
                HyperbytedbError::QueryParse(format!("retention policy {name} not found"))
            })?;

        if let Some(d_opt) = &change.duration {
            rp.duration = match d_opt {
                None => None,
                Some(dur) if dur.value == 0 && dur.unit == DurationUnit::Second => None,
                Some(dur) => Some(std::time::Duration::from_nanos(dur.to_nanos() as u64)),
            };
        }
        if let Some(rep) = change.replication {
            rp.replication_factor = rep;
        }
        if let Some(sd) = &change.shard_duration {
            rp.shard_group_duration = std::time::Duration::from_nanos(sd.to_nanos() as u64);
        }
        if change.is_default == Some(true) {
            db_obj.default_rp = name.to_string();
            for r in &mut db_obj.retention_policies {
                r.is_default = r.name == name;
            }
        }

        let rdb = self.db.clone();
        let db_name = db.to_string();
        let key = db_key(db);
        let value = serde_json::to_vec(&DbValue {
            database: db_obj.clone(),
        })
        .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.db_cache.write().insert(db_name, db_obj);
        Ok(())
    }

    async fn delete_series_matching(
        &self,
        db: &str,
        rp: &str,
        measurement: Option<&str>,
        _predicate_sql: &str,
    ) -> Result<usize, HyperbytedbError> {
        let _forget = BumpOnExit(&self.registration_epoch);
        let rdb = self.db.clone();
        let db_s = db.to_string();
        let rp_s = rp.to_string();
        let meas_filter = measurement.map(str::to_string);
        let removed = tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = if let Some(ref m) = meas_filter {
                format!("series:{db_s}:{rp_s}:{m}:")
            } else {
                format!("series:{db_s}:{rp_s}:")
            };
            let pbytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                rocksdb::IteratorMode::From(pbytes, rocksdb::Direction::Forward),
            );
            let mut keys_to_delete = Vec::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                keys_to_delete.push(key.to_vec());
            }
            let count = keys_to_delete.len();
            for key in keys_to_delete {
                rdb.delete_cf(&cf, key).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
            }
            Ok::<usize, HyperbytedbError>(count)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;

        {
            let mut cache = self.series_known.write();
            cache.retain(|k| {
                if let Some(ref m) = measurement {
                    !k.starts_with(&format!("series:{db}:{rp}:{m}:"))
                } else {
                    !k.starts_with(&format!("series:{db}:{rp}:"))
                }
            });
        }
        Ok(removed)
    }

    async fn delete_series_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<usize, HyperbytedbError> {
        let _forget = BumpOnExit(&self.registration_epoch);
        let rdb = self.db.clone();
        let db_s = db.to_string();
        let rp_s = rp.to_string();
        let meas = measurement.to_string();
        let removed = tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = series_prefix(&db_s, &rp_s, &meas);
            let pbytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(pbytes, rocksdb::Direction::Forward),
            );
            let mut keys_to_delete = Vec::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                let Ok(id) = u64::from_str_radix(&s[prefix.len()..], 16) else {
                    continue;
                };
                if id >= end {
                    break;
                }
                if id >= start {
                    keys_to_delete.push(key.to_vec());
                }
            }
            let count = keys_to_delete.len();
            for key in keys_to_delete {
                rdb.delete_cf(&cf, key).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
            }
            Ok::<usize, HyperbytedbError>(count)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;

        {
            let prefix = series_prefix(db, rp, measurement);
            let mut cache = self.series_known.write();
            cache.retain(|k| {
                if !k.starts_with(&prefix) {
                    return true;
                }
                let id_hex = k.strip_prefix(&prefix).unwrap_or("");
                u64::from_str_radix(id_hex, 16)
                    .map(|id| id < start || id >= end)
                    .unwrap_or(true)
            });
        }
        Ok(removed)
    }

    async fn drop_database(&self, name: &str) -> Result<(), HyperbytedbError> {
        let _forget = BumpOnExit(&self.registration_epoch);
        let rdb = self.db.clone();
        let name_owned = name.to_string();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            // The database's own key exactly, and everything under its
            // prefixes as ranges. Collecting every matching key from a scan
            // of the whole column family held millions of series keys in
            // memory at once and deleted them one by one; and "db:{name}"
            // as a prefix also matched "db:{name}_other", so dropping one
            // database could delete another's record.
            let mut batch = rocksdb::WriteBatch::default();
            batch.delete_cf(&cf, db_key(&name_owned));
            for prefix in [
                format!("meas:{name_owned}:"),
                format!("tag_val:{name_owned}:"),
                format!("series:{name_owned}:"),
            ] {
                let start = prefix.into_bytes();
                let mut end = start.clone();
                // Every prefix ends in ':', so bumping it bounds the range.
                if let Some(last) = end.last_mut() {
                    *last += 1;
                }
                batch.delete_range_cf(&cf, start, end);
            }
            rdb.write(batch).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.db_cache.write().remove(name);
        {
            let prefix = format!("{}:", name);
            self.meas_cache
                .write()
                .retain(|k, _| !k.starts_with(&prefix));
            let tag_known_prefix = format!("tag_val:{}:", name);
            self.tag_known
                .write()
                .retain(|k| !k.starts_with(&tag_known_prefix));
            let count_prefix = format!("{name}:");
            self.tag_count_cache
                .write()
                .retain(|k, _| !k.starts_with(&count_prefix));
            let series_db_prefix = format!("series:{}:", name);
            self.series_known
                .write()
                .retain(|k| !k.starts_with(&series_db_prefix));
        }
        self.meas_list_cache.write().remove(name);
        // Structural change — invalidate the `meas_list_cache`
        // snapshot for this database.
        self.generation.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn list_databases(&self) -> Result<Vec<Database>, HyperbytedbError> {
        let rdb = self.db.clone();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut dbs = Vec::new();
            let prefix = b"db:";
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix, rocksdb::Direction::Forward),
            );

            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                let v: DbValue = serde_json::from_slice(&value).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                dbs.push(v.database);
            }
            Ok(dbs)
        })
        .await
    }

    async fn get_database(&self, name: &str) -> Result<Option<Database>, HyperbytedbError> {
        {
            let cache = self.db_cache.read();
            if let Some(db) = cache.get(name) {
                return Ok(Some(db.clone()));
            }
        }
        let db = self.db.clone();
        let key = db_key(name);
        let name_owned = name.to_string();
        let result = tokio::task::spawn_blocking(move || {
            let cf = db.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match db.get_cf(&cf, key) {
                Ok(Some(v)) => {
                    let dv: DbValue = serde_json::from_slice(&v).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    Ok(Some(dv.database))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })?;
        if let Ok(Some(ref database)) = result {
            self.db_cache.write().insert(name_owned, database.clone());
        }
        result
    }

    async fn create_retention_policy(
        &self,
        db: &str,
        rp: RetentionPolicy,
    ) -> Result<(), HyperbytedbError> {
        let mut db_opt = self
            .get_database(db)
            .await?
            .ok_or_else(|| HyperbytedbError::DatabaseNotFound(db.to_string()))?;

        let exists = db_opt.retention_policies.iter().any(|x| x.name == rp.name);
        if !exists {
            db_opt.retention_policies.push(rp.clone());
            if rp.is_default {
                db_opt.default_rp = rp.name.clone();
                for r in &mut db_opt.retention_policies {
                    if r.name != rp.name {
                        r.is_default = false;
                    }
                }
            }
        }

        let rdb = self.db.clone();
        let db_name = db.to_string();
        let key = db_key(db);
        let value = serde_json::to_vec(&DbValue {
            database: db_opt.clone(),
        })
        .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.db_cache.write().insert(db_name, db_opt);
        Ok(())
    }

    async fn drop_retention_policy(&self, db: &str, name: &str) -> Result<(), HyperbytedbError> {
        let _forget = BumpOnExit(&self.registration_epoch);
        let mut db_obj = self
            .get_database(db)
            .await?
            .ok_or_else(|| HyperbytedbError::DatabaseNotFound(db.to_string()))?;

        db_obj.retention_policies.retain(|rp| rp.name != name);

        if db_obj.default_rp == name {
            db_obj.default_rp = db_obj
                .retention_policies
                .first()
                .map(|rp| rp.name.clone())
                .unwrap_or_else(|| "autogen".to_string());
        }

        let rdb = self.db.clone();
        let db_name = db.to_string();
        let key = db_key(db);
        let value = serde_json::to_vec(&DbValue {
            database: db_obj.clone(),
        })
        .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.db_cache.write().insert(db_name, db_obj);
        Ok(())
    }

    async fn get_default_rp(&self, db: &str) -> Result<String, HyperbytedbError> {
        let d = self
            .get_database(db)
            .await?
            .ok_or_else(|| HyperbytedbError::DatabaseNotFound(db.to_string()))?;
        Ok(d.default_rp)
    }

    async fn register_measurement(
        &self,
        db: &str,
        rp: &str,
        measurement: &MeasurementMeta,
    ) -> Result<(), HyperbytedbError> {
        let cache_key = format!("{}:{}:{}", db, rp, measurement.name);
        {
            let cache = self.meas_cache.read();
            if let Some(existing) = cache.get(&cache_key)
                && existing.field_types == measurement.field_types
                && existing.tag_keys == measurement.tag_keys
                && existing.field_rollups == measurement.field_rollups
                && existing.mean_fields == measurement.mean_fields
            {
                return Ok(());
            }
        }
        let rdb = self.db.clone();
        let key = meas_key(db, rp, &measurement.name);
        let value = serde_json::to_vec(measurement)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok::<(), HyperbytedbError>(())
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;
        self.meas_cache
            .write()
            .insert(cache_key, measurement.clone());
        self.meas_list_cache.write().remove(db);
        // Structural change. Bump for the same reason as the explicit
        // `meas_list_cache.remove(db)` above.
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.schema_changed(db, rp, measurement);
        Ok(())
    }

    async fn get_measurement(
        &self,
        db: &str,
        rp: &str,
        name: &str,
    ) -> Result<Option<MeasurementMeta>, HyperbytedbError> {
        let cache_key = format!("{}:{}:{}", db, rp, name);
        {
            let cache = self.meas_cache.read();
            if let Some(m) = cache.get(&cache_key) {
                return Ok(Some(m.clone()));
            }
        }
        let rdb = self.db.clone();
        let key = meas_key(db, rp, name);
        let result = tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match rdb.get_cf(&cf, key) {
                Ok(Some(v)) => {
                    let m: MeasurementMeta = serde_json::from_slice(&v).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    Ok(Some(m))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })?;
        if let Ok(Some(ref m)) = result {
            self.meas_cache.write().insert(cache_key, m.clone());
        }
        result
    }

    async fn list_measurements(&self, db: &str) -> Result<Vec<String>, HyperbytedbError> {
        let cur_gen = self.generation.load(Ordering::Relaxed);
        {
            let cache = self.meas_list_cache.read();
            if let Some((cached_gen, names)) = cache.get(db)
                && *cached_gen == cur_gen
            {
                return Ok(names.clone());
            }
        }

        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let names = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut names = Vec::new();
            let prefix = meas_prefix(&db_owned);
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix.as_slice(), rocksdb::Direction::Forward),
            );

            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(&prefix) {
                    break;
                }
                let rest = &key[prefix.len()..];
                if let Ok(s) = std::str::from_utf8(rest) {
                    // Key format: meas:{db}:{rp}:{name}, prefix strips meas:{db}:
                    // so rest = "{rp}:{name}". Extract the last component as name.
                    let name = s.split(':').next_back().unwrap_or(s);
                    names.push(name.to_string());
                }
            }
            names.sort();
            names.dedup();
            Ok(names)
        })
        .await?;

        self.meas_list_cache
            .write()
            .insert(db.to_string(), (cur_gen, names.clone()));
        Ok(names)
    }

    async fn list_measurements_for_rp(
        &self,
        db: &str,
        rp: &str,
    ) -> Result<Vec<String>, HyperbytedbError> {
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let rp_owned = rp.to_string();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut names = Vec::new();
            let prefix = meas_rp_prefix(&db_owned, &rp_owned);
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix.as_slice(), rocksdb::Direction::Forward),
            );
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(&prefix) {
                    break;
                }
                let rest = &key[prefix.len()..];
                if let Ok(s) = std::str::from_utf8(rest) {
                    names.push(s.to_string());
                }
            }
            names.sort();
            Ok(names)
        })
        .await
    }

    async fn check_field_types(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        fields: &[(String, u8)],
    ) -> Result<(), HyperbytedbError> {
        let meta = match self.get_measurement(db, rp, measurement).await? {
            Some(m) => m,
            None => return Ok(()), // First write for this measurement, no conflicts possible
        };

        for (name, got) in fields {
            if let Some(&expected) = meta.field_types.get(name)
                && !crate::domain::field_type::field_types_compatible(expected, *got)
            {
                return Err(HyperbytedbError::FieldTypeConflict {
                    field: name.clone(),
                    measurement: measurement.to_string(),
                    got: FieldValue::type_name_from_discriminant(*got).to_string(),
                    expected: FieldValue::type_name_from_discriminant(expected).to_string(),
                });
            }
        }
        Ok(())
    }

    async fn list_tag_keys(
        &self,
        db: &str,
        rp: &str,
        measurement: Option<&str>,
    ) -> Result<Vec<String>, HyperbytedbError> {
        let mut keys: std::collections::HashSet<String> = std::collections::HashSet::new();

        match measurement {
            Some(m) => {
                if let Some(meta) = self.get_measurement(db, rp, m).await? {
                    for k in &meta.tag_keys {
                        keys.insert(k.clone());
                    }
                }
            }
            None => {
                let measurements = self.list_measurements(db).await?;
                let rps = self.list_retention_policies(db).await?;
                for m in &measurements {
                    for rp_policy in &rps {
                        if let Some(meta) = self.get_measurement(db, &rp_policy.name, m).await? {
                            for k in &meta.tag_keys {
                                keys.insert(k.clone());
                            }
                        }
                    }
                }
            }
        }

        let mut result: Vec<_> = keys.into_iter().collect();
        result.sort();
        Ok(result)
    }

    async fn list_tag_values(
        &self,
        db: &str,
        rp: &str,
        tag_key: &str,
        measurement: Option<&str>,
    ) -> Result<Vec<String>, HyperbytedbError> {
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let rp_owned = rp.to_string();
        let tag_key_owned = tag_key.to_string();
        let meas_filter = measurement.map(str::to_string);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut values: std::collections::HashSet<String> = std::collections::HashSet::new();
            let prefix = tag_val_prefix(&db_owned, &rp_owned, meas_filter.as_deref());
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix.as_slice(), rocksdb::Direction::Forward),
            );

            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(&prefix) {
                    break;
                }
                let rest = &key[prefix.len()..];
                if let Ok(s) = std::str::from_utf8(rest) {
                    // Key format: tag_val:{db}:{rp}:{meas}:{tag_key}:{tag_value}
                    // When meas is Some: prefix = tag_val:{db}:{rp}:{meas}:, rest = "{tag_key}:{tag_value}"
                    // When meas is None: prefix = tag_val:{db}:{rp}:, rest = "{meas}:{tag_key}:{tag_value}"
                    let (k, v) = if meas_filter.is_some() {
                        let parts: Vec<&str> = s.splitn(2, ':').collect();
                        if parts.len() == 2 {
                            (parts[0], parts[1])
                        } else {
                            continue;
                        }
                    } else {
                        let parts: Vec<&str> = s.splitn(3, ':').collect();
                        if parts.len() == 3 {
                            (parts[1], parts[2])
                        } else {
                            continue;
                        }
                    };
                    if k == tag_key_owned {
                        values.insert(v.to_string());
                    }
                }
            }
            let mut result: Vec<_> = values.into_iter().collect();
            result.sort();
            Ok(result)
        })
        .await
    }

    async fn count_tag_values(
        &self,
        db: &str,
        rp: &str,
        tag_key: &str,
        measurement: Option<&str>,
    ) -> Result<usize, HyperbytedbError> {
        if let Some(meas) = measurement {
            let ck = tag_count_cache_key(db, rp, meas, tag_key);
            if let Some(&count) = self.tag_count_cache.read().get(&ck) {
                return Ok(count);
            }
            let count = self
                .list_tag_values(db, rp, tag_key, Some(meas))
                .await?
                .len();
            self.tag_count_cache.write().insert(ck, count);
            return Ok(count);
        }

        let suffix = format!(":{tag_key}");
        let prefix = format!("{db}:");
        let cached: usize = self
            .tag_count_cache
            .read()
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix) && k.ends_with(&suffix))
            .map(|(_, v)| *v)
            .sum();
        if cached > 0 {
            return Ok(cached);
        }
        Ok(self.list_tag_values(db, rp, tag_key, None).await?.len())
    }

    async fn tag_value_is_known(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        tag_value: &str,
    ) -> Result<bool, HyperbytedbError> {
        let k = tag_val_storage_key(db, rp, measurement, tag_key, tag_value);
        Ok(self.tag_known.read().contains(&k))
    }

    async fn warm_tag_value_counts(&self) -> Result<usize, HyperbytedbError> {
        let rdb = self.db.clone();
        let counts = tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = b"tag_val:";
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix, rocksdb::Direction::Forward),
            );
            let mut counts: HashMap<String, usize> = HashMap::new();
            let mut known: HashSet<String> = HashSet::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                if let Some((db, rp, meas, tag_key)) = parse_tag_val_storage_key(s) {
                    bump_tag_count_cache(&mut counts, &db, &rp, &meas, 1, &tag_key);
                    known.insert(s.to_string());
                }
            }
            Ok::<_, HyperbytedbError>((counts, known))
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;

        let (counts, known) = counts;
        let warmed = counts.len();
        self.tag_known.write().extend(known);
        *self.tag_count_cache.write() = counts;
        self.tag_counts_warmed.store(true, Ordering::Release);
        Ok(warmed)
    }

    async fn register_series_batch(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        series: &[(u64, BTreeMap<String, String>)],
    ) -> Result<(), HyperbytedbError> {
        if series.is_empty() {
            return Ok(());
        }
        // Novelty filter against the in-memory set; serialise tags only for new.
        let novel: Vec<(String, Vec<u8>)> = {
            let cache = self.series_known.read();
            let mut out = Vec::with_capacity(series.len());
            for (id, tags) in series {
                let k = series_storage_key(db, rp, measurement, *id);
                if cache.contains(&k) {
                    continue;
                }
                let value = serde_json::to_vec(tags).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                out.push((k, value));
            }
            out
        };
        if novel.is_empty() {
            return Ok(());
        }
        let rdb = self.db.clone();
        let entries = novel.clone();
        tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut batch = rocksdb::WriteBatch::default();
            for (key, value) in &entries {
                batch.put_cf(&cf, key.as_bytes(), value);
            }
            rdb.write(batch).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok::<(), HyperbytedbError>(())
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;
        {
            let mut cache = self.series_known.write();
            for (k, _) in &novel {
                cache.insert(k.clone());
            }
        }
        Ok(())
    }

    async fn list_series(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<(u64, BTreeMap<String, String>)>, HyperbytedbError> {
        let rdb = self.db.clone();
        let prefix = series_prefix(db, rp, measurement);
        tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let pbytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(pbytes, rocksdb::Direction::Forward),
            );
            let mut out = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(pbytes) {
                    break;
                }
                let Ok(s) = std::str::from_utf8(&key) else {
                    continue;
                };
                let Ok(id) = u64::from_str_radix(&s[prefix.len()..], 16) else {
                    continue;
                };
                let tags: BTreeMap<String, String> =
                    serde_json::from_slice(&value).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                out.push((id, tags));
            }
            Ok::<Vec<(u64, BTreeMap<String, String>)>, HyperbytedbError>(out)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })?
    }

    /// Key-only variant of [`Self::list_series`]: parses the `series_id` out of
    /// each storage key and never touches the value, so the per-series tag map
    /// is neither read nor deserialized. This is what makes the startup warm
    /// cheap at high cardinality (no `BTreeMap` per series).
    async fn list_series_ids(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<u64>, HyperbytedbError> {
        self.scan_series_ids(db, rp, measurement, 0, u64::MAX).await
    }

    async fn count_series_ids_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<u64, HyperbytedbError> {
        if start == 0 && end == u64::MAX {
            // The whole measurement: the warmed index has its count.
            if self.series_warmed.load(Ordering::Acquire) {
                return Ok(self
                    .series_known
                    .read()
                    .count(&series_prefix(db, rp, measurement)));
            }
            return self
                .list_series_ids(db, rp, measurement)
                .await
                .map(|ids| ids.len() as u64);
        }
        self.count_series_ids_blocking(db, rp, measurement, start, end)
            .await
    }

    async fn median_series_id_in_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<Option<u64>, HyperbytedbError> {
        let count = self
            .count_series_ids_in_range(db, rp, measurement, start, end)
            .await?;
        if count == 0 {
            return Ok(None);
        }
        self.nth_series_id_in_range(db, rp, measurement, start, end, count / 2)
            .await
    }

    async fn warm_series(&self) -> Result<usize, HyperbytedbError> {
        let rdb = self.db.clone();
        let keys = tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = b"series:";
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix, rocksdb::Direction::Forward),
            );
            let mut keys: HashSet<String> = HashSet::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                if let Ok(s) = std::str::from_utf8(&key) {
                    keys.insert(s.to_string());
                }
            }
            Ok::<HashSet<String>, HyperbytedbError>(keys)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;

        let warmed = keys.len();
        self.series_known.write().replace(keys);
        self.series_warmed.store(true, Ordering::Release);
        Ok(warmed)
    }

    async fn store_tag_value(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        tag_value: &str,
    ) -> Result<(), HyperbytedbError> {
        self.store_tag_values_batch(
            db,
            rp,
            measurement,
            &[(tag_key.to_string(), tag_value.to_string())],
        )
        .await
    }

    async fn store_tag_values_batch(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        entries: &[(String, String)],
    ) -> Result<(), HyperbytedbError> {
        if entries.is_empty() {
            return Ok(());
        }
        let novel: Vec<String> = {
            let cache = self.tag_known.read();
            entries
                .iter()
                .filter_map(|(tag_key, tag_value)| {
                    let k = tag_val_storage_key(db, rp, measurement, tag_key, tag_value);
                    if cache.contains(&k) { None } else { Some(k) }
                })
                .collect()
        };
        if novel.is_empty() {
            return Ok(());
        }
        let rdb = self.db.clone();
        let writer = self.tag_value_writer();
        tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            writer.write(&rdb, &cf, rocksdb::WriteBatch::default(), &novel)
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;
        Ok(())
    }

    async fn register_metadata_batch(
        &self,
        db: &str,
        rp: &str,
        measurements: &[MeasurementMeta],
        tag_entries: &[(String, Vec<(String, String)>)],
    ) -> Result<(), HyperbytedbError> {
        let mut meas_updates: Vec<(String, Vec<u8>, MeasurementMeta)> = Vec::new();
        let mut novel_tags: Vec<String> = Vec::new();

        // Phase 1: check caches, collect novel data (no I/O)
        {
            let meas_cache = self.meas_cache.read();
            for m in measurements {
                let cache_key = format!("{}:{}:{}", db, rp, m.name);
                let merged = match meas_cache.get(&cache_key) {
                    Some(existing) => {
                        let mut meta = m.clone();
                        meta.field_types = crate::domain::field_type::merge_field_type_map(
                            &existing.field_types,
                            &m.field_types,
                        );
                        meta.tag_keys = {
                            let mut keys: BTreeSet<String> =
                                existing.tag_keys.iter().cloned().collect();
                            keys.extend(m.tag_keys.iter().cloned());
                            keys.into_iter().collect()
                        };
                        if meta.field_rollups.is_empty() {
                            meta.field_rollups = existing.field_rollups.clone();
                        }
                        if meta.mean_fields.is_empty() {
                            meta.mean_fields = existing.mean_fields.clone();
                        }
                        meta
                    }
                    None => m.clone(),
                };
                let needs_write = !matches!(
                    meas_cache.get(&cache_key),
                    Some(existing)
                        if existing.field_types == merged.field_types
                            && existing.tag_keys == merged.tag_keys
                            && existing.field_rollups == merged.field_rollups
                            && existing.mean_fields == merged.mean_fields
                );
                if needs_write {
                    let value = serde_json::to_vec(&merged).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    meas_updates.push((cache_key, value, merged));
                }
            }
        }
        {
            let tag_cache = self.tag_known.read();
            for (meas_name, tags) in tag_entries {
                for (tag_key, tag_value) in tags {
                    let k = tag_val_storage_key(db, rp, meas_name, tag_key, tag_value);
                    if !tag_cache.contains(&k) {
                        novel_tags.push(k);
                    }
                }
            }
        }

        if meas_updates.is_empty() && novel_tags.is_empty() {
            return Ok(());
        }

        // Phase 2: single RocksDB WriteBatch for all novel data
        let rdb = self.db.clone();
        let meas_keys: Vec<(Vec<u8>, Vec<u8>)> = meas_updates
            .iter()
            .map(|(_, value, m)| (meas_key(db, rp, &m.name), value.clone()))
            .collect();
        let writer = self.tag_value_writer();

        tokio::task::spawn_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let mut batch = rocksdb::WriteBatch::default();
            for (key, value) in &meas_keys {
                batch.put_cf(&cf, key, value);
            }
            if novel_tags.is_empty() {
                rdb.write(batch).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })
            } else {
                writer.write(&rdb, &cf, batch, &novel_tags)
            }
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Metadata(crate::error::ChainedError::with_context(
                "metadata task panicked",
                e,
            ))
        })??;

        // Phase 3: update caches
        if !meas_updates.is_empty() {
            {
                let mut cache = self.meas_cache.write();
                for (cache_key, _, m) in &meas_updates {
                    cache.insert(cache_key.clone(), m.clone());
                }
            }
            self.meas_list_cache.write().remove(db);
            for (_, _, m) in &meas_updates {
                self.schema_changed(db, rp, m);
            }
        }
        Ok(())
    }

    async fn list_retention_policies(
        &self,
        db: &str,
    ) -> Result<Vec<RetentionPolicy>, HyperbytedbError> {
        let database = self.get_database(db).await?;
        match database {
            Some(d) => Ok(d.retention_policies),
            None => Ok(vec![]),
        }
    }

    async fn create_user(
        &self,
        username: &str,
        password_hash: &str,
        admin: bool,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let username_owned = username.to_string();
        let key = user_key(username);
        let user = StoredUser {
            password_hash: password_hash.to_string(),
            admin,
            created_at: chrono::Utc::now().to_rfc3339(),
            privileges: Default::default(),
        };
        let value = serde_json::to_vec(&user)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.user_cache.write().insert(username_owned, user);
        Ok(())
    }

    async fn put_user(
        &self,
        username: &str,
        user: &crate::domain::user::StoredUser,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = user_key(username);
        let value = serde_json::to_vec(user)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.user_cache
            .write()
            .insert(username.to_string(), user.clone());
        Ok(())
    }

    async fn drop_user(&self, username: &str) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = user_key(username);
        let dropped = user_dropped_key(username);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, &dropped, b"1").map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            rdb.delete_cf(&cf, key).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.user_cache.write().remove(username);
        Ok(())
    }

    async fn note_user_dropped(&self, username: &str) -> Result<(), HyperbytedbError> {
        self.write_user_dropped_mark(username, true).await
    }

    async fn user_was_dropped(&self, username: &str) -> Result<bool, HyperbytedbError> {
        let rdb = self.db.clone();
        let key = user_dropped_key(username);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            Ok(rdb
                .get_cf(&cf, key)
                .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?
                .is_some())
        })
        .await
    }

    async fn clear_user_dropped(&self, username: &str) -> Result<(), HyperbytedbError> {
        self.write_user_dropped_mark(username, false).await
    }

    async fn get_user(&self, username: &str) -> Result<Option<StoredUser>, HyperbytedbError> {
        {
            let cache = self.user_cache.read();
            if let Some(user) = cache.get(username) {
                return Ok(Some(user.clone()));
            }
        }
        let rdb = self.db.clone();
        let key = user_key(username);
        let username_owned = username.to_string();
        let result = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match rdb.get_cf(&cf, key) {
                Ok(Some(v)) => {
                    let user: StoredUser = serde_json::from_slice(&v).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    Ok(Some(user))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await?;
        if let Some(ref user) = result {
            self.user_cache.write().insert(username_owned, user.clone());
        }
        Ok(result)
    }

    async fn list_users(&self) -> Result<Vec<String>, HyperbytedbError> {
        let rdb = self.db.clone();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = user_prefix();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix.as_slice(), rocksdb::Direction::Forward),
            );
            let mut names = Vec::new();
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(&prefix) {
                    break;
                }
                if let Ok(s) = std::str::from_utf8(&key[prefix.len()..]) {
                    names.push(s.to_string());
                }
            }
            Ok(names)
        })
        .await
    }

    async fn grant_privilege(
        &self,
        username: &str,
        database: &str,
        privilege: crate::domain::user::DatabasePrivilege,
    ) -> Result<(), HyperbytedbError> {
        let mut user = self.get_user(username).await?.ok_or_else(|| {
            HyperbytedbError::Internal(format!("user not found: {username}").into())
        })?;
        user.privileges.insert(database.to_string(), privilege);
        let rdb = self.db.clone();
        let username_owned = username.to_string();
        let key = user_key(username);
        let value = serde_json::to_vec(&user)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.user_cache.write().insert(username_owned, user);
        Ok(())
    }

    async fn revoke_privilege(
        &self,
        username: &str,
        database: &str,
    ) -> Result<(), HyperbytedbError> {
        let mut user = self.get_user(username).await?.ok_or_else(|| {
            HyperbytedbError::Internal(format!("user not found: {username}").into())
        })?;
        user.privileges.remove(database);
        let rdb = self.db.clone();
        let username_owned = username.to_string();
        let key = user_key(username);
        let value = serde_json::to_vec(&user)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key, value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        self.user_cache.write().insert(username_owned, user);
        Ok(())
    }

    async fn delete_measurement(
        &self,
        db: &str,
        rp: &str,
        name: &str,
    ) -> Result<(), HyperbytedbError> {
        let _forget = BumpOnExit(&self.registration_epoch);
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let name_owned = name.to_string();
        let key = meas_key(db, rp, name);
        // A dropped measurement's tombstones go with it: kept, they hid the
        // points of a measurement later written under the same name, and one
        // naming a column it lacked failed every query on it.
        let tombstone_prefix = format!("tombstone:{db}:{rp}:{name}:");
        let series_to_delete = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.delete_cf(&cf, key).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            let mut tombstones = Vec::new();
            for item in rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(tombstone_prefix.as_bytes(), rocksdb::Direction::Forward),
            ) {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(tombstone_prefix.as_bytes()) {
                    break;
                }
                tombstones.push(key);
            }
            for k in tombstones {
                rdb.delete_cf(&cf, k).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
            }

            // Sweep series rows for this measurement across all retention policies.
            // The series key is rp-scoped (`series:{db}:{rp}:{meas}:{id}`) so we
            // can't form a measurement-only prefix; scan `series:{db}:` and filter.
            let series_db_prefix = format!("series:{}:", db_owned);
            let mut series_to_delete = Vec::new();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(series_db_prefix.as_bytes(), rocksdb::Direction::Forward),
            );
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(series_db_prefix.as_bytes()) {
                    break;
                }
                if let Ok(s) = std::str::from_utf8(&key)
                    && let Some((kdb, _rp, kmeas, _id)) = parse_series_storage_key(s)
                    && kdb == db_owned
                    && kmeas == name_owned
                {
                    series_to_delete.push((key.to_vec(), s.to_string()));
                }
            }
            for (k, _) in &series_to_delete {
                rdb.delete_cf(&cf, k).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
            }
            Ok(series_to_delete)
        })
        .await?;

        let cache_key = format!("{}:{}:{}", db, rp, name);
        self.tombstone_cache.write().remove(&cache_key);
        self.meas_cache.write().remove(&cache_key);
        self.meas_list_cache.write().remove(db);
        {
            let tag_prefix = format!("tag_val:{}:{}:{}:", db, rp, name);
            self.tag_known
                .write()
                .retain(|k| !k.starts_with(&tag_prefix));
            let count_prefix = format!("{db}:{rp}:{name}:");
            self.tag_count_cache
                .write()
                .retain(|k, _| !k.starts_with(&count_prefix));
            let mut series_known = self.series_known.write();
            for (_, s) in &series_to_delete {
                series_known.remove(s);
            }
        }
        // Bump the structural generation so the `meas_list_cache`
        // snapshot for this database invalidates on next read.
        self.generation.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn store_tombstone(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        predicate_sql: &str,
    ) -> Result<String, HyperbytedbError> {
        let id = uuid::Uuid::new_v4().to_string();
        self.import_tombstone(db, rp, measurement, &id, predicate_sql)
            .await?;
        Ok(id)
    }

    async fn import_tombstone(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        id: &str,
        predicate_sql: &str,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("tombstone:{}:{}:{}:{}", db, rp, measurement, id);
        let predicate = predicate_sql.as_bytes().to_vec();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key.as_bytes(), &predicate).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        let tomb_key = format!("{}:{}:{}", db, rp, measurement);
        self.tombstone_cache.write().remove(&tomb_key);
        Ok(())
    }

    async fn list_tombstones(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<Vec<(String, String)>, HyperbytedbError> {
        let tomb_key = format!("{}:{}:{}", db, rp, measurement);
        {
            let cache = self.tombstone_cache.read();
            if let Some(entries) = cache.get(&tomb_key) {
                return Ok(entries.clone());
            }
        }

        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let rp_owned = rp.to_string();
        let meas_owned = measurement.to_string();
        let results = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = format!("tombstone:{}:{}:{}:", db_owned, rp_owned, meas_owned);
            let prefix_bytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            );
            let mut results = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix_bytes) {
                    break;
                }
                let id = std::str::from_utf8(&key[prefix.len()..])
                    .unwrap_or("")
                    .to_string();
                let predicate = std::str::from_utf8(&value).unwrap_or("").to_string();
                results.push((id, predicate));
            }
            Ok(results)
        })
        .await?;

        self.tombstone_cache
            .write()
            .insert(tomb_key, results.clone());
        Ok(results)
    }

    async fn remove_tombstone(&self, db: &str, tombstone_id: &str) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        let tombstone_id_owned = tombstone_id.to_string();
        let removed = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = format!("tombstone:{}:", db_owned);
            let prefix_bytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            );
            for item in iter {
                let (key, _) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix_bytes) {
                    break;
                }
                if let Ok(k) = std::str::from_utf8(&key)
                    && k.ends_with(&tombstone_id_owned)
                {
                    rdb.delete_cf(&cf, &key).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await?;
        if removed {
            let prefix = format!("{}:", db);
            self.tombstone_cache
                .write()
                .retain(|k, _| !k.starts_with(&prefix));
        }
        Ok(())
    }

    async fn get_setting(
        &self,
        name: &str,
    ) -> Result<Option<crate::domain::setting::SettingValue>, HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("setting:{name}");
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match rdb.get_cf(&cf, key.as_bytes()) {
                Ok(Some(v)) => serde_json::from_slice(&v).map(Some).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                }),
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await
    }

    async fn set_setting(
        &self,
        name: &str,
        value: Option<crate::domain::setting::SettingValue>,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("setting:{name}");
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let result = match value {
                Some(v) => rdb.put_cf(
                    &cf,
                    key.as_bytes(),
                    serde_json::to_vec(&v).unwrap_or_default(),
                ),
                None => rdb.delete_cf(&cf, key.as_bytes()),
            };
            result
                .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))
        })
        .await
    }

    async fn store_continuous_query(
        &self,
        db: &str,
        name: &str,
        definition: &ContinuousQueryDef,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("cq:{}:{}", db, name);
        let value = serde_json::to_vec(definition)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key.as_bytes(), value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        *self.cq_cache.write() = None;
        Ok(())
    }

    async fn get_continuous_query(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<ContinuousQueryDef>, HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("cq:{}:{}", db, name);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match rdb.get_cf(&cf, key.as_bytes()) {
                Ok(Some(v)) => {
                    let def: ContinuousQueryDef = serde_json::from_slice(&v).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    Ok(Some(def))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await
    }

    async fn list_continuous_queries(
        &self,
        db: &str,
    ) -> Result<Vec<ContinuousQueryDef>, HyperbytedbError> {
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = format!("cq:{}:", db_owned);
            let prefix_bytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            );
            let mut results = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix_bytes) {
                    break;
                }
                let def: ContinuousQueryDef = serde_json::from_slice(&value).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                results.push(def);
            }
            Ok(results)
        })
        .await
    }

    async fn list_all_continuous_queries(
        &self,
    ) -> Result<Vec<ContinuousQueryDef>, HyperbytedbError> {
        {
            let cache = self.cq_cache.read();
            if let Some(ref entries) = *cache {
                return Ok(entries.clone());
            }
        }

        let rdb = self.db.clone();
        let results = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = b"cq:";
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix, rocksdb::Direction::Forward),
            );
            let mut results = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                let def: ContinuousQueryDef = serde_json::from_slice(&value).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                results.push(def);
            }
            Ok(results)
        })
        .await?;

        *self.cq_cache.write() = Some(results.clone());
        Ok(results)
    }

    async fn drop_continuous_query(&self, db: &str, name: &str) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("cq:{}:{}", db, name);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.delete_cf(&cf, key.as_bytes()).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        *self.cq_cache.write() = None;
        Ok(())
    }

    async fn store_materialized_view(
        &self,
        db: &str,
        name: &str,
        definition: &MaterializedViewDef,
    ) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("mv:{}:{}", db, name);
        let value = serde_json::to_vec(definition)
            .map_err(|e| HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e)))?;
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.put_cf(&cf, key.as_bytes(), value).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        *self.mv_cache.write() = None;
        Ok(())
    }

    async fn get_materialized_view(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<MaterializedViewDef>, HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("mv:{}:{}", db, name);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            match rdb.get_cf(&cf, key.as_bytes()) {
                Ok(Some(v)) => {
                    let def: MaterializedViewDef = serde_json::from_slice(&v).map_err(|e| {
                        HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                    })?;
                    Ok(Some(def))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(HyperbytedbError::Metadata(
                    crate::error::ChainedError::from_error(e),
                )),
            }
        })
        .await
    }

    async fn list_materialized_views(
        &self,
        db: &str,
    ) -> Result<Vec<MaterializedViewDef>, HyperbytedbError> {
        let rdb = self.db.clone();
        let db_owned = db.to_string();
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = format!("mv:{}:", db_owned);
            let prefix_bytes = prefix.as_bytes();
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            );
            let mut results = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix_bytes) {
                    break;
                }
                let def: MaterializedViewDef = serde_json::from_slice(&value).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                results.push(def);
            }
            Ok(results)
        })
        .await
    }

    async fn list_all_materialized_views(
        &self,
    ) -> Result<Vec<MaterializedViewDef>, HyperbytedbError> {
        {
            let cache = self.mv_cache.read();
            if let Some(ref entries) = *cache {
                return Ok(entries.clone());
            }
        }

        let rdb = self.db.clone();
        let results = meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            let prefix = b"mv:";
            let iter = rdb.iterator_cf_opt(
                &cf,
                rocksdb::ReadOptions::default(),
                IteratorMode::From(prefix, rocksdb::Direction::Forward),
            );
            let mut results = Vec::new();
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                let def: MaterializedViewDef = serde_json::from_slice(&value).map_err(|e| {
                    HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
                })?;
                results.push(def);
            }
            Ok(results)
        })
        .await?;

        *self.mv_cache.write() = Some(results.clone());
        Ok(results)
    }

    async fn drop_materialized_view(&self, db: &str, name: &str) -> Result<(), HyperbytedbError> {
        let rdb = self.db.clone();
        let key = format!("mv:{}:{}", db, name);
        meta_blocking(move || {
            let cf = rdb.cf_handle(META_CF).ok_or_else(|| {
                HyperbytedbError::Metadata("metadata column family not found".into())
            })?;
            rdb.delete_cf(&cf, key.as_bytes()).map_err(|e| {
                HyperbytedbError::Metadata(crate::error::ChainedError::from_error(e))
            })?;
            Ok(())
        })
        .await?;
        *self.mv_cache.write() = None;
        Ok(())
    }
}

#[cfg(test)]
mod series_range_tests {
    use super::*;

    /// Backfill adds the keys a measurement lacks and keeps the list sorted.
    #[tokio::test]
    async fn backfill_adds_missing_tag_keys() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        let cpu = MeasurementMeta {
            name: "cpu".into(),
            tag_keys: vec!["host".into()],
            ..Default::default()
        };
        meta.register_metadata_batch("db", "autogen", &[cpu], &[])
            .await
            .unwrap();
        meta.backfill_tag_keys("db", "autogen", "cpu", vec![("dc".into(), "x".into())])
            .await
            .unwrap();
        let got = meta
            .get_measurement("db", "autogen", "cpu")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.tag_keys, ["dc", "host"]);
    }

    /// Backfill for a measurement not yet known creates it with the keys.
    #[tokio::test]
    async fn backfill_creates_unknown_measurement() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        meta.backfill_tag_keys("db", "autogen", "mem", vec![("host".into(), "a".into())])
            .await
            .unwrap();
        let got = meta
            .get_measurement("db", "autogen", "mem")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.tag_keys, ["host"]);
        assert!(got.field_types.is_empty());
    }

    /// A tombstone imported from a peer keeps the peer's id, so importing it
    /// again (every metadata resync does) leaves one copy, not two.
    #[tokio::test]
    async fn importing_a_tombstone_twice_keeps_one_copy() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        let id = meta
            .store_tombstone("db", "autogen", "m", "host = 'a'")
            .await
            .unwrap();
        for _ in 0..2 {
            meta.import_tombstone("db", "autogen", "m", &id, "host = 'a'")
                .await
                .unwrap();
        }
        let all = meta.list_tombstones("db", "autogen", "m").await.unwrap();
        assert_eq!(all, vec![(id, "host = 'a'".to_string())]);
    }

    /// A node upgraded from a release whose syncs copied tombstones (each
    /// resync stored the peer's list again under fresh ids) keeps one copy of
    /// each predicate after it restarts: every copy was spliced into every
    /// query on the measurement. The smallest id survives, so nodes holding
    /// the same copies keep the same one.
    #[tokio::test]
    async fn reopening_keeps_one_copy_of_each_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let mut ids = Vec::new();
        {
            let meta = RocksDbMetadata::open(dir.path()).unwrap();
            for _ in 0..3 {
                ids.push(
                    meta.store_tombstone("db", "autogen", "m", "host = 'a'")
                        .await
                        .unwrap(),
                );
            }
            meta.store_tombstone("db", "autogen", "m", "host = 'b'")
                .await
                .unwrap();
            meta.store_tombstone("db", "autogen", "other", "host = 'a'")
                .await
                .unwrap();
        }
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        let m = meta.list_tombstones("db", "autogen", "m").await.unwrap();
        let mut preds: Vec<&str> = m.iter().map(|(_, p)| p.as_str()).collect();
        preds.sort_unstable();
        assert_eq!(preds, ["host = 'a'", "host = 'b'"]);
        let kept = m.iter().find(|(_, p)| p == "host = 'a'").unwrap();
        assert_eq!(&kept.0, ids.iter().min().unwrap());
        let other = meta
            .list_tombstones("db", "autogen", "other")
            .await
            .unwrap();
        assert_eq!(other.len(), 1);
    }

    /// A tag value already on disk is not new after a restart: rewriting
    /// host=a after one counted it again (SHOW TAG VALUES CARDINALITY 3 for
    /// a and b) and made it look new to the cardinality limit.
    #[tokio::test]
    async fn rewriting_a_known_tag_value_after_restart_does_not_count_it() {
        async fn write(meta: &RocksDbMetadata, host: &str, batch: bool) {
            let tags = vec![("host".to_string(), host.to_string())];
            if batch {
                meta.register_metadata_batch("db", "autogen", &[], &[("m".to_string(), tags)])
                    .await
                    .unwrap();
            } else {
                meta.store_tag_values_batch("db", "autogen", "m", &tags)
                    .await
                    .unwrap();
            }
        }
        async fn count(meta: &RocksDbMetadata) -> usize {
            meta.count_tag_values("db", "autogen", "host", Some("m"))
                .await
                .unwrap()
        }
        for batch in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let meta = RocksDbMetadata::open(dir.path()).unwrap();
            meta.warm_tag_value_counts().await.unwrap();
            write(&meta, "a", batch).await;
            write(&meta, "b", batch).await;
            write(&meta, "a", batch).await;
            assert_eq!(count(&meta).await, 2, "batch={batch}: before restart");

            drop(meta);
            let meta = RocksDbMetadata::open(dir.path()).unwrap();
            meta.warm_tag_value_counts().await.unwrap();
            assert_eq!(count(&meta).await, 2, "batch={batch}: after restart");
            assert!(
                meta.tag_value_is_known("db", "autogen", "m", "host", "a")
                    .await
                    .unwrap(),
                "batch={batch}: a value on disk is known after a restart"
            );
            write(&meta, "a", batch).await;
            write(&meta, "c", batch).await;
            assert_eq!(
                count(&meta).await,
                3,
                "batch={batch}: a rewrite after restart"
            );

            // Not warmed (warm failed): a rewrite is still not counted, and a
            // new value does not start a partial count.
            drop(meta);
            let meta = RocksDbMetadata::open(dir.path()).unwrap();
            write(&meta, "b", batch).await;
            write(&meta, "d", batch).await;
            assert_eq!(count(&meta).await, 4, "batch={batch}: unwarmed");
        }
    }

    /// A write whose caller is dropped mid-way still counts the values it
    /// stored: the blocking task finishes the write, and a retry then finds
    /// them in storage and would not count them again.
    #[tokio::test]
    async fn a_cancelled_tag_write_still_counts_what_it_stored() {
        for batch in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let meta = RocksDbMetadata::open(dir.path()).unwrap();
            meta.warm_tag_value_counts().await.unwrap();
            // A count already cached, so a missed bump is not read from storage.
            let b = vec![("host".to_string(), "b".to_string())];
            meta.store_tag_values_batch("db", "autogen", "m", &b)
                .await
                .unwrap();
            assert_eq!(
                meta.count_tag_values("db", "autogen", "host", Some("m"))
                    .await
                    .unwrap(),
                1
            );
            let tags = vec![("host".to_string(), "a".to_string())];
            let entries = [("m".to_string(), tags.clone())];
            // Polled once (the blocking write starts), then dropped.
            if batch {
                let write = meta.register_metadata_batch("db", "autogen", &[], &entries);
                assert!(futures::FutureExt::now_or_never(write).is_none());
            } else {
                let write = meta.store_tag_values_batch("db", "autogen", "m", &tags);
                assert!(futures::FutureExt::now_or_never(write).is_none());
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            meta.store_tag_values_batch("db", "autogen", "m", &tags)
                .await
                .unwrap();
            assert_eq!(
                meta.count_tag_values("db", "autogen", "host", Some("m"))
                    .await
                    .unwrap(),
                2,
                "batch={batch}"
            );
        }
    }

    /// Two writers that both see a value as new count it once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_of_a_new_tag_value_count_it_once() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Arc::new(RocksDbMetadata::open(dir.path()).unwrap());
        meta.warm_tag_value_counts().await.unwrap();
        for round in 0..50 {
            let value = format!("h{round}");
            let writers: Vec<_> = (0..8)
                .map(|_| {
                    let meta = meta.clone();
                    let tags = vec![("host".to_string(), value.clone())];
                    tokio::spawn(async move {
                        meta.store_tag_values_batch("db", "autogen", "m", &tags)
                            .await
                            .unwrap();
                    })
                })
                .collect();
            for w in writers {
                w.await.unwrap();
            }
        }
        assert_eq!(
            meta.count_tag_values("db", "autogen", "host", Some("m"))
                .await
                .unwrap(),
            50
        );
    }

    #[test]
    fn series_index_counts_follow_every_mutation() {
        let key = |m: &str, id: u64| format!("{}{id:016x}", series_prefix("db", "rp", m));
        let cpu = series_prefix("db", "rp", "cpu");
        let mem = series_prefix("db", "rp", "mem");
        let mut idx = SeriesIndex::default();
        for id in 0..10 {
            assert!(idx.insert(key("cpu", id)));
        }
        assert!(
            !idx.insert(key("cpu", 3)),
            "a duplicate is not counted twice"
        );
        idx.insert(key("mem", 1));
        assert_eq!((idx.count(&cpu), idx.count(&mem)), (10, 1));

        assert!(idx.remove(&key("cpu", 0)));
        assert!(
            !idx.remove(&key("cpu", 0)),
            "an absent key is not counted down"
        );
        assert_eq!(idx.count(&cpu), 9);

        idx.retain(|k| !k.starts_with(&cpu) || k.ends_with('9'));
        assert_eq!((idx.count(&cpu), idx.count(&mem)), (1, 1));

        idx.retain(|k| !k.starts_with(&mem));
        assert_eq!(idx.count(&mem), 0);
        assert!(
            !idx.counts.contains_key(&mem),
            "an emptied prefix is dropped"
        );

        idx.replace([key("mem", 5), key("mem", 6)].into());
        assert_eq!((idx.count(&cpu), idx.count(&mem)), (0, 2));
    }

    /// The full-range count is answered from the series index once it is
    /// warmed, and must agree with the series on disk after every kind of
    /// series delete.
    #[tokio::test]
    async fn series_count_matches_disk_through_deletes() {
        async fn assert_counts(meta: &RocksDbMetadata, step: &str) {
            for m in ["cpu", "mem"] {
                let on_disk = meta
                    .list_series_ids("db", "autogen", m)
                    .await
                    .unwrap()
                    .len() as u64;
                let counted = meta
                    .count_series_ids_in_range("db", "autogen", m, 0, u64::MAX)
                    .await
                    .unwrap();
                assert_eq!(counted, on_disk, "{step}: {m}");
            }
        }
        async fn register(meta: &RocksDbMetadata, m: &str, ids: std::ops::Range<u64>) {
            let series: Vec<(u64, BTreeMap<String, String>)> = ids
                .map(|id| (id, [("host".to_string(), format!("h{id}"))].into()))
                .collect();
            meta.register_series_batch("db", "autogen", m, &series)
                .await
                .unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        meta.create_database("db").await.unwrap();
        register(&meta, "cpu", 0..40).await;
        assert!(!meta.series_warmed.load(Ordering::Acquire));
        assert_counts(&meta, "before warm").await;

        meta.warm_series().await.unwrap();
        assert_eq!(
            meta.count_series_ids_in_range("db", "autogen", "cpu", 0, u64::MAX)
                .await
                .unwrap(),
            40
        );
        register(&meta, "cpu", 30..60).await;
        register(&meta, "mem", 0..5).await;
        assert_counts(&meta, "after overlapping writes").await;

        meta.delete_series_in_range("db", "autogen", "cpu", 10, 20)
            .await
            .unwrap();
        assert_counts(&meta, "after range delete").await;

        meta.delete_series_matching("db", "autogen", Some("mem"), "")
            .await
            .unwrap();
        assert_counts(&meta, "after DROP SERIES FROM mem").await;

        register(&meta, "mem", 0..3).await;
        meta.delete_measurement("db", "autogen", "cpu")
            .await
            .unwrap();
        assert_counts(&meta, "after DROP MEASUREMENT").await;

        meta.drop_database("db").await.unwrap();
        assert_counts(&meta, "after DROP DATABASE").await;
    }

    /// Dropping a database removes its own metadata and nothing of a database
    /// whose name it prefixes. "db:{name}" was matched as a prefix, so
    /// dropping "foo" also deleted "foobar"'s record.
    #[tokio::test]
    async fn dropping_a_database_leaves_one_it_prefixes_alone() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        for db in ["foo", "foobar"] {
            meta.create_database(db).await.unwrap();
            meta.register_measurement(
                db,
                "autogen",
                &MeasurementMeta {
                    name: "cpu".into(),
                    tag_keys: vec!["host".into()],
                    field_types: [("value".into(), 0_u8)].into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let series: Vec<(u64, BTreeMap<String, String>)> = (1..=50u64)
                .map(|id| (id, [("host".to_string(), format!("h{id}"))].into()))
                .collect();
            meta.register_series_batch(db, "autogen", "cpu", &series)
                .await
                .unwrap();
        }

        meta.drop_database("foo").await.unwrap();
        // Read back from disk, not from the in-memory caches.
        drop(meta);
        let meta = RocksDbMetadata::open(dir.path()).unwrap();

        assert!(meta.get_database("foo").await.unwrap().is_none());
        assert!(
            meta.list_series_ids("foo", "autogen", "cpu")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            meta.get_database("foobar").await.unwrap().is_some(),
            "dropping foo deleted foobar"
        );
        assert_eq!(
            meta.list_series_ids("foobar", "autogen", "cpu")
                .await
                .unwrap()
                .len(),
            50
        );
    }

    /// Ranges that start mid-space, with series exactly at `start` (in) and
    /// at `end` (out), and another measurement sorting right after this one.
    #[tokio::test]
    async fn range_counts_and_medians_cover_exactly_start_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        let ids: Vec<u64> = vec![1, 10, 100, 1_000, 1 << 40, 1 << 62, u64::MAX - 1];
        let series: Vec<(u64, BTreeMap<String, String>)> =
            ids.iter().map(|id| (*id, BTreeMap::new())).collect();
        meta.register_series_batch("db", "autogen", "cpu", &series)
            .await
            .unwrap();
        meta.register_series_batch("db", "autogen", "cpu2", &series)
            .await
            .unwrap();

        let count = |start, end| meta.count_series_ids_in_range("db", "autogen", "cpu", start, end);
        assert_eq!(count(0, u64::MAX).await.unwrap(), 7);
        assert_eq!(
            count(10, 1_000).await.unwrap(),
            2,
            "10 and 100; 1000 is the end"
        );
        assert_eq!(count(11, 1 << 40).await.unwrap(), 2, "100 and 1000");
        assert_eq!(count(1 << 40, u64::MAX).await.unwrap(), 3);
        assert_eq!(count(2, 10).await.unwrap(), 0);

        let median =
            |start, end| meta.median_series_id_in_range("db", "autogen", "cpu", start, end);
        assert_eq!(median(10, 1 << 62).await.unwrap(), Some(1_000));
        assert_eq!(median(1 << 40, u64::MAX).await.unwrap(), Some(1 << 62));
        assert_eq!(median(2, 10).await.unwrap(), None);
    }

    /// A repeated CREATE DATABASE (replicated to peers, or imported by peer
    /// sync) must not hide the existing retention policies from the next
    /// read-modify-write, which would persist the loss.
    #[tokio::test]
    async fn create_existing_database_keeps_retention_policies() {
        let dir = tempfile::tempdir().unwrap();
        let meta = RocksDbMetadata::open(dir.path()).unwrap();
        meta.create_database("db").await.unwrap();
        let policy = |name: &str| RetentionPolicy {
            name: name.to_string(),
            is_default: false,
            ..RetentionPolicy::autogen()
        };
        meta.create_retention_policy("db", policy("rp0"))
            .await
            .unwrap();

        meta.create_database("db").await.unwrap();
        meta.create_retention_policy("db", policy("rp1"))
            .await
            .unwrap();

        let names: Vec<String> = meta
            .list_retention_policies("db")
            .await
            .unwrap()
            .into_iter()
            .map(|rp| rp.name)
            .collect();
        assert_eq!(names, ["autogen", "rp0", "rp1"]);
    }
}
