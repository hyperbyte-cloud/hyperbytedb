//! chDB-native [`PointsSinkPort`] implementation.
//!
//! Writes flushed points directly into per-measurement
//! `ReplacingMergeTree` tables hosted by the same chDB session that
//! [`crate::adapters::chdb::query_adapter::ChdbQueryAdapter`] reads
//! from. Tables are auto-created on first write and auto-altered with
//! `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` when a write introduces
//! a previously-unseen tag or field.
//!
//! Schema layout for `(db, rp, measurement)` table
//! `` `<db>_<rp>_<measurement>` ``:
//!
//! ```sql
//! CREATE TABLE IF NOT EXISTS `<db>_<rp>_<measurement>` (
//!     `time`           DateTime64(9, 'UTC'),
//!     `origin_node_id` UInt64,
//!     `ingest_seq`     UInt64,
//!     <tag_col>        LowCardinality(String) or String,  -- per tag key;
//!                      plain `String` when distinct values exceed 100k
//!     <field_col>      Nullable(<chtype>)            -- one per field key
//! ) ENGINE = ReplacingMergeTree(`ingest_seq`)
//! PARTITION BY toDate(`time`)
//! ORDER BY (<sorted_tag_cols...>, `time`);
//! ```
//!
//! Tag/field collisions reuse [`crate::domain::chdb_naming::tag_column_name`],
//! which delegates to the same logic as the Parquet writer
//! ([`crate::domain::column_mapping::tag_column_name`]) so
//! the TimeseriesQL→ClickHouse translator produces identical column
//! references regardless of storage format.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;

use arrow::array::Array;
use arrow::array::{
    ArrayRef, DictionaryArray, Float64Array, Float64Builder, Int32Array, Int64Builder, RecordBatch,
    StringArray, StringBuilder, TimestampNanosecondArray, UInt8Builder, UInt64Array, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
use async_trait::async_trait;
use chdb_rust::InsertOptions;
use chdb_rust::arrow_insert::insert_record_batch_direct;
use chdb_rust::format::OutputFormat;
use metrics::{counter, histogram};
use parking_lot::RwLock;

use crate::adapters::chdb::catalog;
use crate::adapters::chdb::connection_pool::ChdbConnectionPool;
use crate::adapters::chdb::session::{SharedSession, execute_connection};
use crate::domain::chdb_naming::{
    FIELD_SEQS, FIELD_SEQS_TYPE, field_column_name, quote_backticks, quoted_series_table_name,
    quoted_table_name, tag_column_name, unquoted_series_table_name, unquoted_table_name,
};
use crate::domain::field_type::{merge_field_type_map, widen_field_disc};
use crate::domain::measurement::MeasurementMeta;
use crate::domain::point::{FieldValue, Point};
use crate::domain::series::series_id_for_point;

/// Series ids are already well-mixed hashes; foldhash is far cheaper than
/// std's SipHash for these per-point membership checks.
type IdSet = HashSet<u64, foldhash::fast::FixedState>;
use crate::error::HyperbytedbError;
use crate::ports::metadata::MetadataPort;
use crate::ports::points_sink::{PointsSinkPort, WriteAck};

/// Default threshold when no `[chdb].tag_low_cardinality_max` or cardinality
/// config is available (e.g. unit tests constructing the adapter directly).
#[cfg(test)]
pub const DEFAULT_TAG_LOW_CARDINALITY_MAX: usize = 100_000;

/// Column kind for tags and fields. Tags use `LowCardinality(String)` only
/// while distinct value count stays at or below the configured threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ColumnKind {
    TagLowCardinality,
    TagString,
    Field(u8),
}

impl ColumnKind {
    fn ch_column_type(self) -> &'static str {
        match self {
            ColumnKind::TagLowCardinality => "LowCardinality(String)",
            ColumnKind::TagString => "String",
            ColumnKind::Field(0) => "Nullable(Float64)",
            ColumnKind::Field(1) => "Nullable(Int64)",
            ColumnKind::Field(2) => "Nullable(UInt64)",
            ColumnKind::Field(3) => "Nullable(String)",
            ColumnKind::Field(4) => "Nullable(UInt8)",
            // Unknown discriminant: fall back to Float64 to mirror the
            // Parquet writer's identical fallback behaviour. Should not
            // be reachable in practice (`FieldValue::type_discriminant`
            // only emits 0..=4).
            ColumnKind::Field(_) => "Nullable(Float64)",
        }
    }

    /// The type with its compression codec, for DDL. Measured on TSBS data
    /// (35M rows, values every 10 s, sorted by series and time): integers
    /// halve with `T64` (33 to 18 MB a column) and floats shrink a tenth with
    /// `Gorilla` against the default LZ4.
    fn ch_column_ddl(self) -> String {
        let codec = match self {
            ColumnKind::Field(1) | ColumnKind::Field(2) => " CODEC(T64, ZSTD(1))",
            ColumnKind::Field(3) => " CODEC(ZSTD(1))",
            ColumnKind::Field(4) => "",
            ColumnKind::Field(_) => " CODEC(Gorilla, ZSTD(1))",
            ColumnKind::TagLowCardinality | ColumnKind::TagString => "",
        };
        format!("{}{codec}", self.ch_column_type())
    }
}

/// Split a measurement's metadata into the FACT schema (field columns) and the
/// SERIES schema (tag columns). Both start not [`TableSchema::materialized`].
fn table_schema_from_measurement_meta(
    meas_meta: &MeasurementMeta,
    tag_kinds: &HashMap<String, ColumnKind>,
) -> (TableSchema, TableSchema) {
    let field_name_set: HashSet<&str> = meas_meta.field_types.keys().map(String::as_str).collect();
    let mut field_cols = HashMap::with_capacity(meas_meta.field_types.len());
    let mut tag_cols = HashMap::with_capacity(meas_meta.tag_keys.len());

    for tag_key in &meas_meta.tag_keys {
        let phys = tag_column_name(tag_key, &field_name_set);
        let kind = tag_kinds
            .get(tag_key)
            .copied()
            .unwrap_or(ColumnKind::TagLowCardinality);
        tag_cols.insert(phys, kind);
    }
    for (field_key, disc) in &meas_meta.field_types {
        let phys = field_column_name(field_key);
        field_cols.insert(phys, ColumnKind::Field(*disc));
    }

    (
        TableSchema {
            columns: field_cols,
            materialized: false,
            columns_verified: false,
        },
        TableSchema {
            columns: tag_cols,
            materialized: false,
            columns_verified: false,
        },
    )
}

/// A chDB error for a table that does not exist.
fn is_unknown_table(msg: &str) -> bool {
    msg.contains("UNKNOWN_TABLE") || msg.contains("Code: 60.") || msg.contains("doesn't exist")
}

fn tag_column_kind(distinct_values: usize, threshold: usize) -> ColumnKind {
    if distinct_values > threshold {
        ColumnKind::TagString
    } else {
        ColumnKind::TagLowCardinality
    }
}

/// In-memory representation of a `(db, rp, measurement)` table's
/// physical schema. The native adapter keeps one of these per table
/// in [`ChdbNativeAdapter::schemas`] and consults it before every
/// `INSERT` so unseen tags/fields can be added with a single
/// `ALTER TABLE`.
#[derive(Debug, Clone, Default)]
struct TableSchema {
    /// Physical column name → kind. Includes only user-driven columns
    /// (tags + fields); the fixed `time`, `origin_node_id`, and
    /// `ingest_seq` columns are implicit.
    columns: HashMap<String, ColumnKind>,
    /// `true` once this process has run `CREATE TABLE` / `ALTER` against
    /// chDB for this table. Metadata-only warm entries leave this `false`
    /// so the first post-restart flush still issues `CREATE TABLE IF NOT
    /// EXISTS` and tag-type reconciliation `MODIFY`s.
    materialized: bool,
    /// `true` once an engine probe (`DESCRIBE TABLE`) has been merged into
    /// `columns`, so the cache holds every column the engine has. Paths that
    /// mark a table materialized from partial knowledge -- the metadata warm
    /// and engine sync at startup, MV destination DDL with summing columns --
    /// leave it `false`, and `ensure_table` probes until it is set.
    ///
    /// Probing on every write cost ~0.5s per Arrow build under load; trusting
    /// `materialized` alone instead broke MV rollups (a missing column shifts
    /// the positional `INSERT ... SELECT *`, so values land in the wrong
    /// columns).
    columns_verified: bool,
}

impl TableSchema {
    fn knows(&self, col: &str, kind: ColumnKind) -> bool {
        self.columns.get(col) == Some(&kind)
    }
}

#[derive(Clone, Eq, PartialEq, Hash)]
struct TableKey {
    db: String,
    rp: String,
    measurement: String,
}

fn table_cache_capacity(max_entries: usize) -> NonZeroUsize {
    let effective = if max_entries == 0 {
        crate::config::default_schema_cache_max_entries()
    } else {
        max_entries
    };
    NonZeroUsize::new(effective.max(1)).unwrap_or(NonZeroUsize::MIN)
}

fn schema_cache_get(
    cache: &mut LruCache<TableKey, TableSchema>,
    key: &TableKey,
) -> Option<TableSchema> {
    cache.get(key).cloned()
}

fn schema_cache_entry<'a>(
    cache: &'a mut LruCache<TableKey, TableSchema>,
    key: &TableKey,
) -> &'a mut TableSchema {
    if !cache.contains(key) {
        cache.put(key.clone(), TableSchema::default());
    }
    cache
        .get_mut(key)
        .unwrap_or_else(|| unreachable!("key present after contains/put"))
}

/// chDB-native `PointsSinkPort`.
pub struct ChdbNativeAdapter {
    session: SharedSession,
    /// Optional metadata store for per-tag distinct value counts (DDL only).
    metadata: Option<Arc<dyn MetadataPort>>,
    /// Cached per-table FACT schemas (field columns only — tags live on the
    /// `_series` table). Hot-path reads take the read lock; schema mutations
    /// take the write lock plus the per-table mutex below to serialise
    /// concurrent ADD COLUMN attempts on the same table.
    schemas: Arc<RwLock<LruCache<TableKey, TableSchema>>>,
    /// Cached per-table SERIES (tag dimension) schemas, parallel to `schemas`.
    /// Holds the tag columns of the `<table>_series` table. New tag *keys*
    /// ALTER this table, never the fact table.
    series_schemas: Arc<RwLock<LruCache<TableKey, TableSchema>>>,
    /// Per-table set of `series_id`s already inserted into the `_series`
    /// dimension table and persisted to metadata, so steady-state flushes skip
    /// the dimension insert + metadata write. Loaded on startup by
    /// [`Self::warm_series_from_metadata`]. A lean `HashSet<u64>` — the
    /// authoritative `series_id → tags` map lives in the metadata layer.
    known_series: Arc<RwLock<LruCache<TableKey, IdSet>>>,
    /// `DESCRIBE TABLE` probes issued by `ensure_table`; see there.
    engine_probes: Arc<std::sync::atomic::AtomicU64>,
    /// Per-table async mutex serialising DDL. Without this two
    /// concurrent flush tasks for the same measurement could each
    /// observe the cache miss, race on `ALTER TABLE`, and one could
    /// fail loudly on a duplicate-column error. With it, the second
    /// caller waits, sees the cached schema, and is a no-op.
    ddl_locks: Arc<tokio::sync::Mutex<LruCache<TableKey, Arc<tokio::sync::Mutex<()>>>>>,
    cache_capacity: NonZeroUsize,
    /// When true (default), inserts go through the Arrow C Data Interface
    /// (`INSERT INTO … SELECT * FROM ArrowStream(...)`) instead of building a
    /// giant `INSERT … VALUES` SQL string. The Arrow path avoids SQL
    /// serialization + re-parsing and is several times faster. Set
    /// `HYPERBYTEDB_DISABLE_ARROW_INSERT=1` to fall back to the SQL path.
    use_arrow: bool,
    /// Latest-row tables and overwrite logs; see [`fact_extras`].
    extras: Arc<crate::adapters::chdb::fact_extras::FactExtras>,
    /// ClickHouse insert SETTINGS for Arrow bulk paths (from `[chdb]` config).
    insert_options: InsertOptions,
    /// Distinct tag values per key above which DDL uses plain `String`.
    tag_low_cardinality_max: usize,
}

impl ChdbNativeAdapter {
    pub fn new(session: SharedSession) -> Self {
        Self::with_metadata(session, None)
    }

    pub fn with_metadata(session: SharedSession, metadata: Option<Arc<dyn MetadataPort>>) -> Self {
        Self::with_metadata_and_cache_limit(
            session,
            metadata,
            crate::config::default_schema_cache_max_entries(),
            InsertOptions::default_bulk(),
            crate::config::default_tag_low_cardinality_max(),
        )
    }

    pub fn with_metadata_and_cache_limit(
        session: SharedSession,
        metadata: Option<Arc<dyn MetadataPort>>,
        schema_cache_max_entries: usize,
        insert_options: InsertOptions,
        tag_low_cardinality_max: usize,
    ) -> Self {
        let cache_capacity = table_cache_capacity(schema_cache_max_entries);
        let use_arrow = std::env::var("HYPERBYTEDB_DISABLE_ARROW_INSERT").is_err();
        Self {
            session,
            metadata,
            schemas: Arc::new(RwLock::new(LruCache::new(cache_capacity))),
            series_schemas: Arc::new(RwLock::new(LruCache::new(cache_capacity))),
            known_series: Arc::new(RwLock::new(LruCache::new(cache_capacity))),
            engine_probes: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            ddl_locks: Arc::new(tokio::sync::Mutex::new(LruCache::new(cache_capacity))),
            cache_capacity,
            use_arrow,
            extras: Arc::default(),
            insert_options,
            tag_low_cardinality_max,
        }
    }

    /// Screen `batch` for overwrites and insert it (see [`fact_extras`]).
    async fn screened_insert(
        &self,
        key: &TableKey,
        ensured: &EnsuredTable,
        batch: RecordBatch,
    ) -> Result<(), HyperbytedbError> {
        let extras = self.extras.table(&key.db, &key.rp, &key.measurement);
        let extras = extras.as_ref();
        extras
            .screened_insert(&self.session, &ensured.table, batch, |b| async move {
                self.insert_batch(&ensured.table, b.clone()).await?;
                extras
                    .feed_latest_rows(&b, |table, rows| async move {
                        self.insert_batch(&table, rows).await
                    })
                    .await;
                Ok(())
            })
            .await
    }

    async fn insert_batch(&self, table: &str, batch: RecordBatch) -> Result<(), HyperbytedbError> {
        let pool = self.session.pool()?;
        let table = table.to_string();
        let insert_options = self.insert_options.clone();
        tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                checked_insert_direct(conn, &table, batch, insert_options)
                    .map_err(|e| HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e)))
            })
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Internal(format!("chDB arrow insert join error: {e}").into())
        })?
    }

    /// Start the task that retires logged overwrite ranges once their
    /// duplicates are merged away.
    pub fn spawn_overwrite_tidier(&self) {
        let extras = self.extras.clone();
        let session = self.session.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                for t in extras.with_overwrites() {
                    t.tidy_overwrites(&session, std::time::Duration::from_secs(300))
                        .await;
                }
            }
        });
    }

    /// Re-warm schema caches from metadata (e.g. after peer metadata sync).
    pub async fn refresh_schemas_from_metadata(&self) -> Result<usize, HyperbytedbError> {
        let warmed = self.warm_schemas_from_metadata().await?;
        let _ = self.sync_materialized_from_engine().await?;
        Ok(warmed)
    }

    /// Pre-populate the schema cache from RocksDB measurement metadata so a
    /// restart does not treat known tables as empty (skipping `ALTER` / type
    /// upgrades) or re-resolve column kinds from scratch on every table.
    ///
    /// Entries are marked not [`TableSchema::materialized`] until the next
    /// successful DDL on that table in this process.
    pub async fn warm_schemas_from_metadata(&self) -> Result<usize, HyperbytedbError> {
        let Some(meta) = &self.metadata else {
            return Ok(0);
        };

        let databases = meta.list_databases().await?;
        let mut pending: Vec<(TableKey, TableSchema, TableSchema)> = Vec::new();

        for db in databases {
            let measurements = meta.list_measurements(&db.name).await?;
            for meas_name in measurements {
                for rp in &db.retention_policies {
                    let Some(meas_meta) =
                        meta.get_measurement(&db.name, &rp.name, &meas_name).await?
                    else {
                        continue;
                    };
                    let (fact_schema, series_schema) = self
                        .table_schema_from_measurement_meta(
                            meta.as_ref(),
                            &db.name,
                            &rp.name,
                            &meas_name,
                            &meas_meta,
                        )
                        .await?;
                    if fact_schema.columns.is_empty() && series_schema.columns.is_empty() {
                        continue;
                    }
                    let key = TableKey {
                        db: db.name.clone(),
                        rp: rp.name.clone(),
                        measurement: meas_name.clone(),
                    };
                    pending.push((key, fact_schema, series_schema));
                }
            }
        }

        let cap = self.cache_capacity.get();
        let mut fact_writers = self.schemas.write();
        let mut series_writers = self.series_schemas.write();
        let mut inserted = 0usize;
        for (key, fact_schema, series_schema) in pending {
            if inserted >= cap {
                break;
            }
            fact_writers.put(key.clone(), fact_schema);
            series_writers.put(key, series_schema);
            inserted += 1;
        }

        Ok(inserted)
    }

    /// Mark schema-cache entries as materialized when the engine catalog already
    /// contains the corresponding fact / series tables (e.g. after backup restore).
    pub async fn sync_materialized_from_engine(&self) -> Result<usize, HyperbytedbError> {
        let pool = self.session.pool()?;
        let raw = tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                let sql =
                    "SELECT name FROM system.tables WHERE database = 'default' FORMAT TabSeparated";
                let result =
                    execute_connection(conn, sql, chdb_rust::format::OutputFormat::TabSeparated);
                match result {
                    Ok(qr) => qr.data_utf8().map_err(|e| {
                        HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                    }),
                    Err(e) => Err(HyperbytedbError::Chdb(
                        crate::error::ChainedError::from_error(e),
                    )),
                }
            })
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Internal(format!("chDB materialization sync join error: {e}").into())
        })??;

        let attached: HashSet<String> = raw
            .lines()
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect();
        if attached.is_empty() {
            return Ok(0);
        }

        let keys: Vec<TableKey> = self.schemas.read().iter().map(|(k, _)| k.clone()).collect();
        let mut synced = 0usize;
        let mut fact_writers = self.schemas.write();
        let mut series_writers = self.series_schemas.write();
        for key in keys {
            let fact = unquoted_table_name(&key.db, &key.rp, &key.measurement);
            let series = unquoted_series_table_name(&key.db, &key.rp, &key.measurement);
            if attached.contains(fact.as_str())
                && fact_writers.get_mut(&key).is_some_and(|schema| {
                    if !schema.materialized {
                        schema.materialized = true;
                        true
                    } else {
                        false
                    }
                })
            {
                synced += 1;
            }
            if attached.contains(series.as_str())
                && let Some(schema) = series_writers.get_mut(&key)
                && !schema.materialized
            {
                schema.materialized = true;
            }
        }
        Ok(synced)
    }

    /// Warm the in-memory `known_series` set from durable metadata so the first
    /// post-restart flush of an existing series does not re-insert its dimension
    /// row or re-persist it. Mirrors [`Self::warm_schemas_from_metadata`].
    pub async fn warm_series_from_metadata(&self) -> Result<usize, HyperbytedbError> {
        let Some(meta) = &self.metadata else {
            return Ok(0);
        };
        let databases = meta.list_databases().await?;
        let mut warmed = 0usize;
        let cap = self.cache_capacity.get();
        for db in databases {
            let measurements = meta.list_measurements(&db.name).await?;
            for meas_name in &measurements {
                for rp in &db.retention_policies {
                    // Stop once the cache is full — warming more would just
                    // evict earlier entries. Checked under a short-lived read
                    // lock so no guard is held across the metadata `await`s.
                    if self.known_series.read().len() >= cap {
                        return Ok(warmed);
                    }
                    // IDs only — decoding each series' tag map here would cost
                    // a `BTreeMap` allocation per series and dominate startup
                    // memory/time at high cardinality. The warm only needs IDs.
                    let series = meta.list_series_ids(&db.name, &rp.name, meas_name).await?;
                    if series.is_empty() {
                        continue;
                    }
                    let key = TableKey {
                        db: db.name.clone(),
                        rp: rp.name.clone(),
                        measurement: meas_name.clone(),
                    };
                    let ids: IdSet = series.into_iter().collect();
                    warmed += ids.len();
                    self.known_series.write().put(key, ids);
                }
            }
        }
        Ok(warmed)
    }

    /// True if `series_id` is already registered (dimension row inserted +
    /// persisted) for this table.
    /// How many times `ensure_table` has probed the engine's columns.
    ///
    /// Test support.
    #[doc(hidden)]
    pub fn engine_probe_count(&self) -> u64 {
        self.engine_probes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn series_known(&self, key: &TableKey, sid: u64) -> bool {
        let map = self.known_series.read();
        map.peek(key).is_some_and(|s| s.contains(&sid))
    }

    /// The first point of each series in `sids` not yet registered for this
    /// table. One lock and one table lookup for the batch: looking each point
    /// up separately re-hashed the table key's three strings per point
    /// (`series_known` was 6% of a node's CPU on n3).
    fn unregistered_series<'p, P: Borrow<Point>>(
        &self,
        key: &TableKey,
        points: &'p [P],
        sids: &[u64],
    ) -> Vec<(u64, &'p Point)> {
        let map = self.known_series.read();
        let known = map.peek(key);
        let mut seen = IdSet::default();
        let mut out = Vec::new();
        for (i, &sid) in sids.iter().enumerate() {
            if known.is_some_and(|s| s.contains(&sid)) || !seen.insert(sid) {
                continue;
            }
            out.push((sid, points[i].borrow()));
        }
        out
    }

    /// Record `series_id`s as registered for this table.
    fn mark_series(&self, key: &TableKey, ids: impl IntoIterator<Item = u64>) {
        let mut map = self.known_series.write();
        if !map.contains(key) {
            map.put(key.clone(), IdSet::default());
        }
        if let Some(set) = map.get_mut(key) {
            set.extend(ids);
        }
    }

    /// Persist newly-flushed series + tag metadata durably before updating the
    /// in-memory dedup cache.
    async fn persist_new_series_metadata(
        &self,
        key: &TableKey,
        entries: &[(u64, BTreeMap<String, String>)],
    ) -> Result<(), HyperbytedbError> {
        let Some(meta) = &self.metadata else {
            return Ok(());
        };
        if entries.is_empty() {
            return Ok(());
        }
        meta.register_series_batch(&key.db, &key.rp, &key.measurement, entries)
            .await?;
        let mut tag_pairs: Vec<(String, String)> = Vec::new();
        for (_, tags) in entries {
            for (k, v) in tags {
                tag_pairs.push((k.clone(), v.clone()));
            }
        }
        meta.backfill_tag_keys(&key.db, &key.rp, &key.measurement, tag_pairs)
            .await
    }

    async fn ddl_mutex(&self, key: &TableKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.ddl_locks.lock().await;
        if !map.contains(key) {
            map.put(key.clone(), Arc::new(tokio::sync::Mutex::new(())));
        }
        map.get(key)
            .cloned()
            .unwrap_or_else(|| unreachable!("ddl lock present after contains/put"))
    }

    /// Load fact-table field columns from the engine catalog (`DESCRIBE TABLE`).
    async fn engine_field_columns(
        &self,
        table: &str,
    ) -> Result<HashMap<String, u8>, HyperbytedbError> {
        let pool = self.session.pool()?;
        let table = table.to_string();
        let raw = tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                let sql = format!("DESCRIBE TABLE {table}");
                let result =
                    execute_connection(conn, &sql, chdb_rust::format::OutputFormat::TabSeparated);
                match result {
                    Ok(qr) => qr.data_utf8().map_err(|e| {
                        HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                    }),
                    Err(e) => {
                        let msg = e.to_string();
                        if msg.contains("doesn't exist")
                            || msg.contains("UNKNOWN_TABLE")
                            || (msg.contains("Table") && msg.contains("not exist"))
                        {
                            Ok(String::new())
                        } else {
                            Err(HyperbytedbError::Chdb(crate::error::ChainedError::new(msg)))
                        }
                    }
                }
            })
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Internal(format!("chDB describe join error: {e}").into())
        })??;

        let skip = [
            "time",
            "origin_node_id",
            "ingest_seq",
            "series_id",
            FIELD_SEQS,
        ];
        let mut out = HashMap::new();
        for line in raw.lines().filter(|l| !l.is_empty()) {
            let mut parts = line.split('\t');
            let name = match parts.next() {
                Some(n) if !n.trim().is_empty() => n.trim(),
                _ => {
                    tracing::warn!(line = %line, "DESCRIBE TABLE: skipping row without column name");
                    continue;
                }
            };
            let ty = match parts.next() {
                Some(t) if !t.trim().is_empty() => t.trim(),
                _ => {
                    tracing::warn!(name = %name, "DESCRIBE TABLE: skipping column without type");
                    continue;
                }
            };
            if skip.contains(&name) {
                continue;
            }
            if let Some(disc) = ch_type_to_field_disc(ty) {
                out.insert(name.to_string(), disc);
            } else {
                tracing::warn!(name = %name, ty = %ty, "DESCRIBE TABLE: unrecognized column type");
            }
        }
        Ok(out)
    }

    /// Run a `chdb` statement on the shared session via
    /// `spawn_blocking`. Used for both DDL and `INSERT` paths.
    async fn execute(&self, sql: String) -> Result<(), HyperbytedbError> {
        let pool = self.session.pool()?;
        tokio::task::spawn_blocking(move || run_sync(&pool, &sql))
            .await
            .map_err(|e| HyperbytedbError::Internal(format!("chDB DDL join error: {e}").into()))?
    }

    /// This table's cached fact (fields) and series (tags) schemas.
    fn cached_schemas(&self, key: &TableKey) -> (TableSchema, TableSchema) {
        let cached = {
            let mut guard = self.schemas.write();
            schema_cache_get(&mut guard, key)
        }
        .unwrap_or_default();
        let series_cached = {
            let mut guard = self.series_schemas.write();
            schema_cache_get(&mut guard, key)
        }
        .unwrap_or_default();
        (cached, series_cached)
    }

    /// Run a [`DdlPlan`]: the CREATEs, then the ALTERs.
    async fn run_ddl(&self, table_unquoted: &str, plan: DdlPlan) -> Result<(), HyperbytedbError> {
        if let Some(sql) = plan.create_fact {
            tracing::debug!(table = %table_unquoted, "creating chDB native fact table");
            self.execute(sql).await?;
        }
        if let Some(sql) = plan.create_series {
            tracing::debug!(table = %table_unquoted, "creating chDB native series table");
            self.execute(sql).await?;
        }
        for stmt in plan.alters {
            tracing::debug!(table = %table_unquoted, alter = %stmt, "altering chDB native table");
            self.execute(stmt).await?;
        }
        Ok(())
    }

    /// After DDL: record the fact (fields) and series (tags) columns the
    /// tables now have. Call with the table's DDL mutex held.
    fn record_schema(
        &self,
        key: &TableKey,
        field_phys: &[(String, String, u8)],
        tag_phys: &[(String, String, ColumnKind)],
        probed: bool,
    ) {
        {
            let mut writers = self.schemas.write();
            let entry = schema_cache_entry(&mut writers, key);
            for (_, phys, d) in field_phys {
                entry.columns.insert(phys.clone(), ColumnKind::Field(*d));
            }
            entry.materialized = true;
            // `field_phys` includes what the probe found, so the cache
            // now matches the engine. Without a probe it only matches
            // if it already did.
            entry.columns_verified |= probed;
        }
        let mut writers = self.series_schemas.write();
        let entry = schema_cache_entry(&mut writers, key);
        for (_, phys, kind) in tag_phys {
            entry.columns.insert(phys.clone(), *kind);
        }
        entry.materialized = true;
    }

    /// Compute the union of tag keys across `points`, then ensure the
    /// table exists with at least those columns plus all fields. Returns
    /// the post-update schema snapshot used by the INSERT renderer.
    async fn ensure_table<P: Borrow<Point> + Sync>(
        &self,
        key: &TableKey,
        points: &[P],
    ) -> Result<EnsuredTable, HyperbytedbError> {
        let table = quoted_table_name(&key.db, &key.rp, &key.measurement)
            .as_str()
            .to_string();
        let series_table = quoted_series_table_name(&key.db, &key.rp, &key.measurement)
            .as_str()
            .to_string();
        let table_unquoted = unquoted_table_name(&key.db, &key.rp, &key.measurement);

        let (mut tag_keys, mut field_types) = batch_columns(points);

        if let Some(meta) = &self.metadata
            && let Some(meas_meta) = meta
                .get_measurement(&key.db, &key.rp, &key.measurement)
                .await?
        {
            // Reject raw ingestion into materialized view destinations.
            if meas_meta.refuses_raw_writes(&key.rp) {
                return Err(HyperbytedbError::WriteToMaterializedDestination(
                    key.measurement.clone(),
                ));
            }
            field_types = merge_field_type_map(&meas_meta.field_types, &field_types);
            for k in &meas_meta.tag_keys {
                tag_keys.insert(k.clone());
            }
        }

        // Snapshot pre-existing schemas first (enables flush fast path without
        // scanning all tag values when both tables are materialized). The fact
        // schema holds only field columns; the series schema holds tag columns.
        let (cached, series_cached) = self.cached_schemas(key);

        // Union cached/materialized chDB columns so sparse batches still pad to
        // the full on-disk table width after restart (metadata may be partial).
        for (phys, kind) in &cached.columns {
            if let ColumnKind::Field(d) = kind {
                merge_cached_field_column(&mut field_types, phys, *d);
            }
        }
        // Probe the engine when this process has not yet materialized the
        // table: it may exist on disk with columns the in-memory cache lacks
        // (e.g. an evolved Telegraf `netstat` with 75 columns but sparse
        // metadata, after a restart). Once materialized, the cache holds every
        // column this process created or altered, which is what the probe
        // would add.
        //
        // Probing on EVERY batch was the write-path bottleneck at scale: a
        // `DESCRIBE TABLE` through the chDB pool, which it shares with flush
        // inserts that take seconds. Each write's Arrow build queued ~0.5s
        // behind them, and six saturated nodes delivered 19k points/s.
        let mut probed = false;
        if !cached.columns_verified {
            self.engine_probes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Ok(engine_cols) = self.engine_field_columns(&table).await {
                for (phys, d) in engine_cols {
                    merge_cached_field_column(&mut field_types, &phys, d);
                }
                probed = true;
            }
        }

        // Collision-aware physical column names. Tag wins the
        // `__tag__` prefix when a tag key matches a field name, same
        // as the Parquet path.
        let field_name_set: HashSet<&str> = field_types.keys().map(String::as_str).collect();

        // Tag kinds are resolved against the SERIES cache, since tag columns now
        // live on the `_series` table.
        let mut tag_phys: Vec<(String, String, ColumnKind)> = Vec::with_capacity(tag_keys.len());
        for k in &tag_keys {
            let phys = tag_column_name(k, &field_name_set);
            let kind = self
                .resolve_tag_column_kind(
                    &series_cached,
                    &key.db,
                    &key.rp,
                    &key.measurement,
                    k,
                    &phys,
                    points,
                )
                .await?;
            tag_phys.push((k.clone(), phys, kind));
        }
        let mut field_phys: Vec<(String, String, u8)> = field_types
            .iter()
            .map(|(k, d)| (k.clone(), field_column_name(k), *d))
            .collect();
        // Must match [`build_create_table_sql`]: DDL emits field columns sorted by
        // physical name, and Arrow `INSERT … SELECT *` maps batch columns by position.
        field_phys.sort_by(|a, b| a.1.cmp(&b.1));

        // Nothing to do if both caches already know every required column. We
        // optimistically check first to avoid taking the DDL mutex on the
        // steady-state path. Tag DDL is checked against the series schema.
        let tag_ddl_needed = tag_phys
            .iter()
            .any(|(_, phys, kind)| series_cached.columns.get(phys).copied() != Some(*kind));
        let fields_missing = field_phys
            .iter()
            .any(|(_, phys, d)| !cached.knows(phys, ColumnKind::Field(*d)));

        if cached.materialized && series_cached.materialized && !tag_ddl_needed && !fields_missing {
            if probed {
                // Nothing missing: the cache already holds every engine column.
                let mut guard = self.schemas.write();
                schema_cache_entry(&mut guard, key).columns_verified = true;
            }
            return Ok(EnsuredTable {
                table,
                series_table,
                tag_phys,
                field_phys,
            });
        }

        // Slow path: serialise DDL planning on this table (both fact + series).
        // Hold the mutex only while reading caches and building statements; release
        // before chDB I/O so slow DDL does not block other flush tasks.
        let ddl_lock = self.ddl_mutex(key).await;
        let plan = {
            let _guard = ddl_lock.lock().await;

            // Re-read caches under the DDL lock; another writer may have already
            // added the columns we needed while we were waiting.
            let (cached, series_cached) = self.cached_schemas(key);

            plan_ddl(
                &table,
                &series_table,
                &cached,
                &series_cached,
                &field_phys,
                &tag_phys,
            )
        };

        self.run_ddl(table_unquoted.as_str(), plan).await?;
        self.extras
            .table(&key.db, &key.rp, &key.measurement)
            .columns_changed();

        // Update the fact cache (fields) and series cache (tags).
        {
            let _guard = ddl_lock.lock().await;
            self.record_schema(key, &field_phys, &tag_phys, probed);
        }

        if let Err(e) = catalog::persist_default_database_metadata(&self.session).await {
            tracing::warn!(
                error = %e,
                "failed to persist chDB default database metadata after table DDL"
            );
        }

        Ok(EnsuredTable {
            table,
            series_table,
            tag_phys,
            field_phys,
        })
    }

    /// Insert any brand-new series (by `series_id`) from this batch into the
    /// `_series` dimension table and persist them to the metadata layer, then
    /// mark them in the in-memory cache. Idempotent: known/duplicate ids are
    /// skipped, so steady-state flushes do no work here. Runs before the fact
    /// insert so a tag-resolving query never sees a `series_id` without its row.
    async fn register_new_series(
        &self,
        key: &TableKey,
        ensured: &EnsuredTable,
        points: &[Point],
        sids: &[u64],
    ) -> Result<(), HyperbytedbError> {
        let new_series = self.unregistered_series(key, points, sids);
        if new_series.is_empty() {
            return Ok(());
        }

        if self.use_arrow {
            let batch = build_series_record_batch(ensured, &new_series)?;
            let pool = self.session.pool()?;
            let series_table = ensured.series_table.clone();
            let insert_options = self.insert_options.clone();
            tokio::task::spawn_blocking(move || {
                pool.with_connection(|conn| {
                    checked_insert_direct(conn, &series_table, batch, insert_options).map_err(|e| {
                        HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                    })
                })
            })
            .await
            .map_err(|e| {
                HyperbytedbError::Internal(format!("chDB series insert join error: {e}").into())
            })??;
        } else {
            let sql = build_series_insert_sql(ensured, &new_series);
            self.execute(sql).await?;
        }

        let entries: Vec<(u64, BTreeMap<String, String>)> = new_series
            .iter()
            .map(|(id, p)| (*id, p.tags.clone()))
            .collect();
        self.persist_new_series_metadata(key, &entries).await?;
        // Mark known only after durable metadata write succeeds so concurrent
        // flushes cannot skip re-registration when RocksDB persist fails.
        self.mark_series(key, new_series.iter().map(|(id, _)| *id));

        Ok(())
    }

    async fn table_schema_from_measurement_meta(
        &self,
        meta: &dyn MetadataPort,
        db: &str,
        rp: &str,
        measurement: &str,
        meas_meta: &MeasurementMeta,
    ) -> Result<(TableSchema, TableSchema), HyperbytedbError> {
        let mut tag_kinds = HashMap::with_capacity(meas_meta.tag_keys.len());
        for tag_key in &meas_meta.tag_keys {
            let count = meta
                .count_tag_values(db, rp, tag_key, Some(measurement))
                .await?;
            tag_kinds.insert(
                tag_key.clone(),
                tag_column_kind(count, self.tag_low_cardinality_max),
            );
        }
        Ok(table_schema_from_measurement_meta(meas_meta, &tag_kinds))
    }

    /// Resolve tag column kind using the schema cache when safe, otherwise
    /// count distinct values via metadata.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_tag_column_kind<P: Borrow<Point> + Sync>(
        &self,
        cached: &TableSchema,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        phys_col: &str,
        points: &[P],
    ) -> Result<ColumnKind, HyperbytedbError> {
        if cached.materialized
            && let Some(kind) = cached.columns.get(phys_col).copied()
        {
            match kind {
                ColumnKind::TagString => return Ok(kind),
                ColumnKind::TagLowCardinality => {
                    // Accept the materialized LowCardinality column directly.
                    // New tag *values* never require DDL for a
                    // LowCardinality(String) column, so we skip the per-flush
                    // novelty scan that previously walked every point for this
                    // tag and did a metadata lookup per distinct value
                    // (O(rows) — the dominant flush cost for high-cardinality
                    // tags like `machine_id`). Auto LC->String promotion above
                    // the configured threshold still happens at first
                    // materialization and whenever a new tag *key* appears; an
                    // oversized LowCardinality column degrades gracefully rather
                    // than being written incorrectly.
                    return Ok(kind);
                }
                _ => {}
            }
        }
        let count = self
            .distinct_tag_value_count(db, rp, measurement, tag_key, points)
            .await?;
        Ok(tag_column_kind(count, self.tag_low_cardinality_max))
    }

    /// Distinct tag values for `(db, measurement, tag_key)` from metadata plus
    /// novel values in this batch.
    async fn distinct_tag_value_count<P: Borrow<Point> + Sync>(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        tag_key: &str,
        points: &[P],
    ) -> Result<usize, HyperbytedbError> {
        let Some(meta) = &self.metadata else {
            let mut values: HashSet<String> = HashSet::new();
            for p in points {
                if let Some(v) = p.borrow().tags.get(tag_key) {
                    values.insert(v.clone());
                }
            }
            return Ok(values.len());
        };

        let batch_values: HashSet<String> = points
            .iter()
            .filter_map(|p| p.borrow().tags.get(tag_key).cloned())
            .collect();

        let base = meta
            .count_tag_values(db, rp, tag_key, Some(measurement))
            .await?;
        let mut novel = 0usize;
        for v in &batch_values {
            if !meta
                .tag_value_is_known(db, rp, measurement, tag_key, v)
                .await?
            {
                novel += 1;
            }
        }
        Ok(base + novel)
    }

    /// Create fact + `_series` tables for `meta` when they do not yet exist.
    pub async fn ensure_measurement_schema_impl(
        &self,
        db: &str,
        rp: &str,
        meta: &MeasurementMeta,
    ) -> Result<(), HyperbytedbError> {
        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: meta.name.clone(),
        };
        let table = quoted_table_name(db, rp, &meta.name).as_str().to_string();
        let series_table = quoted_series_table_name(db, rp, &meta.name)
            .as_str()
            .to_string();

        let field_name_set: HashSet<&str> = meta.field_types.keys().map(String::as_str).collect();
        let tag_phys: Vec<(String, String, ColumnKind)> = meta
            .tag_keys
            .iter()
            .map(|k| {
                (
                    k.clone(),
                    tag_column_name(k, &field_name_set),
                    ColumnKind::TagLowCardinality,
                )
            })
            .collect();
        let mut field_phys: Vec<(String, String, u8)> = meta
            .field_types
            .iter()
            .map(|(k, d)| (k.clone(), field_column_name(k), *d))
            .collect();
        field_phys.sort_by(|a, b| a.1.cmp(&b.1));

        let cached = {
            let mut guard = self.schemas.write();
            schema_cache_get(&mut guard, &key)
        }
        .unwrap_or_default();
        let series_cached = {
            let mut guard = self.series_schemas.write();
            schema_cache_get(&mut guard, &key)
        }
        .unwrap_or_default();

        if cached.materialized && series_cached.materialized {
            return Ok(());
        }

        let ddl_lock = self.ddl_mutex(&key).await;
        let (create_fact, create_series, ensure_columns) = {
            let _guard = ddl_lock.lock().await;

            let cached = {
                let mut guard = self.schemas.write();
                schema_cache_get(&mut guard, &key)
            }
            .unwrap_or_default();
            let series_cached = {
                let mut guard = self.series_schemas.write();
                schema_cache_get(&mut guard, &key)
            }
            .unwrap_or_default();

            let create_fact = if !cached.materialized {
                Some(build_create_table_sql(
                    &table,
                    &field_phys,
                    summing_columns_from_meta(meta),
                ))
            } else {
                None
            };
            let create_series = if !series_cached.materialized {
                Some(build_create_series_table_sql(&series_table, &tag_phys))
            } else {
                None
            };
            // As in `ensure_table`: a CREATE may be a no-op against a table
            // another writer created with fewer columns.
            let mut ensure_columns = Vec::new();
            if create_fact.is_some() {
                ensure_columns.extend(build_alter_add_field_columns(
                    &table,
                    &TableSchema::default(),
                    &field_phys,
                ));
            }
            if create_series.is_some() {
                ensure_columns.extend(build_alter_add_series_columns(
                    &series_table,
                    &TableSchema::default(),
                    &tag_phys,
                ));
            }
            (create_fact, create_series, ensure_columns)
        };

        if let Some(sql) = create_fact {
            tracing::debug!(table = %meta.name, "creating chDB native fact table for MV destination");
            self.execute(sql).await?;
        }
        if let Some(sql) = create_series {
            tracing::debug!(table = %meta.name, "creating chDB native series table for MV destination");
            self.execute(sql).await?;
        }
        for stmt in ensure_columns {
            self.execute(stmt).await?;
        }

        {
            let _guard = ddl_lock.lock().await;
            {
                let mut writers = self.schemas.write();
                let entry = schema_cache_entry(&mut writers, &key);
                for (_, phys, d) in &field_phys {
                    entry.columns.insert(phys.clone(), ColumnKind::Field(*d));
                }
                entry.materialized = true;
                // The CREATE also added summing columns that are not in
                // `field_phys`; make the next write probe for them.
                entry.columns_verified = false;
            }
            {
                let mut writers = self.series_schemas.write();
                let entry = schema_cache_entry(&mut writers, &key);
                for (_, phys, kind) in &tag_phys {
                    entry.columns.insert(phys.clone(), *kind);
                }
                entry.materialized = true;
            }
        }

        if let Err(e) = catalog::persist_default_database_metadata(&self.session).await {
            tracing::warn!(
                error = %e,
                "failed to persist chDB default database metadata after MV destination DDL"
            );
        }

        Ok(())
    }

    /// Build a prepared WAL slot from points grouped by measurement (ingest-time Arrow path).
    pub async fn build_prepared_wal_slot(
        &self,
        db: &str,
        rp: &str,
        origin_node_id: u64,
        points: &[Point],
    ) -> Result<crate::domain::prepared_wal::PreparedWalSlot, HyperbytedbError> {
        use crate::domain::point_coalesce::group_and_coalesce_by_measurement;
        use crate::domain::prepared_wal::PreparedWalSlot;

        if points.is_empty() {
            return Ok(PreparedWalSlot {
                database: db.to_string(),
                retention_policy: rp.to_string(),
                origin_node_id,
                measurements: Vec::new(),
            });
        }

        // Group by measurement and merge partial writes; the common no-merge
        // case borrows the caller's points without cloning the batch.
        let grouped = group_and_coalesce_by_measurement(points);

        let mut measurements = Vec::with_capacity(grouped.len());
        for (measurement, meas_points) in grouped {
            let key = TableKey {
                db: db.to_string(),
                rp: rp.to_string(),
                measurement: measurement.to_string(),
            };
            measurements.push(
                self.prepare_measurement_batch(&key, origin_node_id, &meas_points, 0)
                    .await?,
            );
        }

        Ok(PreparedWalSlot {
            database: db.to_string(),
            retention_policy: rp.to_string(),
            origin_node_id,
            measurements,
        })
    }

    /// Build a prepared WAL slot directly from a columnar wire batch, avoiding
    /// intermediate `Vec<Point>` expansion on the ingest hot path.
    #[cfg(feature = "columnar-ingest")]
    pub async fn build_prepared_wal_slot_from_columnar(
        &self,
        db: &str,
        rp: &str,
        origin_node_id: u64,
        wire: &crate::domain::columnar_batch::ColumnarMsgpackBatch,
        precision: Option<&str>,
    ) -> Result<crate::domain::prepared_wal::PreparedWalSlot, HyperbytedbError> {
        use crate::domain::columnar_batch::columnar_timestamps_ns;
        use crate::domain::prepared_wal::{PreparedMeasurementBatch, PreparedWalSlot};
        use crate::domain::series::series_id;

        if wire.field.is_empty() {
            return Err(HyperbytedbError::ColumnarMsgpackParse {
                reason: "field name must be non-empty".into(),
            });
        }

        let n = wire.values.len();
        if n == 0 {
            return Ok(PreparedWalSlot {
                database: db.to_string(),
                retention_policy: rp.to_string(),
                origin_node_id,
                measurements: Vec::new(),
            });
        }

        let rep = columnar_representative_point(wire, precision)?;
        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: wire.measurement.clone(),
        };
        let ensured = self.ensure_table(&key, std::slice::from_ref(&rep)).await?;
        let sid = series_id(&wire.measurement, &wire.tags);
        let ts_ns = columnar_timestamps_ns(wire, precision)?;

        let mut min_time = i64::MAX;
        let mut max_time = i64::MIN;
        for &t in &ts_ns {
            min_time = min_time.min(t);
            max_time = max_time.max(t);
        }

        let origins = vec![origin_node_id; n];
        let sids = vec![sid; n];
        let seqs: Vec<u64> = (0..n).map(|i| i as u64).collect();
        let batch = build_columnar_fact_record_batch(
            &ensured,
            &ts_ns,
            &origins,
            &seqs,
            &sids,
            &wire.field,
            &wire.values,
        )?;

        let new_series_batch = if self.series_known(&key, sid) {
            None
        } else if self.use_arrow {
            Some(Arc::new(build_series_record_batch(
                &ensured,
                &[(sid, &rep)],
            )?))
        } else {
            None
        };

        Ok(PreparedWalSlot {
            database: db.to_string(),
            retention_policy: rp.to_string(),
            origin_node_id,
            measurements: vec![PreparedMeasurementBatch {
                measurement: wire.measurement.clone(),
                table_name: ensured.table.clone(),
                series_table_name: ensured.series_table,
                batch: Arc::new(batch),
                row_count: n,
                min_time,
                max_time,
                new_series_batch,
            }],
        })
    }

    async fn prepare_measurement_batch<P: Borrow<Point> + Sync>(
        &self,
        key: &TableKey,
        origin_node_id: u64,
        points: &[P],
        ingest_seq_base: u64,
    ) -> Result<crate::domain::prepared_wal::PreparedMeasurementBatch, HyperbytedbError> {
        use std::sync::Arc;

        use crate::domain::prepared_wal::PreparedMeasurementBatch;

        let mut stage =
            crate::telemetry::StageTimer::new("hyperbytedb_prepare_measurement_stage_seconds");
        let ensured = self.ensure_table(key, points).await?;
        stage.lap("ensure_table");
        let origins = vec![origin_node_id; points.len()];
        let sids: Vec<u64> = points
            .iter()
            .map(|p| series_id_for_point(p.borrow()))
            .collect();
        let new_series_batch = self.build_new_series_batch(key, &ensured, points, &sids)?;
        stage.lap("new_series");

        let seqs: Vec<u64> = (0..points.len() as u64)
            .map(|i| ingest_seq_base.saturating_add(i))
            .collect();
        let (batch, min_time, max_time) =
            build_record_batch(&ensured, &origins, &seqs, points, &sids)?;
        stage.lap("record_batch");

        Ok(PreparedMeasurementBatch {
            measurement: key.measurement.clone(),
            table_name: ensured.table.clone(),
            series_table_name: ensured.series_table,
            batch: Arc::new(batch),
            row_count: points.len(),
            min_time,
            max_time,
            new_series_batch,
        })
    }

    fn build_new_series_batch<P: Borrow<Point> + Sync>(
        &self,
        key: &TableKey,
        ensured: &EnsuredTable,
        points: &[P],
        sids: &[u64],
    ) -> Result<Option<Arc<RecordBatch>>, HyperbytedbError> {
        let new_series = self.unregistered_series(key, points, sids);
        if new_series.is_empty() {
            return Ok(None);
        }
        if !self.use_arrow {
            return Ok(None);
        }
        let batch = build_series_record_batch(ensured, &new_series)?;
        Ok(Some(Arc::new(batch)))
    }

    async fn insert_prepared_series(
        &self,
        key: &TableKey,
        ensured: &EnsuredTable,
        series_batch: &RecordBatch,
    ) -> Result<(), HyperbytedbError> {
        let pool = self.session.pool()?;
        let series_table = ensured.series_table.clone();
        let series_batch = &pad_series_batch_to_ensured(series_batch, ensured)?;
        let batch = series_batch.clone();
        let insert_options = self.insert_options.clone();
        tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                checked_insert_direct(conn, &series_table, batch, insert_options)
                    .map_err(|e| HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e)))
            })
        })
        .await
        .map_err(|e| {
            HyperbytedbError::Internal(format!("chDB series insert join error: {e}").into())
        })??;

        if series_batch.num_rows() > 0 {
            let entries = series_entries_from_batch(series_batch, &ensured.tag_phys)?;
            self.persist_new_series_metadata(key, &entries).await?;
            let sid_col = series_batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    HyperbytedbError::Internal(crate::error::ChainedError::new(
                        "series batch sid col",
                    ))
                })?;
            self.mark_series(key, (0..series_batch.num_rows()).map(|i| sid_col.value(i)));
        }
        Ok(())
    }
}

struct EnsuredTable {
    /// Backtick-quoted physical fact table name for use in SQL.
    table: String,
    /// Backtick-quoted `<table>_series` dimension table name.
    series_table: String,
    /// `(logical_tag_key, physical_column_name, column_kind)` tuples. Retained
    /// even though the fact table no longer stores tags: it drives the `_series`
    /// dimension table's DDL and the per-series dimension rows.
    tag_phys: Vec<(String, String, ColumnKind)>,
    /// `(logical_field_key, physical_column_name, type_discriminant)`.
    field_phys: Vec<(String, String, u8)>,
}

#[async_trait]
impl PointsSinkPort for ChdbNativeAdapter {
    async fn write_points(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        origins: &[u64],
        ingest_seq_base: u64,
        points: &[Point],
    ) -> Result<WriteAck, HyperbytedbError> {
        let seqs: Vec<u64> = (0..points.len() as u64)
            .map(|i| ingest_seq_base.saturating_add(i))
            .collect();
        self.write_points_versioned(db, rp, measurement, origins, &seqs, points)
            .await
    }

    async fn write_points_versioned(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        origins: &[u64],
        seqs: &[u64],
        points: &[Point],
    ) -> Result<WriteAck, HyperbytedbError> {
        let out = self
            .write_points_inner(db, rp, measurement, origins, seqs, points)
            .await;
        self.forget_schema_on_missing_column(db, rp, measurement, &out);
        out
    }

    async fn write_prepared_batch(
        &self,
        db: &str,
        rp: &str,
        batch: &crate::domain::prepared_wal::PreparedMeasurementBatch,
    ) -> Result<WriteAck, HyperbytedbError> {
        let out = self.write_prepared_batch_inner(db, rp, batch).await;
        self.forget_schema_on_missing_column(db, rp, &batch.measurement, &out);
        out
    }

    async fn build_prepared_wal_slot(
        &self,
        db: &str,
        rp: &str,
        origin_node_id: u64,
        points: &[Point],
    ) -> Result<crate::domain::prepared_wal::PreparedWalSlot, HyperbytedbError> {
        self.build_prepared_wal_slot(db, rp, origin_node_id, points)
            .await
    }

    #[cfg(feature = "columnar-ingest")]
    async fn build_prepared_wal_slot_from_columnar(
        &self,
        db: &str,
        rp: &str,
        origin_node_id: u64,
        wire: &crate::domain::columnar_batch::ColumnarMsgpackBatch,
        precision: Option<&str>,
    ) -> Result<crate::domain::prepared_wal::PreparedWalSlot, HyperbytedbError> {
        self.build_prepared_wal_slot_from_columnar(db, rp, origin_node_id, wire, precision)
            .await
    }

    async fn ensure_measurement_schema(
        &self,
        db: &str,
        rp: &str,
        meta: &MeasurementMeta,
    ) -> Result<(), HyperbytedbError> {
        self.ensure_measurement_schema_impl(db, rp, meta).await
    }

    async fn refresh_schema_cache(&self) -> Result<(), HyperbytedbError> {
        self.refresh_schemas_from_metadata().await?;
        Ok(())
    }

    fn deletes_rows(&self) -> bool {
        true
    }

    async fn prepare_reads(&self, db: &str, rp: &str, measurement: &str) {
        self.extras
            .prepare_reads(&self.session, db, rp, measurement)
            .await;
    }

    async fn prepare_latest_rows(&self, db: &str, rp: &str, measurement: &str) {
        self.extras
            .prepare_latest_rows(&self.session, db, rp, measurement)
            .await;
    }

    fn fact_read_state(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> crate::ports::points_sink::FactReadState {
        self.extras.read_state(db, rp, measurement)
    }

    fn overwrite_generation(&self, db: &str, rp: &str, measurement: &str) -> Option<u64> {
        self.extras.overwrite_generation(db, rp, measurement)
    }

    async fn delete_rows(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        predicate: &str,
    ) -> Result<(), HyperbytedbError> {
        let fact = quoted_table_name(db, rp, measurement);
        // `mutations_sync = 2` returns once the rows are gone, so a query
        // after the DELETE does not see them. A mutation rewrites only the
        // parts that exist when it starts: rows inserted after it are kept.
        let sql = format!(
            "ALTER TABLE {fact} DELETE WHERE {predicate} \
             SETTINGS mutations_sync = 2, allow_nondeterministic_mutations = 1"
        );
        self.extras
            .before_delete(&self.session, db, rp, measurement)
            .await;
        let out = match self.execute(sql).await {
            Err(e) if is_unknown_table(&e.to_string()) => Ok(()),
            other => other,
        };
        self.extras
            .after_delete(&self.session, db, rp, measurement)
            .await;
        out
    }

    async fn delete_series_id_range(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        start: u64,
        end: u64,
    ) -> Result<(), HyperbytedbError> {
        use crate::domain::chdb_naming::{quoted_series_table_name, quoted_table_name};

        let fact = quoted_table_name(db, rp, measurement);
        let series = quoted_series_table_name(db, rp, measurement);
        let range = if end == u64::MAX {
            format!("series_id >= {start}")
        } else {
            format!("series_id >= {start} AND series_id < {end}")
        };
        self.execute(format!("ALTER TABLE {fact} DELETE WHERE {range}"))
            .await?;
        self.execute(format!("ALTER TABLE {series} DELETE WHERE {range}"))
            .await?;
        self.extras
            .delete_series_range(&self.session, db, rp, measurement, &range)
            .await?;
        // The series rows are gone from the table, so `known_series` must stop
        // claiming they are registered. `series_known` gates the dimension-row
        // insert: leave the cache stale and the next write for one of these
        // ids writes a FACT row with no SERIES row. Queries join fact -> series
        // and return empty tags for it; region export sees a row whose series
        // entry is missing and refuses the chunk.
        //
        // That is not hypothetical -- it is how a 6-node cluster ended up with
        // 2575 of 4932 rows reading host='' after region churn, with
        // hyperbytedb_shard_transfer_missing_series_total at 887.
        //
        // Evict the whole table key rather than the dropped range. The cache is
        // a dedup optimisation, so over-invalidating costs a re-insert of rows
        // that are still present, while under-invalidating loses tags.
        // `drop_measurement` already does exactly this.
        self.known_series.write().pop(&TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
        });
        Ok(())
    }

    async fn drop_measurement(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<(), HyperbytedbError> {
        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
        };
        let table = quoted_table_name(db, rp, measurement).as_str().to_string();
        let series_table = quoted_series_table_name(db, rp, measurement)
            .as_str()
            .to_string();
        self.execute(format!("DROP TABLE IF EXISTS {table}"))
            .await?;
        self.execute(format!("DROP TABLE IF EXISTS {series_table}"))
            .await?;
        self.extras
            .drop_tables(&self.session, db, rp, measurement)
            .await?;
        self.schemas.write().pop(&key);
        self.series_schemas.write().pop(&key);
        self.known_series.write().pop(&key);
        self.ddl_locks.lock().await.pop(&key);
        Ok(())
    }
}

impl ChdbNativeAdapter {
    async fn write_points_inner(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        origins: &[u64],
        seqs: &[u64],
        points: &[Point],
    ) -> Result<WriteAck, HyperbytedbError> {
        if points.is_empty() {
            return Ok(WriteAck {
                min_time: 0,
                max_time: 0,
                row_count: 0,
            });
        }
        debug_assert_eq!(
            origins.len(),
            points.len(),
            "origins must be parallel to points"
        );
        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
        };
        let ensure_start = std::time::Instant::now();
        let ensured = self.ensure_table(&key, points).await?;
        histogram!("hyperbytedb_flush_sink_ensure_table_seconds")
            .record(ensure_start.elapsed().as_secs_f64());

        // Partial-line coalescing runs in the flush service over the full
        // measurement batch (before max_points_per_batch splitting).
        // Deterministic series id per (post-coalesce) point. Register any
        // brand-new series into the dimension table + metadata before inserting
        // the fact rows, so tag-resolving queries always find the series row.
        let sids: Vec<u64> = points.iter().map(series_id_for_point).collect();
        self.register_new_series(&key, &ensured, points, &sids)
            .await?;

        let row_count = points.len();
        let (min_time, max_time) = if self.use_arrow {
            // Arrow path: build the RecordBatch on this (async) task — it only
            // reads points by reference, no deep Point clone — then move the
            // Arc-backed batch into `spawn_blocking` for the FFI insert.
            let build_start = std::time::Instant::now();
            let (batch, min_time, max_time) =
                build_record_batch(&ensured, origins, seqs, points, &sids)?;
            histogram!("hyperbytedb_flush_sink_build_insert_sql_seconds")
                .record(build_start.elapsed().as_secs_f64());

            let insert_start = std::time::Instant::now();
            self.screened_insert(&key, &ensured, batch).await?;
            histogram!("hyperbytedb_flush_sink_chdb_insert_seconds")
                .record(insert_start.elapsed().as_secs_f64());
            (min_time, max_time)
        } else {
            // Legacy SQL VALUES path (HYPERBYTEDB_DISABLE_ARROW_INSERT=1).
            let build_insert_start = std::time::Instant::now();
            let (sql, min_time, max_time) =
                build_insert_sql(&ensured, origins, seqs, points, &sids)?;
            histogram!("hyperbytedb_flush_sink_build_insert_sql_seconds")
                .record(build_insert_start.elapsed().as_secs_f64());

            let insert_start = std::time::Instant::now();
            self.execute(sql).await?;
            histogram!("hyperbytedb_flush_sink_chdb_insert_seconds")
                .record(insert_start.elapsed().as_secs_f64());
            (min_time, max_time)
        };

        Ok(WriteAck {
            min_time,
            max_time,
            row_count,
        })
    }

    async fn write_prepared_batch_inner(
        &self,
        db: &str,
        rp: &str,
        batch: &crate::domain::prepared_wal::PreparedMeasurementBatch,
    ) -> Result<WriteAck, HyperbytedbError> {
        if batch.row_count == 0 {
            return Ok(WriteAck {
                min_time: 0,
                max_time: 0,
                row_count: 0,
            });
        }
        counter!("hyperbytedb_flush_sink_writes_total", "path" => "prepared").increment(1);

        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: batch.measurement.clone(),
        };

        // Re-align legacy sparse prepared batches (pre-coalesce WAL entries)
        // to the current metadata-driven table schema before insert.
        let ensured = self.ensure_table::<Point>(&key, &[]).await?;

        if let Some(ref series_batch) = batch.new_series_batch {
            self.insert_prepared_series(&key, &ensured, series_batch)
                .await?;
        }

        if !self.use_arrow {
            return Err(HyperbytedbError::Internal(crate::error::ChainedError::new(
                "prepared batch path requires Arrow inserts",
            )));
        }

        let padded = pad_record_batch_to_ensured(&batch.batch, &ensured)?;
        let insert_start = std::time::Instant::now();
        self.screened_insert(&key, &ensured, padded).await?;
        histogram!("hyperbytedb_flush_sink_chdb_insert_seconds", "path" => "prepared")
            .record(insert_start.elapsed().as_secs_f64());

        Ok(WriteAck {
            min_time: batch.min_time,
            max_time: batch.max_time,
            row_count: batch.row_count,
        })
    }

    /// Forget the cached schema of a table whose insert failed on a missing
    /// column, so the next attempt re-plans it (CREATE IF NOT EXISTS, then
    /// ADD COLUMN IF NOT EXISTS for every column it needs) instead of
    /// retrying the same insert against the same wrong cache. A flush retries
    /// forever, so a stale cache otherwise grows the WAL until the node OOMs.
    fn forget_schema_on_missing_column<T>(
        &self,
        db: &str,
        rp: &str,
        measurement: &str,
        out: &Result<T, HyperbytedbError>,
    ) {
        let Err(e) = out else { return };
        if !e.to_string().contains("NO_SUCH_COLUMN_IN_TABLE") {
            return;
        }
        let key = TableKey {
            db: db.to_string(),
            rp: rp.to_string(),
            measurement: measurement.to_string(),
        };
        self.schemas.write().pop(&key);
        self.series_schemas.write().pop(&key);
        counter!("hyperbytedb_chdb_schema_cache_resets_total").increment(1);
        tracing::warn!(
            db,
            rp,
            measurement,
            "insert hit a missing column; re-planning table schema"
        );
    }
}

/// [`insert_record_batch_direct`], noting a fatal engine error for `/health`.
fn checked_insert_direct(
    conn: &chdb_rust::connection::Connection,
    table: &str,
    batch: arrow::record_batch::RecordBatch,
    options: InsertOptions,
) -> Result<(), chdb_rust::error::Error> {
    let result = insert_record_batch_direct(conn, table, batch, options);
    if let Err(e) = &result {
        crate::adapters::chdb::note_error(&e.to_string());
    }
    result
}

fn run_sync(pool: &ChdbConnectionPool, sql: &str) -> Result<(), HyperbytedbError> {
    pool.with_connection(|conn| {
        execute_connection(conn, sql, OutputFormat::JSONEachRow)
            .map(|_| ())
            .map_err(|e| HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e)))
    })
}

/// Build the FACT table DDL. Tags no longer live here — every row carries a
/// single `series_id UInt64` that keys the `_series` dimension table. The sort
/// key is `(series_id, time)`.
///
/// Raw measurements use `ReplacingMergeTree(ingest_seq)`. MV / rollup destinations
/// with additive partial aggregates use `SummingMergeTree` on rollup sum columns
/// so incremental flush partials merge correctly on disk.
fn build_create_table_sql(
    table: &str,
    field_phys: &[(String, String, u8)],
    summing_columns: Option<Vec<String>>,
) -> String {
    let mut sql = String::new();
    sql.push_str("CREATE TABLE IF NOT EXISTS ");
    sql.push_str(table);
    sql.push_str(" (\n");
    // `time` at a regular interval within a series is a run of equal deltas,
    // which ZSTD packs to almost nothing: on TSBS, 36 MB of time took 393 KB
    // as Delta(8) + ZSTD, smaller than DoubleDelta's 431 KB. DoubleDelta was
    // slow to decode: a 12-hour scan of 4,000 series took 0.48 s of CPU with
    // it and 0.33 s with Delta. `ingest_seq` rises along a series: 101 to 64 MB.
    sql.push_str("    `time` DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1)),\n");
    sql.push_str("    `origin_node_id` UInt64,\n");
    sql.push_str("    `ingest_seq` UInt64 CODEC(Delta, ZSTD(1)),\n");
    sql.push_str("    `series_id` UInt64,\n");
    // Per-field versions of a merged row; see `fact_extras`.
    sql.push_str(&format!("    `{FIELD_SEQS}` {FIELD_SEQS_TYPE}"));
    let mut sorted_fields = field_phys.to_vec();
    sorted_fields.sort_by(|a, b| a.1.cmp(&b.1));
    for (_, phys, disc) in &sorted_fields {
        sql.push_str(",\n    ");
        sql.push_str(&quote_backticks(phys));
        sql.push(' ');
        sql.push_str(&ColumnKind::Field(*disc).ch_column_ddl());
    }
    if let Some(cols) = summing_columns.filter(|c| !c.is_empty()) {
        let col_list = cols
            .iter()
            .map(|c| quote_backticks(c))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!("\n) ENGINE = SummingMergeTree(({col_list}))\n"));
    } else {
        sql.push_str("\n) ENGINE = ReplacingMergeTree(`ingest_seq`)\n");
    }
    sql.push_str("PARTITION BY toDate(`time`)\n");
    sql.push_str("ORDER BY (`series_id`, `time`)");
    sql
}

fn summing_columns_from_meta(meta: &MeasurementMeta) -> Option<Vec<String>> {
    let names = crate::domain::rollup::summing_field_names(meta);
    if names.is_empty() {
        return None;
    }
    let mut cols: Vec<String> = names.iter().map(|n| field_column_name(n)).collect();
    cols.sort();
    cols.dedup();
    Some(cols)
}

/// Build the SERIES (tag dimension) table DDL: `series_id` plus one column per
/// tag key. One row per distinct series; `ReplacingMergeTree()` collapses any
/// re-inserted duplicate (same id ⇒ same tags by construction).
fn build_create_series_table_sql(
    series_table: &str,
    tag_phys: &[(String, String, ColumnKind)],
) -> String {
    let mut sql = String::new();
    sql.push_str("CREATE TABLE IF NOT EXISTS ");
    sql.push_str(series_table);
    sql.push_str(" (\n");
    sql.push_str("    `series_id` UInt64");
    let mut sorted_tags = tag_phys.to_vec();
    sorted_tags.sort_by(|a, b| a.1.cmp(&b.1));
    for (_, phys, kind) in &sorted_tags {
        sql.push_str(",\n    ");
        sql.push_str(&quote_backticks(phys));
        sql.push(' ');
        sql.push_str(kind.ch_column_type());
    }
    sql.push_str("\n) ENGINE = ReplacingMergeTree()\n");
    sql.push_str("ORDER BY (`series_id`)");
    sql
}

/// Emit `ALTER TABLE ... MODIFY COLUMN` when cached field types are narrower
/// than the metadata/batch union (e.g. Int64 → UInt64).
fn build_alter_reconcile_field_widening(
    table: &str,
    cached: &TableSchema,
    field_phys: &[(String, String, u8)],
) -> Vec<String> {
    let mut out = Vec::new();
    for (_, phys, disc) in field_phys {
        if let Some(ColumnKind::Field(cached_disc)) = cached.columns.get(phys)
            && *cached_disc != *disc
            && widen_field_disc(*cached_disc, *disc) == Some(*disc)
        {
            out.push(format!(
                "ALTER TABLE {} MODIFY COLUMN {} {}",
                table,
                quote_backticks(phys),
                ColumnKind::Field(*disc).ch_column_ddl()
            ));
        }
    }
    out
}

fn merge_cached_field_column(field_types: &mut HashMap<String, u8>, phys: &str, d: u8) {
    let logical = field_types
        .keys()
        .find(|k| field_column_name(k) == phys)
        .cloned()
        .unwrap_or_else(|| phys.to_string());
    match field_types.get_mut(&logical) {
        Some(existing) => {
            if let Some(w) = widen_field_disc(*existing, d) {
                *existing = w;
            }
        }
        None => {
            field_types.insert(logical, d);
        }
    }
}

fn ch_type_to_field_disc(ch_type: &str) -> Option<u8> {
    let t = ch_type
        .trim()
        .trim_start_matches("Nullable(")
        .trim_end_matches(')');
    match t {
        "Float64" => Some(0),
        "Int64" => Some(1),
        "UInt64" => Some(2),
        "String" => Some(3),
        "UInt8" => Some(4),
        _ => None,
    }
}

/// Emit `ALTER TABLE ... ADD COLUMN` for any FIELD column on the fact table not
/// already present in `cached`.
fn build_alter_add_field_columns(
    table: &str,
    cached: &TableSchema,
    field_phys: &[(String, String, u8)],
) -> Vec<String> {
    let mut out = Vec::new();
    for (_, phys, disc) in field_phys {
        if !cached.knows(phys, ColumnKind::Field(*disc)) {
            out.push(format!(
                "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}",
                table,
                quote_backticks(phys),
                ColumnKind::Field(*disc).ch_column_ddl()
            ));
        }
    }
    out
}

/// Emit `ALTER TABLE ... ADD COLUMN` (and `MODIFY` for LowCardinality→String
/// promotion) for any TAG column on the series dimension table not already
/// present in `cached`.
fn build_alter_add_series_columns(
    series_table: &str,
    cached: &TableSchema,
    tag_phys: &[(String, String, ColumnKind)],
) -> Vec<String> {
    let mut out = Vec::new();
    for (_, phys, kind) in tag_phys {
        match cached.columns.get(phys) {
            None => {
                out.push(format!(
                    "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}",
                    series_table,
                    quote_backticks(phys),
                    kind.ch_column_type()
                ));
            }
            Some(ColumnKind::TagLowCardinality) if *kind == ColumnKind::TagString => {
                out.push(format!(
                    "ALTER TABLE {} MODIFY COLUMN {} String",
                    series_table,
                    quote_backticks(phys)
                ));
            }
            _ => {}
        }
    }
    out
}

/// After a metadata-only cache warm, existing MergeTree tables may still use
/// `LowCardinality(String)` for tags that have since crossed the configured
/// low-cardinality threshold. `MODIFY` to `String` is safe when the column
/// is already plain `String`.
fn build_alter_reconcile_tag_strings(
    table: &str,
    tag_phys: &[(String, String, ColumnKind)],
) -> Vec<String> {
    tag_phys
        .iter()
        .filter(|(_, _, kind)| *kind == ColumnKind::TagString)
        .map(|(_, phys, _)| {
            format!(
                "ALTER TABLE {} MODIFY COLUMN {} String",
                table,
                quote_backticks(phys)
            )
        })
        .collect()
}

/// Arrow logical type for a field discriminant. Mirrors
/// [`ColumnKind::ch_column_type`]; chDB stores fields as `Nullable(...)` so the
/// Arrow field is built nullable.
fn field_arrow_type(disc: u8) -> DataType {
    match disc {
        0 => DataType::Float64,
        1 => DataType::Int64,
        2 => DataType::UInt64,
        3 => DataType::Utf8,
        4 => DataType::UInt8,
        _ => DataType::Float64,
    }
}

/// Pad a prepared fact batch to include every column in `ensured`, adding NULL
/// arrays for fields absent from legacy sparse WAL entries.
fn pad_record_batch_to_ensured(
    batch: &RecordBatch,
    ensured: &EnsuredTable,
) -> Result<RecordBatch, HyperbytedbError> {
    use arrow::array::new_null_array;

    let n = batch.num_rows();
    let schema = batch.schema();
    let fixed = ["time", "origin_node_id", "ingest_seq", "series_id"];

    let mut fields: Vec<Field> = Vec::with_capacity(fixed.len() + ensured.field_phys.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.capacity());

    for name in fixed {
        let idx = schema.index_of(name).map_err(|e| {
            HyperbytedbError::Internal(format!("prepared batch missing {name}: {e}").into())
        })?;
        fields.push(schema.field(idx).clone());
        columns.push(batch.column(idx).clone());
    }

    // Each field column in the table's type, which decides: a prepared
    // batch may hold a narrower one (built before the field widened, or
    // merged from batches that disagreed), and a column of another type
    // failed the whole batch, so the flush retried it forever. Values that
    // cannot be cast become null, as at insert time.
    let safe = arrow::compute::CastOptions {
        safe: true,
        ..Default::default()
    };
    for (_, phys, disc) in &ensured.field_phys {
        let ty = field_arrow_type(*disc);
        let column = match schema.index_of(phys) {
            Ok(idx) if batch.column(idx).data_type() == &ty => batch.column(idx).clone(),
            Ok(idx) => {
                arrow::compute::cast_with_options(batch.column(idx), &ty, &safe).map_err(|e| {
                    HyperbytedbError::Internal(format!("cast prepared column {phys}: {e}").into())
                })?
            }
            Err(_) => new_null_array(&ty, n),
        };
        fields.push(Field::new(phys, ty, true));
        columns.push(column);
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| HyperbytedbError::Internal(format!("pad prepared RecordBatch: {e}").into()))
}

/// A prepared series batch with every tag column of `ensured`, in its order
/// and types, then any other tag columns the batch has: a tag the batch
/// lacks is "", as for a series without it. The
/// batch may have been built before the table gained a tag, or merged from
/// series with other tags; the same is done for fact batches in
/// [`pad_record_batch_to_ensured`].
fn pad_series_batch_to_ensured(
    batch: &RecordBatch,
    ensured: &EnsuredTable,
) -> Result<RecordBatch, HyperbytedbError> {
    let n = batch.num_rows();
    let schema = batch.schema();
    let err = |e: arrow::error::ArrowError| {
        HyperbytedbError::Internal(format!("pad prepared series batch: {e}").into())
    };
    let sid = schema.index_of("series_id").map_err(err)?;
    let mut fields = vec![schema.field(sid).clone()];
    let mut columns: Vec<ArrayRef> = vec![batch.column(sid).clone()];
    for (_, phys, kind) in &ensured.tag_phys {
        let ty = tag_arrow_type(*kind);
        let column = match schema.index_of(phys) {
            Ok(i) if batch.column(i).data_type() == &ty => batch.column(i).clone(),
            Ok(i) => arrow::compute::cast(batch.column(i), &ty).map_err(err)?,
            Err(_) => {
                let empty: ArrayRef = Arc::new(StringArray::from(vec![""; n]));
                arrow::compute::cast(&empty, &ty).map_err(err)?
            }
        };
        fields.push(Field::new(phys, ty, false));
        columns.push(column);
    }
    // Tags `ensured` does not list are kept: on the prepared path it is
    // planned without points, from metadata that may not have them yet.
    for (i, field) in schema.fields().iter().enumerate() {
        if i != sid && !fields.iter().any(|f| f.name() == field.name()) {
            fields.push(field.as_ref().clone());
            columns.push(batch.column(i).clone());
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(err)
}

/// Arrow logical type for a tag column, aligned with [`ColumnKind::ch_column_type`].
fn tag_arrow_type(kind: ColumnKind) -> DataType {
    match kind {
        ColumnKind::TagLowCardinality => {
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        }
        ColumnKind::TagString => DataType::Utf8,
        ColumnKind::Field(_) => DataType::Utf8,
    }
}

/// Build a tag column array: dictionary-encoded Utf8 for low-cardinality tags.
fn build_series_tag_column(
    new_series: &[(u64, &Point)],
    logical: &str,
    kind: ColumnKind,
) -> Result<ArrayRef, HyperbytedbError> {
    let n = new_series.len();
    let values: Vec<&str> = new_series
        .iter()
        .map(|(_, p)| p.tags.get(logical).map(|s| s.as_str()).unwrap_or(""))
        .collect();

    match kind {
        ColumnKind::TagLowCardinality => {
            let mut dict_values: Vec<&str> = Vec::new();
            let mut value_to_index: HashMap<&str, i32> = HashMap::new();
            let mut keys = Vec::with_capacity(n);

            for v in &values {
                let idx = *value_to_index.entry(*v).or_insert_with(|| {
                    let i = dict_values.len() as i32;
                    dict_values.push(*v);
                    i
                });
                keys.push(idx);
            }

            let dictionary_values = StringArray::from(dict_values);
            let dict =
                DictionaryArray::try_new(Int32Array::from(keys), Arc::new(dictionary_values))
                    .map_err(|e| {
                        HyperbytedbError::Internal(
                            format!("build dictionary tag column: {e}").into(),
                        )
                    })?;
            Ok(Arc::new(dict))
        }
        ColumnKind::TagString | ColumnKind::Field(_) => {
            let mut b = StringBuilder::with_capacity(n, n * 8);
            for v in values {
                b.append_value(v);
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

/// All-null column for a field of the given type discriminant.
fn null_field_column(disc: u8, n: usize) -> ArrayRef {
    match disc {
        1 => {
            let mut b = Int64Builder::with_capacity(n);
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
        2 => {
            let mut b = UInt64Builder::with_capacity(n);
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
        3 => {
            let mut b = StringBuilder::new();
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
        4 => {
            let mut b = UInt8Builder::with_capacity(n);
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = Float64Builder::with_capacity(n);
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
    }
}

/// Build one Arrow column for a field, nulling rows that lack the field or
/// whose value doesn't match the column's resolved type.
fn build_field_column<P: Borrow<Point>>(points: &[P], logical: &str, disc: u8) -> ArrayRef {
    let n = points.len();
    match disc {
        1 => {
            let mut b = Int64Builder::with_capacity(n);
            for p in points {
                match p.borrow().fields.get(logical) {
                    Some(FieldValue::Integer(v)) => b.append_value(*v),
                    Some(FieldValue::UInteger(v)) if *v <= i64::MAX as u64 => {
                        b.append_value(*v as i64)
                    }
                    Some(FieldValue::Float(v)) => b.append_value(*v as i64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        2 => {
            let mut b = UInt64Builder::with_capacity(n);
            for p in points {
                match p.borrow().fields.get(logical) {
                    Some(FieldValue::UInteger(v)) => b.append_value(*v),
                    Some(FieldValue::Integer(v)) if *v >= 0 => b.append_value(*v as u64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        3 => {
            let mut b = StringBuilder::new();
            for p in points {
                match p.borrow().fields.get(logical) {
                    Some(FieldValue::String(v)) => b.append_value(v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        4 => {
            let mut b = UInt8Builder::with_capacity(n);
            for p in points {
                match p.borrow().fields.get(logical) {
                    Some(FieldValue::Boolean(v)) => b.append_value(u8::from(*v)),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        // Discriminant 0 (Float) and any unknown fallback.
        _ => {
            let mut b = Float64Builder::with_capacity(n);
            for p in points {
                match p.borrow().fields.get(logical) {
                    Some(FieldValue::Float(v)) => b.append_value(*v),
                    Some(FieldValue::Integer(v)) => b.append_value(*v as f64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

/// Build an Arrow `RecordBatch` for the FACT table matching `ensured`'s physical
/// schema, with per-row `origins` and `sids` (parallel to `points`). Columns are
/// `time`, `origin_node_id`, `ingest_seq`, `series_id`, then the field columns
/// (nullable). Returns the batch plus the observed `(min_time, max_time)`.
#[cfg(feature = "columnar-ingest")]
fn columnar_representative_point(
    wire: &crate::domain::columnar_batch::ColumnarMsgpackBatch,
    precision: Option<&str>,
) -> Result<Point, HyperbytedbError> {
    use crate::domain::columnar_batch::columnar_timestamps_ns;

    let ts = columnar_timestamps_ns(wire, precision)?;
    let mut fields = BTreeMap::new();
    fields.insert(
        wire.field.clone(),
        FieldValue::Float(wire.values.first().copied().unwrap_or(0.0)),
    );
    Ok(Point {
        measurement: wire.measurement.clone(),
        tags: wire.tags.clone(),
        fields,
        timestamp: ts.first().copied().unwrap_or(0),
        series_id_cache: Default::default(),
    })
}

#[cfg(feature = "columnar-ingest")]
fn build_columnar_fact_record_batch(
    ensured: &EnsuredTable,
    ts_ns: &[i64],
    origins: &[u64],
    seqs: &[u64],
    sids: &[u64],
    field_logical: &str,
    values: &[f64],
) -> Result<RecordBatch, HyperbytedbError> {
    let n = values.len();
    debug_assert_eq!(ts_ns.len(), n);
    debug_assert_eq!(origins.len(), n);
    debug_assert_eq!(seqs.len(), n);
    debug_assert_eq!(sids.len(), n);

    let mut fields: Vec<Field> = Vec::with_capacity(4 + ensured.field_phys.len());
    fields.push(Field::new(
        "time",
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        false,
    ));
    fields.push(Field::new("origin_node_id", DataType::UInt64, false));
    fields.push(Field::new("ingest_seq", DataType::UInt64, false));
    fields.push(Field::new("series_id", DataType::UInt64, false));
    for (_, phys, disc) in &ensured.field_phys {
        fields.push(Field::new(phys, field_arrow_type(*disc), true));
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    columns.push(Arc::new(
        TimestampNanosecondArray::from(ts_ns.to_vec()).with_timezone("UTC"),
    ));
    columns.push(Arc::new(UInt64Array::from(origins.to_vec())));
    columns.push(Arc::new(UInt64Array::from(seqs.to_vec())));
    columns.push(Arc::new(UInt64Array::from(sids.to_vec())));

    for (logical, _, disc) in &ensured.field_phys {
        if logical == field_logical && *disc == 0 {
            columns.push(Arc::new(Float64Array::from(values.to_vec())));
        } else {
            columns.push(null_field_column(*disc, n));
        }
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|e| {
        HyperbytedbError::Internal(format!("build columnar Arrow RecordBatch: {e}").into())
    })
}

fn build_record_batch<P: Borrow<Point>>(
    ensured: &EnsuredTable,
    origins: &[u64],
    seqs: &[u64],
    points: &[P],
    sids: &[u64],
) -> Result<(RecordBatch, i64, i64), HyperbytedbError> {
    let n = points.len();
    debug_assert_eq!(origins.len(), n, "origins must be parallel to points");
    debug_assert_eq!(sids.len(), n, "sids must be parallel to points");

    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    let mut times = Vec::with_capacity(n);
    debug_assert_eq!(seqs.len(), n, "seqs must be parallel to points");
    for p in points {
        let p = p.borrow();
        min_time = min_time.min(p.timestamp);
        max_time = max_time.max(p.timestamp);
        times.push(p.timestamp);
    }

    let mut fields: Vec<Field> = Vec::with_capacity(4 + ensured.field_phys.len());
    fields.push(Field::new(
        "time",
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        false,
    ));
    fields.push(Field::new("origin_node_id", DataType::UInt64, false));
    fields.push(Field::new("ingest_seq", DataType::UInt64, false));
    fields.push(Field::new("series_id", DataType::UInt64, false));
    for (_, phys, disc) in &ensured.field_phys {
        fields.push(Field::new(phys, field_arrow_type(*disc), true));
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    columns.push(Arc::new(
        TimestampNanosecondArray::from(times).with_timezone("UTC"),
    ));
    columns.push(Arc::new(UInt64Array::from(origins.to_vec())));
    columns.push(Arc::new(UInt64Array::from(seqs.to_vec())));
    columns.push(Arc::new(UInt64Array::from(sids.to_vec())));
    for (logical, _, disc) in &ensured.field_phys {
        columns.push(build_field_column(points, logical, *disc));
    }

    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| HyperbytedbError::Internal(format!("build Arrow RecordBatch: {e}").into()))?;
    Ok((batch, min_time, max_time))
}

/// Build an Arrow `RecordBatch` for the SERIES (tag dimension) table: a
/// `series_id` column plus one Utf8 column per tag (matching the data-table
/// convention of "" for a tag absent on a given series). `new_series` carries
/// one `(series_id, representative point)` per distinct new series.
fn build_series_record_batch(
    ensured: &EnsuredTable,
    new_series: &[(u64, &Point)],
) -> Result<RecordBatch, HyperbytedbError> {
    let mut fields: Vec<Field> = Vec::with_capacity(1 + ensured.tag_phys.len());
    fields.push(Field::new("series_id", DataType::UInt64, false));
    for (_, phys, kind) in &ensured.tag_phys {
        fields.push(Field::new(phys, tag_arrow_type(*kind), false));
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    columns.push(Arc::new(UInt64Array::from(
        new_series.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
    )));
    for (logical, _, kind) in &ensured.tag_phys {
        columns.push(build_series_tag_column(new_series, logical, *kind)?);
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|e| {
        HyperbytedbError::Internal(format!("build series Arrow RecordBatch: {e}").into())
    })
}

/// Read a tag column value from a series dimension batch row.
fn arrow_tag_value_at_row(col: &ArrayRef, row: usize) -> String {
    if col.is_null(row) {
        return String::new();
    }
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        return arr.value(row).to_string();
    }
    if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let keys = dict.keys();
        if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
            return values.value(keys.value(row) as usize).to_string();
        }
    }
    String::new()
}

/// Decode `(series_id, logical tags)` from a prepared series `RecordBatch`.
type SeriesTagEntries = Vec<(u64, BTreeMap<String, String>)>;

fn series_entries_from_batch(
    batch: &RecordBatch,
    tag_phys: &[(String, String, ColumnKind)],
) -> Result<SeriesTagEntries, HyperbytedbError> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(Vec::new());
    }
    let schema = batch.schema();
    let sid_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| {
            HyperbytedbError::Internal(crate::error::ChainedError::new("series batch sid col"))
        })?;

    let mut entries = Vec::with_capacity(n);
    for row in 0..n {
        let sid = sid_col.value(row);
        let mut tags = BTreeMap::new();
        for (logical, phys, _) in tag_phys {
            let idx = schema.index_of(phys).map_err(|e| {
                HyperbytedbError::Internal(
                    format!("series batch missing tag column {phys}: {e}").into(),
                )
            })?;
            tags.insert(
                logical.clone(),
                arrow_tag_value_at_row(batch.column(idx), row),
            );
        }
        entries.push((sid, tags));
    }
    Ok(entries)
}

fn build_insert_sql(
    ensured: &EnsuredTable,
    origins: &[u64],
    seqs: &[u64],
    points: &[Point],
    sids: &[u64],
) -> Result<(String, i64, i64), HyperbytedbError> {
    debug_assert_eq!(
        origins.len(),
        points.len(),
        "origins must be parallel to points"
    );
    debug_assert_eq!(sids.len(), points.len(), "sids must be parallel to points");
    let row_count_estimate = 64 + points.len() * (48 + ensured.field_phys.len() * 12);
    let mut sql = String::with_capacity(row_count_estimate);
    sql.push_str("INSERT INTO ");
    sql.push_str(&ensured.table);
    sql.push_str(" (`time`, `origin_node_id`, `ingest_seq`, `series_id`");
    for (_, phys, _) in &ensured.field_phys {
        sql.push_str(", ");
        sql.push_str(&quote_backticks(phys));
    }
    sql.push_str(") VALUES ");

    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    for (i, point) in points.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        if point.timestamp < min_time {
            min_time = point.timestamp;
        }
        if point.timestamp > max_time {
            max_time = point.timestamp;
        }
        sql.push('(');
        // time
        write!(sql, "fromUnixTimestamp64Nano(toInt64({}))", point.timestamp)?;
        // origin_node_id (per-row), ingest_seq, series_id
        write!(sql, ", {}", origins[i])?;
        write!(sql, ", {}, {}", seqs[i], sids[i])?;

        for (logical, _, disc) in &ensured.field_phys {
            sql.push_str(", ");
            match point.fields.get(logical) {
                Some(v) => append_field_value(&mut sql, v, *disc),
                None => sql.push_str("NULL"),
            }
        }
        sql.push(')');
    }

    if min_time == i64::MAX {
        min_time = 0;
        max_time = 0;
    }

    Ok((sql, min_time, max_time))
}

/// Legacy SQL `INSERT` for the series dimension table: `series_id` + tag columns,
/// one row per new series.
fn build_series_insert_sql(ensured: &EnsuredTable, new_series: &[(u64, &Point)]) -> String {
    let mut sql = String::with_capacity(64 + new_series.len() * (16 + ensured.tag_phys.len() * 12));
    sql.push_str("INSERT INTO ");
    sql.push_str(&ensured.series_table);
    sql.push_str(" (`series_id`");
    for (_, phys, _) in &ensured.tag_phys {
        sql.push_str(", ");
        sql.push_str(&quote_backticks(phys));
    }
    sql.push_str(") VALUES ");
    for (i, (id, point)) in new_series.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        let _ = write!(sql, "({}", id);
        for (logical, _, _) in &ensured.tag_phys {
            sql.push_str(", ");
            match point.tags.get(logical) {
                Some(v) => append_quoted_string(&mut sql, v),
                None => sql.push_str("''"),
            }
        }
        sql.push(')');
    }
    sql
}

/// Quote a string for ClickHouse: wrap in single quotes; escape `\` and `'`.
fn append_quoted_string(out: &mut String, s: &str) {
    out.push('\'');
    crate::domain::chdb_naming::push_string_literal_body(out, s);
    out.push('\'');
}

fn append_field_value(out: &mut String, v: &FieldValue, expected_disc: u8) {
    match (v, expected_disc) {
        (FieldValue::Float(f), 0) => append_float(out, *f),
        (FieldValue::Integer(i), 1) => {
            let _ = write!(out, "{}", i);
        }
        (FieldValue::UInteger(u), 2) => {
            let _ = write!(out, "{}", u);
        }
        (FieldValue::String(s), 3) => append_quoted_string(out, s),
        (FieldValue::Boolean(b), 4) => {
            out.push_str(if *b { "1" } else { "0" });
        }
        // Type widening: an Int64 stored alongside a Float64 column
        // (we widen across the batch in `ensure_table`).
        (FieldValue::Integer(i), 0) => append_float(out, *i as f64),
        (FieldValue::Float(f), 1) => append_float(out, *f),
        // Integer ↔ unsigned widening at insert time.
        (FieldValue::Integer(i), 2) if *i >= 0 => {
            let _ = write!(out, "{}", *i as u64);
        }
        (FieldValue::UInteger(u), 1) if *u <= i64::MAX as u64 => {
            let _ = write!(out, "{}", *u as i64);
        }
        // Cross-type collisions outside what ensure_table widens are
        // surfaced as NULL rather than a hard error so an at-least-once
        // WAL replay never panics; field_type validation upstream
        // ([`crate::ports::metadata::MetadataPort::check_field_types`])
        // already rejects genuinely incompatible writes.
        _ => out.push_str("NULL"),
    }
}

fn append_float(out: &mut String, f: f64) {
    if f.is_nan() {
        out.push_str("nan");
    } else if f.is_infinite() {
        out.push_str(if f > 0.0 { "inf" } else { "-inf" });
    } else {
        let _ = write!(out, "{:?}", f);
    }
}

/// A batch's tag keys and field types (widened across its points).
///
/// A fixed-schema telemetry stream repeats the same ~handful of tag/field
/// keys across every one of the (often tens of thousands of) points, so only
/// clone a key string when it is genuinely new — cloning unconditionally
/// meant hundreds of thousands of wasted allocations per flush. Membership
/// checks are allocation-free.
fn batch_columns<P: Borrow<Point>>(points: &[P]) -> (BTreeSet<String>, HashMap<String, u8>) {
    let mut tag_keys: BTreeSet<String> = BTreeSet::new();
    let mut field_types: HashMap<String, u8> = HashMap::new();
    for p in points {
        let p = p.borrow();
        for k in p.tags.keys() {
            if !tag_keys.contains(k) {
                tag_keys.insert(k.clone());
            }
        }
        for (k, v) in &p.fields {
            let new_disc = v.type_discriminant();
            match field_types.get_mut(k) {
                Some(existing) => {
                    if let Some(w) = widen_field_disc(*existing, new_disc) {
                        *existing = w;
                    }
                }
                None => {
                    field_types.insert(k.clone(), new_disc);
                }
            }
        }
    }
    (tag_keys, field_types)
}

/// The statements that give a fact and series table the columns of
/// `field_phys` and `tag_phys`, from their cached schemas.
struct DdlPlan {
    create_fact: Option<String>,
    create_series: Option<String>,
    /// Fact table ALTERs, then series table ALTERs.
    alters: Vec<String>,
}

fn plan_ddl(
    table: &str,
    series_table: &str,
    cached: &TableSchema,
    series_cached: &TableSchema,
    field_phys: &[(String, String, u8)],
    tag_phys: &[(String, String, ColumnKind)],
) -> DdlPlan {
    // Fact table: fields only. ALTERs run only against an already-existing
    // table (materialized) or a warmed-from-metadata entry; a cold CREATE
    // already includes every field, so no redundant ADD COLUMN.
    let create_fact = if !cached.materialized {
        Some(build_create_table_sql(table, field_phys, None))
    } else {
        None
    };
    let mut fact_alters = if cached.materialized || !cached.columns.is_empty() {
        let mut alters = build_alter_add_field_columns(table, cached, field_phys);
        alters.extend(build_alter_reconcile_field_widening(
            table, cached, field_phys,
        ));
        alters
    } else {
        Vec::new()
    };

    // Series (dimension) table: tag columns only.
    let create_series = if !series_cached.materialized {
        Some(build_create_series_table_sql(series_table, tag_phys))
    } else {
        None
    };
    let mut series_alters = if series_cached.materialized || !series_cached.columns.is_empty() {
        build_alter_add_series_columns(series_table, series_cached, tag_phys)
    } else {
        Vec::new()
    };
    if !series_cached.materialized && !series_cached.columns.is_empty() {
        // Warmed-from-metadata series table may still carry LowCardinality
        // tags that have since crossed the configured threshold.
        series_alters.extend(build_alter_reconcile_tag_strings(series_table, tag_phys));
    }

    // A CREATE may be a no-op: another writer can plan its own CREATE
    // while this one waits, and whichever runs first sets the columns
    // (`IF NOT EXISTS`). The cache is then given THIS plan's columns,
    // so make sure the table has them. On n3 a series table created
    // without `host` was cached with it, and every flush on two nodes
    // failed until their WAL backlog got them OOM-killed.
    if create_fact.is_some() {
        fact_alters.extend(build_alter_add_field_columns(
            table,
            &TableSchema::default(),
            field_phys,
        ));
    }
    if create_series.is_some() {
        series_alters.extend(build_alter_add_series_columns(
            series_table,
            &TableSchema::default(),
            tag_phys,
        ));
    }
    fact_alters.append(&mut series_alters);
    DdlPlan {
        create_fact,
        create_series,
        alters: fact_alters,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;
    use std::collections::BTreeMap;

    /// A delete that fails for another reason must not read as "no table,
    /// nothing to delete": codes 600-609 start with "Code: 60" too.
    #[test]
    fn only_code_60_is_an_unknown_table() {
        assert!(is_unknown_table(
            "Code: 60. DB::Exception: Unknown table expression identifier 'x'. (UNKNOWN_TABLE)"
        ));
        assert!(!is_unknown_table(
            "Code: 603. DB::Exception: Cannot open file. (CANNOT_OPEN_FILE)"
        ));
    }

    fn make_point(ts: i64, tags: &[(&str, &str)], fields: &[(&str, FieldValue)]) -> Point {
        let mut tag_map = BTreeMap::new();
        for (k, v) in tags {
            tag_map.insert((*k).to_string(), (*v).to_string());
        }
        let mut field_map = BTreeMap::new();
        for (k, v) in fields {
            field_map.insert((*k).to_string(), v.clone());
        }
        Point {
            measurement: "m".to_string(),
            tags: tag_map,
            fields: field_map,
            timestamp: ts,
            series_id_cache: Default::default(),
        }
    }

    #[test]
    fn tag_arrow_type_matches_column_kind() {
        assert_eq!(
            tag_arrow_type(ColumnKind::TagLowCardinality),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(tag_arrow_type(ColumnKind::TagString), DataType::Utf8);
    }

    #[test]
    fn series_record_batch_uses_dictionary_for_low_cardinality_tags() {
        let ensured = EnsuredTable {
            table: "`db_rp_m`".to_string(),
            series_table: "`db_rp_m_series`".to_string(),
            tag_phys: vec![
                (
                    "host".to_string(),
                    "host".to_string(),
                    ColumnKind::TagLowCardinality,
                ),
                (
                    "region".to_string(),
                    "region".to_string(),
                    ColumnKind::TagString,
                ),
            ],
            field_phys: vec![],
        };
        let p1 = make_point(0, &[("host", "a"), ("region", "us")], &[]);
        let p2 = make_point(0, &[("host", "b"), ("region", "eu")], &[]);
        let new_series = vec![(1u64, &p1), (2u64, &p2)];

        let batch = build_series_record_batch(&ensured, &new_series).expect("batch");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch.schema().field(1).data_type(),
            &tag_arrow_type(ColumnKind::TagLowCardinality)
        );
        assert_eq!(
            batch.schema().field(2).data_type(),
            &tag_arrow_type(ColumnKind::TagString)
        );
        assert!(matches!(
            batch.column(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(batch.column(2).data_type(), &DataType::Utf8);
    }

    #[test]
    fn tag_column_kind_switches_at_threshold() {
        let threshold = DEFAULT_TAG_LOW_CARDINALITY_MAX;
        assert_eq!(
            tag_column_kind(threshold, threshold),
            ColumnKind::TagLowCardinality
        );
        assert_eq!(
            tag_column_kind(threshold + 1, threshold),
            ColumnKind::TagString
        );
    }

    #[test]
    fn create_table_sql_uses_summing_merge_tree_for_rollups() {
        use std::collections::HashMap;

        let meta = MeasurementMeta {
            name: "server_stats_1m".to_string(),
            field_types: HashMap::from([("players".to_string(), 0), ("cpu".to_string(), 0)]),
            tag_keys: vec!["host".to_string()],
            field_rollups: HashMap::from([
                (
                    "players".to_string(),
                    crate::domain::rollup::RollupCombine::Sum,
                ),
                ("cpu".to_string(), crate::domain::rollup::RollupCombine::Sum),
            ]),
            ..Default::default()
        };
        let field_phys: Vec<(String, String, u8)> = meta
            .field_types
            .iter()
            .map(|(k, d)| (k.clone(), field_column_name(k), *d))
            .collect();
        let sql = build_create_table_sql(
            "`db_rp_server_stats_1m`",
            &field_phys,
            summing_columns_from_meta(&meta),
        );
        assert!(
            sql.contains("ENGINE = SummingMergeTree((`cpu`, `players`))"),
            "rollup dest should sum partial aggregates on disk, got: {sql}"
        );
    }

    #[test]
    fn create_table_sql_layout() {
        let fields = vec![("usage".to_string(), "usage".to_string(), 0u8)];
        let sql = build_create_table_sql("`db_rp_m`", &fields, None);
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS `db_rp_m`"));
        assert!(sql.contains("`time` DateTime64(9, 'UTC')"));
        assert!(sql.contains("`origin_node_id` UInt64"));
        assert!(sql.contains("`ingest_seq` UInt64"));
        assert!(sql.contains("`series_id` UInt64"));
        assert!(sql.contains("`__hb_fseq` Map(String, UInt64)"));
        // Tags no longer live on the fact table.
        assert!(!sql.contains("`host`"));
        assert!(!sql.contains("LowCardinality(String),\n"));
        assert!(sql.contains("`usage` Nullable(Float64)"));
        assert!(sql.contains("ENGINE = ReplacingMergeTree(`ingest_seq`)"));
        assert!(sql.contains("PARTITION BY toDate(`time`)"));
        assert!(sql.contains("ORDER BY (`series_id`, `time`)"));
    }

    #[test]
    fn create_table_sql_always_orders_by_series_id_and_time() {
        let sql = build_create_table_sql(
            "`db_rp_m`",
            &[("v".to_string(), "v".to_string(), 0u8)],
            None,
        );
        assert!(sql.contains("ORDER BY (`series_id`, `time`)"));
    }

    #[test]
    fn create_series_table_sql_layout() {
        let tags = vec![
            (
                "host".to_string(),
                "host".to_string(),
                ColumnKind::TagLowCardinality,
            ),
            (
                "uuid".to_string(),
                "uuid".to_string(),
                ColumnKind::TagString,
            ),
        ];
        let sql = build_create_series_table_sql("`db_rp_m_series`", &tags);
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS `db_rp_m_series`"));
        assert!(sql.contains("`series_id` UInt64"));
        assert!(sql.contains("`host` LowCardinality(String)"));
        assert!(sql.contains("`uuid` String"));
        assert!(sql.contains("ENGINE = ReplacingMergeTree()"));
        assert!(sql.contains("ORDER BY (`series_id`)"));
        // No time/partition on the dimension table.
        assert!(!sql.contains("PARTITION BY"));
    }

    #[test]
    fn alter_emits_only_missing_field_columns() {
        let mut cached = TableSchema::default();
        cached
            .columns
            .insert("usage".to_string(), ColumnKind::Field(0));
        let alters = build_alter_add_field_columns(
            "`db_rp_m`",
            &cached,
            &[
                ("usage".to_string(), "usage".to_string(), 0u8),
                ("count".to_string(), "count".to_string(), 1u8),
            ],
        );
        assert_eq!(alters.len(), 1);
        assert!(alters[0].contains("`count` Nullable(Int64)"));
    }

    #[test]
    fn alter_emits_only_missing_series_columns() {
        let mut cached = TableSchema::default();
        cached
            .columns
            .insert("host".to_string(), ColumnKind::TagLowCardinality);
        let alters = build_alter_add_series_columns(
            "`db_rp_m_series`",
            &cached,
            &[
                (
                    "host".to_string(),
                    "host".to_string(),
                    ColumnKind::TagLowCardinality,
                ),
                (
                    "region".to_string(),
                    "region".to_string(),
                    ColumnKind::TagLowCardinality,
                ),
            ],
        );
        assert_eq!(alters.len(), 1);
        assert!(alters[0].contains("`region` LowCardinality(String)"));
        assert!(alters[0].contains("`db_rp_m_series`"));
    }

    #[test]
    fn table_schema_from_measurement_meta_resolves_physical_columns() {
        let mut fields = HashMap::new();
        fields.insert("value".to_string(), 0u8);
        let meta = MeasurementMeta {
            name: "cpu".to_string(),
            field_types: fields,
            tag_keys: vec!["host".to_string(), "region".to_string()],
            ..Default::default()
        };
        let mut tag_kinds = HashMap::new();
        tag_kinds.insert("host".to_string(), ColumnKind::TagLowCardinality);
        tag_kinds.insert("region".to_string(), ColumnKind::TagString);
        let (fact, series) = table_schema_from_measurement_meta(&meta, &tag_kinds);
        assert!(!fact.materialized);
        assert!(!series.materialized);
        // Fields land on the fact schema, tags on the series schema.
        assert_eq!(fact.columns.get("value"), Some(&ColumnKind::Field(0)));
        assert!(!fact.columns.contains_key("host"));
        assert_eq!(
            series.columns.get("host"),
            Some(&ColumnKind::TagLowCardinality)
        );
        assert_eq!(series.columns.get("region"), Some(&ColumnKind::TagString));
    }

    #[test]
    fn alter_reconcile_widens_int_to_uint() {
        let cached = TableSchema {
            columns: HashMap::from([("uptime".to_string(), ColumnKind::Field(1))]),
            materialized: true,
            columns_verified: false,
        };
        let field_phys = vec![("uptime".to_string(), "uptime".to_string(), 2u8)];
        let alters = build_alter_reconcile_field_widening("`t`", &cached, &field_phys);
        assert_eq!(alters.len(), 1);
        assert!(alters[0].contains("MODIFY COLUMN"));
        assert!(alters[0].contains("UInt64"));
    }

    #[test]
    fn alter_reconcile_emits_modify_for_string_tags() {
        let alters = build_alter_reconcile_tag_strings(
            "`db_rp_m`",
            &[(
                "uuid".to_string(),
                "uuid".to_string(),
                ColumnKind::TagString,
            )],
        );
        assert_eq!(alters.len(), 1);
        assert!(alters[0].contains("MODIFY COLUMN `uuid` String"));
    }

    #[test]
    fn alter_modifies_low_cardinality_tag_to_string() {
        let mut cached = TableSchema::default();
        cached
            .columns
            .insert("uuid".to_string(), ColumnKind::TagLowCardinality);
        let alters = build_alter_add_series_columns(
            "`db_rp_m_series`",
            &cached,
            &[(
                "uuid".to_string(),
                "uuid".to_string(),
                ColumnKind::TagString,
            )],
        );
        assert_eq!(alters.len(), 1);
        assert!(alters[0].contains("MODIFY COLUMN `uuid` String"));
    }

    fn test_ensured() -> EnsuredTable {
        EnsuredTable {
            table: "`db_rp_m`".to_string(),
            series_table: "`db_rp_m_series`".to_string(),
            tag_phys: vec![(
                "host".to_string(),
                "host".to_string(),
                ColumnKind::TagLowCardinality,
            )],
            field_phys: vec![("usage".to_string(), "usage".to_string(), 0u8)],
        }
    }

    #[test]
    fn create_table_and_record_batch_field_columns_share_sort_order() {
        let field_phys = vec![
            ("usage_user".to_string(), "usage_user".to_string(), 0u8),
            ("usage_idle".to_string(), "usage_idle".to_string(), 0u8),
            ("usage_system".to_string(), "usage_system".to_string(), 0u8),
        ];
        let ddl = build_create_table_sql("`db_rp_cpu`", &field_phys, None);
        assert!(
            ddl.find("usage_idle").unwrap() < ddl.find("usage_system").unwrap()
                && ddl.find("usage_system").unwrap() < ddl.find("usage_user").unwrap(),
            "DDL must sort field columns by physical name, got: {ddl}"
        );

        let mut sorted = field_phys;
        sorted.sort_by(|a, b| a.1.cmp(&b.1));
        let ensured = EnsuredTable {
            table: "`db_rp_cpu`".to_string(),
            series_table: "`db_rp_cpu_series`".to_string(),
            tag_phys: vec![],
            field_phys: sorted,
        };
        let ts = 1_780_922_276_152_000_000i64;
        let tags = &[("host", "h1")];
        let p = make_point(
            ts,
            tags,
            &[
                ("usage_idle", FieldValue::Float(95.0)),
                ("usage_user", FieldValue::Float(4.0)),
                ("usage_system", FieldValue::Float(1.0)),
            ],
        );
        let sid = series_id_for_point(&p);
        let (batch, _, _) = build_record_batch(&ensured, &[0], &[1], &[p], &[sid]).unwrap();
        let schema = batch.schema();
        let idle_idx = schema.index_of("usage_idle").unwrap();
        let system_idx = schema.index_of("usage_system").unwrap();
        let user_idx = schema.index_of("usage_user").unwrap();
        assert!(idle_idx < system_idx && system_idx < user_idx);
        let idle_col = batch
            .column(idle_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let user_col = batch
            .column(user_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let system_col = batch
            .column(system_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(idle_col.value(0), 95.0);
        assert_eq!(user_col.value(0), 4.0);
        assert_eq!(system_col.value(0), 1.0);
    }

    /// One lookup per batch: each series not yet registered comes back once,
    /// with its first point, and registered series are skipped.
    #[test]
    fn unregistered_series_lists_each_new_series_once() {
        // Lazy session: this check never touches chDB, so no engine opens.
        let session = crate::adapters::chdb::session::SharedSession::new("/nonexistent");
        let adapter = ChdbNativeAdapter::new(session);
        let key = TableKey {
            db: "db".into(),
            rp: "rp".into(),
            measurement: "m".into(),
        };
        let a1 = make_point(1, &[("host", "a")], &[("v", FieldValue::Float(1.0))]);
        let a2 = make_point(2, &[("host", "a")], &[("v", FieldValue::Float(2.0))]);
        let b = make_point(3, &[("host", "b")], &[("v", FieldValue::Float(3.0))]);
        let c = make_point(4, &[("host", "c")], &[("v", FieldValue::Float(4.0))]);
        let points = [a1, a2, b, c];
        let sids: Vec<u64> = points.iter().map(series_id_for_point).collect();
        adapter.mark_series(&key, [sids[2]]);

        let new: Vec<(u64, i64)> = adapter
            .unregistered_series(&key, &points, &sids)
            .into_iter()
            .map(|(sid, p)| (sid, p.timestamp))
            .collect();
        assert_eq!(new, vec![(sids[0], 1), (sids[3], 4)]);
    }

    #[test]
    fn insert_sql_renders_values_and_tracks_time_window() {
        let ensured = test_ensured();
        let p1 = make_point(
            1_700_000_000_000_000_000,
            &[("host", "a")],
            &[("usage", FieldValue::Float(1.5))],
        );
        let p2 = make_point(
            1_700_000_000_000_000_500,
            &[("host", "b")],
            &[("usage", FieldValue::Float(2.5))],
        );
        let sids = vec![series_id_for_point(&p1), series_id_for_point(&p2)];
        let (sql, min_t, max_t) =
            build_insert_sql(&ensured, &[7, 7], &[100, 101], &[p1, p2], &sids).unwrap();
        assert!(sql.starts_with("INSERT INTO `db_rp_m`"));
        assert!(sql.contains("`time`"));
        assert!(sql.contains("`origin_node_id`"));
        assert!(sql.contains("`ingest_seq`"));
        assert!(sql.contains("`series_id`"));
        // Tags are NOT written to the fact table anymore.
        assert!(!sql.contains("'a'"));
        assert!(sql.contains("fromUnixTimestamp64Nano"));
        // origin, ingest_seq, series_id per row.
        assert!(sql.contains(&format!(", 7, 100, {}", sids[0])));
        assert!(sql.contains(&format!(", 7, 101, {}", sids[1])));
        assert_eq!(min_t, 1_700_000_000_000_000_000);
        assert_eq!(max_t, 1_700_000_000_000_000_500);
    }

    #[test]
    fn insert_sql_writes_null_for_missing_field() {
        let ensured = EnsuredTable {
            table: "`db_rp_m`".to_string(),
            series_table: "`db_rp_m_series`".to_string(),
            tag_phys: vec![],
            field_phys: vec![
                ("a".to_string(), "a".to_string(), 0u8),
                ("b".to_string(), "b".to_string(), 3u8),
            ],
        };
        let p = make_point(1, &[], &[("a", FieldValue::Float(1.0))]);
        let sids = vec![series_id_for_point(&p)];
        let (sql, _, _) = build_insert_sql(&ensured, &[0], &[0], &[p], &sids).unwrap();
        assert!(sql.contains("NULL"));
    }

    #[test]
    fn series_insert_sql_renders_dimension_rows() {
        let ensured = test_ensured();
        let p1 = make_point(1, &[("host", "a")], &[("usage", FieldValue::Float(1.0))]);
        let p2 = make_point(2, &[("host", "b")], &[("usage", FieldValue::Float(2.0))]);
        let id1 = series_id_for_point(&p1);
        let id2 = series_id_for_point(&p2);
        let sql = build_series_insert_sql(&ensured, &[(id1, &p1), (id2, &p2)]);
        assert!(sql.starts_with("INSERT INTO `db_rp_m_series`"));
        assert!(sql.contains("(`series_id`, `host`)"));
        assert!(sql.contains(&format!("({}, 'a')", id1)));
        assert!(sql.contains(&format!("({}, 'b')", id2)));
    }

    #[test]
    fn a_prepared_column_is_cast_to_the_tables_type() {
        // Prepared as an integer, the field is a float in the table now: the
        // padded batch casts it, where a mismatch failed the whole batch.
        let ensured = EnsuredTable {
            table: "`t`".to_string(),
            series_table: "`t_series`".to_string(),
            tag_phys: vec![],
            field_phys: vec![("v".to_string(), "v".to_string(), 0)],
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("origin_node_id", DataType::UInt64, false),
            Field::new("ingest_seq", DataType::UInt64, false),
            Field::new("series_id", DataType::UInt64, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1i64]).with_timezone("UTC")),
                Arc::new(UInt64Array::from(vec![0u64])),
                Arc::new(UInt64Array::from(vec![0u64])),
                Arc::new(UInt64Array::from(vec![7u64])),
                Arc::new(arrow::array::Int64Array::from(vec![3i64])),
            ],
        )
        .unwrap();
        let padded = pad_record_batch_to_ensured(&batch, &ensured).expect("padded");
        let v = padded
            .column(4)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("float");
        assert_eq!(v.value(0), 3.0);
    }

    #[test]
    fn a_series_batch_is_padded_to_the_tables_tags() {
        // Prepared before the table had `host` (or merged from series
        // without it): `host` is filled with "", the columns come in the
        // table's order, and its metadata entries can be read.
        let ensured = EnsuredTable {
            table: "`db_rp_m`".to_string(),
            series_table: "`db_rp_m_series`".to_string(),
            tag_phys: vec![
                (
                    "host".to_string(),
                    "host".to_string(),
                    ColumnKind::TagLowCardinality,
                ),
                (
                    "region".to_string(),
                    "region".to_string(),
                    ColumnKind::TagString,
                ),
            ],
            field_phys: vec![],
        };
        let older = EnsuredTable {
            table: String::new(),
            series_table: String::new(),
            tag_phys: vec![(
                "region".to_string(),
                "region".to_string(),
                ColumnKind::TagString,
            )],
            field_phys: vec![],
        };
        let p = make_point(0, &[("region", "us")], &[]);
        let batch = build_series_record_batch(&older, &[(1u64, &p)]).expect("batch");
        let padded = pad_series_batch_to_ensured(&batch, &ensured).expect("padded");
        let schema = padded.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["series_id", "host", "region"]);

        // A tag the table plan does not list yet is kept, not dropped.
        let unplanned = EnsuredTable {
            tag_phys: vec![],
            ..older
        };
        let kept = pad_series_batch_to_ensured(&batch, &unplanned).expect("kept");
        let schema = kept.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["series_id", "region"]);
        assert_eq!(
            padded.column(1).data_type(),
            &tag_arrow_type(ColumnKind::TagLowCardinality)
        );
        let entries = series_entries_from_batch(&padded, &ensured.tag_phys).expect("entries");
        assert_eq!(entries[0].1.get("region"), Some(&"us".to_string()));
        assert!(entries[0].1.get("host").is_none_or(|h| h.is_empty()));
    }

    #[test]
    fn series_entries_from_batch_decodes_logical_tags() {
        let ensured = EnsuredTable {
            table: "`db_rp_m`".to_string(),
            series_table: "`db_rp_m_series`".to_string(),
            tag_phys: vec![
                (
                    "host".to_string(),
                    "host".to_string(),
                    ColumnKind::TagLowCardinality,
                ),
                (
                    "region".to_string(),
                    "region".to_string(),
                    ColumnKind::TagString,
                ),
            ],
            field_phys: vec![],
        };
        let p1 = make_point(0, &[("host", "a"), ("region", "us")], &[]);
        let p2 = make_point(0, &[("host", "b"), ("region", "eu")], &[]);
        let batch =
            build_series_record_batch(&ensured, &[(1u64, &p1), (2u64, &p2)]).expect("batch");

        let entries = series_entries_from_batch(&batch, &ensured.tag_phys).expect("entries");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 1);
        assert_eq!(entries[0].1.get("host"), Some(&"a".to_string()));
        assert_eq!(entries[0].1.get("region"), Some(&"us".to_string()));
        assert_eq!(entries[1].0, 2);
        assert_eq!(entries[1].1.get("host"), Some(&"b".to_string()));
    }

    #[test]
    fn quoted_string_escapes_single_quote_and_backslash() {
        let mut out = String::new();
        append_quoted_string(&mut out, "a'b\\c\nd");
        assert_eq!(out, "'a\\'b\\\\c\\nd'");
    }

    /// A table this process has not created gets a CREATE plus an ADD
    /// COLUMN for each column (another writer's CREATE may have won); one
    /// whose cache already holds every column gets nothing.
    #[test]
    fn ddl_plan_creates_cold_tables_and_skips_known_columns() {
        let fields = vec![("v".to_string(), "v".to_string(), 0u8)];
        let tags = vec![(
            "host".to_string(),
            "host".to_string(),
            ColumnKind::TagString,
        )];
        let cold = plan_ddl(
            "`f`",
            "`s`",
            &TableSchema::default(),
            &TableSchema::default(),
            &fields,
            &tags,
        );
        assert!(cold.create_fact.is_some() && cold.create_series.is_some());
        assert_eq!(cold.alters.len(), 2, "{:?}", cold.alters);
        assert!(cold.alters[0].starts_with("ALTER TABLE `f` ADD COLUMN IF NOT EXISTS `v`"));
        assert!(cold.alters[1].starts_with("ALTER TABLE `s` ADD COLUMN IF NOT EXISTS `host`"));

        let known = |cols: &[(&str, ColumnKind)]| TableSchema {
            columns: cols.iter().map(|(n, k)| (n.to_string(), *k)).collect(),
            materialized: true,
            ..TableSchema::default()
        };
        let warm = plan_ddl(
            "`f`",
            "`s`",
            &known(&[("v", ColumnKind::Field(0))]),
            &known(&[("host", ColumnKind::TagString)]),
            &fields,
            &tags,
        );
        assert!(warm.create_fact.is_none() && warm.create_series.is_none());
        assert!(warm.alters.is_empty(), "{:?}", warm.alters);
    }
}
