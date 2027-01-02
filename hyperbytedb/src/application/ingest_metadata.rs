//! Shared metadata registration for ingest and replication paths (cardinality, schema, tag values).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::domain::chdb_naming::quote_backticks;
use crate::domain::column_mapping::ColumnMapping;
use crate::domain::field_type::merge_field_type_map;
use crate::domain::point::{FieldValue, Point};
use crate::domain::series::series_id_for_point;
use crate::error::HyperbytedbError;
use crate::ports::metadata::{MeasurementMeta, MetadataPort};
use crate::ports::query::QueryPort;

/// Cardinality limits (0 = unlimited for that bound), matching
/// [`crate::config::CardinalityConfig`].
///
/// Clones share the values. The client-facing limits built at startup get
/// `SET max_tag_values_per_measurement` / `SET max_measurements_per_database`
/// through appliers; limits made elsewhere ([`Self::unlimited`] for copies of
/// data that already exists: region transfers, replicas, sync) never do.
/// The registry used to override whatever limits a caller passed, so after
/// such a `SET` a region copy or replica of an existing measurement was
/// refused.
#[derive(Debug, Clone, Default)]
pub struct IngestCardinalityLimits {
    inner: Arc<SharedLimits>,
}

#[derive(Debug, Default)]
struct SharedLimits {
    max_tag_values_per_measurement: std::sync::atomic::AtomicUsize,
    max_measurements_per_database: std::sync::atomic::AtomicUsize,
}

/// The limits at one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CardinalityLimitValues {
    pub max_tag_values_per_measurement: usize,
    pub max_measurements_per_database: usize,
}

impl IngestCardinalityLimits {
    #[must_use]
    pub fn new(
        max_tag_values_per_measurement: usize,
        max_measurements_per_database: usize,
    ) -> Self {
        let limits = Self::default();
        limits.set_max_tag_values_per_measurement(max_tag_values_per_measurement);
        limits.set_max_measurements_per_database(max_measurements_per_database);
        limits
    }

    /// No limits, and no `SET` reaches them.
    #[must_use]
    pub fn unlimited() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn current(&self) -> CardinalityLimitValues {
        use std::sync::atomic::Ordering::Relaxed;
        CardinalityLimitValues {
            max_tag_values_per_measurement: self.inner.max_tag_values_per_measurement.load(Relaxed),
            max_measurements_per_database: self.inner.max_measurements_per_database.load(Relaxed),
        }
    }

    pub fn set_max_tag_values_per_measurement(&self, n: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.inner.max_tag_values_per_measurement.store(n, Relaxed);
    }

    pub fn set_max_measurements_per_database(&self, n: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.inner.max_measurements_per_database.store(n, Relaxed);
    }
}

/// Reject ingest batches that exceed the configured per-request point cap.
/// `max_points == 0` uses the same default as [`crate::config::default_max_points_per_request`].
pub fn validate_point_count(count: usize, max_points: usize) -> Result<(), HyperbytedbError> {
    let limit = if max_points == 0 {
        crate::config::default_max_points_per_request()
    } else {
        max_points
    };
    if count > limit {
        return Err(HyperbytedbError::RequestPointLimitExceeded { count, limit });
    }
    Ok(())
}

/// Parse a `/write` body into points. Line protocol is limited inside its
/// parser; the other formats are counted here against `max_points`.
///
/// # Errors
/// A parse error, `RequestPointLimitExceeded`, or `Internal` for a
/// columnar batch (which has its own path).
pub fn parse_write_body(
    body: &[u8],
    precision: Option<&str>,
    format: crate::ports::ingestion::WritePayloadFormat,
    max_points: usize,
) -> Result<Vec<Point>, HyperbytedbError> {
    use crate::ports::ingestion::WritePayloadFormat;
    let points = match format {
        WritePayloadFormat::LineProtocol => {
            crate::application::line_protocol::parse_line_body_to_points_limited(
                body, precision, max_points,
            )?
        }
        WritePayloadFormat::Msgpack => {
            crate::application::msgpack_ingest::parse_msgpack_body_to_points_limited(
                body, precision, max_points,
            )?
        }
        #[cfg(feature = "columnar-ingest")]
        WritePayloadFormat::ColumnarMsgpack => {
            return Err(HyperbytedbError::Internal(
                "columnar ingest fell through fast path".into(),
            ));
        }
    };
    if !matches!(format, WritePayloadFormat::LineProtocol) {
        validate_point_count(points.len(), max_points)?;
    }
    Ok(points)
}

/// Maximum number of cached tag-value hashes. Beyond this the set is
/// evicted to prevent unbounded memory growth under high cardinality.
/// Cache misses are harmless (fall back to a RocksDB lookup).
const MAX_CACHED_TAG_HASHES: usize = 1_048_576;

/// Unregistered series per measurement: series id → its tags.
type SeriesByMeasurement = HashMap<String, BTreeMap<u64, BTreeMap<String, String>>>;

/// Fast in-memory cache for the ingest hot path.  Tracks which measurement
/// schemas and tag values have already been persisted so that
/// `prepare_batch_metadata` can return immediately with zero I/O when
/// nothing has changed (the common steady-state case).
struct RegisteredSchema {
    /// (db, rp, measurement) → hash of (field_types, tag_keys) for schema identity.
    schema: RwLock<HashMap<u64, u64, FastHash>>,
    /// Set of hashed (db, measurement, tag_key, tag_value) tuples already persisted.
    tags: RwLock<HashSet<u64, FastHash>>,
    /// Set of hashed (db, rp, measurement, series_id) tuples already registered,
    /// letting steady-state batches skip `register_series_batch` entirely.
    series: RwLock<HashSet<u64, FastHash>>,
}

/// The cache's keys and sets live only in memory, so they use foldhash rather
/// than std's SipHash: every tag of every point is hashed on each write, and
/// SipHash was 4.1% of a node's CPU on n3.
type FastHash = foldhash::fast::FixedState;

fn fast_hasher() -> foldhash::fast::FoldHasher<'static> {
    use std::hash::BuildHasher;
    static STATE: FastHash = FastHash::with_seed(0x5ca1_ab1e_d00d_f00d);
    STATE.build_hasher()
}

/// The ingest hot path's record of what is already registered, valid for one
/// [`MetadataPort::registration_epoch`]. A drop removes registrations, and a
/// cache that outlived it would skip re-registering a recreated name.
pub struct IngestSchemaCache {
    current: RwLock<(u64, Arc<RegisteredSchema>)>,
}

impl Default for IngestSchemaCache {
    fn default() -> Self {
        Self::new()
    }
}

impl IngestSchemaCache {
    pub fn new() -> Self {
        Self {
            current: RwLock::new((0, Arc::new(RegisteredSchema::new()))),
        }
    }

    /// What is registered as of `epoch`. A batch keeps the returned set for
    /// its whole run, so what it marks after a later drop is discarded too.
    fn at_epoch(&self, epoch: u64) -> Arc<RegisteredSchema> {
        {
            let current = self.current.read();
            if current.0 == epoch {
                return Arc::clone(&current.1);
            }
        }
        let mut current = self.current.write();
        if current.0 < epoch {
            *current = (epoch, Arc::new(RegisteredSchema::new()));
        }
        if current.0 == epoch {
            Arc::clone(&current.1)
        } else {
            // Read before a newer drop: share nothing with later batches.
            Arc::new(RegisteredSchema::new())
        }
    }
}

impl RegisteredSchema {
    fn new() -> Self {
        Self {
            schema: RwLock::new(HashMap::with_capacity_and_hasher(256, FastHash::default())),
            tags: RwLock::new(HashSet::with_capacity_and_hasher(4096, FastHash::default())),
            series: RwLock::new(HashSet::with_capacity_and_hasher(8192, FastHash::default())),
        }
    }

    fn hash_key(db: &str, rp: &str, meas: &str) -> u64 {
        let mut h = fast_hasher();
        db.hash(&mut h);
        rp.hash(&mut h);
        meas.hash(&mut h);
        h.finish()
    }

    fn hash_schema(field_types: &HashMap<String, u8>, tag_keys: &BTreeSet<String>) -> u64 {
        let mut h = fast_hasher();
        let mut fields: Vec<(&String, &u8)> = field_types.iter().collect();
        fields.sort_by_key(|(k, _)| *k);
        for (k, v) in &fields {
            k.hash(&mut h);
            v.hash(&mut h);
        }
        for k in tag_keys {
            k.hash(&mut h);
        }
        h.finish()
    }

    pub fn hash_tag(db: &str, rp: &str, meas: &str, tag_key: &str, tag_value: &str) -> u64 {
        let mut h = fast_hasher();
        db.hash(&mut h);
        rp.hash(&mut h);
        meas.hash(&mut h);
        tag_key.hash(&mut h);
        tag_value.hash(&mut h);
        h.finish()
    }

    fn is_schema_known(
        &self,
        db: &str,
        rp: &str,
        meas: &str,
        field_types: &HashMap<String, u8>,
        tag_keys: &BTreeSet<String>,
    ) -> bool {
        let key = Self::hash_key(db, rp, meas);
        let schema_hash = Self::hash_schema(field_types, tag_keys);
        let cache = self.schema.read();
        cache.get(&key) == Some(&schema_hash)
    }

    fn mark_schema(
        &self,
        db: &str,
        rp: &str,
        meas: &str,
        field_types: &HashMap<String, u8>,
        tag_keys: &BTreeSet<String>,
    ) {
        let key = Self::hash_key(db, rp, meas);
        let schema_hash = Self::hash_schema(field_types, tag_keys);
        let mut cache = self.schema.write();
        cache.insert(key, schema_hash);
    }

    fn is_tag_known(&self, db: &str, rp: &str, meas: &str, tag_key: &str, tag_value: &str) -> bool {
        let h = Self::hash_tag(db, rp, meas, tag_key, tag_value);
        self.is_tag_known_by_hash(h)
    }

    /// Whether every tag value of every point is already persisted, under one
    /// read lock rather than one per tag.
    fn all_tags_known(&self, db: &str, rp: &str, points: &[&Point]) -> bool {
        let cache = self.tags.read();
        points.iter().all(|p| {
            p.tags
                .iter()
                .all(|(k, v)| cache.contains(&Self::hash_tag(db, rp, &p.measurement, k, v)))
        })
    }

    fn is_tag_known_by_hash(&self, h: u64) -> bool {
        let cache = self.tags.read();
        cache.contains(&h)
    }

    fn mark_tags(&self, entries: &[(u64,)]) {
        let mut cache = self.tags.write();
        if cache.len() > MAX_CACHED_TAG_HASHES {
            cache.clear();
            cache.shrink_to(4096);
        }
        for (h,) in entries {
            cache.insert(*h);
        }
    }

    fn hash_series(db: &str, rp: &str, meas: &str, sid: u64) -> u64 {
        let mut h = fast_hasher();
        db.hash(&mut h);
        rp.hash(&mut h);
        meas.hash(&mut h);
        sid.hash(&mut h);
        h.finish()
    }

    /// Split `points` into per-measurement subsets containing only series this
    /// cache has never seen registered, plus the points of those series. Empty
    /// map ⇒ every series is already known and `register_series_batch` can be
    /// skipped entirely.
    fn unknown_series_by_measurement<'p>(
        &self,
        db: &str,
        rp: &str,
        points: &'p [Point],
    ) -> (SeriesByMeasurement, Vec<&'p Point>) {
        let mut out: HashMap<String, BTreeMap<u64, BTreeMap<String, String>>> = HashMap::new();
        let mut fresh = Vec::new();
        let series = self.series.read();
        for p in points {
            let sid = crate::domain::series::series_id_for_point(p);
            let h = Self::hash_series(db, rp, &p.measurement, sid);
            if series.contains(&h) {
                continue;
            }
            fresh.push(p);
            out.entry(p.measurement.clone())
                .or_default()
                .entry(sid)
                .or_insert_with(|| p.tags.clone());
        }
        (out, fresh)
    }

    /// Mark these points' series as registered. Called only once their tag
    /// values are persisted too, which is what lets later batches skip the
    /// tag check for every point of a known series.
    fn mark_series_seen(&self, db: &str, rp: &str, points: &[&Point]) {
        if points.is_empty() {
            return;
        }
        let mut cache = self.series.write();
        if cache.len() > MAX_CACHED_TAG_HASHES {
            cache.clear();
            cache.shrink_to(8192);
        }
        for p in points {
            let sid = crate::domain::series::series_id_for_point(p);
            cache.insert(Self::hash_series(db, rp, &p.measurement, sid));
        }
    }
}

/// Merge field types from durable metadata with those seen in the current batch.
async fn merged_field_types(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    measurement: &str,
    batch_field_types: &HashMap<String, u8>,
) -> Result<HashMap<String, u8>, HyperbytedbError> {
    let mut field_types = batch_field_types.clone();
    if let Some(existing) = metadata.get_measurement(db, rp, measurement).await? {
        field_types = merge_field_type_map(&existing.field_types, &field_types);
    }
    Ok(field_types)
}

/// Merge tag keys from durable metadata with those seen in the current batch.
async fn merged_tag_keys(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    measurement: &str,
    batch_tag_keys: &BTreeSet<String>,
) -> Result<BTreeSet<String>, HyperbytedbError> {
    let mut tag_keys = batch_tag_keys.clone();
    if let Some(existing) = metadata.get_measurement(db, rp, measurement).await? {
        for k in &existing.tag_keys {
            tag_keys.insert(k.clone());
        }
    }
    Ok(tag_keys)
}

/// Load series rows from a chDB `_series` table and persist them to RocksDB for
/// `SHOW SERIES` / `SHOW TAG VALUES` (used after MV destination dimension backfill).
pub async fn register_series_from_series_table(
    metadata: &Arc<dyn MetadataPort>,
    query_port: &Arc<dyn QueryPort>,
    db: &str,
    rp: &str,
    measurement: &str,
    dest_meta: &MeasurementMeta,
    series_table_quoted: &str,
) -> Result<(), HyperbytedbError> {
    let mapping = ColumnMapping::from_measurement_meta(dest_meta);
    let tag_keys: Vec<String> = dest_meta.tag_keys.clone();

    let select_cols: Vec<String> = if tag_keys.is_empty() {
        vec!["series_id".to_string()]
    } else {
        let mut cols = vec!["series_id".to_string()];
        for key in &tag_keys {
            cols.push(quote_backticks(&mapping.tag_column_name(key)));
        }
        cols
    };

    let sql = format!(
        "SELECT {} FROM {series_table_quoted} FINAL FORMAT TabSeparated",
        select_cols.join(", ")
    );
    let raw = query_port.execute_sql(&sql).await?;
    if raw.trim().is_empty() {
        return Ok(());
    }

    let mut entries: Vec<(u64, BTreeMap<String, String>)> = Vec::new();
    let mut tag_pairs: Vec<(String, String)> = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        let sid: u64 = parts[0].parse().map_err(|e| {
            HyperbytedbError::Internal(
                format!("invalid series_id in {series_table_quoted}: {e}").into(),
            )
        })?;
        let mut tags = BTreeMap::new();
        for (i, key) in tag_keys.iter().enumerate() {
            let val = parts.get(i + 1).map(|s| s.to_string()).unwrap_or_default();
            tags.insert(key.clone(), val.clone());
            if !val.is_empty() {
                tag_pairs.push((key.clone(), val));
            }
        }
        entries.push((sid, tags));
    }
    if entries.is_empty() {
        return Ok(());
    }

    metadata
        .register_series_batch(db, rp, measurement, &entries)
        .await?;
    metadata
        .backfill_tag_keys(db, rp, measurement, tag_pairs)
        .await
}

/// Fast-path metadata preparation for columnar batches.
///
/// Works directly from the wire format without expanding to `Vec<Point>`,
/// avoiding O(n) clones entirely.  The schema has a single measurement,
/// single float field, and shared tags.
#[cfg(feature = "columnar-ingest")]
pub async fn prepare_columnar_metadata(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    batch: &crate::application::columnar_msgpack::ColumnarMsgpackBatch,
    limits: &IngestCardinalityLimits,
    schema_cache: Option<&IngestSchemaCache>,
) -> Result<(), HyperbytedbError> {
    let schema_cache = schema_cache.map(|c| c.at_epoch(metadata.registration_epoch()));
    let schema_cache = schema_cache.as_deref();
    let mut field_types: HashMap<String, u8> = HashMap::with_capacity(1);
    field_types.insert(batch.field.clone(), 0); // Float64

    let tag_keys: BTreeSet<String> = batch.tags.keys().cloned().collect();

    if let Some(sc) = schema_cache
        && sc.is_schema_known(db, rp, &batch.measurement, &field_types, &tag_keys)
    {
        let all_tags_known = batch
            .tags
            .iter()
            .all(|(k, v)| sc.is_tag_known(db, rp, &batch.measurement, k, v));
        if all_tags_known {
            metrics::counter!("hyperbytedb_ingest_schema_cache_hits_total").increment(1);
            return Ok(());
        }

        let novel_hashes: Vec<(u64,)> = batch
            .tags
            .iter()
            .filter_map(|(k, v)| {
                let h = RegisteredSchema::hash_tag(db, rp, &batch.measurement, k, v);
                if !sc.is_tag_known_by_hash(h) {
                    Some((h,))
                } else {
                    None
                }
            })
            .collect();

        if !novel_hashes.is_empty() {
            let tag_batch: Vec<(String, String)> = batch
                .tags
                .iter()
                .filter(|(k, v)| {
                    let h = RegisteredSchema::hash_tag(db, rp, &batch.measurement, k, v);
                    novel_hashes.iter().any(|(nh,)| *nh == h)
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if !tag_batch.is_empty() {
                metadata
                    .register_metadata_batch(db, rp, &[], &[(batch.measurement.clone(), tag_batch)])
                    .await?;
                sc.mark_tags(&novel_hashes);
            }
        }
        metrics::counter!("hyperbytedb_ingest_schema_cache_hits_total").increment(1);
        return Ok(());
    }

    // Slow path: schema unknown
    let limits = limits.current();
    if limits.max_measurements_per_database > 0 {
        let existing = metadata.list_measurements(db).await?;
        let is_new = !existing.contains(&batch.measurement);
        if is_new && existing.len() + 1 > limits.max_measurements_per_database {
            return Err(HyperbytedbError::CardinalityExceeded {
                measurement: db.to_string(),
                tag_key: "(measurements)".to_string(),
                current: existing.len() + 1,
                limit: limits.max_measurements_per_database,
            });
        }
    }

    if limits.max_tag_values_per_measurement > 0 {
        for (tag_key, tag_value) in &batch.tags {
            let count = metadata
                .count_tag_values(db, rp, tag_key, Some(&batch.measurement))
                .await?;
            let total = if metadata
                .tag_value_is_known(db, rp, &batch.measurement, tag_key, tag_value)
                .await?
            {
                count
            } else {
                count.saturating_add(1)
            };
            if total > limits.max_tag_values_per_measurement {
                return Err(HyperbytedbError::CardinalityExceeded {
                    measurement: batch.measurement.clone(),
                    tag_key: tag_key.clone(),
                    current: total,
                    limit: limits.max_tag_values_per_measurement,
                });
            }
        }
    }

    let field_tuples: Vec<(String, u8)> =
        field_types.iter().map(|(k, v)| (k.clone(), *v)).collect();
    metadata
        .check_field_types(db, rp, &batch.measurement, &field_tuples)
        .await?;

    let metas = vec![MeasurementMeta {
        name: batch.measurement.clone(),
        field_types: field_types.clone(),
        tag_keys: merged_tag_keys(metadata, db, rp, &batch.measurement, &tag_keys)
            .await?
            .into_iter()
            .collect(),
        ..Default::default()
    }];

    let tag_batch: Vec<(String, String)> = batch
        .tags
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let tags = if tag_batch.is_empty() {
        vec![]
    } else {
        vec![(batch.measurement.clone(), tag_batch)]
    };

    metadata
        .register_metadata_batch(db, rp, &metas, &tags)
        .await?;

    if let Some(sc) = schema_cache {
        let merged = merged_tag_keys(metadata, db, rp, &batch.measurement, &tag_keys).await?;
        sc.mark_schema(db, rp, &batch.measurement, &field_types, &merged);
        let novel_hashes: Vec<(u64,)> = batch
            .tags
            .iter()
            .map(|(k, v)| (RegisteredSchema::hash_tag(db, rp, &batch.measurement, k, v),))
            .collect();
        sc.mark_tags(&novel_hashes);
    }

    Ok(())
}

async fn register_series_from_points(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
) -> Result<(), HyperbytedbError> {
    let mut by_meas: HashMap<String, BTreeMap<u64, BTreeMap<String, String>>> = HashMap::new();
    for p in points {
        let sid = series_id_for_point(p);
        by_meas
            .entry(p.measurement.clone())
            .or_default()
            .entry(sid)
            .or_insert_with(|| p.tags.clone());
    }
    register_series_entries(metadata, db, rp, by_meas).await
}

async fn register_series_entries(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    by_meas: HashMap<String, BTreeMap<u64, BTreeMap<String, String>>>,
) -> Result<(), HyperbytedbError> {
    for (meas, series) in by_meas {
        let entries: Vec<(u64, BTreeMap<String, String>)> = series.into_iter().collect();
        metadata
            .register_series_batch(db, rp, &meas, &entries)
            .await?;
    }
    Ok(())
}

/// Register measurements, validate field types, enforce cardinality, persist tag values (batched).
/// The points whose fields fit the measurement's stored types, and the error
/// for the rest. A point with a field of a type that cannot be widened to the
/// stored one (a string into a float), or to the type an earlier point of the
/// batch gave it, is dropped whole, as InfluxDB drops it; integers still widen
/// into floats and into unsigned. `None` when nothing was dropped.
///
/// Callers write what is kept and then return the error: the client is told
/// `partial write: field type conflict: ... dropped=N` (400), as by InfluxDB.
/// Same measurement, field keys and field types, and tag keys: one point
/// can stand for the other in schema and type checks.
fn same_shape(a: &Point, b: &Point) -> bool {
    a.measurement == b.measurement
        && a.fields.len() == b.fields.len()
        && a.tags.len() == b.tags.len()
        && a.fields.iter().zip(&b.fields).all(|((ka, va), (kb, vb))| {
            ka == kb && va.type_discriminant() == vb.type_discriminant()
        })
        && a.tags.keys().zip(b.tags.keys()).all(|(x, y)| x == y)
}

pub async fn split_field_type_conflicts(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: Vec<Point>,
) -> Result<(Vec<Point>, Option<HyperbytedbError>), HyperbytedbError> {
    // Per measurement: the type each field has so far, stored or batch.
    let mut types: HashMap<String, HashMap<String, u8>> = HashMap::new();
    let mut kept = Vec::with_capacity(points.len());
    let mut dropped = 0usize;
    let mut first: Option<HyperbytedbError> = None;
    for point in points {
        // A point shaped like the last one kept passes and changes nothing.
        if kept.last().is_some_and(|q| same_shape(q, &point)) {
            kept.push(point);
            continue;
        }
        if !types.contains_key(&point.measurement) {
            let stored = metadata
                .get_measurement(db, rp, &point.measurement)
                .await?
                .map(|m| m.field_types)
                .unwrap_or_default();
            types.insert(point.measurement.clone(), stored);
        }
        let Some(known) = types.get_mut(&point.measurement) else {
            continue;
        };
        let conflict = point.fields.iter().find_map(|(k, v)| {
            let disc = v.type_discriminant();
            let have = *known.get(k)?;
            crate::domain::field_type::widen_field_disc(have, disc)
                .is_none()
                .then(|| HyperbytedbError::FieldTypeConflict {
                    field: k.clone(),
                    measurement: point.measurement.clone(),
                    got: FieldValue::type_name_from_discriminant(disc).to_string(),
                    expected: FieldValue::type_name_from_discriminant(have).to_string(),
                })
        });
        if let Some(e) = conflict {
            dropped += 1;
            first.get_or_insert(e);
            continue;
        }
        // Update in place: cloning every field key of every point (to
        // re-insert it) cost ~4x this loop on a Telegraf-shaped batch.
        for (k, v) in &point.fields {
            let disc = v.type_discriminant();
            match known.get_mut(k) {
                Some(have) => {
                    if let Some(w) = crate::domain::field_type::widen_field_disc(*have, disc) {
                        *have = w;
                    }
                }
                None => {
                    known.insert(k.clone(), disc);
                }
            }
        }
        kept.push(point);
    }
    if dropped > 0 {
        metrics::counter!("hyperbytedb_ingest_field_type_conflict_points_total")
            .increment(dropped as u64);
    }
    let partial = first.map(|e| HyperbytedbError::PartialWrite {
        reason: e.to_string(),
        dropped,
    });
    Ok((kept, partial))
}

/// The names and field types one batch writes, per measurement: field
/// types (widened across the batch) and tag keys. Built once per request
/// and shared by the name guard and [`prepare_batch_metadata_with_schema`].
#[derive(Debug, Default)]
pub struct BatchSchema {
    pub measurements: MeasurementSchemas,
}

/// Per measurement, its field types and tag keys.
type MeasurementSchemas = HashMap<String, (HashMap<String, u8>, BTreeSet<String>)>;

impl BatchSchema {
    /// # Errors
    /// `FieldTypeConflict` for a field given two types the batch cannot
    /// hold together.
    pub fn from_points(points: &[Point]) -> Result<Self, HyperbytedbError> {
        let mut measurements: HashMap<String, (HashMap<String, u8>, BTreeSet<String>)> =
            HashMap::new();
        let mut last: Option<&Point> = None;
        for point in points {
            // A point shaped like the one before adds nothing: TSBS and
            // Telegraf batches are runs of such points.
            if last.is_some_and(|q| same_shape(q, point)) {
                continue;
            }
            last = Some(point);
            // Clone a name only the first time it is seen: this loop runs per
            // point, and cloning the measurement and every tag key on every
            // point was most of prepare_batch_metadata's own time.
            if !measurements.contains_key(&point.measurement) {
                measurements.insert(point.measurement.clone(), (HashMap::new(), BTreeSet::new()));
            }
            let Some(entry) = measurements.get_mut(&point.measurement) else {
                continue;
            };
            for (k, v) in &point.fields {
                let disc = v.type_discriminant();
                match entry.0.get_mut(k) {
                    Some(existing) => {
                        // Two types the batch cannot hold together: refused, as a
                        // conflict with the stored type is. Keeping the first
                        // type stored the other values as null.
                        let Some(w) = crate::domain::field_type::widen_field_disc(*existing, disc)
                        else {
                            return Err(HyperbytedbError::FieldTypeConflict {
                                field: k.clone(),
                                measurement: point.measurement.clone(),
                                got: FieldValue::type_name_from_discriminant(disc).to_string(),
                                expected: FieldValue::type_name_from_discriminant(*existing)
                                    .to_string(),
                            });
                        };
                        *existing = w;
                    }
                    None => {
                        entry.0.insert(k.clone(), disc);
                    }
                }
            }
            for k in point.tags.keys() {
                if !entry.1.contains(k) {
                    entry.1.insert(k.clone());
                }
            }
        }
        Ok(Self { measurements })
    }
}

pub async fn prepare_batch_metadata(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
    limits: &IngestCardinalityLimits,
    schema_cache: Option<&IngestSchemaCache>,
) -> Result<(), HyperbytedbError> {
    prepare_batch_metadata_inner(metadata, db, rp, points, None, limits, schema_cache).await
}

/// [`prepare_batch_metadata`] with the batch's schema already built (the
/// client write paths build it once for the name guard too).
pub async fn prepare_batch_metadata_with_schema(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
    schema: &BatchSchema,
    limits: &IngestCardinalityLimits,
    schema_cache: Option<&IngestSchemaCache>,
) -> Result<(), HyperbytedbError> {
    prepare_batch_metadata_inner(metadata, db, rp, points, Some(schema), limits, schema_cache).await
}

/// A batch whose measurements are all known, with their fields and tags:
/// field types are unchanged, so only tag values not seen before are stored.
async fn register_known_schema_batch(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    measurements: &MeasurementSchemas,
    fresh: &[&Point],
    sc: &RegisteredSchema,
) -> Result<(), HyperbytedbError> {
    // Schema is known → field types are unchanged, check_field_types is redundant.
    let all_tags_known = sc.all_tags_known(db, rp, fresh);
    if all_tags_known {
        // Full cache hit: zero I/O.
        sc.mark_series_seen(db, rp, fresh);
        metrics::counter!("hyperbytedb_ingest_schema_cache_hits_total").increment(1);
        return Ok(());
    }

    // Schema hit but novel tag values — persist before updating the cache.
    // Tag values are only needed for SHOW TAG VALUES queries, not write
    // correctness, but import-style bulk loads query metadata immediately
    // after the write returns.
    let novel_hashes: Vec<(u64,)> = fresh
        .iter()
        .flat_map(|p| {
            p.tags.iter().filter_map(move |(k, v)| {
                let h = RegisteredSchema::hash_tag(db, rp, &p.measurement, k, v);
                if !sc.is_tag_known_by_hash(h) {
                    Some((h,))
                } else {
                    None
                }
            })
        })
        .collect();

    // Collect only truly novel tag values for persistence
    let novel_set: HashSet<u64> = novel_hashes.iter().map(|(h,)| *h).collect();
    let mut tag_batch_for_bg: Vec<(String, Vec<(String, String)>)> = Vec::new();
    for meas_name in measurements.keys() {
        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut batch: Vec<(String, String)> = Vec::new();
        for point in fresh.iter().filter(|pt| pt.measurement == *meas_name) {
            for (k, v) in &point.tags {
                let h = RegisteredSchema::hash_tag(db, rp, &point.measurement, k, v);
                if novel_set.contains(&h) && seen.insert((k.clone(), v.clone())) {
                    batch.push((k.clone(), v.clone()));
                }
            }
        }
        if !batch.is_empty() {
            tag_batch_for_bg.push((meas_name.clone(), batch));
        }
    }
    if !tag_batch_for_bg.is_empty() {
        metadata
            .register_metadata_batch(db, rp, &[], &tag_batch_for_bg)
            .await?;
        sc.mark_tags(&novel_hashes);
    }
    sc.mark_series_seen(db, rp, fresh);
    metrics::counter!("hyperbytedb_ingest_schema_cache_hits_total").increment(1);
    Ok(())
}

/// Refuse a batch that would pass a cardinality limit or give a field another
/// type than the stored one.
async fn check_new_schema(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
    measurements: &MeasurementSchemas,
    limits: &IngestCardinalityLimits,
) -> Result<(), HyperbytedbError> {
    let limits = limits.current();

    if limits.max_measurements_per_database > 0 {
        let existing = metadata.list_measurements(db).await?;
        let new_count = measurements
            .keys()
            .filter(|m| !existing.contains(m))
            .count();
        if existing.len() + new_count > limits.max_measurements_per_database {
            return Err(HyperbytedbError::CardinalityExceeded {
                measurement: db.to_string(),
                tag_key: "(measurements)".to_string(),
                current: existing.len() + new_count,
                limit: limits.max_measurements_per_database,
            });
        }
    }

    for (meas_name, (field_types, tag_keys)) in measurements {
        if limits.max_tag_values_per_measurement > 0 {
            for tag_key in tag_keys.iter() {
                let count = metadata
                    .count_tag_values(db, rp, tag_key, Some(meas_name))
                    .await?;
                let new_values: std::collections::BTreeSet<&String> = points
                    .iter()
                    .filter(|p| p.measurement == *meas_name)
                    .filter_map(|p| p.tags.get(tag_key))
                    .collect();
                let mut novel: HashSet<&String> = HashSet::new();
                for v in &new_values {
                    if !metadata
                        .tag_value_is_known(db, rp, meas_name, tag_key, v)
                        .await?
                    {
                        novel.insert(v);
                    }
                }
                let total = count + novel.len();
                if total > limits.max_tag_values_per_measurement {
                    return Err(HyperbytedbError::CardinalityExceeded {
                        measurement: meas_name.clone(),
                        tag_key: tag_key.clone(),
                        current: total,
                        limit: limits.max_tag_values_per_measurement,
                    });
                }
            }
        }

        // The batch's own types, not merged with the stored ones: the merge
        // keeps the stored type on a conflict, so it always passed.
        let field_tuples: Vec<(String, u8)> =
            field_types.iter().map(|(k, v)| (k.clone(), *v)).collect();
        metadata
            .check_field_types(db, rp, meas_name, &field_tuples)
            .await?;
    }
    Ok(())
}

/// Store the batch's measurements, merged with what is stored for them, and
/// all its tag values.
async fn register_new_schema(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
    measurements: &MeasurementSchemas,
) -> Result<(), HyperbytedbError> {
    let mut all_metas: Vec<MeasurementMeta> = Vec::with_capacity(measurements.len());
    let mut all_tags: Vec<(String, Vec<(String, String)>)> = Vec::with_capacity(measurements.len());

    for (meas_name, (field_types, _tag_keys)) in measurements {
        let merged_fields = merged_field_types(metadata, db, rp, meas_name, field_types).await?;
        let merged =
            merged_tag_keys(metadata, db, rp, meas_name, &measurements[meas_name].1).await?;
        all_metas.push(MeasurementMeta {
            name: meas_name.clone(),
            field_types: merged_fields,
            tag_keys: merged.into_iter().collect(),
            ..Default::default()
        });

        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut tag_batch: Vec<(String, String)> = Vec::new();
        for point in points.iter().filter(|p| p.measurement == *meas_name) {
            for (k, v) in &point.tags {
                if seen.insert((k.clone(), v.clone())) {
                    tag_batch.push((k.clone(), v.clone()));
                }
            }
        }
        if !tag_batch.is_empty() {
            all_tags.push((meas_name.clone(), tag_batch));
        }
    }

    metadata
        .register_metadata_batch(db, rp, &all_metas, &all_tags)
        .await?;
    Ok(())
}

async fn prepare_batch_metadata_inner(
    metadata: &Arc<dyn MetadataPort>,
    db: &str,
    rp: &str,
    points: &[Point],
    schema: Option<&BatchSchema>,
    limits: &IngestCardinalityLimits,
    schema_cache: Option<&IngestSchemaCache>,
) -> Result<(), HyperbytedbError> {
    let schema_cache = schema_cache.map(|c| c.at_epoch(metadata.registration_epoch()));
    let schema_cache = schema_cache.as_deref();
    // Series registration short-circuit: steady-state batches whose series are
    // all already known skip the RocksDB registration round-trip entirely.
    // Unknown subsets register per measurement; registration is an idempotent
    // upsert, so a racing batch duplicating one new series is harmless.
    //
    // `fresh` is the points of series not seen before. A seen series had all
    // its tag values persisted when it was first written (series are marked
    // seen only after that), so only fresh points can carry an unseen tag
    // value. Checking every tag of every point instead was ~5% of a node's
    // CPU on n3, nearly all of it on series that were long known.
    let mut fresh: Vec<&Point> = Vec::new();
    match schema_cache {
        Some(sc) => {
            let (unknown, new_points) = sc.unknown_series_by_measurement(db, rp, points);
            if !unknown.is_empty() {
                register_series_entries(metadata, db, rp, unknown).await?;
            }
            fresh = new_points;
        }
        None => register_series_from_points(metadata, db, rp, points).await?,
    }

    let built;
    let schema = match schema {
        Some(schema) => schema,
        None => {
            built = BatchSchema::from_points(points)?;
            &built
        }
    };
    let measurements = &schema.measurements;

    if let Some(sc) = schema_cache {
        let all_schemas_known = measurements
            .iter()
            .all(|(name, (fields, tags))| sc.is_schema_known(db, rp, name, fields, tags));

        if all_schemas_known {
            return register_known_schema_batch(metadata, db, rp, measurements, &fresh, sc).await;
        }
    }

    // Slow path: schema is unknown (first write for a measurement, or schema changed).
    // Full validation + registration.
    check_new_schema(metadata, db, rp, points, measurements, limits).await?;
    register_new_schema(metadata, db, rp, points, measurements).await?;

    if let Some(sc) = schema_cache {
        for (name, (fields, tags)) in measurements {
            let merged_fields = merged_field_types(metadata, db, rp, name, fields).await?;
            let merged = merged_tag_keys(metadata, db, rp, name, tags).await?;
            sc.mark_schema(db, rp, name, &merged_fields, &merged);
        }
        let novel_hashes: Vec<(u64,)> = points
            .iter()
            .flat_map(|p| {
                p.tags
                    .iter()
                    .map(move |(k, v)| (RegisteredSchema::hash_tag(db, rp, &p.measurement, k, v),))
            })
            .collect();
        sc.mark_tags(&novel_hashes);
        sc.mark_series_seen(db, rp, &fresh);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::metadata::rocksdb_meta::RocksDbMetadata;
    use crate::domain::measurement::MeasurementMeta;
    use crate::domain::point::{FieldValue, Point};
    use std::collections::{BTreeMap, HashMap};

    fn point(meas: &str, fields: &[(&str, FieldValue)], ts: i64) -> Point {
        Point {
            measurement: meas.to_string(),
            tags: BTreeMap::from([("host".to_string(), "h".to_string())]),
            fields: fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            timestamp: ts,
            series_id_cache: Default::default(),
        }
    }

    #[test]
    fn parse_write_body_refuses_bodies_over_the_limit() {
        use crate::ports::ingestion::WritePayloadFormat;
        // Line protocol is limited inside its parser; msgpack is counted
        // after parsing. Both refuse a body over the limit.
        let lp = b"cpu v=1 1\ncpu v=2 2";
        assert_eq!(
            parse_write_body(lp, None, WritePayloadFormat::LineProtocol, 2)
                .unwrap()
                .len(),
            2
        );
        assert!(matches!(
            parse_write_body(lp, None, WritePayloadFormat::LineProtocol, 1),
            Err(HyperbytedbError::RequestPointLimitExceeded { .. })
        ));
        let mp = rmp_serde::to_vec_named(&vec![
            point("cpu", &[("v", FieldValue::Float(1.0))], 1),
            point("cpu", &[("v", FieldValue::Float(2.0))], 2),
        ])
        .unwrap();
        assert!(matches!(
            parse_write_body(&mp, None, WritePayloadFormat::Msgpack, 1),
            Err(HyperbytedbError::RequestPointLimitExceeded { .. })
        ));
        #[cfg(feature = "columnar-ingest")]
        assert!(matches!(
            parse_write_body(b"", None, WritePayloadFormat::ColumnarMsgpack, 1),
            Err(HyperbytedbError::Internal(_))
        ));
    }

    #[test]
    fn batch_schema_matches_prepare_batch_metadata() {
        let mut p = point("m", &[("f", FieldValue::Integer(1))], 1);
        p.tags.insert("dc".into(), "x".into());
        let points = vec![
            p,
            point("m", &[("f", FieldValue::Float(2.0))], 2),
            point("n", &[("g", FieldValue::Boolean(true))], 3),
        ];
        let schema = BatchSchema::from_points(&points).unwrap();
        let (m_fields, m_tags) = &schema.measurements["m"];
        assert_eq!(m_fields["f"], FieldValue::Float(0.0).type_discriminant());
        assert_eq!(
            m_tags.iter().cloned().collect::<Vec<_>>(),
            vec!["dc".to_string(), "host".to_string()]
        );
        let (n_fields, _) = &schema.measurements["n"];
        assert_eq!(n_fields["g"], FieldValue::Boolean(true).type_discriminant());
        // Two types the batch cannot hold together are refused, as before.
        let clash = vec![
            point("m", &[("f", FieldValue::Float(1.0))], 1),
            point("m", &[("f", FieldValue::String("x".into()))], 2),
        ];
        assert!(matches!(
            BatchSchema::from_points(&clash),
            Err(HyperbytedbError::FieldTypeConflict { .. })
        ));
    }

    /// Runs of same-shaped points are checked once, but a point that differs
    /// in a field's type, a field or a tag key still counts.
    #[test]
    fn same_shaped_runs_still_see_every_difference() {
        let int = |t| point("m", &[("f", FieldValue::Integer(1))], t);
        let mut tagged = int(4);
        tagged.tags.insert("dc".into(), "x".into());
        let points = vec![
            int(1),
            int(2),
            point("m", &[("f", FieldValue::Float(2.0))], 3),
            tagged,
            point(
                "m",
                &[
                    ("f", FieldValue::Integer(1)),
                    ("g", FieldValue::Boolean(true)),
                ],
                5,
            ),
        ];
        let schema = BatchSchema::from_points(&points).unwrap();
        let (fields, tags) = &schema.measurements["m"];
        assert_eq!(fields["f"], FieldValue::Float(0.0).type_discriminant());
        assert!(fields.contains_key("g"));
        assert!(tags.contains("dc"));
        let clash = vec![
            int(1),
            int(2),
            point("m", &[("f", FieldValue::String("x".into()))], 3),
        ];
        assert!(matches!(
            BatchSchema::from_points(&clash),
            Err(HyperbytedbError::FieldTypeConflict { .. })
        ));
    }

    /// A field that widens (integer, then float) and then conflicts (a
    /// string) within one batch: the widening point is kept and the
    /// conflicting one dropped, before any type was stored.
    #[tokio::test]
    async fn field_widens_then_conflicts_within_one_batch() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> = Arc::new(RocksDbMetadata::open(dir.path()).unwrap());
        meta.create_database("db").await.unwrap();
        let points = vec![
            point("m", &[("f", FieldValue::Integer(1))], 1),
            point("m", &[("f", FieldValue::Float(2.0))], 2),
            point("m", &[("f", FieldValue::String("x".into()))], 3),
            // Unsigned widens from integer but not from float: dropped only
            // if the widening to float above was kept.
            point("m", &[("f", FieldValue::UInteger(4))], 4),
        ];
        let (kept, partial) = split_field_type_conflicts(&meta, "db", "autogen", points)
            .await
            .unwrap();
        assert_eq!(
            kept.iter().map(|p| p.timestamp).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(matches!(
            partial,
            Some(HyperbytedbError::PartialWrite { dropped: 2, .. })
        ));
    }

    /// A recreated database is registered again, though the same cache saw
    /// its first life: DROP DATABASE takes the tables to drop from these.
    #[tokio::test]
    async fn a_dropped_database_is_registered_again() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> = Arc::new(RocksDbMetadata::open(dir.path()).unwrap());
        let cache = IngestSchemaCache::new();
        let limits = IngestCardinalityLimits::unlimited();
        let points = [point("m", &[("v", FieldValue::Integer(1))], 1)];
        for life in 0..2 {
            meta.create_database("db").await.unwrap();
            prepare_batch_metadata(&meta, "db", "autogen", &points, &limits, Some(&cache))
                .await
                .unwrap();
            assert_eq!(
                meta.list_measurements_for_rp("db", "autogen")
                    .await
                    .unwrap(),
                ["m"],
                "life {life}"
            );
            assert_eq!(
                meta.list_series("db", "autogen", "m").await.unwrap().len(),
                1,
                "life {life}"
            );
            meta.drop_database("db").await.unwrap();
        }
    }

    /// Conflicting points are split off; compatible types widen; within a
    /// batch the first type of a new field wins, as in InfluxDB.
    #[tokio::test]
    async fn field_type_conflicts_are_split_off() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> = Arc::new(RocksDbMetadata::open(dir.path()).unwrap());
        meta.create_database("db").await.unwrap();
        meta.register_measurement(
            "db",
            "autogen",
            &MeasurementMeta {
                name: "m".into(),
                field_types: HashMap::from([("v".to_string(), 0u8)]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let points = vec![
            point("m", &[("v", FieldValue::Integer(1))], 1), // widens into float
            point("m", &[("v", FieldValue::String("x".into()))], 2),
            point("m", &[("w", FieldValue::Boolean(true))], 3), // new field
            point("m", &[("w", FieldValue::Float(1.0))], 4),    // w is a bool now
            point(
                "m",
                &[
                    ("v", FieldValue::Float(2.0)),
                    ("w", FieldValue::Boolean(false)),
                ],
                5,
            ),
            point("n", &[("c", FieldValue::Integer(1))], 6),
            point("n", &[("c", FieldValue::UInteger(2))], 7), // widens into unsigned
        ];
        let (kept, err) = split_field_type_conflicts(&meta, "db", "autogen", points)
            .await
            .unwrap();
        let kept: Vec<i64> = kept.iter().map(|p| p.timestamp).collect();
        assert_eq!(kept, [1, 3, 5, 6, 7]);
        let Some(HyperbytedbError::PartialWrite { reason, dropped }) = err else {
            panic!("expected a partial write, got {err:?}");
        };
        assert_eq!(dropped, 2);
        assert!(
            reason.contains(
                r#"field "v" on measurement "m" is type string, already exists as type float"#
            ),
            "{reason}"
        );

        let ok = vec![point("m", &[("v", FieldValue::Float(3.0))], 8)];
        let (kept, err) = split_field_type_conflicts(&meta, "db", "autogen", ok)
            .await
            .unwrap();
        assert_eq!((kept.len(), err.is_none()), (1, true));
    }

    /// A SET changes the client-facing limits (every clone of them) and
    /// never the unlimited ones that copies of existing data use: before,
    /// `SET max_tag_values_per_measurement` refused region transfers and
    /// replicas of any measurement already over it.
    #[tokio::test]
    async fn a_set_limit_reaches_clients_not_copies() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> =
            Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        meta.create_database("db").await.unwrap();
        let host = |h: &str, ts: i64| {
            let mut p = point("cpu", &[("v", FieldValue::Float(1.0))], ts);
            p.tags.insert("host".into(), h.into());
            p
        };
        let client = IngestCardinalityLimits::new(0, 0);
        let held_by_a_service = client.clone();
        client.set_max_tag_values_per_measurement(1);
        assert_eq!(
            held_by_a_service.current().max_tag_values_per_measurement,
            1
        );

        let two_hosts = [host("a", 1), host("b", 2)];
        let copy = IngestCardinalityLimits::unlimited();
        prepare_batch_metadata(&meta, "db", "autogen", &two_hosts, &copy, None)
            .await
            .expect("a copy of existing data is never refused");
        let err = prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &[host("c", 3)],
            &held_by_a_service,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, HyperbytedbError::CardinalityExceeded { limit: 1, .. }),
            "{err:?}"
        );
    }

    /// Tag checks run only for points of series not seen before. A new tag
    /// value always means a new series id, so a new host under a schema that
    /// is already known must still have its tag value persisted, and a batch
    /// of known series must not re-check any tag.
    #[tokio::test]
    async fn only_new_series_have_their_tag_values_checked() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> =
            Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        meta.create_database("db").await.unwrap();
        let cache = IngestSchemaCache::new();
        let host = |h: &str, ts: i64| {
            let mut p = point("cpu", &[("v", FieldValue::Float(1.0))], ts);
            p.tags.insert("host".into(), h.into());
            p
        };
        let limits = IngestCardinalityLimits::default();

        // First write: schema unknown, slow path registers host=a.
        prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &[host("a", 1)],
            &limits,
            Some(&cache),
        )
        .await
        .unwrap();
        // Known schema, new series: host=b must still be persisted.
        prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &[host("a", 2), host("b", 3)],
            &limits,
            Some(&cache),
        )
        .await
        .unwrap();
        for h in ["a", "b"] {
            assert!(
                meta.tag_value_is_known("db", "autogen", "cpu", "host", h)
                    .await
                    .unwrap(),
                "host={h} must be persisted"
            );
        }
        let tag_hash = |h: &str| RegisteredSchema::hash_tag("db", "autogen", "cpu", "host", h);
        let registered = cache.at_epoch(meta.registration_epoch());
        assert!(registered.is_tag_known_by_hash(tag_hash("b")));

        // Known series only: no point is fresh, so no tag is looked at. Drop
        // the tag cache to prove it: a re-check would now see "unknown".
        registered.tags.write().clear();
        let again = [host("a", 4), host("b", 5)];
        let (unknown, fresh) = registered.unknown_series_by_measurement("db", "autogen", &again);
        assert!(unknown.is_empty() && fresh.is_empty());
        prepare_batch_metadata(&meta, "db", "autogen", &again, &limits, Some(&cache))
            .await
            .unwrap();
        assert!(
            !registered.is_tag_known_by_hash(tag_hash("a")),
            "known series must not trigger tag work"
        );
    }

    /// The batch tag check passes only when every tag value of every point is
    /// cached.
    #[test]
    fn all_tags_known_needs_every_tag_value() {
        let cache = RegisteredSchema::new();
        let known = point("cpu", &[("v", FieldValue::Float(1.0))], 1);
        cache.mark_tags(&[(RegisteredSchema::hash_tag("db", "rp", "cpu", "host", "h"),)]);
        assert!(cache.all_tags_known("db", "rp", &[&known]));

        let mut other = point("cpu", &[("v", FieldValue::Float(1.0))], 2);
        other.tags.insert("host".into(), "new".into());
        assert!(!cache.all_tags_known("db", "rp", &[&known, &other]));
        assert!(!cache.all_tags_known("other_db", "rp", &[&known]));
    }

    /// Simulates two cluster nodes that seeded `uptime` differently in local
    /// metadata; the same Telegraf unsigned line must succeed on both.
    #[tokio::test]
    async fn divergent_node_metadata_accepts_unsigned_uptime() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> =
            Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        meta.create_database("db").await.unwrap();
        meta.register_measurement(
            "db",
            "autogen",
            &MeasurementMeta {
                name: "system".to_string(),
                field_types: HashMap::from([("uptime".to_string(), 1)]),
                tag_keys: vec!["host".to_string()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let points = vec![point(
            "system",
            &[("uptime", FieldValue::UInteger(16697))],
            1_000_000_000,
        )];
        prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &points,
            &IngestCardinalityLimits::default(),
            None,
        )
        .await
        .expect("unsigned uptime must widen integer metadata");

        let stored = meta
            .get_measurement("db", "autogen", "system")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.field_types.get("uptime"), Some(&2));
    }

    /// Partial Telegraf lines must not shrink durable field_types on register.
    #[tokio::test]
    async fn partial_line_register_merges_field_types() {
        let dir = tempfile::tempdir().unwrap();
        let meta: Arc<dyn MetadataPort> =
            Arc::new(RocksDbMetadata::open(dir.path().join("meta")).unwrap());
        meta.create_database("db").await.unwrap();

        let full = vec![point(
            "system",
            &[
                ("load1", FieldValue::Float(0.5)),
                ("uptime", FieldValue::UInteger(99)),
            ],
            1_000_000_000,
        )];
        prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &full,
            &IngestCardinalityLimits::default(),
            None,
        )
        .await
        .unwrap();

        let partial = vec![point(
            "system",
            &[("uptime_format", FieldValue::String("3:25".into()))],
            2_000_000_000,
        )];
        prepare_batch_metadata(
            &meta,
            "db",
            "autogen",
            &partial,
            &IngestCardinalityLimits::default(),
            None,
        )
        .await
        .unwrap();

        let stored = meta
            .get_measurement("db", "autogen", "system")
            .await
            .unwrap()
            .unwrap();
        assert!(stored.field_types.contains_key("load1"));
        assert!(stored.field_types.contains_key("uptime"));
        assert!(stored.field_types.contains_key("uptime_format"));
    }
}
