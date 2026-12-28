use serde::{Deserialize, Serialize};

use crate::domain::columnar_batch::{ColumnarMsgpackBatch, columnar_batch_to_points};
use crate::domain::point::Point;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WalEntry {
    pub database: String,
    pub retention_policy: String,
    pub points: Vec<Point>,
    /// Node that originated this write. 0 means the local node.
    pub origin_node_id: u64,
    /// Row version the originating node gave this write: row `i` is stored
    /// with `ingest_seq = version + i`, on every replica. 0 means none (an
    /// entry or sender from before versions); the local WAL sequence is used.
    /// Kept out of the serde layout: see [`encode_entry_into`].
    #[serde(skip)]
    pub version: u64,
}

/// Marks a durable entry that carries a version. An unversioned entry is bare
/// bincode, which starts with the database name's length, never these bytes.
const VERSIONED_MAGIC: &[u8; 4] = b"HBW2";

/// Marks a durable entry whose rows are a columnar batch, not points.
const COLUMNAR_MAGIC: &[u8; 4] = b"HBWC";

/// Marks a compressed durable entry: the magic, then any other encoding
/// here, zstd-compressed ([`compress_entry`]).
const COMPRESSED_MAGIC: &[u8; 4] = b"HBZ1";

/// `encoded` (one of the encodings [`decode_entry`] reads) compressed for
/// the WAL. Points repeat their measurement, tag and field names on every
/// row, so a TSBS entry shrinks several times; the single WAL writer then
/// writes that much less (it was the ingest bottleneck).
pub fn compress_entry(encoded: &[u8]) -> std::io::Result<Vec<u8>> {
    // One shot, so the frame records the decoded size ([`decoded_len`]).
    let frame = zstd::bulk::compress(encoded, 1)?;
    let mut out = Vec::with_capacity(COMPRESSED_MAGIC.len() + frame.len());
    out.extend_from_slice(COMPRESSED_MAGIC);
    out.extend_from_slice(&frame);
    Ok(out)
}

/// Bytes `bytes` (a durable entry) take once decoded: its own length, or for
/// a compressed one the size its frame records. What a reader budgets by.
#[must_use]
pub fn decoded_len(bytes: &[u8]) -> usize {
    match bytes.strip_prefix(COMPRESSED_MAGIC) {
        Some(frame) => match zstd::zstd_safe::get_frame_content_size(frame) {
            Ok(Some(n)) => usize::try_from(n).unwrap_or(usize::MAX),
            _ => bytes.len(),
        },
        None => bytes.len(),
    }
}

/// Durable encoding of a columnar write: magic, version, then the entry's
/// names and origin and the batch as it arrived, which is a fraction of the
/// size and cost of its points. `batch` must carry nanosecond timestamps:
/// [`decode_entry`] expands it to the points it stands for, on whatever node
/// and at whatever time it is read. `entry.points` is not written.
pub fn encode_columnar_entry_into(
    out: &mut Vec<u8>,
    entry: &WalEntry,
    batch: &ColumnarMsgpackBatch,
) -> Result<(), bincode::Error> {
    out.extend_from_slice(COLUMNAR_MAGIC);
    out.extend_from_slice(&entry.version.to_le_bytes());
    bincode::serialize_into(
        out,
        &(
            &entry.database,
            &entry.retention_policy,
            entry.origin_node_id,
            batch,
        ),
    )
}

/// Durable encoding of a [`WalEntry`]: magic, version, then the bincode body.
pub fn encode_entry_into(out: &mut Vec<u8>, entry: &WalEntry) -> Result<(), bincode::Error> {
    if entry.version != 0 {
        out.extend_from_slice(VERSIONED_MAGIC);
        out.extend_from_slice(&entry.version.to_le_bytes());
    }
    bincode::serialize_into(out, entry)
}

/// Inverse of [`encode_entry_into`] and [`encode_columnar_entry_into`]; also
/// reads entries written before versions.
pub fn decode_entry(bytes: &[u8]) -> Result<WalEntry, bincode::Error> {
    if let Some(rest) = bytes.strip_prefix(COMPRESSED_MAGIC) {
        let raw = zstd::stream::decode_all(rest).map_err(bincode::ErrorKind::Io)?;
        if raw.starts_with(COMPRESSED_MAGIC) {
            return Err(bincode::ErrorKind::Custom("WAL entry compressed twice".into()).into());
        }
        return decode_entry(&raw);
    }
    if let Some(rest) = bytes.strip_prefix(VERSIONED_MAGIC)
        && let Some((version, body)) = rest.split_first_chunk::<8>()
    {
        let mut entry: WalEntry = bincode::deserialize(body)?;
        entry.version = u64::from_le_bytes(*version);
        return Ok(entry);
    }
    if let Some(rest) = bytes.strip_prefix(COLUMNAR_MAGIC)
        && let Some((version, body)) = rest.split_first_chunk::<8>()
    {
        let (database, retention_policy, origin_node_id, batch): (_, _, _, ColumnarMsgpackBatch) =
            bincode::deserialize(body)?;
        let points = columnar_batch_to_points(&batch, None)
            .map_err(|e| bincode::ErrorKind::Custom(e.to_string()))?;
        return Ok(WalEntry {
            database,
            retention_policy,
            points,
            origin_node_id,
            version: u64::from_le_bytes(*version),
        });
    }
    bincode::deserialize(bytes)
}

/// Hands out row versions: nanoseconds since the epoch, pushed forward so
/// that each reservation is above every earlier one and every version seen
/// from a peer. Replicas store the origin's version, so they all order two
/// writes of a point the same way.
#[derive(Debug, Default)]
pub struct VersionClock {
    last: std::sync::atomic::AtomicU64,
}

impl VersionClock {
    /// Reserve `rows` consecutive versions and return the first.
    pub fn reserve(&self, rows: u64) -> u64 {
        use std::sync::atomic::Ordering;
        let rows = rows.max(1);
        let now = chrono::Utc::now()
            .timestamp_nanos_opt()
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0);
        let mut last = self.last.load(Ordering::Relaxed);
        loop {
            let first = now.max(last.saturating_add(1));
            let end = first.saturating_add(rows - 1);
            match self
                .last
                .compare_exchange_weak(last, end, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return first,
                Err(seen) => last = seen,
            }
        }
    }

    /// Never reserve at or below `version` again.
    pub fn observe(&self, version: u64) {
        self.last
            .fetch_max(version, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_never_overlap_and_follow_observed_versions() {
        let clock = VersionClock::default();
        let a = clock.reserve(10);
        let b = clock.reserve(1);
        assert!(b >= a + 10);
        clock.observe(b + 1_000_000_000_000_000_000);
        assert!(clock.reserve(1) > b + 1_000_000_000_000_000_000);
    }

    #[test]
    fn durable_encoding_keeps_the_version_and_reads_unversioned_entries() {
        let mut entry = WalEntry {
            database: "db".into(),
            retention_policy: "autogen".into(),
            points: Vec::new(),
            origin_node_id: 2,
            version: 42,
        };
        let mut bytes = Vec::new();
        encode_entry_into(&mut bytes, &entry).unwrap();
        assert_eq!(decode_entry(&bytes).unwrap().version, 42);

        entry.version = 0;
        let old = bincode::serialize(&entry).unwrap();
        let read = decode_entry(&old).unwrap();
        assert_eq!((read.version, read.origin_node_id), (0, 2));
    }

    /// A compressed entry reads back as the encoding it wraps, and is
    /// smaller for points that repeat their names, as every TSBS row does.
    #[test]
    fn compressed_entries_read_back_and_shrink() {
        use crate::domain::point::FieldValue;
        let points: Vec<Point> = (0..1_000)
            .map(|i| Point {
                measurement: "cpu".into(),
                tags: [
                    ("hostname", format!("host_{}", i % 50)),
                    ("region", "eu-west-1".into()),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
                fields: [
                    ("usage_user", FieldValue::Integer(i)),
                    ("usage_idle", FieldValue::Integer(100 - i)),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
                timestamp: 1_700_000_000_000_000_000 + i * 10_000_000_000,
                series_id_cache: Default::default(),
            })
            .collect();
        let entry = WalEntry {
            database: "db".into(),
            retention_policy: "autogen".into(),
            points,
            origin_node_id: 3,
            version: 7,
        };
        let mut bytes = Vec::new();
        encode_entry_into(&mut bytes, &entry).unwrap();
        let packed = compress_entry(&bytes).unwrap();
        assert!(
            packed.len() * 4 < bytes.len(),
            "{} of {}",
            packed.len(),
            bytes.len()
        );
        assert_eq!(decoded_len(&packed), bytes.len());
        assert_eq!(decoded_len(&bytes), bytes.len());
        let read = decode_entry(&packed).unwrap();
        assert_eq!((read.version, read.origin_node_id), (7, 3));
        let mut again = Vec::new();
        encode_entry_into(&mut again, &read).unwrap();
        assert_eq!(again, bytes);
        // Compressed twice is refused, not looped on.
        assert!(decode_entry(&compress_entry(&packed).unwrap()).is_err());
    }
}

/// A row delete that ran when the WAL was flushed through `flushed_through`.
///
/// A restarted node flushes the WAL entries it still holds again, which puts
/// back rows a delete removed. Replaying the delete once the entries up to
/// `flushed_through` are flushed again removes them a second time, and the
/// entries after it, written after the delete, are flushed on top.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteMarker {
    pub flushed_through: u64,
    pub database: String,
    pub retention_policy: String,
    pub measurement: String,
    pub predicate: String,
}
