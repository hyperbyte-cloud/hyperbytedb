use serde::{Deserialize, Serialize};

use crate::domain::database::RetentionPolicy;
use crate::domain::point::Point;

/// A measurement schema a node sends its peers when it learns a key they may
/// not have (`POST /internal/schema`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaAnnouncement {
    pub database: String,
    pub retention_policy: String,
    pub measurement: crate::domain::measurement::MeasurementMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionWatermark {
    pub region_id: u64,
    pub wal_watermark: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncManifest {
    pub node_id: u64,
    pub wal_last_seq: u64,
    pub databases: Vec<DatabaseManifest>,
    #[serde(default)]
    pub shard_map_version: u64,
    /// The peer still has to copy its own rows, so it cannot serve them.
    #[serde(default)]
    pub rows_copy_pending: bool,
}

/// `POST /internal/sync/rows`: the next page of one measurement's stored rows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowsRequest {
    pub database: String,
    pub retention_policy: String,
    pub measurement: String,
    /// Where the last page ended; `None` for the first.
    pub after: Option<RowsCursor>,
    pub max_rows: usize,
}

/// A row's place in the fact table's sort order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowsCursor {
    pub series_id: u64,
    pub time_nanos: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowsResponse {
    /// Line protocol with each row's version, as a region transfer sends it.
    pub body: String,
    /// `None` once there are no more rows.
    pub next: Option<RowsCursor>,
    /// The Raft index the peer had applied when it read the rows. 0: no Raft.
    pub applied_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseManifest {
    pub name: String,
    pub retention_policies: Vec<RetentionPolicy>,
    pub measurements: Vec<MeasurementManifest>,
    pub users: Vec<String>,
    pub continuous_queries: Vec<String>,
    pub tombstones: Vec<(String, Vec<(String, String)>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeasurementManifest {
    pub name: String,
    pub rp: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub region_watermarks: Vec<RegionWatermark>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataSnapshot {
    pub entries: Vec<MetadataEntry>,
    /// The Raft index the serving node had applied before it read `entries`:
    /// they reflect at least every schema change up to it. 0 when unknown
    /// (no Raft, or a peer from before this field).
    #[serde(default)]
    pub applied_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataEntry {
    pub key: String,
    pub value: Vec<u8>,
}

/// Request to join the cluster.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub node_id: Option<u64>,
    pub addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinResponse {
    pub assigned_node_id: u64,
    pub membership: super::membership::ClusterMembership,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaveRequest {
    pub node_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaveResponse {
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalSyncRequest {
    pub from_seq: u64,
    pub max_entries: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalSyncResponse {
    pub entries: Vec<WalSyncEntry>,
    pub last_seq: u64,
    /// The Raft index the peer had applied just after it read the entries; 0
    /// from one that does not say.
    #[serde(default)]
    pub applied_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalSyncEntry {
    pub seq: u64,
    pub database: String,
    pub retention_policy: String,
    pub points: Vec<Point>,
    #[serde(default)]
    pub origin_node_id: u64,
    #[serde(default)]
    pub version: u64,
}
