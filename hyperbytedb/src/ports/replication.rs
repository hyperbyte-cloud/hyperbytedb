use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::domain::cluster::types::MutationRequest;
use crate::error::HyperbytedbError;

/// One outbound replication batch (Influx line protocol body + routing metadata).
pub struct OutboundReplicationBatch {
    pub database: String,
    pub retention_policy: String,
    pub precision: Option<String>,
    pub body: Vec<u8>,
    pub wal_seq: u64,
    /// When set, replicate only to these node ids (sharding region peers).
    pub target_node_ids: Option<Vec<u64>>,
    /// The shard region this body belongs to, when sharding is on.
    ///
    /// A batch is built per region, and the receiver needs it to check that
    /// the sender still holds the region. It is also part of the coalescing
    /// key: two regions can legitimately share a peer set, so matching targets
    /// alone would merge two regions' rows into one body and make the header a
    /// lie about half of it.
    pub region_id: Option<u64>,
    /// The version the origin stored the body's rows under
    /// ([`crate::domain::wal::WalEntry::version`]); 0 for none.
    pub version: u64,
    /// The Raft index the origin had applied when it took the write; 0 for
    /// none. A receiver applies that far first. The replication port sets it.
    pub applied_index: u64,
}

/// Outbound write/mutation replication to cluster peers.
#[async_trait]
pub trait ReplicationPort: Send + Sync {
    fn replicate_write(
        self: Arc<Self>,
        batch: OutboundReplicationBatch,
    ) -> Result<(), HyperbytedbError>;

    async fn replicate_write_sync(
        self: Arc<Self>,
        batch: OutboundReplicationBatch,
        required_acks: usize,
        timeout: Duration,
    ) -> Result<(), HyperbytedbError>;

    fn replicate_mutation(self: Arc<Self>, req: MutationRequest, target_node_ids: Option<Vec<u64>>);

    async fn replicate_mutation_sync(
        self: Arc<Self>,
        req: MutationRequest,
    ) -> Result<(), HyperbytedbError>;

    /// Peers a write replicates to (members not leaving), which a
    /// `sync_quorum` write counts its required acks against.
    async fn replication_peer_count(&self, self_node_id: u64) -> usize;
}
