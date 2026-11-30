use serde::{Deserialize, Serialize};

use crate::domain::cluster::membership::NodeState;
use crate::domain::cluster::types::MutationRequest;
use crate::domain::sharding::ShardMapOp;

/// Application-level request that goes through Raft consensus.
/// Only cluster coordination and schema DDL use Raft -- high-throughput
/// time-series writes stay on the existing fan-out data plane.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterRequest {
    SetNodeState { node_id: u64, state: NodeState },
    SchemaMutation(Box<MutationRequest>),
    ShardMapMutation(Box<ShardMapOp>),
}

/// Response returned after a ClusterRequest is committed and applied.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterResponse {
    pub ok: bool,
    pub message: Option<String>,
    /// Log index of the applied entry. The leader sets it on a forwarded
    /// write so the forwarding node can wait for members to apply it.
    #[serde(default)]
    pub log_index: Option<u64>,
}

impl ClusterResponse {
    pub fn success() -> Self {
        Self {
            ok: true,
            message: None,
            log_index: None,
        }
    }

    pub fn with_message(msg: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: Some(msg.into()),
            log_index: None,
        }
    }

    pub fn error(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: Some(msg.into()),
            log_index: None,
        }
    }
}
