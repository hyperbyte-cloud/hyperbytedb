use std::sync::Arc;

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};

use metrics::counter;

use super::router::AppState;
use crate::domain::cluster::membership::NodeState;

/// GET/HEAD /ping - returns 204 No Content (liveness only).
pub async fn ping() -> Response {
    StatusCode::NO_CONTENT.into_response()
}

fn wal_batcher_healthy(state: &AppState) -> bool {
    state
        .wal_batcher_alive
        .as_ref()
        .is_none_or(|alive| alive.load(std::sync::atomic::Ordering::SeqCst))
}

fn disk_healthy(state: &AppState) -> bool {
    state
        .disk_read_only
        .as_ref()
        .is_none_or(|ro| !ro.load(std::sync::atomic::Ordering::SeqCst))
}

/// Self-reported readiness carried on every `/health` body.
///
/// Cluster peers parse these fields to drive membership transitions
/// ("self-truth" model): `state` mirrors this node's own record and
/// `needs_sync` flags a startup sync that failed. Fields are omitted when no
/// self-record exists (standalone node / pre-bootstrap), which peers treat as
/// "no inference".
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SelfReadiness {
    pub state: Option<NodeState>,
    pub needs_sync: Option<bool>,
    /// The node refuses queries until it has copied its peers' rows. It stays
    /// healthy meanwhile: the operator admits only a Ready pod, and the copy
    /// needs the node admitted. A proxy reads this to route around it.
    pub rows_copy_pending: bool,
}

/// Whether this node still lacks rows its peers store, and so must not answer
/// queries. With sharding, rows come with the regions and nothing is owed.
/// (`shard_map` does not tell: the server gives an unsharded node a
/// `DisabledShardMap`, never `None`.)
pub(crate) fn copying_rows(state: &AppState) -> bool {
    state.shard_routing.is_none() && state.rows_copy.is_pending()
}

fn health_body(status: &str, message: &str, readiness: SelfReadiness) -> String {
    let mut body = serde_json::json!({
        "status": status,
        "message": message,
    });
    if let Some(state) = readiness.state {
        body["state"] = serde_json::Value::String(state.to_string());
    }
    if let Some(needs_sync) = readiness.needs_sync {
        body["needs_sync"] = serde_json::Value::Bool(needs_sync);
    }
    body["rows_copy_pending"] = serde_json::Value::Bool(readiness.rows_copy_pending);
    body.to_string()
}

fn json_response(code: StatusCode, body: String) -> Response {
    (code, [("Content-Type", "application/json")], body).into_response()
}

/// Raft Leader/Follower means this node is in the voting set and serving
/// consensus. A leftover `Syncing`/`Joining` membership label (set while we
/// were still a learner) must not keep `/health` on 503 — that deadlocks
/// StatefulSet OrderedReady and, via self-echoed `/health` bodies, the
/// peer heartbeat that would otherwise promote us.
pub(crate) fn raft_is_serving(state: &AppState) -> bool {
    let Some(raft) = state.raft.as_ref() else {
        return false;
    };
    let metrics = raft.metrics();
    matches!(
        metrics.borrow().state,
        openraft::ServerState::Leader | openraft::ServerState::Follower
    )
}

/// If Raft already treats us as a voter, report Active even when the local
/// membership record is still Syncing/Joining.
fn maybe_promote_caught_up_voter(readiness: SelfReadiness, raft_serving: bool) -> SelfReadiness {
    if raft_serving
        && matches!(
            readiness.state,
            Some(NodeState::Syncing | NodeState::Joining)
        )
    {
        SelfReadiness {
            state: Some(NodeState::Active),
            ..readiness
        }
    } else {
        readiness
    }
}

/// A decommissioning node owns its own `/health` state. The leader scheduler
/// marks it `Leaving` in its local membership once regions are evacuated, but
/// membership is not replicated — the departing pod must self-retire when its
/// shard map no longer references it, or the operator gate never clears.
async fn maybe_self_retire_after_evacuation(state: &AppState) {
    let (Some(membership), Some(shard_map)) = (&state.membership, &state.shard_map) else {
        return;
    };
    let is_decommissioning = {
        let m = membership.read().await;
        m.get_node(state.node_id)
            .is_some_and(|n| n.state == NodeState::Decommissioning)
    };
    if !is_decommissioning {
        return;
    }
    let Ok(map) = shard_map.snapshot().await else {
        return;
    };
    // View destination regions never move, so counting them kept a node
    // that held one from ever retiring (n3, 6 -> 3: three pods left
    // `decommissioning` for good). Their rows leave by the rollup handoff;
    // retire once it has emptied them here.
    let Ok(dests) = crate::application::mv_handoff::destination_set(state.metadata.as_ref()).await
    else {
        return;
    };
    if crate::application::mv_handoff::holds_regions_to_evacuate(&map, state.node_id, &dests) {
        return;
    }
    // Without sharding every node rolls up every row itself: the others have
    // the whole view, and no scheduler runs to ask for a handoff.
    let rollups_gone = if state.shard_routing.is_none() {
        Ok(true)
    } else {
        crate::application::mv_handoff::local_rollups_empty(
            state.metadata.as_ref(),
            state.query_port.as_ref(),
        )
        .await
    };
    match rollups_gone {
        Ok(true) => {}
        Ok(false) if !retire_wait_expired(state) => {
            tracing::info!(
                node_id = state.node_id,
                "evacuated but view rollups not handed off yet; not retiring yet"
            );
            return;
        }
        Ok(false) => {
            tracing::error!(
                node_id = state.node_id,
                "view rollups never handed off; retiring without them"
            );
        }
        Err(e) => {
            tracing::warn!(error = %e, "could not check view rollups; not retiring yet");
            return;
        }
    }
    // Writes this node acknowledged but has not yet delivered to their
    // primaries live only in its forward queue; retiring would let the pod
    // be deleted with them.
    let owed = state.ingestion.pending_forwards();
    if owed > 0 {
        tracing::info!(
            node_id = state.node_id,
            owed,
            "evacuated but still delivering queued forwards; not retiring yet"
        );
        return;
    }
    // So do writes a peer has not taken yet, such as one cut off from here.
    if let Some(peers) = &state.peer_client {
        let ids: Vec<u64> = {
            let m = membership.read().await;
            m.replication_peers(state.node_id)
                .iter()
                .map(|p| p.node_id)
                .collect()
        };
        let owed = peers.undelivered(&ids);
        if owed > 0 && !retire_wait_expired(state) {
            tracing::info!(
                node_id = state.node_id,
                owed,
                "evacuated but still delivering writes to peers; not retiring yet"
            );
            return;
        }
        if owed > 0 {
            tracing::error!(
                node_id = state.node_id,
                owed,
                "peers never took their queued writes; retiring without delivering them"
            );
        }
    }
    let mut m = membership.write().await;
    if m.transition(state.node_id, NodeState::Leaving) {
        counter!("hyperbytedb_shard_decommission_completed_total").increment(1);
        tracing::info!(
            node_id = state.node_id,
            "evacuation complete; node self-marked Leaving"
        );
    }
}

/// How long an evacuated node waits for its view rollups to be handed off,
/// and for its peers to take the writes queued for them, before it retires
/// anyway. It matches the leader's give-up on the handoff: a leader too old to
/// ask for it, or a peer that is gone, must not keep the node forever.
const RETIRE_WAIT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// True once this node has waited [`RETIRE_WAIT`] since it first
/// found itself evacuated with rollups or queued writes still here.
fn retire_wait_expired(state: &AppState) -> bool {
    state
        .rollup_wait_since
        .get_or_init(std::time::Instant::now)
        .elapsed()
        >= RETIRE_WAIT
}

/// GET /health - readiness check.
/// Returns 200 when the node is Active (or standalone).
/// Returns 503 when the node is Syncing, Joining, Draining, or Leaving
/// so Kubernetes removes it from Service endpoints.
///
/// Every response body carries the machine-readable `{state, needs_sync}`
/// self-readiness fields used by cluster peers for membership convergence.
pub async fn health(State(state): State<Arc<AppState>>) -> Response {
    maybe_self_retire_after_evacuation(&state).await;
    let readiness =
        maybe_promote_caught_up_voter(self_readiness(&state).await, raft_is_serving(&state));
    if readiness.state == Some(NodeState::Active)
        && let Some(ref membership) = state.membership
    {
        let mut m = membership.write().await;
        if m.get_node(state.node_id)
            .is_some_and(|n| matches!(n.state, NodeState::Syncing | NodeState::Joining))
        {
            m.set_state(state.node_id, NodeState::Active);
        }
    }

    if let Some(node_state) = readiness.state
        && node_state != NodeState::Active
    {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            health_body(
                "warn",
                &format!("node is {node_state:?}, not accepting traffic"),
                readiness,
            ),
        );
    }

    if !wal_batcher_healthy(&state) {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            health_body("fail", "WAL batcher writer unavailable", readiness),
        );
    }

    if !disk_healthy(&state) {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            health_body("fail", "disk read-only due to low free space", readiness),
        );
    }

    if crate::adapters::chdb::engine_failed() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            health_body(
                "fail",
                "query engine failed after a fatal error; restart the node",
                readiness,
            ),
        );
    }

    json_response(
        StatusCode::OK,
        health_body("pass", "ready for queries and writes", readiness),
    )
}

async fn self_readiness(state: &AppState) -> SelfReadiness {
    let rows_copy_pending = copying_rows(state);
    let unknown = SelfReadiness {
        rows_copy_pending,
        ..SelfReadiness::default()
    };
    let Some(ref membership) = state.membership else {
        return unknown;
    };
    let m = membership.read().await;
    match m.get_node(state.node_id) {
        Some(node) => SelfReadiness {
            state: Some(node.state),
            needs_sync: Some(node.needs_sync),
            rows_copy_pending,
        },
        None => unknown,
    }
}

/// GET /health/ready - deep readiness check.
///
/// Runs `SELECT 1` end-to-end through the query port so a load balancer can
/// pull the pod out of rotation if the chDB engine has wedged or failed to
/// initialise. This is more expensive than `/health` (one round-trip into
/// libchdb) so it should be polled at the order of seconds, not millis.
pub async fn health_ready(State(state): State<Arc<AppState>>) -> Response {
    if !wal_batcher_healthy(&state) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("Content-Type", "application/json")],
            r#"{"status":"fail","message":"WAL batcher writer unavailable"}"#.to_string(),
        )
            .into_response();
    }

    if !disk_healthy(&state) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("Content-Type", "application/json")],
            r#"{"status":"fail","message":"disk read-only due to low free space"}"#.to_string(),
        )
            .into_response();
    }

    if crate::adapters::chdb::engine_failed() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("Content-Type", "application/json")],
            r#"{"status":"fail","message":"query engine failed after a fatal error; restart the node"}"#
                .to_string(),
        )
            .into_response();
    }

    match state.query_port.ping().await {
        Ok(()) => (
            StatusCode::OK,
            [("Content-Type", "application/json")],
            format!(
                r#"{{"status":"pass","message":"chDB engine responsive","rows_copy_pending":{}}}"#,
                copying_rows(&state)
            ),
        )
            .into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [("Content-Type", "application/json")],
            format!(
                r#"{{"status":"fail","message":"chDB engine not ready: {}"}}"#,
                e.to_string().replace('"', "\\\"")
            ),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_body_carries_self_readiness_fields() {
        let body = health_body(
            "warn",
            "node is Syncing, not accepting traffic",
            SelfReadiness {
                state: Some(NodeState::Syncing),
                needs_sync: Some(true),
                ..SelfReadiness::default()
            },
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "warn");
        assert_eq!(v["state"], "syncing");
        assert_eq!(v["needs_sync"], true);
    }

    #[test]
    fn health_body_omits_fields_without_self_record() {
        let body = health_body("pass", "ready", SelfReadiness::default());
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "pass");
        assert!(v.get("state").is_none(), "no self-record ⇒ no state field");
        assert!(v.get("needs_sync").is_none());
    }

    #[test]
    fn health_body_infra_failure_still_carries_state() {
        // Wedged WAL on an otherwise Active node: peers must still be able to
        // see membership truth through the 503.
        let body = health_body(
            "fail",
            "WAL batcher writer unavailable",
            SelfReadiness {
                state: Some(NodeState::Active),
                needs_sync: Some(false),
                ..SelfReadiness::default()
            },
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "fail");
        assert_eq!(v["state"], "active");
        assert_eq!(v["needs_sync"], false);
    }

    #[test]
    fn caught_up_voter_promotes_syncing_readiness() {
        let before = SelfReadiness {
            state: Some(NodeState::Syncing),
            needs_sync: Some(false),
            ..SelfReadiness::default()
        };
        let after = maybe_promote_caught_up_voter(before, true);
        assert_eq!(after.state, Some(NodeState::Active));
        assert_eq!(after.needs_sync, Some(false));
    }

    #[test]
    fn learner_stays_syncing_until_raft_is_serving() {
        let before = SelfReadiness {
            state: Some(NodeState::Syncing),
            needs_sync: Some(false),
            ..SelfReadiness::default()
        };
        let after = maybe_promote_caught_up_voter(before, false);
        assert_eq!(after.state, Some(NodeState::Syncing));
    }

    #[test]
    fn draining_is_not_overridden_by_raft_serving() {
        let before = SelfReadiness {
            state: Some(NodeState::Draining),
            needs_sync: Some(false),
            ..SelfReadiness::default()
        };
        let after = maybe_promote_caught_up_voter(before, true);
        assert_eq!(after.state, Some(NodeState::Draining));
    }
}
