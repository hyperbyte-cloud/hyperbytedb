//! The leader's side of re-admitting a member that came back with an empty
//! Raft store; the decisions are in
//! [`crate::application::cluster::lost_raft_state`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use openraft::{BasicNode, ChangeMembers};

use crate::adapters::http::router::AppState;
use crate::application::cluster::lost_raft_state::{
    PEER_TIMEOUT, lone_partner, notify_admitted, plan, ready_to_promote, reports_lost_state,
};
use crate::ports::peer_http::{PeerClientOptions, PeerHttp};

/// How often the leader looks for members that lost their Raft state.
const INTERVAL: Duration = Duration::from_secs(3);

/// Background task, on every node of a Raft cluster, that while this node
/// leads re-admits members that came back with an empty Raft store (see the
/// module docs).
pub async fn run_lost_raft_state_reset(
    state: Arc<AppState>,
    node_id: u64,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let Some(raft) = state.raft.clone() else {
        return;
    };
    let auth: &dyn PeerHttp = &state.cluster_auth;
    let client = auth.client(PeerClientOptions::with_timeout(PEER_TIMEOUT));
    let mut seen = BTreeSet::new();
    let mut readding = BTreeMap::new();
    loop {
        tokio::select! {
            _ = tokio::time::sleep(INTERVAL) => {}
            _ = async {
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            } => return,
        }

        let metrics = raft.metrics().borrow().clone();
        if metrics.current_leader != Some(node_id) {
            seen.clear();
            readding.clear();
            if metrics.current_leader.is_none()
                && !state.lost_raft_state.is_suspect()
                && let Some((partner, addr)) = lone_partner(&metrics, node_id)
                && reports_lost_state(&client, &addr).await
                && notify_admitted(&client, &addr).await
            {
                tracing::warn!(
                    node_id = partner,
                    "the other of two raft voters lost its raft state and there is no leader; admitted it so this node can be elected"
                );
            }
            continue;
        }
        let members: Vec<(u64, String)> = metrics
            .membership_config
            .membership()
            .nodes()
            .filter(|(id, _)| **id != node_id)
            .map(|(id, n)| (*id, n.addr.clone()))
            .collect();
        let probes = members.iter().map(|(id, addr)| {
            let client = &client;
            async move { reports_lost_state(client, addr).await.then_some(*id) }
        });
        let suspects: BTreeSet<u64> = futures::future::join_all(probes)
            .await
            .into_iter()
            .flatten()
            .collect();

        let promote = ready_to_promote(&metrics, &mut readding, &suspects);
        if !promote.is_empty() {
            let change = ChangeMembers::AddVoterIds(promote.clone());
            match raft.change_membership(change, false).await {
                Ok(_) => {
                    tracing::info!(nodes = ?promote, "re-added raft learners promoted to voters")
                }
                Err(e) => {
                    tracing::warn!(error = %e, nodes = ?promote, "promoting re-added raft learners failed")
                }
            }
        }

        let pass = plan(&metrics, &suspects, &mut seen, node_id);
        let addr_of = |id: u64| {
            members
                .iter()
                .find(|(m, _)| *m == id)
                .map(|(_, a)| a.clone())
        };

        for id in pass.admit {
            let Some(addr) = addr_of(id) else { continue };
            if notify_admitted(&client, &addr).await {
                tracing::info!(
                    node_id = id,
                    "raft learner that lost its raft state admitted"
                );
            }
        }

        for id in pass.reset {
            let Some(addr) = addr_of(id) else { continue };
            metrics::counter!("hyperbytedb_raft_lost_state_resets_total").increment(1);
            tracing::warn!(
                node_id = id,
                "raft voter came back with an empty raft store; removing it and adding it back as a learner"
            );
            let remove = ChangeMembers::RemoveVoters(BTreeSet::from([id]));
            if let Err(e) = raft.change_membership(remove, false).await {
                tracing::warn!(error = %e, node_id = id, "removing a voter that lost its raft state failed");
                continue;
            }
            if let Err(e) = raft
                .add_learner(id, BasicNode::new(addr.clone()), false)
                .await
            {
                tracing::warn!(error = %e, node_id = id, "adding back a voter that lost its raft state failed");
                continue;
            }
            let target = raft.metrics().borrow().last_log_index.unwrap_or(0);
            readding.insert(id, target);
            notify_admitted(&client, &addr).await;
        }
    }
}
