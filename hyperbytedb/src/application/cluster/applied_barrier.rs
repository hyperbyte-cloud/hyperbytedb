//! Waits for every Raft member to apply a log entry.
//!
//! `DROP DATABASE` needs it. A node that has not applied the drop still
//! takes writes for the database, and applying it purges them, acked or not.
//! A commit alone is only a majority's log, not any node's state.

use std::time::Duration;

use crate::adapters::cluster::raft::HyperbytedbRaft;
use crate::error::HyperbytedbError;
use crate::ports::http_client::PeerHttpClient;

/// How long all members together have to apply the entry.
const DEADLINE: Duration = Duration::from_secs(5);
/// Pause before asking a member again after a failed request.
const RETRY: Duration = Duration::from_millis(100);

/// Return once every member, voter or learner, has applied `index`. An error
/// means the entry is committed but some member may not reflect it yet.
pub async fn wait_all_applied(
    raft: &HyperbytedbRaft,
    client: &PeerHttpClient,
    index: u64,
) -> Result<(), HyperbytedbError> {
    let (self_id, peers) = {
        let metrics = raft.metrics();
        let m = metrics.borrow();
        let peers: Vec<(u64, String)> = m
            .membership_config
            .membership()
            .nodes()
            .filter(|(id, _)| **id != m.id)
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect();
        (m.id, peers)
    };

    let local = async {
        raft.wait(Some(DEADLINE))
            .applied_index_at_least(Some(index), "applied barrier")
            .await
            .is_err()
            .then_some(self_id)
    };
    let remote = futures::future::join_all(peers.iter().map(|(id, addr)| async move {
        let url = format!("http://{addr}/cluster/raft/wait-applied/{index}");
        let applied = async {
            loop {
                match client.post(&url).send().await {
                    Ok(resp) if resp.status().is_success() => return,
                    _ => tokio::time::sleep(RETRY).await,
                }
            }
        };
        tokio::time::timeout(DEADLINE, applied)
            .await
            .is_err()
            .then_some(*id)
    }));

    let (local, remote) = tokio::join!(local, remote);
    let behind: Vec<u64> = local
        .into_iter()
        .chain(remote.into_iter().flatten())
        .collect();
    if behind.is_empty() {
        Ok(())
    } else {
        Err(HyperbytedbError::Internal(
            format!("committed, but not confirmed applied on node(s) {behind:?}").into(),
        ))
    }
}
