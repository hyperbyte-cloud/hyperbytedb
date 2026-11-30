//! Holds a client write until this node has applied everything the cluster
//! had committed when the write arrived (a Raft read index).
//!
//! A write taken by a node that is behind lands in its stale view. Applying a
//! committed `DROP DATABASE` afterwards purges that database from the WAL,
//! acked rows included. The same holds for a node just restarted.
//!
//! The node asks the leader for its commit index, which the leader confirms
//! with a quorum, then waits to apply it. Writes that arrive while a request
//! is out share the next one. On the leader, requests that arrive while a
//! quorum check is out share the next check, so the cluster runs about one
//! heartbeat round per round trip, not one per write.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use openraft::ServerState;
use tokio::sync::Mutex;

use crate::adapters::cluster::raft::HyperbytedbRaft;
use crate::error::HyperbytedbError;
use crate::ports::http_client::PeerHttpClient;

/// Most one request for the read index may take, and then most this node may
/// take to apply it, before the write is refused.
const TIMEOUT: Duration = Duration::from_secs(2);

/// The leader's answer on `/internal/raft/read-index`.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct ReadIndex {
    /// `None` while nothing is committed.
    pub index: Option<u64>,
}

/// One finished request for the read index.
#[derive(Debug)]
struct Round {
    number: u64,
    result: Result<Option<u64>, String>,
}

/// Requests that callers share: a caller takes the result of one started
/// after it arrived, so the answer never predates it.
#[derive(Debug, Default)]
struct SharedRounds {
    /// Requests started so far.
    started: AtomicU64,
    /// The last one finished. Held while a request is out.
    last: Mutex<Option<Round>>,
}

impl SharedRounds {
    /// The result of a `fetch` started after this call began: another
    /// caller's if one has run since, else this one's.
    async fn share(
        &self,
        fetch: impl Future<Output = Result<Option<u64>, String>>,
    ) -> Result<Option<u64>, String> {
        let seen = self.started.load(Ordering::SeqCst);
        let mut last = self.last.lock().await;
        if let Some(round) = last.as_ref()
            && round.number > seen
        {
            return round.result.clone();
        }
        let number = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        let result = tokio::time::timeout(TIMEOUT, fetch)
            .await
            .unwrap_or_else(|_| Err("timed out asking the leader".to_string()));
        *last = Some(Round {
            number,
            result: result.clone(),
        });
        result
    }
}

#[derive(Debug, Default)]
pub struct CatchUpGate {
    /// This node's requests for the read index.
    rounds: SharedRounds,
    /// Quorum checks this node runs while it leads, for its own writes and
    /// for every follower's request.
    leader_rounds: SharedRounds,
}

impl CatchUpGate {
    /// Return once this node may take a write that arrived before the call.
    /// Without Raft there is nothing to be behind on.
    ///
    /// An error means the node could not confirm it is up to date; nothing
    /// may be stored or acked for the write.
    pub async fn confirm(
        &self,
        raft: Option<&HyperbytedbRaft>,
        client: Option<&PeerHttpClient>,
    ) -> Result<(), HyperbytedbError> {
        let Some(raft) = raft else {
            return Ok(());
        };
        let index = self
            .rounds
            .share(self.fetch_read_index(raft, client))
            .await
            .map_err(refused)?;
        raft.wait(Some(TIMEOUT))
            .applied_index_at_least(index, "write read index")
            .await
            .map_err(|_| refused(format!("not yet applied log index {index:?}")))?;
        Ok(())
    }

    /// This node's commit index, once a quorum confirms it still leads. A
    /// deposed leader fails here rather than answer with an old index.
    ///
    /// Each check sends a heartbeat to every voter, so callers that arrive
    /// while one is out share the next.
    pub async fn leader_read_index(&self, raft: &HyperbytedbRaft) -> Result<Option<u64>, String> {
        self.leader_rounds.share(quorum_read_index(raft)).await
    }

    /// The cluster's commit index, from this node if it leads, else the leader.
    async fn fetch_read_index(
        &self,
        raft: &HyperbytedbRaft,
        client: Option<&PeerHttpClient>,
    ) -> Result<Option<u64>, String> {
        let (leading, leader_addr) = {
            let metrics = raft.metrics();
            let m = metrics.borrow();
            let addr = m
                .current_leader
                .and_then(|id| m.membership_config.membership().get_node(&id))
                .map(|node| node.addr.clone());
            (m.state == ServerState::Leader, addr)
        };
        if leading {
            return self.leader_read_index(raft).await;
        }
        let addr = leader_addr.ok_or("no known leader")?;
        let client = client.ok_or("no peer client")?;
        let url = format!("http://{addr}/internal/raft/read-index");
        let resp = client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("leader {addr} unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("leader {addr} answered {}", resp.status()));
        }
        let body = resp
            .bytes()
            .await
            .map_err(|e| format!("leader {addr}: {e}"))?;
        serde_json::from_slice::<ReadIndex>(&body)
            .map(|r| r.index)
            .map_err(|e| format!("leader {addr}: {e}"))
    }
}

/// Whether this node has applied `index`, waiting a short while if not.
///
/// For a replicated write: a node that is behind would take it into its stale
/// view, and a `DROP DATABASE` it applies afterwards would purge rows written
/// after that drop. The sender retries, then hints, a refused write.
pub async fn applied_through(raft: &HyperbytedbRaft, index: u64) -> bool {
    raft.wait(Some(TIMEOUT))
        .applied_index_at_least(Some(index), "replicated write")
        .await
        .is_ok()
}

fn refused(reason: String) -> HyperbytedbError {
    metrics::counter!("hyperbytedb_write_refused_behind_total").increment(1);
    HyperbytedbError::ClusterUnavailable(format!(
        "cannot confirm this node is up to date: {reason}"
    ))
}

/// One quorum check: a heartbeat to every voter.
async fn quorum_read_index(raft: &HyperbytedbRaft) -> Result<Option<u64>, String> {
    raft.get_read_log_id()
        .await
        .map(|(read, _)| read.map(|id| id.index))
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn open_without_raft() {
        assert!(CatchUpGate::default().confirm(None, None).await.is_ok());
    }

    /// Callers that arrive while a request is out must not use its answer,
    /// which may predate them, and share one new request between them.
    #[tokio::test]
    async fn waiting_callers_share_the_next_request() {
        let rounds = Arc::new(SharedRounds::default());
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let first = tokio::spawn({
            let rounds = rounds.clone();
            async move {
                rounds
                    .share(async {
                        held.await.unwrap();
                        Ok(Some(1))
                    })
                    .await
            }
        });
        while rounds.started.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let later: Vec<_> = (2..5)
            .map(|index| {
                let rounds = rounds.clone();
                tokio::spawn(async move { rounds.share(async move { Ok(Some(index)) }).await })
            })
            .collect();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        release.send(()).unwrap();

        assert_eq!(first.await.unwrap(), Ok(Some(1)));
        let mut answers = Vec::new();
        for task in later {
            answers.push(task.await.unwrap().unwrap().unwrap());
        }
        assert_ne!(answers[0], 1);
        assert!(answers.iter().all(|a| *a == answers[0]), "{answers:?}");
        assert_eq!(rounds.started.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_silent_leader_times_out() {
        let rounds = SharedRounds::default();
        let got = rounds.share(std::future::pending()).await;
        assert!(got.is_err());
    }
}
