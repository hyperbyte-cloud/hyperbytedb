//! Holds a client write until this node has applied everything the cluster
//! had committed when the write arrived (a Raft read index).
//!
//! A write taken by a node that is behind lands in its stale view. Applying a
//! committed `DROP DATABASE` afterwards purges that database from the WAL,
//! acked rows included. The same holds for a node just restarted.
//!
//! The node asks the leader for its commit index, which the leader confirms
//! with a quorum, then waits to apply it. Writes that arrive while a request
//! is out share the next one.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use openraft::ServerState;
use tokio::sync::watch;

use super::HyperbytedbRaft;
use crate::domain::cluster::peer_rpc::PeerRpcError;
use crate::error::HyperbytedbError;
use crate::ports::peer_rpc::PeerRpc;

/// Most one request for the read index may take, and then most this node may
/// take to apply it, before the write is refused.
const TIMEOUT: Duration = Duration::from_secs(2);

pub use crate::domain::cluster::raft_request::ReadIndex;

/// One finished request for the read index.
#[derive(Debug, Clone)]
struct Round {
    number: u64,
    result: Result<Option<u64>, String>,
}

#[derive(Debug)]
pub struct CatchUpGate {
    /// Requests for the read index started so far.
    started: AtomicU64,
    /// Whether a request is out. Its starter clears it, even if cancelled.
    in_flight: AtomicBool,
    /// The last request finished. Every waiter wakes when it changes: a lock
    /// handed to waiters one at a time queued every write behind the slowest
    /// to be scheduled, and halved cluster write throughput.
    done: watch::Sender<Option<Round>>,
}

impl Default for CatchUpGate {
    fn default() -> Self {
        Self {
            started: AtomicU64::new(0),
            in_flight: AtomicBool::new(false),
            done: watch::Sender::new(None),
        }
    }
}

/// Clears [`CatchUpGate::in_flight`] and wakes the waiters, also when the
/// request's starter is cancelled, so that one of them starts the next.
struct InFlight<'a>(&'a CatchUpGate);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.store(false, Ordering::SeqCst);
        self.0.done.send_modify(|_| {});
    }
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
        rpc: Option<&dyn PeerRpc>,
    ) -> Result<(), HyperbytedbError> {
        let Some(raft) = raft else {
            return Ok(());
        };
        let index = self
            .shared_read_index(fetch_read_index(raft, rpc))
            .await
            .map_err(refused)?;
        raft.wait(Some(TIMEOUT))
            .applied_index_at_least(index, "write read index")
            .await
            .map_err(|_| refused(format!("not yet applied log index {index:?}")))?;
        Ok(())
    }

    /// The result of a `fetch` started after this call began: another
    /// caller's if one has run since, else this one's.
    async fn shared_read_index(
        &self,
        fetch: impl Future<Output = Result<Option<u64>, String>>,
    ) -> Result<Option<u64>, String> {
        let seen = self.started.load(Ordering::SeqCst);
        let mut done = self.done.subscribe();
        let mut fetch = Some(fetch);
        loop {
            if let Some(round) = done.borrow_and_update().as_ref()
                && round.number > seen
            {
                return round.result.clone();
            }
            if self
                .in_flight
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                let _in_flight = InFlight(self);
                // A round may have finished since the check above.
                if let Some(round) = self.done.borrow().as_ref()
                    && round.number > seen
                {
                    return round.result.clone();
                }
                let Some(fetch) = fetch.take() else {
                    return Err("read index requested twice".to_string());
                };
                let number = self.started.fetch_add(1, Ordering::SeqCst) + 1;
                let result = tokio::time::timeout(TIMEOUT, fetch)
                    .await
                    .unwrap_or_else(|_| Err("timed out asking the leader".to_string()));
                self.done.send_replace(Some(Round {
                    number,
                    result: result.clone(),
                }));
                return result;
            }
            // The sender lives as long as `self`.
            let _ = done.changed().await;
        }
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

/// The cluster's commit index, from this node if it leads, else the leader.
async fn fetch_read_index(
    raft: &HyperbytedbRaft,
    rpc: Option<&dyn PeerRpc>,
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
        return leader_read_index(raft).await;
    }
    let addr = leader_addr.ok_or("no known leader")?;
    let rpc = rpc.ok_or("no peer client")?;
    leader_answer(rpc.raft_read_index(&addr, TIMEOUT).await)
        .map_err(|e| format!("leader {addr}: {e}"))
}

/// The leader's answer as a read index. A leader from before the gate
/// (0.9.4-beta and older) has no such endpoint and answers 404, which the
/// current handler never does: during a rolling upgrade, writes pass as they
/// did before rather than every upgraded follower refusing them until the
/// leader is upgraded too.
fn leader_answer(answer: Result<Option<u64>, PeerRpcError>) -> Result<Option<u64>, PeerRpcError> {
    match answer {
        Err(e) if e.status() == Some(404) => {
            metrics::counter!("hyperbytedb_write_gate_skipped_old_leader_total").increment(1);
            Ok(None)
        }
        other => other,
    }
}

/// This node's commit index, once a quorum confirms it still leads. A deposed
/// leader fails here rather than answer with an old index.
pub async fn leader_read_index(raft: &HyperbytedbRaft) -> Result<Option<u64>, String> {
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
        let gate = Arc::new(CatchUpGate::default());
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let first = tokio::spawn({
            let gate = gate.clone();
            async move {
                gate.shared_read_index(async {
                    held.await.unwrap();
                    Ok(Some(1))
                })
                .await
            }
        });
        while gate.started.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let later: Vec<_> = (2..5)
            .map(|index| {
                let gate = gate.clone();
                tokio::spawn(
                    async move { gate.shared_read_index(async move { Ok(Some(index)) }).await },
                )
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
        assert_eq!(gate.started.load(Ordering::SeqCst), 2);
    }

    /// A waiter that is not scheduled again must not hold up the others: under
    /// write load the runtime is busy, and a lock handed to waiters one at a
    /// time stalled every write behind the slowest to be polled.
    #[tokio::test]
    async fn an_unscheduled_waiter_does_not_hold_up_the_others() {
        let gate = Arc::new(CatchUpGate::default());
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let first = tokio::spawn({
            let gate = gate.clone();
            async move {
                gate.shared_read_index(async {
                    held.await.unwrap();
                    Ok(Some(1))
                })
                .await
            }
        });
        while gate_started(&gate) == 0 {
            tokio::task::yield_now().await;
        }
        // Arrives during round 1, is polled once, then never again.
        let mut stalled = Box::pin(gate.shared_read_index(async { Ok(Some(7)) }));
        assert!(futures::poll!(&mut stalled).is_pending());
        let other = tokio::spawn({
            let gate = gate.clone();
            async move { gate.shared_read_index(async { Ok(Some(2)) }).await }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        release.send(()).unwrap();
        assert_eq!(first.await.unwrap(), Ok(Some(1)));

        let got = tokio::time::timeout(Duration::from_secs(1), other).await;
        assert_eq!(
            got.expect("held up by the stalled waiter").unwrap(),
            Ok(Some(2))
        );
        drop(stalled);
    }

    /// A caller cancelled while its round is out (a client that disconnects)
    /// must not leave the gate waiting on a round that will never finish.
    #[tokio::test]
    async fn a_cancelled_round_does_not_wedge_the_gate() {
        let gate = Arc::new(CatchUpGate::default());
        let wedged = tokio::spawn({
            let gate = gate.clone();
            async move { gate.shared_read_index(std::future::pending()).await }
        });
        while gate_started(&gate) == 0 {
            tokio::task::yield_now().await;
        }
        wedged.abort();
        let _ = wedged.await;

        let got = tokio::time::timeout(
            Duration::from_secs(1),
            gate.shared_read_index(async { Ok(Some(3)) }),
        )
        .await;
        assert_eq!(got.expect("gate wedged"), Ok(Some(3)));
    }

    fn gate_started(gate: &CatchUpGate) -> u64 {
        gate.started.load(Ordering::SeqCst)
    }

    /// A 0.9.4 leader has no read-index endpoint: writes pass, as before the
    /// gate. Any other refusal still refuses the write.
    #[test]
    fn a_leader_without_the_endpoint_lets_writes_pass() {
        let status = |code| {
            Err(PeerRpcError::Status {
                code,
                body: String::new(),
            })
        };
        assert_eq!(leader_answer(status(404)).unwrap(), None);
        assert!(leader_answer(status(503)).is_err());
        assert!(leader_answer(status(400)).is_err());
        assert!(leader_answer(Err(PeerRpcError::Unreachable("down".into()))).is_err());
        assert_eq!(leader_answer(Ok(Some(9))).unwrap(), Some(9));
    }

    #[tokio::test]
    async fn a_silent_leader_times_out() {
        let gate = CatchUpGate::default();
        let got = gate.shared_read_index(std::future::pending()).await;
        assert!(got.is_err());
    }
}
