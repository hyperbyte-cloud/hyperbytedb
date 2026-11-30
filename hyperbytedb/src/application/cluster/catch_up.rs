//! Holds back data writes on a restarted node until it has applied the
//! metadata committed while it was down.
//!
//! A write taken before then lands in the node's stale view. Applying a
//! committed `DROP DATABASE` afterwards purges that database from the WAL,
//! acked rows included.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use openraft::{LogId, ServerState};

use crate::adapters::cluster::raft::HyperbytedbRaft;

/// Open (admits writes) unless [`Self::require`] was called. Once caught up
/// it stays open for the life of the process.
#[derive(Debug, Default)]
pub struct CatchUpGate {
    pending: AtomicBool,
    /// Commit index this node must apply, from the first leader heard from.
    target: OnceLock<u64>,
}

impl CatchUpGate {
    /// Close the gate: this node came up with Raft state from an earlier run,
    /// so the cluster may have committed entries it has not seen.
    pub fn require(&self) {
        self.pending.store(true, Ordering::SeqCst);
    }

    /// Note the commit index carried by an accepted `AppendEntries`.
    ///
    /// Only a leader that has committed an entry of its own term is known to
    /// hold the whole commit index, so an older `leader_commit` is ignored.
    pub fn observe_leader_commit(&self, leader_term: u64, leader_commit: Option<LogId<u64>>) {
        if let Some(commit) = leader_commit
            && commit.leader_id.term == leader_term
        {
            let _ = self.target.set(commit.index);
        }
    }

    /// Whether the applied index covers what the leader had committed.
    fn follower_caught_up(&self, applied: Option<u64>) -> bool {
        matches!((self.target.get(), applied), (Some(target), Some(applied)) if applied >= *target)
    }

    /// Whether this node may take data writes.
    pub async fn is_open(&self, raft: Option<&HyperbytedbRaft>) -> bool {
        if !self.pending.load(Ordering::SeqCst) {
            return true;
        }
        let Some(raft) = raft else {
            return false;
        };
        let (state, applied) = {
            let metrics = raft.metrics();
            let m = metrics.borrow();
            (m.state, m.last_applied.map(|id| id.index))
        };
        // A restarted leader may resume a term the cluster has since left, so
        // it has to confirm leadership with a quorum before it trusts itself.
        let caught_up = if state == ServerState::Leader {
            raft.ensure_linearizable().await.is_ok()
        } else {
            self.follower_caught_up(applied)
        };
        if caught_up {
            self.pending.store(false, Ordering::SeqCst);
            tracing::info!("caught up with committed metadata; accepting writes");
        }
        caught_up
    }
}

#[cfg(test)]
mod tests {
    use openraft::LeaderId;

    use super::*;

    fn log_id(term: u64, index: u64) -> LogId<u64> {
        LogId::new(LeaderId::new(term, 1), index)
    }

    #[tokio::test]
    async fn open_unless_required() {
        let gate = CatchUpGate::default();
        assert!(gate.is_open(None).await);
        gate.require();
        assert!(!gate.is_open(None).await);
    }

    #[test]
    fn follower_waits_for_the_leaders_commit() {
        let gate = CatchUpGate::default();
        assert!(!gate.follower_caught_up(Some(100)), "no leader heard yet");

        // A new leader that has not committed in its own term yet.
        gate.observe_leader_commit(3, Some(log_id(2, 5)));
        assert!(!gate.follower_caught_up(Some(100)));

        gate.observe_leader_commit(3, Some(log_id(3, 10)));
        assert!(!gate.follower_caught_up(Some(9)));
        assert!(gate.follower_caught_up(Some(10)));

        // The target stays put, so a busy leader cannot outrun the node.
        gate.observe_leader_commit(3, Some(log_id(3, 50)));
        assert!(gate.follower_caught_up(Some(10)));
    }
}
