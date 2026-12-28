//! A voter that comes back with an empty Raft store.
//!
//! Replacing a pod's volume (its PVC deleted, the pod recreated) brings a
//! node back under its old id with no vote and no log, while the voters
//! still list it. It no longer knows whose candidacy it granted, so it could
//! grant a second one in a term it already voted in, and it no longer holds
//! entries it acknowledged. Raft assumes neither happens. Nothing else
//! catches it: the operator sees a member it knows and sends no add-node.
//!
//! So a node whose Raft store opened empty is *suspect*, except node 1
//! forming a new cluster, until a leader tells it that it is a learner in
//! the current membership. While suspect it grants no votes, and
//! `/cluster/raft/metrics` reports `lost_raft_state: true`. The leader runs
//! `composition::lost_raft_state::run_lost_raft_state_reset`: it tells a suspect learner it is admitted,
//! and removes a suspect voter and adds it back as a learner, then makes it
//! a voter again once it has caught up.
//!
//! A new node is a learner before it is a voter, so it is admitted without a
//! reset. add-node promotes at once, so it admits the node itself first.
//!
//! One exception keeps a two-voter cluster alive: with no leader, the other
//! voter admits it directly ([`lone_partner`]), since it holds everything
//! committed and is the only candidate.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::ports::http_client::PeerHttpClient;

/// Whether this node's Raft state is suspect (see the module docs). Shared
/// by the Raft startup, the vote handler and the admission handler.
#[derive(Clone, Debug, Default)]
pub struct LostRaftState(Arc<AtomicBool>);

impl LostRaftState {
    pub fn is_suspect(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    pub fn set_suspect(&self, suspect: bool) {
        self.0.store(suspect, Ordering::SeqCst);
    }
}

/// Whether a node whose Raft store opened `store_empty` starts suspect.
/// Node 1 forming a new cluster (`forms_cluster`) is empty by design.
#[must_use]
pub fn starts_suspect(store_empty: bool, forms_cluster: bool) -> bool {
    store_empty && !forms_cluster
}

/// The parts of the leader's Raft metrics the decisions below read.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RaftView {
    /// A membership change is under way (a joint configuration).
    pub(crate) changing: bool,
    pub(crate) voters: BTreeSet<u64>,
    /// Every member, voter or learner, and its address.
    pub(crate) members: BTreeMap<u64, String>,
    /// The highest log index each follower is known to hold.
    pub(crate) matched: BTreeMap<u64, u64>,
}

/// How long one probe or notice waits on one member.
pub(crate) const PEER_TIMEOUT: Duration = Duration::from_secs(2);

/// What one pass does.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Pass {
    /// Suspect learners: tell them they are admitted.
    pub(crate) admit: BTreeSet<u64>,
    /// Suspect voters: remove, then add back as learners.
    pub(crate) reset: BTreeSet<u64>,
}

/// Plan one pass from the leader's metrics and the members that report
/// themselves suspect.
///
/// A voter is reset only when the previous pass also saw it suspect, so an
/// add-node that promotes at once has a pass to admit the node itself.
/// `seen` carries the suspect voters between passes; start it empty and
/// clear it when leadership is lost. Nothing is done while a membership
/// change is under way, or to the only voter.
pub(crate) fn plan(
    raft: &RaftView,
    suspects: &BTreeSet<u64>,
    seen: &mut BTreeSet<u64>,
    self_id: u64,
) -> Pass {
    if raft.changing {
        seen.clear();
        return Pass::default();
    }
    let voters = &raft.voters;
    seen.retain(|id| suspects.contains(id) && voters.contains(id));
    let mut pass = Pass::default();
    for &id in suspects {
        if id == self_id || !raft.members.contains_key(&id) {
            continue;
        }
        if !voters.contains(&id) {
            pass.admit.insert(id);
        } else if voters.len() > 1 && !seen.insert(id) {
            pass.reset.insert(id);
        }
    }
    for id in &pass.reset {
        seen.remove(id);
    }
    pass
}

/// The learners this leader reset that are ready to be voters again: no
/// longer suspect, and caught up to the log as it ended when they were added
/// back. `readding` maps each to that log index; it forgets a node once it
/// is a voter or no longer a member. (Static-peer formation has finished by
/// then, so nothing else would promote them.)
pub(crate) fn ready_to_promote(
    raft: &RaftView,
    readding: &mut BTreeMap<u64, u64>,
    suspects: &BTreeSet<u64>,
) -> BTreeSet<u64> {
    if raft.changing {
        return BTreeSet::new();
    }
    readding.retain(|id, _| raft.members.contains_key(id) && !raft.voters.contains(id));
    readding
        .iter()
        .filter(|(id, target)| {
            !suspects.contains(id) && raft.matched.get(id).is_some_and(|m| m >= *target)
        })
        .map(|(id, _)| *id)
        .collect()
}

/// The other voter, and its address, when this node is one of exactly two.
///
/// With two voters every committed entry is on both, so if the other lost
/// its Raft state this node holds everything committed, and it is the only
/// candidate the other could elect. Its vote is then safe, and without it
/// neither can be elected: a leader that was replaced left the survivor
/// unable to win. Not during a membership change.
pub(crate) fn lone_partner(raft: &RaftView, self_id: u64) -> Option<(u64, String)> {
    if raft.changing || raft.voters.len() != 2 || !raft.voters.contains(&self_id) {
        return None;
    }
    let other = *raft.voters.iter().find(|id| **id != self_id)?;
    let addr = raft.members.get(&other)?.clone();
    Some((other, addr))
}

/// Tell the node at `addr` that it is a learner in the current membership,
/// so it votes again. Best effort: a node that misses it is told again on
/// the leader's next pass.
pub async fn notify_admitted(client: &PeerHttpClient, addr: &str) -> bool {
    match client
        .post(format!("http://{addr}/internal/raft/admitted"))
        .timeout(PEER_TIMEOUT)
        .send()
        .await
    {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

/// Whether the member at `addr` reports that it lost its Raft state.
/// Unreachable, or a version that does not report it, counts as no.
pub(crate) async fn reports_lost_state(client: &PeerHttpClient, addr: &str) -> bool {
    let Ok(resp) = client
        .get(format!("http://{addr}/cluster/raft/metrics"))
        .timeout(PEER_TIMEOUT)
        .send()
        .await
    else {
        return false;
    };
    let Ok(v) = resp.json::<serde_json::Value>().await else {
        return false;
    };
    v.get("lost_raft_state")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(v: &[u64]) -> BTreeSet<u64> {
        v.iter().copied().collect()
    }

    fn metrics(voters: &[u64], learners: &[u64]) -> RaftView {
        RaftView {
            changing: false,
            voters: ids(voters),
            members: voters
                .iter()
                .chain(learners)
                .map(|id| (*id, format!("n{id}")))
                .collect(),
            matched: BTreeMap::new(),
        }
    }

    #[test]
    fn only_node_1_forming_a_cluster_starts_empty_and_trusted() {
        assert!(!starts_suspect(true, true));
        assert!(starts_suspect(true, false));
        assert!(!starts_suspect(false, false));
    }

    /// A voter replaced on an empty volume is reset on the second pass that
    /// sees it, not the first: add-node may still be admitting it.
    #[test]
    fn a_suspect_voter_is_reset_on_the_second_pass() {
        let m = metrics(&[1, 2, 3], &[]);
        let mut seen = BTreeSet::new();
        assert_eq!(plan(&m, &ids(&[3]), &mut seen, 1), Pass::default());
        assert_eq!(
            plan(&m, &ids(&[3]), &mut seen, 1),
            Pass {
                admit: ids(&[]),
                reset: ids(&[3])
            }
        );
        assert!(seen.is_empty(), "a reset starts the count over");
    }

    /// Once a learner, it is told it is admitted, so it votes again and the
    /// stranded learner promotion can make it a voter.
    #[test]
    fn a_suspect_learner_is_admitted_at_once() {
        let m = metrics(&[1, 2], &[3]);
        let mut seen = BTreeSet::new();
        assert_eq!(
            plan(&m, &ids(&[3]), &mut seen, 1),
            Pass {
                admit: ids(&[3]),
                reset: ids(&[])
            }
        );
    }

    /// A voter admitted between passes (add-node told it) is not reset.
    #[test]
    fn a_voter_no_longer_suspect_is_forgotten() {
        let m = metrics(&[1, 2, 3], &[]);
        let mut seen = BTreeSet::new();
        plan(&m, &ids(&[3]), &mut seen, 1);
        assert_eq!(plan(&m, &ids(&[]), &mut seen, 1), Pass::default());
        assert_eq!(plan(&m, &ids(&[3]), &mut seen, 1), Pass::default());
    }

    #[test]
    fn nothing_during_a_membership_change_or_to_the_only_voter() {
        let mut seen = BTreeSet::new();
        let only = metrics(&[1], &[]);
        for _ in 0..2 {
            assert_eq!(plan(&only, &ids(&[1]), &mut seen, 2), Pass::default());
        }
        let joint = RaftView {
            changing: true,
            ..metrics(&[1, 2, 3], &[])
        };
        for _ in 0..2 {
            assert_eq!(plan(&joint, &ids(&[3]), &mut seen, 1), Pass::default());
        }
    }

    /// The leader never resets itself, nor a node that is not a member.
    #[test]
    fn not_the_leader_nor_a_stranger() {
        let m = metrics(&[1, 2, 3], &[]);
        let mut seen = BTreeSet::new();
        for _ in 0..2 {
            assert_eq!(plan(&m, &ids(&[1, 9]), &mut seen, 1), Pass::default());
        }
    }

    /// A reset node is promoted once it is admitted and has replicated the
    /// log as it ended when it was added back.
    #[test]
    fn a_reset_learner_is_promoted_once_admitted_and_caught_up() {
        let mut m = metrics(&[1, 2], &[3]);
        m.matched = BTreeMap::from([(2, 9), (3, 4)]);
        let mut readding = BTreeMap::from([(3, 7)]);
        assert!(
            ready_to_promote(&m, &mut readding, &ids(&[])).is_empty(),
            "behind"
        );
        m.matched = BTreeMap::from([(2, 9), (3, 7)]);
        assert!(
            ready_to_promote(&m, &mut readding, &ids(&[3])).is_empty(),
            "still suspect"
        );
        assert_eq!(ready_to_promote(&m, &mut readding, &ids(&[])), ids(&[3]));
        let promoted = metrics(&[1, 2, 3], &[]);
        assert!(ready_to_promote(&promoted, &mut readding, &ids(&[])).is_empty());
        assert!(readding.is_empty(), "forgotten once a voter");
    }

    #[test]
    fn the_partner_is_only_the_other_of_exactly_two_voters() {
        let two = metrics(&[1, 2], &[3]);
        assert_eq!(lone_partner(&two, 1), Some((2, "n2".into())));
        assert_eq!(lone_partner(&two, 3), None, "a learner is not a voter");
        assert_eq!(lone_partner(&metrics(&[1, 2, 3], &[]), 1), None);
        assert_eq!(lone_partner(&metrics(&[1], &[]), 1), None);
    }
}
