//! How far this node has applied the replicated log, and the drops it has
//! applied, as the write paths read them.

/// What a write path needs to know about the applied Raft log.
pub trait AppliedLog: Send + Sync {
    /// The Raft index this node has applied; 0 without Raft. A write being
    /// replicated follows every schema change up to it.
    fn applied_index(&self) -> u64;

    /// Whether `measurement` was dropped after a write this node accepted at
    /// `applied_index`. False without a record or for index 0 (unknown).
    fn measurement_dropped_after(
        &self,
        database: &str,
        rp: &str,
        measurement: &str,
        applied_index: u64,
    ) -> bool;

    /// Remove from `points` those a `DELETE` or `DROP SERIES` covers that was
    /// applied after a write this node accepted at `applied_index`. Removes
    /// nothing without a record or for index 0 (unknown).
    fn remove_deleted(
        &self,
        database: &str,
        rp: &str,
        points: &mut Vec<crate::domain::point::Point>,
        applied_index: u64,
    );
}
