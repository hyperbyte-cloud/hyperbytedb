//! Databases and measurements this node has applied a drop for, and the
//! deletes it has applied, by Raft log index: a write taken before one must
//! not be stored after it.

use serde::{Deserialize, Serialize};

use crate::domain::cluster::delete_condition::DeleteCondition;
use crate::domain::point::Point;
use crate::domain::wal::{DeleteMarker, WalEntry};

/// Deletes the Raft state machine keeps. It is serialized with every applied
/// entry, so the number is bounded: past it the oldest go, and a write older
/// than those is stored when it arrives late.
const RECORDED_DELETES_MAX: usize = 256;

/// A `DELETE` or `DROP SERIES` this node has applied.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordedDelete {
    /// Raft log index.
    pub index: u64,
    pub database: String,
    pub rp: String,
    /// `None` for a `DROP SERIES` without `FROM`.
    pub measurement: Option<String>,
    pub predicate_sql: String,
    pub condition: DeleteCondition,
}

impl RecordedDelete {
    fn is_on(&self, database: &str, rp: &str) -> bool {
        self.database == database && self.rp == rp
    }

    fn covers(&self, point: &Point) -> bool {
        match &self.measurement {
            Some(m) => *m == point.measurement && self.condition.matches(point),
            None => self.condition.tags_present(point) && self.condition.matches(point),
        }
    }

    /// Whether `marker` is this delete as it ran on one measurement here.
    fn ran_as(&self, marker: &DeleteMarker) -> bool {
        self.is_on(&marker.database, &marker.retention_policy)
            && match &self.measurement {
                Some(m) => *m == marker.measurement && self.predicate_sql == marker.predicate,
                // The tag condition, wrapped in the measurement's series lookup.
                None => marker
                    .predicate
                    .strip_suffix(')')
                    .is_some_and(|p| p.ends_with(&format!(" WHERE {}", self.predicate_sql))),
            }
    }
}

/// Add `delete` to `all`, oldest first.
pub fn record_delete(all: &mut Vec<RecordedDelete>, delete: RecordedDelete) {
    // The same delete again covers everything the earlier one did.
    all.retain(|d| {
        !(d.is_on(&delete.database, &delete.rp)
            && d.measurement == delete.measurement
            && d.predicate_sql == delete.predicate_sql)
    });
    all.push(delete);
    let excess = all.len().saturating_sub(RECORDED_DELETES_MAX);
    all.drain(..excess);
}

/// Key of the dropped-measurements map.
#[must_use]
pub fn measurement_key(database: &str, rp: &str, measurement: &str) -> String {
    format!("{database}\0{rp}\0{measurement}")
}

/// The Raft state machine's dropped databases and measurements, shared with
/// the replication handlers.
#[derive(Debug, Clone, Default)]
pub struct DroppedDatabases(
    std::sync::Arc<std::sync::RwLock<std::collections::BTreeMap<String, u64>>>,
    std::sync::Arc<std::sync::RwLock<std::collections::BTreeMap<String, u64>>>,
    std::sync::Arc<std::sync::RwLock<Vec<RecordedDelete>>>,
    std::sync::Arc<tokio::sync::Mutex<()>>,
);

impl DroppedDatabases {
    pub fn replace(&self, all: &std::collections::BTreeMap<String, u64>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = all.clone();
    }

    pub fn replace_measurements(&self, all: &std::collections::BTreeMap<String, u64>) {
        *self.1.write().unwrap_or_else(|e| e.into_inner()) = all.clone();
    }

    pub fn replace_deletes(&self, all: &[RecordedDelete]) {
        *self.2.write().unwrap_or_else(|e| e.into_inner()) = all.to_vec();
    }

    /// Remove from `points` those a delete covers that was applied after a
    /// write whose origin had applied `applied_index`. Same contract as
    /// [`Self::dropped_after`].
    pub fn remove_deleted(
        &self,
        database: &str,
        rp: &str,
        points: &mut Vec<Point>,
        applied_index: u64,
    ) {
        if applied_index == 0 {
            return;
        }
        let deletes = self.2.read().unwrap_or_else(|e| e.into_inner());
        let later: Vec<&RecordedDelete> = deletes
            .iter()
            .filter(|d| d.index > applied_index && d.is_on(database, rp))
            .collect();
        if !later.is_empty() {
            points.retain(|p| !later.iter().any(|d| d.covers(p)));
        }
    }

    /// [`Self::remove_deleted`] for one point.
    #[must_use]
    pub fn is_deleted(&self, database: &str, rp: &str, point: &Point, applied_index: u64) -> bool {
        applied_index != 0
            && self
                .2
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .any(|d| d.index > applied_index && d.is_on(database, rp) && d.covers(point))
    }

    /// Remove from this node's own WAL `entries` the points a delete has
    /// removed here since: `markers` say up to which entry each one did. A
    /// peer that catches up from the entries would bring them back.
    pub fn remove_deleted_here(&self, entries: &mut [(u64, WalEntry)], markers: &[DeleteMarker]) {
        let deletes = self.2.read().unwrap_or_else(|e| e.into_inner());
        for marker in markers {
            let Some(delete) = deletes.iter().find(|d| d.ran_as(marker)) else {
                continue;
            };
            for (seq, entry) in entries.iter_mut() {
                if *seq <= marker.flushed_through
                    && delete.is_on(&entry.database, &entry.retention_policy)
                {
                    entry
                        .points
                        .retain(|p| p.measurement != marker.measurement || !delete.covers(p));
                }
            }
        }
    }

    /// Held by a drop or delete while it removes rows, after it is recorded
    /// here, and by a copy of a peer's stored rows from its check against
    /// what is recorded until they are stored. Those rows skip the WAL, whose
    /// flush a delete waits for: without this one could remove its rows
    /// between the check and the insert.
    pub async fn row_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.3.clone().lock_owned().await
    }

    pub fn record(&self, database: &str, index: u64) {
        let mut map = self.0.write().unwrap_or_else(|e| e.into_inner());
        map.insert(database.to_string(), index);
    }

    pub fn record_measurement(&self, database: &str, rp: &str, measurement: &str, index: u64) {
        let mut map = self.1.write().unwrap_or_else(|e| e.into_inner());
        map.insert(measurement_key(database, rp, measurement), index);
    }

    /// Whether `measurement` was dropped after a write whose origin had
    /// applied `applied_index`. Same contract as [`Self::dropped_after`].
    #[must_use]
    pub fn measurement_dropped_after(
        &self,
        database: &str,
        rp: &str,
        measurement: &str,
        applied_index: u64,
    ) -> bool {
        if applied_index == 0 {
            return false;
        }
        let map = self.1.read().unwrap_or_else(|e| e.into_inner());
        map.get(&measurement_key(database, rp, measurement))
            .is_some_and(|&d| d > applied_index)
    }

    /// Whether any measurement drop is recorded (the apply worker skips its
    /// per-point check when none is).
    #[must_use]
    pub fn has_measurement_drops(&self) -> bool {
        !self.1.read().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// Whether `database` was dropped after a write whose origin had applied
    /// `applied_index`: the drop purged that write at its origin, so a replica
    /// that applied the drop first must not store it. False for 0 (unknown).
    #[must_use]
    pub fn dropped_after(&self, database: &str, applied_index: u64) -> bool {
        let map = self.0.read().unwrap_or_else(|e| e.into_inner());
        applied_index != 0 && map.get(database).is_some_and(|&d| d > applied_index)
    }
}

#[cfg(test)]
mod dropped_tests {
    use super::DroppedDatabases;

    #[test]
    fn only_writes_taken_before_a_drop_are_dropped() {
        let dropped = DroppedDatabases::default();
        dropped.record("db", 10);
        assert!(dropped.dropped_after("db", 9));
        assert!(!dropped.dropped_after("db", 10));
        assert!(!dropped.dropped_after("db", 11));
        assert!(!dropped.dropped_after("db", 0));
        assert!(!dropped.dropped_after("other", 9));
    }

    #[test]
    fn only_points_taken_before_a_measurement_drop_are_dropped() {
        let dropped = DroppedDatabases::default();
        assert!(!dropped.has_measurement_drops());
        dropped.record_measurement("db", "rp", "cpu", 10);
        assert!(dropped.has_measurement_drops());
        assert!(dropped.measurement_dropped_after("db", "rp", "cpu", 9));
        // Taken at or after the drop: stored.
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 10));
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 11));
        // Unknown origin index: stored.
        assert!(!dropped.measurement_dropped_after("db", "rp", "cpu", 0));
        // Other measurements, retention policies and databases are untouched.
        assert!(!dropped.measurement_dropped_after("db", "rp", "mem", 9));
        assert!(!dropped.measurement_dropped_after("db", "other", "cpu", 9));
        assert!(!dropped.measurement_dropped_after("other", "rp", "cpu", 9));
    }

    fn delete(index: u64, measurement: Option<&str>, host: &str) -> super::RecordedDelete {
        let sql = format!("DELETE FROM cpu WHERE host = '{host}'");
        let crate::timeseriesql::ast::Statement::Delete(del) =
            crate::timeseriesql::parse(&sql).unwrap().remove(0)
        else {
            panic!("not a delete");
        };
        super::RecordedDelete {
            index,
            database: "db".into(),
            rp: "rp".into(),
            measurement: measurement.map(Into::into),
            predicate_sql: format!("\"host\" = '{host}'"),
            condition: super::DeleteCondition::checked(del.condition.as_ref(), 0).unwrap(),
        }
    }

    fn points() -> Vec<super::Point> {
        crate::application::line_protocol::parse_line_body_to_points(
            b"cpu,host=a v=1 1\ncpu,host=b v=1 1\nmem,host=a v=1 1\nmem v=1 1",
            None,
        )
        .unwrap()
    }

    fn left(points: &[super::Point]) -> Vec<String> {
        points
            .iter()
            .map(|p| format!("{}/{}", p.measurement, p.tags.get("host").map_or("", |v| v)))
            .collect()
    }

    #[test]
    fn only_points_taken_before_a_delete_that_covers_them_are_removed() {
        let after = |measurement, db: &str, applied_index| {
            let dropped = DroppedDatabases::default();
            dropped.replace_deletes(&[delete(10, measurement, "a")]);
            let mut p = points();
            dropped.remove_deleted(db, "rp", &mut p, applied_index);
            left(&p)
        };
        assert_eq!(after(Some("cpu"), "db", 9), ["cpu/b", "mem/a", "mem/"]);
        // DROP SERIES without FROM: every measurement that has the tag.
        assert_eq!(after(None, "db", 9), ["cpu/b", "mem/"]);
        // Taken at or after the delete, of unknown index, or elsewhere.
        for (db, index) in [("db", 10), ("db", 11), ("db", 0), ("other", 9)] {
            assert_eq!(after(Some("cpu"), db, index).len(), 4, "{db} {index}");
        }
    }

    #[test]
    fn a_wal_entry_served_to_a_peer_has_no_points_deleted_since() {
        let dropped = DroppedDatabases::default();
        dropped.replace_deletes(&[delete(10, Some("cpu"), "a"), delete(11, None, "b")]);
        let marker = |predicate: &str| super::DeleteMarker {
            flushed_through: 5,
            database: "db".into(),
            retention_policy: "rp".into(),
            measurement: "cpu".into(),
            predicate: predicate.into(),
        };
        let entry = || super::WalEntry {
            database: "db".into(),
            retention_policy: "rp".into(),
            points: points(),
            origin_node_id: 1,
            version: 1,
        };
        let served = |markers: &[super::DeleteMarker]| {
            let mut entries = vec![(5, entry()), (6, entry())];
            dropped.remove_deleted_here(&mut entries, markers);
            // Written after the delete: untouched.
            assert_eq!(entries[1].1.points.len(), 4);
            left(&entries[0].1.points)
        };
        assert_eq!(
            served(&[marker("\"host\" = 'a'")]),
            ["cpu/b", "mem/a", "mem/"]
        );
        assert_eq!(
            served(&[marker(
                "`series_id` IN (SELECT `series_id` FROM `s` WHERE \"host\" = 'b')"
            )]),
            ["cpu/a", "mem/a", "mem/"]
        );
        assert_eq!(served(&[marker("another delete")]).len(), 4);
    }

    #[test]
    fn a_repeated_delete_replaces_the_earlier_one_and_the_oldest_go_first() {
        let mut all = Vec::new();
        super::record_delete(&mut all, delete(1, Some("cpu"), "a"));
        super::record_delete(&mut all, delete(2, Some("cpu"), "b"));
        super::record_delete(&mut all, delete(3, Some("cpu"), "a"));
        assert_eq!(all.iter().map(|d| d.index).collect::<Vec<_>>(), [2, 3]);
        for i in 0..super::RECORDED_DELETES_MAX as u64 {
            super::record_delete(&mut all, delete(10 + i, Some("cpu"), &format!("h{i}")));
        }
        assert_eq!(all.len(), super::RECORDED_DELETES_MAX);
        assert_eq!(all[0].index, 10);
    }
}
