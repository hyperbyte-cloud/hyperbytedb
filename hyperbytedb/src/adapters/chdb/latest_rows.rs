//! Each series' newest row, kept beside a fact table while "the last point of
//! every series" is being asked of it.
//!
//! The latest-row table of [`fact_extras`](super::fact_extras) has each
//! series' newest *time*; the values still came from the fact table. Once
//! merges have joined a day into one part, each series' newest row sits in a
//! granule of its own, so reading them read the whole day: TSBS `lastpoint`
//! on n3 (4,000 hosts, 35M rows, 4 clients) went from 77 ms just after the
//! load to 2.5 s.
//!
//! `<fact>__hb_latest_rows` holds those rows. It is a cache: built by the
//! first such query, fed by every insert after that, and no longer fed once
//! nobody has asked for [`IDLE`]. A table nobody asks this of pays nothing.
//! It belongs to one process, and whatever could make it wrong (a DELETE, a
//! new column, a restart) only forgets it, for the next query to rebuild.

use std::time::{Duration, Instant};

use arrow::array::UInt32Array;
use arrow::record_batch::RecordBatch;
use parking_lot::Mutex;

use crate::error::HyperbytedbError;

/// Most series a table may have. An insert adds one row per series it holds,
/// so past this the feeding costs ingest more than the query is worth: about
/// 12% when every row of a batch is another series.
pub const MAX_SERIES: usize = 10_000;
/// Stop feeding a table not read for this long.
const IDLE: Duration = Duration::from_secs(3600);
/// Wait this long after a build that could not be used.
const RETRY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct State {
    /// When the table was last read; `None` while it may not be.
    read: Option<Instant>,
    /// Raised by [`LatestRows::forget`]: a build that began before does not
    /// count.
    epoch: u64,
    failed: Option<Instant>,
}

pub struct LatestRows {
    /// Quoted table name.
    pub table: String,
    state: Mutex<State>,
}

impl LatestRows {
    pub fn new(table: String) -> Self {
        Self {
            table,
            state: Mutex::default(),
        }
    }

    /// The table, when queries may read it.
    pub fn for_read(&self) -> Option<String> {
        let mut s = self.state.lock();
        s.read.as_mut().map(|at| {
            *at = Instant::now();
            self.table.clone()
        })
    }

    /// Whether inserts must feed the table. `series` is how many the fact
    /// table has.
    pub fn wants_rows(&self, series: usize) -> bool {
        let mut s = self.state.lock();
        if s.read
            .is_some_and(|at| at.elapsed() > IDLE || series > MAX_SERIES)
        {
            s.read = None;
        }
        s.read.is_some()
    }

    /// Stop using the table until it is built again.
    pub fn forget(&self) {
        let mut s = self.state.lock();
        s.read = None;
        s.epoch += 1;
    }

    /// The epoch to hand to [`Self::built`], or `None` when the table is
    /// there already or a build failed just now.
    pub fn begin_build(&self) -> Option<u64> {
        let s = self.state.lock();
        let wait = s.failed.is_some_and(|at| at.elapsed() < RETRY);
        (s.read.is_none() && !wait).then_some(s.epoch)
    }

    pub fn built(&self, epoch: u64, usable: bool) {
        let mut s = self.state.lock();
        s.failed = (!usable).then(Instant::now);
        if usable && s.epoch == epoch {
            s.read = Some(Instant::now());
        }
    }
}

/// An empty table with the fact table's columns. Of two rows of a series the
/// later time is kept, and of two at one time the one inserted last: it has
/// the fields of both, merged in by screening.
pub fn build_create_sql(rows: &str, fact: &str) -> String {
    format!(
        "CREATE TABLE {rows} AS {fact} ENGINE = ReplacingMergeTree(`time`) ORDER BY `series_id`"
    )
}

/// Every fact row at its series' newest time. `optimize_on_insert = 0` keeps
/// two rows of one key apart, for the count that follows to see.
pub fn build_fill_sql(rows: &str, fact: &str, latest: &str) -> String {
    format!(
        "INSERT INTO {rows} SELECT * FROM {fact} WHERE (`series_id`, `time`) IN \
         (SELECT `series_id`, max(`time`) FROM {latest} GROUP BY `series_id`) \
         SETTINGS optimize_on_insert = 0"
    )
}

/// The rows of `batch` at the newest time the batch has for their series.
pub fn newest_rows(
    batch: &RecordBatch,
    keys: &[(u64, i64)],
) -> Result<RecordBatch, HyperbytedbError> {
    let mut newest: std::collections::HashMap<u64, (i64, u32)> = std::collections::HashMap::new();
    for (i, &(sid, time)) in (0u32..).zip(keys) {
        let at = newest.entry(sid).or_insert((time, i));
        if time >= at.0 {
            *at = (time, i);
        }
    }
    let mut rows: Vec<u32> = newest.into_values().map(|(_, i)| i).collect();
    rows.sort_unstable();
    arrow::compute::take_record_batch(batch, &UInt32Array::from(rows))
        .map_err(|e| HyperbytedbError::Internal(format!("newest rows: {e}").into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn a_batch_gives_one_row_per_series() {
        let keys = [(7, 10), (8, 5), (7, 30), (7, 20), (8, 4)];
        let col = UInt32Array::from(vec![0, 1, 2, 3, 4]);
        let batch = RecordBatch::try_from_iter([("i", Arc::new(col) as _)]).unwrap();
        let out = newest_rows(&batch, &keys).unwrap();
        let want =
            RecordBatch::try_from_iter([("i", Arc::new(UInt32Array::from(vec![1, 2])) as _)])
                .unwrap();
        assert_eq!(out, want);
    }

    #[test]
    fn a_build_overtaken_by_a_forget_is_not_used() {
        let r = LatestRows::new("`t`".into());
        let epoch = r.begin_build().unwrap();
        r.forget();
        r.built(epoch, true);
        assert_eq!(r.for_read(), None);
        r.built(r.begin_build().unwrap(), true);
        assert_eq!(r.for_read().as_deref(), Some("`t`"));
        assert!(r.begin_build().is_none(), "already there");
        assert!(r.wants_rows(MAX_SERIES));
        assert!(!r.wants_rows(MAX_SERIES + 1));
        assert_eq!(r.for_read(), None, "too many series");
    }

    #[test]
    fn a_failed_build_is_not_repeated_at_once() {
        let r = LatestRows::new("`t`".into());
        r.built(r.begin_build().unwrap(), false);
        assert_eq!(r.for_read(), None);
        assert!(r.begin_build().is_none());
    }
}
