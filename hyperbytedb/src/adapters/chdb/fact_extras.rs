//! Per fact table: a latest-row table, and a log of where overwrites are.
//!
//! **Latest rows.** `<fact>__hb_latest` holds each series' newest `time`,
//! kept in step with every insert by a materialized view. "The last point of
//! every series" takes those times from it instead of a pass over the fact
//! table's whole time column (TSBS `lastpoint` on 4,000 hosts spent 250 of
//! its 340 ms of CPU there), and screening (below) starts from them. A table
//! that existed before is backfilled once; until a table is complete
//! (`comment = 'hb:ready'`) queries do not use it.
//!
//! **Overwrites.** A fact table is `ReplacingMergeTree`: two writes of one
//! `(series_id, time)` are two rows until a merge, so every read used to
//! deduplicate, and the dedup was most of a large query's cost (TSBS
//! `double-groupby-1`: 1.25 s of CPU with it, 0.87 s without). Here each
//! insert is screened instead: a row whose key may already be stored is
//! looked up, and if it is, its time is logged in `<fact>__hb_overwrites`
//! before the insert. Reads deduplicate only those times. The lookup also
//! merges the stored row's fields into the new one, so the row a merge
//! keeps has every field: merges used to drop the fields of an earlier
//! write that the later one lacked.
//!
//! **Field versions.** A merged row holds fields from several writes, and
//! each keeps the `ingest_seq` of the write that set it in
//! [`FIELD_SEQS`] (when it is not the row's own). Merges and reads compare
//! fields by these, so the newest write of each field wins whatever order
//! the writes arrive in: replicas that apply the same writes in different
//! orders store the same values.
//!
//! A key may be stored only if its time is at or below the newest time
//! inserted for its series (the watermark), and, when the time is recent,
//! only if it is in a Bloom filter of recently inserted keys. Concurrent
//! clients deliver a series out of order by a batch or two all the time;
//! the filter keeps those from being looked up.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, AsArray, UInt64Array};
use arrow::datatypes::{Int64Type, TimestampNanosecondType, UInt64Type};
use arrow::record_batch::RecordBatch;
use metrics::counter;

use crate::adapters::chdb::latest_rows::{self, LatestRows, MAX_SERIES};
use crate::adapters::chdb::session::SharedSession;
use crate::domain::chdb_naming::{
    FIELD_SEQS, field_seq_sql, latest_mv_prefix, quote_backticks, unquoted_latest_rows_table_name,
    unquoted_latest_table_name, unquoted_overwrites_table_name, unquoted_table_name,
};
use crate::error::HyperbytedbError;
pub use crate::ports::points_sink::FactReadState;

/// Comment marking a latest-row table complete.
const READY: &str = "hb:ready";
/// Watermarks held per table; past this they are all dropped and looked up
/// again as series come.
const MAX_WATERMARKS: usize = 4_000_000;
/// Keys a Bloom generation is sized for at first, and the bounds it adapts
/// in: 2^18 keys is 768 KB, 2^23 is 24 MB.
const BLOOM_MIN_KEYS: usize = 1 << 18;
const BLOOM_MAX_KEYS: usize = 1 << 23;
/// A full generation is replaced; one that filled in less than this sizes
/// the next for twice as many keys, so two generations cover at least about
/// this long once ingest is steady.
const BLOOM_GENERATION: Duration = Duration::from_secs(10);
/// Keys per lookup query: each is up to about 66 bytes of SQL (its tuple
/// and its series id), and a query is capped at 256 KB.
const LOOKUP_CHUNK: usize = 2_500;
/// Overwritten times further apart than this are logged as separate ranges.
const WINDOW_GAP_NS: i64 = 3_600_000_000_000;

#[derive(Default)]
pub struct FactExtras {
    tables: parking_lot::Mutex<HashMap<String, Arc<TableExtras>>>,
}

impl FactExtras {
    pub fn table(&self, db: &str, rp: &str, measurement: &str) -> Arc<TableExtras> {
        let fact = unquoted_table_name(db, rp, measurement)
            .as_str()
            .to_string();
        self.tables
            .lock()
            .entry(fact)
            .or_insert_with(|| Arc::new(TableExtras::new(db, rp, measurement)))
            .clone()
    }

    fn existing(&self, db: &str, rp: &str, measurement: &str) -> Option<Arc<TableExtras>> {
        let fact = unquoted_table_name(db, rp, measurement);
        self.tables.lock().get(fact.as_str()).cloned()
    }

    /// See [`TableExtras::prepare_reads`].
    pub async fn prepare_reads(&self, session: &dyn ExtrasSql, db: &str, rp: &str, m: &str) {
        self.table(db, rp, m).prepare_reads(session).await;
    }

    /// See [`TableExtras::prepare_latest_rows`]. Inserts wait for the build,
    /// so it misses none; clients do not, as their writes end at the WAL.
    pub async fn prepare_latest_rows(&self, session: &dyn ExtrasSql, db: &str, rp: &str, m: &str) {
        let t = self.table(db, rp, m);
        if t.rows.begin_build().is_none() {
            return;
        }
        let _gate = t.gate.write().await;
        let Some(epoch) = t.rows.begin_build() else {
            return;
        };
        let started = Instant::now();
        let usable = t.prepare_latest_rows(session).await.unwrap_or_else(|e| {
            tracing::warn!(table = %t.fact, error = %e, "newest-row table not built; last-point queries read the fact table");
            false
        });
        tracing::debug!(table = %t.fact, usable, elapsed = ?started.elapsed(), "newest-row table build");
        t.rows.built(epoch, usable);
    }

    /// See [`FactReadState`]. Empty for a table this process has neither
    /// written nor [prepared for reads](Self::prepare_reads).
    pub fn read_state(&self, db: &str, rp: &str, measurement: &str) -> FactReadState {
        self.existing(db, rp, measurement)
            .map(|t| t.read_state())
            .unwrap_or_default()
    }

    pub fn overwrite_generation(&self, db: &str, rp: &str, measurement: &str) -> Option<u64> {
        self.existing(db, rp, measurement)
            .map(|t| t.generation.load(Ordering::Acquire))
    }

    /// Forget a dropped measurement and drop its tables.
    pub async fn drop_tables(
        &self,
        session: &dyn ExtrasSql,
        db: &str,
        rp: &str,
        measurement: &str,
    ) -> Result<(), HyperbytedbError> {
        let fact = unquoted_table_name(db, rp, measurement);
        self.tables.lock().remove(fact.as_str());
        let t = TableExtras::new(db, rp, measurement);
        for mv in t.latest_views(session).await? {
            run(
                session,
                format!("DROP TABLE IF EXISTS {}", quote_backticks(&mv)),
            )
            .await?;
        }
        run(session, format!("DROP TABLE IF EXISTS {}", t.rows.table)).await?;
        run(session, format!("DROP TABLE IF EXISTS {}", t.latest)).await?;
        run(session, format!("DROP TABLE IF EXISTS {}", t.overwrites)).await
    }

    /// Before deleting rows by `predicate`: the latest-row table stops being
    /// used until [`Self::after_delete`] rebuilds it.
    pub async fn before_delete(&self, session: &dyn ExtrasSql, db: &str, rp: &str, m: &str) {
        let t = self.table(db, rp, m);
        let _g = t.gate.write().await;
        t.state.write().latest_ready = false;
        t.rows.forget();
        let _ = run(
            session,
            format!("ALTER TABLE {} MODIFY COMMENT 'hb:stale'", t.latest),
        )
        .await;
    }

    /// After deleting rows: rebuild the latest-row table from what is left.
    /// Rows inserted meanwhile reach it through its view.
    pub async fn after_delete(&self, session: &dyn ExtrasSql, db: &str, rp: &str, m: &str) {
        let t = self.table(db, rp, m);
        if let Err(e) = t.rebuild_latest(session).await {
            tracing::warn!(table = %t.fact, error = %e, "latest-row table rebuild failed; queries read the fact table");
        }
    }

    /// After deleting whole series: their latest rows go too.
    pub async fn delete_series_range(
        &self,
        session: &dyn ExtrasSql,
        db: &str,
        rp: &str,
        m: &str,
        range: &str,
    ) -> Result<(), HyperbytedbError> {
        let t = TableExtras::new(db, rp, m);
        let sql = format!(
            "ALTER TABLE {} DELETE WHERE {range} SETTINGS mutations_sync = 2",
            t.latest
        );
        match run(session, sql).await {
            Err(e) if is_unknown_table(&e.to_string()) => Ok(()),
            other => other,
        }
    }

    /// Tables with logged overwrites, for [`TableExtras::tidy_overwrites`].
    pub fn with_overwrites(&self) -> Vec<Arc<TableExtras>> {
        self.tables
            .lock()
            .values()
            .filter(|t| {
                t.state
                    .read()
                    .tracking
                    .as_ref()
                    .is_some_and(|tr| !tr.logged.is_empty())
            })
            .cloned()
            .collect()
    }
}

pub struct TableExtras {
    fact: String,
    fact_unquoted: String,
    latest: String,
    latest_unquoted: String,
    overwrites: String,
    mv_prefix: String,
    /// Held shared from an insert's screening until it is inserted, and
    /// exclusively to set up, rebuild, or retire logged ranges.
    pub gate: tokio::sync::RwLock<()>,
    /// Inserts screened and not yet stored, by the order they were screened
    /// in. A lookup waits for every one screened before it, so it sees their
    /// rows; inserts screened after it carry on. Taking the gate alone for
    /// each lookup stalled every insert behind it: on TSBS, about 40 of
    /// them cost 12% of ingest.
    in_flight: parking_lot::Mutex<InFlight>,
    landed: tokio::sync::Notify,
    state: parking_lot::RwLock<State>,
    /// Each series' newest row, while queries ask for it.
    rows: LatestRows,
    /// Bumped whenever an overwrite range is logged.
    generation: AtomicU64,
    /// [`Self::prepare_reads`] has run.
    reads_prepared: AtomicBool,
}

#[derive(Default)]
struct State {
    latest_ready: bool,
    /// Set up failed: nothing here is used until the process restarts.
    broken: bool,
    tracking: Option<Tracking>,
}

impl TableExtras {
    fn new(db: &str, rp: &str, measurement: &str) -> Self {
        let fact_unquoted = unquoted_table_name(db, rp, measurement)
            .as_str()
            .to_string();
        let latest_unquoted = unquoted_latest_table_name(db, rp, measurement)
            .as_str()
            .to_string();
        Self {
            fact: quote_backticks(&fact_unquoted),
            latest: quote_backticks(&latest_unquoted),
            overwrites: quote_backticks(
                unquoted_overwrites_table_name(db, rp, measurement).as_str(),
            ),
            mv_prefix: latest_mv_prefix(db, rp, measurement),
            fact_unquoted,
            latest_unquoted,
            gate: tokio::sync::RwLock::new(()),
            in_flight: parking_lot::Mutex::new(InFlight::default()),
            landed: tokio::sync::Notify::new(),
            state: parking_lot::RwLock::new(State::default()),
            rows: LatestRows::new(quote_backticks(
                unquoted_latest_rows_table_name(db, rp, measurement).as_str(),
            )),
            generation: AtomicU64::new(0),
            reads_prepared: AtomicBool::new(false),
        }
    }

    /// Stop using this table's extras until the process restarts: rows are
    /// about to be inserted unscreened. The latest-row table is marked stale
    /// so the next process does not trust the overwrite log either: it logs
    /// every stored day again, as for a table that predates screening.
    pub async fn disable(&self, session: &dyn ExtrasSql) {
        {
            let mut s = self.state.write();
            s.broken = true;
            s.latest_ready = false;
            s.tracking = None;
        }
        self.rows.forget();
        let _ = run(
            session,
            format!("ALTER TABLE {} MODIFY COMMENT 'hb:stale'", self.latest),
        )
        .await;
    }

    fn read_state(&self) -> FactReadState {
        let s = self.state.read();
        if s.broken || !s.latest_ready {
            return FactReadState::default();
        }
        FactReadState {
            latest: Some(self.latest.clone()),
            latest_rows: self.rows.for_read(),
            overwrites: s.tracking.as_ref().map(|t| {
                (
                    self.generation.load(Ordering::Acquire),
                    merged_windows(&t.logged),
                )
            }),
        }
    }

    /// For reads of a table this process has not written: load the
    /// overwrite log and the latest-row table the last process left, so
    /// reads deduplicate only the logged ranges instead of every range where
    /// parts overlap. Until the first write after a restart, TSBS queries
    /// over 17M rows took 0.7 s instead of 0.18 s (double-groupby) and 76 ms
    /// instead of 28 ms (lastpoint). The log is written before the rows it
    /// covers, so it covers everything stored.
    ///
    /// Runs once per table and process, and only for tables whose latest-row
    /// table is marked ready: one that predates screening or was marked
    /// stale needs a backfill, which is left to the first insert. A failure
    /// leaves the table as it was.
    pub async fn prepare_reads(&self, session: &dyn ExtrasSql) {
        if self.reads_prepared.load(Ordering::Acquire) || self.is_set_up() {
            return;
        }
        let _setup = self.gate.write().await;
        if self.reads_prepared.swap(true, Ordering::AcqRel) || self.is_set_up() || disabled() {
            return;
        }
        let ready = match self.latest_ready_on_disk(session).await {
            Ok(ready) => ready,
            Err(e) => {
                tracing::debug!(table = %self.fact, error = %e, "overwrite log not loaded for reads");
                return;
            }
        };
        if ready && let Err(e) = self.setup(session).await {
            tracing::warn!(table = %self.fact, error = %e, "overwrite log not loaded for reads; reads deduplicate overlapping parts until the first write");
        }
    }

    /// Build the table of each series' newest row ([`LatestRows`]) if it is
    /// not there, for the query about to read it. Left alone when the table
    /// has too many series, when this process does not screen its inserts,
    /// and when a user view on it keeps writes of one point unmerged: a
    /// series' newest point could then be several rows, of which the table
    /// keeps one.
    async fn prepare_latest_rows(&self, session: &dyn ExtrasSql) -> Result<bool, HyperbytedbError> {
        let usable = {
            let s = self.state.read();
            !s.broken
                && s.latest_ready
                && s.tracking
                    .as_ref()
                    .is_some_and(|t| t.complete && t.watermarks.len() <= MAX_SERIES)
        };
        if !usable || self.has_other_views(session).await? {
            return Ok(false);
        }
        let rows = &self.rows.table;
        run(session, format!("DROP TABLE IF EXISTS {rows}")).await?;
        run(session, latest_rows::build_create_sql(rows, &self.fact)).await?;
        run(
            session,
            latest_rows::build_fill_sql(rows, &self.fact, &self.latest),
        )
        .await?;
        let repeated = scalar_u64(
            session,
            &format!("SELECT count() - uniqExact(`series_id`) FROM {rows}"),
        )
        .await?;
        Ok(repeated == 0)
    }

    /// Feed `batch`, just stored, to the table of newest rows if queries use
    /// it. Called before the insert lands, so writes of one point arrive in
    /// the order they were merged. A failure only forgets the table.
    pub async fn feed_latest_rows<F, Fut>(&self, batch: &RecordBatch, insert: F)
    where
        F: FnOnce(String, RecordBatch) -> Fut,
        Fut: std::future::Future<Output = Result<(), HyperbytedbError>>,
    {
        let series = match self.state.read().tracking.as_ref() {
            Some(t) if t.complete => t.watermarks.len(),
            _ => usize::MAX,
        };
        if !self.rows.wants_rows(series) {
            return;
        }
        let fed = match batch_keys(batch).and_then(|k| latest_rows::newest_rows(batch, &k)) {
            Ok(newest) => insert(self.rows.table.clone(), newest).await,
            Err(e) => Err(e),
        };
        if let Err(e) = fed {
            tracing::warn!(table = %self.fact, error = %e, "newest rows not kept; last-point queries read the fact table");
            self.rows.forget();
        }
    }

    /// The fact table's columns changed: see [`LatestRows::forget`].
    pub fn columns_changed(&self) {
        self.rows.forget();
    }

    /// Whether [`Self::ensure`] has nothing to do.
    pub fn is_set_up(&self) -> bool {
        let s = self.state.read();
        s.broken || s.tracking.is_some()
    }

    /// Create the latest-row table, its view and the overwrite log, and load
    /// what screening needs. Call with [`Self::gate`] held exclusively. A
    /// failure turns this table's extras off (queries fall back to reading
    /// the fact table) without failing the insert.
    pub async fn ensure(&self, session: &dyn ExtrasSql) {
        if self.is_set_up() {
            return;
        }
        if disabled() {
            self.state.write().broken = true;
            return;
        }
        if let Err(e) = self.setup(session).await {
            counter!("hyperbytedb_fact_extras_setup_failures_total").increment(1);
            tracing::warn!(table = %self.fact, error = %e, "latest-row table / overwrite log setup failed; reads deduplicate every row");
            self.disable(session).await;
        }
    }

    async fn setup(&self, session: &dyn ExtrasSql) -> Result<(), HyperbytedbError> {
        run(session, build_create_latest_table_sql(&self.latest)).await?;
        let mv = format!("{}v1", self.mv_prefix);
        run(
            session,
            build_create_latest_view_sql(&quote_backticks(&mv), &self.latest, &self.fact),
        )
        .await?;
        run(session, build_create_overwrites_table_sql(&self.overwrites)).await?;

        let ready = self.latest_ready_on_disk(session).await?;
        if !ready {
            // Every row inserted from here on reaches the table through the
            // view; the backfill adds the rows already in the fact table.
            if scalar_u64(session, &format!("SELECT count() FROM {}", self.fact)).await? > 0 {
                self.backfill_latest(session).await?;
                self.log_existing_days(session).await?;
            }
            run(
                session,
                format!("ALTER TABLE {} MODIFY COMMENT '{READY}'", self.latest),
            )
            .await?;
        }
        self.state.write().latest_ready = true;
        if self.state.read().tracking.is_none() {
            let tracking = Tracking::load(session, self).await?;
            self.state.write().tracking = Some(tracking);
        }
        Ok(())
    }

    /// Rows stored before screening began may already overlap: log every
    /// day they cover. [`Self::tidy_overwrites`] drops each day once it holds
    /// no duplicate key.
    async fn log_existing_days(&self, session: &dyn ExtrasSql) -> Result<(), HyperbytedbError> {
        const DAY: i64 = 86_400_000_000_000;
        let raw = text(
            session,
            &format!(
                "SELECT DISTINCT toInt64(toUnixTimestamp(toDateTime(min_date, 'UTC'))) FROM system.parts \
                 WHERE active AND database = currentDatabase() AND table = '{}'",
                self.fact_unquoted
            ),
        )
        .await?;
        let windows: Vec<(i64, i64)> = raw
            .lines()
            .filter_map(|l| l.trim().parse::<i64>().ok())
            .map(|secs| {
                let start = secs.saturating_mul(1_000_000_000);
                (start, start.saturating_add(DAY))
            })
            .collect();
        if windows.is_empty() {
            return Ok(());
        }
        // Tracking is not loaded yet; it reads these back from the table.
        let values = windows
            .iter()
            .map(|(a, b)| format!("({a}, {b})"))
            .collect::<Vec<_>>()
            .join(", ");
        run(
            session,
            format!(
                "INSERT INTO {} (`start`, `end`) VALUES {values}",
                self.overwrites
            ),
        )
        .await
    }

    async fn latest_ready_on_disk(
        &self,
        session: &dyn ExtrasSql,
    ) -> Result<bool, HyperbytedbError> {
        let raw = text(
            session,
            &format!(
                "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = '{}'",
                self.latest_unquoted
            ),
        )
        .await?;
        Ok(raw.trim() == READY)
    }

    async fn backfill_latest(&self, session: &dyn ExtrasSql) -> Result<(), HyperbytedbError> {
        let started = Instant::now();
        run(session, build_latest_backfill_sql(&self.latest, &self.fact)).await?;
        tracing::info!(table = %self.fact, elapsed = ?started.elapsed(), "backfilled latest-row table");
        Ok(())
    }

    async fn rebuild_latest(&self, session: &dyn ExtrasSql) -> Result<(), HyperbytedbError> {
        let _g = self.gate.write().await;
        if self.state.read().broken {
            return Ok(());
        }
        run(session, format!("TRUNCATE TABLE IF EXISTS {}", self.latest)).await?;
        self.backfill_latest(session).await?;
        run(
            session,
            format!("ALTER TABLE {} MODIFY COMMENT '{READY}'", self.latest),
        )
        .await?;
        self.state.write().latest_ready = true;
        Ok(())
    }

    async fn latest_views(&self, session: &dyn ExtrasSql) -> Result<Vec<String>, HyperbytedbError> {
        let raw = text(
            session,
            &format!(
                "SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '{}')",
                self.mv_prefix
            ),
        )
        .await?;
        Ok(raw
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// First half of screening `batch` (columns `time`, `origin_node_id`,
    /// `ingest_seq`, `series_id`, then fields), with [`Self::gate`] held
    /// shared: note its keys as inserted, and return the rows whose key may
    /// already be stored. Hold the returned [`Landing`] until the batch is
    /// stored (or not). With no rows to look up, insert it as it is.
    pub async fn screen(
        &self,
        session: &dyn ExtrasSql,
        batch: &RecordBatch,
    ) -> Result<(Landing<'_>, Option<Screened>), HyperbytedbError> {
        let idle = Landing {
            extras: self,
            ticket: None,
        };
        if self.state.read().tracking.is_none() {
            return Ok((idle, None));
        }
        let keys = batch_keys(batch)?;
        let unknown: Vec<u64> = {
            let mut s = self.state.write();
            let Some(t) = s.tracking.as_mut() else {
                return Ok((idle, None));
            };
            t.unknown_series(&keys)
        };
        if !unknown.is_empty() {
            let loaded = load_watermarks(session, &self.latest, &unknown).await?;
            if let Some(t) = self.state.write().tracking.as_mut() {
                t.learn(&unknown, &loaded);
            }
        }
        let (candidates, ticket) = {
            let mut s = self.state.write();
            let Some(t) = s.tracking.as_mut() else {
                return Ok((idle, None));
            };
            let c = t.candidates(&keys);
            t.record(&keys);
            // Numbered under the same lock as `record`: in screening order.
            let mut f = self.in_flight.lock();
            let ticket = f.next;
            f.next += 1;
            f.active.insert(ticket);
            (c, ticket)
        };
        let landing = Landing {
            extras: self,
            ticket: Some(ticket),
        };
        Ok((
            landing,
            (!candidates.is_empty()).then_some(Screened { keys, candidates }),
        ))
    }

    /// Screen `batch` for overwrites and insert it with `insert`. Inserts
    /// run side by side; one that may overwrite stored keys waits for those
    /// screened before it, then looks its keys up. If screening fails the
    /// table's extras are turned off (reads deduplicate every row) and the
    /// batch is inserted as it is.
    pub async fn screened_insert<F, Fut>(
        &self,
        session: &dyn ExtrasSql,
        table: &str,
        batch: RecordBatch,
        insert: F,
    ) -> Result<(), HyperbytedbError>
    where
        F: FnOnce(RecordBatch) -> Fut,
        Fut: std::future::Future<Output = Result<(), HyperbytedbError>>,
    {
        if !self.is_set_up() {
            let _setup = self.gate.write().await;
            self.ensure(session).await;
        }
        let _shared = self.gate.read().await;
        let batch = match self.repeated_keys(session, &batch).await {
            Ok(Repeated::None) => batch,
            Ok(Repeated::Fold(keys)) => match fold_repeated(batch.clone(), &keys) {
                Ok(folded) => folded,
                Err(e) => {
                    self.screening_failed(session, table, &e).await;
                    return insert(batch).await;
                }
            },
            Ok(Repeated::Logged) => batch,
            Err(e) => {
                self.screening_failed(session, table, &e).await;
                return insert(batch).await;
            }
        };
        let (landing, screened) = match self.screen(session, &batch).await {
            Ok((landing, Some(s))) => (landing, s),
            Ok((_landing, None)) => return insert(batch).await,
            Err(e) => {
                self.screening_failed(session, table, &e).await;
                return insert(batch).await;
            }
        };
        self.wait_for_earlier(&landing).await;
        let batch = match self.resolve(session, batch.clone(), screened).await {
            Ok(b) => b,
            Err(e) => {
                self.screening_failed(session, table, &e).await;
                batch
            }
        };
        let out = insert(batch).await;
        drop(landing);
        out
    }

    /// Whether `batch` holds a key more than once (one insert of several
    /// writes of a point), and what was done about it. Screening compares a
    /// batch with what is stored, not with itself, so such rows are dealt
    /// with first: folded into one, or, when a user view on the table must
    /// see each row as inserted, kept and logged as overwrites.
    async fn repeated_keys(
        &self,
        session: &dyn ExtrasSql,
        batch: &RecordBatch,
    ) -> Result<Repeated, HyperbytedbError> {
        if self.state.read().tracking.is_none() {
            return Ok(Repeated::None);
        }
        let keys = batch_keys(batch)?;
        let mut seen = std::collections::HashSet::with_capacity(keys.len());
        let mut times: Vec<i64> = keys
            .iter()
            .filter(|k| !seen.insert(**k))
            .map(|&(_, t)| t)
            .collect();
        if times.is_empty() {
            return Ok(Repeated::None);
        }
        if !self.has_other_views(session).await? {
            return Ok(Repeated::Fold(keys));
        }
        times.sort_unstable();
        times.dedup();
        counter!("hyperbytedb_overwrites_total").increment(times.len() as u64);
        self.log_windows(session, &windows_of(&times)).await?;
        self.rows.forget();
        Ok(Repeated::Logged)
    }

    async fn screening_failed(&self, session: &dyn ExtrasSql, table: &str, e: &HyperbytedbError) {
        counter!("hyperbytedb_fact_extras_setup_failures_total").increment(1);
        tracing::warn!(table, error = %e, "overwrite screening failed; reads deduplicate every row");
        self.disable(session).await;
    }

    /// Wait until every insert screened before `landing` is stored.
    pub async fn wait_for_earlier(&self, landing: &Landing<'_>) {
        let Some(mine) = landing.ticket else {
            return;
        };
        loop {
            let landed = self.landed.notified();
            if self.in_flight.lock().active.range(..mine).next().is_none() {
                return;
            }
            landed.await;
        }
    }

    /// Second half, after [`Self::wait_for_earlier`] (so every row screened
    /// before is stored): look the candidates up, log the times of those
    /// already stored, and merge their stored fields into `batch`.
    pub async fn resolve(
        &self,
        session: &dyn ExtrasSql,
        batch: RecordBatch,
        screened: Screened,
    ) -> Result<RecordBatch, HyperbytedbError> {
        let Screened { keys, candidates } = screened;
        counter!("hyperbytedb_overwrite_lookups_total").increment(candidates.len() as u64);
        let stored = self
            .stored_rows(session, &batch, &keys, &candidates)
            .await?;
        if stored.rows.is_empty() {
            return Ok(batch);
        }
        counter!("hyperbytedb_overwrites_total").increment(stored.rows.len() as u64);
        let mut times: Vec<i64> = stored.rows.keys().map(|&(_, t)| t).collect();
        times.sort_unstable();
        let windows = windows_of(&times);
        self.log_windows(session, &windows).await?;
        if self.has_other_views(session).await? {
            // A user view on this table sees each insert once: merged rows
            // would roll up fields the earlier write already counted.
            self.rows.forget();
            return Ok(batch);
        }
        merge_stored(batch, &keys, &stored)
    }

    async fn has_other_views(&self, session: &dyn ExtrasSql) -> Result<bool, HyperbytedbError> {
        let raw = text(
            session,
            &format!(
                "SELECT arrayJoin(dependencies_table) FROM system.tables WHERE database = currentDatabase() AND name = '{}'",
                self.fact_unquoted
            ),
        )
        .await?;
        Ok(raw
            .lines()
            .map(str::trim)
            .any(|v| !v.is_empty() && !v.starts_with(&self.mv_prefix)))
    }

    async fn log_windows(
        &self,
        session: &dyn ExtrasSql,
        windows: &[(i64, i64)],
    ) -> Result<(), HyperbytedbError> {
        let values = windows
            .iter()
            .map(|(a, b)| format!("({a}, {b})"))
            .collect::<Vec<_>>()
            .join(", ");
        run(
            session,
            format!(
                "INSERT INTO {} (`start`, `end`) VALUES {values}",
                self.overwrites
            ),
        )
        .await?;
        if let Some(t) = self.state.write().tracking.as_mut() {
            t.logged.extend_from_slice(windows);
        }
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    async fn stored_rows(
        &self,
        session: &dyn ExtrasSql,
        batch: &RecordBatch,
        keys: &[(u64, i64)],
        candidates: &[usize],
    ) -> Result<Stored, HyperbytedbError> {
        let fields: Vec<String> = field_columns(batch);
        let mut batches = Vec::new();
        for chunk in candidates.chunks(LOOKUP_CHUNK) {
            batches.extend(self.stored_chunk(session, &fields, keys, chunk).await?);
        }
        let mut rows = HashMap::new();
        for (b, rb) in batches.iter().enumerate() {
            let sid = rb.column(0).as_primitive::<UInt64Type>();
            let t = rb.column(1).as_primitive::<Int64Type>();
            for r in 0..rb.num_rows() {
                rows.insert((sid.value(r), t.value(r)), (b, r));
            }
        }
        Ok(Stored {
            fields,
            batches,
            rows,
        })
    }

    async fn stored_chunk(
        &self,
        session: &dyn ExtrasSql,
        fields: &[String],
        keys: &[(u64, i64)],
        candidates: &[usize],
    ) -> Result<Vec<RecordBatch>, HyperbytedbError> {
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let mut tuples = String::with_capacity(candidates.len() * 32);
        let mut series: Vec<u64> = Vec::with_capacity(candidates.len());
        for (n, &i) in candidates.iter().enumerate() {
            let (sid, t) = keys[i];
            lo = lo.min(t);
            hi = hi.max(t);
            series.push(sid);
            if n > 0 {
                tuples.push_str(", ");
            }
            tuples.push_str(&format!("({sid}, {t})"));
        }
        series.sort_unstable();
        series.dedup();
        // The bare `series_id IN` lets the primary key skip other series'
        // granules; the tuple IN, over a function of `time`, cannot.
        let ids = series
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let mut select = String::from(
            "SELECT `series_id`, toInt64(toUnixTimestamp64Nano(`time`)) AS `__hb_t`, max(`ingest_seq`) AS `__hb_seq`",
        );
        for (i, f) in fields.iter().enumerate() {
            let q = quote_backticks(f);
            let seq = field_seq_sql(f);
            select.push_str(&format!(
                ", argMax({q}, {seq}) AS `__hb_v{i}`, maxIf({seq}, isNotNull({q})) AS `__hb_s{i}`"
            ));
        }
        let sql = format!(
            "{select} FROM {} WHERE `time` >= fromUnixTimestamp64Nano(toInt64({lo}), 'UTC') \
             AND `time` <= fromUnixTimestamp64Nano(toInt64({hi}), 'UTC') \
             AND `series_id` IN ({ids}) \
             AND (`series_id`, toInt64(toUnixTimestamp64Nano(`time`))) IN ({tuples}) \
             GROUP BY `series_id`, `time`",
            self.fact
        );
        arrow_query(session, sql).await
    }

    /// Drop logged ranges that no longer hold two rows for any key, and
    /// collapse old ones that still do. Run from a background task.
    pub async fn tidy_overwrites(&self, session: &dyn ExtrasSql, min_age: Duration) {
        let logged: Vec<(i64, i64)> = match self.state.read().tracking.as_ref() {
            Some(t) => t.logged.clone(),
            None => return,
        };
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as i64);
        for (a, b) in logged {
            let check = format!(
                "SELECT count() FROM (SELECT 1 FROM {} WHERE `time` >= fromUnixTimestamp64Nano(toInt64({a}), 'UTC') \
                 AND `time` < fromUnixTimestamp64Nano(toInt64({b}), 'UTC') GROUP BY `series_id`, `time` HAVING count() > 1 LIMIT 1)",
                self.fact
            );
            match scalar_u64(session, &check).await {
                Ok(0) => {
                    let _g = self.gate.write().await;
                    let sql = format!(
                        "ALTER TABLE {} DELETE WHERE `start` = {a} AND `end` = {b} SETTINGS mutations_sync = 2",
                        self.overwrites
                    );
                    if run(session, sql).await.is_ok()
                        && let Some(t) = self.state.write().tracking.as_mut()
                    {
                        t.logged.retain(|w| *w != (a, b));
                    }
                }
                Ok(_) => {
                    // Rows logged here were merged at insert, so the row a
                    // merge keeps has every field; collapse the days now
                    // rather than whenever background merges get to them.
                    let old = self.state.read().tracking.as_ref().is_some_and(|t| {
                        t.logged_at
                            .get(&(a, b))
                            .is_some_and(|at| at.elapsed() >= min_age)
                    });
                    if !old || self.has_other_views(session).await.unwrap_or(true) {
                        continue;
                    }
                    for day in partition_days(a, b.min(now_ns.saturating_add(86_400_000_000_000))) {
                        let _ = run(
                            session,
                            format!("OPTIMIZE TABLE {} PARTITION ID '{day}' FINAL", self.fact),
                        )
                        .await;
                    }
                }
                Err(_) => {}
            }
        }
    }
}

/// See [`TableExtras::repeated_keys`].
enum Repeated {
    /// Every key once.
    None,
    /// Fold the rows of each repeated key into one; the batch's keys.
    Fold(Vec<(u64, i64)>),
    /// Kept as they are; their times are logged.
    Logged,
}

#[derive(Default)]
struct InFlight {
    next: u64,
    active: std::collections::BTreeSet<u64>,
}

/// An insert screened and not yet stored; dropping it says it is done.
pub struct Landing<'a> {
    extras: &'a TableExtras,
    ticket: Option<u64>,
}

impl Drop for Landing<'_> {
    fn drop(&mut self) {
        if let Some(t) = self.ticket.take() {
            self.extras.in_flight.lock().active.remove(&t);
            self.extras.landed.notify_waiters();
        }
    }
}

/// Rows of a batch that may overwrite stored keys; see
/// [`TableExtras::screen`].
pub struct Screened {
    keys: Vec<(u64, i64)>,
    candidates: Vec<usize>,
}

/// Screening state of one table.
struct Tracking {
    watermarks: HashMap<u64, Watermark>,
    /// Every series with a stored row has a watermark here: nothing has been
    /// evicted since all of them were loaded.
    complete: bool,
    /// Keys inserted in this generation and the one before.
    current: Bloom,
    previous: Bloom,
    generation: u32,
    started: Instant,
    /// Logged ranges, as stored (`[start, end)` in nanoseconds).
    logged: Vec<(i64, i64)>,
    logged_at: HashMap<(i64, i64), Instant>,
}

#[derive(Clone, Copy)]
struct Watermark {
    /// Newest time inserted for the series.
    newest: i64,
    /// `newest` when generation `generation` began, and when the one before
    /// it began.
    at_start: i64,
    at_previous_start: i64,
    generation: u32,
}

impl Tracking {
    async fn load(session: &dyn ExtrasSql, t: &TableExtras) -> Result<Self, HyperbytedbError> {
        let mut tracking = Tracking {
            watermarks: HashMap::new(),
            complete: false,
            current: Bloom::with_keys(BLOOM_MIN_KEYS),
            previous: Bloom::with_keys(BLOOM_MIN_KEYS),
            generation: 2,
            started: Instant::now(),
            logged: Vec::new(),
            logged_at: HashMap::new(),
        };
        let series = scalar_u64(
            session,
            &format!("SELECT uniqExact(`series_id`) FROM {}", t.latest),
        )
        .await?;
        if series <= MAX_WATERMARKS as u64 {
            let rows = text(
                session,
                &format!(
                    "SELECT `series_id`, toInt64(toUnixTimestamp64Nano(max(`time`))) FROM {} GROUP BY `series_id`",
                    t.latest
                ),
            )
            .await?;
            for line in rows.lines() {
                if let Some((sid, ts)) = parse_pair(line) {
                    tracking.watermarks.insert(sid, Watermark::loaded(ts));
                }
            }
            tracking.complete = true;
        }
        let logged = text(
            session,
            &format!("SELECT `start`, `end` FROM {}", t.overwrites),
        )
        .await?;
        for line in logged.lines() {
            if let Some((a, b)) = parse_pair(line) {
                let w = (a as i64, b);
                tracking.logged.push(w);
                tracking.logged_at.insert(w, Instant::now());
            }
        }
        Ok(tracking)
    }

    /// Series of `keys` with no watermark here that may have stored rows.
    fn unknown_series(&mut self, keys: &[(u64, i64)]) -> Vec<u64> {
        if self.complete {
            return Vec::new();
        }
        let mut out: Vec<u64> = keys
            .iter()
            .map(|k| k.0)
            .filter(|s| !self.watermarks.contains_key(s))
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    fn learn(&mut self, asked: &[u64], loaded: &HashMap<u64, i64>) {
        for sid in asked {
            let w = loaded.get(sid).copied().unwrap_or(i64::MIN);
            self.put(*sid, Watermark::loaded(w));
        }
    }

    fn put(&mut self, sid: u64, w: Watermark) {
        if self.watermarks.len() >= MAX_WATERMARKS && !self.watermarks.contains_key(&sid) {
            // Forget them all; series are looked up again as they come.
            self.watermarks.clear();
            self.complete = false;
        }
        self.watermarks.insert(sid, w);
    }

    /// Indices of `keys` that may already be stored.
    fn candidates(&mut self, keys: &[(u64, i64)]) -> Vec<usize> {
        let g = self.generation;
        let mut out = Vec::new();
        for (i, &(sid, t)) in keys.iter().enumerate() {
            let Some(w) = self.watermarks.get(&sid) else {
                // Complete, so a series without a watermark has no rows.
                continue;
            };
            if t > w.newest {
                continue;
            }
            // Every stored key above this was inserted in one of the two
            // generations the filters cover.
            let covered_from = if w.generation == g {
                w.at_previous_start
            } else if w.generation == g.wrapping_sub(1) {
                w.at_start
            } else {
                w.newest
            };
            if t > covered_from && !self.current.contains(sid, t) && !self.previous.contains(sid, t)
            {
                continue;
            }
            out.push(i);
        }
        out
    }

    /// Note `keys` as inserted.
    fn record(&mut self, keys: &[(u64, i64)]) {
        if self.current.count + keys.len() > self.current.capacity {
            self.rotate();
        }
        let g = self.generation;
        for &(sid, t) in keys {
            self.current.insert(sid, t);
            let w = match self.watermarks.get_mut(&sid) {
                Some(w) => w,
                None => {
                    self.put(sid, Watermark::loaded(i64::MIN));
                    match self.watermarks.get_mut(&sid) {
                        Some(w) => w,
                        None => continue,
                    }
                }
            };
            if w.generation != g {
                w.at_previous_start = if w.generation == g.wrapping_sub(1) {
                    w.at_start
                } else {
                    w.newest
                };
                w.at_start = w.newest;
                w.generation = g;
            }
            w.newest = w.newest.max(t);
        }
    }

    fn rotate(&mut self) {
        let keys = if self.started.elapsed() < BLOOM_GENERATION {
            self.current.capacity * 2
        } else {
            self.current.count
        };
        let keys = keys.clamp(BLOOM_MIN_KEYS, BLOOM_MAX_KEYS);
        self.previous = std::mem::replace(&mut self.current, Bloom::with_keys(keys));
        self.generation = self.generation.wrapping_add(1);
        self.started = Instant::now();
    }
}

impl Watermark {
    /// A watermark read from the latest-row table: nothing is known about
    /// recent inserts, so every time at or below it is looked up.
    fn loaded(newest: i64) -> Self {
        Self {
            newest,
            at_start: newest,
            at_previous_start: newest,
            generation: 0,
        }
    }
}

/// A split-block Bloom filter over `(series_id, time)` (Parquet's layout):
/// each key sets one bit in each of the eight 32-bit words of one 32-byte
/// block, so a lookup or insert touches one cache line. Every row inserted
/// out of order is checked against it, and on TSBS that was about half of
/// them: a plain filter's eight probes into a 16 MB array were eight cache
/// misses a row, and at 16 bits a key 0.18% of rows were looked up for
/// nothing. At 24 bits a key, far fewer.
struct Bloom {
    blocks: Vec<[u32; 8]>,
    count: usize,
    capacity: usize,
}

const SALT: [u32; 8] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

impl Bloom {
    fn with_keys(capacity: usize) -> Self {
        Self {
            // 24 bits a key: a 256-bit block per 32/3 keys.
            blocks: vec![[0; 8]; (capacity * 3 / 32).max(1)],
            count: 0,
            capacity,
        }
    }

    /// The key's block and its bit in each word.
    fn locate(&self, sid: u64, t: i64) -> (usize, [u32; 8]) {
        let h = splitmix(sid ^ splitmix(t as u64));
        let block = (((h >> 32) * self.blocks.len() as u64) >> 32) as usize;
        let low = h as u32;
        let mut bits = [0u32; 8];
        for (b, salt) in bits.iter_mut().zip(SALT) {
            *b = 1 << (low.wrapping_mul(salt) >> 27);
        }
        (block, bits)
    }

    fn insert(&mut self, sid: u64, t: i64) {
        let (block, bits) = self.locate(sid, t);
        for (w, b) in self.blocks[block].iter_mut().zip(bits) {
            *w |= b;
        }
        self.count += 1;
    }

    fn contains(&self, sid: u64, t: i64) -> bool {
        let (block, bits) = self.locate(sid, t);
        self.blocks[block].iter().zip(bits).all(|(w, b)| w & b != 0)
    }
}

/// `HYPERBYTEDB_DISABLE_FACT_EXTRAS=1`: create no latest-row tables or
/// overwrite logs, and read every fact table as before (deduplicating every
/// row). A way out if they misbehave; existing ones are left in place.
fn disabled() -> bool {
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DISABLED.get_or_init(|| {
        std::env::var("HYPERBYTEDB_DISABLE_FACT_EXTRAS").is_ok_and(|v| v == "1" || v == "true")
    })
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Stored rows for screened keys: per key, the batch and row holding its
/// newest `ingest_seq` (`__hb_seq`) and, per field `i`, the newest value
/// (`__hb_v{i}`) and the `ingest_seq` that set it (`__hb_s{i}`).
struct Stored {
    fields: Vec<String>,
    batches: Vec<RecordBatch>,
    rows: HashMap<(u64, i64), (usize, usize)>,
}

/// The batch with each stored key's fields merged in: each field takes the
/// value of the newest write that set it, here or stored (on a tie, this
/// row's). The row's `ingest_seq` becomes the newer of its own and the
/// stored one, so it wins every merge (on a tie, the newest part's row is
/// kept), and every field set by another write keeps that write's
/// `ingest_seq` in [`FIELD_SEQS`].
fn merge_stored(
    batch: RecordBatch,
    keys: &[(u64, i64)],
    stored: &Stored,
) -> Result<RecordBatch, HyperbytedbError> {
    let schema = batch.schema();
    let seq_idx = index_of(&batch, "ingest_seq")?;
    let seqs = batch.column(seq_idx).as_primitive::<UInt64Type>().clone();
    let own_seqs = read_field_seqs(&batch)?;
    let at: Vec<Option<(usize, usize)>> =
        keys.iter().map(|k| stored.rows.get(k).copied()).collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    let new_seqs: Vec<u64> = (0..batch.num_rows())
        .map(|i| {
            let own = seqs.value(i);
            match at[i] {
                Some((b, r)) => own.max(
                    stored.batches[b]
                        .column(2)
                        .as_primitive::<UInt64Type>()
                        .value(r),
                ),
                None => own,
            }
        })
        .collect();
    let mut field_seqs: FieldSeqs = vec![Default::default(); batch.num_rows()];

    let safe = arrow::compute::CastOptions {
        safe: true,
        ..Default::default()
    };
    for (fi, field) in stored.fields.iter().enumerate() {
        let ci = index_of(&batch, field)?;
        let own = batch.column(ci).clone();
        let ty = own.data_type().clone();
        // Stored values, each batch cast to this column's type.
        let mut sources: Vec<ArrayRef> = vec![own.clone()];
        let mut stored_seqs = Vec::with_capacity(stored.batches.len());
        for rb in &stored.batches {
            let v = rb.column(3 + 2 * fi);
            sources.push(if v.data_type() == &ty {
                v.clone()
            } else {
                arrow::compute::cast_with_options(v, &ty, &safe).map_err(|e| {
                    HyperbytedbError::Internal(format!("cast stored {field}: {e}").into())
                })?
            });
            stored_seqs.push(rb.column(4 + 2 * fi).as_primitive::<UInt64Type>().clone());
        }
        let mut picks = Vec::with_capacity(batch.num_rows());
        let mut changed = false;
        for (i, loc) in at.iter().enumerate() {
            let mine =
                (!own.is_null(i)).then(|| field_seq(own_seqs.as_ref(), field, i, seqs.value(i)));
            let (pick, seq) = match (loc, mine) {
                (Some((b, r)), mine) if !sources[b + 1].is_null(*r) => {
                    let theirs = stored_seqs[*b].value(*r);
                    match mine {
                        Some(m) if m >= theirs => ((0, i), Some(m)),
                        _ => ((b + 1, *r), Some(theirs)),
                    }
                }
                _ => ((0, i), mine),
            };
            if let Some(seq) = seq.filter(|s| *s != new_seqs[i]) {
                field_seqs[i].insert(field.clone(), seq);
            }
            changed |= pick.0 != 0;
            picks.push(pick);
        }
        if changed {
            let refs: Vec<&dyn Array> = sources.iter().map(|a| a.as_ref()).collect();
            columns[ci] = arrow::compute::interleave(&refs, &picks)
                .map_err(|e| HyperbytedbError::Internal(format!("merge {field}: {e}").into()))?;
        }
    }
    columns[seq_idx] = Arc::new(UInt64Array::from(new_seqs));
    let merged = RecordBatch::try_new(schema, columns)
        .map_err(|e| HyperbytedbError::Internal(format!("merged batch: {e}").into()))?;
    set_field_seqs(merged, &field_seqs)
}

/// One row per key of `batch` (`keys` are its rows' keys), in the order
/// keys first appear: the key's newest row (highest `ingest_seq`, then the
/// later row), each field from the newest write that set it (then the
/// later row), whose `ingest_seq` is kept in [`FIELD_SEQS`] when it is not
/// the row's. What a read's `argMax` and a merge with stored rows would make
/// of the key.
fn fold_repeated(batch: RecordBatch, keys: &[(u64, i64)]) -> Result<RecordBatch, HyperbytedbError> {
    let seqs = batch
        .column(index_of(&batch, "ingest_seq")?)
        .as_primitive::<UInt64Type>()
        .clone();
    let own_seqs = read_field_seqs(&batch)?;
    let mut group_of: HashMap<(u64, i64), usize> = HashMap::with_capacity(keys.len());
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for (i, k) in keys.iter().enumerate() {
        let g = *group_of.entry(*k).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[g].push(i);
    }
    for g in &mut groups {
        g.sort_by_key(|&i| (seqs.value(i), i));
    }
    let take = |col: &ArrayRef, rows: Vec<u32>| {
        arrow::compute::take(col.as_ref(), &arrow::array::UInt32Array::from(rows), None)
            .map_err(|e| HyperbytedbError::Internal(format!("fold repeated keys: {e}").into()))
    };
    let newest: Vec<u32> = groups
        .iter()
        .map(|g| g.last().map_or(0, |&i| i as u32))
        .collect();
    let mut field_seqs: FieldSeqs = vec![Default::default(); groups.len()];
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (ci, f) in schema.fields().iter().enumerate() {
        let name = f.name().as_str();
        if name == FIELD_SEQS {
            continue;
        }
        let col = batch.column(ci);
        let rows = if FIXED.contains(&name) {
            newest.clone()
        } else {
            groups
                .iter()
                .zip(&newest)
                .enumerate()
                .map(|(g, (rows, &n))| {
                    // The newest write of the field: highest field seq,
                    // then the later row in (seq, index) order.
                    let pick = rows
                        .iter()
                        .enumerate()
                        .filter(|&(_, &i)| !col.is_null(i))
                        .max_by_key(|&(pos, &i)| {
                            (field_seq(own_seqs.as_ref(), name, i, seqs.value(i)), pos)
                        })
                        .map(|(_, &i)| i);
                    if let Some(i) = pick {
                        let seq = field_seq(own_seqs.as_ref(), name, i, seqs.value(i));
                        if seq != seqs.value(n as usize) {
                            field_seqs[g].insert(name.to_string(), seq);
                        }
                    }
                    pick.map_or(n, |i| i as u32)
                })
                .collect()
        };
        fields.push(f.as_ref().clone());
        columns.push(take(col, rows)?);
    }
    let folded = RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)
        .map_err(|e| HyperbytedbError::Internal(format!("folded batch: {e}").into()))?;
    set_field_seqs(folded, &field_seqs)
}

fn index_of(batch: &RecordBatch, name: &str) -> Result<usize, HyperbytedbError> {
    batch
        .schema()
        .index_of(name)
        .map_err(|e| HyperbytedbError::Internal(format!("fact batch missing {name}: {e}").into()))
}

const FIXED: [&str; 5] = [
    "time",
    "origin_node_id",
    "ingest_seq",
    "series_id",
    FIELD_SEQS,
];

/// Per row, the fields set by another write than the row's, and that
/// write's `ingest_seq` (the [`FIELD_SEQS`] column).
type FieldSeqs = Vec<std::collections::BTreeMap<String, u64>>;

/// The [`FIELD_SEQS`] column of `batch`, if it has one.
fn read_field_seqs(batch: &RecordBatch) -> Result<Option<FieldSeqs>, HyperbytedbError> {
    let Ok(i) = batch.schema().index_of(FIELD_SEQS) else {
        return Ok(None);
    };
    let map = batch.column(i).as_map_opt().ok_or_else(|| {
        HyperbytedbError::Internal(format!("{FIELD_SEQS} is not a map column").into())
    })?;
    let keys = map.keys().as_string_opt::<i32>().ok_or_else(|| {
        HyperbytedbError::Internal(format!("{FIELD_SEQS} keys are not strings").into())
    })?;
    let values = map
        .values()
        .as_primitive_opt::<UInt64Type>()
        .ok_or_else(|| {
            HyperbytedbError::Internal(format!("{FIELD_SEQS} values are not UInt64").into())
        })?;
    let offsets = map.value_offsets();
    Ok(Some(
        (0..batch.num_rows())
            .map(|r| {
                (offsets[r] as usize..offsets[r + 1] as usize)
                    .map(|e| (keys.value(e).to_string(), values.value(e)))
                    .collect()
            })
            .collect(),
    ))
}

/// `batch` with its [`FIELD_SEQS`] column replaced by `seqs`, as the last
/// column, or without one when every row's is empty: inserts name their
/// columns, so the table fills in empty maps, and the column costs ordinary
/// inserts nothing (carrying it on every insert cut TSBS ingest by a fifth).
fn set_field_seqs(batch: RecordBatch, seqs: &FieldSeqs) -> Result<RecordBatch, HyperbytedbError> {
    use arrow::array::{MapBuilder, StringBuilder, UInt64Builder};
    use arrow::datatypes::{DataType, Field};

    let empty = seqs.iter().all(|r| r.is_empty());
    let mut builder = MapBuilder::new(None, StringBuilder::new(), UInt64Builder::new())
        .with_values_field(Field::new("values", DataType::UInt64, false));
    if !empty {
        for r in 0..batch.num_rows() {
            if let Some(row) = seqs.get(r) {
                for (k, v) in row {
                    builder.keys().append_value(k);
                    builder.values().append_value(*v);
                }
            }
            builder
                .append(true)
                .map_err(|e| HyperbytedbError::Internal(format!("{FIELD_SEQS}: {e}").into()))?;
        }
    }
    let map: ArrayRef = Arc::new(builder.finish());
    let schema = batch.schema();
    let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len() + 1);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.capacity());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        if f.name() != FIELD_SEQS {
            fields.push(f.as_ref().clone());
            columns.push(c.clone());
        }
    }
    if !empty {
        fields.push(Field::new(FIELD_SEQS, map.data_type().clone(), false));
        columns.push(map);
    }
    RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)
        .map_err(|e| HyperbytedbError::Internal(format!("{FIELD_SEQS}: {e}").into()))
}

/// The `ingest_seq` of the write that set field `name` in row `r`.
fn field_seq(own: Option<&FieldSeqs>, name: &str, r: usize, row_seq: u64) -> u64 {
    own.and_then(|s| s[r].get(name).copied()).unwrap_or(row_seq)
}

fn field_columns(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| !FIXED.contains(&n.as_str()))
        .collect()
}

/// `(series_id, time in ns)` per row.
fn batch_keys(batch: &RecordBatch) -> Result<Vec<(u64, i64)>, HyperbytedbError> {
    let sid = batch
        .column(index_of(batch, "series_id")?)
        .as_primitive::<UInt64Type>();
    let time = batch.column(index_of(batch, "time")?);
    let times: Vec<i64> = match time.data_type() {
        arrow::datatypes::DataType::Timestamp(_, _) => time
            .as_primitive::<TimestampNanosecondType>()
            .values()
            .to_vec(),
        _ => arrow::compute::cast(time, &arrow::datatypes::DataType::Int64)
            .map_err(|e| HyperbytedbError::Internal(format!("time column: {e}").into()))?
            .as_primitive::<Int64Type>()
            .values()
            .to_vec(),
    };
    Ok(sid.values().iter().copied().zip(times).collect())
}

/// `times` (sorted) as `[start, end)` ranges, a new one wherever two are
/// more than [`WINDOW_GAP_NS`] apart.
fn windows_of(times: &[i64]) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = Vec::new();
    for &t in times {
        match out.last_mut() {
            Some(w) if t - (w.1 - 1) <= WINDOW_GAP_NS => w.1 = w.1.max(t + 1),
            _ => out.push((t, t + 1)),
        }
    }
    out
}

/// `windows` sorted with overlapping and touching ranges joined.
pub fn merged_windows(windows: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let mut w = windows.to_vec();
    w.sort_unstable();
    let mut out: Vec<(i64, i64)> = Vec::with_capacity(w.len());
    for (a, b) in w {
        match out.last_mut() {
            Some(last) if a <= last.1 => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

/// `YYYYMMDD` partition ids of the days `[a, b)` spans.
fn partition_days(a: i64, b: i64) -> Vec<String> {
    const DAY: i64 = 86_400_000_000_000;
    let mut out = Vec::new();
    let mut d = a.div_euclid(DAY);
    while d * DAY < b && out.len() < 7 {
        if let Some(date) = chrono::DateTime::from_timestamp(d * 86_400, 0) {
            out.push(date.format("%Y%m%d").to_string());
        }
        d += 1;
    }
    out
}

/// The latest-row table: per series, its newest time. One row per series
/// per insert until merges fold them, 16 bytes each. Holding each field's
/// newest value as well (an `argMax` state per field) made it nearly as big
/// as the fact table at a million series, where every insert touches as
/// many series as rows, and halved ingest there.
pub fn build_create_latest_table_sql(latest: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {latest} (`series_id` UInt64 CODEC(Delta, ZSTD(1)), \
         `time` SimpleAggregateFunction(max, DateTime64(9, 'UTC')) CODEC(ZSTD(1))) \
         ENGINE = AggregatingMergeTree ORDER BY `series_id`"
    )
}

fn latest_select(fact: &str) -> String {
    format!(
        "SELECT `series_id`, `__hb_t` AS `time` FROM (SELECT `series_id`, max(`time`) AS `__hb_t` FROM {fact} GROUP BY `series_id`)"
    )
}

pub fn build_create_latest_view_sql(mv: &str, latest: &str, fact: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {mv} TO {latest} AS {}",
        latest_select(fact)
    )
}

pub fn build_latest_backfill_sql(latest: &str, fact: &str) -> String {
    format!(
        "INSERT INTO {latest} (`series_id`, `time`) {} SETTINGS max_threads = 2",
        latest_select(fact)
    )
}

pub fn build_create_overwrites_table_sql(overwrites: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {overwrites} (`start` Int64, `end` Int64, `logged` DateTime DEFAULT now()) \
         ENGINE = MergeTree ORDER BY `start`"
    )
}

async fn load_watermarks(
    session: &dyn ExtrasSql,
    latest: &str,
    series: &[u64],
) -> Result<HashMap<u64, i64>, HyperbytedbError> {
    let mut out = HashMap::with_capacity(series.len());
    for chunk in series.chunks(50_000) {
        let ids = chunk
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let rows = text(
            session,
            &format!(
                "SELECT `series_id`, toInt64(toUnixTimestamp64Nano(max(`time`))) FROM {latest} WHERE `series_id` IN ({ids}) GROUP BY `series_id`"
            ),
        )
        .await?;
        for line in rows.lines() {
            if let Some((sid, t)) = parse_pair(line) {
                out.insert(sid, t);
            }
        }
    }
    Ok(out)
}

fn parse_pair(line: &str) -> Option<(u64, i64)> {
    let mut it = line.split('\t').map(str::trim);
    let a = it.next()?;
    let b = it.next()?;
    let a = a
        .parse::<u64>()
        .or_else(|_| a.parse::<i64>().map(|v| v as u64))
        .ok()?;
    Some((a, b.parse().ok()?))
}

fn is_unknown_table(msg: &str) -> bool {
    msg.contains("UNKNOWN_TABLE") || msg.contains("Code: 60")
}

async fn run(session: &dyn ExtrasSql, sql: String) -> Result<(), HyperbytedbError> {
    text(session, &sql).await.map(|_| ())
}

async fn text(session: &dyn ExtrasSql, sql: &str) -> Result<String, HyperbytedbError> {
    session.text(sql).await
}

async fn scalar_u64(session: &dyn ExtrasSql, sql: &str) -> Result<u64, HyperbytedbError> {
    let raw = text(session, sql).await?;
    raw.trim()
        .parse()
        .map_err(|e| HyperbytedbError::Internal(format!("expected a count from {sql}: {e}").into()))
}

async fn arrow_query(
    session: &dyn ExtrasSql,
    sql: String,
) -> Result<Vec<RecordBatch>, HyperbytedbError> {
    session.arrow(sql).await
}

/// Where the statements of this module run: chDB in production, the
/// simulation's store under test. Every statement goes through these two
/// calls, so a store that answers them runs this module unchanged.
#[async_trait::async_trait]
pub trait ExtrasSql: Send + Sync {
    /// Run `sql`; its result as TabSeparated text.
    async fn text(&self, sql: &str) -> Result<String, HyperbytedbError>;
    /// Run `sql`; its result as Arrow batches.
    async fn arrow(&self, sql: String) -> Result<Vec<RecordBatch>, HyperbytedbError>;
}

#[async_trait::async_trait]
impl ExtrasSql for SharedSession {
    async fn text(&self, sql: &str) -> Result<String, HyperbytedbError> {
        let pool = self.pool()?;
        let sql = sql.to_string();
        tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                crate::adapters::chdb::session::execute_connection(
                    conn,
                    &sql,
                    chdb_rust::format::OutputFormat::TabSeparated,
                )
                .map_err(|e| HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e)))
                .and_then(|r| {
                    r.data_utf8().map_err(|e| {
                        HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                    })
                })
            })
        })
        .await
        .map_err(|e| HyperbytedbError::Internal(format!("chDB join error: {e}").into()))?
    }

    async fn arrow(&self, sql: String) -> Result<Vec<RecordBatch>, HyperbytedbError> {
        let pool = self.pool()?;
        tokio::task::spawn_blocking(move || {
            pool.with_connection(|conn| {
                let reader = conn.query_arrow(&sql).map_err(|e| {
                    HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                })?;
                reader
                    .map(|b| {
                        b.map_err(|e| {
                            HyperbytedbError::Chdb(crate::error::ChainedError::from_error(e))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
        })
        .await
        .map_err(|e| HyperbytedbError::Internal(format!("chDB join error: {e}").into()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracking() -> Tracking {
        Tracking {
            watermarks: HashMap::new(),
            complete: true,
            current: Bloom::with_keys(1024),
            previous: Bloom::with_keys(1024),
            generation: 2,
            started: Instant::now(),
            logged: Vec::new(),
            logged_at: HashMap::new(),
        }
    }

    #[test]
    fn new_times_and_new_series_are_never_looked_up() {
        let mut t = tracking();
        t.record(&[(1, 100), (1, 200)]);
        assert!(t.candidates(&[(1, 300), (2, 50)]).is_empty());
    }

    #[test]
    fn an_older_time_is_looked_up_only_if_it_may_be_stored() {
        let mut t = tracking();
        t.record(&[(1, 100), (1, 300)]);
        // 200 arrived out of order: below the watermark, not in the filter.
        assert!(t.candidates(&[(1, 200)]).is_empty());
        // 100 was inserted: an overwrite.
        assert_eq!(t.candidates(&[(1, 100), (1, 200)]), vec![0]);
    }

    #[test]
    fn times_older_than_the_filters_cover_are_looked_up() {
        let mut t = tracking();
        t.record(&[(1, 100)]);
        t.rotate();
        t.record(&[(1, 200)]);
        t.rotate();
        t.record(&[(1, 300)]);
        // 150 is above the watermark at the start of the previous
        // generation (100): the filters cover it, and it was never inserted.
        assert!(t.candidates(&[(1, 150)]).is_empty());
        // 50 is below it: anything could be stored there.
        assert_eq!(t.candidates(&[(1, 50)]), vec![0]);
        t.rotate();
        t.rotate();
        // Two quiet generations later the filters cover nothing of it.
        assert_eq!(t.candidates(&[(1, 250)]), vec![0]);
    }

    #[test]
    fn a_loaded_watermark_looks_up_everything_at_or_below_it() {
        let mut t = tracking();
        t.complete = false;
        assert_eq!(t.unknown_series(&[(7, 1), (7, 2), (8, 1)]), vec![7, 8]);
        t.learn(&[7, 8], &HashMap::from([(7, 100)]));
        assert_eq!(t.candidates(&[(7, 100), (7, 101), (8, 5)]), vec![0]);
    }

    #[test]
    fn bloom_has_no_false_negatives() {
        let mut b = Bloom::with_keys(10_000);
        for i in 0..10_000 {
            b.insert(i % 97, i as i64 * 10);
        }
        assert!((0..10_000).all(|i| b.contains(i % 97, i as i64 * 10)));
        let false_hits = (0..10_000)
            .filter(|i| b.contains(i % 97, *i as i64 * 10 + 5))
            .count();
        assert!(false_hits < 40, "{false_hits}");
    }

    #[test]
    fn windows_split_on_long_gaps_and_merge_on_overlap() {
        let h = WINDOW_GAP_NS;
        assert_eq!(windows_of(&[1, 5, 10]), vec![(1, 11)]);
        assert_eq!(
            windows_of(&[1, 2 + 2 * h]),
            vec![(1, 2), (2 + 2 * h, 3 + 2 * h)]
        );
        assert_eq!(
            merged_windows(&[(5, 9), (1, 5), (20, 30)]),
            vec![(1, 9), (20, 30)]
        );
    }

    #[test]
    fn partition_ids_are_utc_days() {
        let day = 86_400_000_000_000i64;
        // 2026-01-01T00:00:00Z
        let jan1 = 1_767_225_600_000_000_000i64;
        assert_eq!(
            partition_days(jan1 + 5, jan1 + day + 1),
            vec!["20260101", "20260102"]
        );
    }

    #[test]
    fn latest_view_keeps_time_apart_from_its_alias() {
        let sql = build_create_latest_view_sql("`v`", "`l`", "`f`");
        assert!(
            sql.contains("max(`time`) AS `__hb_t` FROM `f` GROUP BY `series_id`"),
            "{sql}"
        );
        assert!(
            sql.contains("SELECT `series_id`, `__hb_t` AS `time` FROM ("),
            "{sql}"
        );
        let ddl = build_create_latest_table_sql("`l`");
        assert!(
            ddl.contains("`time` SimpleAggregateFunction(max, DateTime64(9, 'UTC'))"),
            "{ddl}"
        );
    }

    /// `(series_id, time, ingest_seq, a, b)`.
    type Row = (u64, i64, u64, Option<f64>, Option<i64>);
    /// `(series_id, time, newest ingest_seq, (a, its seq), (b, its seq))`.
    type StoredRow = (u64, i64, u64, (Option<f64>, u64), (Option<i64>, u64));

    fn batch(rows: &[Row]) -> RecordBatch {
        use arrow::array::{Float64Array, Int64Array, TimestampNanosecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        let schema = Schema::new(vec![
            Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("origin_node_id", DataType::UInt64, false),
            Field::new("ingest_seq", DataType::UInt64, false),
            Field::new("series_id", DataType::UInt64, false),
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())
                        .with_timezone("UTC"),
                ),
                Arc::new(UInt64Array::from(vec![1u64; rows.len()])),
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    /// Stored rows in the shape [`TableExtras::stored_rows`] reads them.
    fn stored(rows: &[StoredRow]) -> Stored {
        use arrow::array::{Float64Array, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Schema::new(vec![
            Field::new("series_id", DataType::UInt64, false),
            Field::new("__hb_t", DataType::Int64, false),
            Field::new("__hb_seq", DataType::UInt64, false),
            Field::new("__hb_v0", DataType::Float64, true),
            Field::new("__hb_s0", DataType::UInt64, false),
            Field::new("__hb_v1", DataType::Int64, true),
            Field::new("__hb_s1", DataType::UInt64, false),
        ]);
        let rb = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3.0).collect::<Vec<_>>(),
                )),
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.3.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.4.0).collect::<Vec<_>>(),
                )),
                Arc::new(UInt64Array::from(
                    rows.iter().map(|r| r.4.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        Stored {
            fields: vec!["a".into(), "b".into()],
            rows: rows
                .iter()
                .enumerate()
                .map(|(i, r)| ((r.0, r.1), (0, i)))
                .collect(),
            batches: vec![rb],
        }
    }

    #[test]
    fn a_later_partial_write_keeps_the_stored_fields_it_lacks() {
        // Stored: a=1.5 at seq 10. New write of the same point: b=7 at seq 20.
        let b = batch(&[(1, 100, 20, None, Some(7)), (2, 100, 21, Some(9.0), None)]);
        let keys = batch_keys(&b).unwrap();
        let s = stored(&[(1, 100, 10, (Some(1.5), 10), (None, 0))]);
        let out = merge_stored(b, &keys, &s).unwrap();
        let a = out
            .column(4)
            .as_primitive::<arrow::datatypes::Float64Type>();
        let bb = out.column(5).as_primitive::<Int64Type>();
        let seq = out.column(2).as_primitive::<UInt64Type>();
        assert_eq!((a.value(0), bb.value(0), seq.value(0)), (1.5, 7, 20));
        // A key with nothing stored is untouched.
        assert_eq!((a.value(1), bb.is_null(1), seq.value(1)), (9.0, true, 21));
    }

    /// Two writes of one point flushed in one insert: one row, each field
    /// from the newer write that has it. Screening compares a batch with
    /// what is stored, not with itself: kept as two rows, the pair was never
    /// logged (both read as stored), and the later, partial row took its
    /// missing fields from the stored row instead of the batch's earlier one.
    #[test]
    fn a_key_twice_in_one_batch_is_folded_into_one_row() {
        let b = batch(&[
            (1, 100, 20, Some(1.0), Some(5)),
            (2, 100, 21, Some(9.0), None),
            (1, 100, 22, None, Some(6)),
            (1, 100, 19, Some(0.5), None),
        ]);
        let keys = batch_keys(&b).unwrap();
        let out = fold_repeated(b, &keys).unwrap();
        assert_eq!(out.num_rows(), 2);
        let sid = out.column(3).as_primitive::<UInt64Type>();
        let seq = out.column(2).as_primitive::<UInt64Type>();
        let a = out
            .column(4)
            .as_primitive::<arrow::datatypes::Float64Type>();
        let bb = out.column(5).as_primitive::<Int64Type>();
        assert_eq!(
            (sid.value(0), seq.value(0), a.value(0), bb.value(0)),
            (1, 22, 1.0, 6)
        );
        assert_eq!((sid.value(1), seq.value(1), a.value(1)), (2, 21, 9.0));
        assert!(bb.is_null(1));
    }

    #[test]
    fn an_older_write_arriving_late_loses_to_the_stored_newer_one() {
        // Stored a=2 at seq 30; the late write has a=1 (seq 20) and b=5.
        let b = batch(&[(1, 100, 20, Some(1.0), Some(5))]);
        let keys = batch_keys(&b).unwrap();
        let s = stored(&[(1, 100, 30, (Some(2.0), 30), (None, 0))]);
        let out = merge_stored(b, &keys, &s).unwrap();
        let a = out
            .column(4)
            .as_primitive::<arrow::datatypes::Float64Type>();
        let bb = out.column(5).as_primitive::<Int64Type>();
        let seq = out.column(2).as_primitive::<UInt64Type>();
        assert_eq!((a.value(0), bb.value(0), seq.value(0)), (2.0, 5, 30));
    }

    /// One stored row of key (1, 100): its `ingest_seq`, fields, and field
    /// versions, as an insert left it.
    type Kept = (
        u64,
        Option<f64>,
        Option<i64>,
        std::collections::BTreeMap<String, u64>,
    );

    /// What the lookup SQL reads from `kept`: per field, the value of the
    /// write with the highest field version, and that version.
    fn looked_up(kept: &[Kept]) -> Option<StoredRow> {
        let seq_of = |k: &Kept, f: &str| k.3.get(f).copied().unwrap_or(k.0);
        let a = kept
            .iter()
            .filter(|k| k.1.is_some())
            .max_by_key(|k| seq_of(k, "a"))
            .map(|k| (k.1, seq_of(k, "a")));
        let b = kept
            .iter()
            .filter(|k| k.2.is_some())
            .max_by_key(|k| seq_of(k, "b"))
            .map(|k| (k.2, seq_of(k, "b")));
        let seq = kept.iter().map(|k| k.0).max()?;
        Some((1, 100, seq, a.unwrap_or((None, 0)), b.unwrap_or((None, 0))))
    }

    /// Insert `write` into `kept` the way an insert is screened: merged with
    /// what is stored, if anything.
    fn apply(kept: &mut Vec<Kept>, write: Row) {
        let b = batch(&[write]);
        let keys = batch_keys(&b).unwrap();
        let out = match looked_up(kept) {
            Some(row) => merge_stored(b, &keys, &stored(&[row])).unwrap(),
            None => b,
        };
        let seqs = read_field_seqs(&out)
            .unwrap()
            .unwrap_or_else(|| vec![Default::default(); out.num_rows()]);
        let a = out
            .column(4)
            .as_primitive::<arrow::datatypes::Float64Type>();
        let bb = out.column(5).as_primitive::<Int64Type>();
        kept.push((
            out.column(2).as_primitive::<UInt64Type>().value(0),
            (!a.is_null(0)).then(|| a.value(0)),
            (!bb.is_null(0)).then(|| bb.value(0)),
            seqs[0].clone(),
        ));
    }

    /// The writes `a=1` (seq 1), `a=2` (seq 2) and `b=5` (seq 3) of one
    /// point, applied in two orders, as two replicas of an asynchronously
    /// replicated write can. Stamping merged fields with the row's
    /// `ingest_seq` lost which write set them: the replica that got `a=2`
    /// last kept `a=1`, merged in by the `b=5` write at seq 3.
    #[test]
    fn replicas_applying_writes_in_different_orders_agree() {
        let w1 = (1, 100, 1, Some(1.0), None);
        let w2 = (1, 100, 2, Some(2.0), None);
        let w3 = (1, 100, 3, None, Some(5));
        let mut in_order = Vec::new();
        for w in [w1, w2, w3] {
            apply(&mut in_order, w);
        }
        let mut late = Vec::new();
        for w in [w1, w3, w2] {
            apply(&mut late, w);
        }
        let read = |kept: &[Kept]| {
            let r = looked_up(kept).unwrap();
            (r.3.0, r.4.0)
        };
        assert_eq!(read(&in_order), (Some(2.0), Some(5)));
        assert_eq!(read(&late), (Some(2.0), Some(5)));
        // The row a merge keeps (highest seq, then the later insert) has
        // every field at its newest too.
        let last = |kept: &[Kept]| {
            let top = kept.iter().map(|k| k.0).max().unwrap();
            let k = kept.iter().rev().find(|k| k.0 == top).unwrap();
            (k.1, k.2)
        };
        assert_eq!(last(&in_order), (Some(2.0), Some(5)));
        assert_eq!(last(&late), (Some(2.0), Some(5)));
    }

    /// Folding a batch's repeated key keeps the version of each field it
    /// takes from an older row.
    #[test]
    fn folding_keeps_the_versions_of_older_rows_fields() {
        let b = batch(&[(1, 100, 20, Some(1.0), None), (1, 100, 22, None, Some(6))]);
        let keys = batch_keys(&b).unwrap();
        let out = fold_repeated(b, &keys).unwrap();
        let seqs = read_field_seqs(&out).unwrap().unwrap();
        assert_eq!(
            seqs,
            vec![std::collections::BTreeMap::from([("a".to_string(), 20)])]
        );
    }
}

#[cfg(test)]
mod tsbs_sim {
    use super::*;

    /// TSBS cpu-only: 4,000 series, a point each every 10 s, written by 8
    /// clients in 10,000-row requests that arrive up to 8 apart, flushed in
    /// chunks of up to 40 requests cut into 50,000-row slices, four screened
    /// at a time in any order. Nothing is written twice, so nearly nothing
    /// should be looked up.
    #[test]
    fn out_of_order_slices_are_rarely_looked_up() {
        let mut t = Tracking {
            watermarks: HashMap::new(),
            complete: true,
            current: Bloom::with_keys(BLOOM_MIN_KEYS),
            previous: Bloom::with_keys(BLOOM_MIN_KEYS),
            generation: 2,
            started: Instant::now(),
            logged: Vec::new(),
            logged_at: HashMap::new(),
        };
        let hosts = 4000u64;
        let mut rows: Vec<(u64, i64)> = Vec::new();
        for ts in 0..1500i64 {
            for h in 0..hosts {
                rows.push((splitmix(h), 1_767_225_600_000_000_000 + ts * 10_000_000_000));
            }
        }
        let mut x = 0x9e37u64;
        let mut rnd = |n: usize| {
            x = splitmix(x);
            (x % n.max(1) as u64) as usize
        };
        let mut requests: Vec<&[(u64, i64)]> = rows.chunks(10_000).collect();
        for i in 0..requests.len() {
            let j = (i + rnd(8)).min(requests.len() - 1);
            requests.swap(i, j);
        }
        let mut looked_up = 0usize;
        let mut i = 0;
        while i < requests.len() {
            let take = 1 + rnd(40);
            let chunk: Vec<(u64, i64)> = requests[i..(i + take).min(requests.len())].concat();
            i += take;
            let mut slices: Vec<&[(u64, i64)]> = chunk.chunks(50_000).collect();
            // Four in flight: a slice starts at most three places early.
            for k in 0..slices.len() {
                let j = (k + rnd(4)).min(slices.len() - 1);
                slices.swap(k, j);
            }
            for s in slices {
                looked_up += t.candidates(s).len();
                t.record(s);
            }
        }
        eprintln!(
            "looked up {looked_up} of {} (generation {})",
            rows.len(),
            t.generation
        );
        assert!(
            looked_up < rows.len() / 1000,
            "{looked_up} of {}",
            rows.len()
        );
    }
}
