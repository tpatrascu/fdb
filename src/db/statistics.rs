//! What the planner is told about a table, apart from what the table itself knows.
//!
//! Each write counts in [`TableStatistics`]. After enough of them, it wakes [`StatisticsThread`]. That
//! compares the table with the last *edition* of its statistics. If another plan may have become
//! better, it replaces the sample and gives the edition a new number (ST-5).
//!
//! Temporary tables are checked by the session that owns them, because nobody else may read their
//! pages.

use super::*;
use crate::btree::{live_rows_of_leaf, sample_leaf};
use crate::index::{PrefixNdv, sample_prefix_ndv};
use crate::sql::opt::stats::{STATS_SAMPLE_LEAVES, SampleSummary, TableSample};
use crate::sql::prepared::{TableNow, TableRead};
use crate::sql::temp_store::SessionTempStore;

/// Memory for the rows of all samples of a database. Above that, a new one has only its numbers for
/// each column.
pub(super) const MAX_SAMPLED_BYTES: usize = 16 << 20;

/// Any plan is fast for a table with fewer rows, so it counts as one with this many.
pub(crate) const FEW_ROWS: u64 = 64;

/// Editions have to be this far apart, unless the table has doubled.
pub(crate) const EDITION_DELAY: Duration = Duration::from_secs(10);

/// Belongs to a table for as long as the table exists: `TRUNCATE` replaces the handle of a table, and
/// the new one takes these numbers over. If they began again, they could reach a number that an old
/// plan remembers, and the plan would count as current. So none of them ever goes down.
#[derive(Debug)]
pub(crate) struct TableStatistics {
    /// Goes up when an index comes or goes, under the same lock as the list of indexes.
    index_epoch: AtomicU64,
    /// Rows inserted, updated and deleted since the database was opened, also by transactions that
    /// are not committed or were rolled back.
    changes: AtomicU64,
    /// The table has to be checked when `changes` gets here.
    check_at: AtomicU64,
    /// The thread will check the table, so writes need not wake it.
    queued: AtomicBool,
    /// The last check found another table, but too early for a new edition, or it failed.
    early: AtomicBool,
    /// Goes up when the table has become so different that another plan may be better. `0` until
    /// somebody asks for it.
    edition: AtomicU64,
    /// What the edition was made for. Held during a check, so that only one runs at a time.
    basis: Mutex<Basis>,
    /// Only locked to take or replace the `Arc`, never while pages are read.
    sample: Mutex<Option<Arc<KeptSample>>>,
    /// How many different keys its indexes have. Removed together with the sample.
    index_keys: Mutex<Vec<KeptKeys>>,
    /// A statement has used the sample since the last edition.
    sample_used: AtomicBool,
    /// Held while a statement takes the first sample, so that others wait for it.
    first_sample: Mutex<()>,
}

/// What was counted for the first `columns` columns of an index, and in which edition of the table.
/// Counting reads some leaves, which takes longer than all the rest of planning a small statement.
#[derive(Debug, Clone, Copy)]
struct KeptKeys {
    index: IndexId,
    columns: usize,
    edition: u64,
    entries: f64,
    distinct: f64,
}

#[derive(Debug, Clone, Copy)]
struct Basis {
    rows: u64,
    changes: u64,
    /// When the edition was made. `None` before the first one.
    at: Option<Instant>,
    /// The next check, if the last one was too early or failed.
    again: Option<Again>,
}

#[derive(Debug, Clone, Copy)]
struct Again {
    /// The edition is due then,
    at: Instant,
    /// or if the table has doubled, which has to be looked at after this many changes.
    changes: u64,
}

/// What a check found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checked {
    Same,
    NewEdition,
    /// The table is different, but the last edition is too recent.
    CheckAgain(Instant),
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while pages were read leaves nothing half done.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl TableStatistics {
    pub(crate) fn new(table_id: TableId) -> Self {
        Self {
            index_epoch: AtomicU64::new(0),
            changes: AtomicU64::new(0),
            // Nobody plans with system tables.
            check_at: AtomicU64::new(if table_id.is_system() {
                u64::MAX
            } else {
                FEW_ROWS
            }),
            queued: AtomicBool::new(false),
            early: AtomicBool::new(false),
            edition: AtomicU64::new(0),
            basis: Mutex::new(Basis {
                rows: 0,
                changes: 0,
                at: None,
                again: None,
            }),
            sample: Mutex::new(None),
            index_keys: Mutex::default(),
            sample_used: AtomicBool::new(false),
            first_sample: Mutex::new(()),
        }
    }

    pub(crate) fn index_epoch(&self) -> u64 {
        self.index_epoch.load(AtomicOrdering::Acquire)
    }

    /// Call it while the list of indexes is locked for writing.
    pub(crate) fn indexes_change(&self) {
        self.index_epoch.fetch_add(1, AtomicOrdering::AcqRel);
    }

    /// A row is inserted, updated or deleted.
    pub(super) fn row_changes(&self) {
        self.changes.fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// The pages are different without a write, as after `VACUUM`.
    pub(super) fn check_soon(&self) {
        if self.check_at.load(AtomicOrdering::Relaxed) != u64::MAX {
            let changes = self.changes.load(AtomicOrdering::Relaxed);
            self.check_at.store(changes, AtomicOrdering::Relaxed);
        }
    }

    /// The table has another tree, and the former one had about `rows` rows.
    pub(crate) fn tree_replaced(&self, rows: u64) {
        self.changes.fetch_add(rows, AtomicOrdering::Relaxed);
        self.remove_sample();
        self.check_soon();
    }

    /// Call it after the change that makes the sample useless.
    pub(super) fn remove_sample(&self) {
        *lock(&self.sample) = None;
        lock(&self.index_keys).clear();
    }

    /// The number of the statistics. The first statement that asks records what the table looks like,
    /// so that the first check can compare. Statements check their temporary tables here.
    pub(crate) fn edition(&self, pages: &TablePages<'_>, now: Instant) -> u64 {
        let known = self.edition.load(AtomicOrdering::Acquire);
        if known == 0 {
            self.first_edition(pages, now);
        } else if matches!(pages.place, Place::Session(_)) && self.is_due() {
            // Estimates never make a statement fail. A check that failed is not repeated at once.
            let _ = self.check(pages, now, false);
        }
        self.edition.load(AtomicOrdering::Acquire)
    }

    /// Whether the thread has to be woken. Only the first who asks has to do that.
    fn wakes_thread(&self) -> bool {
        self.changes.load(AtomicOrdering::Relaxed) >= self.check_at.load(AtomicOrdering::Relaxed)
            && !self.queued.load(AtomicOrdering::Relaxed)
            && !self.queued.swap(true, AtomicOrdering::AcqRel)
    }

    /// Whether a check would do something.
    pub(super) fn is_due(&self) -> bool {
        self.changes.load(AtomicOrdering::Relaxed) >= self.check_at.load(AtomicOrdering::Relaxed)
            || self.early.load(AtomicOrdering::Relaxed)
    }

    fn first_edition(&self, pages: &TablePages<'_>, now: Instant) {
        let mut basis = lock(&self.basis);
        if basis.at.is_some() {
            return;
        }
        let changes = self.changes.load(AtomicOrdering::Relaxed);
        let rows = pages.rows().unwrap_or(0).max(FEW_ROWS);
        self.check_at.store(
            changes + rows.div_ceil(4).max(FEW_ROWS),
            AtomicOrdering::Relaxed,
        );
        *basis = Basis {
            rows,
            changes,
            at: Some(now),
            again: None,
        };
        self.edition.store(1, AtomicOrdering::Release);
    }

    /// Compare the table with the last edition. If a new one is due, replace the sample if somebody
    /// uses it, and then raise the number. `force` does all that in any case.
    ///
    /// After an error, edition and sample are as before, and the check is [repeated](Self::again_at)
    /// later. So neither a write nor a statement repeats it at once.
    pub(crate) fn check(
        &self,
        pages: &TablePages<'_>,
        now: Instant,
        force: bool,
    ) -> Result<Checked> {
        let mut basis = lock(&self.basis);
        // First this and then the changes: a write after that wakes the thread again. With `force`, the
        // table can still be in the queue, and must not get there twice.
        if !force {
            self.queued.store(false, AtomicOrdering::SeqCst);
        }
        let changes = self.changes.load(AtomicOrdering::SeqCst);
        if !force
            && let Some(again) = basis.again
            && now < again.at
            && changes < again.changes
        {
            // `check_soon` has changed it.
            self.check_at.store(again.changes, AtomicOrdering::Relaxed);
            return Ok(Checked::CheckAgain(again.at));
        }
        // First as if the check failed, because it can also panic. The longer it fails, the more rarely
        // it is repeated.
        let next = changes + basis.rows.div_ceil(4).max(FEW_ROWS);
        self.check_at.store(next, AtomicOrdering::Relaxed);
        basis.again = basis.at.map(|edition| Again {
            at: now + EDITION_DELAY.max(now.saturating_duration_since(edition)),
            changes: next,
        });
        self.early
            .store(basis.again.is_some(), AtomicOrdering::Relaxed);
        let rows = pages.rows()?.max(FEW_ROWS);
        // Rows that were deleted still count in the estimate until `VACUUM`, and nobody changes them.
        let live = pages.live_rows()?.clamp(FEW_ROWS, rows);
        let mut next = changes + live.div_ceil(4).max(FEW_ROWS);
        // Half of the rows, like for a table that shrinks. An `UPDATE` of all rows has to count, but
        // their number is an estimate. If rows were deleted before, it can be half as large again as
        // the real one.
        let many = basis.changes + basis.rows.min(live).div_ceil(2);
        // The thread always comes a little late, so the next quarter could end after the writes do.
        if changes < many {
            next = next.min(many);
        }
        self.check_at.store(next, AtomicOrdering::Relaxed);
        match basis.at {
            _ if force => {}
            // Nobody has asked for the edition, so nobody has to know about another one.
            None => return Ok(Checked::Same),
            Some(at) => {
                let doubled = rows >= basis.rows * 2;
                let other = rows * 2 <= basis.rows || changes >= many;
                if !doubled && !other {
                    self.early.store(false, AtomicOrdering::Relaxed);
                    basis.again = None;
                    return Ok(Checked::Same);
                }
                let due = at + EDITION_DELAY;
                if !doubled && now < due {
                    basis.again = Some(Again {
                        at: due,
                        changes: next,
                    });
                    return Ok(Checked::CheckAgain(due));
                }
            }
        }
        // First the sample, then the number: who plans again because of the number finds the sample.
        let mut rows = rows;
        if force || self.sample_used.load(AtomicOrdering::Relaxed) {
            let sampled = pages.sample()?;
            self.sample_used.store(false, AtomicOrdering::Relaxed);
            if sampled.has_learned_size {
                rows = pages.rows().map_or(rows, |rows| rows.max(FEW_ROWS));
            }
            self.keep(pages, sampled);
        } else {
            self.remove_sample();
        }
        *basis = Basis {
            rows,
            changes,
            at: Some(now),
            again: None,
        };
        self.early.store(false, AtomicOrdering::Relaxed);
        self.edition.fetch_add(1, AtomicOrdering::Release);
        Ok(Checked::NewEdition)
    }

    /// When the table has to be checked again, even if nobody writes.
    fn again_at(&self) -> Option<Instant> {
        lock(&self.basis).again.map(|again| again.at)
    }

    /// Entries of an index and different values of its first `columns` columns, from `count` unless
    /// they are known for this edition.
    pub(crate) fn index_keys(
        &self,
        index: IndexId,
        columns: usize,
        count: impl FnOnce() -> Result<(f64, f64)>,
    ) -> Result<(f64, f64)> {
        // Before counting. If the edition changes meanwhile, the numbers count as old.
        let edition = self.edition.load(AtomicOrdering::Acquire);
        let is_same = |kept: &KeptKeys| kept.index == index && kept.columns == columns;
        let known = lock(&self.index_keys).iter().copied().find(is_same);
        if let Some(known) = known.filter(|known| known.edition == edition) {
            return Ok((known.entries, known.distinct));
        }
        let (entries, distinct) = count()?;
        // The next edition only comes with twice as many rows, so what was counted in an almost
        // empty index would be wrong for too long. It costs next to nothing to count again.
        if edition != 0 && entries >= FEW_ROWS as f64 {
            let mut kept = lock(&self.index_keys);
            // Also those of indexes that were dropped, which nobody asks for in this edition.
            kept.retain(|kept| kept.edition == edition && !is_same(kept));
            kept.push(KeptKeys {
                index,
                columns,
                edition,
                entries,
                distinct,
            });
        }
        Ok((entries, distinct))
    }

    /// The sample of the table. The first statement that needs one takes it, and others wait for it.
    /// `None` if a page cannot be read.
    pub(crate) fn sample(&self, pages: &TablePages<'_>) -> Option<Arc<KeptSample>> {
        let kept = || {
            let sample = self.usable_sample(pages)?;
            self.sample_used.store(true, AtomicOrdering::Relaxed);
            Some(sample)
        };
        if let Some(sample) = kept() {
            return Some(sample);
        }
        let _first = lock(&self.first_sample);
        kept().or_else(|| {
            let sampled = pages.sample().ok()?;
            let sample = Arc::clone(&sampled.sample);
            let has_learned_size = sampled.has_learned_size;
            self.keep(pages, sampled);
            self.sample_used.store(true, AtomicOrdering::Relaxed);
            if has_learned_size {
                self.correct_size(pages);
            }
            Some(sample)
        })
    }

    /// The sample of the table, if it has one that still fits. Does not count as use of it.
    pub(crate) fn usable_sample(&self, pages: &TablePages<'_>) -> Option<Arc<KeptSample>> {
        let columns = pages.table().ok()?.schema.read().unwrap().columns.len();
        let sample = lock(&self.sample).clone()?;
        // `ALTER TABLE` may have added a column while the sample was taken. An empty sample says
        // nothing once there are rows.
        let changes = self.changes.load(AtomicOrdering::Relaxed);
        let is_useful = sample.rows() > 0 || changes < sample.changes + FEW_ROWS;
        (sample.columns() == columns && is_useful).then_some(sample)
    }

    /// The edition was made when the size of the table was only a guess, and now it is known. The next
    /// check must not take the difference for growth.
    ///
    /// Waits for a check. That never waits for `first_sample`, which the caller holds.
    fn correct_size(&self, pages: &TablePages<'_>) {
        let Ok(rows) = pages.rows() else {
            return;
        };
        let mut basis = lock(&self.basis);
        if basis.at.is_some() {
            basis.rows = rows.max(FEW_ROWS);
            // If the guess was too high, the next check would come too late.
            let next = basis.changes + basis.rows.div_ceil(4).max(FEW_ROWS);
            self.check_at.fetch_min(next, AtomicOrdering::Relaxed);
        }
    }

    /// Keep a sample, unless the table got another tree while it was taken. An empty one of a single
    /// leaf costs nothing to take again. But if most rows are deleted and `VACUUM` has not run yet, all
    /// leaves that were read can be without a row.
    fn keep(&self, pages: &TablePages<'_>, sampled: Sampled) {
        let mut sample = lock(&self.sample);
        // `tree_replaced` comes after the new tree. So either the table is another one here, or the
        // sample is removed later.
        let same = (pages.table()).is_ok_and(|table| Arc::ptr_eq(&table, &sampled.table));
        *sample =
            (same && (sampled.sample.rows() > 0 || sampled.leaves > 1)).then_some(sampled.sample);
    }
}

#[cfg(test)]
impl TableStatistics {
    pub(crate) fn changes(&self) -> u64 {
        self.changes.load(AtomicOrdering::Relaxed)
    }

    pub(crate) fn current_edition(&self) -> u64 {
        self.edition.load(AtomicOrdering::Relaxed)
    }

    pub(crate) fn kept_sample(&self) -> Option<Arc<KeptSample>> {
        lock(&self.sample).clone()
    }

    pub(crate) fn sample_is_used(&self) {
        self.sample_used.store(true, AtomicOrdering::Relaxed);
    }
}

/// A sample that counts in the memory for all of them.
#[derive(Debug)]
pub(crate) struct KeptSample {
    summary: SampleSummary,
    /// The changes of the table before it was taken.
    changes: u64,
    memory: SampledMemory,
}

impl std::ops::Deref for KeptSample {
    type Target = SampleSummary;
    fn deref(&self) -> &SampleSummary {
        &self.summary
    }
}

/// Bytes of a counter, until this is dropped.
#[derive(Debug)]
struct SampledMemory {
    counter: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for SampledMemory {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, AtomicOrdering::Relaxed);
    }
}

impl KeptSample {
    /// Counts its rows in `counter`, or removes them if there is no more room.
    pub(super) fn new(
        mut summary: SampleSummary,
        changes: u64,
        counter: &Arc<AtomicUsize>,
        limit: usize,
    ) -> Self {
        let mut bytes = summary.values_bytes();
        let add = |used: usize| used.checked_add(bytes).filter(|&sum| sum <= limit);
        let relaxed = AtomicOrdering::Relaxed;
        if counter.try_update(relaxed, relaxed, add).is_err() {
            summary.remove_values();
            bytes = 0;
        }
        Self {
            summary,
            changes,
            memory: SampledMemory {
                counter: Arc::clone(counter),
                bytes,
            },
        }
    }
}

struct Sampled {
    table: Arc<TableHandle>,
    sample: Arc<KeptSample>,
    leaves: usize,
    /// The size of the table was a guess before.
    has_learned_size: bool,
}

/// Where a table can be found. While its pages are read, it can be dropped or truncated and its
/// pages freed. So each access looks up the table again, and fails if it is another one.
#[derive(Clone, Copy)]
pub(crate) struct TablePages<'a> {
    id: TableId,
    place: Place<'a>,
}

#[derive(Clone, Copy)]
enum Place<'a> {
    Database {
        bp: &'a BufferPool,
        gate: &'a RwLock<()>,
        catalog: &'a RwLock<CatalogState>,
        counters: &'a Counters,
        /// The one that counts its samples.
        samples: &'a AtomicU64,
        /// Set for the thread: whether it has to stop.
        stop: Option<&'a AtomicBool>,
    },
    /// Nobody else reads or writes the temporary tables of a session.
    Session(&'a SessionTempStore),
}

impl<'a> TablePages<'a> {
    pub(crate) fn temporary(id: TableId, store: &'a SessionTempStore) -> Self {
        Self {
            id,
            place: Place::Session(store),
        }
    }

    fn table(&self) -> Result<Arc<TableHandle>> {
        match self.place {
            Place::Database { catalog, .. } if !self.id.is_system() => {
                let catalog = catalog.read().unwrap();
                let table = catalog.tables_by_id.get(&self.id).cloned();
                table.ok_or(Error::TableIdNotFound(self.id))
            }
            Place::Database { .. } => Err(Error::TableIdNotFound(self.id)),
            Place::Session(store) => store.table(self.id),
        }
    }

    fn indexes(&self) -> Vec<Arc<IndexHandle>> {
        match self.place {
            Place::Database { catalog, .. } => {
                let catalog = catalog.read().unwrap();
                let ids = catalog.table_indexes.get(&self.id).into_iter().flatten();
                ids.filter_map(|id| catalog.indexes_by_id.get(id).cloned())
                    .collect()
            }
            Place::Session(store) => store.indexes(self.id).unwrap_or_default(),
        }
    }

    /// Read some pages of `table`. Checkpoints and `DROP TABLE` wait for that, so only a few.
    fn read<T>(
        &self,
        table: &Arc<TableHandle>,
        read: impl FnOnce(&BufferPool) -> Result<T>,
    ) -> Result<T> {
        let (bp, _gate) = match self.place {
            Place::Database {
                stop: Some(stop), ..
            } if stop.load(AtomicOrdering::Relaxed) => {
                return Err(Error::Cancelled);
            }
            #[cfg(not(test))]
            Place::Database { bp, gate, .. } => (bp, Some(gate.read().unwrap())),
            #[cfg(test)]
            Place::Database {
                bp, gate, counters, ..
            } => {
                counters.before_read.run()?;
                (bp, Some(gate.read().unwrap()))
            }
            Place::Session(store) => (&store.bp, None),
        };
        if !Arc::ptr_eq(&self.table()?, table) {
            return Err(Error::TableIdNotFound(self.id));
        }
        read(bp)
    }

    /// Whether [`Self::rows`] is more than a guess. Never for a table with a single leaf, whose rows
    /// are counted.
    pub(crate) fn knows_size(&self) -> bool {
        self.table().is_ok_and(|table| table.knows_leaf_occupancy())
    }

    /// The next free `RowId`. Reads no page.
    pub(crate) fn next_row_id(&self) -> Result<u64> {
        let table = self.table()?;
        Ok(table.next_row_id.load(AtomicOrdering::Relaxed))
    }

    pub(crate) fn rows(&self) -> Result<u64> {
        let table = self.table()?;
        let all = RowId(0)..RowId(u64::MAX);
        let plan = self.read(&table, |bp| split_table_morsels(bp, &table, all, 1))?;
        // Just after a leaf was split, the estimate is half as large again as the table.
        Ok((plan.est_row_count as u64).min(table.written_rows()))
    }

    /// Like [`Self::rows`], from the rows that are left on a few leaves. Otherwise, rows that were deleted
    /// and not removed by `VACUUM` still count.
    pub(crate) fn live_rows(&self) -> Result<u64> {
        let table = self.table()?;
        let all = RowId(0)..RowId(u64::MAX);
        let plan = self.read(&table, |bp| {
            split_table_morsels(bp, &table, all, STATS_SAMPLE_LEAVES)
        })?;
        if plan.est_leaf_count <= 1 {
            return Ok((plan.est_row_count as u64).min(table.written_rows()));
        }
        let mut found = 0;
        for morsel in &plan.morsels {
            found += self.read(&table, |bp| live_rows_of_leaf(bp, &table, morsel.start))?;
        }
        let leaves = plan.morsels.len().max(1);
        let rows = (found * plan.est_leaf_count).div_ceil(leaves) as u64;
        Ok(rows.min(table.written_rows()))
    }

    /// Count the values on a few leaves spread over the table. The first column of an index gets its
    /// distinct values from there.
    fn sample(&self) -> Result<Sampled> {
        let start = Instant::now();
        let sampled = self.take_sample()?;
        if let Place::Database {
            counters, samples, ..
        } = self.place
        {
            samples.fetch_add(1, AtomicOrdering::Relaxed);
            let nanos = start.elapsed().as_nanos() as u64;
            (counters.sampling_nanos).fetch_add(nanos, AtomicOrdering::Relaxed);
        }
        Ok(sampled)
    }

    fn take_sample(&self) -> Result<Sampled> {
        let table = self.table()?;
        let changes = (table.statistics.changes).load(AtomicOrdering::Relaxed);
        let types: Vec<_> = {
            let schema = table.schema.read().unwrap();
            schema
                .columns
                .iter()
                .map(|column| column.data_type)
                .collect()
        };
        let all = RowId(0)..RowId(u64::MAX);
        let plan = self.read(&table, |bp| {
            split_table_morsels(bp, &table, all, STATS_SAMPLE_LEAVES)
        })?;
        let mut leaves = std::collections::HashSet::new();
        // The same rows each time for the same state of the table.
        let seed =
            (self.id.0 as u64) << 32 ^ table.statistics.edition.load(AtomicOrdering::Relaxed);
        let mut sample = TableSample::new(types.len(), seed);
        for morsel in plan.morsels.iter().take(STATS_SAMPLE_LEAVES) {
            self.read(&table, |bp| {
                sample_leaf(bp, &table, morsel.start, &mut leaves, &mut sample)
            })?;
        }
        // The newest rows are behind them. Only the order of the columns needs the last leaf.
        let sampled_leaves = leaves.len();
        sample.begin_last(table.next_row_id.load(AtomicOrdering::Relaxed));
        if plan.est_leaf_count > 1 {
            self.read(&table, |bp| {
                sample_leaf(bp, &table, RowId(u64::MAX), &mut leaves, &mut sample)
            })?;
        }
        let mut sample = sample.summary(&types);
        // Without a row, these leaves say nothing about the others.
        let has_learned_size = plan.est_leaf_count > 1
            && sample.rows() > 0
            && table.learn_leaf_occupancy(sample.rows(), sampled_leaves as u64);
        let rows = match has_learned_size {
            true => plan.est_leaf_count as f64 * sample.rows() as f64 / sampled_leaves as f64,
            false => (plan.est_row_count as f64).max(1.0),
        };
        if (sample.rows() as f64) < rows {
            // By column. An index with long entries has few of them on the leaves that are read.
            let mut best: BTreeMap<usize, PrefixNdv> = BTreeMap::new();
            for index in self.indexes() {
                let Some(&column) = index.def.column_indices.first() else {
                    continue;
                };
                let Some(data_type) = types.get(column) else {
                    continue;
                };
                let known = self.read(&table, |bp| {
                    // The index may be gone, and its pages with it.
                    if !self
                        .indexes()
                        .iter()
                        .any(|other| Arc::ptr_eq(other, &index))
                    {
                        return Ok(None);
                    }
                    sample_prefix_ndv(bp, &index, &[*data_type]).map(Some)
                });
                match known {
                    Ok(Some(found)) => {
                        if best
                            .get(&column)
                            .is_none_or(|best| found.pairs > best.pairs)
                        {
                            best.insert(column, found);
                        }
                    }
                    // The next one that needs the sample takes it.
                    Err(Error::Cancelled) => return Err(Error::Cancelled),
                    _ => {}
                }
            }
            for (column, found) in best {
                sample.use_index(column, found.distinct, rows);
            }
        }
        let memory = match self.place {
            Place::Database { counters, .. } => &counters.sampled_rows,
            Place::Session(store) => &store.sampled_rows,
        };
        // The new sample takes the place of the old one, which goes away right after.
        let old = lock(&table.statistics.sample).clone();
        let limit = MAX_SAMPLED_BYTES + old.map_or(0, |old| old.memory.bytes);
        Ok(Sampled {
            table,
            sample: Arc::new(KeptSample::new(sample, changes, memory, limit)),
            leaves: sampled_leaves,
            has_learned_size,
        })
    }
}

impl CatalogState {
    /// The indexes of a table, to add or remove some. Every plan for the table is then out of date.
    pub(super) fn change_indexes(&mut self, table_id: TableId) -> &mut Vec<IndexId> {
        if let Some(table) = self.tables_by_id.get(&table_id) {
            table.statistics.indexes_change();
        }
        self.table_indexes.entry(table_id).or_default()
    }
}

/// Work of the statistics service since the database was opened. Temporary tables only count for the
/// plans.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatisticsStats {
    /// Samples that a statement had to take, because its table had none.
    pub samples_by_statements: u64,
    pub samples_by_thread: u64,
    /// Samples by [`Database::refresh_statistics`].
    pub samples_by_refresh: u64,
    pub sampling_time: Duration,
    /// How often a table was compared with its last edition.
    pub checks: u64,
    /// How often a table had become so different that prepared statements plan again.
    pub editions: u64,
    /// Memory of the samples that are kept now.
    pub sampled_bytes: usize,
    /// Checks that failed. The table keeps its sample and edition.
    pub failures: u64,
    pub last_error: Option<String>,
    /// How often a prepared statement got a new plan because of an index that came or went. Plans that
    /// only one execution uses do not count.
    pub plans_renewed_for_indexes: u64,
    /// The same because a table had a new edition.
    pub plans_renewed_for_data: u64,
}

#[cfg(test)]
pub(super) type BeforeRead = Box<dyn FnMut() -> Result<()> + Send>;

/// What a test wants to happen before the next pages are read.
#[cfg(test)]
#[derive(Default)]
struct ReadHook(Mutex<Option<BeforeRead>>);

#[cfg(test)]
impl std::fmt::Debug for ReadHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadHook")
    }
}

#[cfg(test)]
impl ReadHook {
    fn run(&self) -> Result<()> {
        // Not while it is locked, because the hook may change tables.
        let Some(mut hook) = lock(&self.0).take() else {
            return Ok(());
        };
        let result = hook();
        *lock(&self.0) = Some(hook);
        result
    }
}

#[derive(Debug, Default)]
struct Counters {
    #[cfg(test)]
    before_read: ReadHook,
    samples_by_statements: AtomicU64,
    samples_by_thread: AtomicU64,
    samples_by_refresh: AtomicU64,
    sampling_nanos: AtomicU64,
    checks: AtomicU64,
    editions: AtomicU64,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
    /// Memory of the rows in all samples, also of temporary tables.
    sampled_rows: Arc<AtomicUsize>,
    plans_renewed_for_indexes: AtomicU64,
    plans_renewed_for_data: AtomicU64,
}

#[derive(Default)]
struct Control {
    stop: bool,
    queue: VecDeque<TableId>,
    /// Tables whose new edition came too early or whose check failed, and when to check them again.
    later: BTreeMap<TableId, Instant>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// How often the thread had something to do.
    #[cfg(test)]
    wakeups: u64,
    #[cfg(test)]
    busy: bool,
    /// Added to the clock.
    #[cfg(test)]
    ahead: Duration,
}

impl Control {
    fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        let now = now + self.ahead;
        now
    }
}

#[derive(Debug, Clone, Copy)]
enum SampledBy {
    Statement,
    Thread,
    Refresh,
}

/// Checks tables after writes. It sleeps without a timer, unless a new edition has to wait.
///
/// Shared by the database and its thread. Holds no reference to the `Database`.
pub(super) struct StatisticsThread {
    bp: Arc<BufferPool>,
    gate: Arc<RwLock<()>>,
    catalog: Arc<RwLock<CatalogState>>,
    counters: Counters,
    /// Writers lock this while they hold locks of a table. So never take another lock with it.
    control: Mutex<Control>,
    wake: Condvar,
    stopping: AtomicBool,
}

impl StatisticsThread {
    pub(super) fn new(
        bp: Arc<BufferPool>,
        gate: Arc<RwLock<()>>,
        catalog: Arc<RwLock<CatalogState>>,
    ) -> Self {
        Self {
            bp,
            gate,
            catalog,
            counters: Counters::default(),
            control: Mutex::default(),
            wake: Condvar::new(),
            stopping: AtomicBool::new(false),
        }
    }

    pub(super) fn start(self: &Arc<Self>) -> Result<()> {
        let this = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("fdb-statistics".into())
            .spawn(move || this.run())?;
        lock(&self.control).thread = Some(thread);
        Ok(())
    }

    /// Waits for one page at most.
    pub(super) fn stop(&self) {
        self.stopping.store(true, AtomicOrdering::Relaxed);
        let thread = {
            let mut control = lock(&self.control);
            control.stop = true;
            control.thread.take()
        };
        self.wake.notify_all();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }

    /// A row of a permanent table is inserted, updated or deleted.
    #[inline]
    pub(super) fn row_changes(&self, table: &TableHandle) {
        table.statistics.row_changes();
        self.wake_for(table);
    }

    /// Wake the thread if the table has to be checked.
    #[inline]
    pub(super) fn wake_for(&self, table: &TableHandle) {
        if table.statistics.wakes_thread() {
            lock(&self.control).queue.push_back(table.table_id);
            self.wake.notify_all();
        }
    }

    fn pages(&self, id: TableId, by: SampledBy) -> TablePages<'_> {
        TablePages {
            id,
            place: Place::Database {
                bp: &self.bp,
                gate: &self.gate,
                catalog: &self.catalog,
                counters: &self.counters,
                samples: match by {
                    SampledBy::Statement => &self.counters.samples_by_statements,
                    SampledBy::Thread => &self.counters.samples_by_thread,
                    SampledBy::Refresh => &self.counters.samples_by_refresh,
                },
                stop: matches!(by, SampledBy::Thread).then_some(&self.stopping),
            },
        }
    }

    pub(super) fn plan_renewed(&self, for_data: bool) {
        let plans = match for_data {
            true => &self.counters.plans_renewed_for_data,
            false => &self.counters.plans_renewed_for_indexes,
        };
        plans.fetch_add(1, AtomicOrdering::Relaxed);
    }

    fn run(&self) {
        while let Some((id, now)) = self.next() {
            // A panic must not end the thread. The locks of a table are only held for reading.
            let checked = catch_unwind(AssertUnwindSafe(|| self.check(id, now, SampledBy::Thread)));
            self.check_later(id);
            let error = match checked {
                Ok(Ok(_)) => continue,
                // The table is gone, or the database closes.
                Ok(Err(Error::TableIdNotFound(_) | Error::Cancelled)) => continue,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "the check panicked".to_string(),
            };
            self.counters.failures.fetch_add(1, AtomicOrdering::Relaxed);
            *lock(&self.counters.last_error) = Some(format!("table {}: {error}", id.0));
        }
    }

    /// If the last check was too early or failed, let the thread repeat it.
    fn check_later(&self, id: TableId) {
        let table = self.pages(id, SampledBy::Thread).table();
        if let Some(at) = table.ok().and_then(|table| table.statistics.again_at()) {
            lock(&self.control).later.insert(id, at);
            self.wake.notify_all();
        }
    }

    /// Wait for the next table to check. `None` when the thread has to end.
    fn next(&self) -> Option<(TableId, Instant)> {
        let mut control = lock(&self.control);
        #[cfg(test)]
        {
            control.busy = false;
        }
        loop {
            if control.stop {
                return None;
            }
            let now = control.now();
            let first = control.later.iter().min_by_key(|(_, at)| **at);
            let first = first.map(|(&id, &at)| (id, at));
            let due = first.filter(|(_, at)| *at <= now).map(|(id, _)| id);
            if let Some(id) = control.queue.pop_front().or(due) {
                control.later.remove(&id);
                #[cfg(test)]
                {
                    control.wakeups += 1;
                    control.busy = true;
                }
                return Some((id, now));
            }
            control = match first {
                Some((_, at)) => {
                    let waited = self.wake.wait_timeout(control, at - now);
                    waited.unwrap_or_else(|poisoned| poisoned.into_inner()).0
                }
                None => (self.wake.wait(control)).unwrap_or_else(|poisoned| poisoned.into_inner()),
            };
        }
    }

    fn check(&self, id: TableId, now: Instant, by: SampledBy) -> Result<Checked> {
        let pages = self.pages(id, by);
        let statistics = Arc::clone(&pages.table()?.statistics);
        self.counters.checks.fetch_add(1, AtomicOrdering::Relaxed);
        let checked = statistics.check(&pages, now, matches!(by, SampledBy::Refresh))?;
        if checked == Checked::NewEdition {
            self.counters.editions.fetch_add(1, AtomicOrdering::Relaxed);
        }
        Ok(checked)
    }

    pub(super) fn stats(&self) -> StatisticsStats {
        let get = |counter: &AtomicU64| counter.load(AtomicOrdering::Relaxed);
        let tables: Vec<_> = {
            let catalog = self.catalog.read().unwrap();
            let tables = catalog.tables_by_id.values();
            tables.map(|table| Arc::clone(&table.statistics)).collect()
        };
        let bytes = tables.iter().map(|table| {
            let sample = lock(&table.sample);
            sample.as_ref().map_or(0, |sample| sample.memory_bytes())
        });
        StatisticsStats {
            samples_by_statements: get(&self.counters.samples_by_statements),
            samples_by_thread: get(&self.counters.samples_by_thread),
            samples_by_refresh: get(&self.counters.samples_by_refresh),
            sampling_time: Duration::from_nanos(get(&self.counters.sampling_nanos)),
            checks: get(&self.counters.checks),
            editions: get(&self.counters.editions),
            sampled_bytes: bytes.sum(),
            failures: get(&self.counters.failures),
            last_error: lock(&self.counters.last_error).clone(),
            plans_renewed_for_indexes: get(&self.counters.plans_renewed_for_indexes),
            plans_renewed_for_data: get(&self.counters.plans_renewed_for_data),
        }
    }
}

#[cfg(test)]
impl StatisticsThread {
    /// Let the thread believe that this much time has passed.
    pub(super) fn advance_clock(&self, by: Duration) {
        lock(&self.control).ahead += by;
        self.wake.notify_all();
    }

    /// Call `hook` before the pages of a table are read, each time. Afterwards, `None` ends that.
    pub(super) fn before_read(&self, hook: Option<BeforeRead>) {
        *lock(&self.counters.before_read.0) = hook;
    }

    /// Whether it has done everything, apart from what has to wait.
    pub(super) fn is_idle(&self) -> bool {
        let control = lock(&self.control);
        let now = control.now();
        control.queue.is_empty() && !control.busy && control.later.values().all(|at| *at > now)
    }

    /// How often it had something to do, and whether it has a timer.
    pub(super) fn activity(&self) -> (u64, bool) {
        let control = lock(&self.control);
        (control.wakeups, !control.later.is_empty())
    }
}

impl Database {
    pub(crate) fn table_pages(&self, id: TableId) -> TablePages<'_> {
        self.statistics.pages(id, SampledBy::Statement)
    }

    /// Bring the statistics of a table up to date now. Afterwards, prepared statements that depend on
    /// them plan again.
    ///
    /// The database does this by itself after enough changes, but at most every 10 seconds for a table
    /// that does not grow. Use it if you have just replaced most values of a table, and the next query
    /// must have the best plan.
    pub fn refresh_statistics(&self, table_id: TableId) -> Result<()> {
        let checked = (self.statistics).check(table_id, Instant::now(), SampledBy::Refresh);
        if checked.is_err() {
            self.statistics.check_later(table_id);
        }
        checked.map(|_| ())
    }

    /// The memory that the rows of all samples need, for [`SessionTempStore`].
    pub(crate) fn sampled_rows(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.statistics.counters.sampled_rows)
    }

    /// Count a prepared statement that got a new plan.
    pub(crate) fn plan_renewed(&self, for_data: bool) {
        self.statistics.plan_renewed(for_data);
    }

    /// Statements work without the thread too, but with old estimates.
    #[doc(hidden)]
    pub fn stop_statistics_thread(&self) {
        self.statistics.stop();
    }

    /// What became of the table since a plan was made.
    pub(crate) fn table_since(&self, read: &TableRead) -> TableNow {
        let catalog = self.catalog.read().unwrap();
        let Some(table) = catalog.tables_by_id.get(&read.table_id) else {
            return TableNow::IndexMissing;
        };
        let ids = catalog.table_indexes.get(&read.table_id);
        let edition = || table.statistics.edition.load(AtomicOrdering::Acquire);
        read.compare(table.statistics.index_epoch(), edition, |id| {
            ids.is_some_and(|ids| ids.contains(&id))
        })
    }

    #[cfg(test)]
    pub(crate) fn before_snapshot(&self) {
        // Not while it runs: it may begin transactions itself.
        let hook = self.test_before_snapshot_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}
