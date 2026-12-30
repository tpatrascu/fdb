//! What the planner is told about a table, apart from what the table itself knows.
//!
//! Each write counts in [`TableStatistics`]. After enough of them, a check compares the table with
//! the last *edition* of its statistics. If another plan may have become better, it replaces the
//! sample and gives the edition a new number (ST-5).

use super::*;
use crate::btree::sample_leaf;
use crate::sql::opt::stats::{STATS_SAMPLE_LEAVES, SampleSummary, TableSample};
use crate::sql::prepared::{IndexesNow, TableRead};
use crate::sql::temp_store::SessionTempStore;

/// Any plan is fast for a table with fewer rows, so it counts as one with this many.
const FEW_ROWS: u64 = 64;

/// Editions have to be this far apart, unless the table has doubled.
pub(super) const EDITION_DELAY: Duration = Duration::from_secs(10);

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
    /// The last check found another table, but too early for a new edition.
    early: AtomicBool,
    /// Goes up when the table has become so different that another plan may be better. `0` until
    /// somebody asks for it.
    edition: AtomicU64,
    /// What the edition was made for. Held during a check, so that only one runs at a time.
    basis: Mutex<Basis>,
    /// Only locked to take or replace the `Arc`, never while pages are read.
    sample: Mutex<Option<Arc<SampleSummary>>>,
    /// A statement has used the sample since the last edition.
    sample_used: AtomicBool,
    /// Held while a statement takes the first sample, so that others wait for it.
    first_sample: Mutex<()>,
}

#[derive(Debug, Clone, Copy)]
struct Basis {
    rows: u64,
    changes: u64,
    /// When the edition was made. `None` before the first one.
    at: Option<Instant>,
    /// The next check, if the last one was too early.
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
            early: AtomicBool::new(false),
            edition: AtomicU64::new(0),
            basis: Mutex::new(Basis {
                rows: 0,
                changes: 0,
                at: None,
                again: None,
            }),
            sample: Mutex::new(None),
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
    }

    /// The number of the statistics of a table that is checked by the statements that read it. The
    /// first one records what the table looks like, so that the first check can compare.
    pub(crate) fn edition(&self, pages: &TablePages<'_>, now: Instant) -> u64 {
        let known = self.edition.load(AtomicOrdering::Acquire);
        if known == 0 {
            self.first_edition(pages, now);
        } else if self.is_due() {
            // Estimates never make a statement fail. A check that failed is not repeated at once.
            let _ = self.check(pages, now, false);
        }
        self.edition.load(AtomicOrdering::Acquire)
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
    /// uses it, and then raise the number. `force` does that in any case.
    ///
    /// After an error, edition and sample are as before, and the next check is as far away as after
    /// a check without one.
    pub(crate) fn check(
        &self,
        pages: &TablePages<'_>,
        now: Instant,
        force: bool,
    ) -> Result<Checked> {
        let mut basis = lock(&self.basis);
        let changes = self.changes.load(AtomicOrdering::Relaxed);
        if !force
            && let Some(again) = basis.again
            && now < again.at
            && changes < again.changes
        {
            return Ok(Checked::CheckAgain(again.at));
        }
        let rows = pages.rows().map(|rows| rows.max(FEW_ROWS));
        let quarter = rows.as_ref().map_or(basis.rows, |rows| *rows).div_ceil(4);
        let next = changes + quarter.max(FEW_ROWS);
        self.check_at.store(next, AtomicOrdering::Relaxed);
        self.early.store(false, AtomicOrdering::Relaxed);
        basis.again = None;
        let rows = rows?;
        match basis.at {
            _ if force => {}
            // Nobody has asked for the edition, so nobody has to know about another one.
            None => return Ok(Checked::Same),
            Some(at) => {
                let doubled = rows >= basis.rows * 2;
                let other = rows * 2 <= basis.rows || changes - basis.changes >= basis.rows;
                if !doubled && !other {
                    return Ok(Checked::Same);
                }
                let due = at + EDITION_DELAY;
                if !doubled && now < due {
                    basis.again = Some(Again {
                        at: due,
                        changes: next,
                    });
                    self.early.store(true, AtomicOrdering::Relaxed);
                    return Ok(Checked::CheckAgain(due));
                }
            }
        }
        // First the sample, then the number: who plans again because of the number finds the sample.
        if self.sample_used.swap(false, AtomicOrdering::Relaxed) {
            match pages.sample() {
                Ok(sampled) => self.keep(pages, sampled),
                Err(error) => {
                    self.sample_used.store(true, AtomicOrdering::Relaxed);
                    return Err(error);
                }
            }
        } else {
            self.remove_sample();
        }
        *basis = Basis {
            rows,
            changes,
            at: Some(now),
            again: None,
        };
        self.edition.fetch_add(1, AtomicOrdering::Release);
        Ok(Checked::NewEdition)
    }

    /// The sample of the table. The first statement that needs one takes it, and others wait for it.
    /// `None` if a page cannot be read.
    pub(crate) fn sample(&self, pages: &TablePages<'_>) -> Option<Arc<SampleSummary>> {
        let kept = || {
            let columns = pages.table().ok()?.schema.read().unwrap().columns.len();
            // `ALTER TABLE` may have added a column while the sample was taken.
            let sample = lock(&self.sample).clone()?;
            (sample.columns() == columns).then(|| {
                self.sample_used.store(true, AtomicOrdering::Relaxed);
                sample
            })
        };
        if let Some(sample) = kept() {
            return Some(sample);
        }
        let _first = lock(&self.first_sample);
        kept().or_else(|| {
            let sampled = pages.sample().ok()?;
            let sample = Arc::clone(&sampled.sample);
            self.keep(pages, sampled);
            self.sample_used.store(true, AtomicOrdering::Relaxed);
            Some(sample)
        })
    }

    /// Keep a sample, unless the table got another tree while it was taken. An empty one costs
    /// nothing to take again, and says nothing once the table has rows.
    fn keep(&self, pages: &TablePages<'_>, sampled: Sampled) {
        let mut sample = lock(&self.sample);
        // `tree_replaced` comes after the new tree. So either the table is another one here, or the
        // sample is removed later.
        let same = (pages.table()).is_ok_and(|table| Arc::ptr_eq(&table, &sampled.table));
        *sample = (same && sampled.sample.rows() > 0).then_some(sampled.sample);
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

    pub(crate) fn kept_sample(&self) -> Option<Arc<SampleSummary>> {
        lock(&self.sample).clone()
    }

    pub(crate) fn sample_is_used(&self) {
        self.sample_used.store(true, AtomicOrdering::Relaxed);
    }
}

struct Sampled {
    table: Arc<TableHandle>,
    sample: Arc<SampleSummary>,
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
            Place::Database { bp, gate, .. } => (bp, Some(gate.read().unwrap())),
            Place::Session(store) => (&store.bp, None),
        };
        if !Arc::ptr_eq(&self.table()?, table) {
            return Err(Error::TableIdNotFound(self.id));
        }
        read(bp)
    }

    fn rows(&self) -> Result<u64> {
        let table = self.table()?;
        let all = RowId(0)..RowId(u64::MAX);
        let plan = self.read(&table, |bp| split_table_morsels(bp, &table, all, 1))?;
        Ok(plan.est_row_count as u64)
    }

    /// Count the values on a few leaves spread over the table. The first column of an index gets its
    /// distinct values from there.
    fn sample(&self) -> Result<Sampled> {
        let table = self.table()?;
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
        let mut sample = TableSample::new(types.len());
        for morsel in plan.morsels.iter().take(STATS_SAMPLE_LEAVES) {
            self.read(&table, |bp| {
                sample_leaf(bp, &table, morsel.start, &mut leaves, &mut sample)
            })?;
        }
        let mut sample = sample.summary();
        let rows = (plan.est_row_count as f64).max(1.0);
        if (sample.rows() as f64) < rows {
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
                    estimate_prefix_ndv(bp, &index, &[*data_type]).map(Some)
                });
                if let Ok(Some((_, distinct))) = known {
                    sample.use_index(column, distinct, rows);
                }
            }
        }
        Ok(Sampled {
            table,
            sample: Arc::new(sample),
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

impl Database {
    pub(crate) fn table_pages(&self, id: TableId) -> TablePages<'_> {
        TablePages {
            id,
            place: Place::Database {
                bp: &self.bp,
                gate: &self.checkpoint_gate,
                catalog: &self.catalog,
            },
        }
    }

    /// Whether the table has the indexes that a plan was made with.
    pub(crate) fn indexes_since(&self, read: &TableRead) -> IndexesNow {
        let catalog = self.catalog.read().unwrap();
        let Some(table) = catalog.tables_by_id.get(&read.table_id) else {
            return IndexesNow::Missing;
        };
        let ids = catalog.table_indexes.get(&read.table_id);
        read.compare(table.statistics.index_epoch(), |id| {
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
