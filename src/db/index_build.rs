//! `CREATE INDEX` while others read and write.
//!
//! 1. **Register.** Under `checkpoint_gate`, the index joins [`CatalogState::building`]. From then
//!    on, writers add the entries of the rows that they write. Nobody else knows the index: neither
//!    queries, nor `SHOW INDEXES`, nor the planner. The stored catalog lists its root as a pending drop.
//! 2. **Fill.** Add an entry for every row version that a snapshot can see. Entries have no version,
//!    and adding one twice does nothing, so it does not matter who comes first. An entry may
//!    belong to a version that was removed after it was read. Readers check every row that an index
//!    finds, and the next `VACUUM` removes the entry.
//!
//!    Entries are collected, sorted and added in portions of [`PORTION_BYTES`]. Otherwise nearly
//!    every one belongs to another page than the one before, and once the index is larger than the
//!    buffer pool, each page is written again and again.
//! 3. **Check,** if the index is unique. Under `checkpoint_gate` again, writers begin to check it,
//!    which only makes sense once it is complete. Then look for two rows that got the same key
//!    before that.
//! 4. **Publish.** Under `checkpoint_gate`, log the catalog and install the index in it.
//!
//! Between these steps, at most a small batch happens under a lock. Transactions can stay open
//! through all of them. If a transaction has written before the third step, has not ended, and
//! decides whether two rows have the same key, the build waits for it.
//!
//! Recovery can reclaim an interrupted build from the catalog and the latest splits.

use std::io::ErrorKind;

use super::index_entries::IndexEntries;
use super::*;
use crate::btree::{leaf_index_entries, row_key_claim};
use crate::index::key::encoded_key_has_null;
use crate::index::{MAX_CHANGED_PAGES, index_insert_sorted};
use crate::mvcc::txn::KeyClaim;
use crate::page::index_page::IndexInternalRef;

/// How many bytes of entries are added at a time, and at most [`MAX_CHANGED_PAGES`] pages are changed.
/// Whoever waits for `checkpoint_gate` to write keeps out all commits, so this must be over quickly.
const FILL_BYTES: usize = 256 << 10;
/// Memory for the entries that are sorted together. Every portion goes through the whole index, so
/// with half as much, twice as much is written to `data.pax`.
const PORTION_BYTES: usize = 64 << 20;
/// How many pages of an abandoned index are freed at a time.
const FREE_BATCH: usize = 64;
/// How many leaves an index has at most whose pages are freed before a cancelled statement ends.
/// That takes a few milliseconds.
const FREE_AT_ONCE: usize = 256;
/// How long to wait before looking again whether a transaction has ended.
const WAIT: Range<Duration> = Duration::from_micros(50)..Duration::from_millis(5);

/// Where a build is, for tests. None of these is called with a lock held.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BuildStep {
    Registered,
    /// The rows of a leaf were read, and their entries are not in the index yet.
    LeafRead,
    /// A portion is in order, and none of it is in the index yet.
    Sorted,
    BatchFilled,
    Filled,
    /// Writers check the index.
    Enforced,
    /// One of the rows that may have the same key was looked at.
    Compared,
    /// For this transaction to end.
    Waiting(TxnId),
    Checked,
    /// After an error. No writer knows the index anymore, and its pages are still allocated.
    Unregistered,
    /// Some of its pages were given back.
    BatchFreed,
}

#[cfg(test)]
pub(super) type BuildHook = Arc<dyn Fn(BuildStep) + Send + Sync>;

/// The work queue may be empty while this build is being cleaned. Its root
/// stays in the catalog until the final DropIndex is logged.
pub(super) struct AbandonedBuild {
    index: Arc<IndexHandle>,
    pages: Option<(Vec<PageId>, Vec<PageId>)>,
}

/// An index that is being built. Dropping it before [`Self::publish`] gives back all pages. If the
/// statement was cancelled and the index is large, the next checkpoint or build does that.
struct IndexBuild<'a> {
    db: &'a Database,
    table: Arc<TableHandle>,
    index: Arc<IndexHandle>,
    /// Rows from this ID on were inserted by writers that know the index.
    end: RowId,
    published: bool,
}

impl Database {
    /// Create a secondary B+ tree index on an existing table, for all rows that are in it.
    ///
    /// Commits go on meanwhile, and transactions can stay open. They maintain the index from the
    /// start, so a write can fail with [`Error::IndexKeyTooLarge`] because of it, and at the end
    /// also with [`Error::UniqueViolation`]. Until the index is finished, queries do not use it, and
    /// the table cannot be dropped or altered ([`Error::IndexBeingBuilt`]).
    ///
    /// If the index is `unique` and a transaction that is still open has written one of two equal
    /// keys, this waits for it to end. **So do not call it on the thread that has to end that
    /// transaction.** Transactions that began before the index was finished do not rely on it
    /// being unique, because they may still see rows that violate it.
    pub fn create_index(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
    ) -> Result<IndexId> {
        stop::check()?;
        // Otherwise builds that are cancelled again and again would take more and more pages.
        self.free_abandoned_index_builds()?;
        let build = IndexBuild::register(self, name.into(), table_id, column_indices, unique)?;
        build.fill()?;
        if unique {
            build.check()?;
        }
        build.publish()
    }

    /// Like [`Self::create_index`], stopping with [`Error::Cancelled`] soon after
    /// [`CancelToken::cancel`](crate::sql::CancelToken::cancel) is called.
    ///
    /// A cancelled build leaves the table unchanged and returns its pages immediately when the
    /// index is small, or during the next checkpoint or index build. Once the catalog entry is
    /// being logged, the build finishes and succeeds.
    pub fn create_index_with_cancel(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
        cancel: &crate::sql::CancelToken,
    ) -> Result<IndexId> {
        stop::cancellable(Some(cancel.cancellation()), || {
            self.create_index(name, table_id, column_indices, unique)
        })
    }

    /// Fail with [`Error::IndexBeingBuilt`] if an index of the table is not finished. Call with
    /// `checkpoint_gate` held, which keeps a build from beginning or ending.
    pub(super) fn check_no_index_build(
        &self,
        table_id: TableId,
        action: impl FnOnce() -> String,
    ) -> Result<()> {
        let catalog = self.catalog.read().unwrap();
        match catalog
            .building
            .values()
            .find(|index| index.table_id() == table_id)
        {
            Some(index) => Err(Error::IndexBeingBuilt {
                index: index.def.name.clone(),
                action: action(),
            }),
            None => Ok(()),
        }
    }

    /// Give back the pages of builds that were cancelled. If this is cancelled too, or if there is no
    /// room for the log, the next call goes on.
    pub(super) fn free_abandoned_index_builds(&self) -> Result<()> {
        loop {
            let next = self.abandoned_index_builds.lock().unwrap().pop();
            let Some(mut build) = next else {
                return Ok(());
            };
            let result = match self.free_abandoned(&mut build) {
                Err(Error::Cancelled) => Err(Error::Cancelled),
                // Nobody waits for these pages, so this is no reason to fail.
                Err(Error::DatabaseFull { .. }) => Ok(()),
                Err(Error::Io(err))
                    if matches!(
                        err.kind(),
                        ErrorKind::StorageFull | ErrorKind::QuotaExceeded
                    ) =>
                {
                    Ok(())
                }
                // After any other error, recovery does it.
                _ => continue,
            };
            self.abandoned_index_builds.lock().unwrap().push(build);
            return result;
        }
    }

    /// Leaves first. A completed batch can be reused before the next checkpoint.
    /// On an I/O failure leave the catalog entry for recovery.
    fn free_abandoned(&self, build: &mut AbandonedBuild) -> Result<()> {
        let index = &build.index;
        let (table_id, index_id, root) = (index.table_id(), index.index_id(), index.root_page());
        index.ensure_structure_ready()?;
        let (upper, leaves) = match &mut build.pages {
            Some(p) => p,
            None => build.pages.insert(crate::index::build_pages(
                &self.bp, table_id, index_id, root, false,
            )?),
        };
        let _reserve = may_use_reserve();
        self.sync_backlog()?;
        while !leaves.is_empty() {
            stop::check()?;
            let left = leaves.len().saturating_sub(FREE_BATCH);
            {
                let _gate = self.checkpoint_gate.read().unwrap();
                let batch = &leaves[left..];
                let _room = self.bp.admit(0, 0, page_list_bytes(batch))?;
                let _shield = stop::shield();
                let lsn = self.wal.append(
                    TxnId::NONE,
                    WalRecord::FreePages {
                        table_id,
                        pages: batch.to_vec(),
                    },
                )?;
                // Do the sync before locking the pool so unrelated reads continue.
                self.wal.sync_up_to(lsn)?;
                self.bp.free_pages(batch, lsn)?;
            }
            leaves.truncate(left);
            // Each page was written as a whole. If all of them collected in the cache of the operating
            // system, the next sync of any file, also that of a commit, would wait for them.
            self.disk.write_back()?;
            #[cfg(test)]
            self.index_build_step(BuildStep::BatchFreed);
        }
        stop::check()?;
        let _gate = self.checkpoint_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if let Some(id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(id)));
        }
        let image = self.view_dropper.writer.page(&CatalogChange {
            removed_pending_root: Some(root),
            ..Default::default()
        })?;
        let _room = self.bp.admit(0, 1, page_list_bytes(upper))?;
        let _shield = stop::shield();
        self.wal.make_room()?;
        let lsn = self.wal.append_buffered(
            TxnId::NONE,
            WalRecord::DropIndex {
                table_id,
                index_id,
                pages: upper.clone(),
                catalog_image: image.to_vec(),
            },
        )?;
        {
            let mut catalog = self.catalog.write().unwrap();
            catalog.incomplete_drop = Some(table_id);
            catalog.abandoned.remove(&index_id);
        }
        self.wal.sync_up_to(lsn)?;
        self.bp.free_pages(upper, lsn)?;
        self.view_dropper.writer.install_page(image, lsn)?;
        self.catalog.write().unwrap().incomplete_drop = None;
        Ok(())
    }

    /// Sync the log without a lock if much of it is not on disk yet. Otherwise the next one who has
    /// to sync it does so while others wait.
    pub(super) fn sync_backlog(&self) -> Result<()> {
        if self.wal.unsynced_bytes() > checkpoint::UNSYNCED_BYTES {
            self.wal.sync_without_blocking()?;
        }
        Ok(())
    }

    /// The latest commit from which on one of these indexes is unique, if it was built since the
    /// database was opened. A plan that relies on them must not run in an older snapshot.
    pub(crate) fn unique_from<'a>(&self, indexes: impl IntoIterator<Item = &'a IndexId>) -> u64 {
        let catalog = self.catalog.read().unwrap();
        (indexes.into_iter())
            .filter_map(|id| catalog.indexes_by_id.get(id))
            .map(|index| index.unique_from())
            .max()
            .unwrap_or(0)
    }

    /// The same for all indexes that the tables have now.
    pub(crate) fn tables_unique_from(&self, tables: impl IntoIterator<Item = TableId>) -> u64 {
        let catalog = self.catalog.read().unwrap();
        (tables.into_iter())
            .filter_map(|table| catalog.table_indexes.get(&table))
            .flatten()
            .filter_map(|id| catalog.indexes_by_id.get(id))
            .map(|index| index.unique_from())
            .max()
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn index_build_step(&self, step: BuildStep) {
        let hook = self.test_index_build_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(step);
        }
    }
}

impl<'a> IndexBuild<'a> {
    fn register(
        db: &'a Database,
        name: String,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
    ) -> Result<Self> {
        db.sync_backlog()?;
        let build = {
            // A writer looks up the indexes and writes while it holds the gate. So everybody
            // either has written already and is seen by `fill`, or knows the index.
            let _checkpoint = db.checkpoint_gate.write().unwrap();
            let _persist = db.catalog_persist_lock.lock().unwrap();
            if unique {
                // A valid commit of the source could violate it.
                db.check_local_write(table_id)?;
            }
            db.check_complete_table(table_id)?;
            let table = db.get_table_handle(table_id)?;
            let schema = table.schema_snapshot();
            let index_id = {
                let mut catalog = db.catalog.write().unwrap();
                if let Some(table_id) = catalog.incomplete_drop {
                    return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
                }
                catalog.check_index_name(&name)?;
                // Reserve the identity before any page of the build is allocated or logged, and
                // keep the reservation even if this build fails: a later index must never inherit
                // this incarnation's `IndexTreeSplit` records. `begin_index_build` makes the same
                // reservation durable so recovery raises its watermark identically.
                IndexId(catalog::take_permanent_id(
                    &mut catalog.next_index_id,
                    "index",
                )?)
            };
            let def = IndexDef {
                index_id,
                table_id,
                name,
                column_indices,
                unique,
                is_primary: false,
            };
            def.validate(&schema)?;

            // Fail now if the catalog has no room for the entry. Its size does not depend on the
            // root page. Another object may still take the room before the index is published.
            let provisional = Arc::new(IndexHandle::new(def.clone(), PageId::NONE));
            db.prospective_catalog_page(&[], std::slice::from_ref(&provisional), None)?;

            let _room = db.bp.admit(1, 2, 0)?;
            let root = begin_index_build(&db.bp, table_id, index_id)?;
            let index = Arc::new(IndexHandle::unfilled(def, root));
            let mut catalog = db.catalog.write().unwrap();
            catalog.building.insert(index_id, Arc::clone(&index));
            Self {
                db,
                end: RowId(table.next_row_id.load(AtomicOrdering::Acquire)),
                table,
                index,
                published: false,
            }
        };
        #[cfg(test)]
        db.index_build_step(BuildStep::Registered);
        Ok(build)
    }

    /// Add the entries of all rows that were there before.
    ///
    /// Leaves split and are freed meanwhile, so this remembers a row ID and no page. The table
    /// itself stays: nobody can drop or truncate it.
    fn fill(&self) -> Result<()> {
        let memory = PORTION_BYTES;
        #[cfg(test)]
        let memory = (*self.db.test_index_build_memory.lock().unwrap()).unwrap_or(memory);
        let mut entries = IndexEntries::new(memory);
        let mut next = RowId(0);
        while next < self.end {
            next = self.read_portion(&mut entries, next)?;
            entries.sort()?;
            #[cfg(test)]
            self.db.index_build_step(BuildStep::Sorted);
            self.add_portion(&entries)?;
            entries.clear();
            // Pace dirty index pages out of the buffer pool between sorted portions (off-gate) so
            // large builds do not hand a 100%-dirty buffer pool to the next checkpoint.
            if self.db.bp.dirty_pages() > self.db.bp.capacity_pages() / 2 {
                self.db.bp.flush_dirty_paced(8 << 20)?;
            }
        }
        #[cfg(test)]
        self.db.index_build_step(BuildStep::Filled);
        Ok(())
    }

    /// Collect the entries of whole leaves from the row `next` on, until `entries` is full. Returns
    /// the first row ID after them.
    fn read_portion(&self, entries: &mut IndexEntries, mut next: RowId) -> Result<RowId> {
        let db = self.db;
        while next < self.end {
            stop::check()?;
            let before = entries.len();
            let after = leaf_index_entries(
                &db.bp,
                &db.txn_mgr,
                &self.table,
                &self.index.def.column_indices,
                next,
                self.end,
                // A leaf has at most a few thousand rows, and its entries always fit in the usual
                // memory. Only tests have less.
                |entry| entries.push(entry, before == 0),
            )?;
            let Some(after) = after else {
                // The next portion reads this leaf again.
                entries.truncate(before);
                break;
            };
            next = after;
            #[cfg(test)]
            db.index_build_step(BuildStep::LeafRead);
        }
        Ok(next)
    }

    fn add_portion(&self, entries: &IndexEntries) -> Result<()> {
        let db = self.db;
        let (mut batch, mut added) = (Vec::new(), 0);
        while added < entries.len() {
            entries.batch(added, FILL_BYTES, &mut batch);
            db.sync_backlog()?;
            {
                // Like every change of a page. A checkpoint must not miss one.
                let _checkpoint = db.checkpoint_gate.read().unwrap();
                let (mut taken, mut pages) = (0, 0);
                while taken < batch.len() && pages < MAX_CHANGED_PAGES {
                    stop::check()?;
                    let left = MAX_CHANGED_PAGES - pages;
                    let done = index_insert_sorted(&db.bp, &self.index, &batch[taken..], left)?;
                    if done.taken == 0 {
                        // The next leaves need more pages than are left.
                        break;
                    }
                    taken += done.taken;
                    pages += done.changed_pages;
                }
                added += taken;
            }
            #[cfg(test)]
            db.index_build_step(BuildStep::BatchFilled);
        }
        Ok(())
    }

    /// Let writers check the index, and look for equal keys that were written before.
    ///
    /// Each pair of equal keys has one that was written last. If its writer has checked the index,
    /// it has found the other one. Otherwise both were written before, and this finds them.
    fn check(&self) -> Result<()> {
        let db = self.db;
        db.sync_backlog()?;
        let first_checked = {
            let _checkpoint = db.checkpoint_gate.write().unwrap();
            self.index.enforce();
            // Transactions begin with the gate held, so a later one has checked all it wrote.
            db.txn_mgr.watermarks().0
        };
        #[cfg(test)]
        db.index_build_step(BuildStep::Enforced);

        let schema = self.table.schema_snapshot();
        let columns = &self.index.def.column_indices;
        let types: Vec<_> = (columns.iter())
            .map(|&column| schema.columns[column].data_type)
            .collect();
        let mut cursor = IndexRangeCursor::new(&[]);
        let mut prefix = Vec::new();
        // The rows seen with this prefix that may have the key. At most one after each entry.
        let mut rows = Vec::new();
        let mut has_null = None;
        while let Some(entries) = cursor.next_keys(&db.bp, &self.index, None, usize::MAX)? {
            for entry in entries {
                let row_id = decode_entry_row_id(&entry)?;
                if strip_row_id(&entry) != prefix || rows.is_empty() {
                    prefix.clear();
                    prefix.extend_from_slice(strip_row_id(&entry));
                    rows.clear();
                    rows.push(row_id);
                    has_null = None;
                    continue;
                }
                stop::check()?;
                if *has_null.get_or_insert_with(|| encoded_key_has_null(&prefix, &types)) {
                    continue;
                }
                rows.push(row_id);
                self.settle(&prefix, &mut rows, first_checked)?;
            }
            stop::check()?;
        }
        #[cfg(test)]
        db.index_build_step(BuildStep::Checked);
        Ok(())
    }

    /// Keep the rows that have the key `prefix`, and fail if these are two. Waits for transactions
    /// as long as that depends on them.
    fn settle(&self, prefix: &[u8], rows: &mut Vec<RowId>, first_checked: TxnId) -> Result<()> {
        let db = self.db;
        loop {
            // One state for all rows. Otherwise a key that moves from one row to another could be
            // seen at both.
            let read_ts = db.txn_mgr.latest_commit_ts();
            let (mut left, mut held, mut undecided) = (Vec::new(), 0, None);
            for &row_id in rows.iter() {
                let claim = row_key_claim(
                    &db.bp,
                    &db.txn_mgr,
                    &self.table,
                    row_id,
                    &self.index.def.column_indices,
                    prefix,
                    read_ts,
                    first_checked,
                )?;
                #[cfg(test)]
                db.index_build_step(BuildStep::Compared);
                match claim {
                    KeyClaim::None => continue,
                    KeyClaim::Held => held += 1,
                    KeyClaim::Undecided(txn) => undecided = Some(txn),
                }
                left.push(row_id);
            }
            *rows = left;
            if held >= 2 {
                return Err(Error::UniqueViolation {
                    index: self.index.def.name.clone(),
                    table: self.table.schema_snapshot().name,
                });
            }
            match undecided {
                Some(txn) if rows.len() >= 2 => self.wait_for(txn)?,
                _ => return Ok(()),
            }
        }
    }

    fn wait_for(&self, txn: TxnId) -> Result<()> {
        #[cfg(test)]
        self.db.index_build_step(BuildStep::Waiting(txn));
        let mut pause = WAIT.start;
        while self.db.txn_mgr.is_active(txn) {
            stop::check()?;
            std::thread::sleep(pause);
            pause = (pause * 2).min(WAIT.end);
        }
        Ok(())
    }

    /// Show the index to everybody and store it in the catalog.
    fn publish(mut self) -> Result<IndexId> {
        let db = self.db;
        db.sync_backlog()?;
        let _checkpoint = db.checkpoint_gate.write().unwrap();
        let _commit_order = db.commit_ddl_gate.write().unwrap();
        let _persist = db.catalog_persist_lock.lock().unwrap();
        stop::check()?;
        let _shield = stop::shield();
        if let Some(table_id) = db.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
        }
        self.index.ensure_structure_ready()?;

        // Determinate stage: validate and log the prospective catalog before the index becomes
        // visible to planning. If the catalog has no room left, the index is given back.
        let image = db.prospective_catalog_page(&[], std::slice::from_ref(&self.index), None)?;
        let lsn = db.log_catalog_image(&image)?;
        if self.index.def.unique {
            let now = db.txn_mgr.latest_commit_ts();
            self.index.set_unique_from(now);
        }
        self.published = true;
        let index_id = self.index.index_id();
        {
            let mut catalog = db.catalog.write().unwrap();
            let index = catalog.building.remove(&index_id).expect("registered");
            (catalog.index_ids_by_name).insert(index.def.name.clone(), index_id);
            let ids = catalog.change_indexes(index.table_id());
            ids.push(index_id);
            ids.sort_unstable();
            catalog.indexes_by_id.insert(index_id, index);
        }
        db.install_logged_catalog_image(image, lsn)?;
        Ok(index_id)
    }

    /// Whether the index has at most [`FREE_AT_ONCE`] leaves.
    fn is_small(&self) -> Result<bool> {
        let guard = self.db.bp.fetch_read(self.index.root_page())?;
        let Ok(root) = IndexInternalRef::new(&guard) else {
            return Ok(true);
        };
        Ok(root.level() == 1 && root.entry_count() < FREE_AT_ONCE)
    }
}

impl Drop for IndexBuild<'_> {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        let cancelled = stop::check().is_err();
        let _shield = stop::shield();
        let db = self.db;
        {
            // Nobody writes to the index while the gate is held, and later nobody finds it.
            let _checkpoint = db.checkpoint_gate.write().unwrap();
            let mut catalog = db.catalog.write().unwrap();
            catalog.building.remove(&self.index.index_id());
            catalog
                .abandoned
                .insert(self.index.index_id(), self.index.clone());
        }
        #[cfg(test)]
        db.index_build_step(BuildStep::Unregistered);
        let mut build = AbandonedBuild {
            index: Arc::clone(&self.index),
            pages: None,
        };
        // Whoever cancels does not want to wait. After another error, the pages may be needed.
        if cancelled && !self.is_small().unwrap_or(false) {
            db.abandoned_index_builds.lock().unwrap().push(build);
        } else {
            let _ = db.free_abandoned(&mut build);
        }
    }
}
