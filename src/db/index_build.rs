//! `CREATE INDEX` while others read and write.
//!
//! 1. **Register.** Under `checkpoint_gate`, the index joins [`CatalogState::building`]. From then
//!    on, writers add the entries of the rows that they write. Nobody else knows the index: neither
//!    queries, nor `SHOW INDEXES`, nor the stored catalog.
//! 2. **Fill.** Add an entry for every row version that a snapshot can see. Entries have no version,
//!    and adding one twice does nothing, so it does not matter who comes first. An entry may
//!    belong to a version that was removed after it was read. Readers check every row that an index
//!    finds, and `VACUUM` removes the entry.
//! 3. **Check,** if the index is unique. Under `checkpoint_gate` again, writers begin to check it,
//!    which only makes sense once it is complete. Then look for two rows that got the same key
//!    before that.
//! 4. **Publish.** Under `checkpoint_gate`, log the catalog and install the index in it.
//!
//! Between these steps, at most a small batch happens under a lock. Transactions can stay open
//! through all of them. If a transaction has written before the third step, has not ended, and
//! decides whether two rows have the same key, the build waits for it.
//!
//! **The log keeps all records of an unfinished index,** see
//! [`CatalogState::unfinished_index_builds`]: they are how recovery finds its pages.

use super::*;
use crate::btree::{leaf_index_entries, row_key_claim};
use crate::index::key::encoded_key_has_null;
use crate::mvcc::txn::KeyClaim;

/// How many entries are added at a time. Whoever waits for `checkpoint_gate` to write keeps out all
/// commits, so this must be over quickly.
const FILL_BATCH: usize = 256;
/// How many pages of an abandoned index are freed at a time.
const FREE_BATCH: usize = 64;
/// How long to wait before looking again whether a transaction has ended.
const WAIT: Range<Duration> = Duration::from_micros(50)..Duration::from_millis(5);

/// Where a build is, for tests. None of these is called with a lock held.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BuildStep {
    Registered,
    /// The rows of a leaf were read, and their entries are not in the index yet.
    LeafRead,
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
}

#[cfg(test)]
pub(super) type BuildHook = Arc<dyn Fn(BuildStep) + Send + Sync>;

/// An index that is being built. Dropping it before [`Self::publish`] gives back all pages.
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
        let build = IndexBuild::register(self, name.into(), table_id, column_indices, unique)?;
        build.fill()?;
        if unique {
            build.check()?;
        }
        build.publish()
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

    /// Sync the log without a lock if much of it is not on disk yet. Otherwise the next one who has
    /// to sync it does so while others wait.
    pub(super) fn sync_backlog(&self) -> Result<()> {
        if self.wal.unsynced_bytes() > checkpoint::UNSYNCED_BYTES {
            self.wal.sync_without_blocking()?;
        }
        Ok(())
    }

    /// See [`Database::unique_from`], the field.
    pub(crate) fn unique_from(&self) -> u64 {
        self.unique_from.load(AtomicOrdering::Acquire)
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
                    return Err(Error::RecoveryRequired(table_id));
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
            catalog.unfinished_index_builds += 1;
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
        let db = self.db;
        let mut next = RowId(0);
        while next < self.end {
            stop::check()?;
            let columns = &self.index.def.column_indices;
            let (entries, after) =
                leaf_index_entries(&db.bp, &db.txn_mgr, &self.table, columns, next, self.end)?;
            #[cfg(test)]
            db.index_build_step(BuildStep::LeafRead);
            for batch in entries.chunks(FILL_BATCH) {
                db.sync_backlog()?;
                let bytes = batch.iter().map(|entry| entry.len() as u64 + RECORD_BYTES);
                let _room = db.bp.admit(0, 0, bytes.sum())?;
                {
                    // Like every change of a page. A checkpoint must not miss one.
                    let _checkpoint = db.checkpoint_gate.read().unwrap();
                    for entry in batch {
                        stop::check()?;
                        index_insert(&db.bp, &self.index, entry)?;
                    }
                }
                #[cfg(test)]
                db.index_build_step(BuildStep::BatchFilled);
            }
            next = after;
        }
        #[cfg(test)]
        db.index_build_step(BuildStep::Filled);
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
            return Err(Error::RecoveryRequired(table_id));
        }
        self.index.ensure_structure_ready()?;

        // Determinate stage: validate and log the prospective catalog before the index becomes
        // visible to planning. If the catalog has no room left, the index is given back.
        let image = db.prospective_catalog_page(&[], std::slice::from_ref(&self.index), None)?;
        let lsn = db.log_catalog_image(&image)?;
        if self.index.def.unique {
            let now = db.txn_mgr.latest_commit_ts();
            self.index.set_unique_from(now);
            db.unique_from.store(now, AtomicOrdering::Release);
        }
        self.published = true;
        let index_id = self.index.index_id();
        {
            let mut catalog = db.catalog.write().unwrap();
            let index = catalog.building.remove(&index_id).expect("registered");
            catalog.unfinished_index_builds -= 1;
            (catalog.index_ids_by_name).insert(index.def.name.clone(), index_id);
            let ids = catalog.table_indexes.entry(index.table_id()).or_default();
            ids.push(index_id);
            ids.sort_unstable();
            catalog.indexes_by_id.insert(index_id, index);
        }
        db.install_logged_catalog_image(image, lsn)?;
        Ok(index_id)
    }

    /// Give back the pages of an index that no writer knows anymore.
    fn free_pages(&self) -> Result<()> {
        let db = self.db;
        let pages = collect_index_pages(&db.bp, &self.index)?;
        // Nothing changes these pages anymore, so this is after all their records.
        let lsn = db.wal.current_lsn();
        db.sync_backlog()?;
        for batch in pages.chunks(FREE_BATCH) {
            let _checkpoint = db.checkpoint_gate.read().unwrap();
            db.bp.free_pages(batch, lsn)?;
        }
        Ok(())
    }
}

impl Drop for IndexBuild<'_> {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        let _shield = stop::shield();
        let db = self.db;
        {
            // Nobody writes to the index while the gate is held, and later nobody finds it.
            let _checkpoint = db.checkpoint_gate.write().unwrap();
            let mut catalog = db.catalog.write().unwrap();
            catalog.building.remove(&self.index.index_id());
        }
        #[cfg(test)]
        db.index_build_step(BuildStep::Unregistered);
        // If this fails, checkpoints keep the log until the database is opened again. Then recovery
        // frees the pages.
        if self.free_pages().is_ok() {
            db.catalog.write().unwrap().unfinished_index_builds -= 1;
        }
    }
}
