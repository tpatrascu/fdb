use super::*;
use crate::mvcc::txn::CheckpointTxns;

/// Dirty pages that a checkpoint may leave to the time when it blocks commits. Writing them takes
/// about a millisecond.
const CHECKPOINT_DIRTY_PAGES: usize = 64;
/// How often it writes pages before that, while commits keep changing more.
const CHECKPOINT_ROUNDS: usize = 3;
/// Dirty-page writeback window size used during off-gate pre-checkpoint pacing (8 MiB).
const CHECKPOINT_WRITEBACK_CHUNK_BYTES: usize = 8 << 20;

/// How much long work writes to the log before it syncs it. That takes about two milliseconds.
pub(super) const UNSYNCED_BYTES: u64 = 1 << 20;

/// How far a vacuum of a table has got. It is only kept in memory.
#[derive(Debug)]
pub(crate) enum VacuumPosition {
    Leaves(LeafVacuum),
    Index(IndexVacuum),
    Done,
}

/// How many adjacent empty leaves of an index are freed at a time.
const INDEX_BATCH_LEAVES: usize = 16;

/// How far a vacuum has got in an index.
#[derive(Debug)]
pub(crate) struct IndexVacuum {
    /// This index, or the next one if it was dropped.
    index_id: IndexId,
    cursor: IndexRangeCursor,
    /// Where the current leaf starts, unless one of its entries is still needed.
    dead_leaf: Option<Vec<u8>>,
    /// Where the empty leaves before the current one start, and how many they are.
    empty: Option<(Vec<u8>, usize)>,
    /// The next step frees them.
    unlink: bool,
}

impl IndexVacuum {
    fn new(index_id: IndexId) -> Self {
        Self {
            index_id,
            cursor: IndexRangeCursor::new(&[]),
            dead_leaf: None,
            empty: None,
            unlink: false,
        }
    }
}

impl Default for VacuumPosition {
    fn default() -> Self {
        Self::Leaves(LeafVacuum::default())
    }
}

/// What [`Database::vacuum_step`] did.
#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumStep {
    /// The table and its indexes are done. The next step starts from the beginning.
    pub done: bool,
    /// Of this step only.
    pub stats: VacuumStats,
}

/// Result of [`Database::checkpoint_with_outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointOutcome {
    /// LSN of the durable `WalRecord::Checkpoint` record.
    pub lsn: Lsn,
    /// `true` if `wal.log` was reset/truncated to start at this checkpoint; `false` if active
    /// transactions, an incomplete split, or retryable CDC degradation kept the old log.
    pub wal_truncated: bool,
}

impl Database {
    /// Vacuum dead MVCC versions, compact fragmented PAX leaf pages, free empty ones, stamp
    /// committed hint bits, and prune dead secondary index entries for a table.
    ///
    /// Works in short steps, so commits, DDL and checkpoints go on meanwhile. If the table is
    /// dropped, it ends early.
    pub fn vacuum(&self, table_id: TableId) -> Result<VacuumStats> {
        self.get_table_handle(table_id)?;
        let mut position = VacuumPosition::default();
        let mut stats = VacuumStats::default();
        self.vacuum_pages(table_id, &mut position, usize::MAX, &mut stats)?;
        Ok(stats)
    }

    /// Do a part of [`Self::vacuum`], for a host that wants to decide when to go on. Visits about
    /// `max_pages` leaves of the table and of its indexes, at least one, and remembers where it
    /// stopped until the database closes. For an index, 256 entries count as a page.
    ///
    /// A step never blocks commits for longer than `vacuum` does, however large `max_pages` is.
    /// Each step reclaims what no transaction can see at that time.
    pub fn vacuum_step(&self, table_id: TableId, max_pages: usize) -> Result<VacuumStep> {
        let handle = self.get_table_handle(table_id)?;
        // A panic leaves a position from which it can go on.
        let mut position = (handle.vacuum_position.lock()).unwrap_or_else(|e| e.into_inner());
        let mut stats = VacuumStats::default();
        self.vacuum_pages(table_id, &mut position, max_pages.max(1), &mut stats)?;
        let done = matches!(*position, VacuumPosition::Done);
        if done {
            *position = VacuumPosition::default();
        }
        Ok(VacuumStep { done, stats })
    }

    /// Go on from `position` until it is `Done` or `max_pages` were visited.
    fn vacuum_pages(
        &self,
        table_id: TableId,
        position: &mut VacuumPosition,
        max_pages: usize,
        stats: &mut VacuumStats,
    ) -> Result<()> {
        self.wal.syncs().check()?;
        let mut left = max_pages;
        let mut checkpointed = false;
        loop {
            // Compacted pages go to the log. Freeing or evicting a page syncs it while others wait
            // for a lock, so keep what is left to sync short. Before the first batch, that is what
            // others have written.
            self.sync_backlog()?;
            let batch = {
                let _reserve = may_use_reserve();
                self.vacuum_batch(table_id, position, left, stats)
            };
            let (visited, blocked_others) = match batch {
                // The log takes the room that is left. Usually it is empty after a checkpoint. If
                // not, or if there still is too little, only the caller can help.
                Err(Error::DatabaseFull { .. }) if !checkpointed => {
                    self.checkpoint()?;
                    checkpointed = true;
                    continue;
                }
                // Dropped since the last batch. Its pages are free.
                Err(Error::TableIdNotFound(id)) if id == table_id => {
                    *position = VacuumPosition::Done;
                    (0, false)
                }
                result => result?,
            };
            checkpointed = false;
            left = left.saturating_sub(visited);
            if matches!(position, VacuumPosition::Done)
                && let Ok(table) = self.any_table_handle(table_id)
            {
                table.statistics.check_soon();
                self.statistics.wake_for(&table);
            }
            if left == 0 || matches!(position, VacuumPosition::Done) {
                return Ok(());
            }
            if blocked_others {
                let_others_in();
            }
        }
    }

    /// Visit a few pages. Returns their number and whether writers had to wait.
    ///
    /// Holds `checkpoint_gate` only for this long: whoever waits for it to write keeps out all
    /// commits. So the table and its indexes can change between two batches, and nothing but
    /// `position` is remembered.
    fn vacuum_batch(
        &self,
        table_id: TableId,
        position: &mut VacuumPosition,
        max_pages: usize,
        stats: &mut VacuumStats,
    ) -> Result<(usize, bool)> {
        stop::check()?;
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        let progress = match position {
            VacuumPosition::Leaves(progress) => {
                let before = stats.pages_scanned;
                vacuum_leaves(
                    &self.bp,
                    &self.txn_mgr,
                    &handle,
                    Some(&self.hint_sweeper),
                    max_pages,
                    progress,
                    stats,
                )?;
                if progress.is_done() {
                    *position = VacuumPosition::Index(IndexVacuum::new(IndexId(0)));
                }
                return Ok((stats.pages_scanned - before, true));
            }
            VacuumPosition::Index(progress) => progress,
            VacuumPosition::Done => return Ok((0, false)),
        };
        let indexes = self.table_index_handles(table_id);
        let rest = indexes
            .iter()
            .filter(|index| index.index_id() >= progress.index_id);
        let Some(index) = rest.min_by_key(|index| index.index_id()) else {
            *position = VacuumPosition::Done;
            return Ok((0, false));
        };
        if index.index_id() != progress.index_id {
            *progress = IndexVacuum::new(index.index_id());
        }
        if progress.unlink {
            if let Some((from, leaves)) = &progress.empty {
                stats.pages_freed += free_empty_index_leaves(&self.bp, index, from, *leaves)?;
            }
            progress.empty = None;
            progress.unlink = false;
            return Ok((1, true));
        }

        // Look for candidates without excluding writers, because each entry takes a point lookup.
        // An error must not move the position, so advance a copy.
        let mut next = progress.cursor.clone();
        let Some(entries) = next.next_keys(&self.bp, index, None, usize::MAX)? else {
            if progress.empty.is_some() {
                progress.unlink = true;
            } else {
                *progress = IndexVacuum::new(IndexId(progress.index_id.0 + 1));
            }
            return Ok((0, false));
        };
        let mut needed = entries.len();
        let columns = &index.def.column_indices;
        let is_live = |entry: &[u8]| {
            let row_id = decode_entry_row_id(entry)?;
            row_has_live_key(&self.bp, &handle, row_id, columns, strip_row_id(entry))
        };
        let mut candidates = Vec::new();
        for entry in entries {
            stop::check()?;
            if !is_live(&entry)? {
                candidates.push(entry);
            }
        }
        let blocks = !candidates.is_empty();
        if blocks {
            // A writer may have revived any of these keys meanwhile. Decide again and prune under
            // one acquisition, which is what makes the two atomic with respect to indexed base
            // mutation. There are at most as many as `next_keys` returns, so writers do not wait
            // long.
            let _shield = stop::shield();
            let _maintenance = handle.index_maintenance_lock.write().unwrap();
            let mut dead_keys = Vec::with_capacity(candidates.len());
            for entry in candidates {
                if !is_live(&entry)? {
                    dead_keys.push(entry);
                }
            }
            #[cfg(test)]
            {
                let hook = self.test_vacuum_prune_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            stats.index_entries_reclaimed += prune_index_entries(&self.bp, index, &dead_keys)?;
            needed -= dead_keys.len();
        }

        // Others may insert into an empty leaf at any time, so all this is only a guess.
        if let Some(start) = progress.cursor.leaf_start() {
            progress.dead_leaf = Some(start.to_vec());
        }
        if needed > 0 {
            progress.dead_leaf = None;
        }
        if !next.is_inside_leaf() {
            if let Some(start) = progress.dead_leaf.take() {
                let (_, leaves) = progress.empty.get_or_insert((start, 0));
                *leaves += 1;
                progress.unlink = *leaves == INDEX_BATCH_LEAVES;
            } else {
                progress.unlink = progress.empty.is_some();
            }
        }
        progress.cursor = next;
        Ok((1, blocks))
    }

    /// Vacuum a system table and give back the pages it no longer needs, see [`collapse_tree`].
    pub(crate) fn vacuum_system_table(&self, table_id: TableId) -> Result<()> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.any_table_handle(table_id)?;
        vacuum_table_with_sweeper(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;
        collapse_tree(&self.bp, &handle)?;
        Ok(())
    }

    /// Synchronously stamp `xmin_committed_hint` and `max_commit_ts` across all PAX leaf pages
    /// of `table_id` without writing WAL records.
    pub fn sweep_hints(&self, table_id: TableId) -> Result<HintSweepResult> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        sweep_table_hints(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))
    }

    /// Synchronously stamp `xmin_committed_hint` and `max_commit_ts` across all tables.
    pub fn sweep_all_hints(&self) -> Result<HintSweepResult> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handles: Vec<Arc<TableHandle>> = self
            .catalog
            .read()
            .unwrap()
            .tables_by_id
            .values()
            .cloned()
            .collect();
        let mut total = HintSweepResult::default();
        for handle in handles {
            let res =
                sweep_table_hints(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;
            total.pages_scanned += res.pages_scanned;
            total.pages_hinted += res.pages_hinted;
            total.slots_hinted += res.slots_hinted;
        }
        Ok(total)
    }

    /// Flush dirty pages to `data.pax`, record a durable WAL `Checkpoint`, update `MetaPage`,
    /// and truncate old WAL frames when no active transactions are in-flight and no index is
    /// being built.
    ///
    /// Gives back the pages of large indexes whose creation was cancelled, and checkpoints every
    /// materialized view first, while commits continue. If that fails, the WAL is left alone and the
    /// error is returned. The same if it is cancelled, which it can be until the record is written.
    /// Views and pages that were already saved stay saved.
    ///
    /// Commits wait only while the pages are written that have changed since a first pass, and
    /// until the log is replaced.
    ///
    /// If the database is full, views may keep their last checkpoint, and the history after it stays
    /// in `cdc/`. [`ViewCheckpointStats`](crate::ViewCheckpointStats) tells. Otherwise this fails
    /// with [`Error::DatabaseFull`] only if the log cannot be truncated.
    ///
    /// If a sync fails that this relies on, the database can only be read from then on, see
    /// [`Error::RecoveryRequired`].
    pub fn checkpoint(&self) -> Result<Lsn> {
        self.checkpoint_with_outcome().map(|outcome| outcome.lsn)
    }

    /// Like [`Self::checkpoint`], also returning whether `wal.log` was truncated.
    pub fn checkpoint_with_outcome(&self) -> Result<CheckpointOutcome> {
        self.wal.syncs().check()?;
        // Held to the end, so that view checkpoints and this one take turns at the WAL.
        let pass = self.view_checkpoints.lock_pass();
        self.free_abandoned_index_builds()?;
        match self.view_checkpoints.checkpoint_all(&pass) {
            // Like views that have failed. This is what makes room for them.
            Err(Error::DatabaseFull { .. }) => {}
            result => result?,
        }
        self.vacuum_system_tables_for_rollbacks()?;
        self.write_before_checkpoint()?;
        let gate = self.checkpoint_gate.write().unwrap();
        {
            let catalog = self.catalog.read().unwrap();
            if let Some(table_id) = catalog.incomplete_drop {
                return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
            }
            for table in catalog.tables_by_id.values() {
                table.ensure_structure_ready()?;
            }
            for index in catalog.indexes_by_id.values() {
                index.ensure_structure_ready()?;
            }
        }
        // Reclaim any deferred-dropped tables/indexes whose pre-drop read snapshots have ended.
        // If the database is currently full, skip reclamation so this checkpoint can still
        // truncate `wal.log` and free space; the pending drops remain safely persisted in Page 1.
        {
            let _reserve = may_use_reserve();
            let _persist = self.catalog_persist_lock.lock().unwrap();
            match self.reclaim_ready_pending_drops_locked() {
                Ok(()) | Err(Error::DatabaseFull { .. }) => {}
                Err(err) => return Err(err),
            }
        }
        // A new log always has room. One that goes on grows, and so does its next copy.
        let _room = if self.keeps_log() {
            let _reserve = may_use_reserve();
            self.disk.admit(Need {
                log: 3 * (self.config.page_size as u64 + RECORD_BYTES)
                    + self.usage.checkpoint_record(),
                ..Need::default()
            })?
        } else {
            None
        };
        // Flush & fsync logical CDC segments + manifest BEFORE truncating `wal.log` so
        // crash recovery never loses logical frames covered by a truncated WAL prefix.
        let cdc_flushed_commit_ts = self.cdc.flush_and_sync()?;
        self.persist_catalog()?;
        self.wal.flush_sync()?;
        self.disk.free_unwritten_pages()?;
        self.bp.flush_all()?;
        stop::check()?;
        let _shield = stop::shield();

        // Nobody writes now, so the record says the same.
        self.forget_ended_txns();
        let CheckpointTxns {
            next_txn_id,
            next_commit_ts,
            settled_before,
            committed: committed_txns,
            aborted: aborted_txns,
        } = self.txn_mgr.checkpoint_snapshot();
        let committed_head = self.committed_ts();
        let approx_lsn = Lsn(self.wal.current_lsn().0 + 1);
        let ck_record = WalRecord::Checkpoint {
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            committed_head,
            cdc_flushed_commit_ts,
            settled_before,
            committed_txns,
            aborted_txns,
        };

        let (next_page_id, free_list_head, free_pages) = self.disk.alloc_state();
        let (next_table_id, next_index_id, next_view_id) = {
            let cat = self.catalog.read().unwrap();
            (cat.next_table_id, cat.next_index_id, cat.next_view_id)
        };
        let meta = MetaPageData {
            page_size: self.config.page_size as u32,
            next_page_id,
            free_list_head,
            free_pages,
            catalog_page_id: PageId::CATALOG,
            next_table_id,
            next_index_id,
            next_view_id,
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            committed_head,
            cdc_flushed_commit_ts,
            database_id: self.database_id,
            lsn: Lsn(approx_lsn.0 + 1),
        };
        let mut meta_buf = PageBuf::new(self.config.page_size);
        meta_buf.with_mut(|b| meta.write_to(b));
        let image = meta_buf.to_vec();

        let (ck_lsn, old_log) = if !self.keeps_log() {
            let (lsn, old) = self.wal.reset_with_checkpoint(ck_record, image)?;
            (lsn, Some(old))
        } else {
            let lsn = self.wal.append(TxnId::NONE, ck_record)?;
            self.wal.append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: PageId::META,
                    image,
                },
            )?;
            self.wal.flush_sync()?;
            (lsn, None)
        };

        let wal_truncated = old_log.is_some();
        // Until a checkpoint can put them on the free list, only the log knows that they are free.
        let unwritten = self.disk.unwritten_pages();
        let has_unwritten = !unwritten.is_empty();
        if has_unwritten {
            let record = WalRecord::FreePages {
                table_id: TableId(0),
                pages: unwritten,
            };
            self.wal.append_buffered(TxnId::NONE, record)?;
        }

        // The log has a copy of this page, which recovery prefers as long as it is newer. So
        // commits need not wait for it. `pass` keeps the next checkpoint out.
        drop(gate);
        drop(old_log);
        if has_unwritten {
            match self.wal.flush_sync() {
                // The next commit writes it.
                Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::StorageFull => {}
                result => drop(result?),
            }
        }
        self.disk
            .write_page_prechecksummed(PageId::META, &meta_buf)?;
        self.disk.sync()?;

        Ok(CheckpointOutcome {
            lsn: ck_lsn,
            wal_truncated,
        })
    }

    /// Forget how transactions have ended where this is the same for everybody. A transaction that
    /// was rolled back without removing all its row versions, as after a crash, stays until a vacuum
    /// has cleaned every table. Call with `checkpoint_gate` held for writing.
    fn forget_ended_txns(&self) {
        let vacuumed = {
            let catalog = self.catalog.read().unwrap();
            let tables = catalog.tables_by_id.values();
            tables.map(|table| table.vacuumed()).min()
        };
        self.txn_mgr.settle(vacuumed.unwrap_or(u64::MAX));
        self.usage
            .set_transactions(self.txn_mgr.listed_txns() as u64);
    }

    /// Clean the system tables if [`Self::forget_ended_txns`] needs it. No user can do that. They are
    /// small.
    fn vacuum_system_tables_for_rollbacks(&self) -> Result<()> {
        let Some(needed) = self.txn_mgr.needed_vacuum() else {
            return Ok(());
        };
        let tables: Vec<TableId> = {
            let catalog = self.catalog.read().unwrap();
            let tables = catalog.tables_by_id.values();
            tables
                .filter(|table| table.table_id.is_system() && table.vacuumed() < needed)
                .map(|table| table.table_id)
                .collect()
        };
        for table in tables {
            match self.vacuum_system_table(table) {
                // Then these transactions stay listed until the next checkpoint.
                Ok(()) | Err(Error::DatabaseFull { .. } | Error::TableIdNotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Whether a checkpoint now has to append to the log instead of starting a new one. Call with
    /// `checkpoint_gate` held for writing.
    fn keeps_log(&self) -> bool {
        // Read-only snapshots read PAX pages and do not require old WAL records: `Outcomes::settle`
        // and `WalRecord::Checkpoint` already preserve their MVCC visibility across a WAL reset.
        // Only active write transactions (and in-flight commits), retryable CDC degradation, and
        // logged splits whose pages were not installed require keeping the old WAL.
        let has_active_writers = self.txn_mgr.has_active_writers();
        // A *retryable* CDC degradation means part of the WAL logical tail was not projected
        // into `<db_dir>/cdc/` and is still recoverable only from `wal.log`. Truncating the WAL
        // here would turn that transient failure into a permanent CDC gap, so take the
        // non-truncating checkpoint branch until a reopen heals it. The trade-off is that
        // `wal.log` keeps growing while retryably degraded; the condition is observable through
        // `CdcStats::degraded` / `CdcStats::degraded_retryable`. A permanent (non-retryable)
        // degradation is an already-acknowledged gap, so it must not block truncation.
        let cdc_retryably_degraded = self.cdc.requires_wal_repair();
        let catalog = self.catalog.read().unwrap();
        let incomplete_split = catalog
            .building
            .values()
            .chain(catalog.abandoned.values())
            .any(|index| index.ensure_structure_ready().is_err());
        has_active_writers || cdc_retryably_degraded || incomplete_split
    }

    /// Do most of the work of a checkpoint while commits go on: write the log, the CDC log and
    /// dirty pages in sorted, paced chunks before taking `checkpoint_gate.write()`, and sync them
    /// together with the pages that were evicted since the last checkpoint. Nothing relies on this
    /// for durability; the checkpoint runs `flush_all()` under the gate for any remaining dirty
    /// delta and the final authoritative `disk.sync()`, which then has little left to wait for.
    fn write_before_checkpoint(&self) -> Result<()> {
        self.wal.sync_without_blocking()?;
        self.cdc.sync_without_blocking()?;
        for _ in 0..CHECKPOINT_ROUNDS {
            if self.bp.dirty_pages() <= CHECKPOINT_DIRTY_PAGES {
                break;
            }
            self.bp
                .flush_dirty_paced(CHECKPOINT_WRITEBACK_CHUNK_BYTES)?;
            self.wal.sync_without_blocking()?;
        }
        self.disk.sync()
    }
}
