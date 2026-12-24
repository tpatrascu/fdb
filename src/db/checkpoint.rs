use super::*;

impl Database {
    /// Vacuum dead MVCC versions, compact fragmented PAX leaf pages, stamp committed hint bits,
    /// and prune dead secondary index entries for a table.
    pub fn vacuum(&self, table_id: TableId) -> Result<VacuumStats> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        let mut stats =
            vacuum_table_with_sweeper(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;

        for index in self.table_index_handles(table_id) {
            // Survey the whole index without excluding writers: one clustered point lookup per
            // physical entry is far too much work to hold an exclusive lock for (measured at
            // ~880 ms over 300k entries, which stalled an indexed INSERT for 601 ms when the
            // exclusion covered the survey).
            let leaves = collect_index_leaf_pages(&self.bp, &index)?;
            let mut candidates = Vec::new();
            for leaf_id in leaves {
                stop::check()?;
                let entries = snapshot_index_leaf_entries(&self.bp, &index, leaf_id)?;
                for entry in entries {
                    let rid = decode_entry_row_id(&entry)?;
                    let prefix = strip_row_id(&entry);
                    if !row_has_live_key(&self.bp, &handle, rid, &index.def.column_indices, prefix)?
                    {
                        candidates.push(entry);
                    }
                }
            }

            // The survey's answers are only hints: a writer may have revived any of these keys
            // while it ran. Re-decide and prune inside the exclusion, in bounded batches so a
            // large vacuum cannot stall indexed writers for the whole prune either. Each batch
            // re-checks and prunes under one acquisition, which is what makes the decision and
            // the deletion atomic with respect to indexed base mutation.
            const PRUNE_BATCH: usize = 256;
            for batch in candidates.chunks(PRUNE_BATCH) {
                stop::check()?;
                let _shield = stop::shield();
                let mut dead_keys = Vec::with_capacity(batch.len());
                let maintenance = handle.index_maintenance_lock.write().unwrap();
                for entry in batch {
                    let rid = decode_entry_row_id(entry)?;
                    let prefix = strip_row_id(entry);
                    if !row_has_live_key(&self.bp, &handle, rid, &index.def.column_indices, prefix)?
                    {
                        dead_keys.push(entry.clone());
                    }
                }
                #[cfg(test)]
                {
                    let hook = self.test_vacuum_prune_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                stats.index_entries_reclaimed += prune_index_entries(&self.bp, &index, &dead_keys)?;
                drop(maintenance);
                // `RwLock` favours queued writers, so without an explicit hand-off a long run
                // of batches can keep an indexed writer waiting across many of them.
                std::thread::yield_now();
            }
        }

        Ok(stats)
    }

    /// Vacuum a system table and give back the pages it no longer needs, see [`collapse_tree`].
    pub(crate) fn vacuum_system_table(&self, table_id: TableId) -> Result<()> {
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
    /// and truncate old WAL frames when no active transactions are in-flight.
    ///
    /// Checkpoints every materialized view first, while commits continue. If that fails, the
    /// WAL is left alone and the error is returned. The same if it is cancelled, which it can be
    /// until the record is written. Views and pages that were already saved stay saved.
    pub fn checkpoint(&self) -> Result<Lsn> {
        // Held to the end, so that view checkpoints and this one take turns at the WAL.
        let pass = self.view_checkpoints.lock_pass();
        self.view_checkpoints.checkpoint_all(&pass)?;
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        {
            let catalog = self.catalog.read().unwrap();
            if let Some(table_id) = catalog.incomplete_drop {
                return Err(Error::RecoveryRequired(table_id));
            }
            for table in catalog.tables_by_id.values() {
                table.ensure_structure_ready()?;
            }
            for index in catalog.indexes_by_id.values() {
                index.ensure_structure_ready()?;
            }
        }
        // Flush & fsync logical CDC segments + manifest BEFORE truncating `wal.log` so
        // crash recovery never loses logical frames covered by a truncated WAL prefix.
        let cdc_flushed_commit_ts = self.cdc.flush_and_sync()?;
        self.persist_catalog()?;
        self.wal.flush_sync()?;
        self.bp.flush_all()?;
        stop::check()?;
        let _shield = stop::shield();

        let (next_txn_id, next_commit_ts, committed_txns, aborted_txns) =
            self.txn_mgr.checkpoint_snapshot();
        let oldest_active = self.txn_mgr.oldest_active_read_ts();
        let no_active_txns = oldest_active >= next_commit_ts;

        let committed_head = self.latest_commit_ts();
        let approx_lsn = Lsn(self.wal.current_lsn().0 + 1);
        let ck_record = WalRecord::Checkpoint {
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            committed_head,
            cdc_flushed_commit_ts,
            committed_txns,
            aborted_txns,
        };

        let (next_page_id, free_list_head) = self.disk.alloc_state();
        let (next_table_id, next_index_id, next_view_id) = {
            let cat = self.catalog.read().unwrap();
            (cat.next_table_id, cat.next_index_id, cat.next_view_id)
        };
        let meta = MetaPageData {
            page_size: self.config.page_size as u32,
            next_page_id,
            free_list_head,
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

        // A *retryable* CDC degradation means part of the WAL logical tail was not projected
        // into `<db_dir>/cdc/` and is still recoverable only from `wal.log`. Truncating the WAL
        // here would turn that transient failure into a permanent CDC gap, so take the
        // non-truncating checkpoint branch until a reopen heals it. The trade-off is that
        // `wal.log` keeps growing while retryably degraded; the condition is observable through
        // `CdcStats::degraded` / `CdcStats::degraded_retryable`. A permanent (non-retryable)
        // degradation is an already-acknowledged gap, so it must not block truncation.
        let cdc_retryably_degraded = self.cdc.requires_wal_repair();
        let ck_lsn = if no_active_txns && !cdc_retryably_degraded {
            self.wal.reset_with_checkpoint(ck_record, image)?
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
            lsn
        };

        self.disk
            .write_page_prechecksummed(PageId::META, &meta_buf)?;
        self.disk.sync()?;

        Ok(ck_lsn)
    }
}
