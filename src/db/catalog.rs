use super::*;

impl Database {
    /// Create a new table.
    pub fn create_table(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
    ) -> Result<TableId> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let name = name.into();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
        }
        self.check_no_view_named(&name)?;

        let table_id = {
            let mut cat = self.catalog.write().unwrap();
            let tid = TableId(cat.next_table_id);
            cat.next_table_id = cat
                .next_table_id
                .checked_add(1)
                .filter(|id| *id <= crate::types::TEMP_ID_BIT)
                .ok_or_else(|| Error::InvalidSchema("table IDs have been exhausted".into()))?;
            tid
        };

        let schema = TableSchema {
            table_id,
            name: name.clone(),
            version: 1,
            columns,
        };
        schema.validate()?;

        // Reject a catalog that cannot hold the new entry before allocating anything. An
        // entry's encoded size does not depend on its root page, so a provisional handle
        // validates exactly the image the successful publication will write.
        self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                schema.clone(),
                PageId::NONE,
                RowId(1),
                self.config.avg_varlen_budget,
            ))],
            &[],
        )?;

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        // Determinate stage: log the prospective catalog before any live map can observe the
        // table. Serialization failures reclaim the staged root before anything is queued.
        let staged = [root_page_id];
        let image = self.staged_catalog_image(&[Arc::clone(&handle)], &[], &staged)?;
        let ddl = self
            .cdc
            .recording_policy()
            .is_all_tables()
            .then(|| CdcDdlEvent::CreateTable {
                table_id,
                schema: schema.clone(),
            });
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&image, ddl)?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
        }
        self.cdc.register_table_schema(&schema);

        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(table_id)
    }

    /// Tables and views share one namespace. Call with `catalog_persist_lock` held, which keeps
    /// a view of that name from being registered meanwhile.
    fn check_no_view_named(&self, name: &str) -> Result<()> {
        if self.views.get_view(name).is_some() {
            return Err(Error::SqlPlan(format!(
                "cannot create table '{name}': a materialized view with that name already exists"
            )));
        }
        Ok(())
    }

    /// Create a new table along with initial secondary / primary-key / unique indexes atomically.
    /// Each index spec is `(name, column_indices, unique, is_primary)`.
    pub fn create_table_with_indexes(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
        index_specs: Vec<(String, Vec<usize>, bool, bool)>,
    ) -> Result<(TableId, Vec<IndexId>)> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let name = name.into();
        let _persist = self.catalog_persist_lock.lock().unwrap();

        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
            let mut seen_names = HashSet::new();
            for (idx_name, _, _, _) in &index_specs {
                if cat.index_ids_by_name.contains_key(idx_name) || !seen_names.insert(idx_name) {
                    return Err(Error::IndexAlreadyExists(idx_name.clone()));
                }
            }
        }
        self.check_no_view_named(&name)?;

        // Reserve the table and index identities before any page of the build is allocated or
        // logged, and keep the reservations even if creation fails (see `create_index_with_kind`).
        let (table_id, index_ids) = {
            let mut cat = self.catalog.write().unwrap();
            let tid = TableId(cat.next_table_id);
            let mut next_iid = cat.next_index_id;
            let mut iids = Vec::with_capacity(index_specs.len());
            for _ in &index_specs {
                iids.push(IndexId(next_iid));
                next_iid = next_iid
                    .checked_add(1)
                    .filter(|id| *id <= crate::types::TEMP_ID_BIT)
                    .ok_or_else(|| Error::InvalidSchema("index IDs have been exhausted".into()))?;
            }
            cat.next_table_id = cat
                .next_table_id
                .checked_add(1)
                .filter(|id| *id <= crate::types::TEMP_ID_BIT)
                .ok_or_else(|| Error::InvalidSchema("table IDs have been exhausted".into()))?;
            cat.next_index_id = next_iid;
            (tid, iids)
        };

        let schema = TableSchema {
            table_id,
            name: name.clone(),
            version: 1,
            columns,
        };
        schema.validate()?;

        let mut index_defs = Vec::with_capacity(index_specs.len());
        let mut saw_primary = false;
        for ((idx_name, col_indices, unique, is_primary), &index_id) in
            index_specs.into_iter().zip(&index_ids)
        {
            if is_primary {
                if saw_primary {
                    return Err(Error::InvalidSchema(format!(
                        "table '{name}' cannot have multiple primary keys"
                    )));
                }
                saw_primary = true;
            }
            let def = IndexDef {
                index_id,
                table_id,
                name: idx_name,
                column_indices: col_indices,
                unique: unique || is_primary,
                is_primary,
            };
            def.validate(&schema)?;
            index_defs.push(def);
        }

        // Reject a catalog that cannot hold the table and all of its indexes before allocating
        // anything, so a failed atomic creation stages no pages at all.
        self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                schema.clone(),
                PageId::NONE,
                RowId(1),
                self.config.avg_varlen_budget,
            ))],
            &index_defs
                .iter()
                .map(|def| Arc::new(IndexHandle::new(def.clone(), PageId::NONE)))
                .collect::<Vec<_>>(),
        )?;

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        let mut staged = vec![root_page_id];
        let mut index_handles = Vec::with_capacity(index_defs.len());
        for def in index_defs {
            match begin_index_build(&self.bp, table_id, def.index_id) {
                Ok(idx_root) => {
                    staged.push(idx_root);
                    index_handles.push(Arc::new(IndexHandle::new(def, idx_root)));
                }
                Err(err) => return Err(self.abandon_staged_pages(&staged, err)),
            }
        }

        // Determinate stage: validate and log the prospective catalog before the table or any
        // of its indexes becomes visible, so a failed creation publishes nothing at all.
        let image =
            self.staged_catalog_image(std::slice::from_ref(&handle), &index_handles, &staged)?;
        let ddl = self
            .cdc
            .recording_policy()
            .is_all_tables()
            .then(|| CdcDdlEvent::CreateTable {
                table_id,
                schema: schema.clone(),
            });
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&image, ddl)?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
            for ih in index_handles {
                let iid = ih.index_id();
                cat.index_ids_by_name.insert(ih.def.name.clone(), iid);
                cat.indexes_by_id.insert(iid, ih);
                cat.table_indexes.entry(table_id).or_default().push(iid);
            }
            if let Some(list) = cat.table_indexes.get_mut(&table_id) {
                list.sort_unstable();
            }
        }
        self.cdc.register_table_schema(&schema);

        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok((table_id, index_ids))
    }

    /// Create a secondary B+ tree index on an existing table and backfill all visible rows.
    /// Rejects while any transaction is active.
    pub fn create_index(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
    ) -> Result<IndexId> {
        self.create_index_with_kind(name, table_id, column_indices, unique, false)
    }

    pub(crate) fn create_index_with_kind(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        column_indices: Vec<usize>,
        unique: bool,
        is_primary: bool,
    ) -> Result<IndexId> {
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let name = name.into();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot create index '{name}' while transactions are active"
            )));
        }
        if let Some(tid) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(tid));
        }

        let table_handle = self.get_table_handle(table_id)?;
        let schema = table_handle.schema_snapshot();
        {
            let cat = self.catalog.read().unwrap();
            if cat.index_ids_by_name.contains_key(&name) {
                return Err(Error::IndexAlreadyExists(name));
            }
            if is_primary
                && cat.table_indexes.get(&table_id).is_some_and(|ids| {
                    ids.iter()
                        .filter_map(|id| cat.indexes_by_id.get(id))
                        .any(|ih| ih.def.is_primary)
                })
            {
                return Err(Error::InvalidSchema(format!(
                    "table '{}' already has a primary key",
                    schema.name
                )));
            }
        }

        // Reserve the identity before any page of the build is allocated or logged, and keep
        // the reservation even if this build fails: a later index must never inherit this
        // incarnation's `IndexTreeSplit` records. `begin_index_build` makes the same
        // reservation durable so recovery raises its watermark identically.
        let index_id = {
            let mut cat = self.catalog.write().unwrap();
            let iid = IndexId(cat.next_index_id);
            cat.next_index_id = cat
                .next_index_id
                .checked_add(1)
                .filter(|id| *id <= crate::types::TEMP_ID_BIT)
                .ok_or_else(|| Error::InvalidSchema("index IDs have been exhausted".into()))?;
            iid
        };

        let def = IndexDef {
            index_id,
            table_id,
            name: name.clone(),
            column_indices: column_indices.clone(),
            unique: unique || is_primary,
            is_primary,
        };
        def.validate(&schema)?;

        // Reject a catalog that cannot hold the new entry before allocating or backfilling
        // anything. An entry's encoded size does not depend on its root page, so a provisional
        // handle validates exactly the image the successful publication will write.
        let provisional = Arc::new(IndexHandle::new(def.clone(), PageId::NONE));
        self.prospective_catalog_page(&[], std::slice::from_ref(&provisional))?;
        drop(provisional);

        let root_page_id = begin_index_build(&self.bp, table_id, index_id)?;
        let index_handle = Arc::new(IndexHandle::new(def, root_page_id));

        // Backfill all visible rows at latest committed timestamp.
        let snap = self.txn_mgr.snapshot_at(self.txn_mgr.latest_commit_ts());
        let backfill_res =
            backfill_index(&self.bp, &self.txn_mgr, &snap, &table_handle, &index_handle);

        if let Err(err) = backfill_res {
            // Reclaim any pages allocated during the failed index build so nothing leaks.
            self.abandon_index_build(&index_handle);
            return Err(err);
        }

        // Determinate stage: validate and log the prospective catalog before the index becomes
        // visible to planning or constraint enforcement. A catalog that cannot hold the new
        // entry leaves the index published nowhere and
        // returns its whole backfilled tree to the free list.
        let logged = self
            .prospective_catalog_page(&[], std::slice::from_ref(&index_handle))
            .and_then(|image| {
                let lsn = self.log_catalog_image(&image)?;
                Ok((image, lsn))
            });
        let (image, lsn) = match logged {
            Ok(pair) => pair,
            Err(err) => {
                self.abandon_index_build(&index_handle);
                return Err(err);
            }
        };

        {
            let mut cat = self.catalog.write().unwrap();
            cat.index_ids_by_name.insert(name, index_id);
            cat.indexes_by_id.insert(index_id, index_handle);
            let list = cat.table_indexes.entry(table_id).or_default();
            list.push(index_id);
            list.sort_unstable();
        }

        self.install_logged_catalog_image(image, lsn)?;
        Ok(index_id)
    }

    /// Drop a secondary index, persist the updated catalog, and reclaim all its B+ tree pages.
    /// Rejects dropping while any transaction is active or if the index backs a PRIMARY KEY.
    pub fn drop_index(&self, name: &str) -> Result<()> {
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot drop index '{name}' while transactions are active"
            )));
        }
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(table_id));
        }

        let (index_id, handle) = {
            let cat = self.catalog.read().unwrap();
            let iid = *cat
                .index_ids_by_name
                .get(name)
                .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;
            let h = Arc::clone(cat.indexes_by_id.get(&iid).unwrap());
            (iid, h)
        };
        if handle.def.is_primary {
            return Err(Error::SqlExec(format!(
                "cannot drop index '{name}' because primary key constraint requires it"
            )));
        }

        let table_id = handle.table_id();
        let pages = collect_index_pages(&self.bp, &handle)?;
        let catalog_page = self.catalog_page(None, Some(index_id))?;
        let lsn = self.bp.free_pages_with_wal(&pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                cat.incomplete_drop = Some(table_id);
                cat.index_ids_by_name.remove(name);
                cat.indexes_by_id.remove(&index_id);
                if let Some(list) = cat.table_indexes.get_mut(&table_id) {
                    list.retain(|&id| id != index_id);
                }
            }
            self.wal.append(
                TxnId::NONE,
                WalRecord::DropIndex {
                    table_id,
                    index_id,
                    pages: pages.clone(),
                    catalog_image: catalog_page.to_vec(),
                },
            )
        })?;
        self.install_catalog_page(catalog_page, lsn)?;
        self.catalog.write().unwrap().incomplete_drop = None;
        Ok(())
    }

    pub fn index_exists(&self, name: &str) -> bool {
        self.catalog
            .read()
            .unwrap()
            .index_ids_by_name
            .contains_key(name)
    }

    pub fn index_by_name(&self, name: &str) -> Result<IndexDef> {
        let cat = self.catalog.read().unwrap();
        let iid = *cat
            .index_ids_by_name
            .get(name)
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;
        Ok(cat.indexes_by_id.get(&iid).unwrap().def.clone())
    }

    pub fn index_def(&self, index_id: IndexId) -> Result<IndexDef> {
        Ok(self.get_index_handle(index_id)?.def.clone())
    }

    pub fn list_indexes(&self, table_id: TableId) -> Result<Vec<IndexDef>> {
        let cat = self.catalog.read().unwrap();
        if !cat.tables_by_id.contains_key(&table_id) {
            return Err(Error::TableIdNotFound(table_id));
        }
        let mut out = Vec::new();
        if let Some(ids) = cat.table_indexes.get(&table_id) {
            for id in ids {
                if let Some(h) = cat.indexes_by_id.get(id) {
                    out.push(h.def.clone());
                }
            }
        }
        Ok(out)
    }

    pub fn all_indexes(&self) -> Vec<IndexDef> {
        let cat = self.catalog.read().unwrap();
        let mut out: Vec<IndexDef> = cat.indexes_by_id.values().map(|h| h.def.clone()).collect();
        out.sort_by_key(|d| d.index_id.0);
        out
    }

    /// Schema evolution: append a new column (with optional default value) and increment `schema_version`.
    /// Existing PAX leaf pages remain readable without eager rewrite and upgrade lazily on write/vacuum.
    pub fn alter_table_add_column(&self, table_id: TableId, col: ColumnDef) -> Result<u32> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        // `log_catalog_image_with_ddl` below reserves the DDL `commit_ts` only *after* the live
        // in-memory schema has been replaced with `candidate`, so its drained-slot precondition
        // (F-021) is verified here, while an early return still leaves the catalog untouched.
        // `commit_ddl_gate.write()` is held for the whole function, so no commit slot can
        // appear in between.
        self.txn_mgr.ensure_commit_slots_drained()?;
        let handle = self.get_table_handle(table_id)?;
        let (new_version, updated_schema, added_col) = {
            let mut schema = handle.schema.write().unwrap();
            if !col.nullable && col.default.is_none() {
                return Err(Error::InvalidSchema(format!(
                    "added NOT NULL column '{}' must specify a default value",
                    col.name
                )));
            }
            let added_col = col.clone();
            let mut candidate = schema.clone();
            candidate.columns.push(col);
            candidate.version += 1;
            candidate.validate()?;
            // Reject a catalog that cannot hold the longer schema *before* the live handle
            // adopts it. An undurable schema version fails every later checkpoint, and once a
            // write has lazily upgraded a PAX leaf to it, recovery rejects that leaf for having
            // more columns than the recovered catalog knows about -- the database stops opening.
            // The candidate replaces this table's live entry, so the prospective image is built
            // without reading the schema lock held here.
            self.prospective_catalog_page(
                &[Arc::new(TableHandle::new(
                    candidate.clone(),
                    handle.root_page(),
                    RowId(
                        handle
                            .next_row_id
                            .load(std::sync::atomic::Ordering::Acquire),
                    ),
                    handle.avg_varlen_budget,
                ))],
                &[],
            )?;
            *schema = candidate;
            (schema.version, schema.clone(), added_col)
        };
        self.cdc.register_table_schema(&updated_schema);
        let image = self.catalog_page(None, None)?;
        let ddl =
            self.cdc
                .recording_policy()
                .includes(table_id)
                .then_some(CdcDdlEvent::AddColumn {
                    table_id,
                    schema_version: new_version,
                    column: added_col,
                });
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&image, ddl)?;
        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(new_version)
    }

    /// Log the prospective catalog before switching names. The tree and all indexes
    /// retain their identities. Stored view SQL still binds tables by name.
    pub fn rename_table(&self, table_id: TableId, new_name: String) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _ddl = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        self.txn_mgr.ensure_commit_slots_drained()?;
        if self.table_exists(&new_name) {
            return Err(Error::TableAlreadyExists(new_name));
        }
        self.check_no_view_named(&new_name)?;
        let handle = self.get_table_handle(table_id)?;
        let mut candidate = handle.schema_snapshot();
        if self.views.has_views_for_table(table_id) {
            return Err(Error::SqlExec(format!(
                "cannot rename table '{}' because materialized views depend on it",
                candidate.name
            )));
        }
        let old_name = std::mem::replace(&mut candidate.name, new_name.clone());
        candidate.version = candidate
            .version
            .checked_add(1)
            .ok_or_else(|| Error::InvalidSchema("schema version exhausted".into()))?;
        candidate.validate()?;
        let image = self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                candidate.clone(),
                handle.root_page(),
                RowId(handle.next_row_id.load(AtomicOrdering::Acquire)),
                handle.avg_varlen_budget,
            ))],
            &[],
        )?;
        let ddl =
            self.cdc
                .recording_policy()
                .includes(table_id)
                .then(|| CdcDdlEvent::RenameTable {
                    table_id,
                    schema_version: candidate.version,
                    old_name: old_name.clone(),
                    new_name: new_name.clone(),
                });
        let (lsn, pending) = self.log_catalog_image_with_ddl(&image, ddl)?;
        {
            let mut catalog = self.catalog.write().unwrap();
            *handle.schema.write().unwrap() = candidate.clone();
            catalog.table_ids_by_name.remove(&old_name);
            catalog.table_ids_by_name.insert(new_name, table_id);
        }
        self.cdc.register_table_schema(&candidate);
        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending)
    }

    pub fn table_id(&self, name: &str) -> Result<TableId> {
        self.catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .get(name)
            .copied()
            .ok_or_else(|| Error::TableNotFound(name.to_string()))
    }

    pub fn table_schema(&self, table_id: TableId) -> Result<TableSchema> {
        Ok(self.get_table_handle(table_id)?.schema_snapshot())
    }

    /// Current schema version of `table_id`, without cloning the schema.
    ///
    /// [`Self::table_schema`] clones the whole `TableSchema`, which is wasted work for a stamp
    /// check that only compares a version number -- and that check runs once per batch on a live
    /// [`crate::sql::SqlBatchStream`]. Callers that need the table name for an error message
    /// can fall back to `table_schema` on the (rare) mismatch path.
    pub fn table_schema_version(&self, table_id: TableId) -> Result<u32> {
        Ok(self
            .get_table_handle(table_id)?
            .schema
            .read()
            .unwrap()
            .version)
    }

    pub fn list_tables(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    pub fn table_exists(&self, name: &str) -> bool {
        self.catalog
            .read()
            .unwrap()
            .table_ids_by_name
            .contains_key(name)
    }

    /// Queue before taking either gate. Leave user transaction refusal to the
    /// caller. If only seeds remain, release both gates before parking so their
    /// scans and unrelated commits can finish. Recheck under both gates.
    fn ddl_after_seeds(
        &self,
    ) -> (
        std::sync::RwLockWriteGuard<'_, ()>,
        std::sync::RwLockWriteGuard<'_, ()>,
    ) {
        self.seed_admission.lock().unwrap().waiting_ddl += 1;
        loop {
            let checkpoint = self.checkpoint_gate.write().unwrap();
            let order = self.commit_ddl_gate.write().unwrap();
            let mut admission = self.seed_admission.lock().unwrap();
            if admission.pins.is_empty() || self.txn_mgr.has_active_except(&admission.pins) {
                admission.waiting_ddl -= 1;
                self.seed_changed.notify_all();
                return (checkpoint, order);
            }
            drop(order);
            drop(checkpoint);
            #[cfg(test)]
            self.seed_changed.notify_all();
            drop(
                self.seed_changed
                    .wait_while(admission, |a| !a.pins.is_empty())
                    .unwrap(),
            );
        }
    }

    pub(super) fn begin_seed(
        &self,
    ) -> (
        std::sync::RwLockReadGuard<'_, ()>,
        std::sync::RwLockWriteGuard<'_, ()>,
    ) {
        loop {
            let checkpoint = self.checkpoint_gate.read().unwrap();
            let order = self.commit_ddl_gate.write().unwrap();
            let admission = self.seed_admission.lock().unwrap();
            if admission.waiting_ddl == 0 {
                return (checkpoint, order);
            }
            drop(order);
            drop(checkpoint);
            drop(
                self.seed_changed
                    .wait_while(admission, |a| a.waiting_ddl != 0)
                    .unwrap(),
            );
        }
    }

    /// Drop a table, persist the updated catalog, and reclaim its B+ tree and overflow pages.
    /// Rejects dropping while any transaction is active or while DBSP materialized views depend on it.
    pub fn drop_table(&self, name: &str) -> Result<()> {
        // Exclude transaction admission, commits and abort cleanup, as well as
        // standalone scans and maintenance, through physical reclamation.
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot drop table '{name}' while transactions are active"
            )));
        }
        // `reserve_ddl_commit_ts_locked` below is only reached *inside*
        // `free_pages_with_wal`'s closure, after the in-memory catalog entry has already been
        // removed and `incomplete_drop` set -- an early return from there would leave the table
        // inaccessible until a reopen. Its drained-slot precondition (F-021) is therefore
        // verified here, before anything is mutated; `commit_ddl_gate.write()` is held for the
        // whole function, so no commit slot can appear in between.
        self.txn_mgr.ensure_commit_slots_drained()?;
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(table_id));
        }
        let table_id = self.table_id(name)?;
        if self.views.has_views_for_table(table_id) {
            return Err(Error::SqlExec(format!(
                "cannot drop table '{name}' because materialized views depend on it"
            )));
        }
        let handle = self.get_table_handle(table_id)?;
        let index_handles = self.table_index_handles(table_id);
        let mut pages = collect_table_pages(&self.bp, &handle)?;
        for ih in &index_handles {
            pages.extend(collect_index_pages(&self.bp, ih)?);
        }
        pages.sort_unstable();
        pages.dedup();
        let catalog_page = self.catalog_page(Some(table_id), None)?;
        let emit_ddl = self.cdc.recording_policy().includes(table_id);
        let mut pending_ddl: Option<PendingDdlFrame<'_>> = None;
        let mut updated_cdc_cfg: Option<CdcConfig> = None;
        let lsn = self.bp.free_pages_with_wal(&pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                // A failed append or fsync can leave an intact DROP in the WAL.
                // Keep the table inaccessible and preserve the log until reopen
                // if publication or reclamation does not complete.
                cat.incomplete_drop = Some(table_id);
                cat.table_ids_by_name.remove(name);
                cat.tables_by_id.remove(&table_id);
                if cat.cdc_config.remove_table(table_id) {
                    updated_cdc_cfg = Some(cat.cdc_config.clone());
                }
                if let Some(iids) = cat.table_indexes.remove(&table_id) {
                    for iid in iids {
                        if let Some(ih) = cat.indexes_by_id.remove(&iid) {
                            cat.index_ids_by_name.remove(&ih.def.name);
                        }
                    }
                }
            }
            let drop_rec = WalRecord::DropTable {
                table_id,
                pages: pages.clone(),
                catalog_image: catalog_page.to_vec(),
            };
            if emit_ddl {
                let mut entry_bytes = Vec::new();
                encode_cdc_entry(
                    &CdcEntry::Ddl(CdcDdlEvent::DropTable { table_id }),
                    &mut entry_bytes,
                )?;
                let frame_payload = pack_frame_entries(std::slice::from_ref(&entry_bytes))?;
                let ddl_ts = self.reserve_ddl_commit_ts_locked()?;
                pending_ddl = Some(PendingDdlFrame {
                    db: self,
                    ddl_ts,
                    payload: frame_payload,
                });
                self.wal.append_batch(
                    TxnId::NONE,
                    &[
                        WalRecord::LogicalDdl {
                            commit_ts: ddl_ts,
                            payload: entry_bytes,
                        },
                        drop_rec,
                    ],
                )
            } else {
                self.wal.append(TxnId::NONE, drop_rec)
            }
        })?;
        if let Err(err) = self.install_catalog_page(catalog_page, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.catalog.write().unwrap().incomplete_drop = None;
        self.append_ddl_cdc_frame(pending_ddl)?;
        let needs_gc = if let Some(new_cfg) = updated_cdc_cfg {
            let _ = self
                .cdc
                .apply_config_and_reconcile(new_cfg, self.latest_commit_ts());
            true
        } else {
            false
        };
        drop(_persist);
        drop(_commit_order);
        drop(_checkpoint);
        if needs_gc {
            let _ = self.cdc.collect_garbage();
        }
        Ok(())
    }

    /// Truncate one permanent table.
    ///
    /// If CDC capture or any materialized view watches the table, runs a transactional full
    /// retraction so CDC logs, views, and event-time floors see exact `-1` deltas. Otherwise
    /// swaps in fresh empty table/index roots, resets `next_row_id` to `1`, and reclaims all
    /// pre-truncate pages atomically in WAL without per-row work.
    pub fn truncate_table(&self, name: &str) -> Result<()> {
        self.truncate_tables(&[name.to_string()])
    }

    /// Truncate one or more permanent tables (`TRUNCATE [TABLE] t1, t2, ...`).
    pub fn truncate_tables(&self, names: &[String]) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        // Validate and deduplicate all table targets before mutating any table.
        let mut targets: Vec<(String, TableId)> = Vec::with_capacity(names.len());
        let mut seen = HashSet::with_capacity(names.len());
        for name in names {
            let tid = self.table_id(name)?;
            if seen.insert(tid) {
                targets.push((name.clone(), tid));
            }
        }

        let mut watched = Vec::new();
        let mut unwatched = Vec::new();
        for (name, tid) in targets {
            if self.cdc.recording_policy().includes(tid) || self.views.has_views_for_table(tid) {
                watched.push((name, tid));
            } else {
                unwatched.push((name, tid));
            }
        }

        // Fast-path unwatched tables first; if one becomes watched concurrently before the DDL
        // lock is acquired, move it into the transactional retraction list.
        for (name, tid) in unwatched {
            if !self.truncate_unwatched_table(&name, tid)? {
                watched.push((name, tid));
            }
        }

        if !watched.is_empty() {
            let mut txn = self.begin_txn();
            let res: Result<()> = (|| {
                for (_, tid) in &watched {
                    let rids = self.collect_visible_row_ids(&txn, *tid)?;
                    for rid in rids {
                        txn.delete(*tid, rid)?;
                    }
                }
                Ok(())
            })();
            match res {
                Ok(()) => {
                    txn.commit()?;
                }
                Err(err) => {
                    let _ = txn.abort();
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn collect_visible_row_ids(
        &self,
        txn: &Transaction<'_>,
        table_id: TableId,
    ) -> Result<Vec<RowId>> {
        let handle = self.get_table_handle(table_id)?;
        let snap = &txn.inner.snapshot;
        let leaves = collect_leaves_in_range(&self.bp, &handle, RowId(0)..RowId(u64::MAX))?;
        let mut row_ids = Vec::new();
        for leaf_pid in leaves {
            let guard = self.bp.fetch_read(leaf_pid)?;
            let leaf = PaxLeafRef::new(&guard)?;
            let vis = self.txn_mgr.build_visibility(&leaf, snap);
            let rids = leaf.row_ids();
            for &slot in &vis.selection {
                row_ids.push(RowId(rids[slot as usize]));
            }
        }
        Ok(row_ids)
    }

    /// Attempt unwatched atomic page-reclamation truncate.
    ///
    /// Returns `Ok(true)` if truncated via page swap/reclaim, or `Ok(false)` if the table became
    /// watched by CDC or a materialized view before the DDL locks were acquired.
    fn truncate_unwatched_table(&self, name: &str, table_id: TableId) -> Result<bool> {
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.cdc.recording_policy().includes(table_id)
            || self.views.has_views_for_table(table_id)
        {
            return Ok(false);
        }
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot truncate table '{name}' while transactions are active"
            )));
        }
        self.txn_mgr.ensure_commit_slots_drained()?;
        if let Some(tid) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(tid));
        }
        let handle = self.get_table_handle(table_id)?;
        let schema = handle.schema_snapshot();
        let index_handles = self.table_index_handles(table_id);

        let mut old_pages = collect_table_pages(&self.bp, &handle)?;
        for ih in &index_handles {
            old_pages.extend(collect_index_pages(&self.bp, ih)?);
        }
        old_pages.sort_unstable();
        old_pages.dedup();

        // Stage fresh empty roots for the table and all its secondary/PK/unique indexes.
        let new_root = init_empty_table_root(&self.bp, &schema, handle.avg_varlen_budget)?;
        let new_table_handle = Arc::new(TableHandle::new(
            schema,
            new_root,
            RowId(1),
            handle.avg_varlen_budget,
        ));
        let mut staged = vec![new_root];
        let mut new_index_handles = Vec::with_capacity(index_handles.len());
        for ih in &index_handles {
            match init_empty_index_root(&self.bp, table_id, ih.index_id()) {
                Ok(idx_root) => {
                    staged.push(idx_root);
                    new_index_handles.push(Arc::new(IndexHandle::new(ih.def.clone(), idx_root)));
                }
                Err(err) => return Err(self.abandon_staged_pages(&staged, err)),
            }
        }

        let catalog_page = self.staged_catalog_image(
            std::slice::from_ref(&new_table_handle),
            &new_index_handles,
            &staged,
        )?;
        let lsn = self.bp.free_pages_with_wal(&old_pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                cat.incomplete_drop = Some(table_id);
                cat.tables_by_id
                    .insert(table_id, Arc::clone(&new_table_handle));
                for ih in &new_index_handles {
                    cat.indexes_by_id.insert(ih.index_id(), Arc::clone(ih));
                }
            }
            self.wal.append(
                TxnId::NONE,
                WalRecord::TruncateTable {
                    table_id,
                    pages: old_pages.clone(),
                    catalog_image: catalog_page.to_vec(),
                },
            )
        })?;
        self.install_logged_catalog_image(catalog_page, lsn)?;
        self.catalog.write().unwrap().incomplete_drop = None;
        Ok(true)
    }
}

impl Database {
    pub(crate) fn get_table_handle(&self, table_id: TableId) -> Result<Arc<TableHandle>> {
        self.catalog
            .read()
            .unwrap()
            .tables_by_id
            .get(&table_id)
            .cloned()
            .ok_or(Error::TableIdNotFound(table_id))
    }

    pub(super) fn get_index_handle(&self, index_id: IndexId) -> Result<Arc<IndexHandle>> {
        self.catalog
            .read()
            .unwrap()
            .indexes_by_id
            .get(&index_id)
            .cloned()
            .ok_or(Error::IndexIdNotFound(index_id))
    }

    pub(super) fn table_index_handles(&self, table_id: TableId) -> Vec<Arc<IndexHandle>> {
        let cat = self.catalog.read().unwrap();
        let Some(ids) = cat.table_indexes.get(&table_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| cat.indexes_by_id.get(id).cloned())
            .collect()
    }

    pub(super) fn persist_catalog(&self) -> Result<()> {
        let _guard = self.catalog_persist_lock.lock().unwrap();
        self.persist_catalog_locked()?;
        Ok(())
    }

    fn catalog_page(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
    ) -> Result<PageBuf> {
        self.catalog_page_with(excluding_table, excluding_index, &[], &[])
    }

    /// Serialize the catalog page that *would* result from adding `extra_tables` and
    /// `extra_indexes` to the live catalog, without publishing any of them.
    ///
    /// A determinate capacity failure (`PageFull`) is reported here, before any live map,
    /// query plan or constraint can observe the new object. See `persist_catalog_image_locked`
    /// for the publication half of the protocol.
    fn prospective_catalog_page(
        &self,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
    ) -> Result<PageBuf> {
        self.catalog_page_with(None, None, extra_tables, extra_indexes)
    }

    /// Serialize a catalog page.
    ///
    /// `excluding_table` / `excluding_index` drop a live object (and, for a table, its
    /// indexes). An entry in `extra_tables` / `extra_indexes` **replaces** the live entry with
    /// the same id and is always included, which is how a schema change validates its own
    /// prospective image. Replacing rather than filtering also keeps this function from
    /// touching the live handle's schema lock, which its caller may already hold.
    fn catalog_page_with(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
    ) -> Result<PageBuf> {
        self.catalog_page_for(
            excluding_table,
            excluding_index,
            extra_tables,
            extra_indexes,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn catalog_page_for(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
        added_view: Option<&ViewCatalogEntry>,
        removed_view: Option<ViewId>,
        cdc_config_override: Option<&CdcConfig>,
    ) -> Result<PageBuf> {
        let (entries, index_entries, view_entries, next_view_id, cdc_config, event_time) = {
            let cat = self.catalog.read().unwrap();
            let mut v = Vec::with_capacity(cat.tables_by_id.len() + extra_tables.len());
            for handle in cat
                .tables_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id) != excluding_table
                        && !extra_tables.iter().any(|e| e.table_id == h.table_id)
                })
                .chain(extra_tables)
            {
                v.push(TableCatalogEntry {
                    schema: handle.schema_snapshot(),
                    root_page_id: handle.root_page(),
                    next_row_id: RowId(
                        handle
                            .next_row_id
                            .load(std::sync::atomic::Ordering::Acquire),
                    ),
                    avg_varlen_budget: handle.avg_varlen_budget,
                });
            }
            v.sort_by_key(|e| e.schema.table_id.0);

            let mut idx = Vec::with_capacity(cat.indexes_by_id.len() + extra_indexes.len());
            for handle in cat
                .indexes_by_id
                .values()
                .filter(|h| {
                    Some(h.table_id()) != excluding_table
                        && Some(h.index_id()) != excluding_index
                        && !extra_indexes.iter().any(|e| e.index_id() == h.index_id())
                })
                .chain(extra_indexes)
            {
                idx.push(IndexCatalogEntry {
                    def: handle.def.clone(),
                    root_page_id: handle.root_page(),
                });
            }
            idx.sort_by_key(|e| e.def.index_id.0);
            let mut views: Vec<ViewCatalogEntry> = cat
                .views_catalog
                .iter()
                .filter(|v| Some(v.view_id) != removed_view)
                .chain(added_view)
                .cloned()
                .collect();
            views.sort_by_key(|e| e.view_id.0);
            let mut cdc_cfg = cdc_config_override
                .cloned()
                .unwrap_or_else(|| cat.cdc_config.clone());
            if let Some(tid) = excluding_table {
                cdc_cfg.remove_table(tid);
            }
            if let Some(vid) = removed_view {
                cdc_cfg.remove_view(vid);
            }
            // A queued DROP still enforces the floor until the log sync
            // completes, but no subsequent image can revive the entry.
            let mut floors = cat.event_time.clone();
            floors.retain(|id, _| views.iter().any(|v| v.view_id == *id));
            (v, idx, views, cat.next_view_id, cdc_cfg, floors)
        };

        let cat_data = CatalogData {
            tables: entries,
            indexes: index_entries,
            views: view_entries,
            next_view_id,
            cdc_config,
            event_time,
            lsn: Lsn::ZERO,
        };
        let mut buf = PageBuf::new(self.config.page_size);
        buf.with_mut(|b| cat_data.write_to(b))?;
        Ok(buf)
    }

    /// Serialize the catalog as it will be once `added` is in it and `removed` is not.
    pub(super) fn catalog_page_with_views(
        &self,
        added: Option<&ViewCatalogEntry>,
        removed: Option<ViewId>,
    ) -> Result<PageBuf> {
        self.catalog_page_for(None, None, &[], &[], added, removed, None)
    }

    /// Serialize the catalog with a prospective `CdcConfig` (for `set_cdc_config` preflight/WAL).
    pub(super) fn catalog_page_with_cdc_config(&self, cdc_config: &CdcConfig) -> Result<PageBuf> {
        self.catalog_page_for(None, None, &[], &[], None, None, Some(cdc_config))
    }

    fn persist_catalog_locked(&self) -> Result<Lsn> {
        self.persist_catalog_image_locked(self.catalog_page(None, None)?)
    }

    /// Durably publish an already-serialized catalog image.
    ///
    /// Callers that create a table or an index serialize their prospective catalog with
    /// `prospective_catalog_page` first, so the determinate capacity failure happens before
    /// publication. The catalog append is buffered without I/O, so it cannot return an error
    /// while leaving a record queued for a later flush. Once appended the change is in the log and
    /// recovery will install it, so a later `install_catalog_page` / `flush_up_to` error leaves
    /// the outcome uncertain: the publication must be kept and the error surfaced.
    fn persist_catalog_image_locked(&self, buf: PageBuf) -> Result<Lsn> {
        let lsn = self.log_catalog_image(&buf)?;
        self.install_logged_catalog_image(buf, lsn)?;
        Ok(lsn)
    }

    /// Serialize the prospective catalog for a creation path, returning the staged pages to
    /// the free list if the image cannot even be built (a determinate failure that must leave
    /// the live catalog, query plans and constraints untouched).
    fn staged_catalog_image(
        &self,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
        staged_pages: &[PageId],
    ) -> Result<PageBuf> {
        self.prospective_catalog_page(extra_tables, extra_indexes)
            .map_err(|err| self.abandon_staged_pages(staged_pages, err))
    }

    /// Return the pages of an abandoned creation to the free list, preserving the original
    /// error: that is the failure worth reporting, and recovery reclaims anything left behind.
    fn abandon_staged_pages(&self, staged_pages: &[PageId], err: Error) -> Error {
        let _ = self.bp.free_pages(staged_pages, self.wal.current_lsn());
        err
    }

    /// Return every page of an abandoned index build to the free list.
    fn abandon_index_build(&self, index: &IndexHandle) {
        if let Ok(pages) = collect_index_pages(&self.bp, index) {
            let _ = self.bp.free_pages(&pages, self.wal.current_lsn());
        }
    }
}

impl Database {
    /// Install a logged catalog image into the buffer pool and make its frame durable. Any
    /// error here is an *uncertain* outcome: the image is already in the log, so recovery may
    /// still install it and the caller must keep its publication.
    pub(super) fn install_logged_catalog_image(&self, buf: PageBuf, lsn: Lsn) -> Result<()> {
        self.install_catalog_page(buf, lsn)?;
        self.wal.flush_up_to(lsn)
    }

    fn install_catalog_page(&self, mut buf: PageBuf, lsn: Lsn) -> Result<()> {
        buf.with_mut(|b| {
            PageHeader::write_lsn(b, lsn);
            stamp_page_checksum(b);
        });
        self.bp.replace_page(PageId::CATALOG, buf, lsn)
    }
}

pub(crate) fn backfill_index(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    snap: &Snapshot,
    table_handle: &TableHandle,
    index_handle: &IndexHandle,
) -> Result<()> {
    let schema = table_handle.schema_snapshot();
    let column_indices = &index_handle.def.column_indices;
    let leaves = collect_leaves_in_range(bp, table_handle, RowId(0)..RowId(u64::MAX))?;
    let ovf_reader = bp.overflow_store();
    let page_size = bp.page_size();

    for leaf_pid in leaves {
        let guard = bp.fetch_read(leaf_pid)?;
        let leaf = PaxLeafRef::new(&guard)?;
        let vis = txn_mgr.build_visibility(&leaf, snap);
        let rids = leaf.row_ids();
        let mut batch_entries = Vec::with_capacity(vis.selection.len());
        for &slot in &vis.selection {
            let s = slot as usize;
            let rid = RowId(rids[s]);
            let vals = leaf.read_row(&schema, s, Some(column_indices), &ovf_reader)?;
            let has_null = vals.iter().any(|v| matches!(v, Value::Null));
            let entry = encode_index_entry(&vals, rid, page_size)?;
            batch_entries.push((entry, has_null));
        }
        drop(guard);

        for (entry, has_null) in batch_entries {
            if index_handle.def.unique && !has_null {
                let prefix = strip_row_id(&entry);
                let existing = index_lookup_prefix(bp, index_handle, prefix)?;
                if !existing.is_empty() {
                    return Err(Error::UniqueViolation {
                        index: index_handle.def.name.clone(),
                        table: schema.name.clone(),
                    });
                }
            }
            index_insert(bp, index_handle, &entry)?;
        }
    }
    Ok(())
}
