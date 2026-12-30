use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;

use super::*;
use crate::page::meta::ViewTrigger;
use crate::rights::Action;
use crate::types::UserId;

/// Who changes the schema of a table.
#[derive(Clone, Copy)]
pub(crate) enum DdlCaller<'a> {
    /// The host. The copies of subscriptions are out of reach.
    Local,
    /// A user of this database, which can only create tables this way. Who may change or drop one
    /// is checked before.
    User(UserId),
    /// The applier of a subscription, which owns the tables it creates.
    Applier {
        id: SubscriptionId,
        /// Changes the stored subscription in the same catalog image as the DDL. Gets the ID of
        /// the table.
        update: &'a dyn Fn(&mut SubscriptionEntry, TableId),
    },
}

impl DdlCaller<'_> {
    fn applier(self) -> Option<SubscriptionId> {
        match self {
            Self::Local | Self::User(_) => None,
            Self::Applier { id, .. } => Some(id),
        }
    }

    /// Who the tables that it creates belong to.
    fn creator(self) -> Option<UserId> {
        match self {
            Self::User(id) => Some(id),
            Self::Local | Self::Applier { .. } => None,
        }
    }
}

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
            TableId(take_permanent_id(&mut cat.next_table_id, "table")?)
        };

        let schema = TableSchema {
            table_id,
            name: name.clone(),
            version: 1,
            columns,
        };
        self.create_table_locked(schema)?;
        Ok(table_id)
    }

    /// Create a table of the engine itself unless it exists. No name leads to it.
    pub(crate) fn create_system_table(&self, schema: TableSchema) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.system_table_exists(schema.table_id) {
            return Ok(());
        }
        self.create_table_locked(schema)
    }

    pub(crate) fn system_table_exists(&self, table_id: TableId) -> bool {
        let catalog = self.catalog.read().unwrap();
        catalog.tables_by_id.contains_key(&table_id)
    }

    /// Create a table without indexes. The caller holds the DDL locks and checked the name.
    fn create_table_locked(&self, schema: TableSchema) -> Result<()> {
        let table_id = schema.table_id;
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
                None,
                None,
            ))],
            &[],
            None,
        )?;

        // The engine needs its own tables also if the database is full.
        let _reserve = table_id.is_system().then(may_use_reserve);
        let _room = self.admit_ddl(1, 0)?;
        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
            None,
            None,
        ));
        handle.set_vacuumed(self.txn_mgr.begin_vacuum());

        // Determinate stage: log the prospective catalog before any live map can observe the
        // table. Serialization failures reclaim the staged root before anything is queued.
        let staged = [root_page_id];
        let image = self.staged_catalog_image(&[Arc::clone(&handle)], &[], None, &staged)?;
        let record = !table_id.is_system() && self.cdc.recording_policy().is_all_tables();
        let ddl = record.then(|| CdcDdlEvent::CreateTable {
            table_id,
            schema: schema.clone(),
            primary_key: Vec::new(),
        });
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&image, ddl)?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            if !table_id.is_system() {
                cat.table_ids_by_name.insert(schema.name.clone(), table_id);
            }
        }
        if !table_id.is_system() {
            self.cdc.register_table_schema(&schema);
        }

        if let Err(err) = self.install_logged_catalog_image(image, lsn) {
            return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
        }
        self.append_ddl_cdc_frame(pending_ddl)
    }

    /// Tables and views share one namespace. Call with `catalog_persist_lock` held, which keeps
    /// a view of that name from being registered meanwhile.
    fn check_no_view_named(&self, name: &str) -> Result<()> {
        self.check_no_ordinary_view(name)?;
        if self.views.get_view(name).is_some() || self.is_blocked_view_name(name) {
            return Err(Error::SqlPlan(format!(
                "cannot create table '{name}': a materialized view with that name already exists"
            )));
        }
        Ok(())
    }

    /// Fail if a table or view has this name.
    pub(crate) fn check_name_free(&self, name: &str) -> Result<()> {
        if self.table_exists(name) {
            return Err(Error::TableAlreadyExists(name.into()));
        }
        self.check_no_view_named(name)
    }

    pub(super) fn check_no_views_read(
        &self,
        table_id: TableId,
        action: &str,
        table: &str,
    ) -> Result<()> {
        if let Some(view) = self
            .catalog
            .read()
            .unwrap()
            .ordinary_views
            .iter()
            .find(|view| view.table_bindings.iter().any(|b| b.table_id == table_id))
        {
            return Err(Error::SqlExec(format!(
                "cannot {action} table '{table}' because view '{}' depends on it",
                view.name
            )));
        }
        for view in &self.catalog.read().unwrap().ordinary_views {
            let writes = |t: &&ViewTrigger| t.actions.iter().any(|a| a.table_id == table_id);
            if let Some(trigger) = view.triggers.iter().find(writes) {
                return Err(Error::SqlExec(format!(
                    "cannot {action} table '{table}' because trigger '{}' on view '{}' writes to it",
                    trigger.name, view.name
                )));
            }
        }
        let mut views: Vec<String> = self
            .views
            .views_in_order()
            .iter()
            .filter(|v| v.source_table_ids().contains(&table_id))
            .map(|v| v.name().to_string())
            .collect();
        {
            let cat = self.catalog.read().unwrap();
            for entry in &cat.views_catalog {
                if (entry.source_table_ids.contains(&table_id)
                    || entry.table_bindings.iter().any(|b| b.table_id == table_id))
                    && !views.iter().any(|name| name == &entry.name)
                {
                    views.push(entry.name.clone());
                }
            }
        }
        if views.is_empty() {
            return Ok(());
        }
        views.sort_unstable();
        Err(Error::SqlExec(format!(
            "cannot {action} table '{table}' because materialized views depend on it: {}",
            views.join(", ")
        )))
    }

    /// Create a new table along with initial secondary / primary-key / unique indexes atomically.
    /// Each index spec is `(name, column_indices, unique, is_primary)`.
    pub fn create_table_with_indexes(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
        index_specs: Vec<(String, Vec<usize>, bool, bool)>,
    ) -> Result<(TableId, Vec<IndexId>)> {
        self.create_table_as(name.into(), columns, index_specs, DdlCaller::Local)
    }

    pub(crate) fn create_table_as(
        &self,
        name: String,
        columns: Vec<ColumnDef>,
        index_specs: Vec<(String, Vec<usize>, bool, bool)>,
        caller: DdlCaller<'_>,
    ) -> Result<(TableId, Vec<IndexId>)> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let creator = caller.creator();
        if creator.is_some_and(|user| !self.rights().current().creates(user, Action::CreateTable)) {
            return Err(Error::RightsChanged("the statement".into()));
        }

        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
            let mut seen_names = HashSet::new();
            for (idx_name, _, _, _) in &index_specs {
                cat.check_index_name(idx_name)?;
                if !seen_names.insert(idx_name) {
                    return Err(Error::IndexAlreadyExists(idx_name.clone()));
                }
            }
        }
        self.check_no_view_named(&name)?;

        // Reserve the table and index identities before any page of the build is allocated or
        // logged, and keep the reservations even if creation fails (see `IndexBuild::register`).
        let (table_id, index_ids) = {
            let mut cat = self.catalog.write().unwrap();
            // Allocate from copies so that a failure reserves nothing.
            let (mut next_tid, mut next_iid) = (cat.next_table_id, cat.next_index_id);
            let iids = index_specs
                .iter()
                .map(|_| take_permanent_id(&mut next_iid, "index").map(IndexId))
                .collect::<Result<Vec<_>>>()?;
            let tid = TableId(take_permanent_id(&mut next_tid, "table")?);
            cat.next_table_id = next_tid;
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

        let owner = caller.applier();
        let subscriptions = self.subscriptions_after(caller, table_id)?;

        // Reject a catalog that cannot hold the table and all of its indexes before allocating
        // anything, so a failed atomic creation stages no pages at all.
        self.prospective_catalog_page(
            &[Arc::new(TableHandle::new(
                schema.clone(),
                PageId::NONE,
                RowId(1),
                self.config.avg_varlen_budget,
                owner,
                creator,
            ))],
            &index_defs
                .iter()
                .map(|def| Arc::new(IndexHandle::new(def.clone(), PageId::NONE)))
                .collect::<Vec<_>>(),
            subscriptions.as_deref(),
        )?;

        let _room = self.admit_ddl(1 + index_defs.len(), 0)?;
        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema.clone(),
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
            owner,
            creator,
        ));
        handle.set_vacuumed(self.txn_mgr.begin_vacuum());
        let mut entries = subscriptions.iter().flatten();
        if entries.any(|s| Some(s.id) == owner && s.is_loading()) {
            handle.set_complete_from(u64::MAX);
        }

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
        let image = self.staged_catalog_image(
            std::slice::from_ref(&handle),
            &index_handles,
            subscriptions.as_deref(),
            &staged,
        )?;
        let ddl = self
            .cdc
            .recording_policy()
            .is_all_tables()
            .then(|| CdcDdlEvent::CreateTable {
                table_id,
                schema: schema.clone(),
                primary_key: index_handles
                    .iter()
                    .find(|index| index.def.is_primary)
                    .map_or_else(Vec::new, |index| index.def.column_indices.clone()),
            });
        let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&image, ddl)?;

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
            if let Some(subscriptions) = subscriptions {
                cat.subscriptions = subscriptions;
            }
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

    /// Fails if a transaction is active, which `statement` cannot run next to.
    pub(super) fn check_no_transactions(&self, statement: impl FnOnce() -> String) -> Result<()> {
        // First, because a commit whose sync has failed stays active until the database is opened
        // again. Waiting for it would not help.
        self.wal.syncs().check()?;
        match self.txn_mgr.has_active_txns() {
            true => Err(Error::TransactionsActive(statement())),
            false => Ok(()),
        }
    }

    /// Reclaim physical pages for every deferred drop whose pre-drop read snapshots have all
    /// finished.
    pub(super) fn reclaim_pending_drops(&self) -> Result<()> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        self.reclaim_ready_pending_drops_locked()
    }

    /// Reclaim all ready deferred drops. Caller holds `checkpoint_gate.write()`,
    /// `catalog_persist_lock`, and reserve permission.
    pub(super) fn reclaim_ready_pending_drops_locked(&self) -> Result<()> {
        if self.txn_mgr.has_retained_history() {
            return Ok(());
        }
        let horizon = self.txn_mgr.oldest_active_txn_id();
        loop {
            let candidate = {
                let cat = self.catalog.read().unwrap();
                if let Some(table_id) = cat.incomplete_drop {
                    return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
                }
                cat.pending_drops
                    .iter()
                    .find(|p| p.until_txn_id <= horizon)
                    .map(|p| p.entry.clone())
            };
            let Some(entry) = candidate else {
                return Ok(());
            };
            let (table_id, pages) = match &entry.kind {
                PendingDropKind::Index { table_id, index_id } => (
                    *table_id,
                    crate::index::index_pages(
                        &self.bp,
                        *table_id,
                        *index_id,
                        entry.root_page_id,
                        true,
                    )?,
                ),
                PendingDropKind::Table {
                    table_id,
                    varlen_columns,
                    indexes,
                } => {
                    let mut pages = collect_table_pages_from_root(
                        &self.bp,
                        *table_id,
                        entry.root_page_id,
                        varlen_columns,
                    )?;
                    for &(index_id, idx_root) in indexes {
                        pages.extend(collect_index_pages_from_root(
                            &self.bp, *table_id, index_id, idx_root,
                        )?);
                    }
                    pages.sort_unstable();
                    pages.dedup();
                    (*table_id, pages)
                }
            };
            let catalog_page = self.view_dropper.writer.page(&CatalogChange {
                removed_pending_root: Some(entry.root_page_id),
                ..CatalogChange::default()
            })?;
            let _room = self.admit_ddl(0, page_list_bytes(&pages))?;
            let lsn = self.bp.free_pages_with_wal(&pages, || {
                self.wal.make_room()?;
                {
                    let mut cat = self.catalog.write().unwrap();
                    cat.incomplete_drop = Some(table_id);
                    cat.pending_drops
                        .retain(|p| p.entry.root_page_id != entry.root_page_id);
                }
                let record = match &entry.kind {
                    PendingDropKind::Index { table_id, index_id } => WalRecord::DropIndex {
                        table_id: *table_id,
                        index_id: *index_id,
                        pages: pages.clone(),
                        catalog_image: catalog_page.to_vec(),
                    },
                    PendingDropKind::Table { table_id, .. } => WalRecord::DropTable {
                        table_id: *table_id,
                        pages: pages.clone(),
                        catalog_image: catalog_page.to_vec(),
                    },
                };
                self.wal.append_buffered(TxnId::NONE, record)
            })?;
            self.install_catalog_page(catalog_page, lsn)?;
            self.catalog.write().unwrap().incomplete_drop = None;
        }
    }

    /// Drop a secondary index, persist the updated catalog, and reclaim all its B+ tree pages.
    ///
    /// Rejects dropping if an active write transaction has modified the index's table or if the
    /// index backs a PRIMARY KEY. When read snapshots (or writers on unrelated tables) are open,
    /// unlinks the index from the catalog immediately and defers physical page reclamation until
    /// all pre-drop readers finish (reclaimed on checkpoint, subsequent DDL, or reopen).
    pub fn drop_index(&self, name: &str) -> Result<()> {
        self.drop_index_if(name, None)
    }

    /// Drop the index only if it still is `expected`. Otherwise it is missing.
    pub(crate) fn drop_index_if(&self, name: &str, expected: Option<IndexId>) -> Result<()> {
        let _reserve = may_use_reserve();
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        self.wal.syncs().check()?;
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
        }

        let (index_id, handle) = {
            let cat = self.catalog.read().unwrap();
            let iid = *cat
                .index_ids_by_name
                .get(name)
                .filter(|id| expected.is_none_or(|expected| **id == expected))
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
        if self.txn_mgr.has_active_writer_on(table_id) {
            return Err(Error::TransactionsActive(format!("drop index '{name}'")));
        }
        // Opportunistically reclaim any prior deferred drops whose readers have ended.
        match self.reclaim_ready_pending_drops_locked() {
            Ok(()) | Err(Error::DatabaseFull { .. }) => {}
            Err(err) => return Err(err),
        }

        if !self.txn_mgr.has_active_txns() && !self.txn_mgr.has_retained_history() {
            let pages = collect_index_pages(&self.bp, &handle)?;
            let catalog_page = self.catalog_page(Some(index_id))?;
            let _room = self.admit_ddl(0, page_list_bytes(&pages))?;
            let lsn = self.bp.free_pages_with_wal(&pages, || {
                // Before the catalog changes, so that an error leaves everything as it is.
                self.wal.make_room()?;
                {
                    let mut cat = self.catalog.write().unwrap();
                    cat.incomplete_drop = Some(table_id);
                    cat.index_ids_by_name.remove(name);
                    cat.indexes_by_id.remove(&index_id);
                    cat.change_indexes(table_id).retain(|&id| id != index_id);
                }
                self.wal.append_buffered(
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
            return Ok(());
        }

        // Deferred path: read snapshots (or writers on other tables) are active, so unlink the
        // index from the catalog immediately and keep its pages intact until pre-drop readers end.
        handle.ensure_structure_ready()?;
        let until_txn_id = self.txn_mgr.watermarks().0;
        let pending_entry = PendingDropEntry {
            root_page_id: handle.root_page(),
            kind: PendingDropKind::Index { table_id, index_id },
        };
        let catalog_page = self.view_dropper.writer.page(&CatalogChange {
            excluding_index: Some(index_id),
            added_pending_drops: std::slice::from_ref(&pending_entry),
            ..CatalogChange::default()
        })?;
        let _room = self.admit_ddl(0, 0)?;
        let lsn = self.log_catalog_image(&catalog_page)?;
        {
            let mut cat = self.catalog.write().unwrap();
            cat.index_ids_by_name.remove(name);
            cat.indexes_by_id.remove(&index_id);
            cat.change_indexes(table_id).retain(|&id| id != index_id);
            cat.pending_drops.push(PendingDrop {
                until_txn_id,
                entry: pending_entry,
            });
        }
        self.install_logged_catalog_image(catalog_page, lsn)?;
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
        self.list_indexes_at(table_id, u64::MAX)
    }

    /// The indexes for a transaction that reads the state at `read_ts`. One that was built later is
    /// not `unique` for it: it finds the rows, but two of them may have the same key.
    pub(crate) fn list_indexes_at(&self, table_id: TableId, read_ts: u64) -> Result<Vec<IndexDef>> {
        Ok(self.indexes_and_epoch(table_id, read_ts)?.0)
    }

    /// Like [`Self::list_indexes_at`], with the [number](TableStatistics) of this list.
    pub(crate) fn indexes_and_epoch(
        &self,
        table_id: TableId,
        read_ts: u64,
    ) -> Result<(Vec<IndexDef>, u64)> {
        let cat = self.catalog.read().unwrap();
        if !cat.has_table(table_id) {
            return Err(Error::TableIdNotFound(table_id));
        }
        let epoch = cat.tables_by_id[&table_id].statistics.index_epoch();
        let mut out = Vec::new();
        if let Some(ids) = cat.table_indexes.get(&table_id) {
            for id in ids {
                if let Some(h) = cat.indexes_by_id.get(id) {
                    let mut def = h.def.clone();
                    def.unique &= h.unique_from() <= read_ts;
                    out.push(def);
                }
            }
        }
        Ok((out, epoch))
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
        self.add_column_as(table_id, col, DdlCaller::Local)
    }

    pub(crate) fn add_column_as(
        &self,
        table_id: TableId,
        col: ColumnDef,
        caller: DdlCaller<'_>,
    ) -> Result<u32> {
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
        self.check_ownership(&handle, caller.applier())?;
        self.check_no_index_build(table_id, || {
            format!("alter table '{}'", handle.schema.read().unwrap().name)
        })?;
        let subscriptions = self.subscriptions_after(caller, table_id)?;
        let _room = self.admit_ddl(0, 0)?;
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
                    handle.owner(),
                    handle.creator(),
                ))],
                &[],
                subscriptions.as_deref(),
            )?;
            *schema = candidate;
            (schema.version, schema.clone(), added_col)
        };
        if let Some(subscriptions) = subscriptions {
            self.catalog.write().unwrap().subscriptions = subscriptions;
        }
        self.cdc.register_table_schema(&updated_schema);
        let image = self.catalog_page(None)?;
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
        handle.statistics.remove_sample();
        self.append_ddl_cdc_frame(pending_ddl)?;
        Ok(new_version)
    }

    /// Log the prospective catalog before switching names. The tree and all indexes
    /// retain their identities. Stored view SQL still binds tables by name.
    pub fn rename_table(&self, table_id: TableId, new_name: String) -> Result<()> {
        self.rename_table_as(table_id, new_name, DdlCaller::Local)
    }

    pub(crate) fn rename_table_as(
        &self,
        table_id: TableId,
        new_name: String,
        caller: DdlCaller<'_>,
    ) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _ddl = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        self.txn_mgr.ensure_commit_slots_drained()?;
        self.check_name_free(&new_name)?;
        let handle = self.get_table_handle(table_id)?;
        self.check_ownership(&handle, caller.applier())?;
        let subscriptions = self.subscriptions_after(caller, table_id)?;
        let mut candidate = handle.schema_snapshot();
        self.check_no_index_build(table_id, || format!("rename table '{}'", candidate.name))?;
        self.check_no_views_read(table_id, "rename", &candidate.name)?;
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
                handle.owner(),
                handle.creator(),
            ))],
            &[],
            subscriptions.as_deref(),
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
        let _room = self.admit_ddl(0, 0)?;
        let (lsn, pending) = self.log_catalog_image_with_ddl(&image, ddl)?;
        {
            let mut catalog = self.catalog.write().unwrap();
            *handle.schema.write().unwrap() = candidate.clone();
            catalog.table_ids_by_name.remove(&old_name);
            catalog.table_ids_by_name.insert(new_name, table_id);
            if let Some(subscriptions) = subscriptions {
                catalog.subscriptions = subscriptions;
            }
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
        self.drop_table_as(name, DdlCaller::Local, None)
    }

    /// Drop the table only if it still is `expected`, unless that is `None`. Otherwise it is
    /// missing. The mapping of a dropped copy also leaves its subscription, whatever the caller
    /// changes.
    pub(crate) fn drop_table_as(
        &self,
        name: &str,
        caller: DdlCaller<'_>,
        expected: Option<TableId>,
    ) -> Result<()> {
        let _reserve = may_use_reserve();
        // Exclude transaction admission, commits and abort cleanup, as well as
        // standalone scans and maintenance, through physical reclamation.
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if expected.is_some_and(|id| self.table_id(name).ok() != Some(id)) {
            return Err(Error::TableNotFound(name.into()));
        }
        // First, because waiting for the transactions would not help.
        if let Ok(handle) = self.table_id(name).and_then(|id| self.get_table_handle(id)) {
            self.check_ownership(&handle, caller.applier())?;
        }
        self.wal.syncs().check()?;
        // `reserve_ddl_commit_ts_locked` below is only reached *inside*
        // `free_pages_with_wal`'s closure, after the in-memory catalog entry has already been
        // removed and `incomplete_drop` set -- an early return from there would leave the table
        // inaccessible until a reopen. Its drained-slot precondition (F-021) is therefore
        // verified here, before anything is mutated; `commit_ddl_gate.write()` is held for the
        // whole function, so no commit slot can appear in between.
        self.txn_mgr.ensure_commit_slots_drained()?;
        if let Some(table_id) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(table_id)));
        }
        let table_id = self.table_id(name)?;
        let handle = self.get_table_handle(table_id)?;
        if self.txn_mgr.has_active_writer_on(table_id) {
            return Err(Error::TransactionsActive(format!("drop table '{name}'")));
        }
        self.check_no_index_build(table_id, || format!("drop table '{name}'"))?;
        self.check_no_views_read(table_id, "drop", name)?;
        // Opportunistically reclaim any prior deferred drops whose readers have ended.
        match self.reclaim_ready_pending_drops_locked() {
            Ok(()) | Err(Error::DatabaseFull { .. }) => {}
            Err(err) => return Err(err),
        }
        let mut subscriptions = self.subscriptions_after(caller, table_id)?;
        let index_handles = self.table_index_handles(table_id);
        let emit_ddl = self.cdc.recording_policy().includes(table_id);

        let updated_cdc_cfg =
            if !self.txn_mgr.has_active_txns() && !self.txn_mgr.has_retained_history() {
                let mut pages = collect_table_pages(&self.bp, &handle)?;
                for ih in &index_handles {
                    pages.extend(collect_index_pages(&self.bp, ih)?);
                }
                pages.sort_unstable();
                pages.dedup();
                let catalog_page = self.view_dropper.writer.page(&CatalogChange {
                    excluding_table: Some(table_id),
                    subscriptions: subscriptions.as_deref(),
                    ..CatalogChange::default()
                })?;
                let _room = self.admit_ddl(0, page_list_bytes(&pages))?;
                let mut pending_ddl: Option<PendingDdlFrame<'_>> = None;
                let mut updated_cdc_cfg: Option<CdcConfig> = None;
                let lsn = self.bp.free_pages_with_wal(&pages, || {
                    // Before the catalog changes, so that an error leaves everything as it is.
                    self.wal.make_room()?;
                    {
                        let mut cat = self.catalog.write().unwrap();
                        // A failed fsync can leave an intact DROP in the WAL.
                        // Keep the table inaccessible and preserve the log until reopen
                        // if publication or reclamation does not complete.
                        cat.incomplete_drop = Some(table_id);
                        cat.table_ids_by_name.remove(name);
                        cat.tables_by_id.remove(&table_id);
                        if let Some(subscriptions) = subscriptions.take() {
                            cat.subscriptions = subscriptions;
                        }
                        cat.subscriptions
                            .iter_mut()
                            .for_each(|s| s.remove_table(table_id));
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
                        self.wal.append_batch_buffered(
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
                        self.wal.append_buffered(TxnId::NONE, drop_rec)
                    }
                })?;
                if let Err(err) = self.install_catalog_page(catalog_page, lsn) {
                    return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
                }
                self.catalog.write().unwrap().incomplete_drop = None;
                self.append_ddl_cdc_frame(pending_ddl)?;
                updated_cdc_cfg
            } else {
                // Deferred path: read snapshots (or writers on unrelated tables) are active, so
                // unlink the table and its indexes from the catalog immediately and defer physical
                // page reclamation until all pre-drop readers finish.
                handle.ensure_structure_ready()?;
                for ih in &index_handles {
                    ih.ensure_structure_ready()?;
                }
                let until_txn_id = self.txn_mgr.watermarks().0;
                let schema = handle.schema_snapshot();
                let varlen_columns: Vec<u16> = schema
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.data_type.is_varlen())
                    .map(|(i, _)| i as u16)
                    .collect();
                let indexes: Vec<(IndexId, PageId)> = index_handles
                    .iter()
                    .map(|ih| (ih.index_id(), ih.root_page()))
                    .collect();
                let pending_entry = PendingDropEntry {
                    root_page_id: handle.root_page(),
                    kind: PendingDropKind::Table {
                        table_id,
                        varlen_columns,
                        indexes,
                    },
                };
                let catalog_page = self.view_dropper.writer.page(&CatalogChange {
                    excluding_table: Some(table_id),
                    subscriptions: subscriptions.as_deref(),
                    added_pending_drops: std::slice::from_ref(&pending_entry),
                    ..CatalogChange::default()
                })?;
                let _room = self.admit_ddl(0, 0)?;
                let ddl = emit_ddl.then_some(CdcDdlEvent::DropTable { table_id });
                let (lsn, pending_ddl) = self.log_catalog_image_with_ddl(&catalog_page, ddl)?;
                let mut updated_cdc_cfg = None;
                {
                    let mut cat = self.catalog.write().unwrap();
                    cat.table_ids_by_name.remove(name);
                    cat.tables_by_id.remove(&table_id);
                    if let Some(subscriptions) = subscriptions.take() {
                        cat.subscriptions = subscriptions;
                    }
                    cat.subscriptions
                        .iter_mut()
                        .for_each(|s| s.remove_table(table_id));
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
                    cat.pending_drops.push(PendingDrop {
                        until_txn_id,
                        entry: pending_entry,
                    });
                }
                if let Err(err) = self.install_logged_catalog_image(catalog_page, lsn) {
                    return Err(self.degrade_cdc_for_failed_ddl_install(pending_ddl.as_ref(), err));
                }
                self.append_ddl_cdc_frame(pending_ddl)?;
                updated_cdc_cfg
            };
        let needs_gc = if let Some(new_cfg) = updated_cdc_cfg {
            let _ = self
                .cdc
                .apply_config_and_reconcile(new_cfg, self.committed_ts());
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
        self.remove_rights_to_dropped();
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
        let found = names
            .iter()
            .map(|name| Ok((name.clone(), self.table_id(name)?)));
        self.truncate_found(found.collect::<Result<_>>()?)
    }

    /// Truncate permanent tables that were already looked up by their names.
    pub(crate) fn truncate_found(&self, mut targets: Vec<(String, TableId)>) -> Result<()> {
        // Validate and deduplicate all table targets before mutating any table.
        let mut seen = HashSet::with_capacity(targets.len());
        targets.retain(|(_, tid)| seen.insert(*tid));
        for (_, tid) in &targets {
            self.check_local_write(*tid)?;
        }
        if let Some(err) = self.blocked_view_for_tables(targets.iter().map(|(_, tid)| *tid)) {
            return Err(err);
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
                        stop::check()?;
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
        // Leaves can split, or be freed, while this reads.
        let mut cursor = PaxRangeCursor::new(
            &self.bp,
            &self.txn_mgr,
            &handle,
            RowId(0)..RowId(u64::MAX),
            Some(&[]),
            true,
            snap,
            PaxScanConfig::default(),
        );
        let mut row_ids = Vec::new();
        while let Some(batch) = cursor.next_batch()? {
            stop::check()?;
            let ids = batch.column(0).as_primitive::<UInt64Type>();
            row_ids.extend(ids.values().iter().map(|&id| RowId(id)));
        }
        Ok(row_ids)
    }

    /// Attempt unwatched atomic page-reclamation truncate.
    ///
    /// Returns `Ok(true)` if truncated via page swap/reclaim, or `Ok(false)` if the table became
    /// watched by CDC or a materialized view before the DDL locks were acquired, or if one of its
    /// indexes is being built.
    pub(super) fn truncate_unwatched_table(&self, name: &str, table_id: TableId) -> Result<bool> {
        let _reserve = may_use_reserve();
        let (_checkpoint, _commit_order) = self.ddl_after_seeds();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if let Some(err) = self.blocked_view_for_tables([table_id]) {
            return Err(err);
        }
        if self.cdc.recording_policy().includes(table_id)
            || self.views.has_views_for_table(table_id)
            || self.check_no_index_build(table_id, String::new).is_err()
        {
            return Ok(false);
        }
        self.check_no_transactions(|| format!("truncate table '{name}'"))?;
        self.txn_mgr.ensure_commit_slots_drained()?;
        if let Some(tid) = self.catalog.read().unwrap().incomplete_drop {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(tid)));
        }
        let handle = self.get_table_handle(table_id)?;
        self.check_ownership(&handle, None)?;
        let schema = handle.schema_snapshot();
        let index_handles = self.table_index_handles(table_id);

        let mut old_pages = collect_table_pages(&self.bp, &handle)?;
        for ih in &index_handles {
            old_pages.extend(collect_index_pages(&self.bp, ih)?);
        }
        old_pages.sort_unstable();
        old_pages.dedup();

        // Stage fresh empty roots for the table and all its secondary/PK/unique indexes.
        let _room = self.admit_ddl(1 + index_handles.len(), page_list_bytes(&old_pages))?;
        let new_root = init_empty_table_root(&self.bp, &schema, handle.avg_varlen_budget)?;
        let new_table_handle = TableHandle::new(
            schema,
            new_root,
            RowId(1),
            handle.avg_varlen_budget,
            None,
            handle.creator(),
        );
        let new_table_handle = Arc::new(new_table_handle.with_statistics_of(&handle));
        new_table_handle.set_vacuumed(self.txn_mgr.begin_vacuum());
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
            None,
            &staged,
        )?;
        let lsn = self.bp.free_pages_with_wal(&old_pages, || {
            // Before the catalog changes, so that an error leaves everything as it is.
            self.wal.make_room()?;
            {
                let mut cat = self.catalog.write().unwrap();
                cat.incomplete_drop = Some(table_id);
                cat.tables_by_id
                    .insert(table_id, Arc::clone(&new_table_handle));
                for ih in &new_index_handles {
                    cat.indexes_by_id.insert(ih.index_id(), Arc::clone(ih));
                }
            }
            self.wal.append_buffered(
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
        handle.statistics.tree_replaced(handle.written_rows());
        self.statistics.wake_for(&handle);
        Ok(true)
    }
}

impl Database {
    /// The handle of a table that users can refer to. A system table is reported as missing, which
    /// keeps it out of reach of every public method that takes an ID.
    pub(crate) fn get_table_handle(&self, table_id: TableId) -> Result<Arc<TableHandle>> {
        if table_id.is_system() {
            return Err(Error::TableIdNotFound(table_id));
        }
        self.any_table_handle(table_id)
    }

    /// Like [`Self::get_table_handle`], but also finds system tables.
    pub(super) fn any_table_handle(&self, table_id: TableId) -> Result<Arc<TableHandle>> {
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

    /// Like [`Self::get_index_handle`], but also finds an index that is being built. Only for
    /// writers and unique checks: it may lack entries.
    pub(super) fn maintained_index(&self, index_id: IndexId) -> Result<Arc<IndexHandle>> {
        let cat = self.catalog.read().unwrap();
        (cat.indexes_by_id.get(&index_id))
            .or_else(|| cat.building.get(&index_id))
            .cloned()
            .ok_or(Error::IndexIdNotFound(index_id))
    }

    /// The indexes that a writer has to maintain, also those that are being built.
    pub(super) fn table_index_handles(&self, table_id: TableId) -> Vec<Arc<IndexHandle>> {
        let cat = self.catalog.read().unwrap();
        let ids = cat.table_indexes.get(&table_id).into_iter().flatten();
        let building = cat.building.values();
        ids.filter_map(|id| cat.indexes_by_id.get(id))
            .chain(building.filter(|index| index.table_id() == table_id))
            .cloned()
            .collect()
    }

    /// Set aside room for a DDL statement that adds `pages` pages and writes `log` bytes to the log
    /// besides them, the catalog and the event for the CDC log.
    fn admit_ddl(&self, pages: usize, log: u64) -> Result<Option<Room>> {
        let page = self.config.page_size as u64 + RECORD_BYTES;
        self.disk.admit(Need {
            log: (pages as u64 + 3) * page + log,
            pages: pages as u64,
            files: match self.cdc.should_record() {
                true => page,
                false => 0,
            },
        })
    }

    pub(super) fn persist_catalog(&self) -> Result<()> {
        let _guard = self.catalog_persist_lock.lock().unwrap();
        self.persist_catalog_locked()?;
        Ok(())
    }

    fn catalog_page(&self, excluding_index: Option<IndexId>) -> Result<PageBuf> {
        self.view_dropper.writer.page(&CatalogChange {
            excluding_index,
            ..CatalogChange::default()
        })
    }

    /// Serialize the catalog page that *would* result from adding `extra_tables` and
    /// `extra_indexes` to the live catalog, without publishing any of them. `subscriptions`
    /// replaces all subscriptions if given.
    ///
    /// An entry with the ID of a live one **replaces** it, which is how a schema change validates
    /// its own image. Its live handle is not read, so the caller may hold that handle's schema
    /// lock.
    ///
    /// A determinate capacity failure (`PageFull`) is reported here, before any live map,
    /// query plan or constraint can observe the new object. See `persist_catalog_image_locked`
    /// for the publication half of the protocol.
    pub(super) fn prospective_catalog_page(
        &self,
        extra_tables: &[Arc<TableHandle>],
        extra_indexes: &[Arc<IndexHandle>],
        subscriptions: Option<&[SubscriptionEntry]>,
    ) -> Result<PageBuf> {
        self.view_dropper.writer.page(&CatalogChange {
            extra_tables,
            extra_indexes,
            subscriptions,
            ..CatalogChange::default()
        })
    }

    /// Serialize the catalog as it is.
    pub(super) fn current_catalog_page(&self) -> Result<PageBuf> {
        self.view_dropper.writer.page(&CatalogChange::default())
    }

    /// Serialize the catalog with a prospective `CdcConfig` (for `set_cdc_config` preflight/WAL).
    pub(super) fn catalog_page_with_cdc_config(&self, cdc_config: &CdcConfig) -> Result<PageBuf> {
        self.view_dropper.writer.page(&CatalogChange {
            cdc_config: Some(cdc_config),
            ..CatalogChange::default()
        })
    }

    fn persist_catalog_locked(&self) -> Result<Lsn> {
        self.persist_catalog_image_locked(self.catalog_page(None)?)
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
        // A row write or a checkpoint has admitted it with the rest that it logs.
        let lsn = self.view_dropper.writer.log_admitted(&buf)?;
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
        subscriptions: Option<&[SubscriptionEntry]>,
        staged_pages: &[PageId],
    ) -> Result<PageBuf> {
        self.prospective_catalog_page(extra_tables, extra_indexes, subscriptions)
            .map_err(|err| self.abandon_staged_pages(staged_pages, err))
    }

    /// Return the pages of an abandoned creation to the free list, preserving the original
    /// error: that is the failure worth reporting, and recovery reclaims anything left behind.
    fn abandon_staged_pages(&self, staged_pages: &[PageId], err: Error) -> Error {
        let _shield = stop::shield();
        let _ = self.bp.free_pages(staged_pages, self.wal.current_lsn());
        err
    }
}

impl Database {
    /// See [`CatalogWriter::install_logged`].
    pub(super) fn install_logged_catalog_image(&self, buf: PageBuf, lsn: Lsn) -> Result<()> {
        self.view_dropper.writer.install_logged(buf, lsn)
    }

    fn install_catalog_page(&self, buf: PageBuf, lsn: Lsn) -> Result<()> {
        self.view_dropper.writer.install_page(buf, lsn)
    }
}

/// Hand out the permanent table or index ID in `next` and advance it.
///
/// Every permanent ID allocation goes through here. The high bit is reserved for session
/// temporary objects: `TableId::is_temp` routes such IDs to the session store. The IDs directly
/// below it belong to system tables, and a permanent ID must stay below those.
pub(super) fn take_permanent_id(next: &mut u32, kind: &str) -> Result<u32> {
    let id = *next;
    if id >= TableId::FUNCTIONS.0 {
        return Err(Error::InvalidSchema(format!(
            "{kind} IDs have been exhausted"
        )));
    }
    *next = id + 1;
    Ok(id)
}
