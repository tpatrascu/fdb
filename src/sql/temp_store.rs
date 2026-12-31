//! Session-local, WAL-free PAX trees. The session is the sole DDL writer. Parallel
//! query workers borrow the same handles and local snapshot through TxnOps.
use sqlparser::ast::OnCommit;
use std::collections::{BTreeMap, HashMap};
use std::ops::{Deref, Range};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicU32, AtomicUsize, Ordering},
};
use std::time::Instant;

use super::binder::{AllowedKinds, BoundTableIndexSpec};
use super::prepared::{TableNow, TableRead};
use super::stats::PlanAnswers;
use crate::btree::{self, TableHandle, TableMorselPlan, collect_leaves_in_range};
use crate::db::{Database, TablePages, TableStatistics};
use crate::error::{Error, Result};
use crate::exec::stop;
use crate::index::key::{encode_index_entry, strip_row_id};
use crate::index::{self, IndexHandle, index_insert, index_lookup_prefix};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::pax_leaf::PaxLeafRef;
use crate::rights::Caller;
use crate::storage::{buffer_pool::BufferPool, disk::DiskManager};
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, Lsn, PageId, RowId, TEMP_ID_BIT, TableId, TableSchema,
    TxnId, Value,
};

/// Temporary table and index IDs of one session.
///
/// Temp IDs never leave their session: stamps that name them are bound to the session that
/// prepared the statement. The counter belongs to the `SqlSession`, not to its store, so an
/// ID is never reused within the session, even after the last temp table released the store.
/// Exhausting it affects only that session.
#[derive(Debug)]
pub(crate) struct TempIds(AtomicU32);

impl Default for TempIds {
    fn default() -> Self {
        Self(AtomicU32::new(TEMP_ID_BIT))
    }
}

impl TempIds {
    fn next(&self) -> Result<u32> {
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Error::InvalidSchema("temporary IDs exhausted".into()))
    }

    #[cfg(test)]
    pub(crate) fn starting_at(id: u32) -> Self {
        Self(AtomicU32::new(id))
    }
}

struct TempTable {
    handle: Arc<TableHandle>,
    indexes: Vec<Arc<IndexHandle>>,
    action: OnCommit,
}

/// A tree or index that has left the catalog and whose pages still need freeing.
enum Retired {
    Table(TempTable),
    Index(Arc<IndexHandle>),
}

impl Retired {
    fn pages(&self, bp: &BufferPool) -> Result<Vec<PageId>> {
        match self {
            Retired::Table(t) => {
                let mut pages = btree::collect_table_pages(bp, &t.handle)?;
                for idx in &t.indexes {
                    pages.extend(index::collect_index_pages(bp, idx)?);
                }
                Ok(pages)
            }
            Retired::Index(idx) => index::collect_index_pages(bp, idx),
        }
    }
}

#[derive(Default)]
struct TempCatalog {
    tables: BTreeMap<TableId, TempTable>,
    names: HashMap<String, TableId>,
}

impl TempCatalog {
    /// The indexes of a table, to add or remove some. Every plan for the table is then out of date.
    fn change_indexes(&mut self, id: TableId) -> Option<&mut Vec<Arc<IndexHandle>>> {
        let table = self.tables.get_mut(&id)?;
        table.handle.statistics.indexes_change();
        Some(&mut table.indexes)
    }

    fn replace(&mut self, id: TableId, new: Option<TempTable>) -> Option<TempTable> {
        let old = self.tables.remove(&id);
        if let Some(t) = &old {
            self.names.remove(&t.handle.schema.read().unwrap().name);
        }
        if let (Some(old), Some(new)) = (&old, &new) {
            let ids = |t: &TempTable| t.indexes.iter().map(|i| i.index_id()).collect::<Vec<_>>();
            if ids(old) != ids(new) {
                new.handle.statistics.indexes_change();
            }
        }
        // `TRUNCATE`, or its rollback.
        let replaced = old.as_ref().zip(new.as_ref()).map(|(old, new)| {
            let statistics = Arc::clone(&new.handle.statistics);
            (statistics, old.handle.written_rows())
        });
        if let Some(t) = new {
            self.names
                .insert(t.handle.schema.read().unwrap().name.clone(), id);
            self.tables.insert(id, t);
        }
        if let Some((statistics, rows)) = replaced {
            statistics.tree_replaced(rows);
        }
        old
    }

    fn rename(&mut self, id: TableId, name: String, version: u32) {
        let mut schema = self.tables[&id].handle.schema.write().unwrap();
        self.names.remove(&schema.name);
        self.names.insert(name.clone(), id);
        schema.name = name;
        schema.version = version;
    }
}

pub(crate) struct SessionTempStore {
    pub bp: BufferPool,
    pub txn_mgr: TxnManager,
    catalog: RwLock<TempCatalog>,
    /// Retired trees whose pages could not be freed yet. Retried when a transaction ends.
    deferred: Mutex<Vec<Retired>>,
    ids: Arc<TempIds>,
    budget: u32,
    /// Memory of the rows in all samples of the database.
    pub sampled_rows: Arc<AtomicUsize>,
}

impl SessionTempStore {
    pub fn new(db: &Database, session_id: u64, ids: Arc<TempIds>) -> Result<Arc<Self>> {
        let size = db.config().page_size;
        // Leave space for the query itself under small limits. A split can hold
        // both neighbors and an internal page while installing a new root.
        let frames = (db.memory_manager().limit_bytes() / size / 8).clamp(4, 64);
        let mut reservation = db.memory_manager().reserve("session_temp_pages", None);
        reservation.try_grow(frames * size)?;
        let (spill, file) = db.spill_manager().create_temp_pax_file(session_id)?;
        let disk = DiskManager::ephemeral(spill, file, size);
        Ok(Arc::new(Self {
            bp: BufferPool::new_ephemeral(frames, Arc::new(disk), reservation),
            txn_mgr: TxnManager::new(TxnId(1), 1, HashMap::new()),
            catalog: RwLock::new(TempCatalog::default()),
            deferred: Mutex::new(Vec::new()),
            ids,
            budget: db.config().avg_varlen_budget,
            sampled_rows: db.sampled_rows(),
        }))
    }

    /// Free every retired tree, continuing past failures, and return the first error.
    ///
    /// A tree whose pages cannot be listed, or that a reader still pins, is untouched and is
    /// kept for [`Self::retry_deferred`]. Any later failure may have freed part of the tree, so
    /// its remaining pages stay allocated until the session file is closed.
    fn free_retired(&self, items: impl IntoIterator<Item = Retired>) -> Result<()> {
        let _shield = stop::shield();
        let mut first = Ok(());
        for item in items {
            let result = match item.pages(&self.bp) {
                Err(e) => Err((e, true)),
                // `free_pages` checks every pin before it frees anything.
                Ok(pages) => self.bp.free_pages(&pages, Lsn::ZERO).map_err(|e| {
                    let retry = matches!(e, Error::PagePinned(_));
                    (e, retry)
                }),
            };
            if let Err((e, retry)) = result {
                if retry {
                    self.deferred.lock().unwrap().push(item);
                }
                if first.is_ok() {
                    first = Err(e);
                }
            }
        }
        first
    }

    /// Try again to free trees that an earlier transaction could not free.
    pub(crate) fn retry_deferred(&self) {
        let items = std::mem::take(&mut *self.deferred.lock().unwrap());
        // Failures are put back in `deferred`; they were reported when they first happened.
        let _ = self.free_retired(items);
    }

    #[cfg(test)]
    pub(crate) fn deferred_len(&self) -> usize {
        self.deferred.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.catalog.read().unwrap().tables.is_empty()
    }
    pub fn names(&self) -> Vec<String> {
        self.catalog
            .read()
            .unwrap()
            .tables
            .values()
            .map(|t| t.handle.schema.read().unwrap().name.clone())
            .collect()
    }
    pub fn id(&self, name: &str) -> Option<TableId> {
        self.catalog.read().unwrap().names.get(name).copied()
    }
    pub fn table(&self, id: TableId) -> Result<Arc<TableHandle>> {
        self.catalog
            .read()
            .unwrap()
            .tables
            .get(&id)
            .map(|t| t.handle.clone())
            .ok_or(Error::TableIdNotFound(id))
    }
    pub fn indexes(&self, id: TableId) -> Result<Vec<Arc<IndexHandle>>> {
        self.catalog
            .read()
            .unwrap()
            .tables
            .get(&id)
            .map(|t| t.indexes.clone())
            .ok_or(Error::TableIdNotFound(id))
    }
    /// What became of the table since a plan was made. This may check its statistics.
    pub fn table_since(&self, read: &TableRead) -> TableNow {
        let Ok(handle) = self.table(read.table_id) else {
            return TableNow::IndexMissing;
        };
        let pages = TablePages::temporary(read.table_id, self);
        let edition = || handle.statistics.edition(&pages, Instant::now());
        read.compare(handle.statistics.index_epoch(), edition, |id| {
            self.index(id).is_ok()
        })
    }
    fn find_index(&self, predicate: impl Fn(&IndexDef) -> bool) -> Option<Arc<IndexHandle>> {
        self.catalog
            .read()
            .unwrap()
            .tables
            .values()
            .flat_map(|t| &t.indexes)
            .find(|i| predicate(&i.def))
            .cloned()
    }
    pub fn named_index(&self, name: &str) -> Option<Arc<IndexHandle>> {
        self.find_index(|d| d.name == name)
    }
    pub fn index(&self, id: IndexId) -> Result<Arc<IndexHandle>> {
        self.find_index(|d| d.index_id == id)
            .ok_or(Error::IndexIdNotFound(id))
    }

    fn empty(
        &self,
        schema: TableSchema,
        defs: Vec<IndexDef>,
        action: OnCommit,
        replaced: Option<&TableHandle>,
    ) -> Result<TempTable> {
        let id = schema.table_id;
        schema.validate()?;
        for def in &defs {
            def.validate(&schema)?;
        }
        let root = btree::init_empty_table_root(&self.bp, &schema, self.budget)?;
        let mut handle = TableHandle::new(schema, root, RowId(1), self.budget, None, None);
        if let Some(old) = replaced {
            handle = handle.with_statistics_of(old);
        }
        let mut table = TempTable {
            handle: Arc::new(handle),
            indexes: vec![],
            action,
        };
        for def in defs {
            match index::init_empty_index_root(&self.bp, id, def.index_id) {
                Ok(page) => table.indexes.push(Arc::new(IndexHandle::new(def, page))),
                Err(e) => {
                    let _ = self.free_retired([Retired::Table(table)]);
                    return Err(e);
                }
            }
        }
        Ok(table)
    }
}

// Hold old trees by handle, so TRUNCATE and DROP neither copy nor walk rows.
// On rollback the replacement is retired instead. Rename keeps the live root.
// Only a table's first replacement in a transaction is journaled: that holds the tree from
// before the transaction, the only one a rollback restores.
enum TempDdlUndo {
    Replace(TableId, Option<TempTable>),
    Rename(TableId, String, u32),
    CreateIndex(IndexId, TableId),
    DropIndex(Arc<IndexHandle>),
}

#[derive(Default)]
pub(crate) struct TempTxnJournal {
    undo: Vec<TempDdlUndo>,
    /// Catalog changes made so far, journaled or not. A failed statement that changed this
    /// count must make its transaction abort-only.
    changes: usize,
}

impl TempTxnJournal {
    pub fn changes(&self) -> usize {
        self.changes
    }

    fn replace(&mut self, store: &SessionTempStore, id: TableId, new: Option<TempTable>) {
        self.changes += 1;
        let old = store.catalog.write().unwrap().replace(id, new);
        let journaled = self
            .undo
            .iter()
            .any(|op| matches!(op, TempDdlUndo::Replace(i, _) if *i == id));
        if !journaled {
            self.undo.push(TempDdlUndo::Replace(id, old));
        } else if let Some(t) = old {
            // An earlier step of this transaction created this tree, so no rollback can
            // restore it. Free it now: a loop of TRUNCATE + INSERT then keeps at most two
            // trees instead of one per round. A tree a reader still pins is retried later.
            let _ = store.free_retired([Retired::Table(t)]);
        }
    }

    pub fn create(
        &mut self,
        store: &SessionTempStore,
        name: &str,
        columns: &[ColumnDef],
        indexes: &[BoundTableIndexSpec],
        action: OnCommit,
    ) -> Result<TableId> {
        if store.id(name).is_some() {
            return Err(Error::TableAlreadyExists(name.into()));
        }
        let id = TableId(store.ids.next()?);
        let schema = TableSchema {
            table_id: id,
            name: name.into(),
            version: 1,
            columns: columns.to_vec(),
        };
        let mut defs = Vec::new();
        for spec in indexes {
            if store.named_index(&spec.name).is_some()
                || defs.iter().any(|d: &IndexDef| d.name == spec.name)
            {
                return Err(Error::IndexAlreadyExists(spec.name.clone()));
            }
            defs.push(IndexDef {
                table_id: id,
                index_id: IndexId(store.ids.next()?),
                name: spec.name.clone(),
                column_indices: spec.column_indices.clone(),
                unique: spec.unique,
                is_primary: spec.is_primary,
            });
        }
        let table = store.empty(schema, defs, action, None)?;
        self.replace(store, id, Some(table));
        Ok(id)
    }

    pub fn drop_table(&mut self, store: &SessionTempStore, id: TableId) {
        self.replace(store, id, None);
    }

    pub fn truncate(&mut self, store: &SessionTempStore, id: TableId) -> Result<()> {
        let table = {
            let cat = store.catalog.read().unwrap();
            let t = cat.tables.get(&id).ok_or(Error::TableIdNotFound(id))?;
            store.empty(
                t.handle.schema_snapshot(),
                t.indexes.iter().map(|i| i.def.clone()).collect(),
                t.action,
                Some(&t.handle),
            )?
        };
        self.replace(store, id, Some(table));
        Ok(())
    }

    pub fn rename(&mut self, store: &SessionTempStore, id: TableId, name: &str) -> Result<()> {
        if store.id(name).is_some() {
            return Err(Error::TableAlreadyExists(name.into()));
        }
        let schema = store.table(id)?.schema_snapshot();
        let version = schema
            .version
            .checked_add(1)
            .ok_or_else(|| Error::InvalidSchema("schema version exhausted".into()))?;
        store
            .catalog
            .write()
            .unwrap()
            .rename(id, name.into(), version);
        self.changes += 1;
        self.undo
            .push(TempDdlUndo::Rename(id, schema.name, schema.version));
        Ok(())
    }

    pub fn create_index(
        &mut self,
        store: &SessionTempStore,
        snap: &Snapshot,
        id: TableId,
        name: &str,
        columns: &[usize],
        unique: bool,
    ) -> Result<()> {
        let table = store.table(id)?;
        let index_id = IndexId(store.ids.next()?);
        let def = IndexDef {
            index_id,
            table_id: id,
            name: name.into(),
            column_indices: columns.to_vec(),
            unique,
            is_primary: false,
        };
        def.validate(&table.schema_snapshot())?;
        let root = index::init_empty_index_root(&store.bp, id, index_id)?;
        let idx = Arc::new(IndexHandle::new(def, root));
        if let Err(e) = backfill_index(&store.bp, &store.txn_mgr, snap, &table, &idx) {
            let _shield = stop::shield();
            store
                .bp
                .free_pages(&index::collect_index_pages(&store.bp, &idx)?, Lsn::ZERO)?;
            return Err(e);
        }
        let mut catalog = store.catalog.write().unwrap();
        catalog.change_indexes(id).unwrap().push(idx);
        drop(catalog);
        self.changes += 1;
        self.undo.push(TempDdlUndo::CreateIndex(index_id, id));
        Ok(())
    }
    pub fn drop_index(&mut self, store: &SessionTempStore, index: Arc<IndexHandle>) -> Result<()> {
        if index.def.is_primary {
            return Err(Error::SqlExec("cannot drop a primary key index".into()));
        }
        let mut catalog = store.catalog.write().unwrap();
        let indexes = catalog.change_indexes(index.table_id()).unwrap();
        indexes.retain(|i| i.index_id() != index.index_id());
        drop(catalog);
        self.changes += 1;
        self.undo.push(TempDdlUndo::DropIndex(index));
        Ok(())
    }

    pub fn on_commit(&mut self, store: &SessionTempStore) -> Result<()> {
        let actions: Vec<_> = store
            .catalog
            .read()
            .unwrap()
            .tables
            .iter()
            .filter_map(|(&id, t)| match t.action {
                OnCommit::Drop => Some((id, true)),
                OnCommit::DeleteRows if t.handle.next_row_id.load(Ordering::Relaxed) > 1 => {
                    Some((id, false))
                }
                _ => None,
            })
            .collect();
        for (id, drop) in actions {
            if drop {
                self.drop_table(store, id);
            } else {
                self.truncate(store, id)?;
            }
        }
        Ok(())
    }

    /// Settle the journal at the end of the transaction and return what it retired.
    ///
    /// Only catalog changes happen here, and they cannot fail, so every entry is applied even
    /// when freeing pages later fails. A table that was created and dropped in this
    /// transaction is no longer in the catalog when its earlier entries are undone.
    #[must_use]
    fn finish(&mut self, store: &SessionTempStore, commit: bool) -> Vec<Retired> {
        let mut retired = Vec::new();
        let mut cat = store.catalog.write().unwrap();
        while let Some(op) = self.undo.pop() {
            match op {
                TempDdlUndo::Replace(id, old) => {
                    let gone = if commit { old } else { cat.replace(id, old) };
                    retired.extend(gone.map(Retired::Table));
                }
                TempDdlUndo::Rename(id, name, version) if !commit => {
                    if cat.tables.contains_key(&id) {
                        cat.rename(id, name, version);
                    }
                }
                TempDdlUndo::CreateIndex(iid, tid) if !commit => {
                    // Without the table, the index was freed with the table's tree.
                    if let Some(indexes) = cat.change_indexes(tid)
                        && let Some(pos) = indexes.iter().position(|i| i.index_id() == iid)
                    {
                        retired.push(Retired::Index(indexes.remove(pos)));
                    }
                }
                TempDdlUndo::DropIndex(idx) if commit => retired.push(Retired::Index(idx)),
                TempDdlUndo::DropIndex(idx) => match cat.change_indexes(idx.table_id()) {
                    Some(indexes) => {
                        indexes.push(idx);
                        indexes.sort_by_key(|i| i.index_id());
                    }
                    None => retired.push(Retired::Index(idx)),
                },
                _ => {}
            }
        }
        retired
    }

    /// End the transaction's temp DDL: settle the journal, then free what it retired.
    pub(crate) fn finish_and_free(
        &mut self,
        store: &SessionTempStore,
        commit: bool,
        undo_rows: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let retired = self.finish(store, commit);
        // Undo row writes against the restored roots before any page is freed.
        let undone = undo_rows();
        let freed = store.free_retired(retired);
        undone.and(freed)
    }
}

/// Add the entries of all rows that `snap` sees to a new index.
fn backfill_index(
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
        stop::check()?;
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
            stop::check()?;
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

#[derive(Clone, Copy)]
pub(crate) struct SessionCatalog<'a> {
    pub db: &'a Database,
    pub temp: Option<&'a SessionTempStore>,
    /// The session's `multiway_join` setting, read by the optimizer (ENG-8).
    pub multiway_join: crate::sql::settings::MultiwayJoinMode,
    /// Bind every ordinary view as a boundary (UP-10).
    pub view_boundaries: bool,
    /// The user that the statement runs as. Then `temp` is `None`, because the temporary tables of
    /// the host do not exist for users.
    pub caller: Option<Caller<'a>>,
    /// The kinds of statements that the session may bind. Definitions of views and triggers are not
    /// statements.
    pub allowed: AllowedKinds,
    /// The snapshot that the statement will read, if its transaction has already begun.
    pub read_ts: Option<u64>,
    /// Set while a statement is prepared.
    pub answers: Option<&'a PlanAnswers<'a>>,
}
impl Deref for SessionCatalog<'_> {
    type Target = Database;
    fn deref(&self) -> &Database {
        self.db
    }
}
impl<'a> SessionCatalog<'a> {
    pub fn permanent(db: &'a Database) -> Self {
        Self {
            db,
            temp: None,
            multiway_join: Default::default(),
            view_boundaries: false,
            caller: None,
            allowed: AllowedKinds::ALL,
            read_ts: None,
            answers: None,
        }
    }
    pub fn table_id(&self, name: &str) -> Result<TableId> {
        if let Some(id) = self.temp.and_then(|t| t.id(name)) {
            return Ok(id);
        }
        self.db.table_id(name).map_err(|e| {
            if self.db.ordinary_view_id(name).is_some() {
                Error::SqlPlan(format!("'{name}' is a view, not a table"))
            } else {
                e
            }
        })
    }
    pub fn table_exists(&self, name: &str) -> bool {
        self.table_id(name).is_ok()
    }
    pub fn table_schema(&self, id: TableId) -> Result<TableSchema> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            return Ok(t.table(id)?.schema_snapshot());
        }
        self.db.table_schema(id)
    }
    pub fn list_indexes(&self, id: TableId) -> Result<Vec<IndexDef>> {
        match self.answers {
            Some(answers) => answers.indexes(id, || self.read_indexes(id)),
            None => Ok(self.read_indexes(id)?.0),
        }
    }
    /// The indexes, and the [number](crate::db::TableStatistics) of this list.
    fn read_indexes(&self, id: TableId) -> Result<(Vec<IndexDef>, u64)> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            let indexes = t.indexes(id)?.iter().map(|i| i.def.clone()).collect();
            // Only this session changes them.
            return Ok((indexes, t.table(id)?.statistics.index_epoch()));
        }
        self.db
            .indexes_and_epoch(id, self.read_ts.unwrap_or(u64::MAX))
    }
    pub fn all_indexes(&self) -> Vec<IndexDef> {
        let mut defs = self.db.all_indexes();
        if let Some(store) = self.temp {
            defs.extend(
                store
                    .catalog
                    .read()
                    .unwrap()
                    .tables
                    .values()
                    .flat_map(|t| t.indexes.iter().map(|i| i.def.clone())),
            );
        }
        defs
    }
    pub fn split_table_morsels(
        &self,
        id: TableId,
        range: Range<RowId>,
        count: usize,
    ) -> Result<TableMorselPlan> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            return btree::split_table_morsels(&t.bp, t.table(id)?.as_ref(), range, count);
        }
        self.db.split_table_morsels(id, range, count)
    }
    pub fn estimate_index_range(
        &self,
        id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
    ) -> Result<f64> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            return index::estimate_range_entries(&t.bp, t.index(id)?.as_ref(), lower, upper);
        }
        self.db.estimate_index_range(id, lower, upper)
    }
    /// The statistics of a table, and where to find it.
    pub(super) fn statistics(&self, id: TableId) -> Result<(Arc<TableStatistics>, TablePages<'_>)> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            let statistics = Arc::clone(&t.table(id)?.statistics);
            return Ok((statistics, TablePages::temporary(id, t)));
        }
        let statistics = Arc::clone(&self.db.get_table_handle(id)?.statistics);
        Ok((statistics, self.db.table_pages(id)))
    }
    pub fn estimate_index_ndv(&self, index: &IndexDef, types: &[DataType]) -> Result<(f64, f64)> {
        let id = index.index_id;
        let (statistics, _) = self.statistics(index.table_id)?;
        statistics.index_keys(id, types.len(), || match self.temp {
            Some(t) if id.is_temp() => {
                index::estimate_prefix_ndv(&t.bp, t.index(id)?.as_ref(), types)
            }
            _ => self.db.estimate_index_ndv(id, types),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::TempIds;
    use crate::db::{Database, DbConfig};
    use crate::error::Error;
    use crate::sql::{SqlResult, SqlSession};
    use crate::types::{PageId, Value};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(tag: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "fdb_temp_store_{tag}_{}_{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            Self(dir)
        }

        fn open(&self) -> Arc<Database> {
            Arc::new(Database::open(&self.0, DbConfig::default()).unwrap())
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn rows(s: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
        match s.execute(sql).unwrap() {
            SqlResult::Query { rows, .. } => rows,
            other => panic!("expected rows from {sql}, got {other:?}"),
        }
    }

    fn root_of(s: &SqlSession, name: &str) -> PageId {
        let store = s.temp.as_ref().unwrap();
        let table = store.table(store.id(name).unwrap()).unwrap();
        PageId(table.root_page_id.load(Ordering::Acquire))
    }

    #[test]
    fn failed_temp_free_on_rollback_is_reported_and_every_table_is_still_restored() {
        let dir = TestDir::new("rollback_free");
        let db = dir.open();
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE p (k BIGINT PRIMARY KEY);
            CREATE TEMP TABLE a (v BIGINT); INSERT INTO a VALUES (1);
            BEGIN; INSERT INTO p VALUES (1); DROP TABLE a;
            CREATE TEMP TABLE b (v BIGINT); INSERT INTO b VALUES (5)",
        )
        .unwrap();
        let store = Arc::clone(s.temp.as_ref().unwrap());
        // A reader still pins b's only page, so freeing b during the rollback fails.
        let pin = store.bp.fetch_read(root_of(&s, "b")).unwrap();
        assert!(matches!(s.execute("ROLLBACK"), Err(Error::PagePinned(_))));
        drop(pin);

        // The permanent side is aborted too: its row is gone, and its key is free.
        assert!(rows(&mut s, "SELECT k FROM p").is_empty());
        let mut other = SqlSession::new(db.clone());
        other.execute("INSERT INTO p VALUES (1)").unwrap();
        // The undo went on past the failed free: `a` and its row are back, `b` is gone.
        assert_eq!(rows(&mut s, "SELECT v FROM a"), vec![vec![Value::Int64(1)]]);
        assert!(s.execute("SELECT v FROM b").is_err());
        // The pinned tree was kept, then freed when a later transaction ended.
        assert_eq!(store.deferred_len(), 0);
    }

    #[test]
    fn dropping_a_session_whose_temp_undo_fails_still_aborts_the_permanent_transaction() {
        let dir = TestDir::new("drop_session");
        let db = dir.open();
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE p (k BIGINT PRIMARY KEY);
            BEGIN; INSERT INTO p VALUES (1); CREATE TEMP TABLE b (v BIGINT)",
        )
        .unwrap();
        let store = Arc::clone(s.temp.as_ref().unwrap());
        let pin = store.bp.fetch_read(root_of(&s, "b")).unwrap();
        // The only rollback comes from `Drop`, which discards its error.
        drop(s);
        drop(pin);
        drop(store);
        let mut other = SqlSession::new(db.clone());
        other.execute("INSERT INTO p VALUES (1)").unwrap();
        assert_eq!(
            rows(&mut other, "SELECT k FROM p"),
            vec![vec![Value::Int64(1)]]
        );
    }

    #[test]
    fn rollback_keeps_a_pinned_retired_tree_until_a_later_transaction_ends() {
        let dir = TestDir::new("rollback_defer");
        let db = dir.open();
        let mut s = SqlSession::new(db);
        s.execute_batch(
            "CREATE TEMP TABLE keep (v BIGINT);
            BEGIN; CREATE TEMP TABLE b (v BIGINT)",
        )
        .unwrap();
        let store = Arc::clone(s.temp.as_ref().unwrap());
        let pin = store.bp.fetch_read(root_of(&s, "b")).unwrap();
        assert!(matches!(s.execute("ROLLBACK"), Err(Error::PagePinned(_))));
        assert_eq!(store.deferred_len(), 1);
        drop(pin);
        s.execute("INSERT INTO keep VALUES (1)").unwrap();
        assert_eq!(store.deferred_len(), 0);
    }

    #[test]
    fn temp_cleanup_failure_after_a_durable_commit_reports_success() {
        let dir = TestDir::new("commit_free");
        let db = dir.open();
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE p (k BIGINT PRIMARY KEY);
            CREATE TEMP TABLE d (v BIGINT); INSERT INTO d VALUES (1);
            CREATE TEMP TABLE keep (v BIGINT)",
        )
        .unwrap();
        let store = Arc::clone(s.temp.as_ref().unwrap());
        // Freeing d's old tree at COMMIT fails while this pin is held.
        let pin = store.bp.fetch_read(root_of(&s, "d")).unwrap();
        s.execute_batch("BEGIN; INSERT INTO p VALUES (7); DROP TABLE d")
            .unwrap();
        s.execute("COMMIT").unwrap();
        assert_eq!(store.deferred_len(), 1);
        drop(pin);
        assert_eq!(rows(&mut s, "SELECT k FROM p"), vec![vec![Value::Int64(7)]]);
        assert!(s.execute("SELECT v FROM d").is_err());
        s.execute("INSERT INTO keep VALUES (1)").unwrap();
        assert_eq!(store.deferred_len(), 0);
        drop(s);
        drop(store);
        drop(db);

        let db = dir.open();
        let mut s = SqlSession::new(db);
        assert_eq!(rows(&mut s, "SELECT k FROM p"), vec![vec![Value::Int64(7)]]);
    }

    #[test]
    fn repeated_truncate_in_one_transaction_keeps_at_most_two_trees() {
        let dir = TestDir::new("truncate_loop");
        let db = dir.open();
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TEMP TABLE r (v BIGINT PRIMARY KEY, pad TEXT);
            INSERT INTO r SELECT g, 'original' FROM generate_series(1, 3) AS g;
            BEGIN",
        )
        .unwrap();
        let fill = format!(
            "TRUNCATE r; INSERT INTO r SELECT g, '{}' FROM generate_series(1, 2000) AS g",
            "x".repeat(200)
        );
        s.execute_batch(&fill).unwrap();
        let one_round = db.spill_manager().active_spill_bytes();
        for _ in 0..20 {
            s.execute_batch(&fill).unwrap();
        }
        // Each round frees the tree the previous round created. Without that, the file
        // would hold about 20 copies of the table.
        let after = db.spill_manager().active_spill_bytes();
        assert!(
            after <= one_round * 3,
            "temp file grew from {one_round} to {after} bytes"
        );
        assert_eq!(
            rows(&mut s, "SELECT count(*) FROM r"),
            vec![vec![Value::Int64(2000)]]
        );
        s.execute("ROLLBACK").unwrap();
        assert_eq!(
            rows(&mut s, "SELECT v, pad FROM r ORDER BY v"),
            (1..=3)
                .map(|v| vec![Value::Int64(v), Value::VarChar("original".into())])
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn temporary_ids_belong_to_their_session() {
        let dir = TestDir::new("temp_ids");
        let db = dir.open();
        let mut a = SqlSession::new(db.clone());
        let mut b = SqlSession::new(db);
        a.temp_ids = Arc::new(TempIds::starting_at(u32::MAX - 1));
        a.execute("CREATE TEMP TABLE last (v BIGINT)").unwrap();
        fn exhausted(result: crate::error::Result<SqlResult>) -> bool {
            matches!(result, Err(Error::InvalidSchema(m)) if m.contains("IDs exhausted"))
        }
        assert!(exhausted(a.execute("CREATE TEMP TABLE more (v BIGINT)")));
        // Releasing the store does not hand out an ID again.
        a.execute("DROP TABLE last").unwrap();
        assert!(a.temp.is_none());
        assert!(exhausted(a.execute("CREATE TEMP TABLE again (v BIGINT)")));
        // Other sessions keep their own IDs.
        b.execute("CREATE TEMP TABLE mine (v BIGINT PRIMARY KEY)")
            .unwrap();
        b.execute("INSERT INTO mine VALUES (1)").unwrap();
    }
}
