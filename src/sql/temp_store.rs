//! Session-local, WAL-free PAX trees. The session is the sole DDL writer. Parallel
//! query workers borrow the same handles and local snapshot through TxnOps.
use sqlparser::ast::OnCommit;
use std::collections::{BTreeMap, HashMap};
use std::ops::{Deref, Range};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicU32, Ordering},
};

use super::binder::BoundTableIndexSpec;
use crate::btree::{self, TableHandle, TableMorselPlan};
use crate::db::{Database, backfill_index};
use crate::error::{Error, Result};
use crate::index::{self, IndexHandle};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::storage::{buffer_pool::BufferPool, disk::DiskManager};
use crate::types::{
    ColumnDef, DataType, IndexDef, IndexId, Lsn, RowId, TEMP_ID_BIT, TableId, TableSchema, TxnId,
};

// Never recycle a dropped object's identity, even when the last table's pool is released.
fn next_id() -> Result<u32> {
    static NEXT: AtomicU32 = AtomicU32::new(TEMP_ID_BIT);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| Error::InvalidSchema("temporary IDs exhausted".into()))
}

struct TempTable {
    handle: Arc<TableHandle>,
    indexes: Vec<Arc<IndexHandle>>,
    action: OnCommit,
}

impl TempTable {
    fn free(&self, bp: &BufferPool) -> Result<()> {
        let mut pages = btree::collect_table_pages(bp, &self.handle)?;
        for idx in &self.indexes {
            pages.extend(index::collect_index_pages(bp, idx)?);
        }
        bp.free_pages(&pages, Lsn::ZERO)
    }
}

#[derive(Default)]
struct TempCatalog {
    tables: BTreeMap<TableId, TempTable>,
    names: HashMap<String, TableId>,
}

impl TempCatalog {
    fn replace(&mut self, id: TableId, new: Option<TempTable>) -> Option<TempTable> {
        let old = self.tables.remove(&id);
        if let Some(t) = &old {
            self.names.remove(&t.handle.schema.read().unwrap().name);
        }
        if let Some(t) = new {
            self.names
                .insert(t.handle.schema.read().unwrap().name.clone(), id);
            self.tables.insert(id, t);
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
    budget: u32,
}

impl SessionTempStore {
    pub fn new(db: &Database, session_id: u64) -> Result<Arc<Self>> {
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
            budget: db.config().avg_varlen_budget,
        }))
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
    ) -> Result<TempTable> {
        let id = schema.table_id;
        schema.validate()?;
        for def in &defs {
            def.validate(&schema)?;
        }
        let root = btree::init_empty_table_root(&self.bp, &schema, self.budget)?;
        let mut table = TempTable {
            handle: Arc::new(TableHandle::new(schema, root, RowId(1), self.budget)),
            indexes: vec![],
            action,
        };
        for def in defs {
            match index::init_empty_index_root(&self.bp, id, def.index_id) {
                Ok(page) => table.indexes.push(Arc::new(IndexHandle::new(def, page))),
                Err(e) => {
                    table.free(&self.bp)?;
                    return Err(e);
                }
            }
        }
        Ok(table)
    }
}

// Hold old trees by handle, so TRUNCATE and DROP neither copy nor walk rows.
// On rollback the replacement is retired instead. Rename keeps the live root.
enum TempDdlUndo {
    Replace(TableId, Option<TempTable>),
    Rename(TableId, String, u32),
    CreateIndex(IndexId, TableId),
    DropIndex(Arc<IndexHandle>),
}

#[derive(Default)]
pub(crate) struct TempTxnJournal {
    undo: Vec<TempDdlUndo>,
}

impl TempTxnJournal {
    pub fn len(&self) -> usize {
        self.undo.len()
    }

    fn replace(&mut self, store: &SessionTempStore, id: TableId, new: Option<TempTable>) {
        let old = store.catalog.write().unwrap().replace(id, new);
        self.undo.push(TempDdlUndo::Replace(id, old));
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
        let id = TableId(next_id()?);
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
                index_id: IndexId(next_id()?),
                name: spec.name.clone(),
                column_indices: spec.column_indices.clone(),
                unique: spec.unique,
                is_primary: spec.is_primary,
            });
        }
        let table = store.empty(schema, defs, action)?;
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
        let index_id = IndexId(next_id()?);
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
            store
                .bp
                .free_pages(&index::collect_index_pages(&store.bp, &idx)?, Lsn::ZERO)?;
            return Err(e);
        }
        store
            .catalog
            .write()
            .unwrap()
            .tables
            .get_mut(&id)
            .unwrap()
            .indexes
            .push(idx);
        self.undo.push(TempDdlUndo::CreateIndex(index_id, id));
        Ok(())
    }
    pub fn drop_index(&mut self, store: &SessionTempStore, index: Arc<IndexHandle>) -> Result<()> {
        if index.def.is_primary {
            return Err(Error::SqlExec("cannot drop a primary key index".into()));
        }
        store
            .catalog
            .write()
            .unwrap()
            .tables
            .get_mut(&index.table_id())
            .unwrap()
            .indexes
            .retain(|i| i.index_id() != index.index_id());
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

    pub fn finish(&mut self, store: &SessionTempStore, commit: bool) -> Result<()> {
        while let Some(op) = self.undo.pop() {
            match op {
                TempDdlUndo::Replace(id, old) => {
                    let retired = if commit {
                        old
                    } else {
                        store.catalog.write().unwrap().replace(id, old)
                    };
                    if let Some(t) = retired {
                        t.free(&store.bp)?;
                    }
                }
                TempDdlUndo::Rename(id, name, version) if !commit => {
                    store.catalog.write().unwrap().rename(id, name, version)
                }
                TempDdlUndo::CreateIndex(iid, tid) if !commit => {
                    let mut cat = store.catalog.write().unwrap();
                    let list = &mut cat.tables.get_mut(&tid).unwrap().indexes;
                    let idx = list.remove(list.iter().position(|i| i.index_id() == iid).unwrap());
                    store
                        .bp
                        .free_pages(&index::collect_index_pages(&store.bp, &idx)?, Lsn::ZERO)?;
                }
                TempDdlUndo::DropIndex(idx) if commit => store
                    .bp
                    .free_pages(&index::collect_index_pages(&store.bp, &idx)?, Lsn::ZERO)?,
                TempDdlUndo::DropIndex(idx) => {
                    let mut cat = store.catalog.write().unwrap();
                    let list = &mut cat.tables.get_mut(&idx.table_id()).unwrap().indexes;
                    list.push(idx);
                    list.sort_by_key(|i| i.index_id());
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SessionCatalog<'a> {
    pub db: &'a Database,
    pub temp: Option<&'a SessionTempStore>,
}
impl Deref for SessionCatalog<'_> {
    type Target = Database;
    fn deref(&self) -> &Database {
        self.db
    }
}
impl<'a> SessionCatalog<'a> {
    pub fn permanent(db: &'a Database) -> Self {
        Self { db, temp: None }
    }
    pub fn table_id(&self, name: &str) -> Result<TableId> {
        self.temp
            .and_then(|t| t.id(name))
            .map_or_else(|| self.db.table_id(name), Ok)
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
        if id.is_temp()
            && let Some(t) = self.temp
        {
            return Ok(t.indexes(id)?.iter().map(|i| i.def.clone()).collect());
        }
        self.db.list_indexes(id)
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
    pub fn estimate_index_ndv(&self, id: IndexId, types: &[DataType]) -> Result<(f64, f64)> {
        if id.is_temp()
            && let Some(t) = self.temp
        {
            return index::estimate_prefix_ndv(&t.bp, t.index(id)?.as_ref(), types);
        }
        self.db.estimate_index_ndv(id, types)
    }
}
