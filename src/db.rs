//! Top-level `Database` and `Transaction` orchestration uniting the Arrow CoW BufferPool,
//! clustered PAX B+ trees, MVCC, WAL + Checkpointing, and DBSP Materialized Views.

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use arrow_array::{Int64Array, RecordBatch};

use crate::btree::{
    TableHandle, UniqueCheckOutcome, VacuumStats, add_weight, check_row_unique_conflict,
    collect_leaves_in_range, collect_table_pages, delete_row, init_empty_table_root, insert_row,
    point_get, point_get_with_sweeper, row_has_live_key, sweep_table_hints, undo_row, update_row,
    vacuum_table_with_sweeper,
};
use crate::dbsp::operator::AggSpec;
use crate::dbsp::view::{
    DistinctView, GroupByView, JoinKeyTransform, JoinView, RegisteredView, ViewRegistry,
};
use crate::dbsp::zset::ArrowZSetBatch;
use crate::error::{Error, Result};
use crate::exec::{
    ArrowPaxBatch, ColumnPredicate, diff_zset_batches, scan_arrow_batches_streaming_with_sweeper,
    scan_arrow_batches_with_sweeper,
};
use crate::index::key::{
    decode_entry_row_id, encode_index_entry, encode_key_prefix, encode_row_index_entry,
    encode_row_key_prefix, row_key_has_null, strip_row_id,
};
use crate::index::{
    IndexHandle, collect_index_leaf_pages, collect_index_pages, index_delete, index_insert,
    index_lookup_prefix, index_scan_range, init_empty_index_root, prune_index_entries,
    snapshot_index_leaf_entries,
};
use crate::mvcc::hint_sweeper::{
    HintSweepResult, HintSweeper, HintSweeperConfig, HintSweeperStats,
};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::btree_internal::BTreeInternalRef;
use crate::page::meta::{CatalogData, IndexCatalogEntry, MetaPageData, TableCatalogEntry};
use crate::page::pax_leaf::{DEFAULT_AVG_VARLEN_BUDGET, PaxLeafRef};
use crate::page::{
    DEFAULT_PAGE_SIZE, PageBuf, PageHeader, PageType, stamp_page_checksum, validate_page_size,
};
use crate::storage::buffer_pool::{BufferPool, BufferPoolStats};
use crate::storage::disk::DiskManager;
use crate::types::{
    ColumnDef, IndexDef, IndexId, Lsn, PageId, Row, RowId, TableId, TableSchema, TxnId, Value,
    Weight,
};
use crate::wal::manager::{GroupCommitConfig, WalManager, WalStats};
use crate::wal::record::WalRecord;
use crate::wal::recovery::{RecoveryResult, checkpoint_meta, recover};

#[derive(Debug, Clone)]
pub struct DbConfig {
    /// Page size in bytes (power of 2 in `8192..=65536`; default 32 KB).
    pub page_size: usize,
    /// Number of 64-byte aligned Arrow buffer frames in the buffer pool.
    pub buffer_pool_pages: usize,
    /// Default estimated local heap bytes reserved per varlen column per slot.
    pub avg_varlen_budget: u32,
    /// Whether WAL flushes call `fdatasync` on commit.
    pub sync_on_commit: bool,
    /// Configuration for lazy quiet-read and background MVCC hint-bit sweeping.
    pub hint_sweeper: HintSweeperConfig,
    /// Configuration for epoch-based WAL group commit batching when `sync_on_commit` is enabled.
    pub group_commit: GroupCommitConfig,
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
            buffer_pool_pages: 512,
            avg_varlen_budget: DEFAULT_AVG_VARLEN_BUDGET,
            sync_on_commit: true,
            hint_sweeper: HintSweeperConfig::default(),
            group_commit: GroupCommitConfig::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseStats {
    pub page_size: usize,
    pub total_pages_allocated: u32,
    pub table_count: usize,
    pub latest_commit_ts: u64,
    pub current_lsn: Lsn,
    pub buffer_pool: BufferPoolStats,
    pub visibility_fast_path_hits: u64,
    pub visibility_slow_path_scans: u64,
    pub hint_sweeper: HintSweeperStats,
    pub wal: WalStats,
}

struct CommitPublishState {
    next_publish_ts: u64,
}

struct CatalogState {
    next_table_id: u32,
    next_index_id: u32,
    incomplete_drop: Option<TableId>,
    tables_by_id: HashMap<TableId, Arc<TableHandle>>,
    table_ids_by_name: HashMap<String, TableId>,
    indexes_by_id: HashMap<IndexId, Arc<IndexHandle>>,
    index_ids_by_name: HashMap<String, IndexId>,
    table_indexes: HashMap<TableId, Vec<IndexId>>,
}

pub struct Database {
    // Dropped first so the background sweeper thread exits before storage handles close.
    hint_sweeper: HintSweeper,
    dir: PathBuf,
    config: DbConfig,
    disk: Arc<DiskManager>,
    wal: Arc<WalManager>,
    bp: Arc<BufferPool>,
    txn_mgr: Arc<TxnManager>,
    catalog: RwLock<CatalogState>,
    catalog_persist_lock: Mutex<()>,
    checkpoint_gate: Arc<RwLock<()>>,
    /// Shared read lock held by concurrent commits; exclusive write lock held by DDL and view
    /// registration/drop to drain in-flight commits cleanly.
    commit_ddl_gate: RwLock<()>,
    /// Stage 1 lock: assigns monotonic `commit_ts` and appends `WalRecord::TxnCommit` in order.
    commit_assign_lock: Mutex<()>,
    /// Stage 3 sequencer: publishes `TxnStatus::Committed` and applies DBSP views in strict `commit_ts` order.
    commit_publish_state: Mutex<CommitPublishState>,
    commit_publish_cv: Condvar,
    /// Serializes rare `GroupByView` near-`i64::MIN`/`i64::MAX` exact overflow validation fallback.
    group_by_fallback_lock: Mutex<()>,
    views: ViewRegistry,
    last_recovery: Option<RecoveryResult>,
    _directory_lock: File,
}

impl Database {
    /// Open an existing database directory (running crash recovery) or create a new one.
    pub fn open(dir: impl AsRef<Path>, mut config: DbConfig) -> Result<Self> {
        validate_page_size(config.page_size)?;
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let directory_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("fdb.lock"))?;
        directory_lock.try_lock().map_err(std::io::Error::from)?;

        let data_path = dir.join("data.pax");
        let wal_path = dir.join("wal.log");

        if data_path.exists() && std::fs::metadata(&data_path)?.len() > 0 {
            config.page_size = stored_page_size(&data_path, &wal_path)?;
        }

        let (disk_raw, created) = DiskManager::open_or_create(&data_path, config.page_size)?;
        let disk = Arc::new(disk_raw);
        let wal = Arc::new(WalManager::open_or_create_with_config(
            &wal_path,
            config.sync_on_commit,
            config.group_commit,
        )?);

        let (recovery_opt, meta, catalog_data) = if created {
            let meta = MetaPageData::new(config.page_size);
            let mut meta_buf = PageBuf::new(config.page_size);
            meta_buf.with_mut(|b| meta.write_to(b));
            disk.write_page_prechecksummed(PageId::META, &meta_buf)?;

            let cat = CatalogData::default();
            let mut cat_buf = PageBuf::new(config.page_size);
            cat_buf.with_mut(|b| cat.write_to(b))?;
            disk.write_page_prechecksummed(PageId::CATALOG, &cat_buf)?;
            disk.sync()?;
            File::open(&dir)?.sync_all()?;
            (None, meta, cat)
        } else {
            let rec = recover(&disk, &wal)?;
            let meta = MetaPageData::read_from(&disk.read_page(PageId::META)?)?;
            let cat = CatalogData::read_from(&disk.read_page(PageId::CATALOG)?)?;
            (Some(rec), meta, cat)
        };

        let bp = Arc::new(BufferPool::new(
            config.buffer_pool_pages,
            Arc::clone(&disk),
            Arc::clone(&wal),
        ));

        let txn_mgr = match &recovery_opt {
            Some(rec) => Arc::new(TxnManager::new(
                rec.next_txn_id,
                rec.next_commit_ts,
                rec.txn_statuses.clone(),
            )),
            None => Arc::new(TxnManager::new(
                meta.next_txn_id,
                meta.next_commit_ts,
                HashMap::new(),
            )),
        };

        let mut tables_by_id = HashMap::new();
        let mut table_ids_by_name = HashMap::new();
        let mut indexes_by_id = HashMap::new();
        let mut index_ids_by_name = HashMap::new();
        let mut table_indexes: HashMap<TableId, Vec<IndexId>> = HashMap::new();
        let mut max_tid = recovery_opt
            .as_ref()
            .map_or(meta.next_table_id, |recovery| recovery.next_table_id);
        let mut max_iid = recovery_opt
            .as_ref()
            .map_or(meta.next_index_id, |recovery| recovery.next_index_id);

        for entry in catalog_data.tables {
            let tid = entry.schema.table_id;
            max_tid = max_tid.max(tid.0 + 1);
            // Recover exact max RowId from the rightmost leaf so RowIds never collide after crash.
            let max_existing = find_max_row_id_in_tree(&bp, entry.root_page_id).unwrap_or(0);
            let next_row_id = RowId(entry.next_row_id.0.max(max_existing + 1).max(1));
            let name = entry.schema.name.clone();
            let handle = Arc::new(TableHandle::new(
                entry.schema,
                entry.root_page_id,
                next_row_id,
                entry.avg_varlen_budget,
            ));
            tables_by_id.insert(tid, handle);
            table_ids_by_name.insert(name, tid);
        }

        for entry in catalog_data.indexes {
            let iid = entry.def.index_id;
            let tid = entry.def.table_id;
            max_iid = max_iid.max(iid.0 + 1);
            let name = entry.def.name.clone();
            let handle = Arc::new(IndexHandle::new(entry.def, entry.root_page_id));
            indexes_by_id.insert(iid, handle);
            index_ids_by_name.insert(name, iid);
            table_indexes.entry(tid).or_default().push(iid);
        }
        for ids in table_indexes.values_mut() {
            ids.sort_unstable();
        }

        let checkpoint_gate = Arc::new(RwLock::new(()));
        let hint_sweeper = HintSweeper::start(
            config.hint_sweeper,
            Arc::clone(&bp),
            Arc::clone(&txn_mgr),
            Arc::clone(&checkpoint_gate),
        );

        let next_publish_ts = txn_mgr.watermarks().1;

        Ok(Self {
            hint_sweeper,
            dir,
            config,
            disk,
            wal,
            bp,
            txn_mgr,
            catalog: RwLock::new(CatalogState {
                next_table_id: max_tid.max(1),
                next_index_id: max_iid.max(1),
                incomplete_drop: None,
                tables_by_id,
                table_ids_by_name,
                indexes_by_id,
                index_ids_by_name,
                table_indexes,
            }),
            catalog_persist_lock: Mutex::new(()),
            checkpoint_gate,
            commit_ddl_gate: RwLock::new(()),
            commit_assign_lock: Mutex::new(()),
            commit_publish_state: Mutex::new(CommitPublishState { next_publish_ts }),
            commit_publish_cv: Condvar::new(),
            group_by_fallback_lock: Mutex::new(()),
            views: ViewRegistry::new(),
            last_recovery: recovery_opt,
            _directory_lock: directory_lock,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn config(&self) -> &DbConfig {
        &self.config
    }

    pub fn last_recovery(&self) -> Option<&RecoveryResult> {
        self.last_recovery.as_ref()
    }

    pub fn latest_commit_ts(&self) -> u64 {
        self.txn_mgr.latest_commit_ts()
    }

    pub fn hint_sweeper_stats(&self) -> HintSweeperStats {
        self.hint_sweeper.stats()
    }

    pub fn wal_stats(&self) -> WalStats {
        self.wal.stats()
    }

    pub fn stats(&self) -> DatabaseStats {
        let (next_page_id, _) = self.disk.alloc_state();
        let table_count = self.catalog.read().unwrap().tables_by_id.len();
        let (visibility_fast_path_hits, visibility_slow_path_scans) =
            self.txn_mgr.visibility_stats();
        DatabaseStats {
            page_size: self.config.page_size,
            total_pages_allocated: next_page_id,
            table_count,
            latest_commit_ts: self.txn_mgr.latest_commit_ts(),
            current_lsn: self.wal.current_lsn(),
            buffer_pool: self.bp.stats(),
            visibility_fast_path_hits,
            visibility_slow_path_scans,
            hint_sweeper: self.hint_sweeper.stats(),
            wal: self.wal.stats(),
        }
    }

    /// Create a new table (every table in `fdb` is natively a DBSP Z-set table with a
    /// 16-byte aligned `weights: [i64; N]` column stored directly inside every PAX leaf page).
    pub fn create_table(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnDef>,
    ) -> Result<TableId> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let name = name.into();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        {
            let cat = self.catalog.read().unwrap();
            if cat.table_ids_by_name.contains_key(&name) {
                return Err(Error::TableAlreadyExists(name));
            }
        }

        let table_id = {
            let mut cat = self.catalog.write().unwrap();
            let tid = TableId(cat.next_table_id);
            cat.next_table_id = cat
                .next_table_id
                .checked_add(1)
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

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema,
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        {
            let mut cat = self.catalog.write().unwrap();
            cat.tables_by_id.insert(table_id, handle);
            cat.table_ids_by_name.insert(name, table_id);
        }

        self.persist_catalog_locked()?;
        Ok(table_id)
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

        let (table_id, index_ids) = {
            let cat = self.catalog.read().unwrap();
            let tid = TableId(cat.next_table_id);
            let mut next_iid = cat.next_index_id;
            let mut iids = Vec::with_capacity(index_specs.len());
            for _ in &index_specs {
                iids.push(IndexId(next_iid));
                next_iid = next_iid
                    .checked_add(1)
                    .ok_or_else(|| Error::InvalidSchema("index IDs have been exhausted".into()))?;
            }
            let _ = cat
                .next_table_id
                .checked_add(1)
                .ok_or_else(|| Error::InvalidSchema("table IDs have been exhausted".into()))?;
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

        let root_page_id = init_empty_table_root(&self.bp, &schema, self.config.avg_varlen_budget)?;
        let handle = Arc::new(TableHandle::new(
            schema,
            root_page_id,
            RowId(1),
            self.config.avg_varlen_budget,
        ));

        let mut index_handles = Vec::with_capacity(index_defs.len());
        for def in index_defs {
            let idx_root = init_empty_index_root(&self.bp, table_id, def.index_id)?;
            index_handles.push(Arc::new(IndexHandle::new(def, idx_root)));
        }

        {
            let mut cat = self.catalog.write().unwrap();
            cat.next_table_id = cat.next_table_id.max(table_id.0 + 1);
            if let Some(last) = index_ids.last() {
                cat.next_index_id = cat.next_index_id.max(last.0 + 1);
            }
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

        self.persist_catalog_locked()?;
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
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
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

        let index_id = {
            let cat = self.catalog.read().unwrap();
            let iid = IndexId(cat.next_index_id);
            let _ = cat
                .next_index_id
                .checked_add(1)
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

        let root_page_id = init_empty_index_root(&self.bp, table_id, index_id)?;
        let index_handle = Arc::new(IndexHandle::new(def, root_page_id));

        // Backfill all visible rows at latest committed timestamp.
        let backfill_res: Result<()> = (|| {
            let snap = self.txn_mgr.snapshot_at(self.txn_mgr.latest_commit_ts());
            let leaves = collect_leaves_in_range(&self.bp, &table_handle, RowId(0)..RowId(u64::MAX))?;
            let ovf_reader = self.bp.overflow_store();
            let page_size = self.config.page_size;

            for leaf_pid in leaves {
                let guard = self.bp.fetch_read(leaf_pid)?;
                let leaf = PaxLeafRef::new(&guard)?;
                let vis = self.txn_mgr.build_visibility(&leaf, &snap);
                let rids = leaf.row_ids();
                let mut batch_entries = Vec::with_capacity(vis.selection.len());
                for &slot in &vis.selection {
                    let s = slot as usize;
                    let rid = RowId(rids[s]);
                    let vals = leaf.read_row(&schema, s, Some(&column_indices), &ovf_reader)?;
                    let has_null = vals.iter().any(|v| matches!(v, Value::Null));
                    let entry = encode_index_entry(&vals, rid, page_size)?;
                    batch_entries.push((entry, has_null));
                }
                drop(guard);

                for (entry, has_null) in batch_entries {
                    if index_handle.def.unique && !has_null {
                        let prefix = strip_row_id(&entry);
                        let existing = index_lookup_prefix(&self.bp, &index_handle, prefix)?;
                        if !existing.is_empty() {
                            return Err(Error::UniqueViolation {
                                index: name.clone(),
                                table: schema.name.clone(),
                            });
                        }
                    }
                    index_insert(&self.bp, &index_handle, &entry)?;
                }
            }
            Ok(())
        })();

        if let Err(err) = backfill_res {
            // Reclaim any pages allocated during the failed index build so nothing leaks.
            if let Ok(pages) = collect_index_pages(&self.bp, &index_handle) {
                let _ = self.bp.free_pages(&pages, self.wal.current_lsn());
            }
            return Err(err);
        }

        {
            let mut cat = self.catalog.write().unwrap();
            cat.next_index_id = cat.next_index_id.max(index_id.0 + 1);
            cat.index_ids_by_name.insert(name, index_id);
            cat.indexes_by_id.insert(index_id, index_handle);
            let list = cat.table_indexes.entry(table_id).or_default();
            list.push(index_id);
            list.sort_unstable();
        }

        self.persist_catalog_locked()?;
        Ok(index_id)
    }

    /// Drop a secondary index, persist the updated catalog, and reclaim all its B+ tree pages.
    /// Rejects dropping while any transaction is active or if the index backs a PRIMARY KEY.
    pub fn drop_index(&self, name: &str) -> Result<()> {
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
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
        let handle = self.get_table_handle(table_id)?;
        let new_version = {
            let mut schema = handle.schema.write().unwrap();
            if !col.nullable && col.default.is_none() {
                return Err(Error::InvalidSchema(format!(
                    "added NOT NULL column '{}' must specify a default value",
                    col.name
                )));
            }
            let mut candidate = schema.clone();
            candidate.columns.push(col);
            candidate.version += 1;
            candidate.validate()?;
            *schema = candidate;
            schema.version
        };
        self.persist_catalog_locked()?;
        Ok(new_version)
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

    /// Drop a table, persist the updated catalog, and reclaim its B+ tree and overflow pages.
    /// Rejects dropping while any transaction is active or while DBSP materialized views depend on it.
    pub fn drop_table(&self, name: &str) -> Result<()> {
        // Exclude transaction admission, commits and abort cleanup, as well as
        // standalone scans and maintenance, through physical reclamation.
        let _checkpoint = self.checkpoint_gate.write().unwrap();
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if self.txn_mgr.has_active_txns() {
            return Err(Error::SqlExec(format!(
                "cannot drop table '{name}' while transactions are active"
            )));
        }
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
        let lsn = self.bp.free_pages_with_wal(&pages, || {
            {
                let mut cat = self.catalog.write().unwrap();
                // A failed append or fsync can leave an intact DROP in the WAL.
                // Keep the table inaccessible and preserve the log until reopen
                // if publication or reclamation does not complete.
                cat.incomplete_drop = Some(table_id);
                cat.table_ids_by_name.remove(name);
                cat.tables_by_id.remove(&table_id);
                if let Some(iids) = cat.table_indexes.remove(&table_id) {
                    for iid in iids {
                        if let Some(ih) = cat.indexes_by_id.remove(&iid) {
                            cat.index_ids_by_name.remove(&ih.def.name);
                        }
                    }
                }
            }
            self.wal.append(
                TxnId::NONE,
                WalRecord::DropTable {
                    table_id,
                    pages: pages.clone(),
                    catalog_image: catalog_page.to_vec(),
                },
            )
        })?;
        self.install_catalog_page(catalog_page, lsn)?;
        self.catalog.write().unwrap().incomplete_drop = None;
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> Option<RegisteredView> {
        self.views.get_view(name)
    }

    pub fn list_views(&self) -> Vec<String> {
        self.views.list_views()
    }

    pub fn drop_view(&self, name: &str) -> bool {
        let _commit_order = self.commit_ddl_gate.write().unwrap();
        self.views.drop_view(name)
    }

    fn get_table_handle(&self, table_id: TableId) -> Result<Arc<TableHandle>> {
        self.catalog
            .read()
            .unwrap()
            .tables_by_id
            .get(&table_id)
            .cloned()
            .ok_or(Error::TableIdNotFound(table_id))
    }

    fn get_index_handle(&self, index_id: IndexId) -> Result<Arc<IndexHandle>> {
        self.catalog
            .read()
            .unwrap()
            .indexes_by_id
            .get(&index_id)
            .cloned()
            .ok_or(Error::IndexIdNotFound(index_id))
    }

    fn table_index_handles(&self, table_id: TableId) -> Vec<Arc<IndexHandle>> {
        let cat = self.catalog.read().unwrap();
        let Some(ids) = cat.table_indexes.get(&table_id) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| cat.indexes_by_id.get(id).cloned())
            .collect()
    }

    fn persist_catalog(&self) -> Result<()> {
        let _guard = self.catalog_persist_lock.lock().unwrap();
        self.persist_catalog_locked()?;
        Ok(())
    }

    fn catalog_page(
        &self,
        excluding_table: Option<TableId>,
        excluding_index: Option<IndexId>,
    ) -> Result<PageBuf> {
        let (entries, index_entries) = {
            let cat = self.catalog.read().unwrap();
            let mut v = Vec::with_capacity(cat.tables_by_id.len());
            for handle in cat
                .tables_by_id
                .values()
                .filter(|h| Some(h.table_id) != excluding_table)
            {
                v.push(TableCatalogEntry {
                    schema: handle.schema_snapshot(),
                    root_page_id: handle.root_page(),
                    next_row_id: RowId(
                        handle.next_row_id.load(std::sync::atomic::Ordering::Acquire),
                    ),
                    avg_varlen_budget: handle.avg_varlen_budget,
                });
            }
            v.sort_by_key(|e| e.schema.table_id.0);

            let mut idx = Vec::with_capacity(cat.indexes_by_id.len());
            for handle in cat.indexes_by_id.values().filter(|h| {
                Some(h.table_id()) != excluding_table && Some(h.index_id()) != excluding_index
            }) {
                idx.push(IndexCatalogEntry {
                    def: handle.def.clone(),
                    root_page_id: handle.root_page(),
                });
            }
            idx.sort_by_key(|e| e.def.index_id.0);
            (v, idx)
        };

        let cat_data = CatalogData {
            tables: entries,
            indexes: index_entries,
            lsn: Lsn::ZERO,
        };
        let mut buf = PageBuf::new(self.config.page_size);
        buf.with_mut(|b| cat_data.write_to(b))?;
        Ok(buf)
    }

    fn persist_catalog_locked(&self) -> Result<Lsn> {
        let buf = self.catalog_page(None, None)?;
        let lsn = self.wal.append(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: PageId::CATALOG,
                image: buf.as_slice().to_vec(),
            },
        )?;
        self.install_catalog_page(buf, lsn)?;
        self.wal.flush_up_to(lsn)?;
        Ok(lsn)
    }

    fn install_catalog_page(&self, mut buf: PageBuf, lsn: Lsn) -> Result<()> {
        buf.with_mut(|b| {
            PageHeader::write_lsn(b, lsn);
            stamp_page_checksum(b);
        });
        self.bp.replace_page(PageId::CATALOG, buf, lsn)
    }

    /// Begin a Snapshot Isolation read/write transaction borrowed from `&self`.
    pub fn begin_txn(&self) -> Transaction<'_> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        Transaction {
            db: self,
            inner: TxnState::new(snapshot),
        }
    }

    /// Begin an owned Snapshot Isolation read/write transaction holding `Arc<Database>`.
    pub fn begin_owned_txn(self: &Arc<Self>) -> OwnedTransaction {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        OwnedTransaction {
            db: Arc::clone(self),
            inner: TxnState::new(snapshot),
        }
    }

    /// Storage-native DBSP MVCC delta extraction over `(from_ts, to_ts]`.
    pub fn diff_zset(
        &self,
        table_id: TableId,
        from_ts: u64,
        to_ts: u64,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowZSetBatch>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        diff_zset_batches(
            &self.bp,
            &self.txn_mgr,
            &handle,
            from_ts,
            to_ts,
            projection,
            include_row_id,
        )
    }

    /// Extract a historical point-in-time table snapshot at `at_ts` as columnar `ArrowZSetBatch`es.
    pub fn snapshot_zset(
        &self,
        table_id: TableId,
        at_ts: u64,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowZSetBatch>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        self.snapshot_zset_locked(table_id, at_ts, projection, include_row_id)
    }

    fn snapshot_zset_locked(
        &self,
        table_id: TableId,
        at_ts: u64,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowZSetBatch>> {
        let handle = self.get_table_handle(table_id)?;
        let snap = self.txn_mgr.snapshot_at(at_ts);
        let batches = scan_arrow_batches_with_sweeper(
            &self.bp,
            &self.txn_mgr,
            &handle,
            RowId(0)..RowId(u64::MAX),
            projection,
            include_row_id,
            true, // Always project zero-copy `_weight` Int64Array from PAX leaf
            &snap,
            Some(&self.hint_sweeper),
        )?;

        let mut out = Vec::with_capacity(batches.len());
        let weight_col_idx = usize::from(include_row_id);
        for b in batches {
            let visible = b.filter_visible()?;
            if visible.num_rows() == 0 {
                continue;
            }
            let weights = visible
                .column(weight_col_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            let keep_cols: Vec<usize> = (0..visible.num_columns())
                .filter(|&i| i != weight_col_idx)
                .collect();
            let data_batch = visible.project(&keep_cols)?;
            out.push(ArrowZSetBatch::new(data_batch, weights)?);
        }
        Ok(out)
    }

    fn validate_view(
        &self,
        table_id: TableId,
        predicate: Option<&ColumnPredicate>,
        columns: impl IntoIterator<Item = usize>,
    ) -> Result<TableSchema> {
        let schema = self.table_schema(table_id)?;
        for column in columns {
            if column >= schema.columns.len() {
                return Err(Error::InvalidSchema(format!(
                    "view column {column} is out of bounds"
                )));
            }
        }
        if let Some(predicate) = predicate {
            let empty = RecordBatch::new_empty(schema.to_arrow_schema(None, false, false));
            predicate.eval(&empty)?;
        }
        Ok(schema)
    }

    /// Register and seed a live DBSP Incremental Distinct Materialized View.
    pub fn register_distinct_view(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        projection: Option<Vec<usize>>,
    ) -> Result<Arc<DistinctView>> {
        self.register_distinct_view_with_names(name, table_id, predicate, projection, None)
    }

    pub(crate) fn register_distinct_view_with_names(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        projection: Option<Vec<usize>>,
        column_names: Option<Vec<String>>,
    ) -> Result<Arc<DistinctView>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_lock = self.commit_ddl_gate.write().unwrap();
        let schema = self.validate_view(
            table_id,
            predicate.as_ref(),
            projection.iter().flatten().copied(),
        )?;
        let mut view = DistinctView::new(name, table_id, predicate, projection);
        if view.projection.is_none() {
            view.full_projection = Some((0..schema.columns.len()).collect());
        }
        if let (Some(names), Some(projection)) = (&column_names, view.bound_projection())
            && names.len() != projection.len()
        {
            return Err(Error::SqlExec(
                "source schema changed while creating the materialized view".into(),
            ));
        }
        view.sql_column_names = column_names;
        let view = Arc::new(view);
        let cur_ts = self.latest_commit_ts();
        if cur_ts > 0 {
            for batch in self.snapshot_zset_locked(table_id, cur_ts, None, false)? {
                view.apply_delta(&batch)?;
            }
        }
        self.views.register_distinct(Arc::clone(&view));
        Ok(view)
    }

    /// Register and seed a live DBSP Incremental Group-By Materialized View.
    pub fn register_group_by_view(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        group_cols: Vec<usize>,
        specs: Vec<AggSpec>,
    ) -> Result<Arc<GroupByView>> {
        self.register_group_by_view_with_names(name, table_id, predicate, group_cols, specs, None)
    }

    pub(crate) fn register_group_by_view_with_names(
        &self,
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        group_cols: Vec<usize>,
        specs: Vec<AggSpec>,
        column_names: Option<Vec<String>>,
    ) -> Result<Arc<GroupByView>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_lock = self.commit_ddl_gate.write().unwrap();
        let aggregate_columns = specs.iter().filter_map(AggSpec::column);
        self.validate_view(
            table_id,
            predicate.as_ref(),
            group_cols.iter().copied().chain(aggregate_columns),
        )?;
        let mut view = GroupByView::new(name, table_id, predicate, group_cols, specs);
        view.sql_column_names = column_names;
        let view = Arc::new(view);
        let cur_ts = self.latest_commit_ts();
        if cur_ts > 0 {
            view.apply_batches(&self.snapshot_zset_locked(table_id, cur_ts, None, false)?)?;
        }
        self.views.register_group_by(Arc::clone(&view));
        Ok(view)
    }

    /// Register and seed a live DBSP Incremental Equi-Join Materialized View across two tables.
    pub fn register_join_view(
        &self,
        name: impl Into<String>,
        left_table_id: TableId,
        left_key_col: usize,
        right_table_id: TableId,
        right_key_col: usize,
    ) -> Result<Arc<JoinView>> {
        self.register_join_view_with_names(
            name,
            (left_table_id, left_key_col),
            (right_table_id, right_key_col),
            None,
            None,
        )
    }

    pub(crate) fn register_join_view_with_names(
        &self,
        name: impl Into<String>,
        left: (TableId, usize),
        right: (TableId, usize),
        column_names: Option<Vec<String>>,
        map_key: Option<JoinKeyTransform>,
    ) -> Result<Arc<JoinView>> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _commit_lock = self.commit_ddl_gate.write().unwrap();
        let (left_table_id, left_key_col) = left;
        let (right_table_id, right_key_col) = right;
        let left_schema = self.validate_view(left_table_id, None, [left_key_col])?;
        let right_schema = self.validate_view(right_table_id, None, [right_key_col])?;
        if let Some(names) = &column_names
            && names.len() != left_schema.columns.len() + right_schema.columns.len()
        {
            return Err(Error::SqlExec(
                "source schema changed while creating the materialized view".into(),
            ));
        }
        let mut view = JoinView::new(
            name,
            left_table_id,
            left_key_col,
            right_table_id,
            right_key_col,
        );
        view.source_projections = Some([
            (0..left_schema.columns.len()).collect(),
            (0..right_schema.columns.len()).collect(),
        ]);
        view.sql_column_names = column_names;
        view.map_key = map_key;
        let view = Arc::new(view);
        let cur_ts = self.latest_commit_ts();
        if cur_ts > 0 {
            for batch in self.snapshot_zset_locked(left_table_id, cur_ts, None, false)? {
                view.apply_deltas(Some(&batch), None)?;
            }
            for batch in self.snapshot_zset_locked(right_table_id, cur_ts, None, false)? {
                view.apply_deltas(None, Some(&batch))?;
            }
        }
        self.views.register_join(Arc::clone(&view));
        Ok(view)
    }

    /// Vacuum dead MVCC versions, compact fragmented PAX leaf pages, stamp committed hint bits,
    /// and prune dead secondary index entries for a table.
    pub fn vacuum(&self, table_id: TableId) -> Result<VacuumStats> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let handle = self.get_table_handle(table_id)?;
        let mut stats =
            vacuum_table_with_sweeper(&self.bp, &self.txn_mgr, &handle, Some(&self.hint_sweeper))?;

        let indexes = self.table_index_handles(table_id);
        for index in indexes {
            let leaves = collect_index_leaf_pages(&self.bp, &index)?;
            let mut dead_keys = Vec::new();
            for leaf_id in leaves {
                let entries = snapshot_index_leaf_entries(&self.bp, &index, leaf_id)?;
                for entry in entries {
                    let rid = decode_entry_row_id(&entry)?;
                    let prefix = strip_row_id(&entry);
                    if !row_has_live_key(
                        &self.bp,
                        &handle,
                        rid,
                        &index.def.column_indices,
                        prefix,
                    )? {
                        dead_keys.push(entry);
                    }
                }
            }
            stats.index_entries_reclaimed += prune_index_entries(&self.bp, &index, &dead_keys)?;
        }

        Ok(stats)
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
    pub fn checkpoint(&self) -> Result<Lsn> {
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
        self.persist_catalog()?;
        self.wal.flush_sync()?;
        self.bp.flush_all()?;

        let (next_txn_id, next_commit_ts, committed_txns, aborted_txns) =
            self.txn_mgr.checkpoint_snapshot();
        let oldest_active = self.txn_mgr.oldest_active_read_ts();
        let no_active_txns = oldest_active >= next_commit_ts;

        let approx_lsn = Lsn(self.wal.current_lsn().0 + 1);
        let ck_record = WalRecord::Checkpoint {
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            committed_txns,
            aborted_txns,
        };

        let (next_page_id, free_list_head) = self.disk.alloc_state();
        let (next_table_id, next_index_id) = {
            let cat = self.catalog.read().unwrap();
            (cat.next_table_id, cat.next_index_id)
        };
        let meta = MetaPageData {
            page_size: self.config.page_size as u32,
            next_page_id,
            free_list_head,
            catalog_page_id: PageId::CATALOG,
            next_table_id,
            next_index_id,
            checkpoint_lsn: approx_lsn,
            next_txn_id,
            next_commit_ts,
            lsn: Lsn(approx_lsn.0 + 1),
        };
        let mut meta_buf = PageBuf::new(self.config.page_size);
        meta_buf.with_mut(|b| meta.write_to(b));
        let image = meta_buf.to_vec();

        let ck_lsn = if no_active_txns {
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

    /// Execute the 3-stage group commit pipeline:
    /// 1. Stage 1 (`commit_assign_lock`): reserve monotonic `commit_ts` and append `TxnCommit`.
    /// 2. Stage 2 (unlocked when group commit is enabled): durable WAL `fdatasync` epoch.
    /// 3. Stage 3 (`commit_publish_state`): publish `Committed` and apply DBSP views in strict `commit_ts` order.
    fn execute_commit_stages(
        &self,
        txn_id: TxnId,
        serialize_sync: bool,
        apply_views: impl FnOnce(),
    ) -> Result<u64> {
        let mut assign_guard = Some(self.commit_assign_lock.lock().unwrap());
        let commit_ts = self.txn_mgr.reserve_commit_ts(txn_id)?;
        let mut slot_guard = CommitSlotGuard {
            db: self,
            txn_id,
            commit_ts,
            resolved: false,
        };
        let lsn = match self
            .wal
            .append(txn_id, WalRecord::TxnCommit { txn_id, commit_ts })
        {
            Ok(lsn) => lsn,
            Err(err) => {
                drop(assign_guard.take());
                slot_guard.finish_err();
                return Err(err);
            }
        };

        if !serialize_sync {
            drop(assign_guard.take());
        }

        if let Err(err) = self.wal.flush_up_to(lsn) {
            drop(assign_guard.take());
            slot_guard.finish_err();
            return Err(err);
        }

        slot_guard.finish_ok(lsn, apply_views);
        drop(assign_guard);
        Ok(commit_ts)
    }
}

struct CommitSlotGuard<'a> {
    db: &'a Database,
    txn_id: TxnId,
    commit_ts: u64,
    resolved: bool,
}

impl CommitSlotGuard<'_> {
    fn finish_ok(&mut self, lsn: Lsn, apply_views: impl FnOnce()) {
        let mut pub_st = self.db.commit_publish_state.lock().unwrap();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.commit_publish_cv.wait(pub_st).unwrap();
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);
        self.db
            .txn_mgr
            .publish_commit(self.txn_id, self.commit_ts, lsn);
        apply_views();
        pub_st.next_publish_ts = self.commit_ts + 1;
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
    }

    fn finish_err(&mut self) {
        if self.resolved {
            return;
        }
        let mut pub_st = self.db.commit_publish_state.lock().unwrap();
        while pub_st.next_publish_ts < self.commit_ts {
            pub_st = self.db.commit_publish_cv.wait(pub_st).unwrap();
        }
        debug_assert_eq!(pub_st.next_publish_ts, self.commit_ts);
        self.db
            .txn_mgr
            .abort_committing(self.txn_id, self.commit_ts);
        pub_st.next_publish_ts = self.commit_ts + 1;
        self.resolved = true;
        self.db.commit_publish_cv.notify_all();
    }
}

impl Drop for CommitSlotGuard<'_> {
    fn drop(&mut self) {
        if !self.resolved {
            self.finish_err();
        }
    }
}

fn stored_page_size(data: &Path, wal: &Path) -> Result<usize> {
    let read_disk_meta = || -> Result<usize> {
        let mut file = File::open(data)?;
        let mut prefix = [0; 88];
        file.read_exact(&mut prefix)?;
        let page_size = u32::from_le_bytes(prefix[44..48].try_into().unwrap()) as usize;
        validate_page_size(page_size)?;
        let mut page = vec![0; page_size];
        page[..prefix.len()].copy_from_slice(&prefix);
        file.read_exact(&mut page[prefix.len()..])?;
        MetaPageData::read_from(&page)?;
        Ok(page_size)
    };
    match read_disk_meta() {
        Ok(size) => Ok(size),
        Err(disk_error) => {
            let (frames, _) = WalManager::inspect_file(wal).map_err(|_| disk_error)?;
            checkpoint_meta(&frames)?
                .map(|(_, meta)| meta.page_size as usize)
                .ok_or_else(|| Error::CorruptPage {
                    page_id: PageId::META,
                    reason: "no valid checkpoint backup for the meta page".into(),
                })
        }
    }
}

/// Descend to the rightmost leaf of a B+ tree to recover the highest existing `RowId`.
fn find_max_row_id_in_tree(bp: &BufferPool, root: PageId) -> Result<u64> {
    let mut cur = root;
    loop {
        let guard = bp.fetch_read(cur)?;
        let hdr = PageHeader::read_from(&guard, Some(cur))?;
        match hdr.page_type {
            PageType::PaxLeaf => {
                let leaf = PaxLeafRef::new(&guard)?;
                let occ = leaf.occupancy_bitmap();
                let rids = leaf.row_ids();
                let cap = leaf.slot_capacity();
                let mut mx = 0u64;
                for (wi, &w) in occ.iter().enumerate() {
                    let mut word = w;
                    let base = wi * 64;
                    while word != 0 {
                        let s = base + word.trailing_zeros() as usize;
                        if s < cap && rids[s] > mx {
                            mx = rids[s];
                        }
                        word &= word - 1;
                    }
                }
                return Ok(mx);
            }
            PageType::BTreeInternal => {
                let internal = BTreeInternalRef::new(&guard)?;
                let next = internal.find_child(RowId(u64::MAX));
                drop(guard);
                cur = next;
            }
            _ => return Ok(0),
        }
    }
}

struct TxnState {
    snapshot: Snapshot,
    finished: bool,
    written_rows: HashSet<(TableId, RowId)>,
    written_leaf_pages: HashSet<PageId>,
    inserted_rows: HashSet<(TableId, RowId)>,
    written_index_entries: Vec<(IndexId, TableId, RowId, Vec<u8>)>,
    pending_deltas: HashMap<TableId, Vec<(Vec<Value>, Weight)>>,
    abort_only: bool,
}

impl TxnState {
    fn new(snapshot: Snapshot) -> Self {
        Self {
            snapshot,
            finished: false,
            written_rows: HashSet::new(),
            written_leaf_pages: HashSet::new(),
            inserted_rows: HashSet::new(),
            written_index_entries: Vec::new(),
            pending_deltas: HashMap::new(),
            abort_only: false,
        }
    }

    fn ensure_active(&self) -> Result<()> {
        if self.finished {
            Err(Error::TxnNotActive(self.snapshot.own_txn_id))
        } else if self.abort_only {
            Err(Error::TxnNeedsAbort(self.snapshot.own_txn_id))
        } else {
            Ok(())
        }
    }

    fn write_row<T>(
        &mut self,
        db: &Database,
        table: &TableHandle,
        row_id: RowId,
        write: impl FnOnce(&Database, &Snapshot) -> Result<T>,
    ) -> Result<T> {
        self.written_rows.insert((table.table_id, row_id));
        let result = write(db, &self.snapshot);
        if matches!(&result, Err(err) if !matches!(
            err, Error::WriteConflict { .. }
                | Error::InvalidSchema(_)
                | Error::TypeMismatch { .. }
                | Error::NotNullViolation { .. }
                | Error::UniqueViolation { .. }
                | Error::IndexKeyTooLarge { .. }
        )) {
            self.abort_only = true;
        }
        result
    }

    /// Check whether `prefix` conflicts with any visible or concurrent row in unique `index`.
    /// Returns `Ok(Some(row_id))` on visible conflict, `Err(WriteConflict)` on concurrent conflict,
    /// or `Ok(None)` if clear.
    fn check_unique_prefix(
        &self,
        db: &Database,
        table: &TableHandle,
        index: &IndexHandle,
        prefix: &[u8],
        exclude_row_id: Option<RowId>,
    ) -> Result<Option<RowId>> {
        let candidates = index_lookup_prefix(&db.bp, index, prefix)?;
        let mut concurrent: Option<(RowId, TxnId)> = None;
        let mut seen = HashSet::new();
        for rid in candidates {
            if Some(rid) == exclude_row_id || !seen.insert(rid) {
                continue;
            }
            match check_row_unique_conflict(
                &db.bp,
                &db.txn_mgr,
                table,
                rid,
                &index.def.column_indices,
                prefix,
                &self.snapshot,
            )? {
                UniqueCheckOutcome::VisibleConflict(conflict_rid) => {
                    return Ok(Some(conflict_rid));
                }
                UniqueCheckOutcome::ConcurrentConflict { row_id, holder } => {
                    concurrent = Some((row_id, holder));
                }
                UniqueCheckOutcome::NoConflict => {}
            }
        }
        if let Some((row_id, holder)) = concurrent {
            return Err(Error::WriteConflict {
                row_id: row_id.0,
                holder,
            });
        }
        Ok(None)
    }

    fn insert_weighted(
        &mut self,
        db: &Database,
        table_id: TableId,
        values: Vec<Value>,
        weight: Weight,
    ) -> Result<RowId> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        if weight == 0 {
            return Err(Error::InvalidConfig(
                "Z-set insert weight cannot be 0".into(),
            ));
        }
        let handle = db.get_table_handle(table_id)?;
        let schema = handle.schema_snapshot();
        schema.validate_row(&values)?;

        let indexes = db.table_index_handles(table_id);
        let row_id = handle.allocate_row_id();
        let page_size = db.config.page_size;

        // Pre-encode all index entries cleanly before any storage mutation.
        let mut prepared_entries = Vec::with_capacity(indexes.len());
        let mut has_unique = false;
        for idx in &indexes {
            if idx.def.unique {
                has_unique = true;
            }
            let entry = encode_row_index_entry(&values, &idx.def.column_indices, row_id, page_size)?;
            let has_null = row_key_has_null(&values, &idx.def.column_indices);
            prepared_entries.push((Arc::clone(idx), entry, has_null));
        }

        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());
        if has_unique {
            for (idx, entry, has_null) in &prepared_entries {
                if idx.def.unique && !*has_null {
                    let prefix = strip_row_id(entry);
                    if self
                        .check_unique_prefix(db, &handle, idx, prefix, None)?
                        .is_some()
                    {
                        return Err(Error::UniqueViolation {
                            index: idx.def.name.clone(),
                            table: schema.name.clone(),
                        });
                    }
                }
            }
        }

        let inserted_page = self.write_row(db, &handle, row_id, |db, snap| {
            let outcome = insert_row(
                &db.bp,
                &db.txn_mgr,
                &handle,
                row_id,
                weight,
                &values,
                snap.own_txn_id,
            )?;
            let mut catalog_dirty = outcome.root_changed;
            for (idx, entry, _) in &prepared_entries {
                let idx_out = index_insert(&db.bp, idx, entry)?;
                catalog_dirty |= idx_out.root_changed;
            }
            if catalog_dirty {
                db.persist_catalog()?;
            }
            Ok(outcome.page_id)
        })?;
        self.written_leaf_pages.insert(inserted_page);
        self.inserted_rows.insert((table_id, row_id));
        for (idx, entry, _) in prepared_entries {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((values, weight));
        Ok(row_id)
    }

    fn get_projected(
        &self,
        db: &Database,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        point_get_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            row_id,
            projection,
            &self.snapshot,
            Some(&db.hint_sweeper),
        )
    }

    fn update(
        &mut self,
        db: &Database,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let indexes = db.table_index_handles(table_id);

        if indexes.is_empty() {
            let outcome = self.write_row(db, &handle, row_id, |db, snap| {
                let result = update_row(&db.bp, &db.txn_mgr, &handle, row_id, updates, snap)?;
                if result.as_ref().is_some_and(|update| update.root_changed) {
                    db.persist_catalog()?;
                }
                Ok(result)
            })?;
            let Some(outcome) = outcome else {
                return Ok(false);
            };
            self.written_leaf_pages.insert(outcome.page_id);
            let deltas = self.pending_deltas.entry(table_id).or_default();
            deltas.push((outcome.old_values, -outcome.weight));
            deltas.push((outcome.new_values, outcome.weight));
            return Ok(true);
        }

        let schema = handle.schema_snapshot();
        for &(col_idx, ref val) in updates {
            if col_idx >= schema.columns.len() {
                return Err(Error::InvalidSchema(format!(
                    "column index {col_idx} out of bounds"
                )));
            }
            val.validate_for_column(&schema.columns[col_idx])?;
        }

        let has_unique = indexes.iter().any(|idx| idx.def.unique);
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());

        let Some(existing) = point_get(
            &db.bp,
            &db.txn_mgr,
            &handle,
            row_id,
            None,
            &self.snapshot,
        )?
        else {
            return Ok(false);
        };
        let mut new_vals = existing.values.clone();
        for &(col_idx, ref val) in updates {
            new_vals[col_idx] = val.clone();
        }

        // Only update indexes whose indexed columns actually changed (HOT-like skip).
        let page_size = db.config.page_size;
        let mut changed_indexes = Vec::new();
        for idx in &indexes {
            let old_prefix = encode_row_key_prefix(&existing.values, &idx.def.column_indices);
            let new_prefix = encode_row_key_prefix(&new_vals, &idx.def.column_indices);
            if old_prefix != new_prefix {
                let entry =
                    encode_row_index_entry(&new_vals, &idx.def.column_indices, row_id, page_size)?;
                let has_null = row_key_has_null(&new_vals, &idx.def.column_indices);
                changed_indexes.push((Arc::clone(idx), entry, has_null));
            }
        }

        for (idx, entry, has_null) in &changed_indexes {
            if idx.def.unique && !*has_null {
                let prefix = strip_row_id(entry);
                if self
                    .check_unique_prefix(db, &handle, idx, prefix, Some(row_id))?
                    .is_some()
                {
                    return Err(Error::UniqueViolation {
                        index: idx.def.name.clone(),
                        table: schema.name.clone(),
                    });
                }
            }
        }

        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            let result = update_row(&db.bp, &db.txn_mgr, &handle, row_id, updates, snap)?;
            if let Some(ref upd) = result {
                let mut catalog_dirty = upd.root_changed;
                for (idx, entry, _) in &changed_indexes {
                    let idx_out = index_insert(&db.bp, idx, entry)?;
                    catalog_dirty |= idx_out.root_changed;
                }
                if catalog_dirty {
                    db.persist_catalog()?;
                }
            }
            Ok(result)
        })?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.written_leaf_pages.insert(outcome.page_id);
        for (idx, entry, _) in changed_indexes {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        let deltas = self.pending_deltas.entry(table_id).or_default();
        deltas.push((outcome.old_values, -outcome.weight));
        deltas.push((outcome.new_values, outcome.weight));
        Ok(true)
    }

    fn add_weight(
        &mut self,
        db: &Database,
        table_id: TableId,
        row_id: RowId,
        delta_w: Weight,
    ) -> Result<Option<Weight>> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            let result = add_weight(&db.bp, &db.txn_mgr, &handle, row_id, delta_w, snap)?;
            if result.as_ref().is_some_and(|update| update.root_changed) {
                db.persist_catalog()?;
            }
            Ok(result)
        })?;
        let Some(outcome) = outcome else {
            return Ok(None);
        };
        self.written_leaf_pages.insert(outcome.page_id);
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((outcome.values, delta_w));
        Ok(Some(outcome.new_weight))
    }

    fn delete(&mut self, db: &Database, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let handle = db.get_table_handle(table_id)?;
        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            delete_row(&db.bp, &db.txn_mgr, &handle, row_id, snap)
        })?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((outcome.old_values, -outcome.old_weight));
        Ok(true)
    }

    fn scan_arrow(
        &self,
        db: &Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        scan_arrow_batches_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            include_weight,
            &self.snapshot,
            Some(&db.hint_sweeper),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_arrow_streaming(
        &self,
        db: &Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
        scan_arrow_batches_streaming_with_sweeper(
            &db.bp,
            &db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            include_weight,
            &self.snapshot,
            Some(&db.hint_sweeper),
            on_batch,
        )
    }

    fn index_scan_range(
        &self,
        db: &Database,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let index = db.get_index_handle(index_id)?;
        index_scan_range(&db.bp, &index, lower, upper, on_row_id)
    }

    fn index_get(&self, db: &Database, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        self.ensure_active()?;
        let index = db.get_index_handle(index_id)?;
        let prefix = encode_key_prefix(key_values);
        index_lookup_prefix(&db.bp, &index, &prefix)
    }

    fn find_unique_conflict(
        &self,
        db: &Database,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.ensure_active()?;
        if key_values.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(None);
        }
        let index = db.get_index_handle(index_id)?;
        let table = db.get_table_handle(index.table_id())?;
        let prefix = encode_key_prefix(key_values);
        self.check_unique_prefix(db, &table, &index, &prefix, None)
    }

    fn build_arrow_deltas(&self, db: &Database) -> Result<HashMap<TableId, ArrowZSetBatch>> {
        let mut arrow_deltas = HashMap::new();
        for (&tid, rows) in &self.pending_deltas {
            if rows.is_empty() {
                continue;
            }
            let schema = db.table_schema(tid)?;
            let mut normalized = rows.clone();
            for (values, _) in &mut normalized {
                if values.len() < schema.columns.len() {
                    values.extend(
                        schema.columns[values.len()..]
                            .iter()
                            .map(|column| column.default.clone().unwrap_or(Value::Null)),
                    );
                }
            }
            let batch = ArrowZSetBatch::from_weighted_rows(&schema, &normalized)?;
            arrow_deltas.insert(tid, batch);
        }
        Ok(arrow_deltas)
    }

    fn commit(&mut self, db: &Database) -> Result<u64> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let _ddl_gate = db.commit_ddl_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        let serialize_sync = !db.config.group_commit.enabled;

        let has_subscribed_views = !self.pending_deltas.is_empty()
            && db
                .views
                .has_views_for_any(self.pending_deltas.keys().copied());

        let commit_ts = if !has_subscribed_views {
            db.execute_commit_stages(txn_id, serialize_sync, || {})?
        } else {
            let arrow_deltas = self.build_arrow_deltas(db)?;
            if serialize_sync {
                let _fallback = db.group_by_fallback_lock.lock().unwrap();
                db.views
                    .commit_deltas_with_publish(&arrow_deltas, |apply_views| {
                        db.execute_commit_stages(txn_id, true, apply_views)
                    })?
            } else if let Some(prepared) = db.views.prepare_for_group_commit(&arrow_deltas)? {
                db.execute_commit_stages(txn_id, false, || prepared.apply())?
            } else {
                // Near i64::MIN/i64::MAX on a checked GroupByView: serialize exact overflow
                // validation before appending TxnCommit to WAL.
                let _fallback = db.group_by_fallback_lock.lock().unwrap();
                db.views
                    .commit_deltas_with_publish(&arrow_deltas, |apply_views| {
                        db.execute_commit_stages(txn_id, false, apply_views)
                    })?
            }
        };

        self.finished = true;
        self.pending_deltas.clear();
        if !self.written_leaf_pages.is_empty() {
            db.hint_sweeper
                .enqueue_pages(self.written_leaf_pages.drain());
        }
        Ok(commit_ts)
    }

    fn abort_internal(&mut self, db: &Database) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.written_leaf_pages.clear();
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        db.txn_mgr.abort(txn_id, &db.wal)?;
        for (table_id, row_id) in self.written_rows.drain() {
            let handle = db.get_table_handle(table_id)?;
            undo_row(&db.bp, &handle, row_id, txn_id)?;
        }
        for (index_id, table_id, row_id, key) in self.written_index_entries.drain(..) {
            if self.inserted_rows.contains(&(table_id, row_id))
                && let Ok(index) = db.get_index_handle(index_id)
            {
                let _ = index_delete(&db.bp, &index, &key);
            }
        }
        self.inserted_rows.clear();
        self.pending_deltas.clear();
        Ok(())
    }
}

/// Snapshot Isolation read/write transaction handle. Automatically aborts on `Drop` if uncommitted.
pub struct Transaction<'db> {
    db: &'db Database,
    inner: TxnState,
}

impl<'db> Transaction<'db> {
    #[inline]
    pub fn txn_id(&self) -> TxnId {
        self.inner.snapshot.own_txn_id
    }

    #[inline]
    pub fn read_ts(&self) -> u64 {
        self.inner.snapshot.read_ts
    }

    /// Insert a new row (weight = +1) and return its stable clustered `RowId`.
    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.insert_weighted(table_id, values, 1)
    }

    /// Insert a weighted row (weight must be non-zero).
    pub fn insert_weighted(
        &mut self,
        table_id: TableId,
        values: Vec<Value>,
        weight: Weight,
    ) -> Result<RowId> {
        self.inner.insert_weighted(self.db, table_id, values, weight)
    }

    /// Point lookup by stable `RowId`.
    pub fn get(&self, table_id: TableId, row_id: RowId) -> Result<Option<Row>> {
        self.get_projected(table_id, row_id, None)
    }

    /// Projected point lookup reading only the requested column indices.
    pub fn get_projected(
        &self,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.inner
            .get_projected(self.db, table_id, row_id, projection)
    }

    /// Point update of one or more columns on `row_id`.
    /// Returns `Ok(true)` if the row existed and was updated, `Ok(false)` if not visible,
    /// or `Err(Error::WriteConflict)` on concurrent write-write conflict.
    pub fn update(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.inner.update(self.db, table_id, row_id, updates)
    }

    /// Adjust the signed DBSP Z-set multiplicity of `row_id` by `delta_w`.
    /// Automatically deletes the row when net weight reaches `0`.
    pub fn add_weight(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        delta_w: Weight,
    ) -> Result<Option<Weight>> {
        self.inner.add_weight(self.db, table_id, row_id, delta_w)
    }

    /// Logically delete `row_id` under MVCC without moving data.
    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(self.db, table_id, row_id)
    }

    /// Apache Arrow vectorized scan of visible rows over `range`.
    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner.scan_arrow(
            self.db,
            table_id,
            range,
            projection,
            include_row_id,
            include_weight,
        )
    }

    /// Streaming leaf-by-leaf Arrow scan over `range`; return `Ok(false)` to stop early.
    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.inner.scan_arrow_streaming(
            self.db,
            table_id,
            range,
            projection,
            include_row_id,
            include_weight,
            on_batch,
        )
    }

    /// Full-table Arrow vectorized scan.
    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false, false)
    }

    /// Stream candidate `RowId`s from a secondary index within encoded byte bounds `[lower, upper)`.
    /// Callers must verify MVCC visibility (and recheck predicates) via `get` / `get_projected`.
    pub fn index_scan_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.inner
            .index_scan_range(self.db, index_id, lower, upper, on_row_id)
    }

    /// Lookup candidate `RowId`s matching an exact key (or leading prefix) in a secondary index.
    pub fn index_get(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        self.inner.index_get(self.db, index_id, key_values)
    }

    /// Check whether a unique index already has a visible conflicting row for `key_values`.
    pub fn find_unique_conflict(
        &self,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.inner
            .find_unique_conflict(self.db, index_id, key_values)
    }

    /// Commit the transaction durably to WAL and dispatch consolidated `ArrowZSetBatch` deltas
    /// to all registered DBSP materialized views in commit timestamp order.
    pub fn commit(mut self) -> Result<u64> {
        self.inner.commit(self.db)
    }

    /// Abort the transaction, immediately undoing all in-page writes and logging `TxnAbort`.
    pub fn abort(mut self) -> Result<()> {
        self.inner.abort_internal(self.db)
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.inner.finished {
            let _ = self.inner.abort_internal(self.db);
        }
    }
}

/// Owned Snapshot Isolation transaction handle holding `Arc<Database>` (for stateful sessions).
/// Automatically aborts on `Drop` if uncommitted.
pub struct OwnedTransaction {
    db: Arc<Database>,
    inner: TxnState,
}

impl OwnedTransaction {
    pub(crate) fn ensure_active(&self) -> Result<()> {
        self.inner.ensure_active()
    }

    pub(crate) fn write_statement<T>(
        &mut self,
        execute: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let delta_count = |txn: &TxnState| txn.pending_deltas.values().map(Vec::len).sum::<usize>();
        let before = delta_count(&self.inner);
        let result = execute(self);
        // Every successful row mutation has a pending delta, including repeated
        // writes to the same RowId. An incomplete storage write marks itself.
        if result.is_err() && delta_count(&self.inner) != before {
            self.inner.abort_only = true;
        }
        result
    }

    #[inline]
    pub fn txn_id(&self) -> TxnId {
        self.inner.snapshot.own_txn_id
    }

    #[inline]
    pub fn read_ts(&self) -> u64 {
        self.inner.snapshot.read_ts
    }

    #[inline]
    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.insert_weighted(table_id, values, 1)
    }

    pub fn insert_weighted(
        &mut self,
        table_id: TableId,
        values: Vec<Value>,
        weight: Weight,
    ) -> Result<RowId> {
        self.inner
            .insert_weighted(&self.db, table_id, values, weight)
    }

    pub fn get(&self, table_id: TableId, row_id: RowId) -> Result<Option<Row>> {
        self.get_projected(table_id, row_id, None)
    }

    pub fn get_projected(
        &self,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.inner
            .get_projected(&self.db, table_id, row_id, projection)
    }

    pub fn update(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.inner.update(&self.db, table_id, row_id, updates)
    }

    pub fn add_weight(
        &mut self,
        table_id: TableId,
        row_id: RowId,
        delta_w: Weight,
    ) -> Result<Option<Weight>> {
        self.inner.add_weight(&self.db, table_id, row_id, delta_w)
    }

    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(&self.db, table_id, row_id)
    }

    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner.scan_arrow(
            &self.db,
            table_id,
            range,
            projection,
            include_row_id,
            include_weight,
        )
    }

    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        include_weight: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.inner.scan_arrow_streaming(
            &self.db,
            table_id,
            range,
            projection,
            include_row_id,
            include_weight,
            on_batch,
        )
    }

    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false, false)
    }

    pub fn index_scan_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.inner
            .index_scan_range(&self.db, index_id, lower, upper, on_row_id)
    }

    pub fn index_get(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        self.inner.index_get(&self.db, index_id, key_values)
    }

    pub fn find_unique_conflict(
        &self,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.inner
            .find_unique_conflict(&self.db, index_id, key_values)
    }

    pub fn commit(mut self) -> Result<u64> {
        self.inner.commit(&self.db)
    }

    pub fn abort(mut self) -> Result<()> {
        self.inner.abort_internal(&self.db)
    }

    /// Finish a read-only transaction without writing a WAL record.
    /// Falls back to normal abort if any writes were performed.
    pub fn finish_readonly(mut self) -> Result<()> {
        if self.inner.finished {
            return Ok(());
        }
        if !self.inner.written_rows.is_empty() {
            return self.inner.abort_internal(&self.db);
        }
        self.inner.finished = true;
        self.db.txn_mgr.finish_readonly(self.inner.snapshot.own_txn_id);
        Ok(())
    }
}

impl Drop for OwnedTransaction {
    fn drop(&mut self) {
        if !self.inner.finished {
            let _ = self.inner.abort_internal(&self.db);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_root_rejects_drop_before_logging_or_changing_catalog() {
        let dir = std::env::temp_dir().join(format!("fdb_drop_preflight_{}", std::process::id()));
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        let table_id = db
            .create_table(
                "items",
                vec![ColumnDef::new("x", crate::DataType::Int32, false)],
            )
            .unwrap();
        let root = db.get_table_handle(table_id).unwrap().root_page();
        let pin = db.bp.fetch_read(root).unwrap();
        let before = db.wal.current_lsn();
        assert!(matches!(db.drop_table("items"), Err(Error::PagePinned(id)) if id == root));
        assert_eq!(db.table_id("items").unwrap(), table_id);
        assert_eq!(db.wal.current_lsn(), before);
        drop(pin);
        db.drop_table("items").unwrap();
        db.checkpoint().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn drop_excludes_transaction_admission_until_catalog_removal() {
        let dir = std::env::temp_dir().join(format!("fdb_drop_admission_{}", std::process::id()));
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        db.create_table(
            "items",
            vec![ColumnDef::new("x", crate::DataType::Int32, false)],
        )
        .unwrap();

        let excludes_admission = std::thread::scope(|scope| {
            // Park DROP before the catalog write, with its transaction check underneath
            // the admission gate. That is the interval in which the old shared gate
            // allowed either begin method to register a new transaction.
            let catalog = db.catalog.read().unwrap();
            let dropper = scope.spawn(|| db.drop_table("items"));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut drop_started = false;
            while std::time::Instant::now() < deadline {
                if db.catalog_persist_lock.try_lock().is_err() {
                    drop_started = true;
                    break;
                }
                std::thread::yield_now();
            }
            let excludes_admission = db.checkpoint_gate.try_read().is_err();
            drop(catalog);
            dropper.join().unwrap().unwrap();
            assert!(drop_started, "DROP did not reach the catalog update");
            excludes_admission
        });

        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
        assert!(excludes_admission);
    }
}
