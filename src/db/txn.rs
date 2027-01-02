use super::*;
use crate::btree::{NearbyRows, PointRead, point_get_within};
use crate::cdc::log::RecordingPolicy;
use crate::dbsp::step::{CommitSteps, StepLimitOverride};
use crate::exec::pipeline::scan::estimate_values_row_bytes;
use crate::exec::storage::KeyRange;
use crate::index::{NearbyKeys, OrderedKeys};
use crate::rights::{WritePolicies, WritePolicy};
use crate::sql::index_keys::IndexOrder;
use crate::storage::buffer_pool::LastLeaf;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;

impl Database {
    /// Whether a transaction other than `own` is active.
    pub(crate) fn has_txns_besides(&self, own: TxnId) -> bool {
        self.txn_mgr.has_active_except(&HashSet::from([own]))
    }

    /// Begin a Snapshot Isolation read/write transaction borrowed from `&self`.
    pub fn begin_txn(&self) -> Transaction<'_> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        Transaction {
            db: self,
            temp: None,
            inner: TxnState::new(snapshot, self.cdc.recording_policy()),
        }
    }

    /// Begin an owned Snapshot Isolation read/write transaction holding `Arc<Database>`.
    pub fn begin_owned_txn(self: &Arc<Self>) -> OwnedTransaction {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        OwnedTransaction {
            db: Arc::clone(self),
            temp: None,
            inner: TxnState::new(snapshot, self.cdc.recording_policy()),
        }
    }
}

use crate::sql::binder::AllowedKinds;
use crate::sql::temp_store::{SessionCatalog, SessionTempStore, TempTxnJournal};

/// Select once per row operation. Temp roots are published only in their live handles.
pub(super) struct RowStorage<'a> {
    db: &'a Database,
    temp: Option<&'a SessionTempStore>,
    bp: &'a BufferPool,
    txn_mgr: &'a TxnManager,
    sweeper: Option<&'a HintSweeper>,
    /// Whether system tables can be accessed.
    system: bool,
}
impl<'a> RowStorage<'a> {
    fn system(db: &'a Database) -> Self {
        Self {
            system: true,
            ..Self::new(db, None)
        }
    }

    pub(super) fn new(db: &'a Database, temp: Option<&'a SessionTempStore>) -> Self {
        match temp {
            Some(t) => Self {
                db,
                temp,
                bp: &t.bp,
                txn_mgr: &t.txn_mgr,
                sweeper: None,
                system: false,
            },
            None => Self {
                db,
                temp,
                bp: &db.bp,
                txn_mgr: &db.txn_mgr,
                sweeper: Some(&db.hint_sweeper),
                system: false,
            },
        }
    }
    fn get_table_handle(&self, id: TableId) -> Result<Arc<TableHandle>> {
        match self.temp {
            Some(t) => t.table(id),
            None if self.system => self.db.any_table_handle(id),
            None => self.db.get_table_handle(id),
        }
    }
    /// The table, if `txn` may change its rows.
    fn writable_table(&self, id: TableId, txn: &TxnState) -> Result<Arc<TableHandle>> {
        let table = self.get_table_handle(id)?;
        self.db.check_ownership(&table, txn.applier)?;
        Ok(table)
    }
    /// The table, if the snapshot of `txn` shows it completely.
    fn readable_table(&self, id: TableId, txn: &TxnState) -> Result<Arc<TableHandle>> {
        let table = self.get_table_handle(id)?;
        self.db
            .check_visible(&table, txn.snapshot.read_ts, txn.applier)?;
        Ok(table)
    }
    /// The index, if the snapshot of `txn` shows its table completely.
    fn readable_index(&self, id: IndexId, txn: &TxnState) -> Result<Arc<IndexHandle>> {
        let index = self.get_index_handle(id)?;
        self.readable_table(index.table_id(), txn)?;
        Ok(index)
    }
    fn table_index_handles(&self, id: TableId) -> Vec<Arc<IndexHandle>> {
        match self.temp {
            Some(t) => t.indexes(id).expect("live session table"),
            None => self.db.table_index_handles(id),
        }
    }
    fn get_index_handle(&self, id: IndexId) -> Result<Arc<IndexHandle>> {
        match self.temp {
            Some(t) => t.index(id),
            None => self.db.get_index_handle(id),
        }
    }
    /// The index, also if it is still being built.
    fn maintained_index(&self, id: IndexId) -> Result<Arc<IndexHandle>> {
        match self.temp {
            Some(t) => t.index(id),
            None => self.db.maintained_index(id),
        }
    }
    fn persist_catalog(&self) -> Result<()> {
        if self.temp.is_none() {
            self.db.persist_catalog()?;
        }
        Ok(())
    }
}

pub(super) struct TempTxn {
    store: Arc<SessionTempStore>,
    state: TxnState,
    ddl: TempTxnJournal,
}

impl TempTxn {
    /// End the temp side. Every step runs even when an earlier one fails, and the first
    /// error is returned: a failed free must not leave other undo work, or the permanent
    /// side, unfinished. The transaction is finished afterwards either way.
    fn finish(&mut self, commit: bool) -> Result<()> {
        if self.state.finished {
            return Ok(());
        }
        self.state.finished = true;
        let s = &self.store;
        let id = self.state.snapshot.own_txn_id;
        s.retry_deferred();
        let mut first = Ok(());
        if self.state.written_rows.is_empty() {
            s.txn_mgr.finish_readonly(id);
        } else if commit {
            first = s.txn_mgr.commit_local(id);
        } else {
            s.txn_mgr.abort_local(id);
        }
        let state = &mut self.state;
        // Restore the old roots before undoing writes: writes to replacement
        // trees disappeared with their pages, even if a RowId was reused.
        let ddl = self.ddl.finish_and_free(s, commit, || {
            let mut first = Ok(());
            if commit {
                return first;
            }
            for (tid, rows) in by_table(&mut state.written_rows) {
                if let Ok(table) = s.table(tid) {
                    first = first.and(undo_rows(&s.bp, &table, rows, id).map(drop));
                }
            }
            for (iid, tid, rid, key) in state.written_index_entries.drain(..) {
                if let (Ok(idx), Ok(table)) = (s.index(iid), s.table(tid)) {
                    let cols = &idx.def.column_indices;
                    let undone = row_has_live_key(&s.bp, &table, rid, cols, strip_row_id(&key))
                        .and_then(|live| {
                            if !live {
                                index_delete(&s.bp, &idx, &key)?;
                            }
                            Ok(())
                        });
                    first = first.and(undone);
                }
            }
            first
        });
        first.and(ddl)
    }
}

/// The rows that a transaction has changed in a recorded table.
#[derive(Default)]
struct DeltaSize {
    rows: u64,
    bytes: u64,
    largest_row: u64,
    columns: u64,
}

impl DeltaSize {
    fn add(&mut self, values: &[Value]) {
        let bytes = estimate_delta_row_bytes(values) as u64 + size_of::<Weight>() as u64;
        self.rows += 1;
        self.bytes += bytes;
        self.largest_row = self.largest_row.max(bytes);
        self.columns = values.len() as u64;
    }

    /// At most what `prepare_commit_deltas` makes of the rows, with the headers of the records. In
    /// memory a value takes at least as much as when it is encoded.
    fn bound(&self, config: &CdcConfig) -> u64 {
        // It halves a chunk only as long as that is larger than `wal_chunk_bytes`.
        let split_to = (config.wal_chunk_bytes.max(1) as u64 / (2 * self.largest_row)).max(1);
        let chunk_rows = split_to.min(config.wal_chunk_rows.max(1) as u64);
        let chunks = self.rows / chunk_rows + 1;
        self.bytes + chunks * (2 * RECORD_BYTES + 16 * self.columns)
    }
}

/// What the end of a transaction needs if its deltas take `deltas` bytes: once in the log and once
/// in the CDC log.
fn commit_need(deltas: u64) -> Need {
    Need {
        // Also a `TxnCommit`, and a `TxnAbort` after a failed sync.
        log: deltas + 4 * RECORD_BYTES,
        pages: 0,
        files: match deltas {
            0 => 0,
            _ => deltas + 2 * RECORD_BYTES,
        },
    }
}

/// What index entries with keys of these lengths need in the log. Each can move all offsets in its
/// leaf.
fn index_log_bytes(keys: impl Iterator<Item = usize>, page_size: usize) -> u64 {
    keys.map(|len| len as u64 + RECORD_BYTES + image_log_bytes(page_size))
        .sum()
}

/// What the columns of an update need in the log besides the row.
fn update_log_bytes(updates: &[(usize, Value)]) -> u64 {
    16 * updates.len() as u64
}

/// Take the rows out, for [`undo_rows`].
fn by_table(rows: &mut HashSet<(TableId, RowId)>) -> HashMap<TableId, Vec<RowId>> {
    let mut tables: HashMap<_, Vec<_>> = HashMap::new();
    for (table_id, row_id) in rows.drain() {
        tables.entry(table_id).or_default().push(row_id);
    }
    tables
}

pub(super) struct TxnState {
    pub(super) snapshot: Snapshot,
    pub(super) finished: bool,
    written_rows: HashSet<(TableId, RowId)>,
    /// Tables that this transaction has already reported to `TxnManager::mark_table_written`.
    written_tables: HashSet<TableId>,
    // Advisory commit candidates: a concurrent split may migrate our rows to a
    // sibling. Periodic resident sweeps recover those leaves after we commit.
    pub(super) written_leaf_pages: HashSet<PageId>,
    inserted_rows: HashSet<(TableId, RowId)>,
    written_index_entries: Vec<(IndexId, TableId, RowId, Vec<u8>)>,
    pub(super) pending_deltas: HashMap<TableId, Vec<(Vec<Value>, Weight)>>,
    /// Latched once from `CdcLog::recording_policy()` when this transaction began: determines
    /// per-table whether logical deltas are buffered and provides the transaction's CDC caps.
    /// Deliberately *not* re-read per mutation -- a partially recorded buffer for a table would
    /// be a silently wrong Z-set.
    recording_policy: Arc<RecordingPolicy>,
    /// Tables for which at least one mutation skipped buffering its logical delta because
    /// `!recording_policy.buffers(table_id)`. `commit` fails closed with `CdcConsumerRaced`
    /// only if one of these tables became watched in the meantime.
    pub(super) dropped_delta_tables: HashSet<TableId>,
    /// Total logical mutations produced by this transaction across all tables (watched or
    /// unwatched). Used by `OwnedTransaction::write_statement` to detect a partially applied
    /// statement.
    pub(super) mutated_rows: usize,
    /// Buffered logical delta rows for watched tables, bounded by `cdc.max_txn_delta_rows`.
    pub(super) buffered_delta_rows: usize,
    /// Approximate in-memory footprint of `pending_deltas`, bounded by
    /// `cdc.max_txn_delta_bytes`. Only accumulated for watched tables.
    pub(super) delta_bytes: usize,
    abort_only: bool,
    /// Room in the files for the end of the transaction, from its first write on. So a commit does
    /// not fail because the database is full. `None` without a limit.
    room: Option<Room>,
    /// What the commit will write for each recorded table, while there is a `room`.
    delta_sizes: HashMap<TableId, DeltaSize>,
    /// Set if the applier of this subscription runs the transaction. Its commit does not wait for
    /// a WAL sync, also if `sync_on_commit` is set.
    pub(super) applier: Option<SubscriptionId>,
    /// Set while a call with a user writes. Then every row is checked, and a table without a policy
    /// is refused (UP-13).
    policies: Option<Arc<WritePolicies>>,
    /// Set if the commit replaces the per-view and/or per-user time limits of views.
    view_step_limits: Option<StepLimitOverride>,
}

/// Wake the idle workers of synchronous views of these tables. They need about as long for that as a
/// whole commit of one row, so the writer does not wait for them but goes on (NU-5, N8a.2).
fn pre_wake_functions(db: &Database, tables: impl IntoIterator<Item = TableId>) {
    let runtime = db.udf_runtime();
    if runtime.is_enabled() && !runtime.config().poll.is_zero() {
        db.views.pre_wake_sync_views(tables);
    }
}

impl TxnState {
    pub(super) fn new(snapshot: Snapshot, recording_policy: Arc<RecordingPolicy>) -> Self {
        Self {
            snapshot,
            finished: false,
            written_rows: HashSet::new(),
            written_tables: HashSet::new(),
            written_leaf_pages: HashSet::new(),
            inserted_rows: HashSet::new(),
            written_index_entries: Vec::new(),
            pending_deltas: HashMap::new(),
            recording_policy,
            dropped_delta_tables: HashSet::new(),
            mutated_rows: 0,
            buffered_delta_rows: 0,
            delta_bytes: 0,
            abort_only: false,
            room: None,
            delta_sizes: HashMap::new(),
            applier: None,
            policies: None,
            view_step_limits: None,
        }
    }

    /// What the user of the current call may do with a table. `None` without a user.
    fn policy(&self, table_id: TableId) -> Result<Option<Arc<WritePolicy>>> {
        let Some(policies) = &self.policies else {
            return Ok(None);
        };
        let policy = policies.get(&table_id).cloned();
        // The table may be hidden, so the error does not name it.
        policy.map(Some).ok_or_else(|| Error::AccessDenied {
            action: "a write to another table".into(),
            relation: None,
        })
    }

    /// The row as this transaction sees it before a user changes it.
    fn row_to_check(
        &self,
        db: &RowStorage<'_>,
        table_id: TableId,
        row_id: RowId,
    ) -> Result<Option<Vec<Value>>> {
        let row = self.get_projected(db, table_id, row_id, None)?;
        Ok(row.map(|row| row.values))
    }

    /// Buffer one logical Z-set delta row for `table_id`, or record that it was deliberately
    /// dropped because `table_id` was unwatched when the transaction began.
    ///
    /// The single accounting point for `cdc.max_txn_delta_rows` / `cdc.max_txn_delta_bytes`. A
    /// breach fails the mutation that caused it -- pre-commit, so nothing is durable and nothing
    /// is published -- and marks the transaction abort-only: an `UPDATE` pushes a retraction and
    /// an insertion, so a half-pushed pair must never be allowed to reach `commit`.
    fn push_delta(&mut self, table_id: TableId, values: Vec<Value>, weight: Weight) -> Result<()> {
        self.mutated_rows += 1;
        if table_id.is_temp() {
            return Ok(());
        }
        if !self.recording_policy.buffers(table_id) {
            // Nothing can consume logical deltas for `table_id` in this transaction's latched
            // scope, so buffering a second copy of the row is pure overhead. `commit` re-checks
            // the live policy per table and fails closed only if `table_id` gained a consumer.
            self.dropped_delta_tables.insert(table_id);
            return Ok(());
        }
        self.buffered_delta_rows += 1;
        let max_rows = self.recording_policy.config.max_txn_delta_rows;
        if max_rows != 0 && self.buffered_delta_rows > max_rows {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered {} logical delta rows, which exceeds the {max_rows} row \
                 per-transaction limit (cdc.max_txn_delta_rows); split the transaction \
                 into smaller commits",
                self.buffered_delta_rows
            )));
        }
        let max_bytes = self.recording_policy.config.max_txn_delta_bytes;
        let bytes = self.delta_bytes + estimate_delta_row_bytes(&values);
        if max_bytes != 0 && bytes > max_bytes {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered ~{bytes} bytes of logical deltas, which exceeds the \
                 {max_bytes} byte per-transaction limit (cdc.max_txn_delta_bytes); split \
                 the transaction into smaller commits"
            )));
        }
        if self.room.is_some() && self.recording_policy.includes(table_id) {
            let size = self.delta_sizes.entry(table_id).or_default();
            size.add(&values);
            if let Err(full) = self.reserve_deltas() {
                self.abort_only = true;
                return Err(full);
            }
        }
        self.delta_bytes = bytes;
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((values, weight));
        Ok(())
    }

    /// Set aside room for what the commit writes to the log and the CDC log.
    fn reserve_deltas(&mut self) -> Result<()> {
        let Some(room) = &mut self.room else {
            return Ok(());
        };
        let config = &self.recording_policy.config;
        let bytes: u64 = self.delta_sizes.values().map(|s| s.bound(config)).sum();
        // In steps, so that not every row has to ask.
        room.grow_to(commit_need(bytes.next_multiple_of(4096)))
    }

    /// Set aside room for writing one row, before anything of it is written: `log` bytes, and
    /// `images` page images or old bytes of a leaf. Splitting pages and long values ask for more
    /// themselves.
    fn admit_row(&mut self, db: &RowStorage<'_>, images: usize, log: u64) -> Result<Option<Room>> {
        if db.temp.is_some() || !db.db.usage.is_limited() {
            return Ok(None);
        }
        if self.room.is_none() {
            self.room = db.db.disk.admit(commit_need(0))?;
            db.db.usage.transactions_added(1);
        }
        db.bp.admit(0, images, log)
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
        db: &RowStorage<'_>,
        table: &TableHandle,
        row_id: RowId,
        write: impl FnOnce(&RowStorage<'_>, &Snapshot) -> Result<T>,
    ) -> Result<T> {
        stop::check()?;
        self.written_rows.insert((table.table_id, row_id));
        if self.written_tables.insert(table.table_id) {
            db.txn_mgr
                .mark_table_written(self.snapshot.own_txn_id, table.table_id);
            if db.temp.is_none()
                && self.recording_policy.buffers(table.table_id)
                && db.db.udf_runtime().is_resting()
            {
                pre_wake_functions(db.db, [table.table_id]);
            }
        }
        match db.temp {
            Some(_) => table.statistics.row_changes(),
            None => db.db.statistics.row_changes(table),
        }
        // One row is quick. Stopping halfway would cost the transaction.
        let result = {
            let _shield = stop::shield();
            write(db, &self.snapshot)
        };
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

    /// Check whether `prefix` conflicts with any visible or concurrent row in unique `index`,
    /// other than the rows for which `exclude` returns `true`.
    /// Returns `Ok(Some(row_id))` on visible conflict, `Err(WriteConflict)` on concurrent conflict,
    /// or `Ok(None)` if clear.
    fn check_unique_prefix(
        &self,
        db: &RowStorage<'_>,
        table: &TableHandle,
        index: &IndexHandle,
        prefix: &[u8],
        exclude: impl Fn(RowId) -> bool,
    ) -> Result<Option<RowId>> {
        let candidates = index_lookup_prefix(db.bp, index, prefix)?;
        let mut concurrent: Option<(RowId, TxnId)> = None;
        let mut seen = HashSet::new();
        for rid in candidates {
            if exclude(rid) || !seen.insert(rid) {
                continue;
            }
            match check_row_unique_conflict(
                db.bp,
                db.txn_mgr,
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

    /// Fail if a user may not insert the row, before anything tells whether its keys are taken.
    fn check_insert(&self, db: &RowStorage<'_>, table_id: TableId, values: &[Value]) -> Result<()> {
        if let Some(policy) = self.policy(table_id)? {
            let schema = db.writable_table(table_id, self)?.schema_snapshot();
            schema.validate_row(values)?;
            policy.check_insert(&schema, values)?;
        }
        Ok(())
    }

    pub(super) fn insert(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        values: Vec<Value>,
    ) -> Result<RowId> {
        self.check_insert(db, table_id, &values)?;
        self.insert_checked(db, table_id, values)
    }

    fn insert_checked(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        values: Vec<Value>,
    ) -> Result<RowId> {
        self.ensure_active()?;
        let _checkpoint = db
            .temp
            .is_none()
            .then(|| db.db.checkpoint_gate.read().unwrap());
        let handle = db.writable_table(table_id, self)?;
        let schema = handle.schema_snapshot();
        schema.validate_row(&values)?;

        let indexes = db.table_index_handles(table_id);
        let row_id = handle.allocate_row_id();
        let page_size = db.db.config.page_size;

        // Pre-encode all index entries cleanly before any storage mutation.
        let mut prepared_entries = Vec::with_capacity(indexes.len());
        let mut has_unique = false;
        for idx in &indexes {
            if idx.checks_unique() {
                has_unique = true;
            }
            let entry =
                encode_row_index_entry(&values, &idx.def.column_indices, row_id, page_size)?;
            let has_null = row_key_has_null(&values, &idx.def.column_indices);
            prepared_entries.push((Arc::clone(idx), entry, has_null));
        }

        // The old bytes or the image of the leaf, its anchor if values are outside of the page, and the
        // catalog.
        let keys = prepared_entries.iter().map(|(_, entry, _)| entry.len());
        let _room = self.admit_row(db, 3, index_log_bytes(keys, db.bp.page_size()))?;

        // Hold the table's index maintenance exclusion across uniqueness validation, the base
        // write and the secondary insertions, so `VACUUM` cannot decide an entry is dead and
        // then prune it after this row has made it live again.
        let _maintenance =
            (!indexes.is_empty()).then(|| handle.index_maintenance_lock.read().unwrap());
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());
        if has_unique {
            for (idx, entry, has_null) in &prepared_entries {
                if idx.checks_unique() && !*has_null {
                    let prefix = strip_row_id(entry);
                    if self
                        .check_unique_prefix(db, &handle, idx, prefix, |_| false)?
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

        // Keep successful index writes journaled even when a later index split
        // is refused by the spill limit.
        let mut indexed = 0;
        let inserted_page = self.write_row(db, &handle, row_id, |db, snap| {
            let outcome = insert_row(db.bp, db.txn_mgr, &handle, row_id, &values, snap.own_txn_id)?;
            let mut catalog_dirty = outcome.root_changed;
            for (idx, entry, _) in &prepared_entries {
                let idx_out = index_insert(db.bp, idx, entry)?;
                indexed += 1;
                catalog_dirty |= idx_out.root_changed;
            }
            if catalog_dirty {
                db.persist_catalog()?;
            }
            Ok(outcome.page_id)
        });
        for (idx, entry, _) in prepared_entries.into_iter().take(indexed) {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        let inserted_page = inserted_page?;
        self.written_leaf_pages.insert(inserted_page);
        self.inserted_rows.insert((table_id, row_id));
        self.push_delta(table_id, values, 1)?;
        Ok(row_id)
    }

    fn get_projected(
        &self,
        db: &RowStorage<'_>,
        table_id: TableId,
        row_id: RowId,
        projection: Option<&[usize]>,
    ) -> Result<Option<Row>> {
        self.ensure_active()?;
        let handle = db.readable_table(table_id, self)?;
        point_get_with_sweeper(
            db.bp,
            db.txn_mgr,
            &handle,
            row_id,
            projection,
            &self.snapshot,
            db.sweeper,
        )
    }

    fn update(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        if let Some(policy) = self.policy(table_id)? {
            let Some(old) = self.row_to_check(db, table_id, row_id)? else {
                return Ok(false);
            };
            let mut new = old.clone();
            for (column, value) in updates {
                *new.get_mut(*column).ok_or_else(|| {
                    Error::InvalidSchema(format!("column index {column} out of bounds"))
                })? = value.clone();
            }
            policy.check_update(&old, &new)?;
        }
        self.update_checked(db, table_id, row_id, updates)
    }

    fn update_checked(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        row_id: RowId,
        updates: &[(usize, Value)],
    ) -> Result<bool> {
        self.ensure_active()?;
        let _checkpoint = db
            .temp
            .is_none()
            .then(|| db.db.checkpoint_gate.read().unwrap());
        let handle = db.writable_table(table_id, self)?;
        let indexes = db.table_index_handles(table_id);

        if indexes.is_empty() {
            let _room = self.admit_row(db, 3, update_log_bytes(updates))?;
            let outcome = self.write_row(db, &handle, row_id, |db, snap| {
                let result = update_row(db.bp, db.txn_mgr, &handle, row_id, updates, snap)?;
                if result.as_ref().is_some_and(|update| update.root_changed) {
                    db.persist_catalog()?;
                }
                Ok(result)
            })?;
            let Some(outcome) = outcome else {
                return Ok(false);
            };
            self.written_leaf_pages.insert(outcome.page_id);
            self.push_delta(table_id, outcome.old_values, -1)?;
            self.push_delta(table_id, outcome.new_values, 1)?;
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

        // See `Self::insert`: the exclusion spans the old-key read, uniqueness validation,
        // the base update and the secondary insertions for the new key.
        let _maintenance = handle.index_maintenance_lock.read().unwrap();
        let has_unique = indexes.iter().any(|idx| idx.checks_unique());
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());

        let Some(existing) = point_get(db.bp, db.txn_mgr, &handle, row_id, None, &self.snapshot)?
        else {
            return Ok(false);
        };
        let mut new_vals = existing.values.clone();
        for &(col_idx, ref val) in updates {
            new_vals[col_idx] = val.clone();
        }

        // Only update indexes whose indexed columns actually changed (HOT-like skip).
        let page_size = db.db.config.page_size;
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
            if idx.checks_unique() && !*has_null {
                let prefix = strip_row_id(entry);
                if self
                    .check_unique_prefix(db, &handle, idx, prefix, |rid| rid == row_id)?
                    .is_some()
                {
                    return Err(Error::UniqueViolation {
                        index: idx.def.name.clone(),
                        table: schema.name.clone(),
                    });
                }
            }
        }

        let keys = changed_indexes.iter().map(|(_, entry, _)| entry.len());
        let bytes = index_log_bytes(keys, db.bp.page_size()) + update_log_bytes(updates);
        let _room = self.admit_row(db, 3, bytes)?;

        // Keep successful index writes journaled even when a later index split
        // is refused by the spill limit.
        let mut indexed = 0;
        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            let result = update_row(db.bp, db.txn_mgr, &handle, row_id, updates, snap)?;
            if let Some(ref upd) = result {
                let mut catalog_dirty = upd.root_changed;
                for (idx, entry, _) in &changed_indexes {
                    let idx_out = index_insert(db.bp, idx, entry)?;
                    indexed += 1;
                    catalog_dirty |= idx_out.root_changed;
                }
                if catalog_dirty {
                    db.persist_catalog()?;
                }
            }
            Ok(result)
        });
        for (idx, entry, _) in changed_indexes.into_iter().take(indexed) {
            self.written_index_entries
                .push((idx.index_id(), table_id, row_id, entry));
        }
        let outcome = outcome?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.written_leaf_pages.insert(outcome.page_id);
        self.push_delta(table_id, outcome.old_values, -1)?;
        self.push_delta(table_id, outcome.new_values, 1)?;
        Ok(true)
    }

    fn delete(&mut self, db: &RowStorage<'_>, table_id: TableId, row_id: RowId) -> Result<bool> {
        if let Some(policy) = self.policy(table_id)? {
            let Some(old) = self.row_to_check(db, table_id, row_id)? else {
                return Ok(false);
            };
            policy.check_delete(&old)?;
        }
        self.delete_checked(db, table_id, row_id)
    }

    /// Replace each row by the values next to it. First deletes all of them, so that they can
    /// exchange the values of a unique index. For the rights of a user, each is an update.
    ///
    /// Returns the ID of a row that does not exist, if there is one. The rows before it can be gone
    /// then.
    fn replace(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        rows: Vec<(RowId, Vec<Value>)>,
    ) -> Result<Option<RowId>> {
        if let Some(policy) = self.policy(table_id)? {
            for (row_id, new) in &rows {
                let Some(old) = self.row_to_check(db, table_id, *row_id)? else {
                    return Ok(Some(*row_id));
                };
                policy.check_update(&old, new)?;
            }
        }
        for (row_id, _) in &rows {
            if !self.delete_checked(db, table_id, *row_id)? {
                return Ok(Some(*row_id));
            }
        }
        for (_, new) in rows {
            self.insert_checked(db, table_id, new)?;
        }
        Ok(None)
    }

    /// Marks the row's version deleted without clearing its slot, so the row's indexed
    /// prefixes are unchanged and no `index_maintenance_lock` is needed (see the invariant on
    /// `btree::row_has_live_key`).
    fn delete_checked(
        &mut self,
        db: &RowStorage<'_>,
        table_id: TableId,
        row_id: RowId,
    ) -> Result<bool> {
        self.ensure_active()?;
        // Without it, a full database would stay full.
        let _reserve = if table_id.is_system() {
            may_use_reserve()
        } else {
            Reserve::Delete.enter()
        };
        let _checkpoint = db
            .temp
            .is_none()
            .then(|| db.db.checkpoint_gate.read().unwrap());
        let handle = db.writable_table(table_id, self)?;
        // Few bytes of the leaf change.
        let _room = self.admit_row(db, 0, RECORD_BYTES)?;
        let capture_old_values = !table_id.is_temp() && self.recording_policy.buffers(table_id);
        let outcome = self.write_row(db, &handle, row_id, |db, snap| {
            delete_row(db.bp, db.txn_mgr, &handle, row_id, snap, capture_old_values)
        })?;
        let Some(outcome) = outcome else {
            return Ok(false);
        };
        self.push_delta(table_id, outcome.old_values, -1)?;
        Ok(true)
    }

    fn pax_cursor<'a>(
        &'a self,
        db: &RowStorage<'a>,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'a>> {
        self.ensure_active()?;
        let handle = db.readable_table(table_id, self)?;
        let schema = handle.schema_snapshot();
        if let Some(columns) = projection
            && let Some(column) = columns
                .iter()
                .find(|&&column| column >= schema.columns.len())
        {
            return Err(Error::InvalidSchema(format!(
                "projection column {column} is out of bounds for table '{}'",
                schema.name
            )));
        }
        Ok(PaxRangeCursor::with_sweeper(
            db.bp,
            db.txn_mgr,
            PaxCursorTable::Shared(handle),
            schema,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            db.sweeper,
            db.db.config.exec.pax_scan_config(),
        ))
    }

    fn scan_arrow(
        &self,
        db: &RowStorage<'_>,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.ensure_active()?;
        let handle = db.readable_table(table_id, self)?;
        scan_arrow_batches_with_sweeper(
            db.bp,
            db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            db.sweeper,
            db.db.config.exec.pax_scan_config(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_arrow_streaming(
        &self,
        db: &RowStorage<'_>,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        max_rows: Option<usize>,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let handle = db.readable_table(table_id, self)?;
        scan_arrow_batches_streaming_with_sweeper(
            db.bp,
            db.txn_mgr,
            &handle,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            db.sweeper,
            db.db.config.exec.pax_scan_config(),
            max_rows,
            on_batch,
        )
    }

    fn index_scan_range(
        &self,
        db: &RowStorage<'_>,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        self.ensure_active()?;
        let index = db.readable_index(index_id, self)?;
        index_scan_range(db.bp, &index, lower, upper, on_row_id)
    }

    fn index_get(
        &self,
        db: &RowStorage<'_>,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Vec<RowId>> {
        self.ensure_active()?;
        let index = db.readable_index(index_id, self)?;
        let prefix = encode_key_prefix(key_values);
        index_lookup_prefix(db.bp, &index, &prefix)
    }

    fn find_unique_conflict(
        &self,
        db: &RowStorage<'_>,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        self.ensure_active()?;
        if key_values.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(None);
        }
        let index = db.maintained_index(index_id)?;
        let table = db.readable_table(index.table_id(), self)?;
        let prefix = encode_key_prefix(key_values);
        self.check_unique_prefix(db, &table, &index, &prefix, |_| false)
    }

    /// Consolidate pending per-table deltas into pure Z-set `ExecBatch`es for synchronous views
    /// and pre-encode bounded WAL chunks + `.clog` frame payload outside `commit_assign_lock`,
    /// filtered per table against the live `RecordingPolicy` and registered synchronous views.
    fn prepare_commit_deltas(
        &self,
        db: &Database,
        live_policy: &RecordingPolicy,
    ) -> Result<PreparedCommitDeltas> {
        if self.pending_deltas.is_empty() {
            return Ok(PreparedCommitDeltas {
                view_deltas: HashMap::new(),
                wal_chunks: Vec::new(),
                cdc_frame: None,
            });
        }
        let mut table_ids: Vec<TableId> = self.pending_deltas.keys().copied().collect();
        table_ids.sort_unstable();

        let mut view_deltas = HashMap::new();
        let mut chunk_payloads: Vec<Vec<u8>> = Vec::new();
        let chunk_rows = live_policy.config.wal_chunk_rows.max(1);
        let chunk_bytes = live_policy.config.wal_chunk_bytes.max(1);

        for tid in table_ids {
            let record_cdc = live_policy.includes(tid);
            let need_views = db.views.has_sync_views_for(tid);
            if !record_cdc && !need_views {
                continue;
            }
            let rows = &self.pending_deltas[&tid];
            if rows.is_empty() {
                continue;
            }
            let schema = db.table_schema(tid)?;
            let Some(consolidated) = consolidate_pending_deltas(&schema, rows)? else {
                continue;
            };
            // Enforce after consolidation on both signs, even for an async-only source.
            for floor in db.catalog.read().unwrap().event_time.values() {
                for &(table, column) in &floor.sources {
                    if table != tid {
                        continue;
                    }
                    let times = consolidated
                        .batch
                        .column(column as usize)
                        .as_any()
                        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
                        .ok_or_else(|| {
                            Error::InvalidSchema("event-time source changed type".into())
                        })?;
                    stop::check()?;
                    for t in times.iter() {
                        let event =
                            t.ok_or_else(|| Error::InvalidSchema("NULL event time".into()))?;
                        if event < floor.micros {
                            return Err(Error::LateEvent {
                                table,
                                column,
                                event,
                                floor: floor.micros,
                            });
                        }
                    }
                }
            }
            if need_views && !record_cdc {
                view_deltas.insert(tid, consolidated);
                continue;
            }
            if need_views {
                view_deltas.insert(tid, consolidated.clone());
            }
            if record_cdc {
                let total = consolidated.num_rows();
                let mut offset = 0usize;
                // Bound each `LogicalDeltaChunk` by rows *and* bytes: wide rows (large
                // `VarBytes`/`VarChar` values) make a row count alone useless as a size bound.
                // `rows_per_chunk` only ever ratchets downward so one wide table does not
                // re-halve from `wal_chunk_rows` on every single chunk.
                let mut rows_per_chunk = chunk_rows;
                while offset < total {
                    let mut len = (total - offset).min(rows_per_chunk);
                    let payload = loop {
                        stop::check()?;
                        let slice = if offset == 0 && len == total {
                            consolidated.clone()
                        } else {
                            consolidated.slice(offset, len)
                        };
                        let mut buf = Vec::new();
                        encode_cdc_entry(
                            &CdcEntry::ZSetDelta {
                                table_id: tid,
                                schema_version: schema.version,
                                delta: slice,
                            },
                            &mut buf,
                        )?;
                        // A single row that still does not fit is emitted on its own; the
                        // per-transaction frame check below is the backstop for that case.
                        if buf.len() <= chunk_bytes || len == 1 {
                            break buf;
                        }
                        len = (len / 2).max(1);
                        rows_per_chunk = len;
                    };
                    chunk_payloads.push(payload);
                    offset += len;
                }
            }
        }

        let (wal_chunks, cdc_frame) = if chunk_payloads.is_empty() {
            (Vec::new(), None)
        } else {
            let frame = pack_frame_entries(&chunk_payloads)?;
            // `prepare_commit_deltas` runs *before* `execute_commit_stages`, so rejecting an
            // oversized frame here fails the transaction cleanly pre-commit: nothing reaches
            // `wal.log`, nothing is published, and `Drop` undoes the row versions as usual.
            check_cdc_frame_fits(&live_policy.config, frame.len())?;
            let total = chunk_payloads.len();
            let wal_recs: Vec<WalRecord> = chunk_payloads
                .into_iter()
                .enumerate()
                .map(|(i, payload)| WalRecord::LogicalDeltaChunk {
                    seq: i as u32,
                    is_last: i + 1 == total,
                    payload,
                })
                .collect();
            (wal_recs, Some(frame))
        };

        Ok(PreparedCommitDeltas {
            view_deltas,
            wal_chunks,
            cdc_frame,
        })
    }

    #[cfg(test)]
    pub(super) fn commit(&mut self, db: &Database) -> Result<u64> {
        self.commit_with_stats(db, None)
    }

    fn commit_with_stats(
        &mut self,
        db: &Database,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<u64> {
        self.ensure_active()?;
        let _reserve = may_use_reserve();
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let _ddl_gate = db.commit_ddl_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        let sync = CommitSync {
            serialize: !db.config.group_commit.enabled,
            // The source sends a commit that a power loss undoes again, because its position is
            // undone with it and was not acknowledged.
            wait: self.applier.is_none(),
        };

        // Sample the live per-table recording policy under `commit_ddl_gate.read()`.
        let live_policy = db.cdc.recording_policy();

        // Reject commits touching any user table read by a blocked materialized view before the
        // transaction becomes durable (NU-27, N8c.5).
        if let Some(err) = db.blocked_view_for_tables(
            self.written_tables
                .iter()
                .chain(self.pending_deltas.keys())
                .chain(self.dropped_delta_tables.iter())
                .copied()
                .filter(|tid| !tid.is_system() && !tid.is_temp()),
        ) {
            self.abort_only = true;
            return Err(err);
        }

        // Fail closed only if a table whose deltas this transaction skipped buffering has since
        // gained a CDC consumer or synchronous view. Mutations on unwatched tables never abort
        // when an unrelated table gains a consumer.
        if self
            .dropped_delta_tables
            .iter()
            .any(|&tid| live_policy.includes(tid) || db.views.has_sync_views_for(tid))
        {
            self.abort_only = true;
            return Err(Error::CdcConsumerRaced { txn: txn_id });
        }

        // The first write may have done so already, but in a long transaction the workers sleep again.
        if !self.pending_deltas.is_empty() {
            pre_wake_functions(db, self.pending_deltas.keys().copied());
        }

        let PreparedCommitDeltas {
            view_deltas,
            wal_chunks,
            cdc_frame,
        } = self.prepare_commit_deltas(db, &live_policy)?;
        if let Some(room) = &mut self.room {
            // Usually it has more already. This is the last time that the limit can stop the commit.
            let chunks = wal_chunks.iter().map(|record| match record {
                WalRecord::LogicalDeltaChunk { payload, .. } => payload.len() as u64 + RECORD_BYTES,
                _ => 0,
            });
            let frame = cdc_frame.as_ref().map_or(0, |frame| frame.len() as u64);
            room.grow_to(commit_need(chunks.sum::<u64>().max(frame)))?;
        }

        // Pre-pay the `.clog` segment rotation this frame would otherwise force while holding
        // the commit sequencer (F-017). Only `commit_ddl_gate.read()` and
        // `checkpoint_gate.read()` are held here -- no `commit_publish_state`, no
        // `commit_assign_lock`, no WAL lock -- so `CdcLog::inner` stays a leaf. The result is
        // intentionally discarded: it is an optimization whose failure must not fail a
        // transaction that would otherwise commit, and `CdcLog::append_locked` keeps its own
        // rotation check as the backstop. See `CdcLog::prepare_append`.
        // The ticket promises this frame's space in the active segment, so concurrent committers
        // racing at a segment boundary rotate here, one at a time, and never in Stage 3.
        let cdc_ticket = cdc_frame
            .as_deref()
            .map(|frame| db.cdc.prepare_append(frame.len()));
        let cdc_frame_ref = cdc_frame
            .as_deref()
            .zip(cdc_ticket.as_ref())
            .map(|(payload, ticket)| CdcFrameRef { payload, ticket });

        let mut steps = CommitSteps::new(self.view_step_limits);
        let CommitStagesOk {
            commit_ts,
            view_outcome,
            cdc_outcome,
        } = if view_deltas.is_empty() {
            db.execute_commit_stages(
                txn_id,
                sync,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |_, _| RetiredViewResources::default(),
            )?
        } else if sync.serialize {
            db.views.commit_deltas_with_publish(
                db,
                &view_deltas,
                &mut steps,
                stats,
                |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        sync,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                },
            )?
        } else if let Some(prepared) = db
            .views
            .prepare_for_group_commit(&view_deltas, &mut steps)?
        {
            db.execute_commit_stages(
                txn_id,
                sync,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |ts, tid| prepared.apply(ts, tid),
            )?
        } else {
            // Exact validation and topological preparation, serialized per view before TxnCommit.
            db.views.commit_deltas_with_publish(
                db,
                &view_deltas,
                &mut steps,
                stats,
                |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        sync,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                },
            )?
        };

        let statement = stop::statement();
        // It is committed, and nothing below belongs to the statement alone.
        let _shield = stop::shield();
        if self.finished {
            self.room = None;
            self.pending_deltas.clear();
            if !self.written_leaf_pages.is_empty() {
                db.hint_sweeper
                    .enqueue_pages(self.written_leaf_pages.drain());
            }
        }
        drop(_ddl_gate);
        drop(_checkpoint);
        db.stop_feeding_evicted_views();
        for view in steps.refills {
            let refreshed = stop::cancellable(statement.as_ref(), || {
                crate::panics::contained(|| view.refill_after_commit(db))
            });
            if matches!(refreshed, Ok(true)) {
                db.view_seeds.lock().unwrap().post_commit_refills += 1;
            }
        }
        if let Err(payload) = view_outcome {
            resume_unwind(payload);
        }
        // The transaction is committed, durable and published, and its bookkeeping above has
        // run; only the CDC stream failed. Report that distinguishably so a caller never
        // mistakes it for an abort and retries an already-applied transaction.
        if let Err(source) = cdc_outcome {
            return Err(Error::CommittedWithDegradedCdc {
                txn_id,
                commit_ts,
                source: Box::new(source),
            });
        }
        Ok(commit_ts)
    }

    fn abort_internal(&mut self, db: &Database) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        let _shield = stop::shield();
        let _reserve = may_use_reserve();
        self.written_leaf_pages.clear();
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        db.txn_mgr.abort(txn_id, &db.wal)?;
        let mut undone_pages = HashSet::new();
        let mut undone_all = true;
        let mut result = Ok(());
        for (table_id, rows) in by_table(&mut self.written_rows) {
            let undone = (db.any_table_handle(table_id))
                .and_then(|handle| undo_rows(&db.bp, &handle, rows, txn_id));
            match undone {
                Ok(pages) => undone_pages.extend(pages),
                // Nobody sees the rest anyway, as after a crash. A vacuum removes it.
                Err(Error::DatabaseFull { .. }) => undone_all = false,
                // Go on, because the entries of the rows that are gone have to go too.
                Err(err) => {
                    undone_all = false;
                    result = result.and(Err(err));
                }
            }
        }
        if undone_all {
            db.txn_mgr.versions_removed(txn_id);
        }
        // Undo only removes slots and index entries, never introduces a prefix, so it needs no
        // `index_maintenance_lock` (see the invariant on `btree::row_has_live_key`). A vacuum
        // racing here either still sees the slot and keeps the entry, or sees it gone and
        // prunes the same entry this loop would have deleted.
        let mut entries: HashMap<IndexId, Vec<Vec<u8>>> = HashMap::new();
        for (index_id, table_id, row_id, key) in self.written_index_entries.drain(..) {
            if self.inserted_rows.contains(&(table_id, row_id)) {
                entries.entry(index_id).or_default().push(key);
            }
        }
        for (index_id, keys) in entries {
            // An index whose build has failed is gone.
            if let Ok(index) = db.maintained_index(index_id) {
                // A vacuum removes what is left after an error.
                let _ = index_delete_all(&db.bp, &index, keys);
            }
        }
        self.inserted_rows.clear();
        // A delete that was undone may have been all that kept a page from getting its hints.
        db.hint_sweeper.enqueue_pages(undone_pages);
        self.pending_deltas.clear();
        self.room = None;
        result
    }
}

/// Snapshot Isolation read/write transaction handle. Automatically aborts on `Drop` if uncommitted.
pub type Transaction<'db> = TxnOps<&'db Database>;
/// Owned snapshot isolation transaction for stateful sessions. Aborts on drop if uncommitted.
pub type OwnedTransaction = TxnOps<Arc<Database>>;

/// Both handles use the same transaction state and cleanup, differing only in database ownership.
pub struct TxnOps<D: std::ops::Deref<Target = Database>> {
    pub(super) db: D,
    pub(super) inner: TxnState,
    pub(super) temp: Option<Box<TempTxn>>,
}

impl<D: std::ops::Deref<Target = Database>> TxnOps<D> {
    #[inline]
    pub fn txn_id(&self) -> TxnId {
        self.inner.snapshot.own_txn_id
    }

    #[inline]
    pub fn read_ts(&self) -> u64 {
        self.inner.snapshot.read_ts
    }

    pub(crate) fn catalog(&self) -> SessionCatalog<'_> {
        SessionCatalog {
            db: &self.db,
            temp: self.temp.as_ref().map(|t| t.store.as_ref()),
            multiway_join: Default::default(),
            view_boundaries: false,
            caller: None,
            allowed: AllowedKinds::ALL,
            read_ts: Some(self.read_ts()),
            answers: None,
        }
    }

    fn rows(&self, local: bool) -> (&TxnState, RowStorage<'_>) {
        if local && let Some(tmp) = &self.temp {
            return (&tmp.state, RowStorage::new(&self.db, Some(&tmp.store)));
        }
        (&self.inner, RowStorage::new(&self.db, None))
    }
    fn rows_mut(&mut self, local: bool) -> (&mut TxnState, RowStorage<'_>) {
        if local && let Some(tmp) = &mut self.temp {
            return (&mut tmp.state, RowStorage::new(&self.db, Some(&tmp.store)));
        }
        (&mut self.inner, RowStorage::new(&self.db, None))
    }

    /// Insert a new row and return its stable clustered `RowId`.
    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        let (state, storage) = self.rows_mut(table_id.is_temp());
        state.insert(&storage, table_id, values)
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
        let (state, storage) = self.rows(table_id.is_temp());
        state.get_projected(&storage, table_id, row_id, projection)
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
        let (state, storage) = self.rows_mut(table_id.is_temp());
        state.update(&storage, table_id, row_id, updates)
    }

    /// Logically delete `row_id` under MVCC without moving data.
    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        let (state, storage) = self.rows_mut(table_id.is_temp());
        state.delete(&storage, table_id, row_id)
    }

    /// Open an Arrow cursor over the half-open row ID range using this transaction's snapshot.
    /// `projection` takes zero-based user column indexes, or `None` for all user columns.
    /// Use one batching method for the cursor's lifetime. See [`PaxRangeCursor`].
    ///
    /// The transaction must remain active while the cursor is in use.
    ///
    /// ```compile_fail,E0505
    /// use fdb::{RowId, TableId, Transaction};
    /// fn commit_with_live_cursor(txn: Transaction<'_>, table: TableId) -> fdb::Result<()> {
    ///     let mut cursor = txn.pax_cursor(table, RowId(1)..RowId(10), None, false)?;
    ///     txn.commit()?;
    ///     cursor.next_batch()?;
    ///     Ok(())
    /// }
    /// ```
    pub fn pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'_>> {
        let (state, storage) = self.rows(table_id.is_temp());
        state.pax_cursor(&storage, table_id, range, projection, include_row_id)
    }

    /// Apache Arrow vectorized scan of visible rows over `range`.
    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        let (state, storage) = self.rows(table_id.is_temp());
        state.scan_arrow(&storage, table_id, range, projection, include_row_id)
    }

    /// Stream coalesced Arrow batches over `range`; return `Ok(false)` to stop early.
    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        let (state, storage) = self.rows(table_id.is_temp());
        state.scan_arrow_streaming(
            &storage,
            table_id,
            range,
            projection,
            include_row_id,
            None,
            on_batch,
        )
    }

    /// Full-table Arrow vectorized scan.
    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false)
    }

    /// Stream candidate `RowId`s from a secondary index within encoded byte bounds `[lower, upper)`.
    /// Callbacks run after the index locks have been released.
    /// Callers must verify MVCC visibility (and recheck predicates) via `get` / `get_projected`.
    pub fn index_scan_range(
        &self,
        index_id: IndexId,
        lower: &[u8],
        upper: Option<&[u8]>,
        on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        let (state, storage) = self.rows(index_id.is_temp());
        state.index_scan_range(&storage, index_id, lower, upper, on_row_id)
    }

    /// For many lookups in an index of this table, as a join needs them.
    pub(crate) fn index_lookup(
        &self,
        table_id: TableId,
        index_id: IndexId,
    ) -> Result<IndexLookup<'_>> {
        let (state, db) = self.rows(table_id.is_temp());
        state.ensure_active()?;
        let index = db.readable_index(index_id, state)?;
        let table = db.readable_table(table_id, state)?;
        Ok(IndexLookup {
            keys: NearbyKeys::default(),
            rows: NearbyRows::new(&table),
            seen: HashSet::new(),
            state,
            db,
            index,
            table,
        })
    }

    /// Lookup candidate `RowId`s matching an exact key (or leading prefix) in a secondary index.
    pub fn index_get(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>> {
        let (state, storage) = self.rows(index_id.is_temp());
        state.index_get(&storage, index_id, key_values)
    }

    /// Check whether a unique index already has a visible conflicting row for `key_values`.
    pub fn find_unique_conflict(
        &self,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Option<RowId>> {
        let (state, storage) = self.rows(index_id.is_temp());
        state.find_unique_conflict(&storage, index_id, key_values)
    }

    /// The check of a row that [`Self::insert`] would make for the limits of
    /// [`Self::with_policies`]. For a statement that looks for a conflict first.
    pub(crate) fn check_insert(&self, table_id: TableId, values: &[Value]) -> Result<()> {
        let (state, storage) = self.rows(table_id.is_temp());
        state.check_insert(&storage, table_id, values)
    }

    /// The unique indexes that keep this transaction from writing a row to the table, also one that
    /// is not finished. See [`Self::find_unique_conflict`].
    pub(crate) fn enforced_unique_indexes(&self, table_id: TableId) -> Vec<IndexDef> {
        let (_, storage) = self.rows(table_id.is_temp());
        (storage.table_index_handles(table_id).iter())
            .filter(|index| index.checks_unique())
            .map(|index| index.def.clone())
            .collect()
    }

    /// The name of an index, also if it is not finished.
    pub(crate) fn index_name(&self, index_id: IndexId) -> Result<String> {
        let (_, storage) = self.rows(index_id.is_temp());
        Ok(storage.maintained_index(index_id)?.def.name.clone())
    }

    /// Find the visible row that keeps the encoded key `prefix` out of a unique index of a
    /// permanent table, ignoring the rows for which `exclude` returns `true`.
    /// Fails with [`Error::WriteConflict`] if only a concurrent transaction holds the key.
    pub(crate) fn unique_key_holder(
        &self,
        index_id: IndexId,
        prefix: &[u8],
        exclude: impl Fn(RowId) -> bool,
    ) -> Result<Option<RowId>> {
        self.inner.ensure_active()?;
        let storage = RowStorage::new(&self.db, None);
        let index = storage.get_index_handle(index_id)?;
        let table = storage.get_table_handle(index.table_id())?;
        self.inner
            .check_unique_prefix(&storage, &table, &index, prefix, exclude)
    }

    /// [`Self::insert`] for a system table.
    pub(crate) fn insert_system(&mut self, id: TableId, values: Vec<Value>) -> Result<RowId> {
        // Little, and needed also to make room.
        let _reserve = may_use_reserve();
        let storage = RowStorage::system(&self.db);
        self.inner.insert(&storage, id, values)
    }

    /// [`Self::delete`] for a system table.
    pub(crate) fn delete_system(&mut self, id: TableId, row_id: RowId) -> Result<bool> {
        let storage = RowStorage::system(&self.db);
        self.inner.delete(&storage, id, row_id)
    }

    /// [`Self::get`] for a system table.
    pub(crate) fn get_system(&self, id: TableId, row_id: RowId) -> Result<Option<Row>> {
        let storage = RowStorage::system(&self.db);
        self.inner.get_projected(&storage, id, row_id, None)
    }

    /// The IDs of all visible rows of a system table.
    pub(crate) fn system_row_ids(&self, id: TableId) -> Result<Vec<RowId>> {
        let storage = RowStorage::system(&self.db);
        let all = RowId(0)..RowId(u64::MAX);
        let mut row_ids = Vec::new();
        for batch in self.inner.scan_arrow(&storage, id, all, Some(&[]), true)? {
            let ids = batch.batch().column(0).as_primitive::<UInt64Type>();
            row_ids.extend(ids.values().iter().map(|&id| RowId(id)));
        }
        Ok(row_ids)
    }

    /// Replace the per-view (`limit_step_ms`) and per-user
    /// (`exec.in_memory_view_user_limit_step_ms`) time limits of every view that has one while
    /// this transaction commits, for example for a large import or bulk sync batch.
    ///
    /// `None` turns that cap off for this commit. A view without a configured per-view limit does
    /// not get one, and a view without a configured per-user limit does not get one.
    pub fn set_view_step_limits(&mut self, per_view: Option<Duration>, per_user: Option<Duration>) {
        self.inner.view_step_limits = Some(StepLimitOverride { per_view, per_user });
    }

    /// Commit the transaction durably to WAL and dispatch consolidated `ArrowZSetBatch` deltas
    /// to all registered DBSP materialized views in commit timestamp order.
    pub fn commit(mut self) -> Result<u64> {
        self.finish_commit(None)
    }

    /// Commit the transaction and credit any synchronous DBSP spine compactions applied during
    /// Stage 3 into `stats`.
    pub fn commit_with_stats(mut self, stats: &AtomicExecutionStats) -> Result<u64> {
        self.finish_commit(Some(stats))
    }

    fn finish_commit(&mut self, stats: Option<&AtomicExecutionStats>) -> Result<u64> {
        stop::check()?;
        if let Some(t) = &mut self.temp {
            self.inner.ensure_active()?;
            t.state.ensure_active()?;
            // Stage fallible ON COMMIT allocations before publishing durable writes.
            t.ddl.on_commit(&t.store)?;
        }
        let result = if self.temp.is_some() && self.inner.written_rows.is_empty() {
            self.db
                .txn_mgr
                .finish_readonly(self.inner.snapshot.own_txn_id);
            self.inner.finished = true;
            Ok(self.read_ts())
        } else {
            self.inner.commit_with_stats(&self.db, stats)
        };
        if let Some(t) = &mut self.temp {
            let committed =
                result.is_ok() || matches!(result, Err(Error::CommittedWithDegradedCdc { .. }));
            // The permanent outcome is final, so a temp failure must not replace it: after a
            // commit it can only leave pages unfreed, which the store retries when a later
            // transaction ends or reclaims when the session file closes. A caller that saw
            // an error here would retry a transaction that already committed.
            let _shield = stop::shield();
            let _ = t.finish(committed);
        }
        result
    }

    fn rollback(&mut self) -> Result<()> {
        let _shield = stop::shield();
        let mut temp = Ok(());
        if let Some(t) = &mut self.temp {
            if !self.inner.finished && self.inner.written_rows.is_empty() {
                self.db
                    .txn_mgr
                    .finish_readonly(self.inner.snapshot.own_txn_id);
                self.inner.finished = true;
            }
            temp = t.finish(false);
        }
        // Abort the permanent side even when the temp undo failed: otherwise it would stay
        // active, holding back garbage collection and conflicting with other writers.
        let permanent = self.inner.abort_internal(&self.db);
        temp.and(permanent)
    }

    /// Abort the transaction, immediately undoing all in-page writes and logging `TxnAbort`.
    pub fn abort(mut self) -> Result<()> {
        self.rollback()
    }
}

impl<D: std::ops::Deref<Target = Database>> Drop for TxnOps<D> {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

/// Reads the rows of some ranges of an index, or rows that were found before.
pub(crate) struct OwnedIndexScan {
    db: Arc<Database>,
    txn_id: TxnId,
    table: Arc<TableHandle>,
    entries: IndexEntries,
    projection: Vec<usize>,
    output_width: usize,
    /// Entries of the index so far. Some are counted again after a full batch.
    pub(crate) entries_read: usize,
}

enum IndexEntries {
    Ranges {
        index: Arc<IndexHandle>,
        keys: OrderedKeys,
        key_slots: Vec<usize>,
    },
    Rows {
        rows: Arc<[RowId]>,
        next: usize,
    },
}

/// Looks up the rows of one key after the other through an index. Neighbours are read from the same copy
/// of their leaf, which is faster than to begin at the root again. What others write meanwhile is not in
/// the copy, but the snapshot of the transaction does not see it either. The transaction itself cannot
/// write, because it is borrowed.
pub(crate) struct IndexLookup<'a> {
    state: &'a TxnState,
    db: RowStorage<'a>,
    index: Arc<IndexHandle>,
    table: Arc<TableHandle>,
    keys: NearbyKeys,
    rows: NearbyRows,
    /// An index can have several entries for a row, from before and after an update.
    seen: HashSet<RowId>,
}

impl IndexLookup<'_> {
    /// The visible rows with entries from `lower` on and below `upper`, each once. An entry can belong to
    /// an old version, so the caller has to check the values. `on_row` returns `false` to end this.
    pub(crate) fn rows(
        &mut self,
        lower: &[u8],
        upper: Option<&[u8]>,
        projection: &[usize],
        is_cancelled: impl Fn() -> bool,
        mut on_row: impl FnMut(Row) -> Result<bool>,
    ) -> Result<()> {
        let Self {
            state,
            db,
            index,
            table,
            keys,
            rows,
            seen,
        } = self;
        seen.clear();
        keys.scan_range(db.bp, index, lower, upper, |row_id| {
            if is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !seen.insert(row_id) {
                return Ok(true);
            }
            let row = rows.get(
                db.bp,
                db.txn_mgr,
                table,
                row_id,
                Some(projection),
                &state.snapshot,
                db.sweeper,
            )?;
            row.map_or(Ok(true), &mut on_row)
        })
    }
}

/// A row of a group in an index, and the encoded values that all rows of the group have.
pub(crate) type FirstOfGroup = (RowId, Vec<u8>);

/// Bytes that a batch of an index scan can still take.
pub(crate) struct IndexBatchBudget {
    left: usize,
    empty: bool,
}

impl IndexBatchBudget {
    pub(crate) fn new(bytes: usize) -> Self {
        Self {
            left: bytes.max(1),
            empty: true,
        }
    }

    pub(crate) fn is_used_up(&self) -> bool {
        self.left == 0
    }

    /// The most that the next row may take. The first one always fits, however long it is.
    fn row_limit(&self) -> Option<usize> {
        (!self.empty).then_some(self.left)
    }

    fn take(&mut self, bytes: usize) {
        self.left = self.left.saturating_sub(bytes);
        self.empty = false;
    }

    fn close(&mut self) {
        self.left = 0;
    }
}

impl OwnedTransaction {
    pub(crate) fn attach_temp(&mut self, store: Option<&Arc<SessionTempStore>>) {
        if let Some(store) = store
            && self.temp.is_none()
        {
            self.temp = Some(Box::new(TempTxn {
                store: store.clone(),
                state: TxnState::new(store.txn_mgr.begin(), self.inner.recording_policy.clone()),
                ddl: TempTxnJournal::default(),
            }));
        }
    }

    pub(crate) fn temp_ddl(&mut self) -> (&mut TempTxnJournal, &Snapshot) {
        let t = self.temp.as_mut().expect("session temp store attached");
        (&mut t.ddl, &t.state.snapshot)
    }

    /// Replace rows of a permanent table by others, see [`TxnState::replace`].
    pub(crate) fn replace(
        &mut self,
        table_id: TableId,
        rows: Vec<(RowId, Vec<Value>)>,
    ) -> Result<Option<RowId>> {
        let storage = RowStorage::new(&self.db, None);
        self.inner.replace(&storage, table_id, rows)
    }

    /// Whether the limits of [`Self::with_policies`] apply.
    pub(crate) fn has_policies(&self) -> bool {
        self.inner.policies.is_some()
    }

    /// Run `write` with only what `policies` allow, or without limits for `None`. Afterwards the
    /// limits of the caller apply again, also after an error or a panic.
    ///
    /// These limits replace those of the caller, so this is only for the statements of a trigger,
    /// which belong to the host, and for calls without other limits.
    pub(crate) fn with_policies<T>(
        &mut self,
        policies: Option<Arc<WritePolicies>>,
        write: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        struct Limited<'a> {
            txn: &'a mut OwnedTransaction,
            before: Option<Arc<WritePolicies>>,
        }
        impl Limited<'_> {
            fn set(&mut self, policies: Option<Arc<WritePolicies>>) {
                if let Some(temp) = &mut self.txn.temp {
                    temp.state.policies = policies.clone();
                }
                self.txn.inner.policies = policies;
            }
        }
        impl Drop for Limited<'_> {
            fn drop(&mut self) {
                let before = self.before.take();
                self.set(before);
            }
        }
        let before = self.inner.policies.clone();
        let mut limited = Limited { txn: self, before };
        limited.set(policies);
        write(&mut *limited.txn)
    }

    pub(crate) fn ensure_active(&self) -> Result<()> {
        if let Some(t) = &self.temp {
            t.state.ensure_active()?;
        }
        self.inner.ensure_active()
    }

    pub(crate) fn write_statement<T>(
        &mut self,
        execute: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        // Counts every mutation the transaction produced, including the ones a non-recording
        // transaction dropped, so this check is independent of whether `pending_deltas` is
        // being buffered at all.
        let before = self.inner.mutated_rows;
        let local_before = self
            .temp
            .as_ref()
            .map(|t| (t.state.mutated_rows, t.ddl.changes()));
        let result = execute(self);
        // Every successful row mutation increments `mutated_rows`, including repeated
        // writes to the same RowId. An incomplete storage write marks itself.
        if result.is_err()
            && (self.inner.mutated_rows != before
                || self
                    .temp
                    .as_ref()
                    .map(|t| (t.state.mutated_rows, t.ddl.changes()))
                    != local_before)
        {
            self.inner.abort_only = true;
        }
        result
    }

    #[inline]
    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub(crate) fn open_owned_pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        scan_config: PaxScanConfig,
    ) -> Result<OwnedPaxCursor> {
        self.inner.ensure_active()?;
        let (state, storage) = self.rows(table_id.is_temp());
        let handle = storage.readable_table(table_id, state)?;
        let schema = handle.schema_snapshot();
        if let Some(columns) = projection
            && let Some(column) = columns
                .iter()
                .find(|&&column| column >= schema.columns.len())
        {
            return Err(Error::InvalidSchema(format!(
                "projection column {column} is out of bounds for table '{}'",
                schema.name
            )));
        }
        Ok(OwnedPaxCursor::new(
            handle,
            schema,
            range,
            projection,
            include_row_id,
            scan_config,
        ))
    }

    pub(crate) fn next_owned_pax_batch(
        &self,
        cursor: &mut OwnedPaxCursor,
        leaf_only: bool,
        filter: Option<(
            &crate::exec::cursor::LeafFilter,
            &crate::exec::ExecContext<'_>,
        )>,
    ) -> Result<Option<RecordBatch>> {
        let (state, db) = self.rows(cursor.table_id().is_temp());
        cursor.poll_batch(
            db.bp,
            db.txn_mgr,
            &state.snapshot,
            db.sweeper,
            leaf_only,
            filter,
        )
    }

    pub(crate) fn open_owned_index_scan(
        &self,
        table_id: TableId,
        index_id: IndexId,
        ranges: Vec<KeyRange>,
        order: IndexOrder,
        projection: &[usize],
    ) -> Result<OwnedIndexScan> {
        self.ensure_active()?;
        let index = self.rows(index_id.is_temp()).1.get_index_handle(index_id)?;
        if index.table_id() != table_id {
            return Err(Error::InvalidSchema(format!(
                "index '{}' does not belong to table {}",
                index.def.name, table_id.0
            )));
        }
        let (state, storage) = self.rows(table_id.is_temp());
        let table = storage.readable_table(table_id, state)?;
        let schema = table.schema_snapshot();
        let mut projected_slots = vec![None; schema.columns.len()];
        for (slot, &column) in projection.iter().enumerate() {
            let projected_slot = projected_slots.get_mut(column).ok_or_else(|| {
                Error::InvalidSchema(format!(
                    "projection column {column} is out of bounds for table '{}'",
                    schema.name
                ))
            })?;
            *projected_slot = Some(slot);
        }

        // Retain the requested projection order and append missing columns only for recheck.
        let mut fetch_projection = projection.to_vec();
        let mut key_slots = Vec::with_capacity(index.def.column_indices.len());
        let mut index_types = Vec::new();
        for &column in &index.def.column_indices {
            // Only needed to merge ranges.
            if order.after > 0 {
                index_types.extend(schema.columns.get(column).map(|column| column.data_type));
            }
            let projected_slot = projected_slots.get_mut(column).ok_or_else(|| {
                Error::InvalidSchema(format!(
                    "index '{}' column {column} is out of bounds for table '{}'",
                    index.def.name, schema.name
                ))
            })?;
            key_slots.push(*projected_slot.get_or_insert_with(|| {
                let slot = fetch_projection.len();
                fetch_projection.push(column);
                slot
            }));
        }
        Ok(OwnedIndexScan {
            db: Arc::clone(&self.db),
            txn_id: self.txn_id(),
            table,
            entries: IndexEntries::Ranges {
                keys: OrderedKeys::new(ranges, order, &index_types)?,
                index,
                key_slots,
            },
            projection: fetch_projection,
            output_width: projection.len(),
            entries_read: 0,
        })
    }

    /// Read those of `rows` that are visible, in this order. The caller has to check all conditions
    /// again, because there is no key that could tell whether a row still has the values it was
    /// found by.
    pub(crate) fn open_owned_row_scan(
        &self,
        table_id: TableId,
        rows: Arc<[RowId]>,
        projection: &[usize],
    ) -> Result<OwnedIndexScan> {
        self.ensure_active()?;
        let (state, storage) = self.rows(table_id.is_temp());
        Ok(OwnedIndexScan {
            db: Arc::clone(&self.db),
            txn_id: self.txn_id(),
            table: storage.readable_table(table_id, state)?,
            entries: IndexEntries::Rows { rows, next: 0 },
            projection: projection.to_vec(),
            output_width: projection.len(),
            entries_read: 0,
        })
    }

    /// The rows of up to `max_entries` entries of an index below `upper`, visible or not. `None`
    /// means that there are no entries left.
    pub(crate) fn next_index_rows(
        &self,
        index_id: IndexId,
        cursor: &mut IndexRangeCursor,
        upper: Option<&[u8]>,
        max_entries: usize,
    ) -> Result<Option<Vec<RowId>>> {
        self.ensure_active()?;
        let (_, db) = self.rows(index_id.is_temp());
        let index = db.get_index_handle(index_id)?;
        let Some(keys) = cursor.next_keys(db.bp, &index, upper, max_entries)? else {
            return Ok(None);
        };
        let rows: Result<Vec<_>> = keys.iter().map(|key| decode_entry_row_id(key)).collect();
        rows.map(Some)
    }

    /// The first row that is visible in a range of an index, and how many entries were read. The
    /// group has the values of the first `columns` of the index. Gives up after more than `most`.
    pub(crate) fn first_index_row(
        &self,
        table_id: TableId,
        index_id: IndexId,
        range: KeyRange,
        columns: usize,
        most: usize,
        is_cancelled: impl Fn() -> bool,
    ) -> Result<(Option<FirstOfGroup>, usize)> {
        let index = self.rows(index_id.is_temp()).1.get_index_handle(index_id)?;
        let projection = &index.def.column_indices[..columns];
        let order = IndexOrder::default();
        let mut scan =
            self.open_owned_index_scan(table_id, index_id, vec![range], order, projection)?;
        // Mostly, the first one is visible.
        let mut step = 1;
        while scan.entries_read <= most && !is_cancelled() {
            // Ends after one row.
            let mut budget = IndexBatchBudget::new(1);
            let Some(rows) =
                self.next_owned_index_rows(&mut scan, step, &mut budget, &is_cancelled)?
            else {
                break;
            };
            if let Some(row) = rows.into_iter().next() {
                let prefix = encode_key_prefix(&row.values);
                return Ok((Some((row.row_id, prefix)), scan.entries_read));
            }
            step = (step * 2).min(256);
        }
        Ok((None, scan.entries_read))
    }

    /// Read the visible rows of up to `max_entries` entries, and stop earlier once `budget` is
    /// used up. The scan then continues with the first entry whose row is not returned. `None`
    /// means that there are no entries left.
    pub(crate) fn next_owned_index_rows(
        &self,
        scan: &mut OwnedIndexScan,
        max_entries: usize,
        budget: &mut IndexBatchBudget,
        is_cancelled: impl Fn() -> bool,
    ) -> Result<Option<Vec<Row>>> {
        self.ensure_active()?;
        if scan.txn_id != self.txn_id() || !Arc::ptr_eq(&scan.db, &self.db) {
            return Err(Error::SqlExec(
                "index scan cursor belongs to a different transaction".into(),
            ));
        }
        let (state, db) = self.rows(scan.table.table_id.is_temp());
        let read = |row_id, budget: &IndexBatchBudget| {
            point_get_within(
                db.bp,
                db.txn_mgr,
                &scan.table,
                row_id,
                Some(&scan.projection),
                &state.snapshot,
                db.sweeper,
                budget.row_limit(),
                &mut LastLeaf::default(),
            )
        };
        let (index, ordered, key_slots) = match &mut scan.entries {
            IndexEntries::Ranges {
                index,
                keys,
                key_slots,
            } => (index, keys, key_slots),
            IndexEntries::Rows { rows, next } => {
                if *next == rows.len() {
                    return Ok(None);
                }
                let end = rows.len().min(*next + max_entries.max(1));
                let mut found = Vec::with_capacity(end - *next);
                while *next < end && !budget.is_used_up() && !is_cancelled() {
                    match read(rows[*next], budget)? {
                        PointRead::Row(row) => {
                            budget.take(estimate_values_row_bytes(&row.values, true));
                            found.push(row);
                        }
                        PointRead::Missing => {}
                        PointRead::TooLong => {
                            budget.close();
                            break;
                        }
                    }
                    *next += 1;
                }
                return Ok(Some(found));
            }
        };
        let Some(keys) = ordered.next_keys(db.bp, index, max_entries)? else {
            return Ok(None);
        };
        scan.entries_read += keys.len();

        let mut rows = Vec::with_capacity(keys.len());
        let mut keys = keys.into_iter();
        while let Some(key) = keys.next() {
            if is_cancelled() {
                break;
            }
            let mut row = match read(decode_entry_row_id(&key)?, budget)? {
                PointRead::Row(row) => row,
                PointRead::Missing => continue,
                PointRead::TooLong => {
                    budget.close();
                    ordered.give_back(keys);
                    ordered.give_back(std::iter::once(key));
                    break;
                }
            };
            if encode_row_key_prefix(&row.values, key_slots) == strip_row_id(&key) {
                row.values.truncate(scan.output_width);
                budget.take(estimate_values_row_bytes(&row.values, true));
                rows.push(row);
                if budget.is_used_up() {
                    ordered.give_back(keys);
                    break;
                }
            }
        }
        Ok(Some(rows))
    }

    /// `false` if the scan has no more entries. If that cannot be found out, the next call of
    /// [`Self::next_owned_index_rows`] says why.
    pub(crate) fn index_scan_may_have_more(&self, scan: &OwnedIndexScan) -> bool {
        let (_, db) = self.rows(scan.table.table_id.is_temp());
        match &scan.entries {
            IndexEntries::Rows { rows, next } => *next < rows.len(),
            IndexEntries::Ranges { index, keys, .. } => {
                keys.may_have_more(db.bp, index).unwrap_or(true)
            }
        }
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
        self.db
            .txn_mgr
            .finish_readonly(self.inner.snapshot.own_txn_id);
        Ok(())
    }
}
