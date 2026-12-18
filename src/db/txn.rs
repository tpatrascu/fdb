use super::*;

impl Database {
    /// Begin a Snapshot Isolation read/write transaction borrowed from `&self`.
    pub fn begin_txn(&self) -> Transaction<'_> {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        Transaction {
            db: self,
            inner: TxnState::new(snapshot, self.records_deltas()),
        }
    }

    /// Begin an owned Snapshot Isolation read/write transaction holding `Arc<Database>`.
    pub fn begin_owned_txn(self: &Arc<Self>) -> OwnedTransaction {
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let snapshot = self.txn_mgr.begin();
        OwnedTransaction {
            db: Arc::clone(self),
            inner: TxnState::new(snapshot, self.records_deltas()),
        }
    }
}

pub(super) struct TxnState {
    pub(super) snapshot: Snapshot,
    pub(super) finished: bool,
    written_rows: HashSet<(TableId, RowId)>,
    // Advisory commit candidates: a concurrent split may migrate our rows to a
    // sibling. Periodic resident sweeps recover those leaves after we commit.
    pub(super) written_leaf_pages: HashSet<PageId>,
    inserted_rows: HashSet<(TableId, RowId)>,
    written_index_entries: Vec<(IndexId, TableId, RowId, Vec<u8>)>,
    pub(super) pending_deltas: HashMap<TableId, Vec<(Vec<Value>, Weight)>>,
    /// Latched once from `Database::delta_recording_armed` when this transaction began: whether
    /// `pending_deltas` is populated at all. Deliberately *not* re-read per mutation -- a
    /// partially recorded buffer would be a silently wrong Z-set, which is worse than either
    /// recording everything or recording nothing.
    record_deltas: bool,
    /// Set when a mutation actually skipped buffering its delta because `record_deltas` is
    /// `false`. `commit` fails closed on it if a consumer appeared in the meantime.
    pub(super) dropped_deltas: bool,
    /// Logical delta rows produced by this transaction, counted whether or not they were
    /// buffered. Bounded by `cdc.max_txn_delta_rows` while recording, and used by
    /// `OwnedTransaction::write_statement` to detect a partially applied statement.
    pub(super) delta_rows: usize,
    /// Approximate in-memory footprint of `pending_deltas`, bounded by
    /// `cdc.max_txn_delta_bytes`. Only accumulated while recording.
    pub(super) delta_bytes: usize,
    abort_only: bool,
}

impl TxnState {
    pub(super) fn new(snapshot: Snapshot, record_deltas: bool) -> Self {
        Self {
            snapshot,
            finished: false,
            written_rows: HashSet::new(),
            written_leaf_pages: HashSet::new(),
            inserted_rows: HashSet::new(),
            written_index_entries: Vec::new(),
            pending_deltas: HashMap::new(),
            record_deltas,
            dropped_deltas: false,
            delta_rows: 0,
            delta_bytes: 0,
            abort_only: false,
        }
    }

    /// Buffer one logical Z-set delta row for `table_id`, or record that it was deliberately
    /// dropped because nothing could consume it.
    ///
    /// The single accounting point for `cdc.max_txn_delta_rows` / `cdc.max_txn_delta_bytes`. A
    /// breach fails the mutation that caused it -- pre-commit, so nothing is durable and nothing
    /// is published -- and marks the transaction abort-only: an `UPDATE` pushes a retraction and
    /// an insertion, so a half-pushed pair must never be allowed to reach `commit`.
    fn push_delta(
        &mut self,
        db: &Database,
        table_id: TableId,
        values: Vec<Value>,
        weight: Weight,
    ) -> Result<()> {
        self.delta_rows += 1;
        if !self.record_deltas {
            // Nothing can consume logical deltas for this transaction, so the buffer (a full
            // second copy of every mutated row) is pure overhead. `commit` re-checks the live
            // predicates and fails closed if a consumer appeared since this transaction began.
            //
            // The *materialisation* of `old_values`/`new_values` still happens inside
            // `btree::{update_row, delete_row}`; skipping that would change those signatures,
            // which is outside this fix.
            self.dropped_deltas = true;
            return Ok(());
        }
        let max_rows = db.config.cdc.max_txn_delta_rows;
        if max_rows != 0 && self.delta_rows > max_rows {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered {} logical delta rows, which exceeds the {max_rows} row \
                 per-transaction limit (cdc.max_txn_delta_rows); split the transaction \
                 into smaller commits",
                self.delta_rows
            )));
        }
        let max_bytes = db.config.cdc.max_txn_delta_bytes;
        let bytes = self.delta_bytes + estimate_delta_row_bytes(&values);
        if max_bytes != 0 && bytes > max_bytes {
            self.abort_only = true;
            return Err(Error::Unsupported(format!(
                "transaction buffered ~{bytes} bytes of logical deltas, which exceeds the \
                 {max_bytes} byte per-transaction limit (cdc.max_txn_delta_bytes); split \
                 the transaction into smaller commits"
            )));
        }
        self.delta_bytes = bytes;
        self.pending_deltas
            .entry(table_id)
            .or_default()
            .push((values, weight));
        Ok(())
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

    pub(super) fn insert(
        &mut self,
        db: &Database,
        table_id: TableId,
        values: Vec<Value>,
    ) -> Result<RowId> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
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
            let entry =
                encode_row_index_entry(&values, &idx.def.column_indices, row_id, page_size)?;
            let has_null = row_key_has_null(&values, &idx.def.column_indices);
            prepared_entries.push((Arc::clone(idx), entry, has_null));
        }

        // Hold the table's index maintenance exclusion across uniqueness validation, the base
        // write and the secondary insertions, so `VACUUM` cannot decide an entry is dead and
        // then prune it after this row has made it live again.
        let _maintenance =
            (!indexes.is_empty()).then(|| handle.index_maintenance_lock.read().unwrap());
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
        self.push_delta(db, table_id, values, 1)?;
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
            self.push_delta(db, table_id, outcome.old_values, -1)?;
            self.push_delta(db, table_id, outcome.new_values, 1)?;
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
        let has_unique = indexes.iter().any(|idx| idx.def.unique);
        let _unique_guard = has_unique.then(|| handle.unique_lock.lock().unwrap());

        let Some(existing) = point_get(&db.bp, &db.txn_mgr, &handle, row_id, None, &self.snapshot)?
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
        self.push_delta(db, table_id, outcome.old_values, -1)?;
        self.push_delta(db, table_id, outcome.new_values, 1)?;
        Ok(true)
    }

    /// Marks the row's version deleted without clearing its slot, so the row's indexed
    /// prefixes are unchanged and no `index_maintenance_lock` is needed (see the invariant on
    /// `btree::row_has_live_key`).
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
        self.push_delta(db, table_id, outcome.old_values, -1)?;
        Ok(true)
    }

    fn pax_cursor<'a>(
        &'a self,
        db: &'a Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'a>> {
        self.ensure_active()?;
        let handle = db.get_table_handle(table_id)?;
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
            &db.bp,
            &db.txn_mgr,
            PaxCursorTable::Shared(handle),
            schema,
            range,
            projection,
            include_row_id,
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
        ))
    }

    fn scan_arrow(
        &self,
        db: &Database,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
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
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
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
        max_rows: Option<usize>,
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
            &self.snapshot,
            Some(&db.hint_sweeper),
            db.config.exec.pax_scan_config(),
            max_rows,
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

    fn index_get(
        &self,
        db: &Database,
        index_id: IndexId,
        key_values: &[Value],
    ) -> Result<Vec<RowId>> {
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

    /// Consolidate pending per-table deltas into pure Z-set `ExecBatch`es for synchronous views
    /// and pre-encode bounded WAL chunks + `.clog` frame payload outside `commit_assign_lock`.
    fn prepare_commit_deltas(
        &self,
        db: &Database,
        record_cdc: bool,
        need_views: bool,
    ) -> Result<PreparedCommitDeltas> {
        if self.pending_deltas.is_empty() || (!record_cdc && !need_views) {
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
        let chunk_rows = db.config.cdc.wal_chunk_rows.max(1);
        let chunk_bytes = db.config.cdc.wal_chunk_bytes.max(1);

        for tid in table_ids {
            let rows = &self.pending_deltas[&tid];
            if rows.is_empty() {
                continue;
            }
            let schema = db.table_schema(tid)?;
            let Some(consolidated) = consolidate_pending_deltas(&schema, rows)? else {
                continue;
            };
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
            // Deferring this to `SegmentWriter::append_frame` (Stage 3, after `TxnCommit` is
            // already fsynced) would durably commit a transaction whose CDC frame can never be
            // written, and the WAL-tail projection would then rebuild the same unwritable frame
            // on every subsequent `Database::open`.
            check_cdc_frame_fits(&db.config.cdc, frame.len())?;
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

    pub(super) fn commit(&mut self, db: &Database) -> Result<u64> {
        self.commit_with_stats(db, None)
    }

    fn commit_with_stats(
        &mut self,
        db: &Database,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<u64> {
        self.ensure_active()?;
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let _ddl_gate = db.commit_ddl_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        let serialize_sync = !db.config.group_commit.enabled;

        let record_cdc = !self.pending_deltas.is_empty() && db.cdc.should_record();
        let has_sync_views = !self.pending_deltas.is_empty()
            && db.views.has_sync_views_for_any(self.pending_deltas.keys());

        // Fail closed if a consumer appeared after this transaction dropped its logical deltas.
        //
        // `record_cdc`/`has_sync_views` above are gated on a non-empty buffer, so both are
        // `false` exactly when the buffer was dropped -- the reconciliation needs the *un-gated*
        // live predicates. `written_rows` carries the `TableId` of every mutated row, so it
        // supplies the touched tables that `pending_deltas` no longer can (conservatively: it
        // also retains rows whose write found nothing to update, which can only make this check
        // stricter).
        //
        // Committing here would publish a `commit_ts` that is in neither the new consumer's
        // snapshot nor its tail -- the lost-commit hole F-004 closed. See
        // `Database::create_cdc_slot_with_snapshot`. Nothing has been staged yet (this runs
        // before `prepare_commit_deltas` and `execute_commit_stages`), so returning here leaves
        // exactly the state an oversized-frame rejection does: `finished` stays `false` and
        // `Drop`/`abort` undo the row versions.
        if self.dropped_deltas
            && (db.cdc.should_record()
                || db
                    .views
                    .has_views_for_any(self.written_rows.iter().map(|(tid, _)| tid)))
        {
            self.abort_only = true;
            return Err(Error::CdcConsumerRaced { txn: txn_id });
        }

        let PreparedCommitDeltas {
            view_deltas,
            wal_chunks,
            cdc_frame,
        } = self.prepare_commit_deltas(db, record_cdc, has_sync_views)?;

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

        let CommitStagesOk {
            commit_ts,
            view_outcome,
            cdc_outcome,
        } = if view_deltas.is_empty() {
            db.execute_commit_stages(
                txn_id,
                serialize_sync,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |_, _| RetiredViewResources::default(),
            )?
        } else if serialize_sync {
            db.views
                .commit_deltas_with_publish(&view_deltas, stats, |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        true,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                })?
        } else if let Some(prepared) = db.views.prepare_for_group_commit(&view_deltas)? {
            #[cfg(test)]
            {
                let hook = db.test_after_view_prepare_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            db.execute_commit_stages(
                txn_id,
                false,
                &wal_chunks,
                cdc_frame_ref,
                &mut self.finished,
                |ts, tid| prepared.apply(ts, tid),
            )?
        } else {
            // Exact validation and topological preparation, serialized per view before TxnCommit.
            db.views
                .commit_deltas_with_publish(&view_deltas, stats, |apply_views| {
                    db.execute_commit_stages(
                        txn_id,
                        false,
                        &wal_chunks,
                        cdc_frame_ref,
                        &mut self.finished,
                        apply_views,
                    )
                })?
        };

        if self.finished {
            self.pending_deltas.clear();
            if !self.written_leaf_pages.is_empty() {
                db.hint_sweeper
                    .enqueue_pages(self.written_leaf_pages.drain());
            }
        }
        drop(_ddl_gate);
        drop(_checkpoint);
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
        self.written_leaf_pages.clear();
        let _checkpoint = db.checkpoint_gate.read().unwrap();
        let txn_id = self.snapshot.own_txn_id;
        db.txn_mgr.abort(txn_id, &db.wal)?;
        for (table_id, row_id) in self.written_rows.drain() {
            let handle = db.get_table_handle(table_id)?;
            undo_row(&db.bp, &handle, row_id, txn_id)?;
        }
        // Undo only removes slots and index entries, never introduces a prefix, so it needs no
        // `index_maintenance_lock` (see the invariant on `btree::row_has_live_key`). A vacuum
        // racing here either still sees the slot and keeps the entry, or sees it gone and
        // prunes the same entry this loop would have deleted.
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
    pub(super) db: &'db Database,
    pub(super) inner: TxnState,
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

    /// Insert a new row and return its stable clustered `RowId`.
    pub fn insert(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId> {
        self.inner.insert(self.db, table_id, values)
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

    /// Logically delete `row_id` under MVCC without moving data.
    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(self.db, table_id, row_id)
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
        self.inner
            .pax_cursor(self.db, table_id, range, projection, include_row_id)
    }

    /// Apache Arrow vectorized scan of visible rows over `range`.
    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner
            .scan_arrow(self.db, table_id, range, projection, include_row_id)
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
        self.inner.scan_arrow_streaming(
            self.db,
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

    /// Commit the transaction and credit any synchronous DBSP spine compactions applied during
    /// Stage 3 into `stats`.
    pub fn commit_with_stats(mut self, stats: &AtomicExecutionStats) -> Result<u64> {
        self.inner.commit_with_stats(self.db, Some(stats))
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
    pub(super) db: Arc<Database>,
    pub(super) inner: TxnState,
}

pub(crate) struct OwnedIndexScan {
    db: Arc<Database>,
    txn_id: TxnId,
    table: Arc<TableHandle>,
    index: Arc<IndexHandle>,
    cursor: IndexRangeCursor,
    projection: Vec<usize>,
    output_width: usize,
    key_slots: Vec<usize>,
}

impl OwnedTransaction {
    pub(crate) fn ensure_active(&self) -> Result<()> {
        self.inner.ensure_active()
    }

    pub(crate) fn write_statement<T>(
        &mut self,
        execute: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        // Counts every delta the transaction produced, including the ones a non-recording
        // transaction dropped, so this check is independent of whether `pending_deltas` is
        // being buffered at all.
        let before = self.inner.delta_rows;
        let result = execute(self);
        // Every successful row mutation has a pending delta, including repeated
        // writes to the same RowId. An incomplete storage write marks itself.
        if result.is_err() && self.inner.delta_rows != before {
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
        self.inner.insert(&self.db, table_id, values)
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

    pub fn delete(&mut self, table_id: TableId, row_id: RowId) -> Result<bool> {
        self.inner.delete(&self.db, table_id, row_id)
    }

    /// Open an Arrow cursor over the half-open row ID range using this transaction's snapshot.
    /// See [`Transaction::pax_cursor`] for projection and batching behavior.
    pub fn pax_cursor(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<PaxRangeCursor<'_>> {
        self.inner
            .pax_cursor(&self.db, table_id, range, projection, include_row_id)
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
        let handle = self.db.get_table_handle(table_id)?;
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
        filter: Option<(&crate::exec::LeafFilter, &crate::exec::ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        cursor.poll_batch(
            &self.db.bp,
            &self.db.txn_mgr,
            &self.inner.snapshot,
            Some(&self.db.hint_sweeper),
            leaf_only,
            filter,
        )
    }

    pub fn scan_arrow(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.inner
            .scan_arrow(&self.db, table_id, range, projection, include_row_id)
    }

    pub fn scan_arrow_streaming(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.scan_arrow_streaming_with_limit(
            table_id,
            range,
            projection,
            include_row_id,
            None,
            on_batch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_arrow_streaming_with_limit(
        &self,
        table_id: TableId,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        max_rows: Option<usize>,
        on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
    ) -> Result<()> {
        self.inner.scan_arrow_streaming(
            &self.db,
            table_id,
            range,
            projection,
            include_row_id,
            max_rows,
            on_batch,
        )
    }

    pub fn scan_all_arrow(
        &self,
        table_id: TableId,
        projection: Option<&[usize]>,
    ) -> Result<Vec<ArrowPaxBatch>> {
        self.scan_arrow(table_id, RowId(0)..RowId(u64::MAX), projection, false)
    }

    pub(crate) fn open_owned_index_scan(
        &self,
        table_id: TableId,
        index_id: IndexId,
        lower: &[u8],
        projection: &[usize],
    ) -> Result<OwnedIndexScan> {
        self.ensure_active()?;
        let index = self.db.get_index_handle(index_id)?;
        if index.table_id() != table_id {
            return Err(Error::InvalidSchema(format!(
                "index '{}' does not belong to table {}",
                index.def.name, table_id.0
            )));
        }
        let table = self.db.get_table_handle(table_id)?;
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
        for &column in &index.def.column_indices {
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
            index,
            cursor: IndexRangeCursor::new(lower),
            projection: fetch_projection,
            output_width: projection.len(),
            key_slots,
        })
    }

    pub(crate) fn next_owned_index_rows(
        &self,
        scan: &mut OwnedIndexScan,
        upper: Option<&[u8]>,
        max_entries: usize,
        is_cancelled: impl Fn() -> bool,
    ) -> Result<Option<Vec<Row>>> {
        self.ensure_active()?;
        if scan.txn_id != self.txn_id() || !Arc::ptr_eq(&scan.db, &self.db) {
            return Err(Error::SqlExec(
                "index scan cursor belongs to a different transaction".into(),
            ));
        }
        let Some(keys) = scan
            .cursor
            .next_keys(&self.db.bp, &scan.index, upper, max_entries)?
        else {
            return Ok(None);
        };

        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            if is_cancelled() {
                break;
            }
            let row_id = decode_entry_row_id(&key)?;
            let Some(mut row) = point_get_with_sweeper(
                &self.db.bp,
                &self.db.txn_mgr,
                &scan.table,
                row_id,
                Some(&scan.projection),
                &self.inner.snapshot,
                Some(&self.db.hint_sweeper),
            )?
            else {
                continue;
            };
            if encode_row_key_prefix(&row.values, &scan.key_slots) == strip_row_id(&key) {
                row.values.truncate(scan.output_width);
                rows.push(row);
            }
        }
        Ok(Some(rows))
    }

    /// Stream candidate `RowId`s in `[lower, upper)`, invoking callbacks outside index locks.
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

    /// Commit the transaction and credit any synchronous DBSP spine compactions applied during
    /// Stage 3 into `stats`.
    pub fn commit_with_stats(mut self, stats: &AtomicExecutionStats) -> Result<u64> {
        self.inner.commit_with_stats(&self.db, Some(stats))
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
        self.db
            .txn_mgr
            .finish_readonly(self.inner.snapshot.own_txn_id);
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
