//! Cursors over the PAX leaves of a table, which return the visible rows as Arrow batches.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    GenericByteViewArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray, UInt16Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use arrow_select::{filter, take};

use crate::btree::{TableHandle, descend_to_leaf};
use crate::error::{Error, Result};
#[cfg(test)]
use crate::exec::profile;
use crate::exec::{
    ArrowPaxBatch, ColumnPredicate, ExecBatch, ExecBatchCoalescer, ExecContext, PaxScanConfig,
    batch, pipeline, spill,
};
use crate::mvcc::hint_sweeper::HintSweeper;
use crate::mvcc::txn::{HistoryRead, Snapshot, TxnManager};
use crate::page::pax_leaf::PaxLeafRef;
use crate::storage::buffer_pool::{BufferPool, FetchHint};
use crate::types::{PageId, RowId, TableSchema};

fn detach_nulls(nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
    let nulls = nulls?;
    if nulls.null_count() == 0 {
        return None;
    }
    let inner = nulls.inner();
    let copied = Buffer::from_slice_ref(inner.inner().as_slice());
    Some(NullBuffer::new(BooleanBuffer::new(
        copied,
        inner.offset(),
        inner.len(),
    )))
}

fn detach_byte_view<T: ByteViewType>(arr: &GenericByteViewArray<T>) -> GenericByteViewArray<T> {
    let nulls = detach_nulls(arr.nulls());
    if arr.total_buffer_bytes_used() == 0 {
        let views = ScalarBuffer::<u128>::from(arr.views().as_ref().to_vec());
        // SAFETY: `arr` was validated upon construction and `total_buffer_bytes_used() == 0`
        // guarantees every non-null view is inline (<= 12 bytes), requiring zero data buffers.
        unsafe { GenericByteViewArray::<T>::new_unchecked(views, Arc::from([]), nulls) }
    } else {
        let compacted = arr.gc();
        let views = compacted.views().clone();
        let data_buffers = Arc::clone(compacted.data_buffers());
        // SAFETY: `compacted` was built by `GenericByteViewArray::gc()`, so `views` and
        // `data_buffers` are valid and detached, and `nulls` is a detached copy of `arr.nulls()`.
        unsafe { GenericByteViewArray::<T>::new_unchecked(views, data_buffers, nulls) }
    }
}

/// Bulk-copy all columns of a 100%-visible leaf batch out of `page_buf` so the page buffer's
/// `Arc` reference count immediately drops back to 1 (avoiding `arrow_select::filter`'s
/// `IterationStrategy::All` zero-copy slice).
fn detach_full_batch(raw_batch: &RecordBatch) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(raw_batch.num_columns());
    for col in raw_batch.columns() {
        macro_rules! detach_primitive {
            ($array:ty, $native:ty) => {{
                let arr = col.as_any().downcast_ref::<$array>().unwrap();
                let copied = Buffer::from_slice_ref(arr.values().as_ref());
                let scalar = ScalarBuffer::<$native>::new(copied, 0, arr.len());
                Arc::new(<$array>::new(scalar, detach_nulls(arr.nulls()))) as ArrayRef
            }};
        }

        let detached = match col.data_type() {
            DataType::Boolean => {
                let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                let inner = arr.values();
                let copied = Buffer::from_slice_ref(inner.inner().as_slice());
                let bb = BooleanBuffer::new(copied, inner.offset(), inner.len());
                Arc::new(BooleanArray::new(bb, detach_nulls(arr.nulls()))) as ArrayRef
            }
            // Packed PAX lists are decoded into independent Arrow buffers upfront.
            DataType::List(_) => Arc::clone(col),
            DataType::Int32 => detach_primitive!(Int32Array, i32),
            DataType::Int64 => detach_primitive!(Int64Array, i64),
            DataType::UInt64 => detach_primitive!(UInt64Array, u64),
            DataType::Float32 => detach_primitive!(Float32Array, f32),
            DataType::Float64 => detach_primitive!(Float64Array, f64),
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                detach_primitive!(TimestampMicrosecondArray, i64)
            }
            DataType::Utf8View => {
                let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                Arc::new(detach_byte_view(arr)) as ArrayRef
            }
            DataType::BinaryView => {
                let arr = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                Arc::new(detach_byte_view(arr)) as ArrayRef
            }
            other => {
                return Err(Error::Unsupported(format!(
                    "cannot project Arrow type {other}"
                )));
            }
        };
        columns.push(detached);
    }

    let options = RecordBatchOptions::new().with_row_count(Some(raw_batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        raw_batch.schema(),
        columns,
        &options,
    )?)
}

/// Compact `StringViewArray`/`BinaryViewArray` columns via `.gc()` so filtered/taken batches
/// never retain `page_buf` in `data_buffers()`.
#[inline]
fn compact_byte_view_columns(batch: RecordBatch) -> Result<RecordBatch> {
    batch::compact_owned_byte_view_record_batch(batch)
}

fn validate_pax_projection_types(batch: &RecordBatch) -> Result<()> {
    for column in batch.columns() {
        let data_type = column.data_type();
        if crate::types::DataType::from_arrow_type(data_type).is_none() {
            return Err(Error::Unsupported(format!(
                "cannot project Arrow type {data_type}"
            )));
        }
    }
    Ok(())
}

/// Vectorized extraction of visible rows out of a zero-copy PAX leaf `RecordBatch`.
///
/// Uses `detach_full_batch` when 100% of slots are selected, `arrow_select::filter` when the
/// selection is dense (>= 25% of slots and `mask` is available), and `arrow_select::take` when
/// selective or range-trimmed — compacting `Utf8View`/`BinaryView` buffers so the returned
/// `RecordBatch` never holds references to `page_buf`.
fn extract_selected_rows(
    raw_batch: &RecordBatch,
    selection: Vec<u16>,
    mask: Option<&BooleanArray>,
) -> Result<RecordBatch> {
    validate_pax_projection_types(raw_batch)?;
    let selected = selection.len();
    if selected == 0 {
        return Ok(RecordBatch::new_empty(raw_batch.schema()));
    }
    if raw_batch.num_columns() == 0 {
        let options = RecordBatchOptions::new().with_row_count(Some(selected));
        return Ok(RecordBatch::try_new_with_options(
            raw_batch.schema(),
            Vec::new(),
            &options,
        )?);
    }
    if selected == raw_batch.num_rows() {
        let out = detach_full_batch(raw_batch)?;
        #[cfg(test)]
        profile::transfer("pax", raw_batch, None, &out, None);
        return Ok(out);
    }
    let extracted = if let Some(arrow_mask) = mask
        && selected * 4 >= raw_batch.num_rows()
    {
        filter::filter_record_batch(raw_batch, arrow_mask)?
    } else {
        let indices = UInt16Array::from(selection);
        take::take_record_batch(raw_batch, &indices)?
    };
    #[cfg(test)]
    profile::transfer("pax", raw_batch, None, &extracted, None);
    compact_byte_view_columns(extracted)
}

pub(crate) enum PaxCursorTable<'a> {
    Borrowed(&'a TableHandle),
    Shared(Arc<TableHandle>),
}

impl AsRef<TableHandle> for PaxCursorTable<'_> {
    fn as_ref(&self) -> &TableHandle {
        match self {
            Self::Borrowed(table) => table,
            Self::Shared(table) => table,
        }
    }
}

/// Lifetime-free fence-key PAX leaf-chunk traversal state shared by [`PaxRangeCursor`]
/// and [`OwnedPaxCursor`].
struct PaxLeafChunkState {
    range: Range<RowId>,
    next_cursor: RowId,
    chunk_floor: RowId,
    cached_next_leaf: PageId,
    last_smo_epoch: u64,
    exhausted: bool,
    max_chunk_leaves: usize,
    cur_chunk_leaves: usize,
    buffered_leaves: VecDeque<(PageId, Buffer)>,
}

impl PaxLeafChunkState {
    fn new(range: Range<RowId>, chunk_leaves: usize) -> Self {
        let exhausted = range.start >= range.end;
        let max_chunk_leaves = chunk_leaves.max(1);
        Self {
            next_cursor: range.start,
            chunk_floor: range.start,
            range,
            cached_next_leaf: PageId::NONE,
            last_smo_epoch: u64::MAX,
            exhausted,
            max_chunk_leaves,
            cur_chunk_leaves: max_chunk_leaves.min(4),
            buffered_leaves: VecDeque::new(),
        }
    }

    fn next_leaf(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
    ) -> Result<Option<(PageId, Buffer)>> {
        if self.buffered_leaves.is_empty() {
            self.refill_chunk(bp, table)?;
        }
        Ok(self.buffered_leaves.pop_front())
    }

    /// Snapshot the next bounded chunk of PAX leaf `Buffer`s under a brief `smo_lock.read()`,
    /// recording the fence key (`max_key`) for exact continuation across concurrent splits.
    fn refill_chunk(&mut self, bp: &BufferPool, table: &TableHandle) -> Result<()> {
        if self.exhausted {
            return Ok(());
        }
        let chunk_limit = self.cur_chunk_leaves;
        {
            let _smo = table.smo_lock.read().unwrap();
            table.ensure_structure_ready()?;
            let epoch = table.smo_epoch();
            let reuse_sibling = epoch == self.last_smo_epoch && !self.cached_next_leaf.is_none();
            let mut cur = if reuse_sibling {
                self.cached_next_leaf
            } else {
                descend_to_leaf(bp, table, self.next_cursor)?.0
            };
            self.chunk_floor = self.next_cursor;

            let mut taken = 0usize;
            let mut last_max = self.next_cursor;
            let mut last_next = PageId::NONE;
            while !cur.is_none() && taken < chunk_limit && last_max < self.range.end {
                let page_buf = bp.fetch_arrow_snapshot_with_hint(cur, FetchHint::BulkScan)?;
                let leaf = PaxLeafRef::new(page_buf.as_slice())?;
                if leaf.min_key() >= self.range.end {
                    self.exhausted = true;
                    break;
                }
                leaf.validate_scan_fence(last_max, taken == 0 && !reuse_sibling)?;
                last_max = leaf.max_key();
                last_next = leaf.next_leaf();
                self.buffered_leaves.push_back((cur, page_buf));
                taken += 1;
                cur = last_next;
            }

            if self.exhausted || last_next.is_none() || last_max >= self.range.end {
                self.exhausted = true;
            } else {
                self.next_cursor = last_max;
                self.cached_next_leaf = last_next;
                self.last_smo_epoch = epoch;
            }
        }
        // `smo_lock.read()` is dropped before extraction and downstream processing.
        self.cur_chunk_leaves =
            (self.cur_chunk_leaves.saturating_mul(2)).min(self.max_chunk_leaves);
        Ok(())
    }
}

/// Remainder of a single PAX leaf whose visible selection exceeded `target_batch_bytes` or
/// `target_batch_size`, extracted in bounded byte chunks without reading unselected overflow pages.
struct PendingLeafExtraction {
    page_buf: Buffer,
    selection: Vec<u16>,
    offset: usize,
    /// Leaf to report to the hint sweeper once the last chunk drops `page_buf`, so quiet-read
    /// stamping still sees `strong_count == 1` (zero CoW).
    quiet_leaf: Option<PageId>,
}

/// Lifetime-free core PAX visibility-extraction and coalescing state machine shared by both
/// [`PaxRangeCursor`] (borrowed handle API) and [`OwnedPaxCursor`] (`'static + Send` pipeline API).
struct PaxCursorCore {
    chunks: PaxLeafChunkState,
    schema: TableSchema,
    projection: Option<Vec<usize>>,
    include_row_id: bool,
    target_batch_size: usize,
    target_batch_bytes: usize,
    pending_leaf: Option<PendingLeafExtraction>,
    finished: bool,
    failed: bool,
    occupancy: Option<(u64, u64, u64)>,
    coalescer: ExecBatchCoalescer,
}

impl PaxCursorCore {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table: &TableHandle,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        config: PaxScanConfig,
    ) -> Self {
        let arrow_schema: SchemaRef = schema.to_arrow_schema(projection, include_row_id);
        let occupancy = (range.start <= RowId(1) && range.end == RowId(u64::MAX))
            .then(|| (table.smo_epoch(), 0, 0));
        let target_batch_size = config.target_batch_size.max(1);
        let target_batch_bytes = config.target_batch_bytes.max(1);
        Self {
            chunks: PaxLeafChunkState::new(range, config.cursor_chunk_leaves),
            schema,
            projection: projection.map(|p| p.to_vec()),
            include_row_id,
            target_batch_size,
            target_batch_bytes,
            pending_leaf: None,
            finished: false,
            failed: false,
            occupancy,
            coalescer: ExecBatchCoalescer::with_byte_limit(
                arrow_schema,
                target_batch_size,
                target_batch_bytes,
            ),
        }
    }

    fn extract_next_leaf_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        let ovf_reader = bp.overflow_store();
        if let Some(mut pending) = self.pending_leaf.take() {
            let leaf = PaxLeafRef::new(pending.page_buf.as_slice())?;
            let remaining = &pending.selection[pending.offset..];
            let chunk_len = leaf.chunk_selection_by_bytes(
                &self.schema,
                self.projection.as_deref(),
                self.include_row_id,
                remaining,
                self.target_batch_size,
                self.target_batch_bytes,
            )?;
            let sub = &remaining[..chunk_len];
            let raw_batch = leaf.to_arrow_record_batch_selected(
                &pending.page_buf,
                &self.schema,
                self.projection.as_deref(),
                self.include_row_id,
                &ovf_reader,
                |slot| sub.binary_search(&(slot as u16)).is_ok(),
            )?;
            let batch = extract_selected_rows(&raw_batch, sub.to_vec(), None)?;
            drop(raw_batch);
            pending.offset += chunk_len;
            if pending.offset < pending.selection.len() {
                self.pending_leaf = Some(pending);
            } else {
                let quiet_leaf = pending.quiet_leaf;
                drop(pending);
                if let (Some(leaf_id), Some(sweeper)) = (quiet_leaf, hint_sweeper) {
                    sweeper.on_quiet_scan_leaf(leaf_id);
                }
            }
            return Ok(Some(batch));
        }

        while let Some((leaf_id, page_buf)) = self.chunks.next_leaf(bp, table)? {
            let (batch_opt, pending_opt, has_unhinted_committed) = {
                let leaf = PaxLeafRef::new(page_buf.as_slice())?;
                let mut vis = txn_mgr.build_visibility(&leaf, snap);
                let effective_start = self.chunks.chunk_floor;
                let needs_range_trim =
                    leaf.min_key() < effective_start || leaf.max_key() > self.chunks.range.end;
                if needs_range_trim {
                    let row_ids = leaf.row_ids();
                    let active_range = effective_start..self.chunks.range.end;
                    vis.selection
                        .retain(|&slot| active_range.contains(&RowId(row_ids[usize::from(slot)])));
                }
                // Only an exact, total predicate can run over all physical slots.
                // Keep TRUE in the visible range. Once the selection changes,
                // the old visibility mask no longer describes it, so it is
                // rebuilt from the selection before it drives extraction.
                if let Some((bound, ctx)) = filter {
                    ctx.op_context().check_cancelled()?;
                    ctx.stats.add_rows_scanned(vis.selection.len() as u64);
                    if !vis.selection.is_empty() {
                        let mut scratch = ctx
                            .op_context()
                            .reserve_memory("leaf_predicate", spill::ReservationKind::Olap);
                        let bitmap = leaf.slot_capacity().div_ceil(512) * 64;
                        pipeline::pressure::request_relief(
                            &mut scratch,
                            bitmap * 2 * bound.mask_count,
                            ctx,
                        )?;
                        let operands = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            Some(&bound.projection),
                            bound.row_id,
                            &ovf_reader,
                            |_| false,
                        )?;
                        let result = bound.predicate.eval(&operands)?;
                        #[cfg(test)]
                        profile::event("leaf_predicate", result.len().div_ceil(8));
                        let before = vis.selection.len();
                        vis.selection
                            .retain(|&s| result.is_valid(s as usize) && result.value(s as usize));
                        if needs_range_trim || vis.selection.len() != before {
                            let slots = vis.arrow_mask.len();
                            let mut bits = arrow_buffer::BooleanBufferBuilder::new(slots);
                            bits.append_n(slots, false);
                            for &slot in &vis.selection {
                                bits.set_bit(usize::from(slot), true);
                            }
                            vis.arrow_mask = BooleanArray::new(bits.finish(), None);
                        }
                    }
                }
                // With a bound filter the mask is exact again. Extraction can
                // use it instead of searching the selection for every slot.
                let needs_range_trim = needs_range_trim && filter.is_none();
                if let Some((_, rows, leaves)) = &mut self.occupancy {
                    *rows += leaf.estimated_live_rows() as u64;
                    *leaves += 1;
                }
                if vis.selection.is_empty() {
                    (None, None, vis.has_unhinted_committed)
                } else {
                    let chunk_len = leaf.chunk_selection_by_bytes(
                        &self.schema,
                        self.projection.as_deref(),
                        self.include_row_id,
                        &vis.selection,
                        self.target_batch_size,
                        self.target_batch_bytes,
                    )?;
                    if chunk_len >= vis.selection.len() {
                        let raw_batch = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            self.projection.as_deref(),
                            self.include_row_id,
                            &ovf_reader,
                            |slot| {
                                if needs_range_trim {
                                    vis.selection.binary_search(&(slot as u16)).is_ok()
                                } else {
                                    vis.arrow_mask.value(slot)
                                }
                            },
                        )?;
                        let mask = (!needs_range_trim).then_some(&vis.arrow_mask);
                        let batch = extract_selected_rows(&raw_batch, vis.selection, mask)?;
                        (Some(batch), None, vis.has_unhinted_committed)
                    } else {
                        let sub = &vis.selection[..chunk_len];
                        let raw_batch = leaf.to_arrow_record_batch_selected(
                            &page_buf,
                            &self.schema,
                            self.projection.as_deref(),
                            self.include_row_id,
                            &ovf_reader,
                            |slot| sub.binary_search(&(slot as u16)).is_ok(),
                        )?;
                        let batch = extract_selected_rows(&raw_batch, sub.to_vec(), None)?;
                        let pending = PendingLeafExtraction {
                            page_buf: page_buf.clone(),
                            selection: vis.selection,
                            offset: chunk_len,
                            quiet_leaf: vis.has_unhinted_committed.then_some(leaf_id),
                        };
                        // The pending remainder reports the leaf after its last chunk.
                        (Some(batch), Some(pending), false)
                    }
                }
            };
            // Drop `page_buf` before notifying the sweeper so quiet scans see
            // `strong_count == 1` (zero CoW!).
            drop(page_buf);
            self.pending_leaf = pending_opt;
            if has_unhinted_committed && let Some(sweeper) = hint_sweeper {
                sweeper.on_quiet_scan_leaf(leaf_id);
            }
            if let Some(batch) = batch_opt {
                return Ok(Some(batch));
            }
        }
        if let Some((epoch, rows, leaves)) = self.occupancy.take()
            && leaves > 0
            && epoch == table.smo_epoch()
        {
            table.record_leaf_occupancy(rows, leaves);
        }
        Ok(None)
    }

    fn coalesce_next_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.coalescer.next_completed() {
                return Ok(Some(batch.into_record_batch()));
            }
            if self.finished {
                return Ok(None);
            }
            match self.extract_next_leaf_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)? {
                Some(leaf_batch) => {
                    self.coalescer.push(ExecBatch::new(leaf_batch))?;
                }
                None => {
                    self.finished = true;
                    self.coalescer.finish()?;
                }
            }
        }
    }

    fn is_exhausted(&self, leaf_only: bool) -> bool {
        if self.failed {
            return false;
        }
        if leaf_only {
            self.pending_leaf.is_none()
                && self.chunks.buffered_leaves.is_empty()
                && self.chunks.exhausted
        } else {
            (self.finished && self.coalescer.completed_is_empty())
                || (self.pending_leaf.is_none()
                    && self.chunks.buffered_leaves.is_empty()
                    && self.chunks.exhausted
                    && self.coalescer.is_empty())
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_batch(
        &mut self,
        bp: &BufferPool,
        table: &TableHandle,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        leaf_only: bool,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        if self.failed {
            return Err(Error::ScanCursorFailed);
        }
        let result = if leaf_only {
            self.extract_next_leaf_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)
        } else {
            self.coalesce_next_batch(bp, table, txn_mgr, snap, hint_sweeper, filter)
        };
        if result.is_err() {
            self.failed = true;
            self.pending_leaf = None;
            self.chunks.buffered_leaves.clear();
            self.occupancy = None;
        }
        result
    }
}

/// Fence-key cursor scanning `[range.start, range.end)` in bounded leaf chunks.
/// The table structure lock is released before extraction and callbacks.
/// Use either [`Self::next_batch`] or [`Self::next_leaf_batch`] throughout a scan.
pub struct PaxRangeCursor<'a> {
    bp: &'a BufferPool,
    txn_mgr: &'a TxnManager,
    table: PaxCursorTable<'a>,
    snap: &'a Snapshot,
    hint_sweeper: Option<&'a HintSweeper>,
    history: Option<HistoryRead<'a>>,
    core: PaxCursorCore,
}

impl<'a> PaxRangeCursor<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        bp: &'a BufferPool,
        txn_mgr: &'a TxnManager,
        table: &'a TableHandle,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        snap: &'a Snapshot,
        config: PaxScanConfig,
    ) -> Self {
        Self::with_sweeper(
            bp,
            txn_mgr,
            PaxCursorTable::Borrowed(table),
            table.schema_snapshot(),
            range,
            projection,
            include_row_id,
            snap,
            None,
            config,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_sweeper(
        bp: &'a BufferPool,
        txn_mgr: &'a TxnManager,
        table: PaxCursorTable<'a>,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        snap: &'a Snapshot,
        hint_sweeper: Option<&'a HintSweeper>,
        config: PaxScanConfig,
    ) -> Self {
        let core = PaxCursorCore::new(
            table.as_ref(),
            schema,
            range,
            projection,
            include_row_id,
            config,
        );
        let history = (snap.own_txn_id.is_none() && !core.chunks.exhausted).then(|| {
            let _smo = table.as_ref().smo_lock.read().unwrap();
            txn_mgr.retain_history(snap.read_ts)
        });
        Self {
            bp,
            txn_mgr,
            table,
            snap,
            hint_sweeper,
            history,
            core,
        }
    }

    /// Return the next non-empty detached per-leaf `RecordBatch` (without coalescing).
    /// A read error ends the cursor. Subsequent reads return `Error::ScanCursorFailed`.
    pub fn next_leaf_batch(&mut self) -> Result<Option<RecordBatch>> {
        let result = self.core.poll_batch(
            self.bp,
            self.table.as_ref(),
            self.txn_mgr,
            self.snap,
            self.hint_sweeper,
            true,
            None,
        );
        if matches!(result, Ok(None) | Err(_)) {
            self.history = None;
        }
        result
    }

    /// Return the next coalesced `RecordBatch` (targeting `config.target_batch_size` rows).
    /// A read error ends the cursor. Subsequent reads return `Error::ScanCursorFailed`.
    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let result = self.core.poll_batch(
            self.bp,
            self.table.as_ref(),
            self.txn_mgr,
            self.snap,
            self.hint_sweeper,
            false,
            None,
        );
        if self.core.finished || matches!(result, Ok(None) | Err(_)) {
            self.history = None;
        }
        result
    }
}

/// Owned `'static + Send` fence-key PAX cursor state for morsel-driven push pipelines.
///
/// Shares [`PaxCursorCore`] with [`PaxRangeCursor`] while borrowing `&BufferPool`,
/// `&TxnManager`, `&Snapshot`, and `Option<&HintSweeper>` only during each poll.
pub(crate) struct OwnedPaxCursor {
    table: Arc<TableHandle>,
    core: PaxCursorCore,
}

impl OwnedPaxCursor {
    pub(crate) fn table_id(&self) -> crate::types::TableId {
        self.table.table_id
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: Arc<TableHandle>,
        schema: TableSchema,
        range: Range<RowId>,
        projection: Option<&[usize]>,
        include_row_id: bool,
        config: PaxScanConfig,
    ) -> Self {
        let core = PaxCursorCore::new(&table, schema, range, projection, include_row_id, config);
        Self { table, core }
    }

    pub(crate) fn is_exhausted(&self, leaf_only: bool) -> bool {
        self.core.is_exhausted(leaf_only)
    }

    pub(crate) fn poll_batch(
        &mut self,
        bp: &BufferPool,
        txn_mgr: &TxnManager,
        snap: &Snapshot,
        hint_sweeper: Option<&HintSweeper>,
        leaf_only: bool,
        filter: Option<(&LeafFilter, &ExecContext<'_>)>,
    ) -> Result<Option<RecordBatch>> {
        self.core.poll_batch(
            bp,
            &self.table,
            txn_mgr,
            snap,
            hint_sweeper,
            leaf_only,
            filter,
        )
    }
}

/// Scan the visible rows in the half-open row ID range using the default chunk and batch sizes.
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
) -> Result<Vec<ArrowPaxBatch>> {
    scan_arrow_batches_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        snap,
        None,
        PaxScanConfig::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    config: PaxScanConfig,
) -> Result<Vec<ArrowPaxBatch>> {
    let mut cursor = PaxRangeCursor::with_sweeper(
        bp,
        txn_mgr,
        PaxCursorTable::Borrowed(table),
        table.schema_snapshot(),
        range,
        projection,
        include_row_id,
        snap,
        hint_sweeper,
        config,
    );
    let mut out = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        out.push(ArrowPaxBatch::new(batch));
    }
    Ok(out)
}

/// Stream coalesced batches over `range` using the default chunk and batch sizes.
/// Returning `Ok(false)` from `on_batch` stops the scan early (e.g. for `LIMIT` queries).
#[allow(clippy::too_many_arguments)]
pub fn scan_arrow_batches_streaming(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    scan_arrow_batches_streaming_with_sweeper(
        bp,
        txn_mgr,
        table,
        range,
        projection,
        include_row_id,
        snap,
        None,
        PaxScanConfig::default(),
        None,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_arrow_batches_streaming_with_sweeper(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    range: Range<RowId>,
    projection: Option<&[usize]>,
    include_row_id: bool,
    snap: &Snapshot,
    hint_sweeper: Option<&HintSweeper>,
    config: PaxScanConfig,
    max_rows: Option<usize>,
    mut on_batch: impl FnMut(ArrowPaxBatch) -> Result<bool>,
) -> Result<()> {
    if max_rows == Some(0) {
        return Ok(());
    }
    let mut cursor = PaxRangeCursor::with_sweeper(
        bp,
        txn_mgr,
        PaxCursorTable::Borrowed(table),
        table.schema_snapshot(),
        range,
        projection,
        include_row_id,
        snap,
        hint_sweeper,
        config,
    );
    // Give small limits a chance to stop after each leaf. Filtering in the consumer
    // can require reading several leaves, so keep each leaf in a single batch.
    let next_batch = if max_rows.is_some_and(|limit| limit < config.target_batch_size.max(1)) {
        PaxRangeCursor::next_leaf_batch
    } else {
        PaxRangeCursor::next_batch
    };
    while let Some(batch) = next_batch(&mut cursor)? {
        if !on_batch(ArrowPaxBatch::new(batch))? {
            break;
        }
    }
    Ok(())
}

/// Bound for a single execution. Slots address just the fixed-width inputs
/// needed by the complete predicate, independently of the payload projection.
pub(crate) struct LeafFilter {
    projection: Vec<usize>,
    row_id: bool,
    predicate: ColumnPredicate,
    mask_count: usize,
}

impl LeafFilter {
    pub(crate) fn bind(
        pred: &ColumnPredicate,
        columns: &[usize],
        rid: bool,
        types: &[crate::types::DataType],
    ) -> Option<Self> {
        use crate::types::DataType as SqlType;
        #[cfg(test)]
        if profile::reference() {
            return None;
        }
        fn remap(
            p: &mut ColumnPredicate,
            slot: &mut impl FnMut(usize) -> Option<usize>,
        ) -> Option<usize> {
            use ColumnPredicate::*;
            match p {
                And(a, b) | Or(a, b) => Some(remap(a, slot)?.max(1 + remap(b, slot)?).max(3)),
                Eq { col, .. }
                | Ne { col, .. }
                | Lt { col, .. }
                | Le { col, .. }
                | Gt { col, .. }
                | Ge { col, .. }
                | IsNull { col }
                | IsNotNull { col } => {
                    *col = slot(*col)?;
                    Some(1)
                }
            }
        }
        let mut predicate = pred.clone();
        let mut row_id = false;
        remap(&mut predicate, &mut |i| {
            if matches!(
                types.get(i)?,
                SqlType::VarChar | SqlType::VarBytes | SqlType::List { .. }
            ) {
                return None;
            }
            row_id |= rid && i == 0;
            Some(i)
        })?;
        let mut projection = Vec::new();
        let mask_count = remap(&mut predicate, &mut |i| {
            if rid && i == 0 {
                return Some(0);
            }
            let c = *columns.get(i - usize::from(rid))?;
            let j = projection.iter().position(|&x| x == c).unwrap_or_else(|| {
                projection.push(c);
                projection.len() - 1
            });
            Some(j + usize::from(row_id))
        })?;
        Some(Self {
            projection,
            row_id,
            predicate,
            mask_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_arith::aggregate;
    use arrow_array::{Array, BinaryViewArray, Int64Array, StringViewArray};

    use super::*;
    use crate::btree::{init_empty_table_root, insert_row};
    use crate::page::pax_leaf::{PaxLayout, PaxLeafMut};
    use crate::page::{PageBuf, stamp_page_checksum};
    use crate::storage::disk::DiskManager;
    use crate::types::{
        ColumnDef, DataType as FdbDataType, Lsn, TableId, TableSchema, TxnId, Value,
    };
    use crate::wal::manager::WalManager;

    #[test]
    fn unsupported_projection_type_is_rejected_for_all_selection_paths() {
        let raw = RecordBatch::try_from_iter([(
            "unsupported",
            Arc::new(arrow_array::StringArray::from(vec!["value"; 8])) as ArrayRef,
        )])
        .unwrap();
        let mask = BooleanArray::from(vec![true, true, true, false, false, false, false, false]);
        let results = [
            extract_selected_rows(&raw, (0..8).collect(), None),
            extract_selected_rows(&raw, vec![0, 1, 2], Some(&mask)),
            extract_selected_rows(&raw, vec![0], None),
        ];
        for result in results {
            assert!(matches!(
                result,
                Err(Error::Unsupported(message)) if message == "cannot project Arrow type Utf8"
            ));
        }
    }

    #[test]
    fn vectorized_extraction_detaches_page_buf_across_all_selectivity_paths() {
        let dir = std::env::temp_dir().join(format!("fdb_exec_detach_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(32, Arc::clone(&disk), Arc::clone(&wal));

        let schema = TableSchema {
            table_id: TableId(1),
            name: "all_types".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("b", FdbDataType::Bool, true),
                ColumnDef::new("i32", FdbDataType::Int32, true),
                ColumnDef::new("i64", FdbDataType::Int64, true),
                ColumnDef::new("u64", FdbDataType::UInt64, true),
                ColumnDef::new("f32", FdbDataType::Float32, true),
                ColumnDef::new("f64", FdbDataType::Float64, true),
                ColumnDef::new("ts", FdbDataType::Timestamp, true),
                ColumnDef::new("s", FdbDataType::VarChar, true),
                ColumnDef::new("bin", FdbDataType::VarBytes, true),
            ],
        };
        let layout = PaxLayout::compute(8192, &schema, 24).unwrap();
        let cap = layout.slot_capacity;
        let mut page = PageBuf::new(8192);
        let mut ovf = bp.overflow_store();
        let mut filled = 0usize;
        page.with_mut(|bytes| {
            let mut leaf = PaxLeafMut::init(
                bytes,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn::ZERO,
            );
            for i in 0..cap {
                let s = if i % 7 == 0 {
                    Value::Null
                } else if i % 5 == 0 {
                    Value::VarChar(format!("s{i}")) // inline <= 12B
                } else if i == 3 {
                    Value::VarChar("O".repeat(2600)) // overflow
                } else {
                    Value::VarChar(format!("heap-string-payload-{i:04}")) // heap > 12B
                };
                let bin = if i % 6 == 0 {
                    Value::Null
                } else if i % 2 == 0 {
                    Value::VarBytes(vec![i as u8; 4])
                } else {
                    Value::VarBytes(vec![i as u8; 20])
                };
                let row = vec![
                    if i % 4 == 0 {
                        Value::Null
                    } else {
                        Value::Bool(i % 2 == 0)
                    },
                    Value::Int32(i as i32),
                    Value::Int64((i as i64) * 10),
                    Value::UInt64(i as u64 + 100),
                    Value::Float32(i as f32 * 0.5),
                    Value::Float64(i as f64 * 1.25),
                    Value::Timestamp(1_000_000 + i as i64),
                    s,
                    bin,
                ];
                if leaf
                    .insert_row(&schema, RowId((i + 1) as u64), TxnId(1), &row, &mut ovf)
                    .is_err()
                {
                    break;
                }
                filled += 1;
            }
            stamp_page_checksum(bytes);
        });
        assert!(filled >= 8);

        let ovf_reader = bp.overflow_store();
        // A projection that excludes the overflow slot must never consult the overflow reader.
        let buf = page.arrow_buffer();
        let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
        let raw = leaf
            .to_arrow_record_batch_selected(
                &buf,
                &schema,
                Some(&[7]),
                false,
                &crate::page::pax_leaf::NoOverflowReader,
                |slot| slot == 1,
            )
            .unwrap();
        let selected = extract_selected_rows(&raw, vec![1], None).unwrap();
        let text = selected
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(text.value(0), "heap-string-payload-0001");
        drop(raw);
        drop(buf);

        let verify_detached = |page: &PageBuf, selection: Vec<u16>, use_mask: bool| {
            let buf = page.arrow_buffer();
            let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
            let raw = leaf
                .to_arrow_record_batch(&buf, &schema, None, true, &ovf_reader)
                .unwrap();
            let mask_arr = if use_mask {
                let mut bools = vec![false; raw.num_rows()];
                for &s in &selection {
                    bools[usize::from(s)] = true;
                }
                Some(BooleanArray::from(bools))
            } else {
                None
            };
            let detached =
                extract_selected_rows(&raw, selection.clone(), mask_arr.as_ref()).unwrap();
            drop(raw);
            // Drop our local `buf`; only `page` should still own the underlying allocation,
            // proving `detached` holds ZERO references to `page_buf`!
            drop(buf);
            // Verify every detached column passes full Arrow validation and string/binary views are tight.
            assert_eq!(detached.num_rows(), selection.len());
            for col in detached.columns() {
                col.to_data().validate_full().unwrap();
            }
            let sv = detached
                .column(8)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let expected_str_bytes: usize = (0..sv.len())
                .filter(|&i| !sv.is_null(i) && sv.value(i).len() > 12)
                .map(|i| sv.value(i).len())
                .sum();
            let actual_str_bytes: usize = sv.data_buffers().iter().map(|b| b.len()).sum();
            assert_eq!(actual_str_bytes, expected_str_bytes);

            let bv = detached
                .column(9)
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap();
            let expected_bin_bytes: usize = (0..bv.len())
                .filter(|&i| !bv.is_null(i) && bv.value(i).len() > 12)
                .map(|i| bv.value(i).len())
                .sum();
            let actual_bin_bytes: usize = bv.data_buffers().iter().map(|b| b.len()).sum();
            assert_eq!(actual_bin_bytes, expected_bin_bytes);
            detached
        };

        // 1. Dense partial selection (>= 25%, uses `filter_record_batch`).
        let dense_sel: Vec<u16> = (0..filled as u16).collect();
        let kept_dense = verify_detached(&page, dense_sel, true);
        // 2. Sparse selection (< 25%, uses `take_record_batch` with UInt16Array).
        let sparse_sel = vec![0u16, 3u16];
        let kept_sparse = verify_detached(&page, sparse_sel, true);
        // 3. Mask-less selection (range-trimmed path).
        let trimmed_sel = vec![1u16, 2u16, 4u16];
        let kept_trimmed = verify_detached(&page, trimmed_sel, false);
        // 4. Full-page selection (`selected == raw.num_rows()`, triggers `detach_full_batch`).
        let full_sel: Vec<u16> = (0..cap as u16).collect();
        let kept_full = verify_detached(&page, full_sel, true);

        // While ALL four extracted batches remain alive, `page` must STILL be uniquely owned
        // (zero CoW clones on `try_with_mut_inplace`)!
        assert!(
            page.try_with_mut_inplace(|_| ()).is_some(),
            "extracted RecordBatch retained a reference to page_buf!"
        );
        drop((kept_dense, kept_sparse, kept_trimmed, kept_full));

        // 5. 0-column projection preserves exact row count.
        let buf = page.arrow_buffer();
        let leaf = PaxLeafRef::new(buf.as_slice()).unwrap();
        let raw_empty = leaf
            .to_arrow_record_batch(&buf, &schema, Some(&[]), false, &ovf_reader)
            .unwrap();
        let empty_proj = extract_selected_rows(&raw_empty, vec![0, 1, 2], None).unwrap();
        assert_eq!((empty_proj.num_rows(), empty_proj.num_columns()), (3, 0));
        drop(raw_empty);
        drop(buf);

        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pax_range_cursor_coalesces_and_stops_after_a_partial_chunk_error() {
        let dir = std::env::temp_dir().join(format!("fdb_exec_cursor_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), 8192).unwrap();
        let disk = Arc::new(disk);
        let wal = Arc::new(WalManager::open_or_create(dir.join("wal.log"), false).unwrap());
        let bp = BufferPool::new(64, Arc::clone(&disk), Arc::clone(&wal));
        let mgr = TxnManager::new(TxnId(1), 1, HashMap::new());
        let schema = TableSchema {
            table_id: TableId(1),
            name: "nums".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("v", FdbDataType::Int64, false),
                ColumnDef::new("label", FdbDataType::VarChar, false),
            ],
        };
        let root = init_empty_table_root(&bp, &schema, 32).unwrap();
        let table = TableHandle::new(schema, root, RowId(1), 32, None, None);

        let snap_w = mgr.begin();
        for i in 0..1200i64 {
            let rid = table.allocate_row_id();
            insert_row(
                &bp,
                &mgr,
                &table,
                rid,
                &[Value::Int64(i), Value::VarChar("x".repeat(900))],
                snap_w.own_txn_id,
            )
            .unwrap();
        }
        mgr.commit(snap_w.own_txn_id, &wal).unwrap();

        let snap_r = mgr.begin();
        let cfg = PaxScanConfig {
            cursor_chunk_leaves: 1,
            target_batch_size: 500,
            ..PaxScanConfig::default()
        };
        let mut cursor = PaxRangeCursor::new(
            &bp,
            &mgr,
            &table,
            RowId(0)..RowId(u64::MAX),
            Some(&[0]),
            false,
            &snap_r,
            cfg,
        );
        let mut sizes = Vec::new();
        let mut sum = 0i64;
        while let Some(batch) = cursor.next_batch().unwrap() {
            sizes.push(batch.num_rows());
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            sum += aggregate::sum(arr).unwrap_or(0);
        }
        assert_eq!(sizes, vec![500, 500, 200]);
        assert_eq!(sum, (0..1200i64).sum::<i64>());

        let last = descend_to_leaf(&bp, &table, RowId(u64::MAX - 1)).unwrap().0;
        let last = bp.fetch_read(last).unwrap();
        let leaf = PaxLeafRef::new(&last).unwrap();
        assert_eq!(leaf.max_key(), RowId(u64::MAX));
        leaf.validate_scan_fence(RowId(u64::MAX - 1), true).unwrap();
        leaf.validate_scan_fence(leaf.min_key(), false).unwrap();
        assert!(leaf.validate_scan_fence(leaf.max_key(), false).is_err());
        assert!(leaf.validate_scan_fence(leaf.min_key(), true).is_ok());
        drop(last);

        drop(cursor);
        bp.flush_all().unwrap();
        let range = RowId(0)..RowId(u64::MAX);
        let leaves = crate::btree::collect_leaves_in_range(&bp, &table, range.clone()).unwrap();
        let pinned_pool = BufferPool::new(16, Arc::clone(&disk), Arc::clone(&wal));
        let root_pin = pinned_pool.fetch_read(table.root_page()).unwrap();
        let pins: Vec<_> = (0..leaves.len())
            .filter(|&i| i != 1)
            .take(15)
            .map(|i| pinned_pool.fetch_read(leaves[i]).unwrap())
            .collect();
        assert_eq!(pins.len(), 15);
        let mut cursor = PaxRangeCursor::new(
            &pinned_pool,
            &mgr,
            &table,
            range,
            Some(&[0]),
            false,
            &snap_r,
            PaxScanConfig {
                cursor_chunk_leaves: 4,
                ..cfg
            },
        );
        let before = pinned_pool.stats().arrow_snapshots;
        assert!(matches!(cursor.next_batch(), Err(Error::BufferPoolFull)));
        assert_eq!(pinned_pool.stats().arrow_snapshots - before, 1);
        drop(pins);
        drop(root_pin);
        assert!(matches!(
            cursor.next_leaf_batch(),
            Err(Error::ScanCursorFailed)
        ));
        assert!(matches!(cursor.next_batch(), Err(Error::ScanCursorFailed)));
        drop(cursor);
        drop(pinned_pool);
        drop(bp);
        drop(wal);
        drop(disk);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
