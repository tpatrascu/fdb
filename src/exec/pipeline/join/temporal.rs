//! Sorted-probe temporal join operators (`TemporalJoinBuildSink` + `TemporalJoinProbeOp`)
//! supporting recognized temporal band joins (`JoinKind::Inner`) and predecessor ASOF joins
//! (`JoinKind::Asof`).
//!
//! Right-side rows are sealed into an OLAP-charged spillable [`ColumnarSpine`] keyed by
//! `join_prefix || ordered_timestamp(ASC, NULLS LAST) || tie_bytes`. Probes use P7.2's
//! reusable [`SpineRangeCursor`] and [`SpinePredecessorCursor`] across RAM and paged `.spine`
//! disk runs, preserving exact SQL error semantics on extreme timestamps and earlier guards.

use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{ArrayRef, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::concat::concat_batches;

use super::{build_combined_batch, finalize_derived_join_batch, join_byte_budget, lock_staged};
use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::block::EncodedKeys;
use crate::exec::join_core::fallback_keys_equal;
use crate::exec::keys::{
    EncodedKeyRange, JoinLayout, encode_temporal_bounds, encode_temporal_join_keys,
    encode_temporal_predecessor_bounds,
};
use crate::exec::pipeline::{ExecContext, PipelineSink, VectorizedOp};
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::spine::{SpinePredecessorCursor, SpineRangeCursor};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, SortKeyDir, SpineBacking, SpineKeySpec, SpineSnapshot,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{encode_row_key_columns, encode_value_ordered, prefix_successor};
use crate::types::{DataType, Value};

const TIME_SORT_DIR: SortKeyDir = SortKeyDir {
    asc: true,
    nulls_first: false,
};

/// Normalized band join bounds and checked-arithmetic overflow-safe timestamp ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BandBounds {
    pub lower_offset: i128,
    pub lower_inclusive: bool,
    pub upper_offset: i128,
    pub upper_inclusive: bool,
    pub left_min_safe: i64,
    pub left_max_safe: i64,
    pub right_min_safe: i64,
    pub right_max_safe: i64,
    pub has_ts_diff: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemporalJoinMode {
    Band(BandBounds),
    /// Predecessor ASOF match; `tie_col_indices` lists the bound user columns of the right input
    /// in deterministic tie-breaker order (excluding implicit `_row_id`).
    Asof {
        tie_col_indices: Vec<usize>,
    },
}

/// Merge overlapping or adjacent closed `i64` microsecond intervals `[lo, hi]`.
fn merge_closed_ts_intervals(intervals: &mut Vec<(i64, i64)>) {
    if intervals.len() <= 1 {
        return;
    }
    intervals.sort_unstable_by_key(|&(lo, hi)| (lo, hi));
    let mut write = 0usize;
    for read in 1..intervals.len() {
        let (lo, hi) = intervals[read];
        let (cur_lo, cur_hi) = intervals[write];
        if i128::from(lo) <= i128::from(cur_hi) + 1 {
            intervals[write] = (cur_lo, cur_hi.max(hi));
        } else {
            write += 1;
            intervals[write] = (lo, hi);
        }
    }
    intervals.truncate(write + 1);
}

fn push_overflow_slices(intervals: &mut Vec<(i64, i64)>, min_safe: i64, max_safe: i64) {
    if min_safe > max_safe {
        intervals.push((i64::MIN, i64::MAX));
        return;
    }
    if min_safe > i64::MIN {
        intervals.push((i64::MIN, min_safe - 1));
    }
    if max_safe < i64::MAX {
        intervals.push((max_safe + 1, i64::MAX));
    }
}

fn full_equality_prefix_range(prefix: &[u8], bloom_compatible: bool) -> EncodedKeyRange {
    EncodedKeyRange {
        lo: prefix.to_vec(),
        hi: if prefix.is_empty() {
            None
        } else {
            prefix_successor(prefix)
        },
        bloom_prefix: (bloom_compatible && !prefix.is_empty()).then(|| prefix.to_vec()),
    }
}

fn intervals_to_ranges(
    prefix: &[u8],
    intervals: &[(i64, i64)],
    bloom_compatible: bool,
) -> Vec<EncodedKeyRange> {
    let mut out = Vec::with_capacity(intervals.len());
    for &(lo, hi) in intervals {
        if let Some(r) = encode_temporal_bounds(
            prefix,
            TIME_SORT_DIR,
            Some((&Value::Timestamp(lo), true)),
            Some((&Value::Timestamp(hi), true)),
            bloom_compatible,
        ) {
            out.push(r);
        }
    }
    out
}

/// Compute the exact, deduplicated sorted list of candidate right-side key ranges for a left
/// timestamp `l_ts_opt` under `band`.
///
/// Always returns a superset of every right row in the equality group that could either match
/// `band` OR trigger a checked timestamp arithmetic overflow in the original SQL predicate.
pub(crate) fn compute_band_forward_ranges(
    prefix: &[u8],
    l_ts_opt: Option<i64>,
    band: &BandBounds,
    bloom_compatible: bool,
) -> Vec<EncodedKeyRange> {
    let Some(l_ts) = l_ts_opt else {
        // NULL left timestamp can never match; only right-side overflow offsets can raise an error.
        let mut intervals = Vec::new();
        push_overflow_slices(&mut intervals, band.right_min_safe, band.right_max_safe);
        merge_closed_ts_intervals(&mut intervals);
        return intervals_to_ranges(prefix, &intervals, bloom_compatible);
    };

    // Overflow-prone left timestamp: evaluate original predicate against the entire equality group
    // (including NULL right timestamps) so error semantics match HashJoin / NLJ exactly.
    if l_ts < band.left_min_safe || l_ts > band.left_max_safe {
        return vec![full_equality_prefix_range(prefix, bloom_compatible)];
    }

    let mut intervals = Vec::with_capacity(4);
    let lo128 = i128::from(l_ts) + band.lower_offset + i128::from(!band.lower_inclusive);
    let hi128 = i128::from(l_ts) + band.upper_offset - i128::from(!band.upper_inclusive);
    let clamped_lo = lo128.max(i128::from(i64::MIN));
    let clamped_hi = hi128.min(i128::from(i64::MAX));
    if clamped_lo <= clamped_hi {
        intervals.push((clamped_lo as i64, clamped_hi as i64));
    }

    push_overflow_slices(&mut intervals, band.right_min_safe, band.right_max_safe);

    if band.has_ts_diff {
        if l_ts < 0 {
            intervals.push((i64::MAX + l_ts + 1, i64::MAX));
        } else {
            // Either subtraction direction may occur in the residual.
            // At distance 2^63 the positive difference already overflows.
            intervals.push((i64::MIN, i64::MIN + l_ts));
        }
    }

    merge_closed_ts_intervals(&mut intervals);
    intervals_to_ranges(prefix, &intervals, bloom_compatible)
}

/// Compute the exact, deduplicated sorted list of candidate left-side key ranges for a right
/// timestamp `r_ts_opt` under the inverted `band` (`r.ts - upper <= l.ts <= r.ts - lower`),
/// including exceptional left-time overflow slices.
pub(crate) fn compute_band_reverse_ranges(
    prefix: &[u8],
    r_ts_opt: Option<i64>,
    band: &BandBounds,
    bloom_compatible: bool,
) -> Vec<EncodedKeyRange> {
    let Some(r_ts) = r_ts_opt else {
        let mut intervals = Vec::new();
        push_overflow_slices(&mut intervals, band.left_min_safe, band.left_max_safe);
        merge_closed_ts_intervals(&mut intervals);
        return intervals_to_ranges(prefix, &intervals, bloom_compatible);
    };

    if r_ts < band.right_min_safe || r_ts > band.right_max_safe {
        return vec![full_equality_prefix_range(prefix, bloom_compatible)];
    }

    let mut intervals = Vec::with_capacity(4);
    let lo128 = i128::from(r_ts) - band.upper_offset + i128::from(!band.upper_inclusive);
    let hi128 = i128::from(r_ts) - band.lower_offset - i128::from(!band.lower_inclusive);
    let clamped_lo = lo128.max(i128::from(i64::MIN));
    let clamped_hi = hi128.min(i128::from(i64::MAX));
    if clamped_lo <= clamped_hi {
        intervals.push((clamped_lo as i64, clamped_hi as i64));
    }

    push_overflow_slices(&mut intervals, band.left_min_safe, band.left_max_safe);

    if band.has_ts_diff {
        if r_ts < 0 {
            intervals.push((i64::MAX + r_ts + 1, i64::MAX));
        } else {
            // Either subtraction direction may occur in the residual.
            // At distance 2^63 the positive difference already overflows.
            intervals.push((i64::MIN, i64::MIN + r_ts));
        }
    }

    merge_closed_ts_intervals(&mut intervals);
    intervals_to_ranges(prefix, &intervals, bloom_compatible)
}

/// Shared build/probe state for one batch temporal join (`Band` or `Asof`).
pub struct TemporalJoinState {
    right_schema: SchemaRef,
    right_keys: Vec<VecExpr>,
    null_safe: Vec<bool>,
    bloom_types: Option<Vec<DataType>>,
    right_ts: VecExpr,
    mode: TemporalJoinMode,
    build_spine: Mutex<Option<ColumnarSpine>>,
    snapshot: OnceLock<SpineSnapshot>,
}

impl TemporalJoinState {
    pub fn new(
        right_schema: SchemaRef,
        right_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
        bloom_types: Option<Vec<DataType>>,
        right_ts: VecExpr,
        mode: TemporalJoinMode,
    ) -> Self {
        Self {
            right_schema,
            right_keys,
            null_safe,
            bloom_types,
            right_ts,
            mode,
            build_spine: Mutex::new(None),
            snapshot: OnceLock::new(),
        }
    }

    #[inline]
    fn snapshot(&self) -> Result<&SpineSnapshot> {
        self.snapshot.get().ok_or_else(|| {
            Error::SqlExec(
                "TemporalJoinBuildSink::finalize must run before TemporalJoinProbeOp".into(),
            )
        })
    }

    #[inline]
    fn bloom_compatible(&self) -> bool {
        self.bloom_types.as_ref().is_some_and(|t| !t.is_empty())
    }

    fn key_spec(&self) -> SpineKeySpec {
        let bloom_extractor = match &self.bloom_types {
            Some(types) if !types.is_empty() => BloomKeyExtractor::JoinPrefix(types.clone()),
            _ => BloomKeyExtractor::FullKey,
        };
        let sort_dirs = vec![TIME_SORT_DIR; self.right_keys.len() + 1];
        SpineKeySpec::External {
            sort_dirs,
            bloom_extractor,
        }
    }

    fn init_spine(&self, ctx: &ExecContext<'_>) -> Result<ColumnarSpine> {
        let budget = ctx
            .config
            .spine_mem_budget_bytes
            .min((ctx.memory_manager().spill_trigger_bytes() / 4).max(16 * 1024))
            .max(8 * 1024);
        let mut spine = ColumnarSpine::new(
            Arc::clone(&self.right_schema),
            self.key_spec(),
            budget,
            Arc::clone(ctx.memory_manager()),
            SpineBacking::ephemeral(Arc::clone(ctx.spill_manager())),
            ctx.config.target_batch_size,
            None,
        )?;
        spine.set_query_account(Some(Arc::clone(ctx.stats.query_memory_account())));
        if !self.bloom_compatible() {
            spine.set_enable_bloom(false);
        }
        Ok(spine)
    }

    fn encode_right_batch(
        &self,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let layout = JoinLayout::spine(
            self.right_keys.len(),
            &self.null_safe,
            self.bloom_types.as_deref(),
        )?;
        let mut eq_cols = Vec::with_capacity(self.right_keys.len());
        for expr in &self.right_keys {
            eq_cols.push(expr.eval(&batch.batch, ctx.params)?);
        }
        let ts_col = self.right_ts.eval(&batch.batch, ctx.params)?;

        match &self.mode {
            TemporalJoinMode::Band(_) => {
                // Keep all non-NULL-eq-key rows (including `r.ts IS NULL` under TAG_NULL so
                // overflow-prone left rows scan the full equality group).
                let (kept, keys) = encode_temporal_join_keys(
                    &batch.batch,
                    layout,
                    &eq_cols,
                    &ts_col,
                    TIME_SORT_DIR,
                    false,
                )?;
                if kept.is_empty() {
                    return Ok(None);
                }
                let out_eb = if kept.len() == n {
                    batch.clone()
                } else {
                    let idx = UInt32Array::from(kept);
                    batch.take(&idx)?.compact_sparse_views()?
                };
                Ok(Some((out_eb, keys)))
            }
            TemporalJoinMode::Asof { tie_col_indices } => {
                // ASOF right rows with non-null-safe NULL eq key or NULL timestamp can never win.
                // Tie-breaker encodes strictly `tie_col_indices` in bound column order (excluding `_row_id`).
                let tie_rb = project_tie_batch(&batch.batch, tie_col_indices)?;
                let row_ties = encode_row_key_columns(&tie_rb)?;
                let mut kept = Vec::with_capacity(n);
                let mut keys = EncodedKeys::new();
                let mut buf = Vec::with_capacity(64);

                for (row, tie) in row_ties.iter().enumerate().take(n) {
                    let tv = ts_col.value_at(row)?;
                    if matches!(tv, Value::Null) {
                        continue;
                    }
                    buf.clear();
                    if !layout.encode(&eq_cols, row, &mut buf, None)? {
                        continue;
                    }
                    encode_value_ordered(
                        &tv,
                        TIME_SORT_DIR.asc,
                        TIME_SORT_DIR.nulls_first,
                        &mut buf,
                    );
                    buf.extend_from_slice(tie);
                    keys.push_key(&buf)?;
                    kept.push(row as u32);
                }
                if kept.is_empty() {
                    return Ok(None);
                }
                let out_eb = if kept.len() == n {
                    batch.clone()
                } else {
                    let idx = UInt32Array::from(kept);
                    batch.take(&idx)?.compact_sparse_views()?
                };
                Ok(Some((out_eb, keys)))
            }
        }
    }
}

fn project_tie_batch(batch: &RecordBatch, tie_col_indices: &[usize]) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if tie_col_indices.is_empty() {
        return zero_col_record_batch(Arc::new(Schema::empty()), n);
    }
    if tie_col_indices.len() == batch.num_columns()
        && tie_col_indices.iter().enumerate().all(|(i, &c)| i == c)
    {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(tie_col_indices.len());
    let mut cols = Vec::with_capacity(tie_col_indices.len());
    for &idx in tie_col_indices {
        fields.push(schema.field(idx).clone());
        cols.push(Arc::clone(batch.column(idx)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Into::into)
}

/// Pipeline sink sealing the right input into a sorted, spillable temporal spine.
pub struct TemporalJoinBuildSink {
    state: Arc<TemporalJoinState>,
}

impl TemporalJoinBuildSink {
    pub fn new(state: Arc<TemporalJoinState>) -> Self {
        Self { state }
    }
}

impl PipelineSink for TemporalJoinBuildSink {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        _local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "TemporalJoinBuildSink does not support weighted Z-set batches".into(),
            ));
        }
        if batch.is_empty() {
            return Ok(true);
        }

        // Reserve both the temporary ties and the packed key vector.
        // Split before staging any rows so a refused chunk is safe to retry.
        let mut keys = ctx.reserve_memory("temporal_build_keys");
        let n = batch.num_rows();
        let est = SpineKeySpec::FullRow.estimate_encoded_keys_bytes(&batch.batch, 0, n)?;
        let bytes = est
            .peak_encode_bytes
            .saturating_mul(3)
            .saturating_add(n.saturating_mul(64 + self.state.right_keys.len() * 20));
        if let Err(e) = keys.try_grow(bytes) {
            if n == 1 {
                return Err(e);
            }
            let mid = n / 2;
            if !self.consume(batch.slice(0, mid), _local, ctx)? {
                return Ok(false);
            }
            return self.consume(batch.slice(mid, n - mid), _local, ctx);
        }
        let Some((kept_eb, enc_keys)) = self.state.encode_right_batch(&batch, ctx)? else {
            return Ok(true);
        };
        drop(batch);
        keys.resize(enc_keys.memory_bytes())?;

        let mut guard = lock_staged(&self.state.build_spine, "TemporalJoinState::build_spine")?;
        if guard.is_none() {
            *guard = Some(self.state.init_spine(ctx)?);
        }
        let spine = guard.as_mut().unwrap();
        if let Some(run) = spine.stage_incoming_keyed_batch(&kept_eb, &enc_keys)? {
            let upd = spine.prepare_from_staged_runs(vec![run])?;
            let _retired = spine.apply_prepared(upd);
        }
        if ctx.memory_manager().should_spill() {
            let _ = spine.flush_all_to_disk(false)?;
        }
        Ok(true)
    }

    fn combine(&self, _local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut guard = lock_staged(&self.state.build_spine, "TemporalJoinState::build_spine")?;
        let snap = match guard.take() {
            Some(mut spine) => {
                if ctx.memory_manager().should_spill() {
                    let _ = spine.flush_all_to_disk(false)?;
                }
                let disk_bytes = spine.stats().total_disk_bytes;
                if disk_bytes > 0 {
                    ctx.stats.add_bytes_spilled(disk_bytes);
                }
                spine.snapshot()
            }
            None => SpineSnapshot::empty(
                Arc::clone(&self.state.right_schema),
                Arc::clone(ctx.memory_manager()),
                ctx.config.target_batch_size,
            ),
        };
        self.state
            .snapshot
            .set(snap)
            .map_err(|_| Error::SqlExec("TemporalJoinState already finalized".into()))
    }
}

/// Worker-local cursor & reusable buffers for [`TemporalJoinProbeOp`].
pub struct TemporalJoinProbeLocal {
    range_cursor: Option<SpineRangeCursor>,
    pred_cursor: Option<SpinePredecessorCursor>,
    prefix_buf: Vec<u8>,
}

/// Streaming probe operator for batch temporal joins (`Band` and `Asof`).
pub struct TemporalJoinProbeOp {
    state: Arc<TemporalJoinState>,
    left_keys: Vec<VecExpr>,
    left_ts: VecExpr,
    /// Only used by `ASOF` when an equality key pair is `Comparison::Deferred` (cross-family).
    deferred_eq: Vec<(VecExpr, VecExpr, bool)>,
    residual_on: Option<VecExpr>,
    output_schema: SchemaRef,
    serial: bool,
}

impl TemporalJoinProbeOp {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        state: Arc<TemporalJoinState>,
        left_keys: Vec<VecExpr>,
        left_ts: VecExpr,
        deferred_eq: Vec<(VecExpr, VecExpr, bool)>,
        residual_on: Option<VecExpr>,
        output_schema: SchemaRef,
        serial: bool,
    ) -> Self {
        Self {
            state,
            left_keys,
            left_ts,
            deferred_eq,
            residual_on,
            output_schema,
            serial,
        }
    }

    fn process_band(
        &self,
        batch: ExecBatch,
        band: &BandBounds,
        snap: &SpineSnapshot,
        local: &mut TemporalJoinProbeLocal,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if snap.is_physically_empty() {
            return Ok(true);
        }
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        if local.range_cursor.is_none() {
            local.range_cursor = Some(snap.reusable_range_cursor_with_account(
                ctx.config.target_batch_size,
                Some(Arc::clone(ctx.stats.query_memory_account())),
            )?);
        }
        let cursor = local.range_cursor.as_mut().unwrap();
        let layout = JoinLayout::spine(
            self.left_keys.len(),
            &self.state.null_safe,
            self.state.bloom_types.as_deref(),
        )?;
        let bloom_compat = self.state.bloom_compatible();

        let mut left_key_cols = Vec::with_capacity(self.left_keys.len());
        for expr in &self.left_keys {
            left_key_cols.push(expr.eval(&batch.batch, ctx.params)?);
        }
        let left_ts_col = self.left_ts.eval(&batch.batch, ctx.params)?;

        // Collect active probe rows `(l_row, eq_prefix, l_ts_opt)`.
        let mut entries_mem = ctx.reserve_memory("temporal_probes");
        entries_mem.try_grow(n_left.saturating_mul(size_of::<(u32, Vec<u8>, Option<i64>)>()))?;
        let mut entries: Vec<(u32, Vec<u8>, Option<i64>)> = Vec::with_capacity(n_left);
        for l_row in 0..n_left {
            local.prefix_buf.clear();
            if !layout.encode(&left_key_cols, l_row, &mut local.prefix_buf, None)? {
                continue;
            }
            let ts_opt = extract_ts_value(&left_ts_col, l_row)?;
            entries_mem.try_grow(local.prefix_buf.len())?;
            entries.push((l_row as u32, local.prefix_buf.clone(), ts_opt));
        }
        if entries.is_empty() {
            return Ok(true);
        }
        if !self.serial && entries.len() > 1 {
            // Sort probe entries by `(prefix, l_ts)` for disk block & cursor reuse within batch.
            entries.sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        }

        let left_sizer = BatchRowSizer::from_exec_batch(&batch);
        let tile_limit = ctx.config.target_batch_size.max(1);
        let byte_budget = join_byte_budget(ctx);
        let mut cand_l: Vec<u32> = Vec::new();
        let mut cand_r: Vec<u32> = Vec::new();

        for (l_row, prefix, l_ts_opt) in entries {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let ranges = compute_band_forward_ranges(&prefix, l_ts_opt, band, bloom_compat);
            let l_bytes = left_sizer.row_bytes(l_row as usize);

            for range in ranges {
                cursor.seek_range(
                    &range.lo,
                    range.hi.as_deref(),
                    range.bloom_prefix.as_deref(),
                    ctx.cancelled,
                )?;
                while let Some(r_eb) = cursor.next_payload_batch(ctx.cancelled)? {
                    let rn = r_eb.num_rows();
                    if rn == 0 {
                        continue;
                    }
                    let right_sizer = BatchRowSizer::from_exec_batch(&r_eb);
                    let rws = r_eb.weights_slice();
                    let mut cand_bytes = 0usize;

                    for r_row in 0..rn {
                        let mult = rws.map_or(1i64, |s| s[r_row]);
                        if mult <= 0 {
                            continue;
                        }
                        let pair_bytes = l_bytes
                            .saturating_add(right_sizer.row_bytes(r_row))
                            .saturating_add(8);
                        let mut rem = mult;
                        while rem > 0 {
                            if ctx.is_cancelled() {
                                return Err(Error::Cancelled);
                            }
                            if !cand_l.is_empty()
                                && (cand_l.len() >= tile_limit
                                    || cand_bytes.saturating_add(pair_bytes) > byte_budget)
                            {
                                if !self.flush_band_tile(
                                    &batch,
                                    &r_eb,
                                    &mut cand_l,
                                    &mut cand_r,
                                    ctx,
                                    emit,
                                )? {
                                    return Ok(false);
                                }
                                cand_bytes = 0;
                            }
                            cand_l.push(l_row);
                            cand_r.push(r_row as u32);
                            cand_bytes = cand_bytes.saturating_add(pair_bytes);
                            rem -= 1;
                        }
                    }

                    if !cand_l.is_empty()
                        && !self.flush_band_tile(
                            &batch,
                            &r_eb,
                            &mut cand_l,
                            &mut cand_r,
                            ctx,
                            emit,
                        )?
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    fn flush_band_tile(
        &self,
        left_eb: &ExecBatch,
        right_eb: &ExecBatch,
        cand_l: &mut Vec<u32>,
        cand_r: &mut Vec<u32>,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if cand_l.is_empty() {
            return Ok(true);
        }
        let combined =
            build_combined_batch(left_eb, right_eb, cand_l, cand_r, &self.output_schema, ctx)?;
        cand_l.clear();
        cand_r.clear();
        let out = match self.residual_on.as_ref() {
            Some(pred) => {
                let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                combined.into_filtered(&mask)?
            }
            None => combined,
        };
        if out.is_empty() { Ok(true) } else { emit(out) }
    }

    fn process_asof(
        &self,
        batch: ExecBatch,
        snap: &SpineSnapshot,
        local: &mut TemporalJoinProbeLocal,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let right_empty = snap.is_physically_empty();
        if !right_empty && local.pred_cursor.is_none() {
            local.pred_cursor = Some(snap.reusable_predecessor_cursor_with_account(Some(
                Arc::clone(ctx.stats.query_memory_account()),
            ))?);
        }

        let layout = JoinLayout::spine(
            self.left_keys.len(),
            &self.state.null_safe,
            self.state.bloom_types.as_deref(),
        )?;
        let bloom_compat = self.state.bloom_compatible();

        let mut left_key_cols = Vec::with_capacity(self.left_keys.len());
        for expr in &self.left_keys {
            left_key_cols.push(expr.eval(&batch.batch, ctx.params)?);
        }
        let left_ts_col = self.left_ts.eval(&batch.batch, ctx.params)?;

        let mut def_left_cols = Vec::with_capacity(self.deferred_eq.len());
        let mut def_null_safe = Vec::with_capacity(self.deferred_eq.len());
        for (l_expr, _, ns) in &self.deferred_eq {
            def_left_cols.push(l_expr.eval(&batch.batch, ctx.params)?);
            def_null_safe.push(*ns);
        }

        let chunk_limit = ctx
            .config
            .target_batch_size
            .max(1)
            .min(n_left)
            .min((ctx.memory_manager().available_bytes() / 1024).max(1));
        let mut scratch = ctx.reserve_memory("temporal_winners");
        scratch.try_grow(
            chunk_limit
                * (size_of::<Option<ExecBatch>>() + size_of::<RecordBatch>() + size_of::<usize>()),
        )?;
        let byte_budget = join_byte_budget(ctx);
        let mut chunk_start = 0usize;
        let mut winners: Vec<Option<ExecBatch>> = Vec::with_capacity(chunk_limit.min(n_left));
        let mut chunk_bytes = 0usize;

        for l_row in 0..n_left {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let winner = if right_empty {
                None
            } else {
                let ts_opt = extract_ts_value(&left_ts_col, l_row)?;
                match ts_opt {
                    None => None,
                    Some(l_ts) => {
                        local.prefix_buf.clear();
                        let has_eq =
                            layout.encode(&left_key_cols, l_row, &mut local.prefix_buf, None)?;
                        if !has_eq {
                            None
                        } else if self.deferred_eq.is_empty() {
                            let cursor = local.pred_cursor.as_mut().unwrap();
                            match encode_temporal_predecessor_bounds(
                                &local.prefix_buf,
                                TIME_SORT_DIR,
                                &Value::Timestamp(l_ts),
                                true,
                                bloom_compat,
                            ) {
                                Some(bounds) => cursor
                                    .seek_le(
                                        &bounds.lo,
                                        bounds.hi.as_deref(),
                                        bounds.bloom_prefix.as_deref(),
                                        ctx.cancelled,
                                    )?
                                    .map(|hit| hit.batch),
                                None => None,
                            }
                        } else {
                            self.seek_asof_deferred(
                                l_row,
                                l_ts,
                                &def_left_cols,
                                &def_null_safe,
                                local.pred_cursor.as_mut().unwrap(),
                                ctx,
                            )?
                        }
                    }
                }
            };

            let w_bytes = winner
                .as_ref()
                .map_or(16, |eb| spill_gather_row_bytes(&eb.batch, 0).max(16));
            winners.push(winner);
            chunk_bytes = chunk_bytes.saturating_add(w_bytes);

            if winners.len() >= chunk_limit || chunk_bytes >= byte_budget {
                let out = self.build_asof_chunk(&batch, chunk_start, &winners, ctx)?;
                chunk_start += winners.len();
                winners.clear();
                chunk_bytes = 0;
                if !emit(out)? {
                    return Ok(false);
                }
            }
        }

        if !winners.is_empty() {
            let out = self.build_asof_chunk(&batch, chunk_start, &winners, ctx)?;
            if !emit(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn seek_asof_deferred(
        &self,
        l_row: usize,
        l_ts: i64,
        def_left_cols: &[ColumnarValue],
        def_null_safe: &[bool],
        cursor: &mut SpinePredecessorCursor,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        let Some(bounds) = encode_temporal_predecessor_bounds(
            &[],
            TIME_SORT_DIR,
            &Value::Timestamp(l_ts),
            true,
            false,
        ) else {
            return Ok(None);
        };
        let mut left_vals = Vec::with_capacity(def_left_cols.len());
        for col in def_left_cols {
            left_vals.push(col.value_at(l_row)?);
        }
        let mut cur_hi = bounds.hi;
        loop {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let Some(hit) =
                cursor.seek_le_keyed(&bounds.lo, cur_hi.as_deref(), None, ctx.cancelled)?
            else {
                return Ok(None);
            };
            let mut right_cols = Vec::with_capacity(self.deferred_eq.len());
            for (_, r_expr, _) in &self.deferred_eq {
                right_cols.push(r_expr.eval(&hit.batch.batch, ctx.params)?);
            }
            if fallback_keys_equal(&left_vals, &right_cols, 0, def_null_safe)? {
                return Ok(Some(hit.batch));
            }
            let prev_key = hit
                .key
                .expect("seek_le_keyed must return key")
                .key_at(0)
                .to_vec();
            if prev_key.as_slice() <= bounds.lo.as_slice() {
                return Ok(None);
            }
            cur_hi = Some(prev_key);
        }
    }

    fn build_asof_chunk(
        &self,
        left_eb: &ExecBatch,
        left_offset: usize,
        winners: &[Option<ExecBatch>],
        ctx: &ExecContext<'_>,
    ) -> Result<ExecBatch> {
        let len = winners.len();
        let left_slice = left_eb.batch.slice(left_offset, len);
        let right_schema = &Arc::new(Schema::new(
            self.state
                .right_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let right_cols_count = right_schema.fields().len();

        let mut out_cols: Vec<ArrayRef> =
            Vec::with_capacity(left_slice.num_columns() + right_cols_count);
        out_cols.extend(left_slice.columns().iter().cloned());

        if right_cols_count > 0 {
            if winners.iter().all(Option::is_none) {
                for field in right_schema.fields() {
                    out_cols.push(new_null_array(field.data_type(), len));
                }
            } else {
                let null_one_row = {
                    let cols: Vec<ArrayRef> = right_schema
                        .fields()
                        .iter()
                        .map(|f| new_null_array(f.data_type(), 1))
                        .collect();
                    RecordBatch::try_new(Arc::clone(right_schema), cols)?
                };
                let mut right_pieces: Vec<RecordBatch> = Vec::with_capacity(len);
                let mut i = 0usize;
                while i < len {
                    match &winners[i] {
                        Some(eb) => {
                            right_pieces.push(eb.batch.clone());
                            i += 1;
                        }
                        None => {
                            let mut run = 1usize;
                            while i + run < len && winners[i + run].is_none() {
                                run += 1;
                            }
                            if run == 1 {
                                right_pieces.push(null_one_row.clone());
                            } else {
                                let cols: Vec<ArrayRef> = right_schema
                                    .fields()
                                    .iter()
                                    .map(|f| new_null_array(f.data_type(), run))
                                    .collect();
                                right_pieces
                                    .push(RecordBatch::try_new(Arc::clone(right_schema), cols)?);
                            }
                            i += run;
                        }
                    }
                }
                let right_rb = if right_pieces.len() == 1 {
                    compact_owned_byte_view_record_batch(right_pieces.pop().unwrap())?
                } else {
                    compact_owned_byte_view_record_batch(concat_batches(
                        right_schema,
                        &right_pieces,
                    )?)?
                };
                out_cols.extend(right_rb.columns().iter().cloned());
            }
        }

        let combined = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), len)?
        } else {
            RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?
        };
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::transfer("asof_output", &left_slice, None, &combined, None);
        let mut parents: Vec<&ExecBatch> = Vec::with_capacity(1 + winners.len());
        parents.push(left_eb);
        for w in winners.iter().flatten() {
            parents.push(w);
        }
        finalize_derived_join_batch(combined, &parents, ctx, "asof_join_probe")
    }
}

fn extract_ts_value(col: &ColumnarValue, row: usize) -> Result<Option<i64>> {
    match col.value_at(row)? {
        Value::Null => Ok(None),
        Value::Timestamp(us) => Ok(Some(us)),
        other => Err(Error::SqlExec(format!(
            "temporal join timestamp expression produced {}, expected TIMESTAMP",
            other.type_name()
        ))),
    }
}

impl VectorizedOp for TemporalJoinProbeOp {
    type LocalState = TemporalJoinProbeLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(TemporalJoinProbeLocal {
            range_cursor: None,
            pred_cursor: None,
            prefix_buf: Vec::with_capacity(64),
        })
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let snap = self.state.snapshot()?;
        match &self.state.mode {
            TemporalJoinMode::Band(band) => self.process_band(batch, band, snap, local, ctx, emit),
            TemporalJoinMode::Asof { .. } => self.process_asof(batch, snap, local, ctx, emit),
        }
    }
}
