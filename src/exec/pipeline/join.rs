//! Vectorized join operators supporting all 7 `JoinKind`s (`Inner`, `Left`, `Semi`, `Anti`,
//! `Cross`, `Single`, `Mark { is_in }`):
//! - `HashJoinBuildSink` + `HashJoinProbeOp` (flat-chain hash table, canonical numeric & `null_safe` keys)
//! - `NestedLoopJoinBuildSink` + `NestedLoopJoinProbeOp` (tiled vectorized non-equi / cross joins)
//! - `IndexNestedLoopJoinOp` (streaming secondary-index probe fast path)

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, new_null_array};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;
use arrow_select::{concat, take};

use crate::error::{Error, Result};
use crate::exec::batch::{
    ExecBatch, compact_sparse_byte_view_record_batch, rows_to_record_batch, zero_col_record_batch,
};
use crate::exec::pipeline::scan::coerce_index_eq_value;
use crate::exec::pipeline::{ExecContext, PipelineSink, VectorizedOp};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{encode_scan_bounds, encode_value};
use crate::sql::binder::JoinKind;
use crate::sql::expr::sql_compare;
use crate::sql::types::{SqlNumber, value_data_type};
use crate::types::{DataType, IndexId, RowId, TableId, Value};

const EMPTY_SLOT: u32 = u32::MAX;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyFamily {
    Numeric,
    Other(DataType),
}

#[inline]
fn key_family(value: &Value) -> Option<KeyFamily> {
    match value {
        Value::Null => None,
        Value::Int32(_)
        | Value::Int64(_)
        | Value::UInt64(_)
        | Value::Float32(_)
        | Value::Float64(_) => Some(KeyFamily::Numeric),
        other => value_data_type(other).map(KeyFamily::Other),
    }
}

/// FNV-1a 64-bit hash over canonical join-key bytes.
#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    // Mix top bits into low bits for power-of-2 modulo indexing.
    h ^ (h >> 33)
}

/// Encode a single canonical join-key component into `out`:
/// - `NULL` -> returns `false` if `!null_safe`, else pushes `0x00` and returns `true`.
/// - Any numeric (`Int32`, `Int64`, `UInt64`, `Float32`, `Float64`) -> normalized via
///   `SqlNumber::canonical_value()` so cross-numeric keys hash identically while preserving
///   exact `total_cmp` identity for `-0.0`, `+0.0`, `NaN`, and `u64::MAX`!
/// - Non-numeric -> tag `0x20` + `encode_value`.
#[inline]
fn encode_join_key_value(val: &Value, null_safe: bool, out: &mut Vec<u8>) -> bool {
    if matches!(val, Value::Null) {
        if null_safe {
            out.push(0x00);
            return true;
        }
        return false;
    }
    if let Some(num) = SqlNumber::from_value(val) {
        match num.canonical_value() {
            Value::Int64(n) => {
                out.push(0x10);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Value::UInt64(n) => {
                out.push(0x11);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Value::Float64(f) => {
                out.push(0x12);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            _ => unreachable!(),
        }
    } else {
        out.push(0x20);
        encode_value(val, out);
    }
    true
}

/// Encode row `row_idx` across evaluated `key_cols` into `buf`.
/// Returns `Ok(false)` if any non-`null_safe` key is `NULL` (row cannot match via equi-key).
fn encode_join_row_key(
    key_cols: &[ColumnarValue],
    null_safe: &[bool],
    row_idx: usize,
    buf: &mut Vec<u8>,
    families_out: Option<&mut Vec<Option<KeyFamily>>>,
) -> Result<bool> {
    buf.clear();
    let mut fam_out = families_out;
    for (k, col) in key_cols.iter().enumerate() {
        let v = col.value_at(row_idx)?;
        let ns = null_safe.get(k).copied().unwrap_or(false);
        if !encode_join_key_value(&v, ns, buf) {
            return Ok(false);
        }
        if let Some(fams) = fam_out.as_deref_mut() {
            fams.push(key_family(&v));
        }
    }
    Ok(true)
}

/// Concatenated build-side batch + flat-chain hash table (lock-free & `Sync` during probe).
pub struct HashJoinTable {
    right_batch: RecordBatch,
    /// Open-addressed hash table: slot -> head build row index (`EMPTY_SLOT` if empty).
    buckets: Vec<u32>,
    mask: usize,
    /// Singly linked chain per build row: `next[row] = next build row with same key` or `EMPTY_SLOT`.
    next: Vec<u32>,
    /// Contiguous encoded canonical key bytes for all inserted build rows.
    key_bytes: Vec<u8>,
    /// Byte offset range `(start, len)` per build row (len == 0 && start == u32::MAX if not inserted).
    key_spans: Vec<(u32, u32)>,
    key_hashes: Vec<u64>,
    /// Observed key families per equi-key column on the build side (detects cross-family fallback).
    right_families: Vec<Option<KeyFamily>>,
    mixed_families: bool,
    /// Cached evaluated right key columns for exact `sql_compare` fallback on cross-family keys
    /// (e.g., `Timestamp` vs `VarChar` or incompatible-type error checking).
    right_key_cols: Vec<ColumnarValue>,
}

impl HashJoinTable {
    fn build(
        right_schema: &SchemaRef,
        staged: Vec<RecordBatch>,
        right_keys: &[VecExpr],
        null_safe: &[bool],
        params: &[Value],
    ) -> Result<Self> {
        let right_batch = concat_record_batches(right_schema, &staged)?;
        let n = right_batch.num_rows();

        let mut right_key_cols = Vec::with_capacity(right_keys.len());
        if n > 0 {
            for k in right_keys {
                right_key_cols.push(k.eval(&right_batch, params)?);
            }
        }

        let bucket_cap = (n.saturating_mul(2).max(16)).next_power_of_two();
        let mask = bucket_cap - 1;
        let mut buckets = vec![EMPTY_SLOT; bucket_cap];
        let mut next = vec![EMPTY_SLOT; n];
        let mut key_bytes = Vec::with_capacity(n * right_keys.len().max(1) * 9);
        let mut key_spans = vec![(u32::MAX, 0u32); n];
        let mut key_hashes = vec![0u64; n];
        let mut right_families: Vec<Option<KeyFamily>> = vec![None; right_keys.len()];
        let mut mixed_families = false;

        let mut tmp_key = Vec::with_capacity(right_keys.len() * 10);
        let mut row_fams = Vec::with_capacity(right_keys.len());

        for r_idx in 0..n {
            row_fams.clear();
            if !encode_join_row_key(
                &right_key_cols,
                null_safe,
                r_idx,
                &mut tmp_key,
                Some(&mut row_fams),
            )? {
                continue;
            }
            for (slot, fam_opt) in row_fams.iter().enumerate() {
                if let Some(fam) = *fam_opt {
                    match right_families[slot] {
                        None => right_families[slot] = Some(fam),
                        Some(prev) if prev != fam => mixed_families = true,
                        _ => {}
                    }
                }
            }

            let h = hash_bytes(&tmp_key);
            let start = key_bytes.len() as u32;
            let len = tmp_key.len() as u32;
            key_bytes.extend_from_slice(&tmp_key);
            key_spans[r_idx] = (start, len);
            key_hashes[r_idx] = h;

            // Open-addressed linear probing into `buckets` by exact key bytes.
            let mut slot = (h as usize) & mask;
            loop {
                let head = buckets[slot];
                if head == EMPTY_SLOT {
                    buckets[slot] = r_idx as u32;
                    break;
                }
                let head_idx = head as usize;
                if key_hashes[head_idx] == h {
                    let (hs, hl) = key_spans[head_idx];
                    let existing = &key_bytes[hs as usize..(hs + hl) as usize];
                    if existing == tmp_key.as_slice() {
                        // Prepend to this key's match chain.
                        next[r_idx] = head;
                        buckets[slot] = r_idx as u32;
                        break;
                    }
                }
                slot = (slot + 1) & mask;
            }
        }

        Ok(Self {
            right_batch,
            buckets,
            mask,
            next,
            key_bytes,
            key_spans,
            key_hashes,
            right_families,
            mixed_families,
            right_key_cols,
        })
    }

    #[inline]
    fn has_compatible_families(&self, probe_fams: &[Option<KeyFamily>]) -> bool {
        probe_fams
            .iter()
            .zip(self.right_families.iter())
            .all(|(pf, rf)| match (pf, rf) {
                (Some(a), Some(b)) => a == b,
                _ => true,
            })
    }

    /// Look up matching build-row indices for `probe_key` into `out` (in build order).
    fn probe_exact(&self, probe_key: &[u8], out: &mut Vec<u32>) {
        out.clear();
        if self.right_batch.num_rows() == 0 {
            return;
        }
        let h = hash_bytes(probe_key);
        let mut slot = (h as usize) & self.mask;
        loop {
            let head = self.buckets[slot];
            if head == EMPTY_SLOT {
                return;
            }
            let head_idx = head as usize;
            if self.key_hashes[head_idx] == h {
                let (hs, hl) = self.key_spans[head_idx];
                if &self.key_bytes[hs as usize..(hs + hl) as usize] == probe_key {
                    let mut cur = head;
                    while cur != EMPTY_SLOT {
                        out.push(cur);
                        cur = self.next[cur as usize];
                    }
                    // Restore original build order (we prepended during build).
                    out.reverse();
                    return;
                }
            }
            slot = (slot + 1) & self.mask;
        }
    }

    /// Fallback exact comparison when probe & build families differ (e.g., `Timestamp` vs `VarChar`
    /// or type error validation).
    fn probe_fallback(
        &self,
        probe_cols: &[ColumnarValue],
        probe_row: usize,
        null_safe: &[bool],
        out: &mut Vec<u32>,
    ) -> Result<()> {
        out.clear();
        let n_right = self.right_batch.num_rows();
        let mut p_vals = Vec::with_capacity(probe_cols.len());
        for col in probe_cols {
            p_vals.push(col.value_at(probe_row)?);
        }
        for r_idx in 0..n_right {
            let mut eq_all = true;
            for (k, pv) in p_vals.iter().enumerate() {
                let rv = self.right_key_cols[k].value_at(r_idx)?;
                let ns = null_safe.get(k).copied().unwrap_or(false);
                match (pv, &rv) {
                    (Value::Null, Value::Null) if ns => continue,
                    (Value::Null, _) | (_, Value::Null) => {
                        eq_all = false;
                        break;
                    }
                    (l, r) => {
                        if sql_compare(l, r)? != Some(Ordering::Equal) {
                            eq_all = false;
                            break;
                        }
                    }
                }
            }
            if eq_all {
                out.push(r_idx as u32);
            }
        }
        Ok(())
    }
}

/// Shared state connecting `HashJoinBuildSink` (build pipeline) and `HashJoinProbeOp` (probe pipeline).
pub struct HashJoinState {
    right_schema: SchemaRef,
    right_keys: Vec<VecExpr>,
    null_safe: Vec<bool>,
    staged: Mutex<Vec<RecordBatch>>,
    table: OnceLock<HashJoinTable>,
}

impl HashJoinState {
    pub fn new(right_schema: SchemaRef, right_keys: Vec<VecExpr>, null_safe: Vec<bool>) -> Self {
        Self {
            right_schema,
            right_keys,
            null_safe,
            staged: Mutex::new(Vec::new()),
            table: OnceLock::new(),
        }
    }

    #[inline]
    fn table(&self) -> &HashJoinTable {
        self.table
            .get()
            .expect("HashJoinBuildSink::finalize must run before HashJoinProbeOp")
    }
}

/// Build-side breaker sink for `HashJoin`.
pub struct HashJoinBuildSink {
    state: Arc<HashJoinState>,
}

impl HashJoinBuildSink {
    pub fn new(state: Arc<HashJoinState>) -> Self {
        Self { state }
    }
}

impl PipelineSink for HashJoinBuildSink {
    type LocalState = Vec<RecordBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if !batch.is_empty() {
            local.push(compact_sparse_byte_view_record_batch(batch.batch)?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.state.staged.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let staged = std::mem::take(&mut *self.state.staged.lock().unwrap());
        let tbl = HashJoinTable::build(
            &self.state.right_schema,
            staged,
            &self.state.right_keys,
            &self.state.null_safe,
            ctx.params,
        )?;
        let _ = self.state.table.set(tbl);
        Ok(())
    }
}

/// Probe-side vectorized streaming operator for `HashJoin`.
pub struct HashJoinProbeOp {
    state: Arc<HashJoinState>,
    kind: JoinKind,
    left_keys: Vec<VecExpr>,
    null_safe: Vec<bool>,
    residual_on: Option<VecExpr>,
    /// Combined `[left_cols..., right_cols...]` schema (used for residual evaluation and
    /// `Inner`/`Cross`/`Left`/`Single` output).
    combined_schema: SchemaRef,
    /// Output schema of this join (differs from `combined_schema` for `Semi`/`Anti`/`Mark`).
    output_schema: SchemaRef,
}

impl HashJoinProbeOp {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        state: Arc<HashJoinState>,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        null_safe: Vec<bool>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            left_keys,
            null_safe,
            residual_on,
            combined_schema,
            output_schema,
        }
    }
}

impl VectorizedOp for HashJoinProbeOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let tbl = self.state.table();
        let left_batch = &batch.batch;
        let right_batch = &tbl.right_batch;

        let mut probe_cols = Vec::with_capacity(self.left_keys.len());
        for k in &self.left_keys {
            probe_cols.push(k.eval(left_batch, ctx.params)?);
        }

        // Collect candidate `(left_idx, right_idx)` matches for every probe row.
        let mut cand_l: Vec<u32> = Vec::new();
        let mut cand_r: Vec<u32> = Vec::new();
        let mut tmp_key = Vec::with_capacity(self.left_keys.len() * 10);
        let mut probe_fams = Vec::with_capacity(self.left_keys.len());
        let mut row_matches = Vec::new();

        for l_idx in 0..n_left {
            probe_fams.clear();
            if !encode_join_row_key(
                &probe_cols,
                &self.null_safe,
                l_idx,
                &mut tmp_key,
                Some(&mut probe_fams),
            )? {
                continue;
            }
            if tbl.mixed_families || !tbl.has_compatible_families(&probe_fams) {
                tbl.probe_fallback(&probe_cols, l_idx, &self.null_safe, &mut row_matches)?;
            } else {
                tbl.probe_exact(&tmp_key, &mut row_matches);
            }
            for &r_idx in &row_matches {
                cand_l.push(l_idx as u32);
                cand_r.push(r_idx);
            }
        }

        emit_join_candidates(
            left_batch,
            right_batch,
            &cand_l,
            &cand_r,
            self.kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            emit,
        )
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

// =========================================================================
// NestedLoopJoin (Non-Equi & Cross Joins)
// =========================================================================

/// Shared materialized right-side batch for `NestedLoopJoin`.
pub struct NestedLoopJoinState {
    right_schema: SchemaRef,
    staged: Mutex<Vec<RecordBatch>>,
    right_batch: OnceLock<RecordBatch>,
}

impl NestedLoopJoinState {
    pub fn new(right_schema: SchemaRef) -> Self {
        Self {
            right_schema,
            staged: Mutex::new(Vec::new()),
            right_batch: OnceLock::new(),
        }
    }

    #[inline]
    fn right_batch(&self) -> &RecordBatch {
        self.right_batch
            .get()
            .expect("NestedLoopJoinBuildSink::finalize must run before probe")
    }
}

pub struct NestedLoopJoinBuildSink {
    state: Arc<NestedLoopJoinState>,
}

impl NestedLoopJoinBuildSink {
    pub fn new(state: Arc<NestedLoopJoinState>) -> Self {
        Self { state }
    }
}

impl PipelineSink for NestedLoopJoinBuildSink {
    type LocalState = Vec<RecordBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if !batch.is_empty() {
            local.push(compact_sparse_byte_view_record_batch(batch.batch)?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.state.staged.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        let staged = std::mem::take(&mut *self.state.staged.lock().unwrap());
        let rb = concat_record_batches(&self.state.right_schema, &staged)?;
        let _ = self.state.right_batch.set(rb);
        Ok(())
    }
}

/// Tiled vectorized probe operator for `NestedLoopJoin` (all 7 `JoinKind`s).
pub struct NestedLoopJoinProbeOp {
    state: Arc<NestedLoopJoinState>,
    kind: JoinKind,
    on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl NestedLoopJoinProbeOp {
    pub fn new(
        state: Arc<NestedLoopJoinState>,
        kind: JoinKind,
        on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            on,
            combined_schema,
            output_schema,
        }
    }
}

impl VectorizedOp for NestedLoopJoinProbeOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let right_batch = self.state.right_batch();
        let n_right = right_batch.num_rows();
        let tile_rows = ctx.target_batch_size();

        if n_right == 0 {
            return emit_join_candidates(
                &batch.batch,
                right_batch,
                &[],
                &[],
                self.kind,
                self.on.as_ref(),
                &self.combined_schema,
                &self.output_schema,
                ctx,
                emit,
            );
        }

        // Slice left batch into sub-tiles so `sub_left * n_right` stays reasonably bounded.
        let left_tile = (tile_rows / n_right).max(1).min(n_left);
        let mut offset = 0usize;
        while offset < n_left {
            let take_l = (n_left - offset).min(left_tile);
            let sub_left = batch.batch.slice(offset, take_l);
            offset += take_l;

            let mut cand_l = Vec::with_capacity(take_l * n_right);
            let mut cand_r = Vec::with_capacity(take_l * n_right);
            for l in 0..take_l as u32 {
                for r in 0..n_right as u32 {
                    cand_l.push(l);
                    cand_r.push(r);
                }
            }
            if !emit_join_candidates(
                &sub_left,
                right_batch,
                &cand_l,
                &cand_r,
                self.kind,
                self.on.as_ref(),
                &self.combined_schema,
                &self.output_schema,
                ctx,
                emit,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

// =========================================================================
// Shared Vectorized Join Candidate Evaluator (All 7 JoinKinds)
// =========================================================================

#[allow(clippy::too_many_arguments)]
fn emit_join_candidates(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    cand_l: &[u32],
    cand_r: &[u32],
    kind: JoinKind,
    residual_on: Option<&VecExpr>,
    combined_schema: &SchemaRef,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    let n_left = left_batch.num_rows();
    let chunk_size = ctx.target_batch_size();

    match kind {
        JoinKind::Inner | JoinKind::Cross => {
            if cand_l.is_empty() {
                return Ok(true);
            }
            for start in (0..cand_l.len()).step_by(chunk_size) {
                let end = (start + chunk_size).min(cand_l.len());
                let combined = build_combined_batch(
                    left_batch,
                    right_batch,
                    &cand_l[start..end],
                    &cand_r[start..end],
                    combined_schema,
                )?;
                let out = match residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        ExecBatch::new(combined).filter(&mask)?
                    }
                    None => ExecBatch::new(combined),
                };
                if !out.is_empty() && !emit(out)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }

        JoinKind::Left => {
            let mut matched = vec![false; n_left];
            for start in (0..cand_l.len()).step_by(chunk_size) {
                let end = (start + chunk_size).min(cand_l.len());
                let sl = &cand_l[start..end];
                let sr = &cand_r[start..end];
                let combined =
                    build_combined_batch(left_batch, right_batch, sl, sr, combined_schema)?;
                let out = match residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in sl.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                        ExecBatch::new(combined).filter(&mask)?
                    }
                    None => {
                        for &l_idx in sl {
                            matched[l_idx as usize] = true;
                        }
                        ExecBatch::new(combined)
                    }
                };
                if !out.is_empty() && !emit(out)? {
                    return Ok(false);
                }
            }
            // Emit unmatched left rows with NULL-padded right columns.
            let unmatched: Vec<u32> = matched
                .iter()
                .enumerate()
                .filter_map(|(i, &m)| (!m).then_some(i as u32))
                .collect();
            if !unmatched.is_empty() {
                let padded = build_null_padded_left(
                    left_batch,
                    &unmatched,
                    right_batch.num_columns(),
                    output_schema,
                )?;
                if !emit(ExecBatch::new(padded))? {
                    return Ok(false);
                }
            }
            Ok(true)
        }

        JoinKind::Semi | JoinKind::Anti => {
            let mut matched = vec![false; n_left];
            match residual_on {
                None => {
                    for &l_idx in cand_l {
                        matched[l_idx as usize] = true;
                    }
                }
                Some(pred) => {
                    for start in (0..cand_l.len()).step_by(chunk_size) {
                        let end = (start + chunk_size).min(cand_l.len());
                        // Filter out pairs whose left row already matched.
                        let mut fl = Vec::with_capacity(end - start);
                        let mut fr = Vec::with_capacity(end - start);
                        for (&l, &r) in cand_l[start..end].iter().zip(&cand_r[start..end]) {
                            if !matched[l as usize] {
                                fl.push(l);
                                fr.push(r);
                            }
                        }
                        if fl.is_empty() {
                            continue;
                        }
                        let combined = build_combined_batch(
                            left_batch,
                            right_batch,
                            &fl,
                            &fr,
                            combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in fl.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                    }
                }
            }
            let keep_matched = kind == JoinKind::Semi;
            let keep_indices: Vec<u32> = matched
                .iter()
                .enumerate()
                .filter_map(|(i, &m)| (m == keep_matched).then_some(i as u32))
                .collect();
            if keep_indices.is_empty() {
                return Ok(true);
            }
            let out = ExecBatch::new(left_batch.clone()).take(&UInt32Array::from(keep_indices))?;
            emit(out)
        }

        JoinKind::Single => {
            let mut first_match: Vec<Option<u32>> = vec![None; n_left];
            match residual_on {
                None => {
                    for (&l, &r) in cand_l.iter().zip(cand_r.iter()) {
                        let slot = &mut first_match[l as usize];
                        if slot.is_some() {
                            return Err(Error::SqlExec(
                                "scalar subquery produced more than one row".into(),
                            ));
                        }
                        *slot = Some(r);
                    }
                }
                Some(pred) => {
                    for start in (0..cand_l.len()).step_by(chunk_size) {
                        let end = (start + chunk_size).min(cand_l.len());
                        let sl = &cand_l[start..end];
                        let sr = &cand_r[start..end];
                        let combined =
                            build_combined_batch(left_batch, right_batch, sl, sr, combined_schema)?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, (&l, &r)) in sl.iter().zip(sr.iter()).enumerate() {
                            if mask.value(pos) {
                                let slot = &mut first_match[l as usize];
                                if slot.is_some() {
                                    return Err(Error::SqlExec(
                                        "scalar subquery produced more than one row".into(),
                                    ));
                                }
                                *slot = Some(r);
                            }
                        }
                    }
                }
            }
            let out =
                build_single_join_batch(left_batch, right_batch, &first_match, output_schema)?;
            emit(ExecBatch::new(out))
        }

        JoinKind::Mark { is_in: false } => {
            let mut matched = vec![false; n_left];
            match residual_on {
                None => {
                    for &l_idx in cand_l {
                        matched[l_idx as usize] = true;
                    }
                }
                Some(pred) => {
                    for start in (0..cand_l.len()).step_by(chunk_size) {
                        let end = (start + chunk_size).min(cand_l.len());
                        let mut fl = Vec::with_capacity(end - start);
                        let mut fr = Vec::with_capacity(end - start);
                        for (&l, &r) in cand_l[start..end].iter().zip(&cand_r[start..end]) {
                            if !matched[l as usize] {
                                fl.push(l);
                                fr.push(r);
                            }
                        }
                        if fl.is_empty() {
                            continue;
                        }
                        let combined = build_combined_batch(
                            left_batch,
                            right_batch,
                            &fl,
                            &fr,
                            combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in fl.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                    }
                }
            }
            let mark_col: ArrayRef = Arc::new(BooleanArray::new(
                BooleanBuffer::collect_bool(n_left, |i| matched[i]),
                None,
            ));
            let mut cols = left_batch.columns().to_vec();
            cols.push(mark_col);
            let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
            emit(ExecBatch::new(out))
        }

        JoinKind::Mark { is_in: true } => {
            let mut saw_true = vec![false; n_left];
            let mut saw_null = vec![false; n_left];
            match residual_on {
                None => {
                    for &l_idx in cand_l {
                        saw_true[l_idx as usize] = true;
                    }
                }
                Some(pred) => {
                    for start in (0..cand_l.len()).step_by(chunk_size) {
                        let end = (start + chunk_size).min(cand_l.len());
                        let mut fl = Vec::with_capacity(end - start);
                        let mut fr = Vec::with_capacity(end - start);
                        for (&l, &r) in cand_l[start..end].iter().zip(&cand_r[start..end]) {
                            if !saw_true[l as usize] {
                                fl.push(l);
                                fr.push(r);
                            }
                        }
                        if fl.is_empty() {
                            continue;
                        }
                        let combined = build_combined_batch(
                            left_batch,
                            right_batch,
                            &fl,
                            &fr,
                            combined_schema,
                        )?;
                        let b3 = pred.eval_bool_3vl(&combined, ctx.params)?;
                        for (pos, &l_idx) in fl.iter().enumerate() {
                            if b3.is_null(pos) {
                                saw_null[l_idx as usize] = true;
                            } else if b3.value(pos) {
                                saw_true[l_idx as usize] = true;
                            }
                        }
                    }
                }
            }
            let marks: Vec<Option<bool>> = (0..n_left)
                .map(|i| {
                    if saw_true[i] {
                        Some(true)
                    } else if saw_null[i] {
                        None
                    } else {
                        Some(false)
                    }
                })
                .collect();
            let mark_col: ArrayRef = Arc::new(BooleanArray::from(marks));
            let mut cols = left_batch.columns().to_vec();
            cols.push(mark_col);
            let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
            emit(ExecBatch::new(out))
        }
    }
}

// =========================================================================
// IndexNestedLoopJoinOp (Streaming Secondary-Index Probe Fast Path)
// =========================================================================

/// Streaming vectorized operator probing a right-side secondary B+ tree index per outer row.
pub struct IndexNestedLoopJoinOp {
    kind: JoinKind,
    right_table_id: TableId,
    right_index_id: IndexId,
    key_col_types: Vec<DataType>,
    probe_exprs: Vec<VecExpr>,
    right_projection: Vec<usize>,
    right_include_row_id: bool,
    right_include_weight: bool,
    right_compact_schema: SchemaRef,
    right_widen_exprs: Vec<VecExpr>,
    right_output_types: Vec<DataType>,
    right_schema: SchemaRef,
    right_filters: Vec<VecExpr>,
    residual_on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl IndexNestedLoopJoinOp {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        kind: JoinKind,
        right_table_id: TableId,
        right_index_id: IndexId,
        key_col_types: Vec<DataType>,
        probe_exprs: Vec<VecExpr>,
        right_projection: Vec<usize>,
        right_include_row_id: bool,
        right_include_weight: bool,
        right_compact_schema: SchemaRef,
        right_widen_exprs: Vec<VecExpr>,
        right_output_types: Vec<DataType>,
        right_schema: SchemaRef,
        right_filters: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            kind,
            right_table_id,
            right_index_id,
            key_col_types,
            probe_exprs,
            right_projection,
            right_include_row_id,
            right_include_weight,
            right_compact_schema,
            right_widen_exprs,
            right_output_types,
            right_schema,
            right_filters,
            residual_on,
            combined_schema,
            output_schema,
        }
    }
}

impl VectorizedOp for IndexNestedLoopJoinOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let txn = ctx.txn()?;
        let left_batch = &batch.batch;

        let mut probe_cols = Vec::with_capacity(self.probe_exprs.len());
        for pe in &self.probe_exprs {
            probe_cols.push(pe.eval(left_batch, ctx.params)?);
        }

        let mut cand_l: Vec<u32> = Vec::new();
        let mut right_compact_rows: Vec<Vec<Value>> = Vec::new();
        let mut probe_vals = Vec::with_capacity(self.probe_exprs.len());
        let mut seen_rids: HashSet<RowId> = HashSet::new();

        for l_idx in 0..n_left {
            probe_vals.clear();
            let mut satisfiable = true;
            for (k, (&col_type, pcol)) in
                self.key_col_types.iter().zip(probe_cols.iter()).enumerate()
            {
                let _ = k;
                let raw = pcol.value_at(l_idx)?;
                match coerce_index_eq_value(raw, col_type)? {
                    Some(v) => probe_vals.push(v),
                    None => {
                        satisfiable = false;
                        break;
                    }
                }
            }
            if !satisfiable {
                continue;
            }
            let Some((lower, upper)) = encode_scan_bounds(&probe_vals, None, None) else {
                continue;
            };
            seen_rids.clear();
            let mut candidate_rids = Vec::new();
            txn.index_scan_range(self.right_index_id, &lower, upper.as_deref(), |rid| {
                if seen_rids.insert(rid) {
                    candidate_rids.push(rid);
                }
                Ok(true)
            })?;

            for rid in candidate_rids {
                let Some(row) = txn.get_projected(
                    self.right_table_id,
                    rid,
                    Some(self.right_projection.as_slice()),
                )?
                else {
                    continue;
                };
                let mut compact = Vec::with_capacity(
                    usize::from(self.right_include_row_id)
                        + usize::from(self.right_include_weight)
                        + row.values.len(),
                );
                if self.right_include_row_id {
                    compact.push(Value::UInt64(row.row_id.0));
                }
                if self.right_include_weight {
                    compact.push(Value::Int64(row.weight));
                }
                compact.extend(row.values);
                cand_l.push(l_idx as u32);
                right_compact_rows.push(compact);
            }
        }

        if right_compact_rows.is_empty() {
            let empty_right = RecordBatch::new_empty(Arc::clone(&self.right_schema));
            return emit_join_candidates(
                left_batch,
                &empty_right,
                &[],
                &[],
                self.kind,
                self.residual_on.as_ref(),
                &self.combined_schema,
                &self.output_schema,
                ctx,
                emit,
            );
        }

        ctx.stats.add_rows_scanned(right_compact_rows.len() as u64);
        let compact_rb = rows_to_record_batch(&self.right_compact_schema, &right_compact_rows)?;

        // Widen right columns vectorially.
        let right_rb = if self.right_widen_exprs.is_empty() {
            zero_col_record_batch(Arc::clone(&self.right_schema), compact_rb.num_rows())?
        } else {
            let mut rcols = Vec::with_capacity(self.right_widen_exprs.len());
            for (e, &ty) in self
                .right_widen_exprs
                .iter()
                .zip(self.right_output_types.iter())
            {
                rcols.push(e.eval_array(&compact_rb, ctx.params, ty)?);
            }
            RecordBatch::try_new(Arc::clone(&self.right_schema), rcols)?
        };

        // Apply right_filters vectorially and filter `cand_l` in lockstep.
        let mut live_right = right_rb;
        let mut live_cand_l = cand_l;
        for rf in &self.right_filters {
            if live_right.num_rows() == 0 {
                break;
            }
            let mask = rf.eval_bool_mask(&live_right, ctx.params)?;
            let next_l: Vec<u32> = live_cand_l
                .iter()
                .enumerate()
                .filter_map(|(i, &l)| mask.value(i).then_some(l))
                .collect();
            live_cand_l = next_l;
            live_right = ExecBatch::new(live_right).filter(&mask)?.batch;
        }

        let cand_r: Vec<u32> = (0..live_right.num_rows() as u32).collect();
        emit_join_candidates(
            left_batch,
            &live_right,
            &live_cand_l,
            &cand_r,
            self.kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            emit,
        )
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

// =========================================================================
// Columnar RecordBatch Gathering Helpers
// =========================================================================

pub(crate) fn concat_record_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    if schema.fields().is_empty() {
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        return zero_col_record_batch(Arc::clone(schema), total);
    }
    compact_sparse_byte_view_record_batch(concat::concat_batches(schema, batches)?)
}

fn build_combined_batch(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    left_indices: &[u32],
    right_indices: &[u32],
    combined_schema: &SchemaRef,
) -> Result<RecordBatch> {
    debug_assert_eq!(left_indices.len(), right_indices.len());
    let n = left_indices.len();
    if combined_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(combined_schema), n);
    }
    let mut cols = Vec::with_capacity(combined_schema.fields().len());
    if left_batch.num_columns() > 0 {
        let l_idx = UInt32Array::from(left_indices.to_vec());
        let lt = take::take_record_batch(left_batch, &l_idx)?;
        cols.extend_from_slice(lt.columns());
    }
    if right_batch.num_columns() > 0 {
        let r_idx = UInt32Array::from(right_indices.to_vec());
        let rt = take::take_record_batch(right_batch, &r_idx)?;
        cols.extend_from_slice(rt.columns());
    }
    Ok(RecordBatch::try_new(Arc::clone(combined_schema), cols)?)
}

fn build_null_padded_left(
    left_batch: &RecordBatch,
    left_indices: &[u32],
    right_width: usize,
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = left_indices.len();
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let mut cols = Vec::with_capacity(output_schema.fields().len());
    if left_batch.num_columns() > 0 {
        let l_idx = UInt32Array::from(left_indices.to_vec());
        let lt = take::take_record_batch(left_batch, &l_idx)?;
        cols.extend_from_slice(lt.columns());
    }
    let left_width = left_batch.num_columns();
    for j in 0..right_width {
        let dt = output_schema.field(left_width + j).data_type();
        cols.push(new_null_array(dt, n));
    }
    Ok(RecordBatch::try_new(Arc::clone(output_schema), cols)?)
}

fn build_single_join_batch(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    right_matches: &[Option<u32>],
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = left_batch.num_rows();
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let mut cols = left_batch.columns().to_vec();
    let left_width = left_batch.num_columns();
    let right_width = right_batch.num_columns();
    if right_width > 0 {
        if right_batch.num_rows() == 0 || right_matches.iter().all(Option::is_none) {
            for j in 0..right_width {
                cols.push(new_null_array(
                    output_schema.field(left_width + j).data_type(),
                    n,
                ));
            }
        } else {
            let r_idx = UInt32Array::from(right_matches.to_vec());
            let rt = take::take_record_batch(right_batch, &r_idx)?;
            cols.extend_from_slice(rt.columns());
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(output_schema), cols)?)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
    use crate::exec::pipeline::{Pipeline, execute_pipelines};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::{BinaryOp, BoundExpr};

    #[test]
    fn hash_join_covers_all_join_kinds_null_safe_and_cross_numeric_keys() {
        let l_schema = arrow_schema_from_types(&[("lk", DataType::UInt64, true)]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Float64, true),
            ("tag", DataType::VarChar, true),
        ]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::UInt64, true),
            ("rk", DataType::Float64, true),
            ("tag", DataType::VarChar, true),
        ]);
        let mark_schema = arrow_schema_from_types(&[
            ("lk", DataType::UInt64, true),
            ("mark", DataType::Bool, true),
        ]);

        let left_batch = ExecBatch::new(
            rows_to_record_batch(
                &l_schema,
                &[
                    vec![Value::UInt64(1)],
                    vec![Value::UInt64(2)],
                    vec![Value::UInt64(3)],
                    vec![Value::Null],
                ],
            )
            .unwrap(),
        );
        // Right has 1.0 (matches 1), 2.0 (matches 2), -0.0 (does NOT match 0), NULL
        let right_batch = ExecBatch::new(
            rows_to_record_batch(
                &r_schema,
                &[
                    vec![Value::Float64(1.0), Value::VarChar("one".into())],
                    vec![Value::Float64(2.0), Value::VarChar("two".into())],
                    vec![Value::Null, Value::VarChar("nil".into())],
                ],
            )
            .unwrap(),
        );

        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::UInt64,
        })];
        let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Float64,
        })];

        let run = |kind: JoinKind,
                   null_safe: bool,
                   out_schema: SchemaRef|
         -> Result<Vec<Vec<Value>>> {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                rk.clone(),
                vec![null_safe],
            ));
            let p_build = Pipeline::new(
                "build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    right_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    kind,
                    lk.clone(),
                    vec![null_safe],
                    None,
                    Arc::clone(&combined_schema),
                    out_schema,
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipelines(&[p_build, p_probe], &ctx)?;
            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut rows)?;
            }
            Ok(rows)
        };

        // Inner (standard SQL NULL != NULL)
        let inner = run(JoinKind::Inner, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(inner.len(), 2);

        // Inner null_safe (NULL IS NOT DISTINCT FROM NULL matches!)
        let inner_ns = run(JoinKind::Inner, true, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(inner_ns.len(), 3);

        // Left
        let left = run(JoinKind::Left, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(left.len(), 4);
        assert_eq!(left[2], vec![Value::UInt64(3), Value::Null, Value::Null]);
        assert_eq!(left[3], vec![Value::Null, Value::Null, Value::Null]);

        // Semi & Anti
        let semi = run(JoinKind::Semi, false, Arc::clone(&l_schema)).unwrap();
        assert_eq!(semi, vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]);
        let anti = run(JoinKind::Anti, false, Arc::clone(&l_schema)).unwrap();
        assert_eq!(anti, vec![vec![Value::UInt64(3)], vec![Value::Null]]);

        // Single (succeeds on <= 1 match, NULL-pads unmatched)
        let single = run(JoinKind::Single, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(single.len(), 4);

        // Mark (EXISTS)
        let mark = run(
            JoinKind::Mark { is_in: false },
            false,
            Arc::clone(&mark_schema),
        )
        .unwrap();
        assert_eq!(
            mark,
            vec![
                vec![Value::UInt64(1), Value::Bool(true)],
                vec![Value::UInt64(2), Value::Bool(true)],
                vec![Value::UInt64(3), Value::Bool(false)],
                vec![Value::Null, Value::Bool(false)],
            ]
        );

        // Mark (IN 3-valued) via NestedLoopJoin with `lk = rk`
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
        let p_b = Pipeline::new(
            "nlj_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &nlj_state,
            ))),
        );
        let on_in = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "lk".into(),
                data_type: DataType::UInt64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Float64,
            }),
        });
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "nlj_p",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    nlj_state,
                    JoinKind::Mark { is_in: true },
                    Some(on_in),
                    combined_schema,
                    mark_schema,
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        let mut mark_in = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut mark_in).unwrap();
        }
        assert_eq!(
            mark_in,
            vec![
                vec![Value::UInt64(1), Value::Bool(true)],
                vec![Value::UInt64(2), Value::Bool(true)],
                vec![Value::UInt64(3), Value::Null], // 3 != 1, 3 != 2, 3 = NULL => NULL!
                vec![Value::Null, Value::Null],      // NULL = anything => NULL!
            ]
        );
    }
}
