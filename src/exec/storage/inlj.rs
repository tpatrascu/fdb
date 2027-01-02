//! The join that looks up the rows of its right side through an index.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::take;

use super::scan::coerce_index_eq_value;
use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, compact_sparse_byte_view_record_batch, rows_to_record_batch,
    zero_col_record_batch,
};
use crate::exec::pipeline::join::{
    build_combined_batch, build_combined_batch_raw, checked_row_count_u32, concat_record_batches,
    emit_left_unmatched_chunks, emit_mark_exists_chunks, emit_semi_anti_chunks, emit_single_chunks,
    join_byte_budget,
};
use crate::exec::pipeline::{ExecContext, VectorizedOp};
use crate::exec::vec_expr::VecExpr;
use crate::index::key::encode_scan_bounds;
use crate::sql::binder::JoinKind;
use crate::types::{DataType, IndexId, RowId, TableId, Value};

/// Streaming vectorized operator probing a right-side secondary B+ tree index per outer row.
///
/// The index only finds the rows faster. A value of the key that cannot be computed or does not
/// fit its column does not fail the join by itself: the lookup then uses only the values before
/// it. The error comes from `right_filters` or `residual_on`, which contain all conditions, and
/// only if a row gets that far. An error before that would tell a user that the planner chose the
/// index, which depends on rows that the user cannot see.
pub struct IndexNestedLoopJoinOp {
    kind: JoinKind,
    right_table_id: TableId,
    right_index_id: IndexId,
    key_col_types: Vec<DataType>,
    probe_exprs: Vec<VecExpr>,
    right_projection: Vec<usize>,
    right_include_row_id: bool,
    right_compact_schema: SchemaRef,
    right_widen_exprs: Vec<VecExpr>,
    right_output_types: Vec<DataType>,
    right_schema: SchemaRef,
    right_filters: Vec<VecExpr>,
    residual_on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
    first_rows: Option<usize>,
}

enum InljTileState {
    InnerOrCross,
    Left {
        matched: Vec<bool>,
    },
    SemiOrAnti {
        matched: Vec<bool>,
    },
    Single {
        first_match: Vec<Option<u32>>,
        retained_batches: Vec<RecordBatch>,
        retained_count: u32,
    },
    MarkExists {
        matched: Vec<bool>,
    },
}

impl InljTileState {
    fn new(kind: JoinKind, n_left: usize) -> Result<Self> {
        Ok(match kind {
            JoinKind::Asof => {
                return Err(Error::Unsupported(
                    "ASOF join requires TemporalJoinProbeOp".into(),
                ));
            }
            JoinKind::Full => {
                return Err(Error::Unsupported(
                    "IndexNestedLoopJoinOp does not support JoinKind::Full".into(),
                ));
            }
            JoinKind::Inner | JoinKind::Cross => Self::InnerOrCross,
            JoinKind::Left => Self::Left {
                matched: vec![false; n_left],
            },
            JoinKind::Semi | JoinKind::Anti => Self::SemiOrAnti {
                matched: vec![false; n_left],
            },
            JoinKind::Single => Self::Single {
                first_match: vec![None; n_left],
                retained_batches: Vec::new(),
                retained_count: 0,
            },
            JoinKind::Mark { is_in: false } => Self::MarkExists {
                matched: vec![false; n_left],
            },
            JoinKind::Mark { is_in: true } => {
                return Err(Error::Unsupported(
                    "IndexNestedLoopJoinOp does not support JoinKind::Mark { is_in: true }".into(),
                ));
            }
        })
    }

    #[inline]
    fn is_left_row_decided(&self, l_idx: usize) -> bool {
        match self {
            Self::SemiOrAnti { matched } | Self::MarkExists { matched } => matched[l_idx],
            _ => false,
        }
    }

    #[inline]
    fn mark_direct_match(&mut self, l_idx: usize) {
        match self {
            Self::SemiOrAnti { matched } | Self::MarkExists { matched } => {
                matched[l_idx] = true;
            }
            _ => {}
        }
    }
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
            right_compact_schema,
            right_widen_exprs,
            right_output_types,
            right_schema,
            right_filters,
            residual_on,
            combined_schema,
            output_schema,
            first_rows: None,
        }
    }

    /// Hand over the first rows as soon as there are so many, because a `LIMIT` may need no more.
    pub fn with_first_rows(mut self, rows: Option<usize>) -> Self {
        self.first_rows = rows;
        self
    }

    fn validate(&self) -> Result<()> {
        if matches!(self.kind, JoinKind::Mark { is_in: true } | JoinKind::Full) {
            return Err(Error::Unsupported(format!(
                "IndexNestedLoopJoinOp does not support {:?}",
                self.kind
            )));
        }
        if self.key_col_types.is_empty() {
            return Err(Error::InvalidSchema(
                "IndexNestedLoopJoinOp requires at least one index probe key".into(),
            ));
        }
        if self.key_col_types.len() != self.probe_exprs.len() {
            return Err(Error::InvalidSchema(format!(
                "IndexNestedLoopJoinOp key_col_types length ({}) does not match probe_exprs length ({})",
                self.key_col_types.len(),
                self.probe_exprs.len()
            )));
        }
        if self.right_widen_exprs.len() != self.right_output_types.len() {
            return Err(Error::InvalidSchema(format!(
                "IndexNestedLoopJoinOp right_widen_exprs length ({}) does not match right_output_types length ({})",
                self.right_widen_exprs.len(),
                self.right_output_types.len()
            )));
        }
        Ok(())
    }

    #[inline]
    fn can_short_circuit_first_live_row(&self) -> bool {
        matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { is_in: false }
        ) && self.right_filters.is_empty()
            && self.residual_on.is_none()
    }

    fn materialize_right_chunk(
        &self,
        cand_l: Vec<u32>,
        compact_rows: Vec<Vec<Value>>,
        ctx: &ExecContext<'_>,
    ) -> Result<(Vec<u32>, RecordBatch)> {
        ctx.stats.add_rows_scanned(compact_rows.len() as u64);
        let compact_rb = rows_to_record_batch(&self.right_compact_schema, &compact_rows)?;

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

        Ok((live_cand_l, live_right))
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_chunk(
        &self,
        sub_left: &ExecBatch,
        cand_l: &mut Vec<u32>,
        compact_rows: &mut Vec<Vec<Value>>,
        state: &mut InljTileState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if compact_rows.is_empty() {
            return Ok(true);
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let chunk_l = std::mem::take(cand_l);
        let chunk_rows = std::mem::take(compact_rows);
        let (live_cand_l, live_right) = self.materialize_right_chunk(chunk_l, chunk_rows, ctx)?;
        let n_live = live_right.num_rows();
        if n_live == 0 {
            return Ok(true);
        }
        let n_live_u32 = checked_row_count_u32(n_live, "index nested loop join right")?;
        let cand_r: Vec<u32> = (0..n_live_u32).collect();
        // Freshly materialized index rows are uncharged; the left owner flows to outputs.
        let live_right_eb = ExecBatch::new(live_right.clone());

        match state {
            InljTileState::InnerOrCross => {
                let combined = build_combined_batch(
                    sub_left,
                    &live_right_eb,
                    &live_cand_l,
                    &cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match &self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        combined.into_filtered(&mask)?
                    }
                    None => combined,
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            InljTileState::Left { matched } => {
                let combined = build_combined_batch(
                    sub_left,
                    &live_right_eb,
                    &live_cand_l,
                    &cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match &self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for &l_idx in &live_cand_l {
                            matched[l_idx as usize] = true;
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            InljTileState::SemiOrAnti { matched } | InljTileState::MarkExists { matched } => {
                match &self.residual_on {
                    None => {
                        for &l_idx in &live_cand_l {
                            matched[l_idx as usize] = true;
                        }
                    }
                    Some(pred) => {
                        let combined = build_combined_batch_raw(
                            &sub_left.batch,
                            &live_right,
                            &live_cand_l,
                            &cand_r,
                            &self.combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                    }
                }
                Ok(true)
            }
            InljTileState::Single {
                first_match,
                retained_batches,
                retained_count,
            } => {
                let mut keep_r: Vec<u32> = Vec::new();
                match &self.residual_on {
                    None => {
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            let slot = &mut first_match[l_idx as usize];
                            if slot.is_some() {
                                return Err(Error::SqlExec(
                                    "scalar subquery produced more than one row".into(),
                                ));
                            }
                            *slot = Some(*retained_count);
                            *retained_count += 1;
                            keep_r.push(pos as u32);
                        }
                    }
                    Some(pred) => {
                        let combined = build_combined_batch_raw(
                            &sub_left.batch,
                            &live_right,
                            &live_cand_l,
                            &cand_r,
                            &self.combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                let slot = &mut first_match[l_idx as usize];
                                if slot.is_some() {
                                    return Err(Error::SqlExec(
                                        "scalar subquery produced more than one row".into(),
                                    ));
                                }
                                *slot = Some(*retained_count);
                                *retained_count += 1;
                                keep_r.push(pos as u32);
                            }
                        }
                    }
                }
                if !keep_r.is_empty() {
                    let retained = if live_right.num_columns() > 0 {
                        let idx = UInt32Array::from(keep_r);
                        compact_sparse_byte_view_record_batch(take::take_record_batch(
                            &live_right,
                            &idx,
                        )?)?
                    } else {
                        zero_col_record_batch(Arc::clone(&self.right_schema), keep_r.len())?
                    };
                    retained_batches.push(retained);
                }
                Ok(true)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_tile(
        &self,
        sub_left: &ExecBatch,
        take_l_u32: u32,
        cand_l: &mut Vec<u32>,
        compact_rows: &mut Vec<Vec<Value>>,
        mut state: InljTileState,
        chunk_size: usize,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if !self.flush_chunk(sub_left, cand_l, compact_rows, &mut state, ctx, emit)? {
            return Ok(false);
        }
        match state {
            InljTileState::InnerOrCross => Ok(true),
            InljTileState::Left { matched } => emit_left_unmatched_chunks(
                sub_left,
                take_l_u32,
                &matched,
                self.right_schema.fields().len(),
                &self.output_schema,
                chunk_size,
                ctx,
                emit,
            ),
            InljTileState::SemiOrAnti { matched } => emit_semi_anti_chunks(
                sub_left,
                take_l_u32,
                &matched,
                self.kind == JoinKind::Semi,
                chunk_size,
                ctx,
                emit,
            ),
            InljTileState::Single {
                first_match,
                retained_batches,
                ..
            } => {
                let retained_right = ExecBatch::new(concat_record_batches(
                    &self.right_schema,
                    &retained_batches,
                )?);
                emit_single_chunks(
                    sub_left,
                    &retained_right,
                    &first_match,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            InljTileState::MarkExists { matched } => emit_mark_exists_chunks(
                sub_left,
                &matched,
                &self.output_schema,
                chunk_size,
                ctx,
                emit,
            ),
        }
    }
}

impl VectorizedOp for IndexNestedLoopJoinOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        self.validate()
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "IndexNestedLoopJoinOp does not support weighted Z-set batches".into(),
            ));
        }
        self.validate()?;
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "index nested loop join probe")?;
        let txn = super::transaction(ctx)?;
        let chunk_size = ctx.target_batch_size().max(1);
        let fast_short_circuit = self.can_short_circuit_first_live_row();
        let byte_budget = join_byte_budget(ctx);

        let mut probe_cols = Vec::with_capacity(self.probe_exprs.len());
        let mut probe_vals = Vec::with_capacity(self.probe_exprs.len());
        let mut seen_rids: HashSet<RowId> = HashSet::new();
        let mut cand_l: Vec<u32> = Vec::with_capacity(chunk_size);
        let mut right_compact_rows: Vec<Vec<Value>> = Vec::with_capacity(chunk_size);

        // The left rows that are looked up together, and the matches that are handed over together.
        // Any part can be the last one that a `LIMIT` needs. If not, the next one is twice as large, so
        // that there are few small ones.
        let mut part = (self.first_rows).map_or(chunk_size, |rows| rows.clamp(1, chunk_size));
        let larger = |part: usize| part.saturating_mul(2).min(chunk_size);
        let mut offset = 0usize;
        while offset < n_left {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let take_l = (n_left - offset).min(part);
            let take_l_u32 = checked_row_count_u32(take_l, "index nested loop join tile")?;
            let sub_left = batch.slice(offset, take_l);
            offset += take_l;
            let left_sizer = BatchRowSizer::from_exec_batch(&sub_left);
            let mut cand_bytes = 0usize;

            probe_cols.clear();
            for pe in &self.probe_exprs {
                match pe.eval(&sub_left.batch, ctx.params) {
                    Ok(col) => probe_cols.push(col),
                    // Every join evaluates the expressions over the left row for each of them.
                    Err(e) if pe.reads_columns(sub_left.batch.num_columns()) => return Err(e),
                    Err(_) => break,
                }
            }

            let mut state = InljTileState::new(self.kind, take_l)?;
            cand_l.clear();
            right_compact_rows.clear();

            for l_idx_u32 in 0..take_l_u32 {
                let l_idx = l_idx_u32 as usize;
                probe_vals.clear();
                let mut satisfiable = true;
                for (&col_type, pcol) in self.key_col_types.iter().zip(probe_cols.iter()) {
                    let raw = pcol.value_at(l_idx)?;
                    match coerce_index_eq_value(raw, col_type) {
                        Ok(Some(v)) => probe_vals.push(v),
                        Ok(None) => {
                            satisfiable = false;
                            break;
                        }
                        Err(_) => break,
                    }
                }
                if !satisfiable {
                    continue;
                }
                let Some((lower, upper)) = encode_scan_bounds(&probe_vals, None, None) else {
                    continue;
                };
                let complete = probe_vals.len() == self.probe_exprs.len();
                seen_rids.clear();
                let mut stopped = false;

                txn.index_scan_range(self.right_index_id, &lower, upper.as_deref(), |rid| {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    if !seen_rids.insert(rid) {
                        return Ok(true);
                    }
                    let Some(row) = txn.get_projected(
                        self.right_table_id,
                        rid,
                        Some(self.right_projection.as_slice()),
                    )?
                    else {
                        return Ok(true);
                    };
                    if fast_short_circuit && complete {
                        ctx.stats.add_rows_scanned(1);
                        state.mark_direct_match(l_idx);
                        return Ok(false);
                    }
                    let mut compact = Vec::with_capacity(
                        usize::from(self.right_include_row_id) + row.values.len(),
                    );
                    if self.right_include_row_id {
                        compact.push(Value::UInt64(row.row_id.0));
                    }
                    compact.extend(row.values);
                    cand_bytes = cand_bytes
                        .saturating_add(left_sizer.row_bytes(l_idx))
                        .saturating_add(compact_row_bytes(&compact));
                    cand_l.push(l_idx_u32);
                    right_compact_rows.push(compact);

                    // Flush at the row or byte budget (`F-014`).
                    if right_compact_rows.len() >= part || cand_bytes >= byte_budget {
                        cand_bytes = 0;
                        part = larger(part);
                        if !self.flush_chunk(
                            &sub_left,
                            &mut cand_l,
                            &mut right_compact_rows,
                            &mut state,
                            ctx,
                            emit,
                        )? {
                            stopped = true;
                            return Ok(false);
                        }
                        if state.is_left_row_decided(l_idx) {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })?;

                if stopped {
                    return Ok(false);
                }
            }

            if !self.finish_tile(
                &sub_left,
                take_l_u32,
                &mut cand_l,
                &mut right_compact_rows,
                state,
                chunk_size,
                ctx,
                emit,
            )? {
                return Ok(false);
            }
            part = larger(part);
        }
        Ok(true)
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

/// Estimated output bytes of one compact index-probe row (fixed slot plus string payload).
fn compact_row_bytes(values: &[Value]) -> usize {
    values.iter().fold(0usize, |total, value| {
        let heap = match value {
            Value::VarChar(s) => s.len(),
            Value::VarBytes(b) => b.len(),
            _ => 0,
        };
        total.saturating_add(16).saturating_add(heap)
    })
}

#[cfg(test)]
#[path = "inlj_tests.rs"]
mod tests;
