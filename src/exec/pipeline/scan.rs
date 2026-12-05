//! Vectorized pipeline sources: `PaxMorselSource`, `IndexScanSource`, `ViewScanSource`,
//! `ValuesSource`, `EmptySource`, and streaming `ConcatSource`.

use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::exec::pipeline::{BoxedSource, ExecContext, LocalStateBox, PipelineSource};
use crate::exec::vec_expr::VecExpr;
use crate::exec::{ArrowPaxBatch, ColumnPredicate, OwnedPaxCursor};
use crate::index::key::encode_scan_bounds;
use crate::sql::executor::prepared_view;
use crate::sql::expr::{BoundExpr, eval_expr, try_to_column_predicate};
use crate::sql::planner::RowIdBounds;
use crate::sql::types::{coerce_value, numeric_comparison_pivot, value_data_type};
use crate::sql::views::materialize_view_rows;
use crate::types::{DataType, IndexId, RowId, TableId, Value};

// =========================================================================
// Shared Bound / Limit / Index-Key Coercion Helpers
// =========================================================================

pub(crate) fn row_id_comparison_pivot(value: &Value) -> Option<(u64, Ordering)> {
    let signed = match value {
        Value::UInt64(id) => return Some((*id, Ordering::Equal)),
        Value::Int32(id) => i64::from(*id),
        Value::Int64(id) => *id,
        other => {
            let (Value::UInt64(id), order) = numeric_comparison_pivot(other, DataType::UInt64)?
            else {
                unreachable!("UInt64 comparison pivot has UInt64 type");
            };
            return Some((id, order));
        }
    };
    Some(match u64::try_from(signed) {
        Ok(id) => (id, Ordering::Equal),
        Err(_) => (0, Ordering::Greater),
    })
}

pub(crate) fn eval_row_id_range(
    bounds: &RowIdBounds,
    params: &[Value],
) -> Result<Option<Range<RowId>>> {
    let mut start = 0u64;
    let mut end = u64::MAX;

    if let Some((ref expr, inclusive)) = bounds.lower {
        let v = eval_expr(expr, &[], params)?;
        if matches!(v, Value::Null) {
            return Ok(None);
        }
        if let Some((pivot, order)) = row_id_comparison_pivot(&v) {
            let after_pivot = order == Ordering::Less || (order == Ordering::Equal && !inclusive);
            let Some(lo) = pivot.checked_add(u64::from(after_pivot)) else {
                return Ok(None);
            };
            start = start.max(lo);
        }
    }

    if let Some((ref expr, inclusive)) = bounds.upper {
        let v = eval_expr(expr, &[], params)?;
        if matches!(v, Value::Null) {
            return Ok(None);
        }
        if let Some((pivot, order)) = row_id_comparison_pivot(&v) {
            let include_pivot = order == Ordering::Less || (order == Ordering::Equal && inclusive);
            end = end.min(pivot.saturating_add(u64::from(include_pivot)));
        }
    }

    if start >= end {
        Ok(None)
    } else {
        Ok(Some(RowId(start)..RowId(end)))
    }
}

pub(crate) fn eval_usize_limit(expr: &BoundExpr, params: &[Value], label: &str) -> Result<usize> {
    let v = eval_expr(expr, &[], params)?;
    let n = match coerce_value(v, DataType::Int64)? {
        Value::Int64(n) if n >= 0 => n as usize,
        Value::Int64(n) => {
            return Err(Error::SqlExec(format!(
                "{label} must be non-negative, got {n}"
            )));
        }
        Value::Null => return Err(Error::SqlExec(format!("{label} cannot be NULL"))),
        _ => unreachable!(),
    };
    Ok(n)
}

/// Coerce a runtime value to an index column's exact `DataType` for equality probing.
/// Returns `Ok(None)` if `val` is `NULL` or mathematically impossible to equal any value of `col_type`.
pub(crate) fn coerce_index_eq_value(val: Value, col_type: DataType) -> Result<Option<Value>> {
    if matches!(val, Value::Null) {
        return Ok(None);
    }
    if matches!(
        col_type,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    ) {
        let Some((pivot, order)) = numeric_comparison_pivot(&val, col_type) else {
            return Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                col_type.name(),
                val.type_name()
            )));
        };
        return Ok((order == Ordering::Equal).then_some(pivot));
    }
    if col_type == DataType::Timestamp {
        return match val {
            v @ Value::Timestamp(_) => Ok(Some(v)),
            v @ Value::VarChar(_) => Ok(Some(coerce_value(v, DataType::Timestamp)?)),
            other => Err(Error::SqlExec(format!(
                "cannot compare TIMESTAMP and {}",
                other.type_name()
            ))),
        };
    }
    if value_data_type(&val) == Some(col_type) {
        Ok(Some(val))
    } else {
        Err(Error::SqlExec(format!(
            "cannot compare {} and {}",
            col_type.name(),
            val.type_name()
        )))
    }
}

/// Coerce a runtime bound value to an index column's `DataType` for range scanning,
/// preserving exact SQL inequality semantics across numeric types.
pub(crate) fn coerce_index_range_bound(
    val: Value,
    inclusive: bool,
    is_lower: bool,
    col_type: DataType,
) -> Result<Option<(Value, bool)>> {
    if matches!(val, Value::Null) {
        return Ok(None);
    }
    if matches!(
        col_type,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    ) {
        let Some((pivot, order)) = numeric_comparison_pivot(&val, col_type) else {
            return Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                col_type.name(),
                val.type_name()
            )));
        };
        let eff_inclusive = if is_lower {
            match order {
                Ordering::Less => false,
                Ordering::Greater => true,
                Ordering::Equal => inclusive,
            }
        } else {
            match order {
                Ordering::Less => true,
                Ordering::Greater => false,
                Ordering::Equal => inclusive,
            }
        };
        return Ok(Some((pivot, eff_inclusive)));
    }
    if col_type == DataType::Timestamp {
        let coerced = match val {
            v @ Value::Timestamp(_) => v,
            v @ Value::VarChar(_) => coerce_value(v, DataType::Timestamp)?,
            other => {
                return Err(Error::SqlExec(format!(
                    "cannot compare TIMESTAMP and {}",
                    other.type_name()
                )));
            }
        };
        return Ok(Some((coerced, inclusive)));
    }
    if value_data_type(&val) == Some(col_type) {
        Ok(Some((val, inclusive)))
    } else {
        Err(Error::SqlExec(format!(
            "cannot compare {} and {}",
            col_type.name(),
            val.type_name()
        )))
    }
}

// =========================================================================
// PaxMorselSource
// =========================================================================

/// Parallel morsel-driven PAX table scan using Phase 1's `split_table_morsels` and
/// `OwnedPaxCursor` (short `smo_lock.read()`, `FetchHint::BulkScan`, coalesced batches).
pub struct PaxMorselSource {
    table_id: TableId,
    projection: Vec<usize>,
    include_row_id: bool,
    include_weight: bool,
    pushed_pred: Option<ColumnPredicate>,
    residual_filters: Vec<VecExpr>,
    morsels: Vec<Range<RowId>>,
    next_morsel: AtomicUsize,
    limit_hint: Option<usize>,
    emitted_rows: AtomicUsize,
    leaf_only: bool,
}

pub struct PaxMorselLocal {
    cursor: Option<OwnedPaxCursor>,
}

impl PaxMorselSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_id: TableId,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        batch_col_types: &[DataType],
        row_id_bounds: &RowIdBounds,
        filters: &[BoundExpr],
        limit_hint_expr: Option<&BoundExpr>,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let limit_hint = limit_hint_expr
            .map(|e| eval_usize_limit(e, ctx.params, "LIMIT"))
            .transpose()?;
        let range = if limit_hint == Some(0) {
            None
        } else {
            eval_row_id_range(row_id_bounds, ctx.params)?
        };

        let mut pushed_pred: Option<ColumnPredicate> = None;
        let mut residual_filters = Vec::new();
        for f in filters {
            if let Some(cp) = try_to_column_predicate(f, batch_col_types, ctx.params) {
                pushed_pred = Some(match pushed_pred {
                    Some(prev) => ColumnPredicate::And(Box::new(prev), Box::new(cp)),
                    None => cp,
                });
            } else {
                residual_filters.push(VecExpr::from_bound(f));
            }
        }

        let target_batch = ctx.target_batch_size();
        let leaf_only = limit_hint.is_some_and(|l| l < target_batch);

        let morsels = match range {
            None => Vec::new(),
            Some(r) => {
                if leaf_only || limit_hint.is_some() || ctx.worker_threads() <= 1 {
                    vec![r]
                } else {
                    let db = ctx.db()?;
                    let target_morsels = ctx.worker_threads().saturating_mul(4).max(1);
                    db.split_table_morsels(table_id, r, target_morsels)?.morsels
                }
            }
        };

        Ok(Self {
            table_id,
            projection,
            include_row_id,
            include_weight,
            pushed_pred,
            residual_filters,
            morsels,
            next_morsel: AtomicUsize::new(0),
            limit_hint,
            emitted_rows: AtomicUsize::new(0),
            leaf_only,
        })
    }
}

impl PipelineSource for PaxMorselSource {
    type LocalState = PaxMorselLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(PaxMorselLocal { cursor: None })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        let txn = ctx.txn()?;
        loop {
            if ctx.is_cancelled() {
                return Ok(None);
            }
            if let Some(lim) = self.limit_hint
                && self.emitted_rows.load(AtomicOrdering::Relaxed) >= lim
            {
                return Ok(None);
            }

            if local.cursor.is_none() {
                let idx = self.next_morsel.fetch_add(1, AtomicOrdering::Relaxed);
                let Some(range) = self.morsels.get(idx).cloned() else {
                    return Ok(None);
                };
                let cur = txn.open_owned_pax_cursor(
                    self.table_id,
                    range,
                    Some(self.projection.as_slice()),
                    self.include_row_id,
                    self.include_weight,
                )?;
                local.cursor = Some(cur);
            }

            let cur = local.cursor.as_mut().unwrap();
            let Some(rb) = txn.next_owned_pax_batch(cur, self.leaf_only)? else {
                local.cursor = None;
                continue;
            };
            ctx.stats.add_rows_scanned(rb.num_rows() as u64);

            let filtered_rb = match &self.pushed_pred {
                Some(pred) => ArrowPaxBatch::new(rb).filter_with_predicate(pred)?,
                None => rb,
            };
            if filtered_rb.num_rows() == 0 {
                continue;
            }

            let mut exec_batch = ExecBatch::new(filtered_rb);
            for rf in &self.residual_filters {
                let mask = rf.eval_bool_mask(&exec_batch.batch, ctx.params)?;
                exec_batch = exec_batch.filter(&mask)?;
                if exec_batch.is_empty() {
                    break;
                }
            }
            if exec_batch.is_empty() {
                continue;
            }

            if let Some(lim) = self.limit_hint {
                let n = exec_batch.num_rows();
                let prev = self.emitted_rows.fetch_add(n, AtomicOrdering::Relaxed);
                if prev >= lim {
                    return Ok(None);
                }
                if prev + n > lim {
                    exec_batch = exec_batch.slice(0, lim - prev);
                }
            }
            return Ok(Some(exec_batch));
        }
    }

    fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
        if self.limit_hint.is_some() {
            1
        } else {
            self.morsels.len().max(1)
        }
    }
}

// =========================================================================
// IndexScanSource
// =========================================================================

/// Secondary B+ tree index scan followed by projected PAX point lookups and vectorized
/// MVCC recheck filtering, emitting coalesced `ExecBatch`es.
pub struct IndexScanSource {
    table_id: TableId,
    index_id: IndexId,
    output_schema: SchemaRef,
    bounds: Option<(Vec<u8>, Option<Vec<u8>>)>,
    projection: Vec<usize>,
    include_row_id: bool,
    include_weight: bool,
    filters: Vec<VecExpr>,
    limit_hint: Option<usize>,
}

pub struct IndexScanLocal {
    initialized: bool,
    pending: VecDeque<ExecBatch>,
}

impl IndexScanSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_id: TableId,
        index_id: IndexId,
        output_schema: SchemaRef,
        key_col_types: &[DataType],
        eq_prefix: &[BoundExpr],
        range_lower: Option<&(BoundExpr, bool)>,
        range_upper: Option<&(BoundExpr, bool)>,
        projection: Vec<usize>,
        include_row_id: bool,
        include_weight: bool,
        filters: &[BoundExpr],
        limit_hint_expr: Option<&BoundExpr>,
        params: &[Value],
    ) -> Result<Self> {
        let limit_hint = limit_hint_expr
            .map(|e| eval_usize_limit(e, params, "LIMIT"))
            .transpose()?;

        let bounds = if limit_hint == Some(0) {
            None
        } else {
            let mut eq_vals = Vec::with_capacity(eq_prefix.len());
            let mut satisfiable = true;
            for (expr, &col_type) in eq_prefix.iter().zip(key_col_types.iter()) {
                let raw = eval_expr(expr, &[], params)?;
                match coerce_index_eq_value(raw, col_type)? {
                    Some(v) => eq_vals.push(v),
                    None => {
                        satisfiable = false;
                        break;
                    }
                }
            }
            if !satisfiable {
                None
            } else {
                let range_col_type = key_col_types.get(eq_prefix.len()).copied();
                let lo_bound = match (range_lower, range_col_type) {
                    (Some((expr, incl)), Some(col_type)) => {
                        let raw = eval_expr(expr, &[], params)?;
                        match coerce_index_range_bound(raw, *incl, true, col_type)? {
                            Some(b) => Some(b),
                            None => {
                                satisfiable = false;
                                None
                            }
                        }
                    }
                    _ => None,
                };
                let hi_bound = if satisfiable {
                    match (range_upper, range_col_type) {
                        (Some((expr, incl)), Some(col_type)) => {
                            let raw = eval_expr(expr, &[], params)?;
                            match coerce_index_range_bound(raw, *incl, false, col_type)? {
                                Some(b) => Some(b),
                                None => {
                                    satisfiable = false;
                                    None
                                }
                            }
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                if satisfiable {
                    encode_scan_bounds(
                        &eq_vals,
                        lo_bound.as_ref().map(|(v, i)| (v, *i)),
                        hi_bound.as_ref().map(|(v, i)| (v, *i)),
                    )
                } else {
                    None
                }
            }
        };

        let vec_filters = filters.iter().map(VecExpr::from_bound).collect();
        Ok(Self {
            table_id,
            index_id,
            output_schema,
            bounds,
            projection,
            include_row_id,
            include_weight,
            filters: vec_filters,
            limit_hint,
        })
    }

    fn flush_chunk(
        &self,
        chunk_rows: &mut Vec<Vec<Value>>,
        pending: &mut VecDeque<ExecBatch>,
        emitted: &mut usize,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if chunk_rows.is_empty() {
            return Ok(true);
        }
        ctx.stats.add_rows_scanned(chunk_rows.len() as u64);
        let rb = rows_to_record_batch(&self.output_schema, chunk_rows)?;
        chunk_rows.clear();

        let mut eb = ExecBatch::new(rb);
        for f in &self.filters {
            let mask = f.eval_bool_mask(&eb.batch, ctx.params)?;
            eb = eb.filter(&mask)?;
            if eb.is_empty() {
                return Ok(true);
            }
        }
        if let Some(lim) = self.limit_hint {
            let rem = lim.saturating_sub(*emitted);
            if rem == 0 {
                return Ok(false);
            }
            if eb.num_rows() > rem {
                eb = eb.slice(0, rem);
            }
            *emitted += eb.num_rows();
            pending.push_back(eb);
            Ok(*emitted < lim)
        } else {
            *emitted += eb.num_rows();
            pending.push_back(eb);
            Ok(true)
        }
    }
}

impl PipelineSource for IndexScanSource {
    type LocalState = IndexScanLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(IndexScanLocal {
            initialized: false,
            pending: VecDeque::new(),
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            local.pending.clear();
            return Ok(None);
        }
        if !local.initialized {
            local.initialized = true;
            let Some((ref lower, ref upper)) = self.bounds else {
                return Ok(None);
            };
            let txn = ctx.txn()?;
            let batch_cap = match self.limit_hint {
                Some(lim) if lim < ctx.target_batch_size() => lim.max(1),
                _ => ctx.target_batch_size(),
            };
            let mut seen_rids: HashSet<RowId> = HashSet::new();
            let mut chunk_rows: Vec<Vec<Value>> = Vec::with_capacity(batch_cap.min(4096));
            let mut emitted = 0usize;

            txn.index_scan_range(self.index_id, lower, upper.as_deref(), |rid| {
                if ctx.is_cancelled() {
                    return Ok(false);
                }
                if !seen_rids.insert(rid) {
                    return Ok(true);
                }
                let Some(row) =
                    txn.get_projected(self.table_id, rid, Some(self.projection.as_slice()))?
                else {
                    return Ok(true);
                };
                let mut compact = Vec::with_capacity(
                    usize::from(self.include_row_id)
                        + usize::from(self.include_weight)
                        + row.values.len(),
                );
                if self.include_row_id {
                    compact.push(Value::UInt64(row.row_id.0));
                }
                if self.include_weight {
                    compact.push(Value::Int64(row.weight));
                }
                compact.extend(row.values);
                chunk_rows.push(compact);

                if chunk_rows.len() >= batch_cap {
                    return self.flush_chunk(
                        &mut chunk_rows,
                        &mut local.pending,
                        &mut emitted,
                        ctx,
                    );
                }
                Ok(true)
            })?;

            if ctx.is_cancelled() {
                local.pending.clear();
                return Ok(None);
            }
            if !chunk_rows.is_empty() {
                self.flush_chunk(&mut chunk_rows, &mut local.pending, &mut emitted, ctx)?;
            }
        }
        if ctx.is_cancelled() {
            local.pending.clear();
            return Ok(None);
        }
        Ok(local.pending.pop_front())
    }
}

// =========================================================================
// ViewScanSource
// =========================================================================

/// Scans a registered DBSP materialized view snapshot in coalesced `ExecBatch` chunks.
pub struct ViewScanSource {
    view_name: String,
    registration_id: u64,
    width: usize,
    output_schema: SchemaRef,
    filter: Option<VecExpr>,
}

pub struct ViewScanLocal {
    initialized: bool,
    pending: VecDeque<ExecBatch>,
}

impl ViewScanSource {
    pub fn new(
        view_name: String,
        registration_id: u64,
        width: usize,
        output_schema: SchemaRef,
        filter: Option<VecExpr>,
    ) -> Self {
        Self {
            view_name,
            registration_id,
            width,
            output_schema,
            filter,
        }
    }
}

impl PipelineSource for ViewScanSource {
    type LocalState = ViewScanLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(ViewScanLocal {
            initialized: false,
            pending: VecDeque::new(),
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            local.pending.clear();
            return Ok(None);
        }
        if !local.initialized {
            local.initialized = true;
            let db = ctx.db()?;
            let view = prepared_view(db, &self.view_name, self.registration_id)?;
            let rows = materialize_view_rows(&view);
            if rows.iter().any(|row| row.len() != self.width) {
                return Err(Error::SqlExec(format!(
                    "materialized view '{}' returned a different row width than the bound schema",
                    self.view_name
                )));
            }
            ctx.stats.add_rows_scanned(rows.len() as u64);
            let chunk_size = ctx.target_batch_size();
            for chunk in rows.chunks(chunk_size) {
                if ctx.is_cancelled() {
                    local.pending.clear();
                    return Ok(None);
                }
                let rb = rows_to_record_batch(&self.output_schema, chunk)?;
                let mut eb = ExecBatch::new(rb);
                if let Some(ref pred) = self.filter {
                    let mask = pred.eval_bool_mask(&eb.batch, ctx.params)?;
                    eb = eb.filter(&mask)?;
                }
                if !eb.is_empty() {
                    local.pending.push_back(eb.compact_sparse_views()?);
                }
            }
        }
        Ok(local.pending.pop_front())
    }
}

// =========================================================================
// ValuesSource, EmptySource & ConcatSource
// =========================================================================

/// Constant / expression `VALUES (...)` source emitting coalesced `ExecBatch`es.
pub struct ValuesSource {
    rows: Vec<Vec<BoundExpr>>,
    output_schema: SchemaRef,
}

pub struct ValuesLocal {
    offset: usize,
}

impl ValuesSource {
    pub fn new(rows: Vec<Vec<BoundExpr>>, output_schema: SchemaRef) -> Self {
        Self {
            rows,
            output_schema,
        }
    }
}

impl PipelineSource for ValuesSource {
    type LocalState = ValuesLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(ValuesLocal { offset: 0 })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() || local.offset >= self.rows.len() {
            return Ok(None);
        }
        let end = (local.offset + ctx.target_batch_size()).min(self.rows.len());
        let slice = &self.rows[local.offset..end];
        local.offset = end;

        let mut evaled = Vec::with_capacity(slice.len());
        for expr_row in slice {
            let mut r = Vec::with_capacity(expr_row.len());
            for e in expr_row {
                r.push(eval_expr(e, &[], ctx.params)?);
            }
            evaled.push(r);
        }
        let rb = rows_to_record_batch(&self.output_schema, &evaled)?;
        Ok(Some(ExecBatch::new(rb)))
    }
}

/// Zero-row source (`WHERE FALSE`, empty relations).
pub struct EmptySource;

impl PipelineSource for EmptySource {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        Ok(None)
    }
}

/// Streaming concatenation of multiple sources (`UNION ALL`) without intermediate materialization.
pub struct ConcatSource {
    sources: Vec<BoxedSource>,
}

pub struct ConcatLocal {
    cur_idx: usize,
    cur_local: Option<LocalStateBox>,
}

impl ConcatSource {
    pub fn new(sources: Vec<BoxedSource>) -> Self {
        Self { sources }
    }
}

impl PipelineSource for ConcatSource {
    type LocalState = ConcatLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(ConcatLocal {
            cur_idx: 0,
            cur_local: None,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        loop {
            if ctx.is_cancelled() || local.cur_idx >= self.sources.len() {
                return Ok(None);
            }
            if local.cur_local.is_none() {
                local.cur_local = Some(self.sources[local.cur_idx].0.init_local_dyn(ctx)?);
            }
            let src = &self.sources[local.cur_idx];
            let Some(state) = local.cur_local.as_mut() else {
                return Err(Error::SqlExec("concat source local state missing".into()));
            };
            match src.0.next_batch_dyn(state, ctx)? {
                Some(batch) if !batch.is_empty() => return Ok(Some(batch)),
                Some(_) => continue,
                None => {
                    local.cur_local = None;
                    local.cur_idx += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::db::{Database, DbConfig};
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink};
    use crate::exec::pipeline::{BoxedSink, Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BinaryOp;
    use crate::types::ColumnDef;

    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fdb_scan_src_{}_{}_{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn pax_morsel_source_parallel_and_single_thread_and_limit_hint() {
        let dir = test_dir("pax_morsel");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            exec: ExecutionConfig {
                cursor_chunk_leaves: 2,
                target_batch_size: 128,
                worker_threads: 4,
                ..ExecutionConfig::default()
            },
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table(
                "items",
                vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("pad", DataType::VarChar, false),
                ],
            )
            .unwrap();

        let mut w = db.begin_txn();
        let pad = Value::VarChar("p".repeat(400));
        for i in 0..600i64 {
            w.insert(tid, vec![Value::Int64(i), pad.clone()]).unwrap();
        }
        w.commit().unwrap();

        // Filter: id >= 100 AND id % 2 = 0 (first pushes to ColumnPredicate, second is residual VecExpr)
        let filters = vec![
            BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 0,
                    name: "id".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Ge,
                right: Box::new(BoundExpr::Literal(Value::Int64(100))),
            },
            BoundExpr::Binary {
                left: Box::new(BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef {
                        index: 0,
                        name: "id".into(),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::Mod,
                    right: Box::new(BoundExpr::Literal(Value::Int64(2))),
                }),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            },
        ];

        let txn = db.begin_owned_txn();
        let mut results_by_workers = Vec::new();
        for workers in [1, 4] {
            let ecfg = ExecutionConfig {
                worker_threads: workers,
                target_batch_size: 128,
                cursor_chunk_leaves: 2,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);

            let src = PaxMorselSource::new(
                tid,
                vec![0],
                false,
                false,
                &[DataType::Int64],
                &RowIdBounds::default(),
                &filters,
                None,
                &ctx,
            )
            .unwrap();
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "pax_scan",
                BoxedSource::new(src),
                vec![],
                BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipeline(&p, &ctx).unwrap();

            let mut vals = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut vals).unwrap();
            }
            let mut ids: Vec<i64> = vals
                .into_iter()
                .map(|r| match r[0] {
                    Value::Int64(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            ids.sort_unstable();
            results_by_workers.push(ids);
            assert_eq!(stats.snapshot().rows_scanned, 600);
        }

        let expected: Vec<i64> = (100..600).filter(|x| x % 2 == 0).collect();
        assert_eq!(results_by_workers[0], expected);
        assert_eq!(results_by_workers[1], expected);

        // Verify small limit_hint stops early without scanning all 600 rows
        let ecfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 128,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);
        let lim_expr = BoundExpr::Literal(Value::Int64(5));
        let src = PaxMorselSource::new(
            tid,
            vec![0],
            false,
            false,
            &[DataType::Int64],
            &RowIdBounds::default(),
            &[],
            Some(&lim_expr),
            &ctx,
        )
        .unwrap();
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "pax_limit",
            BoxedSource::new(src),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipeline(&p, &ctx).unwrap();
        let total: usize = out_buf.take_batches().iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total, 5);
        assert!(stats.snapshot().rows_scanned < 200);

        txn.finish_readonly().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn values_empty_and_concat_sources_stream_cleanly() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let cfg = ExecutionConfig {
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let v1 = ValuesSource::new(
            vec![
                vec![BoundExpr::Literal(Value::Int64(1))],
                vec![BoundExpr::Literal(Value::Int64(2))],
                vec![BoundExpr::Literal(Value::Int64(3))],
            ],
            Arc::clone(&schema),
        );
        let v2 = ValuesSource::new(
            vec![vec![BoundExpr::Literal(Value::Int64(4))]],
            Arc::clone(&schema),
        );
        let concat = ConcatSource::new(vec![
            BoxedSource::new(v1),
            BoxedSource::new(EmptySource),
            BoxedSource::new(v2),
        ]);

        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "concat",
            BoxedSource::new(concat),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
            ]
        );
    }

    #[test]
    fn index_scan_source_prefix_range_mvcc_recheck_and_limit() {
        let dir = test_dir("idx_src");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table(
                "products",
                vec![
                    ColumnDef::new("cat", DataType::VarChar, false),
                    ColumnDef::new("price", DataType::Int64, false),
                ],
            )
            .unwrap();
        let iid = db
            .create_index("idx_cat_price", tid, vec![0, 1], false)
            .unwrap();

        let mut w = db.begin_txn();
        for p in [10, 20, 30, 40, 50] {
            w.insert(tid, vec![Value::VarChar("book".into()), Value::Int64(p)])
                .unwrap();
        }
        w.insert(tid, vec![Value::VarChar("pen".into()), Value::Int64(25)])
            .unwrap();
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);

        let schema = arrow_schema_from_types(&[
            ("cat", DataType::VarChar, false),
            ("price", DataType::Int64, false),
        ]);
        let eq_prefix = vec![BoundExpr::Literal(Value::VarChar("book".into()))];
        let lo = (BoundExpr::Literal(Value::Int64(20)), true);
        let hi = (BoundExpr::Literal(Value::Int64(50)), false);
        let lim = BoundExpr::Literal(Value::Int64(2));
        let src = IndexScanSource::new(
            tid,
            iid,
            schema,
            &[DataType::VarChar, DataType::Int64],
            &eq_prefix,
            Some(&lo),
            Some(&hi),
            vec![0, 1],
            false,
            false,
            &[],
            Some(&lim),
            &[],
        )
        .unwrap();

        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "idx_scan",
            BoxedSource::new(src),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![Value::VarChar("book".into()), Value::Int64(20)],
                vec![Value::VarChar("book".into()), Value::Int64(30)],
            ]
        );

        // Cancelled IndexScanSource returns Ok(None) immediately without scanning rows.
        let cancel_stats = AtomicExecutionStats::default();
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::new(&db, &txn, &[], &ecfg, &cancel_stats, &cancel_flag);
        let cancel_src = IndexScanSource::new(
            tid,
            iid,
            arrow_schema_from_types(&[
                ("cat", DataType::VarChar, false),
                ("price", DataType::Int64, false),
            ]),
            &[DataType::VarChar, DataType::Int64],
            &eq_prefix,
            Some(&lo),
            Some(&hi),
            vec![0, 1],
            false,
            false,
            &[],
            None,
            &[],
        )
        .unwrap();
        let mut cancel_local = cancel_src.init_local(&cancel_ctx).unwrap();
        assert!(
            cancel_src
                .next_batch(&mut cancel_local, &cancel_ctx)
                .unwrap()
                .is_none()
        );
        assert_eq!(cancel_stats.snapshot().rows_scanned, 0);

        txn.finish_readonly().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pax_morsel_source_stops_immediately_on_cancellation() {
        let dir = test_dir("pax_cancel");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut w = db.begin_txn();
        for i in 0..500i64 {
            w.insert(tid, vec![Value::Int64(i)]).unwrap();
        }
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig {
            worker_threads: 1,
            target_batch_size: 32,
            ..ExecutionConfig::default()
        };
        // 0%-match predicate: without cancel checks inside next_batch loop, this would scan all 500 rows.
        let never_match = vec![BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Lt,
            right: Box::new(BoundExpr::Literal(Value::Int64(-1))),
        }];
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(true);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);
        let src = PaxMorselSource::new(
            tid,
            vec![0],
            false,
            false,
            &[DataType::Int64],
            &RowIdBounds::default(),
            &never_match,
            None,
            &ctx,
        )
        .unwrap();
        let mut local = src.init_local(&ctx).unwrap();
        assert!(src.next_batch(&mut local, &ctx).unwrap().is_none());
        assert_eq!(stats.snapshot().rows_scanned, 0);

        txn.finish_readonly().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
