//! Vectorized pipeline sources: `PaxMorselSource`, `IndexScanSource`, `SpineScanSource`,
//! `ValuesSource`, `EmptySource`, and streaming `ConcatSource`.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use arrow_schema::SchemaRef;

use crate::db::OwnedIndexScan;
use crate::dbsp::ops::{PositiveWeightExpander, align_batch_schema};
use crate::error::{Error, Result};
#[cfg(test)]
use crate::exec::ArrowPaxBatch;
use crate::exec::ColumnPredicate;
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::exec::cursor::OwnedPaxCursor;
use crate::exec::pipeline::{BoxedSource, ExecContext, LocalStateBox, PipelineSource};
use crate::exec::spill::spine::OwnedSpineScanCursor;
use crate::exec::vec_expr::VecExpr;
use crate::index::key::encode_scan_bounds;
use crate::sql::executor::prepared_view;
use crate::sql::expr::{BoundExpr, eval_expr, fold_balanced_col_pred, try_to_column_predicate};
use crate::sql::types::{
    coerce_value, numeric_comparison_pivot, row_id_comparison_pivot, value_data_type,
};
use crate::types::{DataType, IndexId, RowId, TableId, Value};

// =========================================================================
// Shared Bound / Limit / Index-Key Coercion Helpers
// =========================================================================

/// Optional `RowId` range constraint extracted from `WHERE _row_id >= / > / <= / < ...`.
#[derive(Debug, Clone, Default)]
pub struct RowIdBounds {
    pub lower: Option<(BoundExpr, bool)>,
    pub upper: Option<(BoundExpr, bool)>,
}

pub(crate) fn eval_row_id_range(
    bounds: &RowIdBounds,
    params: &[Value],
) -> Result<Option<Range<RowId>>> {
    let start = match &bounds.lower {
        Some((expr, inclusive)) => eval_row_id_bound(expr, params)?.and_then(|(pivot, order)| {
            let after_pivot = order == Ordering::Less || (order == Ordering::Equal && !*inclusive);
            pivot.checked_add(u64::from(after_pivot))
        }),
        None => Some(0),
    };

    // Validate the upper bound even when the lower bound makes the range empty.
    let end = match &bounds.upper {
        Some((expr, inclusive)) => eval_row_id_bound(expr, params)?.map(|(pivot, order)| {
            let include_pivot = order == Ordering::Less || (order == Ordering::Equal && *inclusive);
            pivot.saturating_add(u64::from(include_pivot))
        }),
        None => Some(u64::MAX),
    };

    Ok(match (start, end) {
        (Some(start), Some(end)) if start < end => Some(RowId(start)..RowId(end)),
        _ => None,
    })
}

fn eval_row_id_bound(expr: &BoundExpr, params: &[Value]) -> Result<Option<(u64, Ordering)>> {
    let value = eval_expr(expr, &[], params)?;
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let pivot = row_id_comparison_pivot(&value).ok_or_else(|| {
        Error::SqlExec(format!("cannot compare UINT64 and {}", value.type_name()))
    })?;
    Ok(Some(pivot))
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
    pushed_pred: Option<ColumnPredicate>,
    leaf_filter: Option<crate::exec::cursor::LeafFilter>,
    output: Option<(Vec<usize>, SchemaRef)>,
    residual_filters: Vec<VecExpr>,
    morsels: Vec<Range<RowId>>,
    next_morsel: AtomicUsize,
    limit_hint: Option<usize>,
    emitted_rows: AtomicUsize,
    leaf_only: bool,
    /// `true` when `limit_hint` is small enough (at or below
    /// [`ExecContext::parallel_limit_threshold`]) that scanning in morsel order on one worker
    /// is cheaper than splitting the range. Keeps `morsels` collapsed to a single range and
    /// pins [`PaxMorselSource::max_parallelism`] to 1.
    selective_limit_hint: bool,
    /// Most workers this scan may use. See [`temp_scan_workers`].
    max_workers: usize,
}

/// Frames a worker of a temp-table scan may need in the session pool at once: a descent,
/// the leaf, an overflow page, and the statement's other operators on temp tables.
const TEMP_FRAMES_PER_WORKER: usize = 8;

/// Workers a scan of `table_id` may use.
///
/// A temporary table lives in its session's small buffer pool, which returns
/// `BufferPoolFull` instead of waiting when every frame is pinned. Each worker pins frames,
/// so the worker count is capped by the pool's size rather than by the host's cores.
fn temp_scan_workers(table_id: TableId, ctx: &ExecContext<'_>) -> usize {
    let workers = ctx.worker_threads();
    if !table_id.is_temp() {
        return workers;
    }
    // Without a session store in reach, scan serially and let the read report the error.
    let frames = ctx
        .txn()
        .ok()
        .and_then(|txn| txn.catalog().temp.map(|t| t.bp.capacity_pages()))
        .unwrap_or(0);
    workers.min(frames / TEMP_FRAMES_PER_WORKER).max(1)
}

pub struct PaxMorselLocal {
    cursor: Option<OwnedPaxCursor>,
}

impl PaxMorselSource {
    /// Absorb the projection `slots` that follows the scan, so a predicate column the output
    /// omits is never gathered. A leaf predicate has its own slot mapping, so the scan also
    /// stops reading those columns; any other predicate still reads them from the batch.
    /// Aliases, duplicate columns and arbitrary RowId placement are restored after detach.
    pub(super) fn project_output(&mut self, slots: &[usize], schema: &SchemaRef) -> bool {
        if self.leaf_filter.is_none() {
            let width = self.projection.len() + usize::from(self.include_row_id);
            if slots.iter().any(|&i| i >= width) {
                return false;
            }
            self.output = Some((slots.to_vec(), schema.clone()));
            return true;
        }
        let rid = self.include_row_id && slots.contains(&0);
        let mut projection = Vec::new();
        let mut output = Vec::with_capacity(slots.len());
        for &i in slots {
            if self.include_row_id && i == 0 {
                output.push(0);
                continue;
            }
            let Some(&col) = self.projection.get(i - usize::from(self.include_row_id)) else {
                return false;
            };
            let j = projection
                .iter()
                .position(|&x| x == col)
                .unwrap_or_else(|| {
                    projection.push(col);
                    projection.len() - 1
                });
            output.push(j + usize::from(rid));
        }
        self.projection = projection;
        self.include_row_id = rid;
        self.output = Some((output, schema.clone()));
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_id: TableId,
        projection: Vec<usize>,
        include_row_id: bool,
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

        let mut pushed_preds = Vec::new();
        let mut residual_filters = Vec::new();
        for f in filters {
            if let Some(cp) = try_to_column_predicate(f, batch_col_types, ctx.params) {
                pushed_preds.push(cp);
            } else {
                residual_filters.push(VecExpr::from_bound(f));
            }
        }
        let pushed_pred =
            (!pushed_preds.is_empty()).then(|| fold_balanced_col_pred(pushed_preds, true));

        let target_batch = ctx.target_batch_size();
        let leaf_only = limit_hint.is_some_and(|l| l < target_batch);
        // Only a *selective* hint is worth serializing the scan for. A hint above
        // `parallel_limit_threshold` is exactly the case where the authoritative
        // `LimitOffsetOp` downstream also goes parallel (`LimitOffsetOp::resolved`), so the
        // morsel list stays split and both halves exploit the same worker count. The shared
        // `emitted_rows` cap below is what keeps a split scan from over-delivering.
        let selective_limit_hint = limit_hint.is_some_and(|l| l <= ctx.parallel_limit_threshold());

        let max_workers = temp_scan_workers(table_id, ctx);
        let morsels = match range {
            None => Vec::new(),
            Some(r) => {
                if leaf_only || selective_limit_hint || max_workers <= 1 {
                    vec![r]
                } else {
                    let db = ctx.txn()?.catalog();
                    let target_morsels = max_workers.saturating_mul(4).max(1);
                    db.split_table_morsels(table_id, r, target_morsels)?.morsels
                }
            }
        };

        let leaf_filter = pushed_pred
            .as_ref()
            .filter(|_| residual_filters.is_empty() && limit_hint.is_none())
            .and_then(|p| {
                crate::exec::cursor::LeafFilter::bind(
                    p,
                    &projection,
                    include_row_id,
                    batch_col_types,
                )
            });
        Ok(Self {
            leaf_filter,
            output: None,
            table_id,
            projection,
            include_row_id,
            pushed_pred,
            residual_filters,
            morsels,
            next_morsel: AtomicUsize::new(0),
            limit_hint,
            emitted_rows: AtomicUsize::new(0),
            leaf_only,
            selective_limit_hint,
            max_workers,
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
                let mut scan_cfg = ctx.config.pax_scan_config();
                scan_cfg.target_batch_bytes = scan_cfg
                    .target_batch_bytes
                    .min(ctx.op_context().chunk_budget_bytes(4))
                    .max(1);
                let cur = txn.open_owned_pax_cursor(
                    self.table_id,
                    range,
                    Some(self.projection.as_slice()),
                    self.include_row_id,
                    scan_cfg,
                )?;
                local.cursor = Some(cur);
            }

            let cur = local.cursor.as_mut().unwrap();
            let Some(rb) = txn.next_owned_pax_batch(
                cur,
                self.leaf_only,
                self.leaf_filter.as_ref().map(|f| (f, ctx)),
            )?
            else {
                local.cursor = None;
                continue;
            };
            let scanned_rows = rb.num_rows();
            if self.leaf_filter.is_none() {
                ctx.stats.add_rows_scanned(rb.num_rows() as u64);
            }
            let pushed = self
                .pushed_pred
                .as_ref()
                .filter(|_| self.leaf_filter.is_none());
            #[cfg(test)]
            let (rb, pushed) = if crate::exec::profile::reference() {
                match pushed {
                    Some(pred) => (ArrowPaxBatch::new(rb).filter_with_predicate(pred)?, None),
                    None => (rb, None),
                }
            } else {
                (rb, pushed)
            };
            if rb.num_rows() == 0 {
                continue;
            }

            let mut exec_batch = ExecBatch::new(rb);
            let output = self.output.as_ref().map(|(cols, s)| (cols.as_slice(), s));
            if pushed.is_some() || !self.residual_filters.is_empty() {
                exec_batch = crate::exec::selection::sql_scan_filter_project(
                    &exec_batch,
                    pushed,
                    &self.residual_filters,
                    output,
                    ctx,
                )?;
            } else if let Some((cols, schema)) = output {
                let rb = if cols.is_empty() {
                    crate::exec::zero_col_record_batch(schema.clone(), exec_batch.num_rows())?
                } else {
                    arrow_array::RecordBatch::try_new(
                        schema.clone(),
                        cols.iter()
                            .map(|&i| exec_batch.batch.column(i).clone())
                            .collect(),
                    )?
                };
                exec_batch = exec_batch.into_projected(rb);
            }
            if exec_batch.is_empty() {
                continue;
            }

            // The hint is applied only here, after the pushed predicate and every residual
            // filter, so it can never discard a qualifying row that the authoritative
            // `LimitOffsetOp` still needs. `emitted_rows` is shared across workers and only
            // ever moves forward, so the total handed out is exactly
            // `min(lim, qualifying_rows)` however many workers claim morsels concurrently:
            // a claim that starts at or past `lim` yields nothing, and the one straddling
            // `lim` is truncated to the rows still owed.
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
            if exec_batch.num_rows() < scanned_rows {
                exec_batch = exec_batch.compact_sparse_views()?;
            }
            return Ok(Some(exec_batch));
        }
    }

    fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
        // Agrees with `Self::new` by construction: a selective hint collapses `morsels` to a
        // single range, and a non-selective one leaves it split for the workers to claim.
        if self.selective_limit_hint {
            1
        } else {
            self.morsels.len().clamp(1, self.max_workers)
        }
    }
}

/// Encoded `[lower, upper)` key range of an index scan, or `None` when no key can match.
#[allow(clippy::type_complexity)]
pub(crate) fn index_key_bounds(
    key_col_types: &[DataType],
    eq_prefix: &[BoundExpr],
    range_lower: Option<&(BoundExpr, bool)>,
    range_upper: Option<&(BoundExpr, bool)>,
    params: &[Value],
) -> Result<Option<(Vec<u8>, Option<Vec<u8>>)>> {
    let mut eq_vals = Vec::with_capacity(eq_prefix.len());
    for (expr, &col_type) in eq_prefix.iter().zip(key_col_types) {
        match coerce_index_eq_value(eval_expr(expr, &[], params)?, col_type)? {
            Some(v) => eq_vals.push(v),
            None => return Ok(None),
        }
    }
    let range_type = key_col_types.get(eq_prefix.len()).copied();
    let mut range = [None, None];
    for (slot, bound) in [range_lower, range_upper].into_iter().enumerate() {
        if let (Some((expr, inclusive)), Some(col_type)) = (bound, range_type) {
            let value = eval_expr(expr, &[], params)?;
            match coerce_index_range_bound(value, *inclusive, slot == 0, col_type)? {
                Some(bound) => range[slot] = Some(bound),
                None => return Ok(None),
            }
        }
    }
    let [lower, upper] = range.each_ref().map(|b| b.as_ref().map(|(v, i)| (v, *i)));
    Ok(encode_scan_bounds(&eq_vals, lower, upper))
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
    filters: Vec<VecExpr>,
    limit_hint: Option<usize>,
}

pub struct IndexScanLocal {
    state: IndexScanState,
}

enum IndexScanState {
    Start,
    Reading {
        scan: OwnedIndexScan,
        remaining: Option<usize>,
    },
    Finished,
    Failed,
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
        filters: &[BoundExpr],
        limit_hint_expr: Option<&BoundExpr>,
        params: &[Value],
    ) -> Result<Self> {
        let output_width = usize::from(include_row_id) + projection.len();
        if output_schema.fields().len() != output_width {
            return Err(Error::InvalidSchema(format!(
                "index scan output has {} fields, expected {output_width}",
                output_schema.fields().len()
            )));
        }
        let limit_hint = limit_hint_expr
            .map(|e| eval_usize_limit(e, params, "LIMIT"))
            .transpose()?;

        let bounds = if limit_hint == Some(0) {
            None
        } else {
            index_key_bounds(key_col_types, eq_prefix, range_lower, range_upper, params)?
        };

        let vec_filters = filters.iter().map(VecExpr::from_bound).collect();
        Ok(Self {
            table_id,
            index_id,
            output_schema,
            bounds,
            projection,
            include_row_id,
            filters: vec_filters,
            limit_hint,
        })
    }

    fn pull_batch(
        &self,
        local: &mut IndexScanLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        let Some((lower, upper)) = &self.bounds else {
            return Ok(None);
        };
        let txn = ctx.txn()?;
        if matches!(local.state, IndexScanState::Start) {
            local.state = IndexScanState::Reading {
                scan: txn.open_owned_index_scan(
                    self.table_id,
                    self.index_id,
                    lower,
                    &self.projection,
                )?,
                remaining: self.limit_hint,
            };
        }
        let IndexScanState::Reading { scan, remaining } = &mut local.state else {
            return Ok(None);
        };
        let batch_cap = ctx
            .target_batch_size()
            .min(self.limit_hint.unwrap_or(usize::MAX));
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let mut rows = Vec::with_capacity(batch_cap.min(4096));
        let mut acc_bytes = 0usize;

        loop {
            while rows.len() < batch_cap
                && (rows.is_empty() || acc_bytes < byte_budget)
                && !ctx.is_cancelled()
            {
                let pull_cap = if rows.is_empty() {
                    batch_cap.min(64)
                } else {
                    (batch_cap - rows.len()).min(64)
                };
                let Some(chunk) =
                    txn.next_owned_index_rows(scan, upper.as_deref(), pull_cap, || {
                        ctx.is_cancelled()
                    })?
                else {
                    break;
                };
                for row in chunk {
                    acc_bytes = acc_bytes.saturating_add(estimate_values_row_bytes(
                        &row.values,
                        self.include_row_id,
                    ));
                    if !self.include_row_id {
                        rows.push(row.values);
                        continue;
                    }
                    let mut values = Vec::with_capacity(self.output_schema.fields().len());
                    values.push(Value::UInt64(row.row_id.0));
                    values.extend(row.values);
                    rows.push(values);
                }
            }
            if ctx.is_cancelled() || rows.is_empty() {
                return Ok(None);
            }

            // Count snapshot-visible keys before residual filters and the output limit.
            ctx.stats.add_rows_scanned(rows.len() as u64);
            let mut batch = ExecBatch::new(rows_to_record_batch(&self.output_schema, &rows)?);
            rows.clear();
            acc_bytes = 0;
            if !self.filters.is_empty() {
                batch =
                    crate::exec::selection::sql_filter_project(&batch, &self.filters, None, ctx)?;
            }
            if batch.is_empty() {
                continue;
            }
            if let Some(left) = remaining {
                if batch.num_rows() > *left {
                    batch = batch.slice(0, *left);
                }
                *left -= batch.num_rows();
            }
            let batch = batch.compact_sparse_views()?;
            if ctx.is_cancelled() {
                return Ok(None);
            }
            if *remaining == Some(0) {
                local.state = IndexScanState::Finished;
            }
            return Ok(Some(batch));
        }
    }
}

impl PipelineSource for IndexScanSource {
    type LocalState = IndexScanLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(IndexScanLocal {
            state: IndexScanState::Start,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if matches!(local.state, IndexScanState::Failed) {
            return Err(Error::ScanCursorFailed);
        }
        if ctx.is_cancelled() || matches!(local.state, IndexScanState::Finished) {
            local.state = IndexScanState::Finished;
            return Ok(None);
        }
        let result = self.pull_batch(local, ctx);
        match result {
            Ok(None) => local.state = IndexScanState::Finished,
            Err(_) => local.state = IndexScanState::Failed,
            Ok(Some(_)) => {}
        }
        result
    }
}

// =========================================================================
// SpineScanSource (Lock-Free Streaming Materialized View Scan)
// =========================================================================

/// Lazily streams a registered DBSP materialized view's immutable [`SpineSnapshot`] in bounded
/// `ExecBatch` chunks without holding any view lock during execution.
pub struct SpineScanSource {
    view_name: String,
    registration_id: u64,
    width: usize,
    output_schema: SchemaRef,
    filter: Option<VecExpr>,
}

pub struct SpineScanLocal {
    initialized: bool,
    cursor: Option<OwnedSpineScanCursor>,
    expander: Option<PositiveWeightExpander>,
}

impl SpineScanSource {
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

impl PipelineSource for SpineScanSource {
    type LocalState = SpineScanLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(SpineScanLocal {
            initialized: false,
            cursor: None,
            expander: None,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            local.expander = None;
            local.cursor = None;
            return Ok(None);
        }
        if !local.initialized {
            local.initialized = true;
            let db = ctx.db()?;
            let view = prepared_view(db, &self.view_name, self.registration_id)?;
            // The statement holds the use of the view.
            let snap = view.snapshot_uncounted()?;
            if snap.schema().fields().len() != self.width {
                return Err(Error::SqlExec(format!(
                    "materialized view '{}' returned a different row width than the bound schema",
                    self.view_name
                )));
            }
            let res = ctx.reserve_memory("spine_scan_cursor");
            local.cursor = Some(snap.owned_scan_cursor(res)?);
        }

        let chunk_size = ctx.target_batch_size().max(1);
        let max_chunk_bytes = ctx.op_context().chunk_budget_bytes(4);
        loop {
            if ctx.is_cancelled() {
                local.expander = None;
                local.cursor = None;
                return Ok(None);
            }
            if let Some(exp) = local.expander.as_mut() {
                if let Some(chunk) = exp.next_chunk()? {
                    ctx.stats.add_rows_scanned(chunk.num_rows() as u64);
                    let aligned_rb = align_batch_schema(chunk.batch, &self.output_schema)?;
                    let mut eb = ExecBatch::from_parts(aligned_rb, None, chunk.ownership);
                    if let Some(ref pred) = self.filter {
                        let mask = pred.eval_bool_mask(&eb.batch, ctx.params)?;
                        eb = eb.into_filtered(&mask)?;
                    }
                    if !eb.is_empty() {
                        return Ok(Some(eb.compact_sparse_views()?));
                    }
                    continue;
                }
                local.expander = None;
            }
            let Some(cur) = local.cursor.as_mut() else {
                return Ok(None);
            };
            match cur.next_payload_batch(ctx.cancelled)? {
                Some(eb) => {
                    if !eb.is_empty() {
                        local.expander = Some(PositiveWeightExpander::new(
                            eb,
                            chunk_size,
                            max_chunk_bytes,
                            ctx.reserve_memory("spine_scan_expander"),
                        ));
                    }
                }
                None => {
                    local.cursor = None;
                    return Ok(None);
                }
            }
        }
    }
}

// =========================================================================
// ValuesSource, EmptySource & ConcatSource
// =========================================================================

/// Constant / parameter `VALUES (...)` source over pre-built columnar batches.
///
/// R11 keeps scalar `eval_expr` out of the streaming path. Every cell is folded exactly
/// **once**, at source construction — a constant/bound evaluation, which is the case R11
/// explicitly exempts — and the folded `Value`s go straight into Arrow column arrays via
/// [`rows_to_record_batch`]. Streaming then only hands out the pre-built chunks, so a large
/// `INSERT INTO t SELECT ... FROM (VALUES ...)` no longer drives the scalar interpreter once
/// per cell on the pipeline's hot path. `VALUES` cells are row-independent by construction
/// (`eval_expr` is handed an empty row, so a column reference cannot even be expressed), which
/// is what makes hoisting the evaluation sound.
///
/// Folding eagerly also moves a cell error (a bad parameter type, an overflowing fold) from
/// "whichever batch happened to contain that cell" to source construction, matching how
/// [`PaxMorselSource::new`] already evaluates its `limit_hint` and row-id bounds up front.
pub struct ValuesSource {
    batches: Vec<ExecBatch>,
}

/// Per-worker cursor over [`ValuesSource::batches`].
///
/// Deliberately per-worker rather than shared: `ValuesSource` keeps the default
/// `max_parallelism` of 1 (a `VALUES` list is never large enough for fan-out to pay for
/// itself), and `ConcatSource::max_parallelism` relies on that to pin a concatenation that
/// contains one.
pub struct ValuesLocal {
    offset: usize,
}

impl ValuesSource {
    /// Folds every cell and builds the output chunks, bounded by both `ctx.target_batch_size()`
    /// and `ctx.op_context().chunk_budget_bytes(4)`.
    pub fn build(
        rows: &[Vec<BoundExpr>],
        output_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let chunk_rows = ctx.target_batch_size().max(1);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let mut batches = Vec::new();
        let mut evaled = Vec::new();
        let mut acc_bytes = 0usize;
        for expr_row in rows {
            let mut r = Vec::with_capacity(expr_row.len());
            for e in expr_row {
                r.push(eval_expr(e, &[], ctx.params)?);
            }
            let row_bytes = estimate_values_row_bytes(&r, false);
            if !evaled.is_empty()
                && (evaled.len() >= chunk_rows || acc_bytes.saturating_add(row_bytes) > byte_budget)
            {
                batches.push(ExecBatch::new(rows_to_record_batch(
                    output_schema,
                    &evaled,
                )?));
                evaled.clear();
                acc_bytes = 0;
            }
            acc_bytes = acc_bytes.saturating_add(row_bytes);
            evaled.push(r);
        }
        if !evaled.is_empty() {
            batches.push(ExecBatch::new(rows_to_record_batch(
                output_schema,
                &evaled,
            )?));
        }
        Ok(Self { batches })
    }
}

fn estimate_values_row_bytes(values: &[Value], include_row_id: bool) -> usize {
    let mut bytes = if include_row_id { 8usize } else { 0usize };
    for v in values {
        bytes = bytes.saturating_add(match v {
            Value::Null => 1,
            Value::Bool(_) => 1,
            Value::Int32(_) | Value::Float32(_) => 4,
            Value::Int64(_) | Value::UInt64(_) | Value::Float64(_) | Value::Timestamp(_) => 8,
            Value::VarChar(s) => 16usize.saturating_add(if s.len() > 12 { s.len() } else { 0 }),
            Value::VarBytes(b) => 16usize.saturating_add(if b.len() > 12 { b.len() } else { 0 }),
            Value::List { .. } => 16usize.saturating_add(crate::types::value_heap_bytes(v)),
        });
    }
    bytes.max(1)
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
        if ctx.is_cancelled() {
            return Ok(None);
        }
        let Some(batch) = self.batches.get(local.offset) else {
            return Ok(None);
        };
        local.offset += 1;
        Ok(Some(batch.clone()))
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

    /// The *minimum* `max_parallelism` over the branches, clamped to at least 1.
    ///
    /// `min` is the only sound combinator here, and neither `max` nor `sum` is usable. Every
    /// worker gets its own [`ConcatLocal`] starting at branch 0 but pulls from the *shared*
    /// branch source objects, so a branch may only be pulled concurrently if its own cursor
    /// is shared across workers (`PaxMorselSource::next_morsel`, `SpoolSource::next_idx`).
    /// The crate-wide convention is that a source reporting `max_parallelism == 1` is never
    /// run on more than one worker and is therefore not required to be concurrency-safe:
    /// `ValuesSource`, for example, tracks its progress in the per-worker
    /// `ValuesLocal { offset }`, so two workers pulling it would each emit every `VALUES`
    /// row. Taking the minimum lets a single such branch pin the whole concatenation to one
    /// worker, which is exactly the guarantee that branch relies on.
    ///
    /// The conservative side of `min` is that a branch which *reports* 1 without needing to
    /// (`EmptySource`, a `WHERE FALSE` branch) also serializes the concatenation. That is
    /// accepted: making such a branch report "unconstrained" would fan a bare zero-row
    /// pipeline out across every worker thread to no benefit.
    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        self.sources
            .iter()
            .map(|src| src.0.max_parallelism_dyn(ctx))
            .min()
            .unwrap_or(1)
            .max(1)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use arrow_array::StringViewArray;

    use super::*;
    use crate::db::{Database, DbConfig};
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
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
    fn eval_row_id_range_rejects_nonnumeric_bounds() {
        let bounds = RowIdBounds {
            lower: Some((BoundExpr::Param { index: 0 }, false)),
            upper: Some((BoundExpr::Param { index: 1 }, false)),
        };
        for value in [
            Value::VarChar("abc".into()),
            Value::Bool(true),
            Value::Timestamp(0),
            Value::VarBytes(vec![0]),
        ] {
            let expected = format!("cannot compare UINT64 and {}", value.type_name());
            for params in [
                [value.clone(), Value::Int32(0)],
                [Value::UInt64(u64::MAX), value.clone()],
                [Value::Null, value.clone()],
                [value, Value::Null],
            ] {
                let result = eval_row_id_range(&bounds, &params);
                assert!(
                    matches!(&result, Err(Error::SqlExec(message)) if message == &expected),
                    "bounds {params:?} returned {result:?}"
                );
            }
        }
    }

    #[test]
    fn eval_row_id_range_preserves_numeric_and_null_boundaries() {
        for ((lo, lo_inclusive), (hi, hi_inclusive), expected) in [
            (
                (Value::Float32(1.5), false),
                (Value::Float64(3.5), false),
                Some(RowId(2)..RowId(4)),
            ),
            (
                (Value::Int32(-1), false),
                (Value::Int64(2), true),
                Some(RowId(0)..RowId(3)),
            ),
            (
                (Value::Int64(1), true),
                (Value::Int32(2), false),
                Some(RowId(1)..RowId(2)),
            ),
            (
                (Value::UInt64(u64::MAX - 1), true),
                (Value::UInt64(u64::MAX), true),
                Some(RowId(u64::MAX - 1)..RowId(u64::MAX)),
            ),
            (
                (Value::UInt64(u64::MAX), false),
                (Value::Float64(f64::INFINITY), true),
                None,
            ),
            ((Value::Null, true), (Value::Int32(2), true), None),
            ((Value::Int32(0), true), (Value::Null, true), None),
        ] {
            let bounds = RowIdBounds {
                lower: Some((BoundExpr::Literal(lo), lo_inclusive)),
                upper: Some((BoundExpr::Literal(hi), hi_inclusive)),
            };
            assert_eq!(
                eval_row_id_range(&bounds, &[]).unwrap(),
                expected,
                "{bounds:?}"
            );
        }
    }

    #[test]
    fn pax_morsel_source_balances_pushed_predicates_in_input_order() {
        let filters: Vec<_> = (0..24)
            .map(|threshold| BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 0,
                    name: "v".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Ge,
                right: Box::new(BoundExpr::Literal(Value::Int64(threshold))),
            })
            .collect();
        let config = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let source = PaxMorselSource::new(
            TableId(1),
            vec![0],
            false,
            &[DataType::Int64],
            &RowIdBounds::default(),
            &filters,
            None,
            &ctx,
        )
        .unwrap();

        let predicate = source.pushed_pred.as_ref().unwrap();
        let mut stack = vec![(predicate, 0)];
        let mut max_depth = 0;
        let mut thresholds = Vec::new();
        while let Some((node, depth)) = stack.pop() {
            max_depth = max_depth.max(depth);
            match node {
                ColumnPredicate::And(left, right) => {
                    stack.push((right, depth + 1));
                    stack.push((left, depth + 1));
                }
                ColumnPredicate::Ge {
                    col: 0,
                    value: Value::Int64(threshold),
                } => thresholds.push(*threshold),
                other => panic!("expected a conjunction of comparisons, got {other:?}"),
            }
        }
        assert_eq!(max_depth, 5);
        assert_eq!(thresholds, (0..24).collect::<Vec<_>>());

        let schema = arrow_schema_from_types(&[("v", DataType::Int64, true)]);
        let batch = rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(22)],
                vec![Value::Int64(23)],
                vec![Value::Int64(24)],
                vec![Value::Null],
            ],
        )
        .unwrap();
        let filtered = ArrowPaxBatch::new(batch)
            .filter_with_predicate(predicate)
            .unwrap();
        let mut rows = Vec::new();
        ExecBatch::new(filtered).append_rows(&mut rows).unwrap();
        assert_eq!(rows, vec![vec![Value::Int64(23)], vec![Value::Int64(24)]]);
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
    fn pax_morsel_source_compacts_views_after_filters_and_limit() {
        let dir = test_dir("pax_views");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            exec: ExecutionConfig {
                worker_threads: 1,
                target_batch_size: 16,
                ..ExecutionConfig::default()
            },
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let tid = db
            .create_table(
                "items",
                vec![
                    ColumnDef::new("key", DataType::Int64, false),
                    ColumnDef::new("payload", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let padding = "p".repeat(254);
        let mut writer = db.begin_txn();
        for key in 0..12 {
            writer
                .insert(
                    tid,
                    vec![
                        Value::Int64(key),
                        Value::VarChar(format!("{key:02}{padding}")),
                    ],
                )
                .unwrap();
        }
        writer.commit().unwrap();

        let key = BoundExpr::ColumnRef {
            index: 0,
            name: "key".into(),
            data_type: DataType::Int64,
        };
        let eq_seven = |left| BoundExpr::Binary {
            left: Box::new(left),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::Literal(Value::Int64(7))),
        };
        let pushed = [eq_seven(key.clone())];
        let residual = [eq_seven(BoundExpr::Binary {
            left: Box::new(key),
            op: BinaryOp::Mod,
            right: Box::new(BoundExpr::Literal(Value::Int64(16))),
        })];
        let limit = BoundExpr::Literal(Value::Int64(1));
        let txn = db.begin_owned_txn();
        let cancelled = AtomicBool::new(false);
        for (case, filters, limit, key) in [
            ("pushed filter", pushed.as_slice(), None, 7),
            ("residual filter", residual.as_slice(), None, 7),
            ("limit", &[], Some(&limit), 0),
        ] {
            let stats = AtomicExecutionStats::default();
            let ctx = ExecContext::new(&db, &txn, &[], &cfg.exec, &stats, &cancelled);
            let source = PaxMorselSource::new(
                tid,
                vec![0, 1],
                false,
                &[DataType::Int64, DataType::VarChar],
                &RowIdBounds::default(),
                filters,
                limit,
                &ctx,
            )
            .unwrap();
            let mut local = source.init_local(&ctx).unwrap();
            let output = source.next_batch(&mut local, &ctx).unwrap().unwrap();
            let mut rows = Vec::new();
            output.append_rows(&mut rows).unwrap();
            assert_eq!(
                rows,
                vec![vec![
                    Value::Int64(key),
                    Value::VarChar(format!("{key:02}{padding}")),
                ]],
                "{case}"
            );
            assert!(source.next_batch(&mut local, &ctx).unwrap().is_none());
            let rows_scanned = stats.snapshot().rows_scanned;
            if limit.is_none() {
                assert_eq!(rows_scanned, 12, "{case}");
            } else {
                assert!(rows_scanned > 2, "{case} scanned only {rows_scanned} rows");
            }
            let payloads = output
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let bytes: usize = payloads.data_buffers().iter().map(|b| b.capacity()).sum();
            assert!(
                bytes <= payloads.value(0).len() * 2,
                "{case} retained {bytes} bytes"
            );
        }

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

        let v1 = ValuesSource::build(
            &[
                vec![BoundExpr::Literal(Value::Int64(1))],
                vec![BoundExpr::Literal(Value::Int64(2))],
                vec![BoundExpr::Literal(Value::Int64(3))],
            ],
            &schema,
            &ctx,
        )
        .unwrap();
        let v2 = ValuesSource::build(&[vec![BoundExpr::Literal(Value::Int64(4))]], &schema, &ctx)
            .unwrap();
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

    /// `F-026`: every `VALUES` cell is folded once at construction and the chunks are built
    /// columnar, so the streaming path runs no scalar `eval_expr` at all.
    ///
    /// The decisive assertion is that the batches survive being polled with a *different*
    /// `ExecContext` carrying **no** parameters: that can only work if the parameter cells were
    /// already folded at `build` time. Before the fix, `next_batch` re-evaluated each cell
    /// against `ctx.params` and this poll failed outright.
    #[test]
    fn values_source_folds_cells_once_at_construction_and_chunks_columnar() {
        let schema = arrow_schema_from_types(&[
            ("n", DataType::Int64, true),
            ("s", DataType::VarChar, true),
        ]);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let build_cfg = ExecutionConfig {
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let params = vec![Value::Int64(42), Value::VarChar("from_param".into())];
        let build_ctx = ExecContext::for_test(&params, &build_cfg, &stats, &cancelled);

        // 5 rows mixing literals, parameters and NULLs across 3 chunks of at most 2 rows.
        let rows = vec![
            vec![
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::VarChar("a".into())),
            ],
            vec![BoundExpr::Param { index: 0 }, BoundExpr::Param { index: 1 }],
            vec![
                BoundExpr::Literal(Value::Null),
                BoundExpr::Literal(Value::VarChar("c".into())),
            ],
            vec![
                BoundExpr::Literal(Value::Int64(4)),
                BoundExpr::Literal(Value::Null),
            ],
            vec![
                BoundExpr::Literal(Value::Int64(5)),
                BoundExpr::Literal(Value::VarChar("e".into())),
            ],
        ];
        let src = ValuesSource::build(&rows, &schema, &build_ctx).unwrap();

        // Poll with an unrelated context that has no parameters at all.
        let poll_cfg = ExecutionConfig {
            target_batch_size: 4096,
            ..ExecutionConfig::default()
        };
        let poll_ctx = ExecContext::for_test(&[], &poll_cfg, &stats, &cancelled);
        let mut local = src.init_local(&poll_ctx).unwrap();
        let mut chunk_sizes = Vec::new();
        let mut out = Vec::new();
        while let Some(batch) = src.next_batch(&mut local, &poll_ctx).unwrap() {
            chunk_sizes.push(batch.num_rows());
            batch.append_rows(&mut out).unwrap();
        }
        // Chunking is fixed at construction by the *build* context, not the polling one.
        assert_eq!(chunk_sizes, vec![2, 2, 1]);
        assert_eq!(
            out,
            vec![
                vec![Value::Int64(1), Value::VarChar("a".into())],
                vec![Value::Int64(42), Value::VarChar("from_param".into())],
                vec![Value::Null, Value::VarChar("c".into())],
                vec![Value::Int64(4), Value::Null],
                vec![Value::Int64(5), Value::VarChar("e".into())],
            ]
        );
        // Exhausted sources stay exhausted rather than running the cursor past the end.
        assert!(src.next_batch(&mut local, &poll_ctx).unwrap().is_none());

        // A zero-row `VALUES` yields no batches at all.
        let empty = ValuesSource::build(&[], &schema, &build_ctx).unwrap();
        let mut empty_local = empty.init_local(&build_ctx).unwrap();
        assert!(
            empty
                .next_batch(&mut empty_local, &build_ctx)
                .unwrap()
                .is_none()
        );

        // A bad cell now fails fast at construction instead of on whichever batch held it.
        let bad = vec![
            vec![
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::VarChar("ok".into())),
            ],
            vec![
                BoundExpr::Param { index: 9 },
                BoundExpr::Literal(Value::VarChar("never_reached".into())),
            ],
        ];
        assert!(ValuesSource::build(&bad, &schema, &build_ctx).is_err());
    }

    /// `F-020`: `ConcatSource` reports the *minimum* `max_parallelism` over its branches, so a
    /// `UNION`/`UNION ALL`/`EXCEPT` over parallel-safe branches fans out instead of always
    /// building single-threaded, while a single branch that tracks its progress per worker
    /// (`ValuesSource`) still pins the whole concatenation to one worker.
    #[test]
    fn concat_source_parallelism_is_the_minimum_over_its_branches() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let cfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // A spool large enough to report `batches.len()` parallelism (see
        // `SpoolSource::max_parallelism`): 4 batches of 64 rows each.
        let spool_batches = |base: i64| -> Vec<ExecBatch> {
            (0..4)
                .map(|b| {
                    let rows: Vec<_> = (0..64)
                        .map(|j| vec![Value::Int64(base + b * 64 + j)])
                        .collect();
                    ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                })
                .collect()
        };

        let parallel_branches = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(SpoolSource::from_batches(spool_batches(1_000))),
        ]);
        assert_eq!(parallel_branches.max_parallelism(&ctx), 4);

        // One serial branch pins the whole concatenation.
        let mixed_branches = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(
                ValuesSource::build(&[vec![BoundExpr::Literal(Value::Int64(7))]], &schema, &ctx)
                    .unwrap(),
            ),
        ]);
        assert_eq!(mixed_branches.max_parallelism(&ctx), 1);

        // An empty concatenation stays at 1 rather than underflowing to 0.
        assert_eq!(ConcatSource::new(vec![]).max_parallelism(&ctx), 1);

        // `EmptySource` keeps the default `max_parallelism` of 1, so a statically empty
        // branch (`WHERE FALSE`) also pins the concatenation. That is the conservative side
        // of the `min` rule and is asserted here so the behavior stays deliberate.
        let with_empty = ConcatSource::new(vec![
            BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
            BoxedSource::new(EmptySource),
        ]);
        assert_eq!(with_empty.max_parallelism(&ctx), 1);

        // End to end on 4 workers: every branch row must be delivered exactly once, even
        // though each worker drives its own `ConcatLocal` over the shared branch sources.
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "concat_parallel",
            BoxedSource::new(ConcatSource::new(vec![
                BoxedSource::new(SpoolSource::from_batches(spool_batches(0))),
                BoxedSource::new(SpoolSource::from_batches(spool_batches(1_000))),
            ])),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        assert_eq!(p.effective_workers(&ctx), 4);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        let mut got: Vec<i64> = rows
            .into_iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(v)] => *v,
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        got.sort_unstable();
        let mut expected: Vec<i64> = (0..256).collect();
        expected.extend(1_000..1_256);
        assert_eq!(got, expected);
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
        let changed = w
            .insert(tid, vec![Value::VarChar("book".into()), Value::Int64(21)])
            .unwrap();
        w.commit().unwrap();
        let older = db.begin_owned_txn();
        let mut w = db.begin_txn();
        assert!(
            w.update(tid, changed, &[(0, Value::VarChar("pen".into()))])
                .unwrap()
        );
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);

        let schema = arrow_schema_from_types(&[("price", DataType::Int64, false)]);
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
            vec![1],
            false,
            &[],
            Some(&lim),
            &[],
        )
        .unwrap();

        let older_stats = AtomicExecutionStats::default();
        let older_ctx = ExecContext::new(&db, &older, &[], &ecfg, &older_stats, &cancelled);
        let mut older_local = src.init_local(&older_ctx).unwrap();
        let mut older_rows = Vec::new();
        while let Some(batch) = src.next_batch(&mut older_local, &older_ctx).unwrap() {
            batch.append_rows(&mut older_rows).unwrap();
        }
        assert_eq!(
            older_rows,
            vec![vec![Value::Int64(20)], vec![Value::Int64(21)]]
        );
        older.finish_readonly().unwrap();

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
        assert_eq!(rows, vec![vec![Value::Int64(20)], vec![Value::Int64(30)]]);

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
    fn index_scan_source_pulls_incrementally_across_splits_and_vacuum() {
        let dir = test_dir("idx_resume");
        let db = Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    page_size: 8192,
                    sync_on_commit: false,
                    ..DbConfig::default()
                },
            )
            .unwrap(),
        );
        let tid = db
            .create_table(
                "items",
                vec![ColumnDef::new("key", DataType::VarChar, false)],
            )
            .unwrap();
        let iid = db.create_index("idx_items", tid, vec![0], false).unwrap();
        let key = Value::VarChar("m".repeat(300));
        let former_key = Value::VarChar("a".repeat(300));
        let mut w = db.begin_txn();
        let stale = w.insert(tid, vec![former_key.clone()]).unwrap();
        w.commit().unwrap();
        let mut w = db.begin_txn();
        assert!(w.delete(tid, stale).unwrap());
        w.commit().unwrap();
        let mut w = db.begin_txn();
        let mut expected = Vec::new();
        for _ in 0..16i64 {
            let rid = w.insert(tid, vec![key.clone()]).unwrap();
            expected.push(vec![Value::UInt64(rid.0)]);
        }
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig {
            target_batch_size: 3,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("_row_id", DataType::UInt64, false)]);
        let src = IndexScanSource::new(
            tid,
            iid,
            schema.clone(),
            &[DataType::VarChar],
            &[],
            None,
            None,
            vec![],
            true,
            &[],
            None,
            &[],
        )
        .unwrap();
        let mut local = src.init_local(&ctx).unwrap();
        let first = src.next_batch(&mut local, &ctx).unwrap().unwrap();
        assert_eq!(first.schema(), schema);
        assert_eq!(first.num_rows(), 3);
        assert_eq!(stats.snapshot().rows_scanned, 3);
        let mut rows = Vec::new();
        first.append_rows(&mut rows).unwrap();
        assert_eq!(rows, expected[..3]);

        // Insert enough wide keys on both sides of the resume key to split the index.
        let db_writer = Arc::clone(&db);
        std::thread::spawn(move || {
            let mut w = db_writer.begin_txn();
            for value in [former_key, key] {
                for _ in 0..32 {
                    w.insert(tid, vec![value.clone()]).unwrap();
                }
            }
            w.commit().unwrap();
            assert!(db_writer.vacuum(tid).unwrap().index_entries_reclaimed > 0);
        })
        .join()
        .unwrap();

        while let Some(batch) = src.next_batch(&mut local, &ctx).unwrap() {
            batch.append_rows(&mut rows).unwrap();
        }
        assert_eq!(rows, expected);
        assert_eq!(stats.snapshot().rows_scanned, 16);

        let mut local = src.init_local(&ctx).unwrap();
        assert!(src.next_batch(&mut local, &ctx).unwrap().is_some());
        ctx.cancel();
        assert!(src.next_batch(&mut local, &ctx).unwrap().is_none());
        assert_eq!(stats.snapshot().rows_scanned, 19);

        txn.finish_readonly().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn index_scan_source_compacts_filtered_views_and_preserves_projection() {
        let dir = test_dir("idx_views");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table(
                "items",
                vec![
                    ColumnDef::new("key", DataType::Int64, false),
                    ColumnDef::new("payload", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let iid = db.create_index("idx_items", tid, vec![0], false).unwrap();
        let payload = "p".repeat(512);
        let mut w = db.begin_txn();
        for key in 0..16i64 {
            w.insert(
                tid,
                vec![Value::Int64(key), Value::VarChar(payload.clone())],
            )
            .unwrap();
        }
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig {
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);
        let key = BoundExpr::Literal(Value::Int64(7));
        let filters = [BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "key".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(key.clone()),
        }];
        let schema = arrow_schema_from_types(&[
            ("payload", DataType::VarChar, false),
            ("key", DataType::Int64, false),
            ("payload_again", DataType::VarChar, false),
        ]);
        let src = IndexScanSource::new(
            tid,
            iid,
            schema.clone(),
            &[DataType::Int64],
            &[],
            None,
            None,
            vec![1, 0, 1],
            false,
            &filters,
            None,
            &[],
        )
        .unwrap();
        let mut local = src.init_local(&ctx).unwrap();
        let batch = src.next_batch(&mut local, &ctx).unwrap().unwrap();
        assert_eq!(batch.schema(), schema);
        assert_eq!(batch.num_rows(), 1);
        for slot in [0, 2] {
            let payloads = batch
                .batch
                .column(slot)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(payloads.value(0), payload);
            let bytes: usize = payloads.data_buffers().iter().map(|b| b.capacity()).sum();
            assert!(bytes <= payload.len() * 2, "retained {bytes} bytes");
        }
        assert!(src.next_batch(&mut local, &ctx).unwrap().is_none());
        assert_eq!(stats.snapshot().rows_scanned, 16);

        let empty_schema = arrow_schema_from_types(&[]);
        let zero_columns = IndexScanSource::new(
            tid,
            iid,
            empty_schema.clone(),
            &[DataType::Int64],
            &[key],
            None,
            None,
            vec![],
            false,
            &[],
            None,
            &[],
        )
        .unwrap();
        let mut local = zero_columns.init_local(&ctx).unwrap();
        let batch = zero_columns.next_batch(&mut local, &ctx).unwrap().unwrap();
        assert_eq!(batch.schema(), empty_schema);
        assert_eq!(batch.num_rows(), 1);
        assert!(zero_columns.next_batch(&mut local, &ctx).unwrap().is_none());

        txn.finish_readonly().unwrap();
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn index_scan_source_errors_are_terminal() {
        let dir = test_dir("idx_error");
        let cfg = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table("items", vec![ColumnDef::new("key", DataType::Int64, false)])
            .unwrap();
        let iid = db.create_index("idx_items", tid, vec![0], false).unwrap();
        let mut w = db.begin_txn();
        for key in [-1, 0, 1] {
            w.insert(tid, vec![Value::Int64(key)]).unwrap();
        }
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let ecfg = ExecutionConfig {
            target_batch_size: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &ecfg, &stats, &cancelled);
        let filters = [BoundExpr::Binary {
            left: Box::new(BoundExpr::Binary {
                left: Box::new(BoundExpr::Literal(Value::Int64(1))),
                op: BinaryOp::Div,
                right: Box::new(BoundExpr::ColumnRef {
                    index: 0,
                    name: "key".into(),
                    data_type: DataType::Int64,
                }),
            }),
            op: BinaryOp::Ne,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        }];
        let schema = arrow_schema_from_types(&[("key", DataType::Int64, false)]);
        let src = IndexScanSource::new(
            tid,
            iid,
            schema.clone(),
            &[DataType::Int64],
            &[],
            None,
            None,
            vec![0],
            false,
            &filters,
            None,
            &[],
        )
        .unwrap();
        let mut local = src.init_local(&ctx).unwrap();
        assert!(src.next_batch(&mut local, &ctx).unwrap().is_some());
        assert!(
            src.next_batch(&mut local, &ctx)
                .unwrap_err()
                .to_string()
                .contains("division by zero")
        );
        assert!(matches!(
            src.next_batch(&mut local, &ctx),
            Err(Error::ScanCursorFailed)
        ));
        assert_eq!(stats.snapshot().rows_scanned, 2);

        let invalid = IndexScanSource::new(
            tid,
            iid,
            schema,
            &[DataType::Int64],
            &[],
            None,
            None,
            vec![1],
            false,
            &[],
            None,
            &[],
        )
        .unwrap();
        let mut local = invalid.init_local(&ctx).unwrap();
        assert!(matches!(
            invalid.next_batch(&mut local, &ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            invalid.next_batch(&mut local, &ctx),
            Err(Error::ScanCursorFailed)
        ));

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
