//! Sources over the PAX pages of a table and over a secondary index.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use arrow_schema::SchemaRef;

use crate::db::{IndexBatchBudget, OwnedIndexScan};
use crate::error::{Error, Result};
#[cfg(test)]
use crate::exec::ArrowPaxBatch;
use crate::exec::ColumnPredicate;
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb, rows_to_record_batch};
use crate::exec::cursor::OwnedPaxCursor;
use crate::exec::pipeline::scan::{RowIdBounds, eval_row_id_range, eval_usize_limit};
use crate::exec::pipeline::{EntryBudget, ExecContext, PipelineSource};
use crate::exec::spill::MemoryReservation;
use crate::exec::vec_expr::VecExpr;
use crate::index::key::{encode_bounds_after, encode_key_prefix, encode_text_start};
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, collect_bound_chain, eval_constant_expr, eval_expr,
    fold_balanced_col_pred, like_start, try_to_column_predicate,
};
use crate::sql::index_keys::{IndexKeys, IndexOrder, KeyColumn, MAX_KEY_RANGES};
use crate::sql::types::{coerce_value, numeric_comparison_pivot, value_data_type};
use crate::types::{DataType, IndexId, RowId, TableId, Value};

// =========================================================================
// Filters of a scan
// =========================================================================

/// The filters of a scan in the order in which they run.
///
/// Whether a filter fails depends on the rows that it sees. The way to the rows must not change
/// that, because the choice of an index depends on all rows, and an error would then tell a user
/// something about rows that it cannot see. So the conditions that an index can apply run before
/// all other filters, also if the scan uses another index or none. They cannot fail.
struct ScanFilters {
    /// Comparisons of a column with a value that could be computed.
    pushed: Option<ColumnPredicate>,
    /// First the other conditions that an index can apply, then all others, in their original order.
    rest: Vec<VecExpr>,
    /// A comparison with `NULL` lets no row pass.
    never: bool,
}

impl ScanFilters {
    fn new(filters: &[BoundExpr], types: &[DataType], params: &[Value]) -> Self {
        let mut pushed = Vec::new();
        let mut lists = Vec::new();
        let mut rest = Vec::new();
        let mut never = false;
        for filter in filters {
            if let Some(predicate) = try_to_column_predicate(filter, types, params) {
                pushed.push(predicate);
            } else if let Some([low, high]) = split_between(filter) {
                never |= compares_with_null(&low, params) || compares_with_null(&high, params);
                match [low, high].map(|f| try_to_column_predicate(&f, types, params)) {
                    [Some(low), Some(high)] => pushed.extend([low, high]),
                    _ => rest.push(VecExpr::from_bound(filter)),
                }
            } else if is_index_condition(filter, types, params) {
                lists.push(VecExpr::from_bound(filter));
            } else {
                never |= compares_with_null(filter, params);
                rest.push(VecExpr::from_bound(filter));
            }
        }
        lists.append(&mut rest);
        Self {
            pushed: (!pushed.is_empty()).then(|| fold_balanced_col_pred(pushed, true)),
            rest: lists,
            never,
        }
    }
}

/// Whether an index can apply `filter`, which is no comparison of a column with one value. All its
/// values are known and fit the column, so it cannot fail.
fn is_index_condition(filter: &BoundExpr, types: &[DataType], params: &[Value]) -> bool {
    let is_known = |column: &BoundExpr, value: &Value| {
        let BoundExpr::ColumnRef { index, .. } = column else {
            return false;
        };
        let col_type = types.get(*index);
        col_type.is_some_and(|&ty| coerce_index_eq_value(value.clone(), ty).is_ok())
    };
    match filter {
        BoundExpr::InList {
            expr,
            list,
            negated: false,
        } => (list.iter())
            .all(|item| eval_constant_expr(item, params).is_some_and(|v| is_known(expr, &v))),
        BoundExpr::ScalarFunc {
            func: ScalarFunc::ArrayAny(BinaryOp::Eq),
            args,
        } => match eval_constant_expr(&args[1], params) {
            Some(Value::List { values, .. }) => values.iter().all(|v| is_known(&args[0], v)),
            Some(Value::Null) => is_known(&args[0], &Value::Null),
            _ => false,
        },
        BoundExpr::Like {
            expr,
            pattern,
            negated: false,
            case_insensitive: false,
        } => {
            let pattern = eval_constant_expr(pattern, params);
            matches!(**expr, BoundExpr::ColumnRef { index, .. } if types.get(index) == Some(&DataType::VarChar))
                && matches!(pattern, Some(Value::VarChar(_) | Value::Null))
        }
        BoundExpr::Binary {
            left,
            op: op @ (BinaryOp::Or | BinaryOp::And),
            right,
        } => (collect_bound_chain(left, right, *op).into_iter()).all(|part| {
            try_to_column_predicate(part, types, params).is_some()
                || compares_with_null(part, params)
                || is_index_condition(part, types, params)
        }),
        _ => false,
    }
}

/// The two comparisons of `column BETWEEN low AND high`.
fn split_between(filter: &BoundExpr) -> Option<[BoundExpr; 2]> {
    let BoundExpr::Between {
        expr,
        low,
        high,
        negated: false,
    } = filter
    else {
        return None;
    };
    matches!(**expr, BoundExpr::ColumnRef { .. }).then(|| {
        [(BinaryOp::Ge, low), (BinaryOp::Le, high)].map(|(op, bound)| BoundExpr::Binary {
            left: expr.clone(),
            op,
            right: bound.clone(),
        })
    })
}

/// Whether `filter` compares a column with a value that turns out to be `NULL`.
fn compares_with_null(filter: &BoundExpr, params: &[Value]) -> bool {
    use BinaryOp::{Eq, Ge, Gt, Le, Lt, Ne};
    let BoundExpr::Binary {
        left,
        op: Eq | Ne | Lt | Le | Gt | Ge,
        right,
    } = filter
    else {
        return false;
    };
    let value = match (&**left, &**right) {
        (BoundExpr::ColumnRef { .. }, value) | (value, BoundExpr::ColumnRef { .. }) => value,
        _ => return false,
    };
    matches!(eval_constant_expr(value, params), Some(Value::Null))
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
    let frames = super::transaction(ctx)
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
        // The range can fail before any row is read. That tells a user nothing, since it cannot
        // name `_row_id`.
        let range = if limit_hint == Some(0) {
            None
        } else {
            eval_row_id_range(row_id_bounds, ctx.params)?
        };
        let ScanFilters {
            pushed: pushed_pred,
            rest: residual_filters,
            never,
        } = ScanFilters::new(filters, batch_col_types, ctx.params);
        let range = range.filter(|_| !never);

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
                    let target_morsels = max_workers.saturating_mul(4).max(1);
                    if let Some(s) = super::snapshot(ctx)? {
                        crate::btree::split_table_morsels(&s.bp, &s.table, r, target_morsels)?
                            .morsels
                    } else {
                        super::transaction(ctx)?
                            .catalog()
                            .split_table_morsels(table_id, r, target_morsels)?
                            .morsels
                    }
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
        let snapshot = super::snapshot(ctx)?;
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
                let projection = Some(self.projection.as_slice());
                let cur = if let Some(s) = snapshot {
                    OwnedPaxCursor::new(
                        s.table.clone(),
                        s.table.schema_snapshot(),
                        range,
                        projection,
                        self.include_row_id,
                        scan_cfg,
                    )
                } else {
                    super::transaction(ctx)?.open_owned_pax_cursor(
                        self.table_id,
                        range,
                        projection,
                        self.include_row_id,
                        scan_cfg,
                    )?
                };
                local.cursor = Some(cur);
            }

            let cur = local.cursor.as_mut().unwrap();
            let filter = self.leaf_filter.as_ref().map(|f| (f, ctx));
            let batch = if let Some(s) = snapshot {
                cur.poll_batch(&s.bp, &s.manager, &s.snapshot, None, self.leaf_only, filter)?
            } else {
                super::transaction(ctx)?.next_owned_pax_batch(cur, self.leaf_only, filter)?
            };
            let Some(rb) = batch else {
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

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        if let Some(lim) = self.limit_hint
            && self.emitted_rows.load(AtomicOrdering::Relaxed) >= lim
        {
            return true;
        }
        if self.next_morsel.load(AtomicOrdering::Relaxed) < self.morsels.len() {
            return false;
        }
        local
            .cursor
            .as_ref()
            .is_none_or(|cur| cur.is_exhausted(self.leaf_only))
    }
}

/// Encoded `[lower, upper)` range of the keys of an index.
pub type KeyRange = (Vec<u8>, Option<Vec<u8>>);

/// The ranges of an index that a scan reads, in the order of the index and without overlaps. So no
/// entry comes twice, also if `IN ($1, $2)` gets the same value twice. `None` if there are more than
/// [`MAX_KEY_RANGES`].
///
/// It fails if a value of the key cannot be computed or does not fit the column. The scan must not
/// fail then, see [`IndexScanSource::new`].
pub(crate) fn index_key_ranges(
    keys: &IndexKeys<BoundExpr>,
    params: &[Value],
) -> Result<Option<Vec<KeyRange>>> {
    let value = |expr: &BoundExpr| eval_expr(expr, &[], params);
    // The encoded values of the columns so far, for each range.
    let mut prefixes = vec![Vec::new()];
    for (column, &col_type) in keys.columns.iter().zip(&keys.types) {
        // Most keys have one value for each column, so this case does without the set below.
        if let KeyColumn::Is(expr) = column {
            match coerce_index_eq_value(value(expr)?, col_type)? {
                Some(value) => {
                    let value = encode_key_prefix(&[value]);
                    for prefix in &mut prefixes {
                        prefix.extend_from_slice(&value);
                    }
                }
                // Nothing equals `NULL`.
                None => prefixes.clear(),
            }
            continue;
        }
        let values = match column {
            KeyColumn::Null | KeyColumn::Is(_) => Vec::new(),
            KeyColumn::In(exprs) => exprs.iter().map(value).collect::<Result<_>>()?,
            KeyColumn::Any(expr) => match value(expr)? {
                Value::Null => Vec::new(),
                Value::List { values, .. } => values,
                other => {
                    return Err(Error::SqlExec(format!(
                        "cannot look up the values of {}",
                        other.type_name()
                    )));
                }
            },
        };
        // By their keys, because `==` does not tell 0.0 from -0.0.
        let mut known = BTreeSet::new();
        for value in values {
            // Nothing equals `NULL`.
            if let Some(value) = coerce_index_eq_value(value, col_type)? {
                known.insert(encode_key_prefix(&[value]));
            }
        }
        if matches!(column, KeyColumn::Null) {
            known.insert(encode_key_prefix(&[Value::Null]));
        }
        if prefixes.len().saturating_mul(known.len()) > MAX_KEY_RANGES {
            return Ok(None);
        }
        let extended = prefixes.iter().flat_map(|prefix: &Vec<u8>| {
            (known.iter()).map(move |value| [prefix.as_slice(), value.as_slice()].concat())
        });
        prefixes = extended.collect();
    }
    if let Some(pattern) = &keys.like {
        return match value(pattern)? {
            Value::Null => Ok(Some(Vec::new())),
            Value::VarChar(pattern) => {
                let start = like_start(&pattern);
                let ranges = prefixes.iter().map(|p| encode_text_start(p, &start));
                Ok(Some(in_order(ranges.collect())))
            }
            other => Err(Error::SqlExec(format!(
                "{} is no pattern",
                other.type_name()
            ))),
        };
    }
    if keys.not_null {
        let null = encode_key_prefix(&[Value::Null]);
        let ranges = prefixes.into_iter().map(|prefix| {
            let end = [prefix.as_slice(), &null].concat();
            (prefix, Some(end))
        });
        return Ok(Some(in_order(ranges.collect())));
    }
    let range_type = keys.types.get(keys.columns.len()).copied();
    let mut bounds = [None, None];
    for (slot, bound) in [&keys.lower, &keys.upper].into_iter().enumerate() {
        if let (Some((expr, inclusive)), Some(col_type)) = (bound, range_type) {
            match coerce_index_range_bound(value(expr)?, *inclusive, slot == 0, col_type)? {
                Some(bound) => bounds[slot] = Some(bound),
                None => return Ok(Some(Vec::new())),
            }
        }
    }
    let [lower, upper] = bounds.each_ref().map(|b| b.as_ref().map(|(v, i)| (v, *i)));
    let ranges = prefixes.iter();
    let ranges = ranges.filter_map(|prefix| encode_bounds_after(prefix, lower, upper));
    Ok(Some(in_order(ranges.collect())))
}

/// Sort `ranges`, and join those that overlap.
pub(crate) fn in_order(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    if ranges.len() < 2 {
        return ranges;
    }
    ranges.sort();
    let mut joined: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    for (lower, upper) in ranges {
        match joined.last_mut() {
            Some((_, end)) if end.as_ref().is_none_or(|end| lower < *end) => {
                // `None` is the end of the index.
                let is_later =
                    end.is_some() && upper.as_ref().is_none_or(|u| Some(u) > end.as_ref());
                if is_later {
                    *end = upper;
                }
            }
            _ => joined.push((lower, upper)),
        }
    }
    joined
}

// =========================================================================
// IndexScanSource
// =========================================================================

/// Secondary B+ tree index scan followed by projected PAX point lookups and vectorized
/// MVCC recheck filtering, emitting coalesced `ExecBatch`es.
/// Rows that were found in several indexes, and the memory for them.
pub(crate) struct FoundRows {
    rows: Arc<[RowId]>,
    _memory: MemoryReservation,
}

impl FoundRows {
    pub(crate) fn new(rows: Vec<RowId>, memory: MemoryReservation) -> Self {
        Self {
            rows: rows.into(),
            _memory: memory,
        }
    }
}

pub struct IndexScanSource {
    table_id: TableId,
    index_id: IndexId,
    output_schema: SchemaRef,
    ranges: Vec<KeyRange>,
    order: IndexOrder,
    /// The entries that may be read, if another plan takes over after them.
    budget: Option<Arc<EntryBudget>>,
    /// Read instead of `ranges`.
    found: Option<FoundRows>,
    projection: Vec<usize>,
    include_row_id: bool,
    filters: ScanFilters,
    limit_hint: Option<usize>,
}

pub struct IndexScanLocal {
    state: IndexScanState,
}

enum IndexScanState {
    Start,
    Reading {
        scan: Box<OwnedIndexScan>,
        remaining: Option<usize>,
        /// The size of the next batch, if the first rows are probably enough.
        step: usize,
    },
    Finished,
    Failed,
}

impl IndexScanSource {
    /// Reads `ranges` one after the other. `filters` are all conditions, also those that the ranges
    /// come from.
    ///
    /// If the keys cannot be computed, read the table instead. The error then comes from
    /// the filter, and only if a row gets that far. An error before that would tell a user which
    /// index was chosen, and so something about rows that it cannot see.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_id: TableId,
        index_id: IndexId,
        output_schema: SchemaRef,
        mut ranges: Vec<KeyRange>,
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

        let types = (output_schema.fields().iter())
            .map(|field| arrow_type_to_fdb(field.data_type()))
            .collect::<Result<Vec<_>>>()?;
        let filters = ScanFilters::new(filters, &types, params);
        if limit_hint == Some(0) || filters.never {
            ranges.clear();
        }
        Ok(Self {
            table_id,
            index_id,
            output_schema,
            ranges,
            order: IndexOrder::default(),
            budget: None,
            found: None,
            projection,
            include_row_id,
            filters,
            limit_hint,
        })
    }

    /// Whether the limit or a filter already rules out all rows.
    pub(crate) fn returns_nothing(&self) -> bool {
        self.limit_hint == Some(0) || self.filters.never
    }

    pub(crate) fn set_order(&mut self, order: IndexOrder) {
        self.order = order;
    }

    pub(crate) fn set_budget(&mut self, budget: Arc<EntryBudget>) {
        self.budget = Some(budget);
    }

    /// Read these rows, and no ranges of the index.
    pub(crate) fn read_rows(&mut self, found: FoundRows) {
        self.found = Some(found);
    }

    fn is_empty(&self) -> bool {
        match &self.found {
            Some(found) => found.rows.is_empty(),
            None => self.ranges.is_empty(),
        }
    }

    fn pull_batch(
        &self,
        local: &mut IndexScanLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if self.is_empty() {
            return Ok(None);
        }
        let txn = super::transaction(ctx)?;
        if matches!(local.state, IndexScanState::Start) {
            let scan = match &self.found {
                Some(found) => {
                    txn.open_owned_row_scan(self.table_id, found.rows.clone(), &self.projection)
                }
                None => txn.open_owned_index_scan(
                    self.table_id,
                    self.index_id,
                    self.ranges.clone(),
                    self.order,
                    &self.projection,
                ),
            };
            local.state = IndexScanState::Reading {
                scan: Box::new(scan?),
                remaining: self.limit_hint,
                step: (self.budget.as_ref()).map_or(usize::MAX, |budget| budget.expected.max(8)),
            };
        }
        let IndexScanState::Reading {
            scan,
            remaining,
            step,
        } = &mut local.state
        else {
            return Ok(None);
        };
        let batch_cap = ctx
            .target_batch_size()
            .min(self.limit_hint.unwrap_or(usize::MAX))
            .min(*step)
            .min((self.budget.as_ref()).map_or(usize::MAX, |budget| budget.left()));
        *step = step.saturating_mul(2);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let mut rows = Vec::with_capacity(batch_cap.min(4096));

        loop {
            let mut budget = IndexBatchBudget::new(byte_budget);
            let mut source_exhausted = false;
            while rows.len() < batch_cap && !budget.is_used_up() && !ctx.is_cancelled() {
                let pull_cap = if rows.is_empty() {
                    batch_cap.min(64)
                } else {
                    (batch_cap - rows.len()).min(64)
                };
                let before = scan.entries_read;
                let chunk =
                    txn.next_owned_index_rows(scan, pull_cap, &mut budget, || ctx.is_cancelled())?;
                if let Some(entries) = &self.budget {
                    entries.take(scan.entries_read - before)?;
                }
                let Some(chunk) = chunk else {
                    source_exhausted = true;
                    break;
                };
                for row in chunk {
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
            let ScanFilters { pushed, rest, .. } = &self.filters;
            if pushed.is_some() || !rest.is_empty() {
                batch = crate::exec::selection::sql_scan_filter_project(
                    &batch,
                    pushed.as_ref(),
                    rest,
                    None,
                    ctx,
                )?;
            }
            if batch.is_empty() {
                if source_exhausted {
                    local.state = IndexScanState::Finished;
                    return Ok(None);
                }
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
            // A full batch can end with the last entry. Say so with it, and not one call later.
            if source_exhausted || *remaining == Some(0) || !txn.index_scan_may_have_more(scan) {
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

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        self.is_empty() || matches!(local.state, IndexScanState::Finished)
    }
}

// =========================================================================
// Keys of an index
// =========================================================================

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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use arrow_array::StringViewArray;

    use super::*;
    use crate::db::{Database, DbConfig};
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink};
    use crate::exec::pipeline::{BoxedSink, BoxedSource, Pipeline, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BinaryOp;
    use crate::types::{ColumnDef, ScalarType};
    use std::num::NonZeroU8;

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
        let keys = IndexKeys {
            types: vec![DataType::VarChar, DataType::Int64],
            columns: vec![KeyColumn::Is(BoundExpr::Literal(Value::VarChar(
                "book".into(),
            )))],
            lower: Some((BoundExpr::Literal(Value::Int64(20)), true)),
            upper: Some((BoundExpr::Literal(Value::Int64(50)), false)),
            like: None,
            not_null: false,
        };
        let lim = BoundExpr::Literal(Value::Int64(2));
        let src = IndexScanSource::new(
            tid,
            iid,
            schema,
            index_key_ranges(&keys, &[]).unwrap().unwrap(),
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
            index_key_ranges(&keys, &[]).unwrap().unwrap(),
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
            vec![(Vec::new(), None)],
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
            vec![(Vec::new(), None)],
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
            index_key_ranges(
                &IndexKeys::new(vec![DataType::Int64], vec![KeyColumn::Is(key)]),
                &[],
            )
            .unwrap()
            .unwrap(),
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
            vec![(Vec::new(), None)],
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
            vec![(Vec::new(), None)],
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

    /// PL-3: the values of a list are only known when the statement runs.
    #[test]
    fn ranges_of_a_list_are_sorted_and_come_once() {
        let int = Value::Int64;
        let param = |index| BoundExpr::Param { index };
        let types = vec![DataType::Int64, DataType::Int64];
        let ranges = |column, params: &[Value]| {
            let keys = IndexKeys {
                types: types.clone(),
                columns: vec![column],
                lower: Some((BoundExpr::Literal(int(5)), true)),
                upper: None,
                like: None,
                not_null: false,
            };
            index_key_ranges(&keys, params)
        };
        let list = || KeyColumn::In(vec![param(0), param(1), param(2)]);
        let expected = ranges(list(), &[int(1), int(2), int(3)]).unwrap().unwrap();
        assert_eq!(expected.len(), 3);
        assert!(expected.is_sorted());
        assert_eq!(
            ranges(list(), &[int(3), int(1), int(2)]).unwrap().unwrap(),
            expected
        );
        // Equal values and `NULL` add nothing.
        assert_eq!(
            ranges(list(), &[int(2), Value::Null, int(2)])
                .unwrap()
                .unwrap(),
            expected[1..2]
        );
        let nulls = [Value::Null, Value::Null, Value::Null];
        assert!(ranges(list(), &nulls).unwrap().unwrap().is_empty());
        // A value that does not fit is an error, and the scan then reads the table.
        let text = Value::VarChar("x".into());
        assert!(ranges(list(), &[int(1), text, int(2)]).is_err());

        let any = |params: &[Value]| ranges(KeyColumn::Any(param(0)), params).unwrap();
        let array = |values: Vec<Value>| {
            [Value::List {
                elem: ScalarType::Int64,
                depth: NonZeroU8::MIN,
                values,
            }]
        };
        assert_eq!(any(&array(vec![int(3), int(2), int(1)])).unwrap(), expected);
        assert!(any(&array(Vec::new())).unwrap().is_empty());
        assert!(any(&[Value::Null]).unwrap().is_empty());
        let many = |count| array((0..count).map(int).collect());
        assert_eq!(any(&many(64)).unwrap().len(), MAX_KEY_RANGES);
        assert!(any(&many(65)).is_none());

        // Two zeros that `==` cannot tell apart, but an index can.
        let zeros = [Value::Float64(0.0), Value::Float64(-0.0)];
        let column = KeyColumn::In(vec![param(0), param(1)]);
        let keys = IndexKeys::new(vec![DataType::Float64], vec![column]);
        assert_eq!(index_key_ranges(&keys, &zeros).unwrap().unwrap().len(), 2);
    }

    #[test]
    fn overlapping_ranges_are_joined() {
        let key = |byte: u8| vec![byte];
        let joined = in_order(vec![
            (key(7), None),
            (key(1), Some(key(4))),
            (key(8), Some(key(9))),
            (key(2), Some(key(3))),
            (key(3), Some(key(5))),
            (key(5), Some(key(6))),
        ]);
        assert_eq!(
            joined,
            [
                (key(1), Some(key(5))),
                (key(5), Some(key(6))),
                (key(7), None)
            ]
        );
    }

    #[test]
    fn ranges_of_patterns_and_null() {
        let param = |index| BoundExpr::Param { index };
        let types = vec![DataType::Int64, DataType::VarChar];
        let ranges = |params: &[Value]| {
            let keys = IndexKeys {
                like: Some(param(0)),
                ..IndexKeys::new(types.clone(), vec![KeyColumn::Null])
            };
            index_key_ranges(&keys, params)
        };
        let entry = |text: &str| encode_key_prefix(&[Value::Null, Value::VarChar(text.into())]);
        for (pattern, inside, outside) in [
            (
                "ab%",
                &["ab", "abc", "ab\0", "abé"][..],
                &["a", "aa", "ac", "b"][..],
            ),
            ("a_c", &["a", "abc", "a\0"], &["", "b"]),
            ("a\\%b%", &["a%b", "a%bc"], &["a", "ab", "a%", "a%c"]),
            ("a\0%", &["a\0", "a\0b", "a\0\0"], &["a", "a\u{1}", "ab"]),
            ("é%", &["é", "éa"], &["e", "è", "ê"]),
            (
                "\u{10ffff}%",
                &["\u{10ffff}", "\u{10ffff}a"],
                &["a", "\u{10fffe}"],
            ),
            ("%b", &["", "a", "é"], &[]),
        ] {
            let ranges = ranges(&[Value::VarChar(pattern.into())]).unwrap().unwrap();
            let [(lower, upper)] = &ranges[..] else {
                panic!("{ranges:?}")
            };
            let has = |key: Vec<u8>| key >= *lower && upper.as_ref().is_none_or(|u| key < *u);
            for text in inside {
                assert!(has(entry(text)), "{pattern:?} {text:?}");
            }
            for text in outside {
                assert!(!has(entry(text)), "{pattern:?} {text:?}");
            }
            assert!(!has(encode_key_prefix(&[Value::Null, Value::Null])));
            assert!(!has(encode_key_prefix(&[
                Value::Int64(1),
                Value::VarChar(inside[0].into())
            ])));
        }
        assert!(ranges(&[Value::Null]).unwrap().unwrap().is_empty());
        assert!(ranges(&[Value::Int64(1)]).is_err());
    }
}
