//! Phase 4a: Access-path extraction on `RelNode::Scan` (`_row_id` range bounds and
//! secondary B+ tree index prefix/range selection).
//!
//! An index scan reads the tree, then fetches each matching row from a page of its own and
//! rechecks its visibility and key. A PAX scan reads every leaf of the projected columns. The
//! index wins only for few matches, so [`pick_index`] compares both costs. Without an estimate
//! it keeps the fixed ranking [`ScanScore`] and uses the best index.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::fmt;

use crate::sql::expr::BinaryOp;
use crate::sql::expr::BoundExpr;
use crate::sql::ir::{
    ColId, ColInfo, IndexAccessPath, MirExpr, MirRowIdBounds, NodeId, PlanGraph, RelNode,
    TableColRef,
};
use crate::sql::opt::stats::{IndexProbe, TableStats, TableStatsProvider, estimate_type_bytes};
use crate::types::{DataType, IndexDef, IndexId};

/// Maximum total index probes produced by expanding `IN (...)` / `OR`-equality predicates
/// during ephemeral index-backed seeding of a materialized view.
pub const MAX_SEED_IN_PROBES: usize = 64;

/// A single constant-expression probe against an index during view seeding.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct SeedIndexProbe {
    pub eq_prefix: Vec<BoundExpr>,
    pub range_lower: Option<(BoundExpr, bool)>,
    pub range_upper: Option<(BoundExpr, bool)>,
}

/// Ephemeral index-backed scan plan selected for one `RelNode::Scan` during materialized view
/// bootstrap. Never persisted in the circuit so dropping an index never invalidates a view.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct SeedIndexPlan {
    pub index_id: IndexId,
    pub index_name: String,
    pub key_col_types: Vec<DataType>,
    pub probes: Vec<SeedIndexProbe>,
    pub est_matches: f64,
    pub cost: AccessCost,
}

/// Cost units are microseconds of wall time, fitted with the `tiny` and `index_*` cells of
/// `a1_2_bench` (see the A5 results). Only their ratios matter.
///
/// Starting the workers of a parallel scan.
const SCAN_STARTUP: f64 = 50.0;
/// Reading one PAX leaf from the buffer pool, and the extra cost when it is not resident.
const LEAF_VISIT: f64 = 1.0;
const LEAF_MISS: f64 = 13.0;
/// Projected bytes per row that double the cost of a leaf visit.
const LEAF_ROW_BYTES: f64 = 100.0;
/// One index match: a tree descent, a visibility check and a key recheck, and the extra cost
/// when its leaf is not resident. Matches are fetched one at a time, in key order.
const ROW_FETCH: f64 = 1.0;
pub(crate) const FETCH_MISS: f64 = 70.0;
/// Share of the table left by `_row_id` bounds on one side, and on both.
const ROW_ID_OPEN_SHARE: f64 = 1.0 / 3.0;
const ROW_ID_CLOSED_SHARE: f64 = 0.1;

/// Estimated cost of reading a table through an index and by a PAX scan.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccessCost {
    pub matches: f64,
    pub table_rows: f64,
    pub index: f64,
    pub scan: f64,
}

impl AccessCost {
    /// `projected_bytes` is the fixed width of the scanned columns. `row_id_bounds` counts the
    /// `_row_id` bounds that narrow a PAX scan.
    #[doc(hidden)]
    pub fn new(
        matches: f64,
        stats: &TableStats,
        projected_bytes: usize,
        row_id_bounds: usize,
    ) -> Self {
        let missing = 1.0 - stats.cached_share;
        let share = match row_id_bounds {
            0 => 1.0,
            1 => ROW_ID_OPEN_SHARE,
            _ => ROW_ID_CLOSED_SHARE,
        };
        let visit = LEAF_VISIT * (1.0 + projected_bytes as f64 / LEAF_ROW_BYTES);
        Self {
            matches,
            table_rows: stats.est_rows,
            index: matches * (ROW_FETCH + missing * FETCH_MISS),
            scan: SCAN_STARTUP + stats.est_leaves * share * (visit + missing * LEAF_MISS),
        }
    }

    pub fn prefers_index(&self) -> bool {
        self.index <= self.scan
    }
}

impl fmt::Display for AccessCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "rows~{:.0}/{:.0}, index_cost={:.0}, scan_cost={:.0}",
            self.matches, self.table_rows, self.index, self.scan
        )
    }
}

/// Fixed ranking of index candidates: exact unique key, equality columns, both range bounds, any
/// range bound, unique index, fewer columns, lower id.
type ScanScore = (u8, usize, u8, u8, u8, usize, u32);

fn scan_score(index: &IndexDef, eq: usize, lower: bool, upper: bool) -> ScanScore {
    (
        u8::from(index.unique && eq == index.column_indices.len()),
        eq,
        u8::from(lower && upper),
        u8::from(lower || upper),
        u8::from(index.unique),
        usize::MAX - index.column_indices.len(),
        u32::MAX - index.index_id.0,
    )
}

/// A usable index, its fixed rank, and the entries its scan would visit when that is known.
struct IndexCandidate<P> {
    path: P,
    score: ScanScore,
    matches: Option<f64>,
}

/// The candidate to use, with the cost comparison that says whether it beats a PAX scan. If any
/// candidate has no estimate, the fixed ranking decides alone and no cost is returned, so the
/// same catalog always gives the same plan.
///
/// Between candidates, an estimate below one match counts as one.
fn pick_index<P>(
    candidates: Vec<IndexCandidate<P>>,
    stats: &TableStats,
    projected_bytes: usize,
    row_id_bounds: usize,
) -> Option<(P, Option<AccessCost>)> {
    let ranked = candidates.into_iter().map(|c| {
        let cost = c
            .matches
            .filter(|matches| matches.is_finite())
            .map(|matches| AccessCost::new(matches, stats, projected_bytes, row_id_bounds));
        (c.path, c.score, cost)
    });
    let ranked: Vec<_> = ranked.collect();
    if ranked.iter().any(|(_, _, cost)| cost.is_none()) {
        return ranked
            .into_iter()
            .max_by_key(|(_, score, _)| *score)
            .map(|(path, _, _)| (path, None));
    }
    // The table can grow while a prepared statement keeps its plan, so an estimate below one match
    // is no better than one. The ranking then decides, and nothing beats a complete unique key.
    // All candidates read the same table, so fewer matches also mean lower costs.
    ranked
        .into_iter()
        .min_by(|(_, a, cost_a), (_, b, cost_b)| {
            let matches =
                |cost: &Option<AccessCost>| cost.map_or(f64::INFINITY, |c| c.matches.max(1.0));
            (matches(cost_a).total_cmp(&matches(cost_b))).then_with(|| Reverse(a).cmp(&Reverse(b)))
        })
        .map(|(path, _, cost)| (path, cost))
}

/// Populate `Scan::row_id_range` and `Scan::index_hint` from `Scan::pushed_filters`.
pub fn extract_access_paths(graph: &mut PlanGraph, provider: &dyn TableStatsProvider) {
    let col_infos = graph.cols.clone();
    for node in &mut graph.nodes {
        let RelNode::Scan {
            table_id,
            cols,
            row_id_range,
            pushed_filters,
            index_hint,
            ..
        } = node
        else {
            continue;
        };

        // 1. Extract `_row_id` bounds if `_row_id` is scanned.
        let row_id_col = cols
            .iter()
            .find(|&&(tcr, _)| tcr == TableColRef::RowId)
            .map(|&(_, cid)| cid);

        let mut bounds = MirRowIdBounds::default();
        if let Some(rid_cid) = row_id_col {
            for f in pushed_filters.iter() {
                extract_row_id_bound(f, rid_cid, &mut bounds);
            }
        }
        if bounds.lower.is_some() || bounds.upper.is_some() {
            *row_id_range = Some(Box::new(bounds));
        } else {
            *row_id_range = None;
        }

        // 2. Skip secondary index selection if there's an exact `_row_id = <const/param>` point lookup.
        let has_exact_row_id =
            row_id_col.is_some_and(|rid_cid| has_exact_row_id_lookup(pushed_filters, rid_cid));
        if has_exact_row_id || pushed_filters.is_empty() {
            *index_hint = None;
            continue;
        }

        let Some(tstats) = provider.table_stats(*table_id) else {
            *index_hint = None;
            continue;
        };
        if tstats.indexes.is_empty() {
            *index_hint = None;
            continue;
        }

        // Build map from `ColId -> user_col_idx` for scanned user columns.
        let mut col_to_user: HashMap<ColId, usize> = HashMap::new();
        for &(tcr, cid) in cols.iter() {
            if let TableColRef::User(u) = tcr {
                col_to_user.insert(cid, u);
            }
        }

        let projected_bytes = cols
            .iter()
            .map(|&(_, cid)| estimate_type_bytes(col_infos[cid.0 as usize].data_type))
            .sum();
        let row_id_bounds = row_id_range.as_ref().map_or(0, |r| {
            usize::from(r.lower.is_some()) + usize::from(r.upper.is_some())
        });
        let candidates =
            index_candidates(&tstats, &col_to_user, pushed_filters, &col_infos, provider);
        *index_hint = pick_index(candidates, &tstats, projected_bytes, row_id_bounds)
            .map(|(path, cost)| Box::new(IndexAccessPath { cost, ..path }));
    }
}

pub fn has_exact_row_id_lookup(filters: &[MirExpr], rid_cid: ColId) -> bool {
    extract_row_id_point_lookup(filters, rid_cid).is_some()
}

pub fn extract_row_id_point_lookup(
    filters: &[MirExpr],
    rid_cid: ColId,
) -> Option<(MirExpr, Vec<MirExpr>)> {
    let mut found_idx = None;
    let mut found_expr = None;
    for (i, conj) in filters.iter().enumerate() {
        if let MirExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = conj
        {
            match (left.as_ref(), right.as_ref()) {
                (MirExpr::Col(c), rhs) if *c == rid_cid && !rhs.has_cols() && !rhs.has_udf() => {
                    found_idx = Some(i);
                    found_expr = Some(rhs.clone());
                    break;
                }
                (lhs, MirExpr::Col(c)) if *c == rid_cid && !lhs.has_cols() && !lhs.has_udf() => {
                    found_idx = Some(i);
                    found_expr = Some(lhs.clone());
                    break;
                }
                _ => {}
            }
        }
    }
    let idx = found_idx?;
    let residual: Vec<MirExpr> = filters
        .iter()
        .enumerate()
        .filter_map(|(i, e)| (i != idx).then_some(e.clone()))
        .collect();
    Some((found_expr.unwrap(), residual))
}

fn extract_row_id_bound(conj: &MirExpr, rid_cid: ColId, bounds: &mut MirRowIdBounds) {
    let MirExpr::Binary { left, op, right } = conj else {
        return;
    };
    let (effective_op, val_expr) = match (left.as_ref(), right.as_ref()) {
        (MirExpr::Col(c), rhs) if *c == rid_cid && !rhs.has_cols() && !rhs.has_udf() => {
            (*op, rhs.clone())
        }
        (lhs, MirExpr::Col(c)) if *c == rid_cid && !lhs.has_cols() && !lhs.has_udf() => {
            let flipped = match op {
                BinaryOp::Eq => BinaryOp::Eq,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::Le => BinaryOp::Ge,
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Ge => BinaryOp::Le,
                _ => return,
            };
            (flipped, lhs.clone())
        }
        _ => return,
    };
    match effective_op {
        BinaryOp::Eq => {
            bounds.lower = Some((val_expr.clone(), true));
            bounds.upper = Some((val_expr, true));
        }
        BinaryOp::Ge => bounds.lower = Some((val_expr, true)),
        BinaryOp::Gt => bounds.lower = Some((val_expr, false)),
        BinaryOp::Le => bounds.upper = Some((val_expr, true)),
        BinaryOp::Lt => bounds.upper = Some((val_expr, false)),
        _ => {}
    }
}

fn is_numeric_type(dt: DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

pub fn mir_expr_compatible_with_index_col(
    expr: &MirExpr,
    col_type: DataType,
    cols: &[ColInfo],
) -> bool {
    type_fits_index_col(expr.inferred_type(cols), col_type)
}

/// Whether an index over a column of `col_type` can look up a value of this type.
fn type_fits_index_col(value: Option<DataType>, col_type: DataType) -> bool {
    match value {
        None => true,
        Some(t) if t == col_type => true,
        Some(t) if is_numeric_type(t) && is_numeric_type(col_type) => true,
        Some(DataType::VarChar) if col_type == DataType::Timestamp => true,
        _ => false,
    }
}

/// The index for reading the rows of one table that match all `filters`, for `UPDATE` and `DELETE`.
/// Column `i` of the filters is column `i` of the table. The result compares its costs with reading
/// `projected_bytes` of each row, as [`extract_access_paths`] does for queries.
#[doc(hidden)]
pub fn pick_table_index(
    stats: &TableStats,
    filters: &[BoundExpr],
    projected_bytes: usize,
    row_id_bounds: usize,
    provider: &dyn TableStatsProvider,
) -> Option<IndexAccessPath<BoundExpr>> {
    if stats.indexes.is_empty() || filters.is_empty() {
        return None;
    }
    let columns = (0..stats.col_types.len()).map(|i| (ColId(i as u32), i));
    let candidates = index_candidates(stats, &columns.collect(), filters, &[], provider);
    let picked = pick_index(candidates, stats, projected_bytes, row_id_bounds);
    picked.map(|(path, cost)| IndexAccessPath { cost, ..path })
}

/// An expression in a filter whose values can become the key of an index: [`MirExpr`] in queries, and
/// [`BoundExpr`] in `UPDATE` and `DELETE`.
trait KeyExpr: Clone {
    /// The parts of a comparison of two expressions.
    fn as_binary(&self) -> Option<(&Self, BinaryOp, &Self)>;
    /// The parts of `expr BETWEEN low AND high`.
    fn as_between(&self) -> Option<[&Self; 3]>;
    fn as_column(&self) -> Option<ColId>;
    /// Whether the value is the same for all rows, and calls no native function.
    fn is_fixed(&self) -> bool;
    fn fits(&self, col_type: DataType, cols: &[ColInfo]) -> bool;
    /// A fixed value without columns.
    fn bind(&self, cols: &[ColInfo]) -> Option<BoundExpr>;
}

impl KeyExpr for MirExpr {
    fn as_binary(&self) -> Option<(&Self, BinaryOp, &Self)> {
        match self {
            MirExpr::Binary { left, op, right } => Some((left, *op, right)),
            _ => None,
        }
    }
    fn as_between(&self) -> Option<[&Self; 3]> {
        match self {
            MirExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => Some([expr, low, high]),
            _ => None,
        }
    }
    fn as_column(&self) -> Option<ColId> {
        match self {
            MirExpr::Col(col) => Some(*col),
            _ => None,
        }
    }
    fn is_fixed(&self) -> bool {
        !self.has_cols() && !self.has_udf()
    }
    fn fits(&self, col_type: DataType, cols: &[ColInfo]) -> bool {
        mir_expr_compatible_with_index_col(self, col_type, cols)
    }
    fn bind(&self, cols: &[ColInfo]) -> Option<BoundExpr> {
        self.to_bound_expr(&BTreeMap::new(), cols).ok()
    }
}

impl KeyExpr for BoundExpr {
    fn as_binary(&self) -> Option<(&Self, BinaryOp, &Self)> {
        match self {
            BoundExpr::Binary { left, op, right } => Some((left, *op, right)),
            _ => None,
        }
    }
    fn as_between(&self) -> Option<[&Self; 3]> {
        match self {
            BoundExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => Some([expr, low, high]),
            _ => None,
        }
    }
    fn as_column(&self) -> Option<ColId> {
        match self {
            BoundExpr::ColumnRef { index, .. } => Some(ColId(*index as u32)),
            _ => None,
        }
    }
    fn is_fixed(&self) -> bool {
        let mut fixed = true;
        self.visit_nodes(&mut |node| {
            fixed &= !matches!(node, BoundExpr::ColumnRef { .. } | BoundExpr::Udf { .. });
        });
        fixed
    }
    fn fits(&self, col_type: DataType, _cols: &[ColInfo]) -> bool {
        type_fits_index_col(self.inferred_type(), col_type)
    }
    fn bind(&self, _cols: &[ColInfo]) -> Option<BoundExpr> {
        Some(self.clone())
    }
}

/// Rows that match the conditions on the first columns of an index, for each index that has some and
/// an estimate for them.
pub(super) fn filter_matches(
    stats: &TableStats,
    col_to_user: &HashMap<ColId, usize>,
    filters: &[MirExpr],
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Vec<f64> {
    let candidates = index_candidates(stats, col_to_user, filters, col_infos, provider);
    candidates.into_iter().filter_map(|c| c.matches).collect()
}

/// Every index whose leading key columns are constrained by `filters`.
fn index_candidates<E: KeyExpr>(
    tstats: &TableStats,
    col_to_user: &HashMap<ColId, usize>,
    filters: &[E],
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Vec<IndexCandidate<IndexAccessPath<E>>> {
    let (indexes, col_types) = (&tstats.indexes, &tstats.col_types);
    let mut eq_map: HashMap<usize, E> = HashMap::new();
    let mut lower_map: HashMap<usize, (E, bool)> = HashMap::new();
    let mut upper_map: HashMap<usize, (E, bool)> = HashMap::new();
    // A column of the table, and whether the index can compare it with a value.
    let column = |expr: &E| col_to_user.get(&expr.as_column()?).copied();
    let fits = |value: &E, column: usize| value.fits(col_types[column], col_infos);

    for conj in filters {
        if let Some((left, op, right)) = conj.as_binary() {
            let (user_idx, eff_op, value) = match (column(left), column(right)) {
                (Some(user_idx), _) if right.is_fixed() => (user_idx, op, right),
                (_, Some(user_idx)) if left.is_fixed() => {
                    let flipped = match op {
                        BinaryOp::Eq => BinaryOp::Eq,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Le => BinaryOp::Ge,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Ge => BinaryOp::Le,
                        _ => continue,
                    };
                    (user_idx, flipped, left)
                }
                _ => continue,
            };
            if !fits(value, user_idx) {
                continue;
            }
            let value = || value.clone();
            match eff_op {
                BinaryOp::Eq => {
                    eq_map.entry(user_idx).or_insert_with(value);
                }
                BinaryOp::Ge | BinaryOp::Gt => {
                    let inclusive = eff_op == BinaryOp::Ge;
                    (lower_map.entry(user_idx)).or_insert_with(|| (value(), inclusive));
                }
                BinaryOp::Le | BinaryOp::Lt => {
                    let inclusive = eff_op == BinaryOp::Le;
                    (upper_map.entry(user_idx)).or_insert_with(|| (value(), inclusive));
                }
                _ => {}
            }
        } else if let Some([expr, low, high]) = conj.as_between()
            && let Some(user_idx) = column(expr)
            && low.is_fixed()
            && high.is_fixed()
        {
            if fits(low, user_idx) {
                (lower_map.entry(user_idx)).or_insert_with(|| (low.clone(), true));
            }
            if fits(high, user_idx) {
                (upper_map.entry(user_idx)).or_insert_with(|| (high.clone(), true));
            }
        }
    }

    let mut candidates = Vec::new();
    for idx in indexes {
        let mut eq_prefix = Vec::new();
        let mut key_col_types = Vec::new();
        for &col_idx in &idx.column_indices {
            if let Some(expr) = eq_map.get(&col_idx) {
                eq_prefix.push(expr.clone());
                key_col_types.push(col_types[col_idx]);
            } else {
                break;
            }
        }

        let mut range_lower = None;
        let mut range_upper = None;
        if eq_prefix.len() < idx.column_indices.len() {
            let next_col = idx.column_indices[eq_prefix.len()];
            range_lower = lower_map.get(&next_col).cloned();
            range_upper = upper_map.get(&next_col).cloned();
            if range_lower.is_some() || range_upper.is_some() {
                key_col_types.push(col_types[next_col]);
            }
        }

        if eq_prefix.is_empty() && range_lower.is_none() && range_upper.is_none() {
            continue;
        }

        let score = scan_score(
            idx,
            eq_prefix.len(),
            range_lower.is_some(),
            range_upper.is_some(),
        );
        let path = IndexAccessPath {
            index_id: idx.index_id,
            index_name: idx.name.clone(),
            is_unique: idx.unique,
            key_col_types,
            eq_prefix,
            range_lower,
            range_upper,
            cost: None,
        };
        candidates.push(IndexCandidate {
            matches: path_matches(idx, &path, col_infos, provider),
            path,
            score,
        });
    }
    candidates
}

fn path_matches<E: KeyExpr>(
    idx: &IndexDef,
    path: &IndexAccessPath<E>,
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let bind = |e: &E| e.bind(col_infos);
    let bind_range = |bound: &Option<(E, bool)>| -> Option<Option<(BoundExpr, bool)>> {
        match bound {
            None => Some(None),
            Some((e, inclusive)) => Some(Some((bind(e)?, *inclusive))),
        }
    };
    let eq_prefix = path
        .eq_prefix
        .iter()
        .map(bind)
        .collect::<Option<Vec<_>>>()?;
    let (lower, upper) = (
        bind_range(&path.range_lower)?,
        bind_range(&path.range_upper)?,
    );
    provider.index_matches(
        idx,
        &IndexProbe {
            key_col_types: &path.key_col_types,
            eq_prefix: &eq_prefix,
            range_lower: lower.as_ref(),
            range_upper: upper.as_ref(),
            is_lookup: false,
        },
    )
}

/// Select selective index-backed seed plans for every `RelNode::Scan` in `graph` whose
/// `pushed_filters` match an available index and beat a full PAX scan under `provider`.
///
/// Supports equality prefixes, bounded `IN (lit1, ...)` / `OR`-equality multi-probe lists
/// (up to [`MAX_SEED_IN_PROBES`] probes, covering row-level rights such as `space IN (...)`
/// combined with `list = 7`), and trailing range bounds (`>=`, `>`, `<=`, `<`, `BETWEEN`).
#[doc(hidden)]
pub fn extract_seed_index_plans(
    graph: &PlanGraph,
    provider: &dyn TableStatsProvider,
) -> HashMap<NodeId, SeedIndexPlan> {
    let mut plans = HashMap::new();
    let col_infos = &graph.cols;

    for (raw_id, node) in graph.nodes.iter().enumerate() {
        let RelNode::Scan {
            table_id,
            cols,
            pushed_filters,
            ..
        } = node
        else {
            continue;
        };
        if pushed_filters.is_empty() {
            continue;
        }
        let Some(tstats) = provider.table_stats(*table_id) else {
            continue;
        };
        if tstats.indexes.is_empty() {
            continue;
        }
        let mut col_to_user: HashMap<ColId, usize> = HashMap::new();
        for &(tcr, cid) in cols {
            if let TableColRef::User(u) = tcr {
                col_to_user.insert(cid, u);
            }
        }
        let projected_bytes: usize = cols
            .iter()
            .map(|&(_, cid)| estimate_type_bytes(col_infos[cid.0 as usize].data_type))
            .sum();

        if let Some(plan) = pick_seed_index_plan(
            &tstats,
            &col_to_user,
            pushed_filters,
            col_infos,
            projected_bytes,
            provider,
        ) {
            plans.insert(NodeId(raw_id as u32), plan);
        }
    }
    plans
}

fn is_const_index_expr(expr: &MirExpr, col_type: DataType, col_infos: &[ColInfo]) -> bool {
    !expr.has_cols()
        && !expr.has_udf()
        && !expr.has_params()
        && mir_expr_compatible_with_index_col(expr, col_type, col_infos)
}

/// Extract `col = const1 OR col = const2 ...` on a single user column into `(user_idx, values)`.
fn extract_or_eq_list(
    expr: &MirExpr,
    col_to_user: &HashMap<ColId, usize>,
    col_types: &[DataType],
    col_infos: &[ColInfo],
) -> Option<(usize, Vec<MirExpr>)> {
    let mut stack = vec![expr];
    let mut target_col: Option<usize> = None;
    let mut values = Vec::new();
    while let Some(cur) = stack.pop() {
        match cur {
            MirExpr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => {
                stack.push(right);
                stack.push(left);
            }
            MirExpr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } => {
                let (user_idx, val) = match (left.as_ref(), right.as_ref()) {
                    (MirExpr::Col(c), rhs) if col_to_user.contains_key(c) => (col_to_user[c], rhs),
                    (lhs, MirExpr::Col(c)) if col_to_user.contains_key(c) => (col_to_user[c], lhs),
                    _ => return None,
                };
                if let Some(prev) = target_col
                    && prev != user_idx
                {
                    return None;
                }
                if !is_const_index_expr(val, col_types[user_idx], col_infos) {
                    return None;
                }
                target_col = Some(user_idx);
                if values.len() >= MAX_SEED_IN_PROBES {
                    return None;
                }
                values.push(val.clone());
            }
            _ => return None,
        }
    }
    let user_idx = target_col?;
    (values.len() >= 2).then_some((user_idx, values))
}

fn dedup_mir_exprs(exprs: Vec<MirExpr>) -> Vec<MirExpr> {
    let mut out = Vec::with_capacity(exprs.len());
    for e in exprs {
        if !out.contains(&e) {
            out.push(e);
        }
    }
    out
}

fn pick_seed_index_plan(
    tstats: &TableStats,
    col_to_user: &HashMap<ColId, usize>,
    filters: &[MirExpr],
    col_infos: &[ColInfo],
    projected_bytes: usize,
    provider: &dyn TableStatsProvider,
) -> Option<SeedIndexPlan> {
    let col_types = &tstats.col_types;
    let mut eq_map: HashMap<usize, MirExpr> = HashMap::new();
    let mut in_map: HashMap<usize, Vec<MirExpr>> = HashMap::new();
    let mut lower_map: HashMap<usize, (MirExpr, bool)> = HashMap::new();
    let mut upper_map: HashMap<usize, (MirExpr, bool)> = HashMap::new();

    for conj in filters {
        match conj {
            MirExpr::Binary {
                op: BinaryOp::Or, ..
            } => {
                if let Some((user_idx, vals)) =
                    extract_or_eq_list(conj, col_to_user, col_types, col_infos)
                {
                    let vals = dedup_mir_exprs(vals);
                    if !vals.is_empty() && vals.len() <= MAX_SEED_IN_PROBES {
                        let replace = in_map
                            .get(&user_idx)
                            .is_none_or(|prev| vals.len() < prev.len());
                        if replace {
                            in_map.insert(user_idx, vals);
                        }
                    }
                }
            }
            MirExpr::Binary { left, op, right } => {
                let (user_idx, eff_op, val_expr) = match (left.as_ref(), right.as_ref()) {
                    (MirExpr::Col(c), rhs) if col_to_user.contains_key(c) => {
                        (col_to_user[c], *op, rhs)
                    }
                    (lhs, MirExpr::Col(c)) if col_to_user.contains_key(c) => {
                        let flipped = match op {
                            BinaryOp::Eq => BinaryOp::Eq,
                            BinaryOp::Lt => BinaryOp::Gt,
                            BinaryOp::Le => BinaryOp::Ge,
                            BinaryOp::Gt => BinaryOp::Lt,
                            BinaryOp::Ge => BinaryOp::Le,
                            _ => continue,
                        };
                        (col_to_user[c], flipped, lhs)
                    }
                    _ => continue,
                };
                let col_type = col_types[user_idx];
                if !is_const_index_expr(val_expr, col_type, col_infos) {
                    continue;
                }
                match eff_op {
                    BinaryOp::Eq => {
                        eq_map.entry(user_idx).or_insert_with(|| val_expr.clone());
                    }
                    BinaryOp::Ge => {
                        lower_map
                            .entry(user_idx)
                            .or_insert((val_expr.clone(), true));
                    }
                    BinaryOp::Gt => {
                        lower_map
                            .entry(user_idx)
                            .or_insert((val_expr.clone(), false));
                    }
                    BinaryOp::Le => {
                        upper_map
                            .entry(user_idx)
                            .or_insert((val_expr.clone(), true));
                    }
                    BinaryOp::Lt => {
                        upper_map
                            .entry(user_idx)
                            .or_insert((val_expr.clone(), false));
                    }
                    _ => {}
                }
            }
            MirExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if let MirExpr::Col(c) = expr.as_ref()
                    && let Some(&user_idx) = col_to_user.get(c)
                {
                    let col_type = col_types[user_idx];
                    if is_const_index_expr(low, col_type, col_infos) {
                        lower_map.entry(user_idx).or_insert(((**low).clone(), true));
                    }
                    if is_const_index_expr(high, col_type, col_infos) {
                        upper_map
                            .entry(user_idx)
                            .or_insert(((**high).clone(), true));
                    }
                }
            }
            MirExpr::InList {
                expr,
                list,
                negated: false,
            } => {
                if let MirExpr::Col(c) = expr.as_ref()
                    && let Some(&user_idx) = col_to_user.get(c)
                    && !list.is_empty()
                    && list.len() <= MAX_SEED_IN_PROBES
                {
                    let col_type = col_types[user_idx];
                    if list
                        .iter()
                        .all(|item| is_const_index_expr(item, col_type, col_infos))
                    {
                        let vals = dedup_mir_exprs(list.clone());
                        let replace = in_map
                            .get(&user_idx)
                            .is_none_or(|prev| vals.len() < prev.len());
                        if replace {
                            in_map.insert(user_idx, vals);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let empty_slots = BTreeMap::new();
    let bind = |e: &MirExpr| e.to_bound_expr(&empty_slots, col_infos).ok();
    let mut best: Option<(SeedIndexPlan, ScanScore)> = None;

    for idx in &tstats.indexes {
        let mut prefix_lists: Vec<Vec<BoundExpr>> = Vec::new();
        let mut key_col_types: Vec<DataType> = Vec::new();
        let mut total_probes: usize = 1;
        let mut single_eq_count: usize = 0;

        for &col_idx in &idx.column_indices {
            if let Some(expr) = eq_map.get(&col_idx) {
                let Some(bound) = bind(expr) else { break };
                prefix_lists.push(vec![bound]);
                key_col_types.push(col_types[col_idx]);
                single_eq_count += 1;
            } else if let Some(list) = in_map.get(&col_idx) {
                let Some(next_total) = total_probes.checked_mul(list.len()) else {
                    break;
                };
                if next_total > MAX_SEED_IN_PROBES {
                    break;
                }
                let Some(bound_list) = list.iter().map(bind).collect::<Option<Vec<_>>>() else {
                    break;
                };
                total_probes = next_total;
                prefix_lists.push(bound_list);
                key_col_types.push(col_types[col_idx]);
            } else {
                break;
            }
        }

        let mut range_lower = None;
        let mut range_upper = None;
        if prefix_lists.len() < idx.column_indices.len() {
            let next_col = idx.column_indices[prefix_lists.len()];
            if let Some((e, inc)) = lower_map.get(&next_col) {
                range_lower = bind(e).map(|b| (b, *inc));
            }
            if let Some((e, inc)) = upper_map.get(&next_col) {
                range_upper = bind(e).map(|b| (b, *inc));
            }
            if range_lower.is_some() || range_upper.is_some() {
                key_col_types.push(col_types[next_col]);
            }
        }

        if prefix_lists.is_empty() && range_lower.is_none() && range_upper.is_none() {
            continue;
        }

        // Expand bounded Cartesian product of equality/IN columns into concrete probes.
        let mut prefixes: Vec<Vec<BoundExpr>> = vec![Vec::with_capacity(prefix_lists.len())];
        for col_vals in &prefix_lists {
            let mut next = Vec::with_capacity(prefixes.len() * col_vals.len());
            for prefix in &prefixes {
                for val in col_vals {
                    let mut extended = prefix.clone();
                    extended.push(val.clone());
                    next.push(extended);
                }
            }
            prefixes = next;
        }

        let probes: Vec<SeedIndexProbe> = prefixes
            .into_iter()
            .map(|eq_prefix| SeedIndexProbe {
                eq_prefix,
                range_lower: range_lower.clone(),
                range_upper: range_upper.clone(),
            })
            .collect();

        let mut est_matches = 0.0f64;
        let mut all_estimated = true;
        for probe in &probes {
            let Some(m) = provider.index_matches(
                idx,
                &IndexProbe {
                    key_col_types: &key_col_types,
                    eq_prefix: &probe.eq_prefix,
                    range_lower: probe.range_lower.as_ref(),
                    range_upper: probe.range_upper.as_ref(),
                    is_lookup: false,
                },
            ) else {
                all_estimated = false;
                break;
            };
            if !m.is_finite() {
                all_estimated = false;
                break;
            }
            est_matches += m;
        }
        if !all_estimated {
            continue;
        }
        // Account for per-probe B+ tree descent overhead beyond the first probe.
        let effective_matches = est_matches + probes.len().saturating_sub(1) as f64;
        let cost = AccessCost::new(effective_matches, tstats, projected_bytes, 0);
        if !cost.prefers_index() {
            continue;
        }

        let score = scan_score(
            idx,
            single_eq_count,
            range_lower.is_some(),
            range_upper.is_some(),
        );
        let plan = SeedIndexPlan {
            index_id: idx.index_id,
            index_name: idx.name.clone(),
            key_col_types,
            probes,
            est_matches,
            cost,
        };
        let replace = match &best {
            None => true,
            Some((prev, prev_score)) => (plan.cost.index.total_cmp(&prev.cost.index))
                .then_with(|| Reverse(score).cmp(&Reverse(*prev_score)))
                .is_lt(),
        };
        if replace {
            best = Some((plan, score));
        }
    }

    best.map(|(plan, _)| plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::opt::stats::{StaticStatsProvider, TableStats};
    use crate::types::{IndexId, TableId, Value};

    #[test]
    fn extracts_row_id_bounds_and_best_index_path() {
        let mut g = PlanGraph::new();
        let c_id = g.mint_col("id", DataType::Int64, false);
        let c_dept = g.mint_col("dept", DataType::VarChar, false);
        let c_rid = g.mint_col("_row_id", DataType::UInt64, false);
        let scan = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "users".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), c_id),
                (TableColRef::User(1), c_dept),
                (TableColRef::RowId, c_rid),
            ],
            row_id_range: None,
            pushed_filters: vec![
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_rid)),
                    op: BinaryOp::Ge,
                    right: Box::new(MirExpr::Literal(Value::Int64(10))),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_id)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(42))),
                },
            ],
            index_hint: None,
        });
        g.root = scan;
        g.output_cols = vec![c_id];

        let mut provider = StaticStatsProvider::default();
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 1000.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 32,
                indexes: vec![
                    IndexDef {
                        index_id: IndexId(1),
                        table_id: TableId(1),
                        name: "users_pkey".into(),
                        column_indices: vec![0],
                        unique: true,
                        is_primary: true,
                    },
                    IndexDef {
                        index_id: IndexId(2),
                        table_id: TableId(1),
                        name: "idx_dept".into(),
                        column_indices: vec![1],
                        unique: false,
                        is_primary: false,
                    },
                ],
                col_types: vec![DataType::Int64, DataType::VarChar],
                col_nullable: vec![false, false],
            },
        );

        extract_access_paths(&mut g, &provider);
        let RelNode::Scan {
            row_id_range,
            index_hint,
            ..
        } = g.node(scan)
        else {
            unreachable!()
        };
        assert!(row_id_range.as_ref().is_some_and(|r| r.lower.is_some()));
        let idx = index_hint.as_ref().expect("should choose users_pkey");
        assert_eq!(idx.index_name, "users_pkey");
        assert_eq!(idx.eq_prefix.len(), 1);
    }

    #[test]
    fn extracts_row_id_lower_upper_and_exact_equality_skips_secondary_index() {
        let mut provider = StaticStatsProvider::default();
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 1000.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 16,
                indexes: vec![IndexDef {
                    index_id: IndexId(1),
                    table_id: TableId(1),
                    name: "idx_a".into(),
                    column_indices: vec![0],
                    unique: false,
                    is_primary: false,
                }],
                col_types: vec![DataType::Int64],
                col_nullable: vec![false],
            },
        );

        // Case A: `_row_id >= 10 AND _row_id < 50` (testing flipped `10 <= _row_id` as well)
        let mut g = PlanGraph::new();
        let c_a = g.mint_col("a", DataType::Int64, false);
        let c_rid = g.mint_col("_row_id", DataType::UInt64, false);
        let scan = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "t".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c_a), (TableColRef::RowId, c_rid)],
            row_id_range: None,
            pushed_filters: vec![
                MirExpr::Binary {
                    left: Box::new(MirExpr::Literal(Value::Int64(10))),
                    op: BinaryOp::Le,
                    right: Box::new(MirExpr::Col(c_rid)),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_rid)),
                    op: BinaryOp::Lt,
                    right: Box::new(MirExpr::Literal(Value::Int64(50))),
                },
            ],
            index_hint: None,
        });
        g.root = scan;
        g.output_cols = vec![c_a];

        extract_access_paths(&mut g, &provider);
        let RelNode::Scan {
            row_id_range,
            index_hint,
            ..
        } = g.node(scan)
        else {
            unreachable!()
        };
        let rr = row_id_range
            .as_ref()
            .expect("expected both lower and upper row_id bounds");
        assert_eq!(rr.lower, Some((MirExpr::Literal(Value::Int64(10)), true)));
        assert_eq!(rr.upper, Some((MirExpr::Literal(Value::Int64(50)), false)));
        assert!(index_hint.is_none());

        // Case B: `_row_id = 7 AND a = 1` sets inclusive [7, 7] bounds AND skips secondary index.
        let mut g2 = PlanGraph::new();
        let c_a2 = g2.mint_col("a", DataType::Int64, false);
        let c_rid2 = g2.mint_col("_row_id", DataType::UInt64, false);
        let scan2 = g2.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "t".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c_a2), (TableColRef::RowId, c_rid2)],
            row_id_range: None,
            pushed_filters: vec![
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_rid2)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(7))),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_a2)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(1))),
                },
            ],
            index_hint: None,
        });
        g2.root = scan2;
        g2.output_cols = vec![c_a2];

        extract_access_paths(&mut g2, &provider);
        let RelNode::Scan {
            row_id_range: rr2,
            index_hint: ih2,
            ..
        } = g2.node(scan2)
        else {
            unreachable!()
        };
        let rr2 = rr2.as_ref().expect("expected _row_id equality bounds");
        assert_eq!(rr2.lower, Some((MirExpr::Literal(Value::Int64(7)), true)));
        assert_eq!(rr2.upper, Some((MirExpr::Literal(Value::Int64(7)), true)));
        assert!(
            ih2.is_none(),
            "exact _row_id point lookup must suppress secondary index hint"
        );
    }

    #[test]
    fn extracts_composite_index_prefix_eq_range_and_handles_is_null_prefix_safely() {
        let mut provider = StaticStatsProvider::default();
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 10_000.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 24,
                indexes: vec![IndexDef {
                    index_id: IndexId(10),
                    table_id: TableId(1),
                    name: "idx_ab".into(),
                    column_indices: vec![0, 1],
                    unique: false,
                    is_primary: false,
                }],
                col_types: vec![DataType::Int64, DataType::Int64],
                col_nullable: vec![true, true],
            },
        );

        // Case A: `a = 1 AND b > 5 AND b <= 20` -> eq_prefix=[1], range_lower=(5, false), range_upper=(20, true)
        {
            let mut g = PlanGraph::new();
            let c_a = g.mint_col("a", DataType::Int64, true);
            let c_b = g.mint_col("b", DataType::Int64, true);
            let scan = g.add_node(RelNode::Scan {
                table_id: TableId(1),
                table_name: "t".into(),
                schema_version: 1,
                cols: vec![(TableColRef::User(0), c_a), (TableColRef::User(1), c_b)],
                row_id_range: None,
                pushed_filters: vec![
                    MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c_a)),
                        op: BinaryOp::Eq,
                        right: Box::new(MirExpr::Literal(Value::Int64(1))),
                    },
                    MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c_b)),
                        op: BinaryOp::Gt,
                        right: Box::new(MirExpr::Literal(Value::Int64(5))),
                    },
                    MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c_b)),
                        op: BinaryOp::Le,
                        right: Box::new(MirExpr::Literal(Value::Int64(20))),
                    },
                ],
                index_hint: None,
            });
            g.root = scan;
            g.output_cols = vec![c_a, c_b];

            extract_access_paths(&mut g, &provider);
            let RelNode::Scan { index_hint, .. } = g.node(scan) else {
                unreachable!()
            };
            let idx = index_hint.as_ref().expect("should choose composite idx_ab");
            assert_eq!(idx.index_name, "idx_ab");
            assert_eq!(idx.eq_prefix, vec![MirExpr::Literal(Value::Int64(1))]);
            assert_eq!(
                idx.range_lower,
                Some((MirExpr::Literal(Value::Int64(5)), false))
            );
            assert_eq!(
                idx.range_upper,
                Some((MirExpr::Literal(Value::Int64(20)), true))
            );
            assert_eq!(idx.key_col_types, vec![DataType::Int64, DataType::Int64]);
        }

        // Case B: `a IS NULL AND b = 5` must NOT produce an `eq_prefix` on `a` (since IndexScan
        // uses non-null SQL equality semantics via `coerce_index_eq_value`, falling back to table scan).
        {
            let mut g = PlanGraph::new();
            let c_a = g.mint_col("a", DataType::Int64, true);
            let c_b = g.mint_col("b", DataType::Int64, true);
            let scan = g.add_node(RelNode::Scan {
                table_id: TableId(1),
                table_name: "t".into(),
                schema_version: 1,
                cols: vec![(TableColRef::User(0), c_a), (TableColRef::User(1), c_b)],
                row_id_range: None,
                pushed_filters: vec![
                    MirExpr::IsNull(Box::new(MirExpr::Col(c_a))),
                    MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c_b)),
                        op: BinaryOp::Eq,
                        right: Box::new(MirExpr::Literal(Value::Int64(5))),
                    },
                ],
                index_hint: None,
            });
            g.root = scan;
            g.output_cols = vec![c_a, c_b];

            extract_access_paths(&mut g, &provider);
            let RelNode::Scan { index_hint, .. } = g.node(scan) else {
                unreachable!()
            };
            assert!(
                index_hint.is_none(),
                "IS NULL on leading index column must not emit an equality-prefix IndexScan"
            );
        }

        // Case C: `a = 1 AND b IS NULL` uses `a = 1` prefix only, leaving `b IS NULL` as residual.
        {
            let mut g = PlanGraph::new();
            let c_a = g.mint_col("a", DataType::Int64, true);
            let c_b = g.mint_col("b", DataType::Int64, true);
            let scan = g.add_node(RelNode::Scan {
                table_id: TableId(1),
                table_name: "t".into(),
                schema_version: 1,
                cols: vec![(TableColRef::User(0), c_a), (TableColRef::User(1), c_b)],
                row_id_range: None,
                pushed_filters: vec![
                    MirExpr::Binary {
                        left: Box::new(MirExpr::Col(c_a)),
                        op: BinaryOp::Eq,
                        right: Box::new(MirExpr::Literal(Value::Int64(1))),
                    },
                    MirExpr::IsNull(Box::new(MirExpr::Col(c_b))),
                ],
                index_hint: None,
            });
            g.root = scan;
            g.output_cols = vec![c_a, c_b];

            extract_access_paths(&mut g, &provider);
            let RelNode::Scan { index_hint, .. } = g.node(scan) else {
                unreachable!()
            };
            let idx = index_hint
                .as_ref()
                .expect("should match leading prefix a = 1");
            assert_eq!(idx.index_name, "idx_ab");
            assert_eq!(idx.eq_prefix, vec![MirExpr::Literal(Value::Int64(1))]);
            assert!(idx.range_lower.is_none());
            assert!(idx.range_upper.is_none());
        }
    }

    #[test]
    fn prefers_unique_pk_lookup_over_non_unique_composite_secondary_index() {
        let mut g = PlanGraph::new();
        let c_id = g.mint_col("id", DataType::Int64, false);
        let c_a = g.mint_col("a", DataType::Int64, false);
        let c_b = g.mint_col("b", DataType::Int64, false);
        let scan = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "items".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), c_id),
                (TableColRef::User(1), c_a),
                (TableColRef::User(2), c_b),
            ],
            row_id_range: None,
            pushed_filters: vec![
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_id)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(42))),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_a)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(1))),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_b)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(2))),
                },
            ],
            index_hint: None,
        });
        g.root = scan;
        g.output_cols = vec![c_id];

        let mut provider = StaticStatsProvider::default();
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 10_000.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 24,
                indexes: vec![
                    // Put non-unique 2-column index FIRST to ensure scoring (not ordering) selects PK.
                    IndexDef {
                        index_id: IndexId(1),
                        table_id: TableId(1),
                        name: "idx_ab".into(),
                        column_indices: vec![1, 2],
                        unique: false,
                        is_primary: false,
                    },
                    IndexDef {
                        index_id: IndexId(2),
                        table_id: TableId(1),
                        name: "items_pkey".into(),
                        column_indices: vec![0],
                        unique: true,
                        is_primary: true,
                    },
                ],
                col_types: vec![DataType::Int64, DataType::Int64, DataType::Int64],
                col_nullable: vec![false, false, false],
            },
        );

        extract_access_paths(&mut g, &provider);
        let RelNode::Scan { index_hint, .. } = g.node(scan) else {
            unreachable!()
        };
        let idx = index_hint.as_ref().expect("should select items_pkey");
        assert_eq!(idx.index_name, "items_pkey");
        assert!(idx.is_unique);
        assert_eq!(idx.eq_prefix, vec![MirExpr::Literal(Value::Int64(42))]);
    }

    struct FixedMatchProvider {
        tables: HashMap<TableId, TableStats>,
        per_probe_matches: f64,
    }

    impl TableStatsProvider for FixedMatchProvider {
        fn table_stats(&self, id: TableId) -> Option<TableStats> {
            self.tables.get(&id).cloned()
        }
        fn index_matches(&self, _index: &IndexDef, _probe: &IndexProbe<'_>) -> Option<f64> {
            Some(self.per_probe_matches)
        }
    }

    #[test]
    fn seed_index_plans_expand_in_list_and_or_equality_prefixes() {
        let mut g = PlanGraph::new();
        let c_space = g.mint_col("space", DataType::Int64, false);
        let c_list = g.mint_col("list", DataType::Int64, false);
        let c_ts = g.mint_col("ts", DataType::Int64, false);
        let scan_in = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "tasks".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), c_space),
                (TableColRef::User(1), c_list),
                (TableColRef::User(2), c_ts),
            ],
            row_id_range: None,
            pushed_filters: vec![
                MirExpr::InList {
                    expr: Box::new(MirExpr::Col(c_space)),
                    list: vec![
                        MirExpr::Literal(Value::Int64(1)),
                        MirExpr::Literal(Value::Int64(2)),
                        MirExpr::Literal(Value::Int64(3)),
                    ],
                    negated: false,
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_list)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(7))),
                },
                MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_ts)),
                    op: BinaryOp::Ge,
                    right: Box::new(MirExpr::Literal(Value::Int64(100))),
                },
            ],
            index_hint: None,
        });
        let scan_or = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "tasks".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), c_space),
                (TableColRef::User(1), c_list),
            ],
            row_id_range: None,
            pushed_filters: vec![MirExpr::Binary {
                left: Box::new(MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_space)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(10))),
                }),
                op: BinaryOp::Or,
                right: Box::new(MirExpr::Binary {
                    left: Box::new(MirExpr::Col(c_space)),
                    op: BinaryOp::Eq,
                    right: Box::new(MirExpr::Literal(Value::Int64(20))),
                }),
            }],
            index_hint: None,
        });
        g.root = scan_in;
        g.output_cols = vec![c_space];

        let mut tables = HashMap::new();
        tables.insert(
            TableId(1),
            TableStats {
                est_rows: 1_000_000.0,
                est_leaves: 2_000.0,
                cached_share: 0.5,
                avg_row_bytes: 32,
                indexes: vec![IndexDef {
                    index_id: IndexId(1),
                    table_id: TableId(1),
                    name: "idx_space_list_ts".into(),
                    column_indices: vec![0, 1, 2],
                    unique: false,
                    is_primary: false,
                }],
                col_types: vec![DataType::Int64, DataType::Int64, DataType::Int64],
                col_nullable: vec![false, false, false],
            },
        );

        let selective = FixedMatchProvider {
            tables: tables.clone(),
            per_probe_matches: 10.0,
        };
        let plans = extract_seed_index_plans(&g, &selective);
        let p_in = plans.get(&scan_in).expect("selective IN+EQ+range plan");
        assert_eq!(p_in.probes.len(), 3);
        assert_eq!(p_in.key_col_types.len(), 3);
        for probe in &p_in.probes {
            assert_eq!(probe.eq_prefix.len(), 2);
            assert!(probe.range_lower.is_some());
        }
        let p_or = plans.get(&scan_or).expect("selective OR plan");
        assert_eq!(p_or.probes.len(), 2);
        assert_eq!(p_or.key_col_types.len(), 1);

        // Non-selective index must fall back to full PAX scan.
        let unselective = FixedMatchProvider {
            tables,
            per_probe_matches: 500_000.0,
        };
        assert!(extract_seed_index_plans(&g, &unselective).is_empty());
    }

    fn index(id: u32, unique: bool, columns: usize) -> IndexDef {
        IndexDef {
            index_id: IndexId(id),
            table_id: TableId(1),
            name: format!("i{id}"),
            column_indices: (0..columns).collect(),
            unique,
            is_primary: false,
        }
    }

    /// FI-51: a table can grow while a prepared statement keeps its plan, so an estimate of no
    /// match must not beat a complete unique key.
    #[test]
    fn estimates_below_one_match_leave_the_choice_to_the_ranking() {
        let stats = TableStats {
            est_rows: 1.0,
            est_leaves: 1.0,
            cached_share: 1.0,
            avg_row_bytes: 16,
            indexes: Vec::new(),
            col_types: vec![DataType::Int64; 2],
            col_nullable: vec![false; 2],
        };
        // Index, known columns of its key, matches.
        let pick = |candidates: &[(&IndexDef, usize, f64)]| {
            let candidates = candidates
                .iter()
                .map(|&(index, eq, matches)| IndexCandidate {
                    path: index.index_id.0,
                    score: scan_score(index, eq, false, false),
                    matches: Some(matches),
                });
            let (path, cost) = pick_index(candidates.collect(), &stats, 16, 0).unwrap();
            (path, cost.unwrap().matches)
        };
        let unique = index(2, true, 2);
        let (narrow, wide) = (index(1, false, 2), index(3, false, 3));
        for (candidates, expected) in [
            ([(&narrow, 1, 0.0), (&unique, 2, 1.0)], (2, 1.0)),
            ([(&narrow, 1, 0.5), (&unique, 2, 1.0)], (2, 1.0)),
            // Without a complete unique key, more known columns win.
            ([(&narrow, 1, 0.0), (&wide, 2, 1.0)], (3, 1.0)),
            // Above one match, the estimates decide.
            ([(&narrow, 1, 2.0), (&wide, 2, 3.0)], (1, 2.0)),
        ] {
            let [a, b] = candidates;
            assert_eq!(pick(&[a, b]), expected);
            assert_eq!(pick(&[b, a]), expected);
        }
        // The estimate itself stays as it is.
        assert_eq!(pick(&[(&narrow, 1, 0.0)]), (1, 0.0));
    }
}
