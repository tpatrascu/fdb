//! Phase 4a: Access-path extraction on `RelNode::Scan` (`_row_id` range bounds and
//! secondary B+ tree index prefix/range selection).
//!
//! An index scan reads the tree, then fetches each matching row from a page of its own and
//! rechecks its visibility and key. A PAX scan reads every leaf of the projected columns. The
//! index wins only for few matches, so [`pick_index`] compares both costs. Without an estimate
//! it keeps the fixed ranking [`ScanScore`] and uses the best index.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use crate::sql::expr::{BinaryOp, BoundExpr, ScalarFunc, UnaryOp};
use crate::sql::index_keys::{IndexKeys, IndexOrder, IndexPart, KeyColumn, MAX_KEY_RANGES};
use crate::sql::ir::{
    ColId, ColInfo, IndexAccessPath, MirExpr, MirRowIdBounds, NodeId, PlanGraph, RelNode,
    TableColRef,
};
use crate::sql::opt::rewrite::is_infallible_pred;
use crate::sql::opt::stats::{
    IndexProbe, PlanRule, TableStats, TableStatsProvider, estimate_type_bytes,
};
use crate::types::{DataType, IndexDef, IndexId};

/// Ephemeral index-backed scan plan selected for one `RelNode::Scan` during materialized view
/// bootstrap. Never persisted in the circuit so dropping an index never invalidates a view.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct SeedIndexPlan {
    pub index_id: IndexId,
    pub keys: IndexKeys<BoundExpr>,
    /// The view also needs the rows that are found with one of these.
    pub also: Vec<IndexPart<BoundExpr>>,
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
/// Finding the start of each range after the first one.
const NEXT_RANGE: f64 = 1.0;
/// Ranges that are assumed for an array whose length is not known.
const ARRAY_RANGES: usize = 10;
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

    /// The cost if the matches are in several ranges of the index.
    #[doc(hidden)]
    pub fn with_ranges(self, count: usize) -> Self {
        Self {
            index: self.index + count.saturating_sub(1) as f64 * NEXT_RANGE,
            ..self
        }
    }

    /// With more matches than this, reading the table is cheaper.
    #[doc(hidden)]
    pub fn most_matches(&self) -> usize {
        let one = (self.index / self.matches.max(1.0)).max(1.0);
        ((self.scan / one) as usize).max(1000)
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
struct IndexCandidate<E> {
    path: IndexAccessPath<E>,
    score: ScanScore,
    matches: Option<f64>,
}

impl<E> IndexCandidate<E> {
    fn cost(
        &self,
        stats: &TableStats,
        projected_bytes: usize,
        row_id_bounds: usize,
    ) -> Option<AccessCost> {
        let matches = self.matches.filter(|matches| matches.is_finite())?;
        let cost = AccessCost::new(matches, stats, projected_bytes, row_id_bounds);
        let ranges = self
            .path
            .all_keys()
            .map(|keys| keys.count().unwrap_or(ARRAY_RANGES));
        Some(cost.with_ranges(ranges.sum()))
    }
}

/// The candidate to use, with the cost comparison that says whether it beats a PAX scan. If any
/// candidate has no estimate, the fixed ranking decides alone and no cost is returned, so the
/// same catalog always gives the same plan.
///
/// Between candidates, an estimate below one match counts as one.
fn pick_index<E>(
    candidates: Vec<IndexCandidate<E>>,
    stats: &TableStats,
    projected_bytes: usize,
    row_id_bounds: usize,
) -> Option<IndexAccessPath<E>> {
    let ranked = candidates.into_iter().map(|c| {
        let cost = c.cost(stats, projected_bytes, row_id_bounds);
        (IndexAccessPath { cost, ..c.path }, c.score)
    });
    let ranked: Vec<_> = ranked.collect();
    if ranked.iter().any(|(path, _)| path.cost.is_none()) {
        let best = ranked.into_iter().max_by_key(|(_, score)| *score);
        return best.map(|(path, _)| IndexAccessPath { cost: None, ..path });
    }
    // The table can grow while a prepared statement keeps its plan, so an estimate below one match
    // is no better than one. The ranking then decides, and nothing beats a complete unique key.
    // All candidates read the same table, so fewer matches also mean lower costs.
    ranked
        .into_iter()
        .min_by(|(a, score_a), (b, score_b)| {
            let matches = |path: &IndexAccessPath<E>| {
                (path.cost).map_or(f64::INFINITY, |cost| cost.matches.max(1.0))
            };
            (matches(a).total_cmp(&matches(b))).then_with(|| score_b.cmp(score_a))
        })
        .map(|(path, _)| path)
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
        *index_hint = pick_index(candidates, &tstats, projected_bytes, row_id_bounds).map(Box::new);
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

fn array_type_fits_index_col(array: Option<DataType>, col_type: DataType) -> bool {
    match array {
        None => true,
        Some(array) => {
            (array.element_type()).is_some_and(|value| type_fits_index_col(Some(value), col_type))
        }
    }
}

/// The index for reading the rows of one table that match all `filters`, for `UPDATE` and `DELETE`.
/// Column `i` of the filters is column `i` of the table, for the `columns` that the table had when they
/// were bound. The next number is `_row_id` there, but may already be a new column in `stats`. The result
/// compares its costs with reading `projected_bytes` of each row, as [`extract_access_paths`] does for
/// queries.
#[doc(hidden)]
pub fn pick_table_index(
    stats: &TableStats,
    columns: usize,
    filters: &[BoundExpr],
    projected_bytes: usize,
    row_id_bounds: usize,
    provider: &dyn TableStatsProvider,
) -> Option<IndexAccessPath<BoundExpr>> {
    if stats.indexes.is_empty() || filters.is_empty() {
        return None;
    }
    let columns = (0..columns.min(stats.col_types.len())).map(|i| (ColId(i as u32), i));
    let filters: Vec<BoundExpr> = filters.iter().map(simplified).collect();
    let candidates = index_candidates(stats, &columns.collect(), &filters, &[], provider);
    pick_index(candidates, stats, projected_bytes, row_id_bounds)
}

/// The same condition in the form in which an index can use it. Queries get theirs from
/// [`rewrite`](super::rewrite).
fn simplified(condition: &BoundExpr) -> BoundExpr {
    let binary = |left: &BoundExpr, op, right: &BoundExpr| BoundExpr::Binary {
        left: Box::new(left.clone()),
        op,
        right: Box::new(right.clone()),
    };
    match condition {
        BoundExpr::Unary {
            op: UnaryOp::Not,
            expr,
        } => match expr.as_ref() {
            BoundExpr::Binary { left, op, right } => match op.negated() {
                Some(op) => binary(left, op, right),
                None => condition.clone(),
            },
            BoundExpr::IsNull(expr) => BoundExpr::IsNotNull(expr.clone()),
            BoundExpr::IsNotNull(expr) => BoundExpr::IsNull(expr.clone()),
            _ => condition.clone(),
        },
        BoundExpr::InList {
            expr,
            list,
            negated: false,
        } if list.len() == 1 => binary(expr, BinaryOp::Eq, &list[0]),
        _ => condition.clone(),
    }
}

/// An expression in a filter whose values can become the key of an index: [`MirExpr`] in queries, and
/// [`BoundExpr`] in `UPDATE` and `DELETE`.
trait KeyExpr: Clone {
    /// The parts of a comparison of two expressions.
    fn as_binary(&self) -> Option<(&Self, BinaryOp, &Self)>;
    /// The parts of `expr BETWEEN low AND high`.
    fn as_between(&self) -> Option<[&Self; 3]>;
    /// The parts of `expr IN (list)`.
    fn as_in(&self) -> Option<(&Self, &[Self])>;
    /// The parts of `expr = ANY(array)`.
    fn as_any(&self) -> Option<(&Self, &Self)>;
    /// The parts of `expr LIKE pattern`.
    fn as_like(&self) -> Option<(&Self, &Self)>;
    /// The operand of `expr IS NULL`.
    fn as_is_null(&self) -> Option<&Self>;
    /// The operand of `expr IS NOT NULL`.
    fn as_is_not_null(&self) -> Option<&Self>;
    /// Unlike `==` of values, this tells 0.0 from -0.0.
    fn is_same(&self, other: &Self) -> bool;
    fn as_column(&self) -> Option<ColId>;
    /// Whether the value is the same for all rows, and calls no native function.
    fn is_fixed(&self) -> bool;
    fn fits(&self, col_type: DataType, cols: &[ColInfo]) -> bool;
    /// The same for the values of an array.
    fn array_fits(&self, col_type: DataType, cols: &[ColInfo]) -> bool;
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
    fn as_in(&self) -> Option<(&Self, &[Self])> {
        match self {
            MirExpr::InList {
                expr,
                list,
                negated: false,
            } => Some((expr, list)),
            _ => None,
        }
    }
    fn as_any(&self) -> Option<(&Self, &Self)> {
        match self {
            MirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAny(BinaryOp::Eq),
                args,
            } => Some((args.first()?, args.get(1)?)),
            _ => None,
        }
    }
    fn as_like(&self) -> Option<(&Self, &Self)> {
        match self {
            MirExpr::Like {
                expr,
                pattern,
                negated: false,
                case_insensitive: false,
            } => Some((expr, pattern)),
            _ => None,
        }
    }
    fn as_is_null(&self) -> Option<&Self> {
        match self {
            MirExpr::IsNull(expr) => Some(expr),
            _ => None,
        }
    }
    fn as_is_not_null(&self) -> Option<&Self> {
        match self {
            MirExpr::IsNotNull(expr) => Some(expr),
            _ => None,
        }
    }
    fn is_same(&self, other: &Self) -> bool {
        self == other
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
    fn array_fits(&self, col_type: DataType, cols: &[ColInfo]) -> bool {
        array_type_fits_index_col(self.inferred_type(cols), col_type)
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
    fn as_in(&self) -> Option<(&Self, &[Self])> {
        match self {
            BoundExpr::InList {
                expr,
                list,
                negated: false,
            } => Some((expr, list)),
            _ => None,
        }
    }
    fn as_any(&self) -> Option<(&Self, &Self)> {
        match self {
            BoundExpr::ScalarFunc {
                func: ScalarFunc::ArrayAny(BinaryOp::Eq),
                args,
            } => Some((args.first()?, args.get(1)?)),
            _ => None,
        }
    }
    fn as_like(&self) -> Option<(&Self, &Self)> {
        match self {
            BoundExpr::Like {
                expr,
                pattern,
                negated: false,
                case_insensitive: false,
            } => Some((expr, pattern)),
            _ => None,
        }
    }
    fn as_is_null(&self) -> Option<&Self> {
        match self {
            BoundExpr::IsNull(expr) => Some(expr),
            _ => None,
        }
    }
    fn as_is_not_null(&self) -> Option<&Self> {
        match self {
            BoundExpr::IsNotNull(expr) => Some(expr),
            _ => None,
        }
    }
    fn is_same(&self, other: &Self) -> bool {
        // `Debug` shows the sign of zero.
        self == other && format!("{self:?}") == format!("{other:?}")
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
    fn array_fits(&self, col_type: DataType, _cols: &[ColInfo]) -> bool {
        array_type_fits_index_col(self.inferred_type(), col_type)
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

/// What the filters say about each column of a table, as far as an index can use it. Of several
/// conditions of the same kind, the first one counts.
struct KeyConditions<E> {
    values: HashMap<usize, KeyColumn<E>>,
    lower: HashMap<usize, (E, bool)>,
    upper: HashMap<usize, (E, bool)>,
    like: HashMap<usize, E>,
}

/// The operands of a chain of `op`, or only `expr`.
fn operands<E: KeyExpr>(expr: &E, op: BinaryOp) -> Vec<&E> {
    let mut found = Vec::new();
    let mut open = vec![expr];
    while let Some(expr) = open.pop() {
        match expr.as_binary() {
            Some((left, of, right)) if of == op => open.extend([right, left]),
            _ => found.push(expr),
        }
    }
    found
}

/// The columns of a table, and whether an index can compare them with a value.
struct TableColumns<'a> {
    col_to_user: &'a HashMap<ColId, usize>,
    types: &'a [DataType],
    infos: &'a [ColInfo],
}

impl TableColumns<'_> {
    fn number<E: KeyExpr>(&self, expr: &E) -> Option<usize> {
        self.col_to_user.get(&expr.as_column()?).copied()
    }

    fn can_look_up<E: KeyExpr>(&self, column: usize, value: &E) -> bool {
        value.is_fixed() && value.fits(self.types[column], self.infos)
    }

    /// A comparison with the column on the left side.
    fn comparison<'e, E: KeyExpr>(&self, expr: &'e E) -> Option<(usize, BinaryOp, &'e E)> {
        let (left, op, right) = expr.as_binary()?;
        let (column, op, value) = match (self.number(left), self.number(right)) {
            (Some(column), _) if right.is_fixed() => (column, op, right),
            (_, Some(column)) => {
                let flipped = match op {
                    BinaryOp::Eq => BinaryOp::Eq,
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::Le => BinaryOp::Ge,
                    BinaryOp::Gt => BinaryOp::Lt,
                    BinaryOp::Ge => BinaryOp::Le,
                    _ => return None,
                };
                (column, flipped, left)
            }
            _ => return None,
        };
        self.can_look_up(column, value)
            .then_some((column, op, value))
    }

    /// The column and its values in `column IN (…)`, or in several `=` and `IN` that are joined by
    /// `OR`.
    fn list<E: KeyExpr>(&self, expr: &E) -> Option<(usize, Vec<E>)> {
        let mut found = None;
        let mut values = Vec::new();
        let mut open = vec![expr];
        while let Some(expr) = open.pop() {
            let (column, more) = if let Some((left, BinaryOp::Or, right)) = expr.as_binary() {
                open.extend([right, left]);
                continue;
            } else if let Some((expr, list)) = expr.as_in() {
                let column = self.number(expr)?;
                let fits = list.iter().all(|value| self.can_look_up(column, value));
                (column, fits.then_some(list)?)
            } else {
                let (column, op, value) = self.comparison(expr)?;
                (
                    column,
                    (op == BinaryOp::Eq).then_some(std::slice::from_ref(value))?,
                )
            };
            if *found.get_or_insert(column) != column {
                return None;
            }
            values.extend_from_slice(more);
            if values.len() > MAX_KEY_RANGES {
                return None;
            }
        }
        Some((found?, values))
    }

    /// Whether `filter` only has conditions that an index could apply to some column, joined by `AND`
    /// and `OR`. They cannot fail, and a scan of the table evaluates them before all others. So the
    /// errors of the others do not depend on the choice of an index. That could tell a user
    /// something about rows that it cannot see.
    fn cannot_fail<E: KeyExpr>(&self, filter: &E) -> bool {
        let mut open = vec![filter];
        while let Some(expr) = open.pop() {
            if let Some((left, BinaryOp::And | BinaryOp::Or, right)) = expr.as_binary() {
                open.extend([right, left]);
                continue;
            }
            let column = |expr: Option<&E>| expr.and_then(|expr| self.number(expr));
            let like = || {
                let (expr, pattern) = expr.as_like()?;
                let column = self.number(expr)?;
                Some(self.types[column] == DataType::VarChar && self.can_look_up(column, pattern))
            };
            let any = || {
                let (expr, array) = expr.as_any()?;
                let column = self.number(expr)?;
                Some(array.is_fixed() && array.array_fits(self.types[column], self.infos))
            };
            let can_apply = self.comparison(expr).is_some()
                || expr.as_in().is_some() && self.list(expr).is_some()
                || column(expr.as_is_null()).is_some()
                || column(expr.as_is_not_null()).is_some()
                || like().unwrap_or(false)
                || any().unwrap_or(false);
            if !can_apply {
                return false;
            }
        }
        true
    }

    /// The bound that `a < 1 OR (a = 1 AND b < 2)` sets for `a`, which is `a <= 1`. The binder makes
    /// that of `(a, b) < (1, 2)`.
    fn bound_of_rows<E: KeyExpr>(&self, expr: &E) -> Option<(usize, BinaryOp, E)> {
        const MOST_PARTS: usize = 16;
        let parts = operands(expr, BinaryOp::Or);
        if !(2..=MOST_PARTS).contains(&parts.len()) || !self.cannot_fail(expr) {
            return None;
        }
        let comparisons = |part| {
            let conditions = operands(part, BinaryOp::And).into_iter();
            conditions.filter_map(|condition| self.comparison(condition))
        };
        let parts: Vec<Vec<_>> = (parts.into_iter())
            .map(|p| comparisons(p).collect())
            .collect();
        parts.iter().flatten().find_map(|&(column, op, value)| {
            let (strict, inclusive) = match op {
                BinaryOp::Lt | BinaryOp::Le => (BinaryOp::Lt, BinaryOp::Le),
                BinaryOp::Gt | BinaryOp::Ge => (BinaryOp::Gt, BinaryOp::Ge),
                _ => return None,
            };
            let mut bound = strict;
            for part in &parts {
                let (_, op, _) = part.iter().find(|(other, op, same)| {
                    *other == column
                        && [strict, inclusive, BinaryOp::Eq].contains(op)
                        && value.is_same(same)
                })?;
                if *op != strict {
                    bound = inclusive;
                }
            }
            Some((column, bound, value.clone()))
        })
    }
}

impl<E: KeyExpr> KeyConditions<E> {
    fn new(filters: &[E], table: &TableColumns<'_>, provider: &dyn TableStatsProvider) -> Self {
        let mut found = Self {
            values: HashMap::new(),
            lower: HashMap::new(),
            upper: HashMap::new(),
            like: HashMap::new(),
        };
        let uses = |rule| !provider.is_off(rule);
        for filter in filters {
            if let Some((column, op, value)) = table.comparison(filter) {
                match op {
                    BinaryOp::Eq => found.add_values(column, KeyColumn::Is(value.clone())),
                    _ => found.add_bound(column, op, value),
                }
            } else if let Some([expr, low, high]) = filter.as_between()
                && let Some(column) = table.number(expr)
                && low.is_fixed()
                && high.is_fixed()
            {
                if table.can_look_up(column, low) {
                    (found.lower.entry(column)).or_insert_with(|| (low.clone(), true));
                }
                if table.can_look_up(column, high) {
                    (found.upper.entry(column)).or_insert_with(|| (high.clone(), true));
                }
            } else if let Some(expr) = filter.as_is_null() {
                if let Some(column) = table.number(expr)
                    && uses(PlanRule::IsNull)
                {
                    found.add_values(column, KeyColumn::Null);
                }
            } else if let Some((expr, pattern)) = filter.as_like() {
                if let Some(column) = table.number(expr)
                    && table.types[column] == DataType::VarChar
                    && table.can_look_up(column, pattern)
                    && uses(PlanRule::TextStart)
                {
                    (found.like.entry(column)).or_insert_with(|| pattern.clone());
                }
            } else if uses(PlanRule::RowComparison)
                && let Some((column, op, value)) = table.bound_of_rows(filter)
            {
                found.add_bound(column, op, &value);
            } else if !uses(PlanRule::SeveralRanges) {
            } else if let Some((column, values)) = table.list(filter) {
                found.add_values(column, KeyColumn::In(values));
            } else if let Some((expr, array)) = filter.as_any()
                && let Some(column) = table.number(expr)
                && array.is_fixed()
                && array.array_fits(table.types[column], table.infos)
            {
                found.add_values(column, KeyColumn::Any(array.clone()));
            }
        }
        found
    }

    fn add_bound(&mut self, column: usize, op: BinaryOp, value: &E) {
        let (bounds, inclusive) = match op {
            BinaryOp::Ge | BinaryOp::Gt => (&mut self.lower, op == BinaryOp::Ge),
            BinaryOp::Le | BinaryOp::Lt => (&mut self.upper, op == BinaryOp::Le),
            _ => return,
        };
        (bounds.entry(column)).or_insert_with(|| (value.clone(), inclusive));
    }

    /// Keep what leaves fewer ranges.
    fn add_values(&mut self, column: usize, values: KeyColumn<E>) {
        let ranges = |values: &KeyColumn<E>| match values {
            KeyColumn::Is(_) | KeyColumn::Null => 0,
            KeyColumn::In(values) => values.len(),
            KeyColumn::Any(_) => usize::MAX,
        };
        let known = self.values.get(&column);
        if known.is_none_or(|known| ranges(&values) < ranges(known)) {
            self.values.insert(column, values);
        }
    }

    /// What an index over `columns` can use. `None` if that is nothing.
    fn keys(&self, columns: &[usize], types: &[DataType]) -> Option<IndexKeys<E>> {
        let mut keys = IndexKeys::new(Vec::new(), Vec::new());
        for &column in columns {
            let Some(values) = self.values.get(&column) else {
                keys.like = self.like.get(&column).cloned();
                if keys.like.is_none() {
                    keys.lower = self.lower.get(&column).cloned();
                    keys.upper = self.upper.get(&column).cloned();
                }
                if keys.has_range() {
                    keys.types.push(types[column]);
                }
                break;
            };
            keys.columns.push(values.clone());
            // Only one array, because the number of its values is not known.
            let arrays = keys
                .columns
                .iter()
                .filter(|c| matches!(c, KeyColumn::Any(_)));
            if arrays.count() > 1 || keys.count().is_some_and(|count| count > MAX_KEY_RANGES) {
                keys.columns.pop();
                break;
            }
            keys.types.push(types[column]);
        }
        (!keys.types.is_empty()).then_some(keys)
    }
}

/// Every index whose leading key columns are constrained by `filters`.
fn index_candidates<E: KeyExpr>(
    tstats: &TableStats,
    col_to_user: &HashMap<ColId, usize>,
    filters: &[E],
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Vec<IndexCandidate<E>> {
    let table = TableColumns {
        col_to_user,
        types: &tstats.col_types,
        infos: col_infos,
    };
    let conditions = KeyConditions::new(filters, &table, provider);
    let candidates = tstats.indexes.iter().filter_map(|index| {
        let keys = conditions.keys(&index.column_indices, table.types)?;
        let single = (keys.columns.iter()).filter(|column| matches!(column, KeyColumn::Is(_)));
        let score = scan_score(
            index,
            single.count(),
            keys.lower.is_some() || keys.like.is_some(),
            keys.upper.is_some() || keys.like.is_some(),
        );
        Some(IndexCandidate {
            matches: key_matches(index, &keys, col_infos, provider),
            path: IndexAccessPath {
                index_id: index.index_id,
                index_name: index.name.clone(),
                is_unique: index.unique,
                keys,
                also: Vec::new(),
                order: None,
                cost: None,
            },
            score,
        })
    });
    let mut candidates: Vec<_> = candidates.collect();
    if !provider.is_off(PlanRule::SeveralIndexes) {
        let unions = (0..filters.len())
            .filter(|&at| table.list(&filters[at]).is_none())
            .filter_map(|at| union_candidate(tstats, &table, filters, at, provider))
            .take(MOST_UNIONS);
        candidates.extend(unions);
    }
    candidates
}

/// A plain column of an `ORDER BY`.
#[derive(Debug, Clone, Copy)]
pub(super) struct OrderColumn {
    pub(super) column: ColId,
    pub(super) asc: bool,
    pub(super) nulls_first: bool,
    /// A filter removes the rows that are `NULL` in it.
    pub(super) not_null: bool,
}

/// An index that has the rows of a scan in the order of the first columns of an `ORDER BY`.
pub(super) struct OrderedIndex {
    pub(super) path: IndexAccessPath,
    /// How many of the columns.
    pub(super) sorted: usize,
    /// Entries in the ranges that the filters leave.
    pub(super) matches: f64,
    /// Entries that are equal in the sorted columns. 0 if all are sorted.
    pub(super) group: f64,
}

/// The columns of the table that `scan` reads, by their id.
fn user_columns(cols: &[(TableColRef, ColId)]) -> HashMap<ColId, usize> {
    let user = |&(place, id): &(TableColRef, ColId)| match place {
        TableColRef::User(number) => Some((id, number)),
        TableColRef::RowId => None,
    };
    cols.iter().filter_map(user).collect()
}

/// Whether no filter of a scan can fail for any row.
pub(super) fn filters_cannot_fail(graph: &PlanGraph, scan: NodeId) -> bool {
    let RelNode::Scan {
        cols,
        pushed_filters,
        ..
    } = graph.node(scan)
    else {
        return false;
    };
    let columns = user_columns(cols);
    // The types by the number of the column in the table.
    let count = columns.values().max().map_or(0, |last| last + 1);
    let mut types = vec![DataType::Int64; count];
    for (id, &number) in &columns {
        types[number] = graph.col_info(*id).data_type;
    }
    let table = TableColumns {
        col_to_user: &columns,
        types: &types,
        infos: &graph.cols,
    };
    (pushed_filters.iter())
        .all(|filter| table.cannot_fail(filter) || is_infallible_pred(filter, &graph.cols))
}

/// The indexes that `scan` can read for `order`, forwards or backwards.
///
/// An index over `(space, created)` fits `space = 1 ORDER BY created`, and also `space IN (1, 2)`,
/// where two ranges are merged. Forwards is `ASC NULLS LAST` and backwards is `DESC NULLS FIRST`.
pub(super) fn ordered_indexes(
    graph: &PlanGraph,
    scan: NodeId,
    order: &[OrderColumn],
    provider: &dyn TableStatsProvider,
) -> Vec<OrderedIndex> {
    let RelNode::Scan {
        table_id,
        cols,
        pushed_filters,
        ..
    } = graph.node(scan)
    else {
        return Vec::new();
    };
    let Some(tstats) = provider.table_stats(*table_id) else {
        return Vec::new();
    };
    let columns = user_columns(cols);
    let table = TableColumns {
        col_to_user: &columns,
        types: &tstats.col_types,
        infos: &graph.cols,
    };
    let conditions = KeyConditions::new(pushed_filters, &table, provider);
    let found = tstats.indexes.iter().filter_map(|index| {
        let parts = &index.column_indices;
        let mut keys = (conditions.keys(parts, table.types))
            .unwrap_or_else(|| IndexKeys::new(Vec::new(), Vec::new()));
        let has_one_value = |column: &usize| {
            let values = conditions.values.get(column);
            matches!(values, Some(KeyColumn::Is(_) | KeyColumn::Null))
        };
        let mut sorted = 0;
        let mut after = 0;
        let mut reverse = None;
        // The part of the index that comes next in the order.
        let mut next: Option<usize> = None;
        for by in order {
            let Some(column) = columns.get(&by.column) else {
                break;
            };
            // All rows are equal in it.
            if has_one_value(column) {
                sorted += 1;
                continue;
            }
            let place = match next {
                None => {
                    let place = parts.iter().position(|part| part == column)?;
                    if place > keys.columns.len() {
                        return None;
                    }
                    let is_list = |part: &KeyColumn<MirExpr>| {
                        matches!(part, KeyColumn::In(_) | KeyColumn::Any(_))
                    };
                    if keys.columns[..place].iter().any(is_list) {
                        after = place;
                    }
                    let is_nullable = graph.col_info(by.column).nullable;
                    if by.not_null && is_nullable && place == keys.columns.len() {
                        keys.not_null = !keys.has_range();
                    }
                    place
                }
                Some(mut place) => {
                    while parts
                        .get(place)
                        .is_some_and(|part| part != column && has_one_value(part))
                    {
                        place += 1;
                    }
                    if parts.get(place) != Some(column) {
                        break;
                    }
                    place
                }
            };
            let info = graph.col_info(by.column);
            if info.nullable && !by.not_null && by.asc == by.nulls_first {
                break;
            }
            if *reverse.get_or_insert(!by.asc) == by.asc {
                break;
            }
            next = Some(place + 1);
            sorted += 1;
        }
        // Without any column of the index, its order does not matter.
        let used = next?;
        let matches = match keys.types.is_empty() && !keys.not_null {
            true => tstats.est_rows,
            false => key_matches(index, &keys, &graph.cols, provider)?,
        };
        let group = match sorted == order.len() {
            true => 0.0,
            false => equal_entries(index, used, table.types, provider)?,
        };
        Some(OrderedIndex {
            path: IndexAccessPath {
                index_id: index.index_id,
                index_name: index.name.clone(),
                is_unique: index.unique,
                keys,
                also: Vec::new(),
                order: Some(IndexOrder {
                    reverse: reverse?,
                    after,
                    ..IndexOrder::default()
                }),
                cost: None,
            },
            sorted,
            matches,
            group,
        })
    });
    found.collect()
}

/// The entries of `index` that are equal in its first `columns`, on average.
fn equal_entries(
    index: &IndexDef,
    columns: usize,
    col_types: &[DataType],
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let types = index.column_indices[..columns].iter();
    let values = (0..columns).map(|index| KeyColumn::Is(BoundExpr::Param { index }));
    let probe = IndexProbe {
        keys: &IndexKeys::new(
            types.map(|&part| col_types[part]).collect(),
            values.collect(),
        ),
        is_lookup: true,
    };
    provider.index_matches(index, &probe)
}

/// The indexes whose first columns contain all of `needed`. A scan of `scan` can read one row for each
/// combination of their values. With the estimates of how many combinations and rows there are.
pub(super) fn grouped_indexes(
    graph: &PlanGraph,
    scan: NodeId,
    needed: &BTreeSet<ColId>,
    provider: &dyn TableStatsProvider,
) -> Vec<(IndexAccessPath, f64, f64)> {
    let RelNode::Scan {
        table_id,
        cols,
        pushed_filters,
        ..
    } = graph.node(scan)
    else {
        return Vec::new();
    };
    let columns = user_columns(cols);
    let needed: Option<Vec<usize>> = needed.iter().map(|id| columns.get(id).copied()).collect();
    let (Some(needed), Some(tstats)) = (needed, provider.table_stats(*table_id)) else {
        return Vec::new();
    };
    let table = TableColumns {
        col_to_user: &columns,
        types: &tstats.col_types,
        infos: &graph.cols,
    };
    let conditions = KeyConditions::new(pushed_filters, &table, provider);
    let found = tstats.indexes.iter().filter_map(|index| {
        let parts = &index.column_indices;
        let place = |column: &usize| parts.iter().position(|part| part == column);
        let places: Option<Vec<usize>> = needed.iter().map(place).collect();
        let groups = 1 + places?.into_iter().max()?;
        let keys = (conditions.keys(parts, table.types))
            .unwrap_or_else(|| IndexKeys::new(Vec::new(), Vec::new()));
        let matches = match keys.types.is_empty() {
            true => tstats.est_rows,
            false => key_matches(index, &keys, &graph.cols, provider)?,
        };
        let count = matches / equal_entries(index, groups, table.types, provider)?.max(1.0);
        let path = IndexAccessPath {
            index_id: index.index_id,
            index_name: index.name.clone(),
            is_unique: index.unique,
            keys,
            also: Vec::new(),
            order: Some(IndexOrder {
                groups,
                ..IndexOrder::default()
            }),
            cost: None,
        };
        Some((path, count.max(1.0), matches))
    });
    found.collect()
}

/// Conditions with `OR` that several indexes are tried for, in one table.
const MOST_UNIONS: usize = 4;
/// Parts of such a condition.
const MOST_UNION_PARTS: usize = 16;

/// Reads the rows for each part of the condition `filters[at]` with the best index for that part and
/// all other conditions. `None` if there is a part that no index helps with.
fn union_candidate<E: KeyExpr>(
    tstats: &TableStats,
    table: &TableColumns<'_>,
    filters: &[E],
    at: usize,
    provider: &dyn TableStatsProvider,
) -> Option<IndexCandidate<E>> {
    let parts = operands(&filters[at], BinaryOp::Or);
    if !(2..=MOST_UNION_PARTS).contains(&parts.len()) || !table.cannot_fail(&filters[at]) {
        return None;
    }
    let others = || filters[..at].iter().chain(&filters[at + 1..]).cloned();
    let without: Vec<E> = others().collect();
    let without = KeyConditions::new(&without, table, provider);
    let mut found = Vec::with_capacity(parts.len());
    let mut matches = 0.0;
    for part in parts {
        let part = operands(part, BinaryOp::And).into_iter().cloned();
        // Its own conditions first, because the first one of a kind counts.
        let conditions =
            KeyConditions::new(&part.chain(others()).collect::<Vec<_>>(), table, provider);
        let mut best: Option<(f64, IndexPart<E>, usize)> = None;
        for index in &tstats.indexes {
            let Some(keys) = conditions.keys(&index.column_indices, table.types) else {
                continue;
            };
            let plain = without.keys(&index.column_indices, table.types);
            if plain.is_some_and(|plain| plain.is_same(&keys, E::is_same)) {
                continue;
            }
            let matches = key_matches(index, &keys, table.infos, provider)?;
            let columns = keys.columns.len();
            let is_better = |(least, _, most): &(f64, IndexPart<E>, usize)| {
                let (matches, least) = (matches.max(1.0), least.max(1.0));
                matches < least || (matches == least && columns > *most)
            };
            if best.as_ref().is_none_or(is_better) {
                let part = IndexPart {
                    index_id: index.index_id,
                    index_name: index.name.clone(),
                    keys,
                };
                best = Some((matches, part, columns));
            }
        }
        let (least, part, _) = best?;
        matches += least;
        found.push(part);
    }
    let counts = found.iter().map(|part| part.keys.count().unwrap_or(1));
    if counts.sum::<usize>() > MAX_KEY_RANGES {
        return None;
    }
    let mut found = found.into_iter();
    let first = found.next()?;
    Some(IndexCandidate {
        path: IndexAccessPath {
            index_id: first.index_id,
            index_name: first.index_name,
            is_unique: false,
            keys: first.keys,
            also: found.collect(),
            order: None,
            cost: None,
        },
        // A single index is better if it finds as many rows.
        score: Default::default(),
        matches: Some(matches),
    })
}

fn key_matches<E: KeyExpr>(
    index: &IndexDef,
    keys: &IndexKeys<E>,
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    let probe = IndexProbe {
        keys: &bind_keys(keys, col_infos)?,
        is_lookup: false,
    };
    provider.index_matches(index, &probe)
}

fn bind_keys<E: KeyExpr>(
    keys: &IndexKeys<E>,
    col_infos: &[ColInfo],
) -> Option<IndexKeys<BoundExpr>> {
    keys.try_map(|value| value.bind(col_infos).ok_or(())).ok()
}

/// Indexes for reading the rows of a new view, for every `RelNode::Scan` in `graph` where one is
/// cheaper than reading the table under `provider`. They use the same conditions as a query, but
/// only constants, and only with an estimate.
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
        let filters: Vec<_> = (pushed_filters.iter())
            .filter(|filter| !filter.has_params())
            .cloned()
            .collect();
        let candidates = index_candidates(&tstats, &col_to_user, &filters, col_infos, provider);
        let costed = candidates.into_iter().filter_map(|candidate| {
            let cost = candidate.cost(&tstats, projected_bytes, 0)?;
            cost.prefers_index().then_some((candidate, cost))
        });
        let best = costed.min_by(|(a, cost_a), (b, cost_b)| {
            (cost_a.index.total_cmp(&cost_b.index)).then_with(|| b.score.cmp(&a.score))
        });
        if let Some((candidate, cost)) = best
            && let Some(keys) = bind_keys(&candidate.path.keys, col_infos)
            && let Ok(also) = (candidate.path.also.iter())
                .map(|part| part.try_map(|value| value.bind(col_infos).ok_or(())))
                .collect()
        {
            let plan = SeedIndexPlan {
                index_id: candidate.path.index_id,
                keys,
                also,
                est_matches: cost.matches,
                cost,
            };
            plans.insert(NodeId(raw_id as u32), plan);
        }
    }
    plans
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::opt::stats::{StaticStatsProvider, TableStats};
    use crate::types::{IndexId, TableId, Value};

    /// `ADD COLUMN` can come between binding a `DELETE` and reading the statistics.
    #[test]
    fn a_new_column_is_not_taken_for_the_row_id() {
        let stats = TableStats {
            est_rows: 100_000.0,
            est_leaves: 1000.0,
            cached_share: 1.0,
            avg_row_bytes: 32,
            indexes: vec![IndexDef {
                index_id: IndexId(1),
                table_id: TableId(1),
                name: "added".into(),
                column_indices: vec![1],
                unique: true,
                is_primary: false,
            }],
            col_types: vec![DataType::Int64; 2],
            col_nullable: vec![true; 2],
        };
        let filter = BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "c".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::Literal(Value::Int64(5))),
        };
        let provider = StaticStatsProvider::default();
        let pick = |columns| {
            pick_table_index(
                &stats,
                columns,
                std::slice::from_ref(&filter),
                8,
                0,
                &provider,
            )
        };
        assert!(pick(2).is_some());
        assert!(pick(1).is_none());
    }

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
        assert_eq!(idx.keys.columns.len(), 1);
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
    fn extracts_composite_index_prefix_eq_range_and_is_null() {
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
            assert_eq!(
                idx.keys.columns,
                vec![KeyColumn::Is(MirExpr::Literal(Value::Int64(1)))]
            );
            assert_eq!(
                idx.keys.lower,
                Some((MirExpr::Literal(Value::Int64(5)), false))
            );
            assert_eq!(
                idx.keys.upper,
                Some((MirExpr::Literal(Value::Int64(20)), true))
            );
            assert_eq!(idx.keys.types, vec![DataType::Int64, DataType::Int64]);
        }

        // Case B: `a IS NULL AND b = 5` uses both columns.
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
            let idx = index_hint.as_ref().expect("should match a IS NULL, b = 5");
            assert_eq!(
                idx.keys.columns,
                vec![
                    KeyColumn::Null,
                    KeyColumn::Is(MirExpr::Literal(Value::Int64(5)))
                ]
            );
        }

        // Case C: `a = 1 AND b IS NULL` does so as well.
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
            let idx = index_hint.as_ref().expect("should match a = 1, b IS NULL");
            assert_eq!(idx.index_name, "idx_ab");
            assert_eq!(
                idx.keys.columns,
                vec![
                    KeyColumn::Is(MirExpr::Literal(Value::Int64(1))),
                    KeyColumn::Null
                ]
            );
            assert!(idx.keys.lower.is_none());
            assert!(idx.keys.upper.is_none());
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
        assert_eq!(
            idx.keys.columns,
            vec![KeyColumn::Is(MirExpr::Literal(Value::Int64(42)))]
        );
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
        assert_eq!(p_in.keys.count(), Some(3));
        assert_eq!(p_in.keys.types.len(), 3);
        assert_eq!(p_in.keys.columns.len(), 2);
        assert!(p_in.keys.lower.is_some());
        let p_or = plans.get(&scan_or).expect("selective OR plan");
        assert_eq!(p_or.keys.count(), Some(2));
        assert_eq!(p_or.keys.types.len(), 1);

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
                    path: IndexAccessPath {
                        index_id: index.index_id,
                        index_name: index.name.clone(),
                        is_unique: index.unique,
                        keys: IndexKeys::<MirExpr>::new(Vec::new(), Vec::new()),
                        also: Vec::new(),
                        order: None,
                        cost: None,
                    },
                    score: scan_score(index, eq, false, false),
                    matches: Some(matches),
                });
            let path = pick_index(candidates.collect(), &stats, 16, 0).unwrap();
            (path.index_id.0, path.cost.unwrap().matches)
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
