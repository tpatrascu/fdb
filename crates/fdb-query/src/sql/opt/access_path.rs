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
    ColId, ColInfo, IndexAccessPath, MirExpr, MirRowIdBounds, PlanGraph, RelNode, TableColRef,
};
use crate::sql::opt::stats::{IndexProbe, TableStats, TableStatsProvider, estimate_type_bytes};
use crate::types::{DataType, IndexDef};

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
const FETCH_MISS: f64 = 70.0;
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
pub(crate) type ScanScore = (u8, usize, u8, u8, u8, usize, u32);

#[doc(hidden)]
pub fn scan_score(index: &IndexDef, eq: usize, lower: bool, upper: bool) -> ScanScore {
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
#[doc(hidden)]
pub struct IndexCandidate<P> {
    pub path: P,
    pub score: ScanScore,
    pub matches: Option<f64>,
}

/// The candidate to use, with the cost comparison that says whether it beats a PAX scan. If any
/// candidate has no estimate, the fixed ranking decides alone and no cost is returned, so the
/// same catalog always gives the same plan.
#[doc(hidden)]
pub fn pick_index<P>(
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
    ranked
        .into_iter()
        .min_by(|(_, a, cost_a), (_, b, cost_b)| {
            let index = |cost: &Option<AccessCost>| cost.map_or(f64::INFINITY, |c| c.index);
            (index(cost_a).total_cmp(&index(cost_b))).then_with(|| Reverse(a).cmp(&Reverse(b)))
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
                (MirExpr::Col(c), rhs) if *c == rid_cid && !rhs.has_cols() => {
                    found_idx = Some(i);
                    found_expr = Some(rhs.clone());
                    break;
                }
                (lhs, MirExpr::Col(c)) if *c == rid_cid && !lhs.has_cols() => {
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
        (MirExpr::Col(c), rhs) if *c == rid_cid && !rhs.has_cols() => (*op, rhs.clone()),
        (lhs, MirExpr::Col(c)) if *c == rid_cid && !lhs.has_cols() => {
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
    match expr.inferred_type(cols) {
        None => true,
        Some(t) if t == col_type => true,
        Some(t) if is_numeric_type(t) && is_numeric_type(col_type) => true,
        Some(DataType::VarChar) if col_type == DataType::Timestamp => true,
        _ => false,
    }
}

/// Every index whose leading key columns are constrained by `filters`.
fn index_candidates(
    tstats: &TableStats,
    col_to_user: &HashMap<ColId, usize>,
    filters: &[MirExpr],
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Vec<IndexCandidate<IndexAccessPath>> {
    let (indexes, col_types) = (&tstats.indexes, &tstats.col_types);
    let mut eq_map: HashMap<usize, MirExpr> = HashMap::new();
    let mut lower_map: HashMap<usize, (MirExpr, bool)> = HashMap::new();
    let mut upper_map: HashMap<usize, (MirExpr, bool)> = HashMap::new();

    for conj in filters {
        match conj {
            MirExpr::Binary { left, op, right } => {
                let (user_idx, eff_op, val_expr) = match (left.as_ref(), right.as_ref()) {
                    (MirExpr::Col(c), rhs) if !rhs.has_cols() && col_to_user.contains_key(c) => {
                        (col_to_user[c], *op, rhs)
                    }
                    (lhs, MirExpr::Col(c)) if !lhs.has_cols() && col_to_user.contains_key(c) => {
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
                if !mir_expr_compatible_with_index_col(val_expr, col_type, col_infos) {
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
                    && !low.has_cols()
                    && !high.has_cols()
                {
                    let col_type = col_types[user_idx];
                    if mir_expr_compatible_with_index_col(low, col_type, col_infos) {
                        lower_map.entry(user_idx).or_insert(((**low).clone(), true));
                    }
                    if mir_expr_compatible_with_index_col(high, col_type, col_infos) {
                        upper_map
                            .entry(user_idx)
                            .or_insert(((**high).clone(), true));
                    }
                }
            }
            _ => {}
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

fn path_matches(
    idx: &IndexDef,
    path: &IndexAccessPath,
    col_infos: &[ColInfo],
    provider: &dyn TableStatsProvider,
) -> Option<f64> {
    // Key expressions hold no column, so they bind without slots.
    let slots = BTreeMap::new();
    let bind = |e: &MirExpr| e.to_bound_expr(&slots, col_infos).ok();
    let bind_range = |bound: &Option<(MirExpr, bool)>| -> Option<Option<(BoundExpr, bool)>> {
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
        },
    )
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
                col_stats: Vec::new(),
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
                col_stats: Vec::new(),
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
                col_stats: Vec::new(),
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
                col_stats: Vec::new(),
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
}
