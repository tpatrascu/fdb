//! Lightweight table statistics, cardinality/selectivity estimation, unique-key propagation,
//! and DBSP compatibility classification (`PlanMeta`).

use std::collections::{BTreeMap, BTreeSet};

use crate::db::Database;
use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{
    ColId, DbspCompat, MirExpr, NodeId, PlanGraph, PlanMeta, PlanStats, RelNode, TableColRef,
};
use crate::types::{DataType, IndexDef, RowId, TableId};

/// Lightweight catalog & row-count metadata for a base table (zero leaf I/O for B+ trees of height >= 2).
#[derive(Debug, Clone)]
pub struct TableStats {
    pub est_rows: f64,
    pub avg_row_bytes: usize,
    pub indexes: Vec<IndexDef>,
    pub col_types: Vec<DataType>,
    pub col_nullable: Vec<bool>,
}

/// Source of table statistics and index metadata for the optimizer (mockable in unit tests).
pub trait TableStatsProvider {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats>;
}

impl TableStatsProvider for Database {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.table_schema(table_id).ok()?;
        let indexes = self.list_indexes(table_id).unwrap_or_default();
        let est_rows = self
            .split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)
            .map(|p| (p.est_row_count as f64).max(1.0))
            .unwrap_or(100.0);
        let avg_row_bytes: usize = schema
            .columns
            .iter()
            .map(|c| estimate_type_bytes(c.data_type))
            .sum::<usize>()
            .max(8);
        let col_types = schema.columns.iter().map(|c| c.data_type).collect();
        let col_nullable = schema.columns.iter().map(|c| c.nullable).collect();
        Some(TableStats {
            est_rows,
            avg_row_bytes,
            indexes,
            col_types,
            col_nullable,
        })
    }
}

/// Static in-memory stats provider for deterministic unit tests.
#[derive(Debug, Default, Clone)]
pub struct StaticStatsProvider {
    pub tables: BTreeMap<TableId, TableStats>,
}

impl TableStatsProvider for StaticStatsProvider {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        self.tables.get(&table_id).cloned()
    }
}

pub fn estimate_type_bytes(dt: DataType) -> usize {
    match dt {
        DataType::Bool => 1,
        DataType::Int32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => 8,
        DataType::VarChar | DataType::VarBytes => 24,
    }
}

/// Compute `PlanMeta` (`output_schema`, `ref_counts`, `unique_keys`, `stats`, `dbsp_compat`)
/// in a single bottom-up topological pass over `graph`.
pub fn compute_meta(graph: &PlanGraph, provider: &dyn TableStatsProvider) -> Result<PlanMeta> {
    let n = graph.nodes.len();
    let output_schema = graph.compute_output_schemas()?;
    let ref_counts = graph.compute_ref_counts();
    let topo = graph.topological_order()?;

    let mut unique_keys: Vec<Vec<Vec<ColId>>> = vec![Vec::new(); n];
    let mut stats: Vec<PlanStats> = vec![
        PlanStats {
            est_rows: 1.0,
            est_row_bytes: 8,
        };
        n
    ];
    let mut dbsp_compat: Vec<DbspCompat> = vec![DbspCompat::Linear; n];

    for id in topo {
        let idx = id.0 as usize;
        let row_bytes = output_schema[idx]
            .iter()
            .map(|c| estimate_type_bytes(graph.col_info(*c).data_type))
            .sum::<usize>()
            .max(8);

        match graph.node(id) {
            RelNode::Scan {
                table_id,
                cols,
                pushed_filters,
                ..
            } => {
                let tstats = provider.table_stats(*table_id);
                let base_rows = tstats.as_ref().map_or(1000.0, |s| s.est_rows);

                // Seed unique keys from `_row_id` and any PRIMARY KEY / NOT NULL UNIQUE indexes.
                let mut ukeys = Vec::new();
                for &(tcr, cid) in cols {
                    if tcr == TableColRef::RowId {
                        ukeys.push(vec![cid]);
                    }
                }
                if let Some(ref ts) = tstats {
                    for index in &ts.indexes {
                        if !index.unique {
                            continue;
                        }
                        let all_not_null = index
                            .column_indices
                            .iter()
                            .all(|&ci| !ts.col_nullable.get(ci).copied().unwrap_or(true));
                        if !all_not_null && !index.is_primary {
                            continue;
                        }
                        let mapped: Option<Vec<ColId>> = index
                            .column_indices
                            .iter()
                            .map(|&ci| {
                                cols.iter()
                                    .find(|&&(tcr, _)| tcr == TableColRef::User(ci))
                                    .map(|&(_, cid)| cid)
                            })
                            .collect();
                        if let Some(key_cols) = mapped {
                            ukeys.push(key_cols);
                        }
                    }
                }

                let sel = estimate_filter_selectivity(pushed_filters, base_rows, &ukeys);
                let est_rows = (base_rows * sel).max(1.0);
                unique_keys[idx] = ukeys;
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::Linear;
            }
            RelNode::ViewScan { .. } => {
                stats[idx] = PlanStats {
                    est_rows: 100.0,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::Linear;
            }
            RelNode::Values { rows, cols } => {
                if rows.len() <= 1 && !cols.is_empty() {
                    unique_keys[idx] = vec![cols.clone()];
                }
                stats[idx] = PlanStats {
                    est_rows: rows.len() as f64,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::Linear;
            }
            RelNode::Empty { cols } => {
                if !cols.is_empty() {
                    unique_keys[idx] = vec![cols.clone()];
                }
                stats[idx] = PlanStats {
                    est_rows: 0.0,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::Linear;
            }
            RelNode::Filter { input, predicates } => {
                let in_idx = input.0 as usize;
                let in_rows = stats[in_idx].est_rows;
                let ukeys = unique_keys[in_idx].clone();
                let sel = estimate_filter_selectivity(predicates, in_rows, &ukeys);
                let est_rows = if in_rows == 0.0 {
                    0.0
                } else {
                    (in_rows * sel).max(1.0)
                };
                unique_keys[idx] = ukeys;
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Linear);
            }
            RelNode::Project { input, exprs } => {
                let in_idx = input.0 as usize;
                // Preserve unique keys whose columns are all projected through (possibly renamed).
                let mut col_map: BTreeMap<ColId, ColId> = BTreeMap::new();
                for (out_c, expr) in exprs {
                    if let MirExpr::Col(src_c) = expr {
                        col_map.entry(*src_c).or_insert(*out_c);
                    }
                }
                let mut ukeys = Vec::new();
                for uk in &unique_keys[in_idx] {
                    if let Some(mapped) = uk
                        .iter()
                        .map(|c| col_map.get(c).copied())
                        .collect::<Option<Vec<_>>>()
                    {
                        ukeys.push(mapped);
                    }
                }
                unique_keys[idx] = ukeys;
                stats[idx] = PlanStats {
                    est_rows: stats[in_idx].est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Linear);
            }
            RelNode::UnionAll { inputs, .. } => {
                let est_rows: f64 = inputs.iter().map(|i| stats[i.0 as usize].est_rows).sum();
                let mut compat = DbspCompat::Linear;
                for i in inputs {
                    compat = merge_compat(&compat, dbsp_compat[i.0 as usize].clone());
                }
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = compat;
            }
            RelNode::Negate { input } => {
                let in_idx = input.0 as usize;
                unique_keys[idx] = unique_keys[in_idx].clone();
                stats[idx] = PlanStats {
                    est_rows: stats[in_idx].est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Linear);
            }
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                residual,
                ..
            } => {
                let l_idx = left.0 as usize;
                let r_idx = right.0 as usize;
                let l_rows = stats[l_idx].est_rows;
                let r_rows = stats[r_idx].est_rows;

                let l_key_cols: BTreeSet<ColId> = eq_keys
                    .iter()
                    .filter_map(|k| match k.left {
                        MirExpr::Col(c) => Some(c),
                        _ => None,
                    })
                    .collect();
                let r_key_cols: BTreeSet<ColId> = eq_keys
                    .iter()
                    .filter_map(|k| match k.right {
                        MirExpr::Col(c) => Some(c),
                        _ => None,
                    })
                    .collect();
                let left_key_unique = unique_keys[l_idx]
                    .iter()
                    .any(|uk| !uk.is_empty() && uk.iter().all(|c| l_key_cols.contains(c)));
                let right_key_unique = unique_keys[r_idx]
                    .iter()
                    .any(|uk| !uk.is_empty() && uk.iter().all(|c| r_key_cols.contains(c)));

                let inner_est = estimate_join_rows(
                    l_rows,
                    r_rows,
                    eq_keys.len(),
                    residual,
                    left_key_unique,
                    right_key_unique,
                );
                let est_rows = match kind {
                    JoinKind::Inner => inner_est,
                    JoinKind::Cross => {
                        let sel = estimate_filter_selectivity(residual, l_rows * r_rows, &[]);
                        (l_rows * r_rows * sel).max(if l_rows == 0.0 || r_rows == 0.0 {
                            0.0
                        } else {
                            1.0
                        })
                    }
                    JoinKind::Left => inner_est.max(l_rows),
                    JoinKind::Semi | JoinKind::Anti => {
                        if l_rows == 0.0 {
                            0.0
                        } else {
                            (l_rows * 0.5).max(1.0)
                        }
                    }
                    JoinKind::Single | JoinKind::Mark { .. } => l_rows,
                };

                // Propagate unique keys across joins.
                unique_keys[idx] = match kind {
                    JoinKind::Semi | JoinKind::Anti | JoinKind::Single | JoinKind::Mark { .. } => {
                        unique_keys[l_idx].clone()
                    }
                    JoinKind::Inner | JoinKind::Left | JoinKind::Cross => {
                        let mut uks = Vec::new();
                        if right_key_unique {
                            uks.extend(unique_keys[l_idx].clone());
                        }
                        if matches!(kind, JoinKind::Inner) && left_key_unique {
                            uks.extend(unique_keys[r_idx].clone());
                        }
                        if uks.is_empty() {
                            // Combined PK of left and right is always unique.
                            if let (Some(lk), Some(rk)) =
                                (unique_keys[l_idx].first(), unique_keys[r_idx].first())
                            {
                                let mut combined = lk.clone();
                                combined.extend_from_slice(rk);
                                uks.push(combined);
                            }
                        }
                        uks
                    }
                };

                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                let child_compat = merge_compat(&dbsp_compat[l_idx], dbsp_compat[r_idx].clone());
                let join_compat = match kind {
                    JoinKind::Inner | JoinKind::Cross => DbspCompat::Bilinear,
                    JoinKind::Left | JoinKind::Semi | JoinKind::Anti => DbspCompat::Stateful,
                    JoinKind::Single | JoinKind::Mark { .. } => {
                        DbspCompat::BatchOnly(format!("Join({kind:?})"))
                    }
                };
                dbsp_compat[idx] = merge_compat(&child_compat, join_compat);
            }
            RelNode::Aggregate {
                input, group_by, ..
            } => {
                let in_idx = input.0 as usize;
                let in_rows = stats[in_idx].est_rows;
                let est_rows = if group_by.is_empty() {
                    1.0
                } else {
                    let grp_set: BTreeSet<ColId> = group_by.iter().copied().collect();
                    let already_unique = unique_keys[in_idx]
                        .iter()
                        .any(|uk| !uk.is_empty() && uk.iter().all(|c| grp_set.contains(c)));
                    if already_unique {
                        in_rows
                    } else if in_rows == 0.0 {
                        0.0
                    } else {
                        (in_rows * 0.2).max(1.0)
                    }
                };
                if !group_by.is_empty() {
                    unique_keys[idx] = vec![group_by.clone()];
                } else if !output_schema[idx].is_empty() {
                    unique_keys[idx] = vec![output_schema[idx].clone()];
                }
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Stateful);
            }
            RelNode::Distinct { input } => {
                let in_idx = input.0 as usize;
                let in_rows = stats[in_idx].est_rows;
                let est_rows = if !unique_keys[in_idx].is_empty() {
                    in_rows
                } else if in_rows == 0.0 {
                    0.0
                } else {
                    (in_rows * 0.5).max(1.0)
                };
                let mut uks = unique_keys[in_idx].clone();
                if !output_schema[idx].is_empty() {
                    uks.push(output_schema[idx].clone());
                }
                unique_keys[idx] = uks;
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Stateful);
            }
            RelNode::Window { input, .. } => {
                let in_idx = input.0 as usize;
                unique_keys[idx] = unique_keys[in_idx].clone();
                stats[idx] = PlanStats {
                    est_rows: stats[in_idx].est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], DbspCompat::Stateful);
            }
            RelNode::TopK {
                input,
                limit,
                order_by,
                ..
            } => {
                let in_idx = input.0 as usize;
                let mut est_rows = stats[in_idx].est_rows;
                if let Some(MirExpr::Literal(crate::types::Value::Int64(k))) = limit
                    && *k >= 0
                {
                    est_rows = est_rows.min(*k as f64);
                }
                unique_keys[idx] = unique_keys[in_idx].clone();
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                let topk_compat = if limit.is_some() {
                    DbspCompat::Stateful
                } else if !order_by.is_empty() {
                    DbspCompat::BatchOnly("unbounded ORDER BY without LIMIT".into())
                } else {
                    DbspCompat::Linear
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], topk_compat);
            }
            RelNode::Apply { outer, .. } => {
                let o_idx = outer.0 as usize;
                stats[idx] = PlanStats {
                    est_rows: stats[o_idx].est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::BatchOnly("undecorrelated Apply".into());
            }
        }
    }

    Ok(PlanMeta {
        output_schema,
        ref_counts,
        unique_keys,
        stats,
        dbsp_compat,
    })
}

pub fn estimate_join_rows(
    l_rows: f64,
    r_rows: f64,
    eq_key_count: usize,
    residual: &[MirExpr],
    left_key_unique: bool,
    right_key_unique: bool,
) -> f64 {
    if l_rows == 0.0 || r_rows == 0.0 {
        return 0.0;
    }
    let base = if eq_key_count == 0 {
        l_rows * r_rows
    } else if left_key_unique && right_key_unique {
        l_rows.min(r_rows)
    } else if right_key_unique {
        l_rows
    } else if left_key_unique {
        r_rows
    } else {
        // Standard containment heuristic: (|L| * |R|) / max(|L|, |R|) * 0.5^(extra_keys)
        let denom = l_rows.max(r_rows).max(1.0);
        let extra = eq_key_count.saturating_sub(1);
        (l_rows * r_rows / denom) * 0.5_f64.powi(extra as i32)
    };
    let res_sel = estimate_filter_selectivity(residual, base, &[]);
    (base * res_sel).max(1.0)
}

pub fn estimate_filter_selectivity(
    predicates: &[MirExpr],
    base_rows: f64,
    unique_keys: &[Vec<ColId>],
) -> f64 {
    if predicates.is_empty() {
        return 1.0;
    }
    // Track equality-constrained columns to recognize full unique-key point lookups.
    let mut eq_cols = BTreeSet::new();
    let mut sel = 1.0f64;
    for p in predicates {
        match p {
            MirExpr::Literal(crate::types::Value::Bool(false) | crate::types::Value::Null) => {
                return 0.0;
            }
            MirExpr::Literal(crate::types::Value::Bool(true)) => {}
            MirExpr::Binary {
                left,
                op: BinaryOp::Eq | BinaryOp::IsNotDistinctFrom,
                right,
            } => {
                if let MirExpr::Col(c) = left.as_ref()
                    && !right.has_cols()
                {
                    eq_cols.insert(*c);
                } else if let MirExpr::Col(c) = right.as_ref()
                    && !left.has_cols()
                {
                    eq_cols.insert(*c);
                }
                sel *= 0.1;
            }
            MirExpr::Binary {
                op: BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge,
                ..
            }
            | MirExpr::Between { negated: false, .. } => {
                sel *= 0.33;
            }
            MirExpr::IsNull(_) => {
                sel *= 0.05;
            }
            MirExpr::IsNotNull(_) => {
                sel *= 0.95;
            }
            MirExpr::InList {
                list,
                negated: false,
                ..
            } => {
                sel *= (0.1 * list.len() as f64).min(0.8);
            }
            MirExpr::Binary {
                op: BinaryOp::Or,
                left,
                right,
            } => {
                let s1 = estimate_filter_selectivity(&[(**left).clone()], base_rows, unique_keys);
                let s2 = estimate_filter_selectivity(&[(**right).clone()], base_rows, unique_keys);
                sel *= (s1 + s2 - s1 * s2).clamp(0.0, 1.0);
            }
            _ => {
                sel *= 0.5;
            }
        }
    }
    if unique_keys
        .iter()
        .any(|uk| !uk.is_empty() && uk.iter().all(|c| eq_cols.contains(c)))
    {
        return (1.0 / base_rows.max(1.0)).min(sel);
    }
    sel.clamp(1.0 / base_rows.max(1000.0), 1.0)
}

fn merge_compat(a: &DbspCompat, b: DbspCompat) -> DbspCompat {
    match (a, b) {
        (DbspCompat::BatchOnly(m), _) => DbspCompat::BatchOnly(m.clone()),
        (_, DbspCompat::BatchOnly(m)) => DbspCompat::BatchOnly(m),
        (DbspCompat::Stateful, _) | (_, DbspCompat::Stateful) => DbspCompat::Stateful,
        (DbspCompat::Bilinear, _) | (_, DbspCompat::Bilinear) => DbspCompat::Bilinear,
        (DbspCompat::Linear, DbspCompat::Linear) => DbspCompat::Linear,
    }
}

/// Check if a node produces at least one unique key covering `cols`.
pub fn is_unique_on(unique_keys: &[Vec<ColId>], cols: &[ColId]) -> bool {
    let col_set: BTreeSet<ColId> = cols.iter().copied().collect();
    unique_keys
        .iter()
        .any(|uk| !uk.is_empty() && uk.iter().all(|c| col_set.contains(c)))
}

/// Helper to check whether `id` is a `Scan` whose estimated rows are known.
pub fn node_est_rows(meta: &PlanMeta, id: NodeId) -> f64 {
    meta.stats.get(id.0 as usize).map_or(100.0, |s| s.est_rows)
}
