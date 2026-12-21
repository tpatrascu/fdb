//! Lightweight table statistics, cardinality/selectivity estimation, unique-key propagation,
//! and DBSP compatibility classification (`PlanMeta`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::db::Database;
use crate::error::Result;
use crate::exec::pipeline::scan::index_key_bounds;
use crate::sql::binder::{AggKind, JoinKind};
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::sql::ir::lower::collect_subtree_col_refs;
use crate::sql::ir::{
    ColId, ColumnEstimate, DbspCompat, MirExpr, NodeId, PlanGraph, PlanMeta, PlanStats, RecMember,
    RecursiveMode, RelNode, TableColRef,
};
use crate::types::{DataType, IndexDef, RowId, TableId, TableSchema, Value};

/// Lightweight catalog & row-count metadata for a base table (zero leaf I/O for B+ trees of height >= 2).
#[derive(Debug, Clone)]
pub struct TableStats {
    pub est_rows: f64,
    /// Estimated PAX leaves of the table.
    pub est_leaves: f64,
    /// Share of those leaves that the buffer pool can hold at once, in `[0, 1]`.
    pub cached_share: f64,
    pub avg_row_bytes: usize,
    pub indexes: Vec<IndexDef>,
    pub col_types: Vec<DataType>,
    pub col_nullable: Vec<bool>,
    /// Per-column distributions (ENG-6), by table column. Empty when not sampled.
    pub col_stats: Vec<ColumnStats>,
}

/// Sampled distribution of one table column (ENG-6).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct ColumnStats {
    /// Estimated distinct non-NULL values. `None` for an empty table.
    pub ndv: Option<f64>,
    /// Share of rows holding the most frequent non-NULL value. `None` without non-NULL rows.
    pub max_freq: Option<f64>,
    /// Share of NULL rows.
    pub null_frac: f64,
}

/// PAX leaves sampled per table for column statistics, spread over the `RowId` range.
pub const STATS_SAMPLE_LEAVES: usize = 8;

/// Step rounds of a recursive CTE assumed by its cardinality estimate (ENG-6).
pub const RECURSION_ESTIMATE_DEPTH: i32 = 8;

/// Rows assumed for each recursive self-reference while estimating a step's fanout.
const SELF_REF_EST_ROWS: f64 = 100.0;

/// Column distributions of a sample of `est_rows` rows.
///
/// Distinct values scale with the Guaranteed-Error Estimator of Charikar et al.:
/// `sqrt(N / n) · f1 + (d − f1)`, where `d` values were seen and `f1` of them once. A sample
/// covering the whole table is exact.
pub fn column_stats_from_sample(
    rows: &[Vec<Value>],
    columns: usize,
    est_rows: f64,
) -> Vec<ColumnStats> {
    let n = rows.len();
    let mut out = Vec::with_capacity(columns);
    let mut buf = Vec::new();
    for c in 0..columns {
        if n == 0 {
            out.push(ColumnStats::default());
            continue;
        }
        let mut counts: HashMap<Vec<u8>, u64> = HashMap::new();
        let mut nulls = 0usize;
        for row in rows {
            let v = row.get(c).unwrap_or(&Value::Null);
            buf.clear();
            if !crate::exec::join_core::encode_join_key_value(v, false, &mut buf, true) {
                nulls += 1;
                continue;
            }
            *counts.entry(buf.clone()).or_default() += 1;
        }
        let non_null = n - nulls;
        let null_frac = nulls as f64 / n as f64;
        if non_null == 0 {
            out.push(ColumnStats {
                ndv: Some(0.0),
                max_freq: None,
                null_frac,
            });
            continue;
        }
        let d = counts.len() as f64;
        let f1 = counts.values().filter(|&&k| k == 1).count() as f64;
        let max_count = counts.values().copied().max().unwrap_or(0) as f64;
        let total = (est_rows * (1.0 - null_frac)).max(non_null as f64);
        let ndv = if total <= non_null as f64 {
            d
        } else {
            ((total / non_null as f64).sqrt() * f1 + (d - f1)).clamp(d, total)
        };
        out.push(ColumnStats {
            ndv: Some(ndv),
            max_freq: Some(max_count / n as f64),
            null_frac,
        });
    }
    out
}

/// Source of table statistics and index metadata for the optimizer (mockable in unit tests).
pub trait TableStatsProvider {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats>;

    /// Estimated entries that an index scan of `probe` visits. `None` when there is no usable
    /// estimate, which makes the access path fall back to its fixed ranking.
    fn index_matches(&self, _index: &IndexDef, _probe: &IndexProbe<'_>) -> Option<f64> {
        None
    }

    /// The session's `multiway_join` setting (ENG-8).
    fn multiway_join_mode(&self) -> crate::sql::settings::MultiwayJoinMode {
        crate::sql::settings::MultiwayJoinMode::Auto
    }
}

/// Key predicate of a candidate index scan.
#[derive(Debug, Clone, Copy)]
pub struct IndexProbe<'a> {
    pub key_col_types: &'a [DataType],
    pub eq_prefix: &'a [BoundExpr],
    pub range_lower: Option<&'a (BoundExpr, bool)>,
    pub range_upper: Option<&'a (BoundExpr, bool)>,
}

/// Share of the key range assumed for a range over statement parameters, whose values are not
/// known when the statement is planned: bounded on one side, and on both.
const OPEN_RANGE_SHARE: f64 = 1.0 / 3.0;
const CLOSED_RANGE_SHARE: f64 = 0.005;

use crate::sql::temp_store::SessionCatalog;

impl TableStatsProvider for Database {
    fn table_stats(&self, id: TableId) -> Option<TableStats> {
        SessionCatalog::permanent(self).table_stats(id)
    }
    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        SessionCatalog::permanent(self).index_matches(index, probe)
    }
}

impl SessionCatalog<'_> {
    /// Sampled column distributions of a table, cached per schema version, structure epoch
    /// and estimated rows, so repeated planning reads no leaves. A secondary index whose
    /// first key column is `c` supplies the NDV of `c` from its sorted entries, which is more
    /// accurate than scaling a leaf sample clustered by `RowId`.
    fn column_stats(
        &self,
        table_id: TableId,
        schema: &TableSchema,
        indexes: &[IndexDef],
        est_rows: f64,
    ) -> Option<Arc<Vec<ColumnStats>>> {
        let (version, epoch) = self.table_stats_epoch(table_id).ok()?;
        let key = (version, epoch, est_rows as u64);
        if let Some(cached) = self.db.cached_column_stats(table_id, key) {
            return Some(cached);
        }
        let rows = self.sample_table_rows(table_id, STATS_SAMPLE_LEAVES).ok()?;
        let mut stats = column_stats_from_sample(&rows, schema.columns.len(), est_rows);
        if (rows.len() as f64) < est_rows {
            for index in indexes {
                let Some(&c) = index.column_indices.first() else {
                    continue;
                };
                let Some(col) = schema.columns.get(c) else {
                    continue;
                };
                if let Ok((_, distinct)) = self.estimate_index_ndv(index.index_id, &[col.data_type])
                    && let Some(st) = stats.get_mut(c)
                    && st.ndv.is_some()
                {
                    st.ndv = Some(distinct.clamp(1.0, est_rows.max(1.0)));
                }
            }
        }
        let stats = Arc::new(stats);
        self.db
            .cache_column_stats(table_id, key, Arc::clone(&stats));
        Some(stats)
    }
}

impl TableStatsProvider for SessionCatalog<'_> {
    fn multiway_join_mode(&self) -> crate::sql::settings::MultiwayJoinMode {
        self.multiway_join
    }
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.table_schema(table_id).ok()?;
        let indexes = self.list_indexes(table_id).unwrap_or_default();
        let (est_rows, est_leaves) = self
            .split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)
            .map(|p| {
                (
                    (p.est_row_count as f64).max(1.0),
                    (p.est_leaf_count as f64).max(1.0),
                )
            })
            .unwrap_or((100.0, 1.0));
        let pool_pages = if table_id.is_temp() {
            self.temp?.bp.stats().capacity_pages
        } else {
            self.stats().buffer_pool.capacity_pages
        } as f64;
        let avg_row_bytes: usize = schema
            .columns
            .iter()
            .map(|c| estimate_type_bytes(c.data_type))
            .sum::<usize>()
            .max(8);
        let col_types = schema.columns.iter().map(|c| c.data_type).collect();
        let col_nullable = schema.columns.iter().map(|c| c.nullable).collect();
        let col_stats = self
            .column_stats(table_id, &schema, &indexes, est_rows)
            .map(|c| c.as_ref().clone())
            .unwrap_or_default();
        Some(TableStats {
            est_rows,
            est_leaves,
            cached_share: (pool_pages / est_leaves).min(1.0),
            avg_row_bytes,
            indexes,
            col_types,
            col_nullable,
            col_stats,
        })
    }

    /// Constant keys are looked up in the index tree, so the estimate follows the current data.
    /// Keys over parameters use the sampled number of distinct values instead.
    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        let ranges = [probe.range_lower, probe.range_upper];
        let mut exprs = probe
            .eq_prefix
            .iter()
            .chain(ranges.iter().flatten().map(|(expr, _)| expr));
        if index.unique && probe.eq_prefix.len() == index.column_indices.len() {
            return Some(1.0);
        }
        if !exprs.any(BoundExpr::has_params) {
            let bounds = index_key_bounds(
                probe.key_col_types,
                probe.eq_prefix,
                probe.range_lower,
                probe.range_upper,
                &[],
            );
            return match bounds.ok()? {
                None => Some(0.0),
                Some((lower, upper)) => self
                    .estimate_index_range(index.index_id, &lower, upper.as_deref())
                    .ok(),
            };
        }
        let eq_types = &probe.key_col_types[..probe.eq_prefix.len()];
        let (entries, distinct) = self.estimate_index_ndv(index.index_id, eq_types).ok()?;
        let share = match ranges.iter().flatten().count() {
            0 => 1.0,
            1 => OPEN_RANGE_SHARE,
            _ => CLOSED_RANGE_SHARE,
        };
        Some(entries / distinct * share)
    }
}

/// Statistics for plans that a later process has to rebuild exactly: durable view circuits and
/// `EXPLAIN DBSP`.
///
/// Only column types come from the catalog. Row counts and indexes change without touching the
/// view, and either could reorder a join or drop a `DISTINCT` and so change the shape of the
/// saved circuit state. An index-derived key would not even be sound, since the index may be
/// dropped while the view lives on.
pub struct CatalogStats<'a>(pub &'a Database);

impl TableStatsProvider for CatalogStats<'_> {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.0.table_schema(table_id).ok()?;
        Some(TableStats {
            est_rows: 1000.0,
            est_leaves: 1.0,
            cached_share: 1.0,
            avg_row_bytes: 64,
            indexes: Vec::new(),
            col_types: schema.columns.iter().map(|c| c.data_type).collect(),
            col_nullable: schema.columns.iter().map(|c| c.nullable).collect(),
            col_stats: Vec::new(),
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
        DataType::List { .. } => 48,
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
    let mut col_stats: BTreeMap<ColId, ColumnEstimate> = BTreeMap::new();

    // Columns this plan actually consumes: everything handed back to the caller plus every
    // `ColId` any node mentions in an expression or structural key (filter/join/group/order/
    // correlated). A `Scan`'s `cols` list only *declares* which table columns are available to
    // read, which is why it is deliberately excluded -- `collect_subtree_col_refs` contributes
    // nothing from a `Scan` but its `pushed_filters`.
    //
    // F-030: the `BatchOnly` marking below needs this. `lower_relation` appends a `RowId` entry
    // to *every* base-table scan's `cols`, and column pruning only runs inside `optimize()`, so
    // testing `cols` alone marked every base scan `BatchOnly` (and `merge_compat` then
    // propagated that to the whole tree) whenever the optimizer was disabled.
    let mut consumed_cols: BTreeSet<ColId> = graph.output_cols.iter().copied().collect();
    if (graph.root.0 as usize) < n {
        consumed_cols.extend(output_schema[graph.root.0 as usize].iter().copied());
    }
    collect_subtree_col_refs(graph, graph.root, &mut BTreeSet::new(), &mut consumed_cols);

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
                if let Some(ts) = &tstats {
                    let pinned = eq_constrained_cols(pushed_filters);
                    for &(tcr, cid) in cols {
                        let TableColRef::User(ci) = tcr else {
                            continue;
                        };
                        let Some(ColumnStats {
                            ndv: Some(ndv),
                            max_freq,
                            ..
                        }) = ts.col_stats.get(ci).copied()
                        else {
                            continue;
                        };
                        let pinned = pinned.contains(&cid);
                        // A pinned column holds one arbitrary value, not the column's
                        // distribution, so it no longer shares the table's heavy hitters.
                        col_stats.insert(
                            cid,
                            ColumnEstimate {
                                ndv: if pinned { 1.0 } else { ndv.max(1.0) },
                                max_freq: if pinned { 1.0 } else { max_freq.unwrap_or(0.0) },
                                origin: (!pinned).then_some((*table_id, ci)),
                                recursive: false,
                            },
                        );
                    }
                }
                unique_keys[idx] = ukeys;
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                // Only a `_row_id` the plan actually reads is incompatible with incremental
                // maintenance; one that is merely available on the scan and never consumed is
                // not (F-030).
                dbsp_compat[idx] = if cols
                    .iter()
                    .any(|&(tcr, cid)| tcr == TableColRef::RowId && consumed_cols.contains(&cid))
                {
                    DbspCompat::BatchOnly("_row_id is not supported in materialized views".into())
                } else {
                    DbspCompat::Linear
                };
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
                for &c in cols {
                    col_stats.insert(c, constant_estimate(rows.len().max(1) as f64));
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
            RelNode::TableFunc { input, kind, .. } => {
                let fanout = match kind {
                    crate::sql::binder::TableFuncKind::GenerateSeries { .. } => 100.0,
                    crate::sql::binder::TableFuncKind::Unnest { .. } => 4.0,
                };
                let est_rows = match input {
                    Some(inp) => (stats[inp.0 as usize].est_rows * fanout).max(0.0),
                    None => fanout,
                };
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::BatchOnly(
                    "table-valued functions (generate_series/unnest) are not supported in materialized views"
                        .into(),
                );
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
                        if let Some(e) = col_stats.get(src_c).copied() {
                            col_stats.insert(*out_c, e);
                        }
                    } else if !expr.has_cols() && !expr.is_non_deterministic() {
                        col_stats.insert(*out_c, constant_estimate(1.0));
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
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let est_rows: f64 = inputs.iter().map(|i| stats[i.0 as usize].est_rows).sum();
                for (j, &out_c) in output_cols.iter().enumerate() {
                    let parts: Option<Vec<(ColumnEstimate, f64)>> = inputs
                        .iter()
                        .map(|i| {
                            let in_c = output_schema[i.0 as usize].get(j)?;
                            Some((*col_stats.get(in_c)?, stats[i.0 as usize].est_rows))
                        })
                        .collect();
                    if let Some(parts) = parts
                        && let Some(&(first, _)) = parts.first()
                    {
                        col_stats.insert(
                            out_c,
                            ColumnEstimate {
                                ndv: parts.iter().map(|(e, rows)| e.ndv.min(rows.max(1.0))).sum(),
                                max_freq: parts.iter().map(|(e, _)| e.max_freq).fold(0.0, f64::max),
                                origin: first
                                    .origin
                                    .filter(|o| parts.iter().all(|(e, _)| e.origin == Some(*o))),
                                recursive: parts.iter().all(|(e, _)| e.recursive),
                            },
                        );
                    }
                }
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
                range_pred,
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

                let key_stats = eq_keys.iter().find_map(|k| {
                    let (MirExpr::Col(l), MirExpr::Col(r)) = (&k.left, &k.right) else {
                        return None;
                    };
                    Some((*col_stats.get(l)?, *col_stats.get(r)?))
                });
                let inner_est = estimate_join_rows(
                    l_rows,
                    r_rows,
                    eq_keys.len(),
                    residual,
                    left_key_unique,
                    right_key_unique,
                    key_stats,
                );
                let est_rows = match kind {
                    JoinKind::Inner => {
                        if range_pred.is_some() {
                            if l_rows == 0.0 || r_rows == 0.0 {
                                0.0
                            } else {
                                (inner_est * 0.25).max(1.0).min(l_rows * r_rows)
                            }
                        } else {
                            inner_est
                        }
                    }
                    JoinKind::Cross => {
                        let sel = estimate_filter_selectivity(residual, l_rows * r_rows, &[]);
                        (l_rows * r_rows * sel).max(if l_rows == 0.0 || r_rows == 0.0 {
                            0.0
                        } else {
                            1.0
                        })
                    }
                    JoinKind::Left => inner_est.max(l_rows),
                    JoinKind::Full => inner_est.max(l_rows).max(r_rows),
                    JoinKind::Asof => l_rows,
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
                    JoinKind::Semi
                    | JoinKind::Anti
                    | JoinKind::Single
                    | JoinKind::Mark { .. }
                    | JoinKind::Asof => unique_keys[l_idx].clone(),
                    JoinKind::Full => Vec::new(),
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
                    JoinKind::Left | JoinKind::Semi | JoinKind::Anti | JoinKind::Asof => {
                        DbspCompat::Stateful
                    }
                    JoinKind::Full => DbspCompat::BatchOnly(
                        "FULL OUTER JOIN in materialized views is not yet supported".into(),
                    ),
                    JoinKind::Single | JoinKind::Mark { .. } => {
                        DbspCompat::BatchOnly(format!("Join({kind:?})"))
                    }
                };
                dbsp_compat[idx] = merge_compat(&child_compat, join_compat);
            }
            RelNode::MultiwayJoin {
                inputs,
                vars,
                var_predicates,
                residual,
            } => {
                let rows: Vec<f64> = inputs
                    .iter()
                    .map(|i| stats[i.0 as usize].est_rows)
                    .collect();
                let rel_vars: Vec<Vec<usize>> = inputs
                    .iter()
                    .map(|i| {
                        let schema = &output_schema[i.0 as usize];
                        (0..vars.len())
                            .filter(|&v| vars[v].iter().any(|c| schema.contains(c)))
                            .collect()
                    })
                    .collect();
                let max_rows = rows.iter().copied().fold(1.0, f64::max);
                let var_ndv: Vec<f64> = vars
                    .iter()
                    .map(|cols| {
                        cols.iter()
                            .filter_map(|c| col_stats.get(c).map(|e| e.ndv))
                            .reduce(f64::max)
                            .unwrap_or_else(|| max_rows.powf(0.75))
                    })
                    .collect();
                let est = crate::sql::opt::wcoj::estimate_multiway_rows(&rows, &rel_vars, &var_ndv);
                let mut preds = var_predicates.clone();
                preds.extend(residual.iter().cloned());
                let est_rows = if est == 0.0 {
                    0.0
                } else {
                    (est * estimate_filter_selectivity(&preds, est, &[])).max(1.0)
                };
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                unique_keys[idx] = Vec::new();
                dbsp_compat[idx] = DbspCompat::BatchOnly(
                    "multiway joins are not supported in materialized views".into(),
                );
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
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
                    } else if let Some(groups) =
                        distinct_combinations(group_by, in_rows, &col_stats)
                    {
                        groups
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
                let agg_compat = if let Some((_, a)) = aggs.iter().find(|(_, a)| {
                    a.filter.is_some()
                        || matches!(
                            a.kind,
                            AggKind::ArgMin
                                | AggKind::ArgMax
                                | AggKind::ArrayAgg
                                | AggKind::StringAgg
                                | AggKind::BitAnd
                                | AggKind::BitOr
                                | AggKind::BitXor
                        )
                }) {
                    if a.filter.is_some() {
                        DbspCompat::BatchOnly(
                            "aggregate FILTER (WHERE ...) in materialized views is not yet supported"
                                .into(),
                        )
                    } else {
                        DbspCompat::BatchOnly(format!(
                            "aggregate {:?} in materialized views is not yet supported",
                            a.kind
                        ))
                    }
                } else {
                    DbspCompat::Stateful
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], agg_compat);
            }
            RelNode::Distinct { input } => {
                let in_idx = input.0 as usize;
                let in_rows = stats[in_idx].est_rows;
                let est_rows = if !unique_keys[in_idx].is_empty() {
                    in_rows
                } else if in_rows == 0.0 {
                    0.0
                } else if let Some(groups) =
                    distinct_combinations(&output_schema[idx], in_rows, &col_stats)
                {
                    groups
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
                offset,
                order_by,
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
                } else if offset.is_some() {
                    DbspCompat::BatchOnly("OFFSET without LIMIT".into())
                } else {
                    DbspCompat::Linear
                };
                dbsp_compat[idx] = merge_compat(&dbsp_compat[in_idx], topk_compat);
            }
            RelNode::RecursiveSelfRef { cols, .. } => {
                for &c in cols {
                    col_stats.insert(
                        c,
                        ColumnEstimate {
                            ndv: SELF_REF_EST_ROWS,
                            max_freq: 0.0,
                            origin: None,
                            recursive: true,
                        },
                    );
                }
                stats[idx] = PlanStats {
                    est_rows: SELF_REF_EST_ROWS,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = DbspCompat::Linear;
            }
            RelNode::RecursiveGroup { members } => {
                let mut compat = DbspCompat::Linear;
                let mut total_est = 0.0;
                let group_anchor_rows = group_anchor_rows(members, &stats);
                for m in members {
                    let (est, _) = recursive_member_estimate(
                        m,
                        group_anchor_rows,
                        &stats,
                        &output_schema,
                        &col_stats,
                    );
                    total_est += est;
                    for &ch in m.anchors.iter().chain(&m.steps) {
                        compat = merge_compat(&compat, dbsp_compat[ch.0 as usize].clone());
                    }
                    if m.mode.is_keyed() {
                        compat = DbspCompat::BatchOnly("USING KEY requires batch execution".into());
                    }
                }
                if members.len() > 1 && !matches!(compat, DbspCompat::BatchOnly(_)) {
                    compat = DbspCompat::BatchOnly(
                        "mutually recursive CTEs are not yet supported in materialized views"
                            .into(),
                    );
                } else if members.iter().any(|m| m.steps.len() > 1)
                    && !matches!(compat, DbspCompat::BatchOnly(_))
                {
                    // Several anchors are merged before lowering, several recursive terms are
                    // not. Keep this in step with `check_single_branch_member`.
                    compat = DbspCompat::BatchOnly(
                        "recursive CTEs with more than one recursive term are not yet supported in materialized views"
                            .into(),
                    );
                } else if !matches!(compat, DbspCompat::BatchOnly(_)) {
                    compat = merge_compat(&compat, DbspCompat::Stateful);
                }
                stats[idx] = PlanStats {
                    est_rows: total_est,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = compat;
            }
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                let g_idx = group.0 as usize;
                let RelNode::RecursiveGroup { members } = graph.node(*group) else {
                    unreachable!()
                };
                let member = members.iter().find(|m| m.cte_id == *cte_id).unwrap();
                let group_anchor_rows = group_anchor_rows(members, &stats);
                let (est, domain) = recursive_member_estimate(
                    member,
                    group_anchor_rows,
                    &stats,
                    &output_schema,
                    &col_stats,
                );
                let est_rows = if group_anchor_rows == 0.0 { 0.0 } else { est };
                for (j, &c) in cols.iter().enumerate() {
                    let ndv = domain.get(j).copied().flatten().unwrap_or(est).min(est);
                    col_stats.insert(
                        c,
                        ColumnEstimate {
                            ndv: ndv.max(1.0),
                            max_freq: 0.0,
                            origin: None,
                            recursive: false,
                        },
                    );
                }
                if member.mode.distinct() && !cols.is_empty() {
                    unique_keys[idx] = vec![cols.clone()];
                } else if let crate::sql::ir::RecursiveMode::Keyed {
                    key_col_indices, ..
                } = &member.mode
                {
                    unique_keys[idx] = vec![key_col_indices.iter().map(|&i| cols[i]).collect()];
                }
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = dbsp_compat[g_idx].clone();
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
        if node_has_non_deterministic_expr(graph.node(id)) {
            dbsp_compat[idx] = DbspCompat::BatchOnly(
                "non-deterministic function (random/setseed) is not supported in materialized views"
                    .into(),
            );
        }
    }

    Ok(PlanMeta {
        output_schema,
        ref_counts,
        unique_keys,
        stats,
        dbsp_compat,
        col_stats,
    })
}

/// A column holding one of `distinct` constants.
fn constant_estimate(distinct: f64) -> ColumnEstimate {
    ColumnEstimate {
        ndv: distinct,
        max_freq: 1.0 / distinct.max(1.0),
        origin: None,
        recursive: false,
    }
}

/// Columns a conjunct `col = <constant>` pins to one value.
fn eq_constrained_cols(predicates: &[MirExpr]) -> BTreeSet<ColId> {
    let mut out = BTreeSet::new();
    for p in predicates {
        if let MirExpr::Binary {
            left,
            op: BinaryOp::Eq | BinaryOp::IsNotDistinctFrom,
            right,
        } = p
        {
            match (left.as_ref(), right.as_ref()) {
                (MirExpr::Col(c), other) | (other, MirExpr::Col(c)) if !other.has_cols() => {
                    out.insert(*c);
                }
                _ => {}
            }
        }
    }
    out
}

/// Distinct combinations of `cols` among `rows` rows: the product of their NDVs, when every
/// column has one.
fn distinct_combinations(
    cols: &[ColId],
    rows: f64,
    col_stats: &BTreeMap<ColId, ColumnEstimate>,
) -> Option<f64> {
    if cols.is_empty() {
        return None;
    }
    let product: f64 = cols
        .iter()
        .map(|c| col_stats.get(c).map(|e| e.ndv.min(rows).max(1.0)))
        .product::<Option<f64>>()?;
    Some(product.min(rows).max(1.0))
}

/// Anchor rows of a whole recursive group: a mutual-recursion member may have none itself.
fn group_anchor_rows(members: &[RecMember], stats: &[PlanStats]) -> f64 {
    members
        .iter()
        .flat_map(|m| &m.anchors)
        .map(|a| stats[a.0 as usize].est_rows)
        .sum()
}

/// ENG-6 cardinality of one recursive group member and the domain bound of each column.
///
/// The step's fanout is its estimated output per recursive input row (self-references count
/// [`SELF_REF_EST_ROWS`] rows). Rows grow as `anchor · Σ_{i ≤ d} fanout^i` over
/// [`RECURSION_ESTIMATE_DEPTH`] rounds. A `UNION` member cannot exceed the product of its
/// column domains, and a `USING KEY` member the product of its key columns' domains. A
/// column's domain is the sum of the NDVs feeding it from anchors and steps; values read back
/// from the recursion add nothing, and a computed column (such as `depth + 1`) is unbounded.
fn recursive_member_estimate(
    m: &RecMember,
    group_anchor_rows: f64,
    stats: &[PlanStats],
    output_schema: &[Vec<ColId>],
    col_stats: &BTreeMap<ColId, ColumnEstimate>,
) -> (f64, Vec<Option<f64>>) {
    let width = m.output_cols.len();
    let mut domain: Vec<Option<f64>> = vec![Some(0.0); width];
    for &branch in m.anchors.iter().chain(&m.steps) {
        let rows = stats[branch.0 as usize].est_rows.max(1.0);
        let out = &output_schema[branch.0 as usize];
        for (j, d) in domain.iter_mut().enumerate() {
            match out.get(j).and_then(|c| col_stats.get(c)) {
                Some(e) if e.recursive => {}
                Some(e) => *d = d.map(|d| d + e.ndv.min(rows)),
                None => *d = None,
            }
        }
    }
    let anchor: f64 = m.anchors.iter().map(|a| stats[a.0 as usize].est_rows).sum();
    let seed = if anchor > 0.0 {
        anchor
    } else {
        group_anchor_rows
    };
    let step_rows: f64 = m.steps.iter().map(|s| stats[s.0 as usize].est_rows).sum();
    let fanout = step_rows / SELF_REF_EST_ROWS;
    let series: f64 = (0..=RECURSION_ESTIMATE_DEPTH).map(|i| fanout.powi(i)).sum();
    let mut est = seed * series;
    let bounded: Vec<usize> = match &m.mode {
        RecursiveMode::Keyed {
            key_col_indices, ..
        } => key_col_indices.clone(),
        mode if mode.distinct() => (0..width).collect(),
        _ => Vec::new(),
    };
    if !bounded.is_empty()
        && let Some(bound) = bounded
            .iter()
            .map(|&j| domain.get(j).copied().flatten())
            .product::<Option<f64>>()
    {
        est = est.min(bound);
    }
    if !est.is_finite() {
        est = 1e15;
    }
    (est.clamp(1.0, 1e15), domain)
}

fn node_has_non_deterministic_expr(node: &RelNode) -> bool {
    match node {
        RelNode::Scan { pushed_filters, .. } => {
            pushed_filters.iter().any(MirExpr::is_non_deterministic)
        }
        RelNode::Values { rows, .. } => rows
            .iter()
            .any(|r| r.iter().any(MirExpr::is_non_deterministic)),
        RelNode::TableFunc { args, .. } => args.iter().any(MirExpr::is_non_deterministic),
        RelNode::Filter { predicates, .. } => predicates.iter().any(MirExpr::is_non_deterministic),
        RelNode::Project { exprs, .. } => exprs.iter().any(|(_, e)| e.is_non_deterministic()),
        RelNode::Join {
            eq_keys,
            residual,
            range_pred,
            ..
        } => {
            eq_keys
                .iter()
                .any(|k| k.left.is_non_deterministic() || k.right.is_non_deterministic())
                || residual.iter().any(MirExpr::is_non_deterministic)
                || range_pred.as_ref().is_some_and(|rp| {
                    rp.left_ts.is_non_deterministic() || rp.right_ts.is_non_deterministic()
                })
        }
        RelNode::Aggregate { aggs, .. } => aggs.iter().any(|(_, a)| {
            a.args.iter().any(MirExpr::is_non_deterministic)
                || a.filter.as_ref().is_some_and(MirExpr::is_non_deterministic)
                || a.order_by.iter().any(|o| o.expr.is_non_deterministic())
        }),
        RelNode::Window {
            partition_by,
            order_by,
            funcs,
            ..
        } => {
            partition_by.iter().any(MirExpr::is_non_deterministic)
                || order_by.iter().any(|o| o.expr.is_non_deterministic())
                || funcs
                    .iter()
                    .any(|(_, f)| f.args.iter().any(MirExpr::is_non_deterministic))
        }
        RelNode::TopK {
            order_by,
            limit,
            offset,
            ..
        } => {
            order_by.iter().any(|o| o.expr.is_non_deterministic())
                || limit.as_ref().is_some_and(MirExpr::is_non_deterministic)
                || offset.as_ref().is_some_and(MirExpr::is_non_deterministic)
        }
        RelNode::MultiwayJoin {
            var_predicates,
            residual,
            ..
        } => var_predicates
            .iter()
            .chain(residual)
            .any(MirExpr::is_non_deterministic),
        RelNode::ViewScan { .. }
        | RelNode::Empty { .. }
        | RelNode::UnionAll { .. }
        | RelNode::Negate { .. }
        | RelNode::Distinct { .. }
        | RelNode::RecursiveGroup { .. }
        | RelNode::RecursiveOutput { .. }
        | RelNode::RecursiveSelfRef { .. }
        | RelNode::Apply { .. } => false,
    }
}

/// Estimated rows of an equi-join.
///
/// `key_stats` are the distributions of the first key pair, when both are known (ENG-6). A
/// many-to-many join then matches `|L|·|R| / max(ndv_L, ndv_R)` rows. When both keys come
/// from the same base column (a self-join such as `a.src = b.src`), the most frequent value
/// matches itself, so the join has at least `f_L·|L| · f_R·|R|` rows: this lower bound is
/// what makes power-law degree skew visible.
pub fn estimate_join_rows(
    l_rows: f64,
    r_rows: f64,
    eq_key_count: usize,
    residual: &[MirExpr],
    left_key_unique: bool,
    right_key_unique: bool,
    key_stats: Option<(ColumnEstimate, ColumnEstimate)>,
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
    } else if let Some((le, re)) = key_stats {
        let ndv_l = le.ndv.clamp(1.0, l_rows.max(1.0));
        let ndv_r = re.ndv.clamp(1.0, r_rows.max(1.0));
        let uniform = l_rows * r_rows / ndv_l.max(ndv_r);
        // Sharing a heavy hitter needs the same distribution on both sides. Knowing one
        // side's most frequent value says nothing about its frequency on the other.
        let heavy = if le.origin.is_some() && le.origin == re.origin {
            le.max_freq * l_rows * re.max_freq * r_rows
        } else {
            0.0
        };
        let extra = eq_key_count.saturating_sub(1);
        (uniform.max(heavy) * 0.5_f64.powi(extra as i32))
            .min(l_rows * r_rows)
            .max(1.0)
    } else {
        // Without column NDV histograms, assume non-unique keys have sublinear
        // distinctness (`n^0.75`) so many-to-many joins estimate strictly higher
        // cardinality than unique PK/FK joins (letting DPccp prefer selective
        // unique joins first) while avoiding quadratic blow-up.
        let denom = l_rows.max(r_rows).powf(0.75).max(1.0);
        let extra = eq_key_count.saturating_sub(1);
        let est = (l_rows * r_rows / denom) * 0.5_f64.powi(extra as i32);
        est.min(l_rows * r_rows).max(1.0)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::db::DbConfig;
    use crate::sql::SqlSession;
    use crate::sql::binder::{AggKind, BoundStatement};
    use crate::sql::ir::{ApplyKind, JoinEqKey, MirAggExpr, OrderKey};
    use crate::types::{IndexId, Value};

    fn eq_col_lit(col: ColId, val: i64) -> MirExpr {
        MirExpr::Binary {
            left: Box::new(MirExpr::Col(col)),
            op: BinaryOp::Eq,
            right: Box::new(MirExpr::Literal(Value::Int64(val))),
        }
    }

    fn cmp_col_lit(col: ColId, op: BinaryOp, val: i64) -> MirExpr {
        MirExpr::Binary {
            left: Box::new(MirExpr::Col(col)),
            op,
            right: Box::new(MirExpr::Literal(Value::Int64(val))),
        }
    }

    /// Regression for F-030: a base-table scan was marked `BatchOnly` whenever a `RowId` entry
    /// appeared in its `cols`, but `lower_relation` appends one to *every* base-table scan and
    /// column pruning only runs inside `optimize()`. With the optimizer off, every base scan
    /// was therefore `BatchOnly` and `merge_compat` propagated that to the whole tree, making
    /// the marker meaningless. It must now track whether `_row_id` is actually consumed.
    #[test]
    fn only_a_genuinely_consumed_row_id_marks_a_scan_batch_only() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_compat_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        {
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE compat_t (id BIGINT NOT NULL, score INT)")
                .unwrap();
            s.execute("INSERT INTO compat_t VALUES (1, 10)").unwrap();
        }

        // Lower without the optimizer, which is exactly the configuration the over-trigger hid
        // behind: `decorrelate_only` runs no column pruning, so the scan still carries `_row_id`.
        let compat_of = |sql: &str| -> (DbspCompat, DbspCompat, bool) {
            let BoundStatement::Query(q) = crate::sql::binder::parse_and_bind(&db, sql).unwrap()
            else {
                panic!("expected a query: {sql}");
            };
            let graph =
                crate::sql::opt::decorrelate_only(crate::sql::ir::lower::lower_query(&q).unwrap())
                    .unwrap();
            let scan_idx = graph
                .nodes
                .iter()
                .position(|nd| matches!(nd, RelNode::Scan { .. }))
                .expect("a base-table scan");
            // The premise of the bug: `_row_id` is present in the scan's `cols` either way.
            let row_id_declared = match &graph.nodes[scan_idx] {
                RelNode::Scan { cols, .. } => {
                    cols.iter().any(|&(tcr, _)| tcr == TableColRef::RowId)
                }
                _ => unreachable!(),
            };
            let meta = compute_meta(&graph, &*db).unwrap();
            (
                meta.dbsp_compat[scan_idx].clone(),
                meta.dbsp_compat[graph.root.0 as usize].clone(),
                row_id_declared,
            )
        };

        for sql in [
            "SELECT id FROM compat_t",
            "SELECT id, score FROM compat_t WHERE score > 5",
            "SELECT * FROM compat_t",
        ] {
            let (scan, root, declared) = compat_of(sql);
            assert!(declared, "the unpruned scan should still declare _row_id");
            assert_eq!(scan, DbspCompat::Linear, "{sql} scan");
            assert_ne!(
                root,
                DbspCompat::BatchOnly("_row_id is not supported in materialized views".into()),
                "{sql} root"
            );
        }

        // Projected, filtered on, grouped by or ordered by: each genuinely consumes `_row_id`.
        for sql in [
            "SELECT _row_id FROM compat_t",
            "SELECT id FROM compat_t WHERE _row_id = 1",
            "SELECT _row_id, COUNT(*) FROM compat_t GROUP BY _row_id",
            "SELECT id FROM compat_t ORDER BY _row_id",
        ] {
            let (scan, root, declared) = compat_of(sql);
            assert!(declared);
            assert!(
                matches!(scan, DbspCompat::BatchOnly(_)),
                "{sql} scan was {scan:?}"
            );
            assert!(
                matches!(root, DbspCompat::BatchOnly(_)),
                "{sql} root was {root:?}"
            );
        }

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn estimate_filter_selectivity_covers_predicates_unique_keys_and_floor() {
        let c0 = ColId(0);
        let c1 = ColId(1);

        // Empty & literal TRUE / FALSE / NULL
        assert_eq!(estimate_filter_selectivity(&[], 1000.0, &[]), 1.0);
        assert_eq!(
            estimate_filter_selectivity(&[MirExpr::Literal(Value::Bool(true))], 1000.0, &[]),
            1.0
        );
        assert_eq!(
            estimate_filter_selectivity(&[MirExpr::Literal(Value::Bool(false))], 1000.0, &[]),
            0.0
        );
        assert_eq!(
            estimate_filter_selectivity(&[MirExpr::Literal(Value::Null)], 1000.0, &[]),
            0.0
        );
        // FALSE dominates even alongside selective predicates.
        assert_eq!(
            estimate_filter_selectivity(
                &[eq_col_lit(c0, 1), MirExpr::Literal(Value::Bool(false))],
                1000.0,
                &[vec![c0]]
            ),
            0.0
        );

        // Non-unique Eq & IsNotDistinctFrom -> 0.1
        assert!(
            (estimate_filter_selectivity(&[eq_col_lit(c0, 42)], 1000.0, &[]) - 0.1).abs() < 1e-9
        );
        assert!(
            (estimate_filter_selectivity(
                &[cmp_col_lit(c0, BinaryOp::IsNotDistinctFrom, 42)],
                1000.0,
                &[]
            ) - 0.1)
                .abs()
                < 1e-9
        );

        // Unique-key Eq (both `col = lit` and `lit = col`) -> 1 / n
        let sel_pk = estimate_filter_selectivity(&[eq_col_lit(c0, 42)], 500.0, &[vec![c0]]);
        assert!((sel_pk - (1.0 / 500.0)).abs() < 1e-9, "got {sel_pk}");
        let flipped_eq = MirExpr::Binary {
            left: Box::new(MirExpr::Literal(Value::Int64(42))),
            op: BinaryOp::Eq,
            right: Box::new(MirExpr::Col(c0)),
        };
        let sel_pk_flip = estimate_filter_selectivity(&[flipped_eq], 500.0, &[vec![c0]]);
        assert!((sel_pk_flip - (1.0 / 500.0)).abs() < 1e-9);

        // Composite unique key only triggers when ALL key columns are equality-constrained.
        let sel_partial = estimate_filter_selectivity(&[eq_col_lit(c0, 1)], 500.0, &[vec![c0, c1]]);
        assert!((sel_partial - 0.1).abs() < 1e-9);
        let sel_full_comp = estimate_filter_selectivity(
            &[eq_col_lit(c0, 1), eq_col_lit(c1, 2)],
            500.0,
            &[vec![c0, c1]],
        );
        assert!((sel_full_comp - (1.0 / 500.0)).abs() < 1e-9);

        // Range (<, <=, >, >=) and BETWEEN -> 0.33
        for op in [BinaryOp::Lt, BinaryOp::Le, BinaryOp::Gt, BinaryOp::Ge] {
            let s = estimate_filter_selectivity(&[cmp_col_lit(c0, op, 10)], 1000.0, &[]);
            assert!((s - 0.33).abs() < 1e-9, "op {op:?}: {s}");
        }
        let between = MirExpr::Between {
            expr: Box::new(MirExpr::Col(c0)),
            low: Box::new(MirExpr::Literal(Value::Int64(1))),
            high: Box::new(MirExpr::Literal(Value::Int64(10))),
            negated: false,
        };
        assert!((estimate_filter_selectivity(&[between], 1000.0, &[]) - 0.33).abs() < 1e-9);

        // IS NULL (0.05) and IS NOT NULL (0.95)
        let is_null = MirExpr::IsNull(Box::new(MirExpr::Col(c0)));
        let is_not_null = MirExpr::IsNotNull(Box::new(MirExpr::Col(c0)));
        assert!((estimate_filter_selectivity(&[is_null], 1000.0, &[]) - 0.05).abs() < 1e-9);
        assert!((estimate_filter_selectivity(&[is_not_null], 1000.0, &[]) - 0.95).abs() < 1e-9);

        // IN list (0.1 * len, capped at 0.8)
        let in3 = MirExpr::InList {
            expr: Box::new(MirExpr::Col(c0)),
            list: vec![
                MirExpr::Literal(Value::Int64(1)),
                MirExpr::Literal(Value::Int64(2)),
                MirExpr::Literal(Value::Int64(3)),
            ],
            negated: false,
        };
        assert!((estimate_filter_selectivity(&[in3], 1000.0, &[]) - 0.3).abs() < 1e-9);
        let in12 = MirExpr::InList {
            expr: Box::new(MirExpr::Col(c0)),
            list: (0..12).map(|i| MirExpr::Literal(Value::Int64(i))).collect(),
            negated: false,
        };
        assert!((estimate_filter_selectivity(&[in12], 1000.0, &[]) - 0.8).abs() < 1e-9);

        // OR: s1 + s2 - s1 * s2 = 0.1 + 0.1 - 0.01 = 0.19
        let or_pred = MirExpr::Binary {
            left: Box::new(eq_col_lit(c0, 1)),
            op: BinaryOp::Or,
            right: Box::new(eq_col_lit(c1, 2)),
        };
        assert!((estimate_filter_selectivity(&[or_pred], 1000.0, &[]) - 0.19).abs() < 1e-9);

        // Multiplicative combination with floor `1.0 / base_rows.max(1000.0)`
        let many_eqs = vec![
            eq_col_lit(c0, 1),
            eq_col_lit(c1, 2),
            cmp_col_lit(c0, BinaryOp::Gt, 0),
            MirExpr::IsNull(Box::new(MirExpr::Col(c1))),
        ];
        // Raw product: 0.1 * 0.1 * 0.33 * 0.05 = 0.000165 < 1/1000 = 0.001
        let floored = estimate_filter_selectivity(&many_eqs, 500.0, &[]);
        assert!((floored - 0.001).abs() < 1e-9, "got {floored}");
        let floored_large = estimate_filter_selectivity(&many_eqs, 100_000.0, &[]);
        assert!(
            (floored_large - 0.000165).abs() < 1e-9,
            "got {floored_large}"
        );
    }

    #[test]
    fn column_stats_sample_is_exact_when_it_covers_the_table_and_scales_otherwise() {
        let rows: Vec<Vec<Value>> = (0..100)
            .map(|i| {
                vec![
                    Value::Int64(i % 10),
                    if i % 4 == 0 {
                        Value::Null
                    } else {
                        Value::Int64(i)
                    },
                    Value::Int64(if i < 60 { 0 } else { i }),
                ]
            })
            .collect();
        let exact = column_stats_from_sample(&rows, 3, 100.0);
        assert_eq!(exact[0].ndv, Some(10.0));
        assert_eq!(exact[0].max_freq, Some(0.1));
        assert_eq!(exact[0].null_frac, 0.0);
        assert_eq!(exact[1].ndv, Some(75.0));
        assert_eq!(exact[1].null_frac, 0.25);
        // Heavy hitter: 60 of the 100 rows hold `0`.
        assert_eq!(exact[2].ndv, Some(41.0));
        assert_eq!(exact[2].max_freq, Some(0.6));
        // A sample of 100 of 10,000 rows: values seen once scale by sqrt(N/n) = 10, values
        // seen repeatedly do not. Ten repeated values stay ten.
        let scaled = column_stats_from_sample(&rows, 3, 10_000.0);
        assert_eq!(scaled[0].ndv, Some(10.0));
        assert_eq!(scaled[1].ndv, Some(750.0));
        assert_eq!(scaled[2].ndv, Some(401.0));
        // Equal across numeric types; an empty sample knows nothing.
        let mixed = vec![vec![Value::Int64(3)], vec![Value::Float64(3.0)]];
        assert_eq!(column_stats_from_sample(&mixed, 1, 2.0)[0].ndv, Some(1.0));
        assert_eq!(
            column_stats_from_sample(&[], 1, 0.0)[0],
            ColumnStats::default()
        );
    }

    #[test]
    fn heavy_hitters_raise_many_to_many_join_estimates() {
        let col = |ndv, max_freq, origin| ColumnEstimate {
            ndv,
            max_freq,
            origin,
            recursive: false,
        };
        let t = Some((TableId(7), 0));
        // Uniform keys: |L|·|R| / max NDV.
        let uniform = estimate_join_rows(
            1000.0,
            1000.0,
            1,
            &[],
            false,
            false,
            Some((col(100.0, 0.01, t), col(100.0, 0.01, t))),
        );
        assert_eq!(uniform, 10_000.0);
        // One value holds half of both sides of a self-join: it alone matches 500·500.
        let skewed = estimate_join_rows(
            1000.0,
            1000.0,
            1,
            &[],
            false,
            false,
            Some((col(100.0, 0.5, t), col(100.0, 0.5, t))),
        );
        assert_eq!(skewed, 250_000.0);
        // Different origins share no known heavy hitter: the uniform estimate stands.
        let other = estimate_join_rows(
            1000.0,
            1000.0,
            1,
            &[],
            false,
            false,
            Some((col(100.0, 0.5, t), col(100.0, 0.01, Some((TableId(8), 1))))),
        );
        assert_eq!(other, 10_000.0);
    }

    #[test]
    fn estimate_join_rows_covers_all_join_regimes_and_non_unique_f13() {
        // Empty side -> 0.0
        assert_eq!(
            estimate_join_rows(0.0, 500.0, 1, &[], false, true, None),
            0.0
        );
        assert_eq!(
            estimate_join_rows(500.0, 0.0, 1, &[], true, false, None),
            0.0
        );

        // Cross join (eq_key_count == 0) -> |L| * |R|
        assert_eq!(
            estimate_join_rows(20.0, 30.0, 0, &[], false, false, None),
            600.0
        );

        // Unique-unique -> min(|L|, |R|)
        assert_eq!(
            estimate_join_rows(100.0, 500.0, 1, &[], true, true, None),
            100.0
        );
        assert_eq!(
            estimate_join_rows(500.0, 100.0, 1, &[], true, true, None),
            100.0
        );

        // FK-PK (right unique) -> |L|
        assert_eq!(
            estimate_join_rows(100.0, 500.0, 1, &[], false, true, None),
            100.0
        );
        // PK-FK (left unique) -> |R|
        assert_eq!(
            estimate_join_rows(500.0, 100.0, 1, &[], true, false, None),
            100.0
        );

        // Non-unique many-to-many (F-13):
        // 1) filtered(100) ⋈ lookup(500): strictly > FK-PK (100.0) and strictly < cross (50_000.0)
        let fk_pk = estimate_join_rows(100.0, 500.0, 1, &[], false, true, None);
        let m2m = estimate_join_rows(100.0, 500.0, 1, &[], false, false, None);
        let expected_m2m = 100.0 * 500.0 / 500.0_f64.powf(0.75);
        assert!((m2m - expected_m2m).abs() < 1e-6);
        assert!(
            m2m > fk_pk && m2m < 100.0 * 500.0,
            "non-unique join ({m2m}) must exceed FK-PK ({fk_pk}) without quadratic blow-up"
        );

        // 2) Equal sizes (500, 500): strictly > FK-PK (500.0)
        let eq_fk_pk = estimate_join_rows(500.0, 500.0, 1, &[], false, true, None);
        let eq_m2m = estimate_join_rows(500.0, 500.0, 1, &[], false, false, None);
        assert!(eq_m2m > eq_fk_pk, "m2m={eq_m2m}, fk_pk={eq_fk_pk}");

        // 3) big(3000) ⋈ mid(300): strictly > min(3000, 300) = 300
        let big_mid = estimate_join_rows(3000.0, 300.0, 1, &[], false, false, None);
        assert!(big_mid > 300.0 && big_mid < 3000.0 * 300.0, "got {big_mid}");

        // 4) Extra equi-keys decrease non-unique estimate monotonically via 0.5^extra, floored at 1.0
        let m2m_k1 = estimate_join_rows(100.0, 500.0, 1, &[], false, false, None);
        let m2m_k2 = estimate_join_rows(100.0, 500.0, 2, &[], false, false, None);
        let m2m_k3 = estimate_join_rows(100.0, 500.0, 3, &[], false, false, None);
        assert!((m2m_k2 - m2m_k1 * 0.5).abs() < 1e-6);
        assert!((m2m_k3 - m2m_k1 * 0.25).abs() < 1e-6);
        let m2m_many = estimate_join_rows(10.0, 10.0, 20, &[], false, false, None);
        assert_eq!(m2m_many, 1.0);

        // Residual selectivity applies on top of join base cardinality.
        let with_res = estimate_join_rows(
            100.0,
            500.0,
            1,
            &[cmp_col_lit(ColId(0), BinaryOp::Gt, 5)],
            false,
            true,
            None,
        );
        assert!((with_res - 33.0).abs() < 1e-9, "got {with_res}");
    }

    #[test]
    fn compute_meta_propagates_unique_keys_and_dbsp_compat() {
        let mut g = PlanGraph::new();
        let mut provider = StaticStatsProvider::default();

        // Table 1 (`a`): PK on u0 (not null), UNIQUE NOT NULL on u1, nullable UNIQUE on u2, plus _row_id.
        let a_pk = g.mint_col("a_pk", DataType::Int64, false);
        let a_uniq = g.mint_col("a_uniq", DataType::Int64, false);
        let a_null_uniq = g.mint_col("a_null_uniq", DataType::Int64, true);
        let a_rid = g.mint_col("_row_id", DataType::UInt64, false);
        provider.tables.insert(
            TableId(1),
            TableStats {
                est_rows: 1000.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 24,
                indexes: vec![
                    IndexDef {
                        index_id: IndexId(1),
                        table_id: TableId(1),
                        name: "a_pkey".into(),
                        column_indices: vec![0],
                        unique: true,
                        is_primary: true,
                    },
                    IndexDef {
                        index_id: IndexId(2),
                        table_id: TableId(1),
                        name: "a_u1_uniq".into(),
                        column_indices: vec![1],
                        unique: true,
                        is_primary: false,
                    },
                    IndexDef {
                        index_id: IndexId(3),
                        table_id: TableId(1),
                        name: "a_u2_null_uniq".into(),
                        column_indices: vec![2],
                        unique: true,
                        is_primary: false,
                    },
                ],
                col_types: vec![DataType::Int64, DataType::Int64, DataType::Int64],
                col_nullable: vec![false, false, true],
                col_stats: Vec::new(),
            },
        );
        let scan_a = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "a".into(),
            schema_version: 1,
            cols: vec![
                (TableColRef::User(0), a_pk),
                (TableColRef::User(1), a_uniq),
                (TableColRef::User(2), a_null_uniq),
            ],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        let scan_a_rid = g.add_node(RelNode::Scan {
            table_id: TableId(1),
            table_name: "a".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), a_pk), (TableColRef::RowId, a_rid)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });

        // Table 2 (`b`): PK on u0, non-unique u1.
        let b_pk = g.mint_col("b_pk", DataType::Int64, false);
        let b_fk = g.mint_col("b_fk", DataType::Int64, false);
        provider.tables.insert(
            TableId(2),
            TableStats {
                est_rows: 200.0,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 16,
                indexes: vec![IndexDef {
                    index_id: IndexId(4),
                    table_id: TableId(2),
                    name: "b_pkey".into(),
                    column_indices: vec![0],
                    unique: true,
                    is_primary: true,
                }],
                col_types: vec![DataType::Int64, DataType::Int64],
                col_nullable: vec![false, false],
                col_stats: Vec::new(),
            },
        );
        let scan_b = g.add_node(RelNode::Scan {
            table_id: TableId(2),
            table_name: "b".into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), b_pk), (TableColRef::User(1), b_fk)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });

        // Filter over scan_a (Linear, preserves unique keys)
        let filt_a = g.add_node(RelNode::Filter {
            input: scan_a,
            predicates: vec![cmp_col_lit(a_uniq, BinaryOp::Gt, 10)],
        });

        // Project renaming a_pk -> p_pk and dropping a_uniq & a_rid (Linear, preserves [p_pk] only)
        let p_pk = g.mint_col("p_pk", DataType::Int64, false);
        let p_null = g.mint_col("p_null", DataType::Int64, true);
        let proj_a = g.add_node(RelNode::Project {
            input: filt_a,
            exprs: vec![
                (p_pk, MirExpr::Col(a_pk)),
                (p_null, MirExpr::Col(a_null_uniq)),
            ],
        });

        // Inner Join on non-unique b_fk = p_pk (left unique -> preserves right unique key b_pk; Bilinear)
        let j_inner_pk = g.add_node(RelNode::Join {
            left: proj_a,
            right: scan_b,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(p_pk),
                right: MirExpr::Col(b_fk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
        });

        // Left Join on b_fk = p_pk (right_key_unique=false -> combined key [p_pk, b_pk]; Stateful)
        let j_left = g.add_node(RelNode::Join {
            left: proj_a,
            right: scan_b,
            kind: JoinKind::Left,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(p_pk),
                right: MirExpr::Col(b_fk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
        });

        // Semi & Anti joins preserve left unique keys and are Stateful.
        let j_semi = g.add_node(RelNode::Join {
            left: proj_a,
            right: scan_b,
            kind: JoinKind::Semi,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(p_pk),
                right: MirExpr::Col(b_fk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
        });
        let j_anti = g.add_node(RelNode::Join {
            left: proj_a,
            right: scan_b,
            kind: JoinKind::Anti,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(p_pk),
                right: MirExpr::Col(b_fk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
        });

        // Grouped Aggregate sets unique_keys = [group_by] and is Stateful.
        let agg_cnt = g.mint_col("cnt", DataType::Int64, false);
        let agg = g.add_node(RelNode::Aggregate {
            input: j_inner_pk,
            group_by: vec![b_fk],
            aggs: vec![(
                agg_cnt,
                MirAggExpr {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            )],
        });

        // Distinct adds full output schema to unique_keys and is Stateful.
        let dist = g.add_node(RelNode::Distinct { input: proj_a });

        // TopK with unbounded ORDER BY -> BatchOnly; with LIMIT -> Stateful.
        let topk_unbounded = g.add_node(RelNode::TopK {
            input: proj_a,
            order_by: vec![OrderKey {
                expr: MirExpr::Col(p_pk),
                asc: true,
                nulls_first: false,
            }],
            limit: None,
            offset: None,
        });
        let topk_limited = g.add_node(RelNode::TopK {
            input: proj_a,
            order_by: vec![OrderKey {
                expr: MirExpr::Col(p_pk),
                asc: true,
                nulls_first: false,
            }],
            limit: Some(MirExpr::Literal(Value::Int64(10))),
            offset: None,
        });

        // Apply -> BatchOnly
        let app = g.add_node(RelNode::Apply {
            outer: proj_a,
            inner: scan_b,
            kind: ApplyKind::Semi,
            correlated_cols: vec![],
        });

        // Verify each operator as a reachable root of `compute_meta`.
        let meta_for = |graph: &mut PlanGraph, root: NodeId| {
            graph.root = root;
            compute_meta(graph, &provider).unwrap()
        };

        let meta_agg = meta_for(&mut g, agg);

        // Scan unique keys: `a_pk`, `a_uniq` — NOT nullable `a_null_uniq`!
        let a_uks = &meta_agg.unique_keys[scan_a.0 as usize];
        assert!(a_uks.contains(&vec![a_pk]));
        assert!(a_uks.contains(&vec![a_uniq]));
        assert!(!a_uks.contains(&vec![a_null_uniq]));
        assert_eq!(meta_agg.dbsp_compat[scan_a.0 as usize], DbspCompat::Linear);

        // Scan projecting `_row_id`: unique key includes `_row_id`, but BatchOnly for DBSP.
        let meta_rid = meta_for(&mut g, scan_a_rid);
        assert!(meta_rid.unique_keys[scan_a_rid.0 as usize].contains(&vec![a_rid]));
        assert!(matches!(
            meta_rid.dbsp_compat[scan_a_rid.0 as usize],
            DbspCompat::BatchOnly(_)
        ));

        // Filter preserves unique keys & Linear
        assert_eq!(meta_agg.unique_keys[filt_a.0 as usize], *a_uks);
        assert_eq!(meta_agg.dbsp_compat[filt_a.0 as usize], DbspCompat::Linear);

        // Project keeps renamed [p_pk], drops unprojected keys
        assert_eq!(meta_agg.unique_keys[proj_a.0 as usize], vec![vec![p_pk]]);
        assert_eq!(meta_agg.dbsp_compat[proj_a.0 as usize], DbspCompat::Linear);

        // Inner join (left unique): preserves right unique key [b_pk], Bilinear
        assert_eq!(
            meta_agg.unique_keys[j_inner_pk.0 as usize],
            vec![vec![b_pk]]
        );
        assert_eq!(
            meta_agg.dbsp_compat[j_inner_pk.0 as usize],
            DbspCompat::Bilinear
        );

        // Aggregate: unique on group_by [b_fk], Stateful
        assert_eq!(meta_agg.unique_keys[agg.0 as usize], vec![vec![b_fk]]);
        assert_eq!(meta_agg.dbsp_compat[agg.0 as usize], DbspCompat::Stateful);

        // Left join (right not unique): combined [p_pk, b_pk], Stateful
        let meta_left = meta_for(&mut g, j_left);
        assert_eq!(
            meta_left.unique_keys[j_left.0 as usize],
            vec![vec![p_pk, b_pk]]
        );
        assert_eq!(
            meta_left.dbsp_compat[j_left.0 as usize],
            DbspCompat::Stateful
        );

        // Semi & Anti preserve left unique keys [p_pk], Stateful
        let meta_semi = meta_for(&mut g, j_semi);
        assert_eq!(meta_semi.unique_keys[j_semi.0 as usize], vec![vec![p_pk]]);
        assert_eq!(
            meta_semi.dbsp_compat[j_semi.0 as usize],
            DbspCompat::Stateful
        );

        let meta_anti = meta_for(&mut g, j_anti);
        assert_eq!(meta_anti.unique_keys[j_anti.0 as usize], vec![vec![p_pk]]);
        assert_eq!(
            meta_anti.dbsp_compat[j_anti.0 as usize],
            DbspCompat::Stateful
        );

        // Distinct: preserves [p_pk] and adds full output schema [p_pk, p_null], Stateful
        let meta_dist = meta_for(&mut g, dist);
        assert!(meta_dist.unique_keys[dist.0 as usize].contains(&vec![p_pk]));
        assert!(meta_dist.unique_keys[dist.0 as usize].contains(&vec![p_pk, p_null]));
        assert_eq!(meta_dist.dbsp_compat[dist.0 as usize], DbspCompat::Stateful);

        // TopK & Apply dbsp_compat
        let meta_topk_unb = meta_for(&mut g, topk_unbounded);
        assert!(matches!(
            meta_topk_unb.dbsp_compat[topk_unbounded.0 as usize],
            DbspCompat::BatchOnly(_)
        ));
        let meta_topk_lim = meta_for(&mut g, topk_limited);
        assert_eq!(
            meta_topk_lim.dbsp_compat[topk_limited.0 as usize],
            DbspCompat::Stateful
        );
        let meta_app = meta_for(&mut g, app);
        assert!(matches!(
            meta_app.dbsp_compat[app.0 as usize],
            DbspCompat::BatchOnly(_)
        ));
    }

    #[test]
    fn database_table_stats_provider_returns_morsel_est_rows_and_indexes() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_stats_provider_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute(
                "CREATE TABLE stats_t (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, score INT)",
            )
            .unwrap();
            s.execute("CREATE INDEX idx_stats_score ON stats_t (score)")
                .unwrap();
            for i in 1..=25i64 {
                s.execute(&format!(
                    "INSERT INTO stats_t VALUES ({i}, 'user_{i}', {})",
                    i * 10
                ))
                .unwrap();
            }

            let tid = db.table_id("stats_t").unwrap();
            let ts = db
                .table_stats(tid)
                .expect("table_stats should succeed for existing table");
            assert_eq!(ts.est_rows, 25.0);
            assert_eq!(
                ts.col_types,
                vec![DataType::Int64, DataType::VarChar, DataType::Int32]
            );
            assert_eq!(ts.col_nullable, vec![false, false, true]);
            assert_eq!(ts.avg_row_bytes, 8 + 24 + 4);
            assert_eq!(ts.indexes.len(), 2);
            assert!(ts.indexes.iter().any(|idx| idx.is_primary && idx.unique));
            assert!(
                ts.indexes
                    .iter()
                    .any(|idx| idx.name == "idx_stats_score" && !idx.unique)
            );

            assert!(db.table_stats(TableId(999_999)).is_none());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
