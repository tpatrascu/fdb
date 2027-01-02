//! Lightweight table statistics, cardinality/selectivity estimation, unique-key propagation,
//! and DBSP compatibility classification (`PlanMeta`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::error::Result;
use crate::sql::binder::{JoinKind, TableFuncKind};
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::sql::index_keys::IndexKeys;
use crate::sql::ir::lower::collect_subtree_col_refs;
use crate::sql::ir::{
    ColId, ColumnEstimate, DbspCompat, MirExpr, NodeId, PlanGraph, PlanMeta, PlanStats, RecMember,
    RecursiveMode, RelNode, Shape, TableColRef,
};
use crate::sql::opt::row_order::{LeafValues, RowOrder};
use crate::sql::opt::sample::{
    RowReservoir, SampleRows, SampledFilters, SampledTable, ScanFilters, filter_share,
};
use crate::sql::opt::view_keys::ViewKeys;
use crate::types::{DataType, IndexDef, TableId, Value};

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
    /// Some values are on overflow pages. The sample does not read them, so equal ones count as
    /// different, and `ndv` is too high.
    pub has_unread: bool,
}

/// PAX leaves sampled per table for column statistics, spread over the `RowId` range.
pub const STATS_SAMPLE_LEAVES: usize = 8;

/// Rows of a view whose rows are not known.
const UNKNOWN_VIEW_ROWS: f64 = 100.0;

/// Rows of a table function for each row of its input, if they cannot be calculated.
#[doc(hidden)]
pub fn unknown_table_func_rows(kind: TableFuncKind) -> f64 {
    match kind {
        TableFuncKind::GenerateSeries { .. } => 100.0,
        TableFuncKind::Unnest { .. } => 4.0,
    }
}

/// Step rounds of a recursive CTE assumed by its cardinality estimate (ENG-6).
pub const RECURSION_ESTIMATE_DEPTH: i32 = 8;

/// Rows assumed for each recursive self-reference while estimating a step's fanout.
pub(super) const SELF_REF_EST_ROWS: f64 = 100.0;

/// How often each value occurs in each column of a sample of rows. Keeps every distinct value
/// once, so the caller can drop a value as soon as it is counted.
#[derive(Debug)]
pub struct TableSample {
    rows: usize,
    chosen: RowReservoir,
    columns: Vec<ColumnSample>,
    order: LeafValues,
    /// The number of the current leaf.
    leaf: usize,
    key: Vec<u8>,
}

#[derive(Debug, Default, Clone)]
struct ColumnSample {
    counts: HashMap<Vec<u8>, Seen>,
    non_null: usize,
    /// The value before the current one, and its leaf.
    last: Option<(Vec<u8>, usize)>,
    /// Leaves with a value.
    leaves: u64,
    /// Values that come right after another one on the same leaf, and those that are not equal to it.
    pairs: u64,
    changes: u64,
    /// Has a number, which stands for a long value in columns of other types.
    has_number: bool,
}

/// How often a value was seen.
#[derive(Debug, Clone)]
struct Seen {
    count: u64,
    /// The first leaf that had it, and whether another one had it too.
    leaf: usize,
    is_elsewhere: bool,
}

impl TableSample {
    /// The same `seed` chooses the same rows, to try filters on them.
    pub fn new(columns: usize, seed: u64) -> Self {
        Self {
            rows: 0,
            chosen: RowReservoir::new(columns, seed),
            columns: vec![ColumnSample::default(); columns],
            order: LeafValues::new(columns),
            leaf: 0,
            key: Vec::new(),
        }
    }

    /// The rows that follow are on another leaf, behind those before.
    pub fn begin_leaf(&mut self) {
        self.leaf += 1;
        self.order.begin_leaf();
    }

    /// If another leaf follows, it is the last one of the table. It only counts for the order of the
    /// columns (ST-15). Otherwise, a state that only the newest rows have would look frequent.
    /// `next_row_id` is the next free `RowId`.
    pub fn begin_last(&mut self, next_row_id: u64) {
        self.order.begin_last(next_row_id);
    }

    /// The number of columns that are counted.
    pub fn columns(&self) -> usize {
        self.columns.len()
    }

    /// Begin a row. A column that gets no value in it counts as NULL.
    pub fn add_row(&mut self) {
        self.rows += 1;
        self.chosen.begin_row(self.columns.len());
    }

    /// Like [`Self::add_row`], for the row with this `RowId`.
    pub fn add_row_at(&mut self, row_id: u64) {
        if !self.order.is_at_last() {
            self.add_row();
        }
        self.order.add_row(row_id);
    }

    /// Count the value of `column` in the current row. The rows of a leaf have to come in their order.
    ///
    /// A number instead of a text, bytes or a list stands for a long value that was not read.
    pub fn add_value(&mut self, column: usize, value: &Value) {
        self.order.add_value(column, value);
        if self.order.is_at_last() {
            return;
        }
        self.chosen.add_value(column, value);
        self.key.clear();
        if !crate::exec::join_core::encode_join_key_value(value, false, &mut self.key, true) {
            return;
        }
        let column = &mut self.columns[column];
        column.non_null += 1;
        column.has_number |= matches!(value, Value::UInt64(_));
        let leaf = self.leaf;
        match &mut column.last {
            Some((last, at)) if *at == leaf => {
                column.pairs += 1;
                if *last != self.key {
                    column.changes += 1;
                    last.clone_from(&self.key);
                }
            }
            last => {
                column.leaves += 1;
                *last = Some((self.key.clone(), leaf));
            }
        }
        match column.counts.get_mut(self.key.as_slice()) {
            Some(seen) => {
                seen.count += 1;
                seen.is_elsewhere |= seen.leaf != leaf;
            }
            None => {
                let seen = Seen {
                    count: 1,
                    leaf,
                    is_elsewhere: false,
                };
                column.counts.insert(self.key.clone(), seen);
            }
        }
    }

    /// What is worth keeping of a table with columns of these types: a few numbers for each, and some
    /// rows.
    pub fn summary(self, types: &[DataType]) -> SampleSummary {
        let present = |column: usize| self.columns[column].non_null as f64 / self.rows as f64;
        let order = self.order.finish(types, present);
        let summary = |(at, column): (usize, &ColumnSample)| {
            let seen = || column.counts.values();
            let order = order.as_ref().filter(|order| order.has(at));
            let is_together = |seen: &&Seen| seen.count > 1 && !seen.is_elsewhere;
            ColumnSummary {
                non_null: column.non_null as u64,
                distinct: column.counts.len() as u64,
                once: seen().filter(|seen| seen.count == 1).count() as u64,
                together: seen().filter(is_together).count() as u64,
                most: seen().map(|seen| seen.count).max().unwrap_or(0),
                leaves: column.leaves,
                pairs: column.pairs,
                changes: column.changes,
                is_ordered: order.is_some(),
                range: order.and_then(|order| order.integers(at, *types.get(at)?)),
                in_index: None,
                has_unread: column.has_number && types.get(at) != Some(&DataType::UInt64),
            }
        };
        SampleSummary {
            rows: self.rows as u64,
            columns: self.columns.iter().enumerate().map(summary).collect(),
            values: self.chosen.into_rows(types),
            order,
        }
    }
}

/// A sample of a table that is kept (ST-3): a few numbers for each column, and some rows. The
/// estimates are worked out for the rows that the table has now, so a sample stays useful while the
/// table grows.
#[derive(Debug, Clone, PartialEq)]
pub struct SampleSummary {
    rows: u64,
    columns: Vec<ColumnSummary>,
    pub(super) values: Option<SampleRows>,
    /// The columns that follow the order of the rows, if there are any.
    order: Option<RowOrder>,
}

#[derive(Debug, Clone, PartialEq)]
struct ColumnSummary {
    /// Rows with a value.
    non_null: u64,
    /// Different values, and those that were seen only once.
    distinct: u64,
    once: u64,
    /// Those that were seen several times, but only on one leaf.
    together: u64,
    /// How often the most frequent value was seen.
    most: u64,
    /// Leaves with a value.
    leaves: u64,
    /// Values right after another one on the same leaf, and those that are not equal to it.
    pairs: u64,
    changes: u64,
    /// The values rise with the rows of the table (ST-15), so they do not come back.
    is_ordered: bool,
    /// For such a column with integers: how many there are between the first and the last one, and how
    /// many rows the table had then.
    range: Option<(f64, f64)>,
    /// The distinct values that an index has, and what the sample alone said at that time.
    in_index: Option<(f64, f64)>,
    has_unread: bool,
}

impl SampleSummary {
    /// Sampled rows.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn memory_bytes(&self) -> usize {
        let columns = self.columns.capacity() * size_of::<ColumnSummary>();
        size_of::<Self>() + columns + self.values_bytes()
    }

    /// Memory of the rows, and of the values of ordered columns.
    pub fn values_bytes(&self) -> usize {
        let values = self.values.as_ref().map_or(0, SampleRows::memory_bytes);
        values + self.order.as_ref().map_or(0, RowOrder::memory_bytes)
    }

    /// Keep only the numbers of the columns.
    pub fn remove_values(&mut self) {
        self.values = None;
        self.order = None;
    }

    /// The share of the rows of `table` that pass the filters of a scan (ST-12). The conditions are
    /// tried on the rows of the sample. An index of the table can know better, and so does the order of
    /// the rows (ST-15). `next_row_id` is the next free `RowId` of the table now.
    pub fn filter_share(
        &self,
        scan: &ScanFilters<'_>,
        table: &TableStats,
        next_row_id: u64,
        provider: &dyn TableStatsProvider,
    ) -> f64 {
        let sample = SampledTable {
            rows: self.values.as_ref(),
            order: self.order.as_ref(),
            next_row_id,
            columns: &self.column_stats(table.est_rows),
        };
        filter_share(scan, &sample, table, provider)
    }

    /// The filters of a scan that [`Self::share_of`] can try. `None` if there are none.
    pub fn compile_filters(&self, scan: &ScanFilters<'_>) -> Option<SampledFilters> {
        SampledFilters::new(self.values.as_ref()?, self.order.as_ref(), scan)
    }

    /// The share of the rows that pass `filters`, which were compiled for this sample. `next_row_id` is
    /// the next free `RowId` of the table now.
    pub fn share_of(
        &self,
        filters: &SampledFilters,
        params: &[Value],
        next_row_id: u64,
    ) -> Option<f64> {
        let sample = (self.values.as_ref()?, self.order.as_ref());
        filters.share(sample, params, next_row_id)
    }

    /// The number of columns that the table had.
    pub fn columns(&self) -> usize {
        self.columns.len()
    }

    /// An index has `distinct` values of `column` while the table has `rows` rows. That is better than
    /// the estimate of the sample, whose leaves hold rows from the same time.
    pub fn use_index(&mut self, column: usize, distinct: f64, rows: f64) {
        let sampled = self.rows;
        if let Some(column) = self.columns.get_mut(column) {
            // Another index may have been here, but this has to be what the sample alone says.
            column.in_index = None;
            let estimate = column.stats(sampled, rows).ndv;
            column.in_index = estimate.map(|estimate| (distinct, estimate));
        }
    }

    /// Column distributions of a table of `rows` rows.
    pub fn column_stats(&self, rows: f64) -> Vec<ColumnStats> {
        let columns = self.columns.iter();
        columns
            .map(|column| column.stats(self.rows, rows))
            .collect()
    }
}

impl ColumnSummary {
    /// Distinct values scale with the Guaranteed-Error Estimator of Charikar et al.:
    /// `sqrt(N / n) · f1 + (d − f1)`, where `d` values were seen and `f1` of them once. A sample
    /// covering the whole table is exact.
    ///
    /// Rows that are written together often share a value (ST-17). So a value that was seen several
    /// times, but only on one leaf, stands for `N / n` others, and so does each one of a column that
    /// rises with the rows. But there are never more values than runs of equal ones.
    fn distinct(&self, rows: f64, total: f64) -> f64 {
        let (d, once) = (self.distinct as f64, self.once as f64);
        let non_null = self.non_null as f64;
        if self.non_null == 0 || total <= non_null {
            return d;
        }
        let scale = total / non_null;
        // One leaf does not tell whether a value comes back. And if values fill several leaves, one
        // change more or less would be hundreds of values, unless a range limits them.
        let knows_runs = self.leaves > 1 && (self.changes >= self.leaves || self.range.is_some());
        let distinct = if knows_runs {
            let together = self.together as f64;
            let scale_of_once = if self.is_ordered { scale } else { scale.sqrt() };
            let mut limit = total;
            if self.pairs > 0 {
                limit = (total * self.changes as f64 / self.pairs as f64).max(d);
            }
            if let Some((integers, rows_then)) = self.range {
                limit = limit.min(integers * (rows / rows_then).max(1.0));
            }
            (scale_of_once * once + scale * together + (d - once - together)).min(limit)
        } else {
            scale.sqrt() * once + (d - once)
        };
        distinct.clamp(d, total)
    }

    fn stats(&self, sampled: u64, rows: f64) -> ColumnStats {
        if sampled == 0 {
            return ColumnStats::default();
        }
        let non_null = self.non_null as f64;
        let null_frac = (sampled - self.non_null) as f64 / sampled as f64;
        let total = (rows * (1.0 - null_frac)).max(non_null);
        let mut ndv = self.distinct(rows, total);
        if let Some((distinct, estimate)) = self.in_index {
            // The index had more values as the table grew, by as much as the sample says.
            let growth = if estimate > 0.0 { ndv / estimate } else { 1.0 };
            ndv = (distinct * growth).clamp(1.0, rows.max(1.0));
        }
        ColumnStats {
            ndv: Some(ndv),
            max_freq: (self.non_null > 0).then_some(self.most as f64 / sampled as f64),
            null_frac,
            // An index has read them.
            has_unread: self.has_unread && self.in_index.is_none(),
        }
    }
}

/// Source of table statistics and index metadata for the optimizer (mockable in unit tests).
pub trait TableStatsProvider {
    /// Sizes and indexes. Reads no leaf, except for a table with a single page.
    fn table_stats(&self, table_id: TableId) -> Option<TableStats>;

    /// If the size of a table is only a guess, take its sample now, which also counts rows (ST-19).
    /// Returns whether the size is another one now. Only for plans that need the sample anyway.
    fn learn_size(&self, _table_id: TableId) -> bool {
        false
    }

    /// What the values of the columns look like in a table of `rows` rows (ENG-6), by table column.
    /// Can read pages, so only plans that need it ask for it. `None` without a sample.
    fn column_stats(&self, _table_id: TableId, _rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        None
    }

    /// Estimated entries that an index scan of `probe` visits. `None` when there is no usable
    /// estimate, which makes the access path fall back to its fixed ranking.
    fn index_matches(&self, _index: &IndexDef, _probe: &IndexProbe<'_>) -> Option<f64> {
        None
    }

    /// The share of the rows of a table that pass the filters of a scan (ST-12). `None` without a
    /// sample.
    fn filter_share(&self, _table_id: TableId, _scan: &ScanFilters<'_>) -> Option<f64> {
        None
    }

    /// Rows of a materialized view (ST-10). `None` if they are not known.
    fn view_rows(&self, _name: &str, _registration_id: u64) -> Option<f64> {
        None
    }

    /// The unique keys of a materialized view (ST-18). `None` if they are not known, and for the circuits
    /// of views.
    fn view_keys(&self, _name: &str, _registration_id: u64) -> Option<Arc<ViewKeys>> {
        None
    }

    /// Like [`Self::column_stats`] for all rows, but only if the table has a sample already. For the
    /// tables behind a view, which the plan does not read.
    fn kept_column_stats(&self, _table_id: TableId) -> Option<Arc<Vec<ColumnStats>>> {
        None
    }

    /// Rows of a table function for each row of its input (ST-16). `None` if its arguments need more
    /// than constants and parameters, and for the circuits of views.
    fn table_func_rows(&self, _kind: TableFuncKind, _args: &[MirExpr]) -> Option<f64> {
        None
    }

    /// The session's `multiway_join` setting (ENG-8).
    fn multiway_join_mode(&self) -> crate::sql::settings::MultiwayJoinMode {
        crate::sql::settings::MultiwayJoinMode::Auto
    }

    /// The values of the parameters, if the plan is made for them.
    fn params(&self) -> Option<&[crate::types::Value]> {
        None
    }

    /// Whether the plan may rely on a parameter without a type that can be compared with values of
    /// `data_type`, so that this does not fail.
    fn can_compare_param(&self, _index: usize, _data_type: DataType) -> bool {
        false
    }

    /// The plan relies on that now. It must not be used for values that are different.
    fn compares_param(&self, _index: usize, _data_type: DataType) {}

    /// Whether a test has switched off a rule.
    #[doc(hidden)]
    fn is_off(&self, _rule: PlanRule) -> bool {
        false
    }

    /// How joins of two inputs are executed, if a test or `plan-bench` forces that.
    #[doc(hidden)]
    fn forced_join(&self) -> ForcedJoin {
        ForcedJoin::No
    }
}

/// A method for all joins outside of recursive steps. Joins that do not allow it become hash joins.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ForcedJoin {
    /// The planner chooses.
    #[default]
    No,
    Hash,
    /// Read the right side, and look up its rows in an index of the left one.
    LookUpLeft,
    /// Read the left side, and look up its rows in an index of the right one.
    LookUpRight,
}

/// A rule of the planner that tests can switch off.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanRule {
    /// An index reads several ranges (PL-3).
    SeveralRanges,
    /// `LIKE 'abc%'` reads a range of an index (PL-5).
    TextStart,
    /// `IS NULL` reads a range of an index (PL-5).
    IsNull,
    /// `(a, b) < (1, 2)` reads the range up to `a <= 1` (PL-5).
    RowComparison,
    /// Several indexes are read for a condition with `OR` (PL-4).
    SeveralIndexes,
    /// `(a AND b) OR (a AND c)` becomes `a AND (b OR c)` (PL-4).
    CommonConditions,
    /// The first rows of a left join or a union need few rows of its inputs (PL-9).
    LimitBelow,
    /// An index is read in the order of `ORDER BY … LIMIT` (PL-6).
    IndexOrder,
    /// `DISTINCT` reads one row for each value in an index (PL-7).
    IndexGroups,
    /// If this is off, an index is read in order also if that is expensive, and gives up after no
    /// more entries than expected (PL-6).
    EntryBudget,
    /// A left join goes away if nobody needs its right side (PL-8).
    UnusedJoins,
    /// `GROUP BY` with a key leaves out other columns of the table (PL-12).
    GroupByKey,
    /// Each reader of a simple CTE gets its own copy (PL-13).
    CopyCte,
    /// Filters enter a recursion (PL-15).
    EnterRecursion,
    /// If this is off, only a `LIMIT` directly above a `UNION ALL` ends a recursion early (PL-16).
    StopRecursion,
    /// A join with `OR` becomes several joins (PL-17).
    OrJoins,
    /// If this is off, a join with `OR` becomes several joins also if that is more expensive (PL-17).
    OrJoinCost,
    /// A window only keeps the first rows of each partition if nobody needs the others (PL-14).
    FirstOfPartition,
    /// `LEFT JOIN`, `EXISTS` and `NOT EXISTS` take part in the order of joins (PL-11).
    OuterJoinOrder,
    /// `EXISTS` and `IN (SELECT …)` start from the inside if that is cheaper (PL-11).
    InsideOut,
    /// Aggregates and windows only compute the groups that a join needs (PL-10).
    NeededGroups,
    /// If this is off, they also do so if that is more expensive (PL-10).
    NeededGroupsCost,
    /// Materialized views have unique keys (ST-18).
    ViewKeys,
}

impl PlanRule {
    pub const ALL: [Self; 23] = [
        Self::SeveralRanges,
        Self::TextStart,
        Self::IsNull,
        Self::RowComparison,
        Self::SeveralIndexes,
        Self::CommonConditions,
        Self::LimitBelow,
        Self::IndexOrder,
        Self::IndexGroups,
        Self::EntryBudget,
        Self::UnusedJoins,
        Self::GroupByKey,
        Self::CopyCte,
        Self::EnterRecursion,
        Self::StopRecursion,
        Self::OrJoins,
        Self::OrJoinCost,
        Self::FirstOfPartition,
        Self::OuterJoinOrder,
        Self::InsideOut,
        Self::NeededGroups,
        Self::NeededGroupsCost,
        Self::ViewKeys,
    ];
}

/// Key predicate of a candidate index scan.
#[derive(Debug, Clone, Copy)]
pub struct IndexProbe<'a> {
    pub keys: &'a IndexKeys<BoundExpr>,
    /// The key comes from the rows of a join. Then its parameters are not those of the statement.
    pub is_lookup: bool,
}

/// Static in-memory stats provider for deterministic unit tests.
#[derive(Debug, Default, Clone)]
pub struct StaticStatsProvider {
    pub tables: BTreeMap<TableId, TableStats>,
    pub columns: BTreeMap<TableId, Arc<Vec<ColumnStats>>>,
    pub views: BTreeMap<String, f64>,
    pub view_keys: BTreeMap<String, Arc<ViewKeys>>,
}

impl TableStatsProvider for StaticStatsProvider {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        self.tables.get(&table_id).cloned()
    }

    fn column_stats(&self, table_id: TableId, _rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        self.columns.get(&table_id).cloned()
    }

    fn view_rows(&self, name: &str, _registration_id: u64) -> Option<f64> {
        self.views.get(name).copied()
    }

    fn view_keys(&self, name: &str, _registration_id: u64) -> Option<Arc<ViewKeys>> {
        self.view_keys.get(name).cloned()
    }

    fn kept_column_stats(&self, table_id: TableId) -> Option<Arc<Vec<ColumnStats>>> {
        self.columns.get(&table_id).cloned()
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
    compute_meta_with(graph, provider, false)
}

/// Like [`compute_meta`]. With `samples`, the filters of all tables are tried on a sample of their
/// rows, also if the plan has no join or group that needs it.
pub(crate) fn compute_meta_with(
    graph: &PlanGraph,
    provider: &dyn TableStatsProvider,
    samples: bool,
) -> Result<PlanMeta> {
    // Filters that follow from a join make its inputs smaller, but not its result.
    let joins = if graph.derived_filters.is_empty() {
        None
    } else {
        let mut own = graph.clone();
        let derived = std::mem::take(&mut own.derived_filters);
        for node in &mut own.nodes {
            if let RelNode::Scan {
                pushed_filters: filters,
                ..
            }
            | RelNode::Filter {
                predicates: filters,
                ..
            } = node
            {
                filters.retain(|filter| !derived.contains(filter));
            }
        }
        Some(compute_meta_with(&own, provider, samples)?.stats)
    };
    let of_join = |id: usize, est_rows: f64| match &joins {
        Some(stats) => stats[id].est_rows,
        None => est_rows,
    };

    let n = graph.nodes.len();
    let Shape {
        order: topo,
        schemas: output_schema,
        ref_counts,
    } = graph.shape()?;
    // Only these estimate rows from the values of columns.
    let needs_columns = topo.iter().any(|&id| {
        !matches!(
            graph.node(id),
            RelNode::Scan { .. }
                | RelNode::ViewScan { .. }
                | RelNode::Filter { .. }
                | RelNode::Project { .. }
                | RelNode::TopK { .. }
                | RelNode::Boundary { .. }
        )
    });
    let tries_filters = needs_columns || samples;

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
                if needs_columns {
                    provider.learn_size(*table_id);
                }
                let mut tstats = provider.table_stats(*table_id);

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

                let is_one_row = fixes_unique_key(pushed_filters, &ukeys);
                let tries_filters = tries_filters && !pushed_filters.is_empty() && !is_one_row;
                if tries_filters && !needs_columns && provider.learn_size(*table_id) {
                    tstats = provider.table_stats(*table_id);
                }
                let base_rows = tstats.as_ref().map_or(1000.0, |s| s.est_rows);
                let tried = tries_filters
                    .then(|| {
                        let scan = ScanFilters {
                            filters: pushed_filters,
                            cols,
                            col_infos: &graph.cols,
                        };
                        provider.filter_share(*table_id, &scan)
                    })
                    .flatten();
                let sel = tried.unwrap_or_else(|| {
                    estimate_filter_selectivity(pushed_filters, base_rows, &ukeys)
                });
                let est_rows = (base_rows * sel).max(1.0);
                let columns = (tstats.as_ref().filter(|_| needs_columns))
                    .and_then(|stats| provider.column_stats(*table_id, stats.est_rows));
                if let Some(columns) = columns {
                    let pinned = eq_constrained_cols(pushed_filters);
                    for &(tcr, cid) in cols {
                        let TableColRef::User(ci) = tcr else {
                            continue;
                        };
                        let Some(ColumnStats {
                            ndv: Some(ndv),
                            max_freq,
                            ..
                        }) = columns.get(ci).copied()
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
                                table_rows: Some(base_rows),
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
            RelNode::ViewScan {
                view_name,
                registration_id,
                cols,
            } => {
                let rows = provider.view_rows(view_name, *registration_id);
                let keys = match provider.is_off(PlanRule::ViewKeys) {
                    true => None,
                    false => provider.view_keys(view_name, *registration_id),
                };
                if let Some(keys) = keys {
                    let col = |at: &usize| cols.iter().find(|(own, _)| own == at).map(|&(_, c)| c);
                    unique_keys[idx] = (keys.unique.iter())
                        .filter_map(|key| key.iter().map(col).collect())
                        .collect();
                    if needs_columns && let Some(rows) = rows {
                        let rows = rows.max(1.0);
                        for &(at, cid) in cols {
                            if let Some(ndv) = view_ndv(provider, &keys, at, rows) {
                                let estimate = ColumnEstimate {
                                    ndv,
                                    max_freq: 0.0,
                                    origin: keys.origin(at),
                                    table_rows: Some(rows),
                                    recursive: false,
                                };
                                col_stats.insert(cid, estimate);
                            }
                        }
                    }
                }
                stats[idx] = PlanStats {
                    est_rows: rows.map_or(UNKNOWN_VIEW_ROWS, |rows| rows.max(1.0)),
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
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                let known = provider.table_func_rows(*kind, args);
                let known = known.map(|rows| rows.max(1.0));
                let fanout = known.unwrap_or_else(|| unknown_table_func_rows(*kind));
                if let TableFuncKind::GenerateSeries { .. } = kind
                    && let (Some(rows), Some(&value)) = (known, output_cols.first())
                {
                    // All values are different. This is no unique key, which rewrites would use.
                    let estimate = ColumnEstimate {
                        table_rows: known,
                        ..constant_estimate(rows)
                    };
                    col_stats.insert(value, estimate);
                }
                let est_rows = match input {
                    Some(inp) => (stats[inp.0 as usize].est_rows * fanout).max(0.0),
                    None => fanout,
                };
                stats[idx] = PlanStats {
                    est_rows,
                    est_row_bytes: row_bytes,
                };
                dbsp_compat[idx] = input.map_or(DbspCompat::Linear, |node| {
                    dbsp_compat[node.0 as usize].clone()
                });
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
                    } else if !expr.has_cols() && !expr.has_udf() && !expr.is_non_deterministic() {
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
                                table_rows: parts.iter().map(|(e, _)| e.table_rows).sum(),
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
            RelNode::Negate { input } | RelNode::Boundary { input } => {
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

                // Two different texts can be equal to one time, so a unique key of texts does not find
                // only one of them.
                let key_col = |key: &MirExpr, other: &MirExpr| match key {
                    MirExpr::Col(c) if is_same_value(graph, key, other) => Some(*c),
                    _ => None,
                };
                let l_key_cols: BTreeSet<ColId> = (eq_keys.iter())
                    .filter_map(|k| key_col(&k.left, &k.right))
                    .collect();
                let r_key_cols: BTreeSet<ColId> = (eq_keys.iter())
                    .filter_map(|k| key_col(&k.right, &k.left))
                    .collect();
                let left_key_unique = unique_keys[l_idx]
                    .iter()
                    .any(|uk| !uk.is_empty() && uk.iter().all(|c| l_key_cols.contains(c)));
                let right_key_unique = unique_keys[r_idx]
                    .iter()
                    .any(|uk| !uk.is_empty() && uk.iter().all(|c| r_key_cols.contains(c)));

                let mut key_stats = KeyStats::default();
                for key in eq_keys {
                    key_stats.add(&key.left, &key.right, &col_stats);
                }
                let inner_est = estimate_join_rows(
                    l_rows,
                    r_rows,
                    eq_keys.len(),
                    residual,
                    left_key_unique,
                    right_key_unique,
                    &key_stats,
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
                        estimate_condition_rows(kind, l_rows, r_rows, residual, &key_stats)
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
                    est_rows: of_join(idx, est_rows),
                    est_row_bytes: row_bytes,
                };
                let child_compat = merge_compat(&dbsp_compat[l_idx], dbsp_compat[r_idx].clone());
                let join_compat = match kind {
                    JoinKind::Inner | JoinKind::Cross => DbspCompat::Bilinear,
                    JoinKind::Left | JoinKind::Semi | JoinKind::Anti | JoinKind::Asof => {
                        DbspCompat::Stateful
                    }
                    JoinKind::Full => DbspCompat::Stateful,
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
                    est_rows: of_join(idx, est_rows),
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
                let batch_only = aggs.iter().find_map(|(_, a)| a.kind.batch_only_name());
                let agg_compat = match batch_only {
                    Some(name) => DbspCompat::BatchOnly(format!(
                        "{name} is not supported in materialized views"
                    )),
                    None => DbspCompat::Stateful,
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
                            table_rows: None,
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
                compat = merge_compat(&compat, DbspCompat::Stateful);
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
                            table_rows: None,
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
        table_rows: None,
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
                (MirExpr::Col(c), other) | (other, MirExpr::Col(c))
                    if !other.has_cols() && !other.has_udf() =>
                {
                    out.insert(*c);
                }
                _ => {}
            }
        }
    }
    out
}

/// Distinct values of an output column of a view with `rows` rows (ST-18), if its definition tells them.
fn view_ndv(
    provider: &dyn TableStatsProvider,
    keys: &ViewKeys,
    position: usize,
    rows: f64,
) -> Option<f64> {
    if keys.is_key(position) {
        return Some(rows);
    }
    // The view has no other values than the table.
    let (table, column) = keys.origin(position)?;
    let ndv = provider.kept_column_stats(table)?.get(column)?.ndv?;
    Some(ndv.clamp(1.0, rows))
}

/// Distinct combinations of `cols` among `rows` rows: the product of their NDVs, when every
/// column has one.
pub(super) fn distinct_combinations(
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
pub(super) fn group_anchor_rows(members: &[RecMember], stats: &[PlanStats]) -> f64 {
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

/// Whether evaluating the plan below `root` twice could give two different results.
pub(crate) fn subplan_is_non_deterministic(graph: &PlanGraph, root: NodeId) -> bool {
    subplan_any_expr(graph, root, MirExpr::is_non_deterministic)
}

pub(crate) fn subplan_any_expr(
    graph: &PlanGraph,
    root: NodeId,
    mut test: impl FnMut(&MirExpr) -> bool,
) -> bool {
    let mut seen = BTreeSet::new();
    let mut work = vec![root];
    while let Some(id) = work.pop() {
        if seen.insert(id) {
            if node_any_expr(graph.node(id), &mut test) {
                return true;
            }
            work.extend(graph.node(id).children());
        }
    }
    false
}

#[doc(hidden)]
pub fn node_has_non_deterministic_expr(node: &RelNode) -> bool {
    node_any_expr(node, MirExpr::is_non_deterministic)
}

/// Collect all distinct live native UDF handles referenced in reachable nodes of `graph`,
/// along with the total number of `MirExpr::Udf` call sites (for pre-waking and `last_use`
/// signaling in materialized view commits).
#[doc(hidden)]
pub fn graph_live_udfs(graph: &PlanGraph) -> (Vec<crate::exec::udf::UdfCall>, usize) {
    let mut live: Vec<crate::exec::udf::UdfCall> = Vec::new();
    let mut site_count = 0usize;
    if let Ok(order) = graph.topological_order() {
        for id in order {
            node_any_expr(graph.node(id), |expr| {
                expr.any(|e| {
                    if let MirExpr::Udf { func, .. } = e {
                        site_count += 1;
                        if !live.iter().any(|u| {
                            std::sync::Arc::ptr_eq(&u.0.implementation, &func.0.implementation)
                        }) {
                            live.push(func.clone());
                        }
                    }
                    false
                })
            });
        }
    }
    (live, site_count)
}

pub(crate) fn node_any_expr(node: &RelNode, mut test: impl FnMut(&MirExpr) -> bool) -> bool {
    match node {
        RelNode::Scan { pushed_filters, .. } => pushed_filters.iter().any(&mut test),
        RelNode::Values { rows, .. } => rows.iter().any(|r| r.iter().any(&mut test)),
        RelNode::TableFunc { args, .. } => args.iter().any(&mut test),
        RelNode::Filter { predicates, .. } => predicates.iter().any(&mut test),
        RelNode::Project { exprs, .. } => exprs.iter().any(|(_, e)| test(e)),
        RelNode::Join {
            eq_keys,
            residual,
            range_pred,
            ..
        } => {
            eq_keys.iter().any(|k| test(&k.left) || test(&k.right))
                || residual.iter().any(&mut test)
                || range_pred
                    .as_ref()
                    .is_some_and(|rp| test(&rp.left_ts) || test(&rp.right_ts))
        }
        RelNode::Aggregate { aggs, .. } => aggs.iter().any(|(_, a)| {
            a.args.iter().any(&mut test)
                || a.filter.as_ref().is_some_and(&mut test)
                || a.order_by.iter().any(|o| test(&o.expr))
        }),
        RelNode::Window {
            partition_by,
            order_by,
            funcs,
            ..
        } => {
            partition_by.iter().any(&mut test)
                || order_by.iter().any(|o| test(&o.expr))
                || funcs.iter().any(|(_, f)| f.args.iter().any(&mut test))
        }
        RelNode::TopK {
            order_by,
            limit,
            offset,
            ..
        } => {
            order_by.iter().any(|o| test(&o.expr))
                || limit.as_ref().is_some_and(&mut test)
                || offset.as_ref().is_some_and(&mut test)
        }
        RelNode::MultiwayJoin {
            var_predicates,
            residual,
            ..
        } => var_predicates.iter().chain(residual).any(&mut test),
        RelNode::Apply {
            kind:
                crate::sql::ir::ApplyKind::Mark {
                    predicate: Some(p), ..
                },
            ..
        } => test(p),
        RelNode::ViewScan { .. }
        | RelNode::Empty { .. }
        | RelNode::UnionAll { .. }
        | RelNode::Negate { .. }
        | RelNode::Boundary { .. }
        | RelNode::Distinct { .. }
        | RelNode::RecursiveGroup { .. }
        | RelNode::RecursiveOutput { .. }
        | RelNode::RecursiveSelfRef { .. }
        | RelNode::Apply { .. } => false,
    }
}

/// What is known about the values of the keys of an equi-join (ENG-6).
#[derive(Debug, Default)]
pub struct KeyStats {
    /// Left and right column of each pair of which both are known. A column is only in one pair:
    /// with `a = b`, the second of `a = c AND b = c` changes nothing.
    pairs: Vec<[(ColId, ColumnEstimate); 2]>,
    /// Pairs with an unknown side, such as a calculation.
    unknown: i32,
}

impl KeyStats {
    /// Add the pair `left = right`, where `left` belongs to the left side of the join.
    pub fn add(
        &mut self,
        left: &MirExpr,
        right: &MirExpr,
        col_stats: &BTreeMap<ColId, ColumnEstimate>,
    ) {
        let known = |expr: &MirExpr| match expr {
            MirExpr::Col(col) => Some((*col, *col_stats.get(col)?)),
            _ => None,
        };
        let (Some(left), Some(right)) = (known(left), known(right)) else {
            self.unknown += 1;
            return;
        };
        if !(self.pairs.iter()).any(|[l, r]| l.0 == left.0 || r.0 == right.0) {
            self.pairs.push([left, right]);
        }
    }

    /// Whether the size of a table behind the keys is known, so that [`Self::matches`] can be used.
    fn know_a_table(&self) -> bool {
        (self.pairs.iter().flatten()).any(|(_, column)| column.table_rows.is_some())
    }

    /// Distinct values of the keys on one side: the product for the columns of each table, but not
    /// more than the table has rows. Filters do not count, because the values that they remove
    /// are still on the other side.
    fn distinct(&self, side: usize, rows: f64) -> f64 {
        let mut tables: Vec<(Option<TableId>, f64, f64)> = Vec::new();
        for pair in &self.pairs {
            let column = pair[side].1;
            let table = column.origin.map(|(table, _)| table);
            let limit = column.table_rows.unwrap_or(rows).max(1.0);
            let distinct = column.ndv.clamp(1.0, limit);
            match (tables.iter_mut()).find(|known| known.0.is_some() && known.0 == table) {
                Some(known) => known.1 = (known.1 * distinct).min(known.2),
                None => tables.push((table, distinct, limit)),
            }
        }
        tables.iter().map(|(_, distinct, _)| distinct).product()
    }

    /// The distinct values of the column of one side that has the most.
    fn distinct_of_one(&self, side: usize, rows: f64) -> f64 {
        let columns = self.pairs.iter().map(|pair| {
            let column = pair[side].1;
            let limit = column.table_rows.unwrap_or(rows).max(1.0);
            column.ndv.clamp(1.0, limit)
        });
        columns.fold(1.0, f64::max)
    }

    /// Rows of the join of `l` and `r` rows: `l · r / max(D_l, D_r)` with [`Self::distinct`]
    /// (ST-11). `unique` says which sides have a unique key over the keys.
    ///
    /// The product over the columns of a side is too large if they depend on each other. For a unique key,
    /// its rows limit it. The other side can have no more combinations that match, so there only single
    /// columns count, whose number is known.
    fn matches(&self, l: f64, r: f64, unique: [bool; 2]) -> f64 {
        let distinct = match unique {
            [true, false] => self.distinct(0, l).max(self.distinct_of_one(1, r)),
            [false, true] => self.distinct(1, r).max(self.distinct_of_one(0, l)),
            _ => self.distinct(0, l).max(self.distinct(1, r)),
        };
        let uniform = l * r / distinct;
        // The most frequent values of a table joined with itself match each other.
        let same = |[l, r]: &[(ColId, ColumnEstimate); 2]| {
            l.1.origin.is_some() && l.1.origin == r.1.origin
        };
        let heavy = if self.pairs.iter().all(same) {
            let share = |[l, r]: &[(ColId, ColumnEstimate); 2]| l.1.max_freq * r.1.max_freq;
            l * r * self.pairs.iter().map(share).product::<f64>()
        } else {
            0.0
        };
        (uniform.max(heavy) * 0.5_f64.powi(self.unknown)).min(l * r)
    }
}

/// Estimated rows of an equi-join.
///
/// If the tables behind the keys are known, [`KeyStats::matches`] tells the rows (ST-11). With a
/// unique key on one side, there are at most as many as the other side has.
///
/// Without a sampled table, the rules below apply. The circuits of views never have one, and depend
/// on these rules: they are built again after a restart, and have to come out the same.
/// If both keys of the first known pair have statistics (ENG-6), a many-to-many join matches
/// `|L|·|R| / max(ndv_L, ndv_R)` rows. When both keys come from the same base column (a self-join
/// such as `a.src = b.src`), the most frequent value matches itself, so the join has at least
/// `f_L·|L| · f_R·|R|` rows: this lower bound is what makes power-law degree skew visible.
pub fn estimate_join_rows(
    l_rows: f64,
    r_rows: f64,
    eq_key_count: usize,
    residual: &[MirExpr],
    left_key_unique: bool,
    right_key_unique: bool,
    key_stats: &KeyStats,
) -> f64 {
    if l_rows == 0.0 || r_rows == 0.0 {
        return 0.0;
    }
    let base = if eq_key_count == 0 {
        l_rows * r_rows
    } else if key_stats.know_a_table() {
        let mut rows = key_stats.matches(l_rows, r_rows, [left_key_unique, right_key_unique]);
        if left_key_unique {
            rows = rows.min(r_rows);
        }
        if right_key_unique {
            rows = rows.min(l_rows);
        }
        rows.max(1.0)
    } else if left_key_unique && right_key_unique {
        l_rows.min(r_rows)
    } else if right_key_unique {
        l_rows
    } else if left_key_unique {
        r_rows
    } else if let Some(&[(_, le), (_, re)]) = key_stats.pairs.first() {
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

/// Estimated rows of the left side that pass a `Semi` or an `Anti` join. Without a sampled table it is
/// half of them, also in the circuits of views.
pub(super) fn estimate_condition_rows(
    kind: &JoinKind,
    l_rows: f64,
    r_rows: f64,
    residual: &[MirExpr],
    key_stats: &KeyStats,
) -> f64 {
    if l_rows == 0.0 {
        return 0.0;
    }
    let share = match key_stats.know_a_table() && residual.is_empty() {
        true => {
            // The keys that are left on the right side, of all that the left one can have.
            let found = key_stats.distinct(1, r_rows).min(r_rows.max(1.0));
            let found = (found / key_stats.distinct(0, l_rows)).min(1.0);
            found * 0.5_f64.powi(key_stats.unknown)
        }
        false => 0.5,
    };
    match kind {
        // Keys without a match are easily overlooked.
        JoinKind::Anti => (l_rows * (1.0 - share).max(0.05)).max(1.0),
        _ => (l_rows * share).max(1.0),
    }
}

/// Whether at most one row can match, because all columns of a unique key have one value.
fn fixes_unique_key(predicates: &[MirExpr], unique_keys: &[Vec<ColId>]) -> bool {
    let fixed = eq_constrained_cols(predicates);
    let is_fixed = |key: &Vec<ColId>| !key.is_empty() && key.iter().all(|c| fixed.contains(c));
    unique_keys.iter().any(is_fixed)
}

pub fn estimate_filter_selectivity(
    predicates: &[MirExpr],
    base_rows: f64,
    unique_keys: &[Vec<ColId>],
) -> f64 {
    if predicates.is_empty() {
        return 1.0;
    }
    let mut sel = 1.0f64;
    for p in predicates {
        match p {
            MirExpr::Literal(crate::types::Value::Bool(false) | crate::types::Value::Null) => {
                return 0.0;
            }
            MirExpr::Literal(crate::types::Value::Bool(true)) => {}
            MirExpr::Binary {
                op: BinaryOp::Eq | BinaryOp::IsNotDistinctFrom,
                ..
            } => {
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
    if fixes_unique_key(predicates, unique_keys) {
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

/// Whether only one value of the column can be equal to the other one. For numbers of different
/// types, that is only sure if both are integers.
pub(super) fn is_same_value(graph: &PlanGraph, column: &MirExpr, other: &MirExpr) -> bool {
    let types = [column, other].map(|e| e.inferred_type(&graph.cols));
    let is_integer =
        |ty: DataType| matches!(ty, DataType::Int32 | DataType::Int64 | DataType::UInt64);
    match types {
        [Some(a), Some(b)] => a == b || (is_integer(a) && is_integer(b)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::binder::AggKind;
    use crate::sql::ir::{ApplyKind, JoinEqKey, MirAggExpr, OrderKey};
    use crate::types::{IndexId, Value};
    use std::cell::RefCell;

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

    fn column_stats_from_sample(
        rows: &[Vec<Value>],
        columns: usize,
        est_rows: f64,
    ) -> Vec<ColumnStats> {
        let mut sample = TableSample::new(columns, 0);
        for row in rows {
            sample.add_row();
            for (column, value) in row.iter().enumerate() {
                sample.add_value(column, value);
            }
        }
        sample
            .summary(&vec![DataType::Int64; columns])
            .column_stats(est_rows)
    }

    #[test]
    fn a_scaled_sample_gives_the_numbers_of_the_estimator() {
        // The formula as it was when the counted values were still there.
        let old = |counts: &[u64], n: f64, rows: f64| {
            let non_null = counts.iter().sum::<u64>() as f64;
            let (d, once) = (
                counts.len() as f64,
                counts.iter().filter(|&&c| c == 1).count() as f64,
            );
            let total = (rows * (non_null / n)).max(non_null);
            if total <= non_null {
                return d;
            }
            ((total / non_null).sqrt() * once + (d - once)).clamp(d, total)
        };
        for counts in [vec![1; 40], vec![7, 1, 1, 3], vec![40], vec![2; 25]] {
            let mut rows = Vec::new();
            for (value, &count) in counts.iter().enumerate() {
                rows.extend((0..count).map(|_| vec![Value::Int64(value as i64)]));
            }
            rows.extend((0..10).map(|_| vec![Value::Null]));
            let n = rows.len() as f64;
            for size in [1.0, n, 100.0, 1234.0, 1e6] {
                let stats = column_stats_from_sample(&rows, 1, size)[0];
                let expected = old(&counts, n, size);
                assert!((stats.ndv.unwrap() - expected).abs() < 1e-6 * expected);
                let most = *counts.iter().max().unwrap() as f64;
                assert_eq!(stats.max_freq, Some(most / n));
            }
        }
    }

    #[test]
    fn distinct_values_of_an_index_grow_like_those_of_the_sample() {
        let mut sample = TableSample::new(2, 0);
        for value in 0..100 {
            sample.add_row();
            sample.add_value(0, &Value::Int64(value));
        }
        let mut summary = sample.summary(&[DataType::Int64; 2]);
        // From the sample alone: sqrt(10,000 / 100) * 100.
        assert_eq!(summary.column_stats(10_000.0)[0].ndv, Some(1000.0));
        summary.use_index(0, 5000.0, 10_000.0);
        assert_eq!(summary.column_stats(10_000.0)[0].ndv, Some(5000.0));
        assert_eq!(summary.column_stats(40_000.0)[0].ndv, Some(10_000.0));
        assert_eq!(summary.column_stats(2000.0)[0].ndv, Some(2000.0));
        // No leaf of the sample had a value, but the index knows some.
        summary.use_index(1, 300.0, 10_000.0);
        let empty = summary.column_stats(10_000.0)[1];
        assert_eq!((empty.ndv, empty.max_freq), (Some(300.0), None));
    }

    #[test]
    fn several_indexes_with_the_same_first_column_count_like_the_last_one() {
        for others in [vec![], vec![4800.0], vec![4800.0, 5200.0]] {
            let mut sample = TableSample::new(1, 0);
            for value in 0..100 {
                sample.add_row();
                sample.add_value(0, &Value::Int64(value));
            }
            let mut summary = sample.summary(&[DataType::Int64]);
            for distinct in others {
                summary.use_index(0, distinct, 10_000.0);
            }
            summary.use_index(0, 5000.0, 10_000.0);
            assert_eq!(summary.column_stats(10_000.0)[0].ndv, Some(5000.0));
            // It still grows like the sample.
            assert_eq!(summary.column_stats(40_000.0)[0].ndv, Some(10_000.0));
        }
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

    /// The name of a column, its value in each row, and how many different ones are expected.
    type Column<'a> = (&'a str, &'a dyn Fn(u64) -> Value, f64);

    /// A sample of a table with `rows` rows and `on_leaf` of them on each leaf, of which the only column
    /// has these values.
    fn sample_of(rows: u64, on_leaf: u64, value: &dyn Fn(u64) -> Value) -> SampleSummary {
        let leaves = rows / on_leaf;
        let sampled = STATS_SAMPLE_LEAVES as u64;
        let mut sample = TableSample::new(1, 0);
        let mut read = |leaf: u64| {
            sample.begin_leaf();
            for row in leaf * on_leaf..(leaf + 1) * on_leaf {
                sample.add_row_at(row);
                sample.add_value(0, &value(row));
            }
            if leaf == (sampled - 1) * leaves / sampled {
                sample.begin_last(rows);
            }
        };
        (0..sampled).for_each(|i| read(i * leaves / sampled));
        read(leaves - 1);
        let data_type = match value(0) {
            Value::VarChar(_) => DataType::VarChar,
            Value::Float64(_) => DataType::Float64,
            _ => DataType::Int64,
        };
        sample.summary(&[data_type])
    }

    fn distinct(summary: &SampleSummary, rows: u64) -> f64 {
        summary.column_stats(rows as f64)[0].ndv.unwrap()
    }

    /// A number below `limit`, always the same for the same row.
    fn random(row: u64, limit: u64) -> u64 {
        (crate::exec::xxh3::splitmix64_f64(9, row) * limit as f64) as u64
    }

    /// ST-17: the columns of the simulation in the spec, with its numbers for the new formula and for the
    /// one without runs.
    #[test]
    fn values_that_lie_together_are_counted() {
        const ROWS: u64 = 1_000_000;
        let number = |n: u64| Value::Int64(n as i64);
        let text = |n: u64| Value::VarChar(format!("{n:03}"));
        let columns: [Column; 15] = [
            ("unique", &number, 1_000_000.0),
            (
                "random of 1,000,000",
                &|row| number(random(row, 1_000_000)),
                50_442.0,
            ),
            (
                "random of 50,000",
                &|row| number(random(row, 50_000)),
                51_368.0,
            ),
            ("random of 20", &|row| number(random(row, 20)), 20.0),
            (
                "very uneven",
                &|row| {
                    let share = random(row, 1_000_000) as f64 / 1e6;
                    number((1.0 - share).powi(-2) as u64)
                },
                6419.0,
            ),
            ("runs of 4", &|row| number(row / 4), 247_649.0),
            ("runs of 20", &|row| number(row / 20), 47_022.0),
            ("runs of 2,000", &|row| number(row / 2000), 500.0),
            ("runs of 50,000", &|row| number(row / 50_000), 20.0),
            (
                "4 each, mixed in 40 rows",
                &|row| number(row / 40 * 10 + random(row, 10)),
                245_312.0,
            ),
            ("every 5,000 rows again", &|row| number(row % 5000), 2101.0),
            (
                "runs of 3, random of 50,000",
                &|row| number(random(row / 3, 50_000)),
                328_639.0,
            ),
            // Parts of a run at both ends of a leaf count as values of their own, so that there would be
            // 7,800 of them without the limit.
            ("runs of 200 as text", &|row| text(row / 200), 5000.0),
            // These fill whole leaves, and nothing limits them.
            (
                "20 months as text",
                &|row| text(row / 50_000 * 7 % 20),
                11.0,
            ),
            ("500 days as text", &|row| text(row / 2000 * 77 % 500), 11.0),
        ];
        for (name, value, expected) in columns {
            let found = distinct(&sample_of(ROWS, 320, value), ROWS);
            assert!(
                (found / expected - 1.0).abs() < 0.1,
                "{name}: {found:.0} instead of {expected}"
            );
        }
    }

    #[test]
    fn values_in_the_order_of_the_rows_grow_with_the_table() {
        const ROWS: u64 = 200_000;
        let grown = |value: &dyn Fn(u64) -> Value| {
            let summary = sample_of(ROWS, 320, value);
            [ROWS, ROWS * 2].map(|rows| distinct(&summary, rows))
        };
        let columns: [Column; 3] = [
            ("unique", &|row| Value::Int64(row as i64 * 5), 200_000.0),
            ("time", &|row| Value::Float64(row as f64 + 0.5), 200_000.0),
            ("days", &|row| Value::Int64((row / 2000) as i64), 100.0),
        ];
        for (name, value, expected) in columns {
            for (found, times) in grown(value).into_iter().zip([1.0, 2.0]) {
                let expected = expected * times;
                assert!(
                    (found / expected - 1.0).abs() < 0.03,
                    "{name}: {found} instead of {expected}"
                );
            }
        }
    }

    /// With a single row on each leaf, no row has a neighbour that says how long the runs are.
    #[test]
    fn very_wide_rows_have_no_runs() {
        let found = distinct(
            &sample_of(10_000, 1, &|row| Value::Int64(row as i64)),
            10_000,
        );
        assert!(found > 9000.0, "{found}");
        let found = distinct(&sample_of(10_000, 1, &|_| Value::Int64(3)), 10_000);
        assert_eq!(found, 1.0);
    }

    /// The size of its table is a guess until a sample is taken.
    struct Guessing {
        table: TableStats,
        questions: RefCell<Vec<&'static str>>,
    }

    impl TableStatsProvider for Guessing {
        fn table_stats(&self, _id: TableId) -> Option<TableStats> {
            let mut questions = self.questions.borrow_mut();
            let est_rows = match questions.contains(&"sample") {
                true => 5000.0,
                false => 2000.0,
            };
            questions.push("size");
            Some(TableStats {
                est_rows,
                ..self.table.clone()
            })
        }

        fn learn_size(&self, _id: TableId) -> bool {
            let mut questions = self.questions.borrow_mut();
            let is_new = !questions.contains(&"sample");
            questions.push("sample");
            is_new
        }
    }

    /// ST-19: the statement that takes the sample has the right size too, and no sample is taken only
    /// for the size.
    #[test]
    fn a_plan_that_needs_a_sample_learns_the_size_from_it() {
        for (filter, groups, tries_filters, questions, rows) in [
            (None, false, false, vec!["size"], 2000.0),
            (Some((1, 7)), false, false, vec!["size"], 200.0),
            (None, false, true, vec!["size"], 2000.0),
            // One row, whatever the size is.
            (Some((0, 7)), false, true, vec!["size"], 1.0),
            (
                Some((1, 7)),
                false,
                true,
                vec!["size", "sample", "size"],
                500.0,
            ),
            (None, true, false, vec!["sample", "size"], 5000.0),
        ] {
            let mut g = PlanGraph::new();
            let id = g.mint_col("id", DataType::Int64, false);
            let n = g.mint_col("n", DataType::Int64, false);
            let equal = |(column, value)| cmp_col_lit([id, n][column], BinaryOp::Eq, value);
            let scan = g.add_node(RelNode::Scan {
                table_id: TableId(1),
                table_name: "t".into(),
                schema_version: 1,
                cols: vec![(TableColRef::User(0), id), (TableColRef::User(1), n)],
                row_id_range: None,
                pushed_filters: filter.map(equal).into_iter().collect(),
                index_hint: None,
            });
            g.root = scan;
            if groups {
                g.root = g.add_node(RelNode::Distinct { input: scan });
            }
            let provider = Guessing {
                table: TableStats {
                    est_rows: 0.0,
                    est_leaves: 10.0,
                    cached_share: 1.0,
                    avg_row_bytes: 16,
                    indexes: vec![IndexDef {
                        index_id: IndexId(1),
                        table_id: TableId(1),
                        name: "t_pkey".into(),
                        column_indices: vec![0],
                        unique: true,
                        is_primary: true,
                    }],
                    col_types: vec![DataType::Int64; 2],
                    col_nullable: vec![false; 2],
                },
                questions: RefCell::default(),
            };
            let meta = compute_meta_with(&g, &provider, tries_filters).unwrap();
            let case = format!("{filter:?}, {groups}, {tries_filters}");
            assert_eq!(provider.questions.take(), questions, "{case}");
            assert_eq!(meta.stats[scan.0 as usize].est_rows, rows, "{case}");
        }
    }

    /// The keys of a join, each with the columns `2n` and `2n + 1`.
    fn key_stats(pairs: &[(ColumnEstimate, ColumnEstimate)]) -> KeyStats {
        let mut stats = KeyStats::default();
        for (i, &(left, right)) in pairs.iter().enumerate() {
            let [l, r] = [ColId(2 * i as u32), ColId(2 * i as u32 + 1)];
            let known = BTreeMap::from([(l, left), (r, right)]);
            stats.add(&MirExpr::Col(l), &MirExpr::Col(r), &known);
        }
        stats
    }

    /// ST-11.
    #[test]
    fn filters_and_all_key_columns_count_in_join_estimates() {
        let col = |table, column, ndv, rows| ColumnEstimate {
            ndv,
            max_freq: 0.0,
            origin: Some((TableId(table), column)),
            table_rows: Some(rows),
            recursive: false,
        };
        // 20,000 customers with 100,000 orders.
        let customer = (
            col(1, 0, 20_000.0, 20_000.0),
            col(2, 1, 19_000.0, 100_000.0),
        );
        let join = |customers, orders| {
            let keys = key_stats(&[customer]);
            estimate_join_rows(customers, orders, 1, &[], true, false, &keys)
        };
        assert_eq!(join(20_000.0, 100_000.0), 100_000.0);
        assert_eq!(join(1.0, 100_000.0), 5.0);
        assert_eq!(join(1.0, 10.0), 1.0);
        // The key is unique, so there is at most one match, even if the sample saw fewer values.
        let few = key_stats(&[(col(1, 0, 10.0, 20_000.0), col(2, 1, 10.0, 100_000.0))]);
        assert_eq!(
            estimate_join_rows(20_000.0, 500.0, 1, &[], true, false, &few),
            500.0
        );

        // `l.space = t.space AND l.id = t.list`, with 10 spaces of 100 lists each.
        let space = (col(3, 0, 10.0, 1000.0), col(4, 0, 10.0, 50_000.0));
        let list = (col(3, 1, 100.0, 1000.0), col(4, 1, 100.0, 50_000.0));
        let rows = |keys: &KeyStats, count| {
            estimate_join_rows(1000.0, 50_000.0, count, &[], false, false, keys)
        };
        assert_eq!(rows(&key_stats(&[space, list]), 2), 50_000.0);
        // A side does not have more distinct keys than its table has rows.
        let id = (col(3, 1, 1000.0, 1000.0), col(4, 1, 10_000.0, 50_000.0));
        assert_eq!(rows(&key_stats(&[space, id]), 2), 1000.0);
        // With the key `(space, id)`, each task has its list, although 10 spaces and 10,000 lists
        // look like 100,000 combinations.
        let keys = key_stats(&[space, id]);
        let id_only = key_stats(&[id]);
        for (keys, count) in [(&keys, 2), (&id_only, 1)] {
            let tasks = estimate_join_rows(1000.0, 50_000.0, count, &[], true, false, keys);
            assert_eq!(tasks, 5000.0, "only 1000 of the 10,000 lists exist");
        }
        let id = (col(3, 1, 1000.0, 1000.0), col(4, 1, 1000.0, 50_000.0));
        let keys = key_stats(&[space, id]);
        let tasks = estimate_join_rows(1000.0, 50_000.0, 2, &[], true, false, &keys);
        assert_eq!(tasks, 50_000.0);
        // The columns of two tables on the other side do not multiply either.
        let of_two = key_stats(&[
            (col(5, 0, 1000.0, 1000.0), col(3, 0, 1000.0, 1000.0)),
            (col(6, 0, 1000.0, 100_000.0), col(3, 1, 1000.0, 1000.0)),
        ]);
        let joined = estimate_join_rows(100_000.0, 1000.0, 2, &[], false, true, &of_two);
        assert_eq!(joined, 100_000.0);
        // Nothing is known about a calculation, so it halves the rows.
        let mut keys = key_stats(&[space, list]);
        keys.add(
            &MirExpr::Literal(Value::Int64(1)),
            &MirExpr::Col(ColId(9)),
            &BTreeMap::new(),
        );
        assert_eq!(rows(&keys, 3), 25_000.0);
        // `a = c AND b = c` with `a = b` is one condition, and not two.
        let known = BTreeMap::from([
            (ColId(0), space.0),
            (ColId(1), space.1),
            (ColId(2), space.0),
        ]);
        let mut keys = KeyStats::default();
        for left in [0, 2] {
            let [left, right] = [left, 1].map(|c| MirExpr::Col(ColId(c)));
            keys.add(&left, &right, &known);
        }
        assert_eq!(rows(&keys, 2), 5_000_000.0);
    }

    #[test]
    fn heavy_hitters_raise_many_to_many_join_estimates() {
        let col = |ndv, max_freq, origin| ColumnEstimate {
            ndv,
            max_freq,
            origin,
            table_rows: None,
            recursive: false,
        };
        let pair = |left, right| key_stats(&[(left, right)]);
        let t = Some((TableId(7), 0));
        // Uniform keys: |L|·|R| / max NDV.
        let uniform = estimate_join_rows(
            1000.0,
            1000.0,
            1,
            &[],
            false,
            false,
            &pair(col(100.0, 0.01, t), col(100.0, 0.01, t)),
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
            &pair(col(100.0, 0.5, t), col(100.0, 0.5, t)),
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
            &pair(col(100.0, 0.5, t), col(100.0, 0.01, Some((TableId(8), 1)))),
        );
        assert_eq!(other, 10_000.0);
    }

    #[test]
    fn estimate_join_rows_covers_all_join_regimes_and_non_unique_f13() {
        // Empty side -> 0.0
        assert_eq!(
            estimate_join_rows(0.0, 500.0, 1, &[], false, true, &KeyStats::default()),
            0.0
        );
        assert_eq!(
            estimate_join_rows(500.0, 0.0, 1, &[], true, false, &KeyStats::default()),
            0.0
        );

        // Cross join (eq_key_count == 0) -> |L| * |R|
        assert_eq!(
            estimate_join_rows(20.0, 30.0, 0, &[], false, false, &KeyStats::default()),
            600.0
        );

        // Unique-unique -> min(|L|, |R|)
        assert_eq!(
            estimate_join_rows(100.0, 500.0, 1, &[], true, true, &KeyStats::default()),
            100.0
        );
        assert_eq!(
            estimate_join_rows(500.0, 100.0, 1, &[], true, true, &KeyStats::default()),
            100.0
        );

        // FK-PK (right unique) -> |L|
        assert_eq!(
            estimate_join_rows(100.0, 500.0, 1, &[], false, true, &KeyStats::default()),
            100.0
        );
        // PK-FK (left unique) -> |R|
        assert_eq!(
            estimate_join_rows(500.0, 100.0, 1, &[], true, false, &KeyStats::default()),
            100.0
        );

        // Non-unique many-to-many (F-13):
        // 1) filtered(100) ⋈ lookup(500): strictly > FK-PK (100.0) and strictly < cross (50_000.0)
        let fk_pk = estimate_join_rows(100.0, 500.0, 1, &[], false, true, &KeyStats::default());
        let m2m = estimate_join_rows(100.0, 500.0, 1, &[], false, false, &KeyStats::default());
        let expected_m2m = 100.0 * 500.0 / 500.0_f64.powf(0.75);
        assert!((m2m - expected_m2m).abs() < 1e-6);
        assert!(
            m2m > fk_pk && m2m < 100.0 * 500.0,
            "non-unique join ({m2m}) must exceed FK-PK ({fk_pk}) without quadratic blow-up"
        );

        // 2) Equal sizes (500, 500): strictly > FK-PK (500.0)
        let eq_fk_pk = estimate_join_rows(500.0, 500.0, 1, &[], false, true, &KeyStats::default());
        let eq_m2m = estimate_join_rows(500.0, 500.0, 1, &[], false, false, &KeyStats::default());
        assert!(eq_m2m > eq_fk_pk, "m2m={eq_m2m}, fk_pk={eq_fk_pk}");

        // 3) big(3000) ⋈ mid(300): strictly > min(3000, 300) = 300
        let big_mid = estimate_join_rows(3000.0, 300.0, 1, &[], false, false, &KeyStats::default());
        assert!(big_mid > 300.0 && big_mid < 3000.0 * 300.0, "got {big_mid}");

        // 4) Extra equi-keys decrease non-unique estimate monotonically via 0.5^extra, floored at 1.0
        let m2m_k1 = estimate_join_rows(100.0, 500.0, 1, &[], false, false, &KeyStats::default());
        let m2m_k2 = estimate_join_rows(100.0, 500.0, 2, &[], false, false, &KeyStats::default());
        let m2m_k3 = estimate_join_rows(100.0, 500.0, 3, &[], false, false, &KeyStats::default());
        assert!((m2m_k2 - m2m_k1 * 0.5).abs() < 1e-6);
        assert!((m2m_k3 - m2m_k1 * 0.25).abs() < 1e-6);
        let m2m_many = estimate_join_rows(10.0, 10.0, 20, &[], false, false, &KeyStats::default());
        assert_eq!(m2m_many, 1.0);

        // Residual selectivity applies on top of join base cardinality.
        let with_res = estimate_join_rows(
            100.0,
            500.0,
            1,
            &[cmp_col_lit(ColId(0), BinaryOp::Gt, 5)],
            false,
            true,
            &KeyStats::default(),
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
            method: None,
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
            method: None,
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
            method: None,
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
            method: None,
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
}
