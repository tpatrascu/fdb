//! What the optimizer and the planner learn about the tables of a database.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use crate::db::{Database, KeptSample};
use crate::dbsp::view_plan::view_table_stats;
use crate::error::Result;
use crate::exec::pipeline::table_func::known_rows;
use crate::exec::storage::{KeyRange, index_key_ranges};
use crate::sql::binder::TableFuncKind;
use crate::sql::expr::BoundExpr;
use crate::sql::index_keys::IndexKeys;
use crate::sql::ir::{ColId, MirExpr, TableColRef};
use crate::sql::kept_plans::Values;
use crate::sql::opt::rewrite::can_compare;
use crate::sql::opt::sample::ScanFilters;
use crate::sql::opt::stats::{
    ColumnStats, ForcedJoin, IndexProbe, PlanRule, TableStats, TableStatsProvider,
    estimate_type_bytes, unknown_table_func_rows,
};
use crate::sql::opt::view_keys::ViewKeys;
use crate::sql::planner::PlanCatalog;
use crate::sql::prepared::{Probe, TableRead, ViewRead};
use crate::sql::temp_store::SessionCatalog;
use crate::sql::types::ColumnMeta;
use crate::sql::views::view_columns;
use crate::types::{DataType, IndexDef, IndexId, RowId, TableId, TableSchema, Value};

/// Share of the key range assumed for a range over statement parameters, whose values are not
/// known when the statement is planned: bounded on one side, and on both.
const OPEN_RANGE_SHARE: f64 = 1.0 / 3.0;
const CLOSED_RANGE_SHARE: f64 = 0.005;
/// Values that are assumed for an array in a parameter.
const ARRAY_VALUES: usize = 10;

impl Database {
    /// The rows of a view, known without reading them: its runs store how many they add or remove.
    pub(crate) fn rows_of_view(&self, name: &str, registration_id: u64) -> Option<f64> {
        let view = self.get_view(name)?;
        if view.registration_id() != registration_id {
            return None;
        }
        let output = view.snapshot_uncounted().ok()?;
        let rows: i128 = output.runs().iter().map(|run| run.net_weight()).sum();
        Some(rows.max(0) as f64)
    }
}

impl TableStatsProvider for Database {
    fn table_stats(&self, id: TableId) -> Option<TableStats> {
        SessionCatalog::permanent(self).table_stats(id)
    }
    fn learn_size(&self, id: TableId) -> bool {
        SessionCatalog::permanent(self).learn_size(id)
    }
    fn column_stats(&self, id: TableId, rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        SessionCatalog::permanent(self).column_stats(id, rows)
    }
    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        SessionCatalog::permanent(self).index_matches(index, probe)
    }
    fn view_rows(&self, name: &str, registration_id: u64) -> Option<f64> {
        SessionCatalog::permanent(self).view_rows(name, registration_id)
    }
    fn view_keys(&self, name: &str, registration_id: u64) -> Option<Arc<ViewKeys>> {
        SessionCatalog::permanent(self).view_keys(name, registration_id)
    }
    fn kept_column_stats(&self, id: TableId) -> Option<Arc<Vec<ColumnStats>>> {
        SessionCatalog::permanent(self).kept_column_stats(id)
    }
    fn table_func_rows(&self, kind: TableFuncKind, args: &[MirExpr]) -> Option<f64> {
        SessionCatalog::permanent(self).table_func_rows(kind, args)
    }
}

/// What the planner was told about each table while it makes one plan. It asks for the same numbers
/// again and again, and others can write meanwhile. So each question is only answered once.
#[derive(Default)]
pub(crate) struct PlanAnswers<'a> {
    /// The parameters that the plan is made for. Only estimates see them, so the plan is right for
    /// all others too.
    params: KnownValues<'a>,
    /// The keys with parameters whose matches were estimated without their values.
    probes: RefCell<Vec<Probe>>,
    /// The keys with parameters whose matches were looked up with their values.
    known_probes: RefCell<Vec<Probe>>,
    /// Something else than a number of matches depends on the values of the parameters.
    uses_values: Cell<bool>,
    /// The plan relies on parameters that can be compared with values of these types.
    param_types: RefCell<Vec<(usize, DataType)>>,
    tables: RefCell<BTreeMap<TableId, TableAnswers>>,
    /// Matches by index and key. The key is compared as its text.
    matches: RefCell<HashMap<(IndexId, String), Option<f64>>>,
    /// Shares of filters by table. The filters and their columns are compared as text.
    shares: RefCell<HashMap<(TableId, u64), Option<f64>>>,
    /// Rows by the registration of a view.
    views: RefCell<HashMap<u64, Option<f64>>>,
    /// A statement has few table functions, so these are only compared.
    table_funcs: RefCell<Vec<TableFuncAnswer>>,
}

struct TableFuncAnswer {
    kind: TableFuncKind,
    args: Vec<MirExpr>,
    rows: Option<f64>,
}

/// The values of the parameters that the estimates may use.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) enum KnownValues<'a> {
    #[default]
    None,
    /// None, and not even that their types fit the columns that they are compared with.
    NoTypes,
    /// Only the parameters at these positions, which are in [probes](Probe). The plan is used again for
    /// all values that match about as many rows, so it must not depend on the others.
    OfProbes(&'a [Value], &'a BTreeSet<usize>),
    All(&'a [Value]),
}

impl<'a> KnownValues<'a> {
    fn for_indexes(self) -> Option<&'a [Value]> {
        match self {
            Self::None | Self::NoTypes => None,
            Self::OfProbes(params, _) | Self::All(params) => Some(params),
        }
    }

    fn get(self, index: usize) -> Option<Value> {
        match self {
            Self::None | Self::NoTypes => None,
            Self::OfProbes(_, known) if !known.contains(&index) => None,
            Self::OfProbes(params, _) | Self::All(params) => params.get(index).cloned(),
        }
    }
}

#[derive(Default)]
struct TableAnswers {
    /// The indexes, and the [number](crate::db::TableStatistics) of this list.
    indexes: Option<(Vec<IndexDef>, u64)>,
    /// The number of the statistics, if somebody asked for the size. Read before that.
    edition: Option<u64>,
    /// `None` inside if there is no answer, which is remembered too.
    stats: Option<Option<TableStats>>,
    columns: Option<Option<Arc<Vec<ColumnStats>>>>,
    sample: Option<Option<Arc<KeptSample>>>,
    /// The columns as a sample knows them that was there already, for a table behind a view.
    kept_columns: Option<Option<Arc<Vec<ColumnStats>>>>,
}

impl<'a> PlanAnswers<'a> {
    pub(crate) fn new(params: KnownValues<'a>) -> Self {
        Self {
            params,
            ..Self::default()
        }
    }

    pub(crate) fn probes(&self) -> Vec<Probe> {
        self.probes.take()
    }

    pub(crate) fn param_types(&self) -> Vec<(usize, DataType)> {
        self.param_types.take()
    }

    /// The parameters that the plan is good for.
    pub(crate) fn values(&self) -> Values {
        let probes = self.known_probes.take();
        match self.params {
            KnownValues::All(params) if self.uses_values.get() => Values::Only(params.to_vec()),
            _ if probes.is_empty() => Values::All,
            _ => Values::AboutAsMany(probes),
        }
    }

    /// The binder asks for the indexes too, so this also covers tables that the optimizer removes.
    pub(crate) fn indexes(
        &self,
        table_id: TableId,
        ask: impl FnOnce() -> Result<(Vec<IndexDef>, u64)>,
    ) -> Result<Vec<IndexDef>> {
        let known = (self.tables.borrow().get(&table_id))
            .and_then(|table| Some(table.indexes.as_ref()?.0.clone()));
        if let Some(indexes) = known {
            return Ok(indexes);
        }
        let answer = ask()?;
        let indexes = answer.0.clone();
        let mut tables = self.tables.borrow_mut();
        tables.entry(table_id).or_default().indexes = Some(answer);
        Ok(indexes)
    }

    /// The tables whose indexes the plan may depend on, with the editions of those whose sizes were
    /// asked for.
    pub(crate) fn reads(&self) -> Vec<TableRead> {
        let tables = self.tables.borrow();
        let reads = tables.iter().filter_map(|(&id, table)| {
            let (indexes, epoch) = table.indexes.as_ref()?;
            let ids = indexes.iter().map(|index| index.index_id).collect();
            Some(TableRead::new(id, *epoch, table.edition, ids))
        });
        reads.collect()
    }

    /// The rows of those views that the planner asked about.
    pub(crate) fn view_reads(&self, views: &[(String, u64)]) -> Vec<ViewRead> {
        let rows = self.views.borrow();
        let reads = views.iter().filter_map(|(name, registration_id)| {
            let rows = (*rows.get(registration_id)?)?;
            Some(ViewRead::new(name.clone(), *registration_id, rows))
        });
        reads.collect()
    }

    /// One of the answers about a table, which `field` finds.
    fn of_table<T: Clone>(
        &self,
        table_id: TableId,
        field: impl Fn(&mut TableAnswers) -> &mut Option<Option<T>>,
        ask: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let known = field(self.tables.borrow_mut().entry(table_id).or_default()).clone();
        known.unwrap_or_else(|| {
            let answer = ask();
            *field(self.tables.borrow_mut().entry(table_id).or_default()) = Some(answer.clone());
            answer
        })
    }

    fn matches(
        &self,
        index: &IndexDef,
        probe: &IndexProbe<'_>,
        ask: impl FnOnce() -> Option<f64>,
    ) -> Option<f64> {
        let key = (index.index_id, format!("{probe:?}"));
        if let Some(known) = self.matches.borrow().get(&key) {
            return *known;
        }
        let answer = ask();
        self.matches.borrow_mut().insert(key, answer);
        answer
    }
}

impl SessionCatalog<'_> {
    /// The [number](crate::db::TableStatistics) of the statistics of a table. It goes up when another plan may
    /// have become better.
    pub(crate) fn edition(&self, table_id: TableId) -> Option<u64> {
        let (statistics, pages) = self.statistics(table_id).ok()?;
        Some(statistics.edition(&pages, Instant::now()))
    }

    /// The next free `RowId` of a table. It says how many rows came after its sample was taken.
    pub(crate) fn next_row_id(&self, table_id: TableId) -> Option<u64> {
        let (_, pages) = self.statistics(table_id).ok()?;
        pages.next_row_id().ok()
    }

    /// The sample that is kept with the table, or a new one.
    fn sample(&self, table_id: TableId) -> Option<Arc<KeptSample>> {
        let ask = || {
            asked(|| format!("sample {}", table_id.0));
            // May replace the sample.
            self.edition(table_id)?;
            let (statistics, pages) = self.statistics(table_id).ok()?;
            statistics.sample(&pages)
        };
        match self.answers {
            Some(answers) => answers.of_table(table_id, |table| &mut table.sample, ask),
            None => ask(),
        }
    }

    fn read_filter_share(&self, table_id: TableId, scan: &ScanFilters<'_>) -> Option<f64> {
        let table = self.table_stats(table_id)?;
        let sample = self.sample(table_id)?;
        if sample.rows() == 0 {
            return None;
        }
        let next_row_id = self.next_row_id(table_id)?;
        let with_params = scan.filters.iter().any(MirExpr::has_params);
        let answers = self.answers.filter(|_| with_params);
        let known = answers.map_or(KnownValues::None, |answers| answers.params);
        if let KnownValues::None | KnownValues::NoTypes = known {
            if let Some(answers) = answers {
                self.remember_filters(answers, table_id, scan, &table, &sample, next_row_id);
            }
            return Some(sample.filter_share(scan, &table, next_row_id, self));
        }
        if let Some(answers) = answers {
            answers.uses_values.set(true);
        }
        let filters = (scan.filters.iter()).map(|f| f.with_params(&|index| known.get(index)));
        let scan = ScanFilters {
            filters: &filters.collect::<Vec<_>>(),
            ..*scan
        };
        Some(sample.filter_share(&scan, &table, next_row_id, self))
    }

    /// Filters with parameters can pass far more or fewer rows than usual. Those on the first column of an
    /// index are left out, because the index has a better answer.
    fn remember_filters(
        &self,
        answers: &PlanAnswers<'_>,
        table_id: TableId,
        scan: &ScanFilters<'_>,
        table: &TableStats,
        sample: &Arc<KeptSample>,
        next_row_id: u64,
    ) {
        let in_index = |col: &ColId| {
            (scan.cols.iter()).any(|(column, id)| match column {
                TableColRef::User(column) => {
                    id == col
                        && (table.indexes.iter())
                            .any(|index| index.column_indices.first() == Some(column))
                }
                TableColRef::RowId => id == col,
            })
        };
        let is_for_sample = |filter: &&MirExpr| {
            let mut used = BTreeSet::new();
            filter.collect_cols(&mut used);
            let alone = ScanFilters {
                filters: std::slice::from_ref(*filter),
                ..*scan
            };
            filter.has_params()
                && !used.is_empty()
                && !used.iter().any(in_index)
                && sample.compile_filters(&alone).is_some()
        };
        let filters: Vec<MirExpr> = (scan.filters.iter())
            .filter(is_for_sample)
            .cloned()
            .collect();
        if filters.is_empty() {
            return;
        }
        let scan = ScanFilters {
            filters: &filters,
            ..*scan
        };
        let share = sample.filter_share(&scan, table, next_row_id, self);
        let rows = (table_id, table.est_rows);
        let probe = Probe::of_filters(sample, &scan, rows, share * table.est_rows);
        answers.probes.borrow_mut().extend(probe);
    }

    fn read_table_stats(&self, table_id: TableId) -> Option<TableStats> {
        asked(|| format!("size {}", table_id.0));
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
            self.temp?.bp.capacity_pages()
        } else {
            // Not all statistics of the database: these also look at its files.
            self.buffer_pool_pages()
        } as f64;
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
            est_leaves,
            cached_share: (pool_pages / est_leaves).min(1.0),
            avg_row_bytes,
            indexes,
            col_types,
            col_nullable,
        })
    }

    /// Constant keys are looked up in the index tree, so the estimate follows the current data.
    /// Keys over parameters use the sampled number of distinct values instead.
    fn read_index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        asked(|| format!("matches {} {probe:?}", index.index_id.0));
        let keys = probe.keys;
        if index.unique && keys.columns.len() == index.column_indices.len() && keys.is_one_value() {
            return Some(1.0);
        }
        if !probe.is_lookup && !keys.values().any(BoundExpr::has_params) {
            return self.matches_of_keys(index.index_id, keys, &[]);
        }
        let can_be_known = !probe.is_lookup && keys.values().all(BoundExpr::needs_only_params);
        // `EXPLAIN` can come without values.
        if can_be_known
            && let Some(answers) = self.answers
            && let Some(params) = answers.params.for_indexes()
        {
            if let Some(matches) = self.matches_of_keys(index.index_id, keys, params) {
                let probe = Probe::new(index.index_id, probe, matches);
                answers.known_probes.borrow_mut().push(probe);
                return Some(matches);
            }
            answers.uses_values.set(true);
        }
        let eq_types = &keys.types[..keys.columns.len()];
        let (entries, distinct) = self.estimate_index_ndv(index, eq_types).ok()?;
        let share = match (&keys.lower, &keys.upper) {
            _ if keys.like.is_some() => CLOSED_RANGE_SHARE,
            (None, None) => 1.0,
            (Some(_), Some(_)) => CLOSED_RANGE_SHARE,
            _ => OPEN_RANGE_SHARE,
        };
        let count = keys.count().unwrap_or(ARRAY_VALUES) as f64;
        let matches = (entries / distinct * count).min(entries) * share;
        if can_be_known && let Some(answers) = self.answers {
            let probe = Probe::new(index.index_id, probe, matches);
            answers.probes.borrow_mut().push(probe);
        }
        Some(matches)
    }

    /// The rows of a table function with these arguments, which have no columns.
    fn read_table_func_rows(&self, kind: TableFuncKind, args: &[MirExpr]) -> Option<f64> {
        let args = args
            .iter()
            .map(|arg| arg.to_bound_expr(&BTreeMap::new(), &[]));
        let args: Vec<BoundExpr> = args.collect::<Result<_>>().ok()?;
        if !args.iter().all(BoundExpr::needs_only_params) {
            return None;
        }
        let answers = match self.answers {
            Some(answers) if args.iter().any(BoundExpr::has_params) => answers,
            _ => return known_rows(kind, &args, &[]),
        };
        let usual = unknown_table_func_rows(kind);
        let Some(params) = answers.params.for_indexes() else {
            let probe = Probe::of_table_func(kind, args, usual);
            answers.probes.borrow_mut().push(probe);
            return Some(usual);
        };
        let Some(rows) = known_rows(kind, &args, params) else {
            answers.uses_values.set(true);
            return Some(usual);
        };
        let probe = Probe::of_table_func(kind, args, rows);
        answers.known_probes.borrow_mut().push(probe);
        Some(rows)
    }

    /// The entries of an index with keys whose values are known. All of them if there are too many
    /// ranges, because a scan then reads the table.
    pub(crate) fn matches_of_keys(
        &self,
        index: IndexId,
        keys: &IndexKeys<BoundExpr>,
        params: &[Value],
    ) -> Option<f64> {
        let Some(ranges) = index_key_ranges(keys, params).ok()? else {
            return self.estimate_index_range(index, &[], None).ok();
        };
        let entries =
            |(lower, upper): &KeyRange| self.estimate_index_range(index, lower, upper.as_deref());
        ranges.iter().map(entries).sum::<Result<f64>>().ok()
    }
}

impl TableStatsProvider for SessionCatalog<'_> {
    fn multiway_join_mode(&self) -> crate::sql::settings::MultiwayJoinMode {
        self.multiway_join
    }

    fn forced_join(&self) -> ForcedJoin {
        self.db.forced_join()
    }

    fn params(&self) -> Option<&[Value]> {
        let answers = self.answers?;
        let KnownValues::All(params) = answers.params else {
            return None;
        };
        answers.uses_values.set(true);
        Some(params)
    }

    /// The values are compared with the types again [before each execution](PlannedStatement::fits). One
    /// that is missing counts as unknown here, because `EXPLAIN` can come without values.
    fn can_compare_param(&self, index: usize, data_type: DataType) -> bool {
        (self.answers).is_some_and(|answers| match answers.params {
            KnownValues::None => true,
            KnownValues::NoTypes => false,
            KnownValues::OfProbes(params, _) | KnownValues::All(params) => {
                (params.get(index)).is_none_or(|value| can_compare(value, data_type))
            }
        })
    }

    fn compares_param(&self, index: usize, data_type: DataType) {
        if let Some(answers) = self.answers {
            let mut types = answers.param_types.borrow_mut();
            if !types.contains(&(index, data_type)) {
                types.push((index, data_type));
            }
        }
    }

    fn is_off(&self, rule: PlanRule) -> bool {
        self.db.is_off(rule)
    }

    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let ask = || self.read_table_stats(table_id);
        match self.answers {
            Some(answers) => answers.of_table(
                table_id,
                |table| &mut table.stats,
                || {
                    let edition = self.edition(table_id);
                    (answers.tables.borrow_mut().entry(table_id).or_default()).edition = edition;
                    ask()
                },
            ),
            None => ask(),
        }
    }

    fn learn_size(&self, table_id: TableId) -> bool {
        let has_sample = |answers: &PlanAnswers<'_>| {
            let tables = answers.tables.borrow();
            tables.get(&table_id).is_some_and(|t| t.sample.is_some())
        };
        if self.answers.is_some_and(has_sample) {
            return false;
        }
        let Ok((_, pages)) = self.statistics(table_id) else {
            return false;
        };
        if pages.knows_size() || self.sample(table_id).is_none() || !pages.knows_size() {
            return false;
        }
        // The guess, if something has asked for it already.
        if let Some(answers) = self.answers {
            (answers.tables.borrow_mut().entry(table_id).or_default()).stats = None;
        }
        true
    }

    fn column_stats(&self, table_id: TableId, rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        let ask = || Some(Arc::new(self.sample(table_id)?.column_stats(rows)));
        match self.answers {
            Some(answers) => answers.of_table(table_id, |table| &mut table.columns, ask),
            None => ask(),
        }
    }

    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        let ask = || self.read_index_matches(index, probe);
        match self.answers {
            Some(answers) => answers.matches(index, probe, ask),
            None => ask(),
        }
    }

    fn filter_share(&self, table_id: TableId, scan: &ScanFilters<'_>) -> Option<f64> {
        let ask = || self.read_filter_share(table_id, scan);
        let Some(answers) = self.answers else {
            return ask();
        };
        let key = (table_id, scan.key());
        let known = answers.shares.borrow().get(&key).copied();
        known.unwrap_or_else(|| {
            let share = ask();
            answers.shares.borrow_mut().insert(key, share);
            share
        })
    }

    fn view_rows(&self, name: &str, registration_id: u64) -> Option<f64> {
        let ask = || self.rows_of_view(name, registration_id);
        match self.answers {
            Some(answers) => {
                let known = answers.views.borrow().get(&registration_id).copied();
                known.unwrap_or_else(|| {
                    let rows = ask();
                    answers.views.borrow_mut().insert(registration_id, rows);
                    rows
                })
            }
            None => ask(),
        }
    }

    // These never change while the view lives.
    fn view_keys(&self, name: &str, registration_id: u64) -> Option<Arc<ViewKeys>> {
        let view = self.db.get_view(name)?;
        (view.registration_id() == registration_id).then(|| Arc::clone(view.keys()))
    }

    fn kept_column_stats(&self, table_id: TableId) -> Option<Arc<Vec<ColumnStats>>> {
        let ask = || {
            let (statistics, pages) = self.statistics(table_id).ok()?;
            let sample = statistics.usable_sample(&pages)?;
            Some(Arc::new(sample.column_stats(pages.rows().ok()? as f64)))
        };
        match self.answers {
            Some(answers) => answers.of_table(table_id, |table| &mut table.kept_columns, ask),
            None => ask(),
        }
    }

    fn table_func_rows(&self, kind: TableFuncKind, args: &[MirExpr]) -> Option<f64> {
        if args.iter().any(MirExpr::has_cols) {
            return None;
        }
        let ask = || self.read_table_func_rows(kind, args);
        let Some(answers) = self.answers else {
            return ask();
        };
        let known = (answers.table_funcs.borrow().iter())
            .find(|known| known.kind == kind && known.args == args)
            .map(|known| known.rows);
        known.unwrap_or_else(|| {
            let rows = ask();
            let args = args.to_vec();
            let answer = TableFuncAnswer { kind, args, rows };
            answers.table_funcs.borrow_mut().push(answer);
            rows
        })
    }
}

impl PlanCatalog for SessionCatalog<'_> {
    fn table_schema(&self, id: TableId) -> Result<TableSchema> {
        self.table_schema(id)
    }

    fn list_indexes(&self, id: TableId) -> Result<Vec<IndexDef>> {
        self.list_indexes(id)
    }

    fn view_columns(&self, name: &str, registration_id: u64) -> Option<Vec<ColumnMeta>> {
        self.get_view(name)
            .filter(|v| v.registration_id() == registration_id)
            .map(|v| view_columns(&v))
    }
}

/// Statistics for plans that a later process has to rebuild exactly: durable view circuits and
/// `EXPLAIN DBSP`. Only the columns come from the catalog, see [`view_table_stats`].
pub struct CatalogStats<'a>(pub &'a Database);

impl TableStatsProvider for CatalogStats<'_> {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.0.table_schema(table_id).ok()?;
        Some(view_table_stats(&schema))
    }
}

#[cfg(test)]
thread_local! {
    /// Questions that needed an answer from the database, for tests.
    static ASKED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Note a question for tests.
#[inline]
fn asked(_question: impl FnOnce() -> String) {
    #[cfg(test)]
    ASKED.with_borrow_mut(|asked| asked.push(_question()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbConfig;
    use crate::sql::binder::BoundStatement;
    use crate::sql::ir::{DbspCompat, RelNode, TableColRef};
    use crate::sql::opt::stats::compute_meta;
    use crate::sql::{SqlResult, SqlSession};
    use crate::types::{DataType, Value};

    /// FI-14: every value on overflow pages counts as a value of its own, also if it repeats. Short
    /// values, NULL and defaults of columns added later are counted as they are.
    #[test]
    fn long_values_count_as_distinct_in_column_statistics() {
        let dir = std::env::temp_dir().join(format!("fdb_long_stats_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (id BIGINT NOT NULL, body TEXT, list BIGINT[])")
            .unwrap();
        // Four times the same long text, twice the same short one, and two NULL.
        let long = "x".repeat(100_000);
        let list = vec!["7"; 600].join(",");
        for id in 0..8 {
            let (body, list) = match id {
                0..4 => (format!("'{long}'"), format!("ARRAY[{list}]")),
                4..6 => ("'short'".into(), "ARRAY[1, 2]".into()),
                _ => ("NULL".into(), "NULL".into()),
            };
            s.execute(&format!("INSERT INTO t VALUES ({id}, {body}, {list})"))
                .unwrap();
        }
        let short_default = "d".repeat(100);
        s.execute(&format!(
            "ALTER TABLE t ADD COLUMN short TEXT DEFAULT '{short_default}'"
        ))
        .unwrap();
        s.execute(&format!(
            "ALTER TABLE t ADD COLUMN long TEXT DEFAULT '{}'",
            "d".repeat(5000)
        ))
        .unwrap();
        let id = db.table_id("t").unwrap();
        let stats = db
            .column_stats(id, db.table_stats(id).unwrap().est_rows)
            .unwrap();
        let of = |ndv, max_freq, null_frac| ColumnStats {
            ndv: Some(ndv),
            max_freq: Some(max_freq),
            null_frac,
            has_unread: false,
        };
        assert_eq!(stats[0], of(8.0, 0.125, 0.0));
        let unread = |stats| ColumnStats {
            has_unread: true,
            ..stats
        };
        assert_eq!(stats[1], unread(of(5.0, 0.25, 0.25)));
        assert_eq!(stats[2], unread(of(5.0, 0.25, 0.25)));
        assert_eq!(stats[3], of(1.0, 1.0, 0.0));
        assert_eq!(stats[4], unread(of(1.0, 1.0, 0.0)));
        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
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

    /// Temporary tables are checked by their session, and both sessions give theirs the same ID.
    #[test]
    fn two_sessions_keep_their_temporary_tables_apart() {
        let dir = std::env::temp_dir().join(format!("fdb_temp_editions_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let session = |values: &str| {
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute_batch(&format!(
                "CREATE TEMP TABLE t (id BIGINT PRIMARY KEY, n BIGINT);
                 INSERT INTO t SELECT i, {values} FROM generate_series(1, 200) AS g(i)"
            ))
            .unwrap();
            s
        };
        let ask = |s: &SqlSession| {
            let catalog = SessionCatalog {
                temp: s.temp.as_deref(),
                ..SessionCatalog::permanent(&db)
            };
            let id = catalog.table_id("t").unwrap();
            let rows = catalog.table_stats(id).unwrap().est_rows;
            let distinct = catalog.column_stats(id, rows).unwrap()[1].ndv.unwrap();
            (id, catalog.edition(id).unwrap(), distinct)
        };
        let (mut a, b) = (session("7"), session("i"));
        let first = ask(&a);
        assert_eq!((first.1, first.2), (1, 1.0));
        assert_eq!(ask(&b), (first.0, 1, 200.0));
        // Growth, `TRUNCATE` and its rollback count for the own table only.
        a.execute("INSERT INTO t SELECT i, i FROM generate_series(201, 1000) AS g(i)")
            .unwrap();
        let grown = ask(&a);
        assert_eq!(grown.1, 2);
        assert!(grown.2 > 100.0, "{grown:?}");
        a.execute_batch("BEGIN; TRUNCATE t; INSERT INTO t VALUES (1, 1)")
            .unwrap();
        assert_eq!(ask(&a).2, 1.0);
        a.execute("ROLLBACK").unwrap();
        let back = ask(&a);
        assert!(back.1 >= 2 && back.2 > 100.0, "{back:?}");
        assert_eq!(ask(&b), (first.0, 1, 200.0));
        drop((a, b, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ST-4 and ST-6: the planner gets one answer to each question, and samples only what it needs.
    #[test]
    fn each_question_is_answered_once_and_only_plans_that_need_samples_take_them() {
        let dir = std::env::temp_dir().join(format!("fdb_plan_answers_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let asked = |s: &mut SqlSession, work: &dyn Fn(&mut SqlSession)| {
            ASKED.take();
            work(s);
            ASKED.take()
        };
        let samples = |asked: &[String]| asked.iter().filter(|q| q.starts_with("sample")).count();
        {
            let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute_batch(
                "CREATE TABLE lists (id BIGINT PRIMARY KEY, owner BIGINT);
                 CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT, votes BIGINT);
                 CREATE INDEX tasks_list ON tasks (list);
                 CREATE INDEX tasks_votes ON tasks (votes);
                 INSERT INTO lists SELECT g, g % 7 FROM generate_series(1, 50) AS g;
                 INSERT INTO tasks SELECT g, g % 50, g FROM generate_series(1, 1000) AS g",
            )
            .unwrap();
        }
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        for (sql, count) in [
            ("SELECT * FROM tasks WHERE id = 5", 0),
            // An index has the order. How far it has to be read depends on the filter.
            (
                "SELECT id FROM tasks WHERE votes < 10 ORDER BY id LIMIT 3",
                1,
            ),
            ("SELECT id FROM tasks ORDER BY id LIMIT 3", 0),
            (
                "SELECT id FROM tasks WHERE votes < 10 ORDER BY id % 5 LIMIT 3",
                0,
            ),
            ("UPDATE tasks SET votes = 1 WHERE id = 5", 0),
            ("DELETE FROM tasks WHERE id = 6", 0),
        ] {
            let asked = asked(&mut s, &|s| drop(s.execute(sql).unwrap()));
            assert!(!asked.is_empty(), "{sql}");
            assert_eq!(samples(&asked), count, "{sql}: {asked:?}");
        }
        let asked_by_range = asked(&mut s, &|s| {
            let range = s.prepare("SELECT id FROM tasks WHERE votes > $1").unwrap();
            for bound in [0, 500, 990] {
                s.execute_prepared(&range, &[Value::Int64(bound)]).unwrap();
            }
        });
        assert_eq!(samples(&asked_by_range), 0, "{asked_by_range:?}");

        let mut asked_by_join = asked(&mut s, &|s| {
            s.prepare(
                "SELECT l.owner, COUNT(*) FROM lists l JOIN tasks t ON t.list = l.id
                 WHERE l.id < 20 AND t.votes > $1 GROUP BY l.owner",
            )
            .unwrap();
        });
        assert_eq!(samples(&asked_by_join), 2, "{asked_by_join:?}");
        let all = asked_by_join.len();
        asked_by_join.sort();
        asked_by_join.dedup();
        assert_eq!(asked_by_join.len(), all);
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn view_runs(db: &Database) -> usize {
        db.get_view("v")
            .unwrap()
            .snapshot_uncounted()
            .unwrap()
            .runs()
            .len()
    }

    /// ST-10. Circuits have to come out the same after a restart, so they do not follow the data.
    #[test]
    fn queries_know_the_rows_of_views_and_circuits_do_not() {
        let dir = std::env::temp_dir().join(format!("fdb_view_rows_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut session = SqlSession::new(Arc::clone(&db));
        let mut run = |sql: &str| session.execute(sql).unwrap();
        // Without the names of the columns.
        let rows_of_v = |plan: &str| {
            let line = plan.lines().find(|line| line.contains("ViewScan [view=v"));
            line.unwrap().split("est_rows=").nth(1).unwrap().to_string()
        };
        run("CREATE TABLE t (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)");
        run("CREATE TABLE u (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)");
        run("CREATE MATERIALIZED VIEW v AS SELECT id, k FROM t WHERE id >= 0");
        let text = |result: SqlResult| match result {
            SqlResult::Query { rows, .. } => {
                let lines = rows.iter().map(|row| match &row[0] {
                    Value::VarChar(line) => line.as_str(),
                    other => panic!("{other:?}"),
                });
                lines.collect::<Vec<_>>().join("\n")
            }
            other => panic!("{other:?}"),
        };
        let query = "EXPLAIN LOGICAL SELECT v.id, u.id FROM v JOIN u ON u.k = v.k";
        let view = "EXPLAIN DBSP SELECT v.id, u.id AS u, t.id AS t \
             FROM v JOIN u ON u.k = v.k JOIN t ON t.id = u.id WHERE t.k > 1";
        let empty = text(run(view));
        assert_eq!(rows_of_v(&text(run(query))), "1.0]");

        run("INSERT INTO t SELECT i, i % 7 FROM generate_series(1, 700) AS g(i)");
        run("INSERT INTO u SELECT i, i % 7 FROM generate_series(1, 70) AS g(i)");
        assert_eq!(rows_of_v(&text(run(query))), "700.0]");
        assert_eq!(text(run(view)), empty);

        // Each of these leaves another run.
        run("UPDATE t SET k = k + 1");
        assert_eq!(rows_of_v(&text(run(query))), "700.0]");
        run("DELETE FROM t WHERE id > 70");
        assert_eq!(rows_of_v(&text(run(query))), "70.0]");
        assert!(view_runs(&db) > 1);
        drop(session);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
