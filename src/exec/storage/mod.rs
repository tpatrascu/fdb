//! Reading the tables, indexes and views of a [`Database`] while a query runs.
//!
//! [`OwnedTransaction`] is the [`TableAccess`] of `fdb`. The sources and the join here find it again
//! in the context of every call, see [`transaction`].

mod inlj;
mod scan;

use std::any::Any;
use std::sync::Arc;

pub use inlj::IndexNestedLoopJoinOp;
pub(crate) use scan::{FoundRows, coerce_index_eq_value, in_order, index_key_ranges};
pub use scan::{IndexScanSource, KeyRange, PaxMorselSource};

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::batch::arrow_type_to_fdb;
use crate::exec::pipeline::scan::RowIdBounds;
use crate::exec::pipeline::{
    BoxedOp, BoxedSource, ExecContext, ExecResources, ExecThreadPool, IndexJoin, IndexScan,
    TableAccess, TableScan,
};
use crate::exec::spill::{MemoryManager, SpillManager, SpineSnapshot};
use crate::exec::stop;
use crate::index::IndexRangeCursor;
use crate::index::key::prefix_successor;
use crate::sql::binder::TableFuncKind;
use crate::sql::executor::prepared_view;
use crate::sql::ir::MirExpr;
use crate::sql::opt::access_path::AccessCost;
use crate::sql::opt::stats::{
    ColumnStats, IndexProbe, TableStats, TableStatsProvider, estimate_type_bytes,
};
use crate::sql::opt::view_keys::ViewKeys;
use crate::sql::settings::MultiwayJoinMode;
use crate::types::{DataType, IndexDef, IndexId, RowId, TableId, Value};

/// The transaction whose snapshot a statement reads.
///
/// The sources cannot keep it, since they live as long as a stream. Look it up once per batch.
fn transaction<'a>(ctx: &ExecContext<'a>) -> Result<&'a OwnedTransaction> {
    let tables: &dyn Any = ctx.tables()?;
    tables.downcast_ref().ok_or_else(|| {
        Error::SqlExec("the tables of this statement are not those of a database".into())
    })
}

impl ExecResources for Database {
    fn memory_manager(&self) -> &Arc<MemoryManager> {
        self.memory_manager()
    }

    fn spill_manager(&self) -> &Arc<SpillManager> {
        self.spill_manager()
    }

    fn exec_pool(&self) -> &Arc<ExecThreadPool> {
        self.exec_pool()
    }
}

/// Those of its catalog, which also has the temporary tables of the session.
impl TableStatsProvider for OwnedTransaction {
    fn table_stats(&self, id: TableId) -> Option<TableStats> {
        self.catalog().table_stats(id)
    }

    fn learn_size(&self, id: TableId) -> bool {
        self.catalog().learn_size(id)
    }

    fn column_stats(&self, id: TableId, rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        self.catalog().column_stats(id, rows)
    }

    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        self.catalog().index_matches(index, probe)
    }

    fn view_rows(&self, name: &str, registration_id: u64) -> Option<f64> {
        self.catalog().view_rows(name, registration_id)
    }

    fn view_keys(&self, name: &str, registration_id: u64) -> Option<Arc<ViewKeys>> {
        self.catalog().view_keys(name, registration_id)
    }

    fn kept_column_stats(&self, table_id: TableId) -> Option<Arc<Vec<ColumnStats>>> {
        self.catalog().kept_column_stats(table_id)
    }

    fn table_func_rows(&self, kind: TableFuncKind, args: &[MirExpr]) -> Option<f64> {
        self.catalog().table_func_rows(kind, args)
    }

    fn multiway_join_mode(&self) -> MultiwayJoinMode {
        self.catalog().multiway_join_mode()
    }
}

impl TableAccess for OwnedTransaction {
    fn scan(&self, scan: &TableScan<'_>, ctx: &ExecContext<'_>) -> Result<(BoxedSource, bool)> {
        pax_source(scan, ctx)
    }

    fn view(&self, name: &str, registration_id: u64) -> Result<SpineSnapshot> {
        // The statement holds the use of the view.
        prepared_view(self.catalog().db, name, registration_id)?.snapshot_uncounted()
    }

    /// Reads the table instead if that is cheaper for these parameters, or if the key cannot be
    /// computed from them.
    fn index_scan(&self, scan: &IndexScan<'_>, ctx: &ExecContext<'_>) -> Result<BoxedSource> {
        let table = |types: &[DataType], bounds: &RowIdBounds| {
            let source = PaxMorselSource::new(
                scan.table_id,
                scan.projection.to_vec(),
                scan.include_row_id,
                types,
                bounds,
                scan.filters,
                scan.limit_hint,
                ctx,
            )?;
            Ok(BoxedSource::new(source))
        };
        let table_without_bounds = || {
            let fields = scan.output_schema.fields().iter();
            let types: Vec<_> = fields
                .map(|field| arrow_type_to_fdb(field.data_type()))
                .collect::<Result<_>>()?;
            table(&types, &RowIdBounds::default())
        };
        let parts = key_ranges(scan, ctx.params);
        if let Some(entries) = scan.entries {
            // Only this index has the order. The other plan takes care of everything else.
            let Ok(Some([(_, ranges)])) = parts.as_ref().map(|parts| parts.as_deref()) else {
                return Err(entries.give_up());
            };
            let mut source = IndexScanSource::new(
                scan.table_id,
                scan.index_id,
                Arc::clone(scan.output_schema),
                ranges.clone(),
                scan.projection.to_vec(),
                scan.include_row_id,
                scan.filters,
                scan.limit_hint,
                ctx.params,
            )?;
            source.set_order(scan.order);
            source.set_budget(Arc::clone(entries));
            return Ok(BoxedSource::new(source));
        }
        let Ok(Some(mut parts)) = parts else {
            return table_without_bounds();
        };
        if scan.order.groups > 0 {
            let mut source = IndexScanSource::new(
                scan.table_id,
                scan.index_id,
                Arc::clone(scan.output_schema),
                Vec::new(),
                scan.projection.to_vec(),
                scan.include_row_id,
                scan.filters,
                scan.limit_hint,
                ctx.params,
            )?;
            return match self.find_groups(scan, &parts, ctx)? {
                Some(rows) => {
                    source.read_rows(rows);
                    Ok(BoxedSource::new(source))
                }
                None => table_without_bounds(),
            };
        }
        let cost = self.index_cost(scan, &parts).or(scan.cost);
        if let Some((types, bounds)) = scan.range_scan
            && cost.is_some_and(|cost| !cost.prefers_index())
        {
            return table(types, bounds);
        }
        // Without the key, there is no way to see that a row was found twice in several indexes.
        let several = parts.len() > 1;
        let (index_id, ranges) = match several {
            true => (scan.index_id, Vec::new()),
            false => parts.pop().expect("at least one index"),
        };
        let mut source = IndexScanSource::new(
            scan.table_id,
            index_id,
            Arc::clone(scan.output_schema),
            ranges,
            scan.projection.to_vec(),
            scan.include_row_id,
            scan.filters,
            scan.limit_hint,
            ctx.params,
        )?;
        if several && !source.returns_nothing() {
            let most = cost.map_or(usize::MAX, |cost| cost.most_matches());
            match self.find_rows(&parts, most, ctx)? {
                Some(rows) => source.read_rows(rows),
                None => return table_without_bounds(),
            }
        }
        Ok(BoxedSource::new(source))
    }

    fn index_join(&self, join: &IndexJoin<'_>, _ctx: &ExecContext<'_>) -> Result<BoxedOp> {
        let op = IndexNestedLoopJoinOp::new(
            join.kind,
            join.right_table_id,
            join.right_index_id,
            join.key_col_types.to_vec(),
            join.probe_exprs.to_vec(),
            join.right_projection.to_vec(),
            join.right_include_row_id,
            Arc::clone(join.right_compact_schema),
            join.right_widen_exprs.to_vec(),
            join.right_output_types.to_vec(),
            Arc::clone(join.right_schema),
            join.right_filters.to_vec(),
            join.residual_on.cloned(),
            Arc::clone(join.combined_schema),
            Arc::clone(join.output_schema),
        );
        Ok(BoxedOp::new(op.with_first_rows(join.first_rows)))
    }
}

impl OwnedTransaction {
    /// What it costs to read `parts`, which depend on the parameters of this run. `None` without an
    /// estimate. Then the plan stays as it is.
    fn index_cost(
        &self,
        scan: &IndexScan<'_>,
        parts: &[(IndexId, Vec<KeyRange>)],
    ) -> Option<AccessCost> {
        let (types, bounds) = scan.range_scan?;
        // The session catalog also resolves temporary tables and indexes.
        let db = self.catalog();
        let ranges = || (parts.iter()).flat_map(|(id, ranges)| ranges.iter().map(|r| (*id, r)));
        let entries = |(index_id, (lower, upper)): (IndexId, &KeyRange)| {
            db.estimate_index_range(index_id, lower, upper.as_deref())
        };
        let matches: f64 = ranges().map(entries).sum::<Result<_>>().ok()?;
        let stats = db.table_stats(scan.table_id)?;
        let projected = types.iter().map(|&ty| estimate_type_bytes(ty)).sum();
        let count = usize::from(bounds.lower.is_some()) + usize::from(bounds.upper.is_some());
        let cost = AccessCost::new(matches, &stats, projected, count);
        Some(cost.with_ranges(ranges().count()))
    }

    /// The rows that at least one of `parts` has an entry for, each of them once and in the order of
    /// the table. `None` if there are more than `most`, or too many for the memory. Reading the table
    /// is better then.
    fn find_rows(
        &self,
        parts: &[(IndexId, Vec<KeyRange>)],
        most: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<FoundRows>> {
        const STEP: usize = 1024;
        let mut memory = ctx.reserve_memory("rows of several indexes");
        let mut rows: Vec<RowId> = Vec::new();
        for (index_id, ranges) in parts {
            for (lower, upper) in ranges {
                let mut cursor = IndexRangeCursor::new(lower);
                while let Some(found) =
                    self.next_index_rows(*index_id, &mut cursor, upper.as_deref(), STEP)?
                {
                    // The source notices it as well, and then ends.
                    if ctx.is_cancelled() {
                        return Ok(Some(FoundRows::new(Vec::new(), memory)));
                    }
                    stop::check()?;
                    if memory.try_grow(found.len() * size_of::<RowId>()).is_err() {
                        return Ok(None);
                    }
                    rows.extend(found);
                    if rows.len() > most {
                        return Ok(None);
                    }
                }
            }
        }
        rows.sort_unstable();
        rows.dedup();
        Ok(Some(FoundRows::new(rows, memory)))
    }

    /// The first row for each combination of values in the first columns of an index. `None` if that
    /// needs more entries than the plan allows, or too much memory. Reading the table is better then.
    fn find_groups(
        &self,
        scan: &IndexScan<'_>,
        parts: &[(IndexId, Vec<KeyRange>)],
        ctx: &ExecContext<'_>,
    ) -> Result<Option<FoundRows>> {
        let mut memory = ctx.reserve_memory("rows of the groups of an index");
        let mut rows: Vec<RowId> = Vec::new();
        let mut left = scan.order.most;
        for (index_id, ranges) in parts {
            for (lower, upper) in ranges {
                let mut from = lower.clone();
                while upper.as_ref().is_none_or(|upper| from < *upper) {
                    if ctx.is_cancelled() {
                        return Ok(Some(FoundRows::new(Vec::new(), memory)));
                    }
                    stop::check()?;
                    let range = (from, upper.clone());
                    let columns = scan.order.groups;
                    let cancelled = || ctx.is_cancelled();
                    let (first, read) = self.first_index_row(
                        scan.table_id,
                        *index_id,
                        range,
                        columns,
                        left,
                        cancelled,
                    )?;
                    if read > left || memory.try_grow(size_of::<RowId>()).is_err() {
                        return Ok(None);
                    }
                    left -= read;
                    let Some((row_id, prefix)) = first else {
                        break;
                    };
                    rows.push(row_id);
                    match prefix_successor(&prefix) {
                        Some(next) => from = next,
                        None => break,
                    }
                }
            }
        }
        rows.sort_unstable();
        Ok(Some(FoundRows::new(rows, memory)))
    }
}

/// The ranges to read of each index.
type IndexRanges = Vec<(IndexId, Vec<KeyRange>)>;

/// The ranges of each index that `scan` reads. `None` if there are too many.
fn key_ranges(scan: &IndexScan<'_>, params: &[Value]) -> Result<Option<IndexRanges>> {
    let mut parts: Vec<(IndexId, Vec<KeyRange>)> = Vec::with_capacity(1 + scan.also.len());
    let also = scan.also.iter().map(|part| (part.index_id, &part.keys));
    for (index_id, keys) in std::iter::once((scan.index_id, scan.keys)).chain(also) {
        let Some(ranges) = index_key_ranges(keys, params)? else {
            return Ok(None);
        };
        match parts.iter_mut().find(|(id, _)| *id == index_id) {
            Some((_, known)) => {
                known.extend(ranges);
                *known = in_order(std::mem::take(known));
            }
            None => parts.push((index_id, ranges)),
        }
    }
    Ok(Some(parts))
}

fn pax_source(scan: &TableScan, ctx: &ExecContext) -> Result<(BoxedSource, bool)> {
    let mut source = PaxMorselSource::new(
        scan.table_id,
        scan.projection.to_vec(),
        scan.include_row_id,
        scan.batch_col_types,
        scan.row_id_bounds,
        scan.filters,
        scan.limit_hint,
        ctx,
    )?;
    let projected =
        (scan.output).is_some_and(|(columns, schema)| source.project_output(columns, schema));
    Ok((BoxedSource::new(source), projected))
}
/// A single base table pinned by the caller's snapshot. A view can be maintained
/// through a borrowed transaction, so it cannot require an Arc<Database>.
pub(crate) struct SnapshotTable {
    pub table: Arc<crate::btree::TableHandle>,
    pub bp: Arc<crate::storage::buffer_pool::BufferPool>,
    pub manager: Arc<crate::mvcc::txn::TxnManager>,
    pub snapshot: crate::mvcc::txn::Snapshot,
}

impl TableStatsProvider for SnapshotTable {
    fn table_stats(&self, _: TableId) -> Option<TableStats> {
        None
    }
}
impl TableAccess for SnapshotTable {
    fn scan(&self, scan: &TableScan<'_>, ctx: &ExecContext<'_>) -> Result<(BoxedSource, bool)> {
        if scan.table_id != self.table.table_id {
            return Err(Error::SqlPlan("unexpected table in LIMIT input".into()));
        }
        pax_source(scan, ctx)
    }
    fn view(&self, _: &str, _: u64) -> Result<SpineSnapshot> {
        Err(Error::SqlPlan("unexpected view in LIMIT input".into()))
    }
}

fn snapshot<'a>(ctx: &ExecContext<'a>) -> Result<Option<&'a SnapshotTable>> {
    let tables: &dyn Any = ctx.tables()?;
    Ok(tables.downcast_ref())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::{ExecBatch, arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::memory_tables::MemoryTables;
    use crate::exec::pipeline::scan::RowIdBounds;
    use crate::exec::vec_expr::VecExpr;
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::binder::JoinKind;
    use crate::sql::index_keys::{IndexKeys, IndexOrder};
    use crate::types::{DataType, IndexId, Value};

    /// A source that `fdb` made is an error, and not a panic, in a query over other tables.
    #[test]
    fn a_source_of_a_database_refuses_other_tables() {
        struct Resources(Arc<MemoryManager>, Arc<SpillManager>, Arc<ExecThreadPool>);
        impl ExecResources for Resources {
            fn memory_manager(&self) -> &Arc<MemoryManager> {
                &self.0
            }
            fn spill_manager(&self) -> &Arc<SpillManager> {
                &self.1
            }
            fn exec_pool(&self) -> &Arc<ExecThreadPool> {
                &self.2
            }
        }
        let config = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let resources = Resources(
            Arc::new(MemoryManager::from_config(&config)),
            Arc::new(SpillManager::ephemeral()),
            Arc::new(ExecThreadPool::new(1)),
        );
        let tables = MemoryTables::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&resources, &tables, &[], &config, &stats, &cancelled);
        let foreign = |result: Result<()>| {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("are not those of a database"), "{error}");
        };

        let (table, index) = (TableId(1), IndexId(1));
        let types = [DataType::Int64];
        let bounds = RowIdBounds::default();
        let scan =
            PaxMorselSource::new(table, vec![0], false, &types, &bounds, &[], None, &ctx).unwrap();
        let scan = BoxedSource::new(scan);
        let mut local = scan.0.init_local_dyn(&ctx).unwrap();
        foreign(scan.0.next_batch_dyn(&mut local, &ctx).map(drop));

        let schema = arrow_schema_from_types(&[("id", DataType::Int64, false)]);
        let scan = IndexScanSource::new(
            table,
            index,
            Arc::clone(&schema),
            vec![(Vec::new(), None)],
            vec![0],
            false,
            &[],
            None,
            &[],
        );
        let scan = BoxedSource::new(scan.unwrap());
        let mut local = scan.0.init_local_dyn(&ctx).unwrap();
        foreign(scan.0.next_batch_dyn(&mut local, &ctx).map(drop));

        let id = VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        };
        let join = IndexNestedLoopJoinOp::new(
            JoinKind::Semi,
            table,
            index,
            types.to_vec(),
            vec![id.clone()],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![id],
            types.to_vec(),
            Arc::clone(&schema),
            Vec::new(),
            None,
            Arc::clone(&schema),
            Arc::clone(&schema),
        );
        let join = BoxedOp::new(join);
        let batch = rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap();
        let mut local = join.0.init_local_dyn(&ctx).unwrap();
        let mut emit = |_: ExecBatch| Ok(true);
        let joined = join
            .0
            .process_dyn(ExecBatch::new(batch), &mut local, &ctx, &mut emit);
        foreign(joined.map(drop));
    }

    /// Tables that list no index do not have to implement one.
    #[test]
    fn tables_have_no_index_unless_they_say_so() {
        let config = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[]);
        let scan = IndexScan {
            table_id: TableId(1),
            index_id: IndexId(3),
            keys: &IndexKeys::new(Vec::new(), Vec::new()),
            also: &[],
            order: IndexOrder::default(),
            entries: None,
            projection: &[],
            include_row_id: false,
            output_schema: &schema,
            filters: &[],
            limit_hint: None,
            range_scan: None,
            cost: None,
        };
        let refused = MemoryTables::default().index_scan(&scan, &ctx).map(drop);
        assert!(matches!(refused, Err(Error::Unsupported(_))), "{refused:?}");
    }
}
