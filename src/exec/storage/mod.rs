//! Reading the tables, indexes and views of a [`Database`] while a query runs.
//!
//! [`OwnedTransaction`] is the [`TableAccess`] of `fdb`. The sources and the join here find it again
//! in the context of every call, see [`transaction`].

mod inlj;
mod scan;

use std::any::Any;
use std::sync::Arc;

pub use inlj::IndexNestedLoopJoinOp;
pub use scan::{IndexScanSource, KeyRange, PaxMorselSource};
pub(crate) use scan::{coerce_index_eq_value, index_key_bounds};

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::batch::arrow_type_to_fdb;
use crate::exec::pipeline::scan::RowIdBounds;
use crate::exec::pipeline::{
    BoxedOp, BoxedSource, ExecContext, ExecResources, ExecThreadPool, IndexJoin, IndexScan,
    TableAccess, TableScan,
};
use crate::exec::spill::{MemoryManager, SpillManager, SpineSnapshot};
use crate::sql::executor::prepared_view;
use crate::sql::opt::access_path::AccessCost;
use crate::sql::opt::stats::{
    ColumnStats, IndexProbe, TableStats, TableStatsProvider, estimate_type_bytes,
};
use crate::sql::settings::MultiwayJoinMode;
use crate::types::{DataType, IndexDef, TableId};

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

    fn column_stats(&self, id: TableId, rows: f64) -> Option<Arc<Vec<ColumnStats>>> {
        self.catalog().column_stats(id, rows)
    }

    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        self.catalog().index_matches(index, probe)
    }

    fn view_rows(&self, name: &str, registration_id: u64) -> Option<f64> {
        self.catalog().view_rows(name, registration_id)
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
        let keys = index_key_bounds(
            scan.key_col_types,
            scan.eq_prefix,
            scan.range_lower,
            scan.range_upper,
            ctx.params,
        );
        let Ok(keys) = keys else {
            let fields = scan.output_schema.fields().iter();
            let types: Vec<_> = fields
                .map(|field| arrow_type_to_fdb(field.data_type()))
                .collect::<Result<_>>()?;
            return table(&types, &RowIdBounds::default());
        };
        if let Some((types, bounds)) = scan.range_scan
            && (self.index_cost(scan, keys.as_ref()).or(scan.cost))
                .is_some_and(|c| !c.prefers_index())
        {
            return table(types, bounds);
        }
        Ok(BoxedSource::new(IndexScanSource::new(
            scan.table_id,
            scan.index_id,
            Arc::clone(scan.output_schema),
            keys,
            scan.projection.to_vec(),
            scan.include_row_id,
            scan.filters,
            scan.limit_hint,
            ctx.params,
        )?))
    }

    fn index_join(&self, join: &IndexJoin<'_>, _ctx: &ExecContext<'_>) -> Result<BoxedOp> {
        Ok(BoxedOp::new(IndexNestedLoopJoinOp::new(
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
        )))
    }
}

impl OwnedTransaction {
    /// What it costs to read `keys`, which depend on the parameters of this run. `None` without an
    /// estimate. Then the plan stays as it is.
    fn index_cost(&self, scan: &IndexScan<'_>, keys: Option<&KeyRange>) -> Option<AccessCost> {
        let (types, bounds) = scan.range_scan?;
        // The session catalog also resolves temporary tables and indexes.
        let db = self.catalog();
        let matches = match keys {
            None => 0.0,
            Some((lower, upper)) => {
                (db.estimate_index_range(scan.index_id, lower, upper.as_deref())).ok()?
            }
        };
        let stats = db.table_stats(scan.table_id)?;
        let projected = types.iter().map(|&ty| estimate_type_bytes(ty)).sum();
        let count = usize::from(bounds.lower.is_some()) + usize::from(bounds.upper.is_some());
        Some(AccessCost::new(matches, &stats, projected, count))
    }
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
            Some((Vec::new(), None)),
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
            key_col_types: &[],
            eq_prefix: &[],
            range_lower: None,
            range_upper: None,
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
