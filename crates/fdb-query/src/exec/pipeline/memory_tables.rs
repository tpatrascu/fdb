//! Tables and views in memory, for tests that run queries without storage.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};

use super::spool::SpoolSource;
use super::{BoxedSource, ExecContext, TableAccess, TableScan};
use crate::error::{Error, Result};
use crate::exec::batch::{
    ExecBatch, arrow_schema_from_metas, arrow_schema_from_types, rows_to_record_batch,
};
use crate::exec::pipeline::scan::{eval_row_id_range, eval_usize_limit};
use crate::exec::spill::{
    ColumnarSpine, MemoryManager, SpillManager, SpineBacking, SpineKeySpec, SpineSnapshot,
};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::{ReadAccess, RelationCatalog, RelationTable, RelationView};
use crate::sql::opt::stats::{TableStats, TableStatsProvider};
use crate::sql::planner::PlanCatalog;
use crate::sql::types::ColumnMeta;
use crate::types::{ColumnDef, TableId, TableSchema, Value, ViewId};

/// The catalog that binds and plans a query, and the tables that run it.
#[derive(Default)]
#[doc(hidden)]
pub struct MemoryTables {
    tables: Vec<MemoryTable>,
    views: Vec<MemoryView>,
    udfs: Option<Arc<dyn crate::exec::udf::UdfProvider>>,
    /// Whether a scan also applies the projection that follows it.
    #[doc(hidden)]
    pub projects: bool,
}

struct MemoryTable {
    schema: TableSchema,
    /// All columns. The first row has `RowId` 1.
    rows: RecordBatch,
}

struct MemoryView {
    name: String,
    registration_id: u64,
    columns: Vec<ColumnMeta>,
    rows: SpineSnapshot,
}

impl MemoryTables {
    #[doc(hidden)]
    pub fn set_udfs(&mut self, udfs: Option<Arc<dyn crate::exec::udf::UdfProvider>>) {
        self.udfs = udfs;
    }

    #[doc(hidden)]
    pub fn add_table(&mut self, name: &str, columns: Vec<ColumnDef>, rows: &[Vec<Value>]) {
        let types: Vec<_> = (columns.iter())
            .map(|c| (c.name.as_str(), c.data_type, c.nullable))
            .collect();
        let rows = rows_to_record_batch(&arrow_schema_from_types(&types), rows).unwrap();
        let schema = TableSchema {
            table_id: TableId(self.tables.len() as u32 + 1),
            name: name.into(),
            version: 1,
            columns,
        };
        self.tables.push(MemoryTable { schema, rows });
    }

    /// Adds a view, or replaces the one with this name.
    #[doc(hidden)]
    pub fn add_view(
        &mut self,
        name: &str,
        registration_id: u64,
        columns: Vec<ColumnMeta>,
        rows: &[Vec<Value>],
    ) {
        let schema = arrow_schema_from_metas(&columns);
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            1 << 20,
            Arc::new(MemoryManager::from_config(&Default::default())),
            SpineBacking::ephemeral(Arc::new(SpillManager::ephemeral())),
            1024,
            None,
        )
        .unwrap();
        let rows = rows_to_record_batch(&schema, rows).unwrap();
        spine.insert_delta(&ExecBatch::new(rows)).unwrap();
        self.views.retain(|v| v.name != name);
        self.views.push(MemoryView {
            name: name.into(),
            registration_id,
            columns,
            rows: spine.snapshot(),
        });
    }

    fn table(&self, id: TableId) -> Result<&MemoryTable> {
        (self.tables.iter())
            .find(|t| t.schema.table_id == id)
            .ok_or_else(|| Error::TableNotFound(format!("table {}", id.0)))
    }

    fn view_named(&self, name: &str) -> Option<&MemoryView> {
        self.views.iter().find(|v| v.name == name)
    }
}

impl RelationCatalog for MemoryTables {
    fn lookup_udf(
        &self,
        name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        match &self.udfs {
            Some(provider) => provider.lookup(name),
            None => Ok(None),
        }
    }

    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        let table = self.tables.iter().find(|t| t.schema.name == name);
        Ok(table.map(|t| RelationTable {
            table_id: t.schema.table_id,
            schema: t.schema.clone(),
            indexes: Vec::new(),
        }))
    }

    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.view_named(name).map(|v| RelationView {
            registration_id: v.registration_id,
            columns: v.columns.clone(),
            has_contents: true,
        })
    }

    fn registered_view(&self, _id: ViewId) -> Option<u64> {
        None
    }

    fn read_access(&self, _name: &str) -> Result<Option<ReadAccess>> {
        Ok(None)
    }
}

impl TableStatsProvider for MemoryTables {
    fn table_stats(&self, _id: TableId) -> Option<TableStats> {
        None
    }
}

impl PlanCatalog for MemoryTables {
    fn table_schema(&self, id: TableId) -> Result<TableSchema> {
        self.table(id).map(|t| t.schema.clone())
    }

    fn view_columns(&self, name: &str, registration_id: u64) -> Option<Vec<ColumnMeta>> {
        let view = self.view_named(name)?;
        (view.registration_id == registration_id).then(|| view.columns.clone())
    }
}

impl TableAccess for MemoryTables {
    fn scan(&self, scan: &TableScan<'_>, ctx: &ExecContext<'_>) -> Result<(BoxedSource, bool)> {
        let table = self.table(scan.table_id)?;
        let rows = table.rows.num_rows();
        let ids = eval_row_id_range(scan.row_id_bounds, ctx.params)?
            .map_or(1..1, |r| r.start.0.max(1)..r.end.0.min(rows as u64 + 1));
        let first = (ids.start as usize - 1).min(rows);
        let count = ids.end.saturating_sub(ids.start) as usize;

        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        if scan.include_row_id {
            fields.push(("_row_id", crate::types::DataType::UInt64, false));
            let ids = UInt64Array::from_iter_values(1..=rows as u64);
            columns.push(Arc::new(ids));
        }
        for &i in scan.projection {
            let column = &table.schema.columns[i];
            fields.push((column.name.as_str(), column.data_type, column.nullable));
            columns.push(Arc::clone(table.rows.column(i)));
        }
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = arrow_schema_from_types(&fields);
        let batch = RecordBatch::try_new_with_options(schema, columns, &options)?;
        ctx.stats.add_rows_scanned(count as u64);
        let mut batch = ExecBatch::new(batch).slice(first, count);
        for filter in scan.filters {
            let mask = VecExpr::from_bound(filter).eval_bool_mask(&batch.batch, ctx.params)?;
            batch = batch.into_filtered(&mask)?;
        }
        if let Some(limit) = scan.limit_hint {
            let limit = eval_usize_limit(limit, ctx.params, "LIMIT")?;
            batch = batch.slice(0, limit.min(batch.num_rows()));
        }
        let output = scan.output.filter(|_| self.projects);
        if let Some((columns, schema)) = output {
            let options = options.with_row_count(Some(batch.num_rows()));
            let columns = columns.iter().map(|&i| batch.batch.column(i).clone());
            let rows =
                RecordBatch::try_new_with_options(Arc::clone(schema), columns.collect(), &options)?;
            batch = batch.into_projected(rows);
        }
        let size = ctx.target_batch_size();
        let batches = (0..batch.num_rows())
            .step_by(size)
            .map(|at| batch.slice(at, size.min(batch.num_rows() - at)))
            .collect();
        let source = SpoolSource::from_batches(batches);
        Ok((BoxedSource::new(source), output.is_some()))
    }

    fn view(&self, name: &str, registration_id: u64) -> Result<SpineSnapshot> {
        (self.view_named(name))
            .filter(|v| v.registration_id == registration_id)
            .map(|v| v.rows.clone())
            .ok_or_else(|| Error::StatementInvalidated(format!("view '{name}' was replaced")))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::pipeline::plan::execute_pipeline_plan_to_rows;
    use crate::exec::pipeline::{ExecResources, ExecThreadPool, PipelinePlan};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::binder::bind_view_definition;
    use crate::sql::planner::plan_query;
    use crate::types::DataType;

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

    /// Table `item(id, kind, price)` with 1,000 rows and view `kinds(kind, factor)` with three.
    fn tables() -> MemoryTables {
        let mut tables = MemoryTables::default();
        let rows: Vec<_> = (0..1000i64)
            .map(|i| {
                let price = if i % 100 == 0 {
                    Value::Null
                } else {
                    Value::Int64(i)
                };
                vec![
                    Value::Int64(i),
                    Value::VarChar(format!("k{}", i % 4)),
                    price,
                ]
            })
            .collect();
        let columns = vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("kind", DataType::VarChar, false),
            ColumnDef::new("price", DataType::Int64, true),
        ];
        tables.add_table("item", columns, &rows);
        add_kinds(&mut tables, 1);
        tables
    }

    fn add_kinds(tables: &mut MemoryTables, registration_id: u64) {
        let columns = vec![
            ColumnMeta::new("kind", DataType::VarChar, false),
            ColumnMeta::new("factor", DataType::Int64, false),
        ];
        let rows: Vec<_> = (1..4i64)
            .map(|i| vec![Value::VarChar(format!("k{i}")), Value::Int64(i * 10)])
            .collect();
        tables.add_view("kinds", registration_id, columns, &rows);
    }

    fn plan(tables: &MemoryTables, sql: &str) -> PipelinePlan {
        let query = bind_view_definition(tables, sql).unwrap();
        plan_query(tables, &query, true).unwrap().plan
    }

    fn run(tables: &MemoryTables, plan: &PipelinePlan, threads: usize) -> Result<Vec<Vec<Value>>> {
        let config = ExecutionConfig {
            worker_threads: threads,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let resources = Resources(
            Arc::new(MemoryManager::from_config(&config)),
            Arc::new(SpillManager::ephemeral()),
            Arc::new(ExecThreadPool::new(threads)),
        );
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&resources, tables, &[], &config, &stats, &cancelled);
        let rows = execute_pipeline_plan_to_rows(plan, &ctx, None);
        drop(ctx);
        assert_eq!(resources.0.used_bytes(), 0);
        rows
    }

    #[test]
    fn queries_run_without_a_database() {
        let int = Value::Int64;
        let text = |s: &str| Value::VarChar(s.into());
        // What the queries should return is computed here in another way.
        let priced = |kind: i64| (0..1000).filter(move |i| i % 4 == kind && i % 100 != 0);
        let sum = |kind: i64| priced(kind).sum::<i64>();
        let cases = [
            (
                // The filter needs a column that the result does not have.
                "SELECT price, id FROM item WHERE kind = 'k1' AND id < 10 ORDER BY id",
                [1, 5, 9].map(|i| vec![int(i), int(i)]).to_vec(),
            ),
            (
                "SELECT id FROM item WHERE _row_id > 998 AND _row_id <= 1000 ORDER BY id",
                vec![vec![int(998)], vec![int(999)]],
            ),
            (
                "SELECT k.kind, SUM(i.price * k.factor) FROM item i JOIN kinds k ON k.kind = i.kind \
                 GROUP BY k.kind ORDER BY k.kind",
                (1..4)
                    .map(|k| vec![text(&format!("k{k}")), int(sum(k) * k * 10)])
                    .collect(),
            ),
            (
                "SELECT COUNT(*) FROM item i LEFT JOIN kinds k ON k.kind = i.kind \
                 WHERE k.kind IS NULL",
                vec![vec![int(250)]],
            ),
            (
                "SELECT COUNT(*) FROM (SELECT id FROM item WHERE price IS NOT NULL LIMIT 7) t",
                vec![vec![int(7)]],
            ),
            (
                "WITH RECURSIVE r(n) AS (SELECT CAST(1 AS BIGINT) UNION \
                 SELECT i.id * 2 FROM item i JOIN r ON r.n = i.id) SELECT MAX(n) FROM r",
                vec![vec![int(1024)]],
            ),
        ];
        let mut tables = tables();
        for projects in [false, true] {
            tables.projects = projects;
            for threads in [1, 4] {
                for (sql, expected) in &cases {
                    let rows = run(&tables, &plan(&tables, sql), threads).unwrap();
                    assert_eq!(&rows, expected, "{sql}, {projects}, {threads} threads");
                }
            }
        }
    }

    #[test]
    fn a_view_that_was_replaced_after_planning_is_an_error() {
        let mut tables = tables();
        let plan = plan(&tables, "SELECT factor FROM kinds ORDER BY factor");
        assert_eq!(run(&tables, &plan, 1).unwrap().len(), 3);
        add_kinds(&mut tables, 2);
        let error = run(&tables, &plan, 1).unwrap_err();
        assert!(matches!(error, Error::StatementInvalidated(_)), "{error}");
    }

    #[test]
    fn a_context_without_tables_is_an_error() {
        let tables = tables();
        let config = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        for sql in ["SELECT id FROM item", "SELECT factor FROM kinds"] {
            let error = execute_pipeline_plan_to_rows(&plan(&tables, sql), &ctx, None).unwrap_err();
            assert!(error.to_string().contains("no tables attached"), "{error}");
        }
    }
}
