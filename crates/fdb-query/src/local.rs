//! A view without a database.
//!
//! [`LocalQuery`] checks SQL over declared tables. [`LocalView`] keeps its result up to date: create
//! it from the rows of the tables, [apply](LocalView::apply) changes of them, and get the changes of
//! the result. It is computed like a materialized view of `fdb`, so the same SQL is supported and
//! gives the same rows.
//!
//! - **No files and no threads.** All work happens on the calling thread and in the memory that
//!   [`LocalLimits`] allows. What does not fit is an error.
//! - **An error changes nothing.** After it, the view has the same contents as before, and the next
//!   change works. But the view now lacks a change. Pass it again, or create the view again, before
//!   showing new rows.
//! - **The caller is responsible for correct changes.** A view does not know whether a removed row
//!   existed. If it did not, the contents can have a row with a negative weight, and reading them is
//!   an error.
//! - **Results have no order.** `ORDER BY` is only allowed together with `LIMIT` or `DISTINCT ON`, to
//!   choose the rows.
//!
//! # Parameters
//!
//! A query can contain `$1`, `$2` and so on. [`LocalQuery::new`] gets their types and
//! [`LocalView::create`] their values. A view keeps its values, so a new value needs a new view.
//!
//! - **A parameter has exactly its declared type,** also if the value is NULL, like
//!   `CAST(value AS type)`. In the statements of `fdb`, a parameter has no type while a query is
//!   checked. There, `SELECT $1` is a `VARCHAR`, and in `SELECT $1 UNION ALL SELECT 'a'` the value of
//!   `$1` becomes a `VARCHAR`. Here, the first has the declared type, and the second is an error
//!   unless that is `VARCHAR`.
//! - **A parameter is a value, never a position.** `ORDER BY $1` and `GROUP BY $1` do not refer to a
//!   column of the result, as a number written there does.
//! - **Some places need a constant** and refuse parameters: the bounds of a window frame, an
//!   `INTERVAL`, and `CYCLE ... TO ... DEFAULT`.
//! - **What `new` accepts, `create` accepts,** except for errors that depend on the value, such as
//!   `LIMIT -1`.
//!
//! # Views over views
//!
//! A view can be the input of another: declare its result as a table, and apply the batches of its
//! changes to the other view.
//!
//! `examples/local_view.rs` shows the whole of it.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::{Array, RecordBatch};

use crate::dbsp::circuit::{CircuitCatalog, DbspCircuit, PreparedCircuitStep, ViewLookupInfo};
use crate::dbsp::ops::{SpineFactory, extract_row_values};
use crate::dbsp::view_plan::{
    check_parameterized_graph, check_view_graph, view_circuit, view_graph, view_table_stats,
};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::exec::spill::{
    CommitMergeBudget, MemoryManager, SpillManager, SpineScanIter, SpineSnapshot,
};
pub use crate::exec::udf::UdfProvider;
use crate::exec::{DEFAULT_TARGET_BATCH_SIZE, IN_MEMORY_VIEW_LIMIT_RANGE, stop};
use crate::sql::binder::{
    BoundQuery, ReadAccess, RelationCatalog, RelationTable, RelationView,
    bind_parameterized_definition,
};
use crate::sql::ir::{PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::stats::{TableStats, TableStatsProvider};
use crate::sql::types::{ColumnMeta, value_data_type};
use crate::stack;
use crate::types::{
    ColumnDef, DataType, RESERVED_COLUMN_NAMES, TableId, TableSchema, Value, ViewId,
    ViewRefreshMode,
};

/// A table that queries can name. As in SQL, a name without quotes is looked up in lower case.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalTable {
    name: String,
    columns: Vec<ColumnDef>,
}

impl LocalTable {
    pub fn new(name: impl Into<String>, columns: Vec<ColumnDef>) -> Self {
        Self {
            name: name.into(),
            columns,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn columns(&self) -> &[ColumnDef] {
        &self.columns
    }

    /// Rows of this table, with a value for each column.
    pub fn batch(&self, rows: impl IntoIterator<Item = Vec<Value>>) -> Result<RecordBatch> {
        let schema = self.schema(TableId::default());
        let rows: Vec<_> = rows.into_iter().collect();
        for row in &rows {
            schema.validate_row(row)?;
        }
        rows_to_record_batch(&schema.to_arrow_schema(None, false), &rows)
    }

    fn schema(&self, table_id: TableId) -> TableSchema {
        TableSchema {
            table_id,
            name: self.name.clone(),
            version: 1,
            columns: self.columns.clone(),
        }
    }
}

/// The declared tables and optional host-supplied scalar function provider.
/// The ID of a table is its position.
struct Tables {
    schemas: Vec<TableSchema>,
    udfs: Option<Arc<dyn UdfProvider>>,
}

impl std::fmt::Debug for Tables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tables")
            .field("schemas", &self.schemas)
            .field("has_udfs", &self.udfs.is_some())
            .finish()
    }
}

impl Tables {
    fn declare(tables: &[LocalTable], udfs: Option<Arc<dyn UdfProvider>>) -> Result<Self> {
        let mut names = BTreeSet::new();
        for table in tables {
            if !names.insert(&table.name) {
                return Err(Error::InvalidSchema(format!(
                    "table '{}' is declared twice",
                    table.name
                )));
            }
        }
        let schemas: Vec<_> = tables
            .iter()
            .zip(0..)
            .map(|(table, id)| {
                let schema = table.schema(TableId(id));
                schema.validate()?;
                for column in &schema.columns {
                    if RESERVED_COLUMN_NAMES.contains(&column.name.as_str()) {
                        return Err(Error::InvalidSchema(format!(
                            "column name '{}' of table '{}' is reserved",
                            column.name, table.name
                        )));
                    }
                }
                Ok(schema)
            })
            .collect::<Result<_>>()?;
        Ok(Self { schemas, udfs })
    }

    fn get(&self, id: TableId) -> Option<&TableSchema> {
        self.schemas.get(id.0 as usize)
    }

    fn named(&self, name: &str) -> Option<&TableSchema> {
        self.schemas.iter().find(|table| table.name == name)
    }
}

impl RelationCatalog for Tables {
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
        Ok(self.named(name).map(|table| RelationTable {
            table_id: table.table_id,
            schema: table.clone(),
            indexes: Vec::new(),
        }))
    }

    fn relation_view(&self, _name: &str) -> Option<RelationView> {
        None
    }

    fn registered_view(&self, _id: ViewId) -> Option<u64> {
        None
    }

    /// The caller only declares what the query may read.
    fn read_access(&self, _name: &str) -> Result<Option<ReadAccess>> {
        Ok(None)
    }
}

impl TableStatsProvider for Tables {
    fn table_stats(&self, id: TableId) -> Option<TableStats> {
        self.get(id).map(view_table_stats)
    }
}

impl CircuitCatalog for Tables {
    fn lookup_table_schema(&self, id: TableId) -> Result<TableSchema> {
        (self.get(id).cloned()).ok_or_else(|| Error::TableNotFound(format!("table {}", id.0)))
    }

    fn lookup_view_info(&self, _name: &str) -> Option<ViewLookupInfo> {
        None
    }
}

/// Fails if `batch` does not have the columns of `table`. The names in `batch` do not matter.
fn check_columns(table: &TableSchema, batch: &RecordBatch) -> Result<()> {
    if batch.num_columns() != table.columns.len() {
        return Err(Error::InvalidSchema(format!(
            "rows of table '{}' have {} columns instead of {}",
            table.name,
            batch.num_columns(),
            table.columns.len()
        )));
    }
    for (values, column) in batch.columns().iter().zip(&table.columns) {
        let expected = column.data_type.to_arrow_type();
        if *values.data_type() != expected {
            return Err(Error::InvalidSchema(format!(
                "column '{}' of table '{}' has type {} instead of {expected}",
                column.name,
                table.name,
                values.data_type()
            )));
        }
        if !column.nullable && values.null_count() > 0 {
            return Err(Error::NotNullViolation {
                column: column.name.clone(),
            });
        }
    }
    Ok(())
}

/// Fails if `rows` is not a change of `table`.
fn check_change(table: &TableSchema, rows: &ExecBatch) -> Result<()> {
    check_columns(table, &rows.batch)?;
    // The fields of a batch are public, so its constructor may not have checked the weights.
    if let Some(weights) = &rows.weights
        && (weights.len() != rows.num_rows() || weights.null_count() > 0)
    {
        return Err(Error::InvalidSchema(format!(
            "a row of table '{}' has no weight",
            table.name
        )));
    }
    Ok(())
}

/// Checked SQL of a view. It needs no rows, and any number of views can be created from it.
#[derive(Debug)]
pub struct LocalQuery {
    tables: Arc<Tables>,
    parameters: Vec<DataType>,
    /// To plan it again with values. `None` if there are no parameters.
    query: Option<BoundQuery>,
    /// With parameters in the places of the values.
    plan: Plan,
    columns: Vec<ColumnMeta>,
    inputs: Vec<TableId>,
}

#[derive(Debug)]
struct Plan {
    graph: PlanGraph,
    meta: PlanMeta,
}

impl Plan {
    fn columns(&self) -> Vec<ColumnMeta> {
        let columns = self.graph.output_cols.iter().map(|&id| {
            let column = self.graph.col_info(id);
            ColumnMeta::new(column.name.clone(), column.data_type, column.nullable)
        });
        columns.collect()
    }
}

impl LocalQuery {
    /// Check a query over `tables`, where `params` are the types of `$1`, `$2` and so on, and
    /// `udfs` supplies optional host-provided scalar functions (NU-23). It fails for whatever a
    /// materialized view of `fdb` does not support, too.
    pub fn new(
        tables: &[LocalTable],
        params: &[DataType],
        sql: &str,
        udfs: Option<Arc<dyn UdfProvider>>,
    ) -> Result<Self> {
        let tables = Arc::new(Tables::declare(tables, udfs)?);
        stack::try_guarded(|| {
            let query = bind_parameterized_definition(&*tables, sql, params)?;
            let graph = view_graph(&query, None, &*tables, |_| Ok(()))?;
            let mode = ViewRefreshMode::Sync;
            let meta = check_parameterized_graph(&graph, &*tables, &*tables, mode)?;
            let mut inputs = BTreeSet::new();
            for id in graph.topological_order()? {
                if let RelNode::Scan { table_id, .. } = graph.node(id) {
                    inputs.insert(*table_id);
                }
            }
            let plan = Plan { graph, meta };
            Ok(Self {
                tables: Arc::clone(&tables),
                parameters: params.to_vec(),
                query: (!params.is_empty()).then_some(query),
                columns: plan.columns(),
                plan,
                inputs: inputs.into_iter().collect(),
            })
        })
    }

    fn check_values(&self, values: &[Value]) -> Result<()> {
        if values.len() != self.parameters.len() {
            return Err(Error::SqlPlan(format!(
                "the query has {} parameters, got {} values",
                self.parameters.len(),
                values.len()
            )));
        }
        for (number, (value, &expected)) in (1..).zip(values.iter().zip(&self.parameters)) {
            if value_data_type(value).is_some_and(|actual| actual != expected) {
                return Err(Error::SqlPlan(format!(
                    "parameter ${number} has type {} instead of {}",
                    value.type_name(),
                    expected.name()
                )));
            }
            // The elements of an array.
            value.validate_for_column(&ColumnDef::new(format!("${number}"), expected, true))?;
        }
        Ok(())
    }

    /// The plan with values in the places of the parameters. They come after binding, so they cannot
    /// change what the query means, but before the optimizer, which uses them like constants.
    fn plan_with(&self, query: &BoundQuery, values: &[Value]) -> Result<Plan> {
        let tables = &*self.tables;
        let graph = view_graph(query, Some(values), tables, |_| Ok(()))?;
        let meta = check_view_graph(&graph, tables, tables, ViewRefreshMode::Sync)?;
        let plan = Plan { graph, meta };
        if plan.columns() != self.columns {
            return Err(Error::InvalidSchema(
                "the values of the parameters changed the columns of a local query".into(),
            ));
        }
        Ok(plan)
    }

    /// The columns of the result. They do not depend on the values of parameters.
    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    /// Names of the tables that a view can read. A table whose rows cannot change the result is not
    /// among them, even if the query names it. With some values of parameters, a view reads fewer.
    pub fn inputs(&self) -> impl Iterator<Item = &str> {
        let tables = self.inputs.iter().filter_map(|&id| self.tables.get(id));
        tables.map(|table| table.name.as_str())
    }
}

impl Drop for LocalQuery {
    fn drop(&mut self) {
        // Subqueries can be nested deeper than the stack of a small thread allows.
        if let Some(query) = self.query.take() {
            stack::guarded(|| drop(query));
        }
    }
}

/// What a view may use.
#[derive(Debug, Clone)]
pub struct LocalLimits {
    /// For the contents of the view, the state of its joins and sums, and the work on a change, from
    /// 1 MiB to 4 GiB. **[`LocalView::create`] needs a multiple of the rows that it reads**, about
    /// three times their size, even if little of them stays, as in a sum. Reading a result needs a
    /// little more that does not count here, but never more than this again.
    pub memory_bytes: usize,
    /// Set it from another thread to end [`LocalView::create`] or [`LocalView::apply`] with
    /// [`Error::Cancelled`]. As long as it is set, both fail.
    pub cancel: Option<Arc<AtomicBool>>,
}

impl LocalLimits {
    pub fn memory(bytes: usize) -> Self {
        Self {
            memory_bytes: bytes,
            cancel: None,
        }
    }

    pub fn with_cancel(mut self, cancel: Arc<AtomicBool>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

/// The result of a [`LocalQuery`], kept up to date.
pub struct LocalView {
    tables: Arc<Tables>,
    columns: Vec<ColumnMeta>,
    circuit: DbspCircuit,
    pool: Arc<MemoryManager>,
    /// Pays for reading, so that a view whose memory is used up can still be shown.
    readers: Arc<MemoryManager>,
}

/// An app may create a view on one thread and use it on another.
const _: () = {
    const fn is_send<T: Send>() {}
    is_send::<LocalView>();
    is_send::<LocalQuery>();
    is_send::<LocalChanges>();
};

impl LocalView {
    /// Create a view over the present rows of its tables. `params` are the values of `$1`, `$2` and so
    /// on, each of its declared type or NULL. For each of the [inputs](LocalQuery::inputs) that the
    /// view needs, `rows` gets the name and passes all rows to the given function, in any number of
    /// batches with all columns of the table.
    pub fn create(
        query: &LocalQuery,
        params: &[Value],
        limits: LocalLimits,
        mut rows: impl FnMut(&str, &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()>,
    ) -> Result<Self> {
        if !IN_MEMORY_VIEW_LIMIT_RANGE.contains(&limits.memory_bytes) {
            return Err(Error::InvalidConfig(format!(
                "memory_bytes of a local view must be from {} to {}, got {}",
                IN_MEMORY_VIEW_LIMIT_RANGE.start(),
                IN_MEMORY_VIEW_LIMIT_RANGE.end(),
                limits.memory_bytes
            )));
        }
        query.check_values(params)?;
        // Nothing may spill, so there is no reason to signal that it should.
        let pool = || Arc::new(MemoryManager::new(limits.memory_bytes, 1.0));
        let (pool, readers) = (pool(), pool());
        let cancel = limits.cancel.unwrap_or_default();
        let factory = SpineFactory::ephemeral(
            Arc::clone(&pool),
            Arc::new(SpillManager::refusing(Arc::default(), Arc::clone(&pool))),
            limits.memory_bytes,
            DEFAULT_TARGET_BATCH_SIZE,
            None,
        )
        .with_cancellation(Arc::clone(&cancel));
        let tables = &query.tables;
        let circuit = working(&pool, &cancel, || {
            let with_values = (query.query.as_ref())
                .map(|bound| query.plan_with(bound, params))
                .transpose()?;
            let plan = with_values.as_ref().unwrap_or(&query.plan);
            let mut circuit = view_circuit(
                &plan.graph,
                &plan.meta,
                &**tables,
                ViewRefreshMode::Sync,
                std::iter::empty(),
                factory,
            )?;
            let load = |id, needed: &[usize], add: &mut dyn FnMut(RecordBatch) -> Result<()>| {
                let table = tables.get(id).expect("the query was checked with them");
                // The view must not go on without a batch, even if the caller ignores the error.
                let mut refused = None;
                let result = rows(&table.name, &mut |batch| {
                    let added = match &refused {
                        Some(_) => Ok(()),
                        None => check_columns(table, &batch)
                            .and_then(|()| Ok(batch.project(needed)?))
                            .and_then(&mut *add),
                    };
                    if let Err(error) = added {
                        refused = Some(error);
                    }
                    match &refused {
                        Some(error) => Err(Error::SqlExec(format!("rows were refused: {error}"))),
                        None => Ok(()),
                    }
                });
                refused.map_or(result, Err)
            };
            circuit.bootstrap_from_snapshot(load, &HashMap::new())?;
            Ok(circuit)
        })?;
        Ok(Self {
            tables: Arc::clone(tables),
            columns: query.columns.clone(),
            circuit,
            pool,
            readers,
        })
    }

    /// Apply changes of tables and return those of the result. A change has the name of a table and
    /// rows with weights: `1` for an added row, `-1` for a removed one. Without weights, all rows are
    /// added. Several changes of one table are added up.
    ///
    /// Changes of a declared table that the view does not read are checked and then ignored, so that
    /// all views of an app can get the same changes. A table that was not declared is an error.
    ///
    /// **After an error, the view is as it was before.** That includes
    /// [`Error::MemoryLimitExceeded`], which only comes if merging the state did not make enough
    /// room.
    pub fn apply(&mut self, changes: &[(&str, ExecBatch)]) -> Result<LocalChanges> {
        let mut deltas = HashMap::<TableId, Vec<ExecBatch>>::new();
        for (name, rows) in changes {
            let table = self.tables.named(name);
            let table = table.ok_or_else(|| Error::TableNotFound(name.to_string()))?;
            check_change(table, rows)?;
            if self.circuit.source_table_ids().contains(&table.table_id) {
                deltas.entry(table.table_id).or_default().push(rows.clone());
            }
        }
        // Spreads merging over several changes, as over the commits of a database.
        let _budget = CommitMergeBudget::start();
        let step = match self.prepare(&deltas) {
            Err(Error::MemoryLimitExceeded { .. }) => {
                // If this does not help, the next attempt says why.
                _ = self.merge();
                self.prepare(&deltas)?
            }
            step => step?,
        };
        let (delta, _retired) = self.circuit.apply_prepared(step);
        Ok(self.readable(delta, false))
    }

    /// Compute a step without changing anything.
    fn prepare(&self, deltas: &HashMap<TableId, Vec<ExecBatch>>) -> Result<PreparedCircuitStep> {
        let batches = |id: &TableId| deltas.get(id).map_or(&[][..], Vec::as_slice);
        working(&self.pool, self.circuit.cancellation(), || {
            self.circuit.prepare_step_from(&batches, &HashMap::new())
        })
    }

    /// Merge the state, which gives back the memory of removed rows. The contents stay the same, also
    /// if it fails halfway.
    fn merge(&mut self) -> Result<()> {
        let cancel = Arc::clone(self.circuit.cancellation());
        working(&self.pool, &cancel, || {
            self.circuit.flush_all_spines_to_disk(false)
        })
    }

    /// The contents at this moment, each row with the number of times that it occurs.
    pub fn rows(&self) -> LocalChanges {
        self.readable(self.circuit.snapshot_output(), true)
    }

    /// The columns of the result.
    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    /// What the view uses of [`LocalLimits::memory_bytes`] at the moment. It includes the
    /// [`LocalChanges`] and batches of this view that the caller still has.
    pub fn state_bytes(&self) -> usize {
        self.pool.used_bytes()
    }

    fn readable(&self, rows: SpineSnapshot, contents: bool) -> LocalChanges {
        LocalChanges {
            rows: rows.with_memory(&self.readers),
            contents,
        }
    }
}

/// Run `work` of a view on this thread. It pays for its stack from `pool` and ends early if `cancel`
/// is set.
fn working<T>(
    pool: &Arc<MemoryManager>,
    cancel: &Arc<AtomicBool>,
    work: impl FnOnce() -> Result<T>,
) -> Result<T> {
    stack::charging(Some(Arc::clone(pool)), || {
        // Many calls in `work` look at the free stack. If it is unknown, as on the main thread of a
        // process without `/proc`, each of them would map a segment. In this one it is known. If
        // there is enough already, nothing is mapped.
        stack::try_guarded(|| stop::polling(cancel, work))
    })
}

/// Rows of a result with their weights: the changes of one [`LocalView::apply`], or the contents of
/// the view. They do not change anymore, but as long as they or their batches exist, their memory
/// counts for the view.
#[derive(Debug, Clone)]
pub struct LocalChanges {
    rows: SpineSnapshot,
    /// Whether these are the contents of a view, where no row can occur less than zero times.
    contents: bool,
}

impl LocalChanges {
    /// Whether nothing changed, or the view has no rows.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.batches()?.next().transpose()?.is_none())
    }

    /// The rows in batches, each with weights that are not zero. No row occurs twice.
    pub fn batches(&self) -> Result<LocalBatches> {
        static NEVER: AtomicBool = AtomicBool::new(false);
        Ok(LocalBatches {
            rows: self.rows.scan_all(&NEVER)?,
            contents: self.contents,
        })
    }

    /// All rows with their weights.
    pub fn to_vec(&self) -> Result<Vec<(Vec<Value>, i64)>> {
        let mut rows = Vec::new();
        for batch in self.batches()? {
            let batch = batch?;
            let weights = batch.weights_slice();
            for row in 0..batch.num_rows() {
                let weight = weights.map_or(1, |weights| weights[row]);
                rows.push((extract_row_values(&batch.batch, row)?, weight));
            }
        }
        Ok(rows)
    }
}

/// See [`LocalChanges::batches`].
pub struct LocalBatches {
    rows: SpineScanIter<'static>,
    contents: bool,
}

impl Iterator for LocalBatches {
    type Item = Result<ExecBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.rows.next_payload_batch().transpose()?;
        Some(batch.and_then(|batch| {
            let weights = batch.weights_slice().unwrap_or_default();
            match weights.iter().find(|&&weight| weight < 0) {
                Some(weight) if self.contents => Err(Error::SqlExec(format!(
                    "a row of a local view occurs {weight} times: a change removed a row that did \
                     not exist"
                ))),
                _ => Ok(batch),
            }
        }))
    }
}

#[cfg(test)]
mod tests;
