# A crate for SQL, execution and views without storage

**Status:** decided on 2026-12-24, see [section 10](#10-decisions). All steps are implemented and checked, see [the results](../plans/crates_results.md). Where the code turned out differently, the text below was corrected on 2026-12-25. A throwaway copy of the code was cut along the lines below, compiled and measured ([appendix A](#appendix-a-the-trial)).
**Based on:** commit `0958c5a`.
**For:** [FI-13](frt_improvements.md#fi-13-dbsp-sql-and-execution-without-storage), step 1 of [FRT](../../frt/specs/frt_design_v1.md#94-where-dbsp-runs).

## 1. Summary

FRT wants to run views inside an app, on rows that the app already has. The app has no database, may not open files, and has little memory.

- **One new crate, `fdb-query`.** It contains the types, the error, SQL queries with their optimizer, execution, and the circuits of views. `fdb` keeps everything about stored data and uses `fdb-query`.
- **Six traits connect them.** Three existed already. `PlanCatalog` and `ExecResources` are small additions. The important new one is `TableAccess`, which gives a running query its tables.
- **A new type, `LocalView`,** runs a view without a database: create it from SQL and rows, apply Z-sets, read the changes.
- **Such a view never writes files.** If its memory is used up, the change is refused and the view stays as it was.
- **The code moves last.** First the dependencies are removed inside the present crate, step by step, with all tests running. Then one commit moves the files.

The trial shows that this works. A search over 10,000 rows is created in 1.5 ms, and a change of one row takes 4 to 65 µs, depending on the view.

## 2. Goals

1. An app can use `fdb-query` without the code for pages, transactions, the log, CDC and rights.
2. A view in the app has the same contents as the same query in fdb.
3. SQL can be checked without data, so that FRT can do it while an app is compiled.
4. fdb becomes neither slower nor different for its users. Paths such as `fdb::exec::ExecBatch` stay valid.

**Not goals:**

- A stable API for others. Both crates are in one repository and always have the same version.
- Saving a `LocalView`, or continuing it after a restart. The app creates it again.
- Users and rights in the app. It only gets rows that it may see.
- `INSERT`, `UPDATE`, DDL and triggers without storage.
- Other platforms, such as WebAssembly. Not examined.

## 3. Crates

| Crate | Folder | Contains | Depends on |
| --- | --- | --- | --- |
| `fdb-query` | `crates/fdb-query` | Types, error, SQL queries, optimizer, execution, circuits, `LocalView` | Arrow, `sqlparser`, `stacker`, `getrandom` |
| `fdb` | the root, as today | Storage, transactions, WAL, CDC, indexes, rights, ingestion, statements, sessions, stored views, all programs | `fdb-query`, Arrow, `sqlparser`, `libc` |

### Why only one new crate

SQL, execution and circuits use each other in both directions. Expressions are defined in `src/sql` and evaluated in `src/exec`. The planner in `src/sql` creates pipelines from `src/exec`. Recursive queries in `src/exec` use operators from `src/dbsp`, which use the joins and the spill layer of `src/exec`. Separate crates would first need these cycles removed, and FRT would still use all of them. If somebody needs only a part later, `fdb-query` can be split without changing `fdb`.

### What goes where

| Today | To `fdb-query` | Stays in `fdb` |
| --- | --- | --- |
| `types.rs`, `error.rs`, `checksum.rs`, `stack.rs`, `private_fs.rs` | All. `error.rs` takes `RowConflict` and `ConflictKind` along, `types.rs` takes `StatementKind` | |
| `index/` | `key.rs`, the order-preserving encoding of keys | The trees |
| `cdc/` | From `codec.rs`: `EncodedKeys` and the columnar block, which run files use too | Log, slots, subscriptions |
| `exec/` | Batches, expressions, the spill layer, all operators, pool, scheduler | From `mod.rs`: the cursors over PAX pages. From `pipeline/`: `PaxMorselSource`, `IndexScanSource`, `join/inlj.rs`. The tests of `profile.rs`. Its probes move, because tests of the operators use them |
| `dbsp/` | `circuit/`, `ops/`, `zset.rs`, `operator.rs`, `retire.rs` | `view.rs`, `checkpoint.rs`, `step.rs`, `usage.rs` |
| `sql/binder/` | Queries: `query`, `scope`, `expr`, `aggregate`, `window`, `row`, `budget`, and parts of `hir`, `preprocess` and `catalog` | Everything that binds other statements, `ordinary.rs`, `rights.rs` |
| `sql/ir/`, `sql/opt/`, `sql/expr.rs`, `sql/types.rs`, `sql/settings.rs` | All, except the statistics that read a database | From `opt/stats.rs`: the implementations for `Database` and `SessionCatalog` |
| `sql/planner.rs` | From a plan graph to a `PipelinePlan`, about 2,600 of 5,080 lines | Statements, prepared statements, reading by key |
| All others | | All |

Small types move with their users: `ViewRefreshMode` from `page/meta.rs` and `RowIdBounds` from `planner.rs`.

This makes `fdb-query` the larger crate, with about 136,000 lines. `fdb` keeps about 81,000, both without separate test files.

### Error stays one type

`Error` moves as a whole, also with variants that only storage uses. Several places in fdb list all variants without a wildcard, for example to decide [which errors evict a view](frt_improvements.md#fi-1-a-failing-view-must-not-stop-commits). With two error types, the compiler could no longer check that such a list is complete.

### Names for users

`fdb` exports the modules of `fdb-query` again. Modules with contents in both crates do it like this:

```rust
// src/exec/mod.rs
pub use fdb_query::exec::*;
mod cursor;
pub use cursor::{PaxRangeCursor, /* ... */};
```

### Visibility

`pub(crate)` ends at the crate. Up to 384 names that `fdb` uses must become `pub`. That is an upper bound, because names were only compared as text. They get `#[doc(hidden)]`, and the crate's documentation says that only `fdb_query::local`, `types`, `error` and `ExecBatch` are meant for others.

Two types have inherent methods in files that stay: `TableSchema` in `cdc/subscription.rs` and `BoundQuery` in `binder/ordinary.rs`. Rust does not allow this across crates, so these become functions.

## 4. How queries get their tables

| Trait | Used for | Answers | State |
| --- | --- | --- | --- |
| `RelationCatalog` | Binding | What is `tasks`? | Exists, two leaks |
| `TableStatsProvider` | Optimizing | How many rows, how many values? | Exists |
| `PlanCatalog` | Planning | Which indexes and columns are there? | New, small |
| `CircuitCatalog` | Building circuits | Which columns does a table or view have? | Exists |
| `TableAccess` | Running a query | The rows | New |
| `ExecResources` | Running a query | Which memory, spill manager and helper threads? | New, small |

### Binding: `RelationCatalog`

Binding a query uses only this trait today. Two methods let the database through, and both change:

- **`ordinary_database()` goes away.** It is used to replace an ordinary view by its definition, and by `registered_view`. Instead, the catalog returns the definition and a catalog to bind it with. In fdb that is `OrdinaryCatalog`, which knows the rights of the creator. The limits for nested views stay in the binder, which checks them before it asks for that catalog. The conversion of errors to `RightsChanged` stays in fdb, as a method of the catalog.
- **`ReadAccess` becomes plain data:** the visible columns and the condition as `Arc<MirExpr>`. Today it holds an `Arc<Right>`. fdb creates it from the right and collects the stamps for prepared statements itself.

**A mistake here would show hidden rows.** The test suites for permissions must therefore pass without changes.

### Planning: `PlanCatalog`

The planner needs a little more than statistics. A small trait on top provides it:

```rust
pub trait PlanCatalog: TableStatsProvider {
    fn table_schema(&self, id: TableId) -> Result<TableSchema>;
    fn list_indexes(&self, id: TableId) -> Result<Vec<IndexDef>> { Ok(Vec::new()) }
    fn view_columns(&self, name: &str, registration_id: u64) -> Option<Vec<ColumnMeta>> { None }
}
```

### Running: `TableAccess`

`ExecContext` contains `Option<&Database>` and `Option<&OwnedTransaction>` today. One field, `Option<&dyn TableAccess>`, replaces both, and its methods `db()` and `txn()` go away. An implementation stands for one statement at one snapshot. The other things that the context takes from a database come through `ExecResources`, so `ExecContext::new(&db, &txn, …)` still compiles.

```rust
pub trait TableAccess: TableStatsProvider + Any + Send + Sync {
    /// Rows of a table. `true` if the source has also applied `scan.output`.
    fn scan(&self, scan: &TableScan<'_>, ctx: &ExecContext<'_>) -> Result<(BoxedSource, bool)>;
    /// Contents of a materialized view.
    fn view(&self, name: &str, registration_id: u64) -> Result<SpineSnapshot>;
    fn index_scan(&self, scan: &IndexScan<'_>, ctx: &ExecContext<'_>) -> Result<BoxedSource>;
    fn index_join(&self, join: &IndexJoin<'_>, ctx: &ExecContext<'_>) -> Result<BoxedOp>;
}
```

`TableScan` has the table, columns, `RowId` range, filters, `LIMIT` hint, and the projection that follows. fdb needs that projection to copy fewer columns, as today.

- **A source cannot borrow the transaction,** because a stream lives longer than one context. It gets the tables again from the context of each call. `Any` lets it find its own type there.
- **Large steps, not small ones.** The trait returns a whole source or operator, never single rows or batches. So there is one virtual call per scan. `BoxedSource` and `BoxedOp` are used today already.
- **The source applies the filters.** fdb evaluates them on the pages. A source in memory can use `VecExpr` for it.
- **Only four places change:** the construction of sources and operators in `pipeline/plan.rs`, `SpineScanSource`, and the estimate in `pipeline/recursive.rs`.
- **Plans without indexes never ask for them,** so both index methods have a default that returns `Unsupported`.

## 5. A view without a database

### API

An app needs the module `fdb_query::local`, together with `types`, `error` and `ExecBatch`.

```rust
/// Checked SQL. Needs no rows.
impl LocalQuery {
    pub fn new(tables: &[LocalTable], params: &[DataType], sql: &str) -> Result<Self>;
    pub fn columns(&self) -> &[ColumnMeta];
    /// Names of the tables it reads.
    pub fn inputs(&self) -> impl Iterator<Item = &str>;
}

impl LocalView {
    /// `rows` passes the present rows of one table to the given function.
    pub fn create(
        query: &LocalQuery,
        params: &[Value],
        limits: LocalLimits,
        rows: impl FnMut(&str, &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()>,
    ) -> Result<Self>;

    /// Apply changes and return those of the result.
    pub fn apply(&mut self, changes: &[(&str, ExecBatch)]) -> Result<LocalChanges>;
    pub fn rows(&self) -> LocalChanges;
    pub fn state_bytes(&self) -> usize;
}
```

`LocalTable` is a name with columns. `LocalLimits` contains `memory_bytes` and an optional `Arc<AtomicBool>` to cancel. `LocalChanges` provides batches with weights: `+1` for an added row, `-1` for a removed one.

### Example

This becomes `crates/fdb-query/examples/local_view.rs`. It compiled and ran in the trial like this, over a simple version of the API.

```rust
use arrow_array::RecordBatch;
use fdb_query::error::Result;
use fdb_query::exec::batch::ExecBatch;
use fdb_query::local::{LocalLimits, LocalQuery, LocalTable, LocalView};
use fdb_query::types::{ColumnDef, DataType, Value};

fn main() -> Result<()> {
    let tasks = LocalTable::new(
        "tasks",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("title", DataType::VarChar, false),
        ],
    );
    let rows = |rows: &[(i64, &str)]| -> Result<RecordBatch> {
        tasks.batch(rows.iter().map(|&(id, title)| vec![Value::Int64(id), Value::VarChar(title.into())]))
    };

    let sql = "SELECT id, title FROM tasks WHERE title ILIKE '%' || $1 || '%'";
    let query = LocalQuery::new(&[tasks.clone()], &[DataType::VarChar], sql)?;

    let first = rows(&[(1, "split fdb"), (2, "lunch")])?;
    let mut found = LocalView::create(
        &query,
        &[Value::VarChar("fdb".into())],
        LocalLimits::memory(1 << 20),
        |_table, add| add(first.clone()),
    )?;
    assert_eq!(found.rows().to_vec()?, [(vec![Value::Int64(1), Value::VarChar("split fdb".into())], 1)]);

    // Task 1 is done, task 3 is new.
    let delta = ExecBatch::with_weights(rows(&[(1, "split fdb"), (3, "FDB spec")])?, vec![-1, 1].into())?;
    let changes = found.apply(&[("tasks", delta)])?;
    assert_eq!(
        changes.to_vec()?,
        [
            (vec![Value::Int64(1), Value::VarChar("split fdb".into())], -1),
            (vec![Value::Int64(3), Value::VarChar("FDB spec".into())], 1),
        ]
    );
    Ok(())
}
```

### Rules

- **The same path as in fdb.** Bind, optimize, check, build the circuit, load the first rows, apply steps. `LocalView` adds no operators of its own. Only the choice of access paths and the join of more than two tables at once are switched off, as they are for views.
- **What a view cannot do, a `LocalView` cannot do.** `_row_id` does not exist here either.
- **An error changes nothing.** `apply` first computes the whole step and then installs it. After an error, for example a division by zero, the next `apply` works as if the failed one had not happened. The trial confirms this. But the view now misses a change, so the caller has to create it again before it shows new data.
- **Several views of one frame.** Apply the same changes to all of them, and draw only once all are done. If one fails, the others are still correct.
- **A view over a view.** The changes of one view are the input of the next, which declares it as a table. No special support is needed, as the trial shows.
- **The caller is responsible for correct changes.** A view does not know whether a removed row existed. If the caller removes one that did not, the result contains a row with a negative weight. `rows()` returns an error then, instead of hiding the bug.
- **Results have no order,** as everywhere with views. The app sorts by the key and order columns that it declares.
- **No threads.** All work happens on the calling thread. `LocalView` is `Send`, and a test makes sure of it.

### Parameters

Views accept no `$1`. `LocalQuery` therefore handles parameters itself:

- **`create` puts the values into the bound query,** as if they had been written there with a `CAST` to the declared type. The bound query is kept, so nothing is parsed again, and a value cannot change what the query means.
- **`new` checks the query with the declared types only.** For this, a bound parameter has an optional type. It also finds types that cannot fit, such as `name = $1` with a number, which fdb only finds in the first row.
- **A new value means a new view.** The app keeps drawing the old one until the new one is ready.

For 10,000 rows, a new value costs this much:

| View | Create the view | Run it once as a query |
| --- | --- | --- |
| Search in the title, 695 results | 1.5–1.7 ms | 0.9–1.0 ms |
| One list of 50 | 0.4–0.5 ms | 0.2 ms |
| Sums per list | 5–6 ms | 0.3 ms |
| First 50 by position | 11–12 ms | 1.0–1.2 ms |
| Join with 50 lists, 5,015 results | 11–12 ms | 0.6 ms |

Typing in a search field is no problem at 60 frames per second. For joins and `LIMIT`, a frame of 16.7 ms becomes tight. The app could then first show the result of the ordinary query and create the view later. `fdb-query` contains everything for that, but `LocalView` does not do it at first.

### Checking SQL at compile time

`LocalQuery::new` needs only the declared tables and takes about 0.05 to 0.1 ms. FRT's macro `local_view!` can call it while the app is compiled, report the error at the SQL text, and compare the columns with the declared row type. Its crate for macros then depends on `fdb-query`, which costs build time once.

## 6. Memory and files

| | View in the app | fdb |
| --- | --- | --- |
| Memory | A pool of its own with `memory_bytes`, for contents, joins, sums and the work on a step | As today |
| Pool used up | `Error::MemoryLimitExceeded`, the view stays as it was | Spills, or evicts an in-memory view |
| Files | None | As today |

**No files** is not new code. In-memory views already use a `SpillManager` that refuses to write. A `LocalView` has it from the beginning, also while loading the first rows.

**Creating needs more memory than running,** about three times as much for most views. 100,000 rows of a joined view need 21 MiB, and 59 MiB while it is created. So choose the limit for creating.

**The spill layer moves too,** because sorts, joins and spines are built on it. Three dependencies on fdb are removed:

| Dependency | Solution |
| --- | --- |
| `DiskUsage` counts temporary files against `max_database_bytes` | A trait `SpillAccounting`, which is asked before files grow, separately for temporary files and for those that are kept, such as checkpoints of views. fdb implements it. Without one, nothing is counted |
| `Reserve` is handed to helper threads, so that they may use the reserve too | The pool gets a function from fdb that carries such state over to its threads |
| `private_fs` creates files that only the owner can read | Moves to `fdb-query`, and fdb uses it from there |

**The code that opens files is still part of the app,** but never runs. FI-13 hoped to leave it out. A Cargo feature could do that, but it would cut through the spill layer, and the version without it would need its own test run. The sandbox forbids files anyway.

### In a sandbox

The trial ran with `bwrap`, without `/proc`, network or writable folders, and gave the same results. It starts no threads and opens no files of its own.

There is one exception: on the main thread, the C library reads `/proc/self/maps` to find the end of the stack. If that fails, `stack.rs` allocates a new stack segment more often. **In the trial, creating a view became 0.1 to 0.5 ms slower.** `LocalView` therefore continues on one segment for a whole `create` or `apply` if the free stack is unknown or small. On other threads the C library knows the answer without the file, which was not measured.

## 7. Settings for a host that runs apps

This is about the store, not the app. fdb has these protections, and **all are off by default**. A host that runs SQL of apps needs all of them:

| Setting | Without it, one app can |
| --- | --- |
| `SqlSession::set_allowed` | End transactions of the host, or change the schema |
| `exec.user_views_in_memory_only` | Make the commits of everybody fail with a durable view |
| `exec.in_memory_view_default_limit_step_ms` | Hold up every commit with one slow view |
| `exec.in_memory_view_user_limit_step_ms` | Do the same with many fast ones |
| `exec.in_memory_view_user_budget_bytes` | Take the memory for views away from the others |
| `max_database_bytes` | Fill the disk |

`max_database_bytes` applies to the whole database. If apps share one, the host has to count per app itself. The split does not change any of this. A function that sets all of them together would be useful, but belongs in a proposal of its own.

## 8. Order of the work

Steps 1 to 5 change dependencies inside the present crate. After each, all tests pass and the state can be committed.

| # | Step | Done when |
| --- | --- | --- |
| 1 | **Move small things down.** Split `cdc/codec.rs`, `opt/stats.rs` and the cursors out of `exec/mod.rs`. Move `RowConflict`, `ConflictKind`, `StatementKind`, `ViewRefreshMode`, `RowIdBounds`. Add `tests/layer_tests.rs`: it has the list of files that will move, and fails if one names a module that stays | The test runs, with a list of the exceptions that are left |
| 2 | **Binding.** Separate queries from other statements in `hir`, `preprocess`, `scope` and `kind`. Remove `ordinary_database()`, make `ReadAccess` plain data | No exceptions in `sql/binder`. The permission suites pass unchanged |
| 3 | **Planning.** Split `planner.rs`, add `PlanCatalog` | No exceptions in `sql` |
| 4 | **Running.** Add `TableAccess`, move the three storage operators | No exceptions in `exec/pipeline`. `pax-bench` and `live-view-bench` are not slower |
| 5 | **Spilling and tests.** `SpillAccounting`, helper threads, test hooks | No exceptions at all |
| 6 | **Move the files.** One commit with only moved files, `use` lines, visibility, `Cargo.toml`, and paths in the documentation | All tests pass, with the same number of tests as before |
| 7 | **`LocalView`** with parameters and the example | [Section 9](#9-done-when) |

**The test in step 1 matters most.** It shows progress, and keeps new code from adding dependencies again while the work is going on.

**Step 6 blocks other work,** since nearly every open change conflicts with it. Do it when no other branch is open. FRT needs steps 1 to 7, but `LocalView` can be written after step 5 already, inside `fdb`, if FRT wants to begin earlier.

### Things to watch

- **`cargo test` at the root would skip the new crate.** Set `default-members` to both, so that the commands in `AGENTS.md` stay correct.
- **Test hooks do not cross crates.** `#[cfg(test)]` is off in `fdb-query` while `fdb` is tested. Up to 19 hooks, such as `refuse_nth_admission`, are used from both. They go behind a feature `test-hooks`, which only `dev-dependencies` switch on.
- **Tests that open a database** move to `fdb`. They are in `exec/mod.rs`, `pipeline/scan.rs`, `pipeline/recursive.rs`, `join/tests.rs`, `read_sweep_tests.rs` and `opt/stats.rs`.
- **The allocator that counts for tests** is needed by the unit tests of both crates.
- **`tests/file_mode_tests.rs` searches `src/`** for code that creates files, and must search the new folder as well. Otherwise it passes without checking the spill layer.
- **About 900 paths in `docs/`, `README.md` and `AGENTS.md`** name moved files. A script can change them. Leave old plans and results alone.
- **Speed across crates.** The release profile uses thin LTO, which also inlines across crates. Builds without LTO can become slower, so compare benchmarks with the release profile.

## 9. Done when

1. The example from [section 5](#example) compiles in `fdb-query` and runs. `cargo tree -p fdb-query` does not contain `fdb`.
2. **A view in the app equals the same query in fdb.** A test with random rows and changes compares, after every step, the `LocalView`, the view in fdb and the ordinary query. It covers filters, joins, sums, `LIMIT`, `DISTINCT`, windows, recursion, `NULL` and parameters.
3. For each parameter type, a value passed as `$1` gives the same result as in fdb.
4. After a refused or failed `apply`, the view has the same contents as before, and the next step is correct. This is tested at every point where memory can be refused.
5. A test runs a `LocalView` in a process that may not open files or start threads.
6. A wrong column name is an error of `LocalQuery::new`, without any rows.
7. A step of one row on 10,000 rows takes less than 1 ms, and creating a search less than 5 ms.
8. `pax-bench`, `live-view-bench` and `rights-bench` are within 3% of the state before, or within their own variation if that is larger.
9. All tests that existed before still exist and pass.

## 10. Decisions

All five are determined, as recommended, and implemented. [The plan](../plans/crates_plan.md#2-decisions) has seven more, P1 to P7.

| # | Decision | Determined | Rejected alternative |
| --- | --- | --- | --- |
| C1 | Number of crates | One new crate | Three, for SQL, execution and DBSP. Needs the cycles removed first and gives FRT nothing |
| C2 | Ordinary queries in `fdb-query` | Yes. The scan has to be separated from storage anyway, and they are up to 20 times faster than creating a view | Only views. Then about 7,000 lines less, but the planner must be separated from recursion |
| C3 | Code for files in the app | Stays in, never runs | A Cargo feature, see [section 6](#6-memory-and-files) |
| C4 | Internal names | `pub` and `#[doc(hidden)]` | A designed API between the crates. More work, and nobody else uses it |
| C5 | Parameters | Put in as values after binding | Parameters inside circuits. Would allow changing a value without a new view, but touches every operator |

## 11. Risks

- **Rights.** Step 2 changes how they reach the binder. This is the only step where a mistake could show data to the wrong user, so it deserves its own review.
- **Differences between `$1` and a value.** A value has a type while binding, a parameter in fdb does not. This could change the type of a result, for example in a `UNION`. Item 3 of [section 9](#9-done-when) checks it.
- **Size.** The small test program has 14.7 MB without symbols, with everything it uses from Arrow. Each app carries that unless FRT shares the library.
- **Hostile rows.** An app only harms itself with its own views. But the library also reads batches from shared memory, and those must be checked before. That is FRT's task.

## Appendix A: The trial

On 2026-12-24, VM with 8 cores of an i7-1165G7, local ext4. The copy was made from `0958c5a` and deleted afterwards.

**Compiling.** After removing the modules that stay, the first `cargo check` had 74 errors, nearly all where the binder handles other statements. About 20 of the remaining files needed changes. All circuits, operators of views, expressions, aggregates, sorts, windows and spines compiled unchanged, except for one line in `circuit/lower.rs`.

**Correctness.** In a second copy with planner and `TableAccess`, eight queries over 3,000 rows gave the same rows as the `LocalView`: filter, sums, outer join, `LIMIT` with `OFFSET`, window, `IN` with a subquery, recursion, and `DISTINCT` over a join. So did the six in [section 5](#parameters). The example, a view over the changes of another view, and errors for a wrong column, a full pool and a division by zero behaved as described.

**Views without a database.** Release build without LTO, one thread, 2,000 random changes of one row each. Two runs, the slower is shown. "State" is the memory that remains, "highest" includes creating. At the end, each view equalled a newly created one.

| View | Rows | Create | Step, median | Step, p99 | Step, max | State | Highest |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Filter | 10,000 | 1.8 ms | 4 µs | 48 µs | 0.4 ms | 0.3 MiB | 0.7 MiB |
| Copy of the table | 10,000 | 4.7 ms | 13 µs | 53 µs | 0.3 ms | 1.5 MiB | 3.5 MiB |
| Sums | 10,000 | 5.8 ms | 50 µs | 80 µs | 0.2 ms | 0.04 MiB | 1.6 MiB |
| Join | 10,000 | 21.6 ms | 62 µs | 150 µs | 0.7 ms | 2.8 MiB | 5.9 MiB |
| `LIMIT` | 10,000 | 10.2 ms | 21 µs | 156 µs | 0.4 ms | 1.5 MiB | 3.4 MiB |
| Filter | 100,000 | 25 ms | 4 µs | 45 µs | 0.1 ms | 2.4 MiB | 7.7 MiB |
| Copy of the table | 100,000 | 61 ms | 13 µs | 53 µs | 0.3 ms | 11.3 MiB | 35.6 MiB |
| Sums | 100,000 | 51 ms | 50 µs | 84 µs | 0.1 ms | 0.04 MiB | 10.5 MiB |
| Join | 100,000 | 221 ms | 61 µs | 149 µs | 0.7 ms | 21.2 MiB | 59.3 MiB |
| `LIMIT` | 100,000 | 122 ms | 20 µs | 64 µs | 0.3 ms | 11.4 MiB | 34.1 MiB |

**Parameters** in [section 5](#parameters) are medians of 101 repetitions, two runs, one thread, without LTO.

**Not examined:**

- How ordinary views and `ReadAccess` look after the change. The trial left them out.
- Scans of fdb through `TableAccess`, and so the effect on fdb's own speed.
- The test suites. The trial removed or skipped them.
- Typed parameters, and work on other threads.
