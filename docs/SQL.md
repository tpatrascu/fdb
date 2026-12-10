# SQL Engine & Interactive CLI (`fdb-sql`)

`fdb` includes a **100% synchronous, OLTP-first SQL engine** ([`src/sql/`](../src/sql/)) built on [`sqlparser`](https://crates.io/crates/sqlparser) (`0.64`, `PostgreSqlDialect`) with zero async runtime overhead (`no tokio`), microsecond OLTP fast paths, prepared statement plan caching, vectorized Apache Arrow PAX scan pushdown, MVCC transactions, and native SQL compilation into live DBSP materialized views.

---

## 1. Design Rationale: Why a Custom Synchronous Engine on `sqlparser`?

Because `fdb` is an **OLTP-first HTAP storage engine** (~1.4 µs point reads, ~3.5 µs MVCC updates on 32 KiB pages, synchronous `std::sync` buffer pool and WAL), routing every query through an OLAP-oriented async engine like Apache DataFusion introduces significant OLTP downsides:
- **Planning & batching overhead:** 200 µs–1+ ms per query (100×–1,000× slower than `fdb`'s point primitives) plus pointless `VALUES -> Arrow RecordBatch -> Vec<Value>` round-trips on single-row inserts.
- **Async/blocking impedance mismatch:** Running synchronous `pread`/`pwrite`/`fdatasync` inside a Tokio executor risks stalling worker threads, while `spawn_blocking` adds thread-hop latency to microsecond operations.
- **OLTP semantics & future indexes:** Prepared physical plan caching, `RETURNING`, `BEGIN`/`COMMIT`/`ROLLBACK` MVCC snapshot management, and future B+ tree secondary index scans / index nested-loop joins fit naturally into a synchronous planner tailored directly to `fdb`.

Using `sqlparser` alone adds only a tiny pure-Rust dependency footprint while retaining full control over OLTP fast paths, Arrow PAX scan pushdown, and DBSP view compilation.

---

## 2. Compilation & Execution Pipeline

A statement passes through four distinct stages: a semantic **binder** producing a typed HIR, a
**lowering** pass producing the logical `PlanGraph` IR, a **stratified optimizer** rewriting that
graph, and a **target lowering** pass producing either an OLTP fast path or a vectorized
`PipelinePlan` for the morsel-driven executor.

```mermaid
flowchart TB
    SQL["SQL String + Optional Positional Params ($1, $2, ...)"] --> PARSE["sqlparser 0.64 (PostgreSqlDialect)\nsrc/sql/binder.rs"]
    PARSE --> BIND["Semantic Binder -> HIR (src/sql/binder.rs)\nCatalog & view lookup, alias/scope resolution,\ntype inference, system column handling"]
    BIND --> IR["Logical IR Lowering (src/sql/ir/lower.rs)\nlower_query -> PlanGraph; subqueries become Apply nodes;\nvalidated by src/sql/ir/validate.rs"]
    IR --> OPT["Stratified Optimizer (src/sql/opt/)\n1. simplify + decorrelate  2. fixed-point rewrites\n3. join ordering  4. access-path extraction"]
    OPT --> PLAN["Target Lowering (src/sql/planner.rs)\nOLTP fast-path selection, else PipelinePlan construction"]

    PLAN -- "PreparedStatement\n(cached PhysicalPlan + schema stamps)" --> EXEC["Synchronous Executor (src/sql/executor.rs)\nAutocommit or explicit BEGIN..COMMIT"]

    subgraph FastPaths["OLTP Fast Paths (Zero Arrow Overhead)"]
        PG["PointGet (_row_id = expr)\n-> OwnedTransaction::get_projected()"]
        PU["PointUpdate / PointDelete\n-> OwnedTransaction::update() / delete()"]
        VI["ValuesInsert\n-> OwnedTransaction::insert()"]
    end

    subgraph Pipe["Morsel-Driven Vectorized Pipeline (src/exec/pipeline/)"]
        SRC["SourceDesc: PaxScan / IndexScan / Values / ViewScan\nStreaming leaf scan + projection +\nColumnPredicate + RowId range + LIMIT stop"]
        OPS["OpDesc: Filter / Project / LimitOffset /\nHashJoinProbe / NestedLoopJoinProbe / IndexNestedLoopJoin"]
        SNK["SinkDesc: HashJoinBuild / NestedLoopJoinBuild /\nHashAggregate / Distinct / Sort / TopK / Window / CteSpool"]
        SPILL["Bounded memory + spill (src/exec/spill/)\nMemoryManager, SpillManager, .run files, MergeCursor"]
        SRC --> OPS --> SNK
        SNK -.-> SPILL
    end

    subgraph DDLViews["DDL, Transactions & Live DBSP Views"]
        TXN["BEGIN / COMMIT / ROLLBACK"]
        DDL["CREATE / ALTER / DROP TABLE, CREATE / DROP INDEX\nSHOW TABLES / SHOW INDEXES / DESCRIBE / VACUUM / CHECKPOINT"]
        MV["CREATE / DROP MATERIALIZED VIEW (src/sql/views.rs)\n-> DistinctView / GroupByView / JoinView"]
    end

    EXEC --> FastPaths
    EXEC --> Pipe
    EXEC --> DDLViews
```

`PhysicalPlan` ([`src/sql/planner.rs`](../src/sql/planner.rs)) holds the OLTP fast paths, the DDL
and transaction-control statements, and a single catch-all `Query { plan: Box<PipelinePlan> }`.
Relational operators are no longer `PhysicalPlan` variants: they are `SourceDesc` / `OpDesc` /
`SinkDesc` descriptors in [`src/exec/pipeline/plan.rs`](../src/exec/pipeline/plan.rs), scheduled
across worker threads by [`src/exec/pipeline/scheduler.rs`](../src/exec/pipeline/scheduler.rs).

### Module Breakdown

| Module | Responsibility |
| :--- | :--- |
| [`src/sql/mod.rs`](../src/sql/mod.rs) | Public `SqlSession`, `SqlResult`, `SqlBatchStream`, `CancelToken`, `PreparedStatement` validation, and ASCII table formatting (`format_ascii_table`) |
| [`src/sql/types.rs`](../src/sql/types.rs) | SQL type mapping, identifier normalization, numeric promotion, runtime coercions, pure-Rust ISO-8601 `TIMESTAMP` parsing/formatting, and batch-level Arrow `RecordBatch` extraction |
| [`src/sql/expr.rs`](../src/sql/expr.rs), [`src/sql/expr/like.rs`](../src/sql/expr/like.rs) | Typed `BoundExpr`, strict SQL 3-valued NULL evaluator, scalar functions, linear-time `LIKE`/`ILIKE` matcher, and `ColumnPredicate` pushdown translator |
| [`src/sql/binder.rs`](../src/sql/binder.rs) | `sqlparser` front-end, semicolon splitter (`parse_sql_statements`), multi-table `Scope` resolution, aggregate/window/`HAVING`/`ORDER BY`/`RETURNING` binding, CTE and subquery binding |
| [`src/sql/ir/`](../src/sql/ir/) | Logical `PlanGraph` IR (`mod.rs`), HIR -> IR lowering including `Apply` construction for correlated subqueries (`lower.rs`), and structural/type validation (`validate.rs`) |
| [`src/sql/opt/`](../src/sql/opt/) | Stratified optimizer: `decorrelate.rs`, `rewrite.rs`, `join_order.rs`, `access_path.rs`, and `stats.rs` (`TableStatsProvider`) — see [§4](#4-optimizer-oltp-fast-paths-pushdown--prepared-statements) |
| [`src/sql/planner.rs`](../src/sql/planner.rs) | OLTP fast-path selection, `PipelinePlan` construction, minimal projection, `RowId` range extraction, and tree-formatted `EXPLAIN` / `EXPLAIN LOGICAL` |
| [`src/sql/executor.rs`](../src/sql/executor.rs) | Synchronous execution over `OwnedTransaction`, Halloween-safe `UPDATE`/`DELETE`, streaming and cancellable result delivery |
| [`src/exec/pipeline/`](../src/exec/pipeline/) | Push-based `Source -> Op* -> Sink` operators (`scan.rs`, `join.rs`, `agg.rs`, `sort.rs`, `window.rs`, `spool.rs`) and the worker scheduler (`scheduler.rs`) |
| [`src/exec/vec_expr.rs`](../src/exec/vec_expr.rs) | Vectorized expression evaluation over `ExecBatch` columns |
| [`src/exec/spill/`](../src/exec/spill/) | `MemoryManager` reservations, `SpillManager`, `.run`/`.spine` sorted runs, k-way `MergeCursor`, radix hash partitioning |
| [`src/sql/views.rs`](../src/sql/views.rs) | Compiles `CREATE MATERIALIZED VIEW` into live DBSP views and exposes registered views as queryable SQL relations |
| [`src/bin/fdb-sql.rs`](../src/bin/fdb-sql.rs) | Interactive CLI REPL and `-c` / stdin script runner |

---

## 3. Supported SQL Surface

### 3.1 Data Types & Aliases

| `fdb::DataType` | Accepted SQL Type Names | Notes |
| :--- | :--- | :--- |
| `Bool` | `BOOL`, `BOOLEAN` | 1-bit packed on PAX leaf |
| `Int32` | `INT`, `INTEGER`, `INT4`, `INT32`, `SMALLINT`, `INT2`, `TINYINT` | Checked overflow in arithmetic |
| `Int64` | `BIGINT`, `INT8`, `INT64` | Default type for integer literals |
| `UInt64` | `UINT64`, `UBIGINT`, `U64`, `BIGINT UNSIGNED`, `INT8 UNSIGNED` | Matches `_row_id` type |
| `Float32` | `FLOAT`, `REAL`, `FLOAT4`, `FLOAT32` | IEEE-754 `total_cmp` everywhere: comparisons, sort/group, DBSP keys, scan pushdown and index keys. `-0.0 < +0.0`, and NaN orders after `+inf` by bit pattern, so `-0.0 = +0.0` is **false** and a `UNIQUE` index accepts both zeros |
| `Float64` | `DOUBLE`, `DOUBLE PRECISION`, `FLOAT8`, `FLOAT64` | Default type for float literals |
| `Timestamp` | `TIMESTAMP`, `DATETIME` | Microseconds since Unix epoch; parses ISO-8601 strings (`'2026-05-01 12:30:00[.ffffff][Z]'`) or raw `i64` µs |
| `VarChar` | `VARCHAR`, `TEXT`, `STRING`, `CHAR`, `CHARACTER VARYING`, `NVARCHAR` | 16-byte Arrow `Utf8View` storage |
| `VarBytes` | `VARBINARY`, `BINARY`, `BYTEA`, `BLOB`, `BYTES`, `VARBYTES` | 16-byte Arrow `BinaryView` storage; supports hex literals `X'deadbeef'` |

### 3.2 Identifiers & Virtual System Columns
- **Case folding (PostgreSQL rules):** Unquoted identifiers fold to ASCII lowercase (`SELECT Name` → `name`); double-quoted identifiers preserve exact case (`"MixedCase"`).
- **System column (`_row_id`):** Every base table exposes a read-only virtual column:
  - `_row_id: UINT64` — the stable clustered B+ tree `RowId`.
- `_row_id` is **excluded from `SELECT *`** and rejected as a `CREATE TABLE` / `INSERT` / `UPDATE` target column (as well as in `CREATE MATERIALIZED VIEW`), but can be explicitly projected, filtered (`WHERE _row_id = 42`), joined (`ON o.user_id = u._row_id`), or returned (`RETURNING _row_id, *`).

### 3.3 DDL & Maintenance
- `CREATE TABLE [IF NOT EXISTS] name (col type [NOT NULL | NULL] [DEFAULT literal] [PRIMARY KEY | UNIQUE], ... [, PRIMARY KEY (...)] [, [CONSTRAINT name] UNIQUE (...)])`
  - `PRIMARY KEY` forces `NOT NULL` on all key columns and creates a unique primary-key B+ tree index (`<table>_pkey`).
  - `UNIQUE` creates a unique secondary B+ tree index with standard SQL `NULL` distinctness (multiple `NULL`s allowed).
  - `PRIMARY KEY` and `UNIQUE` are validated **immediately on every write**. Deferred
    characteristics (`DEFERRABLE`, `INITIALLY DEFERRED`) and `NOT ENFORCED` are rejected at bind
    time rather than accepted and ignored; `NOT DEFERRABLE` and `INITIALLY IMMEDIATE` describe the
    actual behaviour and are accepted.
- `CREATE [UNIQUE] INDEX [IF NOT EXISTS] [name] ON table [USING BTREE] (col1, col2, ...)` — builds a secondary B+ tree index mapping `(indexed_cols -> RowId)` and backfills existing visible rows. Every `fdb` index is a B+ tree, so any other access method (`USING HASH`, `GIN`, ...) is rejected rather than silently built as a B+ tree.
- `DROP INDEX [IF EXISTS] name` — removes a secondary index and reclaims its pages (primary-key indexes are dropped with their table).
- `ALTER TABLE name ADD COLUMN col type [NOT NULL DEFAULT literal | NULL [DEFAULT literal]]` — leverages `fdb`'s lazy schema evolution without rewriting existing PAX leaf pages.
- `DROP TABLE [IF EXISTS] name` — persists the updated catalog and reclaims all internal, leaf, overflow, and secondary index pages to `DiskManager`'s free list. Blocked while transactions are active or materialized views depend on the table.
- `SHOW TABLES` — lists all base tables and live DBSP materialized views.
- `SHOW INDEXES [ON <table>]` — lists secondary, `UNIQUE`, and `PRIMARY KEY` indexes.
- `DESCRIBE <table_or_view>` — lists column names, data types, nullability, and defaults.
- `EXPLAIN <statement>` — prints the physical execution plan tree (OLTP fast path, or the vectorized pipeline shape).
- `EXPLAIN LOGICAL <statement>` — prints the optimized logical `PlanGraph` IR instead, i.e. the
  plan after decorrelation, rewrites, join ordering and access-path selection but before target
  lowering. `EXPLAIN` modifiers that `fdb` cannot honour (`ANALYZE`, `VERBOSE`, `QUERY PLAN`,
  `ESTIMATE`, `FORMAT ...`, and the parenthesized option list) are rejected at bind time rather
  than accepted and ignored.
- `VACUUM [table]` — reclaims dead MVCC versions below `oldest_active_read_ts()`, compacts fragmented PAX leaves, and prunes dead secondary index entries.
- `CHECKPOINT` — flushes dirty frames, writes a durable WAL checkpoint, and truncates the WAL when idle.

> **DDL inside transactions:** Because `CatalogPage` writes commit immediately, DDL (`CREATE`/`ALTER`/`DROP`), `VACUUM`, and `CHECKPOINT` are rejected inside an explicit `BEGIN ... COMMIT` block.

### 3.4 DML (`INSERT`, `ON CONFLICT`, `UPDATE`, `DELETE`) & `RETURNING`
- `INSERT INTO t [(c1, c2, ...)] VALUES (...), (...) [ON CONFLICT [(cols) | ON CONSTRAINT name] DO NOTHING | DO UPDATE SET ... [WHERE cond]] [RETURNING ...]`
- `INSERT INTO t [(c1, c2, ...)] SELECT ... [ON CONFLICT ...] [RETURNING ...]` — materializes the `SELECT` input before inserting so self-inserts (`INSERT INTO t SELECT * FROM t`) terminate safely.
  - Inside `ON CONFLICT ... DO UPDATE`, unqualified columns (and `table.col`) reference the existing conflicting row, while `EXCLUDED.col` references the proposed inserted row. Upserts maintain all secondary indexes and dispatch exact retraction/insertion deltas to live DBSP materialized views.
- `UPDATE t SET c1 = expr1, c2 = expr2 [WHERE pred] [RETURNING ...]` — collects matching `(RowId, updates)` before mutating (protecting against the Halloween problem such as `UPDATE t SET x = x + 1`), uses `IndexScan` when `WHERE` matches a secondary index, and skips secondary index writes when indexed columns do not change.
- `DELETE FROM t [WHERE pred] [RETURNING ...]` — uses `IndexScan` when `WHERE` matches a secondary index.
- Omitted columns on `INSERT` receive their `DEFAULT` value (or `NULL` if nullable); `NOT NULL`, `PRIMARY KEY`, `UNIQUE`, and type constraints are enforced with automatic literal coercion.
- **Row order:** a `SELECT` without `ORDER BY` has unspecified row order, since parallel morsel workers emit batches in claim order. DML scans are pinned to scan order, so `UPDATE`/`DELETE ... RETURNING` rows follow `RowId` order and `INSERT INTO t SELECT ...` assigns `RowId`s in source-query order, identically on every run.

### 3.5 Queries, Expressions, Joins & Aggregates
- **Clauses:** `WITH` (non-recursive CTEs), `SELECT [DISTINCT]`, `FROM`, `INNER JOIN`, `LEFT [OUTER] JOIN`, `CROSS JOIN` (and comma joins), `WHERE`, `GROUP BY`, `HAVING`, `WINDOW` functions via `OVER`, `ORDER BY ... [ASC | DESC] [NULLS FIRST | NULLS LAST]` (supporting output aliases and 1-based ordinals; PostgreSQL defaults `ASC → NULLS LAST`, `DESC → NULLS FIRST`), `LIMIT`, `OFFSET`.
- **Common table expressions:** `WITH name [(cols)] AS (SELECT ...) [, ...] SELECT ...`. A CTE referenced more than once is materialized once into a spool and replayed. `WITH RECURSIVE` is **not** supported and is rejected at bind time rather than silently treated as non-recursive.
- **Derived tables:** `FROM (SELECT ...) [AS] alias [(cols)]`.
- **Subqueries:** scalar subqueries (`SELECT (SELECT ...)`, including correlated ones), `[NOT] EXISTS (SELECT ...)`, and `expr [NOT] IN (SELECT ...)`. Correlated subqueries are lowered to `Apply` nodes and then **decorrelated** into semi / anti / mark / single joins by the optimizer, so they execute as set-oriented joins rather than per-row re-execution.
- **Set operations:** `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT` (and the `MINUS` alias), with column-count and type compatibility checked at bind time.
- **Window functions:** `RANK()`, `DENSE_RANK()`, `ROW_NUMBER()`, `LAG(expr[, offset[, default]])`, `LEAD(...)`, `FIRST_VALUE`, `LAST_VALUE`, and the aggregate windows `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` — each as `f(...) OVER ([PARTITION BY ...] [ORDER BY ...] [ROWS | RANGE BETWEEN ... AND ...])`. Windows may be computed over post-aggregate expressions (e.g. `RANK() OVER (ORDER BY SUM(amount) DESC)`).
- **Aggregates:** `COUNT(*)`, `COUNT(expr)`, `COUNT(DISTINCT expr)`, `SUM`, `AVG`, `MIN`, `MAX`, plus compound expressions over aggregates and group keys (e.g., `SUM(amount) * 2`, `HAVING COUNT(*) >= 2`). Ungrouped aggregates over an empty table return 1 row (`COUNT(*) = 0`, others `NULL`); grouped aggregates over an empty table return 0 rows.
- **Expressions & 3-Valued NULL Logic:**
  - Arithmetic (`+`, `-`, `*`, `/`, `%`, unary `-`/`+`) with checked integer overflow and division-by-zero errors.
  - Comparisons (`=`, `!=`/`<>`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`, `BETWEEN`, `IN (...)` / `NOT IN (...)` (with SQL NULL semantics where `x NOT IN (1, NULL)` is `NULL`/falsy), `LIKE` / `ILIKE` (`%`, `_`, `\` escape), `CASE WHEN ... THEN ... ELSE ... END`, `CAST(expr AS type)`, `||` string concatenation.
  - Boolean `AND` / `OR` / `NOT` following strict SQL 3-valued truth tables (`TRUE OR NULL → TRUE`, `FALSE AND NULL → FALSE`, `NULL = NULL → NULL`, `NOT NULL → NULL`).
  - Scalar functions: `LOWER`, `UPPER`, `LENGTH` / `CHAR_LENGTH`, `SUBSTRING` / `SUBSTR`, `TRIM`, `CONCAT`, `COALESCE`, `NULLIF`, `ABS`.
  - Positional parameters: `$1`, `$2`, ... for prepared statements.

---

## 4. Optimizer, OLTP Fast Paths, Pushdown & Prepared Statements

### Stratified Optimizer ([`src/sql/opt/`](../src/sql/opt/))

The optimizer rewrites the logical `PlanGraph` in four ordered phases, each a fixed point or a
single pass over the graph, with no phase re-entering an earlier one:

| Phase | Module | What it does |
| :--- | :--- | :--- |
| 1. Simplify & decorrelate | [`decorrelate.rs`](../src/sql/opt/decorrelate.rs) | Constant folding and expression simplification, then Neumann/Kemper-style `Apply` removal: correlated subqueries become semi / anti / mark / single joins. Available on its own via `decorrelate_only` for `EXPLAIN LOGICAL` and tests. |
| 2. Fixed-point rewrites | [`rewrite.rs`](../src/sql/opt/rewrite.rs) | CNF-normalized predicate pushdown, column (`ColId`) pruning, and redundant-operator elimination, iterated to a fixed point. |
| 3. Join ordering | [`join_order.rs`](../src/sql/opt/join_order.rs) | Exact **DPccp** enumeration over connected subgraph bitmasks for up to 10 relations, greedy fallback beyond that, plus build-side orientation for hash joins. |
| 4. Access-path extraction | [`access_path.rs`](../src/sql/opt/access_path.rs) | Turns residual predicates into `_row_id` range bounds and secondary-index access paths. |

Cardinality and selectivity estimates come from [`stats.rs`](../src/sql/opt/stats.rs)
(`TableStatsProvider`); `OptimizeConfig` gates the individual phases.

### Target Lowering & Fast Paths

Target lowering ([`src/sql/planner.rs`](../src/sql/planner.rs)) then picks an OLTP fast path or
builds a `PipelinePlan`. The resulting access paths are visible via `EXPLAIN`:

| Pattern | Physical Operator | Execution Behavior |
| :--- | :--- | :--- |
| `SELECT ... WHERE _row_id = <expr>` | `PointGet` | Calls `OwnedTransaction::get_projected()` directly with only referenced columns; zero Arrow scan overhead |
| `UPDATE t SET ... WHERE _row_id = <expr>` | `PointUpdate` | Single-row lookup + `OwnedTransaction::update()` (hits `fdb`'s same-txn in-place fast path when applicable) |
| `DELETE FROM t WHERE _row_id = <expr>` | `PointDelete` | Calls `OwnedTransaction::delete()` directly (fetches row only if residual predicate or `RETURNING` requires it) |
| `INSERT INTO t VALUES (...)` | `ValuesInsert` | Evaluates scalar expressions directly into `Vec<Value>` and calls `OwnedTransaction::insert()` (or MVCC conflict-checked upsert for `ON CONFLICT`) |
| Indexed equality / prefix / range predicates | `IndexScan` | Leftmost-prefix secondary B+ tree lookup (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`) + projected PAX `get_projected()` + MVCC recheck (also used by `UPDATE`/`DELETE`) |
| Range / filtered table scans | `PaxScan` | Minimal column projection, B+ tree `RowId` range bounds (`_row_id >= a AND _row_id < b`), and vectorized `ArrowPaxBatch::filter_with_predicate` pushdown. When the planner pushes down a `LIMIT` smaller than the configured batch target, SQL consumes per-leaf Arrow batches and stops once enough rows pass the filters. Storage fetches leaf snapshots in bounded chunks. |
| Indexed equi-joins | `IndexNestedLoopJoin` | Probes right-side secondary B+ tree index per outer row (selected for full `PRIMARY KEY`/`UNIQUE` key lookups or selective outer inputs), fetching minimal projected right columns + MVCC recheck |
| Equi-joins (`ON a.k = b.k`) | `HashJoin` | Build-right hash join with numeric type promotion across mismatched integer key types (e.g., `INT64` = `UINT64` `_row_id`) and single-table `WHERE` pushdown to children |
| Non-equi / `CROSS` joins | `NestedLoopJoin` | Full 3-valued `ON` evaluation with `LEFT JOIN` NULL-padding |

### Bounded Memory & Spilling

Every pipeline breaker (sort, top-k, hash aggregate, distinct, window, hash join build, CTE
spool) runs under a memory reservation from the shared `MemoryManager`. `ExecutionConfig`
governs the budget: `memory_limit_bytes` (default 512 MiB) is the hard ceiling,
`spill_trigger_ratio` (default `0.75`) is the fraction at which an operator starts flushing
buffered state to disk. By default, `.run` files go under `<db_dir>/tmp_spill`. A configured
`spill_dir` is a root containing a private namespace for each database. Exceeding the hard
limit with nothing left to spill raises `Error::MemoryLimitExceeded`
rather than growing without bound. See [`docs/ARCHITECTURE.md`](ARCHITECTURE.md) for the spill
file format and merge strategy.

### Prepared Statements (`SqlSession::prepare`)
`prepare()` parses, binds, and plans once, storing a `(TableId, schema_version)` stamp for every referenced base table, `(IndexId, TableId)` stamps for every referenced secondary index (`IndexScan`, `IndexNestedLoopJoin`, `ON CONFLICT`), and a registration identity for every referenced materialized view.
- `execute_prepared(&stmt, params)` validates the referenced relations and indexes and executes directly with zero re-parsing or re-planning.
- If a referenced table is altered (`ALTER TABLE`) or dropped (`DROP TABLE`), or a referenced index is dropped (`DROP INDEX`) after `prepare()`, `execute_prepared` returns `Error::SqlExec` instead of reading stale metadata.
- Dropping or replacing a referenced materialized view also invalidates the plan. Incremental changes to its rows preserve the binding.

---

## 5. Transactions & MVCC Semantics

Each `SqlSession` holds an `Arc<Database>` and `active_txn: Option<OwnedTransaction>`:
- **Autocommit mode (no `BEGIN`):**
  - Read queries (`SELECT`) open an `OwnedTransaction` to pin the MVCC GC horizon and end it via `OwnedTransaction::finish_readonly()` — **zero WAL frames written**.
  - Write DML (`INSERT`, `UPDATE`, `DELETE`) opens an `OwnedTransaction`, applies all mutations, and commits (or aborts automatically on any error, guaranteeing statement-level atomicity).
- **Explicit transactions (`BEGIN` ... `COMMIT` / `ROLLBACK`):**
  - All statements inside the block share the same Snapshot Isolation transaction (no dirty reads, repeatable reads across concurrent commits).
  - Concurrent updates to the same row surface `Error::WriteConflict` (First-Updater-Wins).
  - If a write statement fails after changing rows, the explicit transaction requires `ROLLBACK`. Reads, writes, and `COMMIT` fail with `Error::TxnNeedsAbort` until rollback. A recoverable error before the statement changes any rows leaves the transaction usable.
  - `ROLLBACK` (or dropping `SqlSession` while in a transaction) immediately undoes all uncommitted row versions and discards pending DBSP deltas.

---

## 6. SQL ↔ Live DBSP Materialized Views

`CREATE MATERIALIZED VIEW <name> AS <SELECT ...>` compiles supported SQL queries directly into `fdb`'s $O(|\Delta|)$ incremental DBSP views ([`src/sql/views.rs`](../src/sql/views.rs)):

1. **Incremental Distinct (`DistinctView`):**
   ```sql
   CREATE MATERIALIZED VIEW active_depts AS
   SELECT DISTINCT dept FROM emp WHERE salary >= 100;
   ```
2. **Incremental Group-By Aggregation (`GroupByView`):**
   ```sql
   CREATE MATERIALIZED VIEW dept_stats AS
   SELECT dept, COUNT(*) AS headcount, SUM(salary) AS payroll, MAX(salary) AS top_sal
   FROM emp
   WHERE salary >= 50
   GROUP BY dept;
   ```
   *(Requires `GROUP BY` columns listed first in `SELECT`, followed by `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` over plain columns, with an optional pushable `WHERE` predicate.)*
3. **Incremental Bilinear Equi-Join (`JoinView`):**
   ```sql
   CREATE MATERIALIZED VIEW emp_with_floor AS
   SELECT * FROM emp JOIN dept_info ON emp.dept = dept_info.dept;
   ```

Subsequent committed SQL `INSERT`, `UPDATE`, and `DELETE` statements automatically dispatch `ArrowZSetBatch` deltas to all dependent views in commit-timestamp order (rolled-back transactions never mutate views). Those deltas are exactly the consolidated Z-set deltas that commit publishes to the logical CDC log — see [`docs/CDC.md`](CDC.md) — so a view and an external consumer observe the same stream in the same order. Views can be queried directly like read-only tables (`SELECT * FROM dept_stats ORDER BY payroll DESC`), inspected with `SHOW TABLES` / `DESCRIBE`, and removed with `DROP MATERIALIZED VIEW [IF EXISTS] name`.

**Views are in-memory, not durable.** Registering a view seeds it by scanning the source table
at the current `commit_ts`, and every subsequent commit maintains it inline during Stage 3
publication — so a view is always read-your-writes consistent, but it does not survive a reopen
and must be recreated. The catalog format reserves a `ViewCatalogEntry` record (`view_id`, name,
`sql_definition`, `refresh_mode`, `source_table_ids`, `created_at_commit_ts`) and the
`refresh_mode` field already encodes `Sync` and `Async`, but nothing writes those entries yet and
no code acts on `Async`: there is no background refresh worker and no `REFRESH` statement. Treat
both as on-disk format headroom, not usable features.

The view's output columns are fixed at creation. Adding columns to a source table keeps existing view bindings and applies subsequent changes using the view's original columns.

---

## 7. Rust Library API Example

```rust
use std::sync::Arc;
use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

let db = Arc::new(Database::open("/tmp/my_fdb", DbConfig::default())?);
let mut session = SqlSession::new(Arc::clone(&db));

session.execute("CREATE TABLE accounts (owner VARCHAR NOT NULL, balance BIGINT NOT NULL)")?;

// Prepare once, execute repeatedly with positional parameters ($1, $2)
let insert = session.prepare(
    "INSERT INTO accounts (owner, balance) VALUES ($1, $2) RETURNING _row_id",
)?;
let lookup = session.prepare(
    "SELECT owner, balance FROM accounts WHERE _row_id = $1",
)?;

let res = session.execute_prepared(
    &insert,
    &[Value::VarChar("alice".into()), Value::Int64(500)],
)?;
if let SqlResult::Query { rows, .. } = res {
    let row_id = &rows[0][0];
    let out = session.execute_prepared(&lookup, std::slice::from_ref(row_id))?;
    println!("{}", out.format_pretty());
}
```

---

## 8. Interactive CLI REPL (`fdb-sql`)

```bash
# Interactive REPL (opens or creates a database directory)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb

# Specify page size when creating a new database (8192, 16384, 32768, 65536)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb --page-size 16384

# Execute one or more semicolon-separated SQL statements non-interactively
cargo run --locked --bin fdb-sql -- /tmp/my_fdb -c "SHOW TABLES; SELECT COUNT(*) FROM accounts;"

# Pipe a SQL script via stdin
cargo run --locked --bin fdb-sql -- /tmp/my_fdb < schema_and_seed.sql
```

### REPL Prompts & Dot-Commands
- **Prompts:** `fdb> ` (autocommit), `fdb*> ` (inside `BEGIN` transaction), `...> ` (multi-line SQL continuation until `;`).
- **Dot-commands:**
  - `.help` / `.h` — display help and supported SQL summary
  - `.tables` — list tables and live DBSP materialized views
  - `.indexes [table]` — list secondary, `UNIQUE`, and `PRIMARY KEY` indexes
  - `.schema [name]` — describe a specific table/view or all tables/views
  - `.stats` — show page size, allocated pages, commit timestamp, LSN, and buffer pool metrics (`hits`, `misses`, `inplace_mutations`, `cow_clones`, `evictions`)
  - `.timing` — toggle per-statement execution timing (`µs` / `ms`)
  - `.checkpoint` — run `CHECKPOINT`
  - `.quit` / `.exit` / `.q` — exit cleanly (automatically aborting any uncommitted transaction)
