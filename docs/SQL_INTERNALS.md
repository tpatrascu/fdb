# SQL Compiler & Optimizer Internals

This document traces how `fdb`'s synchronous SQL engine ([`src/sql/`](../src/sql/), and [`crates/fdb-query/src/sql/`](../crates/fdb-query/src/sql/) for queries) turns a SQL string into either a zero-Arrow OLTP fast path or a vectorized morsel-driven pipeline. It is intended for engine contributors working inside these two folders and for operators or embedders diagnosing query plans, `EXPLAIN` output, and prepared statement invalidation.

For user-facing SQL syntax, CLI usage, and high-level feature coverage, see [SQL.md](SQL.md). For the push-based vectorized pipeline runtime, see [EXECUTION.md](EXECUTION.md). For secondary B+ tree internals, MVCC visibility, runtime configuration, error types, and incremental views, see [INDEXES.md](INDEXES.md), [TRANSACTIONS.md](TRANSACTIONS.md), [CONFIGURATION.md](CONFIGURATION.md), [ERRORS.md](ERRORS.md), and [DBSP_ZSETS.md](DBSP_ZSETS.md).

---

## 1. End-to-End Compilation Architecture

Every SQL statement compiles synchronously on the caller's thread with no async runtime. Queries (`SELECT`, `VALUES`, set operations, `INSERT ... SELECT`, `CREATE TABLE ... AS`, `UPDATE ... FROM`, and `DELETE ... USING`) flow through the full logical IR and stratified optimizer; single-table `INSERT ... VALUES`, `UPDATE`, `DELETE`, DDL, session settings (`SET`/`SHOW`/`RESET`), and transaction-control statements bypass the logical IR and lower directly from HIR to `PhysicalPlan`.

```mermaid
flowchart TB
    SQL["SQL text + optional params ($1, $2, ...)"] --> TOK["Tokenizer & Pre-Parser\nsrc/sql/statement/parse.rs (parse_and_bind)"]
    TOK --> PARSE["sqlparser PostgreSqlDialect\nAST Statement"]
    PARSE --> BIND["Semantic Binder -> HIR\nsrc/sql/statement/ (BoundStatement)\nsrc/sql/binder/ (BoundQuery, HirExpr)"]

    BIND -- "Query / INSERT..SELECT" --> LOWER["HIR -> Logical IR\nsrc/sql/ir/lower.rs (lower_query -> PlanGraph)"]
    BIND -- "VALUES INSERT / UPDATE / DELETE / DDL / TXN" --> PLAN
    BIND -- "CREATE MATERIALIZED VIEW" --> VIEWS["DBSP View Compiler\nsrc/sql/views.rs (create_dbsp_materialized_view)"]

    LOWER --> VAL1["IR Validator (allow_apply = true)\nsrc/sql/ir/validate.rs"]
    VAL1 --> OPT1["Phase 1: simplify_exprs + decorrelate\nsrc/sql/opt/decorrelate.rs"]
    OPT1 --> OPT2["Phase 2: Fixed-point rewrites (<= 16 rounds)\nsrc/sql/opt/rewrite.rs"]
    OPT2 --> OPT3["Phase 3: DPccp / greedy join ordering\nsrc/sql/opt/join_order.rs + opt/stats.rs"]
    OPT3 --> OPT3C["Phase 3c: Cyclic core selection\nsrc/sql/opt/wcoj.rs"]
    OPT3C --> OPT3D["Phase 3d: Filters from join keys\nsrc/sql/opt/derive.rs"]
    OPT3D --> OPT4["Phase 4: Access-path extraction\nsrc/sql/opt/access_path.rs"]
    OPT4 --> OPT5["Phase 4b: Methods of joins\nsrc/sql/opt/physical/"]
    OPT5 --> OPT6["Phase 4c, 4d: Order and groups of indexes\nsrc/sql/opt/physical/order.rs, groups.rs"]
    OPT6 --> PLAN["Target Lowering\nsrc/sql/planner.rs (PipelinePlan)\nsrc/sql/statement_plan.rs (PhysicalPlan)"]

    PLAN -- "PreparedStatement\n(schema / view / index stamps)" --> EXEC["Synchronous Executor\nsrc/sql/executor.rs (execute_plan / execute_plan_stream)"]
    EXEC --> OLTP["OLTP Fast Paths\nPointGet / ValuesInsert / PointUpdate / PointDelete"]
    EXEC --> PIPE["Vectorized Pipelines\nsrc/exec/pipeline/"]
    EXEC --> DDL["DDL / Maintenance / Txn Control"]
```

### Representation Layers and Column Addressing

As a query moves through the compiler, column references change representation three times to keep each layer's invariants simple:

| Stage | Plan Type | Expression Type | Column Addressing | Source Module |
| :--- | :--- | :--- | :--- | :--- |
| Parse | `sqlparser::ast::Statement` | `sqlparser::ast::Expr` | Unresolved `Ident` / `CompoundIdentifier` | [`parse.rs`](../src/sql/statement/parse.rs) |
| Bind (HIR) | `BoundStatement`, `BoundQuery`, `BoundSelect` | `HirExpr` (queries), `BoundExpr` (DML/limits) | `(depth, index)` positional slots in `Scope` (`0` = current, `>= 1` = outer) | [`statement/`](../src/sql/statement/mod.rs), [`binder/`](../crates/fdb-query/src/sql/binder/mod.rs), [`expr.rs`](../crates/fdb-query/src/sql/expr.rs) |
| Logical IR & Optimizer | `PlanGraph` (DAG of `RelNode` indexed by `NodeId`) | `MirExpr` | Globally unique SSA `ColId` (`c0`, `c1`, ...) | [`ir/mod.rs`](../crates/fdb-query/src/sql/ir/mod.rs), [`ir/lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs) |
| Physical Plan | `PhysicalPlan`, `PipelinePlan` (`SourceDesc` / `OpDesc` / `SinkDesc`) | `BoundExpr` (OLTP/scan/bounds), `VecExpr` (vectorized ops) | Dense 0-based positional batch/row slot index | [`statement_plan.rs`](../src/sql/statement_plan.rs), [`planner.rs`](../crates/fdb-query/src/sql/planner.rs), [`vec_expr.rs`](../crates/fdb-query/src/exec/vec_expr/mod.rs) |

---

## 2. Parsing and Semantic Binding (`src/sql/statement/`, `crates/fdb-query/src/sql/binder/`)

[`sql/binder/`](../crates/fdb-query/src/sql/binder/mod.rs) binds queries and the expressions in them. Everything else is in [`sql/statement/`](../src/sql/statement/mod.rs): the syntax that `sqlparser` does not know, DDL, writes, rights, ordinary views and triggers. It uses the binder, but not the other way around. `fdb::sql::binder` exports the names of both.

The binder knows neither the database nor the rights. It asks a [`RelationCatalog`](../crates/fdb-query/src/sql/binder/catalog.rs) what a name means and what may be read of it. `ReadAccess` has the answer as plain data: the columns and the condition. To replace an [ordinary view](../crates/fdb-query/src/sql/binder/ordinary.rs) by its definition, it gets the definition and a catalog to bind it with from `OrdinaryViews`. This also decides what a statement gets to see if that fails.

### Tokenization, Multi-Statement Splitting, and Pre-Parser Interception

[`parse_and_bind`](../src/sql/statement/parse.rs) tokenizes input with `sqlparser::tokenizer::Tokenizer` under `PostgreSqlDialect`. Before invoking `sqlparser::parser::Parser`, it inspects the significant token stream (skipping `Whitespace` and `SemiColon`) to handle statements that `PostgreSqlDialect` does not natively parse or that need custom handling:

- `CHECKPOINT` -> `BoundStatement::Checkpoint`.
- `SHOW INDEXES [ON | FROM <table>]` -> `BoundStatement::ShowIndexes`.
- Nested `EXPLAIN EXPLAIN ...` or `EXPLAIN LOGICAL EXPLAIN ...` -> rejected immediately with `Error::SqlPlan`.
- `EXPLAIN LOGICAL <statement>` -> strips the first two significant tokens, parses the remaining token slice as a single statement, binds it, and wraps it in `BoundStatement::Explain { mode: ExplainMode::Logical, .. }`.
- `CREATE TABLE [IF NOT EXISTS] name (c1, c2, ...) AS query` -> [`preprocess_ctas_tokens`](../src/sql/statement/parse.rs) strips bare untyped CTAS column alias lists before handing the statement to `sqlparser` (which requires typed column definitions) and forwards the alias names to `bind_create_table`.

Everything else passes to `Parser::new(&dialect).with_recursion_limit(384).with_tokens_with_locations(tokens).parse_statements()`, requiring exactly one statement per `SqlSession::execute` or `prepare` call. Multi-statement scripts (`SqlSession::execute_batch` and `fdb-sql`) split text via [`parse_sql_statements`](../src/sql/statement/parse.rs), which maps `Token::SemiColon` locations back to UTF-8 byte offsets without reserializing literals or identifiers and leaves any trailing lexical error in the final slice so earlier complete statements still execute in order. The REPL uses [`statement_buffer_complete`](../src/sql/statement/parse.rs) to detect complete semicolon-terminated input.

`EXPLAIN` modifiers that `fdb` does not execute (`ANALYZE`, `VERBOSE`, `QUERY PLAN`, `ESTIMATE`, `FORMAT ...`, and parenthesized `EXPLAIN (...)` options) are rejected in [`bind_statement`](../src/sql/statement/mod.rs) rather than ignored. Likewise, table modifiers (`TABLESAMPLE`, `WITH` hints, `PARTITION`, time-travel `version`, `WITH ORDINALITY`, `ONLY`/`*`, index directives, JSON path, table-valued function args) are rejected by [`reject_unsupported_table_modifiers`](../crates/fdb-query/src/sql/binder/scope.rs), and `LATERAL` derived tables are rejected in [`bind_table_factor_query`](../crates/fdb-query/src/sql/binder/scope.rs).

### Adversarial AST Complexity Budgets

Deeply nested or pathological queries fail with `Error::SqlPlan` instead of overflowing the stack. One budget runs over the tokens before parsing, since the parser itself recurses. Two iterative walks check the AST before the binder descends into it:

| Guard Function | Constant | Limit | Behavior |
| :--- | :--- | :--- | :--- |
| [`check_token_budget`](../crates/fdb-query/src/sql/binder/budget.rs) | `MAX_SYNTAX_LEVELS` | `65536` | Bounds the AST depth from the token stream. Commas start a new expression, so bulk `VALUES` and long lists are unaffected. Also applies `MAX_RELATION_NESTING_DEPTH` to joins still waiting for their `ON`, which the parser nests without a limit of its own. |
| [`check_ast_query_budget`](../crates/fdb-query/src/sql/binder/budget.rs) | `MAX_RELATION_NESTING_DEPTH` | `64` | Counts CTEs, parenthesized subqueries, derived tables, and nested joins per path (never reset across query-block boundaries). |
| [`check_ast_query_budget`](../crates/fdb-query/src/sql/binder/budget.rs) | `MAX_SET_OP_BRANCHES` | `65` | Counts set-operation branches (`UNION`/`INTERSECT`/`EXCEPT`) accumulated along any path. |
| [`check_ast_expr_budget`](../crates/fdb-query/src/sql/binder/budget.rs) | `MAX_EXPR_DEPTH` | `128` | Counts expression nesting depth. Contiguous flat chains of the same `AND` or `OR` operator do **not** increment depth because [`collect_ast_chain`](../crates/fdb-query/src/sql/binder/budget.rs) + [`fold_balanced_hir`](../crates/fdb-query/src/sql/binder/hir.rs) fold them iteratively into balanced binary trees of height `ceil(log2(N))`. |
| [`check_ast_expr_budget`](../crates/fdb-query/src/sql/binder/budget.rs) | `MAX_EXPR_NODES` | `8192` | Caps total AST expression nodes per expression root. |
| [`BinderCtx::enter_expr`](../crates/fdb-query/src/sql/binder/scope.rs) | `MAX_PATH_EXPR_DEPTH` | `512` | Sums expression depth over all expressions that enclose a subquery. `MAX_EXPR_DEPTH` restarts in each subquery. |

The budgets do not fit every caller's stack, so two mechanisms cover the recursion that remains:

- **Work lists.** Lowering schedules CTEs, derived tables, set operations and expression subqueries on an explicit stack, resolving correlations against the input or grouped columns as appropriate. Topological ordering, validation and dependent join expansion do the same.
- **Stack segments ([crates/fdb-query/src/stack.rs](../crates/fdb-query/src/stack.rs)).** Parsing and binding run with headroom sized from the token bound, which counts nesting syntax separately from flat operator chains. Recursive walks over expressions, subqueries in `JOIN ON` and `ORDER BY`, physical planning and the operator push loop check the remaining stack at every level, and continue on a temporary 2 MiB segment when less than 512 KiB is left. Segments are charged to `memory_limit_bytes` while they are mapped, except for the first 4 MiB on each thread, which ordinary statements stay within. If the budget refuses a segment, the statement fails with `Error::MemoryLimitExceeded`. Walks that cannot return an error finish on an uncharged segment: during planning the statement then fails, during execution it continues, so a committed write is never reported as failed.

### Lexical Scopes, Relations, and `_row_id`

`BinderCtx` tracks a stack of CTE scopes (`cte_scopes: Vec<HashMap<String, CteEntry>>`) and monotonically allocates `CteId` values. When binding a table reference in `FROM`, [`bind_table_factor_query`](../crates/fdb-query/src/sql/binder/scope.rs) checks `ctx.lookup_cte` from innermost to outermost scope before calling [`bind_relation`](../crates/fdb-query/src/sql/binder/scope.rs), which checks base tables (`db.table_id`) and then live materialized views (`db.get_view`). [Ordinary views](../src/sql/statement/ordinary.rs) expand as `BoundSource::Derived` with a fresh scope and the caller’s CTE ID allocator. Each expansion resolves permanent source IDs and the original column prefixes while retaining live table versions for plan validation. The caller’s temporary namespace applies only to names written in the caller’s query.

For each base table, `bind_relation` constructs a `BoundRelation` of width `user_col_count + 1`, appending a virtual system column `_row_id` (`DataType::UInt64`, `nullable: false`, `is_system: true`) at local index `user_col_count`. Views, CTEs, and derived tables do not carry `_row_id`. Wildcards (`SELECT *` and `SELECT alias.*`) skip `is_system` columns, and DDL/DML target column lists reject `_row_id`.

Within a `FROM` clause, [`bind_select`](../crates/fdb-query/src/sql/binder/query.rs) assigns each relation a contiguous `offset` in the combined row. Explicit aliases shadow the underlying table name (`BoundRelation::matches_qualifier` matches only `self.alias`). For `LEFT [OUTER] JOIN`, after binding the `ON` predicate, every column on the right relation is marked `nullable = true` in the scope so downstream clauses and the optimizer know right-side columns can be `NULL`. Comma-separated `FROM` items become `JoinKind::Cross`; mixing comma-joins with explicit `JOIN` clauses on subsequent items is rejected.

Column lookups walk lexical scopes via [`resolve_unqualified_chain`](../crates/fdb-query/src/sql/binder/scope.rs) and [`resolve_qualified_chain`](../crates/fdb-query/src/sql/binder/scope.rs):

- Depth `0` searches the current `Scope`; depth `1..=outers.len()` searches enclosing query scopes from innermost outward, producing `HirExpr::ColumnRef { depth, index, name, data_type }`.
- An ambiguity at any scope level immediately returns an error rather than falling through to an outer scope. A matched table qualifier with a missing column also errors immediately.
- In `ON CONFLICT ... DO UPDATE`, `Scope::for_on_conflict_update` sets `unqualified_primary_only = true`, restricting unqualified identifiers to the existing target row (`relations[0]`) while requiring `EXCLUDED.<col>` to reference proposed values (`relations[1]`).

### Aggregates, Windows, `HAVING`, `ORDER BY`, and Set Operations

`bind_select` determines `is_grouped = has_aggregates || !group_by.is_empty()`, where `has_aggregates` is true if `HAVING` is present or any non-windowed aggregate call appears in `SELECT` or `ORDER BY` (detected by [`expr_contains_aggregate`](../crates/fdb-query/src/sql/binder/query.rs), which ignores `OVER (...)` functions).

- **Post-aggregate binding ([`bind_post_agg_expr`](../crates/fdb-query/src/sql/binder/aggregate.rs)):** When `is_grouped` is true, `SELECT`, `HAVING`, and `ORDER BY` expressions are bound against the synthetic post-aggregate slot layout `[group_by_0, ..., group_by_{g-1}, __agg_0, ..., __agg_{a-1}]`. Identical `HirAggregate` calls are deduplicated via [`push_or_find_agg`](../crates/fdb-query/src/sql/binder/aggregate.rs) (so `SELECT SUM(x)` and `HAVING SUM(x) >= 100` share a single aggregate slot). Subqueries inside post-aggregate expressions are bound against the `FROM` scope and then rewritten by [`remap_post_agg_subquery_depth1`](../crates/fdb-query/src/sql/binder/aggregate.rs) so depth-1 outer references point to matching `group_by` slots (non-grouped outer column references are rejected).
- **Window functions:** `NTILE`, `PERCENT_RANK` and `CUME_DIST` bind to expressions over `ROW_NUMBER`, `RANK` and `COUNT(*)` windows. Window `FILTER` binds to a `CASE` around the argument. `DISTINCT ON` lowers to `ROW_NUMBER() OVER (PARTITION BY keys ORDER BY ...) = 1`. Window functions are allowed only when `ExprFlags::allow_windows` is true (`SELECT` and `ORDER BY`, never `WHERE`, `GROUP BY`, `HAVING`, or nested inside another window). Post-aggregate windows such as `RANK() OVER (ORDER BY SUM(amount) DESC)` are bound by [`bind_window_call`](../crates/fdb-query/src/sql/binder/window.rs).
- **`ORDER BY` resolution:** On `SELECT`, each item tries a 1-based output ordinal ([`try_order_by_ordinal`](../crates/fdb-query/src/sql/binder/query.rs)), then an output column alias ([`try_order_by_alias`](../crates/fdb-query/src/sql/binder/query.rs)), and otherwise binds as an expression against the post-aggregate or `FROM` scope. If the expression is not already in `select_exprs[..output_columns.len()]`, it is rejected on `SELECT DISTINCT` and otherwise appended as a hidden sort column at the tail of `select_exprs` (trimmed later in `ir/lower.rs`). Default null ordering follows PostgreSQL: `ASC` defaults to `NULLS LAST` (`nulls_first = false`), `DESC` defaults to `NULLS FIRST` (`nulls_first = true`).
- **Set operations ([`bind_set_expr`](../crates/fdb-query/src/sql/binder/query.rs)):** Supports `UNION`, `INTERSECT`, and `EXCEPT`/`MINUS`, each with or without `ALL`. Both branches must have equal column counts; column types are unified pairwise via [`unify_column_types`](../crates/fdb-query/src/sql/binder/query.rs) (resolving untyped `NULL`s against the typed branch, promoting numeric pairs, and unifying `Timestamp` + `VarChar` -> `Timestamp`), while output column names come from the left branch.
- **Materialized views ([`src/sql/views.rs`](../src/sql/views.rs)):** `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>` binds its query to `BoundQuery` (HIR), lowers it into `PlanGraph`, optimizes it through the stratified optimizer (with `enable_access_paths = false`), validates DBSP incrementalizability (`validate_dbsp_plan`), and compiles it via `lower_plan_graph_to_circuit` into a live spine-backed `MaterializedView` (`DbspCircuit`). `EXPLAIN DBSP <query>` runs the same lowering and prints the compiled `DbspCircuit` topology without registering a view.

---

## 3. Type System and Expression Semantics (`crates/fdb-query/src/sql/types.rs`, `crates/fdb-query/src/sql/expr.rs`)

### SQL Type Mapping and Literal Typing

[`sql_data_type_to_fdb`](../crates/fdb-query/src/sql/types.rs) maps parsed SQL types (including `Custom` type names) into the nine `fdb::DataType` variants (`Bool`, `Int32`, `Int64`, `UInt64`, `Float32`, `Float64`, `Timestamp`, `VarChar`, `VarBytes`). Identifiers are folded with [`normalize_ident`](../crates/fdb-query/src/sql/types.rs) (unquoted -> ASCII lowercase; quoted -> exact case).

Numeric literals in [`bind_literal_value_hir`](../crates/fdb-query/src/sql/binder/expr.rs) are typed by trying `i64::parse`, then `u64::parse`, then `f64::parse`. Hex literals (`X'...'`) decode to `Value::VarBytes`. Typed string literals (`TIMESTAMP '...'`, `INT '...'`, etc.) are coerced at bind time via [`coerce_value`](../crates/fdb-query/src/sql/types.rs). Positional parameters `$1`, `$2`, ... bind to 0-based `Param { index: n - 1 }` with `inferred_type() == None` (resolved dynamically at runtime).

### Numeric Promotion (`promote_numeric_type`)

Arithmetic (`+`, `-`, `*`, `/`, `%`) and set-operation/VALUES type unification promote pairs of numeric types via [`promote_numeric_type`](../crates/fdb-query/src/sql/types.rs):

| Left \ Right | `Int32` | `Int64` | `UInt64` | `Float32` | `Float64` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`Int32`** | `Int32` | `Int64` | `Int64` | `Float64` | `Float64` |
| **`Int64`** | `Int64` | `Int64` | `Int64` | `Float64` | `Float64` |
| **`UInt64`** | `Int64` | `Int64` | `UInt64` | `Float64` | `Float64` |
| **`Float32`** | `Float64` | `Float64` | `Float64` | `Float32` | `Float64` |
| **`Float64`** | `Float64` | `Float64` | `Float64` | `Float64` | `Float64` |

Note two key properties:
1. Mixing `UInt64` with signed integers (`Int32` or `Int64`) promotes to `Int64` (checked at runtime via `coerce_value`; values `> i64::MAX` raise `Error::SqlExec`).
2. Mixing any integer type with `Float32` promotes to `Float64`, preserving integer precision better than `Float32`.

Integer arithmetic (`eval_arith_scalar`, `eval_unary_scalar`, `eval_abs_scalar` in [`expr.rs`](../crates/fdb-query/src/sql/expr.rs)) uses checked operations and raises `Error::SqlExec` on overflow or division/modulo by zero (floating-point division/modulo by `0.0` also raises `Error::SqlExec`).

### Exact Cross-Type Numeric Comparisons (`SqlNumber`) and Total Float Order

Scalar comparisons ([`sql_compare`](../crates/fdb-query/src/sql/expr.rs)) and hash joins share [`SqlNumber`](../crates/fdb-query/src/sql/types.rs) so cross-type numeric comparisons (`Int64` vs `UInt64`, `Int64` vs `Float64`, `Float32` vs `Float64`) are exact and agree with hashing:

- Every `Int32`, `Int64`, and `UInt64` maps to `SqlNumber::Integer(i128)`.
- A finite `Float32` or `Float64` in `[i64::MIN as f64, 2^64)` with zero fractional part and bit pattern `!= -0.0` also maps to `SqlNumber::Integer(n as i128)` so integral floats compare equal and hash identically to the corresponding integer.
- All other floats (including `-0.0`, fractional values, infinities, and NaNs) map to `SqlNumber::Float(u64)` storing `f64::to_bits()`.
- `Float32` values are widened via `widen_float`, which manually transfers the sign bit and 23-bit mantissa payload of NaNs without letting a hardware cast quiet a signaling NaN.
- Ordering between `SqlNumber::Float` values uses `f64::total_cmp`, giving a strict total order across all bit patterns (`-NaN < -inf < ... < -0.0 < +0.0 < ... < +inf < +NaN`). Consequently, `-0.0 = +0.0` is `false`, `NaN = NaN` (same bits) is `true`, and `format_value` explicitly prints negative NaN as `"-NaN"`.
- Cross-comparison between `Integer(i128)` and `Float(f64)` (`compare_integer_float`) compares the truncated `i128` part first and breaks ties with `total_cmp`, avoiding precision loss when comparing large 64-bit integers against `f64`.

### Boundary Pivoting for Pushdown and Point Lookups

When pushing a typed comparison `col <op> const` into `ColumnPredicate` ([`try_to_column_predicate`](../crates/fdb-query/src/sql/expr.rs)) or evaluating a `_row_id` point/range bound ([`eval_row_id`](../src/sql/executor.rs)), the constant may have a different numeric type from the column (for example, `i32_col < 10.5` or `u64_col = -5`). [`numeric_comparison_pivot`](../crates/fdb-query/src/sql/types.rs) (and [`row_id_comparison_pivot`](../crates/fdb-query/src/sql/types.rs) for `_row_id`) clamps/truncates the constant to an adjacent representable boundary `pivot` of the target type and returns `(pivot, pivot.cmp(original))`:

- If `order == Ordering::Equal`, the original operator is kept verbatim.
- If `order == Ordering::Less` (pivot rounded down, e.g., `10.5 -> 10` for `Int32`), `<` and `<=` both become `<= 10`, while `>` and `>=` both become `> 10`.
- If `order == Ordering::Greater` (pivot rounded up/clamped above original, e.g., `-5 -> 0` for `UInt64`), `<` and `<=` become `< 0`, while `>` and `>=` become `>= 0`.
- For `=` and `!=` when `order != Ordering::Equal`, no non-`NULL` column value can equal the constant, yet `NULL` rows must still evaluate to `NULL` rather than `true`/`false`. `try_to_column_predicate` preserves 3-valued semantics by emitting `And(Eq(pivot), Ne(pivot))` for `=` and `Or(Eq(pivot), Ne(pivot))` for `!=`.

### Runtime Coercions, Timestamps, Arrow Extraction, and 3-Valued Logic

- **[`coerce_value`](../crates/fdb-query/src/sql/types.rs):** Converts non-null values for `INSERT`, `UPDATE`, `CAST`, and `PointGet` output alignment. Narrowing integer casts and `float_to_integer` validate range strictly and return `Error::SqlExec` on overflow. `VarChar -> Bool` accepts `true`/`t`/`1`/`yes` and `false`/`f`/`0`/`no` (case-insensitive, trimmed). Any value casts to `VarChar` via [`format_value`](../crates/fdb-query/src/sql/types.rs) (`VarBytes` validates UTF-8 when cast to `VarChar`, otherwise formats as `\x...`).
- **Timestamps ([`parse_timestamp_micros`](../crates/fdb-query/src/sql/types.rs), [`format_timestamp_micros`](../crates/fdb-query/src/sql/types.rs)):** Pure-Rust proleptic Gregorian calendar math (Howard Hinnant's `days_from_civil` / `civil_from_days`) storing microseconds since Unix epoch (`i64`). Accepts raw microsecond integers or `YYYY-MM-DD[T| ]HH:MM[:SS][.ffffff][Z]`. Comparisons between `Timestamp` and `VarChar` parse the string on the fly in `sql_compare`.
- **Arrow batch extraction ([`ColumnReader`](../crates/fdb-query/src/sql/types.rs), [`append_record_batch_rows`](../crates/fdb-query/src/sql/types.rs)):** Downcasts each Arrow array once per `RecordBatch` before looping over rows.
- **3-valued evaluation ([`eval_expr`](../crates/fdb-query/src/sql/expr.rs)):** Implements SQL 3-valued `AND`/`OR`/`NOT`, short-circuiting `FALSE AND ... -> FALSE` and `TRUE OR ... -> TRUE` iteratively over flattened chains without stack recursion. `IS [NOT] DISTINCT FROM` always returns a non-null `Bool`. `LIKE` / `ILIKE` delegates to the linear-time matcher in [`crates/fdb-query/src/sql/expr/like.rs`](../crates/fdb-query/src/sql/expr/like.rs) (`%`, `_`, `\` escape).

---

## 4. Logical IR, HIR Lowering, and Validation (`crates/fdb-query/src/sql/ir/`)

### `PlanGraph` Structure (`crates/fdb-query/src/sql/ir/mod.rs`)

A `PlanGraph` is an arena-allocated DAG:

```rust
pub struct PlanGraph {
    pub nodes: Vec<RelNode>,
    pub cols: Vec<ColInfo>,
    pub root: NodeId,
    pub output_cols: Vec<ColId>,
}
```

- Every node has a dense `NodeId(u32)` index into `nodes`; every column value produced anywhere in the plan has a globally unique SSA `ColId(u32)` index into `cols` (`ColInfo { name, data_type, nullable }`).
- Because expressions (`MirExpr`) reference `ColId` rather than positional slot offsets, predicate pushdown, column pruning, and join reordering never invalidate column indices elsewhere in the graph.
- Shared subgraphs (multi-reference CTEs or correlated decorrelation domains) appear as a single `NodeId` with `ref_count > 1` (computed by `PlanGraph::compute_ref_counts`).
- `PlanGraph::compact()` garbage-collects unreachable nodes and renumbers live nodes densely in bottom-up topological order.

### `RelNode` Operator Catalog

| Category | `RelNode` Variant | Output Schema | Notes |
| :--- | :--- | :--- | :--- |
| Source | `Scan { table_id, table_name, schema_version, cols, row_id_range, pushed_filters, index_hint }` | `cols` `ColId`s | `cols` maps `TableColRef::User(i)` or `TableColRef::RowId` -> `ColId`. `row_id_range` and `index_hint` are populated in Phase 4. |
| Source | `ViewScan { view_name, registration_id, cols }` | `cols` `ColId`s | Reads live DBSP materialized view columns by view index. |
| Source | `Values { cols, rows }` | `cols` | Inline constant/expression rows (a `SELECT` with no `FROM` lowers to a 1-row, 0-column `Values`). |
| Source | `Empty { cols }` | `cols` | Guaranteed 0-row relation produced by constant-false folding and `Empty` propagation. |
| Linear | `Filter { input, predicates }` | Same as `input` | Implicit conjunction of `predicates` (`Vec<MirExpr>`). |
| Linear | `Project { input, exprs }` | `exprs` output `ColId`s | Reorders, renames, computes, or duplicates columns. |
| Linear | `UnionAll { inputs, output_cols }` | `output_cols` | Bag union across `inputs`; each child's output schema must match `output_cols` in arity and `DataType`. |
| Linear | `Negate { input }` | Same as `input` | Negates Z-set row weights (used to lower `EXCEPT`). |
| Linear | `Boundary { input }` | Same as `input` | Marks a relation that hides rows. A condition from outside that can fail stays above it, so its error cannot reveal a hidden row. See [Boundaries](#boundaries). |
| Multiway | `MultiwayJoin { inputs, vars, var_predicates, residual }` | Input schemas concatenated in input order | Each variable is an equivalence class of column IDs. The order of `vars` determines the order of the intersections. |
| Bilinear | `Join { left, right, kind, mark_col, eq_keys, residual, range_pred, method }` | `Semi`/`Anti`: `left`; `Mark`: `left ++ [mark_col]`; others: `left ++ right` | `kind` is `Inner`, `Left`, `Full`, `Semi`, `Anti`, `Cross`, `Single`, `Asof`, or `Mark { is_in }`. `RIGHT OUTER JOIN` lowers in `ir/lower.rs` to `Project(A.*, B.*)(B LEFT JOIN A)`. `JoinEqKey` carries `null_safe: bool` (`IS NOT DISTINCT FROM` when `true`). `method` is `None` until Phase 4b, and in circuits and recursive steps. |
| Source / Linear | `TableFunc { input, kind, args, output_cols }` | `input ++ output_cols` (or `output_cols` when `input.is_none()`) | Evaluates `TableFuncKind::{GenerateSeries, Unnest}` (with optional `WITH ORDINALITY`) either as a standalone pipeline source (`input: None`) or row-by-row over an upstream relation (`input: Some(...)`, produced by lateral decorrelation). |
| Stateful | `Aggregate { input, group_by, aggs }` | `group_by ++ aggs` `ColId`s | `group_by` is strictly `Vec<ColId>`. Each `MirAggregate` carries `args: Vec<MirExpr>` (supporting 2-arg `ArgMin`/`ArgMax` and `StringAgg`), optional `filter: Option<MirExpr>` (`FILTER (WHERE ...)`), and `order_by: Vec<MirSortKey>` (`ARRAY_AGG`/`STRING_AGG` ordering). Ungrouped (`group_by.is_empty()`) emits 1 row on empty input. |
| Stateful | `Distinct { input }` | Same as `input` | Deduplicates full input tuples (and converts positive Z-set weights to `1`, dropping `<= 0` weights after `Negate`). |
| Stateful | `Window { input, partition_by, order_by, funcs, most }` | `input ++ funcs` `ColId`s | Groups window functions sharing `(partition_by, order_by)`. With `most`, nobody needs more rows of a partition, and the others may be missing. |
| Stateful | `TopK { input, order_by, limit, offset }` | Same as `input` | Represents `ORDER BY`, `LIMIT`, and/or `OFFSET` (any subset may be present). |
| Transient | `Apply { outer, inner, kind, correlated_cols }` | `Semi`/`Anti`: `outer`; `Inner`/`Left`: `outer ++ inner`; `Single`/`Mark`: `outer ++ [out_col]` | Represents subqueries and `LATERAL` joins before Phase 1 decorrelation; forbidden after Phase 1. |

### HIR to Logical IR Lowering (`crates/fdb-query/src/sql/ir/lower.rs`)

[`lower_query`](../crates/fdb-query/src/sql/ir/lower.rs) converts a `BoundQuery` into a `PlanGraph`:

1. **CTEs:** Each `BoundCte` is lowered once and registered in `cte_map: HashMap<CteId, (NodeId, Vec<ColId>)>`. Every `BoundSource::Cte` reference wraps the shared `NodeId` in a fresh renaming `RelNode::Project` minting new `ColId`s so every consumer preserves SSA single-definition uniqueness. `NOT MATERIALIZED` copies the CTE's plan for each further reference (`duplicate_subplan`). `MATERIALIZED` puts the node into `PlanGraph::materialized`, which counts as one more reference, so that rewrites treat it as shared and the planner spools it.
2. **Set operations (`lower_set_expr`):** Inserts coercing `Project(Cast)` nodes (`coerce_branch`) if branch types differ from the unified schema, then lowers:
   - `UNION ALL` -> `UnionAll([A, B])`
   - `UNION` -> `Distinct(UnionAll([A, B]))`
   - `EXCEPT` -> Z-set algebra `Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))`
   - `INTERSECT` -> `Project(Distinct(Join(Semi, A, B, eq_keys = all cols with null_safe = true)))`
   - `INTERSECT ALL` / `EXCEPT ALL` -> count each distinct row per branch in one `Aggregate`, then repeat it `LEAST(l, r)` or `l - r` times with a `generate_series` `TableFunc`
3. **`SELECT` pipeline ([`lower/work.rs`](../crates/fdb-query/src/sql/ir/lower/work.rs)):**
   - `FROM` / `JOIN` (`lower_from`): Lowers base tables with all user columns plus `_row_id` (dead columns are pruned in Phase 2). Extracts immediate equi-join keys via [`try_extract_join_eq_key`](../crates/fdb-query/src/sql/ir/lower.rs). Subqueries inside `INNER`/`CROSS JOIN ... ON` split pure conjuncts into `Join` and run subquery conjuncts on top via `lower_where_filter` + a trimming `Project`; subqueries inside `LEFT JOIN ... ON` rewrite `A LEFT JOIN B ON P(a, b)` into `Apply(Left, A, Filter(P'(a, b), B))` using [`shift_on_hir_for_left_apply`](../crates/fdb-query/src/sql/ir/lower.rs).
   - `WHERE` / `HAVING` (`lower_where_filter`): Splits top-level `AND` conjuncts. Top-level `[NOT] EXISTS` becomes `Apply(Semi)` / `Apply(Anti)`. Top-level `lhs [NOT] IN (subq)` becomes `Apply(Semi)` / `Apply(Anti)` with a filter on `inner`: for `IN`, `lhs = rhs`; for `NOT IN`, null-aware `lhs = rhs OR lhs IS NULL OR rhs IS NULL` (omitting `IS NULL` disjuncts when the respective side is statically non-nullable). Subqueries inside arbitrary expressions (`OR`, `CASE`, `SELECT`, `ORDER BY`, aggregate args) are extracted by `lower_expr_with_subqueries` into `Apply(Single { out_col })` (scalar subquery) or `Apply(Mark { out_col, is_in, predicate })` (`EXISTS`/`IN` in expression position), replacing the subquery expression with `MirExpr::Col(out_col)`.
   - `GROUP BY` & `Aggregate` (`lower_group_by_and_agg`): Non-column `GROUP BY` expressions are computed in a pre-Aggregate `Project` so `Aggregate::group_by` contains only `ColId`s.
   - `Window` (`lower_select_expr_with_windows`): Deduplicates identical window calls and groups windows sharing `(partition_by, order_by)` into stacked `RelNode::Window` nodes.
   - `Project` & `DISTINCT`: Emits the `SELECT` projection (passing through unchanged `ColId`s when name and type match and the column has not already been passed through), followed by `RelNode::Distinct` if `DISTINCT`.
4. **`ORDER BY` / `LIMIT` / `OFFSET`:** Emits `RelNode::TopK`, followed by a trimming `Project` if `select_exprs` carried hidden `ORDER BY` sort columns beyond `query.output_columns.len()`.

### Boundaries

Without a boundary, `pushdown_predicates` can evaluate a condition on rows that a view removes later, for example through an `EXISTS`. No wrong row is returned, but an error such as "division by zero" shows that a hidden row has a certain value. For a relation with `BoundRelation::boundary`, lowering therefore puts a `RelNode::Boundary` on top of the derived plan.

- **Conditions move in only if they cannot fail** (`is_infallible_pred`). They must be of type `BOOLEAN` and consist of columns, literals, comparisons of matching types, `BETWEEN`, `IN` with literals, `LIKE`, `IS NULL`, `AND`, `OR` and `NOT`. A comparison with a parameter counts as one that can fail, because its type is unknown while planning. Only [filters from join keys](#phase-3d--filters-from-join-keys) assume a type.
- **Nothing else crosses it.** Decorrelation, join ordering and multiway joins treat it as a leaf. Column pruning, statistics and `LIMIT` hints pass through.
- **It disappears if it is not needed.** `eliminate_redundant` removes it once it contains only projections above one scan. The scan evaluates its own filters first and passes on only rows for which each is `TRUE`. A remaining `Filter` node keeps the boundary: merged filters become one `AND`, which still evaluates the second condition if the first is `NULL`.
- **It has no physical operator.** The operators of its content run before those above it.

The circuit of a materialized view evaluates all filters of a scan as one `AND`. `lower_plan_graph_to_circuit` therefore turns `NULL` into `FALSE` for each filter that comes before one that can fail.

**The way to the rows must not tell either.** The planner chooses an index by looking at all rows, also at hidden ones. So an error must not depend on which index it chose ([`scan.rs`](../src/exec/storage/scan.rs)):

- **The key of an index never fails a query.** If it cannot be computed, for example because of a cast, the scan reads the table instead. The conditions of the key are also filters, so the error still comes if a row gets there. An index join then looks up only the columns before that value, and checks the join condition as usual.
- **Comparisons that an index could apply run before all other filters,** also if the scan uses another index or none (`ScanFilters`). They cannot fail once their value is computed. Otherwise, a filter that can fail would see more or fewer rows, depending on the index.

**What can still depend on hidden rows,** because the plan does: the time of a query, the order of rows without `ORDER BY` and with it which of them a `LIMIT` returns, and which error is reported if several rows fail. A join condition that fails for visible rows can also fail with one plan and not with another.

In a [session with a user](SQL.md#users-and-rights), every ordinary view is a boundary, also inside other views, and so is every relation that the statement names. The internal test switch `SqlSession::set_view_boundaries` does the first without a user.

### Relations Read by a User

With a user, `bind_table_factor_query` asks `RelationCatalog::read_access` before it looks at the relation. It then wraps the relation in `BoundSource::Restricted`, which only has the readable columns. Lowering puts the condition of the right in a `Filter` directly above the scan or the view, then a `Boundary`. There is no projection, so a filtered scan can still use an index and be the inner side of an index join.

- **The definition of a view is bound with the current rights of its creator** ([`rights/creator.rs`](../src/rights/creator.rs)), with the same code. If a user created it and it no longer binds, the error is `RightsChanged` and names only the view.
- **A materialized view stores a hash of the rights that it was built with** (`ViewCreator`). `change_rights` puts the new rights into effect, compares the hashes and drops the views that differ ([`db/revocation.rs`](../src/db/revocation.rs)): first all become unreadable, then their slots and the views themselves go. `CREATE` compares the rights again under `catalog_persist_lock`, which `change_rights` takes after the new rights are in effect. So a view is either found or not created. `Database::open` compares them before it binds a definition.
- **A host statement over an ordinary view of a user** stores the version of the rights too (`PlannedStatement::creators`).
- **Statements are refused before their names are looked up** ([`statement/user.rs`](../src/sql/statement/user.rs)), because an error for a missing relation would show which relations exist. `BoundStatement::refused_for_users` then decides once more, without a wildcard.
- **A host can allow only some kinds of statements** ([`statement/kind.rs`](../src/sql/statement/kind.rs)). This is checked twice in the same way: by the syntax, then by `BoundStatement::kind`, also without a wildcard. The set is in `SessionCatalog::allowed`. The definitions of views and triggers inside a statement are not checked.
- **A reader of a view with a user** ([`view_reader.rs`](../src/sql/view_reader.rs)) needs the hash of `ViewCreator` for its own rights. It compares again after reading each batch and before returning it. `change_rights` ends the readers that no longer fit (`ViewCdcHub::revoke_user`), after the new rights are in effect. So a reader that is just being opened either exists by then or fails its own check.
- **Plans belong to a user and a version of the rights** (`PlannedStatement::rights`). A stream compares the version before every batch. No two rights in a process have the same version, also not those of two databases or of one that was opened again.
- **Batches are copied before a user gets them** (`ExecBatch::detached`). A filter over a materialized view leaves the text of hidden rows in the buffers that the batch shares with the view.
- **Errors pass through one function** without a wildcard, in [`rights/errors.rs`](../src/rights/errors.rs). What may name something hidden becomes `Error::Withheld`.

### Subscriptions of a User

A [subscription with the rights of a user](RUST_API.md#copies-with-the-rights-of-a-user-rightsscopers) has them in the predicate of its slot, as text ([`rights/scope.rs`](../src/rights/scope.rs)):

```sql
COALESCE((<condition of the right>), FALSE) AND (<predicate of the subscription>)
```

- **`COALESCE`** keeps the second part away from hidden rows. `AND` evaluates it for `NULL` too, and it may fail.
- **Both texts are bound on their own first.** Otherwise `TRUE) OR (TRUE` could close the parenthesis. Each ends with a line break, which ends a `--` comment.
- **A right without a condition is `TRUE`.** So every slot says which condition it was created with, and `SlotRights::of_slot` compares it with the current right after a restart. It goes by the IDs in the slot, because the names in the scope may belong to other tables by then.
- **`SlotRights::check` runs after an event was read** and before it is handed out. The rights may have changed while the source waited for it.

### Writes of a User

Everything that a user writes is checked against a `WritePolicy` ([`rights/policy.rs`](../src/rights/policy.rs)) in `TxnState`. It has the rights of the user, the rights of every creator of a view in between and the filters of these views. All of them must allow the row. A write of the host through a view of a user has one too, without the rights of a writer.

- **While a statement is bound** ([`statement/user_dml.rs`](../src/sql/statement/user_dml.rs)), the rights are checked before anything else can fail because of the relation. `ScopeColumn::hidden` removes columns from the scope of the target without moving the others, so the plan is the same as for the host. Their names fail like unknown ones.
- **The target only has the rows that the user reads.** For `UPDATE` and `DELETE`, the condition of the right is the first part of the filter. In `UPDATE ... FROM`, `DELETE ... USING` and `MERGE`, the target becomes a `BoundSource::Restricted`.
- **`BoundViewRoute::Table`** runs a write to a table with its policies, in the same `ViewWrite` as writes to views. `refused_for_users` refuses a write without this wrapper, and the executor runs all writes of a user with an empty list of policies until the wrapper sets its own.
- **`ON CONFLICT`** checks the new row before it looks for a conflict (`OwnedTransaction::check_insert`), and then whether the user reads the row that it found (`BoundOnConflict::visible`).
- **Rows are written in the order of their row IDs.** Otherwise an index that the user cannot read could decide which row fails first, and whether another one has changed before.
- **`Written`** tells `rights/errors.rs` which names the user knows for the columns of the table below a view. Errors of a commit can come from views of others and are withheld.
- **Tables have a creator** (`TableHandle::creator`). `Caller::own` allows a change of the schema only to the creator. What is dropped or truncated by its name must still have the ID that was checked.

The rows of [Z-sets](RUST_API.md#z-sets-of-a-user) are checked twice:

- **While planning,** in [`ingest/view.rs`](../src/ingest/view.rs), before the first write and before anything tells whether a key is taken. For this, `resolve_view_chain` adds the right as the highest level of the chain of views.
- **In `TxnState`,** which does not rely on the first check. While a call with policies runs, `insert`, `update`, `delete` and `replace` check each row before they change it. **A table without a policy is refused.** `OwnedTransaction::with_policies` removes them at the end, also after an error or a panic.

### Structural and Semantic Validation (`crates/fdb-query/src/sql/ir/validate.rs`)

[`validate(graph, allow_apply)`](../crates/fdb-query/src/sql/ir/validate.rs) enforces five invariants. It runs before the first and after the last pass of the optimizer, in all builds. Tests also run it after **every** pass in between (`OptimizeConfig::validate_each_pass`), which finds the pass that broke a plan:

1. **Acyclicity & bounds:** `graph.topological_order()` succeeds (no cycles, all `NodeId`s in bounds) and every `ColId` in every node schema and `graph.output_cols` is in bounds and produced by `graph.root`.
2. **Lexical scope check (`validate_scope`):** Walks top-down, propagating enclosing `Apply::correlated_cols` into inner subtrees. Every `ColId` referenced in any expression must be in the node's child schema(s) or in `enclosing_corr`; for `Join`, `eq_keys[i].left` may reference only `left` (or `enclosing_corr`) and `eq_keys[i].right` only `right` (or `enclosing_corr`).
3. **SSA single-definition uniqueness & disjoint join schemas:** No node may output duplicate `ColId`s; no newly minted `ColId` (not passed through from a child) may be defined by more than one reachable node; binary `Join` children must have strictly disjoint output `ColId` sets.
4. **Arity & type consistency:** Every `Values` row length equals `cols.len()`; every `UnionAll` child has the exact column count and `DataType` sequence of `output_cols`; every `JoinKind::Mark` has `mark_col.is_some()`.
5. **`Apply` elimination:** When `allow_apply == false` (every check after Phase 1 decorrelation), any remaining `RelNode::Apply` fails validation.

---

## 5. Stratified Optimizer (`crates/fdb-query/src/sql/opt/`)

[`opt::optimize`](../crates/fdb-query/src/sql/opt/mod.rs) runs four strictly ordered phases over `PlanGraph` without re-entering earlier phases (except one post-reorder cleanup sweep after Phase 3). Behavior is controlled by `OptimizeConfig`:

| `OptimizeConfig` Field | Default | Effect |
| :--- | :--- | :--- |
| `max_rewrite_rounds` | `16` | Maximum fixed-point iterations in Phase 2 (`rewrite.rs`). Each `Boundary` in the plan adds two, since nested ones disappear one after another. |
| `enable_join_reorder` | `true` | Enables Phase 3 DPccp/greedy join ordering + post-reorder cleanup. |
| `enable_multiway_join` | `true` | Enables Phase 3c when join reordering is enabled. The incremental view compiler disables it. |
| `derive_join_filters` | `true` | Enables Phase 3d. |
| `enable_access_paths` | `true` | Enables Phase 4 `_row_id` bound and secondary-index hint extraction. |
| `validate_each_pass` | `true` in tests (`test-hooks`), otherwise `false` | Calls `ir::validate::validate` also after every pass that changes the graph, and checks at the end of Phase 2 that no rewrite has anything left to do. |

`Optimizer` holds the plan and counts its changes. That saves work in two places:

- **A rewrite of Phase 2 only runs again if there was a change since it last found nothing.** `PushDown`, `Simplify` and `Eliminate` can make new work for themselves, so their own changes count too. `CommonConditions` and `Prune` do everything at once.
- **`PlanMeta` stays until the next change.** The last run of `Eliminate`, the order of the joins and the choice of multiway joins often need the same one. Every pass that changes the graph must therefore call `Optimizer::changed`.

For differential equivalence tests, [`opt::decorrelate_only`](../crates/fdb-query/src/sql/opt/mod.rs) (exposed internally via `SqlSession::prepare_unoptimized`) runs only Phase 1 decorrelation and skips rewrites, join ordering, and access-path extraction.

```mermaid
flowchart LR
    IN["Validated PlanGraph\n(may contain Apply)"] --> P1["Phase 1\nsimplify_exprs\n+ copy_simple_ctes\n+ decorrelate"]
    P1 --> P2["Phase 2 (<= 16 rounds)\nsimplify_exprs\n-> factor_common_conditions\n-> pushdown_predicates\n-> prune_columns\n-> eliminate_redundant\n-> remove_unused_joins\n-> filters_enter"]
    P2 --> P2A["Phase 2a, 2b\ngroup_by_keys_only\nextract_band_joins"]
    P2A --> P3["Phase 3\nreorder_joins (DPccp / greedy)\n+ 1 cleanup sweep"]
    P3 --> P3C["Phase 3c\nselect_multiway_joins"]
    P3C --> P3D["Phase 3d\nderive_join_filters"]
    P3D --> P3E["Phase 3e\npass_limits_down"]
    P3E --> P4["Phase 4a\nextract_access_paths\n(_row_id + index_hint)"]
    P4 --> P4B["Phase 4b\nsplit_or_joins\ncompute_needed_groups\nchoose_join_methods"]
    P4B --> P4C["Phase 4c, 4d, 4e\nchoose_index_orders\nchoose_index_groups\nkeep_first_rows"]
    P4C --> OUT["Optimized PlanGraph\n(zero Apply nodes)"]
```

### 5.1 Subquery Decorrelation (`crates/fdb-query/src/sql/opt/decorrelate.rs`)

[`decorrelate`](../crates/fdb-query/src/sql/opt/decorrelate.rs) collects all `RelNode::Apply` nodes in bottom-up topological order so nested subqueries are unnested inside-out. Each `Apply(outer, inner, kind, correlated_cols)` is eliminated by [`unnest_apply`](../crates/fdb-query/src/sql/opt/decorrelate.rs) through a three-tier strategy:

1. **Case 1 — Uncorrelated `Apply` (`correlated_cols.is_empty()`):** Replaced directly with a `RelNode::Join` of matching kind (`Inner`/`Cross`, `Semi`, `Anti`, `Left`, `Single` with a renaming `Project` for `out_col`, or `Mark`), requiring zero domain deduplication. For `Mark { is_in: false }` (`EXISTS`), predicates are split into `eq_keys`/`residual`; for `Mark { is_in: true }` (`IN`), the predicate stays in `residual` so 3-valued `NULL` semantics are preserved.
2. **Case 2 — Direct fast-path unnesting ([`try_direct_fast_unnest`](../crates/fdb-query/src/sql/opt/decorrelate.rs)):** Avoids materializing a deduplicated domain `Distinct` when `inner` has a simple shape over an uncorrelated base subtree:
   - `ApplyKind::Inner` where `inner` is a bare `RelNode::TableFunc { input: None, .. }` -> rewrites directly to streaming `RelNode::TableFunc { input: Some(outer), .. }` with zero join or domain deduplication; when `inner` is `Filter(P, base)` over an uncorrelated `base`, rewrites directly to `Join(Inner, outer, base)` with `P` split into `eq_keys`/`residual`.
   - `ApplyKind::Semi`, `ApplyKind::Anti`, or `ApplyKind::Mark { is_in: false }` where `inner` is an optional top `Project` above one or more `Filter`s over a non-correlated base -> pulls all filter predicates straight into `Join { eq_keys, residual }`. Explicitly skipped for `Mark { is_in: true }` because excluding a `NULL`-filtered row from a subquery differs from `NULL` in an `IN` list.
   - `ApplyKind::Single { out_col }` where `inner` is `Filter(P, base)` or `Project([(c, expr)], Filter(P, base))` with no outer refs in `expr` or `base` -> rewrites directly to `Project(Join(Single, outer, Project(base ++ [out_col])))`.
3. **Case 3 — General Neumann & Kemper unnesting ([`push_dependent_join`](../crates/fdb-query/src/sql/opt/decorrelate.rs)):**
   - Constructs the deduplicated correlation domain `D = Distinct(Project(outer, correlated_cols))`.
   - Recursively pushes the dependent join `D ⋈ inner` down through `inner` while maintaining the output schema invariant `current_domain_cols ++ node_output_cols`.
   - Uses `DependentJoinMemo` to memoize shared DAG nodes (such as a correlated CTE referenced multiple times), cloning memoized outputs through a single renaming `Project` via [`clone_domain_ref`](../crates/fdb-query/src/sql/opt/decorrelate.rs) to keep SSA `ColId`s disjoint.
   - Rejoins `outer` to the unnested result using null-safe equality keys (`IS NOT DISTINCT FROM`) on `correlated_cols == cur_d_cols` so `NULL` correlation values match their domain group cleanly.

#### Subquery Patterns Handled vs. Rejected

| Subquery Pattern | Handling | Exact IR Produced / Error |
| :--- | :--- | :--- |
| Uncorrelated `[NOT] EXISTS`, `[NOT] IN`, scalar `(SELECT ...)`, `LEFT JOIN ON` | Handled (Case 1) | Direct `Join(Semi / Anti / Single / Mark / Left)` with no domain scan. |
| Correlated `[NOT] EXISTS` / `[NOT] IN` / scalar over `Project?(Filter+(uncorrelated))` | Handled (Case 2 fast path) | Direct `Join(Semi / Anti / Mark / Single)` with pulled `eq_keys` / `residual` (except `Mark { is_in: true }`, which uses Case 3). |
| Correlated `Filter`, `Project`, `Distinct`, `Negate`, `UnionAll` | Handled (Case 3) | `Filter` over uncorrelated child becomes `Inner Join(D, child)`; others propagate `D` columns at the front. |
| Correlated **ungrouped** scalar aggregate (e.g., `SELECT (SELECT COUNT(*) FROM o WHERE o.cid = c.id)`) | Handled (Case 3) | Groups by `D`, `Left Join`s `D` with the grouped aggregate (null-safe `eq_keys`), and wraps `COUNT`/`COUNT(*)` in `COALESCE(raw, 0)` so empty groups yield `0` while `SUM`/`AVG`/`MIN`/`MAX` yield `NULL`. |
| Correlated **grouped** aggregate | Handled (Case 3) | Prepends `D` columns to `Aggregate::group_by`. |
| Correlated `Join` inside subquery (left-only, right-only on `Inner`/`Cross`, or both sides correlated) | Handled (Case 3) | Pushes `D` into the correlated side(s); when pushed into both sides, equates `dl` and `dr` with null-safe `eq_keys` and drops duplicate `dr` columns. |
| Correlated `Window` inside subquery | Handled (Case 3) | Prepends `D` columns to `Window::partition_by`. |
| Correlated `ORDER BY` with `LIMIT` and/or `OFFSET` | Handled (Case 3) | Rewrites per-outer-row slicing to `Window(ROW_NUMBER() OVER (PARTITION BY D ORDER BY ...))` -> `Filter(rn > offset AND rn <= offset + limit)` -> `Project` dropping `rn`. Unbounded correlated `ORDER BY` (no `LIMIT`/`OFFSET`) drops the `TopK`. |
| Correlated `VALUES` inside subquery | Handled (Case 3) | 0 rows -> `Empty`; 1 row -> `Project` over `D`; > 1 rows -> `UnionAll` of `Project`s over `D`. |
| Recursive CTE that reads the outer row | Handled (Case 3) | Copies the `RecursiveGroup` with `D` in front of the columns of every anchor, step and self-reference, and of the `USING KEY` key columns. All outer rows then share one recursion. A keyed step that can return rows for an empty frontier is semi-joined to the frontier's `D`, so that each outer row stops on its own. |
| `LATERAL` derived tables & table functions (`INNER`, `CROSS`, `LEFT`, comma joins) | Handled (Case 1 / 2 / 3) | Lowers to `ApplyKind::Inner` or `ApplyKind::Left`. Bare lateral `TableFunc` streams directly as `TableFunc { input: Some(outer) }`; general lateral subqueries (including `ORDER BY ... LIMIT k` and `TableFunc` inside subqueries) decorrelate through `push_dependent_join`. `RIGHT`/`FULL`/`ASOF JOIN LATERAL` are rejected at bind time. |
| `ARRAY(SELECT ...)` subqueries (correlated or uncorrelated) | Handled via binder lowering | Rewrites in `wrap_array_subquery_hir` to `COALESCE((SELECT ARRAY_AGG(col [ORDER BY ...]) FROM subq), ARRAY[]::T[])`, then unnested as a normal scalar subquery. |
| Subqueries in `VALUES`, `GROUP BY`, `LIMIT`/`OFFSET`, DML scalar targets, or set-op `ORDER BY` | Rejected at bind time | Disallowed by `ExprFlags::VALUES` / `ExprFlags::SCALAR_ONLY` / `bind_expr_no_scope` ([`expr.rs`](../crates/fdb-query/src/sql/binder/expr.rs)). |
| Scalar or `IN (SELECT ...)` subqueries whose column count does not match the left side | Rejected at bind time | One column for a scalar, `n` for a row of `n` values ([`expr.rs`](../crates/fdb-query/src/sql/binder/expr.rs)). |
| Correlated reference inside a node with no pushdown rule (e.g., `Scan` carrying an outer ref directly, `ViewScan`, `Empty`, or residual `Apply`) | Rejected in decorrelator | `Error::SqlPlan("cannot decorrelate subquery containing ...")` ([`decorrelate.rs`](../crates/fdb-query/src/sql/opt/decorrelate.rs)). Under normal lowering, `Scan` filters start in a parent `Filter` node so this catch-all is defensive. |

---

### 5.2 Fixed-Point Logical Rewrites (`crates/fdb-query/src/sql/opt/rewrite.rs`)

Phase 2 iterates up to `max_rewrite_rounds` (default `16`) until no rewrite finds anything. Each round executes these in order, and leaves out those that have nothing to do since the last change:

1. `simplify_exprs`
2. `factor_common_conditions`, only for queries
3. `pushdown_predicates`
4. `prune_columns`
5. `eliminate_redundant`
6. `remove_unused_joins`, see [rules for whole operators](#rules-for-whole-operators)
7. `filters_enter`, only for queries: filters and depth limits [enter a recursion](#rules-for-whole-operators)

#### Complete Rewrite Rules Catalog

| Sub-pass | Rule | Matches | Produces | Preconditions & Safety Guards |
| :--- | :--- | :--- | :--- | :--- |
| **2a. `simplify_exprs`** | Unary `+` elimination | `+(e)` | `e` | Always. |
| 2a | Double `NOT` elimination | `NOT (NOT e)` | `e` | `e.inferred_type(cols) == Some(DataType::Bool)`. |
| 2a | `NOT IS [NOT] NULL` flip | `NOT (e IS NULL)` / `NOT (e IS NOT NULL)` | `e IS NOT NULL` / `e IS NULL` | Always. |
| 2a | Negated comparison flip | `NOT (a <op> b)` for `=`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM` | `a <flipped_op> b` | Safe for floats and `NULL` because `fdb` uses strict total order (`total_cmp`) and `NULL` stays `NULL`. |
| 2a | `AND`/`OR` chain flattening & identity/absorbing simplification | Contiguous `AND` or `OR` binary trees | Balanced tree via `fold_balanced_mir`; drops identity (`TRUE` for `AND`, `FALSE` for `OR`); folds to absorbing literal (`FALSE` for `AND`, `TRUE` for `OR`) | Full absorption requires all preceding operands to pass `is_infallible` (`Col`, `Literal`, or `IsNull`/`IsNotNull` of an infallible expr); otherwise keeps preceding fallible operands and truncates after the absorbing literal. |
| 2a | Constant/non-null `IS [NOT] NULL` folding | `NULL IS [NOT] NULL`, `lit IS [NOT] NULL`, `col IS [NOT] NULL` | `TRUE` / `FALSE` | For `Col(c)`, requires `!cols[c].nullable`. |
| 2a | Empty / singleton `IN` simplification | `e IN ()`, `e NOT IN ()`, `e IN (x)` | `Literal(negated)` (empty) or `e = x` (singleton) | Empty requires `is_infallible(&e)`; singleton requires `!negated`. |
| 2a | Redundant `CAST` removal | `CAST(e AS T)` | `e` | `e.inferred_type(cols) == Some(T)`. |
| 2a | Leading non-null `COALESCE` fold | `COALESCE(non_null_lit, ...)` | `non_null_lit` | First argument is a non-`NULL` `MirExpr::Literal`. |
| 2a | Safe constant folding | Any non-literal `MirExpr` | `MirExpr::Literal(val)` | `!expr.has_cols() && !expr.has_params() && !expr.is_non_deterministic()` (skips `random()` / `setseed()`) AND `eval_expr` succeeds with `Ok(val)` (errors such as `1 / 0` are left unfolded to preserve untaken error branches). |
| 2a | Predicate-list CNF normalization | `Filter::predicates`, `Join::residual`, `Scan::pushed_filters` | Flattens top-level `AND`, drops `TRUE`, deduplicates, collapses any `FALSE`/`NULL` conjunct to `[FALSE]`. Conjuncts stay flat and keep their written order, however many there are, because an earlier one may guard a later one that can fail. | Always. |
| **2a. `factor_common_conditions`** | Common conditions of an `OR` | `(a AND b) OR (a AND c)` in a list of predicates | `a AND (b OR c)`, and `a` alone for `a OR (a AND b)` | `a` cannot fail, or is the first condition in each part. Only for queries, `UPDATE` and `DELETE` have no such pass and views keep their circuits. |
| **2b. `pushdown_predicates`** | Join residual equi-key extraction & single-side `ON` pushdown | `Join` with non-empty `residual` | Moves `left_expr = right_expr` into `eq_keys`; pushes left-only residual into `Filter(left)` and right-only residual into `Filter(right)`; upgrades `Cross` -> `Inner` if `eq_keys` becomes non-empty. | Equi-key extraction skipped for `JoinKind::Mark { is_in: true }`. Left-only push only for `Inner`/`Cross`; right-only push for `Inner`/`Cross`/`Left`/`Semi`/`Anti`. |
| 2b | `Filter` into `Scan` | `Filter(Scan)` | Merges CNF conjuncts into `Scan::pushed_filters` (deduplicated, after the existing ones), removes `Filter`. | `ref_count(Scan) == 1`. |
| 2b | `Filter` fusion | `Filter(Filter(x))` | Single `Filter(x)` with deduplicated union of predicates. | `ref_count(inner Filter) == 1`. |
| 2b | `Filter` through `Project` | `Filter(Project(x))` | Substitutes output `ColId`s with projected `MirExpr`s and pushes into `Project(Filter(x))`; keeps non-substitutable predicates above. | `ref_count(Project) == 1` and every referenced `ColId` maps to an `is_cheap_substitutable` expr (`Col`, `Literal`, or `Param`). |
| 2b | Outer-join weakening (`LEFT`/`FULL` -> `LEFT`/`INNER`) | `Filter(Join(Left \| Full, L, R))` | Rewrites `Left` -> `Inner` when any conjunct rejects `NULL` right columns; rewrites `Full` -> `Inner` when both sides reject `NULL`, `Full` -> `Left(L, R)` when left rejects `NULL`, or `Full` -> `Project(L.*, R.*)(Left(R, L))` when right rejects `NULL`. | `ref_count(Join) == 1`; [`is_null_rejecting`](../crates/fdb-query/src/sql/opt/rewrite.rs) handles `GREATEST`/`LEAST` conservatively (rejecting `NULL` only when *every* argument rejects `NULL`). |
| 2b | `Filter` through `Join` | `Filter(Join(L, R))` | On `Inner`/`Cross`: pushes left-only to `L`, right-only to `R`, cross-side equalities to `eq_keys`, other cross-side to `residual`, column-free kept above. On `Left`/`Semi`/`Anti`/`Single`/`Mark`: pushes left-only to `L`, keeps all others above. On `Full`: keeps all non-converting predicates above. | `ref_count(Join) == 1`. |
| 2b | `Filter` through `Distinct` / `Negate` | `Filter(Distinct(x))` or `Filter(Negate(x))` | `Distinct(Filter(x))` / `Negate(Filter(x))` | `ref_count(child) == 1`. |
| 2b | `Filter` (`HAVING`) through `Aggregate` | `Filter(Aggregate(x))` | Pushes conjuncts referencing only `group_by` columns into `Aggregate(Filter(x))`; keeps aggregate-referencing or column-free predicates above. | `ref_count(Aggregate) == 1` AND `!group_by.is_empty()` (never pushes past ungrouped aggregates because empty input still emits 1 row). |
| 2b | `Filter` through `Window` | `Filter(Window(x))` | Pushes conjuncts referencing only plain-column `partition_by` `ColId`s below `Window`. | `ref_count(Window) == 1` and `!part_cols.is_empty()`. |
| 2b | `Filter` through `UnionAll` | `Filter(UnionAll([b_0, ...]))` | Remaps `output_cols -> branch_cols` and pushes `Filter` into every branch. | `ref_count(UnionAll) == 1`. |
| 2b | `Filter` into `Boundary` | `Filter(Boundary(x))` | Pushes conjuncts that cannot fail into `Boundary(Filter(x))`, keeps the others above. | `ref_count(Boundary) == 1` and [`is_infallible_pred`](../crates/fdb-query/src/sql/opt/rewrite.rs). |
| **2c. `prune_columns`** | Top-down dead-column elimination | Every `RelNode` in reverse topological order | Unions live `ColId`s from all parents (handling shared DAG nodes safely); retains only live columns on `Scan` (plus cols used by `pushed_filters` and `row_id_range`), `ViewScan`, `Project`, `Aggregate::aggs`, `Window::funcs`, `Values`, `Empty`, and `UnionAll` (inserting alignment `Project`s on branches whose post-pruning schema differs). Drops any `Window` whose `funcs` becomes empty. | `Distinct` and `Negate` mark all input columns live; `Aggregate` keeps all `group_by` keys live; `Apply` keeps full `outer` and `inner` schemas live. |
| **2d. `eliminate_redundant`** | Empty-predicate `Filter` removal | `Filter { predicates: [] }` | Replaced by `input`. | Always. |
| 2d | Constant-false / `Empty` propagation | `Filter` (with `FALSE`/`NULL` or `Empty` input), `Scan` (with `FALSE`/`NULL` in `pushed_filters`), `Project(Empty)`, `Distinct(Empty or Negate or Project(Negate))`, `Negate(Empty)`, `Window(Empty)`, grouped `Aggregate(Empty)`, `Join` with empty annihilating side (`Inner`/`Cross`/`Semi` if either empty; `Left`/`Anti`/`Single`/`Mark` if left empty; `Full` becomes `Project(L, NULLs)` if right empty or `Project(NULLs, R)` if left empty), `UnionAll` with all empty inputs | Replaced by `RelNode::Empty { cols }` (or null-padded `Project` for one-sided empty `Full`). On `Anti` join with empty right, replaced by `left`. On `UnionAll`, drops empty branches (if 1 remains, becomes a renaming `Project`). | Never turns ungrouped `Aggregate(Empty)` into `Empty` (preserves 1-row `COUNT(*) = 0` semantics). |
| 2d | `TopK` elimination | `TopK` | `Empty` if `offset.is_none()` and (`limit == Some(Literal(Int64(0)))` or (`limit.is_none()` and `input` is `Empty`)); bypasses `TopK` if `order_by` is empty and both `limit` and `offset` are `None`. | Retains any `TopK` with a non-zero `limit` or any `offset` so negative/invalid runtime bounds are still validated. |
| 2d | Identity `Project` removal | `Project { input, exprs }` | Replaced by `input`. | `exprs` maps every input `ColId` to itself in exact schema order. |
| 2d | `Boundary` removal | `Boundary(x)` | Replaced by `x`, or by `Empty` if `x` is empty. | `x` consists of `Project`s above a `Scan`, `ViewScan` or another `Boundary`. |
| 2d | `Project` fusion | `Project(Project(x))` | Single fused `Project(x)` with substituted expressions. | Inner `Project` has `ref_count == 1`, and every inner expression is either `is_cheap_substitutable` (excluding non-deterministic `random()`/`setseed()`) or referenced at most once by the outer `Project` (prevents duplicating expensive or volatile expressions). |
| 2d | Redundant `Distinct` elimination | `Distinct(x)` | Replaced by `x`. | `is_unique_on(&meta.unique_keys[x], &meta.output_schema[x])` (input already has a unique key). |
| 2d | Inner order-only `TopK` stripping | `TopK { limit: None, offset: None }` beneath `Filter`, `Aggregate`, `Distinct`, `TopK` (with non-empty `order_by`), `Join`, or `UnionAll` | Bypassed by its parent (looking through unshared `Project` chains). | Every skipped `Project` and the stripped `TopK` have `ref_count == 1`. |

---

### 5.3 Statistics, Cardinality, and Unique-Key Propagation (`crates/fdb-query/src/sql/opt/stats.rs`)

[`compute_meta`](../crates/fdb-query/src/sql/opt/stats.rs) computes `PlanMeta` (`output_schema`, `ref_counts`, `unique_keys`, `stats`, and `dbsp_compat`) in a single bottom-up topological pass over `PlanGraph`.

#### Base Table Row Estimates (`TableStatsProvider`)

`Database` implements `TableStatsProvider` by calling `self.split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)` ([`src/btree/mod.rs`](../src/btree/mod.rs)) and flooring `est_row_count` at `1.0` (fallback `100.0` on error):

- **Height-1 B+ tree (single PAX leaf root):** reads `leaf.estimated_live_rows()` directly.
- **Height >= 2 B+ tree:** walks **only internal B+ tree pages** (zero leaf page I/O) to estimate the overlapping leaf count and calls `TableHandle::estimate_rows`, which multiplies by an EWMA `est_rows_per_leaf` when populated or falls back to `min(leaves * (slot_capacity * 3 / 4), next_row_id - start)`.
- **The leaves are extrapolated** if the walk stops above the last level of inner pages (`estimate_leaves`). Of the pages where it stops, and below each one that it reads, it reads two: the one in the middle stands for the others, and the last one counts for itself. If rows are only added at the end, the last one has up to twice as many leaves as the others, because a split leaves half of a page behind.
- **The rows per leaf are not stored.** A leaf split, `VACUUM` and a cursor that reads the whole table measure them. After opening the database, the fallback is only a guess, which was half of the real rows in some tables. So the first [sample](#column-statistics-eng-6) sets them too, unless they are known or its leaves have no rows. A plan that needs the sample anyway takes it before it asks for the size (`TableStatsProvider::learn_size`), and the rows of the last edition are corrected, so that nobody takes the difference for growth. Other plans use the guess.
- `avg_row_bytes` sums fixed per-type estimates (`estimate_type_bytes`: `Bool` = 1, `Int32`/`Float32` = 4, `Int64`/`UInt64`/`Float64`/`Timestamp` = 8, `VarChar`/`VarBytes` = 24), floored at `8`.
- `RelNode::ViewScan` has the rows of the view, from `TableStatsProvider::view_rows` (ST-10). Each run stores the sum of its weights, so nothing has to be read, and rows that a later run removes do not count. For circuits, and without a database, `est_rows = 100.0`. Its unique keys come [from its definition](#the-keys-of-a-view). A missing `TableStats` entry falls back to `1000.0`.
- `RelNode::TableFunc` has the rows that the execution will return, from `TableStatsProvider::table_func_rows` (ST-16), if its arguments have no column, no native function and no `random()`. [`known_rows`](../crates/fdb-query/src/exec/pipeline/table_func.rs) evaluates them with the code of the execution. The values of a `generate_series` then count as all different, but not as a unique key, because rewrites use those. Otherwise, and always for circuits, a `generate_series` has 100 rows and an `unnest` 4 for each row of the input.
- Unit tests inject deterministic stats via `StaticStatsProvider`.

While a statement is prepared, `SessionCatalog` remembers each answer in [`PlanAnswers`](../src/sql/stats.rs): the indexes, sizes and column statistics of a table, and the matches of a key. So each question is answered once, and all parts of a plan use the same numbers, even if others write meanwhile. An execution does not remember anything, and asks again.

#### Column Statistics (ENG-6)

`TableStatsProvider::column_stats` returns one `ColumnStats { ndv, max_freq, null_frac }` per column. It is separate from `table_stats` because it can read leaves. `compute_meta` only asks for it if the plan contains more than scans, filters, projections, `ORDER BY ... LIMIT` and boundaries. The choice of an index never asks, and neither do `UPDATE` and `DELETE` of one table.

`SessionCatalog::column_stats` ([`sql/stats.rs`](../src/sql/stats.rs)) uses the sample that is kept with the table:

- **The keys of an index** are not part of it. The first plan that needs to know how many different values the first columns of an index have counts them on up to 8 leaves (`estimate_prefix_ndv`). `TableStatistics::index_keys` keeps the numbers until the next edition of the table.
- **Taking it** reads up to `STATS_SAMPLE_LEAVES = 8` PAX leaves, one at the start of each of 8 evenly spread morsels, and counts the values of every live row on them (`btree::sample_leaf`). The checkpoint gate and the SMO lock are taken for each leaf anew, so writers wait for one leaf at most. The table is looked up again each time, and the sample ends if it was dropped or truncated meanwhile. The last leaf of the table is read as a ninth one, only for the [order of the columns](#the-newest-rows).
- **Values are compared** by their canonical join-key encoding, so `3` and `3.0` are one value. Overflow pages are never read: the number of its first page stands for a long value, so planning needs little memory however long the values are. A long value that repeats therefore counts as several, and NDV is too high for such a column. That affects estimates only.
- **What is kept** is a [`SampleSummary`](../crates/fdb-query/src/sql/opt/stats.rs) with a few numbers for each column, and up to 512 rows to [try filters on](#sampled-rows). The statistics are worked out from them for the current number of rows, so a sample stays useful while the table grows.
- **The estimates:** when the sample covers the table, the counts are exact. Otherwise NDV starts from the GEE estimator, `sqrt(N/n)·f1 + Σ_{j≥2} f_j` (values seen once scale up; repeated values do not), and counts [values that lie together](#values-that-lie-together) as well. `max_freq` is the sample frequency of the most common value. If the column is the first one of an index, the NDV comes from that index instead. It is read together with the sample, and grows with the table like the estimate of the sample.

`CatalogStats` (no catalog) and `StaticStatsProvider` have no column statistics, and every formula below falls back to its heuristic.

#### Values that lie together

Rows that are written together often share a value, such as the events of a session. Each value is then seen several times on its leaf, and the GEE estimator would not scale it. So `ColumnSummary::distinct` uses (ST-17):

`min(sqrt(N/n)·f1 + N/n·together + others, N·changes/pairs)`

- **`together`** are the values that were seen several times, but only on one leaf. Each one stands for `N/n` others.
- **`changes` and `pairs`** are the limit, because there cannot be more values than runs of equal ones. `pairs` are neighbours on a leaf in the order of their `RowId`s, and `changes` those that differ.
- **If the column rises with the rows** ([the newest rows](#the-newest-rows)), its values do not come back, so `f1` is scaled with `N/n` too. Integers also have no more values than there are from the first to the last one. That limit grows with the table.
- **The GEE estimator alone** is used for a sample of a single leaf, which does not tell whether a value comes back. It is also used with fewer changes than leaves, unless there is a limit from integers. One change more or less would then be hundreds of values.

Eight leaves do not tell whether a value comes back on another one. So random values with more distinct ones than sampled rows are still wrong by about 10 times.

#### The keys of a view

A materialized view keeps its [`ViewKeys`](../crates/fdb-query/src/sql/opt/view_keys.rs), which `TableStatsProvider::view_keys` hands to the planner (ST-18):

- **`unique`** are the columns that no two of its rows have alike, such as those of its `GROUP BY` or `DISTINCT`. They are worked out once, when the view is registered, by `compute_meta` on the plan of its circuit.
- **Only the definition counts.** An index can be dropped while the view lives, so the key of a table below gives no key, and neither does the key of a view below.
- **A wrong key would give wrong rows,** because rewrites remove joins and `DISTINCT` with it. Circuits and queries encode the keys of groups with the same function, so `0.0`, `-0.0`, `NaN` and `NULL` are the same groups for both. Every published state of a view has its keys.
- **The plan still depends on the view** after its join was removed, because `view_stamps` come from the query before the rewrites. So a prepared statement notices a view that was dropped and created with another key.
- **Distinct values:** a key of one column has as many as the view has rows. `origins` names the columns that come unchanged from a table. These have at most the values of the table, if it has a sample already. The plan does not take one, because it does not read the table.

The circuits of views see no keys.

#### Sampled rows

A plan that needs column statistics also asks `TableStatsProvider::filter_share` for the share of the rows that pass the filters of a scan ([`opt/sample.rs`](../crates/fdb-query/src/sql/opt/sample.rs)):

1. **All filters without parameters are evaluated together** on the sampled rows, with the code that scans use. So conditions that belong together, such as a country and its language, are not counted twice. Only filters that cannot fail are tried, and none that calls a native function.
2. **If no row passes,** the shares of the single filters are multiplied. For `column = value`, that is one of the distinct values. The result is at most half a row of the sample.
3. **`column = $1`** counts as one of the distinct values.
4. **If filters fix the first columns of an index,** the matches in the index count if they are fewer. So a rare value is recognized even if it is not in the sample.
5. **Everything else** keeps the fixed share of `estimate_filter_selectivity`, and so do the circuits of views.

The rows are chosen at random from the sampled leaves, but always the same ones for the same edition of a table. Values of more than 64 bytes are left out, and filters on such a column are not tried. The rows of a table have at most 256 KB, and those of all tables 16 MB, together with the values of the next section. Above that, a new sample has none. They are never stored or shown.

#### The newest rows

The 8 leaves of a sample are the first ones of 8 equal parts of the table, so they have none of the newest rows. But many columns rise with the rows, such as the time of an event. [`RowOrder`](../crates/fdb-query/src/sql/opt/row_order.rs) says for these how many rows are behind a certain value (ST-15):

- **What is kept:** 16 values of each of the 9 leaves at equal distances, with the smallest and the largest one, and the `RowId`s at the same places. That is about 1.2 KB for a column, for at most 64 columns of a table.
- **Which columns:** numbers and timestamps. None of the 16 values may fall from one leaf to the next, and the largest one of the first leaf has to be below the smallest one of the last leaf. A column with a leaf that only has `NULL` has no order. Neither has `updated_at` once a few of the old rows were updated.
- **Which filters:** `<`, `<=`, `>`, `>=` and `BETWEEN` with something that needs no column. All those of a scan together give one range of rows. The share of the other filters is multiplied with it, and an index that knows fewer matches still wins.
- **Between two leaves,** each of the 16 values rises evenly with the `RowId`. How full the leaves are counts too, so deleted rows do no harm.
- **Rows that came after the sample** have the `RowId`s up to the next free one. Their values go on at the pace between the last two leaves, so "the last hour" is not empty until the next edition.

The last leaf counts for nothing else. Otherwise, a state that only the newest rows have would look as frequent as an eighth of the table.

**Editions.** [`TableStatistics`](../src/db/statistics.rs) decides when a sample is out of date. It counts each row that is inserted, updated or deleted, also before its commit. Changes to a quarter of the rows, and at least 64, wake the thread `fdb-statistics`, which compares the table with the last *edition*:

| Compared with the last edition | New edition |
| --- | --- |
| At least twice as many rows | At once |
| At most half as many rows, or changes to at least half as many rows as there were | At most every 10 seconds |
| Anything else | No |

The numbers of rows are estimates. In a table that had more rows before, they can be half as large again as the real ones. So changes to half of the rows are enough, and an `UPDATE` of all rows always counts. Rows that were deleted are still in the estimate until `VACUUM`, so a check counts the rows that are left on up to 8 leaves to know what half is. Fewer than 64 rows count as 64. If a new edition would come too early, the thread checks the table again when the 10 seconds end. It also repeats a check that failed, each time after twice as long. Otherwise it sleeps without a timer, and reading never wakes it. With a new edition, a sample that somebody has used since the last one is replaced, and any other is removed. `TRUNCATE` and `ALTER TABLE` remove it too, and `TRUNCATE` and `VACUUM` lead to a check. Statements only take the first sample of a table themselves. An error never makes them fail: they are planned without a sample. The thread never reads temporary tables. The session that owns them checks and samples them when it plans a statement.

`compute_meta` propagates a `ColumnEstimate { ndv, max_freq, origin, recursive }` per `ColId` in `PlanMeta::col_stats`:

- **Scan:** the table's statistics, with `origin = (table, column)`. A column pinned by an equality to a constant has NDV 1 and no origin.
- **Project and Values:** a projected column reference copies the estimate and a projected constant has NDV 1. Each `VALUES` column has NDV equal to its row count.
- **Filter, Join, Sort, TopK and other nodes** keep their inputs' estimates, since column IDs are unique. Consumers cap an NDV at their input rows.
- **UnionAll:** NDVs add up.
- **RecursiveSelfRef:** marked `recursive`, with NDV `SELF_REF_EST_ROWS = 100`.
- **RecursiveGroup / RecursiveOutput:** see [recursive cardinality](#recursive-cardinality) below.

#### Recursive Cardinality

[`recursive_member_estimate`](../crates/fdb-query/src/sql/opt/stats.rs) estimates each member of a recursive group. Each self-reference counts as `SELF_REF_EST_ROWS = 100` rows, so the step's fanout is its estimate divided by 100. The member then produces `anchor · Σ_{i=0..8} fanout^i` rows over `RECURSION_ESTIMATE_DEPTH = 8` rounds. That is capped by its domain: the product of its columns' domains for `UNION` and of its key columns' domains for `USING KEY`. A column's domain is the sum of the NDVs feeding it from anchors and steps. A value read back from the recursion adds nothing, and a computed column (such as `depth + 1`) is unbounded. A reachability query `r(v)` over edges with `NDV(dst) = 200` is therefore estimated at most 201 rows (the anchor value plus the destinations), and a `UNION ALL` walk with a depth column follows the fanout. A member whose group has no anchor rows estimates 0. `RecursiveOutput` copies the member's estimate, with each column's NDV set to its domain.

#### Selectivity and Cardinality Formulas

Filter selectivity uses deterministic heuristics; joins, groups and distinct use column statistics when both sides have them:

| Expression / Operator | Formula (`crates/fdb-query/src/sql/opt/stats.rs`) |
| :--- | :--- |
| Empty predicate list / `Literal(true)` | `1.0` |
| `Literal(false)` or `Literal(Null)` | `0.0` (short-circuits entire conjunct list) |
| `=`, `IS NOT DISTINCT FROM` | `0.1` per conjunct |
| `<`, `<=`, `>`, `>=`, `BETWEEN` (non-negated) | `0.33` per conjunct |
| `IS NULL` | `0.05` |
| `IS NOT NULL` | `0.95` |
| `IN (k items)` (non-negated) | `min(0.1 * k, 0.8)` |
| `A OR B` | `clamp(s1 + s2 - s1 * s2, 0.0, 1.0)` |
| Any other predicate (`!=`, `LIKE`, `NOT IN`, etc.) | `0.5` |
| Full unique-key equality override | If every `ColId` of any `unique_key` is equality-constrained against column-free expressions: `min(1.0 / max(base_rows, 1.0), sel)`. Otherwise clamped to `[1.0 / max(base_rows, 1000.0), 1.0]`. |
| `Join` (inner base, [`estimate_join_rows`](../crates/fdb-query/src/sql/opt/stats.rs)) | `0.0` if either side is `0.0`; else if `eq_keys == 0`: `l_rows * r_rows`; else if a table behind the keys has been sampled (ST-11): `l_rows * r_rows / max(D_l, D_r)`, but at most the rows of the other side of a unique key. `D` is the product of the `ndv` of all key columns of a side, at most the rows of its table **without** filters. If only one side has a unique key, the other one counts its column with the most distinct values instead of the product, because more combinations would match nothing. A pair of keys with a calculation halves the result, and `heavy` below still is a lower bound. Without a sample, which circuits never have: if both keys unique: `min(l_rows, r_rows)`; else if right unique: `l_rows`; else if left unique: `r_rows`; else non-unique many-to-many: with statistics for the first key pair (ENG-6), `max(l_rows * r_rows / max(ndv_l, ndv_r), heavy)`, where `heavy = f_l * l_rows * f_r * r_rows` when both keys share an origin column (a self-join on a skewed column) and `0` otherwise; without them, `l_rows * r_rows / max(l_rows, r_rows)^0.75`. Either is multiplied by `0.5^(eq_keys - 1)` and clamped to `[1.0, l_rows * r_rows]`. The result is multiplied by `estimate_filter_selectivity(residual)` and floored at `1.0`. Join ordering (DPccp and greedy) passes the same key statistics. |
| `Join` outer/semi/anti/single/mark | `Left`: `max(inner_est, l_rows)`; `Full`: `max(inner_est, l_rows + r_rows)`; `Semi`/`Anti`: with a sampled table behind the keys and no other condition, the share of the keys of the left side that the right side still has (`Anti`: the rest, at least 5 %), otherwise half of `l_rows`. At least `1.0`, or `0.0` if `l_rows == 0.0`; `Single`/`Mark`: `l_rows`. |
| `Aggregate` | Ungrouped: `1.0`. Grouped on a superset of an input unique key: `in_rows`. With statistics for every grouping column: `min(Π ndv, in_rows)`. Otherwise: `max(0.2 * in_rows, 1.0)` (or `0.0` if `in_rows == 0.0`). |
| `Distinct` | If input has any unique key: `in_rows`. With statistics for every column: `min(Π ndv, in_rows)`. Otherwise: `max(0.5 * in_rows, 1.0)` (or `0.0` if `in_rows == 0.0`). |
| `TopK` | If `limit` is non-negative `Literal(Int64(k))`: `min(in_rows, k)`. |
| `UnionAll` | Sum of `est_rows` across all `inputs`. |

#### Unique Keys and Advisory `dbsp_compat`

- **`unique_keys`:** Seeded on `ViewScan` from [the definition of the view](#the-keys-of-a-view), and on `Scan` from `_row_id`, any `PRIMARY KEY` index, and any `UNIQUE` index whose columns are all `NOT NULL` (when all key columns are present in `Scan::cols`). Preserved through `Filter`, `Negate`, `Window`, `TopK`, and `Project` (when all key columns are projected directly); propagated through `Join` (preserving left keys on `Semi`/`Anti`/`Single`/`Mark` or when right key is unique, right keys on `Inner` when left key is unique, or combining `left_pk ++ right_pk` otherwise); reset to `[group_by]` on `Aggregate` and augmented with full output schema on `Distinct`. Used by `eliminate_redundant` (dropping no-op `Distinct`), `estimate_filter_selectivity` (unique point lookup), `estimate_join_rows` (PK/FK cardinality), and `join_order.rs`.
- **`PlanMeta::dbsp_compat`:** Classifies nodes as `Linear`, `Bilinear`, `Stateful`, or `BatchOnly(reason)` (noting that `_row_id` only marks a `Scan` `BatchOnly` if that `ColId` is actually consumed elsewhere in the plan). As documented on `DbspCompat` in [`ir/mod.rs`](../crates/fdb-query/src/sql/ir/mod.rs), this metadata is currently **advisory with no consumer in the code**; actual materialized-view admissibility checks live on HIR in [`src/sql/views.rs`](../src/sql/views.rs).

---

### 5.4 Join Ordering and Build-Side Orientation (`crates/fdb-query/src/sql/opt/join_order.rs`)

[`reorder_joins`](../crates/fdb-query/src/sql/opt/join_order.rs) walks reachable nodes top-down to locate maximal connected subtrees of `JoinKind::Inner` and `JoinKind::Cross` nodes via `collect_inner_hypergraph`:

- **Reordering barriers:** `Single`, `Mark`, `Full` and `Asof` joins, non-join operators, and shared join nodes (`ref_count > 1`, unless the shared node is the hypergraph root itself) act as opaque leaves and are never reordered across.
- **Exact DPccp (`n <= DPCCP_MAX_RELATIONS = 10`):** [`solve_dpccp`](../crates/fdb-query/src/sql/opt/join_order.rs) builds leaf adjacency masks from predicates touching >= 2 leaves, partitions leaves into connected components, and enumerates connected subgraphs (`enumerate_csg`) and their connected complements (`enumerate_cmp`) over `u32` bitmasks in increasing subset size. Disconnected components (if any) are merged greedily at the end by lowest `est_rows`.
- **Greedy fallback (`n > 10`):** [`solve_greedy`](../crates/fdb-query/src/sql/opt/join_order.rs) repeatedly merges the pair of active subtrees minimizing `combine_dp_entries(...).cost`. Predicate bitmasks (`IndexedPred::mask`) are `u64`, so leaves at index `>= 64` receive mask `0` during greedy cost scoring (though `materialize_join_tree` still attaches all predicates accurately by `ColId` sets).
- **Build-side orientation & cost model (`combine_dp_entries`):** For every candidate join `(e1, e2)`, the optimizer orients the **smaller estimated input on the right** (the `HashJoinBuild` side): if `e1.est_rows >= e2.est_rows`, `left = e1, right = e2`, else swapped. The step cost is:
  ```text
  step_cost  = 2.0 * right.est_rows + 1.0 * left.est_rows + est_rows + cross_penalty
  total_cost = left.cost + right.cost + step_cost
  ```
  where `cross_penalty = 10.0 * (left.est_rows * right.est_rows)` when `eq_count == 0` (heavily penalizing Cartesian products) and `0.0` otherwise.
- **In a recursive step (PL-19),** the rows of the recursion stay on the left. The cost of everything on the right counts for one of 16 rounds. If the right side is a table with statistics and an index on the key, looking up the rows of the first round may cost less, and then that counts. So tables are only joined with each other before the recursion if that is cheaper. From one starting node, a step looks up its edges and their nodes. From thousands, it first joins all edges with their nodes.
- **`Left`, `Semi` and `Anti` joins (PL-11, [`outer.rs`](../crates/fdb-query/src/sql/opt/join_order/outer.rs))** take part in queries, but are barriers in the circuits of views. `(a LEFT JOIN r) JOIN b` becomes `(a JOIN b) LEFT JOIN r` if that is cheaper. The right side of such a join is a leaf that can only be joined as the right side, after all tables that its condition names.
  - They stay where they are if a condition of an inner join above uses a column of the right side, if any condition among these joins can fail or calls a native function, if the inner joins have a cycle, and in the steps of recursions.
  - Of orders that cost the same, the one with the left joins last wins, because a `LIMIT` can then go below them.
  - Projections that only leave out columns are no barrier. If there were any, a projection above the joins returns the columns from before.
- After `reorder_joins` changes the graph, `opt::optimize_with_config` runs one cleanup pass of `pushdown_predicates`, `prune_columns`, and `eliminate_redundant`.

#### Phase 3c · Cyclic inner joins

After binary ordering, [`select_multiway_joins`](../crates/fdb-query/src/sql/opt/wcoj.rs) collects the maximal inner-join trees again. It groups ordinary column equalities into variables, then repeatedly removes variables held by only one input and inputs whose variable sets are contained in another input. This GYO reduction leaves the cyclic core. For example, `R(a,b), S(b,c), T(a,c)` survives intact, while an attached `U(c,d)` drops out. Eligible cores have 3–12 distinct inputs and 2–16 shared variables. Recursive inputs stay outside the rewrite.

With `multiway_join = auto` the two candidate costs both include the sum of input sizes. The multiway cost adds an Atserias–Grohe–Marx (AGM) bound, taking the best integral edge cover or a uniform fractional cover of weight `1/k`, where every variable occurs in at least `k` inputs. For a triangle with `N` rows per input the fractional cover gives `N^1.5`. The binary cost adds bounds for non-final joins in the selected binary tree. The degree estimate uses the key's maximum frequency times the input size and falls back to the full input size when statistics are missing. Only a strictly lower multiway cost triggers the rewrite. The `on` and `off` modes bypass the cost decision.

The optimizer greedily chooses the smallest prefix bound, breaking ties by variable coverage and then by applicable predicates. Comparisons such as `a < b` within one ordered integer domain become `var_predicates`. Other core conditions remain residual filters. The optimizer orders any remaining inputs around the new `RelNode::MultiwayJoin` and prunes columns again. Physical lowering reuses spools across pure column renames and feeds their IDs to [`MultiwayJoinSource`](../crates/fdb-query/src/exec/pipeline/multiway_join.rs).

#### Phase 3d · Filters from join keys

[`derive_join_filters`](../crates/fdb-query/src/sql/opt/derive.rs) copies a filter on one key of a join to the other side. With `tasks t JOIN lists l ON l.id = t.list WHERE t.list = 7`, only one row of `lists` can match, so its scan gets `l.id = 7`. An index then finds that row, and a materialized view does not keep the other lists in memory.

- **Which filters:** comparisons of one column with literals or parameters (`=`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, and `AND` or `OR` of them) that `is_infallible_pred` accepts, because no row may cause an error that it did not cause before. They come from anywhere below the join, also from the rights of a user.
- **Which joins:** `Inner` in both directions, `Left`, `Semi` and `Anti` only from left to right. Others are left alone. For example, `NOT IN` is a `Mark` join that has to see rows with `NULL`.
- **Which keys:** two plain columns of the same type. Values that match are then the same bit by bit, so also for `NaN` and `-0.0` a filter gives the same result for both.
- **Parameters have no type while planning,** so the plan assumes that of the column: with `l.id = $1`, the copy is `t.list = $1` with `$1` as a `BIGINT`. `PlannedStatement::param_types` notes each such assumption, and before each execution `PlannedStatement::fits` compares it with the real values. Every number fits a column with numbers, and NULL fits all. Text does not fit a `BIGINT`, and neither does text for a `TIMESTAMP`, because it may not be a time.
- **If a value does not fit,** a second plan without copies runs (`KnownValues::NoTypes`). Otherwise the copy would compare the value with rows that the statement does not read. The error could tell a user that there are such rows, although they may not see them.
- **Parameters in a list,** as in `IN ($1, $2)`, are not copied. Circuits of views never assume a type.
- **Where to:** only if `pushdown_predicates` can move the filter down to a table or view. It is not derived into something that others read as well, and not in recursive steps.

The phase repeats until nothing is new, so a filter gets through a chain of joins. It runs after the join order was chosen, because the join returns as many rows as before, and the estimates would count the filter twice. `PlanGraph::derived_filters` remembers what was added:

- `compute_meta` estimates joins without them, but scans with them.
- Phase 4b counts them, because they make a side cheaper to read. Only its rule for tables without statistics does not call a side selective because of them.
- `EXPLAIN LOGICAL` lists them as `derived=[...]` instead of `filters=[...]`.

Incremental views use this phase too. Since the filters are part of a circuit, a stored view with such a join is [computed again](OPERATIONS.md#restore-or-rebuild-a-materialized-view) from its tables at the first open after an update from before this phase.

#### Rules for whole operators

These belong to `PlanRule` too, so that tests can switch off each of them. Views only use the one for unused joins, because their circuits must stay correct when an index is dropped.

- **Unused joins ([`opt/unused_joins.rs`](../crates/fdb-query/src/sql/opt/unused_joins.rs), in Phase 2):** a `Left`, `Single`, `Mark` or `Asof` join whose own columns nobody uses is replaced by its left side, if each left row comes out exactly once. For `Left` and `Single`, that needs a unique key among the join columns or a side with at most one row. Columns that a filter fixes to one value count as part of the key. Key columns of another number type only count if both are integers. The join stays if it calls a native or volatile function. An unused expression can still name its columns, so `prune_columns` runs first. It is the only one of these rules that also applies to the circuits of materialized views. Those must stay correct if an index is dropped, so their statistics have no indexes, and only the query itself can prove that a key is unique, for example with `GROUP BY` or `DISTINCT`. The view still depends on the tables of the removed join.
- **Key in `GROUP BY` ([`opt/group_key.rs`](../crates/fdb-query/src/sql/opt/group_key.rs), Phase 2a):** other columns of the same table leave the grouping, because the key decides them. Nobody needs some of them, and a left join over the key fetches the rest. It only does so for columns of variable length that are not also in an aggregate, and with at least 4 rows per group. Smaller columns are cheaper to carry. Because it is a left join, `LIMIT` moves below it, and it can use the index. Tables behind a `Boundary` are not read again. Phase 2 removes a boundary that has nothing to hide from what is above it, and then the second read covers all rows of the table. But it only finds the rows whose keys the first one has returned.
- **Copies of simple CTEs ([`opt/inline_cte.rs`](../crates/fdb-query/src/sql/opt/inline_cte.rs), Phase 1, before decorrelation):** a shared node that only has scans, filters and projections below it gets a copy for each reader that may need fewer rows, which is one below a filter, a join or a `LIMIT`. Readers that need all rows, for example `COUNT(*)`, share the original. Not for `MATERIALIZED`, functions that are volatile or native, and materialized views.
- **Filters in recursions ([`opt/recursion.rs`](../crates/fdb-query/src/sql/opt/recursion.rs), in Phase 2 and after Phase 3d):** a filter directly above a recursion also enters it, if it has one reader and one member, the filter cannot fail, and each step reads the working table once.
  - *A column that every step passes on* is filtered at the start. With `USING KEY`, it must be part of the key, and a step may only look at `recurring` rows with the same value.
  - *An upper limit for an integer that grows by a constant in every step* (`d <= 2`, `d = 2`, `BETWEEN`) is checked before each step, so no round starts from rows that are too deep. With `USING KEY`, this also needs the same constant start in all first rows, the same increment in all steps, and an exclusion of known keys over the whole key: `NOT EXISTS`, or `LEFT JOIN recurring.r … WHERE r.key IS NULL`. If the key can be `NULL`, the exclusion must use `IS NOT DISTINCT FROM`, because `=` does not find a `NULL` key, and the row would be replaced.

#### Phase 3e · `LIMIT` below joins and unions

[`pass_limits_down`](../crates/fdb-query/src/sql/opt/limit.rs) adds a `TopK` with `limit + offset` further down, for queries only. The one above stays, because joins do not keep the order and only it has the `OFFSET`.

- **Below a `Left`, `Single` or `Mark` join,** on the left side, if the `ORDER BY` uses only columns of that side. Each of its rows returns at least one row, so the first `limit + offset` ones are enough.
- **Into each branch of a `UnionAll`.** Not if a branch subtracts rows, as for `EXCEPT`.
- **What may be in between:** projections, and a `Boundary` if the sort keys cannot fail. A filter above the join prevents it, because it could remove all rows that the first ones return.
- **Not if others read the join or union as well,** and not for a limit above 1,000 if the input has less than about twice as many rows.
- **With parameters,** the limit is `LEAST(…, GREATEST(0, $1)) + …`, which cannot fail. A negative or missing value is reported by the `TopK` above.

---

### 5.5 Access Path Selection (`crates/fdb-query/src/sql/opt/access_path.rs`)

Phase 4 ([`extract_access_paths`](../crates/fdb-query/src/sql/opt/access_path.rs)) inspects each `RelNode::Scan`'s `pushed_filters` and populates two optional hint fields without removing any conjunct from `pushed_filters` (so `pushed_filters` remains the authoritative predicate list for residual filtering and MVCC recheck):

1. **`_row_id` range bounds (`row_id_range: Option<Box<MirRowIdBounds>>`):** If `_row_id` is in `Scan::cols`, scans `pushed_filters` for `_row_id <op> <no-col-expr>` (or flipped `<no-col-expr> <op> _row_id`) for `=`, `>=`, `>`, `<=`, `<` (`=` sets both inclusive lower and inclusive upper bounds).
2. **Exact `_row_id` suppression:** If `has_exact_row_id_lookup` finds `_row_id = <no-col-expr>`, secondary index selection is skipped (`index_hint = None`) so the clustered B+ tree lookup or `PointGet` fast path wins.
3. **Secondary index selection (`index_candidates`):**
   - Collects column-free equality (`=`) and range (`>=`, `>`, `<=`, `<`, non-negated `BETWEEN`) predicates on scanned user columns whose inferred expression type passes [`mir_expr_compatible_with_index_col`](../crates/fdb-query/src/sql/opt/access_path.rs) (untyped parameter, identical type, any numeric-to-numeric pair, or `VarChar` against `Timestamp`).
   - Collects these as well: `IS NULL`, the beginning of a `LIKE` pattern, the bound of the first column in a comparison of rows, and lists of values (`IN`, `= ANY(array)`, and `=` or `IN` joined by `OR`). `KeyConditions` keeps the shortest one of a column, and an equality before any list.
   - Adds a candidate for a condition with `OR` that a list of values does not cover (`union_candidate`). It uses the best index for each part, together with all other conditions. All parts need one, and only conditions that cannot fail may occur. The first part is in `keys` and the others are in `also`.
   - For each `IndexDef` on the table, matches the longest contiguous leading equality prefix (`eq_prefix`) across `idx.column_indices`, and if another key column follows, attaches any `lower` / `upper` bound on that next column. The result is [`IndexKeys`](../crates/fdb-query/src/sql/index_keys.rs), which all plans, estimates and scans share. It has at most 64 ranges.
   - **Cost model (`AccessCost`):** [`pick_index`](../crates/fdb-query/src/sql/opt/access_path.rs) estimates the entries each candidate would visit and takes the cheapest index, where an estimate below one match counts as one. Then it compares it with a PAX scan (see below).
   - **Fixed ranking (`ScanScore`):** Breaks cost ties, also between all indexes that seem to match at most one row, and decides alone when any candidate has no estimate. Indexes compare lexicographically by the 7-tuple (higher wins):
     1. `exact_unique` (`u8`: `1` if `idx.unique && eq_prefix.len() == idx.column_indices.len()`)
     2. columns with one value (`usize`: more are preferred, lists do not count)
     3. `has_both` (`u8`: `1` if both lower and upper range bounds exist on the trailing column)
     4. `has_range` (`u8`: `1` if either range bound exists)
     5. `idx.unique` (`u8`: unique index preferred over non-unique)
     6. `usize::MAX - idx.column_indices.len()` (narrower index preferred)
     7. `u32::MAX - idx.index_id.0` (deterministic tie-breaker by lowest `IndexId`)

#### Index or PAX scan

Costs are in microseconds of a resident read. `matches` comes from `TableStatsProvider::index_matches`: constant bounds descend the index tree twice and count the entries between them, so they follow skew and need no stored statistics. Bounds with parameters use the prefix NDV sampled from 8 index leaves, with 0.005 of the prefix for a closed range and one third for an open one. With lists and several indexes, `matches` is the sum over all ranges, and an array in a parameter counts as 10 values.

| Path | Estimate |
| :--- | :--- |
| Index | `matches * (1 + missing * 70) + ranges - 1`: one tree descent, visibility check and key recheck per match, and a descent for each further range |
| PAX scan | `50 + leaves * row_id_share * (1 + projected_bytes / 100 + missing * 13)` |

`missing` is the share of the table's leaves that the buffer pool has no room for. `row_id_share` is 1, 1/3 or 0.1 for zero, one or two `_row_id` bounds. An index that loses stays visible: `EXPLAIN` prints `rejected_index=<name>(rows~.., index_cost=.., scan_cost=..)` on the `PaxMorselSource`, and a chosen index prints the same numbers on its `IndexScan`. The printed numbers are the real estimates, so an index over an empty table shows `rows~0`.

Without statistics the best-ranked index is used and no cost is printed, so plans stay deterministic. A prepared statement is planned with its parameters unknown. An open range such as `k > $1` is assumed to match a third of the table, so it usually scans. A pattern of `LIKE` in a parameter counts as a closed range. When a chosen index depends on a range, a pattern or an array in a parameter, the scan compares the costs again with the real values (`recheck_at_bind` in `EXPLAIN`).

Tests can switch off one rule of the planner with `Database::switch_off_for_tests` and [`PlanRule`](../crates/fdb-query/src/sql/opt/stats.rs). `random_sql_tests` does so for random queries, which must return the same rows.

### 5.6 Methods of Joins (`crates/fdb-query/src/sql/opt/physical/`)

**`OR` in joins ([`or_joins.rs`](../crates/fdb-query/src/sql/opt/physical/or_joins.rs)):** An inner join on `a.x = b.y OR a.x = b.z` has no key, so it would compare all pairs. Right before the methods are chosen, it becomes a `UNION ALL` of one join for each alternative, if that is cheaper. The second join leaves out the pairs for which the first condition is true, and so on, so that each pair comes once. Every alternative needs a key, there are at most four of them, and all conditions must be free of errors. A side that is more than a scan with filters is computed once for all joins. In a recursion with `UNION` or `UNION ALL`, each join becomes a step of its own, because a step may read the new rows only once. A side with `random()` or a volatile native function keeps the join in a recursion as it is, because each join would see other values.

Phase 4b ([`choose_join_methods`](../crates/fdb-query/src/sql/opt/physical/mod.rs)) writes a `JoinChoice` into each join, and the planner follows it. `EXPLAIN LOGICAL` shows it as `method=...`. Joins with the rows of a recursion get none, because they choose again in each round. Circuits do not run this phase.

A join with a key has up to three methods, and the one with the lowest cost wins (ST-9). A join without a key is a nested loop. Costs are microseconds of one thread, but only their ratios matter ([`physical/cost.rs`](../crates/fdb-query/src/sql/opt/physical/cost.rs)):

| Method | Possible for | Cost |
| :--- | :--- | :--- |
| Hash join, with the right side in the hash table | All joins with a key | `300 + read(R) + 0.08 * R + read(L) + 0.015 * L` |
| Look up the right side | `Inner`, `Left`, `Semi` and `Anti` | `read(L) + L * lookup` |
| Look up the left side | `Inner` | `read(R) + R * lookup` |

- **`L` and `R`** are the estimated rows of both sides, after their filters. If a side has an index for its filters, the rows that the index counted are an upper limit.
- **`read`** is the cost of the access path that [phase 4](#55-access-path-selection-cratesfdb-querysrcsqloptaccess_pathrs) chose for a table. Everything else counts as 0, because each method that is possible has to read it.
- **`lookup`** is 1.5 for the complete key of a unique index, and otherwise 8 and 2.5 for each match. Matches come from the index itself: for a key that filters already know, the rows with that key, otherwise the average of all keys. Pages that are not in the buffer pool cost extra, as for other index scans.
- **`LIMIT` without `ORDER BY`** needs only a part of the left side, or of the side that a lookup reads. That part counts, but at least two batches, since scans and hash joins only stop between them. A lookup join [stops earlier](EXECUTION.md#index-nested-loop-join-indexnestedloopjoinop), so only the lookups for the rows of the `LIMIT` count. The phase goes from the root down to pass it on. A node that is stored for its readers is always computed completely. Below a filter, and for a semi or anti join, the part is only a guess, because maybe no row passes. There the geometric mean of the costs for that part and for all rows counts, and for lookups too the part is at least two batches.
- **Without statistics** for one of the tables, a rule decides: look up the left side if the right one is selective and the left one is not. Otherwise look up the right side, if the left one is selective or if the lookup knows the complete key of a unique index. Otherwise use a hash join.
- **If filters allow only one value of the key,** as in `c.id = $1` with `o.customer = c.id`, each row of one side matches all rows of the other. The estimate of the join does not know that, because it leaves out copied filters. So the part that a `LIMIT` needs is calculated from the rows of both sides (`Lookup::is_one_key`).

`EXPLAIN` and `EXPLAIN LOGICAL` print the costs at the join, for example `rows~56616 x 1, hash_cost=1151, look_up_left_cost=19, look_up_right_cost=85113`. Costs are missing if the rule decided. If only the sample of a table knows how many rows are looked up, the lookup has to cost at most 0.8 of the hash join, because the sample hardly knows how rare something rare is. [`plan-bench`](../src/bin/plan-bench.rs) runs each of its queries with every method, and shows how far the chosen plan is from the best one. Use it to check a change of the constants.

**Only the groups that a join needs ([`needed_groups.rs`](../crates/fdb-query/src/sql/opt/physical/needed_groups.rs), PL-10):** `a JOIN (SELECT b.a, COUNT(*) … GROUP BY b.a)` computes all groups, also if few rows of `a` are left. Before the methods are chosen, a semi join with the keys of `a` is added below the `Aggregate`, `Distinct` or `Window`, if that costs less than 80 % of the plan without it. `a` is then computed once and read twice. The semi join goes as far down as the keys are plain columns, through filters, projections, other groupings and joins, but not through a `Boundary` or a node with other readers. So it often reaches a scan, where the rule below turns it into lookups. The keys must be part of every `GROUP BY` and `PARTITION BY` on the way. The join above stays, so this only leaves out groups that it would drop.

**Subqueries that are read first ([`inside_out.rs`](../crates/fdb-query/src/sql/opt/physical/inside_out.rs), PL-11):** `a WHERE a.id IN (SELECT b.a …)` is a semi join, which reads `a`. If few rows of `b` are left, it is cheaper to take their different keys and to look up the rows of `a` in an index. The semi join then becomes an inner join with a `Distinct`, and the phase runs again to choose its method. If a `Distinct` is needed, the join must cost at most half as much (`MOST_COST_OF_VALUES`), because one thread looks up its values while all of them share a scan. This needs a scan on the left side that nobody else reads, and only equal keys without other conditions. Both keys must have the same type or be integers, and no floating-point numbers, because 0.0 and -0.0 are two values for `DISTINCT` but equal in a join.

- **A lookup needs** a side that is a `Scan` with no other consumer, keys that are not null-safe, and an index whose first columns have a known value. At least one value has to come from the other side. The rest can be constants in filters of the scan.
- **The best index** has the cheapest lookup. If that is equal or not known, it is a complete unique key, then the one with the most known columns, then a unique one, then one with fewer columns.
- **Selective,** for the rule without statistics, is a side with a filter, `Values`, `Empty`, `Aggregate`, `Distinct`, `TopK` with a limit, a `Semi` or `Anti` join, or a `Project`, `Window` or `Negate` above one of these. A `UnionAll` is if all of its branches are.
- **`validate` checks** that a method is possible for its join. That the index exists is checked when the planner builds the operator.

### 5.7 Indexes for `ORDER BY … LIMIT` (`crates/fdb-query/src/sql/opt/physical/order.rs`)

An index has its rows in order, so the first ones are found without reading the others. Phase 4c ([`choose_index_orders`](../crates/fdb-query/src/sql/opt/physical/order.rs)) looks for each `TopK` with a limit at the way down to one `Scan`, and compares two plans for it: the one of the phases before, and one that reads an index in order.

- **On the way** may be filters, projections, a `Boundary`, `Semi` and `Anti` joins, and trees of `Inner` joins. The scan with the sort keys comes first, and all other tables are looked up through an index, one after the other. The side with the most keys goes first. A `Left` join does not keep the order, but [phase 3e](#phase-3e--limit-below-joins-and-unions) puts a `TopK` below it.
- **Which indexes:** the columns of the `ORDER BY`, one after the other, must be the next ones of the index. All columns before them need a value from a filter. With a list, as in `space IN (3, 4) ORDER BY created`, the ranges are [merged](INDEXES.md). Columns with a single value do not matter at all. `created + 1` counts as `created`.
- **Directions:** forwards for `ASC NULLS LAST`, and backwards for `DESC NULLS FIRST`. For columns without `NULL`, the place of `NULL` does not matter. All keys need the same direction.
- **Only the first keys** may be in the index. Rows that are equal in them are read to the end and sorted. `sorted_keys` says how many are in order.
- **Nothing on the way may fail,** because how far the index is read depends on rows that the user cannot see. A projection that can fail runs only for the first rows, with a `TopK` of its own below it.

| Plan | Cost |
| :--- | :--- |
| In order | `20 + entries * (1.5 + missing * 70 + passing * lookups)` |
| All rows | `read + joins + 0.015 * rows` |

- **`entries`** is `(limit + offset) * matches / rows`, and the entries of one group if only some keys are in order. `matches` are the entries in the ranges, and `rows` those that come out at the top. That depends on the filters, so they are tried on a sample here, also without a join. A limit in a parameter counts with its value, or as 100 rows without one.
- **`passing`** is the share of the entries that pass the filters of the scan, and `lookups` the cost of the other tables for one row.

**The budget.** The estimate is far off if the newest rows that pass a filter are all old. So the scan may only read as many entries as cost the same as the other plan (`most_entries`). Then everything it has found is dropped, and the other plan runs. It is a complete plan in `FirstRows::instead`, and in the worst case both together take about twice as long as the other one alone. The other plan also runs if the limit in a parameter is too large, or if the keys give too many ranges.

`EXPLAIN` shows both:

```text
Pipeline #0 [topk_0]:
  IndexScan [table=orders, index=orders_created, unique=false, backwards, projection=[0, 3], row_id=false]
  => TopK [spool=#0, keys=2, limit=5, sorted_keys=1]
     After 433 entries instead:
      PaxMorselSource [table=orders, projection=[0, 3], row_id=false]
```

Without statistics, nothing changes. Circuits and `prepare_unoptimized` do not run this phase.

#### `MIN` and `MAX`

Without `GROUP BY`, `MIN(x)` is the first row in the order of `x` that is not `NULL`, and `MAX(x)` the last one. So the phase tries `Aggregate(TopK(Filter(x IS NOT NULL)))` with a limit of 1, under the rules above. The range of the index then ends before the `NULL`s (`range=NOT NULL`), as it does for other queries with `x IS NOT NULL ORDER BY x DESC`.

Up to four of them in one `SELECT` read a copy of the input each, and a nested loop joins their single rows. All of them need an index, and each may only cost its share of reading the input once. Otherwise the plan stays as it was. An aggregate with a `FILTER`, or over an expression, needs all rows.

### 5.8 Indexes for `DISTINCT` (`crates/fdb-query/src/sql/opt/physical/groups.rs`)

Phase 4d ([`choose_index_groups`](../crates/fdb-query/src/sql/opt/physical/groups.rs)) looks at each `Distinct`, and at each `Aggregate` with `GROUP BY` and no aggregates. Below it there may be projections, filters and a `Boundary` above one `Scan`, and none of them may fail. If the first columns of an index contain all columns that the output and the filters use, one row for each combination of their values is enough.

- **Cost:** `20 + groups * 8`, compared with the path of the scan and `0.015` for each of its rows. The index knows about how many groups there are.
- **When the statement runs,** the scan finds the first visible row of a group, and goes on at the [smallest key after the group](INDEXES.md). It does that before it returns anything.
- **After too many entries** (`most` in `EXPLAIN`), it reads the table instead. That happens if there are more groups than estimated, or if most entries belong to deleted rows.
- **The sink above stays,** so a value may come more than once.

### 5.9 The First Rows of Each Partition (`crates/fdb-query/src/sql/opt/physical/partitions.rs`)

`ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) AS r … WHERE r <= 3` needs three rows of each partition. Phase 4e ([`keep_first_rows`](../crates/fdb-query/src/sql/opt/physical/partitions.rs)) writes this limit into the `Window` as `most`, and [the sink removes the other rows](EXECUTION.md#only-the-first-rows-of-each-partition) before it sorts. `EXPLAIN` shows it as `first=3`.

- **Which conditions:** `r = x`, `r <= x`, `r < x`, the same with the sides swapped, and `r BETWEEN … AND x`. `x` is a number or a parameter, or is calculated from them. Between the filter and the window, there may be projections and other filters.
- **Which windows:** those with only `ROW_NUMBER`, `RANK` and `DENSE_RANK`, and no other reader. Their results depend only on earlier rows. The condition has to be on the `ROW_NUMBER`, because several rows can have the same rank.
- **`DISTINCT ON` and a correlated subquery with `LIMIT`** have this form as well.
- **Not** if the limit is above 32, or if the first rows are more than 70 % of all rows according to the statistics.
- **The window and the filter stay as they are,** so the limit only says what nobody needs.

---

## 6. Target Lowering, OLTP Fast Paths, and `PipelinePlan` Construction (`crates/fdb-query/src/sql/planner.rs`, `src/sql/statement_plan.rs`)

[`plan_statement`](../src/sql/statement_plan.rs) converts a `BoundStatement` into a `PlannedStatement` wrapping a `PhysicalPlan`. A query in it is planned by [`plan_query`](../crates/fdb-query/src/sql/planner.rs), which lowers HIR -> `PlanGraph`, runs `opt::optimize` (or `opt::decorrelate_only`), and lowers the graph into a `PipelinePlan`. Finally, [`reconcile_output_columns`](../crates/fdb-query/src/sql/planner.rs) overwrites each bind-time `ColumnMeta::data_type` with the post-optimizer `PlanGraph` column type (keeping bind-time names and nullability) so `SqlResult::Query::columns` matches the actual types emitted by `ProjectOp`.

For a plain `SELECT`, `plan_select` looks at the optimized graph before it is lowered, since a read of one row by its key becomes a `PointGet` instead. The planner of queries knows no database. It asks a [`PlanCatalog`](../crates/fdb-query/src/sql/planner.rs) for statistics, schemas, indexes and the columns of materialized views, and returns what the plan depends on as `PlanStamps`.

### OLTP Fast-Path Criteria

Four statements bypass the vectorized Arrow pipeline completely and invoke `OwnedTransaction` point primitives directly:

| Fast Path (`PhysicalPlan`) | Statement | Exact Selection Criteria (`src/sql/statement_plan.rs`) | Fallback When Not Met |
| :--- | :--- | :--- | :--- |
| **`PointGet`** | `SELECT` | `optimize_enabled == true`; post-optimizer `graph.root` is `RelNode::Scan` or `RelNode::Project(RelNode::Scan)` (so no `Join`, `Aggregate`, `Distinct`, `Window`, `TopK`/`ORDER BY`/`LIMIT`/`OFFSET`, or `UnionAll` remains); `_row_id` is in `Scan::cols`; `pushed_filters` contains `_row_id = <no-col-expr>`. Minimal column projection (`projection` + optional `include_row_id`) is computed from `residual_filter` + `output_exprs`. | `PhysicalPlan::Query` (`PipelinePlan`) |
| **`ValuesInsert`** | `INSERT ... VALUES` | Any `BoundInsertSource::Values` (with or without `ON CONFLICT` / `RETURNING`). Never constructs a `PlanGraph`. | `PhysicalPlan::InsertSelect` (for `INSERT ... SELECT`, pinned `serial = true`) |
| **`Merge`** | `MERGE` | Never takes a point fast path. The source is joined to the target through the full optimizer, as `LEFT`, `FULL` or `INNER` depending on which unmatched rows the clauses need. | None (pinned `serial = true`) |
| **`PointUpdate`** | `UPDATE` | `WHERE` conjuncts (`split_conjuncts`) contain `_row_id = <no-col-expr>` (matched directly on `BoundExpr` via `extract_row_id_point_lookup`). Any other conjuncts become `residual_filter`. | `PhysicalPlan::ScanUpdate` (`build_mapped_scan_for_dml`, pinned `serial = true`) |
| **`PointDelete`** | `DELETE` | Same `_row_id = <no-col-expr>` check on `BoundExpr`. Only fetches the row if `residual_filter.is_some()` or `returning.is_some()`. | `PhysicalPlan::ScanDelete` (`build_mapped_scan_for_dml`, pinned `serial = true`) |

Note that `ScanUpdate` and `ScanDelete` do not run through `PlanGraph` or `opt::optimize`. Instead, `build_mapped_scan_for_dml` emits a single-stage `PipelinePlan` with `serial = true` (so mutations and `RETURNING` follow deterministic `RowId` / index scan order), choosing `SourceDesc::IndexScan` via [`pick_table_index`](../crates/fdb-query/src/sql/opt/access_path.rs), with the same search and costs as queries, or `SourceDesc::PaxScan` with `RowIdBounds`. The scan reads only the columns that the predicate, the assignments and `RETURNING` need, followed by `_row_id`. The transaction reads the complete old row itself when it writes, so indexes, constraints and CDC still see full old and new images.

### Lowering `PlanGraph` to `PipelinePlan` (`lower_graph_to_pipeline_plan`)

`PhysicalLowerer` transforms the optimized DAG into a sequence of upstream breaker stages (`PipelineStageDesc`) plus one `final_stage` (`StreamingStageDesc`), then calls `plan.validate()?`:

- **Shared DAG nodes (`ref_count > 1`, excluding root):** Lowered upfront in topological order. If the node is already a pipeline breaker whose lowered stage is an op-less `SourceDesc::Spool`, `PhysicalLowerer` reuses that spool ID directly for all consumers (zero extra copy); otherwise it wraps the stage in `SinkDesc::CteSpool`.
- **`Scan`:** Canonical scan batch layout is `[_row_id?][projection...]`. If `optimize_enabled` and `index_hint.is_some()`, emits `SourceDesc::IndexScan` and records an index stamp; otherwise emits `SourceDesc::PaxScan` with `RowIdBounds`. Both receive `pushed_filters` (converted to `BoundExpr`) and any propagated `limit_hint`.
- **`TopK`:**
  - Non-empty `order_by` + `limit.is_some()` -> breaker stage with `SinkDesc::TopK`, producing `SourceDesc::Spool { ordered: true }`.
  - Non-empty `order_by` + `limit.is_none()` -> breaker stage with `SinkDesc::Sort` (+ `OpDesc::LimitOffset` on the output stage if `offset.is_some()`).
  - Empty `order_by` over the only reference to a single `UNION ALL` recursion, with at most `Project`s between -> also sets `row_stop_limit` on the recursion, which ends once it has returned `offset + limit` rows.
  - Empty `order_by` -> if `optimize_enabled && offset.is_none()` and `can_push_limit_hint` sees an unshared chain of `Project`s over `Scan`, passes `limit_hint` into the scan source for early leaf stopping AND still appends `OpDesc::LimitOffset`.
- **`Aggregate`, `Distinct`, `Window`:** Each emits an upstream breaker stage (`SinkDesc::HashAggregate`, `SinkDesc::Distinct`, `SinkDesc::Window`) writing to a fresh `spool_id`, returning `SourceDesc::Spool { ordered: false }`.
- **`Join` (`lower_join`):** Builds what the `method` of the join says, see [Phase 4b](#56-methods-of-joins-cratesfdb-querysrcsqloptphysical):
  1. **`OpDesc::IndexNestedLoopJoin` (INLJ):** The outer side streams, and the index is probed for each of its rows. The filters of the scan (`right_filters`) and all `eq_keys` with the `residual` (`residual_on`) are checked again on each row, because an index entry can belong to an old version.
  2. **`HashJoin` (`SinkDesc::HashJoinBuild` + `OpDesc::HashJoinProbe`):** The right side builds in an upstream breaker stage, and the left side streams through the probe operator.
  3. **`NestedLoopJoin` (`SinkDesc::NestedLoopJoinBuild` + `OpDesc::NestedLoopJoinProbe`):** For joins without a key (cross joins, other conditions, or `Mark { is_in: true }`).

  Joins with a predicate over a time range, and joins with the rows of a recursion, have no `method`. The latter [choose again in each round](EXECUTION.md).
- **Final column alignment:** If `root_cols != graph.output_cols`, appends a final `OpDesc::Project` to match the exact SQL output column order.

---

## 7. Prepared Statements, Invalidation, and Execution (`src/sql/mod.rs`, `src/sql/executor.rs`)

### Plan Caching and Catalog Stamp Validation

**Each session keeps the plans of the last 64 SQL texts** ([`kept_plans.rs`](../src/sql/kept_plans.rs)). `execute`, `execute_params` and `execute_stream*` look there first. `prepare` always plans.

- **The key** has the text, the types of the parameters, the user, and whether views hide rows. Changed settings make a plan invalid.
- **Every check of a prepared statement has to pass** (`SqlSession::is_still_right`), and also the comparison of indexes and editions below. If one fails, the text is planned as if it were new. So a kept plan never leads to an error like `StatementInvalidated`.
- **`Values` says which parameters a plan is good for.** Text is planned for its values, and others may need another plan. `PlanAnswers` notes what the estimates used: nothing, only the matches in an index or the rows of a table function (then all values are fine that match about as many, by the steps of 8 below), or something else such as a sample or a `LIMIT $1` (then only the same values). If other values come, their plan replaces the kept one.
- **Not kept:** statements that do not read or change rows, `EXPLAIN`, texts of more than 8 KiB, and plans with native functions, because the code of a function has to go when it is dropped.
- **64 plans need about 0.4 MB.** They do not count toward `memory_limit_bytes`.

A [`PreparedStatement`](../src/sql/prepared.rs) holds an `Arc` of its current `PlannedStatement` ([`statement_plan.rs`](../src/sql/statement_plan.rs)), and its clones share it. An execution takes that `Arc` once and uses it to the end. The `PlannedStatement` records what must not change. If it does, the statement fails with an error:

| Field | Populated By | Invalidated When |
| :--- | :--- | :--- |
| `database: Option<Weak<Database>>` | `SqlSession::prepare` | Executed on a different `Database` handle (including one reopened at the same directory). |
| `plan_settings_stamp: u64` | `SqlSession::prepare` snapshots the session's planner settings stamp | Changing the effective `multiway_join` setting advances the stamp. |
| `schema_stamps: Vec<(TableId, u32)>` | `PlanStamps::add_graph` (on **both** raw and optimized `PlanGraph`s so even constant-folded/eliminated scans stay guarded) and DML/DDL planners | Table is dropped or altered (`ALTER TABLE ADD COLUMN` increments `schema.version`). |
| `ordinary_stamps: Vec<(String, ViewId)>` | Direct ordinary view references captured during binding | Dropping or recreating a named view invalidates the plan. Dependency checks prevent replacing a nested view while its parent exists. |
| `trigger_stamps: Vec<TriggerStamp>` | A write to an ordinary view: every view on an automatic path, or the view whose trigger runs | A trigger for the same event was created or dropped on one of those views, even if the state is the same again. The catalog counts these changes per view and event in memory. |
| `view_stamps: Vec<(String, u64)>` | `PlanStamps::add_graph` (`RelNode::ViewScan`) | Referenced materialized view is dropped or replaced with a new `registration_id`. |
| `function_stamps: Vec<(String, FunctionId)>` | Binder lookup on every referenced native scalar function (including calls later eliminated by optimization) | Referenced native function is dropped or recreated with a new `FunctionId`. |

**When an index comes or goes, or a table has a new [edition](#column-statistics-eng-6), the statement is planned again** instead. [`SqlSession::current_plan`](../src/sql/prepared.rs) decides that before each execution:

1. `validate_prepared` checks the table above.
2. It compares `index_epoch` for each table in `PlannedStatement::reads`, which are all tables that the binder or the optimizer asked about. This number is in the [`TableStatistics`](../src/db/statistics.rs) of the table, and goes up under the same lock as the list of its indexes. `TRUNCATE` makes a new `TableHandle`, which takes the `TableStatistics` over. So the number never goes down. If the planner asked for the size of the table, it also compares the edition of the statistics. Plans that read one row by its `RowId` have no `reads`. A view has no edition: `PlannedStatement::view_reads` has the rows that it had when the statement was planned. Twice as many lead to a new plan at once, and half as many at most every 10 seconds.
3. These numbers were read before planning. If one differs, one thread plans again with `prepare_inner`, from the text of the statement. The others use the old plan meanwhile. Only if one of its indexes is gone, they wait.
4. The new plan has to depend on the same objects and return the same columns. Then it replaces the `Arc`.
5. If planning fails, the old plan stays, and is not planned again before the next change. If one of its indexes is gone, the error is `StatementInvalidated`, for example for an `ON CONFLICT` without its unique index.

- **It is not enough to look at the indexes that a plan reads.** A plan can leave out a `DISTINCT` because of a unique index, and scan the table. After `DROP INDEX`, it would return duplicates.
- **`begin_session_txn` compares once more after it has taken the snapshot.** An index can be dropped in between, and the snapshot can contain a duplicate. `DROP INDEX` takes `checkpoint_gate` for writing and a snapshot takes it for reading, so a later drop does no harm. If an index is gone, nothing has been executed, and the statement starts again.
- **A transaction that is older than a unique index of one of the tables** (`PlannedStatement::unique_from`) plans for itself at each execution if the current plan may rely on that index. The others keep theirs. A new edition alone does not make such a transaction plan again, because it could not share the plan.

**Plans for frequent and rare values.** While a statement with a join is planned, `PlanAnswers` notes each key of an index that has parameters, with the matches that were expected for it (`Probe`). Before each execution, [`SqlSession::plan_for`](../src/sql/prepared.rs) looks up the matches of the real values, which reads two paths through the index:

- **Filters without an index count too.** For a filter with parameters on a column that no index begins with, such as `a.id >= $1` with a key on `(space, id)`, the `Probe` keeps the filter, compiled once for the sample of the table (`SampledFilters`). Before each execution, it is tried with the real values on these 512 rows. Comparisons with a column that [rises with the rows](#the-newest-rows) are looked up in its order instead, also with the rows that came after the sample. It only holds the sample weakly, so an old statement does not keep it in memory. Filters that could fail, or whose columns have another type than the parameter, do not count.
- **The arguments of a table function count as well,** if they need only parameters. So `generate_series(1, $1)` and `unnest($1)` get another plan for many rows. The usual one expects 100 and 4.
- **Within a factor of 8, the usual plan runs.** Fewer than 64 matches count as 64.
- **Otherwise the statement is planned with the values of these keys and filters** (`KnownValues::OfProbes`). Only the estimates see them (`index_matches`, `filter_share` and `table_func_rows`), so the plan keeps its parameters and is right for all values. Parameters that are in no probe stay unknown, because the plan would depend on the value that happens to come first. A frequent customer with a rare status has another plan than with a frequent one. It stays in `PlannedStatement::variants`, for all values that are as many steps of 8 away. If there are four, or another thread is planning, the usual plan runs.
- **They belong to the usual plan,** and are gone when a new edition or index replaces it. Each is also checked like that before it is used.
- **The keys of a join are not parameters,** although their probes look like it. `IndexProbe::is_lookup` tells them apart.
- **Values of another type** than a [copied filter](#phase-3d--filters-from-join-keys) assumes get the plan without copies. It has a place of its own (`Variants::without_types`) next to these four, because the usual plan must not run for them.
- **Recursive queries (`PlanStamps::has_recursion`), and transactions that are older than a unique index of one of the tables,** only have the usual plan.

- **Materialized execution (`SqlSession::execute_prepared`):** `validate_prepared` calls [`validate_stamps`](../src/sql/executor.rs) in place (zero allocations on the fast path) before invoking `execute_plan`.
- **Streaming execution (`SqlSession::execute_prepared_stream`):** Chooses the plan once when it opens the stream, and clones the stamps, here with the indexes that the plan reads, into `PreparedStamps` inside [`SqlBatchStream`](../src/sql/executor.rs), which re-runs `self.stamps.validate(&self.db)` before **every** `Pipeline` batch in `SqlBatchStream::next_batch`. This per-batch check is required because `drop_index`, `alter_table_add_column` and `drop_view` are not blocked by a read snapshot and can occur while a stream is open.

```rust
use std::sync::Arc;
use fdb::{CancelToken, Database, SqlSession, Value};

fn run_prepared_example(db: Arc<Database>) -> fdb::Result<()> {
    let mut session = SqlSession::new(db);
    let stmt = session.prepare(
        "SELECT id, tier FROM customers WHERE region = $1 ORDER BY id",
    )?;

    // Zero-reparse, zero-replan execution:
    let _res = session.execute_prepared(&stmt, &[Value::VarChar("eu".into())])?;

    // Lazy streaming with cooperative cancellation covering upstream breakers:
    let cancel = CancelToken::new();
    let mut stream = session.execute_prepared_stream_with_token(
        &stmt,
        &[Value::VarChar("eu".into())],
        cancel,
    )?;
    while let Some(batch) = stream.next_batch() {
        let _batch = batch?;
    }
    Ok(())
}
```

### Writes to Ordinary Views

[`view_dml.rs`](../src/sql/statement/view_dml.rs) binds an `INSERT`, `UPDATE` or `DELETE` whose target is an ordinary view into `BoundStatement::ViewWrite`. The statement is bound against the published columns of the view and then takes one of two routes, which the plan fixes.

- **Automatic.** `ViewMapping` walks the expanded definition from the view to its table. `expand_definition` marks each derived relation with the view it came from, so a view reference differs from an equivalent subquery. Clauses that the bound query no longer shows, such as `LIMIT ALL`, are found in the stored text. Assignments, predicates and `RETURNING` are composed through the projections into expressions over table columns, within the usual expression limits. The result is an ordinary table statement, so index selection works as for direct DML. `ViewCheck` predicates hold the filters of the check options, innermost first.
- **Trigger.** [`trigger.rs`](../src/sql/statement/trigger.rs) binds the stored condition and actions. `OLD` and `NEW` fields become `BoundExpr::Transition` slots, which read the row image that the executor passes in place of the statement parameters. Each action is planned once per statement.

[`view_write.rs`](../src/sql/view_write.rs) runs both. It collects all source rows, evaluates checks or builds the images, and only then writes. One reservation tree pays for candidates, images, actions and results, and is released on every exit.

`StatementScanner` decides where a statement ends, for scripts, the REPL and the trigger parser alike. It recognizes `BEGIN` and `END` of a trigger body only at the start of an action, so `CASE ... END` cannot close it. A malformed trigger extends too far instead of releasing its actions as separate statements.

### Execution Lifecycle (`src/sql/executor.rs`)

[`execute_plan`](../src/sql/executor.rs) dispatches every `PhysicalPlan` variant synchronously:

- **Explicit transactions (`BEGIN` / `COMMIT` / `ROLLBACK`):** Stored in `SqlSession::active_txn: Option<OwnedTransaction>`. Before any non-`RollbackTxn` statement, `txn.ensure_active()?` rejects execution on an already-failed transaction. Permanent DDL (`CREATE`/`ALTER`/`DROP`), `VACUUM`, and `CHECKPOINT` call [`ensure_no_open_txn`](../src/sql/executor.rs) and fail inside explicit transactions because catalog mutations persist immediately. Temporary DDL uses a reversible journal attached to the session transaction.
- **Autocommit reads (`PointGet`, `Query`):** Wrap `db.begin_owned_txn()` in [`ReadOnlyGuard`](../src/sql/executor.rs), which calls `OwnedTransaction::finish_readonly()` on completion or drop (zero WAL write, guaranteed MVCC horizon release).
- **Autocommit and explicit-txn writes (`ValuesInsert`, `InsertSelect`, `PointUpdate`, `ScanUpdate`, `PointDelete`, `ScanDelete`, `Merge`):** Inside an explicit transaction, wrapped in `txn.write_statement(...)` for statement-level atomicity; in autocommit, opens a fresh `OwnedTransaction` and commits on `Ok` or aborts on `Err`.
- **OLTP `PointGet`:** Evaluates `row_id_expr` via [`eval_row_id`](../src/sql/executor.rs) (using `row_id_comparison_pivot`, returning 0 rows on `NULL` or non-exact numeric value), calls `txn.get_projected(table_id, row_id, Some(projection))`, applies `residual_filter`, and evaluates + coerces `output_exprs` to `output_columns` types.
- **Halloween & self-insert safety:** `InsertSelect` materializes all source rows via `run_pipeline_to_rows` before inserting (`INSERT INTO t SELECT * FROM t` terminates cleanly). `ScanUpdate` and `ScanDelete` materialize matched rows (each shaped `[user_cols..., _row_id]` and verified by `dml_scan_row_id`) before applying `txn.update` / `txn.delete`, preventing Halloween re-scans and releasing scan latches before writing. `Merge` reads the whole join of source and target, picks the clause for each row and checks that no target row is changed twice before it writes.
- **`ON CONFLICT` upsert (`execute_insert_or_upsert_row`):** Checks `txn.find_unique_conflict` on the target index (or all unique indexes for `AnyUnique`), tracks `updated_in_stmt: HashSet<RowId>` to reject updating the same row twice in one statement (PostgreSQL semantics), and evaluates `DO UPDATE` assignments/filter against `[existing_cols..., _row_id, excluded_cols...]`.
- **Optimizer rules for native scalar functions:** Every native call node (`HirExpr::Udf` / `MirExpr::Udf` / `BoundExpr::Udf`) carries its resolved `UdfCall` handle, call-site identity, and immutability flag. Native calls are always treated as **fallible** (`can_fail`), so they are never constant-folded during planning, never pushed into PAX storage `ColumnPredicate`s or secondary index scan bounds, and never evaluated across a user rights boundary before row-access predicates. Volatile native calls (declared without `IMMUTABLE`) compare unequal across distinct call sites, preventing common subexpression elimination, loop hoisting, and correlated outer-key deduplication from merging separate calls. Before executing a statement or view commit step, `fdb` pre-wakes already-idle matching workers for surviving calls and passes `last_use` when a single call on a single row is proven.
- **Streaming & cancellation (`execute_plan_stream`, `SqlBatchStream`, `CancelToken`):**
  - For `PhysicalPlan::Query`, `open_pipeline_plan_stream` eagerly executes all upstream breaker stages (`HashJoinBuild`, `HashAggregate`, `Sort`, `TopK`, `Window`, `CteSpool`) under the supplied `CancelToken`, then returns a lazy `PipelineBatchIter` for `final_stage`. Every yielded batch is zero-copy aligned to `SqlBatchStream::schema()` via `align_batch_schema`.
  - Field declaration order in `SqlBatchStream` puts `inner` before `txn` so Rust drops PAX cursors and buffered leaf `Buffer`s *before* `ReadOnlyGuard` removes the transaction from the active set.
  - `PointGet`, `EXPLAIN`, `SHOW`, and `DESCRIBE` materialize into `StreamInner::Static` and eagerly release any owned autocommit snapshot before returning the stream.
  - A stream has a token of its own, and also ends with that of the session (`SqlSession::set_cancel_token`), which applies to [every statement](EXECUTION.md#cancellation-vs-pipeline-local-early-stop).

---

## 8. End-to-End Walkthrough: One Realistic Query Through Every Stage

To see every compiler stage interact on real data, consider a two-table analytical join with filters on both tables, a grouped aggregation, a `HAVING` filter, and an `ORDER BY`.

### Fixture and Query

Setup (20 `customers` across `eu`/`us` and 3 tiers; 400 `orders` across 3 statuses with amounts `50..500`, plus a composite index on `(status, amount)`):

```sql
CREATE TABLE customers (
    id BIGINT PRIMARY KEY,
    region VARCHAR NOT NULL,
    tier VARCHAR NOT NULL
);
CREATE TABLE orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    status VARCHAR NOT NULL,
    amount INT NOT NULL
);
CREATE INDEX idx_orders_status_amt ON orders (status, amount);
```

Target query:

```sql
SELECT c.tier, COUNT(*) AS order_cnt, SUM(o.amount) AS total_spend
FROM customers c
JOIN orders o ON c.id = o.customer_id
WHERE o.status = 'paid' AND o.amount >= 200 AND c.region = 'eu'
GROUP BY c.tier
HAVING SUM(o.amount) >= 1000
ORDER BY total_spend DESC;
```

### Stage-by-Stage Trace

1. **Parse & Bind ([`statement/`](../src/sql/statement/mod.rs), [`binder/`](../crates/fdb-query/src/sql/binder/mod.rs)):**
   - `parse_and_bind` parses a single `ast::Statement::Query` under `PostgreSqlDialect`.
   - `bind_select` binds `customers` (alias `c`, offset `0`, width `4`: `[id, region, tier, _row_id]`) joined (`JoinKind::Inner`) to `orders` (alias `o`, offset `4`, width `5`: `[order_id, customer_id, status, amount, _row_id]`).
   - `ON c.id = o.customer_id` binds to `ColumnRef(0, 0) = ColumnRef(0, 5)`.
   - `WHERE` flattens and folds into a balanced `AND` tree over `(o.status = 'paid')`, `(o.amount >= 200)`, `(c.region = 'eu')`.
   - `is_grouped = true`. `group_by = [ColumnRef(0, 2, "tier")]`. Post-aggregate slots become `[__grp_0(tier), __agg_0(CountStar), __agg_1(Sum(o.amount))]`.
   - `HAVING SUM(o.amount) >= 1000` calls `push_or_find_agg`, deduplicating `SUM(o.amount)` with `SELECT`'s aggregate and binding to `ColumnRef(0, 2, "__agg_1") >= 1000`.
   - `ORDER BY total_spend DESC` matches output alias `total_spend` at output index `2`, producing `HirOrderBy { expr: ColumnRef(0, 2), asc: false, nulls_first: true }`.
2. **HIR -> Logical IR ([`ir/lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs)) & Validate ([`ir/validate.rs`](../crates/fdb-query/src/sql/ir/validate.rs)):**
   - Mints SSA `ColId`s: `customers` -> `c0(id), c1(region), c2(tier), c3(_row_id)`; `orders` -> `c4(order_id), c5(customer_id), c6(status), c7(amount), c8(_row_id)`.
   - `lower_from` builds `Join(Inner, customers, orders, eq=[c0 = c5])`.
   - `WHERE` emits a `Filter` above `Join` with the 3 conjuncts.
   - `Aggregate` mints `c9(__agg_0) := CountStar(*)` and `c10(__agg_1) := Sum(c7(amount))` with `group_by = [c2]`.
   - `HAVING` emits `Filter(c10 >= 1000)` above `Aggregate`.
   - `SELECT` emits `Project [c2 := c2, c11(order_cnt) := c9, c12(total_spend) := c10]` (reusing `c2` directly since name and type match).
   - `ORDER BY` emits `TopK [order=[c12 DESC], limit=None, offset=None]`.
   - `validate(&graph, true)` verifies acyclicity, scoping, SSA uniqueness, and disjoint join schemas.
3. **Phase 1 — Simplify & Decorrelate ([`opt/decorrelate.rs`](../crates/fdb-query/src/sql/opt/decorrelate.rs)):**
   - No `Apply` nodes exist; `decorrelate` returns immediately. `validate(&graph, false)` confirms zero `Apply` nodes remain.
4. **Phase 2 — Fixed-Point Rewrites ([`opt/rewrite.rs`](../crates/fdb-query/src/sql/opt/rewrite.rs)):**
   - `pushdown_predicates` pushes `c1(region) = 'eu'` through `Join` into `Scan(customers)` and pushes `c6(status) = 'paid'` and `c7(amount) >= 200` into `Scan(orders)`, eliminating the `Filter` above `Join`. The `HAVING` filter `(c10 >= 1000)` references an aggregate output (`c10`), not a `group_by` key, so it stays above `Aggregate`.
   - `prune_columns` drops unused `c3(_row_id)`, `c4(order_id)`, and `c8(_row_id)` from the two `Scan` nodes.
5. **Phase 3 — Statistics ([`opt/stats.rs`](../crates/fdb-query/src/sql/opt/stats.rs)) & Join Ordering ([`opt/join_order.rs`](../crates/fdb-query/src/sql/opt/join_order.rs)):**
   - `customers` fits in a single PAX leaf (`20` live rows); `region = 'eu'` selectivity is `0.1`, giving `est_rows = 2.0`.
   - `orders` (400 rows) spans a height-2 B+ tree whose internal-only `estimate_rows` estimates ~`527` rows; `status = 'paid' AND amount >= 200` has selectivity `0.1 * 0.33 = 0.033`, giving `est_rows = 17.4`.
   - **DPccp flips the join:** Even though the SQL wrote `customers JOIN orders`, `17.4 > 2.0`, so `combine_dp_entries` puts `orders` on the left (`n0`) and the smaller `customers` on the right (`n1`), rewriting `eq=[c5(customer_id) = c0(id)]`.
   - Because `c0(id)` is `customers_pkey` (`right_key_unique = true`), `estimate_join_rows` uses that and the 20 different values of the key: `17.4 * 2.0 / 20 = 1.7` rows. `Aggregate` and `HAVING` (`>= 1000`) then estimate `1.7` and `1.0`.
6. **Phase 4 — Access Path Selection ([`opt/access_path.rs`](../crates/fdb-query/src/sql/opt/access_path.rs)):**
   - On `orders`, `idx_orders_status_amt (status, amount)` matches `eq_prefix = ['paid']` (`eq=1`) and `range_lower = (200, true)` (`range=(true,false)`). It has about 90 matching entries, and fetching their rows would cost more than reading the small table (`index_cost=90, scan_cost=53`). So the scan does not use it, and shows it as `rejected_index`.
   - On `customers`, `region = 'eu'` has no matching index, so `index_hint = None`.
   - Phase 4b compares two methods for `n2: Join(orders, customers)`. Looking up 17 orders in `customers_pkey (id)` costs 79, and a hash join 405, mostly for starting another pipeline. Looking up `orders` is not possible, because no index starts with `customer_id`.

#### Captured `EXPLAIN LOGICAL` Output (`fdb-sql`)

```text
+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                                                                                                                                                            |
+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| Output: [c2(tier), c11(order_cnt), c12(total_spend)]                                                                                                                                                                                  |
| n6: TopK [order=[c12(total_spend) DESC], est_rows=1.0]                                                                                                                                                                                |
|   n5: Project [exprs=[c2:=c2(tier), c11:=c9(__agg_0), c12:=c10(__agg_1)], est_rows=1.0]                                                                                                                                               |
|     n4: Filter [predicates=[(c10(__agg_1) >= 1000)], est_rows=1.0]                                                                                                                                                                    |
|       n3: Aggregate [group_by=[c2(tier)], aggs=[c9:=CountStar(*), c10:=Sum(c7(amount))], est_rows=1.7]                                                                                                                                |
|         n2: Join [kind=Inner, eq=[c5(customer_id) = c0(id)], method=look up right side in index #1, columns [0], rows~17 x 2, hash_cost=405, look_up_right_cost=79, est_rows=1.7]                                                     |
|           n0: Scan [table=orders, cols=[u1->c5(customer_id), u2->c6(status), u3->c7(amount)], rejected_index=idx_orders_status_amt(eq=1, range=(true,false)), filters=[(c6(status) = 'paid') AND (c7(amount) >= 200)], est_rows=17.4] |
|           n1: Scan [table=customers, cols=[u0->c0(id), u1->c1(region), u2->c2(tier)], filters=[(c1(region) = 'eu')], est_rows=2.0]                                                                                                    |
+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
(8 row(s))
```

7. **Target Lowering ([`planner.rs`](../crates/fdb-query/src/sql/planner.rs)):**
   - Not a `PointGet` (root is `n6: TopK`).
   - `lower_join` follows the method of `n2: Join(orders, customers)` and builds an **`IndexNestedLoopJoin`**. It records an index stamp for `customers_pkey`, the only index that the plan uses.
   - `n3: Aggregate` closes `Pipeline #0 [hash_agg_0]` into `spool #0`.
   - `n4: Filter` -> `n5: Project` -> `n6: TopK` (no `LIMIT`, so `SinkDesc::Sort`) forms `Pipeline #1 [sort_1]` into ordered `spool #1`.
   - `FinalPipeline` streams directly from `SpoolSource [spool=#1, ordered=true]`.

#### Captured `EXPLAIN` Output (`fdb-sql`)

```text
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                                                                                                                            |
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| Pipeline #0 [hash_agg_0]:                                                                                                                                                                             |
|   PaxMorselSource [table=orders, projection=[1, 2, 3], row_id=false, filters=[(status = 'paid') AND (amount >= 200)], rejected_index=idx_orders_status_amt(rows~90/528, index_cost=90, scan_cost=53)] |
|   -> IndexNestedLoopJoin [Inner, table=customers, index=customers_pkey, probes=[customer_id], rows~17 x 2, hash_cost=405, look_up_right_cost=79]                                                      |
|   => HashAggregate [spool=#0, groups=1, aggs=2]                                                                                                                                                       |
| Pipeline #1 [sort_1]:                                                                                                                                                                                 |
|   SpoolSource [spool=#0, ordered=false]                                                                                                                                                               |
|   -> Filter [predicate=(__agg_1 >= 1000)]                                                                                                                                                             |
|   -> Project [cols=3]                                                                                                                                                                                 |
|   => Sort [spool=#1, keys=1]                                                                                                                                                                          |
| FinalPipeline:                                                                                                                                                                                        |
|   SpoolSource [spool=#1, ordered=true]                                                                                                                                                                |
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
(11 row(s))
```

8. **Execution ([`executor.rs`](../src/sql/executor.rs)):**
   - `validate_prepared` verifies database identity plus the `customers`/`orders` schema stamps and the `customers_pkey` index stamp.
   - Autocommit acquires a zero-WAL `ReadOnlyGuard`, runs `Pipeline #0` -> `Pipeline #1` -> `FinalPipeline` via `execute_pipeline_plan_to_rows`, stores `ExecutionStats` into `session.last_exec_stats`, releases the snapshot, and returns:

```text
+------------+-----------+-------------+
| tier       | order_cnt | total_spend |
+------------+-----------+-------------+
| enterprise | 14        | 5600        |
| pro        | 14        | 4200        |
| starter    | 12        | 4200        |
+------------+-----------+-------------+
(3 row(s))
```


## Recursion and temporal planning

The CTE token pre-pass recognizes `USING KEY` and `KEEP UNCHANGED` at each alias location and the `CYCLE ... SET ... [TO ... DEFAULT ...] USING ...` and `SEARCH ... SET` clauses after a CTE body. Ordinary and stored-view SQL use the same pass. The binder builds the dependency graph of a `WITH RECURSIVE` list, including forward references, and splits it into strongly connected components with Tarjan's algorithm ([`tarjan_scc`](../crates/fdb-query/src/sql/binder/query.rs)), in dependency order. A component with a cycle or a self-reference is one recursive group (`BoundCte` with several members); other CTEs bind as ordinary CTEs. Within a group the binder classifies union branches in lexical scope (a branch reading no group member is an anchor), unifies each member's anchor types, then checks step coercions. It rejects a group without anchors, mixed quantifiers, `USING KEY` members in a multi-member group, non-linear `UNION ALL` steps, `SEARCH` or `CYCLE` on a non-linear or mutually recursive CTE, and group references inside subqueries. A `WITH RECURSIVE` inside a step may read the enclosing recursion only if that is keyed. Correlation domains introduced by decorrelation remain physical dependencies without counting as additional SQL self-references.

`CYCLE` is lowered with arrays. Each anchor appends `mark = default` and `path = [c]`. Each step reads the working table with its two extra columns, filters `mark = default` so flagged rows stop expanding, and appends `mark = CASE WHEN array_contains(path, c) THEN to ELSE default END` (plain `array_contains` for a boolean mark) and `path = array_append(path, c)`. For several columns, `c` is the text of the row. `SEARCH` adds its column the same way: the array of the search columns for `DEPTH FIRST`, or a counter for `BREADTH FIRST`.

`ROW` values exist only in the binder ([`row.rs`](../crates/fdb-query/src/sql/binder/row.rs)). Comparisons expand into comparisons of the columns. `IN`, `ANY` and `ALL` over subqueries become a mark join, semi join or anti join with the expanded predicate. The key of `ARG_MIN(x, ROW(a, b))` is encoded as one order-preserving binary value.

A recursive group may be nested in the step of a keyed one. `PlanGraph::split_recursive_group` treats the nested group as part of the outer step if it reads the outer recursion. For the nested group, those reads are captured inputs. `StepRunner` clears its result before every outer round and runs it again.

A `RelNode::RecursiveGroup` lists its members (`RecMember`: anchors, steps, mode and output columns). Each step owns one or more `RecursiveSelfRef` leaves with fresh column IDs, and `RelNode::RecursiveOutput` exposes one member's result to the rest of the plan. Their roles distinguish the working frontier and the round-start state. The physical planner expands a step with several references into product-rule variants (one per reference reading the frontier). Remapping a view allocates fresh CTE identities. The join optimizer favors invariant builds and amortizes their cost over 16 rounds. The physical planner recognizes full-key probes of state, including anti joins from decorrelated `NOT EXISTS`. General state reads use a scan.

When `lower_join` orients a join to probe an indexed recursive relation, the opposite side may scan a captured base table every round. The runtime can filter that scan using the keys of the recursive lookup or the current round's hash build. It checks the source, intervening projections and join kind before applying [sideways information passing](EXECUTION.md#sideways-information-passing).

The binder preserves duration identity through operator selection and lowers the value to microseconds. An offset frame records integral or microsecond units in `WindowFrameSpec` and in the checkpoint layout.

A recognized band retains its ordered residual and normalized inclusive or exclusive fences. ASOF has its own join kind, nullable right output and explicit tie columns. Both form boundaries for join reordering. Inspect `EXPLAIN LOGICAL`, `EXPLAIN` and `EXPLAIN DBSP` to see the logical predicate, physical probing strategy and retained state.
