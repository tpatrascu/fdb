# Phase 2 Plan & Progress: `PlanGraph` IR & Stratified Optimizer

Source spec: [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../specs/vectorized_optimizer_dbsp_spine_spec.md) (§5, §6, §10.3 & §11 Phase 2)

## Design Decisions (No Backward Compatibility)

1. **Full HIR & Planner Cutover (No Legacy Shims):** Replace the old flat `BoundQuery` / `BoundFrom` / direct HIR→`QueryNode` planner completely. All queries flow through one pipeline:
   `SQL -> HIR (binder) -> PlanGraph (ir/lower) -> Stratified Optimizer (opt/) -> PhysicalPlan (planner) -> Executor (executor)`.
   `src/sql/views.rs` is updated directly to read the new `BoundQuery` HIR until Phase 5 replaces it with `PlanGraph -> DbspCircuit`.
2. **Clean Separation of `HirExpr`, `MirExpr`, and `BoundExpr`:**
   - `HirExpr` (`src/sql/binder.rs`): HIR expressions supporting lexical outer-scope refs (`depth`), `ScalarSubquery`, `Exists`, `InSubquery`, and `WindowFunc` (`OVER (...)`).
   - `MirExpr` (`src/sql/ir/mod.rs`): `ColId`-indexed pure relational expressions inside `PlanGraph` (zero positional indices, zero subquery ASTs once lowered to `RelNode::Apply`).
   - `BoundExpr` (`src/sql/expr.rs`): Positional `usize`-indexed scalar runtime expressions for `QueryNode` and DML fast paths (extended with `BinaryOp::IsNotDistinctFrom` / `IsDistinctFrom`).
3. **SSA `ColId` Uniqueness with Shared CTE DAG Nodes:** Every CTE lowers once into a shared `NodeId` in `PlanGraph`. Each consumer wraps that `NodeId` in a lightweight renaming `Project` that mints fresh consumer `ColId`s. This keeps `ref_count > 1` intact for spooling, guarantees disjoint `ColId`s across self-joins (`WITH c AS (...) SELECT * FROM c c1 JOIN c c2`), and lets single-use CTEs (`ref_count == 1`) fuse away automatically.
4. **Null-Safe Join Keys & 3-Valued Subquery Semantics:**
   - `JoinEqKey { left, right, null_safe: bool }` supports `IS NOT DISTINCT FROM` equality, required for SQL-exact `INTERSECT` on `NULL`s and Neumann & Kemper correlated decorrelation on nullable outer keys.
   - `JoinKind` includes `Inner | Left | Semi | Anti | Cross | Single | Mark { mark_col, is_in }`:
     - `Single` enforces ≤ 1 right match per left row (erroring on > 1, NULL-padding on 0) for scalar subqueries.
     - `Mark` handles expression-position `EXISTS` and 3-valued `IN` (`TRUE` / `FALSE` / `NULL`) in `SELECT`, `OR`, `CASE`, and `NOT`.
     - Top-level `WHERE` `NOT IN` uses null-aware `Anti` (`lhs = rhs OR lhs IS NULL OR rhs IS NULL`), automatically simplifying to equi `Anti` when both sides are statically non-nullable.
5. **End-to-End Execution in Phase 2 for Real Equivalence Testing:** Extend `QueryNode` and `src/sql/executor.rs` (`Empty`, `Values`, `UnionAll`, `ZSetDistinct`, `SpoolRef`, `Window`, and extended `HashJoin` / `NestedLoopJoin` kinds) so every new Phase 2 SQL feature runs end-to-end through `SqlSession` and unoptimized-vs-optimized differential equivalence tests verify exact runtime parity before Phase 3's vectorized executor.
6. **Lightweight Stats from Phase 1:** `src/sql/opt/stats.rs` defines a `TableStatsProvider` trait implemented on `Database` using Phase 1's `split_table_morsels` (`est_row_count` with zero leaf I/O for height ≥ 2) and catalog metadata (`TableSchema`, `IndexDef`).

## Progress Checklist

- [x] **Component 1:** Extend `BoundExpr` / `BinaryOp` (`IsNotDistinctFrom`, `IsDistinctFrom`) and upgrade HIR in `src/sql/binder.rs` (CTEs, derived tables, `UNION`/`INTERSECT`/`EXCEPT`, `IN`/`EXISTS`/scalar correlated & uncorrelated subqueries, `OVER (...)` window functions, `EXPLAIN LOGICAL`, plus `src/sql/views.rs` HIR update)
- [x] **Component 2:** Implement `src/sql/ir/` (`mod.rs`, `lower.rs`, `validate.rs`) — arena DAG `PlanGraph`, `NodeId`/`ColId`/`ColInfo`, `RelNode`, `MirExpr`/`MirAggExpr`/`MirWindowExpr`, `PlanMeta` (`output_schema`, `ref_counts`, `unique_keys`, `stats`, `dbsp_compat`), HIR → `PlanGraph` lowering, validator invariants, and `EXPLAIN LOGICAL` formatting
- [x] **Component 3:** Implement `src/sql/opt/` (`mod.rs`, `decorrelate.rs`, `rewrite.rs`, `stats.rs`, `join_order.rs`, `access_path.rs`) — expression simplification/folding, Neumann & Kemper `Apply` unnesting, fixed-point CNF predicate pushdown (`Left` → `Inner` conversion, shared-node safety), top-down `ColId` dead-column pruning, redundant operator & `Empty` elimination, lightweight stats, DPccp (≤ 10) + greedy (> 10) join ordering with build-side orientation, and access-path extraction
- [x] **Component 4:** Refactor `src/sql/planner.rs`, `src/sql/join.rs`, `src/sql/executor.rs`, `src/sql/mod.rs` to route all queries through `PlanGraph` → `opt::optimize` → `PhysicalPlan`, preserving OLTP fast paths (`PointGet`, `IndexScan`, `IndexNestedLoopJoin`, DML) and executing CTE spools, set operations, `Semi`/`Anti`/`Single`/`Mark` joins, and `Window` functions end-to-end
- [x] **Component 5:** Add comprehensive unit tests per rewrite pass, `validate()` checks after every pass, `EXPLAIN LOGICAL` golden tests, and unoptimized-vs-optimized differential equivalence tests (`tests/sql_optimizer_tests.rs`) covering NULLs, duplicates, `total_cmp` floats, CTEs, subqueries, set ops, multi-way joins, and windows
- [x] **Verification:** Post-remediation of audit `5035d3c`: `cargo test --locked --all-targets` and `cargo test --locked --release --all-targets` both passed (**251 passed, 0 failed**: 106 library unit tests incl. 39 SQL unit tests + 145 tests across all 17 integration suites incl. 21 in `tests/sql_optimizer_tests.rs`, `zz_ir_probe`, and `zz_recursion`), SQLite 3.53.3 differential oracle matched **819/819** shared-SQL queries (0 panics, 0 mismatches), `cargo clippy --locked --all-targets` had **0 warnings** in `src/sql/` and `tests/sql_optimizer_tests.rs` (18 pre-existing warnings remain in unrelated modules), and `rustfmt --edition 2024 --check` passed with 0 diffs across all 13 modified Rust files

## Detailed Component Breakdown

### 1. HIR Extensions (`src/sql/binder.rs`, `src/sql/expr.rs`, `src/sql/views.rs`)
- **Syntax & parsing:**
  - Detect `EXPLAIN LOGICAL <stmt>` token prefix in `parse_and_bind`, producing `BoundStatement::Explain { mode: ExplainMode::Logical, statement }`.
  - Reject `WITH RECURSIVE` cleanly with `Error::SqlPlan`.
- **CTEs (`WITH`):**
  - Lexical CTE scope stack supporting sequential dependencies (`WITH a AS (...), b AS (SELECT * FROM a)`), column alias lists (`WITH c(x, y) AS (...)`), and shadowing.
  - Each CTE gets a unique `CteId(u32)`.
- **Derived tables & Set operations:**
  - `BoundSource::{Table, View, Cte(CteId), Derived(Box<BoundQuery>)}` supporting optional table & column aliases (`AS sub(a, b)`).
  - `BoundSetExpr::{Select, SetOperation { op: Union|Intersect|Except, all, left, right }, Values, Query}` with common-type promotion across branches and top-level `ORDER BY` / `LIMIT` / `OFFSET`.
- **Subqueries (correlated & uncorrelated):**
  - `HirExpr::{ScopeRef { depth, index, .. }, ScalarSubquery, Exists, InSubquery, WindowFunc, ...}`.
  - Multi-level lexical scope chain (`outer_scopes`) for resolving outer column references inside `WHERE`, `HAVING`, `SELECT`, `ON`, and nested subqueries. Outer column refs are treated as group-invariant inside inner `GROUP BY` / aggregates.
- **Window functions (`OVER (...)`):**
  - Bind `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and aggregate-as-window (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with `PARTITION BY`, `ORDER BY`, and `ROWS`/`RANGE` frames (defaulting to SQL standard `RANGE UNBOUNDED PRECEDING..CURRENT ROW` when ordered, full partition when unordered).
  - Support window functions over grouped queries and inside compound `SELECT` / `ORDER BY` expressions; reject windows in `WHERE`/`GROUP BY`/`HAVING` and nested windows.
- **`BinaryOp::IsNotDistinctFrom` / `IsDistinctFrom`:**
  - Added to `src/sql/expr.rs` (`eval_expr`, `Display`, `inferred_type`, `remap_columns`, `collect_col_refs`) with `sql_compare`-consistent NULL and `total_cmp` float semantics.

### 2. Logical IR (`src/sql/ir/`)
- `src/sql/ir/mod.rs`:
  - `NodeId(pub u32)`, `ColId(pub u32)`, `ColInfo`, `TableColRef`, `MirExpr`, `MirAggExpr`, `MirWindowExpr`, `OrderKey`, `JoinKind`, `JoinEqKey`, `MirRowIdBounds`, `IndexAccessPath`, `RelNode`, `PlanGraph`, `PlanMeta`, `PlanStats`, `DbspCompat`.
  - `PlanGraph::explain_logical(&self, meta: Option<&PlanMeta>) -> String` printing the DAG with `NodeId`s, `ColId`s, `ref_counts`, estimated rows, pushed filters, and access hints.
- `src/sql/ir/lower.rs`:
  - Lowers `BoundQuery` → `PlanGraph`:
    - `A UNION ALL B` → `UnionAll([A, B])`
    - `A UNION B` → `Distinct(UnionAll([A, B]))`
    - `A EXCEPT B` → `Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))`
    - `A INTERSECT B` → `Distinct(Join(Semi, A, B, eq_all_cols [null_safe=true]))`
    - CTEs → single shared `NodeId` + per-consumer fresh-`ColId` renaming `Project`
    - `WHERE` subqueries (`EXISTS`/`NOT EXISTS`/`IN`/`NOT IN`) → `Apply(Semi/Anti)`; expression-position subqueries → `Apply(Single/Mark)`
    - Pre-agg `Project` for expression `GROUP BY` keys; `Aggregate` → `Filter(HAVING)` → stacked `Window`s (grouped by identical `(partition_by, order_by)`) → `Project` → `Distinct` → `TopK` → final output `Project` (stripping hidden sort keys).
- `src/sql/ir/validate.rs`:
  - Verifies acyclicity, `ColId` scope & bounds, SSA single-definition uniqueness (and disjoint join child outputs), arity consistency, and zero remaining `Apply` nodes after Phase 1.

### 3. Stratified Optimizer (`src/sql/opt/`)
- `src/sql/opt/decorrelate.rs` (Phase 1):
  - Uncorrelated `Apply` → direct `Join(Semi | Anti | Left | Single | Mark)`.
  - Correlated fast paths (`Filter` over non-correlated base → direct `Join` without domain scan).
  - General Neumann & Kemper `Apply` unnesting: deduplicated domain `D = Distinct(Project(outer, correlated_cols))`, recursive dependent-join pushdown through `Filter`, `Project`, `Aggregate` (preserving SQL empty-group defaults via `LeftJoin(D, agg)` + `COALESCE(count, 0)` before `HAVING`/post-agg), `Distinct`, `Join`, `UnionAll`, `Window`, and correlated `TopK`, joining back on `outer_col IS NOT DISTINCT FROM d_col` (`null_safe: true`).
- `src/sql/opt/rewrite.rs` (Phase 2, fixed-point up to 16 rounds):
  - Safe constant folding (never folding erroring expressions like `1/0` so untaken branches preserve runtime semantics) and boolean/comparison simplification (`NOT (a < b) -> a >= b`, CNF flattening, `IS [NOT] NULL` simplification on non-nullable columns).
  - CNF predicate pushdown past `Filter`, `Project`, `Join` (with null-rejecting `Left -> Inner` conversion and `ON` vs `WHERE` separation), `UnionAll`, `Distinct`, `Negate`, `Aggregate` (group-key predicates), `Window` (partition-key predicates), and into `Scan::pushed_filters` (never pushing into shared `ref_count > 1` nodes).
  - Top-down `ColId` liveness & dead-column pruning (unioning liveness across all parents of shared DAG nodes).
  - Redundant operator elimination (`Filter`/`Project` fusion, identity `Project` removal, `Distinct` elimination via `unique_keys`, dead inner `ORDER BY` removal, `Empty` propagation preserving ungrouped `Aggregate(Empty)`).
- `src/sql/opt/stats.rs` (Phase 3a):
  - `TableStatsProvider` trait + `Database` implementation using `split_table_morsels` + catalog metadata.
  - Bottom-up `PlanStats { est_rows, est_row_bytes }` and `unique_keys` / `dbsp_compat` propagation.
- `src/sql/opt/join_order.rs` (Phase 3b):
  - Connected `Inner`/`Cross` join hypergraph extraction respecting `Left`/`Semi`/`Anti`/`Single`/`Mark` and `ref_count > 1` barriers.
  - Exact DPccp for ≤ 10 relations (`u16` bitmasks); greedy min-cardinality fallback for > 10 relations.
  - Build-side orientation placing the smaller estimated input on the right, extracting equi-join keys into `Join::eq_keys`.
- `src/sql/opt/access_path.rs` (Phase 4a):
  - Populates `Scan::row_id_range` and `Scan::index_hint` from `Scan::pushed_filters`.

### 4. Physical Lowering & Execution (`src/sql/planner.rs`, `src/sql/join.rs`, `src/sql/executor.rs`, `src/sql/mod.rs`)
- `plan_statement(db, stmt)` lowers queries via `ir::lower` → `opt::optimize` → `PhysicalPlan`.
- Preserves `PointGet`, `IndexScan`, `IndexNestedLoopJoin`, `PaxScan` + `limit_hint`, and all DML fast paths (`ValuesInsert`, `PointUpdate`, `PointDelete`, `ScanUpdate`, `ScanDelete`, `InsertSelect`), plus `schema_stamps` / `view_stamps` / `index_stamps`.
- Adds `PhysicalPlan::ExplainText`, `QueryNode::{Empty, Values, UnionAll, ZSetDistinct, SpoolRef, Window}`, `cte_spools` evaluation cache, `HashJoin`/`NestedLoopJoin` support for `Semi`/`Anti`/`Single`/`Mark` and `null_safe` keys.

### 5. Tests & Verification
- Per-pass unit tests in `ir/validate.rs`, `opt/mod.rs`, `opt/stats.rs`, `opt/decorrelate.rs`, `opt/rewrite.rs`, `opt/join_order.rs`, and `opt/access_path.rs` (39 SQL library unit tests total).
- Integration suite `tests/sql_optimizer_tests.rs` (21 tests): structural `EXPLAIN LOGICAL` golden tests (asserting concrete `ColId`s, `refs=2`/`SharedRef`, `est_rows`, dead-column pruning, decorrelation shape, and 3-way DPccp join ordering), SQLite-3.53.3-verified independent oracle result suite, and unoptimized-vs-optimized differential equivalence tests across NULLs, duplicates, `total_cmp` floats (`-0.0`, `+0.0`, `NaN`, `-NaN`), CTEs, derived tables, set operations, subqueries, multi-way joins, and window functions.
- Verification (post-remediation of audit `5035d3c`): `cargo test --locked --lib sql`, `cargo test --locked --test sql_optimizer_tests`, `cargo test --locked --release --test sql_optimizer_tests`, `cargo clippy --locked --lib --test sql_optimizer_tests` (0 warnings in `src/sql/` and `tests/sql_optimizer_tests.rs`), and `rustfmt --edition 2024 --check` on modified optimizer/test files.
