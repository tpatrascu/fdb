# Phase 2 Implementation Plan: `PlanGraph` IR & Stratified Optimizer

Implements **Phase 2** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§5, §6, §10.3, §11), tracked in [`progress/phase2_plan_graph_optimizer.md`](file:///home/gigid/dev/fdb/progress/phase2_plan_graph_optimizer.md).

No backward compatibility will be preserved for internal SQL IR/HIR/planner types; all SQL queries cut over cleanly to the unified `HIR -> PlanGraph -> Stratified Optimizer -> PhysicalPlan` pipeline.

---

## Architecture & Key Design Decisions

1. **Three-tier expression & plan hierarchy (clean cutover):**
   - **HIR (`src/sql/binder.rs`):** `BoundQuery` / `BoundSetExpr` / `HirExpr` supporting CTEs (`WITH`), derived tables, `UNION`/`INTERSECT`/`EXCEPT`, correlated & uncorrelated `IN`/`EXISTS`/scalar subqueries, `OVER (...)` window functions, and `EXPLAIN LOGICAL`.
   - **Logical IR (`src/sql/ir/`):** Arena-backed DAG `PlanGraph` (`NodeId`, `ColId`, `RelNode`, `MirExpr`, `PlanMeta`) with zero positional indices.
   - **Physical Plan (`src/sql/planner.rs`):** Lowered directly from the optimized `PlanGraph` into OLTP fast paths (`PointGet`, `IndexScan`, `IndexNestedLoopJoin`, DML) or `QueryNode` trees + `cte_spools` using positional `BoundExpr`.
   - [`src/sql/views.rs`](file:///home/gigid/dev/fdb/src/sql/views.rs) is updated in-place to read the new `BoundQuery` HIR (until Phase 5 replaces it with `PlanGraph -> DbspCircuit`).

2. **SSA `ColId` uniqueness across shared CTE DAG nodes:**
   - Each CTE lowers once to a shared `NodeId` (`ref_count > 1` when referenced multiple times).
   - Each CTE consumer wraps that `NodeId` in a lightweight renaming `Project` minting fresh consumer `ColId`s, keeping self-joins unambiguous (`WITH c AS (...) SELECT * FROM c c1 JOIN c c2`), enabling dead-column liveness union across consumers, and fusing away automatically when `ref_count == 1`.

3. **Exact SQL NULL, `total_cmp` float, and 3-valued subquery semantics:**
   - Add `BinaryOp::IsNotDistinctFrom` / `IsDistinctFrom` to [`src/sql/expr.rs`](file:///home/gigid/dev/fdb/src/sql/expr.rs) and `null_safe: bool` on `JoinEqKey` for SQL-correct `INTERSECT` on `NULL`s and Neumann & Kemper decorrelation on nullable correlation keys.
   - `JoinKind` supports `Inner | Left | Semi | Anti | Cross | Single | Mark { mark_col, is_in }`:
     - `Single` enforces ≤ 1 right match per left row (erroring on > 1, NULL-padding on 0) for scalar subqueries.
     - `Mark` supports expression-position `EXISTS` and 3-valued `IN` (`TRUE`/`FALSE`/`NULL`) in `SELECT`, `OR`, `CASE`, and `NOT`.
     - Top-level `WHERE` `NOT IN` lowers to null-aware `Anti` (`lhs = rhs OR lhs IS NULL OR rhs IS NULL`), simplifying to equi `Anti` when both sides are statically non-nullable.

4. **End-to-end Phase 2 execution for real differential equivalence testing:**
   - Extend `QueryNode`, [`src/sql/join.rs`](file:///home/gigid/dev/fdb/src/sql/join.rs), and [`src/sql/executor.rs`](file:///home/gigid/dev/fdb/src/sql/executor.rs) with `Empty`, `Values`, `UnionAll`, `ZSetDistinct`, `SpoolRef`, `Window`, and extended join kinds so every new SQL construct runs end-to-end through `SqlSession` and unoptimized-vs-optimized plans can be verified for exact runtime equivalence.

---

## Proposed Changes

### 1. HIR & Expression Extensions
- **[MODIFY] [`src/sql/expr.rs`](file:///home/gigid/dev/fdb/src/sql/expr.rs)** — Add `BinaryOp::IsNotDistinctFrom` and `BinaryOp::IsDistinctFrom` with `sql_compare`-consistent NULL and `total_cmp` float evaluation.
- **[MODIFY] [`src/sql/binder.rs`](file:///home/gigid/dev/fdb/src/sql/binder.rs)** — Replace flat `BoundQuery` with full HIR (`BoundCte`, `BoundSetExpr::{Select, SetOperation, Values, Query}`, `BoundSource::{Table, View, Cte, Derived}`, `HirExpr` with outer-scope `depth`, `ScalarSubquery`, `Exists`, `InSubquery`, `WindowFunc`); add `ExplainMode::{Physical, Logical}` + `EXPLAIN LOGICAL` token-prefix parsing; reject `WITH RECURSIVE` cleanly.
- **[MODIFY] [`src/sql/views.rs`](file:///home/gigid/dev/fdb/src/sql/views.rs)** — Adapt `create_dbsp_materialized_view` to read the new `BoundQuery` / `BoundSelect` HIR.

### 2. Logical IR (`PlanGraph`)
- **[NEW] `src/sql/ir/mod.rs`** — `NodeId`, `ColId`, `ColInfo`, `TableColRef`, `MirExpr`, `MirAggExpr`, `MirWindowExpr`, `OrderKey`, `JoinKind`, `JoinEqKey`, `MirRowIdBounds`, `IndexAccessPath`, `RelNode`, `PlanGraph`, `PlanMeta` (`output_schema`, `ref_counts`, `unique_keys`, `stats`, `dbsp_compat`), and `explain_logical`.
- **[NEW] `src/sql/ir/lower.rs`** — HIR → `PlanGraph` lowering (Z-set set-op lowerings, shared CTE DAG nodes with consumer `Project` renames, `WHERE` & expression subqueries → `RelNode::Apply`, pre-aggregate expression projections, stacked `Window` grouping, hidden `ORDER BY` projection cleanup).
- **[NEW] `src/sql/ir/validate.rs`** — Structural & semantic validator verifying acyclicity, `ColId` scope/bounds, SSA single-definition uniqueness (and disjoint join children), arity consistency, and zero remaining `Apply` nodes post-decorrelation.

### 3. Stratified Optimizer (`src/sql/opt/`)
- **[NEW] `src/sql/opt/mod.rs`** — `OptimizeConfig` and `optimize()` orchestrator invoking Phases 1–4 with `validate()` after each pass in debug/test builds.
- **[NEW] `src/sql/opt/decorrelate.rs`** — Phase 1: Uncorrelated `Apply` → direct `Join`; correlated fast paths; general Neumann & Kemper `Apply` unnesting via deduplicated domain `D` and recursive pushdown through `Filter`, `Project`, `Aggregate` (preserving SQL empty-group defaults like `COUNT(*) = 0` before `HAVING`/post-agg), `Distinct`, `Join`, `UnionAll`, `Window`, and correlated `TopK`, joining back with null-safe equality.
- **[NEW] `src/sql/opt/rewrite.rs`** — Phase 2 fixed-point loop (up to 16 rounds):
  - Safe constant folding (preserving runtime errors on untaken branches) & boolean/comparison simplification.
  - CNF predicate pushdown past `Filter`, `Project`, `Join` (with null-rejecting `Left -> Inner` conversion and `ref_count == 1` guard for shared DAG nodes), `UnionAll`, `Distinct`, `Negate`, `Aggregate`, `Window`, and into `Scan::pushed_filters`.
  - Top-down `ColId` dead-column pruning (unioning liveness across all parents of shared nodes).
  - Redundant operator elimination (`Filter`/`Project` fusion, `Distinct` removal via `unique_keys`, dead inner `ORDER BY` removal, `Empty` propagation preserving ungrouped `Aggregate(Empty)`).
- **[NEW] `src/sql/opt/stats.rs`** — Phase 3a: `TableStatsProvider` trait (implemented on `Database` via Phase 1's `split_table_morsels` + catalog metadata) and bottom-up `PlanStats` / `unique_keys` / `dbsp_compat` computation.
- **[NEW] `src/sql/opt/join_order.rs`** — Phase 3b: Connected `Inner`/`Cross` join hypergraph extraction (respecting outer/semi/anti and shared-node barriers), exact DPccp for ≤ 10 relations (`u16` bitmasks) with greedy min-cardinality fallback for > 10 relations, equi-key extraction, and smaller-side-right build orientation.
- **[NEW] `src/sql/opt/access_path.rs`** — Phase 4a: `_row_id` range bound and secondary B+ tree index prefix/range extraction on `RelNode::Scan`.

### 4. Physical Lowering & Executor Cutover
- **[MODIFY] [`src/sql/planner.rs`](file:///home/gigid/dev/fdb/src/sql/planner.rs)** — Replace direct HIR planning with `PlanGraph` → `opt::optimize` → `PhysicalPlan` lowering (`PointGet`, `IndexScan`, `IndexNestedLoopJoin`, `PaxScan` + `limit_hint`, `cte_spools`, `ExplainText`, `Empty`, `Values`, `UnionAll`, `ZSetDistinct`, `SpoolRef`, `Window`).
- **[MODIFY] [`src/sql/join.rs`](file:///home/gigid/dev/fdb/src/sql/join.rs)** — Support `Semi`, `Anti`, `Single`, `Mark { is_in }` and per-key `null_safe` matching in `execute_hash_join` / `execute_nested_loop_join`.
- **[MODIFY] [`src/sql/executor.rs`](file:///home/gigid/dev/fdb/src/sql/executor.rs)** — Execute `ExplainText`, `cte_spools` / `SpoolRef`, `Empty`, `Values`, `UnionAll`, `ZSetDistinct`, `Window`, and extended join kinds.
- **[MODIFY] [`src/sql/mod.rs`](file:///home/gigid/dev/fdb/src/sql/mod.rs)** — Export `pub mod ir;` and `pub mod opt;`, pass `&self.db` to `plan_statement`.

---

## Verification Plan

1. **Unit tests per pass:**
   - `ir/validate.rs`: cycle detection, out-of-scope `ColId`, duplicate defining `ColId`, lingering `Apply`.
   - `opt/decorrelate.rs`: uncorrelated/correlated `EXISTS`, `NOT EXISTS`, `IN`, `NOT IN` (nullable & non-nullable), scalar subqueries (empty group `COUNT(*) = 0`, `HAVING`, `NULL` correlation keys, multi-row error), expression-position `EXISTS`/`IN`.
   - `opt/rewrite.rs`: safe constant folding, `NOT (a < b)` with `total_cmp` floats, CNF pushdown + `Left -> Inner` conversion, shared-CTE filter isolation, `ColId` pruning, `Distinct` & `Empty` elimination.
   - `opt/join_order.rs`: 3-, 4-, and 10-way DPccp optimal trees + build-side orientation, >10-way greedy fallback, `LeftJoin` barriers.
   - `opt/access_path.rs`: `_row_id` bounds and secondary index extraction.
2. **Golden & differential equivalence tests ([NEW] `tests/sql_optimizer_tests.rs`):**
   - `EXPLAIN LOGICAL` golden tests verifying `ColId`s, `ref_counts`, estimated rows, pushed filters, pruned columns, decorrelation, and join ordering.
   - Unoptimized vs. optimized equivalence tests (using bit-exact float comparison) across NULLs, duplicates, `total_cmp` floats (`-0.0`, `+0.0`, `NaN`, `-NaN`), CTEs, derived tables, `UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT`, correlated/uncorrelated subqueries, multi-way joins, and window functions.
3. **Full repository checks:**
   - `cargo test --locked --all-targets`
   - `cargo clippy --locked --all-targets`
   - Scoped `cargo fmt --all -- --check`
