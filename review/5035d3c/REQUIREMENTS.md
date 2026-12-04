# Requirement decomposition — Phase 2 plan

Each line is an independently verifiable requirement, derived from
`progress/phase2_plan_graph_optimizer.md` + `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md`
+ spec §5/§6/§10.3/§11.

## Component 1 — HIR & expressions
- R1.1 `EXPLAIN LOGICAL <stmt>` token-prefix parsing → `BoundStatement::Explain { mode: Logical }`; `EXPLAIN` (physical) unchanged.
- R1.2 `WITH RECURSIVE` rejected cleanly with `Error::SqlPlan`.
- R1.3 CTE lexical scope stack: sequential deps, column alias lists `WITH c(x,y)`, shadowing, unique `CteId(u32)`.
- R1.4 `BoundSource::{Table, View, Cte(CteId), Derived}` with optional table + column aliases `AS sub(a,b)`.
- R1.5 `BoundSetExpr::{Select, SetOperation{op,all,left,right}, Values, Query}`; common-type promotion across branches; top-level `ORDER BY`/`LIMIT`/`OFFSET`.
- R1.6 `HirExpr::{ScopeRef{depth,index}, ScalarSubquery, Exists, InSubquery, WindowFunc}`; multi-level `outer_scopes` resolution in `WHERE`/`HAVING`/`SELECT`/`ON`/nested subqueries; outer refs group-invariant inside inner `GROUP BY`/aggregates.
- R1.7 Window functions: `ROW_NUMBER`,`RANK`,`DENSE_RANK`,`LAG`,`LEAD`,`FIRST_VALUE`,`LAST_VALUE` + aggregate-as-window (`COUNT`,`SUM`,`AVG`,`MIN`,`MAX`); `PARTITION BY`/`ORDER BY`/`ROWS`/`RANGE` frames; default frame `RANGE UNBOUNDED PRECEDING..CURRENT ROW` when ordered / whole partition when unordered; windows over grouped queries; windows in compound `SELECT`/`ORDER BY`; rejected in `WHERE`/`GROUP BY`/`HAVING`; nested windows rejected.
- R1.8 `BinaryOp::IsNotDistinctFrom`/`IsDistinctFrom` wired into `eval_expr`, `Display`, `inferred_type`, `remap_columns`, `collect_col_refs` with `sql_compare`-consistent NULL and `total_cmp` float semantics.
- R1.9 `src/sql/views.rs::create_dbsp_materialized_view` reads the new HIR and rejects (not mis-handles) unsupported constructs.

## Component 2 — Logical IR (`src/sql/ir/`)
- R2.1 Core types present per spec §5.2/§5.3/§5.5.
- R2.2 `explain_logical` prints `NodeId`s, `ColId`s, `ref_counts`, est. rows, pushed filters, access hints.
- R2.3 Z-set set-op lowerings: `UNION ALL`→`UnionAll`; `UNION`→`Distinct(UnionAll)`; `EXCEPT`→`Distinct(UnionAll[Distinct(A), Negate(Distinct(B))])`; `INTERSECT`→`Distinct(Join(Semi, …, null_safe))`.
- R2.4 CTE lowers once to a shared `NodeId`; each consumer wraps it in a renaming `Project` minting fresh `ColId`s; `ref_count>1` preserved; `ref_count==1` fuses away.
- R2.5 `WHERE` subqueries → `Apply(Semi/Anti)`; expression-position subqueries → `Apply(Single/Mark)`.
- R2.6 Pre-agg `Project` for expression `GROUP BY` keys; operator order `Aggregate → Filter(HAVING) → stacked Window(s grouped by identical partition/order) → Project → Distinct → TopK → final Project` stripping hidden sort keys.
- R2.7 Validator: acyclicity, `ColId` scope + bounds, SSA single-definition, disjoint join-child schemas, arity consistency, zero `Apply` post-decorrelation.
- R2.8 Top-level `WHERE NOT IN` → null-aware `Anti`, simplifying to equi `Anti` when both sides statically non-nullable.
- R2.9 `MirExpr` carries zero positional indices and zero subquery ASTs post-lowering.

## Component 3 — Stratified optimizer (`src/sql/opt/`)
- R3.1 Safe constant folding (never folds erroring expressions such as `1/0` on untaken branches); boolean/comparison simplification (`NOT (a<b)`→`a>=b`), CNF flattening, `IS [NOT] NULL` on non-nullable columns.
- R3.2 Decorrelation: uncorrelated `Apply`→`Join`; correlated fast path (filter over non-correlated base, no domain scan); general N&K unnesting with domain `D=Distinct(Project(outer, corr_cols))` pushed through `Filter`, `Project`, `Aggregate` (SQL empty-group defaults via `LeftJoin(D, agg)` + `COALESCE(count,0)` before `HAVING`/post-agg), `Distinct`, `Join`, `UnionAll`, `Window`, correlated `TopK`; join-back on `IS NOT DISTINCT FROM`; clear `Error::SqlPlan` on non-unnestable patterns.
- R3.3 CNF predicate pushdown past `Filter`, `Project`, `Join` (null-rejecting `Left→Inner`, `ON` vs `WHERE` separation), `UnionAll`, `Distinct`, `Negate`, `Aggregate` (group-key only), `Window` (partition-key only), into `Scan::pushed_filters`; never into `ref_count>1` nodes.
- R3.4 Top-down `ColId` liveness & dead-column pruning, unioning liveness across all parents of shared nodes; prunes `Scan::cols`, `Project::exprs`, `Aggregate::aggs`.
- R3.5 Redundant operator elimination: `Filter`/`Project` fusion, identity `Project` removal, `Distinct` removal via `unique_keys`, dead inner `ORDER BY` removal, `Empty` propagation preserving ungrouped `Aggregate(Empty)`.
- R3.6 `TableStatsProvider` trait + `Database` impl via Phase 1 `split_table_morsels` (zero leaf I/O at height ≥ 2) + catalog metadata; bottom-up `PlanStats{est_rows, est_row_bytes}`; `unique_keys` and `dbsp_compat` propagation; selectivity heuristics (eq 0.1 / `1/n` on unique, range 0.33, `IS NULL` 0.05, multiplicative with floor).
- R3.7 Join ordering: connected `Inner`/`Cross` hypergraph extraction respecting `Left`/`Semi`/`Anti`/`Single`/`Mark` and `ref_count>1` barriers; exact DPccp ≤ 10 relations with `u16` bitmasks; greedy min-cardinality > 10; build-side orientation (smaller estimated input on the right); equi-key extraction into `eq_keys` with non-equi left in `residual`.
- R3.8 Access paths: `Scan::row_id_range` and `Scan::index_hint` populated from `Scan::pushed_filters`.
- R3.9 `optimize()` orchestration: phases 1–4, fixed point capped at 16 rounds, `validate()` after each pass in debug/test builds.

## Component 4 — Physical lowering & execution
- R4.1 `plan_statement(db, stmt)` routes every query through `ir::lower` → `opt::optimize` → `PhysicalPlan`.
- R4.2 OLTP fast paths preserved: `PointGet`, `IndexScan`, `IndexNestedLoopJoin`, `PaxScan` + `limit_hint`.
- R4.3 DML fast paths preserved: `ValuesInsert`, `PointUpdate`, `PointDelete`, `ScanUpdate`, `ScanDelete`, `InsertSelect`.
- R4.4 `schema_stamps` / `view_stamps` / `index_stamps` invalidation preserved.
- R4.5 `PhysicalPlan::ExplainText`; `QueryNode::{Empty, Values, UnionAll, ZSetDistinct, SpoolRef, Window}`; `cte_spools` evaluation cache.
- R4.6 `HashJoin`/`NestedLoopJoin` support `Semi`/`Anti`/`Single`/`Mark{is_in}` and per-key `null_safe`.
- R4.7 `src/sql/mod.rs` exports `ir`/`opt` and passes `&self.db` to `plan_statement`.

## Component 5 — Tests & verification
- R5.1 Unit tests per pass: `validate` (cycles, out-of-scope `ColId`, duplicate definer, lingering `Apply`), `decorrelate` (the 10 listed subquery shapes), `rewrite` (folding, `total_cmp`, pushdown + `Left→Inner`, shared-CTE isolation, pruning, `Distinct`/`Empty`), `join_order` (3/4/10-way DPccp + orientation, >10 greedy, `LeftJoin` barriers), `access_path` (`_row_id` bounds, secondary index).
- R5.2 `EXPLAIN LOGICAL` golden tests asserting `ColId`s, `ref_counts`, est. rows, pushed filters, pruned columns, decorrelation, join order.
- R5.3 Unoptimized-vs-optimized differential equivalence across NULLs, duplicates, `total_cmp` floats (`-0.0`,`+0.0`,`NaN`,`-NaN`), CTEs, derived tables, all four set ops, correlated/uncorrelated subqueries, multi-way joins, windows.
- R5.4 `validate()` runs after every optimizer pass.
- R5.5 `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets`, `cargo fmt --all -- --check` green.
