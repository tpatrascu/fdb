# Change Inventory — `5035d3c` "vectorized_optimizer_dbsp_spine phase 2"

| | |
| :--- | :--- |
| **Commit under review** | `5035d3c` |
| **Parent (differential baseline)** | `46ee3f2` "fix review/0c0aaa4" |
| **Plan (progress)** | `progress/phase2_plan_graph_optimizer.md` |
| **Plan (detailed)** | `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md` |
| **Spec** | `specs/vectorized_optimizer_dbsp_spine_spec.md` §5, §6, §10.3, §11 Phase 2 |
| **Diff** | 20 files, +14 577 / −1 564 |
| **Application code modified by this review** | None |

## 1. Files changed

| File | Δ | Status | Subsystem |
| :--- | :--- | :--- | :--- |
| `src/sql/binder.rs` | +2606 / −352 | rewritten | HIR: CTEs, derived tables, set ops, subqueries, windows, `EXPLAIN LOGICAL` |
| `src/sql/expr.rs` | +20 / −0 | modified | `BinaryOp::Is[Not]DistinctFrom` |
| `src/sql/views.rs` | +86 / −60 | modified | DBSP materialized-view creation on new HIR |
| `src/sql/ir/mod.rs` | +1598 | new | `PlanGraph`, `NodeId`/`ColId`, `RelNode`, `MirExpr`, `PlanMeta`, `explain_logical` |
| `src/sql/ir/lower.rs` | +1606 | new | HIR → `PlanGraph` lowering |
| `src/sql/ir/validate.rs` | +447 | new | validator invariants + 4 unit tests |
| `src/sql/opt/mod.rs` | +125 | new | `OptimizeConfig`, `optimize`, `decorrelate_only` |
| `src/sql/opt/decorrelate.rs` | +1076 | new | Neumann & Kemper `Apply` unnesting (2 unit tests) |
| `src/sql/opt/rewrite.rs` | +1736 | new | folding, CNF pushdown, `ColId` pruning, redundant elimination (4 unit tests) |
| `src/sql/opt/stats.rs` | +585 | new | `TableStatsProvider`, `PlanStats`, `unique_keys`, `dbsp_compat` (0 unit tests) |
| `src/sql/opt/join_order.rs` | +779 | new | DPccp / greedy join ordering (2 unit tests) |
| `src/sql/opt/access_path.rs` | +409 | new | `_row_id` bounds + index hints (1 unit test) |
| `src/sql/planner.rs` | +1525 / −1040 | rewritten | `PlanGraph` → `PhysicalPlan` lowering |
| `src/sql/join.rs` | +290 / −91 | modified | `Semi`/`Anti`/`Single`/`Mark` + `null_safe` hash/NL joins |
| `src/sql/executor.rs` | +418 / −18 | modified | `Empty`, `Values`, `UnionAll`, `ZSetDistinct`, `SpoolRef`, `Window`, `ExplainText` |
| `src/sql/mod.rs` | +14 / −3 | modified | `pub mod ir; pub mod opt;`, `prepare_unoptimized` |
| `tests/sql_optimizer_tests.rs` | +833 | new | 6 integration tests (golden + differential) |
| `plans/vectorized_optimizer_dbsp_spine/phase1_plan.md` | +247 | new (doc) | — |
| `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md` | +79 | new (doc) | — |
| `progress/phase2_plan_graph_optimizer.md` | +98 | new (doc) | — |

No files deleted or renamed.

## 2. Files NOT changed but read to establish actual behavior

`src/sql/types.rs` (`SqlResult`, `DataType`, `AggKind`, `WindowFuncKind`, `WindowFrameSpec`),
`src/sql/expr.rs` (`eval_expr`, `sql_compare`, `OrdValue`), `src/db.rs`
(`Database::split_table_morsels`, catalog, `TableSchema`, `IndexDef`),
`src/exec/mod.rs` (PAX scan / Arrow batch extraction), `src/dbsp/view.rs`,
`src/index/mod.rs` + `src/index/key.rs` (index access paths),
`src/bin/fdb-sql.rs` (probe harness), `docs/SQL.md`, `docs/ARCHITECTURE.md`.

## 3. Consumers of the changed surface

- `SqlSession` (`src/sql/mod.rs`) → `src/bin/fdb-sql.rs`, all `tests/sql*.rs` suites.
- `src/sql/views.rs` → `src/dbsp/view.rs` (materialized views) → `tests/dbsp_tests.rs`.
- `src/sql/planner.rs::PhysicalPlan` → `src/sql/executor.rs` → `src/db.rs` transactions.
- `src/sql/opt/stats.rs::TableStatsProvider` → `Database` (`split_table_morsels`, Phase 1).
