# Phase G1 Results: Language Basics, Session Settings & Multi-Table DML

Tracking implementation of [graph_plan.md](graph_plan.md) Phase **G1** (specification [specs/graph_reqs.md](../../specs/graph_reqs.md)) against base commit `c955c27`.

## Status

| Step | Deliverable | Requirements | Status | Verification Summary |
| --- | --- | --- | --- | --- |
| G1.1 | Math functions & `GREATEST`/`LEAST` | `FN-1`, `FN-2` | Done | 19 new `ScalarFunc` variants, AST `Floor`/`Ceil` binding, Rust `std` `f64` math & integer-preserving `FLOOR`/`CEIL`/`ROUND`/`TRUNC`/`SIGN`/`MOD`, `GREATEST`/`LEAST` null-ignoring variadics, scalar-vs-vectorized parity (`vec_expr`: 41 passed) & `g1_math_functions_and_greatest_least` |
| G1.2 | Aggregate `FILTER (WHERE ...)` & `ARG_MIN`/`ARG_MAX` | `AGG-1`, `AGG-2` | Done | Generalized multi-arg + `filter` aggregate IR, active-row pre-filtering (guarding fallible args), `ArgExtremeState` with deterministic smallest-`arg` (`NULL` last) ties & 2-column partial spill/merge, DBSP `ViewNotIncremental` rejection (`exec::pipeline::agg` + `sql::opt`: 80 passed) & `g1_aggregate_filter_and_arg_min_max` |
| G1.3 | `RIGHT OUTER JOIN` & `FULL OUTER JOIN` | `QRY-2` | Done | `JoinKind::Full`, `right_outer` lowering preserving left-to-right `SELECT *` order, decorrelation over `Full`, `Filter(Full)` weakening rewrites & empty-side elimination, RAM + Grace (NULL build keys, build-only partitions, repartition, chunked skew, cross-family fallback) + NLJ (in-memory & spilled) (`exec::pipeline::join` + `sql::opt`: 76 passed) & `g1_right_and_full_outer_join_equivalence_rewrites_and_spill` |
| G1.4 | Session settings (`SET`/`SHOW`/`RESET`, `LOCAL`, Rust API) | `SES-1` | Done | [settings.rs](../../src/sql/settings.rs), parent-backed `MemoryManager::child` for `statement_memory_limit_bytes`, dynamic `ExecContext` wiring (`max_recursion_rounds`, `max_recursion_rows`, `random_seed`, `worker_threads`), `SET`/`SHOW`/`RESET`/`LOCAL`, `SqlSession::{set_setting, setting, settings}`, `PreparedStatement::plan_settings_stamp`, & `g1_session_settings_set_show_reset_and_enforcement` |
| G1.5 | Permanent CTAS, permanent `TRUNCATE`, `UPDATE ... FROM`, `DELETE ... USING` | `SES-3` (perm), `SES-4` (perm), `SES-5` | Done | CTAS bare-alias token pre-pass (`preprocess_ctas_tokens`), bulk-insert CTAS (`WITH [NO] DATA`, `IF NOT EXISTS`), `WalRecordType::TruncateTable = 19` + WAL replay + watched retraction / unwatched root-swap `Database::truncate_table(s)`, `JoinUpdate` (Halloween protection + deterministic multi-match error + post-update `RETURNING`) & `JoinDelete` (dedup + Halloween protection); verified in `g1_permanent_ctas_truncate_and_multi_table_dml` & `truncate_table_wal_replay_and_reopen_durability` |
| G1.6 | Acceptance suite (`W9`, `W15`), lockstep docs & exit quality gates | Verification & Docs | Done | [graph_sql_tests.rs](../../tests/graph_sql_tests.rs) (8 topologies × 3 execution modes + larger RMAT spill for **W9** & **W15**), 7 docs updated in lockstep, `docs_tests`, `fmt`, `clippy -D warnings`, and full `cargo test --locked --all-targets` green |

## Step Log

- **G1.1 (`FN-1`, `FN-2`)**:
  - Added 19 `ScalarFunc` variants (`Power`, `Sqrt`, `Cbrt`, `Exp`, `Ln`, `Log10`, `Log2`, `LogBase`, `Floor`, `Ceil`, `Round`, `Trunc`, `Sign`, `Mod`, `Pi`, `Degrees`, `Radians`, `Greatest`, `Least`) in `src/sql/expr.rs`, binder support (`binder/{expr,aggregate,budget,query,hir}.rs`), optimizer null-rejection handling for `GREATEST`/`LEAST` in `src/sql/opt/rewrite.rs`, DBSP checkpoint tags `9..=27` in `src/dbsp/circuit/checkpoint.rs`, and vectorized kernels in `src/exec/vec_expr/{mod,scalar}.rs`.
  - Added differential scalar-vs-vectorized parity tests in `src/exec/vec_expr/tests/differential.rs` and end-to-end SQL tests in `tests/sql_query_tests.rs`.
- **G1.2 (`AGG-1`, `AGG-2`)**:
  - Generalized `HirAggregate`, `MirAggregate`, and `VecAggSpec` to carry `args: Vec<Expr>`, `filter: Option<Expr>`, and `AggKind::{ArgMin, ArgMax}` (with `MIN_BY`/`MAX_BY` aliases).
  - Implemented per-aggregate `FILTER (WHERE ...)` pre-filtering (evaluating argument expressions only on active rows) and `ArgExtremeState` with deterministic tie-breaking (smallest `arg`, `NULL` last) plus 2-column partial spill/merge across `src/exec/pipeline/agg/{mod,acc,hash_table,partials,sink,distinct_keys}.rs`.
  - Marked `FILTER` and `ArgMin`/`ArgMax` as `DbspCompat::BatchOnly` and rejected them cleanly with `Error::ViewNotIncremental` in `src/dbsp/circuit/validate.rs`.
- **G1.3 (`QRY-2`)**:
  - Added `JoinKind::Full` across HIR, MIR, optimizer, planner, and pipeline executors; lowered `RIGHT [OUTER] JOIN` (`BoundJoin::right_outer`) to `Project(A.*, B.*)(B LEFT JOIN A)` preserving left-to-right `SELECT *` column order.
  - Added `FULL` join support in `decorrelate.rs`, `rewrite.rs` (converting `Filter(Full)` to `Inner`/`Left`/swapped-`Left` and eliminating one-sided empty `Full` joins — caught and fixed an inverted `(rej_l, rej_r)` branch via `EXPLAIN LOGICAL` + `assert_opt_equiv` testing), `opt/stats.rs`, and `dbsp/circuit/validate.rs`.
  - Extended `HashJoinBuildSink` / `HashJoinProbeOp` (RAM + full Grace path including `null_key_rows`, `EmitUnmatchedBuild`, `ChunkedSkew`, `CrossFamilyFallback`, and `Repartition`) and `NestedLoopJoinProbeOp` (in-memory & spilled) with `matched_right` tracking; rejected `JoinKind::Full` in `IndexNestedLoopJoinOp`.
- **G1.4 (`SES-1`)**:
  - Created `src/sql/settings.rs` (`SettingKey`, `SettingValue`, `SessionExecSettings`, `SessionSettings`) supporting `max_recursion_rounds`, `max_recursion_rows`, `random_seed`, `statement_memory_limit_bytes`, and `worker_threads`, with transactional `SET LOCAL` rollback on both `COMMIT` and `ROLLBACK`.
  - Added parent-backed `MemoryManager::child` in `src/exec/spill/memory.rs` so tightening `statement_memory_limit_bytes` enforces both the per-statement cap/spill trigger and the shared database-wide cap atomically.
  - Wired `SET`/`SHOW`/`RESET` statements, `PreparedStatement::plan_settings_stamp`, `ExecContext::new_with_session`, `SpoolBuffer::total_rows`, and `SqlSession::{set_setting, setting, settings}`.
- **G1.5 (`SES-3`, `SES-4`, `SES-5`)**:
  - Added `preprocess_ctas_tokens` in `src/sql/binder/preprocess.rs` for bare CTAS column alias lists, CTAS binding in `src/sql/binder/ddl.rs` (rejecting `TEMP` until G4, untyped `NULL`/params, and explicit txns), and materialize-then-create single-transaction bulk insert in `src/sql/executor.rs`.
  - Added `WalRecordType::TruncateTable = 19` (`src/wal/record.rs`), WAL recovery replay (`src/wal/recovery.rs`), `init_empty_index_root` (`src/index/mod.rs`), and `Database::truncate_table(s)` (`src/db/{mod,catalog}.rs`) supporting both watched full retraction (CDC/views) and unwatched atomic root-swap + page reclaim + `_row_id` reset.
  - Added `BoundJoinUpdate`/`BoundJoinDelete` (`src/sql/binder/dml.rs`), `PhysicalPlan::{JoinUpdate, JoinDelete}` (`src/sql/planner.rs`), and collect-then-apply execution (`src/sql/executor.rs`) with Halloween protection, deterministic multi-match error (`"UPDATE ... FROM matched a target row more than once"`), `DELETE ... USING` target deduplication, and post-update `RETURNING *`/`alias.*`.
- **G1.6 (Graph Acceptance Suite, Docs & Quality Gates)**:
  - Created `tests/graph_sql_tests.rs` with deterministic `SplitMix64` graph generators (`path`, `cycle`, `star`, `grid_2d`, `complete`, `disconnected_union`, `erdos_renyi`, `rmat` retaining self-loops & parallel edges), Rust reference oracles, 3-mode execution matrix (`worker_threads=1`, `worker_threads=4`, `worker_threads=2` + tight spill memory limit), and workloads **W9** (triangles + local clustering coefficient) and **W15** (single-pass `FILTER` & `FULL OUTER JOIN` in/out degrees + degree distribution).
  - Updated 7 documentation files in lockstep: `docs/SQL.md`, `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`, `docs/CONFIGURATION.md`, `docs/ERRORS.md`, `docs/RUST_API.md`, and `docs/STORAGE_FORMAT.md`.

## Final Verification Gates

All Phase G1 exit criteria passed with zero warnings and zero failures:

1. `cargo fmt --all -- --check` — **PASS** (exit 0)
2. `cargo clippy --locked --all-targets -- -D warnings` — **PASS** (exit 0, 0 warnings)
3. `cargo test --locked --all-targets` — **PASS** (exit 0, **1,145 passed, 0 failed**, 5 pre-existing ignored)
   - `lib` unit tests: 779 passed
   - `tests/graph_sql_tests.rs` (**W9** & **W15** across 8 topologies × 3 modes + larger RMAT spill): 3 passed
   - `tests/sql_query_tests.rs`: 17 passed (including 4 new G1 suites)
   - `tests/sql_optimizer_tests.rs`: 26 passed (including `g1_right_and_full_outer_join_equivalence_rewrites_and_spill`)
   - `tests/recovery_tests.rs`: 33 passed (including `truncate_table_wal_replay_and_reopen_durability`)
   - `tests/docs_tests.rs`: 1 passed
   - All remaining integration test suites (`cdc_tests`, `concurrency_tests`, `dbsp_circuit_tests`, `dbsp_tests`, `differential_matrix_tests`, `differential_tests`, `exec_pool_tests`, `group_commit_tests`, `hint_sweeper_tests`, `index_tests`, `mvcc_tests`, `pax_page_tests`, `spill_tests`, `sql_index_tests`, `sql_numeric_tests`, `sql_tests`, `sql_transaction_tests`, `vectorized_exec_tests`, `vectorized_scan_tests`, `view_recovery_tests`, `zz_ir_probe`, `zz_recursion`): 100% passed.
