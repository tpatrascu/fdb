# Final Remediation Report — Audit `5035d3c` ("vectorized_optimizer_dbsp_spine phase 2")

**Date:** 2026-12-04
**Audit Baseline Commit:** `b21b820aa651355564e7016bc04b4dfc5b0885f2` (review of `5035d3c`)
**Original Spec & Plan:** `specs/vectorized_optimizer_dbsp_spine_spec.md` (§5, §6, §10.3, §11 Phase 2), `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md`, `progress/phase2_plan_graph_optimizer.md`
**Persistent Tracking Artifacts:**
- `review/5035d3c/REMEDIATION_PLAN.md`
- `review/5035d3c/REMEDIATION_PROGRESS.md`
- `review/5035d3c/REMEDIATION_LOG.md`
- `review/5035d3c/VERIFICATION_MATRIX.md`

---

## 1. Executive Summary

All **21 original findings** from `review/5035d3c/REPORT.md` (`F-01`–`F-21`), the pre-existing binder panic (`B-08` from `agents/01_binder_hir.md`), and **2 newly discovered defects** uncovered during root-cause inspection (`N-01`, `N-02`) have been resolved, reviewed, and independently verified across debug builds, release builds, and an external SQLite 3.53.3 differential oracle.

Key outcomes:
- **Zero panics & zero stale-snapshot bugs** in the logical optimizer (`F-01`, `F-07`, `N-02b`).
- **Exact SQL qualifier hiding & correlated subquery resolution** (`F-02`, `F-03`, `F-04`, `F-10`, `F-11`, `F-15`), eliminating silent tautology captures and supporting `INNER`/`LEFT JOIN ... ON` subqueries, correlated derived tables, outer-column projection, expression `GROUP BY` keys, and multi-consumer correlated CTEs (`N-01`, `N-02a`).
- **Profile-independent plan validation & zero-column `UnionAll` pruning** (`F-05`, `F-06`), ensuring debug and release builds enforce identical `PlanGraph` invariants.
- **Stack-safe expression pipeline** (`F-08`), making `tests/zz_recursion.rs` pass (100 `AND` conjuncts on a 1 MiB stack, 350 `AND`/`OR` conjuncts optimized on a 2 MiB stack), executing 400-term `AND`/`OR` chains cleanly, and rejecting adversarial 5,000-term / deeply nested expressions with clean `Error::SqlPlan`.
- **Exhaustive SQL input hardening** (`F-12`, `F-16`, `F-17`, `F-18`, `F-19`, `F-20`, `B-08`), including blocking destructive silent-drop `DELETE ... TABLESAMPLE` and non-ASCII hex literal panics.
- **Refined cardinality estimation & falsifiable verification suite** (`F-13`, `F-14`, `F-21`): SQL unit tests expanded from **13 → 39**, integration optimizer tests expanded from **6 → 21** (including concrete `EXPLAIN LOGICAL` golden assertions and a 27-query SQLite-verified oracle suite), and **819/819** shared-SQL external oracle queries matched SQLite 3.53.3 with 0 panics and 0 mismatches.

---

## 2. Overall Remediation Verdict

**READY TO MERGE.** Every release-blocking, high, medium, low, and newly discovered defect is verified resolved with regression tests, unconditional `PlanGraph` validation enabled in debug and release, and full green debug + release `--all-targets` test runs.

---

## 3. Total Original Findings

- **21 canonical findings** from `review/5035d3c/REPORT.md` (`F-01`–`F-21`, consolidating `L-01`–`L-10` from `agents/00_lead_probes.md` and `B-01`–`B-07`, `B-09`–`B-12` from `agents/01_binder_hir.md`).
- **+ 1 pre-existing reachable panic** documented in `agents/01_binder_hir.md` (`B-08`: `decode_hex_bytes` UTF-8 panic on `X'日本'`, also noted in `REPORT.md` §4 pre-existing list) — remediated defensively as part of `src/sql/binder.rs`.
- **Total original audit items addressed:** **22** (`3 Critical`, `4 High`, `8 Medium` [incl. `B-08`], `7 Low`).

---

## 4. Total Verified Resolutions

- **24 / 24** tracked items (`F-01`–`F-21`, `B-08`, `N-01`, `N-02`) are **VERIFIED**.

| ID | Alias | Severity | Disposition | Key Evidence |
| :--- | :--- | :--- | :---: | :--- |
| F-01 | L-01 | Critical | VERIFIED | `pushdown_multi_conjunct_join_on_and_where_tracks_schemas_and_ref_counts`, `pushdown_join_multi_conjunct_and_subqueries_regression`, 757/757 fuzz queries |
| F-02 | B-01 | Critical | VERIFIED | `binder_alias_hides_base_name_and_depth2_correlation_regression`, 7/7 `queries_depth2.txt` |
| F-03 | L-02 | Critical | VERIFIED | Root cause of all 7 audit repros traced to F-02; hardened `decorrelate.rs` (`N-01`, `N-02a`); `correlated_cte_multi_reference_and_depth2_depth3_regression`; 7/7 `queries_depth2.txt`, 20/20 `queries_correlated.txt` |
| F-04 | B-02 | High | VERIFIED | `subquery_projecting_outer_column_ssa_regression`, `zz_ir_probe` |
| F-05 | L-03, B-03 | High | VERIFIED | `prune_columns_handles_zero_live_union_all_including_shared_branch`, `union_all_zero_live_columns_pruning_regression` (debug + release) |
| F-06 | L-08 | High | VERIFIED | `default_config_validates_each_pass`, full release `--all-targets` (251/251) |
| F-07 | (L-01) | High | VERIFIED | Dynamic `schemas`/`post_schemas`/`ref_counts` across `pushdown_predicates`, `prune_columns`, `eliminate_redundant` |
| F-08 | L-04, B-07 | Medium | VERIFIED | `tests/zz_recursion.rs` passes (100 AND on 1 MiB, 350 AND/OR on 2 MiB), `stack_safe_long_and_or_chains_and_expr_budget_regression` |
| F-09 | L-07 | Medium | VERIFIED | `redundant_drops_dead_topk_beneath_project_but_preserves_limit_and_shared_topk`, `dead_inner_order_by_beneath_project_eliminated` |
| F-10 | L-05, B-12 | Medium | VERIFIED | `join_on_subqueries_and_values_subquery_rejection_regression`, 20/20 `queries_correlated.txt` |
| F-11 | L-06 | Medium | VERIFIED | `correlated_derived_table_inside_subquery_regression` |
| F-12 | B-04 | Medium | VERIFIED | `order_by_ordinal_validation_regression` |
| F-13 | L-09 | Medium | VERIFIED | 4 new unit tests in `src/sql/opt/stats.rs`, `dpccp_prefers_unique_pk_join_over_non_unique_join_on_equal_sized_tables` |
| F-14 | (Proc) | Medium | VERIFIED | 39 SQL unit tests, upgraded `explain_logical_golden_tests`, 27-query `external_oracle_verified_sql_results`, 819/819 SQLite oracle run |
| F-15 | B-06 | Low | VERIFIED | `correlated_group_by_expression_and_cte_and_unaliased_derived_regressions` |
| F-16 | B-09 | Low | VERIFIED | `correlated_group_by_expression_and_cte_and_unaliased_derived_regressions` |
| F-17 | B-11 | Low | VERIFIED | `correlated_group_by_expression_and_cte_and_unaliased_derived_regressions` |
| F-18 | B-10 | Low | VERIFIED | `explain_modifiers_and_nesting_rejected_regression` |
| F-19 | L-10 | Low | VERIFIED | `#[doc(hidden)]` on `SqlSession::prepare_unoptimized` |
| F-20 | B-05 | Low/Med | VERIFIED | `from_table_factor_modifiers_rejected_regression` (including `DELETE ... TABLESAMPLE`) |
| F-21 | (Doc) | Low | VERIFIED | Updated `progress/phase2_plan_graph_optimizer.md` against executed commands |
| B-08 | (Pre-ex) | Medium | VERIFIED | `non_ascii_hex_literal_returns_parse_error_regression` (`X'日本'`, `X'€€'`) |

---

## 5. Invalid or Already Resolved Findings

None of the 22 audit findings were invalid. However, independent root-cause investigation corrected the diagnosis of **F-03**:
- All 7 depth-2 failures reported in `review/5035d3c/logs/probe02_depth2_correlation.log` were actually caused by **F-02** (`FROM a1 ... FROM a1 a2 WHERE ... a1.k` capturing `a1.k` onto inner `a2`), not by missing grandparent columns in inner `Apply::correlated_cols`.
- The reviewer's suggested fix for F-03 (putting grandparent columns into inner `Apply::correlated_cols`) was deliberately **not** adopted because bottom-up decorrelation projects each `Apply`'s domain `D` strictly from its immediate `outer` node. Instead, fixing F-02 resolved all 7 audit repros, and deep audit of `decorrelate.rs` uncovered and resolved two genuine decorrelator defects (`N-01`, `N-02a`).

---

## 6. Blocked or Deferred Findings

**None.** Zero findings are blocked or deferred. (Column-level NDV histograms remain a natural future enhancement outside Phase 2's lightweight-stats scope; the no-NDV heuristic in `F-13` is refined and documented.)

---

## 7. Newly Discovered and Resolved Findings

| ID | Severity | Root Cause | Resolution | Verification |
| :--- | :---: | :--- | :--- | :--- |
| **N-01** | High | `decorrelate::push_dependent_join` was not memoized on shared DAG `NodeId`s, causing SSA duplicate-definer failures on multi-consumer correlated CTEs (`WITH c AS (... GROUP BY ...) SELECT ... FROM c c1 JOIN c c2`) and nested depth-2 ungrouped aggregates sharing a correlated domain. | Added `DependentJoinMemo` memoization with `out_col_remap` propagation across every operator arm and single renaming `Project` cloning on cache hits. | `correlated_shared_cte_memoizes_without_duplicate_definers`, `correlated_cte_multi_reference_and_depth2_depth3_regression` |
| **N-02** | Medium | (a) `push_dependent_join`'s `!l_corr && r_corr` `Join` arm emitted `dr` in the middle of output columns instead of at the front (`cur_d ++ orig_out_cols`), breaking positional alignment under `UnionAll`; single-side `Join` pushdown lacked `eq_keys` correlation side guards; both-sides `Join` remapped `k.right` with `dl` instead of `dr`. (b) `pushdown_predicates` checked pass-level `changed` instead of join-local `join_converted` at `rewrite.rs:718`. | (a) Reordering `Project` emitting `dr ++ out_cols`, `eq_left_corr`/`eq_right_corr` guards, separate `dl_map`/`dr_map`/`both_map`, and `UnionAll` per-column type validation in `validate.rs`. (b) Local `join_converted` flag in `pushdown_predicates`. | `union_all_over_right_correlated_inner_join_aligns_domain_columns`, `join_eq_key_with_correlated_col_on_uncorrelated_side_decorrelates`, `pushdown_join_changed_flag_is_local_not_pass_wide` |

---

## 8. Requirement Compliance Matrix

All 40 Phase 2 requirements (`R1.1`–`R5.5` in `review/5035d3c/REQUIREMENTS.md`) are now **Implemented & Verified**:
- **Component 1 (HIR & expressions, R1.1–R1.9):** 9/9 Implemented & Verified (resolved R1.1 `F-18`, R1.3 `F-16`, R1.4 `F-11`/`F-17`/`F-20`, R1.5 `F-12`, R1.6 `F-02`/`F-03`/`F-04`/`F-10`/`F-11`/`F-15`).
- **Component 2 (Logical IR, R2.1–R2.9):** 9/9 Implemented & Verified (resolved R2.4 `N-01`, R2.7 `F-04`/`F-05` + `UnionAll` column type invariant).
- **Component 3 (Stratified optimizer, R3.1–R3.9):** 9/9 Implemented & Verified (resolved R3.2 `F-03`/`N-01`/`N-02a`, R3.3 `F-01`/`F-07`/`N-02b`, R3.4 `F-05`/`F-07`, R3.5 `F-09`, R3.6 `F-13`, R3.9 `F-06`).
- **Component 4 (Physical & executor, R4.1–R4.7):** 7/7 Implemented & Verified (all OLTP/DML/MV/invalidation suites green).
- **Component 5 (Tests & verification, R5.1–R5.5):** 5/5 Implemented & Verified (resolved R5.1–R5.3 `F-14`, R5.4 `F-06`, R5.5 `F-21`).

See `review/5035d3c/VERIFICATION_MATRIX.md` for full requirement-to-test traceability.

---

## 9. Summary of Architectural Changes

1. **Dynamic metadata maintenance in `src/sql/opt/rewrite.rs`:** `add_filter_node` keeps `schemas.len() == graph.nodes.len()`, `ref_counts` is refreshed on every mutation, and `prune_columns` tracks `post_schemas` bottom-up so `UnionAll` supports 0-column pruning and shared-branch alignment safely.
2. **Unconditional `PlanGraph` validation (`src/sql/opt/mod.rs`, `src/sql/ir/validate.rs`):** `OptimizeConfig::default().validate_each_pass` is unconditionally `true` in debug and release; `validate()` additionally enforces `UnionAll` per-column `DataType` consistency.
3. **Memoized DAG-safe decorrelation (`src/sql/opt/decorrelate.rs`):** `push_dependent_join` memoizes shared DAG subgraphs (`DependentJoinMemo`) with `out_col_remap` propagation and strictly enforces the `cur_d ++ out_cols` output-order invariant across every operator arm.
4. **Full SQL scope & `JOIN ... ON` subquery lowering (`src/sql/binder.rs`, `src/sql/ir/lower.rs`):** `BoundRelation::matches_qualifier` hides base names under explicit aliases and keeps un-aliased derived tables non-qualifiable; `outer_scopes` threads through `Derived` tables; `INNER`/`CROSS` `JOIN ON` subqueries lower via post-join `lower_where_filter` and `LEFT JOIN ON` subqueries lower via `ApplyKind::Left`.
5. **Stack-safe expression pipeline (`src/sql/{binder,expr,ir/mod,ir/lower,opt/rewrite}.rs`):** Iterative AST budget enforcement (`MAX_EXPR_DEPTH = 128`, `MAX_EXPR_NODES = 8192`) combined with iterative `AND`/`OR` spine unwinding, balanced binary tree folding (`ceil(log2(N))` depth), and `compact_scan_filters`.
6. **Sublinear non-unique join cardinality heuristic (`src/sql/opt/stats.rs`):** Uses `n^0.75` distinctness when neither equi-join side is unique so DPccp strictly prefers selective PK/FK joins over many-to-many joins.

---

## 10. Regression Tests Added

- **Library unit tests (+26 new SQL tests → 39 total SQL unit tests, 106 total library unit tests):**
  - `src/sql/opt/mod.rs`: `default_config_validates_each_pass`
  - `src/sql/opt/stats.rs`: 4 new tests covering filter selectivity, all join regimes (incl. F-13), `unique_keys`/`dbsp_compat` propagation, and `Database` `TableStatsProvider`
  - `src/sql/opt/decorrelate.rs`: 8 new tests covering uncorrelated `Apply` variants, correlated `Anti`, `Mark { is_in: true }`, correlated `TopK`, correlated `Aggregate` + `HAVING`, shared correlated CTE memoization (`N-01`), `UnionAll` over right-correlated `Join` (`N-02a`), and `JoinEqKey` correlated-side fallback (`N-02a`)
  - `src/sql/opt/rewrite.rs`: 7 new tests covering multi-conjunct `ON` + `WHERE` (`F-01`/`F-07`), local `join_converted` (`N-02b`), 0-live-col & shared-branch `UnionAll` pruning (`F-05`), dead `TopK` under `Project` (`F-09`), `total_cmp` negated float comparison & `IS [NOT] NULL` simplification, full `Empty` propagation, and dead `Window` pruning
  - `src/sql/opt/join_order.rs`: 3 new tests covering 4-way/10-way DPccp + build-side orientation, `LeftJoin`/shared-CTE barriers, and PK vs non-unique join preference (`F-13`)
  - `src/sql/opt/access_path.rs`: 3 new tests covering `_row_id` bounds/equality, composite index prefix+range/`IS NULL` safety, and unique PK preference
- **Integration tests (`tests/sql_optimizer_tests.rs`, +15 new tests → 21 total tests):**
  - `pushdown_join_multi_conjunct_and_subqueries_regression` (`F-01`, `F-07`)
  - `union_all_zero_live_columns_pruning_regression` (`F-05`)
  - `dead_inner_order_by_beneath_project_eliminated` (`F-09`)
  - `binder_alias_hides_base_name_and_depth2_correlation_regression` (`F-02`, `F-03`)
  - `correlated_derived_table_inside_subquery_regression` (`F-11`)
  - `correlated_group_by_expression_and_cte_and_unaliased_derived_regressions` (`F-15`, `F-16`, `F-17`)
  - `subquery_projecting_outer_column_ssa_regression` (`F-04`)
  - `join_on_subqueries_and_values_subquery_rejection_regression` (`F-10`)
  - `correlated_cte_multi_reference_and_depth2_depth3_regression` (`N-01`, `N-02a`, `F-03`)
  - `stack_safe_long_and_or_chains_and_expr_budget_regression` (`F-08`)
  - `order_by_ordinal_validation_regression` (`F-12`)
  - `explain_modifiers_and_nesting_rejected_regression` (`F-18`)
  - `from_table_factor_modifiers_rejected_regression` (`F-20`)
  - `non_ascii_hex_literal_returns_parse_error_regression` (`B-08`)
  - `external_oracle_verified_sql_results` (27 SQLite-3.53.3-verified queries, `F-14`)
  - Upgraded `explain_logical_golden_tests` (`ColId`, `refs=`, numeric `est_rows`, pruned `cols`, 3-way join order, `F-14`)

---

## 11. Validation Commands and Actual Results

| Command | Result |
| :--- | :--- |
| `cargo test --locked --all-targets` (debug) | **PASS — 251 passed, 0 failed** (106 lib + 145 across all 17 integration suites, incl. `sql_optimizer_tests` 21/21, `zz_ir_probe` 2/2, `zz_recursion` 1/1) |
| `cargo test --locked --release --all-targets` (release) | **PASS — 251 passed, 0 failed** (including `concurrency_tests` 8/8, `recovery_tests` 13/13, `sql_optimizer_tests` 21/21, `zz_recursion` 1/1) |
| `STAGE=optimize N=350 OP=AND STACK=2097152 cargo test --locked --test zz_recursion` | **PASS — 1 passed, 0 failed** |
| `STAGE=optimize N=350 OP=OR STACK=2097152 cargo test --locked --test zz_recursion` | **PASS — 1 passed, 0 failed** |
| `cargo clippy --locked --all-targets` | **PASS — 0 warnings in any touched file** (18 pre-existing warnings remain in untouched `src/page/`, `src/wal/`, `src/bin/`, `tests/mvcc_tests.rs`, `tests/vectorized_scan_tests.rs`) |
| `rustfmt --edition 2024 --check` on all 13 modified `.rs` files | **PASS — 0 diffs** |
| External SQLite 3.53.3 differential oracle (`queries_depth2.txt`, `queries_correlated.txt`, `queries_handwritten.txt`, `gen.py` seeds 1–5, `gen2.py` seeds 1–5) | **PASS — 819/819 shared-SQL queries matched** (7/7 depth-2, 20/20 correlated, 35/35 shared handwritten, 757/757 randomized fuzz queries; 0 panics, 0 result mismatches) |

---

## 12. Remaining Risks

1. **No column-level NDV histograms (`F-13`):** Cardinality estimates for non-unique many-to-many joins now distinguish unique PK/FK joins from non-unique joins via the `n^0.75` heuristic, but exact selectivity on skewed/low-NDV columns will require per-column NDV/sketch statistics in a later phase.
2. **Pre-existing `PaxScan` linear `ColumnPredicate::And` fold (`src/sql/executor.rs:1052`):** Optimizer-produced scans are protected by `compact_scan_filters` (max 16 top-level conjuncts + 1 balanced tree), so no SQL query can trigger deep linear recursion; direct internal callers constructing >200 flat `PaxScan::filters` could still benefit from balanced folding in a future cleanup.
3. **Pre-existing repository-wide formatting & clippy warnings:** Unrelated files outside Phase 2 (`src/page/`, `src/wal/`, `src/bin/`, etc.) retain pre-existing rustfmt/clippy warnings (intentionally untouched to avoid unrelated refactoring).
4. **Committed audit probe suites (`tests/zz_ir_probe.rs`, `tests/zz_recursion.rs`):** Both files were committed in baseline `b21b820` and now pass cleanly in debug and release; maintainers may optionally consolidate or remove them in a cleanup commit once no longer needed.

---

## 13. Changed Files and Components

| File | Delta | Purpose |
| :--- | :---: | :--- |
| `src/sql/binder.rs` | +1056 / −300 | `F-02`, `F-08`, `F-10` (`ExprFlags::VALUES`), `F-11`, `F-12`, `F-15`, `F-16`, `F-17`, `F-18`, `F-20`, `B-08` |
| `src/sql/expr.rs` | +220 / −42 | `F-08` (iterative `AND`/`OR` evaluation, balanced `combine_conjuncts`, iterative traversals) |
| `src/sql/ir/mod.rs` | +128 / −20 | `F-08` (iterative `split_conjuncts`, balanced `combine_conjuncts`, iterative `MirExpr` traversals) |
| `src/sql/ir/lower.rs` | +540 / −41 | `F-04`, `F-08`, `F-10` (`INNER`/`LEFT JOIN ON` subqueries), `F-11` (`Derived` `outer_scopes`) |
| `src/sql/ir/validate.rs` | +13 / −3 | `N-02a` (`UnionAll` per-column `DataType` consistency invariant) |
| `src/sql/mod.rs` | +3 / −2 | `F-19` (`#[doc(hidden)]` on `prepare_unoptimized`) |
| `src/sql/opt/mod.rs` | +11 / −1 | `F-06` (unconditional `validate_each_pass: true` + unit test) |
| `src/sql/opt/decorrelate.rs` | +1185 / −213 | `F-03`, `N-01`, `N-02a`, `F-14` (memoized `push_dependent_join`, domain-first `Join` ordering, 8 unit tests) |
| `src/sql/opt/rewrite.rs` | +1137 / −179 | `F-01`, `F-05`, `F-07`, `F-08`, `F-09`, `N-02b`, `F-14` (dynamic `schemas`/`post_schemas`/`ref_counts`, 0-col `UnionAll`, `TopK` under `Project`, balanced scan filters, 7 unit tests) |
| `src/sql/opt/stats.rs` | +567 / −3 | `F-13`, `F-14` (`n^0.75` non-unique join heuristic + 4 unit tests) |
| `src/sql/opt/join_order.rs` | +369 / −0 | `F-13`, `F-14` (3 unit tests: 4/10-way DPccp, barriers, PK preference) |
| `src/sql/opt/access_path.rs` | +332 / −0 | `F-14` (3 unit tests: `_row_id`, composite prefix+range, PK preference) |
| `tests/sql_optimizer_tests.rs` | +2031 / −16 | Regression suites for all findings + upgraded `EXPLAIN LOGICAL` goldens + 27-query SQLite oracle suite |
| `progress/phase2_plan_graph_optimizer.md` | +4 / −4 | `F-21` (accurate post-remediation verification metrics) |

*(New remediation state files in `review/5035d3c/`: `REMEDIATION_PLAN.md`, `REMEDIATION_PROGRESS.md`, `REMEDIATION_LOG.md`, `VERIFICATION_MATRIX.md`, `REMEDIATION_REPORT.md`. Zero original audit files were modified.)*

---

## 14. Deployment and Migration Considerations

- **On-disk storage & WAL format:** Unchanged. Zero migration or backward-compatibility impact on persisted databases.
- **SQL behavioral tightening (intentional, SQL-standard compliant):**
  - Referencing a table by its base name after giving an explicit alias (`SELECT t.a FROM t t2`) now errors instead of silently binding or colliding (`F-02`).
  - Out-of-range / non-integer `ORDER BY` ordinals (`ORDER BY 0`, `ORDER BY 7`, `ORDER BY 1.5`) now error instead of silently sorting by a constant (`F-12`).
  - Duplicate CTE names in the same `WITH` clause now error (`F-16`).
  - Synthetic `__subquery.<col>` qualification on un-aliased derived tables now errors (`F-17`).
  - Unsupported `EXPLAIN` modifiers (`ANALYZE`, `VERBOSE`, `FORMAT`), nested `EXPLAIN`, and unsupported `FROM` modifiers (`TABLESAMPLE`, `WITH ORDINALITY`, `ONLY`, table-function args) now error cleanly instead of being silently ignored (`F-18`, `F-20`).
  - Expressions exceeding nesting depth 128 or 8,192 AST nodes now return `Error::SqlPlan` instead of risking stack overflow (`F-08`).
- **Release planning latency:** Unconditional `PlanGraph` validation (`F-06`) adds O(nodes) linear validation per optimizer pass during query planning (negligible compared to execution; prepared statements pay this once at `prepare()`).

---

## 15. Final Production Readiness Assessment

**Assessment: Ready for Phase 2 completion and handoff to Phase 3 (vectorized push pipelines).**
All critical, high, medium, low, and newly discovered defects have verified root-cause fixes, unconditional `PlanGraph` invariants are enforced identically in debug and release builds, all 251 unit and integration tests pass in both profiles, and 819/819 external SQLite differential queries pass with zero panics and zero result mismatches.
