# Remediation Plan — Audit `5035d3c` ("vectorized_optimizer_dbsp_spine phase 2")

**Baseline Git Commit:** `b21b820aa651355564e7016bc04b4dfc5b0885f2` (`review/5035d3c/` on top of `5035d3c`)
**Original Spec & Plans:** `specs/vectorized_optimizer_dbsp_spine_spec.md` (§5, §6, §10.3, §11 Phase 2), `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md`, `progress/phase2_plan_graph_optimizer.md`
**Audit Sources:** `review/5035d3c/REPORT.md`, `review/5035d3c/REQUIREMENTS.md`, `review/5035d3c/CHANGE_INVENTORY.md`, `review/5035d3c/agents/00_lead_probes.md`, `review/5035d3c/agents/01_binder_hir.md`

---

## 1. Baseline Validation Snapshot (Before Remediation)

- `git status -s`: clean working tree at `b21b820`.
- Note: commit `b21b820` included two reviewer probe test files in `tests/`: `tests/zz_ir_probe.rs` (2 tests, pass) and `tests/zz_recursion.rs` (1 test, **aborts with stack overflow** at default `STAGE=lower N=100 OP=AND STACK=1MiB` — directly reproducing F-08!).
- `cargo test --locked --all-targets`:
  - All 80 lib unit tests and 15 original integration test suites + `zz_ir_probe` pass.
  - `tests/zz_recursion.rs` fails with `SIGABRT` (stack overflow) — baseline failure attributable to **F-08**.
- `cargo clippy --locked --all-targets`: 18 pre-existing warnings, 0 in Phase 2 files (`src/sql/*`, `tests/sql_optimizer_tests.rs`).
- `cargo fmt --all -- --check`: pre-existing repo-wide formatting diffs; 0 diffs in Phase 2 changed hunks.

---

## 2. Canonical Remediation Backlog

All 21 findings from `REPORT.md` (`F-01`..`F-21`), all specialist findings (`L-01`..`L-10`, `B-01`..`B-12` including `B-08` which was noted in `01_binder_hir.md` and `REPORT.md` pre-existing section), plus 2 newly discovered defects (`N-01`, `N-02`) verified during Phase 1 inspection.

### F-01 (Alias: L-01) — `pushdown_predicates` panics on `JOIN ... ON <eq> AND <extra>` + pushable `WHERE`
- **Original Severity:** Critical
- **Affected Requirements:** R3.3
- **Root Cause:** `pushdown_predicates` (`src/sql/opt/rewrite.rs:456`) computes `let schemas = graph.compute_output_schemas()?;` once before mutating the graph, then appends new `RelNode::Filter` nodes at 9 sites (`:521, :529, :629, :722, :730, :764, :799, :839, :869`). Subsequent iterations index `schemas[left.0 as usize]` with newly minted `NodeId`s >= `schemas.len()`, causing an out-of-bounds panic in debug and release.
- **Affected Components:** `src/sql/opt/rewrite.rs`
- **Proposed Solution:** Maintain `schemas` incrementally whenever a node is added/mutated (via a small local helper `push_node_with_schema` or on-demand `schema_of(graph, &mut schemas, id)` that computes/extends for newly added `Filter`/`Project` nodes), and maintain/recompute `ref_counts` accurately before checking sharedness.
- **Dependencies:** Grouped with F-07, N-02b.
- **Files Likely Modified:** `src/sql/opt/rewrite.rs`
- **Acceptance Criteria:** Zero panics on all multi-conjunct `ON` + `WHERE`, correlated non-equi `EXISTS` + `AND`, `NOT IN` + `AND`, and self-join CTE queries; all return exact SQLite-oracle results.
- **Regression Tests:** Unit tests in `src/sql/opt/rewrite.rs` + end-to-end tests in `tests/sql_optimizer_tests.rs` covering all four shapes from `probe01_rewrite_panic.log`.
- **Implementation Risks:** Low; must ensure newly added `Filter` nodes inherit their input's output schema in `schemas`.

### F-02 (Alias: B-01) — Aliased relation stays resolvable by base table name
- **Original Severity:** Critical
- **Affected Requirements:** R1.6, R1.3, R1.4
- **Root Cause:** `Scope::resolve_qualified` (`src/sql/binder.rs:1790`) and qualified-wildcard lookup (`src/sql/binder.rs:2882`) check `rel.alias == qualifier || rel.name == qualifier` unconditionally, even when an explicit alias was given. In SQL an explicit alias hides the base name; inner scope is searched before `outer_scopes`, so `<base>.<col>` inside a correlated subquery is captured by the inner aliased relation (e.g., `FROM t t2 WHERE t2.a = t.a` binds `t.a` to `t2.a`), producing silent tautologies and wrong answers, and causing spurious ambiguity in self-joins (`FROM t JOIN t t2`).
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Add `has_explicit_alias: bool` (or only match `rel.alias == qualifier` when non-empty, since when no explicit alias is given `rel.alias` is already initialized to `rel.name` for tables/views/CTEs — wait: using `has_explicit_alias: bool` + checking `!rel.alias.is_empty()` is even clearer and also solves F-17 cleanly!). Update both `resolve_qualified` (`:1790`) and qualified wildcard (`:2882`). Also check `bind_relation`, `bind_table_factor_query`, `bind_table_factor_dml`, and `bind_output_only_order_by`.
- **Dependencies:** Resolves all 7 depth-2 repros from F-03 as well; grouped with F-17 in Batch 2.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t` returns `(10,40),(20,20),(30,30),(40,40),(50,NULL)`; `SELECT t.b FROM t JOIN t t2 ON t.a = t2.a` succeeds; `WITH x AS (...) SELECT x.a, y.b FROM x JOIN x y ON x.a = y.a` succeeds; `SELECT t2.b FROM t t2 WHERE t.b = 1` errors.
- **Regression Tests:** Unit/integration tests for all four cases above + all 7 depth-2 queries from `probe02_depth2_correlation.log`.
- **Implementation Risks:** Low; verify no existing test relies on referencing an aliased table by its original base name (SQL-invalid).

### F-03 (Alias: L-02) — Depth-≥2 correlated references produce silently wrong results
- **Original Severity:** Critical
- **Affected Requirements:** R1.6, R3.2, R2.7
- **Root Cause (Independently Verified in Phase 1):**
  1. **Primary cause of all 7 audit repros:** Every one of the 7 failing depth-2 queries in `review/5035d3c/logs/probe02_depth2_correlation.log` used `FROM a1 ... FROM a1 a2 WHERE ... a1.k`. `EXPLAIN LOGICAL` proved that **F-02** captured `a1.k`/`a1.v` onto inner `a2` (`filters=[(c11(k) != c11(k))]`) before lowering/decorrelation even ran! Rewriting those exact 7 queries with `FROM a1 oa` (bypassing F-02) made all 7 pass and match SQLite identically.
  2. **Validator & lowering analysis:** Putting only immediate outer scope (`cur_cols`) in `Apply_2.correlated_cols` while `Apply_1.correlated_cols` holds grandparent columns is architecturally required for bottom-up decorrelation (otherwise `Apply_2`'s `d_proj` and join-back `eq_keys` would reference non-`Apply_2.outer` columns). `validate_scope_rec` already rejects any un-listed immediate-outer column reference.
  3. **Real latent defects uncovered during deep audit of `decorrelate.rs`:**
     - **N-01:** Shared CTEs inside correlated subqueries (`ref_count > 1`) fail SSA validation because `push_dependent_join` unnests the shared node twice without memoization, minting duplicate defining `ColId`s.
     - **N-02a:** `push_dependent_join`'s `!l_corr && r_corr` `Join` arm (`decorrelate.rs:684-708`) leaves `dr` in the middle of output columns instead of at the front (`cur_d ++ orig_out_cols`), breaking positional alignment if directly under `UnionAll`. Also `l_corr && !r_corr` and `!l_corr && r_corr` should verify `eq_keys` do not reference correlated cols on the non-correlated side.
- **Affected Components:** `src/sql/binder.rs` (via F-02), `src/sql/opt/decorrelate.rs`, `src/sql/ir/validate.rs`
- **Proposed Solution:** Fix F-02 in Batch 2; fix N-01 and N-02a in Batch 3; add comprehensive depth-2 and depth-3 correlated subquery regression tests (with and without table-name reuse) verified against SQLite.
- **Dependencies:** Depends on F-02 (Batch 2).
- **Files Likely Modified:** `src/sql/opt/decorrelate.rs`, `tests/sql_optimizer_tests.rs`
- **Acceptance Criteria:** All 7 depth-2 queries from `probe02_depth2_correlation.log` (verbatim, without renaming `a1`), plus 10+ depth-2/depth-3 shapes (`EXISTS`, `NOT EXISTS`, `IN`, `NOT IN`, scalar `COUNT`/`MAX`, `TopK`, `UNION ALL`, `DISTINCT`, `CASE`, correlated CTE self-join) match SQLite exactly.
- **Regression Tests:** Unit tests in `src/sql/opt/decorrelate.rs` + integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Medium; memoization of `push_dependent_join` must ensure each consumer of a memoized shared node gets fresh domain `ColId`s via a renaming `Project` (so two branches of a `Join` never have overlapping `ColId`s).

### F-04 (Alias: B-02) — Subquery projecting an outer column fails with SSA duplicate-definer error
- **Original Severity:** High
- **Affected Requirements:** R1.6, R2.7
- **Root Cause:** `lower_select` (`src/sql/ir/lower.rs:354-364`) passes through `MirExpr::Col(c)` with the same `ColId` `*c` whenever name and type match, without checking `cur_cols.contains(c)`. When `c` comes from `outer_scopes`, `Project` is treated by `validate.rs:52-57` as a second definer of `c`.
- **Affected Components:** `src/sql/ir/lower.rs`
- **Proposed Solution:** Add `&& cur_cols.contains(c)` to the passthrough condition at `src/sql/ir/lower.rs:356` so any projected outer column mints a fresh `ColId`.
- **Dependencies:** None (Batch 3).
- **Files Likely Modified:** `src/sql/ir/lower.rs`
- **Acceptance Criteria:** `SELECT a, (SELECT t.c FROM u LIMIT 1) FROM t`, `SELECT a FROM t WHERE b = (SELECT b FROM u LIMIT 1)`, `SELECT a FROM t WHERE EXISTS (SELECT t.c FROM u LIMIT 1)`, `SELECT a FROM t WHERE b IN (SELECT t.b FROM u LIMIT 1)`, and depth-2 `SELECT oa.k, (SELECT (SELECT oa.k FROM a1 a2 WHERE a2.k = b1.k) FROM b1 WHERE b1.k = oa.k) FROM a1 oa` all pass validation and return exact SQLite results.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs` + unit test in `ir/lower.rs` / `ir/validate.rs`.
- **Implementation Risks:** Very low.

### F-05 (Alias: L-03, B-03) — `UnionAll` arity inconsistency after column pruning
- **Original Severity:** High
- **Affected Requirements:** R3.4, R2.7
- **Root Cause:** In `prune_columns` (`src/sql/opt/rewrite.rs:934-953` and `:1137-1182`):
  1. When nothing is live above `UnionAll`, liveness pushes empty live sets to branches (pruning them to 0 columns), but `:1148` guards `&& !keep.is_empty()` and refuses to shrink `output_cols`, leaving arity 1 over 0-column children.
  2. When any branch is shared (`ref_count > 1`), `:1149-1152` skips pruning `UnionAll`, yet liveness propagation only marked `live_positions` live in sibling branches, risking arity mismatch on unshared siblings.
  3. `:1157` reads stale pre-pruning `schemas[ch]` instead of post-pruning branch schemas.
- **Affected Components:** `src/sql/opt/rewrite.rs`
- **Proposed Solution:** Allow `UnionAll` to prune down to 0 columns (remove `&& !keep.is_empty()`), and align every branch using its actual post-pruning schema (computed/tracked dynamically during the bottom-up pruning pass): if a branch's post-pruning schema length != `keep.len()` (e.g. shared branch or Scan keeping filter cols), wrap that branch in a new `Project` projecting the exact `keep` columns (using original positional mapping from pre-pruning `schemas[ch]` which are guaranteed still present in `ch`'s post-pruning schema because liveness marked them live!). Wrapping a shared branch in a new `Project` does not mutate the shared branch, so it is safe even when `ref_count > 1`!
- **Dependencies:** Grouped with F-01, F-06, F-07 in Batch 1.
- **Files Likely Modified:** `src/sql/opt/rewrite.rs`
- **Acceptance Criteria:** `SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z`, `SELECT 1 FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z`, `WITH z AS (... UNION ALL ...) SELECT count(*) FROM z`, and `UnionAll` over a shared CTE all pass `validate()` and return exact results in both debug and release.
- **Regression Tests:** Unit tests in `src/sql/opt/rewrite.rs` + integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Low; verify zero-column `UnionAll` in `planner.rs` and `executor.rs` (already verified by inspection: works cleanly).

### F-06 (Alias: L-08) — Query acceptance is build-profile-dependent
- **Original Severity:** High
- **Affected Requirements:** R3.9, R5.4
- **Root Cause:** `OptimizeConfig::default()` (`src/sql/opt/mod.rs:28`) sets `validate_each_pass: cfg!(any(debug_assertions, test))`, disabling `PlanGraph` validation in release builds.
- **Affected Components:** `src/sql/opt/mod.rs`
- **Proposed Solution:** Set `validate_each_pass: true` unconditionally in `OptimizeConfig::default()`. (`validate` is O(nodes), negligible vs query execution, and guarantees identical acceptance & safety invariants in debug and release builds.)
- **Dependencies:** Must land alongside F-05 so valid queries pass validation in both profiles (Batch 1).
- **Files Likely Modified:** `src/sql/opt/mod.rs`
- **Acceptance Criteria:** `OptimizeConfig::default().validate_each_pass` is `true` in both debug and release builds; `cargo test --locked --release --all-targets` passes 100%.
- **Regression Tests:** Unit test asserting `OptimizeConfig::default().validate_each_pass` is `true` + release test run.
- **Implementation Risks:** None (tiny planning overhead, O(nodes)).

### F-07 — Five more stale-snapshot reads of `schemas` and stale `ref_counts` in `rewrite.rs`
- **Original Severity:** High (latent)
- **Affected Requirements:** R3.3, R3.4
- **Root Cause:** Same snapshot-then-mutate defect as F-01 at `rewrite.rs:652, :653, :861` (`pushdown_predicates`), `:945, :1157` (`prune_columns`), and stale `ref_counts` at `:567, :1151`. Also `eliminate_redundant` mutates nodes in place while holding `meta`.
- **Affected Components:** `src/sql/opt/rewrite.rs`
- **Proposed Solution:** In `pushdown_predicates`, keep `schemas` dynamically updated whenever adding a node, and recompute/maintain `ref_counts` accurately on mutations (or update `ref_counts` whenever `add_node` / `replace_node_uses` / child reassignment occurs — even simpler, a tiny helper `current_ref_count(graph, id)` or recomputing `ref_counts` when `changed` since `graph.nodes.len()` is small, O(V)). In `prune_columns`, track post-pruning schemas accurately for `UnionAll` branches. In `eliminate_redundant`, verify no stale `meta` reads occur after mutations (e.g., `replace_node_uses` or in-place `Empty` replacement — check `meta.output_schema[only.0 as usize]` at `:1380` and `meta.output_schema[input.0 as usize]` at `:1244`, `:1300`).
- **Dependencies:** Grouped with F-01, F-05 in Batch 1.
- **Files Likely Modified:** `src/sql/opt/rewrite.rs`
- **Acceptance Criteria:** Zero raw indexing into stale `schemas`/`ref_counts` after graph mutation across `rewrite.rs`.
- **Regression Tests:** Unit test verifying newly created/reused nodes never panic and shared CTE nodes never receive consumer-specific pushed filters across multi-step pushdowns.
- **Implementation Risks:** Low.

### F-08 (Alias: L-04, B-07) — Stack-overflow abort on long flat conjunction/disjunction chains
- **Original Severity:** Medium
- **Affected Requirements:** Regression vs `46ee3f2` + general robustness
- **Root Cause:** Left-deep binary AST trees for flat `AND`/`OR` chains cause O(N) stack recursion through `bind_hir_expr_inner` (large debug stack frames), `split_hir_conjuncts`, `lower_expr_with_subqueries`, `lower_pure_expr`, `MirExpr` methods, `simplify_expr`, and `eval_expr`. Even 100 `AND` conjuncts overflow a 1 MiB stack in debug (`tests/zz_recursion.rs`), and ~300 conjuncts overflow default 8 MiB stack (vs `46ee3f2` handling 400+).
- **Affected Components:** `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/opt/rewrite.rs`, `src/sql/expr.rs`
- **Proposed Solution:**
  1. Iteratively unwind left-deep `AND`/`OR` chains in `bind_hir_expr_inner`, `bind_post_agg_expr`, `split_hir_conjuncts`, `lower_expr_with_subqueries`, `lower_pure_expr`, `lower_select_expr_with_windows`, `MirExpr::{split_conjuncts, collect_cols, remap_cols, substitute, to_bound_expr, has_cols}`, `HirExpr::to_bound_expr`, `rewrite::simplify_expr`, and `expr::{eval_expr, collect_col_refs, remap_columns}`.
  2. Enforce explicit expression nesting depth (`MAX_EXPR_DEPTH = 128`) and total expression node budget (`MAX_EXPR_NODES = 8192`) in binder expression entrypoints, returning clean `Error::SqlPlan("expression nesting/complexity limit exceeded")` instead of aborting.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/opt/rewrite.rs`, `src/sql/expr.rs`
- **Acceptance Criteria:**
  - `tests/zz_recursion.rs` (`STAGE=lower N=100 OP=AND STACK=1MiB`) passes!
  - 400-term flat `AND` and `OR` chains succeed cleanly in debug and release (restoring & exceeding `46ee3f2`).
  - 5000-term `OR` chain and deeply nested arithmetic/parentheses return `Err(Error::SqlPlan(_))` without aborting.
- **Regression Tests:** `tests/zz_recursion.rs` + dedicated tests in `tests/sql_optimizer_tests.rs` for 400-term `AND`/`OR` and 5000-term `OR` + deep arithmetic.
- **Implementation Risks:** Low; be careful to preserve exact left-associative evaluation order and short-circuiting semantics when unwinding `AND`/`OR` spines.

### F-09 (Alias: L-07) — Dead inner `ORDER BY` removal misses `TopK` under `Project`
- **Original Severity:** Medium (performance)
- **Affected Requirements:** R3.5
- **Root Cause:** `eliminate_redundant` (`src/sql/opt/rewrite.rs:1403-1425`) only checks *direct* children of non-order-preserving operators (`Filter`, `Aggregate`, `Distinct`, `TopK`, `Join`, `UnionAll`). Lowering inserts a `Project` above `TopK` whenever `ORDER BY` references a hidden sort key (`lower.rs:85-91`), hiding the `TopK` from its non-order-preserving ancestor.
- **Affected Components:** `src/sql/opt/rewrite.rs`
- **Proposed Solution:** Walk through chains of unshared order-preserving `Project` nodes (`ref_count == 1`) from each non-order-preserving operator's child to locate an order-only `TopK` (`limit: None, offset: None`). If found (and itself unshared, or wait: only replace the child link of the immediate parent of `TopK` if `ref_count == 1` along the chain!), bypass the `TopK`. (Checking `ref_count == 1` on intermediate `Project`s and `TopK` guarantees we never drop an `ORDER BY` needed by a shared CTE consumer.)
- **Dependencies:** Batch 1.
- **Files Likely Modified:** `src/sql/opt/rewrite.rs`
- **Acceptance Criteria:** `EXPLAIN LOGICAL SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z` drops the `TopK` completely; `EXPLAIN LOGICAL SELECT k FROM (SELECT k FROM big ORDER BY g) z` keeps the `TopK` (or root order). Wait: what about top-level `SELECT k FROM (SELECT k FROM big ORDER BY g) z`? No non-order-preserving operator above it, so untouched; `SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z` drops `TopK`!
- **Regression Tests:** Unit test in `src/sql/opt/rewrite.rs` + `EXPLAIN LOGICAL` assertion in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Low; verify `TopK`'s output schema equals its `input`'s output schema (always true for `TopK`), so bypassing `TopK` keeps `Project`'s input `ColId`s valid.

### F-10 (Alias: L-05, B-12) — Subqueries in `JOIN ... ON` rejected; binder/lowerer disagreement on `VALUES`
- **Original Severity:** Medium
- **Affected Requirements:** R1.6
- **Root Cause:** Binder allows subqueries in `JOIN ... ON` and `VALUES` via `ExprFlags::FILTER`, but `lower_from` (`src/sql/ir/lower.rs:403`) and `BoundSetExpr::Values` (`:116`) call `lower_pure_expr` which rejects all subquery variants.
- **Affected Components:** `src/sql/ir/lower.rs`, `src/sql/binder.rs`
- **Proposed Solution:**
  1. In `lower_from` (`src/sql/ir/lower.rs:389-428`), support subqueries in `JOIN ... ON`:
     - For `JoinKind::Inner | JoinKind::Cross`: split `ON` into pure conjuncts (lowered into `Join` `eq_keys`/`residual` as today) and subquery-containing conjuncts, then apply the subquery conjuncts via `lower_where_filter` directly on top of the `Join`!
     - For `JoinKind::Left`: if `j.on` contains any subquery, lower `j.on` on top of `right_node` with `left_cols` pushed onto `outer_scopes` (remapping `depth: 0` indices `< left_len` to `depth: 1` and indices `>= left_len` to `depth: 0` shifted by `-left_len`, incrementing existing outer depths by `+1`), and emit `RelNode::Apply { outer: left_node, inner, kind: ApplyKind::Left, correlated_cols }`!
  2. In `binder.rs`, add `ExprFlags::VALUES` (disallowing subqueries and windows) for `VALUES (...)` so unsupported subqueries in `VALUES` fail cleanly at bind time with a clause-specific message instead of silently passing the binder and failing in the lowerer.
- **Dependencies:** Batch 3.
- **Files Likely Modified:** `src/sql/ir/lower.rs`, `src/sql/binder.rs`
- **Acceptance Criteria:** `SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g)` and `LEFT JOIN ... ON ... EXISTS (...)` and scalar/`IN` subqueries in `ON` execute and match SQLite; `VALUES ((SELECT 1))` fails cleanly in binder.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs` for `INNER JOIN ... ON` and `LEFT JOIN ... ON` with correlated/uncorrelated `EXISTS`, `IN`, scalar subqueries, plus `VALUES ((SELECT 1))` error test.
- **Implementation Risks:** Medium for `LEFT JOIN ... ON` index remapping; carefully test multi-way `LEFT JOIN` chains and nested depth-2 subqueries inside `LEFT JOIN ... ON`.

### F-11 (Alias: L-06) — Correlated reference inside a derived table nested in a subquery fails
- **Original Severity:** Medium
- **Affected Requirements:** R1.6, R1.4
- **Root Cause:** `bind_table_factor_query` (`src/sql/binder.rs:1679`) and `lower_relation` (`src/sql/ir/lower.rs:499`) pass `&[]` instead of `outer_scopes` when binding/lowering `BoundSource::Derived`.
- **Affected Components:** `src/sql/binder.rs`, `src/sql/ir/lower.rs`
- **Proposed Solution:** Thread `outer_scopes` (the enclosing query's outer scopes, NOT the current `FROM` scope so `LATERAL` sibling visibility remains disallowed) into `bind_table_factor_query` and `lower_relation`.
- **Dependencies:** Batch 2.
- **Files Likely Modified:** `src/sql/binder.rs`, `src/sql/ir/lower.rs`
- **Acceptance Criteria:** `SELECT a1.k, (SELECT count(*) FROM (SELECT g FROM b1 WHERE b1.g = a1.g UNION ALL SELECT g FROM b1 WHERE b1.g = a1.g) y) FROM a1` returns `2,2,4,4,2,0,2,2` matching SQLite; sibling reference without `LATERAL` (`SELECT * FROM t, (SELECT t.a) s`) still errors.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Low; ensure `remap_post_agg_set_expr` in `binder.rs:3113` also recurses into `BoundSource::Derived` inside `from.base` and `from.joins` so a correlated derived table inside `HAVING` remaps group keys properly!

### F-12 (Alias: B-04) — Out-of-range / non-integer `ORDER BY` ordinals silently treated as constants
- **Original Severity:** Medium
- **Affected Requirements:** R1.5 (set-op `ORDER BY` + plain `SELECT ORDER BY`)
- **Root Cause:** `try_order_by_ordinal` (`src/sql/binder.rs:3637-3647`) returns `None` for out-of-range (`0`, `-1`, `> n_cols`) or non-integer (`1.5`) literals, causing them to fall through to generic expression binding as constants.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Change `try_order_by_ordinal` to return `Result<Option<usize>>`: if the expression is a bare numeric literal (or unary `+/-` on a numeric literal), validate that it is an integer in `1..=n_cols`, otherwise return `Err(Error::SqlPlan(...))`.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `ORDER BY 0`, `ORDER BY -1`, `ORDER BY 7` (on 2 cols), `ORDER BY 1.5`, and `SELECT a FROM t UNION SELECT a FROM u ORDER BY 2` all return `Err(Error::SqlPlan(_))`.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Very low; verified no existing tests use out-of-range `ORDER BY` literals.

### F-13 (Alias: L-09) — Join cardinality model & untested `stats.rs`
- **Original Severity:** Medium
- **Affected Requirements:** R3.6, R5.1, R5.2
- **Root Cause:** `estimate_join_rows` (`src/sql/opt/stats.rs:479-483`) uses `(|L| * |R|) / max(|L|, |R|) == min(|L|, |R|)` for non-unique equi-joins, which estimates *fewer* rows than a unique PK/FK join (`l_rows` or `r_rows`) and makes join ordering blind to selective PK vs non-unique many-to-many joins; additionally `stats.rs` has 0 unit tests.
- **Affected Components:** `src/sql/opt/stats.rs`
- **Proposed Solution:** Improve the non-unique equi-join heuristic when NDV stats are unavailable: estimate default distinctness `est_ndv(n) = n.powf(0.75).max(1.0)` (capped at `n`) so non-unique joins estimate `(l * r) / max(est_ndv(l), est_ndv(r)) * 0.5^extra` (clamped to `[min(l, r), l * r]`). This preserves monotonic scaling, guarantees a unique PK/FK join is strictly preferred over an otherwise-equal non-unique join in DPccp, and avoids catastrophic over-estimates on large tables without NDV stats. Add comprehensive unit tests to `src/sql/opt/stats.rs`.
- **Dependencies:** Batch 5.
- **Files Likely Modified:** `src/sql/opt/stats.rs`
- **Acceptance Criteria:** Unit tests cover `estimate_filter_selectivity`, `estimate_join_rows` (unique-unique, FK-PK, non-unique, cross, residual), `unique_keys` propagation, `dbsp_compat` propagation, and `Database` `TableStatsProvider`; DPccp prefers selective PK join over non-unique join; `EXPLAIN LOGICAL` golden tests assert concrete `est_rows`.
- **Regression Tests:** New unit test module in `src/sql/opt/stats.rs` + golden tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Low; verify existing `join_order.rs` tests remain green.

### F-14 — Verification strategy gaps (R5.1, R5.2, R5.3)
- **Original Severity:** Medium (process)
- **Affected Requirements:** R5.1, R5.2, R5.3
- **Root Cause:** `assert_opt_equiv` is self-referential (shares binder/lowerer/decorrelator); `EXPLAIN LOGICAL` tests only use loose substring checks; unit tests cover only 13 cases across ~8k lines (`stats.rs` has 0).
- **Affected Components:** `src/sql/opt/*.rs`, `src/sql/ir/*.rs`, `tests/sql_optimizer_tests.rs`
- **Proposed Solution:**
  1. Add missing per-pass unit tests per R5.1 across `stats.rs`, `decorrelate.rs`, `rewrite.rs`, `join_order.rs`, `access_path.rs`, `validate.rs`.
  2. Strengthen `explain_logical_golden_tests` in `tests/sql_optimizer_tests.rs` to check exact `ColId`s, `refs=`, numeric `est_rows`, pushed filters, pruned columns, decorrelation shape, dead-ORDER-BY elimination, and join order.
  3. Add an independent-oracle-verified test suite in `tests/sql_optimizer_tests.rs` with hard-coded SQLite-verified expected results covering all audit defect shapes, plus execute `review/5035d3c/probes/difftest.py` against SQLite across handwritten, depth-2, correlated, and multi-seed fuzzed queries during verification!
- **Dependencies:** Batch 5 (after Batches 1–4 land).
- **Files Likely Modified:** `src/sql/opt/{stats,decorrelate,rewrite,join_order,access_path}.rs`, `tests/sql_optimizer_tests.rs`
- **Acceptance Criteria:** All R5.1–R5.5 verification criteria satisfied; `difftest.py` achieves 0 mismatches on all probe suites and fuzz seeds.
- **Regression Tests:** Self-enforcing.
- **Implementation Risks:** Low.

### F-15 (Alias: B-06) — Correlated outer refs rejected when enclosing `GROUP BY` key is an expression
- **Original Severity:** Low
- **Affected Requirements:** R1.6
- **Root Cause:** `remap_post_agg_hir_expr` (`src/sql/binder.rs:3160-3171`) only matches single `ColumnRef` group keys, failing on `GROUP BY a + 1 ... HAVING EXISTS (... u.a = t.a + 1)`.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Before recursing into children in `remap_post_agg_hir_expr`, check if `expr` shifted down by `target_depth` equals any `group_by[gpos]`; if so, replace `*expr` with `ColumnRef { depth: target_depth, index: gpos, .. }`. Also ensure `remap_post_agg_set_expr` traverses derived tables in `from`.
- **Dependencies:** Batch 2.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `SELECT a+1, COUNT(*) FROM t GROUP BY a+1 HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a + 1)` returns `(2, 2)`; invalid non-grouped column ref `GROUP BY a+1 HAVING EXISTS (... u.a = t.a)` still errors.
- **Regression Tests:** Integration test in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Low.

### F-16 (Alias: B-09) — Duplicate CTE names in one `WITH` silently accepted
- **Original Severity:** Low
- **Affected Requirements:** R1.3
- **Root Cause:** `bind_query_ctx` (`src/sql/binder.rs:2355-2358`) inserts into `ctx.cte_scopes.last_mut()` without checking for duplicate names in the same `WITH` list. (Also error returns inside the loop skip `ctx.cte_scopes.pop()`.)
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Check `contains_key(&cte_name)` in the current `WITH` scope before inserting and return `Err(Error::SqlPlan(format!("WITH query name '{cte_name}' specified more than once")))`. Also wrap CTE binding so `ctx.cte_scopes.pop()` always runs even on error. (Nested shadowing in an inner `WITH` remains allowed!)
- **Dependencies:** Batch 2.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `WITH c AS (SELECT 1 AS x), c AS (SELECT 2 AS x) SELECT * FROM c` returns `Err`; nested `WITH c AS (...) SELECT * FROM (WITH c AS (...) SELECT * FROM c) s` still succeeds.
- **Regression Tests:** Integration test in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** None.

### F-17 (Alias: B-11) — Un-aliased derived table gets user-addressable `__subquery` qualifier
- **Original Severity:** Low
- **Affected Requirements:** R1.4 ("optional table & column aliases")
- **Root Cause:** `bind_table_factor_query` (`src/sql/binder.rs:1680-1683`) sets `alias` to `"__subquery"` when no alias is given, making `__subquery.col` user-addressable and colliding across two un-aliased derived tables.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Keep optional table aliases per R1.4, but when a derived table has no alias, set `name: String::new(), alias: String::new(), has_explicit_alias: false` (and in `resolve_qualified` / qualified wildcard, never match an empty qualifier). Thus `SELECT p FROM (SELECT 1 AS p)` and `SELECT * FROM (SELECT 1 AS p), (SELECT 2 AS q)` work cleanly, while `SELECT __subquery.p FROM (SELECT 1 AS p)` fails with `unknown table qualifier '__subquery'`.
- **Dependencies:** Grouped with F-02 in Batch 2.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** Both unqualified access and multiple un-aliased derived tables succeed; `__subquery.p` errors.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** None.

### F-18 (Alias: B-10) — `EXPLAIN LOGICAL EXPLAIN ...` mode confusion; `EXPLAIN ANALYZE` silently downgraded
- **Original Severity:** Low
- **Affected Requirements:** R1.1
- **Root Cause:** `parse_and_bind` (`src/sql/binder.rs:905-909`) allows nested `BoundStatement::Explain` inside `EXPLAIN LOGICAL`, and `AstStmt::Explain` (`:1046-1052`) ignores `analyze`, `verbose`, `format`, `options`, etc. via `..`.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Reject nested `EXPLAIN` inside `EXPLAIN` / `EXPLAIN LOGICAL` with `Error::SqlPlan`, and explicitly destructure `AstStmt::Explain` fields, returning `Error::SqlPlan` if `analyze`, `verbose`, `format.is_some()`, `!options.is_empty()`, `estimate`, or `query_plan` are set.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `EXPLAIN LOGICAL EXPLAIN SELECT 1`, `EXPLAIN EXPLAIN SELECT 1`, `EXPLAIN ANALYZE SELECT 1`, `EXPLAIN VERBOSE SELECT 1` all return `Err(Error::SqlPlan(_))`.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** None.

### F-19 (Alias: L-10) — `prepare_unoptimized` exposed on public `SqlSession` without `#[doc(hidden)]`
- **Original Severity:** Low
- **Affected Requirements:** Public API hygiene
- **Root Cause:** `SqlSession::prepare_unoptimized` (`src/sql/mod.rs:105`) is `pub` (needed by integration test `tests/sql_optimizer_tests.rs`) but lacks `#[doc(hidden)]`.
- **Affected Components:** `src/sql/mod.rs`
- **Proposed Solution:** Add `#[doc(hidden)]` and clear doc comment marking it as an internal test hook.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/mod.rs`
- **Acceptance Criteria:** `#[doc(hidden)]` present; `tests/sql_optimizer_tests.rs` continues to compile and pass.
- **Regression Tests:** Compilation check.
- **Implementation Risks:** None.

### F-20 (Alias: B-05) — `FROM`-item modifiers silently discarded by `..` destructuring
- **Original Severity:** Low (Audit Report) / Medium (`01_binder_hir.md` — destructive `DELETE FROM t TABLESAMPLE (1)` deletes all rows!)
- **Affected Requirements:** R1.4 + data safety
- **Root Cause:** `bind_table_factor_dml` (`:1616`) and `bind_table_factor_query` (`:1632`, `:1668`) destructure `ast::TableFactor::Table` and `Derived` with `..`, silently dropping `args`, `with_hints`, `version`, `with_ordinality`, `partitions`, `json_path`, `sample`, `index_directives`, `inheritance`.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Explicitly destructure all fields of `TableFactor::Table` and `TableFactor::Derived` (zero `..`), returning `Error::SqlPlan` if any unsupported modifier is present.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `SELECT * FROM t TABLESAMPLE BERNOULLI (50)`, `SELECT * FROM t WITH ORDINALITY`, `SELECT * FROM ONLY t`, `SELECT * FROM t(1)`, `SELECT * FROM (SELECT a FROM t) s TABLESAMPLE (1)`, and `DELETE FROM t TABLESAMPLE (1)` all return `Err(Error::SqlPlan(_))` without mutating data.
- **Regression Tests:** Integration tests in `tests/sql_optimizer_tests.rs` including verifying `DELETE ... TABLESAMPLE` leaves table intact.
- **Implementation Risks:** None.

### F-21 — Overstated verification claims in `progress/phase2_plan_graph_optimizer.md`
- **Original Severity:** Low
- **Affected Requirements:** R5.5 / documentation accuracy
- **Root Cause:** `progress/phase2_plan_graph_optimizer.md:31` says "all 14 integration test suites" (now 15+ suites) and omits release test run.
- **Affected Components:** `progress/phase2_plan_graph_optimizer.md`
- **Proposed Solution:** Update line 31 after final verification to accurately reflect actual test counts, release run, and scoped `fmt` status.
- **Dependencies:** Batch 5 (after all validation runs).
- **Files Likely Modified:** `progress/phase2_plan_graph_optimizer.md`
- **Acceptance Criteria:** Document accurately reflects verified test/clippy/fmt state.
- **Regression Tests:** N/A.
- **Implementation Risks:** None.

### B-08 (Pre-existing, confirmed in `01_binder_hir.md`) — `decode_hex_bytes` panics on non-ASCII hex literal
- **Original Severity:** Medium
- **Affected Requirements:** General robustness (reachable panic from malformed SQL literal)
- **Root Cause:** `decode_hex_bytes` (`src/sql/binder.rs:4687`) slices UTF-8 bytes into 2-byte chunks and calls `std::str::from_utf8(pair).unwrap()`, panicking on multi-byte UTF-8 characters like `X'日本'`.
- **Affected Components:** `src/sql/binder.rs`
- **Proposed Solution:** Reject non-ASCII upfront (`if !s.is_ascii() { return Err(Error::SqlParse(...)); }`) and replace `.unwrap()` with `.map_err(...)`.
- **Dependencies:** Batch 4.
- **Files Likely Modified:** `src/sql/binder.rs`
- **Acceptance Criteria:** `SELECT X'日本'`, `SELECT X'€€'` return `Err(Error::SqlParse(_))` without panicking.
- **Regression Tests:** Unit/integration test in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** None.

### N-01 (Newly Discovered) — Correlated CTE with `ref_count > 1` fails SSA validation during decorrelation
- **Original Severity:** High
- **Affected Requirements:** R1.3, R2.4, R2.7, R3.2
- **Root Cause:** `decorrelate::push_dependent_join` (`src/sql/opt/decorrelate.rs:429`) is not memoized by `node_id`. When a correlated subquery defines a CTE with an `Aggregate`/`Project`/`Window` and joins it to itself (`WITH c AS (... WHERE b1.g = oa.g GROUP BY g) SELECT ... FROM c c1 JOIN c c2`), `push_dependent_join` traverses the shared CTE node twice and emits two nodes defining the exact same `ColId`, failing `validate()` with `ColId defined by multiple nodes`.
- **Affected Components:** `src/sql/opt/decorrelate.rs`
- **Proposed Solution:** Pass a `memo: &mut BTreeMap<NodeId, (NodeId, Vec<ColId>, Vec<ColId>)>` through `push_dependent_join`. On a cache hit for `node_id`, wrap the memoized unnested node in a renaming `Project` minting fresh domain `ColId`s AND fresh output `ColId`s (WAIT: if the caller is a `Project` or `Join` referencing `orig_out_cols`, we must remap OR remember that every CTE consumer ALREADY wraps the shared CTE node in a renaming `Project` that reads `orig_out_cols` and outputs fresh consumer `ColId`s!). Specifically: on a cache hit for `node_id`, wrap the memoized `unnested_node` in a renaming `Project` that keeps `orig_out_cols`? NO — two consumers of the same CTE in a `Join` cannot both output `orig_out_cols`! Instead, wait: the CTE's consumer `Project` immediately above `cte_node` maps `orig_out_cols -> consumer_cols`! So on a cache hit for `node_id`, wrap `unnested_node` in a renaming `Project` minting fresh `(fresh_d, fresh_out)` AND return a `col_remap` (or remap the consumer `Project`'s expressions when `push_dependent_join` returns `(child, cur_d, child_out_cols)`!). Even simpler: `push_dependent_join` returns `(unnested_node, cur_d, out_cols, out_remap)` where `out_remap` maps `orig_out_cols -> fresh_out` (empty on first visit, populated on memo hit), and every parent remaps its expressions with `local_map ∪ child_remap`! That keeps the correlated CTE shared (single evaluation via spool!) AND 100% SSA-valid!
- **Dependencies:** Batch 3.
- **Files Likely Modified:** `src/sql/opt/decorrelate.rs`
- **Acceptance Criteria:** `SELECT oa.k FROM a1 oa WHERE EXISTS (WITH c AS (SELECT g, count(*) cnt FROM b1 WHERE b1.g = oa.g GROUP BY g) SELECT 1 FROM c c1 JOIN c c2 ON c1.g = c2.g AND c1.cnt = c2.cnt)` passes validation and matches SQLite.
- **Regression Tests:** Unit test in `src/sql/opt/decorrelate.rs` + integration test in `tests/sql_optimizer_tests.rs`.
- **Implementation Risks:** Medium; ensure every arm of `push_dependent_join` applies `child_remap` to references of `input`'s columns.

### N-02 (Newly Discovered) — (a) `push_dependent_join` `!l_corr && r_corr` column order & `eq_keys` guard; (b) `pushdown_predicates` pass-level `changed` bug
- **Original Severity:** Medium
- **Affected Requirements:** R3.2, R3.3
- **Root Cause:**
  - (a) `src/sql/opt/decorrelate.rs:684-708`: `!l_corr && r_corr` puts `dr` in the middle of `Join(left, nr)`'s output schema instead of at the front (`cur_d ++ orig_out_cols`), violating the positional invariant assumed by `UnionAll`. Also `l_corr && !r_corr` and `!l_corr && r_corr` blindly remap both `k.left` and `k.right` with the correlated side's domain cols without checking if the other side's key expr referenced correlated cols.
  - (b) `src/sql/opt/rewrite.rs:718`: `if pushed_any || changed` uses the pass-level `changed` flag instead of a join-local `join_changed` flag, causing redundant no-op rewrites and extra fixed-point rounds.
- **Affected Components:** `src/sql/opt/decorrelate.rs` (Batch 3), `src/sql/opt/rewrite.rs` (Batch 1)
- **Proposed Solution:**
  - (a) Project `dr ++ orig_out_cols` in `!l_corr && r_corr` arm so `cur_d` is always at front; fall through to the general both-sides branch if `eq_keys` contains a correlated col on the non-correlated side.
  - (b) Use a local `join_changed` flag in the `RelNode::Join` arm of `pushdown_predicates`.
- **Dependencies:** N-02b in Batch 1; N-02a in Batch 3.
- **Files Likely Modified:** `src/sql/opt/rewrite.rs`, `src/sql/opt/decorrelate.rs`
- **Acceptance Criteria:** Unit test covering `UnionAll` over `Join(uncorr, corr)` passes `validate()` and produces exact results; `pushdown_predicates` only reports `changed = true` when a rewrite actually occurred.
- **Regression Tests:** Unit tests in `decorrelate.rs` and `rewrite.rs`.
- **Implementation Risks:** Low.

---

## 3. Dependency-Aware Execution Batches (Serial Execution)

| Batch | Finding IDs | Primary Files | Rationale |
| :--- | :--- | :--- | :--- |
| **Batch 1** | F-01, F-05, F-06, F-07, F-09, N-02b | `src/sql/opt/rewrite.rs`, `src/sql/opt/mod.rs` | Foundational optimizer safety: eliminate panics, stale snapshots, debug/release divergence, and `UnionAll` arity bug before touching higher-level features so every subsequent batch runs with unconditional validation enabled. |
| **Batch 2** | F-02, F-11, F-15, F-16, F-17 | `src/sql/binder.rs`, `src/sql/ir/lower.rs` (derived `outer_scopes`) | Fix critical alias/scope resolution bug (`F-02`, which also accounts for the 7 audit depth-2 repros) and all related scope/CTE/derived-table/expression-GROUP-BY binding issues together cleanly. |
| **Batch 3** | F-03, F-04, F-10, N-01, N-02a | `src/sql/ir/lower.rs`, `src/sql/opt/decorrelate.rs`, `src/sql/binder.rs` (`ExprFlags::VALUES`) | Complete lowering & decorrelation correctness: outer-column projection (`F-04`), `JOIN ... ON` subqueries (`F-10`), correlated CTE memoization (`N-01`), domain-column ordering (`N-02a`), and full depth-2/3 verification (`F-03`). |
| **Batch 4** | F-08, F-12, F-18, F-19, F-20, B-08 | `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/opt/rewrite.rs`, `src/sql/expr.rs`, `src/sql/mod.rs` | Input hardening & stack safety: iterative `AND`/`OR` + depth/node budgets (`F-08`, making `tests/zz_recursion.rs` pass), `ORDER BY` ordinals (`F-12`), `EXPLAIN` validation (`F-18`), `#[doc(hidden)]` (`F-19`), `FROM` modifiers (`F-20`), hex literal panic (`B-08`). |
| **Batch 5** | F-13, F-14, F-21 | `src/sql/opt/{stats,decorrelate,rewrite,join_order,access_path}.rs`, `tests/sql_optimizer_tests.rs`, `progress/phase2_plan_graph_optimizer.md` | Refine join cardinality heuristic (`F-13`), close all R5.1/R5.2/R5.3 unit/golden/external-oracle test gaps (`F-14`), update progress accuracy (`F-21`). |
| **Integration** | System-wide | All affected modules | End-to-end integration pass, full debug & release `cargo test`, `clippy`, scoped `fmt`, `difftest.py` SQLite differential runs across all probe sets & fuzz seeds, and final `REMEDIATION_REPORT.md`. |
