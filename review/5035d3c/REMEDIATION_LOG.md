# Remediation Log — Audit `5035d3c`

Chronological log of architectural decisions, root-cause discoveries, deviations from reviewer suggestions, integration decisions, and validation results.

---

## 2026-12-04 — Phase 1 & Phase 2: Audit Verification and Planning

### Baseline Git & Test State
- HEAD: `b21b820aa651355564e7016bc04b4dfc5b0885f2` (`review/5035d3c/`).
- Working tree: clean.
- Discovery: commit `b21b820` includes two test files added during the audit: `tests/zz_ir_probe.rs` (2 tests, passing) and `tests/zz_recursion.rs` (1 test, **aborting with stack overflow** at default `STAGE=lower N=100 OP=AND STACK=1MiB`). We preserve both files and expect `tests/zz_recursion.rs` to pass after Batch 4 (`F-08`).
- `cargo test --locked --all-targets`: 80 lib tests + 15 original suites + `zz_ir_probe` pass; `zz_recursion` fails (SIGABRT, F-08).
- `cargo clippy --locked --all-targets`: 18 pre-existing warnings, 0 in Phase 2 files.

### Key Root-Cause Discoveries & Deviations from Reviewer Suggestions

1. **F-03 (Depth-≥2 correlated subqueries) root cause:**
   - Running `EXPLAIN LOGICAL` on the audit's failing depth-2 queries (`probe02_depth2_correlation.log`) revealed that **all 7 failures were caused by F-02** (`resolve_qualified` matching `rel.name == qualifier` even when an explicit alias is present). Every probe query wrote `FROM a1 ... FROM a1 a2 WHERE ... a1.k`, causing `a1.k` to bind to `a2.k` (`filters=[(c11(k) != c11(k))]`).
   - Re-running the same 7 queries with `FROM a1 oa` (no alias collision) produced 7/7 exact matches with SQLite, as did 11 additional depth-2 and depth-3 probes (scalar aggregates, empty groups, `NOT EXISTS`, `NOT IN`, `Mark` inside `CASE`, `UNION ALL`, `DISTINCT`, correlated `TopK`, depth-3 `EXISTS`).
   - **Deviation from F-03 suggested fix:** The reviewer suggested computing `Apply_2.correlated_cols` against the entire `outer_scopes` chain. We intentionally **do NOT** do that: in bottom-up decorrelation, `Apply_2` projects its domain `D_2` from `Apply_2.outer` and joins back on `Apply_2.outer` columns; placing grandparent columns (which are NOT in `Apply_2.outer`) into `Apply_2.correlated_cols` would produce invalid `Project` and `Join.eq_keys` nodes. Instead, `Apply_2.correlated_cols` must hold immediate-outer (`Apply_2.outer`) columns while `Apply_1.correlated_cols` holds grandparent columns. `validate_scope_rec` already enforces that `Apply_2` cannot reference unlisted `Apply_2.outer` columns.
   - **Newly discovered decorrelator defects (`N-01`, `N-02a`):** Line-by-line inspection and probing of `src/sql/opt/decorrelate.rs` uncovered two genuine defects:
     - `N-01`: Correlated CTEs referenced multiple times (`WITH c AS (... WHERE b1.g = oa.g GROUP BY g) SELECT ... FROM c c1 JOIN c c2`) fail SSA validation (`ColId defined by multiple nodes`) because `push_dependent_join` unnests the shared CTE node twice without memoization.
     - `N-02a`: `push_dependent_join`'s `!l_corr && r_corr` `Join` arm (`decorrelate.rs:684-708`) emits `dr` in the middle of output columns rather than at the front (`cur_d ++ orig_out_cols`), violating the positional invariant assumed by `UnionAll`.

2. **F-05 (`UnionAll` pruning) deeper analysis:**
   - Beyond the `!keep.is_empty()` guard (`rewrite.rs:1148`), `prune_columns` also has a shared-branch hazard (`:1149-1152`) and reads stale pre-pruning `schemas[ch]` (`:1157`). Fixing all three together (allowing 0-column `UnionAll` and inserting per-branch alignment `Project`s based on actual post-pruning schemas, which is safe even for shared branches because it does not mutate the child) solves F-05 and F-07 cleanly.

3. **F-17 (Un-aliased derived tables) deviation:**
   - Original plan R1.4 explicitly specifies "optional table & column aliases". Rather than rejecting un-aliased derived tables (which would change R1.4), we follow `01_binder_hir.md` B-11's second recommendation: leave un-aliased derived tables with an empty non-qualifiable alias (`""`), so unqualified access and multiple un-aliased derived tables work cleanly while `__subquery` is never leaked as a user qualifier.

4. **F-08 (Stack overflow on long flat `AND`/`OR` chains) strengthened fix:**
   - Rather than *only* rejecting long chains with a depth limit (which would fail `tests/zz_recursion.rs` and leave `46ee3f2`'s 400-conjunct capability regressed), we will BOTH iteratively unwind left-deep `AND`/`OR` spines across binder/lower/ir/rewrite/expr AND enforce explicit depth (`MAX_EXPR_DEPTH = 128`) and node-count (`MAX_EXPR_NODES = 8192`) budgets returning `Error::SqlPlan`.

---

## 2026-12-04 — Batch 1 Completed & Verified (`F-01`, `F-05`, `F-06`, `F-07`, `F-09`, `N-02b`)

- **Diff inspected:** `src/sql/opt/mod.rs`, `src/sql/opt/rewrite.rs`, `tests/sql_optimizer_tests.rs`.
- **Key checks:**
  - `add_filter_node` keeps `schemas.len() == graph.nodes.len()` across all 9 Filter creation sites in `pushdown_predicates`; `ref_counts` refreshed after every mutation; unreachable nodes skipped.
  - `prune_columns` computes `post_schemas` bottom-up, permits 0-col `UnionAll`, and aligns mismatched (including shared) branches with pass-through `Project` nodes without mutating shared inputs.
  - `OptimizeConfig::default().validate_each_pass = true` unconditionally.
  - `eliminate_redundant` Step 2 walks transparent unshared `Project` chains to eliminate dead order-only `TopK` while preserving `LIMIT`-only outer `TopK` (`order_by.is_empty()` guard) and shared `TopK`.
- **Independent Verification:**
  - `cargo test --locked --lib sql::opt`: 14 passed, 0 failed.
  - `cargo test --locked --test sql_optimizer_tests`: 9 passed, 0 failed (debug & release).
  - `cargo test --locked --test sql_tests --test sql_query_tests --test sql_index_tests`: 27 passed, 0 failed.
  - `cargo clippy --locked --lib --test sql_optimizer_tests`: 0 warnings in touched files.
  - `rustfmt --edition 2024 --check` on touched files: clean.

---

## 2026-12-04 — Batch 2 Completed & Verified (`F-02`, `F-11`, `F-15`, `F-16`, `F-17`)

- **Diff inspected:** `src/sql/binder.rs`, `src/sql/ir/lower.rs`, `tests/sql_optimizer_tests.rs`.
- **Independent Verification:**
  - `cargo test --locked --lib sql`: 18 passed, 0 failed.
  - `cargo test --locked --test sql_optimizer_tests --test sql_tests --test sql_query_tests --test sql_index_tests --test sql_transaction_tests`: 46 passed, 0 failed.
  - SQLite differential oracle (`review/5035d3c/probes/difftest.py`):
    - `queries_depth2.txt`: **7 queries, 0 mismatches** (confirming our Phase 1 root-cause diagnosis that all 7 audit depth-2 failures were caused by F-02!).
    - `queries_correlated.txt`: **20 queries, 1 mismatch** — solely the `JOIN ... ON ... EXISTS` query (F-10, scheduled for Batch 3).
  - `cargo clippy --locked --lib --test sql_optimizer_tests`: 0 warnings in touched files.
  - `rustfmt --edition 2024 --check` on touched files: clean.

---

## 2026-12-04 — Batch 3 Completed & Verified (`F-03`, `F-04`, `F-10`, `N-01`, `N-02a`)

- **Diff inspected:** `src/sql/ir/lower.rs`, `src/sql/opt/decorrelate.rs`, `src/sql/ir/validate.rs`, `src/sql/binder.rs`, `tests/sql_optimizer_tests.rs`.
- **Additional hardening verified:**
  - `validate.rs` now checks per-position `DataType` equality across `UnionAll` branches vs `output_cols`.
  - Memoizing `push_dependent_join` also fixed depth-2 nested ungrouped aggregates (`MAX((SELECT COUNT(*) ...))`) sharing a correlated outer/domain subgraph.
- **Independent Verification:**
  - `cargo test --locked --lib sql`: 21 passed, 0 failed.
  - `cargo test --locked --test sql_optimizer_tests`: 15 passed, 0 failed.
  - SQLite differential oracle (`review/5035d3c/probes/difftest.py`):
    - `queries_depth2.txt`: **7 queries, 0 mismatches**.
    - `queries_correlated.txt`: **20 queries, 0 mismatches**.
    - 10 randomized fuzz suites (`gen.py` seeds 1–5 + `gen2.py` seeds 1–5 = **757 queries**): **0 panics, 0 status mismatches, 0 multiset result mismatches** (the only `ORDER MISMATCH` lines were `OVER (... ORDER BY ...)` window queries without outer `ORDER BY`, where `difftest.py`'s substring `" order by "` check falsely required sorted output).
  - `cargo clippy --locked --lib --test sql_optimizer_tests`: 0 warnings in touched files.
  - `rustfmt --edition 2024 --check`: clean.

---

## 2026-12-04 — Batch 4 Completed & Verified (`F-08`, `F-12`, `F-18`, `F-19`, `F-20`, `B-08`)

- **Diff inspected:** `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/opt/rewrite.rs`, `src/sql/expr.rs`, `src/sql/mod.rs`, `tests/sql_optimizer_tests.rs`.
- **Key highlights:**
  - `check_ast_expr_budget` uses an explicit stack (`MAX_EXPR_DEPTH = 128`, `MAX_EXPR_NODES = 8192`) without counting flat `AND`/`OR` spine depth; combined with balanced binary tree folding (`ceil(log2(N))` depth) and `compact_scan_filters` (preserving up to 16 top-level access-path candidates), flat 400-term `AND`/`OR` chains execute cleanly while 5,000-term chains and 2,000-term arithmetic expressions fail cleanly with `Error::SqlPlan`.
  - All `TableFactor::Table`/`Derived` modifiers and unsupported `EXPLAIN` options/nesting are explicitly rejected with zero `..` wildcards.
- **Independent Verification:**
  - `cargo test --locked --test zz_recursion`: **PASS** (1/1 — baseline SIGABRT eliminated!).
  - `STAGE=optimize N=350 OP=AND STACK=2097152 cargo test --locked --test zz_recursion`: **PASS**.
  - `STAGE=optimize N=350 OP=OR STACK=2097152 cargo test --locked --test zz_recursion`: **PASS**.
  - `cargo test --locked --test sql_optimizer_tests`: **20 passed, 0 failed**.
  - `cargo clippy --locked --lib --test sql_optimizer_tests`: 0 warnings in touched files.
  - `rustfmt --edition 2024 --check` on touched files: clean.

---

## 2026-12-04 — Batch 5 & System-Wide Integration Completed & Verified (`F-13`, `F-14`, `F-21`)

- **Diff inspected:** `src/sql/opt/{stats,decorrelate,rewrite,join_order,access_path}.rs`, `tests/sql_optimizer_tests.rs`, `progress/phase2_plan_graph_optimizer.md`.
- **Full Repository Validation Results:**
  - `cargo test --locked --all-targets` (debug): **251 passed, 0 failed** (106 lib incl. 39 SQL unit tests + 145 across all 17 integration suites incl. 21 in `sql_optimizer_tests`, 2 in `zz_ir_probe`, 1 in `zz_recursion`).
  - `cargo test --locked --release --all-targets` (release): **251 passed, 0 failed** (including `concurrency_tests`, `recovery_tests`, `dbsp_tests`, `sql_optimizer_tests`, `zz_recursion`).
  - `cargo clippy --locked --all-targets`: **0 warnings** in any modified file (`src/sql/*`, `tests/sql_optimizer_tests.rs`); 18 pre-existing warnings remain in untouched modules.
  - `rustfmt --edition 2024 --check` on all 13 modified Rust files: **0 diffs**.
  - External SQLite 3.53.3 differential oracle across audit probe suites & 10 fuzz seeds:
    - `queries_depth2.txt`: **7/7** (0 mismatches)
    - `queries_correlated.txt`: **20/20** (0 mismatches)
    - `queries_handwritten.txt`: **35/35** shared-dialect queries match (2 dialect differences: `AS s(p,q)` supported by fdb/PG but not SQLite; tuple `(a,b) IN (...)` cleanly rejected as unsupported)
    - `gen.py` seeds 1–5 + `gen2.py` seeds 1–5: **757/757** queries, **0 panics, 0 status mismatches, 0 multiset mismatches**.
    - Total: **819/819** shared-SQL queries verified against SQLite with 0 mismatches.
- **Original audit documents:** Untouched (`git status` confirms no modifications to original `review/5035d3c/` audit artifacts).
