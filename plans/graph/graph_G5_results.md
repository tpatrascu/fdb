# Phase G5 results

Tracking [phase G5](graph_plan.md#phase-g5-advanced-recursion-adaptive-indexes-stats--observability) against the [graph requirements](../../specs/graph_reqs.md).

## Progress

| Step | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| G5.1 | REC-5 (`CYCLE`) | Implemented (tests pending in X3) | Preprocessor, binder, and `PlanGraph` array-based `CYCLE` lowering (`src/sql/binder/{preprocess,query,hir}.rs`, `src/sql/ir/lower{,/work}.rs`). |
| G5.2 | REC-6, REC-7, ENG-5 | Implemented (tests pending in X1/X2) | Tarjan SCC stratification, `RelNode::RecursiveGroup` + `RelNode::RecursiveOutput`, spillable `MultiRowKeyedStore`, `KeyedLookupBacking` (`Unique`/`MultiOld`/`MultiNew`), semi-naive product-rule group driver + cross-variant hoisted `HashJoinState` sharing. Existing `--lib`, `zz_recursion` (14/14), `graph_sql_tests` (13/13), `sql_optimizer_tests` (26/26), and `dbsp_circuit_tests` (22/22) pass. |
| G5.3 | ENG-4 | Implemented | Indexed captured base-table scans become ENG-4 candidates: each eligible step variant gets a hash template (hoisted `HashJoinBuild` read straight from the table, built lazily by the hash runner) and an `AdaptiveStepDesc` index twin (`IndexNestedLoopJoin`, `AdaptiveIndexVariant` in `EXPLAIN`); unused outer capture spools are dropped. The driver switches once per variant when the cumulative delta exceeds `θ · Σ\|E\|` (`recursive_lazy_build_threshold`, default 0.05, session + `ExecutionConfig`), counted in `ExecutionStats::{recursive_inlj_rounds, recursive_hash_rounds}`. Tests: `graph_sql_tests::eng4_*` (binary tree: 7 index rounds then 5 hash rounds with exactly one build; θ = 0/1 bounds; small traversal never builds; mutual + Mode I agree across θ with shared builds; MVCC own/foreign writes; prepared θ change; `DROP INDEX` invalidation; temp tables), `recursive::tests::index_probe_round_follows_threshold_bounds`, settings/config validation. |
| G5.4 | ENG-6 | Pending | — |
| G5.5 | ENG-10, `graph-bench` | Pending | — |
| Workloads | X1, X2, X3 | Pending | — |
| Documentation | SQL, internals, execution, config, Rust API | Pending | — |
| Verification | Repository gates & benchmark baseline | Pending | — |

## G5.3 notes

- Eligibility: a captured step input that is a bare `RelNode::Scan` of a table with at least one secondary index, not already shared through an outer spool, with optimization enabled. The pair of templates is kept only if the index twin emits at least one `IndexNestedLoopJoin` and neither template reads a table in a per-round (non-hoisted) stage; otherwise the variant falls back to the materialized capture spool, and multi-row index specs registered by the rejected attempt are discarded.
- Orientation: inner equi-joins put the adaptive scan on the inner side in both templates unless the other side is a recursive `Old`/`New`/`State` index lookup.
- `θ` is an execution-time setting (`affects_planning() == false`): both templates are in the plan, so prepared statements follow `SET recursive_lazy_build_threshold` without replanning. `|E|` is estimated once per variant at its first round from the statement's session catalog (temporary tables included); an unavailable estimate hashes, as before ENG-4.
- Hoisted hash builds over the same captured input or the same self-contained table read share one `HashJoinState` across product-rule variants and both templates (generalized `shared_hoist_keys` signature).
- `EXPLAIN ANALYZE` rendering of the mode counters and switch round is left to G5.5 (ENG-10); the counters are already exposed through `ExecutionStats` and test profile counters (`recursive_inlj_rounds`, `recursive_hash_rounds`).
- The `graph-bench` ENG-4 baseline is recorded with G5.5.

- Checks run for G5.3: `cargo test --locked --all-targets` (all suites pass, 795 lib tests), `cargo clippy --locked --all-targets` (only the pre-existing `large_enum_variant` warning on `BoundCte` from G5.1), `rustfmt` on the files G5.3 touched.
