# Phase G7 results

Tracking [phase G7](graph_plan.md#phase-g7-incremental-views-dbsp--p2-language-completeness) against the [graph requirements](../../specs/graph_reqs.md).

## Progress

| Step | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| G7.1 | DBSP-2, DBSP-3 | Done | Table functions, `FILTER`, `BOOL_*`, `BIT_*`, `ARG_*` and `ARRAY_AGG` in views. `view_recovery_tests::{g7_ordered_aggregates_full_and_lateral_restore_and_retract, g7_views_match_their_queries_under_random_changes}`. |
| G7.1 | DBSP-4, DBSP-6 | Done | Several steps, preserved-side `LEFT`, `EXISTS`, `NOT EXISTS`, non-linear and mutual recursion in views. `view_recovery_tests::g7_feedback_variants_restore_before_depth_changes`. |
| G7.1 | DBSP-5 | Done | `FULL JOIN` and `LATERAL` table functions in views. |
| G7.1 | DBSP-7 | Boundary kept | `USING KEY` views raise `Error::ViewNotIncremental`. |
| G7.2 | TYP-5, TYP-2 | Done, see deviations | `sql_query_tests::{g7_row_values_compare_like_postgres, g7_array_sort_and_distinct_agree_between_scalar_and_vector_paths}`. |
| G7.2 | REC-5, REC-9 | Done | `sql_query_tests::g7_search_cycle_and_row_limits_in_recursion`. |
| G7.2 | REC-8 | Done | `sql_query_tests::g7_nested_and_correlated_recursion`, X4, X5, X8. |
| G7.3 | AGG-5 | Done | `sql_query_tests::g7_variance_and_mode_are_exact_across_threads_and_spills`. |
| G7.3 | QRY-3, QRY-4 | Done | `sql_query_tests::g7_distinct_on_and_merged_join_columns`. |
| G7.3 | QRY-5 | Done | `sql_query_tests::g7_quantified_subqueries_follow_three_valued_logic`. |
| G7.3 | QRY-6, QRY-7 | Done | `sql_query_tests::{g7_ranking_windows_named_windows_and_filters, g7_bag_set_operations_and_materialized_ctes, g7_nth_value_and_bag_set_operations_match_after_spilling}`. |
| G7.3 | SES-3, SES-7 | Done | `sql_query_tests::{g7_select_into_creates_tables, g7_merge_applies_the_first_matching_clause}`. |
| Workloads | X4, X5, X8, X9 | Done | `graph_sql_tests::{x4_strongly_connected_components_by_pairs_and_coloring, x5_boruvka_minimum_spanning_forest, x8_per_source_bfs_through_a_lateral_recursive_cte, x9_incremental_reachability_and_degree_views}`. |
| Documentation | All affected guides | Updated | [SQL](../../docs/SQL.md), [internals](../../docs/SQL_INTERNALS.md), [execution](../../docs/EXECUTION.md), [views](../../docs/DBSP_ZSETS.md) and [storage format](../../docs/STORAGE_FORMAT.md). |
| Verification | Repository gates | Passed | See [verification](#verification). |

## Incremental views (G7.1)

- `CircuitOp::TableFunc` maps rows and keeps their weights. `FULL JOIN` tracks matches on both sides.
- Bitwise aggregates count each bit, so rows can be retracted. `ARG_*` and `ARRAY_AGG` keep their inputs sorted in a spine.
- The fixed point keeps candidates and discovery rounds per member of a recursive group and evaluates every step with one variant per self-reference.
- Checkpoints gained the slot roles 10–18. The format version stays V1.
- `VARIANCE`, `STDDEV` and `STRING_AGG` were added to views after the phase was committed. Variances keep retractable exact sums and share the final step with batch queries, so the results have the same bits. `STRING_AGG` keeps its values and separators sorted in a spine (slot role 18), as `ARRAY_AGG` does. Batch `STRING_AGG` now breaks ties between equal values by separator, because arrival order decided them before.
- `DISTINCT ON ... ORDER BY` is accepted in views. The `ORDER BY` picks the rows, so it does not count as a sort of the result.

## Recursion and types (G7.2)

- **Rows** exist only in the binder ([`row.rs`](../../src/sql/binder/row.rs)), which expands comparisons, `IN`, `BETWEEN`, `ANY` and `ALL`. Row keys of `ARG_MIN` and `ARG_MAX` become one order-preserving binary value.
- **Nested recursion.** `split_recursive_group` finds the self-references that are open at each node. A nested group that reads the outer recursion belongs to the outer step. For the nested group itself, reads of the outer recursion are captured inputs. Validation now tracks the set of enclosing recursions.
- **Correlated recursion.** `push_dependent_join` copies the group with the correlation domain in front of every anchor, step, self-reference and `USING KEY` key. One case needs care: a keyed step with an ungrouped aggregate returns a row for an empty frontier. In the combined recursion, such a step is semi-joined to the frontier's domain, so each outer row stops when it would have stopped alone.
- **Early stop.** The driver counts the rows of its frontiers and ends at `offset + limit`. `EXPLAIN` shows `stop_after`, and `EXPLAIN ANALYZE` shows `termination=row limit`.

## Queries, aggregates and DML (G7.3)

- `MERGE` joins source and target through the optimizer, reads the whole result, picks the first clause for each row and rejects a second change to one target row before it writes. Beyond the plan it also has `WHEN NOT MATCHED BY SOURCE`, `DO NOTHING` and `RETURNING`.
- `INTERSECT ALL` and `EXCEPT ALL` count rows with the ordinary aggregate, so they spill and work in views.
- `NTILE`, `PERCENT_RANK` and `CUME_DIST` are expressions over existing window functions. `NTH_VALUE` is a new window function.

## Deviations from the original plan

The [plan](graph_plan.md) and the [requirements](../../specs/graph_reqs.md) now describe the implemented behavior. The original plan differed in these points:

- The original plan asked for Arrow `StructArray` support for run-time `ROW` values. This was dropped: `ROW` works only in comparisons and as an `ARG_MIN` or `ARG_MAX` key. It cannot be selected, stored or passed to other functions. No workload needs that.
- Variance uses exact sums of `x` and `x²` instead of Chan's or Welford's method. A running mean depends on the order of merges, which would break the determinism contract (ENG-11).
- `SEARCH BREADTH FIRST` returns only the depth, as the plan says. PostgreSQL also orders by the search columns. `SEARCH DEPTH FIRST` over several columns needs a common type for them.
- `LIMIT` with `OFFSET` also stops a recursion early. The plan covers only `OFFSET 0`. A `WHERE` between the CTE and the `LIMIT` prevents the early stop.
- `MERGE` conditions and values cannot contain subqueries, and there is no `merge_action()`.
- `MODE` is rejected in views.

## Verification

| Check | Result |
| --- | --- |
| All tests of all targets (debug, assertions on) | 1,249 passed, 0 failed, 6 ignored (including the later view aggregates) |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo fmt --all -- --check` | Passed |
| `docs_tests` (part of the full run) | Passed |
| `concurrency_tests` in release mode | 18 passed |
| `graph-bench --scale 12` | All gates pass, see below |

- The tests ran as parallel chunks of the same binaries that `cargo test --locked --all-targets` builds. The number of tests run was compared with the number listed. Databases and spill files were on local ext4.
- X4, X5, X8 and X9 are checked against Rust oracles. X4, X5 and X8 run with one and four workers and with a 256 KiB limit that forces spills. X9 applies 18 random changes to each of five graphs, with a checkpoint and a reopen that replays changes.
- `g7_views_match_their_queries_under_random_changes` compares 28 views with their queries after each of 36 random changes, for three seeds, `SYNC` and `ASYNC`, across a checkpoint and a reopen without a reseed.
- **Benchmark.** The first scale 12 run missed the gate "configured θ near the faster fixed strategy": the hub traversal took 26.4 ms with a limit of 22.4 ms. Eight alternating runs of this tree and of commit `3360a04` passed the gate every time, with equal timings, so that run was noise. The default scale (`2^16` vertices) was stopped after 280 s in the 64-source query. The rows before it completed, but its gates were not evaluated. Release builds used `CARGO_PROFILE_RELEASE_LTO=off` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8`.
- **Unrelated test race fixed.** `a_checkpoint_waits_for_output_and_reports_why_it_cannot_go_on` failed once in a full run, and once in 160 runs at commit `3360a04`. An `ASYNC` view could still lack the second commit when the checkpoint began. The test now waits for it.
- `git diff --check` reports one line in `graph_plan.md`. Its two trailing spaces are a Markdown line break that was there before.
- Aggregates that keep whole inputs, such as `ARRAY_AGG`, already needed more than 256 KiB of statement memory for 700 groups. Queries that combine `MODE`, several variances and a `DISTINCT` aggregate have a similar minimum. They fail with a memory error below it.
