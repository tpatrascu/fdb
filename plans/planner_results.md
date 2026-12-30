# Results of the first steps of the planner

- **Plan:** [planner_plan.md](planner_plan.md), in the [order of all plans](implementation_order.md)
- **Machine:** virtual machine with 16 processors, databases on a local ext4 disk

## A1 to A3: commit `Recognise known rows of a recursion faster (PL-18)`

**All three goals of part A are reached.** `UNION` in a recursive query keeps rows of one or two integer columns as numbers, in a set with 32 parts.

| Goal | Before | After |
| --- | --- | --- |
| 64 starting nodes in `graph-bench` take at most 0.4 s | 24.7 s | 0.21 s |
| Everything reachable from 16 nodes with 7 threads takes at most a third of the time with 1 thread before | 1 thread 1,030 ms, 7 threads 1,440 ms | 7 threads 58 ms |
| The same with 1 thread is not slower | 1,030 ms | 155 ms |
| No query of `graph-bench` is more than 1.2 times slower | | Largest: `w12`, 133 instead of 125 ms |
| The peak memory is not higher | 90 MiB | 20 MiB |

`graph-bench` ran with scale 13, 16 edges per node and 4 threads. Its numbers are medians of 4 runs, or a single run before the change for the queries named `eng4`. "Everything reachable" has 20,000 nodes and 100,000 edges, medians of 5, run twice in turn before and after.

| Other recursions, 1 thread and 7 threads | Before | After | Peak memory |
| --- | --- | --- | --- |
| Reachable from 1 node | 51 and 50 ms | 15 and 15 ms | 8.5 → 5.8 MiB, 10.3 → 7.8 MiB |
| 3 steps from 1 node | 1.0 and 1.0 ms | 0.8 and 0.9 ms | 146 → 68 KiB |
| 200 small recursions in a `LATERAL` | 16 and 13 ms | 15 and 14 ms | the same |
| 20,000 rounds of one row | 143 and 146 ms | 86 and 85 ms | 11.7 → 0.5 MiB |
| Pairs with a text, which stay in the old store | 108 and 151 ms | 109 and 153 ms | up to 2 % more, varies as much between runs |

**`recursive_lazy_build_threshold` stays at 0.05.** Only 0 makes a difference, and it makes short traversals slower:

| ms | 0 | 0.01 | 0.02 | 0.05 |
| --- | --- | --- | --- | --- |
| 2 steps from one node | **5.0** | 1.4 | 1.6 | 1.6 |
| Reachable from 1 node | 11 | 16 | 16 | 16 |
| Reachable from 64 nodes | 189 | 218 | 224 | 213 |

| Test, each with 1 and 7 workers | What it shows |
| --- | --- |
| `a_union_of_numbers_returns_each_row_once` | One and two columns, and each type of number |
| `a_union_keeps_rows_with_null_apart` | Rows with `NULL` in the same batch and in other rounds |
| `a_union_changes_to_the_spilling_store_with_little_memory` | The set is given up once, and no row is lost or comes twice |
| `the_row_limit_counts_rows_of_all_workers` | The same error as before |

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and the 37 tests of `concurrency_tests` in release mode pass. Of all 2,126 tests, two failed in the first run, while the machine was busy with other builds. Neither uses a recursion:

- `the_time_limit_of_a_view_wakes_no_thread_without_commits` did not find the thread of the views yet. Its program then passed 2 times out of 2.
- `view_output_verifies_committed_extents_and_repairs_only_unpublished_suffix` could not lock the database when it opened it again. Its program then passed 12 times out of 12.

**Deviations**

- **One commit instead of three.** A1 alone would have been code that nobody uses.
- **All parts share one memory reservation,** instead of one for each part.
- **The set grows in a `HashTable` of `hashbrown`,** which is now a direct dependency of `fdb-query`. It was in `Cargo.lock` already.
- **`eng10_explain_analyze_reports_per_round_recursion_statistics` has a limit of 512 instead of 256 KiB.** With 256 KiB its second query, a closure of 4,095 nodes, failed after the change with `MemoryLimitExceeded`. The last merge on disk had no room, and most of the memory was the index of the runs on disk. Before the change it passed, but only just: with limits from 160 to 368 KiB and 8 sizes of the tree, 86 of 112 queries passed with the old store, and 91 with the set. In both cases there are limits that fail although a smaller one passes. So a query very close to its limit can now fail where it passed before, and the other way round. The test still shows bytes on disk.

## B1: commit `Measure how good the plans of joins are`

`plan-bench` runs the 38 queries of the [trial](../specs/statistics.md#appendix-a-trials) with the plan that was chosen, and with each method forced on all joins. It takes about two minutes. The state before, with 100,000 orders:

| Chosen plan over the fastest one | |
| --- | --- |
| Average (geometric) | 6.2 times |
| Worst | 1,730 times: "a customer and its orders with a status" takes 261 instead of 0.15 ms |
| More than 1.5 times | 25 of 38 queries |

The random queries in `random_sql_tests.rs` now also run with each method.

**Deviation:** `Database::set_join_method_for_tests` is always there, and not only with `test-hooks`, because `plan-bench` needs it. It is hidden from the documentation.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and all 2,126 tests pass.

## B2: commit `Decide the method of a join before lowering it`

**No plan changes.** `plan-bench --explain` prints the same 351 lines of plans before and after, and no test needed another expectation.

| Test | What it shows |
| --- | --- |
| `a_join_method_has_to_be_possible` | `validate` refuses a method that the join does not allow |
| `explain_logical_shows_the_method_of_a_join` | A lookup on either side, a hash join and a nested loop |

**Deviation:** `validate` does not know the indexes of a table, so it cannot check that the index exists. The planner does when it builds the operator.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and all 2,128 tests pass.

## B3: commit `Know the rows of views, and of joins over keys (ST-10, ST-11)`

- **ST-10:** a query knows the rows of a view, as the sum over its runs.
- **ST-11:** filters on the side with the key count, and so do all columns of a key.

| Test | What it shows |
| --- | --- |
| `queries_know_the_rows_of_views_and_circuits_do_not` | 700 rows instead of 100 in a query. `EXPLAIN DBSP` is the same with empty and with full tables |
| `filters_and_all_key_columns_count_in_join_estimates` | 1 of 20,000 customers joins with 5 of 100,000 orders. A key of two columns uses the distinct values of both |

**The circuits are the same.** Seven test programs that create views ran before and after this step, and wrote down each of their 741 different view plans. All are equal, apart from the registration numbers of views.

**Deviations**

- **The new formula needs a table with a sample behind at least one key.** The plan says that circuits never have distinct values, but they have some for `VALUES` and for the rows of a recursion. So these alone are not enough.
- **A column counts once per join.** With `a = b`, the second condition of `a = c AND b = c` changes nothing. Otherwise a chain of equal keys would be far too small.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and all 2,130 tests pass.
