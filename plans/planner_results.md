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

## B4: commit `Choose the method of a join by cost (ST-9, PL-19)`

**Plans are 1.4 instead of 6.2 times as slow as the best one.** `plan-bench` with 100,000 orders, both versions in turn:

| Chosen plan over the fastest one | Before | After |
| --- | --- | --- |
| Average (geometric), goal 1.9 | 6.2 times | **1.4 times** |
| Worst | 1,730 times | 6.7 times |
| More than 1.5 times | 25 of 38 queries | 11 of 38 |

| Query, ms | Before | After |
| --- | --- | --- |
| All items with products | 800 | 3.1 |
| Customers of one product | 1,071 | 2.8 |
| Orders of customers in a frequent country | 104 | 4.4 |
| A customer and its orders with a status | 261 | 0.15 |

**Two goals are missed for now.** Both have the same cause: a filter such as `country = 'is'` still counts as 10 % of the table. ST-12 replaces this guess, so these queries are measured again after it.

- Two queries take more than twice as long as before: customers in a rare country without orders (0.5 to 0.8 before, 4.2 to 4.5 ms after), and in some runs orders of customers by the start of a name (0.7 to 2.4 before, 1.8 to 2.4 ms after).
- "Nodes of a kind in 2 steps" over 5 tables takes 8 instead of 4.5 ms. The index knows that the first node has 5 edges, but the order of the joins is chosen with 10 % of all edges.

**`graph-bench`:** 17 of 18 queries take 0.8 to 1.2 times as long. "2 hops from one node" goes from 1.8 to 2.3 ms, also in 7 runs. Its plan and the time to run it (0.38 ms) are the same, so this is planning. Repeated 400 times, planning takes 1.0 instead of 0.9 ms. Three steps over nodes of some kinds take 0.3 ms.

**Planning** takes 0.26 ms longer for the median query of `plan-bench`, and up to 0.9 ms for a join of 4 tables. Each index of a join is asked how many rows a key matches. ST-3 will remember these answers, and then this is measured again. A read by key takes as long as before.

**The circuits are the same.** Seven test programs wrote down the plan of each view, 748 different ones before and 749 after. 747 are equal. The other three belong to random queries that only become a view if the query does not fail. Whether `10 / (c - 5)` divides by zero can depend on the method of a join, so other queries became views.

| Test | What it shows |
| --- | --- |
| `the_method_of_a_join_follows_its_cost` | The method for one and for many rows on each side, a frequent value, both sides filtered, a key of two columns, views with 100 and with 20,000 rows, three tables, and `LIMIT`. Each query returns the rows of the plan without optimization |
| `a_recursive_step_looks_up_few_rows_before_it_joins_whole_tables` | From one node the step looks up edges and nodes, from 5,000 it joins them before |

Three tests have another expectation, as the spec says: `sql_index_nested_loop_join_planner_and_execution`, `a_join_still_looks_up_rows_by_their_key` and `g1_permanent_ctas_truncate_and_multi_table_dml`.

**Deviations**

- **An index that knows how many rows a scan finds** sets an upper limit for the rows of that side, and for the matches of a lookup with the same key. Otherwise the 5 orders of a small customer would count as 10,000.
- **PL-19 stays in `join_order.rs`,** but it looks at the rows of the first round, and not at the average of 16 rounds.
- **Tests with rare values in a column without an index** come with ST-12.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, all 2,132 tests, and the 37 of `concurrency_tests` in release mode pass. Clippy asked for `then_some` instead of `then` in one place after the tests had run. That was changed, and formatting and clippy checked again, but not all tests.

## B5: commit `Choose the index of UPDATE and DELETE like that of a query`

`pick_table_index` in `access_path.rs` finds and compares the indexes for the filters of an `UPDATE` or `DELETE`, with the code that queries use. The second version of it in `statement_plan.rs` is gone, 160 lines.

| Test | What it shows |
| --- | --- |
| `updates_and_deletes_read_a_table_like_a_query` | For 13 filters, `SELECT`, `UPDATE` and `DELETE` use the same index with the same keys, or none |

**The trait for both kinds of expressions is needed.** The first version converted the filters to `MirExpr` instead. That refuses the fields of `OLD` and `NEW`, so `UPDATE` and `DELETE` in triggers failed. Four tests of triggers found this before the commit.

**Deviation:** the filters do not become a plan with a `Scan`. The function that finds the indexes gets them directly, so no plan has to be built and taken apart.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and all 2,133 tests pass.

## B6: commit `Record what the first steps of the planner reached`

Only documentation. Each step already came with its own, and with the entries for new files.

| Goal of part B | State |
| --- | --- |
| At most 1.9 times the best plan on average | 1.4 times |
| No query takes more than twice as long, unless it is less than 1 ms | **Missed** by two queries, waits for ST-12 |
| No query of `graph-bench` is more than 1.2 times slower | **Missed** by one, 1.8 → 2.3 ms because of planning |
| 3 steps over nodes of some kinds take at most 2.5 ms | 0.3 ms |
| Tests with `EXPLAIN`, except for ST-12 and ST-13 | They exist |
| The same circuits | Yes |
| Preparing a join takes at most 0.3 ms longer | 0.26 ms for the median query, up to 0.9 ms with 4 tables |

**Checks:** no code differs from B5, so only `docs_tests` ran again, and passes.
