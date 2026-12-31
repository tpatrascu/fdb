# Results of Steps 2 and 3 of the Planner

- **Plan:** [planner_access_paths_plan.md](planner_access_paths_plan.md)
- **Machine:** virtual machine with 16 processors, databases on a local ext4 disk

## Phase 1: commit `Measure reads against the same queries by hand`

`plan-bench` has a second table with 18 queries that read one table through an index, or only the first rows. Each one also runs as written by hand. **At the start, 13 of them take more than twice as long as by hand.** All times are medians in milliseconds, with 100,000 orders.

| Query | As written | By hand |
| --- | --- | --- |
| Orders of three customers | 1.49 | 0.08 |
| Orders of the customers `$1`, `$2` and `$3` | 1.35 | 0.07 |
| A list in two spaces | 2.29 | 0.09 |
| Orders of a customer or of a time | 0.81 | 0.08 |
| Two kinds of orders of a customer | 1.93 | 0.04 |
| Customers by the start `$1` of a name | 0.82 | 0.04 |
| The page after an order | 0.97 | 0.27 |
| The newest 20 orders | 1.44 | 0.20 |
| The newest 20 orders, then by id | 2.37 | 0.22 |
| The time of the newest order | 0.64 | 0.35 |
| All spaces with tasks | 0.98 | 0.12 |
| The newest 20 rows of a view with customers | 9.37 | 0.40 |
| The newest 20 orders with an inner join | 9.22 | 0.50 |
| The newest 20 of two kinds | 3.21 | 0.36 |

`reads_through_an_index_give_the_rows_of_a_scan` in `random_sql_tests` builds conditions, orders and limits that an index can answer, over tables with random indexes and with rows that were deleted or changed. Values are literals or parameters. Each query runs prepared and directly, and as a `DELETE … RETURNING` if it has the right form. All must return the rows of `prepare_unoptimized`. 98 % of the 6,480 queries succeed, and the others divide by zero.

## Phase 2: commit `Read several ranges of an index for lists of values (PL-3)`

`IN`, `= ANY` over an array, and `=` joined by `OR` on one column read one range of an index for each value. **The three queries with lists are about 17 to 26 times as fast, and no slower than by hand.**

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Orders of three customers | 1.49 | 0.07 | 0.10 |
| Orders of the customers `$1`, `$2` and `$3` | 1.35 | 0.08 | 0.11 |
| A list in two spaces | 2.29 | 0.09 | 0.10 |

- **One type for all keys:** `IndexKeys` replaces the separate fields in plans, estimates, scans and joins. Reading the rows of a new view had its own code for lists, which is gone.
- **A bug that the tests found on the way:** `f IN (0.0, -0.0)` returned only one of two rows. `==` treats both zeros as equal, but an index stores them under different keys. Equal values are now recognized by their keys.
- **Conditions that an index can apply run before all others,** also lists, whichever way the table is read.
- **Tests:** each random read also runs without one rule of the planner, and a test makes sure that each rule changes at least 20 of the plans.
- **A test failed once in the checks:** `a_small_pool_can_be_read_after_a_failed_sync` got `PriorSyncFailure` for a read. It then passed 140 times alone, and its whole suite 12 times, 10 of them under heavy load. It looks up single rows by their key, which works as before. The cause is not known.

## Phase 3: commit `Read ranges of an index for LIKE, IS NULL and rows (PL-5)`

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Customers by the start `$1` of a name | 0.82 | 0.05 | 0.04 |
| The page after an order | 0.97 | 0.23 | 0.22 |

- **`LIKE` with a parameter** is planned as if it matched 0.5 % of the texts. When the statement runs, the scan counts the entries for the real pattern and reads the table if there are too many, as for `%`.
- **`IS NULL`** can also stand before other columns: `a IS NULL AND b = 5` uses both columns of an index over `(a, b)`.
- **`(a, b) < (1, 2)`** is turned into `a < 1 OR (a = 1 AND b < 2)` by the binder. The planner recognizes this form, also if somebody writes it like that.
- **Not covered:** `starts_with`, which fdb does not have, and `ILIKE`.

## Phase 4: commit `Read several indexes for conditions with OR (PL-4)`

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Orders of a customer or of a time | 0.83 | 0.04 | 0.09 |
| Two kinds of orders of a customer | 1.88 | 0.05 | 0.05 |

- **Each part of the `OR` needs an index.** The rows are collected first, sorted and read once each in the order of the table. If there are more entries than that is worth, or no memory for them, the table is read instead.
- **Only conditions that cannot fail** may occur. For `space = 3 OR name = 'x' AND 10 / state < 5`, the table is read as before.
- **Common conditions** also move out of the `ON` of a join. `(a.x = b.x AND …) OR (a.x = b.x AND …)` becomes a hash join.
- **`(a, b) < (1, 2)`** now reads exactly the matching rows in two ranges.
- **`EXPLAIN` without values** for its parameters showed no estimates. It now shows the average.

## Phase 5: commit `Read an index backwards and merge ranges of it`

No query uses this yet. The planner always asks for the usual order until phase 7.

- **Checked with random ranges:** 300 rounds with up to six ranges, in both directions, one after the other and merged. The keys come in random portions, and some are given back and read again.
- **Checked while the index changes:** three threads read all ranges in every order. Three others insert and delete keys next to each other, so that pages are split, and a vacuum removes entries and pages. All 1,200 rows that stay were found once and in order in each read.
- **The tests notice errors:** with a cursor that skips a leaf now and then, both fail.
- **Two tests failed once in the full run,** while another test run kept the computer busy: `a_failing_async_view_is_evicted_with_the_reason` and `dropping_one_of_two_view_slots_wakes_its_blocked_reader`, which allows 500 ms. Neither uses what this phase changes. Both programs then passed completely on their own, and each of the two tests passed 30 more times.

## Phase 6: commit `Pass LIMIT below left joins and into unions (PL-9)`

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Newest 20 rows of a view with customers | 9.47 | 1.90 | 0.48 |
| Newest 20 of two kinds (`UNION ALL`) | 7.30 | 6.62 | 0.41 |

- **The branches still read the whole table.** They only stop after 20 rows once an index has the order, in phase 7.
- **Limits in parameters** are passed down as well. `$1` has no type of its own, so it is converted like the limit itself. Wrong values give the same errors as before.

## Phase 7: commit `Read the first rows in the order of an index (PL-6)`

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Newest 20 orders | 2.07 | 0.08 | 0.08 |
| Newest 20 orders, then by id | 1.89 | 0.09 | 0.10 |
| Last 20 tasks of two spaces | 2.86 | 0.17 | 0.67 |
| Page after an order | 0.21 | 0.11 | 0.11 |
| Newest 20 rows of a view with customers | 1.90 | 0.28 | 0.27 |
| Newest 20 orders with an inner join | 8.10 | 0.26 | 0.27 |
| Newest 20 of two kinds (`UNION ALL`) | 6.62 | 0.21 | 0.22 |

"By hand" is the same query with a condition that leaves only the newest rows. The last query above 2 times by hand is `SELECT DISTINCT`, for phase 8.

- **If the estimate is wrong:** the 20 newest rows with a condition that only the oldest tenth of the orders fulfils take 3.7 to 4.6 ms, and 2.2 to 2.6 with a scan. That is 1.6 to 1.8 times as long. The goal is 2.5 times at most.
- **Joins** take as long as before. `products in a rare country` was 1.8 times slower in one run, but repeated four times with both versions, both vary between 2.0 and 3.9 ms.
- **The estimate needs a sample.** Without one, each condition counted as 7 % of the rows, so 20 rows of a kind that only 1 of 1,000 orders has were looked for in the index first. The sample is only read if an index has the order.
- **An entry costs 1.5,** and not 1 as for other index scans, because the rows are all over the table. Measured are 1.3 to 3 µs, depending on the columns.
- **`created + 1`** counts as the order of `created`, since an overflow is an error.
- **Other than planned:** the specification keeps several paths for each set of tables while it orders the joins (PL-2). Here, the second plan is only made for a `TopK`, after the joins have been ordered: the table with the sort keys comes first, and all others are looked up, those with the most keys first. That covers `ORDER BY … LIMIT`, and planning other queries costs nothing more. A plan that uses hash joins above an index in order is not found.
- **Found by the random queries:** a crash if the second plan has a hash join. It was not in any commit.

## Phase 8: commit `Answer MIN, MAX and DISTINCT from an index (PL-7)`

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Time of the newest order (`MAX`) | 0.66 | 0.08 | 0.09 |
| First and last task of a space | 0.95 | 0.16 | 0.14 |
| All spaces with tasks (`DISTINCT`) | 1.42 | 0.25 | 0.17 |

**All 18 queries now take at most twice as long as by hand.** At the start, 13 took longer.

- **`MIN` and `MAX` use the same code as `ORDER BY … LIMIT 1`,** with the same budget. If all rows at one end of the index are gone or do not pass a filter, the table is read after that.
- **`DISTINCT` first collects one row for each value.** If there are more values than estimated, it notices that before it has returned anything, and reads the table.
- **A `DISTINCT` with filters** also works, if the index has the columns of the filters as well.
- **Checked** with 15,120 random reads on tables with random indexes, deleted and changed rows, and with rights that hide rows.

## Phase 9: commit `Measure steps 2 and 3 of the planner, and update its documentation`

Medians of three runs in milliseconds, `main` before phase 1 against phase 8. The two versions ran in turns.

| Query | Before | Now | By hand |
| --- | --- | --- | --- |
| Orders of three customers | 0.88 | 0.07 | 0.11 |
| Orders of the customers `$1`, `$2` and `$3` | 1.31 | 0.07 | 0.11 |
| A list in two spaces | 2.34 | 0.09 | 0.11 |
| Orders of a customer or of a time | 0.80 | 0.05 | 0.10 |
| Two kinds of orders of a customer | 2.25 | 0.05 | 0.05 |
| Customers by the start `$1` of a name | 0.86 | 0.05 | 0.04 |
| The page after an order | 1.47 | 0.11 | 0.11 |
| The newest 20 orders | 2.15 | 0.08 | 0.09 |
| The newest 20 orders, then by id | 2.19 | 0.10 | 0.10 |
| The last 20 tasks of two spaces | 2.32 | 0.15 | 0.57 |
| The newest 20 rows of a view with customers | 10.86 | 0.25 | 0.25 |
| The newest 20 orders with an inner join | 9.49 | 0.27 | 0.27 |
| The newest 20 of two kinds | 4.15 | 0.21 | 0.22 |
| The time of the newest order | 0.64 | 0.07 | 0.09 |
| The first and the last task of a space | 0.77 | 0.16 | 0.14 |
| All spaces with tasks | 1.17 | 0.22 | 0.16 |
| The newest 20 failed orders, spread evenly | 1.43 | 1.73 | 1.48 |
| The newest 20 of the oldest orders | 1.50 | 3.59 | 2.2 |

- **No query takes more than twice as long as by hand.**
- **The last query is the worst case of PL-6.** It now takes 2.4 times as long as before, because the index is read in vain first. The goal was at most 2.5.
- **Joins:** on average 1.20 times the time of the best method, before 1.24. 36 of the 38 joins have the same plan as before, so their differences are noise. The other two got faster, because they now read an index: orders of customers by the start of a name (0.87 to 0.54 ms), and the newest 20 orders with customers (10.3 to 0.36 ms).

### Time for planning

Medians of five runs in microseconds, tables with 10,000 rows, `main` and phase 9 in turns.

| Statement | Before | Now |
| --- | --- | --- |
| Prepare a read by key | 72 | 72 |
| Prepare a read with an index and another condition | 237 | 263 |
| Prepare the newest 20 rows | 79 | 102 |
| Prepare a join of 2 tables | 369 | 389 |
| Prepare a join of 5 tables | 1,148 | 1,253 |
| Run a prepared read by key | 7.2 | 7.8 |

- **A join of 5 tables misses the goal of 800 µs.** It did so before, and now takes 9 % longer. Step 6 of the spec (PL-20 and PL-21) is about this time.
- **Running a read by key** took about 1 µs longer after phase 8, because even a single key went through a set and a sort of ranges. It no longer does. About 0.3 to 0.6 µs remain.

### Goals of the spec

| Goal | Result |
| --- | --- |
| At most twice the time by hand, unless below 0.1 ms | Reached for all 18 |
| No other query more than 1.5 times slower | Reached, except for the worst case of PL-6, which has its own goal. Joins that seemed slower have the same plan |
| Random queries with each new rule switched off | 15,120 reads without a wrong row. Each of the ten rules decided at least 20 plans |
| Read an index backwards while others change it | `threads_read_an_index_in_order_while_others_change_it`, also in release mode |
| Same order as the sort for all types | `an_index_has_the_order_of_every_type`. Arrays cannot be indexed |
| No condition that can fail on a hidden row | `permission_error_tests` has statements for each new rule |
| Preparing a read by key takes no longer | Reached |
| Preparing a join of 5 tables takes at most 0.8 ms | **Missed:** 1.25 ms, before 1.15 |
| Circuits of views | Unchanged. The new rules only run with `enable_access_paths`, which is off for circuits |

### Deviations

- **The order of joins is still found without paths (PL-2).** Instead, each `ORDER BY … LIMIT` gets a second plan that starts at the index and looks up the other tables. The cheaper one wins.
- **`starts_with`** does not exist in fdb.

### Tests that failed once

Two tests failed in the last full run of phase 8, and passed when repeated:

- **`x7_four_cycles_and_four_cliques_with_multiway_join`** needs slightly more than its 64 KiB now and then. With 12 copies at once, it failed in 5 of 215 runs on `main`, in 1 of 214 with phase 7, and in 1 of 214 with phase 8. So this is not new. An [earlier document](user_permissions_results.md) lists it as unexplained. **Found later:** the branches of its `UNION ALL` name their columns differently, and the spool started a new file for each change. Now it only does so for other types.
- **`view_output_verifies_committed_extents_and_repairs_only_unpublished_suffix`** finds a lock taken, as [described before](statistics_results.md). This is fixed too.
