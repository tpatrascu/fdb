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
