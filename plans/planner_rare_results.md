# Results: Newest Rows, More Joins in the Order, Needed Groups, and Open Goals

For [planner_rare_plan.md](planner_rare_plan.md).

## Phase 1: today's times

`plan-bench --reads` with 100,000 orders, medians in milliseconds. "By hand" is the fastest way to write the query that fdb can execute today.

| Query | As written | By hand | Rule |
| --- | --- | --- | --- |
| The newest order of each customer | 42.2 | 14.9 | PL-14 |
| The newest order of each status | 52.3 | 2.3 | PL-14 |
| All customers with their newest order | 51.6 | 19.7 | PL-14 |
| Orders of a product, written with a left join first | 6.3 | 1.7 | PL-11 |
| Customers and orders that contain a product | 6.0 | 1.8 | PL-11 |
| Names of customers with a failed order | 1.5 | 2.0 | PL-11 |
| Orders of a rare country, with `EXISTS` | 0.96 | 0.46 | PL-11 |
| Customers of a rare country with their number of orders | 4.1 | 0.59 | PL-10 |
| The same, also without orders | 4.5 | 0.60 | PL-10 |
| The newest order of each customer of a rare country | 41.7 | 0.99 | PL-14 and PL-10 |
| All customers with their number of orders | 10.2 | 10.2 | None, to see that it stays as it is |

## Phase 2: PL-14

The first rows of each group, medians in milliseconds of the same queries:

| | Before | Now | By hand |
| --- | --- | --- | --- |
| The newest order of each customer | 42.2 | **24.3** | 13.8 |
| The newest order of each status | 52.3 | **2.3** | 1.5 |
| All customers with their newest order | 51.6 | **35.0** | 20.3 |
| The newest order of each customer of a rare country | 41.7 | 25.1 | 0.83 |

The goal was at most twice the time by hand, and all but the last one meet it. That one needs PL-10.

- **The fewer groups, the larger the gain.** With 3 statuses, hardly any row has to be kept. With thousands of customers, finding the group of each row costs more than sorting what is left.
- **It also applies to `DISTINCT ON`, to `LATERAL (… LIMIT 1)`, and to limits that are parameters.**
- **Several rows with the same rank:** a filter on `RANK()` does not limit the rows, because nobody knows how many have that rank. `EXPLAIN` shows `first=…` if the rule applies.
- **Tests:** a window that keeps the first rows is compared with one that keeps all, with little memory, several threads and equal sort keys. The random queries contain this form, and all suites pass.

## Phase 3: PL-11, joins of all kinds in the order

Medians in milliseconds, with phases 2 and 3:

| | Before | Now | By hand |
| --- | --- | --- | --- |
| Orders of a product, written with a left join first | 6.2 | **1.2** | 1.2 |
| Customers and orders that contain a product | 6.0 | **1.7** | 1.6 |

The goal was at most twice the time by hand, and both meet it. The other queries of `plan-bench` take as long as before.

- **`LEFT`, `SEMI` and `ANTI` joins are now part of the search.** The right side of such a join comes once all tables that its condition names are there. It never moves to the left side.
- **A mistake that the tests found:** the first version only connected tables by the columns of a condition. If a condition named no column of its own side, or needed two tables that nothing else connected, no order was found, and the query panicked. Now a right side is connected with everything that it needs. Three such queries are in the tests.
- **Tests:** 2,271 passed. One failed, `workers_end_although_commits_go_on`, which has nothing to do with joins: on a busy computer, its worker ended after 200 ms of waiting, before the test looked at it. It then passed 12 times in a row. Phase 7 corrects the test.
- **After that run** two needless `clone()` calls were removed for Clippy, and the tests of the optimizer were repeated.

## Phase 4: PL-11, subqueries that are read first

Medians in milliseconds, phases 3 and 4 in turns:

| | Phase 3 | Now | By hand |
| --- | --- | --- | --- |
| Orders of a rare country, with `EXISTS` | 0.94 | **0.44** | 0.43 |
| Customers and orders that contain a product | 1.75 | **1.23** | 1.23 |
| Names of customers with a failed order | 1.64 | 1.54 | 1.97 |

- **The last query stays as it is, on purpose.** The first version also started that one from the inside, because it estimated 609 instead of 755. It then took 2.5 ms instead of 1.5. If the values have to be made unique first, one thread looks them up, and about 100 of them already touch most pages of a small table. All threads share a scan.
- **So the join must cost at most half as much if it needs a `DISTINCT`** (`MOST_COST_OF_VALUES`). In trials with 10 to several thousand values, starting from the inside was 6 to 64 % slower each time. It pays off if the other side is large, as in the second query, where the estimate is 0.27 of the usual cost.
- **Values that are unique already** only have to be cheaper.
- **Tests:** the tests of the optimizer, the layers and the documentation passed for this phase alone, and Clippy has no complaints. All other tests ran together with phase 5.

## Phase 5: PL-10

Medians in milliseconds, phases 4 and 5 in turns, two runs each:

| | Phase 4 | Now | By hand |
| --- | --- | --- | --- |
| Customers of a rare country with their number of orders | 4.18, 4.27 | **1.16, 1.26** | 0.62 |
| The same, also without orders | 4.43, 4.39 | **1.27, 1.42** | 0.69, 0.83 |
| The newest order of each customer of a rare country | 25.5, 25.2 | **1.76, 1.73** | 1.09, 1.01 |
| All customers with their number of orders, where nothing can be left out | 9.9, 10.0 | 10.1, 11.0 | 10.3, 10.0 |

The goal was at most twice the time by hand, and all meet it, the first one only just (1.85 and 2.00 times). The rest of the difference is that the customers are stored and read twice.

- **The join stays above the groups,** and a semi join with its keys goes below them. So the rule can only leave out groups that the join would drop anyway.
- **It must cost at most 0.8 times as much,** because the estimates are not exact.
- **Tests:** 2,272 passed together with phase 4. Two failed. One needs a commit to take less than 25 ms, which did not happen on the busy computer, and it passed ten times afterwards. The other was the count in `random_sql_tests` of how often each rule is used: the tables there are too small for this one, so it changed only 12 plans.
- **So the random queries now also use the rule where it does not pay off,** with the switch `NeededGroupsCost`, like `OrJoinCost`. 1,108 queries then had another plan, and the same rows. After that, all tests of `random_sql_tests` and `sql_optimizer_tests` passed.

## Phase 6: all queries again

`plan-bench` with 100,000 orders, the version before this plan and the one with phases 2 to 5, one after the other. The table has the queries that changed, in milliseconds:

| | Before | After | By hand |
| --- | --- | --- | --- |
| The newest order of each customer | 41.8 | 25.5 | 14.1 |
| The newest order of each status | 51.3 | 2.3 | 1.5 |
| All customers with their newest order | 51.5 | 35.3 | 20.4 |
| The newest order of each customer of a rare country | 42.4 | 1.7 | 1.0 |
| Orders of a product, written with a left join first | 6.2 | 1.2 | 1.2 |
| Customers and orders that contain a product | 6.0 | 1.2 | 1.2 |
| Orders of a rare country, with `EXISTS` | 0.95 | 0.43 | 0.43 |
| Customers of a rare country with their number of orders | 4.2 | 1.2 | 0.63 |
| The same, also without orders | 4.5 | 1.3 | 0.76 |

- **No query takes more than twice the time by hand any more,** except that one is right at the limit. Before, 9 of 29 did.
- **The other 58 queries take as long as before,** within the noise of up to 20 %.
- **Preparing them takes as long as before.** A statement that uses the new rules takes up to 0.15 ms longer.

## Phase 7: native functions

See [what changed afterwards](native_udfs_results.md#the-goals-of-m5-one-by-one). A commit after a pause now takes about 69 µs longer with a native function instead of 83. The goal of 50 is not met, and neither are those for one row and for the processor.

## Phase 9: filters that no index knows

**The cause.** Since [C3](statistics_results.md), a prepared join looks at the real values of its parameters before each execution, but only in indexes. For `a.id >= $1` with a key on `(space, id)`, no index has an answer. So the statement always expected a third of the table.

**Now it asks the sample of the table too.** The filter is compiled once for the sampled rows, at most 512, and tried with the real values before each execution. If far more or fewer rows match than usual, the statement gets a plan for that, as it does with an index. Medians in milliseconds, three turns:

| `plan-bench` | Before | Now |
| --- | --- | --- |
| The newest 70 tasks from `$1` on, joined to themselves | 2.9 to 4.8 | **1.2** |
| Orders `$1` of a rare country `$2` | 1.6 | **0.48** |
| A customer and its orders with a status, same plan as before | 0.12 to 0.13 | 0.11 to 0.13 |
| About 3,400 tasks from `$1` on, joined to themselves | 4.6 to 5.4 | 9.6 to 10.4, **slower** |

- **The last query got slower,** because the sample is wrong about it. It comes from 8 leaves of the table, and if none of them has the newest rows, no sampled row passes the filter. In a table of 100,000 tasks, 92 rows were expected for 20, 3,370 and 10,000 matches alike. So the rows are looked up, which takes twice as long as a hash join. The same happened before if the value was written in the query. This was open until [ST-15](statistics_estimates_results.md#phase-4-st-15-the-newest-rows): for a column that follows the order of the table, the values of each leaf and of the last one now tell how many rows are newer. 3,388 rows are expected for 3,370, and the query takes as long as a hash join. *An earlier version of this text blamed costs that are almost equal. That was wrong.*
- **The check itself has to be cheap.** The first version read the statistics of the table and compiled the filter before each execution. That took 0.03 to 0.35 ms, and was noticeable with fast queries.
- **A plan for a frequent customer now also depends on the status.** Before, [C3](statistics_results.md) kept parameters without an index unknown, so that the first execution did not decide for all later ones. Now each of them has its own plan, whichever comes first, and there are still at most four.
- **Checks:** 2,275 tests without a failure, 39 concurrency tests in release mode, and Clippy with and without tests.

## Phase 10: the real queries of FRT

Measured with FRT's own programs, built with fdb before this branch (`f0f6a3f`) and with the finished one. FRT's repository and its data were not touched.

**Its programs take the same time.** `app_times` and `store_times` with `live`, `rights`, `index`, `large`, `queries` and `change` showed no difference that stayed when they were repeated. For example, a change by key is in the view after 5.5 ms with both, of which 3.1 ms are the disk.

**Its queries,** in its store with 100,000 tasks in two spaces, as a restricted app with prepared statements. Medians in milliseconds, three turns:

| Query | Rows | Before | Now |
| --- | --- | --- | --- |
| The newest 20 tasks, joined to themselves | 20 | 5.7 to 5.9 | **1.8 to 2.1** |
| Tasks with many votes and their lists | 450 | 2.3 | 2.3 to 2.6, see below |
| One task by its key | 1 | 0.047 | 0.047 |
| Open tasks of a space, as in the template | 45,000 | 4.0 to 4.1 | 4.0 to 4.1 |
| Number of finished tasks, as in the template | 1 | 1.8 to 2.0 | 1.8 to 2.0 |
| All tasks of a space with their lists | 50,000 | 4.5 to 4.6 | 4.5 to 4.6 |
| Number of tasks in each list | 500 | 5.0 to 5.1 | 5.0 to 5.1 |
| Half of the tasks, joined to themselves | 50,000 | 21.7 to 22.4 | 21.1 to 23.1 |
| The six live queries of `store_times live` | 1 to 100 | 0.18 to 0.47 | 0.18 to 0.47 |

- **The newest tasks** were the query that [C3](statistics_results.md) had made slower, from 2.5 to 29 ms on another computer. Those numbers cannot be compared with these.
- **Tasks with many votes** first got slower, 2.6 to 3.1 ms. 48 rows were expected instead of 450, so their lists were looked up. Now a lookup must cost at most 0.8 of a hash join if only a sample knows the number of rows, because each unexpected row costs a lookup, but almost nothing in a hash join. This also holds for values that are written in the query.
- **Checks:** 2,276 tests without a failure, and Clippy with and without tests.
