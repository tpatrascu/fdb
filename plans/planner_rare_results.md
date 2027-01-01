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
