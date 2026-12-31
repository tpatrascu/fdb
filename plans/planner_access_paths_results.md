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
