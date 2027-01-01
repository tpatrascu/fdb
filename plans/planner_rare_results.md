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
