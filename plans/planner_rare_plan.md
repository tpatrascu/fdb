# Plan: Newest Rows, More Joins in the Order, Needed Groups, and Open Goals

Implements step 7 of [planner.md](../specs/planner.md#5-implementation-and-tests): PL-14, PL-11 and PL-10, in this order. Then it works on the goals that other plans left open. Results are in [planner_rare_results.md](planner_rare_results.md).

## Phases

One commit each. A phase is done when its own tests and [all checks](planner_access_paths_plan.md#checks) pass.

| Phase | Content | Done when |
| --- | --- | --- |
| **1** | Queries for the three rules in `plan-bench`, as written and by hand | The table shows today's times |
| **2** | PL-14: a window keeps only the first rows of each group if nobody needs the others | The newest order of each customer takes at most twice the time by hand |
| **3** | PL-11, first half: `LEFT JOIN`, `EXISTS` and `NOT EXISTS` take part in the order of joins | A filter on a later table reduces the rows before the left join |
| **4** | PL-11, second half: `EXISTS` and `IN (SELECT …)` start from the inside | It is chosen by cost, and customers with a failed order are looked up by key |
| **5** | PL-10: compute only the groups that a join needs | It is chosen by cost, and a few customers with their number of orders do not read all orders |
| **6** | Measure again, documentation, status of the spec | |
| **7** | Native functions: one row, 4,096 rows, and commits after a pause | The goals of M5 that [are not met](native_udfs_results.md#the-goals-of-m5-one-by-one) are met, or the results say what prevents it |
| **8** | FRT 7 and 8: what was [not shown](frt_improvements_8_plan.md) with 10 million rows, and the fuzz targets | Each open point has a measurement |
| **9** | The newest rows of a table joined to itself, which got slower with [C3](statistics_results.md) | Its cause is known, and removed if that is possible |
| **10** | The timing programs of FRT, with the fdb from before this plan and with this one | The results have both times, and everything that got slower has an explanation |

PL-10 comes last of the three, because the semi join that it adds is only cheap once it can start from the inside.

## Decisions

| | Question | Decision |
| --- | --- | --- |
| R1 | Where does the limit for each group live? | In `RelNode::Window`, as an expression that is evaluated when the statement runs. So `EXPLAIN LOGICAL` shows it, and `r <= $1` works too |
| R2 | Who removes the rows? | The sink of the window, before it sorts. The window and the filter above stay as they are. So the rule can only drop rows that the filter would drop, and the sink may stop doing it at any time |
| R3 | When does the sink stop? | If it finds no memory for it, or if most rows are the first ones of their group anyway |
| R4 | Which windows? | Those with only `ROW_NUMBER`, `RANK` and `DENSE_RANK`, and a filter on the `ROW_NUMBER`. These depend only on rows that come before |
| R5 | How do other joins enter the search for an order? | As a leaf that may only be joined as the right side, after all tables that its condition names |
| R6 | Which of them stay where they are? | `FULL`, `MARK`, `SINGLE` and `ASOF` joins. Also joins whose right side is used by a condition above, and all in a recursive step |
| R7 | What about errors? | All conditions of such a group of joins must be free of errors. Otherwise a condition could run on a row that another join removes |
| R8 | How does an `EXISTS` start from the inside? | It becomes an inner join with the distinct keys of the inside, and the outer table is looked up in an index |
| R9 | How are the groups of PL-10 found? | A semi join below the aggregate with the keys of the other side, which is computed once and read twice |
| R10 | Which of the rules apply to views? | None. They run only where `enable_access_paths` is on |

## What must not change

- The circuits of views.
- `prepare_unoptimized` uses none of this.
- No new plan evaluates a condition that can fail on a row that a user cannot see. Nothing crosses a `Boundary`.
- `valid_queries_give_the_same_rows_with_every_plan_and_as_views` and `reads_through_an_index_give_the_rows_of_a_scan` switch each new rule off once.
