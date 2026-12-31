# Plan: Several Ranges, and Rows in the Order of an Index

Implements steps 2 and 3 of [planner.md](../specs/planner.md#5-implementation-and-tests): PL-3, PL-4 and PL-5, then PL-2 with first rows and order, PL-6, PL-7 and PL-9. Results are in [planner_access_paths_results.md](planner_access_paths_results.md).

## Phases

One commit each. A phase is done when its own tests and [all checks](#checks) pass.

| Phase | Content | Done when |
| --- | --- | --- |
| **1** | Measure: `plan-bench` runs queries as written and by hand. More random queries | The table shows today's times, and the random queries pass on today's planner |
| **2** | PL-3: `IN`, `= ANY` and `OR` over one column. A hidden switch for single rules | An index reads up to 64 ranges, also for prepared statements, `UPDATE`, `DELETE` and new views |
| **3** | PL-5: `LIKE 'abc%'`, `IS NULL`, and comparisons of rows | Each condition of the spec becomes a range |
| **4** | PL-4: factor out common parts, then `OR` over several indexes | `customer = 777 OR created = 5000` reads two indexes |
| **5** | Read an index backwards, and merge several ranges | No row is missing or comes twice while other threads split and merge pages |
| **6** | PL-9: pass `LIMIT` down | Through `LEFT JOIN` and into `UNION ALL` |
| **7** | PL-2 and PL-6: the first rows in the order of an index | Chosen by cost, with a budget and a second plan |
| **8** | PL-7: `MIN`, `MAX` and `DISTINCT` | One entry for each value |
| **9** | Measure again, documentation, status of the spec | |

## Decisions

| | Question | Decision |
| --- | --- | --- |
| A1 | How are keys described? | One type, `IndexKeys`: for each leading column one value, a list, an array or `NULL`, then a range or the start of a text on the next column. The IR, the physical plan, estimates, prepared statements and the creation of views all use it |
| A2 | When do keys become ranges? | When the statement runs. Then they are sorted, and equal and overlapping ranges are joined, so no row comes twice |
| A3 | More than 64 ranges at run time, as with a long array in `$1` | Read the table, as today |
| A4 | Filters that an index can apply | They run before all others, whichever way the table is read. Otherwise an error of a later filter would depend on the index, and so on rows that a user cannot see. This already holds for comparisons, and now also for the new conditions |
| A5 | How does a sort stop early? | `TopKSink` learns how many of its keys the input is already sorted by. It ends its input once no later row can be better. This covers a complete and a partial order alike |
| A6 | How does the second best plan run? | It is a complete plan of its own inside the stage. It shares nothing with the first one, so nothing has to be undone |
| A7 | `MIN` and `MAX` | They become the first row in the order of `x`, below the aggregate. So they get the budget and the second plan too |
| A8 | `starts_with` | fdb has no such function. Only `LIKE` is covered |

## What must not change

- The circuits of views. All new rules run only where `enable_access_paths` is on, except that creating a view may use more indexes.
- `prepare_unoptimized` uses none of this.
- Each row is still read and checked, because an index entry is only a candidate.

## Checks

- `cargo fmt --all -- --check`
- `cargo clippy --locked --all-targets -- -D warnings`, and once without `--all-targets`
- `cargo test --locked --all-targets`
- After phases 5 and 7 also `cargo test --locked --release --test concurrency_tests`
