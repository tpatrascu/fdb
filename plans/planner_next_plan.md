# Plan: Faster Planning, Simpler Plans, and Limits in Recursions

Implements steps 6, 4, 5 and 8 of [planner.md](../specs/planner.md#5-implementation-and-tests), in this order. Results are in [planner_next_results.md](planner_next_results.md).

## Phases

One commit each. A phase is done when its own tests and [all checks](planner_access_paths_plan.md#checks) pass.

| Phase | Content | Done when |
| --- | --- | --- |
| **1** | Two tests that failed now and then | Hundreds of repeats pass, and the cause is known |
| **2** | PL-20 and PL-21: check the plan twice, and only work out what has changed | A join of 5 tables is prepared in at most 0.8 ms |
| **3** | Prepared recursive statements follow their tables | As good as a new statement after each growth |
| **4** | PL-22: a session keeps the plans of SQL text | A read by key as text takes about as long as a prepared one |
| **5** | PL-8: remove unused `LEFT JOIN`s from queries | |
| **6** | PL-12: group by the key only | |
| **7** | PL-13: a CTE that only reads, filters and projects becomes part of each reader | |
| **8** | PL-15: filters and limits on the depth enter a recursion | |
| **9** | PL-16: a recursion stops when the answer is complete | |
| **10** | PL-17: `OR` in a join becomes two joins | |
| **11** | Why does a lookup in the join of a view take 80 µs? | The cause is known, and removed if that is possible |
| **12** | PL-23, and PL-24 if phase 11 leaves a reason for it | |
| **13** | Measure again, documentation, status of the spec | |

Phase 3 comes before phase 4, because a kept plan that ignores its tables would be worse than today, where each text is planned again.

## Decisions

| | Question | Decision |
| --- | --- | --- |
| N1 | How do tests get the check after each pass? | From the feature `test-hooks`, which only builds of tests have. So no test has to ask for it. Tests are stricter than what users get, never the other way round |
| N2 | When does a rewrite run again? | After any change since it last found nothing. Its own changes count too, unless one run does everything at once. Tests check at the end of phase 2 of the optimizer that nothing is left to do |
| N3 | When is a kept plan used for SQL text? | If it passes everything that a prepared statement is checked for. Any doubt means planning again, never an error |
| N4 | `execute_params` plans for its values. Which others may use that plan? | Those that match about as many entries of the same indexes. If anything else was estimated from the values, only the same ones |
| N5 | What is not kept? | Long texts, everything but reading and changing rows, and plans with native functions |
| N6 | When may a `LEFT JOIN` go? | If each left row comes out exactly once. The index that proves this is checked again when a statement is executed, as for `DISTINCT` |
| N7 | When are group columns fetched again? | If they have variable length, no aggregate reads them, and a group has at least 4 rows |
| N8 | Which readers of a CTE get a copy? | Those that may need fewer rows. The others share one result |
| N9 | May a filter enter a recursion with `USING KEY` at the start? | Yes, contrary to the specification, if the column is part of the key and a step only looks at rows with the same value. Then each value has a recursion of its own. Without this, a view with all distances would stay slow |
| N10 | Must all rows start at the same depth? | Only with `USING KEY`. With `UNION` and `UNION ALL`, a row that is too deep only leads to deeper ones, whatever the start was |
| N11 | When is a row of `USING KEY` final? | If every step excludes known keys over the whole key. Then `LIMIT` and `EXISTS` end it early too, not only a filter on the key |
| N12 | Which keys can a filter fix? | Integers, texts, timestamps and `BOOL`, compared with a value of the same type. Two different keys can be equal as floating-point numbers |
| N13 | Where do the joins for an `OR` go in a recursion? | With `USING KEY`, a `UNION ALL` within the step. With `UNION` and `UNION ALL`, each becomes a step, because a step that reads the new rows twice would mean something else there |
| N14 | When is `OR` split? | If the joins are cheaper than comparing all pairs, with 0.005 µs per pair, and all conditions are free of errors. In a recursion, the new rows of a round count ten times |
| N15 | How do lookups in views get faster? | One cursor for all keys of a step instead of a new iterator for each, joined rows that are passed on together, and blocks of at most 128 KiB instead of 4,096 rows |
| N16 | Is PL-24 still built? | No. The specification makes it depend on the cost of a lookup, and that fell from about 80 to about 7 µs. See the [results](planner_next_results.md#phase-11-lookups-in-views) |
| N17 | Which of the new rules apply to views? | Only the one for unused joins, as the specification says. Without indexes in their statistics, only the query itself can prove a key |

## What must not change

As in the [last plan](planner_access_paths_plan.md#what-must-not-change). Until phase 12, the plans of views stay as they are. From then on, only unused joins disappear from them.
