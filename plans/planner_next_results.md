# Results: Faster Planning, Simpler Plans, and Limits in Recursions

For [planner_next_plan.md](planner_next_plan.md).

## Phase 1: two tests that failed now and then

| Test | Failed before | Cause | Failed after |
| --- | --- | --- | --- |
| `view_output_verifies_committed_extents…` | 15 of 69 runs of `recovery_tests`, under load | **An error in fdb.** While another process is started, the child has copies of all locks for a moment. Only the lock of the database directory was retried, but not the one of the folder for spill files. So opening a database could fail for no reason | 0 of 93 |
| `x7_four_cycles_and_four_cliques_with_multiway_join` | 54 of 1,682 runs | The branches of a `UNION ALL` name their columns differently. A spool on disk started a new file for each change, and the directories of these files took up to 53 of the 64 KiB that the statement may use | 0 of 329 |

## Phase 2: PL-20 and PL-21

Time to prepare a statement, medians of 1,500, three runs in turns:

| | Before | Now |
| --- | --- | --- |
| Read by key | 79 µs | 64 µs |
| Two conditions, one with an index | 264 µs | 76 µs |
| The newest 20 | 115 µs | 91 µs |
| Join of 2 tables | 393 µs | 185 µs |
| **Join of 5 tables** | 1,245 µs | **430 µs** |

The goal for the last one was 800 µs. All 56 queries of `plan-bench` keep their plan.

- **Most of it is none of the two rules.** A profile showed that 40 % of the time went into counting the different keys of indexes, which reads up to 8 leaves each time. These numbers are now kept with the table until its next edition, like its sample. Counting itself also decoded every key twice.
- **These times are of a build without test hooks.** Before, the timing program was an example, and Cargo builds examples with the hooks.

## Phase 3: recursive statements follow their tables

Prepared while the tables were empty, then executed with 100,000 nodes and 250,000 edges. Medians of 40:

| | Before | Now | A new statement |
| --- | --- | --- | --- |
| All nodes that can be reached | 66 ms | 68 ms | 66 ms |
| The same with their names | 112 ms | 112 ms | 110 ms |
| **Only over nodes of one kind** | **638 ms** | **0.08 ms** | 0.04 ms |
| From all nodes of one kind | 71 ms | 74 ms | 70 ms |

The exception was made when another plan could be worse than the first one. That is no longer so: since step 3 of the statistics, the steps of a recursion are planned with real numbers (PL-19), and a prepared statement now gets the plan that a new one would get.

Recursive statements still have no extra plans for unusual parameters. They choose between index and hash in each round anyway.

## Phase 4: PL-22

Medians, SQL text with one parameter that is another number each time:

| | Before | Now | Goal |
| --- | --- | --- | --- |
| Read by key | 100 µs | **8 µs** | nearly 8 |
| Rows with one value of an index | 109 µs | 9 µs | |
| Join of two tables for one key | 413 µs | 19 µs | |
| Text that never comes again | 105 µs | 92 µs | |

- **64 plans need about 0.4 MB** per session: 100 sessions with 64 different statements each, of four kinds.
- **`kept_plans_never_change_an_answer`** compares a session that keeps plans with one that does not, over 2,400 random steps: 39 changes by others (rows, indexes, tables with other columns under an old name, views, triggers, rights), temporary tables, settings and users. Rows and errors are always the same. Without the checks of prepared statements, it fails in the first round.
- **`execute_prepared` is not faster by this.** Its time for a read by key was 7.2 µs before phase 2 and is 7.5 now. The code that it runs is the same, so this is most likely where the compiler puts it.

## Phases 5 to 7: PL-8, PL-12 and PL-13

With 100,000 orders and 10,000 customers. Medians:

| | Before | Now |
| --- | --- | --- |
| Count the rows of a view with a `LEFT JOIN` | 1.51 ms | 0.49 ms |
| A sum for each status from the same view | 2.67 ms | 1.39 ms |
| One row of the view by its key | 0.015 ms | 0.008 ms |
| Orders by customer: key, name and country | 18.1 ms | 8.9 ms |
| The best ten customers with their names | 13.1 ms | 5.0 ms |
| Name in the `GROUP BY`, but only the key is selected | 17.3 ms | 5.0 ms |
| Two readers of a CTE, each with its own filter | 1.18 ms | 0.07 ms |
| Two readers that need all rows of a CTE | 1.22 ms | 1.27 ms |

- **More goes away than the specification asks for:** also subqueries in `SELECT` whose column nobody reads, because they become the same kind of join.
- **Only texts are fetched again.** Carrying numbers along costs less than the join. With few rows per group, texts are carried too.
- **Not every reader of a CTE gets a copy.** At first they all did, and a slow condition over the whole table took 2.6 ms instead of 1.4, because it ran twice.
- **CTEs with joins are still computed once.** The specification leaves them out too.
- **Random queries:** `reads_through_an_index_give_the_rows_of_a_scan` now also has views with joins that nobody needs, keys in `GROUP BY`, and CTEs with several readers. It found two mistakes in the first version of PL-8. It had to become stricter first: an invalid plan was only counted as an error, and is now a failure.

## Phase 8: PL-15

With 2,000 nodes and 10,000 edges. The view with all distances was too slow to measure before at this size, so its first number is from 300 nodes and 1,500 edges. Medians:

| | Before | Now |
| --- | --- | --- |
| Nodes within 2 steps of one node, from a view with all distances | (498 ms) | 0.26 ms |
| The same from a view with all walks of up to 3 steps | 745 ms | 0.21 ms |
| A subtree, from a view with all subtrees | 1.11 ms | 0.19 ms |
| Two levels of all subtrees | 1.10 ms | 0.56 ms |
| Nodes within 2 steps, own recursion with `USING KEY` | 5.28 ms | 0.27 ms |

- **Each rule has a proof in the head of `recursion.rs`.** `filters_in_recursions_give_the_same_rows` checks it with 8,000 random recursions, of which every third has another plan because of the rule: depths that shrink or start differently, rows that are replaced, keys that are `NULL`, and exclusions that miss a part of the key.
- **It found one mistake.** For `d = 2`, the first rows were filtered with `d = 2` instead of `d <= 2`.

## Phase 9: PL-16

The same data. The near node is one step away. For a node that is not near, the times stay as they were:

| | Before | Now |
| --- | --- | --- |
| Distance to a near node, own recursion with `USING KEY` | 5.33 ms | 0.11 ms |
| The same from a view with all distances | (488 ms) | 0.11 ms |
| Is a near node reachable: `SELECT … LIMIT 1` | 1.50 ms | 0.05 ms |
| The same with `EXISTS` | 1.52 ms | 0.06 ms |

- **The conditions are checked after each round,** on the new rows only. They stay above the recursion as well.
- **`filters_in_recursions_give_the_same_rows` compares both rules,** each with every second one of 12,000 recursions.
- **Depth limits also work in both directions now.** `CASE WHEN e.src = r.v THEN e.dst ELSE e.src END` counted as a key that could be `NULL`.

## Phase 10: PL-17

| | Before | Now |
| --- | --- | --- |
| Nodes within 2 steps in both directions, `ON e.src = r.v OR e.dst = r.v` | 3.06 ms | 0.39 ms |
| Edges at 20 nodes, the same condition in a plain join | 1.01 ms | 0.48 ms |
| 1,000 of 20,000 rows, `a.x = b.x OR a.x = b.y`, no index | 62.3 ms | 0.92 ms |
| 1,000 x 1,000 rows | 18.1 ms | 0.85 ms |
| 100 x 100 rows, still one join | 0.71 ms | 0.71 ms |

- **Few rows stay one join.** Two hash tables cost about 0.6 ms, as much as comparing 120,000 pairs.
- **The random queries split at every `OR`,** with the switch `OrJoinCost`, because their tables are small. 1,455 recursions and 355 other queries then had another plan, and the same rows.
- **Outer joins and `EXISTS` with `OR` stay as they are.** The specification only asks for inner joins.
