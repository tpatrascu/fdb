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
