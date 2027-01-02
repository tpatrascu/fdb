# Order of the implementation: FI-51, planner and statistics

**Status:** written on 2026-12-30 for fdb `ae556d2`. The column "Done" says which steps are implemented.

Three plans belong together, and none can be finished without a part of another one. This document says in which order their steps come. What a step contains is in its plan.

| Plan | Contents | Specification |
| --- | --- | --- |
| [frt_improvements_9_plan.md](frt_improvements_9_plan.md) | FI-51: the right index for a table that is still empty | [FRT, part 9](../specs/frt_improvements_9.md) |
| [planner_plan.md](planner_plan.md) | Faster `UNION`, and one stage that chooses how to read and join | [Planner](../specs/planner.md), and ST-9 to ST-11 of the [statistics](../specs/statistics.md) |
| [statistics_plan.md](statistics_plan.md) | The statistics service, FI-52, and better estimates | [Statistics](../specs/statistics.md), and FI-52 of [FRT, part 9](../specs/frt_improvements_9.md) |

Two plans have parts A and B. So "planner B4" and "statistics B2" below name the plan too.

## Order

| # | Steps | What it brings | Needs | Done |
| --- | --- | --- | --- | --- |
| 1 | [FI-51](frt_improvements_9_plan.md) | Reads by a complete key are fast, also if they were prepared while the table was empty: 0.01 instead of 19.7 ms with 10,000 rows | – | [x] |
| 2 | [Statistics A1](statistics_plan.md#a1-ask-once-and-only-for-what-is-needed), [B1](statistics_plan.md#b1-a-plan-that-can-be-replaced), [B2](statistics_plan.md#b2-follow-the-indexes) | **Corrects a wrong result:** `SELECT DISTINCT` after a unique index was dropped. Prepared statements also use new indexes, and reads by key no longer take samples | – | [x] |
| 3 | [Planner A1 to A3](planner_plan.md#2-part-a-union-in-recursive-queries) | Large graph traversals: 64 starting nodes in 0.17 instead of 14.6 s in the trial | – | [x] |
| 4 | [Planner B1 to B6](planner_plan.md#3-part-b-one-stage-for-reading-and-joining) | Joins: from 6.2 to about 1.7 times the time of the best plan | 1 | [x] |
| 5 | [Statistics A2, A3](statistics_plan.md#a2-count-check-and-keep) | The service with its thread. Samples are kept, and statements hardly pause for them | 2 | [x] |
| 6 | [Statistics B3](statistics_plan.md#b3-follow-the-data) | Prepared statements on one table keep up with its growth | 2, 5 | [x] |
| 7 | [Statistics C1, C2](statistics_plan.md#c1-try-filters-on-sampled-rows) | Joins: to about 1.35 times the best plan. Prepared joins keep up as well | 4, 5, 6 | [x] |
| 8 | [Statistics C3](statistics_plan.md#c3-plans-for-frequent-and-rare-values) | Parameters with very different frequencies: to about 1.26 times | 7 | [x] |
| 9 | FRT: measure the joins of its apps, then remove [the workaround](../specs/frt_improvements_9.md#4-impact-on-frt) | FRT no longer has to prepare its statements again as its tables grow. Done in `16f2a78` of FRT, which needs an fdb with steps 5 to 7 in `main` | 7 | [x] |

The numbers come from trials and prototypes, and not from the finished steps.

## Why this order

- **What is wrong comes before what is slow.** So the correction in 2 comes before the faster `UNION`, which was planned as the first step at one time. The two do not depend on each other and can be swapped.
- **4 comes before 5 because it brings the most** and does not need the service.
- **7 must not come before 4.** Better estimates made queries slower in the trial as long as the method of a join was not chosen by cost: 7.7 instead of 6.2 times the best plan.
- **FRT's workaround stays until 7.** After 6, only statements on one table keep up by themselves.

## What can move

| Steps | Rule |
| --- | --- |
| 3 | At any time |
| 5 and 6 | Also before 4, if prepared statements are more urgent than joins |
| Planner B3 and B4 | One release. Better estimates alone, or a method by cost without the rows of views, make some joins slower |
| Statistics B2 before A2 | As in the table. B2 then adds `TableStatistics` with nothing but `index_epoch`, and A2 completes it |

## Where the plans touch the same code

| File | Steps | What to watch |
| --- | --- | --- |
| [access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) | 1, 4 | FI-51 changes the comparison in `pick_index`. Planner B4 calls that function and moves the costs to `opt/physical/`. The tests of FI-51 have to pass unchanged |
| [opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs) | 2, 4, 7 | Statistics A1 takes the columns out of `TableStats`. Planner B3 changes how joins are estimated, and C1 how filters are |
| [sql/stats.rs](../src/sql/stats.rs) | 2, 4, 5, 8 | `view_rows` of planner B3 is also remembered in `PlanAnswers` |
| [statement_plan.rs](../src/sql/statement_plan.rs) | 2, 4 | Statistics B1 renames `PreparedStatement`. Planner B5 changes how `UPDATE` and `DELETE` find an index |
| [recursive.rs](../crates/fdb-query/src/exec/pipeline/recursive.rs) | 2, 3 | Different functions |

## Known effects between the steps

- **From 2 to 7, a new index can make a prepared join slower.** The statement is then planned again with estimates that are not good enough yet. Today it would ignore the index. In a trial, such a new plan took 158 instead of 0.2 ms, though that was after growth and not after a new index. Step 4 reduces this to 3.5 ms, and step 7 to 0.2 ms.
- **Expected outputs with plans change twice,** in 4 and in 7. The specs list the tests that are known.
- **`plan-bench` exists from 4 on.** Steps 7 and 8 are measured with it, and the results of 4 are their basis.

## For each step

- Each step of a plan is a commit with its tests and documentation. The checks are in the plans.
- Results go to `frt_improvements_9_results.md`, `planner_results.md` and `statistics_results.md` in this folder.
- After a step, mark it in the table above, and correct the status in its spec.

## After these steps

The rest of the [planner spec](../specs/planner.md#5-implementation-and-tests) has plans of its own, and all of them are done: [steps 2 and 3](planner_access_paths_plan.md), [steps 4, 5, 6 and 8](planner_next_plan.md), and [step 7](planner_rare_plan.md).

Steps 6 to 10 of the [statistics spec](../specs/statistics.md#6-implementation-and-tests), five estimates that are still wrong, are [done](statistics_estimates_results.md), as [planned](statistics_estimates_plan.md): the queries in `plan-bench`, the size of a table after opening, the rows of `generate_series` and `unnest`, the newest rows, values that lie together, and the keys of views. The leaves of large tables were [counted better](statistics_estimates_results.md#after-phase-7-the-leaves-of-large-tables) afterwards. So were joins of large customers, [below a `LIMIT`](statistics_estimates_results.md#large-customers-joins-below-a-limit) and [with parameters](statistics_estimates_results.md#large-customers-filters-with-parameters).

## Not planned yet

- **PL-24, the order of joins in views.** It mattered because a lookup took about 80 µs. [Now it takes about 7](planner_next_results.md#phase-11-lookups-in-views), so the worst order costs a few milliseconds per change.
