# Specification for a new physical planner

**Status:** proposed on 2026-12-30. Implemented are PL-18, except for `USING KEY`, PL-19, and the part of PL-1 that chooses the methods of joins, see the [results](../plans/planner_results.md). So are PL-3 to PL-7 and PL-9, and PL-2 for the first rows in the order of an index, see [their results](../plans/planner_access_paths_results.md). Steps 4, 5, 6 and 8 followed: PL-8, PL-12, PL-13, PL-15 to PL-17 and PL-20 to PL-23, see [the results of these](../plans/planner_next_results.md). Step 7 came last: PL-14, PL-11 and PL-10, see [its results](../plans/planner_rare_results.md). The order of joins is still found without paths. Only PL-24 is not implemented. A lookup now costs a tenth of what it did, so [the order of joins matters much less in views](../plans/planner_next_results.md#phase-11-lookups-in-views).
**Based on:** fdb `11bd956`. It is built together with [step 1 of the statistics spec](statistics.md#6-implementation-and-tests), and later steps use the rest of that spec and [FI-52](frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change).
**Scope:** a review of how fdb plans a query, and what to change so that queries in general get faster. Most of it is about ordinary queries on tables and views. Graph queries have [their own part](#34-graph-queries), and so have [materialized views](#36-materialized-views).
**About the numbers:** there is no prototype of the new planner. "By hand" means that the query was rewritten to do what the new planner should do, and both versions returned the same rows. So these are possible gains and not results of the new planner, see [appendix A](#appendix-a-trials).

## 1. Review of today's planner

### 1.1 How it works

| Phase | Code | What it does |
| --- | --- | --- |
| 1 and 2 | [decorrelate.rs](../crates/fdb-query/src/sql/opt/decorrelate.rs), [rewrite.rs](../crates/fdb-query/src/sql/opt/rewrite.rs) | Turns subqueries into joins, moves filters down, removes what is not needed. Repeats until nothing changes |
| 3 | [join_order.rs](../crates/fdb-query/src/sql/opt/join_order.rs), [wcoj.rs](../crates/fdb-query/src/sql/opt/wcoj.rs) | Order of the joins by cost, as if each one were a hash join. Joins in a cycle can become one multiway join |
| 4 | [access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) | Index or scan for each table, by cost |
| Lowering | [planner.rs](../crates/fdb-query/src/sql/planner.rs) | Turns the plan into pipelines. **Also decides how to join, and where a `LIMIT` stops a scan** |

### 1.2 What is good and stays

- **One plan format with checks.** Every column has one definition, and `validate` finds broken plans.
- **All subqueries become joins.** A count for each row of a small result takes 0.23 ms, and a version by hand 0.19.
- **Filters go far down,** through projections, groups, unions and joins, and to the other side of a join.
- **`Boundary` protects hidden rows.** A condition that can fail stays above the rights of a user.
- **Row estimates without `ANALYZE`,** from the live data.
- **Execution is ahead of the planner.** Hash joins filter the scan of the other side, recursion chooses between index and hash in each round, and everything can spill. Most queries below are slow because of the plan and not because of the operators.

### 1.3 What is missing

Milliseconds with 100,000 orders. "Statistics" is the prototype of [statistics.md](statistics.md) with ST-9 to ST-12:

| # | Finding | Example | Today | Statistics | By hand |
| --- | --- | --- | --- | --- | --- |
| R1 | **An index can only serve one range.** `IN`, `OR` and `LIKE 'x%'` read the whole table | `customer IN (777, 888, 999)` | 1.2 | 1.1 | 0.05 |
| | | `space IN (3, 4) AND state = 3` | 3.3 | 3.2 | 0.25 |
| | | `customer = 777 OR created = 5000` | 1.0 | 0.8 | 0.03 |
| R2 | **The planner does not know that an index is sorted.** Every `ORDER BY` reads and sorts everything | The newest 20 orders | 3.1 | 3.4 | 0.06 |
| | | `MAX(created)` | 0.9 | 0.8 | 0.02 |
| R3 | **`LIMIT` stops at a join and at `UNION ALL`** | The newest 20 rows of a view that joins customers | 188 | 7.5 | 0.09 |
| R4 | **A join that nobody needs is still executed** | Count the rows of the same view | 168 | 3.5 | 1.7 |
| R5 | **Subqueries with groups compute all groups** | Customers of a rare country with their number of orders | 37 | 4.8 | 0.18 |
| R6 | **`LEFT JOIN` and `EXISTS` have a fixed place** in the order of the joins | A `LEFT JOIN` written before a join that leaves few rows | 563 | 12.5 | 0.60 |
| R7 | **`GROUP BY` carries all columns along,** even if one of them is a key | `GROUP BY c.id, c.name, c.country` | 183 | 30 | 9.2 |
| R8 | **A CTE that is used twice is computed completely,** without the filters of its readers | Two customers from the same CTE | 0.7 | 1.9 | 0.04 |

Averages over the 28 queries that were rewritten: 20.6 times the best time today, 10.8 times with the statistics. **These queries were chosen because a gap was likely,** so the average says nothing about a typical app. It does show that better estimates alone do not close these gaps: the planner cannot choose a plan that it does not know.

**The cause is the architecture.** Four places make physical decisions, and none of them knows what the others will do:

- `access_path.rs` chooses an index without knowing that an `ORDER BY` or `LIMIT` follows.
- `join_order.rs` counts each join as a hash join over complete tables.
- `lower_join` chooses the method when the order can no longer be changed.
- `UPDATE` and `DELETE` have their own choice of an index in [statement_plan.rs](../src/sql/statement_plan.rs) (`dml_index_candidates`).

So `ORDER BY created DESC LIMIT 20` cannot be repaired in one of them. The choice of the index depends on the limit, the limit only helps if the rows come in the right order, and a join in between decides whether they still do.

### 1.4 The time for planning

Microseconds to prepare a statement:

| Statement | Total | Rewrites | Order of joins | Lowering | Without `validate` |
| --- | --- | --- | --- | --- | --- |
| Read by key | 93 | 33 | 7 | 3 | 77 |
| One row of a view with a join | 292 | 128 | 13 | 11 | 230 |
| Recursive query | 572 | 156 | 84 | 65 | 312 |
| Join of 3 tables | 396 | 169 | 69 | 18 | 310 |
| Join of 5 tables | 763 | 389 | 123 | 29 | 578 |
| Join of 10 tables | 2,209 | 1,360 | 328 | 73 | 1,690 |

- **The rewrites take the most time,** 27 to 62 %. They always run at least one more round to see that nothing changes, and each rule works out the columns of the whole plan again.
- **Checking the plan after each step takes 17 to 45 %,** in release builds too. That was a decision: a [review](../review/5035d3c/REPORT.md) (F-06) had found SQL that a debug build rejected and a release build accepted.
- **Without a prepared statement, planning is most of the work.** A read by key takes 0.11 ms as SQL text and 0.008 ms prepared.

## 2. Decisions

| # | Question | Decision |
| --- | --- | --- |
| D1 | Replace everything? | No. The logical rewrites stay and get new rules. Only the physical decisions move to one new place |
| D2 | Where | A stage between the rewrites and the lowering. It replaces phases 3 and 4, and the decisions in `lower_join` |
| D3 | How it searches | From the tables upwards, with a few candidates for each step ("paths"), as in System R, PostgreSQL and SQLite |
| D4 | How it hands over its decisions | In the plan itself, as `Scan` already does with `index_hint`. So `EXPLAIN LOGICAL` shows them, and `validate` can check them |
| D5 | What lowering decides | Nothing that depends on costs |
| D6 | When estimates are wrong | Risky plans get a budget while they run ([PL-6](#32-reading-tables)). Everything else relies on [statistics.md](statistics.md) and FI-52 |
| D7 | Views that are kept up to date | Not the new stage, because it makes reading a result once cheap, and not each change of it. They get [two rules of their own](#36-materialized-views). Until those are built, their circuits stay as they are |
| D8 | Settings and SQL | None, except a hidden one for tests that switches off single rules |

## 3. Requirements

### 3.1 The new stage

**PL-1. All physical decisions are made in one place.** A new module `sql/opt/physical/` gets the rewritten plan and decides for each node: how to read a table, the order, method and sides of joins, whether something has to be sorted, and where a `LIMIT` stops.

- **`UPDATE` and `DELETE` use the same code** for reading their table. `dml_index_candidates` is removed. Their rows keep a fixed order for `RETURNING`.
- **[ST-9](statistics.md#32-what-the-planner-does-with-it) becomes its first decision.** Then the choice of a join's method does not have to be written twice.
- **Without optimization** (`prepare_unoptimized`), the stage does not run. Lowering then uses scans, hash joins and sorts, and stays the reference for tests.

**PL-2. A path knows more than its cost.** Each path has:

| Property | Used for |
| --- | --- |
| Rows | As today |
| Cost of all rows, in microseconds | As in `AccessCost` and ST-9 |
| **Cost of the first `n` rows** | `LIMIT`, `EXISTS`, `MIN` and `MAX` |
| **Order of the rows** | `ORDER BY`, and groups that are already sorted |
| **Values it needs from outside** | An index that is looked up with values of another table, over more than one join |

- **A path is dropped if another one is at least as good in every property.** At most 8 stay per node, the cheapest first.
- **Only orders that somebody asks for count.** They are passed down from `ORDER BY`, `MIN` and `MAX`.
- **Up to 10 tables,** the order of the joins is found with the existing DPccp, now with paths instead of hash costs. Beyond that, the greedy search stays.

### 3.2 Reading tables

**PL-3. An index can read several ranges.** For `IN`, `= ANY` over a constant array, and `OR` over the same column.

- **Up to 64 ranges,** as when a view is filled (`MAX_SEED_IN_PROBES`). The code for that already exists in `extract_seed_index_plans`, and both should use it.
- **Values are sorted and duplicates removed when the statement runs,** because `IN ($1, $2)` can get the same value twice. So no row comes twice, and the rows are in the order of the index.
- **The next column can have a range as well:** `space IN (3, 4) AND state = 3` reads two ranges of `(space, state)`.
- **FRT adds `space IN (…)` to the queries of its users.** With one space that already becomes `=`. With two or more, no index is used for it.

**PL-4. `OR` over several indexes.** `customer = 777 OR created = 5000` reads both indexes, collects the row IDs, removes duplicates, and then reads the rows in the order of the table. It needs an index for every part of the `OR`.

- **Common parts are factored out first:** `(a AND b) OR (a AND c)` becomes `a AND (b OR c)`. This is a logical rule, and lets `a` use an index: 1.8 to 0.02 ms.

**PL-5. More conditions become ranges:**

| Condition | Range |
| --- | --- |
| `name LIKE 'abc%'`, `starts_with(name, 'abc')` | From `abc` to below `abd`. The condition itself is still checked. With a parameter, the range is worked out when the statement runs |
| `list IS NULL` | The index stores `NULL` last, so this is a normal range |
| `(created, id) < ($1, $2)` | From the start to `created <= $1`. The condition is still checked |

**PL-6. An index gives rows in its order, in both directions.**

- **No sort is needed** if the columns of the index, after those fixed by `=`, are those of the `ORDER BY`, all in the same direction. Forwards gives `ASC NULLS LAST`, and backwards `DESC NULLS FIRST`. Those are the defaults of SQL, so most queries fit.
- **Reading backwards is new.** `IndexRangeCursor` only goes forwards, and leaves only know the next one. But it starts from the root again for each block of keys, so it can look for the block before a key in the same way. The format of the pages stays.
- **If the index only has the first columns,** as for `ORDER BY created DESC, id DESC`, rows with the same `created` are sorted together. Reading stops after the group in which the limit is reached.
- **Several ranges are merged:** `space IN (3, 4) ORDER BY created DESC LIMIT 20` with an index on `(space, created)`.
- **It is chosen by cost.** To return `n` rows, about `n` / (share of the rows that pass the other filters) entries are read. For a complete result, scan and sort are usually cheaper, because an index fetches each row on its own.
- **A budget protects against wrong estimates.** This plan is bad if the 20 newest `failed` orders are all years old. So it may read only as many entries as the second best plan would cost. After that, its rows are thrown away and the second best plan runs. The worst case is about twice the time. Nothing has been returned before that, because at most `n` rows are kept.

**PL-7. `MIN`, `MAX` and `DISTINCT` jump in the index.**

- **`MIN(x)` and `MAX(x)`** without `GROUP BY` read one entry each, if an index has `x` after the columns fixed by `=`. Entries with `NULL` are skipped. The row still has to be read, because only it shows whether it is visible.
- **`SELECT DISTINCT status`** looks for the next larger value after each one, if there are few of them according to the index.

### 3.3 Rewriting queries

All rules here work on the logical plan. A rule that needs a unique index records it for the prepared statement, as [FI-52](frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change) requires.

**PL-8. Remove a `LEFT JOIN` that nobody needs.** If no column of the right side is used, and it has at most one row for each key (unique index, or groups over the key), the join changes nothing. **Views benefit the most,** because they usually join more than a single query needs. The join stays if its side calls a native or volatile function. A materialized view on the right side has no known key yet, so its join stays too. [ST-18](statistics.md#34-estimates-that-are-still-wrong) is to change that.

**PL-9. Pass `LIMIT` down.**

- **Through a `LEFT JOIN`,** if the `ORDER BY` only uses the left side and no filter follows the join. Each left row returns at least one row, so the first `n + offset` left rows are enough. That is true without a unique key too.
- **Into each branch of `UNION ALL`,** again with `n + offset`.
- **The outer `ORDER BY … LIMIT` stays,** because joins do not keep the order. It then sorts only a few rows.

**PL-10. Compute only the groups that are needed.** `customers JOIN (SELECT customer, COUNT(*) … GROUP BY customer)` with few customers: first a semi join of the orders with those customers, then the groups.

- Allowed if the columns of the join are columns of the `GROUP BY`, the `DISTINCT`, or the `PARTITION BY` of all window functions.
- It is chosen by cost, because it does not help if most groups are needed anyway.
- The few rows are then read twice, so they are computed once and kept, as for a CTE.

**PL-11. All joins take part in the order.**

- **An inner join moves below a `LEFT JOIN`** if its condition does not use the right side. The same for `SEMI` and `ANTI`.
- **`EXISTS` and `IN (SELECT …)` can start from the inside:** make its keys distinct, then look up the outer rows. It is worth it if the inside has few rows (0.71 to 0.35 ms).
- `FULL JOIN`, and conditions that accept `NULL` from the right side, keep their place.

**PL-12. Group by the key only.** If the `GROUP BY` contains a unique key of a table, the other columns of this table are not needed to form the groups. They are fetched afterwards, with a join over the key. In a second run with the statistics, the query took 20.6 ms. It took 17.5 with only the key in the `GROUP BY` and the texts still carried along, and 5.3 without the texts. So most of the time goes into carrying them.

**PL-13. Do not compute a CTE completely if its readers need little.** A CTE that only reads, filters and projects is inserted into each reader, as if it said `NOT MATERIALIZED`. `MATERIALIZED` stays respected, and so do volatile functions.

**PL-14. The newest row of each group.** `ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) … WHERE r = 1` only has to keep the best row of each group, instead of sorting everything (26.5 to at most 4.6 ms). The subquery form with `LIMIT 1` for each row leads to the same plan.

### 3.4 Graph queries

A trial with 20,000 nodes and 200,000 edges. Short paths from one node are already fast, 0.2 ms for 2 and 1.7 ms for 3 steps. These queries are slow:

| Milliseconds | Today | Statistics | By hand |
| --- | --- | --- | --- |
| The 10 best suggestions (friends of friends) | 2,038 | 0.3 | 0.3 |
| Nodes of a kind in 2 steps, 5 tables | 10.1 | 1.1 | 0.4 |
| Nodes within 2 steps, from a view with all distances | 75 | 58 | 0.4 |
| Distance to a near node, from the same view | 74 | 58 | 0.6 |
| Is a near node reachable? (`LIMIT 1`) | 88 | 66 | 0.5 |
| A subtree, from a view with all subtrees | 3.6 | 4.1 | 0.5 |
| 2 steps in both directions, `ON e.src = r.v OR e.dst = r.v` | 79 | 79 | 2.3 |
| Everything reachable from 16 nodes | 1,513 | | **94** |

The last line was measured with a changed operator, not by hand (PL-18). The first two are joins, and [statistics.md](statistics.md) solves them. The others need this:

**PL-15. Filters enter a recursion.**

- **A column that every step passes on unchanged,** such as the root of a subtree: the filter moves to the start of the recursion. Only for `UNION` and `UNION ALL`, and if each step reads the recursion once.
- **A limit on the depth ends the recursion.** If all starting rows have the same constant depth, and each step adds the same constant, then the depth is the number of the round. `d <= 2` outside then means: stop after 2 rounds.
- **With `USING KEY`, only if a row is never replaced,** that is, if the step excludes known keys with `NOT EXISTS`. Otherwise a later round could still change a row that is in the result.
- **Different starting depths are not allowed.** A node could then be reached first by a long path and be blocked for a short one, and the result would change.

**PL-16. A recursion stops when the answer is complete.** Today only a `LIMIT` directly on a `UNION ALL` does that ([REC-9](graph_reqs.md#410-rec-9-p2-early-termination-under-an-outer-limit)). In future also:

- with filters and calculations in between, for `UNION`, and for `EXISTS`;
- if the filter fixes the whole key of a `USING KEY` whose rows are never replaced. There is at most one such row, and it is final.

**PL-17. `OR` in a join becomes two joins,** the second one without the matches of the first. In a recursive step these are two branches, and each can use its index. Today all edges are copied, and compared with each row.

**PL-18. Recognise known rows faster.** This is about execution, but it brings the most for large traversals. `UNION` keeps each row that it has seen as bytes in one hash map with one lock, and sorts each batch before that. So 7 threads are no faster than one:

| Everything reachable from 16 nodes, 320,000 rows | 1 thread | 7 threads |
| --- | --- | --- |
| Today | 1,210 ms | 1,513 ms |
| Changed | 281 ms | 94 ms |

In `graph-bench` with 8,192 nodes and 131,072 edges, 64 starting nodes went from 14.6 to 0.17 s, and one from 41 to 13 ms.

- **One or two integer columns** are compared as numbers, without the encoding. Other rows stay encoded.
- **The set has 32 parts, each with its own lock.** For each batch, a thread takes one part after the other.
- **It counts its memory,** and changes to today's store, which can spill, before it becomes too large. The trial did not do that, so its numbers are a little too good.
- **The rows of a `USING KEY`** use the same store and should get the same parts. This was not tried.
- **Measure `recursive_lazy_build_threshold` again afterwards.** With 0.05, one round looks up single edges in the index, and one starting node takes 13 ms. With 0, it takes 7.

**PL-19. Joins inside a step start with the recursion.** With the statistics prototype, the planner joined edges and nodes before the recursion. It then could no longer look up single edges, and 3 steps over nodes of some kinds took 7.1 instead of 1.7 ms. So tables are only joined before the recursion if that is cheaper than looking up the rows of the first round. **This has to come together with ST-9.**

### 3.5 The time for planning

**PL-20. Check the plan twice instead of after each step,** before and after the optimizer, in all builds. `validate_each_pass` stays as a setting that the tests switch on. Debug and release builds still accept the same SQL, as F-06 demanded, because the default is the same for both.

**PL-21. Rewrite only what can change.** A rule runs again only if another one has changed the plan since its last run. The columns of a plan are worked out once per change.

**PL-22. Keep the plans of SQL text.** A session keeps the last 64 plans by the text of the statement, the types of its parameters, its user, and the settings that change plans. FI-52 then makes sure that a kept plan is still right, so it has to come first. A read by key as SQL text goes from 0.11 ms to nearly 0.008.

- Statements with values in their text only benefit if they repeat exactly. Values are not turned into parameters, because then the planner would no longer know them.

### 3.6 Materialized views

A query that reads a materialized view uses the new stage like any other. This part is about its circuit, which each commit runs. Today circuits get the logical rewrites and an order of the joins, for which every table counts as 1,000 rows. So the order partly depends on how the query is written.

**The order matters for some views, but real sizes alone do not help.** Five views over `orders`, `items`, `products` and `customers` were built with several orders of the joins:

| | Time for one changed product | State | Creating it |
| --- | --- | --- | --- |
| All rows, `FROM orders …` as today | 1.0 ms | 37 MB | 4.7 s |
| **The same view, written as `FROM customers …`** | **26 ms** | 38 MB | 4.7 s |
| The same with the real sizes of the tables | 24 ms | 28 MB | 4.0 s |
| The same with the rule of PL-24, by hand | 0.6 ms | 31 MB | 4.3 s |
| `done` orders of a rare country, as today | 0.15 ms | 16 MB | 2.9 s |
| The same with the rule of PL-24, by hand | 0.25 ms | 7 MB | 0.5 s |

One product is in 150 items. If products are joined first, each change of one looks up 150 rows in every further join. Real sizes prefer that order, because it is good for reading everything once.

**PL-23. Remove an unused `LEFT JOIN` from views too.** This is PL-8, but the proof may only use the query itself, such as `GROUP BY` over the key. An index can be dropped while the view lives on. `CatalogStats` returns no indexes, so this is already ensured. In the trial, a view with an unused join to a sum took 2.6 s to create instead of 0.04, kept 5.9 MB instead of 0.9, and a changed order took 0.5 ms instead of 0.15.

**PL-24. Choose the order by the cost of a change.**

1. **For each order, count the rows that one changed row of each table has to look up** on its way through the joins. A changed row counts with the share that passes the filters of its table. All tables count the same, because nobody knows which one changes most.
2. **Of all orders with at most twice the lowest sum, take the one with the smallest state.** That is the sum of the rows on both sides of each join.

- **How many rows match a changed one** comes from the rows and distinct values when the view is created. If a table is still empty, a complete unique key matches 1 row, and any other key counts as 10.
- **The order is stored with the definition of a durable view,** in its `ViewCatalogEntry`. After a restart it is used and not chosen again. So the circuit fits the saved state, whatever the tables contain by then. This changes the format of the catalog.
- **In-memory views and views without a database** choose it when they are created, and store nothing. `fdb-query` alone has no sizes and uses the unique keys.
- **The order never changes while a view lives.** A view that was created over empty tables keeps the order from the unique keys. To choose again, create it again.
- **Correctness must not depend on it.** Unique indexes only serve for estimates here, never to leave out a join or a `DISTINCT`.
- **`EXPLAIN DBSP` shows** the order and the estimated rows for each table.

Worked out by hand, this rule picks the order with the smallest state for all five views. Of the four orders that were compared for this, its commits are the fastest for three views, and at most 0.6 ms slower for the other two. It has not been built.

**First find out why a lookup costs so much.** 150 changed rows took 23 ms in two joins, about 80 µs each. If looking up a whole batch can be made much faster, wrong orders matter less, and PL-24 may no longer be worth its effort.

### 3.7 What must not change

- **Rows, and errors that depend on hidden rows.** Only conditions that cannot fail pass a `Boundary`, in the new rules as in the old ones. A plan may read fewer rows than today, so an error in a row that is not needed can disappear, but none may appear.
- **The [order of rows](../docs/EXECUTION.md#ordering-guarantees).** What is unspecified today may change.
- **The result does not depend on the number of threads** ([ENG-11](graph_reqs.md#811-eng-11-p0-determinism-contract)).
- **Transactions.** An index entry is only a candidate. Each row is still read and checked, also for `MAX` and `DISTINCT`.

## 4. Cost and benefit

**Best for FRT:** PL-3 and PL-6 (lists sorted by time, and rights over several spaces) and PL-8 and PL-9 (views). They are also the most independent of estimates.

| Cost | Estimate |
| --- | --- |
| Planning with paths | Not measured. The order of the joins takes 4 to 15 % of the time today, but 40 % for 10 tables that are all joined to the same one. PL-20 alone should save about 20 %. The goal is in [section 5](#5-implementation-and-tests) |
| Code | The new stage takes over `join_order.rs`, `access_path.rs`, the decisions of `lower_join`, and the choice of an index for `UPDATE` and `DELETE`. Together with the new rules, this is the largest change to the planner since it was written |
| Risk | More plans per query mean more plans that can be wrong. So each step comes with its random tests |
| Memory | The set of PL-18 should need less than today's map. 64 plans per session have to be counted |

## 5. Implementation and tests

The steps are in the order of their benefit for the effort. Each one is useful alone. **PL-18 of step 5 comes first of all,** because it is small and depends on nothing. [An implementation plan](../plans/planner_plan.md) covers it and step 1, [a second one](../plans/planner_access_paths_plan.md) steps 2 and 3, and [a third one](../plans/planner_next_plan.md) steps 4, 5, 6 and 8. [The last one](../plans/planner_rare_plan.md) covers step 7. [The order of all plans](../plans/implementation_order.md) puts two corrections before it that do not belong to this spec.

| Step | Content | Why here |
| --- | --- | --- |
| 1 | PL-1 for joins and scans, together with step 1 of [statistics.md](statistics.md#6-implementation-and-tests) (ST-9 to ST-11), PL-19 | The largest gain for joins, and the basis for the rest |
| 2 | PL-3, PL-4, PL-5 | Independent of joins, and needed most often |
| 3 | PL-2 with first rows and order, PL-6, PL-7, PL-9 | `ORDER BY … LIMIT`, 23 to 57 times faster in the trial, and far more for views |
| 4 | PL-8, PL-12, PL-13 | Small rules |
| 5 | PL-18, then PL-15 to PL-17 | Graph queries. PL-18 depends on nothing and can come at any time |
| 6 | PL-20, PL-21, then PL-22 after FI-52 | Planning time |
| 7 | PL-10, PL-11, PL-14 | More work for rarer queries |
| 8 | PL-23 with PL-8 of step 4. Then the cost of a lookup, then PL-24 | Materialized views. Independent of the other steps, except for PL-8 |

**`plan-bench`,** which comes with the statistics, gets the queries of this trial, as written and by hand. `graph-bench` gets the ones of section 3.4.

**Done when**

- in `plan-bench`, each query that a finished step covers takes at most twice as long as its version by hand, unless it is below 0.1 ms, and no other query is more than 1.5 times slower than before;
- preparing a read by key takes no longer than today, and a join of 5 tables at most 0.8 ms;
- the random queries in [random_sql_tests.rs](../tests/random_sql_tests.rs) also have `IN`, `OR`, `LIKE`, `IS NULL`, `ORDER BY` with `LIMIT` and `OFFSET`, `LEFT JOIN` on keys, and subqueries with groups. They return the rows of `prepare_unoptimized`, with each new rule switched off once;
- an index is read backwards while other threads insert, delete, split and merge pages. No row is missing or comes twice, and `concurrency_tests` pass in release mode;
- `ORDER BY` through an index matches the sort for all types, `NULL`, `NaN`, `-0.0`, and text with zero bytes;
- the 20 newest rows with a condition that only the oldest rows fulfil take at most 2.5 times as long as a scan with a sort;
- a prepared `IN ($1, $2)` with equal values, `NULL`, and values of another type returns the right rows;
- for a user with rights, no new plan evaluates a condition that can fail on a hidden row. The tests for `Boundary` get a case for each rule of 3.3;
- a prepared statement whose plan left out a join is planned again after the unique index is dropped;
- recursions with different starting depths, with steps of different sizes, and with rows that are replaced return the same rows with and without PL-15 and PL-16;
- `UNION` returns the same rows with 1 and 7 threads, with little memory, and with `NULL`;
- until step 8, the circuits of all views are the same as before, step by step;
- after it, a view gives the same rows with each order of its joins, after random changes to all tables and after a restart. The five views above get an order with at most twice the time per change of the best one, however their `FROM` is written;
- a durable view keeps its order after a restart, also if its tables have grown a thousandfold or a unique index was dropped.

**Documentation:** [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md) (phases, new stage), [INDEXES.md](../docs/INDEXES.md#82-predicates-that-do-not-use-a-secondary-index) (most of its section 8.2 no longer applies), [EXECUTION.md](../docs/EXECUTION.md) (order, recursion), `CONFIGURATION.md`, and an entry in `tests/layer_tests.rs` for each new file.

## 6. Not part of this

**Tried, without a gain**

| Idea | Result |
| --- | --- |
| Group before a join to have fewer rows | 4.4 ms without, 6.5 ms with it, once the join has the right method. Only PL-12 remains |
| Remove duplicates between the steps of a path | 5.7 and 5.8 ms for 4 steps |
| Evaluate cheap filters first | 0.87 and 0.90 ms |

**Left for later**

| Idea | Why not now |
| --- | --- |
| Turn a recursion around if its end is known and not its start | 5.3 to 0.15 ms for the path from a node to its root, through a view with all paths. The proof that both directions are equal is hard, and the query can be written the other way round |
| Results from the index alone | The index does not know whether a row is visible. This needs a mark for pages that everybody can see, which every write would have to maintain |
| Sort by the primary key without sorting | An index fetches each row on its own, which is slower than sorting for a complete result. With `LIMIT`, PL-6 covers it |
| Read an index with several threads | Useful for large ranges, but those are read by a scan today |
| Joins that change their method while they run | See [statistics.md](statistics.md#5-not-part-of-this) |

**Alternatives that were not chosen**

| Alternative | Why not |
| --- | --- |
| Add each missing case where it fits today | `ORDER BY … LIMIT` would need the same knowledge in three places. The choice of an index already exists twice |
| An optimizer that keeps all alternatives in one structure (Cascades) | It can find plans that depend on rewrites and costs at the same time. But all rules would have to be written again, and it plans more slowly, which matters if a query takes 0.01 ms. Most rewrites here are always right, and the others (PL-10, PL-11) can be compared as paths |
| Hints in SQL | The user would have to know what the planner should. FRT's users write queries without seeing plans |

## Appendix A: Trials

Made on 2026-12-30 on a virtual machine with 7 processors and a local ext4 disk. Release build with 256 code units and without LTO. All data fitted into the buffer pool. The programs are not part of the repository.

- **Ordinary queries:** 32 on 20,000 customers, 100,000 orders, 300,000 items and 100,000 tasks, with indexes on the columns used. 30 of them had a version by hand. Medians. The averages in 1.3 are geometric and leave out two versions that were not comparable: `DISTINCT` with its values written down, and a sort that was left out.
- **By hand means different things.** `IN` became `UNION ALL`, and unused joins were removed. For the newest rows, `MAX` and paging, the version by hand contains a limit such as `created > 99980`. It shows what reading a few rows costs, and not what finding them backwards in the index will cost.
- **Graph queries:** 23 on 20,000 nodes and 200,000 edges with very different numbers of edges per node, and a tree of 20,000 parts. "By hand" has the depth or the start written into the recursion.
- **The set of PL-18** was built into the operator, for one or two integers without `NULL`, and without counting its memory. Medians of 3, and single runs of `graph-bench` (scale 13, 16 edges per node). Results had the same number of rows. The other queries of `graph-bench` changed by up to 17 % in both directions, except for `w12`, which went from 142 to 86 ms.
- **Planning time:** medians of 60, with timers between the phases. "Without `validate`" leaves out the two checks that PL-20 keeps as well, so slightly less is saved.
- **Materialized views:** five views over 4,000 customers, 20,000 orders, 60,000 items and 400 products, each with up to eight orders of its joins. Medians of 40 commits that each update one row. The same commit takes about 0.1 ms without a view. `sync_on_commit` was off. Up to four views were measured at the same time, so differences of some tenths of a millisecond mean nothing. The lookups per change and the state for PL-24 were worked out by hand from the sizes of the tables. An early estimate that uses only the definition, where a join never multiplies rows, fixed the second view and made the first one slow (27 ms).
- **PL-12** was measured again with the statistics prototype in a later run, therefore 20.6 and not 30 ms. The version by hand in 1.3 groups the orders before the join.

**Not measured:** the new stage itself, PL-24 as code, views that were created over empty tables, reading an index backwards, the budget of PL-6, a cold disk, wide rows, and tables larger than the buffer pool. No tests of the repository were run, because no code of it was changed.
