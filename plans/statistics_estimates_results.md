# Results: Five Estimates of the Planner That Are Still Wrong

For [statistics_estimates_plan.md](statistics_estimates_plan.md).

## Phase 1: `plan-bench` shows the errors

`plan-bench` with 100,000 orders on 2027-01-02, one turn, medians in milliseconds. The code of the database is that of `07f7992`. The virtual machine has 16 processors and an ext4 disk.

| Query | Rows, expected and real | Chosen | Best | Ratio | For |
| --- | --- | --- | --- | --- | --- |
| The newest 0.3 % of the events with their sessions | 275 and about 900 | 2.9 | 1.9 | 1.5 | ST-15 |
| The newest 3 % | 275 and about 9,000 | 22.0 | 2.8 | **7.8** | ST-15 |
| The newest 12 % | 275 and about 36,000 | 64.9 | 2.7 | **24** | ST-15 |
| The newest 3 % from `$1` on | 275 and about 9,000 | 20.6 | 2.8 | **7.4** | ST-15 |
| 3,000 tasks from `$1` on, joined to themselves | 73 and about 3,400 | 7.1 | 4.9 | 1.4 | ST-15 |
| 40,000 numbers with their events | 100 and 40,000 | 91.0 | 2.8 | **33** | ST-16 |
| Sessions with their number of events | 1,104 and 75,000 | 161 | 9.4 | **17** | ST-17 |
| Customers with a view that nobody needs | | 5.2 | 0.26 | **20** | ST-18 |
| The key of a view, each once | | 8.6 | 4.6 | 1.9 | ST-18 |
| Customers of a rare country, a view and their items | | 13.6 | 9.8 | 1.4 | ST-18 |

For the first seven, "best" is the fastest of the forced methods. For the last three, it is the version by hand.

**The size after opening** (ST-19), as the planner sees it:

| Table | Estimated | Real |
| --- | --- | --- |
| `customers` | 9,396 | 20,000 |
| `products` | 1,518 | 2,000 |
| `orders` | 62,169 | 100,000 |
| `items` | 281,450 | 300,000 |
| `lists` | 3,795 | 5,000 |
| `tasks` | 74,880 | 100,000 |
| `events` | 281,285 | 300,000 |
| `sessions` | 193,617 | 300,000 |

**All 45 queries of the first table** take 1.56 times as long as the best plan on average. The 38 that were there before take 1.16 times as long, and the 7 others 7.8 times.

### The forced columns were not forced

The suspicion of the plan was right. If the parameters match far more or fewer rows than usual, the first execution plans again, and by then the method was set back. All four columns then showed the plan that the planner chooses, with a ratio of 1.00. Now each method is also set for the first execution:

| Query | Chosen | Hash join | Look up left | Look up right | Ratio before | Now |
| --- | --- | --- | --- | --- | --- | --- |
| 20 items of a large customer | 1.4 | 1.4 | 0.48 | 11.6 | 1.00 | **2.95** |
| Items of a large customer | 2.8 | 2.6 | 7.5 | 747 | 1.01 | 1.07 |
| Orders `$1` of a rare country `$2` | 0.57 | 1.5 | 0.53 | 225 | 1.00 | 1.07 |

- **"20 items of a large customer" is a slow plan that nobody saw.** None of ST-15 to ST-19 is about it, and its cause was not examined. The same is true for "orders of a large customer" with 2.5 times.
- **The average of 1.11 in the [spec](../specs/statistics.md#34-estimates-that-are-still-wrong)** was a little too good for that reason.

### Different from the plan

- **The events are joined with `sessions`, not with the customers,** and that table has 300,000 rows instead of 75,000. Three of four sessions have no event. With the smaller tables, the planner chose the right plan in spite of its wrong estimate, because it expected both plans to cost about the same: 1,268 for looking up 275 customers, and 1,463 for the hash join.
- **The newest 3 % with a parameter** is in the first table as well. By hand, with `s.id + 0` as the key, the hash join took 8.1 ms instead of 2.9.
- **The query with `spent`** also joins the items. Without them, the ratio was 0.99, because reading the view takes most of the time.
- **`--explain`** prints the plans for the given parameters, if an execution made some.
- **The benchmark needs more disk,** up to 679 MiB. It announced 390 and announces 781 now. The whole run took 93 seconds.

### Checks

2,293 tests without a failure, Clippy with and without tests, and `cargo fmt`. Only `plan-bench` has changed, and no code of the database.

## Phase 2: ST-19, the size after opening

**The first sample now sets the rows per leaf,** if nothing has measured them. A plan that needs the sample takes it before it asks for the size. What the first statement expects after opening:

| Table | Guess before | Now | Real |
| --- | --- | --- | --- |
| `customers`, 100,000 orders | 9,396 | 18,923 | 20,000 |
| `orders` | 62,169 | 95,893 | 100,000 |
| `sessions`, 333,334 orders | 669,630 | 998,368 | 1,000,002 |

So the goal of a factor of 1.25 for 1,000,000 rows is met for this table. [Phase 7](#the-size-of-a-large-table-can-still-be-wrong-by-a-third) found another one for which it was not, until [the leaves were counted better](#after-phase-7-the-leaves-of-large-tables). This leads to no new edition, because the rows of the last edition are corrected as well. Without that, a table like `customers` would look as if it had doubled.

**`plan-bench` before and after,** one turn each:

- **One query got faster:** the version by hand of "all customers with their newest order" takes 19.8 instead of 49.8 ms.
- **No other query as written** got another plan, except that one, which takes 35.3 instead of 33.7 ms. Three others took less time with the same plan, and none took more than 1.3 times as long.
- **Preparing** takes 0.27 ms in the middle, as before.
- **The errors of ST-15 to ST-18 are as large as before.** They do not come from the size.

**What stays a guess:** the size for statements that need no sample, and for a table of which all sampled leaves have no rows left.

**Tests:** three new ones in [src/db/tests/statistics.rs](../src/db/tests/statistics.rs), and one in [opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs) for the order of the questions. With each of five parts switched off, one of the first three fails.

**Different from the plan:** the new method is called `learn_size` and not `before_size`. Recursive queries use it too, because they choose again in each round while they run. And the plan said that no test checks that reads by key take no sample after opening. There is one, and it passes unchanged.

**Checks:** all 2,297 tests pass, with 14 ignored, and so do the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

## Phase 3: ST-16, `generate_series` and `unnest`

**The planner now calculates the rows** if all arguments are constants or parameters, with the code that the execution uses. `plan-bench` before and after, one turn each:

| | Before | Now | Hash join |
| --- | --- | --- | --- |
| Expected rows of `generate_series(1, 40000)` | 100 | 40,000 | |
| 40,000 numbers with their events | 92.3 ms | 2.6 ms | 2.5 ms |
| Average over the 45 queries of the first table, compared with the best plan | 1.58 | 1.46 | |
| Preparing, in the middle | 0.37 ms | 0.30 ms | |

- **The goal was at most twice the time of the hash join.** The planner now chooses that join.
- **No other query got another plan.** "Sent orders (2 %) with customers" took 2.5 instead of 1.8 ms, which was chance: in three more turns each, both versions took between 1.8 and 2.3 ms.
- **Parameters:** a prepared `generate_series(1, $1)` or `unnest($1)` in a join gets another plan for many rows, and a plan that is kept for SQL text is only used for about as many.

**What stays at 100 and 4:** arguments with columns, `random()` or a native function, arguments with an error, and all circuits of views.

**Tests:** two for the calculation in [table_func.rs](../crates/fdb-query/src/exec/pipeline/table_func.rs), and one each in [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs), [prepared_statement_tests.rs](../tests/prepared_statement_tests.rs) and [kept_plan_tests.rs](../tests/kept_plan_tests.rs). With each of four parts switched off, and with the rows calculated for circuits too, one of the last three fails.

**Different from the plan:** the variants of a prepared statement use `ProbeOf::TableFunc`, for both functions. The length of an array in a parameter is read without copying it, because that happens before each execution.

**Checks:** 2,301 of 2,302 tests passed in the full run, with 14 ignored, and so did the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

**The one that failed shows an older error.** `an_upsert_writes_the_right_columns_while_one_is_added` fails now and then, also without this phase: 1 of 90 times before it, and 1 of 97 times with it. `TableTarget::new` in [user_dml.rs](../src/sql/statement/user_dml.rs) reads the columns of the table twice. If `ALTER TABLE ... ADD COLUMN` came in between, an upsert of the host stored the value of the column to the left of each `EXCLUDED` column. That was fixed right after this phase: the table is bound again until both reads have the same version, and a test adds a column exactly in between.

## Phase 4: ST-15, the newest rows

**The planner now knows how many rows are behind a value** if a column rises with the rows of the table. `plan-bench` before and after, one turn each:

| Query | Expected before | Expected now | Real | Before | Now | Hash join |
| --- | --- | --- | --- | --- | --- | --- |
| The newest 0.3 % of the events with their sessions | 293 | 956 | about 900 | 3.0 ms | 2.7 ms | 1.6 ms |
| The newest 3 % | 293 | 9,052 | about 9,000 | 20.3 ms | 2.3 ms | 2.4 ms |
| The newest 12 % | 293 | 36,048 | about 36,000 | 64.6 ms | 3.2 ms | 3.2 ms |
| The newest 3 %, from `$1` on | 293 | 9,052 | about 9,000 | 20.3 ms | 2.3 ms | 2.2 ms |
| 3,000 tasks from `$1` on, joined to themselves | 95 | 3,388 | 3,370 | 6.6 ms | 4.0 ms | 4.1 ms |

- **The goal was a factor of 2,** as a literal and as a parameter. The estimates are within 7 %.
- **No other query got another plan.** The average over the 45 queries of the first table, compared with the best plan, went from 1.43 to 1.21.
- **Preparing** takes 0.29 ms in the middle, and 0.36 ms before. The difference is chance.

**What stays:**

- **The newest 0.3 % still take 1.7 times as long as the hash join,** although their number is right. The costs say that 956 lookups are cheaper than reading 300,000 sessions. That is a question of the constants, and not of this estimate.
- **Few rows on the last leaf make the estimate less exact** if the values are out of order. In the simulation with up to 2,000 places and 3 rows on that leaf, the newest 700 rows counted as 103 to 1,472 in 12 tries, and as 746 on average.

**Tests:** four in [row_order.rs](../crates/fdb-query/src/sql/opt/row_order.rs) and [sample.rs](../crates/fdb-query/src/sql/opt/sample.rs), and one each in [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs) and [prepared_statement_tests.rs](../tests/prepared_statement_tests.rs). The test of the size after opening is stricter than before. With each of ten parts switched off, at least one of these fails.

**Different from the plan:**

- [layer_tests.rs](../tests/layer_tests.rs) needs no entry, because it lists the whole folder.
- At most 64 columns of a table have an order. That limits the memory for tables with very many columns.
- The value can also be calculated, as in `at > $1 - 1000`. Such a filter had a fixed share before.

**Checks:** all 2,309 tests pass, with 14 ignored, and so do the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

## Phase 5: ST-17, values that lie together

**The planner now scales up values that were seen several times on a single leaf.** `plan-bench` before and after, one turn each:

| | Before | Now | Hash join |
| --- | --- | --- | --- |
| Expected sessions in "sessions with their number of events" | 1,105 | 74,986 of 75,000 | |
| Time of that query | 154 ms | 9.3 ms | 9.3 ms |
| Average over the 45 queries of the first table, compared with the best plan | 1.23 | 1.14 | |
| Preparing, in the middle | 0.35 ms | 0.30 ms | |

- **No other query got another plan,** although this phase was expected to change the most.
- **The goal was to be within a tenth of the simulation.** All 12 columns are within 2 %, and the two with texts in long runs are estimated as before.

**Tests:** three in [opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs), and one each in [src/db/tests/statistics.rs](../src/db/tests/statistics.rs) and [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs). With each of eleven parts of the formula switched off, at least one test fails.

**Different from the plan:**

- **The rows of a leaf are counted in the order of their `RowId`s.** After `VACUUM`, updated rows go to any free slot of their leaf. Without sorting, 273 days were expected instead of 145 after a few updates, and 167 were real.
- **The limit from the runs does not hold if no row has a neighbour** on its leaf, which is so for very wide rows.
- **`a_second_index_on_a_column_does_not_change_its_distinct_values` has another column.** It needs one that the sample alone gets wrong, and the old one is now right, with 494 of 500 values.

## Phase 6: ST-18, the keys of views

**A view knows its unique columns from its definition, and the planner uses them.** `plan-bench` before and after, one turn each:

| Query | Before | Now | Compared with the best plan |
| --- | --- | --- | --- |
| Customers with a view that nobody needs | 5.2 ms | 0.26 ms | 19.7, now 1.0 |
| The key of a view, each once | 8.0 ms | 4.1 ms | 1.9, now 1.0 |
| Customers of a rare country, a view and their items | 13.9 ms | 7.4 ms | 1.4, now 1.0 |

- **No other query got another plan,** and preparing takes as long as before (0.29 ms in the middle).
- **The average over the 45 queries of the first table stays at 1.13.** These three are not among them.

The four questions of the plan:

| Question | Answer |
| --- | --- |
| Does the circuit group like a query? | Yes, also `0.0`, `-0.0`, `NaN` and `NULL`. Both encode the keys with the same function, so no type is left out |
| Does each state have the key? | Yes. 11 views with keys of all kinds were checked after each of 30 steps, and by a second thread between them: durable and in memory, `SYNC` and `ASYNC`, after a checkpoint and after opening |
| Does a prepared statement notice another view? | Yes. It depends on all views of the query as it was written, also if the plan does not read them |
| Which definitions have a key? | As planned. A view on a view and the primary key of a table give none |

**Tests:** five in [src/db/tests/view_keys.rs](../src/db/tests/view_keys.rs), one in [opt/view_keys.rs](../crates/fdb-query/src/sql/opt/view_keys.rs) and one in [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs). The random queries read five views, three with a key and two without. With each of six parts of the code switched off, at least one test fails.

**Different from the plan:**

- **A transaction does not read an old state of a view.** Views always show what was published last, and only tables stay as they were. So the test checks that a join over the key returns each old row of the table once, whatever the view has meanwhile.
- **The random queries have five views instead of two,** so that they also group by a `DOUBLE` and by two columns.

**Checks:** 2,319 tests passed in the full run, with 14 ignored, and so did the 39 of `concurrency_tests` in release mode. Two failed. Both were looked at after the commit:

- **`reads_through_an_index_give_the_rows_of_a_scan` had a mistake in its new queries.** 14 of 26,640 asked the view `v_names` for a column `n` that it does not have. With only that corrected, the same queries return no wrong row. The queries on views also left fewer for the other rules, so that `IndexGroups` was used 20 times, and the test wants more. Now there are 28,080 queries, and it is used 45 times.
- **`threads_share_a_statement_while_indexes_change` needs time.** It changes indexes for 5 seconds and wants more than 3 rounds, but the computer was overloaded and it made 3. Alone, it passed 12 of 12 times.

## Phase 7: all together

**The chosen plans now take 1.15 times as long as the best ones, and 1.59 times before.** `plan-bench` with 100,000 orders, `f1ce223` (before phase 2) and `01fe6ab` (after phase 6), three turns each in alternating order. Medians in milliseconds:

| Query | Before | Now | Compared with the best plan | For |
| --- | --- | --- | --- | --- |
| The newest 0.3 % of the events with their sessions | 2.7 | 3.3 | 1.6, now **1.7** | ST-15 |
| The newest 3 % | 23.6 | 2.3 | 8.6, now 1.0 | ST-15 |
| The newest 12 % | 81.7 | 2.8 | 30, now 1.0 | ST-15 |
| The newest 3 % from `$1` on | 23.2 | 2.3 | 8.1, now 1.0 | ST-15 |
| 3,000 tasks from `$1` on, joined to themselves | 8.1 | 4.1 | 2.0, now 1.0 | ST-15 |
| 40,000 numbers with their events | 90.7 | 2.6 | 35, now 1.0 | ST-16 |
| Sessions with their number of events | 188 | 9.0 | 21, now 1.0 | ST-17 |
| Customers with a view that nobody needs | 5.3 | 0.24 | 21, now 1.0 | ST-18 |
| The key of a view, each once | 8.1 | 4.1 | 1.9, now 1.0 | ST-18 |
| Customers of a rare country, a view and their items | 13.8 | 7.4 | 1.4, now 1.0 | ST-18 |

- **The 38 older queries stay at 1.15 times the best plan.** The gain comes from the 7 others of the first table, which went from 9.0 to 1.1 times.
- **No query got much slower.** The largest difference is the newest 0.3 %, with 1.19 times as long as before. Its three turns took 2.8, 3.7 and 3.3 ms.
- **Preparing** takes 0.35 ms in the middle, before and now.

**The data of the [review](../specs/statistics.md#34-estimates-that-are-still-wrong)** with 1,000,000 events, opened again. Two turns, and the larger time of both:

| | Rows, expected before, now, and real | Before | Now | By hand |
| --- | --- | --- | --- | --- |
| ST-15: newest 3 % of the log | 275, 9,008 and 9,000 | 84 ms | 4.0 ms | 7.5 ms |
| ST-15: newest 12 % | 275, 36,028 and 36,000 | 113 ms | 5.4 ms | 12.5 ms |
| ST-16: `generate_series(1, 40000)` | 100, 40,000 and 40,000 | 77 ms | 2.2 ms | 7.8 ms |
| ST-17: events grouped by session | 643, 193,350 and 250,001 | 558 ms | 54 ms | 93 ms |
| ST-18: a view, rare users and their events | 1,402,998, 2,856 and 975 | 28 ms | 27 ms | 26 ms |
| ST-19: all events | 619,938, **770,319** and 1,000,000 | | | |

- **The versions by hand are slower** than the same hash join without `+ 0` at the key, as [phase 1](#different-from-the-plan) already saw.
- **ST-18 does not make this query faster.** It only corrects the number of rows, and the old plan was almost as good.
- **The first statement after opening** takes 0.4 to 2.8 ms longer to prepare, now 5.6 to 11.8 ms. Later ones take as long as before.
- **Taking a sample** takes 3.7 to 5.5 ms, and 3.4 to 5.0 before. That is the ninth leaf and the counting for ST-15 and ST-17.

### The size of a large table can still be wrong by a third

**The goal for ST-19 was not met for the events of the review:** 770,319 rows are off by a factor of 1.30, and the goal is 1.25. *This was [corrected right after this phase](#after-phase-7-the-leaves-of-large-tables).*

- **The rows per leaf are right** since phase 2. The number of leaves is not.
- **The cause:** `split_table_morsels` counts the leaves below the inner page in the middle, and takes that for every inner page. This table has three, with 1,023, 1,023 and 1,861 leaves. So 3,069 are expected instead of 3,907.
- **Which tables:** those with at least two inner pages above their leaves, which is from about 500,000 such rows on. If rows are only added at the end, the last inner page has up to twice as many leaves as the others. The more inner pages there are, the less it matters.

### The goals of the spec

| Goal | Result |
| --- | --- |
| New queries take at most twice as long as the best plan | Met, at most 1.7 times |
| No other query takes more than 1.5 times as long as before | Met |
| The newest 0.3, 3 and 12 % within a factor of 2, the newest 20 rows are looked up | Met, in `the_newest_rows_are_estimated` |
| Random values, a single value and only `NULL` have no order | Met, in `other_columns_have_no_order` |
| The columns of the simulation within a tenth | Met, within 2 % |
| `generate_series` with an empty range, a negative step and the largest numbers | Met, in `rows_of_a_series_are_calculated_up_to_both_ends_of_its_type` |
| Unused joins over views, random queries on views, a view with another key | Met, in the tests of [phase 6](#phase-6-st-18-the-keys-of-views) |
| 1,000,000 rows within a factor of 1.25 after opening, and no new edition | Met since [the leaves are counted better](#after-phase-7-the-leaves-of-large-tables), not in this phase |
| Preparing takes at most 0.05 ms longer in the middle | Met, no difference |
| The circuits of all views are the same | Met for what was compared: `EXPLAIN DBSP` of 11 views, among them joins with sorted times, `generate_series` and views with keys |

### What stays slow

- **The newest 0.3 %,** with 1.7 times the best plan. Its number of rows is right, but the costs favour looking up 956 rows.
- **"Orders of a large customer" and "20 items of a large customer"** take 2.7 and 3.0 times as long as the best plan, as before. None of ST-15 to ST-19 is about them.

**Not measured:** a cold disk, wide rows, and tables that do not fit in memory.

## After phase 7: the leaves of large tables

**The last inner page now counts for itself,** and the one in the middle only stands for the others (`estimate_leaves` in [btree/mod.rs](../src/btree/mod.rs)). Parts of a table are counted more exactly too, because only the children of a page that lie in the range count.

The data of the review, opened again, two turns each:

| | Before | Now | Real |
| --- | --- | --- | --- |
| Leaves of the events | 3,069 | 3,907 | 3,907 |
| Expected events | 770,319 | **980,657** | 1,000,000 |
| Expected sessions, when the events are grouped | 193,350 | 246,145 | 250,001 |
| Time of that query | 51.5 and 52.5 ms | 43.3 and 45.7 ms | |

- **The goal is met:** 1,000,000 rows are off by a factor of 1.02.
- **Preparing** a statement on this table takes about 0.01 ms longer, for example 0.145 instead of 0.135 ms. One more inner page is read, and its children are listed. For tables with a single inner page, nothing changes.
- **`plan-bench` with 100,000 orders,** one turn each: no other plan. Its tables have a single inner page.
- **With 333,334 orders,** two turns each: 17 of 79 plans have other numbers, and none another shape. In one of the two turns, three queries on the newest events took 4 to 5 ms longer with every method, and in the other one they did not.

How many rows two tables of `plan-bench` with 1,000,002 rows are expected to have, if a plan needs a sample:

| Table | Before | Now |
| --- | --- | --- |
| `items` | 1,055,208 | 1,000,230 |
| `sessions` | 998,368 | 961,324 |

- **`sessions` was only right by chance** in phase 2: too many leaves made up for too few rows per leaf. What is left comes from the 8 sampled leaves, and is a factor of 1.04.
- **Without a sample, the rows per leaf are still a guess,** as before. Then a better number of leaves does not always give a better size: 937,445 `items` are expected instead of 988,972.

**Tests:** two in [btree/mod.rs](../src/btree/mod.rs). One has trees that only exist as numbers, with up to two levels of inner pages below the root. The other fills a real table at its end until it has several inner pages, and compares every 150 rows: the whole table, and both halves as long as it has less than three inner pages. They are within 2 %. With each of three parts switched off, at least one of them fails.

**Checks:** all 2,323 tests pass, with 14 ignored, and so do the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

## Large customers: joins below a `LIMIT`

Two queries of `plan-bench` on a customer with about 1,250 orders took 2.7 and 3.0 times as long as the best plan. This is the first cause, for "20 items of a large customer". [The second one](#large-customers-filters-with-parameters) comes from parameters.

- **The planner assumed that a lookup join finishes two batches of 4,096 rows,** whatever the `LIMIT` is. So it counted the lookups for all 1,250 orders, and built a hash table instead.
- **That was wrong if a scan found the orders,** because a scan hands over small parts. **It was right if an index found them:** the join then looked up all of them, also for `LIMIT 1`.

**Now the join begins with as many rows as the `LIMIT` needs, and doubles that** until it has enough (`first_rows` in [inlj.rs](../src/exec/storage/inlj.rs)). The same holds for the matches of a single row. The planner counts only these lookups (`looked_up_share` in [physical/cost.rs](../crates/fdb-query/src/sql/opt/physical/cost.rs)).

`plan-bench` with 100,000 orders, one turn each. These are the only two plans of 79 that changed:

| Query | Before | Now | Best plan, before and now |
| --- | --- | --- | --- |
| 20 items of a large customer | 1.48 ms | **0.14 ms** | 0.41 and 0.14 ms |
| Any 20 done orders with customers | 3.83 ms | **0.21 ms** | 3.83 and 0.21 ms |

- **Over all queries,** the chosen plan takes 1.12 times as long as the best one, before 1.16.
- **If the needed part is only a guess,** nothing changes: below a filter, and for semi and anti joins. `… LEFT JOIN customers c … WHERE c.id IS NULL LIMIT 10` usually finds nothing, and then all orders are looked up. By the costs of the planner, that is about 30 times as much work as a hash join.

**Tests:** one in [inlj_tests.rs](../src/exec/storage/inlj_tests.rs) compares the rows of each kind of join with and without an early start, and counts how many are read. `a_join_looks_up_only_what_a_limit_needs` in [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs) does the same from SQL, and checks the plans. With each of three parts switched off, one of them fails.

**Checks:** all 2,325 tests pass, with 14 ignored, and so do the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

## Large customers: filters with parameters

The second cause, for "orders of a large customer": `c.id = $1` also holds for `orders.customer`, but the planner did not copy it there. A parameter has no type while planning, and comparing a value of a wrong type fails. So it expected 5 orders, the average, and looked up 1,250 one by one. With the value in the text of the query, the plan was right.

**Now the planner assumes the type of the column,** and the statement remembers that (`PlannedStatement::param_types`). Before each execution, the real values are checked. If one does not fit, a second plan without the copied filters runs, so no value causes an error that it did not cause before. Such an error could tell users about rows that they may not see.

`plan-bench` with 100,000 orders, one turn each. These 7 plans of 79 changed:

| Query | Before | Now | Times the best plan, before and now |
| --- | --- | --- | --- |
| Orders of a large customer | 2.85 ms | **1.33 ms** | 2.71 and 1.10 |
| Orders of a small customer | 0.104 ms | 0.046 ms | 1.55 and 1.16 |
| A customer and its orders with a status | 0.118 ms | 0.050 ms | 1.27 and 1.13 |
| A customer, its orders, items and products | 0.323 ms | 0.148 ms | 1.15 and 1.00 |
| Tasks of a small space with their lists | 3.02 ms | 1.86 ms | 1.03 and 1.06 |
| Tasks of one list | 0.106 ms | 0.059 ms | 1.14 and 1.21 |
| 3,000 tasks from `$1` on, joined to themselves | 4.08 ms | 2.96 ms | 1.00 and 1.04 |

- **Over all queries,** the chosen plan takes 1.10 times as long as the best one, before 1.12, and 1.95 times at worst, before 2.71. The worst is now "the newest 0.3 % of the events".
- **Preparing** these statements takes 0.01 to 0.12 ms longer. Over all queries, the median is 0.31 ms, before 0.29.
- **Two queries with the same plan looked slower** in this turn. In three more turns with each version, they took the same time.
- **A `LIMIT` above such a join** needed one more change. All rows then have the same key, and the estimate of the join did not know that: it expected 2 rows of a customer with 500 orders, so it built a hash table for `LIMIT 20`.

**Not copied:** parameters in a list, as in `IN ($1, $2)`, and text for a `TIMESTAMP` column. The latter gets the plan without copies.

**Tests:** `a_parameter_of_another_type_fails_only_where_the_statement_compares_it` in [prepared_statement_tests.rs](../tests/prepared_statement_tests.rs) runs 12 kinds of values, one of them missing, against columns of three types, also for a user who may not see all rows. Rows and errors have to be those of a query whose key no filter gets through. Three tests in [prepared.rs](../src/sql/prepared.rs) check when the second plan is used again. The random joins in [derived_filter_tests.rs](../tests/derived_filter_tests.rs) now also run with parameters. With each of four parts switched off, at least one test fails.

**Checks:** all 2,330 tests pass, with 14 ignored, and so do the 39 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.

## The newest 0.3 %: cheaper lookups

"The newest 0.3 % of the events with their sessions" took 1.8 times as long as the best plan, although the planner knows the number of rows. It looks up 956 sessions. There are two causes:

- **One thread does all lookups.** The newest rows lie next to each other, so they are in one part of the scan. The costs of the planner fit one thread, but a hash join uses all 16.
- **Each lookup began at the root of both trees,** and opened both leaves twice, although the next row was mostly in the same leaf.

**Now a lookup join keeps the last leaf of the index and of the table,** if it gets there twice in a row. The next key is looked for in these first. If it is not there, the lookup begins at the root, and opens each page once. A single lookup also reserves less memory. How this works is in [EXECUTION.md](../docs/EXECUTION.md#index-nested-loop-join-indexnestedloopjoinop).

`plan-bench` with 100,000 orders, medians in milliseconds of four turns. No plan changed:

| Query | Before | Now | Hash join |
| --- | --- | --- | --- |
| The newest 0.3 % of the events with their sessions | 4.4 | **2.8** | 2.2 |
| 20 items of a large customer | 0.15 | 0.15 | 1.8 |

- **Over all queries,** the chosen plan takes 1.07 times as long as the best one, before 1.08.
- **Scattered rows** gain little. 900 newest events whose sessions are spread over the table took 7.3 ms in a trial of this, and 6.9 with it. A hash join took 2.9 ms, but 1.8 times as much processor time in a similar case. Sharing the lookups between threads, or a planner that knows the number of threads, would help there.
- **The lock of the buffer pool** is not the main cause. Without it, this query took 10 % less time in the trial, and reads by key from 8 and 16 sessions 5 to 7 %. It counts more if the matching rows are spread, so that all threads look up rows: 1.5 instead of 3.0 ms.

**Tests:** `a_join_keeps_to_its_snapshot_if_rows_change_between_its_lookups` in [inlj_tests.rs](../src/exec/storage/inlj_tests.rs) lets other transactions change, delete and add rows while the join holds its leaves, with rollbacks, vacuums and checkpoints. Another test there counts the pages that lookups open. `lookup_joins_see_one_state_while_others_move_the_rows` in [concurrency_tests.rs](../tests/concurrency_tests.rs) does it with threads. With each of seven parts switched off, at least one of them fails.

**Checks:** all 2,334 tests pass, with 14 ignored, and so do the 40 of `concurrency_tests` in release mode. Clippy reports nothing with and without `--all-targets`.
