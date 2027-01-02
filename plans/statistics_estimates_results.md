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

So the goal of a factor of 1.25 for 1,000,000 rows is met. This leads to no new edition, because the rows of the last edition are corrected as well. Without that, a table like `customers` would look as if it had doubled.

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
