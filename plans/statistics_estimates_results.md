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
