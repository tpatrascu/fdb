# Improvements for FRT, part 9: the right index for a table that is still empty, and plans that keep up with it

**Status:** proposed on 2026-12-30. FI-52 was added on the same day, and then rewritten for the [statistics service](statistics.md). It now includes joins. FI-51 is implemented ([results](../plans/frt_improvements_9_results.md)), FI-52 too ([results](../plans/statistics_results.md)), since [step 6 of the planner](../plans/planner_next_results.md) also for recursive queries. [The order of all steps](../plans/implementation_order.md) has the plans. The numbers continue those of [part 8](frt_improvements_8.md).
**Based on:** fdb `ef91c6e`, plus trials with a changed copy of it ([appendix A](#appendix-a-trials)). Nothing else in this repository has been changed.

## 1. Summary

| # | Improvement | Category | What was measured | Where in code |
| --- | --- | --- | --- | --- |
| [FI-51](#fi-51-an-estimate-below-one-match-must-not-beat-a-complete-unique-key) | An estimate below one match must not beat a complete unique key | Performance | A statement prepared while its table was empty reads one of 10,000 rows in 19.7 ms instead of 0.02 ms. **With the change, 0.01 ms** | [access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) |
| [FI-52](#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change) | Compute the plan of a prepared statement again when it has to change | Correctness, performance | After a unique index was dropped, a prepared `SELECT DISTINCT` returns rows twice. And a statement with two incomplete keys, prepared while its table was empty, takes 144 ms with 100,000 rows. A new plan takes 0.1 ms | [sql/mod.rs](../src/sql/mod.rs), [statement_plan.rs](../src/sql/statement_plan.rs) |

**Order:** FI-51 comes first. It is useful alone, and makes the first plan right for reads by key, so that these do not depend on a new plan. Then comes the part of FI-52 that follows the indexes. It corrects the wrong result and does not need the [statistics service](statistics.md). The rest of FI-52 does, because the service says when a table has changed enough. For joins, it also needs ST-9 to ST-12.

## 2. Proposals

### FI-51: An estimate below one match must not beat a complete unique key

**Problem.** Take a table with a composite key and a second index that begins with the same column:

```sql
CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT NOT NULL, title TEXT NOT NULL,
                    votes BIGINT NOT NULL, PRIMARY KEY (space, id));
CREATE UNIQUE INDEX by_title ON tasks (space, title);
-- Prepared now, while the table is empty:
SELECT title, votes FROM tasks WHERE space = $1 AND id = $2;
```

The plan uses `by_title` with only `space` as its key, and checks `id` row by row. So it reads every row of the space to return one:

| Rows, all in one space | Prepared while empty | Prepared with these rows |
| --- | --- | --- |
| 64 | 0.14 ms | 0.02 ms |
| 1,000 | 2.6 ms | 0.01 ms |
| 10,000 | 19.7 ms | 0.02 ms |
| 100,000 | 231 ms | 0.05 ms |

**Cause.** `pick_index` takes the candidate with the lowest estimated cost, and the two estimates do not fit together:

- For a unique index whose key is completely known, `index_matches` always returns 1.
- For every other index it returns what is there now. In an empty table, that is 0.

So 0 beats 1. `ScanScore` ranks a complete unique key first, but it only decides ties.

**Why it lasts.** For a statement that runs once, the choice does not matter, because there is nothing to read. But a prepared statement keeps its plan until the schema, a view or an index that it reads changes. Growth of the table does not count.

**What is affected**

- `SELECT`, `UPDATE` and `DELETE`, because [statement_plan.rs](../src/sql/statement_plan.rs) uses `pick_index` too. An `UPDATE` by the same key takes 28 ms with 10,000 rows.
- An ordinary second index as well as a unique one.
- The other direction too: `WHERE space = 9 AND title = 'x'` uses the primary key with only `space`, although `by_title` is unique and its key is complete.
- Constants as well as parameters. With constants the table does not even have to be empty: `WHERE space = 9 AND id = 5` chooses `by_title` in a table of 100,000 rows if there is no space 9 yet.

FRT runs into this whenever a shared table has a second index that begins with `space`, such as a `UNIQUE (space, title)`. The key of every shared table begins with `space`, and the store prepares the statements of an app when the app is installed.

**Proposal.** In `pick_index`, count every candidate as at least one match when candidates are compared with each other:

```rust
let matches = |cost: &Option<AccessCost>| cost.map_or(f64::INFINITY, |c| c.matches.max(1.0));
matches(cost_a).total_cmp(&matches(cost_b)).then_with(|| Reverse(a).cmp(&Reverse(b)))
```

- **A complete unique key then always wins.** Its estimate is 1, nothing can be lower, and `ScanScore` ranks it first in a tie.
- **Comparing matches is the same as comparing costs here,** because all candidates read the same table, so the cost per match is the same.
- **Nothing is lost for other candidates.** Estimates of 0 and 1 differ by one row at most. The fixed ranking now decides between them, and it prefers more known columns.
- **The stored `AccessCost` stays as it is.** The comparison with a PAX scan does not change, and `EXPLAIN` still shows `rows~0` for an ordinary index over an empty table.

**Alternative: compare the first field of `ScanScore` before the costs.** This gave the same plans in all trials. It needs a special case, though, and changes nothing for two incomplete keys with estimates of 0 and 1.

**Not to change:** `pick_seed_index_plan` compares costs in the same way. Its plan is used at once and never kept, so an estimate of 0 does no harm there.

**Documentation.** Steps 4 and 5 of the index selection in [INDEXES.md](../docs/INDEXES.md), and the estimates in [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md#index-or-pax-scan), should say that estimates below one match count as one, so that the ranking decides.

**Done when**

- a unit test of `pick_index` with estimates of 0 for an incomplete key and 1 for a complete unique one chooses the unique one, in both orders of the candidates;
- a test in [sql_index_tests.rs](../tests/sql_index_tests.rs) prepares `SELECT`, `UPDATE` and `DELETE` by the complete key while the table is empty, with a unique and with an ordinary second index. The plans use the primary key, and after 10,000 rows the statements return and change the right row;
- the same holds for constants whose first column has a value that is not in the table yet;
- `access_path_follows_selectivity_skew_and_table_growth` passes unchanged;
- all other tests pass, and changed plans in expected outputs are explained.

### FI-52: Compute the plan of a prepared statement again when it has to change

**Problem.** `prepare` chooses a plan once. Later changes can make it wrong or slow, and fdb reacts to only one of them, with an error:

| Change | Today |
| --- | --- |
| **A unique index is dropped that the plan relies on but does not read** | **Wrong result.** With a unique index on `k`, the plan of `SELECT DISTINCT k FROM d WHERE v = $1` leaves out the `DISTINCT` and scans the table. It has no stamp for the index. After `DROP INDEX` and an insert of the same `k`, the prepared statement returns `1, 2, 1`, and a new one `1, 2` |
| An index is dropped that the plan reads | `StatementInvalidated`, although the statement still means the same |
| An index is created | Nothing. The statement goes on scanning the table |
| A table grows, or an index gets very different values | Nothing. The statement keeps the plan for the old table |

The last two, with statements that were prepared while the table was empty. `tasks` also has the columns `state` and `list`, each with an index, and nine of ten rows have the state 1:

| 100,000 rows | Early plan | New plan |
| --- | --- | --- |
| `state = $1 AND list = $2` | 144 ms | 0.10 ms |
| `state = $1 AND votes > $2` | 146 ms | 0.18 ms |
| `SUM(votes)` with `state = $1` | 115 ms | 0.68 ms |
| `other = $1`, index on `other` created after preparing | 0.50 ms | 0.013 ms |
| `space = $1 AND id = $2`, the complete key | 0.009 ms | 0.009 ms |

FI-51 does not help here, because no complete unique key is known.

**Needs** the [statistics service](statistics.md) to follow the data. It says when a table has become so different that another plan may be better. Such a state of a table has a number, its *edition*.

#### When

A plan remembers two numbers for each table that it was made for. Each execution compares them with the current ones:

| Number | Goes up | Which statements compare it |
| --- | --- | --- |
| `index_epoch` in the [`TableStatistics`](statistics.md#31-the-service) of the table | An index of the table becomes usable or is dropped | All |
| [Edition](statistics.md#31-the-service) of the statistics (ST-5) | The table has twice as many rows, or half as many, or half as many rows were written as there were | Those whose plan depends on the statistics |

- **The two are separate, because only the first is about correct results.** The statistics are estimates, and their [thread](statistics.md#31-the-service) (ST-14) may be late with a new edition. `index_epoch` may not be late. It changes under the same lock as the list of indexes, in `drop_index` and when a build is published. Otherwise a new plan could remember the new number with the old indexes.
- **A plan depends on the statistics of the tables whose sizes were asked for while it was made** (ST-6). An `INSERT ... VALUES` asks for none, so it is never planned again because of growth. A read by the complete key asks and is planned again, which costs 0.06 ms for each doubling of the table.
- **Both numbers are remembered from before planning.** So a change meanwhile is noticed the next time.
- **How often:** a table that grows to 10 million rows has about 18 to 30 editions, depending on how fast it grows. After that, an edition can come every 10 seconds at most, and only with many changes.
- **A materialized view has no edition.** The plan remembers its number of rows instead, which is always known (ST-10). Twice as many lead to a new plan at once, half as many at most every 10 seconds.

**Joins need ST-9 to ST-12 of the service first.** Today's planner does not ask the statistics how to join, so a new plan can be much worse than the early one:

```sql
SELECT t.title, l.name FROM lists l JOIN tasks t ON t.list = l.id
WHERE l.owner = $1 AND t.state = $2;
```

With 100,000 tasks, the early plan takes 0.2 ms. A new one from today's planner takes 158 ms, because it reads all tasks with the state and looks up the list of each. With ST-9 to ST-12, the new plan takes 0.2 ms as well. ST-9 to ST-11 are not enough: without the estimates of ST-12 for `l.owner = $1`, it takes 3.5 ms. **As long as one of them is missing, a statement with a join is only planned again after a change of an index.**

**Recursive queries stay with that rule.** Their steps still choose the method of a join without statistics, and new plans for them have not been tried.

#### How

1. **Check first what must not change.** `validate_prepared` stays, except for its stamps of indexes. If a table, view, trigger, function, right or setting has changed, the error is the same as today.
2. **Compare the two numbers of each table.** If they are equal, go on with the current plan. This is what nearly every execution does.
3. **Otherwise plan again** with `prepare_inner`, from the SQL text. The statement keeps that, and whether it was optimized. It has to be bound again too, because the bound form of `UPDATE` and `DELETE` contains the list of indexes.
4. **Compare the meaning.** The stamps of tables, views, triggers, functions and rights and the columns of the result have to equal the old ones. If not, return the error of step 1. So `SELECT *` never returns another column all of a sudden.
5. **Put the new plan in place of the old one.** The plan, its stamps and the two numbers are in an `Arc` behind a lock in `PreparedStatement`. An execution takes the `Arc` once and keeps it to its end. Clones of a statement share the plan.

The additional plans for [parameters with other frequencies](statistics.md#32-what-the-planner-does-with-it) (ST-13) are made in the same way and are in the same `Arc`. So they disappear together with the plan that they belong to.

Special cases:

| Case | What happens |
| --- | --- |
| **Several threads** use the statement | One plans. After a new edition or a new index, the others go on with the old plan. After a dropped index they wait |
| **Planning fails** | After a new edition or a new index, the old plan still works. Use it, and try again only after the next change. After a dropped index, return `StatementInvalidated`, for example if `ON CONFLICT (sku)` has lost its unique index. If the statement was cancelled, return that, and try again the next time |
| **The transaction is older than a unique index** (`unique_from`) | The plan may not rely on that index. The transaction plans for itself and does not store the result. Today it gets an error |
| **An index is dropped just after the comparison** | Compare `index_epoch` once more when the snapshot has been taken, and plan again if it has changed. Otherwise the snapshot could already contain a value twice. A drop after that does no harm, because the snapshot does not see the rows that come later |
| **Streams** | Choose the plan when they open, and keep it together with their snapshot. Before each batch they check the same stamps as today, and not the two numbers. So a stream still ends with an error if an index is dropped that it reads |
| **Temporary tables** | The same. The session that owns them looks at their statistics itself, because the [thread](statistics.md#31-the-service) may not read them |
| **`TRUNCATE`** | The table gets a new `TableHandle` that takes over both numbers. They never go down, so an old plan cannot count as current by accident |
| `prepare_unoptimized` | The same, and the new plan is not optimized either |

The public `plan_statement` makes a statement without SQL text, which could not be planned again. Nothing uses it, so make it private.

#### Cost

A prototype did steps 2, 3 and 5 with the statistics of the service. First for queries, `UPDATE` and `DELETE` on one table:

| | Today | Prototype |
| --- | --- | --- |
| Read by key | 8.10 µs | 8.17 µs |
| `state = $1 AND list = $2`, prepared while empty, median at 27,000 to 30,000 rows | 36 ms | 0.04 ms |
| `state = $1 AND votes > $2`, the same | 35 ms | 0.06 ms |
| `UPDATE` with the first condition and another column, at 60,000 rows | 79 to 98 ms | 0.3 ms |
| `DELETE` with the same, at 60,000 rows | 90 to 92 ms | 0.2 ms |
| New plans for 3 statements, from empty to 30,000 rows | 0 | 21, on average 0.15 ms each |
| Queue: 40 times 1,000 rows in and out within 2.4 s, 2 prepared queries, one with a join | 0 new plans | 0 new plans, because of the 10 seconds |

Planning a statement on one table again takes 0.06 to 0.3 ms and never samples it. A join takes about 0.5 ms. The execution that notices a change pays for it. A new sample of a table takes 1 to 3 ms more. In the prototype, the execution paid for that as well. With the thread of the service, only the first sample of a table is left to a statement.

**Joins,** prepared while all tables were empty, in milliseconds:

| 100,000 tasks, 5,000 lists, 33,000 notes | Today | FI-52 with today's planner | With ST-9 to ST-11 | With ST-9 to ST-13 |
| --- | --- | --- | --- | --- |
| The join above | 0.22 | **158** | 3.5 | 0.24 |
| Tasks of a list with their notes | 176 | 0.18 | 0.81 | 0.22 |
| Lists of an owner, their tasks and the notes of these | 4.8 | 1.1 | 3.9 | 0.41 |
| Tasks with a state that have a note (`EXISTS`) | 8.4 | 3.7 | 2.7 | 2.9 |
| Number of tasks for each owner | 157 | 165 | 2.4 | 2.6 |

#### What changes for a host

- `StatementInvalidated` after `DROP INDEX` only comes if the statement cannot be planned without the index, and in streams. All other reasons stay.
- `PreparedStatement::plan` becomes a method that returns the current plan, because the field can no longer be public. The same goes for the public stamps. FRT uses neither.
- `DatabaseStats` counts the statements that were planned again, by reason: index or edition.

#### Alternatives

| Alternative | Why not |
| --- | --- |
| Each statement compares the rows with those at its own planning | This was the first version of this proposal. It needs no service, but every statement estimates the same table for itself. It also misses other values in a table that does not grow |
| Return `StatementInvalidated` for a new edition | Simple, but every host has to handle it |
| Plan at every execution | 0.07 ms instead of 0.008 ms for a read by key |
| Compare the rows that were read with the estimate | Could judge joins too. It needs a slow execution first, and a rule for parameters that differ from call to call. Possible later, in addition |
| Only add stamps for the unique indexes that a plan relies on | Fixes the wrong result and nothing else. **If FI-52 is put off, do at least this** |

**Documentation.** "Prepared Statements" in [SQL.md](../docs/SQL.md#prepared-statements-sqlsessionprepare), "Prepared Statements, Invalidation, and Execution" in [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), prepared statements and older transactions in [INDEXES.md](../docs/INDEXES.md), `StatementInvalidated` in [ERRORS.md](../docs/ERRORS.md), and the methods in [RUST_API.md](../docs/RUST_API.md).

**Done when**

- the `DISTINCT` statement above returns each value once after `DROP INDEX`, also in a session that did not drop the index, if the index is dropped between the comparison and the snapshot, and if there was a `TRUNCATE` before the drop. A stream that is open meanwhile returns each value once, too;
- the first three statements of the second table, and an `UPDATE` and a `DELETE` with the first condition, are prepared while the table is empty. They run each time it has four times as many rows, up to 100,000, after `Database::refresh_statistics` so that the test does not depend on the thread. Their plan is then that of a statement prepared at that moment, and so is `rows_scanned`. The same for the five joins above;
- a table that grows row by row causes at most one new plan per statement for each doubling, and none for `INSERT ... VALUES`. A join of a view follows the size of the view;
- a statement follows an `UPDATE` that gives an indexed column many more distinct values, without growth. Also if the last edition is less than 10 seconds old and nothing is written after the `UPDATE`;
- a statement uses an index that was created later, and goes on without one that was dropped. `ON CONFLICT` without its index still fails;
- after `ADD COLUMN`, a change of rights, a replaced view or a new trigger, the errors are the same as today, also if there is a new edition or an index has changed at the same time;
- a transaction from before a unique index runs a shared statement with correct rows, and does not change the plan of the others;
- eight threads run the same statement while rows are inserted and indexes are created and dropped. All results are correct, and `concurrency_tests` pass in release mode;
- a cancelled or failed planning leaves a statement that can still be used;
- a read by key is not measurably slower than before.

**Tests with another expectation.** These expect an error after `DROP INDEX` for statements that can do without the index:

- `prepared_plans_are_invalidated_for_every_index_consumer` and `sql_index_scan_planner_explain_cross_numeric_and_invalidation` in [sql_index_tests.rs](../tests/sql_index_tests.rs). The error for `ON CONFLICT` stays;
- `eng4_index_probes_respect_snapshots_and_plan_invalidation` in [graph_sql_tests.rs](../tests/graph_sql_tests.rs);
- the test in [index_build.rs](../src/db/tests/index_build.rs) in which an old transaction gets an error for a shared statement.

---

## 3. Not part of this

- **Parameters without an index.** A condition such as `country = $1` counts as an average country in every plan. With an index on the column, ST-13 notices a value that is far more frequent or rare. `prepare` with the values instead of `$1` helps too.
- **Plans of SQL text.** `execute` still plans each time. A session could keep these plans once they keep up with the data by themselves, see [the service](statistics.md#5-not-part-of-this).

## 4. Impact on FRT

| FRT | What changes |
| --- | --- |
| Reading rows by their key, and commands that do | Fast from the first row on (FI-51). Before the store worked around this, one row took 14 ms with 10,000 rows, and a command that reads a row first took 18.2 ms instead of 4.5 ms |
| Other queries and commands on one table | Keep up with the table by themselves (FI-52), and are no longer held up by samples ([statistics service](statistics.md)) |
| Joins | Many get faster, also if they were prepared with full tables. In the trial, tables with keys that begin with `space` were joined about 1.5 to 22 times as fast. One of the five joins was as slow as before, until it got plans for its parameters (ST-13) |
| Workaround in the store | Since `088cfad`, it prepares its statements again after 64 new rows in a table and whenever that number has doubled. **With FI-51 alone it should stay,** although it can make a join worse, as above. With FI-52 and ST-9 to ST-12 it is no longer needed. Its joins [were measured](../plans/statistics_results.md) with and without it. Four of the six took the same time. The other two were slower without it, 25 instead of 19 ms and 12.4 instead of 8.6 ms, but only three turns were measured. FRT removed it in `16f2a78` |

FRT does not have to change anything else.

## Appendix A: Trials

Made on 2026-12-30 with an Intel Core i5-1240P. Release build without LTO, with the crate versions of FRT's `Cargo.lock`. The programs are not part of the repository.

- **Setup:** the table above, with a unique, an ordinary or no second index. All rows are in one space. One pair of statements was prepared while the table was empty, the other pair after each size was reached.
- **Times:** medians in one run. 201 reads by different keys, or 41 with 100,000 rows. 41 updates in one transaction that was rolled back.
- **`DELETE`** was tried later, for the [implementation plan](../plans/frt_improvements_9_plan.md#appendix-a-trial-for-this-plan). It is affected in the same way, and fixed by the same change.
- **Variants:** unchanged, at least one match, and complete unique key first. Without a second index, all three were equally fast.

| Prepared while empty, 10,000 rows | Unchanged | At least one match | Unique key first |
| --- | --- | --- | --- |
| Read, unique second index | 19.7 ms | 0.011 ms | 0.009 ms |
| Read, ordinary second index | 18.7 ms | 0.009 ms | 0.010 ms |
| Update, unique second index | 27.8 ms | 0.026 ms | 0.018 ms |
| Update, ordinary second index | 15.5 ms | 0.017 ms | 0.020 ms |

### FI-52

Made on 2026-12-30 with fdb `11bd956` and the change of FI-51, on a virtual machine with 7 processors and a local ext4 disk. Release build without LTO.

- **Setup:** `tasks` as above, with the additional columns `list`, `state` and `other`, and ordinary indexes on `list`, `state` and `votes`. `lists` has one row for 20 tasks and an index on `owner`. The index on `other` was created with 1,000 rows. The early statements were prepared while both tables were empty.
- **Times:** medians of 101 runs, or of 15 with 100,000 rows, always with the same parameters. Planning: 101 times in a row. The times after growth are the longest of them, which is the first.
- **The join with fewer rows:** 0.05 ms early and 1.1 ms new with 1,000 tasks, 0.08 and 15.4 ms with 10,000.
- **`DISTINCT`:** the table `d (k, v)` with the rows (1, 1) and (2, 1) and a unique index on `k`. Then the index was dropped and (1, 1) inserted again.
- **New plans** in these measurements are those of a second `prepare`.

#### Prototype

Made on the same day and machine, together with that of the [statistics service](statistics.md#appendix-a-trials), which describes the build.

- **In it:** both numbers, planning again from the SQL text, and the new plan behind a lock. All statements follow changes of indexes. Queries, `UPDATE` and `DELETE` on one table follow editions, and in a second version joins do too.
- **Tried:** the first three statements while the table grows row by row to 30,000 rows. The `DISTINCT` statement after `DROP INDEX`: `1, 2`. An index created later: used by the next execution. `ON CONFLICT` without its index: `StatementInvalidated`. An `UPDATE` of all rows from one state to 5,000: 0.23 ms before the new edition and 0.015 ms after it.
- **Joins:** three tables that were filled in steps up to 100,000 tasks, with the statements prepared before the first row. With ST-9 to ST-13, all of them together needed 9 samples (22 ms) and 18 new plans (2 ms each, samples included).
- **Not in it:** the comparison of the result columns, the number of rows of a view, recursive queries, one thread that plans while others go on, older transactions, streams, and temporary tables.
- **Read by key:** medians of 200 rounds with 2,000 reads each, in turns with and without FI-52.
- **Tests:** 22 programs that concern plans, prepared statements, views, rights, recovery and concurrency ran with the prototype, in a debug build. 1,550 tests passed. 3 failed, which are the first three above. The fourth concerns old transactions, which the prototype does not handle.
