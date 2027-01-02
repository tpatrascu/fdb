# Specification for the statistics service

**Status:** proposed on 2026-12-30, and extended on the same day from kept plans to queries in general. ST-4 is implemented, and ST-6 for sizes, indexes, samples and matches. The service is implemented (ST-1 to ST-5, ST-7, ST-8 and ST-14), and so are ST-12 and ST-13. Prepared statements follow editions. ST-9 to ST-11 are implemented too. See the results of the [service](../plans/statistics_results.md) and the [joins](../plans/planner_results.md). All numbers come from a prototype, see [appendix A](#appendix-a-trials). Some points of the service were corrected while its [implementation plan](../plans/statistics_plan.md) was written, because the code did not allow the first version. The prototype did not have them. ST-15 to ST-19 were proposed on 2027-01-02, after a [review of the finished planner](#34-estimates-that-are-still-wrong), and `plan-bench` shows them. All five are [implemented](../plans/statistics_estimates_results.md).
**Based on:** fdb `11bd956` with [FI-51](frt_improvements_9.md#fi-51-an-estimate-below-one-match-must-not-beat-a-complete-unique-key).
**Scope:** one component that owns what the planner knows about the data, and the decisions of the planner that will use it. The service decides when its numbers are out of date, and tells a kept plan when its table has become a different one. [FI-52](frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change) needs that.

## 1. Why

**The planner uses statistics for some decisions, but not for how two tables are joined.** Several of its estimates also ignore the data:

| Decision or estimate | Based on |
| --- | --- |
| Index or full scan | Matches in the index and rows of the table |
| Order of the joins, and which side goes into the hash table | Estimated rows and distinct values |
| Rows of groups, `DISTINCT` and recursive queries | Distinct values |
| **Hash join, or a lookup in an index for each row** | **A fixed rule** |
| Rows that pass a filter without an index | Fixed shares |
| Rows of a view | Always 100 |

To see what that costs, 38 kinds of queries ran with each plan that the planner could have chosen, on tables with 100,000 orders. The plan that fdb chooses today takes 6.2 times as long as the best one on average, and more than 1.5 times as long for 25 of the 38 queries:

| What the planner does today | Example with 100,000 orders | Today | Prototype |
| --- | --- | --- | --- |
| **It chooses the method of a join without any estimate.** Any filter counts as selective, and a unique key is always looked up row by row | Orders with the status `done` and their customers | 166 ms | 7.1 ms |
| The same, with a condition on both sides | One customer and its orders with a status, `c.id = $1 AND o.status = $2` | 196 ms | 0.02 ms |
| **A join on a key counts as if nothing had been filtered** | The orders of one customer with their items and products | 4.5 ms | 0.14 ms |
| **Filters have fixed shares:** `=` a tenth, `<` a third, everything else half | Orders of a rare country with the status `done` | 177 ms | 0.82 ms |
| **A view always counts as 100 rows** | No harm today, but with a better choice of the method there would be ([ST-10](#32-what-the-planner-does-with-it)) | | |
| **A parameter counts as an average value** | The items of all orders of a customer with 1,250 orders instead of 5 | 21.7 ms | 4.4 ms |

**How the rule for joins came about.** A search of the specs, plans, reviews and commits found no reason for deciding this without estimates. The rule is older than the statistics, and was never adapted to them:

| 2026 | Commit | What happened |
| --- | --- | --- |
| 2 December | `a209c47` | Secondary indexes came with the rule: look up each row if the other side has a filter, or if the index is a complete unique key. There was no optimizer and there were no estimates, so a fixed rule made sense |
| 4 December | `5035d3c` | The optimizer estimated rows, and used them for the order of the joins. The rule for the method was carried over |
| 7 December | `1b6cc71` | A [review](../review/c11bb47/AUDIT_REPORT.md) (F-029) had found two versions of the rule that disagreed. They became one, still without estimates |
| 18 December | `92ea91f` | Costs decide between an index and a scan. The [plan](../plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md) does not mention the method of a join |
| 21 December | `cf74adc` | [Distinct values of the columns](../plans/graph/graph_G5_results.md) improve the order of the joins and the estimates for groups and recursive queries, but not the method |
| 28 December | `a448bbf` | Filters that follow from the join itself no longer count as selective. This is an exception to the rule, and not an estimate |

The rule works as long as a filter leaves few rows, as in most queries of an app. It fails if the filter keeps many: 95 % of the orders have the status `done`, and each of them is looked up.

**Only for durable views are fixed estimates a decision.** Their plan determines how their state is stored, so it has to come out the same after a restart ([phase 6B](../plans/vectorized_optimizer_dbsp_spine/phase6b_plan.md)). [That stays](#33-what-stays-as-it-is).

**What there is comes too often and too late.** fdb stores no statistics. It works them out from the live data whenever a statement is planned:

| Number | Source | Pages read |
| --- | --- | --- |
| Rows and pages of a table | Inner nodes of the tree, times the average rows per page | No leaf, except for a table with a single page |
| Matches of an index for constants | The two ends of the range in the index | 2 paths |
| Matches of an index for parameters | Entries divided by distinct values, from neighbouring keys | 8 index pages |
| Values of the columns: distinct, most frequent, `NULL` | A count of every value of every column | 8 table pages |

The first three are cheap and always current. The last one takes 1 to 5 ms here, and has three problems:

- **The sample is thrown away too early.** It is kept for an exact state of the tree, so the next split of a page discards it. While a table grew to 30,000 rows, it was sampled 145 times. Of 3,000 statements in between, 117 took more than 1 ms, the longest 5.7 ms.
- **It is taken for statements that do not use it.** `WHERE id = 5` samples the table, and so can a prepared statement with a range over a parameter, **while it is being executed**.
- **Nobody learns that something has changed.** A prepared statement keeps its plan, however different the table has become. This is what FI-52 is about.

## 2. Decisions

| # | Question | Decision |
| --- | --- | --- |
| D1 | What is kept | Only what is slow to read: a sample of each table that is joined or grouped. Everything else is still read when it is needed |
| D2 | Where | In memory, in an `Arc` that belongs to the `TableHandle`. `TRUNCATE` makes a new handle, which takes it over. So it is there exactly as long as the table, for temporary tables too |
| D3 | On disk | Nothing. A new sample costs a few milliseconds per table, once. A stored one would need a format, logging and recovery, and could be wrong after all of that |
| D4 | When it is out of date | The service counts the changed rows of each table |
| D5 | How a kept plan notices | By comparing one number, the *edition* of the statistics |
| D6 | Who refreshes | **A background thread** (ST-14). Statements only take the first sample of a table. For temporary tables, the session that owns them does everything |
| D7 | Values from rows | Up to 512 sampled rows per table stay in memory, because most filters can only be judged with real values. They are never stored or shown. A deleted row can stay in a sample until the next one is taken. Users cannot run `EXPLAIN`, so they do not see estimates either. That the choice of a plan depends on hidden rows is [so today](../docs/SQL_INTERNALS.md#boundaries) |
| D8 | Settings and SQL | None, except a hidden one for tests that stops the thread. There is no `ANALYZE`, because nobody has to remember to run it |
| D9 | How decisions are made | By costs in microseconds, as for [index or scan](../docs/SQL_INTERNALS.md#index-or-pax-scan). No decision may use a statistic only because it exists: each one below has made queries faster in the trial |

## 3. Requirements

### 3.1 The service

**ST-1. One owner.** The service is in a new file, `src/db/statistics.rs`. It replaces `column_stats_cache` with its limit of 1,024 tables, and `table_stats_epoch`. Each table has one of these, and its `TableHandle` has an `Arc` to it:

```rust
pub(crate) struct TableStatistics {
    /// Goes up when an index becomes usable or is dropped. For FI-52, and not an estimate.
    index_epoch: AtomicU64,
    /// Rows inserted, updated and deleted since the database was opened. Only goes up.
    changes: AtomicU64,
    /// Wake the thread when `changes` has reached this.
    check_at: AtomicU64,
    /// The table is waiting for the thread already.
    queued: AtomicBool,
    /// Goes up when the table has become so different that another plan may be better.
    edition: AtomicU64,
    /// What the edition was made for: the rows, `changes`, and the time. `None` until somebody
    /// asks for the edition. Held during a check, so that only one runs at a time.
    basis: Mutex<Option<Basis>>,
    /// Only locked to take or replace the `Arc`, never while pages are read.
    sample: Mutex<Option<Arc<TableSample>>>,
    /// A statement has used the sample since it was taken.
    sample_used: AtomicBool,
    /// Held while a table without a sample is sampled, so that only one statement does it.
    first_sample: Mutex<()>,
}
```

**These numbers never go down,** also not after `TRUNCATE` or a rollback. Otherwise `index_epoch` could reach the number that an old plan remembers, and the plan would count as current although a unique index is gone.

What needs no database, such as scaling a sample or evaluating a filter on it, belongs in `fdb-query`, next to `TableSample`.

**ST-2. Count the changes.** `TxnState::write_row` adds one for each row that is inserted, updated or deleted. All writes go through it, also those of ingestion and subscriptions.

- Rows count before their commit, and also if they are rolled back. The estimates are about pages, which contain such rows too. So a transaction that fills a table and then reads it gets the right plan.
- **The write that reaches `check_at` wakes the thread,** and sets `queued`, so that the next writes do not. All others only add and compare.
- `VACUUM` and `TRUNCATE` change the pages without writing rows. They wake the thread as well.
- `TRUNCATE` and `ALTER TABLE` also remove the sample.

**ST-3. Keep the samples.** The first statement that needs a sample of a table takes it, because nobody knows before which tables will be joined. From then on, the thread replaces it with each new edition (ST-5). Statements use the old one until the new one is ready. A sample consists of two parts:

- **Five numbers per column,** from all rows of the 8 pages: rows in the sample, values that are not `NULL`, distinct values, values seen only once, and the count of the most frequent one. The estimate is worked out from them for the *current* number of rows, with the same formula as today. So a sample stays useful while the table grows. Do not keep all counted values: the first prototype did, and planning took twice as long.
- **Up to 512 whole rows,** chosen at random from the 8 pages, for [filters](#32-what-the-planner-does-with-it) (ST-12). 360 rows gave the same plans as 696. Not at regular distances: with every fourth row, the prototype missed a value that every tenth row had. Values of more than 64 bytes are left out, and conditions on such a column get their fixed share. `=` can use the number of distinct values instead, also with a parameter, unless some values are on overflow pages: the sample does not read these, so it cannot tell whether they are equal. A sample may have 256 KB, otherwise it keeps fewer rows. All of them together may have 16 MB. Above that, a new sample only has its numbers per column.

Besides:

- **Distinct values from an index** still replace those of the sample, for the first column of the index. They are taken together with the sample, and scaled by the same factor as the sample's own estimate.
- **An empty sample of a single leaf is never kept.** Taking it costs nothing. But if all rows on the 8 leaves are deleted and `VACUUM` has not run yet, the empty sample counts until 64 rows have changed.
- **A sample that nobody has used since the last edition is removed** and not replaced. So a table that is no longer joined costs nothing, and a new statement takes the first sample again.
- **Statements only wait for the first sample,** if another statement is taking it.
- **Take the checkpoint gate and `smo_lock` for each page anew.** Today they are held for the whole sample, and a writer that has to split a page waits. If the tree changes in between, a page may be missing or be read twice. That does no harm. But the table can also be dropped or truncated, and its pages freed. So look up its handle again for each page, and stop if it is another one.

**ST-4. Do not sample without need.** `TableStatsProvider::table_stats` is split in two: the sizes with the indexes, and the sample.

- `compute_meta` asks for the sample only if the plan contains more than scans, filters, projections, `ORDER BY ... LIMIT` and boundaries.
- The choice of an index never asks for it. That includes `UPDATE` and `DELETE`, and `index_cost`, which looks at a range again at each execution.

**ST-5. Number the statistics.** The *edition* of a table goes up when another plan may have become better. A plan remembers the edition that it was made with.

A statement only reads the number. The thread checks a table when it is woken: it estimates the rows, and sets `check_at` to the current changes plus a quarter of the rows, but at least 64. If half as many rows as there were at the last edition have changed before that, it is due then. Then:

| Compared with the last edition | New edition |
| --- | --- |
| At least twice as many rows | At once |
| At most half as many rows | At most every 10 seconds |
| Changes to at least half as many rows as there were | At most every 10 seconds |
| Anything else | No |

- **The first statement that asks for the edition records the rows.** Without that, the first check would have nothing to compare with. It would have to give a new edition, and every statement would be planned twice after opening.
- **Fewer than 64 rows count as 64.** In such a table every plan is fast.
- **Growth has no delay,** because an early plan gets slower with each row. It is limited anyway. New rows also count as changes, so a table that grows slowly gets an edition whenever it is half as large again, at most every 10 seconds. That is about 30 editions on the way from empty to 10 million rows, and 18 if it grows fast.
- **The delay is for tables that are filled and emptied by turns.** Otherwise their plans would be computed again all the time.
- **A delayed edition is not forgotten.** If the second or third row of the table applies too early, the thread remembers when the 10 seconds end, and checks the table again then. Without this rule, nobody would look again if the writes stop in the meantime: after an `UPDATE` of all rows, a prepared statement still took 27 ms, and 0.008 ms with the rule.
- **Half of the rows are enough for the third row,** because their number is an estimate, and the thread always comes a little late. Before, as many changes as rows were needed, and a single `UPDATE` of all rows usually gave no edition.
- **The third row catches everything else,** such as an `UPDATE` that gives a column other values. It does not compare any values, so a check reads no index. If nothing important has changed, the new plan is the same as the old one. It costs 0.1 ms for one table and about 2 ms for a join, at most every 10 seconds.
- **First the sample, then the edition.** If the table has a sample in use, the thread replaces it before the number goes up. So a statement that plans again because of the edition finds the new sample, and does not plan twice.
- **An edition can come a little late,** by the time that the thread needs. Until then, a statement keeps its plan, which is slower at worst and never wrong. While a table is loaded, the thread follows, so the last edition is at most about one doubling behind.

**ST-6. One answer for each statement.** While a statement is planned, `SessionCatalog` remembers the first answer to each question: sizes, indexes, sample and edition of a table, matches of a key, rows of a view, and the share of a filter. Today the planner asks 5 times for a read by key and 14 times for a join of two tables, and the answers can differ if somebody writes meanwhile.

- **ST-12 depends on this.** The optimizer estimates the whole plan in each pass. Without remembered answers, it evaluated the same filters again and again, and planning a join took 1 ms instead of 0.5 ms.
- **FI-52 gets what it needs:** the list of tables that the plan depends on, with their editions from *before* planning.

**ST-7. For the host**

- `DatabaseStats` gets `statistics: StatisticsStats` with the number of samples by statements and by the thread, the time they took, the checks, the new editions, and the last error of the thread.
- `Database::refresh_statistics(table_id)` checks the table at once, without waiting for the 10 seconds or for the thread. When it returns, the new sample and edition are there, whether or not a statement has used the old sample. This is for tests, and for a host that has just replaced most values of a table.

**ST-8. An estimate never makes a statement fail.** As today, a statement is planned without a sample if a page cannot be read. A check that fails leaves the edition and the old sample as they are and still moves `check_at`, so that not every write wakes the thread. It is repeated after 10 seconds, or later if the last edition is older than that: after as much time as has passed since then. So a passing error does not cost a due edition, and a damaged page does not keep the thread busy.

**ST-14. The thread.** There is one for each open database, `fdb-statistics`. It works like the [thread for the TTL of views](../src/db/view_ttl.rs).

- **Work:** a queue of tables, one after the other. For each, it checks the edition, and takes a new sample if the old one is in use.
- **Sleep:** without work, it waits for a signal and has no timer. Only if an edition is delayed or a check failed, it wakes up once more, at most 10 seconds after the last writes. So an idle app stays idle. Reading never wakes it.
- **Start:** when the database opens. If the system cannot start it, opening fails with `Error::Io`, as for the hint sweeper.
- **Stop:** dropping the last `Database` stops and joins it, before the buffer pool goes. It looks at the stop signal before each page, so closing waits for one page at most.
- **References:** it holds the buffer pool, the checkpoint gate, the catalog and its queue, but not the `Database`, which would then never close. The queue holds the IDs of tables. The thread looks up the current handle, because `TRUNCATE` replaces it, and skips a table that is gone.
- **Not for temporary tables.** They have their own small buffer pool without a checkpoint gate, and `COMMIT` or `ROLLBACK` fails with `PagePinned` if somebody else reads one of their pages. The session that owns them does the same check itself, before it plans or runs a statement. So it pays for the samples of these tables.
- **Locks:** for each page the checkpoint gate for reading and `smo_lock`, as statements do, and nothing else at the same time. It never waits for a statement. A checkpoint or a split waits for one page at most.
- **Errors:** they are counted, and the next table follows. A panic is caught for each table, so the thread goes on.
- **Memory:** the queue has each table at most once.

### 3.2 What the planner does with it

**ST-9. Choose the method of a join by its cost.** Today `lower_join` only asks whether a side has a filter. In future it compares up to three options and takes the cheapest:

| Option | Cost in microseconds, `l` and `r` are the rows of the sides |
| --- | --- |
| Hash join, with the smaller side in the hash table | 300 + reading both sides + 0.08 · `r` + 0.015 · `l` |
| Read the left side, look up each row in an index of the right one | Reading the left side + `l` · probe |
| The other way round, only for inner joins | Reading the right side + `r` · probe |

- **A probe** costs 1.5 for a complete unique key, otherwise 8 + 2.5 for each match. The matches come from `index_matches` with an unknown key. If the pages of the table do not all fit into the buffer pool, each match costs up to 70 more, as in `AccessCost`.
- **Reading a side** costs what `AccessCost` says for its index or scan. If it is not a table, count 0, because each option that is possible then has to read it.
- **`LIMIT` without `ORDER BY`:** count only the share of the outer side that is needed, but at least two batches, because scans and hash joins stop between two batches. An index join begins with as many rows as the `LIMIT` needs, so for lookups count only these, unless a filter or a semi join above makes the share a guess. At first, an index join always worked on whole batches too.
- **The constants come from this machine and a build without LTO.** Measure them again with the benchmark of [section 6](#6-implementation-and-tests). Only their ratios matter.
- **The order of the joins stays as it is.** So does everything inside a recursive step, which [decides in each round](../docs/EXECUTION.md). But better estimates can change the order there and make it slower, so [PL-19](planner.md#34-graph-queries) belongs to this. Without statistics for a table, today's rule applies.
- **`EXPLAIN` shows the rows and costs of the options** at the join, as it already does for an index.

**ST-10. Count the rows of a view.** `TableStatsProvider` gets `view_rows`. The number is the sum of the weights of all runs of the view, which each run stores. At first it was the number of entries, so a `DELETE` looked like growth until the runs were merged. **ST-9 must not come without this:** a join of a view with 20,000 rows then took 43 instead of 5 ms, because the planner looked up "100" rows in an index.

- A view has no edition. A kept plan compares the number itself, with the first two rows of the table in ST-5.
- The circuits of views still use the fixed 100 rows, see [below](#33-what-stays-as-it-is).

**ST-11. Count the rows of a join over keys correctly.** `estimate_join_rows` becomes

`l · r / max(Dl, Dr)`, where `D` = the product of the distinct values of all key columns of that side, but at most the rows of its table without filters.

If one side has a unique key, the result has at most the rows of the other one. That other side then counts only its column with the most distinct values. The product would be too large if the columns depend on each other: 10 spaces with 1,000 lists are 1,000 pairs, and not 10,000.

- **Filters on the side with the key count now.** Today `customers JOIN orders` has as many rows as `orders`, even if the filter leaves 1 of 20,000 customers. The next joins are then planned for far too many rows.
- **All columns of the key count.** Today only the first pair does, and each further one halves the result. In FRT, all joins have the form `l.space = t.space AND l.id = t.list`.
- **`Semi` and `Anti` keep their fixed half.** An estimate from the distinct values changed nothing in the trial.

**ST-12. Try the filters on the sampled rows.** The share of a scan's filters is worked out in this order:

1. **All conditions without parameters are evaluated together** on the sampled rows, with the same code as in a scan. This works for `<>`, `LIKE`, ranges, `IS NULL`, lists and calculations alike, and for conditions that belong together, such as a country and its language. Only conditions that cannot fail take part (`is_infallible_pred`), so no estimate can cause an error or call a native function.
2. **If no row passes,** multiply the shares of the single conditions. For `=`, that is at most one distinct value. The result is at most half a row of the sample.
3. **`column = $1`** counts as one of the distinct values of the column.
4. **If the conditions fix the first columns of an index,** the index knows the matches. The smaller number counts. So a rare value is recognized even if it is not in the sample.
5. **Everything else** keeps its fixed share.

**ST-13. Have more than one plan if a parameter needs it.** `o.customer = $1` can match 5 orders or 1,250. No single plan is good for both.

- **Which statements:** those with a join and with a parameter in the key of an index, unless the key is unique and complete. Since 2027-01-01 also those with a parameter in another filter, which the sample answers. For one table, a second plan made no difference in the trial, so those do not pay for it.
- **The plan remembers the matches that it assumed for each such key.** Each execution estimates the matches of the real values, with two paths through the index. That takes 1.5 µs, or up to 11 µs for a large range.
- **If all are within a factor of 8, the usual plan runs.** Fewer than 64 matches count as 64. Otherwise the statement gets a plan for these values, and keeps it for all that match about as many rows, in steps of 8. There are at most 4 such plans in a statement. After that, the usual one is used.
- **Only the estimates see the values.** The plan itself is as general as every other one, and returns correct rows for all values. Parameters that are in no remembered key or filter stay unknown. Otherwise the first execution would decide for all later ones, although they can have another value there.
- **Filters with parameters get through joins,** so that an index can count them: `c.id = $1` also gives `o.customer = $1`. The plan assumes that the value can be compared with the column. If one cannot, another plan without this filter runs, because no value may cause an error that it did not cause before.
- **A new edition removes all of them,** together with the usual plan.
- **`execute_params` knows the values when it plans.** It uses them at once and needs no second plan.

This needs FI-52, because the statement has to be able to plan again.

### 3.3 What stays as it is

- **Plans of views,** until [PL-24 of the planner](planner.md#36-materialized-views) stores the order of their joins. Durable circuits have to be built again in exactly the same way after a restart. `CatalogStats` gives them fixed sizes, and never asks the service. All formulas that change need the sample or a real number of rows, so nothing changes for circuits. A test compares them.
- **`fdb-query` without a database.** `TableStatsProvider` remains the only connection.

### 3.4 Estimates that are still wrong

**With right estimates, the planner now chooses well.** In `plan-bench` with 100,000 orders, its plans take 1.11 times as long as the best ones on average. The tables of that benchmark hide five wrong estimates, which a review on 2027-01-02 found with [other data](#appendix-a-trials):

| | Query | Rows, estimated and real | Chosen plan | Better plan |
| --- | --- | --- | --- | --- |
| ST-15 | The newest 3 % of a table by a column without an index, joined over a key | 275 and 9,000 | 81 ms | 7.0 ms |
| ST-16 | `generate_series(1, 40000)`, joined over a key | 100 and 40,000 | 79 ms | 7.0 ms |
| ST-17 | Events grouped by session, joined with the sessions | 643 and 250,001 | 546 ms | 93 ms |
| ST-18 | Customers of a rare country, a view with one row for each customer, and their events | 1,402,998 and 975 | 28 ms | 24 ms |
| ST-19 | Any table after the database was opened | 619,938 and 1,000,000 | Not measured | Not measured |

In the first three, far more rows come than expected, and each one is looked up in an index.

**ST-15. Know where the newest rows are.** *Implemented.* The 8 leaves of a sample are the first ones of 8 equal parts of the table, so none is from the last eighth. A filter such as `at > $1` on the newest rows then matches no sampled row, and counts as half a row of the sample, whether it finds 1,000 rows or 36,000.

- **The last leaf of the table is read too, as a ninth one,** and only for what follows. The 8 others and their rows stay as they are.
- **A column follows the order of the rows** if it has numbers or times, and its values rise from leaf to leaf. The sample keeps 16 values of each leaf for it, from the smallest to the largest. None of them may fall from one leaf to the next, and the largest of the first leaf has to be below the smallest of the last one. So `updated_at` does not count once 1 in 1,000 old rows was updated.
- **Comparisons of such a column with a constant** (`<`, `<=`, `>`, `>=`, `BETWEEN`) get their share from these values, and between two leaves in proportion to the `RowId` and to how full the leaves are. In a simulation with 1,000,000 rows, the newest 20 to 400,000 were estimated almost exactly if they came at regular times. With rows up to 2,000 places out of order, 647 instead of 700 was the largest error above 20 rows, and it was similar after 9 of 10 old rows were deleted.
- **The last leaf must not count as one of the 8.** Then even the newest 20 rows would be an eighth of the table, and so would a status that only the newest rows have. A join of these would no longer look them up.
- **Rows that came after the sample** count as behind its last leaf, with values that go on at the same pace. The next free `RowId` says how many they are. Otherwise "the last hour" would be empty until the next edition.
- **The other filters of the scan** are tried on the sampled rows as before, and the shares are multiplied. If an index knows fewer matches, they count as before.
- **Prepared statements use it too,** in the check of their parameters before each execution ([ST-13](#32-what-the-planner-does-with-it)). This is the query that [stayed slower](../plans/planner_rare_results.md#phase-9-filters-that-no-index-knows) after step 7 of the planner.

**ST-16. Count the rows of `generate_series` and `unnest`.** *Implemented.* They always count as 100, and as 4 for each row of the input.

- **If all arguments are constants,** or parameters whose values the plan may use, the rows are calculated: `(stop - start) / step + 1` or 0, and the length of the array. The values of a series are all different.
- **Everything else keeps the fixed numbers,** such as arguments from another table.

**ST-17. Count values that lie together.** *Implemented.* Today only values that were seen once are scaled up to the whole table. Rows that are written together often share a value, such as the events of a session. Each value is then seen several times on its leaf, and nothing is scaled. The distinct values become

`min(√(N/n) · once + N/n · together + others, N · changes / pairs)`

- `N` and `n` are the rows of the table and of the sample. `together` are the values that were seen several times, but only on one leaf. `changes` is how many of the `pairs` of neighbours on a leaf are different, as in the [estimate of an index](../docs/SQL_INTERNALS.md#column-statistics-eng-6).
- **The second part is a limit,** because a table cannot have more values than runs of equal ones.
- **If values fill whole leaves, today's formula stays:** with fewer changes than sampled leaves, one change more or less is hundreds of values. Integers in the order of the rows are the exception, because they cannot have more values than `largest - smallest + 1`.
- **With a single sampled leaf, today's formula stays as well.** It cannot tell whether a value comes back.
- **If the column follows the order of the rows** (ST-15), `once` is also scaled with `N/n`, because its values do not come back. So a time without an index counts as unique.
- **An index still knows better,** and replaces the estimate for its first column.
- **In a simulation** with 12 columns of 1,000,000 rows, the estimate was wrong by a factor of 1.7 on average instead of 15.9, and for none of them more than before:

| Column | Real | Today | New |
| --- | --- | --- | --- |
| Runs of 4, as for sessions | 250,000 | 640 | 247,649 |
| Runs of 2,000, as for days as a number | 500 | 11 | 500 |
| The same days as text | 500 | 11 | 11 |
| Unique, in the order of the rows | 1,000,000 | 50,596 | 1,000,000 |
| Random of 50,000 | 50,000 | 47,861 | 51,368 |
| Runs of 3 with a random value of 50,000 | 49,932 | 965 | 328,639 |
| Random of 1,000,000 | 631,771 | 50,442 | 50,442 |

The days as text are not one of the 12. The last two stay wrong by a factor of 6.6 and 12.5. Eight leaves cannot tell whether such values come back elsewhere.

**ST-18. Know the keys of a view.** *Implemented.* Since ST-10 the planner knows how many rows a view has, but nothing about its columns. So a join over its key ignores the filters of the other side, as joins of tables did before ST-11.

- **The unique keys come from the definition alone,** such as its `GROUP BY` or `DISTINCT`, and never from an index, which can be dropped while the view lives. That is the rule of [PL-23](planner.md#36-materialized-views). They are worked out once, when the view is registered, from the plan that it keeps anyway. `TableStatsProvider` gets `view_keys`.
- **A key of one column has as many distinct values as the view has rows.** A column that comes unchanged from a table has at most those of the table. All others, such as sums, stay unknown.
- **The rewrites use the keys as well.** An unused `LEFT JOIN` to a view goes away ([PL-8](planner.md#33-rewriting-queries)), and so does `DISTINCT` over its key. Both stay today.
- **This is more than an estimate:** a wrong key gives wrong rows. So it needs the tests of PL-8, and every state of an asynchronous view has to keep the key.
- **Filters on a view keep their fixed shares.** Whether that matters was not measured.

**ST-19. Know the size of a table after opening.** *Implemented.* The rows are the leaves times the rows per leaf. These are learned when a leaf is split, by `VACUUM`, and when one cursor reads the whole table. After opening, they are guessed from the layout until then. Scans with several threads divide the table, so not even a `COUNT` over all rows corrects it: a table of 50,000 rows stayed at 26,980.

- **The sample sets the rows per leaf** if nothing else has. It has counted the rows on its leaves anyway.
- **The statement that takes the first sample asks for the size after it,** so that its own plan is right too.
- **The rows of the last edition are corrected in the same step.** Otherwise the next check could take the correction for growth, and plan everything again.
- **Statements that need no sample keep the guess.** The choice between index and scan depends on the matches and the leaves, and neither uses the guess.
- **The leaves of a large table are extrapolated** from two inner pages above them. The last one counts for itself, because it can have twice as many leaves as the others. With [only the one in the middle](../plans/statistics_estimates_results.md#the-size-of-a-large-table-can-still-be-wrong-by-a-third), 770,319 of the 1,000,000 events above were expected, and now 980,657 are.

**The circuits of views stay as they are** ([3.3](#33-what-stays-as-it-is)). ST-15, ST-17 and ST-19 need a sample, which they never have. For ST-16 and ST-18, `CatalogStats` keeps the fixed numbers and returns no keys.

## 4. Cost and benefit

**Queries,** 100,000 orders with 300,000 items and 20,000 customers. Median of the execution, without planning:

| Milliseconds | Today | ST-9 to ST-12 | With ST-13 | Best plan |
| --- | --- | --- | --- | --- |
| Orders with the status `done` (95 %) and their customers | 166 | 7.1 | 6.6 | 6.1 |
| Orders with the status `open` (3 %) and their customers | 5.0 | 2.5 | 2.3 | 2.1 |
| Orders with the status `$1` of a country `$2`, the country is rare | 189 | 3.0 | 3.9 | 1.2 |
| One customer `$1` and its orders with the status `$2` | 196 | 0.02 | 0.03 | 0.02 |
| One customer, its orders, their items and products | 4.5 | 0.14 | 0.13 | 0.13 |
| Sum of all items for each category of products | 562 | 4.7 | 4.8 | 4.5 |
| All gold customers with their open orders, if any (`LEFT JOIN`) | 14.1 | 2.8 | 2.8 | 2.0 |
| The newest 20 orders with their customers | 192 | 8.5 | 9.4 | 7.0 |
| Tasks of a large space, two-column keys, both sides filtered | 89.6 | 4.2 | 4.8 | 1.9 |
| Items of all orders of a customer with 1,250 orders | 21.7 | 21.6 | 4.4 | 3.7 |
| Customers with a failed order (`EXISTS`) | 2.3 | 1.8 | 1.8 | 1.7 |
| Orders of a customer with 5 orders | 0.05 | 0.06 | 0.06 | 0.05 |
| A view with 20,000 rows and all customers | 7.0 | 7.7 | 8.5 | 6.3 |

- **On average over the best plan of each query:** 6.2 times today, 1.35 times with ST-9 to ST-12, 1.26 times with ST-13. More than 1.5 times: 25, 8 and 5 of the 38 queries.
- **With 600,000 orders,** the times grow with the tables, and the ratios stay. The orders with the status `done` go from 1,232 to 65 ms, and one customer with its orders from 1,069 to 0.02 ms. With 3,000 orders, the average goes from 3.9 to 1.2 times the best plan.
- **What each part contributes.** The average without it, compared with 1.35 for ST-9 to ST-12 together:

| Without | Average over the best plan | Queries over 1.5 times |
| --- | --- | --- |
| ST-9, the method of a join | **7.7 times** | 28 |
| ST-12, filters on sampled rows | 1.7 times | 14 |
| ST-10, rows of views | 1.5 times | 10 |
| ST-11, joins over keys | 1.45 times | 7 |

**What gets worse**

- **Planning a join takes 0.2 ms more,** 0.49 instead of 0.28 ms in the middle, and up to 0.5 ms more. This matters for joins as SQL text that read only a few rows. A prepared statement pays it once.
- **Two of the 38 queries were slower in every run:** a view joined with all customers (7.0 → 7.7 ms), and 20 items of a large customer with `LIMIT` (0.32 → 0.91 ms), where the hash join cannot stop early. A few others varied by some tenths of a millisecond in both directions.
- **The sample of a join can be older than today,** by up to a doubling of the table. Its estimate still follows the number of rows. It is wrong if the new rows have other values than the old ones.

**The service itself.** The prototype had no thread yet: statements took the samples and made the checks. So the samples and checks below are what the thread will take over:

| | Today | Prototype |
| --- | --- | --- |
| Samples while a table grows to 30,000 rows, reads by key | 145 | 0 |
| Reads by key as SQL text, longest | 5.7 ms | 0.2 ms |
| Reads by key as SQL text, median | 0.136 ms | 0.111 ms |
| First statement after opening | 3.8 ms | 1.1 ms |
| Samples while a table grows to 60,000 rows, a join as SQL text after every tenth | 223 | 12 |
| Joins of these 6,000 that took more than 1.5 ms, and the longest | 189, 7.4 ms | 7, 3.1 ms |
| Checks of an edition while a table grows to 30,000 rows | | 24, 2 µs each. 7 editions, and 12 new plans for 2 prepared statements |
| 40,000 rows into and out of a queue in 2.4 s, `VACUUM` after each 1,000 | | 600 checks, 1 µs each. No edition, because of the 10 seconds |

- **Each written row:** one more atomic addition and a comparison. Inserts were not slower in the prototype. Waking the thread comes on top, once for each quarter of the rows, and has not been measured.
- **What the thread saves:** the pauses of 1 to 3 ms, which were 12 in 6,000 joins. Only the first sample of a table still falls to a statement. With wide rows or a slow disk, the pauses would be longer, but that has not been measured.
- **What the thread costs:** the start, stop and locks above. It can also take a sample that nobody uses afterwards, at most one for each table.
- **Memory:** 40 bytes per column, and the sampled rows. For a table with 20 columns that is 50 to 100 KB, and never more than 256 KB, or 16 MB for the rows of all tables. Only tables that are joined or grouped have a sample.

## 5. Not part of this

| What | Why not now | When |
| --- | --- | --- |
| **Keep the plans of SQL text** | A read by key takes 0.11 ms as SQL text and 0.008 ms prepared. With FI-52, a session could keep the last plans by their text, because they keep up with the data by themselves. It has nothing to do with statistics | After FI-52, as [PL-22](planner.md#35-the-time-for-planning) of the planner spec |
| **Joins that change their method while they run** | An index join could count its rows and continue as a hash join if there are too many. This would correct every wrong estimate, also of parameters without an index. It is a new operator with its own memory and spilling | If wrong estimates remain a problem after this |
| **An order of joins that knows index joins** | `combine_dp_entries` counts each table as if it were read completely. With correct rows (ST-11) it still found the best order in the trial, or one close to it | With the [new planner](planner.md#31-the-new-stage) (PL-2) |
| **Learn from executions** | Could correct estimates, but it needs a slow execution first, and counters in all operators | |
| **Frequent values and histograms** | The sampled rows answer the same questions, and more. They cannot tell values apart that are rarer than one in 512, but an index can | If such values without an index matter |
| **Keep the distinct values of an index** | Read when they are needed, they are always right | To make `prepare` faster. With two indexes and 100,000 rows, they are 0.17 of 0.22 ms |

**Alternatives that were not chosen**

| Alternative | Why not |
| --- | --- |
| Only better estimates, without ST-9 | Queries got even slower, 7.7 instead of 6.2 times the best plan. The method of a join does not ask for estimates, and so better ones only change the order of the joins, and not always for the better |
| Only ST-9, without better estimates | Brings most of the benefit, but makes joins with views 9 times slower. And a statement that is planned again after growth can still get slower, from 0.2 to 3.5 ms in the trial |
| `ANALYZE` with stored results, as in SQLite and PostgreSQL | Somebody has to run it. Until then plans are based on old numbers, which is the very problem |
| Statements take all samples themselves, without a thread | This was the first version. It needs no start, stop and queue, but one statement pauses for 1 to 3 ms with each doubling of a joined table. The first statement after the 10 seconds also had to look at the clock |
| Sketches of all values, kept up to date by each write | Always current, but each write pays for each column, and a deleted value cannot be taken out |
| Exact number of rows | Every commit would have to change it, and it depends on the snapshot. The estimate is good enough |
| Compare the distinct values of all indexes for a new edition | This was the first version of ST-5. Each check then read all indexes, which took 60 µs instead of 2, and did not notice other values in columns without one |

## 6. Implementation and tests

The steps are in the order of their benefit. Each one is useful alone. Step 1 is in the [plan of the planner](../plans/planner_plan.md), and the others are in the [plan of the statistics](../plans/statistics_plan.md). [The order of all steps](../plans/implementation_order.md) differs a little, because the correction of a wrong result comes early.

| Step | Content | Benefit |
| --- | --- | --- |
| 1 | ST-10, ST-11, then ST-9, in the [new stage of the planner](planner.md#31-the-new-stage) if that is built (PL-1) | **Most of it:** from 6.2 to 1.7 times the best plan. Needs nothing from the service |
| 2 | ST-1 to ST-6, ST-8 and ST-14 | Fewer samples, none without need, and hardly a pause |
| 3 | ST-12 | To 1.35 times the best plan. FI-52 needs it for joins |
| 4 | ST-7, together with FI-52 | Prepared statements keep up with their tables |
| 5 | ST-13 | To 1.26 times, for parameters with very different frequencies |
| 6 | New queries for `plan-bench`, see below | Shows the errors of [3.4](#34-estimates-that-are-still-wrong), which it hid before |
| 7 | ST-16, then ST-15 | The query of each was about 11 times faster with the better plan |
| 8 | ST-17, which needs the order of ST-15 | The same, about 6 times |
| 9 | ST-18 | Little in the review, but views lose joins that nobody needs |
| 10 | ST-19 | Right sizes after opening. Its effect on plans is not known |

All steps are done. Steps 6 to 10 are in [a plan of their own](../plans/statistics_estimates_plan.md), which takes ST-19 first after the benchmark, so that the others are measured with the right sizes.

**A benchmark comes with step 1,** `plan-bench` in `src/bin/`. It runs the queries of the trial with each method of a join, and prints for each query how far the chosen plan is from the best one. This is how the constants of ST-9 are measured, and how a later change shows its effect. A hidden setting for tests forces the method. Like the other benchmarks it gets its directory from `bench_tmp::local_tmp`, and is listed in [bench_tmp_tests.rs](../tests/bench_tmp_tests.rs).

**Step 6 extended it** with queries for [3.4](#34-estimates-that-are-still-wrong), and it closes and opens the database between loading and measuring. A version by hand must not share the wrong estimate. "3,000 tasks from `$1` on" did so: both versions took 9.7 ms, and the ratio was 1.00. It is now measured with each method instead. [These methods were not always forced](../plans/statistics_estimates_results.md#the-forced-columns-were-not-forced) for queries with parameters, which is corrected as well.

**Done when**

Planner:

- in `plan-bench` with 100,000 orders, the average is at most 1.5 times the best plan after step 3, and no query takes more than twice as long as today, unless it is less than 1 ms;
- tests with `EXPLAIN` show the chosen method for: a rare and a frequent value on each side, both sides filtered, a join over two columns, a view with 100 and with 20,000 rows, `LIMIT`, and three tables of which one has a single row;
- a filter that would fail for a sampled row, or that calls a native function, changes neither the result nor the error of a statement, and the function is not called while planning;
- a prepared join with one parameter alternates between a value with 5 and one with 1,250 matches. Each has its own plan, and both return the rows of a statement without optimization. A fifth group of values uses the usual plan;
- the random queries in [random_sql_tests.rs](../tests/random_sql_tests.rs) return the same rows with each method of a join;
- the circuits of all views in the tests are the same as before, step by step.

Estimates of [3.4](#34-estimates-that-are-still-wrong):

- in `plan-bench`, the new queries take at most twice as long as the best plan, and no other query takes more than 1.5 times as long as before, unless it is less than 0.1 ms;
- the newest 0.3, 3 and 12 % of a table are estimated within a factor of 2, as a literal and as a parameter, and also if a tenth of the rows came after the sample. The newest 20 rows are still looked up;
- a column with random values, one with a single value, and one with only `NULL` do not count as following the order of the rows;
- the columns of the simulation get the distinct values of ST-17 within a tenth, in a unit test of `TableSample`;
- `generate_series` with an empty range, a negative step and the largest numbers is estimated without an overflow;
- an unused `LEFT JOIN` to a view with `GROUP BY` goes away, and one to a view with `UNION ALL` stays. The random queries read views too, and return the rows of `prepare_unoptimized`. A prepared statement still returns the right rows, or the same error as today, after the view was dropped and created with another key;
- after opening, a table of 1,000,000 rows is estimated within a factor of 1.25 by the first join that reads it, and this leads to no new edition;
- preparing the queries of `plan-bench` takes at most 0.05 ms longer in the middle;
- the circuits of all views are still the same.

Service:

- a table grows row by row to 60,000 rows, and a join as SQL text runs after every tenth. There are at most 12 samples, only the first by a statement, and the estimated rows in `EXPLAIN LOGICAL` keep up with the table;
- after opening, reads by key, `UPDATE` and `DELETE` on one table, and prepared ranges take no sample at all. The numbers in `DatabaseStats` show it;
- `long_values_count_as_distinct_in_column_statistics` and the unit tests of `TableSample` pass unchanged. A sample that is scaled later gives the same numbers as one with today's formula;
- the edition goes up for a doubling at once, and for growth by half after 10 seconds. It does not go up more than once within 10 seconds for a table that shrinks and grows by turns below its largest size;
- **all rows are updated within 10 seconds of an edition, and then nothing is written anymore.** After the 10 seconds there is a new edition, without any statement in between, and then the thread sleeps without a timer. The same for a table of which half is deleted. The test sets the clock of the service instead of waiting;
- a table that is no longer joined loses its sample with the next edition, and the thread takes no more for it;
- a database that is only read never wakes the thread;
- dropping the `Database` ends the thread, also while it samples and while an edition is delayed. A table that is dropped meanwhile does no harm;
- with the thread stopped by the hidden setting, all queries return the same rows;
- `VACUUM`, `TRUNCATE`, `ALTER TABLE` and a rollback are followed by correct estimates, for temporary tables as well. The numbers of a table do not go down after any of them;
- the thread never reads a page of a temporary table;
- eight threads read and write the same table, which is sampled and checked meanwhile. No deadlock, and `concurrency_tests` pass in release mode;
- a damaged page leads to a plan without a sample, and not to an error of `prepare`;
- all other tests pass, and changed plans in expected outputs are explained.

**Tests with another expectation.** Three tests expect a certain plan or order for tiny tables, and get other but equally good ones. Those of FI-52 come [on top](frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change).

- `sql_index_nested_loop_join_planner_and_execution` in [sql_index_tests.rs](../tests/sql_index_tests.rs), with tables of 2 and 3 rows: the other side is looked up;
- `a_join_still_looks_up_rows_by_their_key` in [derived_filter_tests.rs](../tests/derived_filter_tests.rs): a hash join for 490 of 3,292 tasks and 49 lists. The test needs fewer matching tasks;
- `g1_permanent_ctas_truncate_and_multi_table_dml` in [sql_query_tests.rs](../tests/sql_query_tests.rs): the rows of an `UPDATE ... RETURNING` come in another order. The test has to sort them.

**Documentation.** [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md#53-statistics-cardinality-and-unique-key-propagation-cratesfdb-querysrcsqloptstatsrs): the statistics, the formulas for filters and joins, and the choice of the method of a join. The metrics in [OPERATIONS.md](../docs/OPERATIONS.md#monitor-runtime-metrics), the new method in [RUST_API.md](../docs/RUST_API.md), parameters in [SQL.md](../docs/SQL.md#prepared-statements-sqlsessionprepare), "edition" in [GLOSSARY.md](../docs/GLOSSARY.md), and `plan-bench` in `AGENTS.md`. New files need an entry in [layer_tests.rs](../tests/layer_tests.rs).

## Appendix A: Trials

Made on 2026-12-30 on a virtual machine with 7 processors and a local ext4 disk. Release build with 256 code units and without LTO, so compare the numbers with each other and not with those of other builds. The programs are not part of the repository.

**Queries**

- **Data:** `customers` (20,000, with a country that 60 % or 0.1 % have), `products` (2,000), `orders` (100,000, a quarter of them from 20 customers, 95 % with the status `done`), `items` (300,000), a materialized view with the sum for each customer, and `lists` (5,000) and `tasks` (100,000) in 20 spaces with keys that begin with the space. All with indexes on their foreign keys. Values that should look random came from `hash64`.
- **Queries:** 38, with joins of two to four tables, `EXISTS`, `LEFT JOIN`, groups, `LIMIT`, views and parameters. Joins are over-represented on purpose, because a query on one table already chooses its index by cost.
- **Best plan:** the fastest of all that were tried for a query: today's, a hash join, an index join from each side, each with today's and with the new estimates, and the prototype's. A better one with another order of the joins may exist.
- **Times:** median of at least 3 executions in 40 ms. A plan that was 8 times slower than the best one ran only once. Averages are geometric. Between runs they varied by about 0.05 for the prototype, and from 5.7 to 7.1 for today.
- **Prototype:** ST-9 to ST-13 as above, but: one row of four instead of 512 rows, values of all lengths, no cost for pages that are not in the buffer pool, filters evaluated value by value, and no plans for views that grow.
- **Other sizes:** measured with 31 of the queries and an earlier state of the prototype, before `LIMIT` and joins over several columns. With 600,000 orders, only the queries on `orders` and `customers` ran, because loading the rest took too long.

**Service**

- **Prototype:** counted changes, kept samples, sizes without samples, editions, and answers that are remembered per statement. **Not in it:** ST-7, `VACUUM` and `TRUNCATE` in ST-2, locks per page, and the distinct values of an index in a kept sample.
- **Growth:** `tasks` with 7 columns and 4 indexes, filled row by row from empty to 30,000 rows. After each row a prepared read by key, after each tenth one as SQL text. The runs with a join used a table with 5 columns and 3 indexes that grew to 60,000 rows, joined with one of 500 rows. They were made twice, in turns, and the larger times are given. These runs were made before ST-9 to ST-13 were added.
- **First statement:** `prepare` of a read by key directly after opening, median of 7. The files were in the cache of the operating system.
- **Checks:** a table with 3 indexes. First 30,000 rows one by one, with a prepared query after every tenth. Then 40 times 1,000 rows that were inserted and deleted, with two prepared queries after every tenth.
- **The 10 seconds:** 20,000 rows with two indexes. All rows were updated right after the first edition, so that the other index became the better one, and `VACUUM` ran.

**Tests.** 20 programs that concern plans, joins, prepared statements, views, rights, recovery and concurrency ran with everything switched on, in a debug build. 1,533 tests passed, among them all unit tests of both crates and the random queries. 6 failed: the three in section 6, and three because of FI-52. No test returned wrong rows.

**Not measured:** a cold disk, wide rows, tables larger than the buffer pool, and several threads.

**Review of 2027-01-02**

- **Based on:** fdb `c234c31`, on a virtual machine with 16 processors and a local ext4 disk. Release build of the repository, with the default buffer pool of 512 pages. Medians of 5 executions, and for ST-15 of 6 after the first one.
- **Data:** 1,000,000 events of 50,000 users and 250,001 sessions, 4 events after each other for each session. 300,000 log entries with rising times, and a view with the sum for each user. Indexes only on the primary keys and on the user and the value of an event. The database was opened again after loading.
- **Better plan:** the same query with a hash join, which `+ 0` at the key forces. For ST-18, the users were computed first with `MATERIALIZED`.
- **The simulation** of ST-15 and ST-17 is a program outside of fdb, with 320 rows per leaf and the 8 leaves of today, for ST-15 with the last one as well. "Today" is the present formula on the same leaves. Nothing of 3.4 was built into fdb.
- **Checked, and left as it is:** reading 1,000 rows through an index takes about as long as a scan of the events, and the costs expect that at 620. An order for 10 tables around one takes 3.9 ms to plan.
