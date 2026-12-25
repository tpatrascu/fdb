# Improvements for FRT, part 2: what the first step of the store found

**Status:** FI-15 to FI-17 are implemented since 2026-12-25 ([results and differences](../plans/frt_improvements_results.md#18-fi-15-to-fi-17--what-the-first-step-of-the-store-found)). The text describes the state before that. The numbers continue those of [part 1](frt_improvements.md).
**Based on:** commit `e2eed3d`, its code and documentation, measurements and trial patches ([appendix A](#appendix-a-measurements)).

The [store of FRT](../../frt/specs/frt_store.md) runs the SQL of several apps in one process, and some of them may be hostile. Its first step is built and measured ([results](../../frt/plans/store_s1_results.md)). Three of the problems found can only be solved in fdb. FRT has no workarounds for them, but tests that wait.

## 1. Summary

| # | Improvement | For | Measured today | When |
| --- | --- | --- | --- | --- |
| [FI-15](#fi-15-the-key-of-an-index-scan-must-not-reveal-hidden-rows) | The key of an index scan does not reveal hidden rows | Security | Whether a query fails depends on a row that the user cannot see | Before step S2 of the store |
| [FI-16](#fi-16-remove-row-versions-that-nobody-can-see) | Row versions that nobody can see are removed, also while an older query is open | Security | One open query, and a row can change only 230 to 803 times | Before step S2 of the store |
| [FI-17](#fi-17-a-large-sort-ends-soon-after-it-is-cancelled) | A large sort ends soon after it is cancelled | Security | Up to 0.3 s with 64 MiB, 2.1 s with 256 MiB | Before step S2 of the store |

**Recommended order:** FI-15 first, because it is the only one that reveals data, and the change is small. Then FI-16, because one app can stop the writes of all others with it. FI-17 only delays others.

## 2. Security

### FI-15: The key of an index scan must not reveal hidden rows

**Problem.** A user with rights to some rows of a table can find out what the other rows contain. In this example, the user may see only rows with `price > 10`, so row 50 is hidden:

```sql
CREATE TABLE t (id BIGINT UNSIGNED PRIMARY KEY, title VARCHAR, price BIGINT);
CREATE INDEX i ON t (title);
INSERT INTO t VALUES (1, 'visible', 50), (50, 'secret', 5);
GRANT SELECT ON t TO app WHERE price > 10;

-- As app, with $1 = 'x'
SELECT id FROM t WHERE title >= 's' AND title < 't' AND id = CAST($1 AS BIGINT UNSIGNED);
```

| Title of the hidden row | Index that the planner chooses | Answer |
| --- | --- | --- |
| `'other'`, outside the range | `i` | No rows |
| `'secret'`, inside the range | `t_pkey` | `cannot cast 'x' to UINT64` |

The error says that a hidden title is in the range. By making the range smaller step by step, the user can find the title itself. `id = $1 + 3` with the largest `UInt64` works in the same way.

Two things come together:

1. **The choice of the index depends on all rows,** also on hidden ones. `index_matches` ([stats.rs](../src/sql/stats.rs)) looks up the constant range in the index. With no entries in the range, `i` is cheaper. With at least one, the primary key is.
2. **The key of an index scan is computed before any row is read.** `IndexScanSource::new` calls `index_key_bounds` ([scan.rs](../src/exec/storage/scan.rs)), which returns the error of `CAST($1 …)`. As a filter, the same expression is computed only for rows that passed the filters before it. Here there are none, so nothing fails.

This gets around the rule of the [boundaries](../docs/SQL_INTERNALS.md#boundaries) that an error cannot reveal a hidden row.

**Proposal.** An index only makes a query faster, so its key must not be able to fail:

- **If the key cannot be computed, the scan reads the whole index.** All conditions of the key are also in `pushed_filters`, so the result stays correct. The error then comes from the filter, and only if a row gets that far.
- `index_key_bounds` has two more callers. `index_cost` and `index_matches` already ignore the error and need no change.
- The scan can become slow, but only for a query whose key cannot be computed. It can still be cancelled. Reading the table instead of the index would be faster, if that is easy to do at this point.
- **Check the other places that compute something before the rights are applied:** the bounds on `_row_id`, the keys of an index join (`inlj.rs`), and the search for rows in `UPDATE` and `DELETE`. I have not examined them.

**What stays.** The chosen index still depends on hidden rows, so the time that a query takes can still say something about them. `EXPLAIN` is not a problem, because users cannot run it. Estimates without hidden rows would be a much larger change, and I do not propose it.

**Trial.** With `Some((Vec::new(), None))` as the key after an error, all queries above give the same answer for both titles, with and without the index on `title`. `permission_read_tests`, `permission_write_tests` and `sql_index_tests` pass.

**Done when**

- a test compares two databases that differ only in hidden rows, and every query gives the same rows or the same error in both. It covers equality and range keys, indexes with several columns, joins, views, `UPDATE` and `DELETE`, with and without indexes;
- a visible row for which the expression fails still causes the error;
- queries with valid keys are as fast as before.

### FI-16: Remove row versions that nobody can see

**Problem.** All versions of a row stay on one leaf. While a query is open, vacuum keeps every version that was replaced after the query began. If a row changes often, its versions fill the leaf, and every further change fails with `PageVersionChainFull`. It does not matter which table the query reads:

| Table of the changed row (page of 32 KiB) | Changes until the error, while a query on another table is open |
| --- | --- |
| Two numbers | 803 |
| Five numbers | 501 |
| Two numbers and a text of about 50 bytes | 230 |
| Two numbers, no query open | No error in 20,000 changes |

After the query has ended, the next change works again.

In FRT, every batch of changes updates one row of its space. A single open query therefore stops all writing after 191 batches, for all apps that use the space. An app may keep a query open for 30 s and then begin the next one. [Transactions](../docs/TRANSACTIONS.md#version-co-location-and-errorpageversionchainfull) and [Operations](../docs/OPERATIONS.md) describe the limit and advise to end old snapshots, but the store cannot do that without breaking queries that are allowed.

**Most of these versions are of no use.** The open query sees the version from its beginning, and new transactions see the newest one. Nobody can ever see those in between.

**Proposal.** `classify_vacuum_slots` ([txn.rs](../src/mvcc/txn.rs)) knows only the oldest reader. It should look at all of them:

- **A version is also dead if no reader is between its creation and its deletion.** Both must be committed. Readers are the timestamps in `active` and `retained_history`, and `published_commit_ts` for all transactions that begin later.
- To test it, take the first reader that is not older than the creation. The version is dead if it was deleted before that reader. A sorted list of the readers, made once per leaf under the lock that is held anyway, makes this a binary search.
- The number of versions of a row then depends on how many readers with different timestamps are open, and no longer on the number of changes.
- Vacuum of the leaf, inline vacuum and `leaf_index_entries` all use this function, so all three profit.

**Risks to check.** Today, an old reader also protects versions for anybody who reads history without being registered. With the change, it no longer does. The scan for the first contents of a view registers itself with `retain_history`. The other readers of history, recovery and the CDC slots need the same check.

**Trial.** With this rule, 20,000 changes succeeded for all three tables while a query was open. `recovery_tests` pass. In `mvcc_tests`, one test fails as expected: `failed_version_append_cannot_commit_a_deletion` fills a leaf with versions that nobody sees. It needs a new way to do that, for example one reader per version.

**Done when**

- a row can change 100,000 times while a query is open, and the query still returns its old contents;
- random tests with many readers of different ages, aborted transactions, `VACUUM`, `CREATE INDEX` and restarts find the same rows as a model;
- commits with 100 open readers do not get slower in a way that can be measured;
- the two documents describe the new limit.

### FI-17: A large sort ends soon after it is cancelled

**Problem.** A query with `ORDER BY` collects rows up to its memory limit and then sorts them in one step that cannot be stopped. This is `sort_by` of the standard library in `sort_batch_indices` ([sort/mod.rs](../crates/fdb-query/src/exec/pipeline/sort/mod.rs)) and in [sort/flush.rs](../crates/fdb-query/src/exec/pipeline/sort/flush.rs). Both look at the cancellation only before and after it.

Time from the cancellation to the end, for 24 cancellations each:

| Memory limit | `ORDER BY`: median | `ORDER BY`: longest | Queries without a sort: longest |
| --- | --- | --- | --- |
| 8 MiB | 10 ms | 49 ms | 0.15 ms |
| 16 MiB | 12 ms | 108 ms | 0.16 ms |
| 64 MiB | 91 ms | 295 ms | 0.13 ms |
| 256 MiB | 92 ms | 2.1 s | 0.15 ms |

FRT gives a query 64 MiB and needs it to end within 50 ms after its time is up. There, it took up to 0.44 s. Until then, the query holds a thread and memory that other apps wait for.

**Proposal.**

- **Sort in steps.** Sort runs of 4,096 rows, then merge them, and look at the cancellation after each run and every 4,096 merged rows. `stop::sort` ([stop.rs](../crates/fdb-query/src/exec/stop.rs)) already works like this for views. It requires that no two rows are equal, so the row number has to decide between equal keys. It also checks only inside `stop::polling`, so queries need a version that takes the `ExecContext`.
- **Count the memory for merging,** which is 4 bytes per row.
- **Do the same around the sort.** Joining the collected batches (`concat_staged_batches`) and creating the keys (`encode_columnar_sort_key`) also run over all rows without looking at the cancellation. The trial shows that the sort alone is not enough.
- **The fallback for mixed types,** `try_sort_by`, needs the check too. Window functions also use it.
- Other places that sort with the standard library are `window/ram_eval.rs`, `keyed_state.rs`, `multiway_join.rs` and `agg/acc.rs`. I have not measured them.

**Trial.** Only the two sorts were changed:

| Memory limit | Median | Longest |
| --- | --- | --- |
| 8 MiB | 7 ms | 19 ms |
| 16 MiB | 11 ms | 31 ms |
| 64 MiB | 25 ms | 92 ms |
| 256 MiB | 67 ms | 458 ms |

So with 64 MiB, the target of 50 ms is not reached yet. What takes the remaining time was not measured. According to the code, it should be joining the batches and creating the keys. Sorts that run to the end did not get slower: 3 million rows took 2.4 s instead of 2.8 s with 16 MiB, and 4.6 s instead of 5.3 s with 256 MiB. These times vary by up to a factor of two, so they do not show a gain. `spill_tests` pass.

**Done when**

- each query with a sort, window function or ordered aggregate ends within 50 ms after it is cancelled, with memory limits of 8 to 256 MiB and a release build;
- the order of equal rows stays as it is today;
- sorts that run to the end are at most 5 % slower.

## 3. Tests in FRT that wait

They are ignored until the improvement is on `main`. FRT then removes `#[ignore]`:

| Improvement | Test in `frt-store` |
| --- | --- |
| FI-15 | `a_failing_calculation_does_not_tell_what_hidden_rows_contain`. The exception in `frt-sim/src/twins.rs` also goes away |
| FI-16 | `writing_goes_on_during_a_long_query`, `a_hostile_app_does_not_stop_another_one_in_its_space` |
| FI-17 | `time_is_limited_for_large_sorts` |

With the trial patches, a release build of FRT passed the three tests for FI-15 and FI-16. The one for FI-17 failed narrowly, because the query ended 54 ms late instead of at most 50 ms. Each test ran once.

## Appendix A: Measurements

Made on 2026-12-25 on a virtual machine with 8 cores and a local disk (i7-1165G7). fdb at `e2eed3d`, release build, inside the test process and without FRT. The numbers for FRT come from its own [results](../../frt/plans/store_s1_results.md).

- **FI-15:** the queries above, run by a session with the user `app`. `EXPLAIN`, run by the host with the condition of the rights added by hand, showed the chosen index.
- **FI-16:** a stream over a table with 50,000 rows stayed open after its first batch. Meanwhile, `UPDATE one SET n = n + 1 WHERE id = 1` ran in a table with one row, each time as its own transaction. Single runs.
- **FI-17:** `SELECT n FROM generate_series(1, 1000000000) AS s (n) ORDER BY n * 7919 % 1000003` with one worker thread, cancelled after 100 to 491 ms. The queries without a sort were a join and a count. For whole sorts, the median of five runs with 3 million rows.

**Trial patches.** They were made in a temporary copy, only to see whether the ideas work, and are not in this repository. All three were in the same copy. Of fdb's own tests, I ran `permission_read_tests`, `permission_write_tests`, `sql_index_tests`, `mvcc_tests`, `recovery_tests`, `spill_tests` and `hostile_app_tests` with them.
