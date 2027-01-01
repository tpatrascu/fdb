# Results of the statistics service

- **Plan:** [statistics_plan.md](statistics_plan.md), in the [order of all plans](implementation_order.md)
- **Machine:** virtual machine with 16 processors, databases on a local ext4 disk

## A1: commit `Ask for statistics once, and take samples only when needed (ST-4, ST-6)`

- `TableStatsProvider::column_stats` is separate from `table_stats`, and `compute_meta` only calls it for plans that need it.
- `PlanAnswers` remembers the answers while a statement is prepared.

| Test | What it shows |
| --- | --- |
| `each_question_is_answered_once_and_only_joins_and_groups_take_samples` | After opening, a read by key, a range with `ORDER BY ... LIMIT`, `UPDATE`, `DELETE` and a prepared range take no sample. A join of two tables takes two, and asks no question twice |

**Deviations**

- **The counter is in `src/sql/stats.rs`,** and not in a provider for tests. So the test covers the real `SessionCatalog`.
- **`PlanAnswers` has no `index_epoch` and no `edition` yet.** B2 and A2 add them, as the plan says.

**Checks:** `cargo fmt --all -- --check` and both runs of `cargo clippy --locked` with `-D warnings` pass. All 2,108 tests pass, but two did not in the first run:

- `a_worker_ends_soon_while_it_waits_to_try_again` allows one second for stopping, and the machine was busy with other builds. Alone it passed five times out of five.
- `a_new_view_holds_up_commits_no_longer_than_its_limit` expects code without optimisation to be slow. To save time, the tests ran with `opt-level = 1` and debug assertions. With the normal `dev` profile it passes, and from here on it always runs with that.

## B1: commit `Let the plan of a prepared statement be replaced`

`PreparedStatement` holds an `Arc` of a `PlannedStatement`, and its clones share it. An execution takes it once. Behaviour is the same as before.

**Deviations**

- **`PreparedStatement` is in a new file,** `src/sql/prepared.rs`. `sql/mod.rs` is long already.
- **The text of the statement and the lock for planning come with B2,** which is the first to use them.
- **`plan_statement_unoptimized` is gone,** and `plan_statement` is no longer public. Nobody used them outside of the crate.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and all 2,108 tests pass.

## B2: commit `Plan a prepared statement again when an index comes or goes (FI-52)`

**The wrong result is gone.** `SELECT DISTINCT k FROM d WHERE v = $1` no longer returns a value twice after the unique index on `k` was dropped.

| Test | Without the change |
| --- | --- |
| `distinct_is_correct_after_its_unique_index_is_dropped` | Returned three rows instead of two |
| `a_unique_index_that_is_dropped_just_before_the_snapshot_is_noticed` | The same, with a hook between the choice of the plan and the snapshot |
| `a_statement_uses_a_new_index_and_goes_on_without_a_dropped_one` | Scanned the table, or failed with `StatementInvalidated`. Also with a temporary table and `ROLLBACK` |
| `a_transaction_goes_on_without_an_index_that_others_dropped` | Failed with `StatementInvalidated` |
| `prepared_plans_go_on_without_an_index_unless_on_conflict_needs_it` | `ON CONFLICT` still fails, and works again with a new index |
| `a_transaction_that_began_before_the_index_still_sees_all_duplicates` | Failed with `StatementInvalidated`. Now the transaction plans for itself, and the plan of the others stays |
| `errors_for_other_changes_stay` | The same errors as before |
| `a_cancelled_planning_leaves_a_usable_statement` | |
| `a_thread_uses_the_old_plan_while_another_one_plans` | Found an endless loop in the first version, see below |
| `threads_share_a_statement_while_indexes_change` | Eight threads for 5 seconds. Failed with `StatementInvalidated` |

**Deviations**

- **After the snapshot, only a missing index counts,** and not every other `index_epoch`. With the rule of the plan, a statement that goes on with its old plan because another thread is planning started again until that thread was done, without a pause.
- **An index can also be dropped after the snapshot,** before the statement opens it. This was so before. Now a query, or a write outside of a transaction, starts again instead of failing with `IndexIdNotFound`. An open stream fails with `StatementInvalidated` in this case too.
- **Plans that read or write one row by its `RowId` and `INSERT ... VALUES` without `ON CONFLICT` do not compare anything.** No index can change them.
- **If the new plan has other columns but nothing that it depends on has changed, the old plan stays.** The plan document returned an error there. It cannot happen as far as known.

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, all 2,117 tests, and the 37 of `concurrency_tests` in release mode pass.

## A2: commit `Keep the samples of tables, and number their statistics (ST-1 to ST-3, ST-5, ST-8)`

- `TableStatistics` counts changes, keeps the sample, and knows when a table has become another one.
- `TablePages` takes the gate and looks up the table for each page. `column_stats_cache` and its limit of 1,024 tables are gone.

| Test | What it shows |
| --- | --- |
| `a_doubling_gives_a_new_edition_and_nothing_less_does` | 6 to 9 editions on the way to 10,000 rows |
| `a_table_that_shrinks_and_grows_gets_one_edition_in_ten_seconds` | 5 to 8 editions in a minute of deleting and filling the table |
| `an_early_change_is_not_forgotten` | The edition comes when the 10 seconds end, and only once |
| `a_sample_that_nobody_used_is_removed` | And one that is in use is replaced |
| `an_empty_sample_is_not_kept`, `a_new_column_has_statistics_after_a_sample_was_taken` | |
| `numbers_never_go_down` | Also with `TRUNCATE`, `ROLLBACK`, indexes, a new column and `VACUUM` |
| `two_sessions_keep_their_temporary_tables_apart` | Same ID, other values. Also `TRUNCATE` and its rollback |
| `a_damaged_page_leads_to_a_plan_without_a_sample` | `prepare` succeeds, and the next check is not due at once |
| `a_scaled_sample_gives_the_numbers_of_the_estimator`, `distinct_values_of_an_index_grow_like_those_of_the_sample` | Unit tests of `SampleSummary` |

**Deviations**

- **Sizes are estimates.** `split_table_morsels` counts leaves, so a doubling is noticed at 1.7 to 3 times the rows. The test allows that.
- **`queued` comes with the thread.** Instead there is `early`, so that statements check again after a change that came too early.
- **The distinct values of an index are kept as they are,** with the number of rows for which they were read, and not as a factor.

**Checks:** formatting, `clippy` with and without tests, 2,144 tests, and `concurrency_tests` in release mode (37 tests).


## A3: commit `Check and sample tables in a thread (ST-7, ST-14)`

- `StatisticsThread` checks a table after enough writes. Statements only read the number of its edition, and take only the first sample.
- `DatabaseStats::statistics` shows what the service does, and `Database::refresh_statistics` checks a table at once.

| Test | What it shows |
| --- | --- |
| `a_growing_joined_table_is_sampled_a_few_times` | 60,000 rows with a join after every tenth: 5 to 12 samples by the thread, one for each edition |
| `a_new_edition_comes_without_a_statement_and_then_the_thread_sleeps` | All rows change right after an edition. The next one comes after 10 seconds of a clock that the test sets |
| `the_thread_sleeps_while_nothing_is_written` | 1,000 reads do not wake it, and it has no timer |
| `a_refresh_counts_at_once` | |
| `dropping_the_database_ends_the_thread` | Idle, with a delayed edition, and at work |
| `tables_can_go_away_while_they_are_sampled` | `DROP`, `TRUNCATE` and `VACUUM` next to a thread that samples all the time. No failure, and the last sample is one of the last rows |
| `eight_threads_write_read_and_change_tables` | In `concurrency_tests`, with checkpoints |

**Measured** in six turns with the version before A2, medians, in a release build without LTO. A desktop used about four of the 16 processors.

| | Before A2 | With A3 |
| --- | --- | --- |
| 200,000 inserts in one transaction | 820 ms | 824 ms |
| 8 threads with 50,000 inserts each | 3,694 ms | 3,677 ms |
| Open and close a database | 50.6 ms | 50.3 ms |
| Prepare a read by key | 156 µs | 167 µs |
| Prepare a join | 807 µs | 848 µs |
| Read by key as SQL text, while the table grows to 30,000 rows | 191 µs | 193 µs |

The longest of these reads took 0.6 to 7 ms in both versions, for other reasons: a read by a complete key takes no sample since B1.

**Deviations**

- **Finding a table by its ID and looking for errors are the same for the thread and for `refresh_statistics`.** The method does the check itself and does not wait for the thread, as planned.
- **Statements took up to 5 samples in the first test, and not one.** A statement that finds an empty table looks at it again, because an empty sample is not kept. That reads one page.
- **`idle_tests` wait until a thread has its name.** On a busy computer, a test could look before a new thread had run.

**Checks:** formatting, `clippy` with and without tests, 2,151 tests, and in release mode `concurrency_tests` (38) and `recovery_tests` (43).

**A test that fails now and then,** also without these changes: `view_output_verifies_committed_extents_and_repairs_only_unpublished_suffix` sometimes cannot open its database again, because the lock of the directory is still held after more than half a second. It failed in one of 24 runs with B6, one of 24 with A2, and in the first full check of A3, but not in the second one. Alone it passed 40 times. **Found later:** it was not the lock of the directory but the one of `tmp_spill`, which was only tried once. Another test starts processes all the time, and a child has copies of all locks until it runs its program. Both locks are now retried.


## B3: commit `Plan a prepared statement again when its table has changed (FI-52)`

A plan remembers the edition of each table whose size the planner asked for. Statements with a join or a recursion ignore it for now.

| Test | What it shows |
| --- | --- |
| `statements_follow_a_table_that_grows` | Three queries, an `UPDATE` and a `DELETE` from an empty table to 100,000 rows. After each step, plan, rows and `rows_scanned` are those of a new statement. Also for a temporary table, which nobody has to refresh |
| `a_statement_follows_an_update_of_all_rows` | An index becomes useful without growth |
| `a_growing_table_gives_one_plan_for_each_doubling_at_most` | 5,000 rows, one by one. `INSERT ... VALUES`, a join and a recursion keep their plan |
| `errors_for_other_changes_stay` | Now with a new edition as well |

**Measured** in the same way:

| | Before A2 | With B3 |
| --- | --- | --- |
| `state = $1 AND list = $2`, prepared while the table was empty, with 100,000 rows | 35 ms | 0.06 ms |
| Prepared read by key, with loading the page | 18.7 µs | 19.4 µs |
| 200,000 inserts in one transaction | 820 ms | 808 ms |

**The goal for reads by key is not shown.** Such a read may take at most 0.2 µs longer. In two series of six and eight turns, whole reads took 0.6 µs longer than before A2, and 0.2 and 0.7 µs longer with C3, with up to 2 µs between two runs of the same version. The new check is not the reason: choosing the plan takes 141 ns with A3, 134 ns with B3 and 144 ns with C3, measured alone. What else differs is not known. It may be the layout of the programs.

**Deviations**

- **`follows_data` comes from the stamps of a plan,** as `PlanStamps::ignores_data`. So a statement with several queries, such as a write through a view, only follows the data if all of them do.
- **A transaction that is older than a unique index does not plan again because of data.** It could not share the plan, and would make a new one for each execution.

**Checks:** formatting, `clippy` with and without tests, and 2,153 of 2,154 tests. The [test that fails now and then](#a3-commit-check-and-sample-tables-in-a-thread-st-7-st-14) failed again. All 43 tests of `recovery_tests` then passed three times in a row.


## C1: commit `Try filters on sampled rows (ST-12)`

A sample keeps up to 512 rows, chosen at random. A plan that needs column statistics evaluates the filters of a scan on them.

| Test | What it shows |
| --- | --- |
| `filters_are_estimated_from_sampled_rows` | Nine filters on 20,000 rows with known shares: `=`, `<>`, `LIKE`, a range, `IS NULL`, `IN`, and two conditions that belong together or exclude each other. A rare value is known from the index. The circuit of a view is the same with an empty and a full table. `10 / (rare - 1)` fails at execution, for the same rows as before |
| `planning_a_filter_calls_no_native_function` | The function is only called at execution |
| `a_sample_without_room_has_no_rows`, `a_sample_is_the_same_for_the_same_state` | The limit for all samples together, that memory is given back, and that plans do not change by chance |
| Unit tests in `opt/sample.rs` | Parameters, values that the sample does not have, filters that cannot be tried, long values, and that late rows are chosen as often as early ones |

**Measured** with `plan-bench` and 100,000 orders, in a release build without LTO:

| | With B4 | With C1, two runs |
| --- | --- | --- |
| Over the best plan, average of 38 queries | 1.44 times | 1.38 and 1.48 times |
| Customers in a rare country without orders | 4.5 ms | 0.5 ms |
| Products in a rare country | 6.8 ms | 2.2 and 4.9 ms |
| Prepare the median query | 0.96 ms | 0.76 and 0.74 ms |

Single queries differed by a factor of 2 to 5 between the runs with the same plan, because other programs used the computer. In each run, one or two took more than twice as long as before. Their plans were those of the fastest method, with good estimates: 18 rows for about 20, and 5,273 for 5,000.

**Deviations**

- **The rows are kept as a batch with compact texts.** Without that, each column with texts kept a buffer that was mostly empty: 1.7 MB for a table with 100 columns.
- **A test in `spill_tests` had to change.** It joins three tables with little memory, and expects that both builds are written to disk. C1 knows that `tag <= 3` keeps 1,600 rows and not 535, and chooses a join order that writes 0.75 instead of 3.7 MB, so that one build fits in memory. The query now returns a wide column of each table, and no build fits in any order.
- **A lookup by a complete unique key does not try its filters.** It has at most one row anyway.

**Checks:** formatting, `clippy` with and without tests, and 2,162 tests. In the full run, only the test in `spill_tests` failed that is mentioned above. After its change, all tests of that program passed again, and it passed 15 more times.


## C2: commit `Plan prepared joins again when their tables have changed (FI-52)`

Only recursive queries still ignore the data. A plan also remembers how many rows its views had.

| Test | What it shows |
| --- | --- |
| `joins_follow_tables_that_grow` | Five joins and one with a view, prepared for empty tables, up to 100,000 tasks, 5,000 lists and 33,000 notes. After each step, plan, rows and `rows_scanned` are those of a new statement |
| `a_join_follows_the_rows_of_a_view` | Only the view grows, from 100 to 20,000 rows. The join goes from the index to a hash table, and is planned once. A smaller view has to wait |


**Checks:** formatting, `clippy` with and without tests, 2,164 tests, and `concurrency_tests` in release mode (38), also for B3.


## C3: commit `Plan a join again for values that are far more frequent or rare (ST-13)`

A statement with a join keeps up to four more plans, for parameters that match more than 8 times as many rows as usual, or fewer than an eighth.

| Test | What it shows |
| --- | --- |
| `a_frequent_value_gets_a_plan_of_its_own` | One customer has 20,000 orders, all others about 10. The plan is made once and used again, also by a stream. `execute_params` has it at once. The key of a join is not taken for a parameter |
| `a_plan_for_one_value_is_right_for_all_others` | Four queries with four values, `NULL` included. Each plan runs with all values and returns the rows of the plan without optimization |
| `a_statement_has_few_plans_and_loses_them_with_its_tables` | At most four. A new edition or a dropped index removes them |
| `only_joins_have_plans_for_other_values` | Not queries of one table, unique keys or recursive queries. Wrong parameters give the same errors as before |

**Measured** with `plan-bench` and 100,000 orders:

| | With B4 | With C3 |
| --- | --- | --- |
| Over the best plan, average of 38 queries | 1.44 times | 1.21 times |
| At worst | 6.7 times | 3.5 times |
| More than 1.5 times | 11 queries | 5 queries |
| Items of a customer with 1,250 orders | 31.2 ms | 3.1 ms |
| 20 of these items | 25.6 ms | 1.2 ms |
| Items of a customer with 5 orders | as with C1 | 0.2 ms |
| Prepare the median query | 0.96 ms | 0.88 ms |

No query took more than twice as long as with B4. 200,000 inserts, eight threads that insert, and opening a database take as long as before A2.

**Joins of FRT,** in its store with 60,000 tasks in 3,000 lists, as a restricted app whose queries were prepared while the tables were empty. Medians of three turns, in milliseconds:

| | FRT and fdb before | New fdb | New fdb, without the workaround |
| --- | --- | --- | --- |
| One task by its key | 0.2 | 0.1 | 0.2 |
| Tasks of a list with its name | 0.3 | 0.5 | 0.5 |
| All tasks of a space with their lists | 244 | 30 | 27 |
| Number of tasks in each list | 124 | 19 | 25 |
| Tasks with many votes and their lists | 9.0 | 8.6 | 12.4 |
| The newest tasks, joined to themselves | 2.5 | 29 | 27 |

- **The workaround is not needed anymore,** so FRT can remove it. Four of the six queries take the same time without it. The number of tasks in each list took 25 instead of 19 ms, and the tasks with many votes 12.4 instead of 8.6 ms. Three turns are too few to tell whether that is more than chance, and the plans were not compared.
- **Tasks of a list** have the same plan as before. Without the store, both versions take 0.17 to 0.19 ms.
- **The last query got slower.** Its filter is `a.id >= $1` without an index that begins with `id`. The statement does not know that the value matches only 20 rows, and joins as if it were a third of the table. `execute_params` knows it. The query is from a test, not from an app. An app names the space too, and then the key of the table shows how many rows match. *Since 2027-01-01 the statement [asks the sample of the table](planner_rare_results.md#phase-9-filters-that-no-index-knows), and looks such rows up again.*

**Deviations**

- **The key of a plan is a list of steps,** one for each index key with a parameter, instead of bytes.
- **If planning for values fails, the statement remembers that** and uses the usual plan, so that it does not try again at each execution.
- **`IndexProbe` says whether its key comes from a join.** Such keys were written as parameters 1, 2 and so on, which would have been mixed up with those of the statement.

**Checks:** formatting, `clippy` with and without tests, 2,167 of 2,168 tests, and `concurrency_tests` in release mode (38). The [test that fails now and then](#a3-commit-check-and-sample-tables-in-a-thread-st-7-st-14) failed again. All 43 tests of `recovery_tests` then passed three times in a row.

