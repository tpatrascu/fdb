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

