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
