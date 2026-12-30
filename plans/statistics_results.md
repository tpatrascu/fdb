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
