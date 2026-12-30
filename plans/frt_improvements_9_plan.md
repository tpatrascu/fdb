# Implementation plan for the FRT improvements, part 9

- **Specification:** [Improvements for FRT, part 9](../specs/frt_improvements_9.md), only FI-51. FI-52 is in the [plan of the statistics](statistics_plan.md). This is the first step in the [order of all plans](implementation_order.md)
- **Starting point:** fdb `ae556d2`. Its code is that of `11bd956`, with which the trial was made
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md). Nothing that is stored changes, and no public API.
- **Results** go to `plans/frt_improvements_9_results.md`: commits, checks and deviations.

## 1. Overview

| Step | Main change | Files |
| --- | --- | --- |
| [1](#2-step-1-the-comparison) | `pick_index` counts an estimate below one match as one | [access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) |
| [2](#3-step-2-tests) | A unit test, and a test with prepared statements | The same, [sql_index_tests.rs](../tests/sql_index_tests.rs) |
| [3](#4-step-3-documentation) | Say how ties arise, and that growth does not change a prepared plan | [INDEXES.md](../docs/INDEXES.md), [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), [SQL.md](../docs/SQL.md), the spec |
| [4](#5-step-4-checks) | All checks | – |

Steps 1 to 3 are one commit, for example `Let a complete unique key win over an empty index (FI-51)`.

### What reading the code and a trial showed

The proposal of the spec works as written. A trial in a copy of `11bd956` ([appendix A](#appendix-a-trial-for-this-plan)) confirmed it. The first two answers are in the spec by now:

| Question | Answer |
| --- | --- |
| Is `DELETE` affected? | Affected in the same way, and fixed by the same change |
| And the other direction? | `WHERE space = 9 AND title = 'x'` uses the primary key with only `space`, although `by_title` is unique and complete. The same change fixes it |
| Is the plan of `pick_seed_index_plan` really never kept? | Yes. `bootstrap_view_circuit` and `ViewRows::index_plan` in [views.rs](../src/db/views.rs) choose it anew each time. It stays as it is |
| Index joins | Not affected. `try_build_inlj` in [planner.rs](../crates/fdb-query/src/sql/planner.rs) ranks a complete unique key first and uses no estimates |
| Can the winner now lose against a PAX scan? | No. One match costs at most 71, and more than 1 only if the table has more leaves than the buffer pool has pages. Then the scan costs more |

## 2. Step 1: The comparison

In `pick_index`, compare matches instead of costs:

```rust
    // The table can grow while a prepared statement keeps its plan, so an estimate below one match
    // is no better than one. The ranking then decides, and nothing beats a complete unique key.
    // All candidates read the same table, so fewer matches also mean lower costs.
    ranked
        .into_iter()
        .min_by(|(_, a, cost_a), (_, b, cost_b)| {
            let matches =
                |cost: &Option<AccessCost>| cost.map_or(f64::INFINITY, |c| c.matches.max(1.0));
            (matches(cost_a).total_cmp(&matches(cost_b))).then_with(|| Reverse(a).cmp(&Reverse(b)))
        })
        .map(|(path, _, cost)| (path, cost))
```

- **Only the comparison is clamped.** `AccessCost` keeps the real estimate, so `EXPLAIN` still shows `rows~0`, and the comparison with a PAX scan does not change.
- **`index_matches` stays as it is.** Seed plans and `recheck_at_bind` use it or its parts too.
- **Estimates with parameters can also be between 0 and 1,** because a closed range counts as 0.005 of its prefix. In a table of 100 rows, that is 0.5 rows. Such a range now loses against a complete unique key too, which is right, since only the range grows with the table.
- Add to the comment of the function that estimates below one count as one.

`SELECT` and DML share this function, so [statement_plan.rs](../src/sql/statement_plan.rs) needs no change.

## 3. Step 2: Tests

**Unit test** in `access_path.rs`, `estimates_below_one_match_leave_the_choice_to_the_ranking`. It calls `pick_index` with candidates made by `scan_score`, each case in both orders:

| Candidates | Expected |
| --- | --- |
| Incomplete key with 0, complete unique key with 1 | The unique key |
| Incomplete key with 0.5, complete unique key with 1 | The unique key |
| Two incomplete keys, one column with 0 and two columns with 1 | Two columns |
| Two incomplete keys, one column with 2 and two columns with 3 | One column: above one match, estimates still decide |
| Only an incomplete key with 0 | That key, and the returned `AccessCost::matches` is still 0 |

**Integration test** in `sql_index_tests.rs`, `complete_unique_key_wins_although_the_table_is_still_empty`. It runs once with a unique second index and once with an ordinary one, on the `tasks` table of the spec:

1. Prepare `SELECT`, `UPDATE` and `DELETE` by `space = $1 AND id = $2` while the table is empty. Each plan contains `index=tasks_pkey`.
2. With the unique second index, also prepare `SELECT` by `space = $1 AND title = $2`. Its plan contains `index=by_title`.
3. Insert 10,000 rows in one space. Run `UPDATE`, `SELECT` and `DELETE` for one key, and check the values, the number of changed rows, and that the neighbours are unchanged.
4. After each statement, `last_exec_stats().rows_scanned` is 1. **This replaces a measurement of time.** Without the change it is 10,000.
5. With constants for a space that does not exist yet, `EXPLAIN` of all three statements contains `index=tasks_pkey`.

Run both tests without step 1 first. They have to fail.

`access_path_follows_selectivity_skew_and_table_growth` must pass unchanged.

## 4. Step 3: Documentation

| File | What |
| --- | --- |
| [INDEXES.md](../docs/INDEXES.md), 8.1 | Step 4: between indexes, an estimate below one match counts as one. Step 5: the ranking decides ties, so also between all indexes that seem to match at most one row. A complete unique key therefore always wins |
| [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), 5.5 | The same at "Cost model" and "Fixed ranking", and in "Index or PAX scan" that the printed numbers are not clamped. Also replace `choose_best_index_path`, a function that no longer exists, with `index_candidates` |
| [SQL.md](../docs/SQL.md), "Prepared Statements" | New: a plan is not chosen again when a table grows. If a statement does not know a complete unique key, prepare it again after a table has grown a lot. Hosts other than FRT need to know it too. It only applies until [step B3 of the statistics plan](statistics_plan.md#b3-follow-the-data), which removes it for statements on one table, and C2 for joins |
| [The spec](../specs/frt_improvements_9.md) | Only its status |

## 5. Step 4: Checks

Set `TMPDIR` to a local disk. Build `fdb-udf-worker` first, otherwise tests of native functions fail.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked -- -D warnings
cargo build --locked --bin fdb-udf-worker
cargo test --locked --all-targets
```

The release runs for concurrency and recovery are not needed, because only the choice of a plan changes. Neither is a benchmark: `rows_scanned` shows the effect exactly, and the spec has the times.

**Done when**

- [ ] Both new tests pass, and failed without step 1
- [ ] All other tests pass without changed expectations. If one needs a change, the results explain it
- [ ] The documentation is updated, and `docs_tests` passes

**FRT** needs no change. After the merge it can update fdb. Its workaround stays, see [section 4 of the spec](../specs/frt_improvements_9.md#4-impact-on-frt).

## 6. Risks

| Risk | What to do |
| --- | --- |
| A statement that runs once with constants now reads one row where the other index would have shown at once that there is none | Accept it. It is one row at most |
| Between two incomplete keys, the ranking picks the one that grows faster | Possible, as before. An estimate from an empty table cannot tell. This is what FI-52 is for |

## 7. Not part of this plan

Choosing a plan again when a table grows or its indexes change, which is [FI-52](../specs/frt_improvements_9.md#fi-52-compute-the-plan-of-a-prepared-statement-again-when-it-has-to-change) and has [its own plan](statistics_plan.md#3-part-b-prepared-statements-keep-up).

## Appendix A: Trial for this plan

Made on 2026-12-30 in a copy of `11bd956`, with a debug build and a local ext4 disk. Nothing in the repository was changed for it.

| 10,000 rows in one space, prepared while empty | Rows scanned before | After |
| --- | --- | --- |
| `UPDATE`, `SELECT` and `DELETE` by the primary key, unique second index | 10,000 each | 1 each |
| The same with an ordinary second index | not run | 1 each |

**All tests** of the workspace ran in this copy, with `cargo test --locked --all-targets`: 86 of 88 programs passed at once, and the other two when they were run again:

- `file_mode_tests` failed because of temporary logging in the copy that is not part of the change. It passes without it.
- `concurrency_tests` missed a limit of 500 ms in `dropping_one_of_two_view_slots_wakes_its_blocked_reader` while other trials used the whole machine. Alone, this test passed 5 times and the whole program once.

**No expectation changed.** The logging showed where the change picks another index: in the new test, and in the generated statements of `permission_error_tests`. There, over tables with 3 or 42 rows, a complete unique key replaces another index in about five of six cases, as intended. In the others, the ranking decides between two indexes without a complete key.
