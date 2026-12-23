# FRT improvements — implementation results

- **Snapshot** — 2026-12-23, plan written at `7017bb2`
- **Specification** — [Improvements for FRT](../specs/frt_improvements.md)
- **Plan** — [Phases F1–F12](frt_improvements_plan.md)

**Current status.** F1 and F2 are implemented. The rest of F2 after `a5a2b7c` (tests, documentation) is not committed. Decisions D2 to D5 wait for confirmation.

## 1. Progress

| Phase | Items | State | Commit | Section |
| --- | --- | --- | --- | --- |
| F1 — Benchmark, private files, no wakeups | FI-8, FI-12 | Done | `a5a2b7c` | [5](#5-f1--benchmark-private-files-no-wakeups) |
| F2 — Failing views | FI-1 | Done | `a5a2b7c`, rest not committed | [6](#6-f2--failing-views) |
| F3 — `LIMIT` views, merging | FI-9, FI-10 | Not started | | |
| F4 — Time limit for views | FI-2 | Not started | | |
| F5 — Cancelling statements | FI-3 | Not started | | |
| F6 — Kinds of statements, readers of a user | FI-5, FI-4 | Not started | | |
| F7 — Memory per user | FI-6 | Not started | | |
| F8 — Checkpoint and `VACUUM` in steps | FI-11 | Not started | | |
| F9 — `CREATE INDEX` without blocking | FI-11 | Not started | | |
| F10 — Size limit | FI-7 | Not started | | |
| F11 — Release checks | all | Not started | | |
| F12 — Specification for crates | FI-13 | Not started | | |

States: not started, in progress, done, or blocked with the reason.

## 2. Decisions

They are explained in [section 2 of the plan](frt_improvements_plan.md#2-decisions-to-confirm).

| # | Decision | State |
| --- | --- | --- |
| D1 | All errors of a step evict an in-memory view, except those on a list | Implemented in F2 |
| D2 | The time limit applies to `REFRESH SYNC` only, once for all attempts of a commit | Proposed |
| D3 | A sixth kind of statement, `Admin` | Proposed |
| D4 | `VACUUM` frees empty pages of user tables | Proposed |
| D5 | Writers maintain an index while it is being built | Proposed |
| D6 | The other two threads that poll are changed too | Implemented in F1, with a third one |

## 3. Done when

The targets are from the specification. "Before" is what it measured at `7017bb2`. F1 measures these cases again with the benchmark, so that both columns come from the same program.

| Item | Target | Before | After |
| --- | --- | --- | --- |
| FI-1 | The commit succeeds for each kind of expression error | Fails | Succeeds in 22 cases, on both paths if the query is linear |
| FI-2 | Commit of 200 rows ends within the limit plus 10 ms | 1.2 s, no limit | |
| FI-3 | Every statement ends within 50 ms after `cancel()` | Creating a view: 132 s | |
| FI-4 | Nothing is delivered to an app after its rights were revoked | Delivery goes on | |
| FI-5 | Each kind of statement is tested against each set | No such setting | |
| FI-6 | 100 small views of one user fit into 64 MiB | 4 views with default settings | |
| FI-7 | A full database is usable again after deleting rows | No limit | |
| FI-8 | Files `0600`, directories `0700` | `664`, `775` | `600`, `700` |
| FI-9 | Change outside the window below 0.15 ms | 1.32 to 1.46 ms with `LIMIT 10` | |
| FI-10 | Slowest commit up to 5 ms, 1 view with 100,000 rows | 8 to 9 ms | |
| FI-10 | The same, 10 views with 100,000 rows | 81 to 85 ms | |
| FI-10 | The same, 50 views with 20,000 rows | 65 to 93 ms | |
| FI-11 | Longest wait up to 10 ms at 1,000,000 rows, `CHECKPOINT` | 328 ms at 300,000 rows | |
| FI-11 | The same, `VACUUM` | 236 ms at 300,000 rows | |
| FI-11 | The same, `CREATE INDEX` | 264 ms at 300,000 rows | |
| FI-12 | Less than one wakeup per minute | 10.0 per second, up to 33.9 with an `ASYNC` view | None in 60 s |
| FI-13 | A specification | None | |

## 4. Findings while planning

Found by reading the code at `7017bb2`. Nothing was run or measured for the plan.

- **`DROP` cannot stop a view on the fast commit path.** `eval_streams` in [`circuit/linear.rs`](../src/dbsp/circuit/linear.rs) uses a flag that nobody can set. In the measurement of FI-2, `DROP` did end the commit. The likely reason is that the step had grown too large for the fast path. F4 checks and fixes this.
- **Deleted rows do not give pages back.** `VACUUM` leaves empty pages in the tree of a user table, and new rows never use them. Without a change, FI-7 cannot reach its goal.
- **Two apps with equal contents can have different hashes.** `view_creator` distinguishes the owner of a table from a user who may read all of it. With FI-4 as written, these two could not share a view.
- **The sweeper is not the only thread that polls.** The writer of view output wakes up every 100 ms, and the checkpoint worker every 250 ms, if the database uses these features.

## 5. F1 — Benchmark, private files, no wakeups

### Where it is

| Step | Code |
| --- | --- |
| Benchmark | [`live-view-bench`](../src/bin/live-view-bench.rs), parts `views`, `limit`, `merge`, `step`, `create`, `maintenance`, `idle` |
| FI-8 | [`private_fs.rs`](../src/private_fs.rs). Everything in `src/` that creates a file or directory of a database uses it. `keep_mode` gives a replacement the mode of the old file |
| Sweeper | `background_sweep_loop` and `CandidateQueue` in [`hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs), `sample_resident_leaf_pages` in [`buffer_pool.rs`](../src/storage/buffer_pool.rs) |
| Writer of view output | `Writers` in [`view_log/mod.rs`](../src/cdc/view_log/mod.rs), `Epoch::start` in [`writer.rs`](../src/cdc/view_log/writer.rs) |
| Checkpoint worker | `maintain`, `next_look` and `note_commit` in [`view_checkpoint.rs`](../src/db/view_checkpoint.rs), `CdcLog::next_expiry` in [`log.rs`](../src/cdc/log.rs) |
| Every commit wakes them | `Database::advance_published_frontier` in [`db/mod.rs`](../src/db/mod.rs) |
| Tests | [`file_mode_tests.rs`](../tests/file_mode_tests.rs), [`idle_tests.rs`](../tests/idle_tests.rs), two unit tests in `hint_sweeper.rs` |

### Differences from the plan

- **A third thread polled.** The worker of each `ASYNC` view woke up every 50 ms, more often than everything in the plan. It now waits for the next commit.
- **The remaining 0.1 wakeups per second were not from fdb.** They belonged to the thread that measured. The threads of fdb had none without the sweeper.
- **A rollback starts a sweep too.** While a row of a page is being deleted, the page gets no hints. If the delete is undone, no commit follows that would tell the sweeper. Before, it found the page by polling.
- **Sleeping until something expires is limited to ten minutes.** The clock can be set, and a suspended computer does not count its sleep.
- **The worker still polls while it waits for something,** every 250 ms: while an `ASYNC` view is behind, or while a request to free event-time state is pending. Both end by themselves.
- **A test outside this phase changed.** In `replicated_ddl_tests`, the number of schema changes depended on timing, also at `7017bb2` (25 to 33 for seed 103), and once it was too low. Reconnecting now has random numbers of its own, so a seed always gives the same statements: 33, 30, 20 and 30 changes for seeds 101 to 104. The test asks for at least 15 instead of more than 20.

### Measurements

Virtual machine with 8 cores, local disk, release build with LTO off. Both versions ran one after the other with the same benchmark. `views` and `limit` ran twice, everything else once, so small differences mean nothing.

Wakeups per second of an open database that nobody uses, counted for 60 s:

| Case | `7017bb2` | F1 |
| --- | --- | --- |
| Sweeper off | 0 | 0 |
| Sweeper on | 10.0 | 0 |
| Durable view slot, `SYNC` | 14.0 | 0 |
| Durable view slot, `ASYNC` | 33.9 | 0 |
| Maximum age of the log | 4.0 | 0 |

Commits in ms, as median / p99 / slowest. F1 was not meant to change them:

| Case | `7017bb2` | F1 |
| --- | --- | --- |
| No view | 0.010 / 0.018 / 0.032 | 0.010 / 0.020 / 0.043 |
| 1 view, all 20,000 rows match | 0.019 / 0.795 / 1.055 | 0.021 / 1.010 / 1.080 |
| 10 views | 0.098 / 10.433 / 17.121 | 0.098 / 11.096 / 18.065 |
| 100 views | 1.066 / 92.346 / 111.694 | 0.719 / 92.010 / 160.191 |
| 100 views with 200 rows each | 0.325 / 0.754 / 0.777 | 0.317 / 0.998 / 1.054 |
| 100 views, no row matches | 0.309 / 0.525 / 0.835 | 0.305 / 0.350 / 0.579 |
| `LIMIT 10`, change outside | 1.006 / 1.195 / 1.552 | 1.019 / 1.492 / 2.905 |
| `LIMIT 10`, change inside | 1.052 / 1.781 / 2.144 | 1.005 / 1.521 / 3.850 |
| `LIMIT 1000`, change outside | 1.310 / 1.994 / 5.364 | 1.161 / 1.631 / 2.006 |
| Merging, 1 view with 100,000 rows | 0.034 / 0.108 / 10.833 | 0.020 / 0.070 / 5.619 |
| Merging, 10 views with 100,000 rows | 0.097 / 0.514 / 74.426 | 0.093 / 0.443 / 73.252 |
| Merging, 50 views with 20,000 rows | 0.359 / 1.883 / 70.497 | 0.407 / 2.145 / 79.044 |

The slowest of a few hundred commits varies a lot. For 100 views it was 112 and 115 ms at `7017bb2`, and 160 and 114 ms with F1.

Work that blocks others, in ms:

| Case | `7017bb2` | F1 |
| --- | --- | --- |
| Commit of 200 rows with the view of FI-2 | 868 | 900 |
| Second commit to the same table, 0.1 s later | 761 | 773 |
| Second commit to another table | 0.1 | 0.1 |
| Commit of 200 rows, `DROP` after 0.2 s | 201 | 205 |
| Creating a view of all pairs of 1,000 rows | 2,133 | 2,166 |
| `CHECKPOINT`, 300,000 rows, longest commit | 289 | 283 |
| `VACUUM`, longest commit | 192 | 197 |
| `CREATE INDEX`, longest commit | 249 | 261 |
| Creating a view, longest commit | 11 | 12 |

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, four at a time | 1,622 passed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 28 passed |

Two earlier runs of the whole suite failed. In the first, `copies_equal_the_source_at_every_commit_while_the_schema_changes` saw 20 schema changes for seed 102. In the second, it saw 20 for seed 103, because its new threshold was still missing, and the spilling test described below failed. The cause of both is older than F1.

**Protections removed.** Each was removed in a separate copy, and a test failed for that reason:

| Removed | Test that failed |
| --- | --- |
| Mode `0600`, mode `0700` | `nobody_else_can_use_the_files_of_a_new_database` |
| `keep_mode` | `an_existing_database_keeps_its_modes` |
| Creating a file without `private_fs` | `only_private_fs_creates_files` |
| Sweeper sleeps, report after a rollback | `sweeper_sleeps_and_wakes_up_for_commits_and_rollbacks` |
| A busy page counts as something to do | `sleeping_worker_finds_pages_that_were_busy_or_dropped_by_a_full_queue` |
| A page that a full queue drops asks for a sweep | `a_page_that_does_not_fit_the_queue_still_asks_for_a_sweep` |
| Writer of view output: sleeps, notices commits, notices an `ASYNC` view | `output_writer_sleeps_and_records_commits_with_and_without_output` |
| Worker of an `ASYNC` view sleeps | `async_view_without_slot_sleeps_catches_up_and_can_be_dropped` |
| Checkpoint worker: sleeps, notices commits | `enough_new_changes_wake_the_checkpoint_worker` |
| Expiry of view output, of the log, and a shorter limit while asleep | `old_changes_expire_while_idle` |

The first version of the sweeper tests did not notice the full queue. The second unit test was added for it. The test of the rollback found that the first version of that fix did nothing, because deletes do not record their page.

### For the next phases

- **New files in a shared database are private.** Only replaced files keep the mode of the old one. A group that should read a database must get new segments and checkpoints another way.
- **Missing directories above a new database** are created with `0700` as well.
- **Two other timers remain.** The thread for views with `ttl` wakes up every 1 to 60 s, depending on the `ttl`. A reader that waits for a durable view slot without a time limit looks again every second.
- **A thread that waits has to be woken.** Whoever adds work for one of these threads must also call `poke`, `note_published` or `note_commit`. `idle_tests.rs` is the place to test it.
- **To compare with the state before F1,** unpack `git archive b350cac` on a local disk and copy `Cargo.toml` and `live-view-bench.rs` into it. The code is that of `7017bb2`. The copy made for F1 no longer exists.
- **`spill_tests` can fail on a very busy machine.** `external_sort_and_large_topk_match_in_memory_byte_for_byte` then exceeds its limit of 256 KiB by 1,004 bytes. With 28 copies at once, this happened in 1 of 121 runs at `7017bb2` and in 2 of 120 with F1.

## 6. F2 — Failing views

### Where it is

| Step | Code |
| --- | --- |
| Reason | `EvictionReason` and `Error::ViewEvicted { view, at_commit_ts, cause, reason }` in [`error.rs`](../src/error.rs) |
| Which errors evict | `evicts` in [`dbsp/view.rs`](../src/dbsp/view.rs), without a wildcard |
| Exact path | `prepare_or_evict` in the same file. It merges and tries again only if memory ran out |
| Fast path | `prepare_for_group_commit` in the same file |
| `ASYNC` views | `record_async_error` in the same file |
| Counters | `evicted_out_of_memory` and `evicted_failed` in `InMemoryViewStats`. `evictions` is their sum |
| Tests | [`in_memory_view_tests.rs`](../tests/in_memory_view_tests.rs), [`db/tests/in_memory_views.rs`](../src/db/tests/in_memory_views.rs), `failing_in_memory_views_never_fail_concurrent_commits` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) |

### Differences from the plan

- **`EvictionReason::TooSlow` does not exist yet.** Nothing could return it before F4.
- **The caller of `try_reserve_optimistic` falls back,** not the function itself. One place then covers every error of that function.
- **The text of a reason ends after 1,000 bytes.** Errors such as `cannot cast '...' to INT64` quote the whole value. An app could otherwise keep long texts in memory that no limit counts.
- **A view that was given up because of another one** counts under the reason of that one.
- **No view can report a duplicate recursive key,** because `USING KEY` is refused when a view is created. Only the unit test of `evicts` covers this error.
- **`differential_matrix_tests` expected the old rule,** that an in-memory view makes the commit fail. It now expects the eviction.

### Measurements

`live-view-bench views`, two runs of each version in turns, release build with LTO off. Commits in ms, as median / p99 / slowest. F2 was not meant to change them. "F2" includes F1:

| Case | `7017bb2` | F2 |
| --- | --- | --- |
| No view | 0.009 / 0.018 / 0.034 and 0.010 / 0.016 / 0.042 | 0.009 / 0.017 / 0.036 and 0.008 / 0.016 / 0.038 |
| 1 view, all 20,000 rows match | 0.024 / 0.907 / 1.073 and 0.024 / 0.898 / 1.018 | 0.026 / 0.960 / 1.025 and 0.025 / 0.951 / 0.990 |
| 10 views | 0.105 / 10.684 / 12.187 and 0.095 / 9.808 / 11.894 | 0.095 / 9.618 / 12.171 and 0.099 / 9.954 / 12.327 |
| 100 views | 0.832 / 96.924 / 114.743 and 0.813 / 98.201 / 113.120 | 0.813 / 98.646 / 126.758 and 0.824 / 98.852 / 123.936 |
| 100 views with 200 rows each | 0.389 / 0.855 / 0.892 and 0.390 / 0.842 / 0.869 | 0.395 / 0.859 / 0.886 and 0.391 / 0.838 / 0.858 |

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, four at a time | 1,630 passed, 2 failed, 7 ignored, see below |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 29 passed |

The two that failed:

- `overflow_class_matches_at_commit_and_async_barrier` expected the old rule. Its suite passes after the change named above.
- `a_worker_ends_soon_while_it_waits_to_try_again` exceeded its limit of one second while clippy ran at the same time. Alone, it passed 5 of 5 times.

The whole suite did not run again afterwards, only the suites that changed.

**Protections removed.** Each was switched off in a separate copy, and a test failed for that reason:

| Removed | Test that failed |
| --- | --- |
| Fallback of the fast path | `failing_queries_only_cost_their_views_with_group_commit` |
| Eviction on the exact path | The same, and `..._without_group_commit` |
| Storage errors do not evict | `a_failed_read_of_a_durable_view_fails_the_commit` |
| The name of the view where it started | Both `failing_queries...` |
| Eviction of `ASYNC` views | `a_failing_async_view_is_evicted_with_the_reason` |
| Counters | Both `failing_queries...` |
| The limit for the text | `the_reason_of_an_eviction_does_not_quote_a_long_value` |

The first version of `failing_queries...` did not notice the missing fallback. It had a grouped view on the same table, and one such view sends the whole commit to the exact path.

### For the next phases

- **F4** adds `TooSlow` to `EvictionReason`, a counter for it, and a way to tell a step that was too slow from a cancelled one. `Error::Cancelled` does not evict.
- **F6:** a user still gets `Withheld` for `ViewEvicted`. The text of `Failed` can quote a value from a row, also from a view that the user does not know. Decide this before readers of users get the reason.
- **A panic while a view is evaluated** still fails the commit. The plan leaves it out in section 14.
- **`GRANT CREATE VIEW` also allows durable views,** which still make commits fail. The store has to create the views of apps itself.
- **`in_memory_views_come_and_go_under_concurrent_commits_and_reads` takes between 2 s and more than 2 minutes,** also at `7017bb2` (2 to 65 s). It writes checkpoints without a pause, and commits wait for them.
