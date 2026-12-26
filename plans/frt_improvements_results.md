# FRT improvements — implementation results

- **Snapshot** — 2026-12-24, plan written at `7017bb2`
- **Specification** — [Improvements for FRT](../specs/frt_improvements.md), [part 2](../specs/frt_improvements_2.md), [part 3](../specs/frt_improvements_3.md), [part 4](../specs/frt_improvements_4.md) and [part 5](../specs/frt_improvements_5.md)
- **Plan** — [Phases F1–F12](frt_improvements_plan.md)

**Current status.** F1 to F12 are done, and so are [FI-14](#17-fi-14--long-values-and-the-memory-limit), [FI-15 to FI-17](#18-fi-15-to-fi-17--what-the-first-step-of-the-store-found), [FI-18](#19-fi-18--create-index-adds-its-entries-in-order), [FI-19](#20-fi-19--a-view-without-contents), [FI-20](#21-fi-20--what-could-not-be-logged-is-not-in-the-log), [FI-21](#22-fi-21--a-panic-in-a-view-ends-only-this-view), [FI-22](#23-fi-22--random-sql-as-a-permanent-test), [FI-23](#24-fi-23--finished-transactions-are-forgotten), [FI-24](#25-fi-24--rights-have-a-version-for-each-user), [FI-25](#26-fi-25--a-session-tells-its-version) and [FI-26](#27-fi-26--views-that-a-change-does-not-concern-are-skipped), except that builds with ordered keys can take 10 % longer. F12 was only a specification. The [split into crates](../specs/crates.md) was done afterwards, see [its results](crates_results.md). The target of 10 ms for F8 and F9 is not met reliably on the disk of the test computer, see [section 12](#12-f8--checkpoint-and-vacuum-in-steps) and [section 13](#13-f9--create-index-without-blocking). D1 to D6 are determined and implemented. C1 to C5 of that specification are determined as recommended.

## 1. Progress

| Phase | Items | State | Commit | Section |
| --- | --- | --- | --- | --- |
| F1 — Benchmark, private files, no wakeups | FI-8, FI-12 | Done | `a5a2b7c` | [5](#5-f1--benchmark-private-files-no-wakeups) |
| F2 — Failing views | FI-1 | Done | `a5a2b7c`, `b3ff810` | [6](#6-f2--failing-views) |
| F3 — `LIMIT` views, merging | FI-9, FI-10 | Done | `4a1a9c1` | [7](#7-f3--limit-views-and-merging) |
| F4 — Time limit for views | FI-2 | Done | `791ab95` | [8](#8-f4--time-limit-for-views) |
| F5 — Cancelling statements | FI-3 | Done | `e4b1a3a` | [9](#9-f5--cancelling-statements) |
| F6 — Kinds of statements, readers of a user | FI-5, FI-4 | Done | `b592fe3` | [10](#10-f6--kinds-of-statements-readers-of-a-user) |
| F7 — Memory per user | FI-6 | Done | `89a066d` | [11](#11-f7--memory-per-user) |
| F8 — Checkpoint and `VACUUM` in steps | FI-11 | Done, 10 ms not reliable | `f57e88f` | [12](#12-f8--checkpoint-and-vacuum-in-steps) |
| F9 — `CREATE INDEX` without blocking | FI-11 | Done, 10 ms not reliable | `7a3d0ca`, `a6b8264` | [13](#13-f9--create-index-without-blocking) |
| F10 — Size limit | FI-7 | Done | `d5ae192` | [14](#14-f10--size-limit) |
| F11 — Release checks | all | Done | `0958c5a` | [15](#15-f11--release-checks) |
| F12 — Specification for crates | FI-13 | Done | Not committed yet | [16](#16-f12--specification-for-crates) |

States: not started, in progress, done, or blocked with the reason.

## 2. Decisions

They are explained in [section 2 of the plan](frt_improvements_plan.md#2-decisions).

| # | Decision | State |
| --- | --- | --- |
| D1 | All errors of a step evict an in-memory view, except those on a list | Implemented in F2, determined |
| D2 | The time limit applies to `REFRESH SYNC` only, once for all attempts of a commit | Implemented in F4 as proposed, determined |
| D3 | A sixth kind of statement, `Admin` | Implemented in F6 as proposed, determined |
| D4 | `VACUUM` frees empty pages of user tables | Implemented in F8 as proposed, determined |
| D5 | Writers maintain an index while it is being built | Implemented in F9 as proposed, determined |
| D6 | The other two threads that poll are changed too | Implemented in F1, determined, with a third one |

## 3. Done when

The targets are from the specification. "Before" is what it measured at `7017bb2`. F1 measures these cases again with the benchmark, so that both columns come from the same program.

| Item | Target | Before | After |
| --- | --- | --- | --- |
| FI-1 | The commit succeeds for each kind of expression error | Fails | Succeeds in 22 cases, on both paths if the query is linear |
| FI-2 | Commit of 200 rows ends within the limit plus 10 ms | 1.2 s, no limit | 54 ms with a limit of 50 ms |
| FI-3 | Every statement ends within 50 ms after `cancel()` | Creating a view: 132 s | At most 31 ms for tables of 20,000 rows, creating a view: 21 ms. Longer on a busy disk, or after more rows ([9](#9-f5--cancelling-statements)) |
| FI-4 | Nothing is delivered to an app after its rights were revoked | Delivery goes on | Its reader ends, those of other apps go on |
| FI-5 | Each kind of statement is tested against each set | No such setting | 6 kinds with all 64 sets, as text, prepared, in a batch and as a stream |
| FI-6 | 100 small views of one user fit into 64 MiB | 4 views with default settings | 100 views with a reader each use 15 MiB |
| FI-7 | A full database is usable again after deleting rows | No limit | Usable again, also after a restart and after a crash, in 6 cases ([14](#14-f10--size-limit)) |
| FI-8 | Files `0600`, directories `0700` | `664`, `775` | `600`, `700` |
| FI-9 | Change outside the window below 0.15 ms | 1.32 to 1.46 ms with `LIMIT 10` | 0.03 ms with every limit |
| FI-10 | Slowest commit up to 5 ms, 1 view with 100,000 rows | 8 to 9 ms | 0.6 to 0.8 ms |
| FI-10 | The same, 10 views with 100,000 rows | 81 to 85 ms | 1.1 to 1.7 ms |
| FI-10 | The same, 50 views with 20,000 rows | 65 to 93 ms | 3.8 to 4.9 ms |
| FI-11 | Longest wait up to 10 ms at 1,000,000 rows, `CHECKPOINT` | 328 ms at 300,000 rows | 6 to 9 ms in 9 of 17 runs. In the others the disk stalled, 149 ms and more ([12](#12-f8--checkpoint-and-vacuum-in-steps)) |
| FI-11 | The same, `VACUUM` | 236 ms at 300,000 rows | 7 to 48 ms, up to 10 ms in 5 of 24 runs, and once 240 ms. Commits wait for the disk, not for `VACUUM` |
| FI-11 | The same, `CREATE INDEX` | 264 ms at 300,000 rows | 2 to 48 ms, up to 10 ms in 8 of 15 runs, and once 7,062 ms ([13](#13-f9--create-index-without-blocking)) |
| FI-12 | Less than one wakeup per minute | 10.0 per second, up to 33.9 with an `ASYNC` view | None in 60 s |
| FI-13 | A specification | None | [specs/crates.md](../specs/crates.md) |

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

## 7. F3 — `LIMIT` views and merging

### Where it is

| Step | Code |
| --- | --- |
| Small batches | `positive_range_iter` in [`snapshot.rs`](../src/exec/spill/spine/snapshot.rs) |
| Last row of the window | `window_end`, `is_after_window` and `last_key` in [`topk.rs`](../src/dbsp/ops/topk.rs). `apply_prepared` installs it |
| Largest run left out, levels in order after creating a view | `settle_ram_levels` in [`ram.rs`](../src/exec/spill/spine/ram.rs) |
| Budget of a commit | `CommitMergeBudget` in the same file, started by `commit_deltas_with_publish` in [`dbsp/view.rs`](../src/dbsp/view.rs) |
| Tests | [`limit_view_tests.rs`](../tests/limit_view_tests.rs), unit tests in `topk.rs` and [`spine/tests.rs`](../src/exec/spill/spine/tests.rs), `views_take_turns_with_large_merges` in [`db/tests/in_memory_views.rs`](../src/db/tests/in_memory_views.rs) |
| Benchmark | Part `merge` of [`live-view-bench`](../src/bin/live-view-bench.rs) has two more cases: rewriting a view of which most rows changed, and reading views between commits |

### Differences from the plan

- **Creating a view needs no extra step** to bring the levels in order. The run with the first contents is larger than all others together, so the usual rule moves it out of L0.
- **The budget is 512 KiB per commit, and some merges are exempt.** The last merge may exceed it, so that a large one gets its turn too. Three versions were measured with 50 views before this one:

  | Version | Median | Slowest | Problem |
  | --- | --- | --- | --- |
  | 1 MiB, merges up to 64 KiB exempt | 0.45 ms | 8.7 ms | 50 merges of just under 64 KiB in one commit |
  | 512 KiB, up to 8 KiB exempt | 1.07 ms | 3.3 ms | Merges of L0 waited, so nearly every commit had to take the exact path |
  | 512 KiB, only L0 exempt | 0.55 ms | 10.8 ms | Fixed costs of tiny runs used up the budget. The last views never got a turn, until all merged at once |

  Now merges of L0 and those up to 16 KiB never wait and are not counted.
- **A spine with 24 runs merges only its smallest full level** and then counts again. A healthy spine reaches 24 runs after about 4,200 commits. Merging every full level then took 8 to 11 ms with 50 views.
- **The budget applies to `SYNC` views only.** No commit waits for an `ASYNC` view.
- **A test changed.** `a_ram_only_spine_puts_off_merges_that_do_not_fit` relied on the largest run being merged with others. It now has a state for which a merge is due and does not fit.

### Measurements

Same machine and settings as in F1, both versions in turns, two runs each. Commits in ms, as median / p99 / slowest. "F3" includes F1 and F2:

| Case | `7017bb2` | F3 |
| --- | --- | --- |
| No view | 0.007 / 0.017 / 0.033 and 0.008 / 0.019 / 0.058 | 0.007 / 0.020 / 0.037 and 0.008 / 0.020 / 0.050 |
| `LIMIT 10`, change outside | 1.067 / 1.629 / 4.223 and 1.084 / 2.007 / 2.638 | 0.026 / 0.054 / 0.106 and 0.028 / 0.056 / 0.104 |
| `LIMIT 10`, change inside | 1.050 / 1.939 / 2.335 and 1.022 / 1.466 / 1.660 | 0.104 / 0.165 / 0.506 and 0.120 / 0.220 / 0.290 |
| `LIMIT 100`, change outside | 1.076 / 1.685 / 2.113 and 1.121 / 1.965 / 2.897 | 0.026 / 0.061 / 0.106 and 0.029 / 0.083 / 0.142 |
| `LIMIT 100`, change inside | 1.145 / 2.039 / 2.950 and 1.100 / 1.539 / 1.791 | 0.237 / 0.419 / 0.560 and 0.282 / 0.632 / 0.770 |
| `LIMIT 1000`, change outside | 1.214 / 1.714 / 2.138 and 1.268 / 2.221 / 2.583 | 0.025 / 0.053 / 0.112 and 0.028 / 0.099 / 0.142 |
| `LIMIT 1000`, change inside | 1.472 / 2.327 / 2.616 and 1.381 / 2.871 / 3.006 | 0.700 / 1.452 / 1.519 and 0.960 / 1.863 / 2.058 |
| Merging, 1 view with 100,000 rows | 0.020 / 0.090 / 6.418 and 0.019 / 0.076 / 7.195 | 0.019 / 0.061 / 0.625 and 0.022 / 0.076 / 0.706 |
| Merging, 10 views with 100,000 rows | 0.100 / 0.504 / 74.615 and 0.083 / 0.405 / 88.184 | 0.108 / 0.560 / 1.120 and 0.124 / 0.680 / 1.452 |
| Merging, 50 views with 20,000 rows | 0.429 / 2.371 / 117.926 and 0.413 / 2.382 / 92.208 | 0.400 / 2.227 / 3.758 and 0.486 / 3.063 / 4.546 |
| 1 view, all 20,000 rows match, 300 commits | 0.019 / 0.947 / 0.990 and 0.035 / 1.777 / 1.841 | 0.022 / 0.088 / 0.134 and 0.030 / 0.094 / 0.168 |
| The same, 10 views | 0.090 / 10.021 / 12.320 and 0.083 / 9.099 / 11.573 | 0.116 / 0.493 / 0.729 and 0.082 / 0.368 / 0.614 |
| The same, 100 views | 0.759 / 96.965 / 158.041 and 0.967 / 104.137 / 127.721 | 0.748 / 3.048 / 3.541 and 0.830 / 3.645 / 4.059 |

The merging cases ran twice more later. The slowest commits were then 0.8 and 0.6 ms with 1 view, 1.4 and 1.7 ms with 10, and 4.9 and 4.6 ms with 50. The last one is close to the target of 5 ms, and the slowest of 4,500 commits varies.

**Known limit.** Once more than half of a view has changed, one commit rewrites it. The budget does not cover this, and views that are alike get there in the same commit. Slowest commit in ms:

| Case | `7017bb2` | F3 |
| --- | --- | --- |
| 1 view with 100,000 rows, 40,000 commits | 8.1, 6.0, 6.4 and 6.7 | 7.5, 8.3, 12.0 and 8.7 |
| 10 views with 20,000 rows, 10,000 commits | 17.0 and 15.2 | 6.7 and 10.8 |

**Reading got slower.** Changed rows now stay in runs of their own for longer. Reading all rows of one of the 50 views has a median of 3.6 to 4.5 ms in four runs, before 3.2 to 3.6 ms.

**100 views in 4,500 commits** are not a target. While the budget was tuned, their slowest commit took 8 to 10 ms, most of it for the many small merges.

**Memory,** `view-cdc-bench memory`, peak in MiB, F2 and F3: `sums` 0.7 and 0.7, `many sums` 65.9 and 63.5, `copy` 17.9 and 17.7. Each view needs the same `limit_bytes` as before. With only 16 MiB, `copy` peaked at 15.2 and now at 16.0, and still was not evicted.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, four at a time | 1,641 passed, 7 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 29 passed |
| `limit_view_tests` with 100,000 changes, release, seeds 243, 1 and 2 | Passed, 73 to 90 s each |

An earlier run of the whole suite had one failure, in the new test `views_take_turns_with_large_merges`. It expected that views which had waited get back into step. They stay out of step, which spreads later merges as well. Another run had three failures, because it used the test binary of a copy without the budget: both had the same `CARGO_TARGET_DIR`. After `cargo clean -p fdb`, everything passed.

**Protections removed.** Each was switched off in a separate copy, and a test failed for that reason:

| Removed | Test that failed |
| --- | --- |
| An equal key does not count as after the window | `only_changes_after_a_full_window_skip_the_scans`, `limit_views_equal_their_queries_after_every_commit` |
| Only a full window has a last row | The same two |
| Skipping the scans | `only_changes_after_a_full_window_skip_the_scans` |
| Small batches | `a_window_reads_no_more_rows_at_once_than_it_needs` |
| Leaving out the largest run | `a_few_changes_never_rewrite_a_large_run` and two more |
| The budget in a commit | `views_take_turns_with_large_merges` |
| Counting what was merged | The same, `merges_of_many_spines_are_spread_over_commits` and one more |
| Merging at 24 runs, only the smallest full level, coming back to a level that waited | `a_spine_with_too_many_runs_merges_only_its_smallest_full_level`, once for each |
| L0 never waits | `a_spine_that_never_gets_its_turn_merges_before_it_has_too_many_runs` |

### For the next phases

- **F4:** a step now depends on what other views of the commit have merged, so its time varies. Merging counts towards the time of the view that does it.
- **F7:** `is_ram_merge_due` and the rule of half the size are unchanged. With a pool, the rewrite of a view competes with the other views of its user for memory. That is also the place to spread these rewrites over commits.
- **The budget is a value of the thread** that prepares the commit. If steps ever run on several threads, it has to be passed on.
- **Copies need a `CARGO_TARGET_DIR` of their own.** Otherwise cargo can run the binary of the copy when you test the repository. Leave out `target` when copying, it has 51 GB.

## 8. F4 — Time limit for views

### Where it is

| Step | Code |
| --- | --- |
| Flags, thread clock, the thread that watches, time of a commit | [`dbsp/step.rs`](../src/dbsp/step.rs) |
| Both paths, eviction, statistics | `try_reserve_optimistic`, `prepare_or_evict` and `ViewMemoryStats` in [`dbsp/view.rs`](../src/dbsp/view.rs) |
| Looking at the flag deep inside of loops | [`exec/stop.rs`](../src/exec/stop.rs), used by the key encoder, sorting, merging, copying of batches, expressions and table functions |
| Options | `parse_in_memory_limits` in [`preprocess.rs`](../src/sql/binder/preprocess.rs), `resolve_storage` in [`db/views.rs`](../src/db/views.rs), `in_memory_view_default_limit_step_ms` in `ExecutionConfig`, `set_view_step_limit` in [`db/txn.rs`](../src/db/txn.rs) |
| Tests | [`view_step_limit_tests.rs`](../tests/view_step_limit_tests.rs), `time_limits_race_drops_and_failing_commits` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs), one test in [`idle_tests.rs`](../tests/idle_tests.rs), unit tests in `step.rs` and `stop.rs` |
| Benchmark | Parts `step` and `views` of [`live-view-bench`](../src/bin/live-view-bench.rs) have cases with a time limit |

### Differences from the plan

- **The fast path has a flag for each commit.** Several commits compute a view at once there. With one flag, a slow commit would stop the others.
- **`DROP` could indeed not stop the fast path,** as suspected in section 4. In the measurement of FI-2 the step had left it, because it ran out of memory. Now `DROP` stops both paths.
- **`is_cancelled` of a view means dropped or closed only.** A step that ran out of time never counts as cancelled.
- **Many loops did not look at the flag,** not only `first_positive_under_prefix`, which only tests use. The worst were a residual join condition (200 ms), long texts from a table function (900 ms) and `unnest` (up to 115 ms). They get no flag passed, so `exec/stop.rs` finds it through the thread. Only a step with a time limit sets it.
- **A table function returns smaller batches for rows with long values,** at most 1 MiB of repeated values each. Before, 4,096 rows with an array of 3,000 numbers made a batch of about 100 MB. This also applies to queries.
- **A step that ends after its limit evicts too.** The next one like it would take as long.
- **Only views with a limit are measured.** `last_step` and `slowest_step` are `None` for others.
- **`set_view_step_limit` gives no limit to a view without one.** `None` turns the limits off.
- **An explicit limit on an `ASYNC` view is an error.** The default does not apply to such views.
- **Limits need Linux or Android,** because other systems have no clock for the CPU time of another thread that is read the same way. They fail with `Error::Unsupported`. macOS and Windows would need code of their own.
- **New direct dependencies:** `libc` for the clock and `arrow-data` for copying in pieces. Both were in `Cargo.lock` already.

### Measurements

Same machine and settings as before, release build with LTO off. `live-view-bench step`, in ms:

| Case | `7017bb2` | F4 |
| --- | --- | --- |
| Commit of 200 rows with the view of FI-2 | 1,111 | 1,016 |
| The same, `limit_step_ms = 50` | No such option | 54 |
| The same, no limit, `DROP` after 0.2 s | 209 | 206 |

**A commit without a limit is not slower.** `live-view-bench views`, F3 and F4 in turns, two runs each, median / p99 in ms. All rows match:

| Views | F3 | F4 | F4 with a limit |
| --- | --- | --- | --- |
| 1 | 0.029 / 0.085 and 0.026 / 0.083 | 0.026 / 0.080 and 0.026 / 0.088 | 0.029 / 0.092 and 0.029 / 0.115 |
| 10 | 0.129 / 0.570 and 0.105 / 0.455 | 0.117 / 0.499 and 0.116 / 0.474 | 0.130 / 0.541 and 0.131 / 0.562 |
| 100 | 0.989 / 4.774 and 0.990 / 4.351 | 1.077 / 4.608 and 0.971 / 4.245 | 1.391 / 7.790 and 1.118 / 4.439 |

A limit costs a commit about 1 to 4 µs per view.

**How closely the limit is kept.** `the_limit_is_kept_to_a_few_milliseconds` runs 31 kinds of views with a limit of 50 ms. Computing time of the view / time of the whole commit, in ms:

| View | Fast path | Exact path |
| --- | --- | --- |
| The view of FI-2 | 52.6 / 53.8 | 50.1 / 53.1 |
| Join of all pairs | Not linear | 51.7 / 56.3 |
| Recursion, many rounds | Not linear | 50.3 / 50.8 |
| Running sum, 60,000 new rows | Not linear | 50.1 / 107.8 |
| Running sum, one row into 60,000 | Not linear | 50.2 / 50.4 |
| `STRING_AGG`, 60,000 new rows | Not linear | 51.0 / 117.0 |
| `STRING_AGG`, one row into 90,000 | Not linear | 51.4 / 52.7 |
| `MIN`, 59,000 deletions | Not linear | 50.3 / 107.1 |
| Table function | 55.4 / 55.6 | 50.4 / 50.7 |
| Worst of all 31, many long texts from one row | 57.4 / 57.6 | 52.7 / 53.0 |

- **No view exceeded its limit by more than 7.4 ms.** On the fast path, most of that is probably giving back the memory of the output so far.
- **Commits of 60,000 rows take longer than 60 ms as a whole.** The rest is work of the commit itself, mainly writing the rows. The limit does not cover it.
- With limits of 5 and 20 ms, the last runs exceeded them by up to 9 ms while other programs ran.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, four at a time | 1,659 passed, 1 failed, 8 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 30 passed |
| `time_limits_race_drops_and_failing_commits`, release, seeds 1 to 4 and 244 | Passed, 2 to 10 s each |
| The same, debug, seed 244 | Passed |
| `view_step_limit_tests`, debug and release | 11 passed. The ignored one passed in release mode, alone |
| `docs_tests` and `idle_tests` after the last change | Passed |

- **The failure is older than F4.** `a_snapshot_and_large_commits_of_a_database_arrive_complete` in `ingest_frame_tests` reads the output of a durable view without waiting for it. With eight copies at once it failed 4 of 40 times at `4a1a9c1` and 2 of 40 times with F4. It was not changed.
- **After the full run, three tests were made stricter,** `a_limit_does_not_change_the_contents` was added, and `one_transaction_can_replace_the_limits` was rewritten because it used more than 1 GB. The code in `src/` stayed the same. The changed tests ran again, the full suite did not.
- **Earlier versions of the race test failed for reasons of their own:** the views ran out of memory, or writers without a pause kept `CREATE` busy for minutes.

**Protections removed.** Each was switched off in a separate copy, and a test failed for that reason:

| Removed | Test that failed |
| --- | --- |
| The end of a step clears the flag | `a_view_that_was_too_slow_for_a_failing_commit_lives_on` |
| It does not clear the flag of a dropped view | `the_end_of_a_step_never_takes_back_a_drop` |
| The exact path knows the time of the fast path | `both_paths_share_the_limit` |
| `DROP` and the limit reach the fast path | `dropping_a_view_stops_its_step_on_both_paths` |
| Computing time instead of real time | `a_busy_computer_does_not_make_a_view_slow` |
| The limit of one transaction | `one_transaction_can_replace_the_limits` |
| Sleeping without a running step | `the_time_limit_of_a_view_wakes_no_thread_without_commits` |
| Deep loops look at the flag | Three unit tests in `step.rs` and `stop.rs` |
| A stopped step evicts the view | `a_view_that_is_given_up_takes_its_dependents_along_and_can_be_created_again` |

The first versions of three tests did not notice the missing protection. Two used a view that leaves the fast path for lack of memory. In the third, the failing view was computed before the slow one.

### Remaining risks

- **Creating a view has no limit,** and it holds up commits at the end while it repeats what they changed. F5 makes it possible to cancel it.
- **An app can write `limit_step_ms = 0`.** A store has to check the options of an app, or set them itself.
- **The limit is per view.** Many views that each stay just below it still add up.
- **`DROP` of a view without a limit** stops the fast path only between batches of up to 4,096 rows.
- **Copying one column of a batch cannot be interrupted.** Columns of several million rows could exceed the limit by more than 10 ms. No case that was measured did.

### For the next phases

- **F5** can use `exec/stop.rs` for statements: run the work inside of `stop::polling` with the flag of the statement. Work on other threads needs its own call, because the flag belongs to the thread.
- **F5** adds the third cause, a cancelled statement, to `StepFlag`.
- **F6:** `TooSlow` reaches a user as `Withheld`, like the other reasons.

## 9. F5 — Cancelling statements

### Where it is

| Step | Code |
| --- | --- |
| Token of a session | `set_cancel_token` and `cancellable` in [`sql/mod.rs`](../src/sql/mod.rs), `CancelToken` and `StreamCancel` in [`sql/executor.rs`](../src/sql/executor.rs) |
| Finding the token through the thread | `check`, `shield`, `link` and `Cancellation` in [`exec/stop.rs`](../src/exec/stop.rs). Helper threads take it over in [`pool.rs`](../src/exec/pipeline/pool.rs) |
| Views in a commit | `StepTimer::run` in [`dbsp/step.rs`](../src/dbsp/step.rs), `prepare_or_evict` in [`dbsp/view.rs`](../src/dbsp/view.rs). Last look at the token: `execute_commit_stages` in [`db/commit.rs`](../src/db/commit.rs) |
| `CREATE MATERIALIZED VIEW` | `SeedLink` in [`db/views.rs`](../src/db/views.rs) |
| Quick undo | `undo_rows` in [`btree/mod.rs`](../src/btree/mod.rs), `index_delete_all` in [`index/mod.rs`](../src/index/mod.rs) |
| Tests | [`cancel_tests.rs`](../tests/cancel_tests.rs), `cancelled_commits_race_others_and_checkpoints` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs), `aborting_many_rows_leaves_nothing_behind` in [`mvcc_tests.rs`](../tests/mvcc_tests.rs), unit tests in `stop.rs` |
| Documentation | [Cancel a statement](../docs/RUST_API.md#cancel-a-statement), with what is not cut short and what bounds it |

### Differences from the plan

- **Undoing had to become faster.** The plan does not mention it. A cancelled `UPDATE` of 20,000 rows stopped at once, but then took up to 880 ms to undo its rows, because every row wrote its whole page to the log. Now each page is written once. This also speeds up every `ROLLBACK`. The log format is unchanged.
- **The token is found through the thread,** like the time limit of F4, instead of being passed to every function.
- **`ROLLBACK` ignores the token.** Otherwise a session with a cancelled token could not end its transaction.
- **`CREATE TABLE AS` cannot be cancelled while it stores its rows if another transaction is active.** The new table could not be dropped then. The query before that can always be cancelled.
- **A stream has two tokens.** Its own ends it without an error, as before. That of the session makes it fail with `Cancelled`.
- **A checkpoint in the background goes on** when a commit to the same view is cancelled.

### Measurements

Same machine and settings as before, release build with LTO off.

| Case, 3,000 rows | `7017bb2` | F5 |
| --- | --- | --- |
| Creating a view of all pairs | 132 s in the specification, not cancellable | 28 s, ends 9 ms after `cancel()` |

Nothing in F5 aims at creating it faster. The 132 s come from the measurements for the specification, not from this benchmark.

`a_cancelled_statement_ends_within_50_ms` cancels each statement that takes at least 5 ms at 6 random moments, and those with all pairs at 8, within the first 5 s. Tables have 20,000 rows. The slowest, in ms, of the last run (seeds 1798072673907574131 and 1798072705213243123):

| Statement | Without cancelling | After `cancel()` |
| --- | --- | --- |
| `UPDATE ... FROM` | 236 | 31.1 |
| `MERGE` | 244 | 26.8 |
| `INSERT` through a view | 140 | 24.6 |
| `COMMIT` | 129 | 23.1 |
| Creating a view of all pairs, durable | | 21.1 |
| The same, `IN MEMORY` | | 20.0 |
| `CREATE TABLE AS` | 51 | 14.4 |
| `VACUUM`, `CHECKPOINT` | 243, 72 | 12.2, 12.1 |
| `CREATE INDEX` | 33 | 8.9 |
| Join with aggregates | 67 | 7.5 |
| A commit to a view of all pairs, durable and in memory | | 3.7, 4.6 |

- **Earlier runs exceeded 50 ms,** and led to changes: undoing rows took up to 883 ms, and parsing an `INSERT` with 20,000 rows about 100 ms. That `INSERT` now has 5,000 rows in the test, because parsing itself cannot be cancelled.
- **Creating the large view exceeded it twice more,** with 145 and 550 ms. The disk was still writing the files that the test had copied before. Since the test runs `sync` first, 80 of 80 attempts ended within 30 ms.
- **Undoing 20,000 inserted rows** with one index takes 32 ms, instead of about 53 ms with undoing by page for the table only.
- **Commits without a token are not slower.** `live-view-bench views`, `791ab95` and F5 in turns, two runs each. Median for 100 views, all rows match: 0.986 and 0.987 ms before, 1.158 and 0.853 ms now.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, four at a time | 1,671 passed, 9 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 31 passed |
| `cancelled_commits_race_others_and_checkpoints`, release, seeds 1 to 4 | Passed, about 110 of 240 commits cancelled each |
| `a_cancelled_statement_ends_within_50_ms`, release, alone | Passed |

- **In an earlier full run, `dropping_one_of_two_view_slots_wakes_its_blocked_reader` failed once.** It got no event within 5 s, while Clippy and other tests used the same disk. It then passed 84 times with F5 and 84 times at `791ab95`, partly with all cores busy, and in all later runs. The cause was not found.
- **`cancelled_commits_race_others_and_checkpoints` failed once** because too few commits got through on a busy disk. It now adapts to the speed of the computer.

**Protections removed.** Each was switched off in a separate copy:

| Removed | Test that failed |
| --- | --- |
| The new view is disconnected from the token | `a_late_cancel_does_not_reach_what_was_finished` |
| A cancelled step clears its flag | `cancelled_commits_race_others_and_checkpoints` hung |
| A background checkpoint does not look at the flag of the step | `a_cancelled_statement_has_changed_nothing` |
| A cancelled `CHECKPOINT` fails instead of skipping the view | `a_cancelled_statement_has_changed_nothing` |
| `CREATE TABLE AS` goes on if the table cannot be dropped | `create_table_as_leaves_no_empty_table_behind` |
| Undoing is not cancelled | `a_cancelled_statement_has_changed_nothing` |
| Giving back pages, and those of an unfinished index, is not cancelled | `a_cancelled_statement_has_changed_nothing`, for each of the two |
| `ROLLBACK` ignores the token | `a_token_stays_cancelled_until_the_session_gets_a_new_one` |
| A stream looks at the token of the session | `a_stream_ends_with_its_own_token_and_fails_with_that_of_the_session` |
| Undoing stops at the end of a table or index page | `aborting_many_rows_leaves_nothing_behind`, for each of the two |

**No test noticed three of them:**

- **The token has no effect after the commit record.** Nothing after it looks at the token today, so this only protects against later changes.
- **No eviction by a cancelled commit.** The commit looks at the token once more before its record, and then drops a prepared eviction.
- **Writing one row is not interrupted.** Without this, the transaction would more often be left with only `ROLLBACK`, which the tests accept.

### Remaining risks

- **The time depends on the disk.** A cancelled statement deletes its temporary files and may write the CDC manifest. While another program kept the disk busy, cancelling the creation of a large view took up to 1 s, and a single deletion up to 11.8 s in a trace. Deleting in the background would help, but has to keep the limit for temporary files correct.
- **Undoing grows with the rows:** about 1.6 µs for each inserted row with one index. A statement that has inserted more than about 30,000 rows can take longer than 50 ms.
- **The SQL text is parsed in one go:** about 7 ms per 100 KB. From about 700 KB on, that alone can exceed 50 ms.
- **Waiting for a lock is not cancelled.**

### For the next phases

- **New loops over rows, pages or batches need `stop::check()?`,** and work that must be finished needs `stop::shield()`.
- **A new kind of statement** does not compile in `cancel_tests.rs` until it is listed there, and then needs an example.
- **F8 and F9:** `CHECKPOINT`, `VACUUM` and `CREATE INDEX` already look at the token per page or batch. Their new steps have to keep that. The timing test copies gigabytes of files, so it runs `sync` before the large views.

## 10. F6 — Kinds of statements, readers of a user

### Where it is

| Step | Code |
| --- | --- |
| Kinds, `BoundStatement::kind` and the check of the syntax | [`sql/binder/kind.rs`](../src/sql/binder/kind.rs), called in [`preprocess.rs`](../src/sql/binder/preprocess.rs) |
| `set_allowed`, the check after binding and before running | [`sql/mod.rs`](../src/sql/mod.rs). `PreparedStatement::kind` in [`planner.rs`](../src/sql/planner.rs) |
| Equal hashes for equal contents | `view_creator`, `reads_like` and `SameReads` in [`rights/creator.rs`](../src/rights/creator.rs) |
| `open_view_cdc_reader_with_snapshot`, `ViewReader`, `ViewRows` | [`sql/view_reader.rs`](../src/sql/view_reader.rs) |
| Ending the readers of one user | `revoke_views` in [`db/revocation.rs`](../src/db/revocation.rs), `revoke_user` in [`dbsp/view.rs`](../src/dbsp/view.rs) |
| What a user learns about an eviction | `Call::ViewReader` in [`rights/errors.rs`](../src/rights/errors.rs) |
| Tests | [`statement_kind_tests.rs`](../tests/statement_kind_tests.rs), [`permission_reader_tests.rs`](../tests/permission_reader_tests.rs), `compare_readers` in [`permission_comparison_tests.rs`](../tests/permission_comparison_tests.rs), `no_view_reader_gets_a_row_after_its_right_was_revoked` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs), races while opening in [`db/tests/rights.rs`](../src/db/tests/rights.rs) |
| Documentation | [Allow only some statements](../docs/RUST_API.md#allow-only-some-statements), [Follow a view with the rights of a user](../docs/RUST_API.md#follow-a-view-with-the-rights-of-a-user) |

### Differences from the plan

- **The rights are checked after subscribing, without the lock of `change_rights`.** Subscribing can wait for a commit, and a change of rights would then wait too. The new rights are in effect before `revoke_views` looks for readers, so it either finds the new reader, or the reader fails its own check.
- **Every call checks the rights again,** after reading and before returning. The plan only ends the subscription. But a host can read the rows of a snapshot or a change much later, and they do not come from the subscription.
- **The reader has types of its own,** `ViewReader` and `ViewRows`. `CdcReader` and `SpineSnapshot` give access to more than a user may have.
- **Opening a reader needs the kind `Query`.** The plan does not say it. Without this, a session that allows nothing could still read views.
- **A refused statement has its own error,** `StatementNotAllowed`. `AccessDenied` says "a user cannot run", but the host can also limit a session without a user.
- **`TRUNCATE` is a `Write`,** and everything that configures the CDC log or the life of a view is `Admin`. The specification does not name them.
- **A reader that is too slow** learns it, without the commits. Before, users got `Withheld` for this and could not know that they have to start again.

### Measurements

Nothing in F6 aims at speed. `live-view-bench views` checks that commits did not become slower, `e4b1a3a` and F6 in turns, two runs each. Release build with LTO off, median in ms:

| Case | `e4b1a3a` | F6 |
| --- | --- | --- |
| 1 view, all rows match | 0.028, 0.044 | 0.034, 0.028 |
| 10 views, all rows match | 0.115, 0.135 | 0.109, 0.120 |
| 100 views, all rows match | 0.905, 1.240 | 1.191, 1.193 |
| 100 views, 200 rows each | 0.413, 0.474 | 0.408, 0.558 |
| 100 views, no row matches | 0.409, 0.524 | 0.491, 0.494 |

The two versions do not differ more than two runs of the same one. The specification did not measure these cases at `7017bb2` for FI-4 and FI-5. What a reader itself costs was not measured.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, five at a time | 1,689 passed, 9 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 32 passed |
| `permission_comparison_tests`, release, seeds from 1000, 10,000 statements | 2,139 followed changes, no difference. One of four tests failed, see below |
| The same, writes only, seeds from 2000, 6,000 pairs | Passed, 1,402 pairs with changes |

- **`a_user_cannot_tell_them_apart_with_writes_either` fails with the seeds from 1000,** because only 367 of 2,000 writes change something, and it demands 400. It found no difference. `e4b1a3a` gives the same numbers.
- **In the first full run, `a_snapshot_and_large_commits_of_a_database_arrive_complete` failed.** See the remaining risks. It passed in the last one.

**Protections removed.** Each was switched off in a separate copy:

| Removed | Test that failed |
| --- | --- |
| Check of the syntax, for the statements of `sqlparser` and for the others | `every_statement_has_its_kind`, for each of the two |
| Check when a prepared statement runs, and when a stream starts | `a_session_runs_only_what_its_set_allows`, for each of the two |
| Check for Z-sets, and for view readers | `deltas_are_writes_and_view_readers_are_queries`, for each of the two |
| Every call checks the rights | `nothing_arrives_after_a_right_was_revoked_between_two_calls` and three others |
| `revoke_views` ends the readers | `a_waiting_reader_ends_with_its_right_and_no_other` and two others |
| An ended reader stays ended | `two_apps_follow_one_view_until_one_loses_its_right` and three others |
| Ending a reader frees its queue | `a_revoked_reader_holds_no_changes` |
| Check after subscribing | `a_reader_that_is_being_opened_fails_if_its_rights_change` |
| Equal hashes for an owner and a user without limits | `an_owner_and_a_user_without_limits_read_the_same` |
| Views of the host are refused | `a_view_opens_only_for_a_user_who_reads_the_same` |
| Rows fail if the view was revoked, and stay failed | `two_apps_follow_one_view_until_one_loses_its_right`, for each of the two |
| An eviction does not name another view | `a_reader_learns_that_its_view_was_evicted_but_not_why_one_below_was` |

**No test noticed four of them:**

- **The check after binding.** The check of the syntax has refused the same statements before. The second one is for statements that are added later.
- **The user needs a right to every source.** Its hash differs anyway without one, because the creator had them all.
- **Copying the batches.** The buffers of such a view contained nothing hidden in the test, because its rows are filtered before they are stored. The copy protects against changes in how views store rows.
- **Checking after reading instead of before.** The difference only matters if the right goes while a call is running.

### Remaining risks

- **Equal contents are recognized by the text of the condition.** `space = 1` and `1 = space` are different. Such an app needs a view of its own.
- **An app with a view of its own can end it for others.** If its rights change or it is removed, the view is dropped and all readers fail. [Operations](../docs/OPERATIONS.md#run-the-sql-of-several-apps) recommends a user for shared views.
- **The time of a commit shows.** `ViewChange::commit_ts` counts the commits of everybody, as for all other changes that users get.
- **`a_snapshot_and_large_commits_of_a_database_arrive_complete` can fail on a busy computer.** It reads a view slot without waiting for the thread that writes it. With 16 tests at a time, it failed 6 of 80 times at `e4b1a3a` and 8 of 80 with F6. It was not changed.

### For the next phases

- **A new kind of statement** does not compile until `BoundStatement::kind` has it. It also belongs in `ast_kind` or `command_kind`, if it looks up a name, and in the list of `statement_kind_tests.rs`.
- **F7:** the queue of a reader is still charged to the view, and reading its rows to the memory of the database, not to the user.
- **The materialized views of users are dropped once** when a database from before F6 is opened, if their creator reads a source without limits by a grant. The hash of such a right has changed. Policy allows this, and the format stays V1.

## 11. F7 — Memory per user

### Where it is

| Step | Code |
| --- | --- |
| Pools and their claims | `memory_for_view`, `user_pool` and `BudgetClaim` in [`memory.rs`](../src/exec/spill/memory.rs). The memory of a view is a child of the pool of its user |
| Setting | `in_memory_view_user_budget_bytes` in [`exec/mod.rs`](../src/exec/mod.rs) |
| Merging depends on what is left | `room_for_waste`, used by `is_ram_merge_due` in [`ram.rs`](../src/exec/spill/spine/ram.rs) |
| Queues of readers | `ViewCdcHub::new` and `publish` in [`dbsp/view.rs`](../src/dbsp/view.rs) |
| Statistics | `ViewMemoryStats::user_pool`, `ViewPoolStats`, and four fields of `InMemoryViewStats` |
| Tests | [`view_pool_tests.rs`](../tests/view_pool_tests.rs), [`db/tests/view_pools.rs`](../src/db/tests/view_pools.rs), two unit tests in `memory.rs`, `views_that_share_a_pool_come_and_go_under_concurrent_commits` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) |
| Benchmark | Part `pool` of [`live-view-bench`](../src/bin/live-view-bench.rs) |
| Documentation | [Memory for the views of a user](../docs/CONFIGURATION.md#memory-for-the-views-of-a-user) |

### Differences from the plan

- **The queues of readers needed limits too.** The buffer of a reader depended on the limit of the view, so 100 readers could have filled the pool alone. It now takes at most 1/512 of the pool. A queue may hold at most an eighth of what is left of the pool. All views of a commit need room before the first one publishes, so allowing all of what is left was too much.
- **A full pool would have kept the worker of an `ASYNC` view busy forever.** It compared only the memory of its own view with the limit. It now evicts the view.
- **Errors name the limit that is closest,** the one of the view or the one of the pool. Their texts changed, because a view that ran out of memory need not have outgrown its limit.
- **`InMemoryViewStats` shows sums and the fullest pool,** not one entry for each user. `view_memory_stats` shows the pool of one view.

### Remaining risks

- **A small view can be evicted because of a large one of the same user.** The one that needs more goes, not the largest.
- **Creating a view uses the pool.** While a large one is being created, a commit can evict others of the same user.
- **Readers of other apps use the pool of the creator** of a shared view. Their queues are bounded, but not how many readers there are.

### Checks

These ran in F11, with its changes.

| Check of the plan | Test |
| --- | --- |
| 100 views of 200 rows fit into 64 MiB, with random changes and open readers | `a_hundred_small_views_of_a_user_fit_into_one_pool`, `stalled_readers_of_many_views_do_not_fill_the_pool` |
| A user who fills the pool loses only own views | `a_user_who_fills_the_pool_loses_only_own_views`, `views_that_share_a_pool_come_and_go_under_concurrent_commits` |
| Nothing is claimed after all views were dropped, or if one could not be created | `a_pool_is_claimed_with_the_first_view_and_given_back_with_the_last`, `a_view_that_finds_no_room_is_not_created` |

All of them passed, in debug mode, and the concurrent one also in release mode.

**Protections removed.** Each was switched off in a separate copy:

| Removed | Test that failed |
| --- | --- |
| Views of a user share a pool | `a_hundred_small_views_of_a_user_fit_into_one_pool` and ten others |
| The buffer of a reader depends on the pool | `stalled_readers_of_many_views_do_not_fill_the_pool` |
| A queue gets only a part of what is left | The same |
| Merging depends on what is left | The same, and `a_spine_may_waste_a_part_of_what_is_left` |
| The worker of an `ASYNC` view looks at the pool | `an_async_view_is_evicted_if_others_fill_the_pool` and one unit test |
| A new pool takes over the claim of an old one | `a_pool_that_is_given_back_can_be_claimed_at_the_same_time` |

### For the next phases

- **F11:** the hostile app should also create many views and leave their readers behind.
- **New code that reports refused memory** should use `MemoryManager::refusal`. The limit of the view alone is misleading in a pool.

## 12. F8 — Checkpoint and `VACUUM` in steps

### Where it is

| Step | Code |
| --- | --- |
| Checkpoint: most of the writing before `checkpoint_gate` | `write_before_checkpoint` in [`db/checkpoint.rs`](../src/db/checkpoint.rs), `sync_without_blocking` in [`wal/manager.rs`](../src/wal/manager.rs) and [`cdc/log.rs`](../src/cdc/log.rs) |
| `VACUUM` in batches, `vacuum_step` | `vacuum_pages` and `vacuum_batch` in `db/checkpoint.rs`, `vacuum_leaves` in [`btree/mod.rs`](../src/btree/mod.rs) |
| Freeing empty leaves | `unlink_empty_leaves` and `unlink_run` in `btree/mod.rs`, `TreeUnlink` in [`wal/record.rs`](../src/wal/record.rs) and [`wal/recovery.rs`](../src/wal/recovery.rs) |
| Tests | [`db/tests/maintenance.rs`](../src/db/tests/maintenance.rs), `leaves_are_freed_and_used_again_under_scans_writers_and_checkpoints` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs), `pages_that_are_being_evicted_can_be_freed` in [`buffer_pool.rs`](../src/storage/buffer_pool.rs), `pax_inspect_verify_knows_free_pages_that_were_used_since_the_checkpoint` in [`recovery_tests.rs`](../tests/recovery_tests.rs) |
| Benchmark | Part `maintenance` of [`live-view-bench`](../src/bin/live-view-bench.rs), with a new case for deleted rows |
| Documentation | [Run maintenance](../docs/OPERATIONS.md#run-maintenance-checkpoint-vacuum-and-hint-sweeps), [Checkpointing, vacuum, and garbage collection horizons](../docs/TRANSACTIONS.md#checkpointing-vacuum-and-garbage-collection-horizons) |

### Differences from the plan

- **`checkpoint_gate` is released between batches too,** not only `smo_lock`. Whoever waits for the gate to write keeps out all commits, so one checkpoint during a long `VACUUM` would have stopped them until its end.
- **A freed page needs no delay for earlier scans.** They find the next leaf by its ID only as long as `smo_epoch` is unchanged, and from the root otherwise. Only `TRUNCATE` of a table with views remembered page IDs. It now uses a cursor. Before, it could also miss rows if a leaf was split meanwhile.
- **The left neighbour takes over the keys of a freed leaf.** So the first leaf below an inner page stays, unless it is the only one. The next `VACUUM` can free it.
- **The meta page is written after commits go on again.** Recovery has a copy of it in the log.
- **The old log is closed after commits go on again.** Giving its space back took 45 ms.
- **`VACUUM` syncs the log whenever more than 1 MiB is waiting,** without a lock. Otherwise the next one who has to sync it does so while others wait: 84 ms with updated rows, and 353 ms if `VACUUM` was the first to sync after a large change.

**Two older defects** that F8 would have made frequent are fixed:

- **Freeing a page failed with `PagePinned` while another thread was writing it back to evict it.** Nobody used the page. In `VACUUM`, it had already left the tree and would have been lost. Freeing now waits for the other thread.
- **`pax-inspect verify` reported damage that did not exist,** if free pages were used again after the last checkpoint. `89a066d` does this after a `DROP TABLE`. It now accepts such a page if it is newer than the checkpoint.

### Measurements

`live-view-bench maintenance`, release build with LTO off. Longest wait of a commit in ms:

| Work, 300,000 rows | `7017bb2`, specification | `7017bb2`, benchmark of F1 | F8, 3 runs |
| --- | --- | --- | --- |
| `CHECKPOINT` | 328 | 289 | Below 1 |
| `VACUUM` | 236 | 192 to 197 | 1 to 5 |
| `VACUUM`, all but 1 in 10,000 rows deleted | Not measured | Not measured | 1 |

| Work, 1,000,000 rows | `b592fe3` | F8 | F8, runs up to 10 ms |
| --- | --- | --- | --- |
| `CHECKPOINT` | 273 to 853 | 6 to 9, or 149 to 4,614 if the disk stalls | 9 of 17 |
| `VACUUM` | 924 to 2,734 | 7 to 48, median 18.5, once 240 | 5 of 24 |
| `VACUUM`, all but 1 in 10,000 rows deleted | 481, one run | 4 to 71 | 3 of 6 |

- **The target of 10 ms is not met reliably.** Commits no longer wait for the work of a checkpoint or `VACUUM`, but still for the disk. The trace shows two causes:
  - **One sync of the log,** which keeps out everybody who wants to write to it. In the slow cases, it had to write 40 to 260 KiB. Syncing after 256 or 512 KiB instead of 1 MiB did not help.
  - **A plain write to the log while the file is being synced.** The file system holds it up, although `VACUUM` holds no lock during this sync.
- **The disk of the test computer is slow at times.** 1 MiB then took 18 to 24 ms to sync instead of 3 to 5 ms. 7,600 syncs of 32 KiB each, with nothing else running, took 0.8 ms in the median and up to 29 ms.
- **During the worst stalls,** a commit waited up to 4.6 s for a sync of its own. A checkpoint also syncs `data.pax` under the gate, which took 104 to 228 ms then, and about 1 ms otherwise.
- **At 300,000 rows,** all runs stayed below 10 ms.
- **`VACUUM` as a whole takes as long as before,** 2.1 s instead of 2.0 s.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All test binaries of `cargo test --locked --all-targets`, on top of `89a066d`, four at a time | 1,714 passed, 9 ignored |
| Again after the change of `pax-inspect`: all suites that use it, and `docs_tests` | Passed, with one new test |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 34 passed |
| The new test in it, alone, two or three at a time | 80 of 80 passed |
| Crash after every write and every sync of `VACUUM` and `CHECKPOINT` | All rows, index entries and pages there after each of about 125 different states |
| `pax-inspect verify` for each of these states, once by hand | 125 of 125 passed |

- **Seeds:** 1 to 6 in `random_steps_keep_every_row_that_someone_can_see`, and 7, 100 to 102, 200 and 201 in the concurrency test.
- **The crash test** gives each of `data.pax` and `wal.log` either everything that was written or only what was synced. It does not tear single pages.
- **`a_snapshot_and_large_commits_of_a_database_arrive_complete` failed in the first full run,** as described in [section 10](#10-f6--kinds-of-statements-readers-of-a-user). It failed in 10 of 603 runs of its binary at `b592fe3` and in 3 of 320 with F8. It was not changed.

**Protections removed.** Each was switched off in a separate copy:

| Removed | Test that failed |
| --- | --- |
| `smo_epoch` changes when a leaf is freed | `a_scan_does_not_follow_a_link_to_a_freed_leaf` |
| The leaf for new rows stays | `a_crash_at_any_moment_of_maintenance_loses_no_row_and_no_page` and two others |
| The left leaf takes over the keys | The same and four others |
| The right leaf gets a new link | The same and four others |
| Inner pages on the left take over the keys | `empty_leaves_and_the_pages_above_them_are_used_again` |
| Recovery frees the pages of the record | The same, and the crash test |
| A new horizon for each batch | `steps_go_on_where_the_last_one_stopped_and_use_a_new_horizon` |
| `VACUUM` holds `checkpoint_gate` during a batch, and releases it after | `a_long_vacuum_lets_others_in_and_ends_when_its_table_is_dropped`, for each of the two |
| Writing before the gate, and the meta page after it | `commits_go_on_while_a_checkpoint_writes_the_changed_pages`, for each of the two |
| Syncing the log before the first batch | `commits_go_on_while_a_vacuum_syncs_what_others_have_written` |
| Waiting for an eviction | `pages_that_are_being_evicted_can_be_freed`, and the concurrency test in 6 of 6 runs |
| `TRUNCATE` uses a cursor | The concurrency test, in 8 of 20 runs |

**No test noticed one of them:** recovery skips the freed pages of records from before the checkpoint. It also compares the LSN of each page, which protects the ones that were used again.

### Remaining risks

- **If a write fails while pages are being freed,** and a checkpoint succeeds before the next recovery, these pages stay unused. No rows are lost.
- **Leaves that retire overflow values** still sync the log under `smo_lock`, one leaf at a time. The measurements have no such rows.
- **`VACUUM` can wait for a long time to finish** under constant commits, because it lets them in after each batch.

### For the next phases

- **F9:** `backfill_index` remembers page IDs. That is safe only because it holds `checkpoint_gate` for writing. Without the gate it must use a cursor, because `VACUUM` can free the pages.
- **F9 and F11:** to stay below 10 ms on such a disk, commits must not wait for a sync that they do not need. The log would have to accept records in memory while its file is being synced. This is a larger change of `WalManager` and was not started.
- **F10:** pages of indexes are not freed, and leaves with a few rows left are not merged. An empty first leaf can stay below each inner page until the next `VACUUM`. So deleting most rows does not give back everything.
- **F10:** `VacuumStats::pages_freed` counts what goes to the free list.

## 13. F9 — `CREATE INDEX` without blocking

This section was written after the commit, from the code, its tests and new measurements at `a6b8264`.

### Where it is

| Step | Code |
| --- | --- |
| Register, fill, check, publish, and giving the pages back | `IndexBuild` in [`db/index_build.rs`](../src/db/index_build.rs) |
| Reading the rows by row ID, and which rows hold a key | `leaf_index_entries` and `row_key_claim` in [`btree/mod.rs`](../src/btree/mod.rs), `key_claim` in [`mvcc/txn.rs`](../src/mvcc/txn.rs) |
| Writers maintain the unfinished index | `CatalogState::building` in [`db/mod.rs`](../src/db/mod.rs), `maintained_index` in [`db/txn.rs`](../src/db/txn.rs), `checks_unique` in [`index/mod.rs`](../src/index/mod.rs) |
| Checkpoints keep the log | `unfinished_index_builds`, used in [`db/checkpoint.rs`](../src/db/checkpoint.rs) |
| Transactions older than a unique index | `unique_from` in `index/mod.rs` and [`sql/planner.rs`](../src/sql/planner.rs) |
| Refused changes of the table | `Error::IndexBeingBuilt` |
| Tests | [`db/tests/index_build.rs`](../src/db/tests/index_build.rs), `indexes_are_built_under_writers_vacuum_and_checkpoints` in [`concurrency_tests.rs`](../tests/concurrency_tests.rs) |
| Documentation | [How an index is built](../docs/INDEXES.md#14-how-an-index-is-built) |

### Differences from the plan

- **Versions that no snapshot can see get no entry.** The plan says every row version. `VACUUM` would remove these entries, and their keys can be too large for the index.
- **Older transactions can still see two rows with the same key** of a new unique index. For them, the planner treats it as not unique, and a prepared statement that relies on it fails with `StatementInvalidated`.
- **`TRUNCATE` is not refused.** It deletes the rows one by one while an index is being built.
- **`drop_subscription` with `OnDrop::Drop` is refused too,** like `DROP TABLE`.
- **A build of a unique index can wait for a transaction without a time limit,** if that has written one of two equal keys. So `create_index` must not run on the thread that has to end it. The wait can be cancelled.

### Measurements

`live-view-bench maintenance`, release build with LTO off, one run at a time. All rows were changed before. A temporary change, which is not in the repository, ran only these cases, added the unique index and printed the size of the files.

| Work | Rows | Longest wait of a commit in ms, each run | Up to 10 ms |
| --- | --- | --- | --- |
| `CREATE INDEX` | 1,000,000 | 1.8, 2.0, 2.5, 2.6, 3.4, 9.2, 16.3, 21.9, 30.7, 7,062 | 6 of 10 |
| `CREATE UNIQUE INDEX` | 1,000,000 | 1.8, 8.4, 12.4, 40.6, 47.6 | 2 of 5 |
| `CREATE INDEX` | 300,000 | 1.5, 10.8, 11.3, 17.9, 35.0, 86.2 | 1 of 6 |

- **The target of 10 ms is not met reliably.** In all runs but one, at most 3 of about 850 to 2,500 commits took longer than that. The median commit took 0.2 ms or less.
- **In the run with 7,062 ms, the build took 29 s** instead of 1.7 to 2.0 s, and 44 commits took longer than 10 ms. F8 saw stalls of the disk like this. F11 found [the cause](#slow-commits-during-maintenance).
- **The log grows by about 190 bytes per row** for an index on one `BIGINT`: 182 MiB for 1,000,000 rows and 54 MiB for 300,000. That includes the commits meanwhile. It cannot be truncated before the build ends.

### Checks

| Check of the plan | Test |
| --- | --- |
| Equals an index that was built alone, under random writes, open transactions and `VACUUM` | `an_index_built_under_random_writes_equals_one_built_alone`, 24 seeds |
| Finds a duplicate that appears at any step | `no_order_of_two_writers_and_the_build_lets_a_key_in_twice` |
| Crash at every step | `a_crash_at_any_moment_of_a_build_leaves_a_whole_index_or_none_and_loses_no_page` |
| Cancel at every step | `a_build_that_is_cancelled_at_any_step_leaves_no_trace` |
| `DROP TABLE`, `ALTER TABLE` and the same name are refused | `schema_changes_that_a_build_cannot_survive_are_refused` |
| No commit waits longer than 10 ms with 1,000,000 rows | **Not met reliably,** see above |

| Run | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked --all-targets` | One warning, `unnecessary_unwrap` in `db/tests/index_build.rs` |
| All debug test binaries, four at a time | 1,728 passed, 9 ignored |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 35 passed |
| The new test in it, alone, four at a time | 40 of 40 passed |

**`a6b8264` fixes two tests,** no other code:

- **`ddl_crossed_with_seed_pressure_completes_without_deadlock` seemed to hang.** Nothing woke it when `CREATE INDEX` was done, so it slept for 10 s each time. It now takes 9 s.
- **`indexes_are_built_under_writers_vacuum_and_checkpoints` failed in 5 of 16 release runs.** It ran `pax-inspect` without a checkpoint after `VACUUM`. All 6 databases that were kept passed `pax-inspect verify` after they had been opened once.

### Protections that were removed

F11 did this. Each was switched off in a separate copy:

| Switched off | Test that fails |
| --- | --- |
| Writers maintain the unfinished index | `a_key_that_moves_to_another_row_is_no_duplicate` |
| Adding the rows that were there before | 13 tests |
| Writers check the index before the build looks for duplicates | `an_insert_that_ignores_conflicts_also_ignores_those_with_an_unfinished_index` |
| Looking for duplicates | `no_order_of_two_writers_and_the_build_lets_a_key_in_twice` and six others |
| Waiting for a transaction that decides about a duplicate | The same and two others |
| Older transactions do not rely on a unique index | `a_transaction_that_began_before_the_index_still_sees_all_duplicates` |
| Checkpoints keep the log | `a_crash_at_any_moment_of_a_build_leaves_a_whole_index_or_none_and_loses_no_page` |
| Changes of the table are refused | `schema_changes_that_a_build_cannot_survive_are_refused` |
| Giving back the pages of a build that failed | `a_build_that_is_cancelled_at_any_step_leaves_no_trace` and four others |

Some of these runs were stopped by a time limit after the test had failed.

### Remaining risks

- **`pax-inspect verify` can report damage that does not exist,** if a database was closed without a checkpoint after `VACUUM` had freed leaves. A leaf can then be on disk without its parent. Opening the database repairs that.
- **Constant transactions can delay a unique index,** because the build waits for each one that has written one of two equal keys.

### For the next phases

- **F10:** the log cannot shrink while an index is being built, so a build needs room for it within the limit.
- **F11** traced the slow commits, see [section 15](#slow-commits-during-maintenance).

## 14. F10 — Size limit

### Where it is

| Step | Code |
| --- | --- |
| Counting, the reserve, and who may use how much of it | `DiskUsage`, `Limits` and `Reserve` in [`storage/usage.rs`](../src/storage/usage.rs) |
| Setting and statistics | `DbConfig::max_database_bytes`, `DatabaseStats::size` |
| Number of free pages, also after opening | `free_pages` in the meta page ([`page/meta.rs`](../src/page/meta.rs)), `AllocState` in [`storage/disk.rs`](../src/storage/disk.rs), `recover_free_list` in [`wal/recovery.rs`](../src/wal/recovery.rs) |
| Room for a row and for its commit | `admit_row`, `reserve_deltas` and `DeltaSize` in [`db/txn.rs`](../src/db/txn.rs) |
| Room for new pages, splits and compaction | `BufferPool::admit`, `admit_split` in [`btree/mod.rs`](../src/btree/mod.rs) |
| Room for DDL | `admit_ddl` in [`db/catalog.rs`](../src/db/catalog.rs) |
| `VACUUM` and `CHECKPOINT` in a full database | `vacuum_pages`, `keeps_log` in [`db/checkpoint.rs`](../src/db/checkpoint.rs) |
| Freeing empty leaves of indexes | `free_empty_index_leaves` in [`index/mod.rs`](../src/index/mod.rs), record `IndexTreeUnlink` |
| Giving back the last CDC segment | `seal_unneeded_active_segment_locked` in [`cdc/log.rs`](../src/cdc/log.rs), `gives_back_last` in [`cdc/view_log/writer.rs`](../src/cdc/view_log/writer.rs) |
| Error for users without numbers | [`rights/errors.rs`](../src/rights/errors.rs) |
| Tests | [`db/tests/size_limit.rs`](../src/db/tests/size_limit.rs), `a_vacuum_frees_the_empty_leaves_of_an_index`, `a_crash_loses_no_page_that_was_freed_before_the_build`, `a_full_database_stays_within_its_limit_under_concurrent_work` |
| Documentation | [A full database](../docs/OPERATIONS.md#a-full-database), [Room in a limited database](../docs/TRANSACTIONS.md#room-in-a-limited-database) |

**How it works.** Whatever makes a file grow first sets aside the most that it can need, and gives the rest back afterwards. A transaction does this for each row, also for what the row adds to the commit. So a commit never finds out halfway that there is no room.

### Differences from the plan

- **`VACUUM` now frees empty leaves of indexes.** F8 left them. New entries often have other keys, so the leaves stayed empty: in a database that was filled with indexed rows, 90 inserts fitted at first, then 68, then 54. Now it is 90 or 91 each time.
- **There is no check before a statement.** Each row is checked before it is written, which is stricter.
- **The reserve is a tenth of the limit, but at least 128 pages.** So the limit has to be at least 512 pages. The last 16 pages are only for checkpoints.
- **Views and `DELETE` get only parts of the reserve.** A deleted row also goes to the CDC log, if a slot or a view needs it. In a first version, `DELETE` filled the reserve with that. The view then had no room to apply it, and the CDC log could never shrink.
- **`CHECKPOINT` goes on if a view cannot be saved for lack of room.** Otherwise the log could not shrink either.
- **A `REFRESH ASYNC` view does not fail** but waits for room, and so does the output of views for slots.
- **A commit can still fail for one reason:** a `REFRESH SYNC` view needs temporary files and even the reserve is used up. It fails before anything is published.
- **Undoing a transaction can stop early** if there is no room for the log. The rest is invisible, as after a crash, and `VACUUM` removes it.
- **`GRANT` and the like go on working** in the reserve. They are small, and the host may need them.
- **Two new log records and four bytes in the meta page.** All formats stay V1.

### A defect that was found on the way

After a crash during `CREATE INDEX`, recovery gives back the pages of the unfinished index. It lost those that the same log had already freed before the build took them. This was so before F10. Now the later of the two counts.

### Checks

| Check of the plan | Test |
| --- | --- |
| Rows, indexes, long texts, slots, versions of one row, each also after a restart and a crash | `a_database_full_of_…_becomes_usable_again`, and one for output of a view. Each fills the database three times and compares how much fits |
| The files never exceed the limit | These and the random test add up the files at every write and sync of `data.pax` and `wal.log`. The concurrent test does it all the time |
| Rolling back at the limit | `a_transaction_that_hits_the_limit_can_be_rolled_back` |
| Statements of all kinds, with crashes | `random_statements_at_the_limit_change_all_or_nothing`, seeds 1 to 8 |
| A commit has enough room | `a_commit_never_writes_more_than_was_set_aside_for_it`, seeds 1 to 24 |

The limits in the tests are 4 to 64 MiB, so no disk was filled.

**One row cannot fill a database with short versions,** because one page has to hold all of them. The write then fails with `PageVersionChainFull`. The test uses long texts, which are in other pages.

### Measurements

A temporary program, which is not in the repository, wrote rows with one index, `sync_on_commit: false`, release build with LTO off. Median and range of 7 runs each, in µs per row.

| Work | Before F10 | Without a limit | With a limit |
| --- | --- | --- | --- |
| 100,000 inserts, each with its own commit | 8.8 (7.9 to 10.7) | 10.3 (8.1 to 13.0) | 9.7 (8.1 to 13.4) |
| 300,000 inserts, 1,000 in a commit | 4.5 (4.4 to 5.4) | 5.0 (4.4 to 5.9) | 4.8 (4.5 to 5.8) |
| 100,000 updates, each with its own commit | 13.8 (10.7 to 17.9) | 13.4 (11.1 to 17.8) | 12.8 (10.9 to 19.0) |

The spread is larger than the differences, so a small cost cannot be ruled out.

How often a write fitted into a database of 6 MiB, first and after making room the last time:

| Filled with | First | Last |
| --- | --- | --- |
| Rows | 150 | 150 |
| Index entries | 91 | 90 |
| Long texts | 47 | 47 |
| Versions of one row | 42 | 41 |
| Changes for a slot | 65 | 64 |
| Changes of a view | 61 | 56 to 63 |

### Protections that were removed

Each was switched off in a separate copy, and then these tests failed. With all of them on, the same copy passed.

| Switched off | Test that fails |
| --- | --- |
| Rows ask for room | `a_database_can_be_opened_with_a_limit_that_it_exceeds` |
| Room for the commit beforehand | `a_commit_never_writes_more_than_was_set_aside_for_it` |
| Reserve for `DELETE` | `an_async_view_catches_up_after_there_is_room_again` and one more |
| The later owner of a freed page counts in recovery | `a_crash_loses_no_page_that_was_freed_before_the_build` |
| Looking for deleted files before refusing | `a_write_finds_the_room_that_deleted_files_have_left` |
| Giving back the last CDC segment | `a_database_full_of_changes_for_a_slot_becomes_usable_again` and two more |
| Reserve for views | `a_database_full_of_changes_of_a_view_becomes_usable_again` |
| Freeing empty index leaves | `a_vacuum_frees_the_empty_leaves_of_an_index` and two more |
| `VACUUM` runs a checkpoint and goes on | 8 tests |
| Undoing may stop early | `a_transaction_ends_even_if_there_is_no_room_to_undo_it` |
| Splits ask for room | `a_database_full_of_rows_becomes_usable_again` and two more |
| Number of free pages after opening | `a_full_database_stays_within_its_limit_under_concurrent_work` |
| Temporary files are refused | `random_statements_at_the_limit_change_all_or_nothing` |
| Last pages only for checkpoints | `a_database_full_of_rows_becomes_usable_again` and others |
| Giving back the last segment of the output of a view | `a_database_full_of_changes_of_a_view_becomes_usable_again` |
| Link to the leaf before the freed ones | `a_vacuum_frees_the_empty_leaves_of_an_index` and others |
| Limit for what `DELETE` adds to the CDC log | `deletes_leave_room_for_those_who_follow_them` |

At first no test noticed four of them: the room for undoing, the later owner, looking for deleted files, and the limit for `DELETE`. The tests in these rows were added for that.

### Runs

| Run | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked --all-targets` | One warning, the same as in F9 |
| All debug test binaries, four at a time, while other builds ran | 1,748 passed, 9 ignored, 1 failed, see below |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 36 passed |
| `a_full_database_stays_within_its_limit_under_concurrent_work` in it, alone, four at a time | 20 of 20 passed. About half of 1,000 statements were refused. At most 8,275,840 of 8,388,608 bytes |

**One test is fragile on a busy computer:** `no_subscription_delivers_a_row_after_its_right_was_revoked` failed in two debug runs of all tests. It wants to see at least 11 changed rows, and saw 7 and 3. No wrong row was delivered. F10 is not the cause: in 14 runs each, side by side, it saw 11 to 64 rows without F10 and 13 to 47 with it, and all passed. F11 changed the test.

`pax-inspect verify` now also compares the number of free pages, but only if the log has nothing newer than the last checkpoint.

### Remaining risks

- **A large view may have to be dropped.** Saving a view writes its whole contents once more, and following a `DELETE` needs room too. If a view fills the database, there may not be enough. `DROP MATERIALIZED VIEW` always has room. `dropping_a_view_makes_room` checks that.
- **A `DELETE` of very many rows does not fit into the reserve.** The rows have to be deleted in parts, with `CHECKPOINT` in between.
- **Every transaction that wrote something takes 16 bytes in each checkpoint record, forever.** That was so before. With a small limit and very many commits, it uses up the room.
- **The limit is for all users together.** One can use up the room of the others.

### For the next phases

- **F11:** the test above needs a lower threshold or more time, so that a busy computer does not make it fail.
- **F12:** one database per app gives each app its own limit. In a shared one, the host has to count itself.

## 15. F11 — Release checks

### Where it is

| Step | Code |
| --- | --- |
| The hostile app | [`hostile_app_tests.rs`](../tests/hostile_app_tests.rs). `cargo test` runs a short version. The minute is `--release -- --ignored --nocapture`, with `FDB_SECS` and `FDB_SEED` |
| Longest `limit_step_ms` of a user, only views in memory | `resolve_storage` in [`db/views.rs`](../src/db/views.rs) |
| Limit for all views of a user | `CommitSteps` and `UserWatch` in [`dbsp/step.rs`](../src/dbsp/step.rs) |
| Limit for the end of `CREATE MATERIALIZED VIEW` | `run_gated` in `db/views.rs`, `VIEW_SEED_TIMED_OUT_ROUNDS` in [`db/mod.rs`](../src/db/mod.rs) |
| Cancelling while a definition is checked | `Error::explained` in [`error.rs`](../src/error.rs) |
| Planning without the statistics of the database | `buffer_pool_pages` in `db/mod.rs`, used in [`opt/stats.rs`](../src/sql/opt/stats.rs) |
| Regression tests | [`view_step_limit_tests.rs`](../tests/view_step_limit_tests.rs), `a_new_view_holds_up_commits_no_longer_than_its_limit` in [`in_memory_views.rs`](../src/db/tests/in_memory_views.rs), `a_cancelled_check_of_a_view_or_trigger_says_so` in [`db/tests.rs`](../src/db/tests.rs) |
| Comparison of two databases | `compare_allowed` and `maintain_copy` in [`permission_comparison_tests.rs`](../tests/permission_comparison_tests.rs) |
| Documentation | [Time for the views of a user](../docs/CONFIGURATION.md#time-for-the-views-of-a-user), [Run the SQL of several apps](../docs/OPERATIONS.md#run-the-sql-of-several-apps) |

### What the security review found

All changes since `7017bb2` were read, and the hostile app ran against `d5ae192`. There, the other user made 164 commits in 20 s, and the slowest took 1,098 ms. In another run, the commits of that user began to fail after 13 s.

| Finding | Change |
| --- | --- |
| An app could turn its time limit off with `limit_step_ms = 0`, or set a huge one | For views of users, the configured default is also the maximum |
| An app could create a durable `REFRESH SYNC` view. It has no time limit, and if it fails, so do the commits of everybody | New setting `exec.user_views_in_memory_only`, **off by default** |
| Many views that each stay below their limit add up | New setting `exec.in_memory_view_user_limit_step_ms`, **off by default** |
| At its end, `CREATE MATERIALIZED VIEW` applies the last commits while all others wait, up to 494 ms. This showed only in runs of a full minute | This work has the limits of the view. After three attempts, the creation fails with the new error `ViewTooSlow` |

**Two of the four need settings.** A host that runs several apps has to set them. [Operations](../docs/OPERATIONS.md#run-the-sql-of-several-apps) says so.

**One more defect, not found by the review:** a statement that was cancelled while the definition of a view or trigger was being checked could fail with `InvalidSchema` or `SqlExec` instead of `Cancelled`. F5 missed that. It changed nothing in the database. `a_cancelled_statement_has_changed_nothing` found it with the seed 1798124891800970067.

### The hostile app

It creates failing, slow, large and many views, reads with long statements and writes many rows, for 60 s. The settings are 20 ms per view, 30 ms per user and only views in memory. Release build with LTO off, nothing else running. The commits are those of the other user:

| Seed | Commits | Median ms | p99 ms | Slowest ms |
| --- | --- | --- | --- | --- |
| 1 | 12,304 | 1.9 | 17.7 | 78.3 |
| 3 | 10,151 | 2.5 | 22.1 | 63.1 |
| 5 | 14,059 | 1.5 | 15.6 | 67.7 |

Before the fourth finding was fixed, the slowest was 495 ms with seed 1 and 509 ms with seed 3.

The final code with seed 7: 11,350 commits, median 2.0 ms, p99 18.9 ms, slowest 82.6 ms.

### Benchmark against `7017bb2`

Release builds with LTO off, on an idle computer, both versions in turns. **None of the new options was set.** Median of four rounds each, in ms, except for the last column, which has the slowest commit of all rounds. The numbers of `d5ae192` and of single rounds are in the sections of the phases.

| Case | Median, `7017bb2` | Median, F11 | Slowest, `7017bb2` | Slowest, F11 |
| --- | --- | --- | --- | --- |
| No view | 0.013 | 0.011 | 0.08 | 0.07 |
| 1 view, all rows match | 0.036 | 0.034 | 2.2 | 0.2 |
| 10 views, all rows match | 0.124 | 0.135 | 14.2 | 3.3 |
| 100 views, all rows match | 1.01 | 1.12 | 221 | 7.3 |
| 100 views, 200 rows each | 0.61 | 0.43 | 2.1 | 0.9 |
| 100 views, no row matches | 0.40 | 0.44 | 0.9 | 1.0 |
| Merging, 1 view with 100,000 rows | 0.026 | 0.029 | 8.4 | 0.8 |
| Merging, 10 views with 100,000 rows | 0.105 | 0.122 | 77.8 | 1.9 |
| Merging, 50 views with 20,000 rows | 0.52 | 0.57 | 95.8 | 4.9 |
| 1 view with 100,000 rows, all rewritten | 0.028 | 0.031 | 11.2 | 10.6 |
| 10 views with 20,000 rows, all rewritten | 0.120 | 0.125 | 19.4 | 11.5 |
| Reading one of 50 views after 10 commits | 3.7 | 3.9 | 7.1 | 7.1 |

These ran twice each before the last fixes, median in ms:

| Case | `7017bb2` | F11 |
| --- | --- | --- |
| `LIMIT 10`, change outside | 1.12 to 1.13 | 0.03 to 0.04 |
| `LIMIT 10`, change inside | 1.05 to 1.11 | 0.13 to 0.16 |
| `LIMIT 1000`, change outside | 1.36 to 1.49 | 0.04 |
| `LIMIT 1000`, change inside | 1.80 to 1.88 | 0.85 to 0.90 |

And these too, in ms. They have 300,000 rows, and the wait is the longest one of a commit:

| Work | Wait, `7017bb2` | Wait, F11 | Whole, `7017bb2` | Whole, F11 |
| --- | --- | --- | --- | --- |
| `CHECKPOINT` | 298, 311 | 7, 6 | | |
| `VACUUM` | 238, 234 | 1, 19 | 498, 517 | 741, 848 |
| `VACUUM` of deleted rows | 153, 213 | 3, 13 | About 950 | 1,426, 1,529 |
| `CREATE INDEX` | 306, 471 | 17, 32 | 306, 471 | 633, 619 |
| Creating a view | 13, 11 | 12, 14 | | |

Wakeups per second while idle for 60 s: 4 to 34 with the sweeper, a durable view slot or a maximum age of the log, and none with F11.

Sessions and users (`rights-bench`), in µs, three rounds each in turns, host and user with a condition:

| Call | `7017bb2` | F11 |
| --- | --- | --- |
| `SELECT` by primary key, prepared | 8.0 to 8.9, 11.2 to 12.2 | 8.5 to 9.4, 11.9 to 13.0 |
| The same as text | 118 to 132, 177 to 199 | 117 to 128, 180 to 193 |
| Join of 100 rows, prepared | 752 to 784, 906 to 928 | 743 to 827, 944 to 985 |
| `UPDATE` by primary key, prepared | 25 to 32, 30 to 38 | 25 to 42, 29 to 48 |

**What is slower:**

- **Commits with in-memory views, by up to 16% in the median.** The differences are a few µs per view, hardly more than those between two rounds. The likely reason is that views merge less often (FI-10), which makes the slowest commits up to 40 times faster.
- **`VACUUM` and `CREATE INDEX` as a whole,** because they let commits go on.
- **A `SELECT` as text took about 35 µs longer since F10, which is fixed.** For every statement, the planner asked for all statistics of the database to learn the size of the buffer pool. Since F10, these include the size of the files, so each statement listed directories. `a_statement_does_not_look_at_the_files` checks this.

`ingest-bench` and `view-cdc-bench` ran twice each and show no difference that repeats. Commits of 10,000 rows seemed to take 13 to 17 ms instead of 6. But that depends on the disk, which becomes slow after some minutes of writing: in another order, `7017bb2` needed 14.7 ms and F11 5.9 ms for the same case.

### Slow commits during maintenance

F8 traced [its slow commits](#12-f8--checkpoint-and-vacuum-in-steps), F9 did not. To look at both together, a temporary program looked every millisecond at what the committing thread was doing, as soon as a commit took longer than 5 ms, in three runs with 1,000,000 rows. **It waits for the disk or the file system:**

| Where the 166 slow commits spent most of their time | Commits | Longest |
| --- | --- | --- |
| In `write` or `pwrite`, mostly while ext4 waits for its journal | 111 | 1,076 ms |
| Waiting for a lock of fdb, mostly while the maintenance syncs a file | 42 | 48 ms |
| In `fdatasync` or `fsync` | 12 | 818 ms |
| Elsewhere in the kernel | 1 | 7 ms |

So a commit can wait even if it does not sync, because writing to a file also needs the journal while another thread syncs. To avoid that, a commit would have to leave all writing to another thread. In the first run, no commit waited longer than 13 ms for `CHECKPOINT`, `VACUUM` or `CREATE INDEX`. In the others the disk was slower, up to 1,192 ms.

### Differences from the plan

- **Two new settings and an error.** The plan only says to fix what the hostile app finds.
- **`limit_step_ms` of a user is lowered without an error.** The app cannot know the setting of the host.
- **Creating a view with a time limit can now fail** where it succeeded before and the view was evicted right away. This also applies to views of the host.
- **Two old tests changed.** `no_subscription_delivers_a_row_after_its_right_was_revoked` is content with fewer rows if the computer is busy. `time_limits_race_drops_and_failing_commits` accepts `ViewTooSlow`. When it did not yet, it failed, and then ran forever because nobody stopped its writers. They now stop.

### Comparison of two databases

New are the kinds of statements that a session allows, cancelled statements, the limits for views of users, refused and cancelled Z-sets, and `CHECKPOINT`, `VACUUM`, `vacuum_step` and `CREATE INDEX` in only one of the two databases.

| Test | Seeds | Result |
| --- | --- | --- |
| Statements | 1 to 12 | 3,000 statements, 1,830 refused, 448 views, 714 followed changes |
| Statements, release | 3000 to 3039 | 10,000 statements, 6,417 refused, 1,652 views, 2,118 followed changes |
| Writes | 1 to 20 | Passed |
| Writes, release | 2000 to 2059 | 6,000 pairs, 1,402 with changes |
| Z-sets, release | 3000 to 3059 | 6,000 pairs, 1,733 applied |
| SQL and the same Z-set, release | 3000 to 3059 | 6,000 Z-sets, 1,094 applied |

No user could tell the two databases apart. **The first run with the seeds 3005 and 3015 failed, because of the test.** It changed hidden rows while two temporary rows were there, and deleting these made a group visible that differed. Such changes are now left out. The test had this gap since F6.

### Protections that were removed

| Switched off | Test that fails |
| --- | --- |
| Longest `limit_step_ms` of a user | `a_user_gets_no_more_time_than_the_default` |
| Only views in memory | `a_host_can_keep_users_from_creating_durable_views` |
| Limit for all views of a user | `the_views_of_a_user_share_their_time_with_group_commit` and `…_without_group_commit` |
| The exact path begins with the whole time | `the_views_of_a_user_share_their_time_with_group_commit` |
| Limit for the end of the creation | `a_new_view_holds_up_commits_no_longer_than_its_limit` |
| `Cancelled` stays `Cancelled` | `a_cancelled_check_of_a_view_or_trigger_says_so` |
| The planner reads only the size of the buffer pool | `a_statement_does_not_look_at_the_files` |

F11 also did this for [F7](#11-f7--memory-per-user) and [F9](#13-f9--create-index-without-blocking).

### Runs

| Run | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All debug test binaries, four at a time | 1,759 passed, 10 ignored |
| The same before the last fixes | 1,720 passed, 1 failed, 1 hung. These were `a_cancelled_statement_has_changed_nothing` and `time_limits_race_drops_and_failing_commits`, see above |
| `cargo test --locked --release --test concurrency_tests`, LTO off | 36 passed |
| `time_limits_race_drops_and_failing_commits`, release, seeds 1 to 4 and 244 | Passed, 3 to 6 views refused in each |
| `a_cancelled_statement_ends_within_50_ms`, release, alone | Passed |
| `the_limit_is_kept_to_a_few_milliseconds`, release, alone | Passed, at most 8.7 ms over a limit of 50 ms |

### Remaining risks

- **Without the two settings, an app can still hold up or fail the commits of others.** They are off by default, like all limits of this plan.
- **The limits of several users add up,** and a commit that evicts a view can take twice the limit of a user.
- **All apps share `memory_limit_bytes`, the spill space and the size limit.** One app can use them up, so that statements of others fail.
- **The number of readers per user is not limited.** A host that opens them for its apps has to count them.
- **`a_snapshot_and_large_commits_of_a_database_arrive_complete` can still fail on a busy computer,** see [section 10](#10-f6--kinds-of-statements-readers-of-a-user).
- **Not examined,** as the plan says: random input for the parser, a panic during a commit, and a full disk.

### For the next phase

- **F12:** a host that runs apps needs `in_memory_view_default_limit_step_ms`, `in_memory_view_user_limit_step_ms`, `in_memory_view_user_budget_bytes`, `user_views_in_memory_only`, `max_database_bytes` and `set_allowed`. The specification should name them as a set.
- **D2, D3, D4 and D5** still waited for confirmation at this point. They are determined now.

## 16. F12 — Specification for crates

The result is [specs/crates.md](../specs/crates.md). As planned, no code of fdb has changed.

### What it answers

| Question of the plan | Answer | Section |
| --- | --- | --- |
| Which crates exist? | One new one, `fdb-query`, below `fdb` | [3](../specs/crates.md#3-crates) |
| Which trait provides tables? | `RelationCatalog` for binding, `PlanCatalog` for planning, and a new `TableAccess` for running | [4](../specs/crates.md#4-how-queries-get-their-tables) |
| How does a view run without a database? | With `LocalView` | [5](../specs/crates.md#5-a-view-without-a-database) |
| What happens with spilling? | A view in the app never writes files. A change that needs too much memory is refused | [6](../specs/crates.md#6-memory-and-files) |
| In which order does the code move? | Five steps remove dependencies, one moves the files, one adds `LocalView` | [8](../specs/crates.md#8-order-of-the-work) |

### Differences from the plan

- **A trial was made,** although the plan asks only for a specification. A copy outside the repository was cut until it compiled without storage, so that the specification does not rest on guesses.
- **The example without storage compiles already,** but only in that copy.
- **Encoding is a smaller part of the problem than the plan expected.** Moving keys and the codec is enough for the operators of views. Most of the work is in the binder, the planner and the scans, because one crate contains all of `src/sql` and `src/exec`.

### Measurements

They are in [appendix A of the specification](../specs/crates.md#appendix-a-the-trial). For 10,000 rows, a search is created in 1.5 to 1.7 ms, and a change of one row takes 4 to 62 µs.

### Runs

| Run | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All debug test binaries, four at a time | 1,759 passed, 10 ignored, as in F11 |
| Links and anchors in the changed documents | All resolve |
| The example of the specification and a view over a view, in the trial | Ran with the expected results |

No protection was removed to see a test fail, because there is no new code. The release concurrency test is not required for F12 and was not run.

### Remaining risks

See [section 11 of the specification](../specs/crates.md#11-risks). The largest is that rights reach the binder in a different way.

### For the work that follows

- **C1 to C5** in [section 10 of the specification](../specs/crates.md#10-decisions) are determined, all as recommended. So the work can begin.
- **Begin with step 1 of the specification.** Its test of the layers keeps new dependencies out.
- **The settings for a host that runs apps** are listed together in [section 7](../specs/crates.md#7-settings-for-a-host-that-runs-apps).

## 17. FI-14 — Long values and the memory limit

[FI-14](../specs/frt_improvements.md#fi-14-long-values-count-toward-the-memory-limit) was added after the plan, so it has no phase there.

### What changed

- **Statistics read no overflow pages.** `btree::sample_table` counts the values on the 8 leaves directly, and keeps each distinct value once. The number of its first page stands for a long value. A default as long as the values on overflow pages gets one number for all rows from before `ADD COLUMN`.
- **An index scan has a budget of bytes for each batch.** `next_owned_index_rows` stops when it is used up, and the cursor continues with the first entry that was not used.

### Differences from the proposal

- **The length is checked before a row is read,** not only afterwards. The leaf has it, as for a table scan. Otherwise a batch could contain one long row too many.
- **Defaults were a third gap.** The sample copied the default of an added column for every row: 40 MB for 2,000 rows and 20 kB. The size of a default is limited by the catalog page.

### Measurements

Peak of all allocations from planning to the last batch, right after opening, limit 16 MiB, one worker thread:

| Query | Before | After |
| --- | --- | --- |
| `SELECT id`, 1,000 rows of 100 KB | 200 MB, 361 ms | 0.3 MB, 3 ms |
| `SELECT id`, 4,000 rows of 100 KB | 624 MB, 1,258 ms | 0.5 MB, 7 ms |
| `SELECT id`, 400 rows of 1 MB | 801 MB, 1,052 ms | 0.1 MB, 1 ms |
| `SELECT *`, 1,000 rows of 100 KB | 200 MB | 12.6 MB |
| `SELECT *`, 50 rows of 4 MB | 404 MB | 12.2 MB |
| `SELECT *`, 200 rows of 1 MB through the index | `MemoryLimitExceeded` | 8.2 MB, all rows |
| `SELECT *`, 50 rows of 4 MB through the index | `MemoryLimitExceeded` | 8.2 MB, all rows |

The times are single runs on a busy computer. For the same reason, times of index scans over short rows varied too much to compare. Counted instead were the instructions of a benchmark that fills a table, builds an index and reads 3 million short rows through it: 42.69 before and 42.91 billion after, 0.5 % more.

### Runs

| Run | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked` with and without `--all-targets` | Clean |
| All debug test binaries, five at a time | 1,806 passed, 1 failed, 10 ignored |
| All 1,828 tests again, together with the unfinished phase Q9 of the crates | All passed, except those that are ignored |
| The failed test, `async_view_recovers_from_first_frame_lookahead_and_concat_pressure`, alone | 8 of 8 passed. `drop_view` had taken 10 s instead of at most 2 s at a load of 32 |
| The 6 tests of `long_value_tests.rs` with the old code | All fail |

The release concurrency test was not run, because locks and latches have not changed.

### Remaining risks

- **The number of distinct values is too high for columns in which long values repeat.** This can lead to a worse plan, but not to a wrong result.
- **A single row can still be longer than the limit.** It is read, and the query then fails with `MemoryLimitExceeded`.
- **Lists count with the most that they can need in Arrow,** 65 times their stored length, as in table scans. Batches with long lists therefore have few rows.

## 18. FI-15 to FI-17 — What the first step of the store found

[Part 2 of the specification](../specs/frt_improvements_2.md) has these three. They have no phase in the plan either.

### Done when

| Item | Target | Before | After |
| --- | --- | --- | --- |
| FI-15 | The same rows or the same error in two databases that differ only in hidden rows | 2,660 runs of statements differ | None |
| FI-15 | A visible row for which the expression fails still causes the error | Yes | Yes |
| FI-15 | Queries with valid keys are as fast | 6 µs by primary key, 32 µs by index | The same, eight statements differ by −11 to +2 % |
| FI-16 | 100,000 changes of a row while a query is open | 230 to 803 | 100,000, in a release build |
| FI-16 | Random histories agree with a model | – | 20 histories |
| FI-16 | Commits with 100 open readers are not slower | 9.7 to 26.6 µs of CPU | 9.6 to 24.3 µs |
| FI-17 | Each query ends within 50 ms after it is cancelled, 8 to 256 MiB | Up to 0.5 s with 64 MiB, 2.2 s with 256 MiB | At most 15 ms (12 queries, 5 rounds each) |
| FI-17 | Equal rows keep their order | – | Yes, compared with the sort of the standard library |
| FI-17 | Whole sorts are at most 5 % slower | – | None is slower, most are 15 to 60 % faster |

### Differences from the proposal

- **FI-15: the order of the filters was a second leak.** An index that answers a condition keeps rows away from the filters after it, and the choice of the index depends on hidden rows. Comparisons that an index could apply therefore run first in every scan. With only the proposed change, 400 runs still differed.
- **FI-15: an index join had the same gap.** A value of the left row that cannot be a key failed the join. Now the join condition decides.
- **FI-15: without a key, the scan reads the table** instead of the whole index. No plan relies on the order of an index.
- **FI-17: freeing memory was a large part of the delay.** Each key had its own allocation, and freeing 3 million of them takes 66 ms. Keys are now in one buffer for each batch. The same is true for a top-k and for `ARRAY_AGG` and `STRING_AGG`. This is also why whole sorts are faster.
- **FI-17: evaluating expressions and copying rows** work in parts too.
- **FI-17: closing a deleted temporary file waited for the disk,** up to 5 s while it was busy, without using any CPU. After a cancellation, a thread that lives only as long as there are such files does it now.
- **FI-17: queries need no `ExecContext` for this,** as `stop.rs` finds the token through the thread.

### Measurements

Time from the cancellation to the end, one worker, with random moments. "Before" is commit `313b49e`:

| Query, 64 MiB | Before: median | Before: longest | After: median | After: longest |
| --- | --- | --- | --- | --- |
| `ORDER BY` a number | 251 ms | 479 ms | 0.4 ms | 4 ms |
| `ORDER BY` a text | 17 ms | 152 ms | 5 ms | 10 ms |
| `ROW_NUMBER()` | 357 ms | 468 ms | 0.2 ms | 3 ms |
| `SUM` over partitions | 465 ms | 537 ms | 0.4 ms | 3 ms |

CPU time of whole queries over 300,000 rows, 5 pairs of runs in turn, smallest value:

| Query | 8 MiB | 256 MiB |
| --- | --- | --- |
| `ORDER BY` a number | −22 % | −37 % |
| `ORDER BY` a text | 0 % | −17 % |
| `ORDER BY` three keys | −24 % | −6 % |
| `ORDER BY` mixed types | −5 % | −17 % |
| `ROW_NUMBER()` | −26 % | −42 % |
| `SUM` over partitions | −19 % | −47 % |
| `ARRAY_AGG` with groups | −10 % | −25 % |
| `STRING_AGG(DISTINCT)` | −45 % | −60 % |
| `ORDER BY … LIMIT 200000` | −28 % | −44 % |

The computer was also used by other programs. A first comparison without fixed CPUs varied by more than 50 % between equal queries and was discarded.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates, debug build | 1,830 passed, 11 ignored |
| `concurrency_tests`, release build | 36 passed |
| `mvcc_tests`, release build, with 100,000 changes of a row | 8 passed |
| `cancel_tests`, release build | 11 passed |
| `a_cancelled_sort_ends_within_50_ms`, release build, alone on the computer | Passed. It is ignored by default, because it depends on the load |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

One test expected the old limit: a single long query on a copy could stop its subscription. It now needs many queries that began at different times, and the test does that.

### Remaining risks

- **The plan still depends on hidden rows,** and so do the time of a query, the order of rows without `ORDER BY` and which of several errors comes first. See [Boundaries](../docs/SQL_INTERNALS.md#boundaries). Estimates without hidden rows are not planned.
- **Hundreds of queries that began at different times can still fill a page** with versions of one row that each of them sees. FRT should limit how many queries an app may keep open.
- **Writing and deleting temporary files can still wait for a busy disk.** The kernel slows down whoever writes much. Such waits of 25 to 75 ms were seen.
- **After a cancellation, the disk space of temporary files becomes free a little later** than the limits count. This concerns 65 files at most.

## 19. FI-18 — `CREATE INDEX` adds its entries in order

[Part 3 of the specification](../specs/frt_improvements_3.md) has this one. It has no phase in the plan either.

### Done when

| Target | Before | After |
| --- | --- | --- |
| At most 3 GB written to `data.pax` for ten million rows with random keys | 283 GiB | 1.2 GiB in each of four runs |
| Memory for entries stays below 64 MiB, also with long keys | – | Yes, with everything around them and the copy that sorting needs |
| A build ends within 50 ms after it is cancelled | Up to 169 ms | At most 16 ms in 12 cancellations of 3 to 85 % of a build of ten million rows |
| The tests pass with several portions | – | Yes, with new ones for `VACUUM` in between, long keys and large cancelled builds |
| Keys in the order of the rows: at most 5 % slower | – | **Only in CPU time,** which did not grow. With a million rows, builds took 10 % longer |
| The longest waits are measured and described | – | [Operations](../docs/OPERATIONS.md) |

### Differences from the proposal

- **Entries are not in a `Vec` each,** but in shared blocks of 1 MiB. This needs about half the memory for short keys, and nothing has to free a million allocations after a cancellation.
- **64 MiB is no setting.** Only tests change it.
- **Cancelled builds free their pages later.** Sorting alone did not reach the 50 ms, because each page of the index was written again to free it. If the index has more than 256 leaves, the next `CHECKPOINT` or `CREATE INDEX` does that now, or recovery. Until then, `wal.log` is not truncated.
- **`data.pax` is not synced more often.** After the build, the longest wait was 0.6 s, about what the trial had with more frequent syncs (0.3 to 0.7 s). Those also made commits wait during the build.
- **A test expected the old behaviour,** that an index larger than the buffer pool is written several times. It now checks the opposite.

### Measurements

`live-view-bench index rows=10000000`, default settings, 50 commits per second. "Before" is commit `c29dba3`. Its one run shared the computer with compilers. The two runs after the change had it to themselves:

| Random keys, ten million rows | Before | After |
| --- | --- | --- |
| Time | 737 s | 35 and 36 s |
| CPU time | 316 s | 22 and 23 s |
| Written to `data.pax` | 283 GiB | 1.2 GiB |
| Longest wait of a commit during the build | 2.4 s | 0.3 s |
| Commits that waited for more than 0.1 s | 193 of 30,618 | 5 of 1,652 and 9 of 1,679 |
| `wal.log` at the end | 1.6 GiB | 1.7 GiB |
| Checkpoint after it, and its longest wait | 1.1 s, 0.5 s | 0.8 to 0.9 s, 0.6 s |

The specification measured 42 GB before the change. Its keys were `(list, votes)`, and the ones here are different for every row and in no order at all.

Keys in the order of the rows, a million rows, both versions in turn, six runs each:

| | Before | After |
| --- | --- | --- |
| Time, median | 1.77 s | 1.95 s |
| CPU time, median | 1.20 s | 1.17 s |

- **The difference is in waiting for the disk.** Both versions sync `wal.log` about 100 times during the build, which is about half of the time. Single syncs took longer after the change. I did not find out why.
- **With ten million rows, it cannot be decided.** Three runs in turn took 25, 32 and 39 s before, and 20, 33 and 72 s after. In the last one, a commit waited for 3 s.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates, debug build | 1,840 passed, 11 ignored |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Remaining risks

- **Commits can still wait for longer than the 0.5 s of FRT,** at the checkpoint after a large build and whenever the disk is busy. FRT should still create large indexes while the user is idle. `store_times` in FRT was not run.
- **What is written still grows faster than the table,** because each portion goes through the whole index.
- **After a cancellation, a host that never calls `CHECKPOINT`** keeps the pages and the log until it does, creates an index, or opens the database again.

## 20. FI-19 — A view without contents

[Part 4 of the specification](../specs/frt_improvements_4.md) has this one. It has no phase in the plan either.

### Done when

| Target | Result |
| --- | --- |
| Creating on ten million rows takes less than 1 ms, and as long as on an empty table | 0.10 ms, at most 0.27 ms in 1,000 times, with opening a reader. On an empty table 0.18 ms |
| Memory does not depend on the table, and returns after an import of 100,000 rows | Yes. Zero without a reader, and with one the same before and after |
| Commits are not slower than with ordinary views | Yes, in all six cases, see below |
| Random runs give the same changes as an ordinary view | Yes, with 7 seeds, 15 views and three writers, with and without group commit |
| A query plus the changes after it equals every later query | Yes, about 290 comparisons per mode, while two writers commit |
| Tests for every way to read, and for every way to fail | [view_without_contents_tests.rs](../tests/view_without_contents_tests.rs), and one with refused memory in [in_memory_views.rs](../src/db/tests/in_memory_views.rs) |
| Benchmark and documentation | `live-view-bench changes`, and [Views without contents](../docs/SQL.md#views-without-contents) |

### The two assumptions

The specification had not checked these:

- **S is never smaller than the `position()` of a reader that was opened before.** This was true. A commit becomes visible to transactions before the views apply it.
- **Once `latest_commit_ts()` returns V, `next_batch` finds all changes up to V.** This was false, for the same reason. `latest_commit_ts()` could return V while the changes of V were not in the queues yet. Now it waits until they are, usually for much less than a millisecond, and at most as long as the last step of one commit or DDL statement. It does not simply return an older commit, because the store calls it before and after `BEGIN` to learn S. With an older one, S could be one commit later than the store believes, and it would add this commit twice.

### Differences from the proposal

- **The error is new:** `Error::ViewWithoutContents`. Queries fail with it while they are bound, not only when they read. Otherwise `LIMIT 0` or `WHERE 1 = 2` would give an empty result, because the optimizer removes the view.
- **In the pool of a user, unread changes do not end the view.** The slow reader gets `CdcSlotExpired` first, as with every in-memory view. Without a pool, the view can end if readers keep many rows that they have received.
- **`SqlSession` still does not tell at which commit its transaction reads.** The store has the workaround above, and [the documentation](../docs/RUST_API.md#follow-a-view-without-contents) shows it.

### Measurements

`live-view-bench changes rows=10000000`, one run on an idle computer. The table has 20,000 rows, and all match. The kinds of views took turns:

| Views | Rows per commit | With contents, median and p99 | Without, median and p99 |
| --- | --- | --- | --- |
| 1 | 1 | 0.043 and 0.14 ms | 0.032 and 0.07 ms |
| 10 | 1 | 0.15 and 0.61 ms | 0.13 and 0.18 ms |
| 100 | 1 | 1.6 and 8.0 ms | 1.2 and 2.2 ms |
| 1 | 2,000 | 5.7 and 13 ms | 4.9 and 11 ms |
| 10 | 2,000 | 10 and 58 ms | 9.7 and 11 ms |
| 100 | 2,000 | 54 and 397 ms | 47 and 54 ms |

- **The slowest commits gain most,** because there are no runs to merge.
- **With a reader for each view,** the times are the same within the noise.
- **For 2,000 rows, only `COMMIT` is timed,** and there are 30 commits for each case, so p99 is almost the slowest one.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates, debug build | 1,858 passed, 11 ignored |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |
| `cargo check --all-targets` in FRT | No errors, but it used an older fdb, see below |

### Remaining risks

- **100 of these views still cost each commit about 1 ms,** because each one looks at every changed row. The store plans one view per query instead of one per list.
- **`latest_commit_ts()` can wait now.** Nothing in fdb calls it from within a commit. A host that calls it very often while large commits run will notice.
- **FRT does not compile with this version until it handles `Error::ViewWithoutContents`** in two places. The check above did not show this, because the `Cargo.lock` of FRT names an older commit. Its tests were not run.

## 21. FI-20 — What could not be logged is not in the log

An error of `WalManager::append` now always means that the record is not in the log and will not get there. As proposed, it writes the buffer first if that has reached its limit, and only then adds the record.

### What the callers do

- **Code that changes a page before it logs the change** calls `BufferPool::make_log_room` before the change and `append_wal_buffered` after it. The second does not write to the disk, so it cannot fail because of it.
- **Code that logs first** uses `append_wal`.
- **A split gives back its new pages if it fails.** They are published only once its record is in the log.
- **Compacting a leaf had the same defect.** This was not in the specification. After a failed write, slots of the leaf had been renumbered in the log only. Later changes then went to the wrong rows, and in a test, recovery reported a corrupt page.
- **A rollback goes on after an error.** It still removes the index entries, and reports the first error at the end.
- **`DROP` and `TRUNCATE` need `RecoveryRequired` as before** if they fail after their record is in the log.

### Tests

- **`src/db/tests/failed_log_writes.rs`** lets each single write of the log fail, once per run, for `INSERT`, a large `INSERT`, `UPDATE`, `DELETE` with `VACUUM`, a rollback, building and dropping an index, `TRUNCATE` and `DROP TABLE`. Then it commits something, opens the database again and compares. With the old code, 6 of these 10 tests fail, among them those for the split and for compacting.
- **`tests/full_disk_tests.rs`** runs random statements while the disk is full now and then. It replaces `write`, `pwrite` and `ftruncate` of the C library in the test program. It has 24 runs normally.

### Measurements

40,000 commits of one row into a table with an index, without syncs. Old and new code took turns, eight runs each on a busy computer:

| Threads | Before, best and median | After, best and median |
| --- | --- | --- |
| 1 | 48 and 61 µs per commit | 47 and 60 µs |
| 8 | 33 and 36 µs | 31 and 39 µs |

The difference is smaller than the noise.

### Runs

| Run | Result |
| --- | --- |
| Full disk, 1,000 runs, seeds 1001 to 2000 | Passed |
| Full disk, 200 runs, seeds 1 to 200 | Passed, 8,419 statements failed as they should |
| All tests of both crates | 1,868 tests, 11 more are ignored. The full run had 3 failures, and all three tests pass now: one expected the old behaviour of the log buffer and was adapted. One has limits for an ordinary debug build, and this run was optimised. One missed a limit of 500 ms on the busy computer |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Remaining risks

- **The random test alone would hardly have found this.** 60 runs of it passed with the old code. The tests with single failed writes are what guards the fix.
- **The full disk is simulated.** Real file systems can behave differently, for example report the error only at the sync. fdb treats a failed sync as an unknown outcome.

## 22. FI-21 — A panic in a view ends only this view

A panic while a view is computed becomes an error of its own, `Error::Panicked`. `contained` ([panics.rs](../crates/fdb-query/src/panics.rs)) catches it inside of the locks, so none of them is poisoned.

| View | The commit | Afterwards |
| --- | --- | --- |
| In memory | Succeeds | The view is evicted and its memory is free. Reading it fails with `ViewEvicted` |
| Durable, `REFRESH SYNC` | Fails and is rolled back | The next commit succeeds if it does not trigger the bug |
| `REFRESH ASYNC` | Succeeds | Whoever waits for the view gets the error. Before, they waited for ever. A durable one goes on when the database is opened again |

- **A user reads only "internal error".** The host finds the text of the panic in the reason of the eviction or in `last_original_error`, with the name of the view. The place of the panic is on `stderr` as usual.
- **State that is not finished is never used.** A step only reads the state. Merging runs and removing old rows computes the new runs first and then swaps them in.

### Differences from the proposal

- **The reason of the eviction is `EvictionReason::Panicked` and not `Failed`.** The text of `Failed` is shown to the user, and this one must not be. Statistics count it as `evicted_failed`.
- **Creating a view is covered as well.** Its last steps hold the lock that every commit needs. A panic there would have stopped all commits, also to other tables.
- **So are merging runs, removing old rows and the thread of an asynchronous view.**
- **Views give no work to other threads,** so nothing was needed for that.

### Tests

`src/db/tests/view_panics.rs` counts the points where a view asks for memory or starts a part of its work, and panics at one after the other, for ten kinds of queries. A view of a user stands between two others, whose contents and readers have to be right after each round. The same is done for durable views, for creating views and for merging runs. Without `contained`, all five tests fail.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates | 1,874 passed, 11 ignored. One failed, `a_new_view_holds_up_commits_no_longer_than_its_limit`: its number of rows is meant for a build without optimisation, and there it passes |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Remaining risks

- **What aborts the process still does:** `panic = "abort"`, a stack overflow, or memory that the system refuses.
- **A panic while a finished step is installed is not covered.** That part computes nothing and allocates nothing, but if it panicked, later commits to this view would fail.
- **Ordinary queries can still panic in the thread of the caller,** as before. This ends the statement and not the writes of others.
- **A durable view of an app can still make commits fail,** with a panic as with any other error. The host decides who may create one.

## 23. FI-22 — Random SQL as a permanent test

[`tests/random_sql_tests.rs`](../tests/random_sql_tests.rs) has two kinds of random statements:

- **Broken text:** statements that are cut, mixed, repeated or nested deeply. They may only fail.
- **Valid queries:** they are built from the tables, so that 98 % of them succeed. Each must return the same rows with and without the optimizer, and as a view if it can be one.

Some statements of both kinds are cancelled, and the time until they end is measured.

### What it found

All of this is fixed, and each has a test of its own.

| Statement | What happened |
| --- | --- |
| A chain of about 10,000 operators as an argument that the binder does not know, such as `abs(1 + 1 + … AS a)` | **The stack overflowed, which ends the whole process.** An app could do this with 40 KB of text |
| `SELECT small.*, big.* … JOIN … UNION ALL …`, also in recursive queries and in a correlated `INTERSECT ALL` | **Wrong rows:** the columns were swapped if the optimizer changed the order of the join. With other types, an internal error |
| `x NOT BETWEEN <nullable> AND 0` over an outer join | **Rows were missing** |
| `VALUES` with an expression that can be `NULL`, filtered with `IS NULL` | **Rows were missing** |
| `COUNT` or `AVG(DISTINCT …)` over a `CASE` with `INT` and `BIGINT`, and `BIT_XOR` in views | **Wrong result:** equal values counted twice |
| `(nothing) EXCEPT (rows)` with a filter above | **Returned the rows** |
| `GROUP BY x, x` | Internal error |
| Correlated `EXCEPT` whose right side is not correlated | Internal error |

**The overflow.** The stack for a statement was reserved for parsing and for dropping its syntax tree. Copying the tree takes ten times as much, and the binder copies some arguments before it checks how deep they are. Now each level gets what the most expensive walk over it needs, which was measured. A chain may have 16,384 levels instead of 65,536. One expression can have 8,192 nodes anyway.

### Tests and runs

| Run | Result |
| --- | --- |
| Valid queries, about 2 million, of which 336,000 also as views | No difference |
| Broken statements, 1.2 million | No panic |
| Broken statements, 6 million in a release build | **The first run ended with the overflow above.** The second, with the fix, had no panic and did not crash. 142,000 of the statements succeeded |
| All tests of both crates | 1,883 passed, 11 ignored, 3 failed. All three pass now. One expected the message of the old limit, one has limits for an ordinary debug build, and one waits for threads to sleep and ran on a busy computer |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

The tests use 4 threads and take 10 to 12 seconds on a busy computer. The long runs had 6 to 9.

### Differences from the proposal

- **Ten million statements of each kind were not reached.** The table has the real numbers. `FDB_SQL_STEPS`, `FDB_SQL_SEED` and `FDB_SQL_THREADS` run more.
- **Cancelling took longer than 50 ms in some cases.** The slowest valid query ended after 121 ms, the slowest broken statement, of 420 KB, after 1.8 s, and the slowest write, which waits for the disk, after 6.3 s. All of this was with low priority on a computer with about twice as many busy threads as cores. Parsing such a statement takes about 50 ms of CPU time.
- **Parsing cannot be cancelled.** It takes up to 80 ms for each 100 KB, so [the documentation](../docs/OPERATIONS.md) now advises to limit the length of what untrusted users send.

### Remaining risks

- **The comparison only finds what differs between two ways to run a query.** A mistake that both have stays hidden.
- **The queries only have the tables, types and functions that the test knows.** A new function has to be added there.

## 24. FI-23 — Finished transactions are forgotten

A checkpoint forgets every transaction that everybody sees as committed. Of all of them, only one number is left: **whoever is below it and not in the list has committed.** What stays in the list, and why, is in [the documentation](../docs/TRANSACTIONS.md#how-transactions-are-forgotten).

| Still in the list | Until |
| --- | --- |
| A transaction that is running, or that committed after the oldest reader began | It has ended, or the reader has |
| One that was rolled back, but whose rows may still be in a page | Every table was vacuumed after that. Checkpoints do this for the tables of fdb itself |
| One that was rolled back and has no rows left | No reader is left that could have an old copy of a page |

### Measurements

Transactions with one row each, then a checkpoint, and the database is opened again. Release build, median, on a computer with other work:

| Transactions | Log before | Log after | Checkpoint before | Checkpoint after | Opening before | Opening after |
| --- | --- | --- | --- | --- | --- | --- |
| 1,000 | 0.05 MB | 0.03 MB | 46 ms | 78 ms | 12 ms | 24 ms |
| 100,000 | 1.6 MB | 0.03 MB | 82 ms | 50 ms | 85 ms | 11 ms |
| 1,000,000 | 16 MB | 0.03 MB | 125 ms | 54 ms | 681 ms | 15 ms |
| 3,000,000 | 48 MB | 0.03 MB | 279 ms | 62 ms | **2,200 ms** | **17 ms** |

The log has exactly the same size in all four cases. The differences between the times after the change are noise.

### Tests

- **`src/db/tests/settled.rs`** compares random histories with a model, with crashes, rollbacks that fail halfway, commits with an unknown outcome, readers of old states, and checkpoints next to all of this.
- **Debug builds remember every transaction that did not commit,** and stop if one of them would count as committed. So all other tests check this too.
- **Nine mistakes were built in on purpose,** such as ignoring a reader or forgetting a rollback too early. Each makes a test fail, four of them only after more tests were added.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates | 1,895 passed, 11 ignored. One failed, `a_new_view_holds_up_commits_no_longer_than_its_limit`: its number of rows is meant for a build without optimisation, and there it passes |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Remaining risks

- **A rollback that a crash cut off stays in the list until all tables were vacuumed.** It takes 16 bytes in each checkpoint.
- **The list of temporary tables in a session is not shortened.** It ends with the session.

## 25. FI-24 — Rights have a version for each user

A change of rights now ends only what depends on them. Before, it ended the prepared statements, open streams and running queries of all users.

| Who changes | Ends |
| --- | --- |
| The user of a statement, stream or ingest target | Yes |
| The creator of a view that it uses, also through other views | Yes |
| Anybody else | No |
| A user that is dropped | Counts as a change for all of the above |

**No dependency can be forgotten when a new kind of query is added.** There is only one way to the rights of a creator, and it notes the creator for the statement that is being prepared.

A view that is dropped takes the rights to it along. That does not count as a change: whoever used the view fails because it is gone, and nobody else notices.

### Tests

- **`only_changes_that_concern_a_statement_end_it`** goes through each kind of dependency: tables, views, views on views, the host, for statements, streams and targets.
- **`a_change_of_rights_ends_what_depends_on_them_and_nothing_else`** changes rights at random and compares with a model. In one run with 400 changes, 1,310 statements, streams and targets ended, as they should, and 4,244 went on.
- **Eleven mistakes were built in on purpose,** one for each dependency. Ten make a test fail. The other one is that an ingest target does not compare its own user while it is applied. The session has compared it right before, so only a change in between would show it, and no test makes one there.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates | 1,898 passed, 11 ignored. One failed, the same as for FI-23, and passes in a build without optimisation |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Difference from the proposal

Readers of views, slots and subscriptions still look at the common version first. If it has changed, they compare what their user reads, as before. So a change for somebody else never ended them.

## 26. FI-25 — A session tells its version

`SqlSession::read_ts()` returns the latest commit that the open transaction sees, and `None` outside of a transaction. [The Rust API](../docs/RUST_API.md#follow-a-view-without-contents) shows how to combine a query with the changes of a view this way, without a loop around `BEGIN`.

`latest_commit_ts()` is still needed to learn that a reader has all changes up to a commit. It waits until they have been handed out, and `read_ts()` does not. The documentation says so.

### Tests

- **`a_query_and_the_changes_after_it_equal_every_later_query`** now uses `read_ts()`: two threads write, three combine queries with changes, and each result has to equal a later query.
- **`a_session_tells_the_commit_that_its_transaction_reads`** checks the value next to commits of others, after a failed statement, and before and after a transaction.

### Runs

| Run | Result |
| --- | --- |
| `view_without_contents_tests` and `docs_tests` | 20 passed |
| `cargo clippy --all-targets` and `cargo fmt --check` | No warnings |

The method only reads a value and nothing else calls it, so all tests run again together with FI-26.

## 27. FI-26 — Views that a change does not concern are skipped

If a view only reads rows with `column = constant`, a commit whose rows all have other values there no longer calls it. Which conditions count is in [the documentation](../docs/SQL.md#many-views-on-one-table).

- **When the view is created,** its circuit collects these conditions for each scan of a table. They count only if the filter is certain to discard the row without an error.
- **For each table, there is a map** from a column and a value to the views. A commit looks up the values in its old and new rows. Views without such a condition are called for every commit, as before.
- **If a view has several conditions, the one that the fewest other views share is used.** All queries of an app have the condition of its rights in common, and it would not tell them apart.
- **Whether other views read a view** is looked up as well now. Before, a commit went through all views for each view it called.

### Measurements

Commits that change no row of the views, `live-view-bench skip`. Milliseconds, median and p99, each the middle of three runs that alternated between before and after. Release build, no disk sync:

| Views | 1 row before | 1 row after | 2,000 rows before | 2,000 rows after |
| --- | --- | --- | --- | --- |
| 0 | 0.012 and 0.029 | 0.012 and 0.030 | 0.23 and 0.38 | 0.22 and 0.34 |
| 1 | 0.025 and 0.051 | 0.017 and 0.036 | 2.2 and 3.3 | 2.1 and 3.3 |
| 10 | 0.054 and 0.090 | 0.017 and 0.039 | 2.3 and 3.5 | 2.1 and 3.1 |
| 100 | 0.37 and 0.55 | **0.017 and 0.038** | 3.0 and 4.7 | **1.9 and 3.1** |
| 500 | 2.5 and 3.9 | **0.016 and 0.036** | 7.2 and 10.8 | **1.7 and 2.6** |

100 or 500 views together cost 0.005 ms for one row. The target was 0.05 ms.

Views whose condition does not qualify (`list + 0 = k`) take as long as before:

| Views | 1 row before | 1 row after | 2,000 rows before | 2,000 rows after |
| --- | --- | --- | --- | --- |
| 1 | 0.027 | 0.030 | 2.1 | 2.1 |
| 10 | 0.061 | 0.063 | 2.4 | 2.3 |
| 100 | 0.43 | 0.44 | 3.6 | 3.5 |
| 500 | 2.8 | 2.2 | 9.6 | 9.0 |

**With 2,000 rows, 1.5 to 2 ms remain as soon as a table has any view.** That is the time to combine the old and new versions of the rows, which happens before the map is asked. It does not depend on the number of views.

### Tests

- **`src/db/tests/skipped_views.rs`** has a table of conditions, and which changes each has to see, with and without group commit. It covers rights, joins of a table with itself, views on views, `NULL`, rows that move, filters that fail, and columns that were added later.
- **Random transactions of three threads, while views are created and dropped.** Each view has a twin whose condition cannot be looked up. Both delivered the same changes, and had the rows of their query after each round: about 23,000 changes with three seeds.
- **Every pair of types** is compared with what the filter says about it, next to the code.
- **Thirteen mistakes were built in on purpose,** such as ignoring the old rows. Each is noticed, three of them only after tests were added or made stricter.

### Runs

| Run | Result |
| --- | --- |
| All tests of both crates | 1,908 passed, 11 ignored. One failed, the same as for FI-23, and passes in a build without optimisation. Two tests of the map were added afterwards and pass too |
| `concurrency_tests`, release build | 36 passed |
| `cargo clippy`, with and without `--all-targets`, and `cargo fmt --check` | No warnings |

### Limits

- **Only `=` with a constant counts,** not `IN`, ranges or `OR`.
- **Floating-point columns never count,** because the filter tells `0.0` and `-0.0` apart and the map would have to as well.
