# Phase 6C results

Durable replication slots for materialized views are complete: P6C.1 to P6C.8 of the [plan](phase6c_plan.md) are implemented, tested, measured and documented. The work started from `1eb9d20` and is uncommitted in the working tree.

A second pass reviewed the first implementation and replaced its output writer, codec, manifest, reader and replay. The review found 20 defects. Several could have lost output without an error.

## Status

| Section | Status | Main evidence |
| --- | --- | --- |
| P6C.1 Slot directory and API | Done | `durable_view_handles_do_not_outlive_their_generation`, `decode_rejects_malformed_view_slots` |
| P6C.2 Verified output prefix | Done | `a_failure_at_any_output_step_loses_nothing_{sync,async}`, codec corruption tests, `durable_view_output_is_checked_by_pax_inspect` |
| P6C.3 Enrollment | Done | `enrollment_joins_snapshot_and_tail_whatever_happens_in_between`, `enrollment_can_fail_at_any_step_and_be_retried` |
| P6C.4 Capture and repair | Done | `a_full_queue_is_replayed_while_commits_continue`, `a_replay_that_is_overrun_or_fails_is_finished_later`, `a_failed_async_step_is_reported_and_never_certified` |
| P6C.5 Checkpoints and restart | Done | `recovery_can_fail_at_any_output_step_and_start_over`, `slots_on_either_side_of_the_checkpoint_resume_independently`, `history_that_is_gone_expires_the_slots_before_anything_else` |
| P6C.6 Delivery | Done | `durable_view_filter_selects_signed_rows_at_every_cut`, `durable_view_filter_failure_leaves_the_commit_undelivered`, `durable_view_progress_can_be_acknowledged_and_resumed` |
| P6C.7 Retention | Done | `retention_is_exact_at_the_floor`, `retention_keeps_files_that_are_being_read`, `retention_does_not_pass_a_slot_whose_expiry_is_not_durable` |
| P6C.8 Verification | Done | Sections below |

The plan's acceptance scenario is `durable_view_disconnected_replacements_survive_replay`. It runs for sync and async views and checks both changes and the original transaction IDs, although the total returns to 100.

## Guarantees

- **Every commit, unchanged.** A slot receives each commit's signed output with its own `commit_ts` and `txn_id`, in order, also if a later commit undid it while the consumer was away. `disconnected_view_slots_replay_every_commit` compares the output of seven query shapes with the difference of the SQL results around each of 90 commits, in both modes, across checkpoints and reopens.
- **At least once.** Unacknowledged batches are delivered again. The destination deduplicates with a receipt `(slot, generation, commit_ts)`.
- **No certified gaps.** Output that did not fit the queue, or whose view update panicked, is latched as missing before the commit is published. Only a replay from the checkpoint clears it.
- **Checkpoints never pass the output.** A checkpoint at `T` is published only with output durable through `T`. If the writer fails, the checkpoint fails and keeps its history.
- **Loss is explicit.** If output can no longer be computed, the affected slots expire durably before the view is seeded again, even if the view looks the same before and after.
- **Commits do no output I/O.** The handoff in the commit path does not allocate (`stage3_handoff_allocates_nothing_even_when_it_overflows`).

## Design decisions and deviations

- **One thread per subscribed view** (`fdb-view-output`), and at most 256 queued commits.
- **Segments are appended to** until they reach their target size. The first pass wrote a file per group. The manifest holds 32 bytes per segment. Timestamp indexes are rebuilt in memory on open.
- **Segment size** is `cdc.segment_size_bytes`, limited to between 1/65536 and 1/8 of `cdc.view_max_retention_bytes`, so neither file count nor retention steps get out of hand. Retention works in whole segments.
- **A delta larger than the queue's byte limit** (1/8 of the memory budget) always goes through replay. That keeps memory bounded and costs a second computation.
- **Addition to the plan:** `Database::view_cdc_stats` and `ViewCdcStats`.
- `docs/SQL.md`, `docs/CONTRIBUTING.md`, `AGENTS.md` and the specification's status table were updated beyond the nine documents the plan names. The table still listed 6A and 6B as planned.

## Defects found in this pass

The review's most serious findings, all fixed:

- A failed replay could be followed by an empty drain that certified the gap as progress.
- A panic in the writer stopped replication for good. A panic in a view update was recorded as "no change".
- After a crash between rename and directory sync, reopen trusted a manifest that was not yet durable.
- Closing the database could release a checkpoint past the durable output.
- An uncertain slot installation could delete files that the slot needed.

The tests written afterwards found four more:

- A failed async view could report its final error before output from earlier commits was delivered.
- A temporary writer error was reported as the view's final error in the same situation.
- A blocked reader could get `Cancelled` instead of a normal end when the database closed.
- Opening a pending base slot whose history was evicted returned `CdcSlotExpired` instead of `CdcBootstrapPending`. This was a regression from the first pass.

`enough_new_changes_start_a_background_checkpoint` in `tests/view_recovery_tests.rs` had an existing race, which showed under load: a checkpoint is visible an instant before it is counted. The test now waits for the count.

## Fault injection

`src/cdc/view_log/mod.rs` has hooks at ten I/O steps, active only in unit tests. Writes, syncs, renames and directory syncs of segments, manifests and the slot directory fail with an error, with a panic, or until the database is reopened. Other tests hold a step open while commits, checkpoints, acknowledgements and DROP continue.

To check that the tests detect the defects, five safeguards were removed one at a time in a copy of the repository. Each removal made the suite fail:

| Removed | Failing tests |
| --- | --- |
| Replay latch | `a_replay_that_is_overrun_or_fails_is_finished_later`, `history_that_is_gone_expires_the_slots_before_anything_else` |
| Failure of the fence on shutdown | `shutdown_does_not_release_a_checkpoint_past_the_output` |
| Gap mark after a panicked view update | `output_of_a_commit_whose_view_update_panicked_is_not_certified_as_empty` |
| Stop on a failed expiry | `retention_does_not_pass_a_slot_whose_expiry_is_not_durable` |
| Output fence before a checkpoint | `a_failure_at_any_output_step_loses_nothing_{sync,async}`, `shutdown_does_not_release_a_checkpoint_past_the_output` |

## Measurements

`cargo run --release --bin view-cdc-bench` on 8 cores, 16 GB RAM and ext4. One writer updates `SUM(v) GROUP BY k` over 1000 groups. Values are from the median of three rounds by elapsed time, with the cases interleaved. They are a local sample.

**1000 commits, each synced**

| Mode | Slots | Commits/s | p50 µs | p99 µs | WAL syncs | Writer CPU ms | KiB out | Publications | Max queue | Max A−D | Max D−K | Checkpoint wait ms |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| sync | 0 | 633 | 1385 | 3537 | 1000 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| sync | 1 | 426 | 2140 | 4378 | 1000 | 65 | 144 | 332 | 7 | 5 | 260 | 4.3 |
| sync | 4 | 416 | 2151 | 4472 | 1000 | 68 | 144 | 334 | 7 | 5 | 469 | 7.5 |
| async | 0 | 766 | 1140 | 2869 | 1000 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| async | 1 | 539 | 1910 | 4138 | 1000 | 55 | 144 | 296 | 8 | 6 | 259 | 8.4 |
| async | 4 | 530 | 1899 | 4496 | 1000 | 56 | 144 | 287 | 8 | 6 | 490 | 3.5 |

**10,000 commits with `sync_on_commit = false`**

| Mode | Slots | Commits/s | p50 µs | p99 µs | View caught up after ms | WAL syncs | Writer CPU ms | KiB out | Publications | Max queue | Max A−D | Max D−K | Checkpoint wait ms |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| sync | 0 | 2399 | 384 | 1077 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| sync | 1 | 1586 | 389 | 2747 | 0 | 526 | 203 | 1445 | 527 | 195 | 177 | 347 | 4.7 |
| sync | 4 | 1726 | 415 | 2793 | 0 | 831 | 249 | 1445 | 832 | 53 | 47 | 716 | 5.2 |
| async | 0 | 65194 | 6 | 13 | 162 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| async | 1 | 54548 | 7 | 18 | 5236 | 8 | 165 | 1445 | 629 | 185 | 171 | 329 | 4.0 |
| async | 4 | 57330 | 7 | 19 | 4536 | 19 | 201 | 1445 | 847 | 88 | 71 | 747 | 3.7 |

No run had a queue overflow or a repair.

- **One slot costs about 30% of the throughput of synced commits** (633 to 426 sync, 766 to 539 async) and adds about 0.8 ms to the median. The commits issue no additional WAL syncs. The writer's own file syncs use the same disk.
- **More slots cost little.** One and four slots write the same output bytes, and a view without slots writes none.
- **Processing async commits one by one is the largest cost.** After a burst of 10,000 commits the view needed about 5 s to catch up instead of 0.16 s, which is about 2000 commits per second. Commits themselves were 12 to 16% slower.

**One commit with 1.5 million output rows, 16 MiB memory budget**

| Mode | MiB out | Peak tracked memory MiB | MiB spilled | Commit s | Durable after s | Read s | Repairs |
| --- | --: | --: | --: | --: | --: | --: | --: |
| sync | 34 | 6.9 | 3101 | 6.60 | 14.44 | 1.42 | 1 |
| async | 34 | 6.9 | 3101 | 0.00 | 14.32 | 1.54 | 1 |

Memory stays below the budget. The spill volume includes the view's own maintenance and the replay.

**A slot that never returns, 1 MiB limit.** It expired after 7200 commits with at most 1023 KiB retained. The active slot beside it continued, and 31 KiB were left.

## Verification

Environment: see the block at the end. The suites ran as separate processes, three at a time, so that they finish sooner. The same tests ran as with the plan's commands.

| Command | Result |
| --- | --- |
| `cargo test --locked --all-targets` | Passed: 1091 tests, 0 failed, 5 ignored (timing samples and a helper process) |
| of these `--lib` | 751 passed |
| of these `--test recovery_tests`, `cdc_tests`, `dbsp_circuit_tests` | 31, 43 and 18 passed |
| of these `--test differential_matrix_tests`, `docs_tests` | 6 and 1 passed |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo test --locked --release --test concurrency_tests --test zz_recursion` | 16 and 13 passed |
| `cargo test --locked --release --lib db::tests::adversarial` | 4 passed |
| `cargo test --locked --release --lib db::tests::view_replication`, 16 times | 23 passed each time |
| `git diff --check`, and a search for trailing whitespace in untracked files | Passed |

Repeated release runs first exposed three races in the new tests: two read a counter just before it was updated, one read the retention floor while the writer was still working. No output was wrong in those runs. After the full debug run only the two counter checks changed, and the debug suite they belong to was run again.

## Limits and risks

- **Acknowledgements delay commits.** Each one syncs the slot directory under a lock that commits need. This design comes from Phase 6A. Acknowledge in groups.
- **Async views fall behind more easily** while they have a usable slot, see above.
- **Opening reads all retained output** to verify it. With the default limit that is up to 4 GiB per view. This was not measured at that size.
- **A long writer outage ends in expiry** once `cdc.max_retention_bytes` evicts the base changes a replay needs.
- **Damaged committed output stops `Database::open`.** This is intended, so that no output is skipped, but there is no repair tool.
- **Power loss was not tested.** The tests simulate a crash by injected errors and by dropping the database, not by cutting power or dropping unsynced pages.
- **One thread per subscribed view.** Hundreds of subscribed views were not tested.

```sh
work_dir=/var/tmp/fdb-phase6c.pTpuPi   # ext4, the checkout is on NFS and /tmp is tmpfs
export TMPDIR="$work_dir" CARGO_TARGET_DIR="$work_dir/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2
```
