# Phase 6A implementation results

Tracking [the scoped CDC plan](phase6a_plan.md) against the current engine. See the [agent handover](phase6a_handover.md) for the code map, remaining review and reproduction commands.

| Step | State |
| --- | --- |
| P6A.1 Slot API and persistence | Implemented and exercised |
| P6A.2 Deterministic binding | Implemented and exercised |
| P6A.3 Signed filtering | Implemented and exercised |
| P6A.4 Scoped bootstrap | Implemented and exercised |
| P6A.5 Progress and coverage | Implemented and exercised |
| P6A.6 Verification and handoff | Complete. See the open limits at the end |

Builds and test databases use local disk under `/var/tmp`. The workspace is on NFS.

## Implementation notes

- **Enrollment and persistence** — `CdcSubscription` selects all base tables or stable table IDs with optional SQL predicates. A checked allocator publishes the generation, pending flag, SQL and schema binding in the v1 `FDSM` manifest. The checksummed `generation.floor` also protects against ID reuse when the manifest is lost and only segment history can be salvaged. Temporary manifest salvage discards uncertain slot metadata.
- **Binding and filtering** — The scalar binder uses a single user-column scope and compiles `VecExpr` on enrollment and reader open. The admitted frame reader skips unrelated table blocks and preserves commit identity. Partial results use a detached Arrow gather, including signed weights and repacked byte views. Identity selections forward owned buffers. Exported Arrow buffers retain memory reservations through their last alias.
- **Bootstrap** — `CdcSnapshot::schemas` includes empty tables. `scan` consumes the snapshot and returns `CdcBootstrap` after success. `complete` authorizes tail reads only after destination installation. Generation checks cover acknowledgement, completion, DROP and blocking waits.
- **Continuity** — A reader returns bounded progress after up to 64 examined frames or at the verified head. Recovery uses a separate committed timestamp in the v1 meta page and WAL checkpoint. Paired DDL contributes to this cut. Aborted reservations do not. Continuous recording, physical retention and durable loss have independent bounds. A blocked projection preserves the WAL.
- **Handoff** — Phase 6B can use the coverage cut, committed head and admitted reader without an external subscription. Durable views and view-output slots remain separate work. The snapshot pins MVCC only for its lifetime. Slot lag pins complete segments even if no rows qualify.

## Review findings and fixes

The P6A.6 review started from the questions in the handover. The first item was a real defect, reproduced by a failing test before the fix.

| Finding | Change | Regression |
| --- | --- | --- |
| **`.clog` frames could outlive their commits.** With `sync_on_commit = false`, rotation and checkpoint sync segments before the WAL. After a power loss, the log still held commits that the database had lost. Slots would have received them, and the commits reusing their timestamps would have been refused. | `CdcLog::discard_after` cuts the log, and every bound in the manifest, back to the recovered committed head before projection. It can resume after a crash at any step. | `cdc_frames_ahead_of_the_recovered_wal_...`, `discarding_frames_*` |
| A slot acknowledged past the recovered head has a destination that no tail can reconcile. This needs the loss of WAL bytes that were already synced. | The slot is removed and named in `cdc_degradation()`. | `a_slot_acknowledged_past_the_recovered_wal_...` |
| A repairable projection gap was reported as `CdcCorrupt`. | New `Error::CdcRepairRequired { at_commit_ts, reason }`. The slot stays valid, and a reopen repairs it. | `scoped_slot_reports_a_repairable_projection_gap_...` |
| A reader compared its empty read with a last frame sampled afterwards. Concurrent commits could hide an unreadable frame. | `slot_head` returns the head and the last frame from one sample. | By inspection. No test forces this interleaving. |
| A create whose manifest write failed left its generation available, although the outcome can be uncertain. | The reservation is kept in memory as well as in the floor file. | `slot_generations_are_never_reused_...` |
| A damaged `generation.floor` made a database with a valid manifest unopenable. | It is rewritten from the verified manifest. Damage to both stays fatal. | `a_corrupt_generation_floor_...` |
| Historical frames materialized every later default, even those the predicate does not read. | Only the leading columns that the predicate needs are added. | `scoped_historical_frames_skip_defaults_...` |
| Slot names and predicates were allocated before their length limit was checked. | The length prefix is checked first. | `decode_rejects_malformed_slot_records` |

Tests without a matching defect cover generation exhaustion, expiry, DROP and cancellation inside a snapshot callback, permanently skipped frames across repeated reopens, and progress-only release of segments. A stress test runs two replicas under concurrent writers, rotation, checkpoints, vacuum and slot churn.

## Verification

Run on local ext4 under `/var/tmp/fdb6a-work`.

- **All targets, debug** — 1000 passed, 0 failed, 2 ignored, across 25 integration files plus the library and three binaries. They ran as parallel groups (logs `r7-lib`, `r7-spill`, `r7-circuit`, `r7-heavy`, `r7-rest`). The two ignored tests are this phase's timing sample, run separately below, and one existing spill test, which was not run.
- **After that run** one test was added, `a_slot_that_never_matches_releases_segments_...`. The CDC (36), recovery (29) and documentation suites were run again and passed (log `r8-tests`).
- **Release concurrency** — 12 passed. Same overrides as before: no LTO, 16 codegen units.
- Strict Clippy, formatting and `git diff --check` passed on the final tree. All seven complete programs in `docs/CDC.md` and `docs/RUST_API.md` compiled and ran.
- The single failure in the earlier `all` log was the documentation gate, fixed before this session.

| Exit criterion | Evidence |
| --- | --- |
| Example replicas stay correct after restart and predicate crossings | `scoped_snapshot_and_signed_crossings_...`, `scoped_replica_matches_sql_...`, the churn test |
| A consumer with no matches releases segments safely | `a_slot_that_never_matches_releases_segments_...` |
| Internal DBSP readers ignore external scopes | `scoped_snapshot_and_signed_crossings_...` with sync and async views |
| 6B can reuse coverage, pins and the admitted decoder | `check_coverage` and `history_available_from`, view watermarks, `next_batch_through`. None takes a subscription. By inspection |

## Local timing sample

`cargo test --locked --release --test cdc_tests scoped_reader_costs -- --ignored --nocapture`. This replaces the earlier debug sample. Each configuration committed the same 32-row transactions, 1000 commits over five interleaved rounds. Per round, all three configurations logged 116,061 bytes with 201 WAL syncs.

| Slots | Commit p50 | Commit p95 |
| ---: | ---: | ---: |
| 0 | 1.139 ms | 1.838 ms |
| 1 | 1.144 ms | 1.821 ms |
| 3 | 1.143 ms | 1.876 ms |

The differences are within the variation between runs, and sync time dominates each commit. Predicates are referenced only by enrollment, the snapshot scan and the slot reader, so a commit never evaluates one.

Reading 200 frames (6,400 rows, 110,400 payload bytes), averaged over 300 passes with the file already in the page cache:

| Predicate | CPU | Elapsed | Memory high-water mark | Rows selected | Output |
| --- | ---: | ---: | ---: | ---: | ---: |
| `k = 0` | 1.21 ms | 1.21 ms | 4,384 B | 200 | 41,600 B |
| `false` | 0.53 ms | 0.53 ms | 2,779 B | 0 | 0 B |
| `k BETWEEN 0 AND 15` | 1.16 ms | 1.16 ms | 4,384 B | 3,200 | 89,600 B |

The high-water mark covers the frame, decoded rows, masks and gathered output. Partial selections are always gathered, because an Arrow slice would expose excluded rows through its backing buffers.

## Open limits

- No test pauses a frame decode, an acknowledgement or a GC at a fixed point. Injected write failures and the churn test cover those paths instead.
- If `data.pax` is missing but `cdc/` remains, a new database is created beside the old log, and `discard_after` does not run, so the old history is not destroyed. The first recorded commit then reports degraded CDC.
- Losing both `manifest.current` and `generation.floor` leaves nothing that proves which generations were used. Destinations should be rebuilt in that case.

# Phase 6B implementation results

Tracking [the durable view plan](phase6b_plan.md), on top of `3a5f176`. Everything above is the completed Phase 6A record and is unchanged.

| Step | State |
| --- | --- |
| P6B.1 Reproducible definitions | Implemented and tested |
| P6B.2 Capture and restore of every operator | Implemented and tested |
| P6B.3 Atomic v1 checkpoint | Implemented and tested |
| P6B.4 Durable pins in the CDC log | Implemented and tested |
| P6B.5 Durable CREATE and DROP | Implemented and tested |
| P6B.6 Three checkpoint triggers | Implemented and tested |
| P6B.7 Recovery inside `open` | Implemented and tested |
| P6B.8 Evidence and documentation | Done, apart from the gaps under [Open limits](#open-limits-of-phase-6b) |

## Code map

| Part | Files |
| --- | --- |
| Catalog record, `next_view_id` in the catalog page | `src/page/meta.rs`, `src/wal/recovery.rs` |
| Binding saved text against saved columns, planning without statistics | `src/sql/binder/catalog.rs`, `src/sql/opt/stats.rs`, `src/sql/views.rs` |
| Copying and reinstalling spines and circuits | `src/exec/spill/spine/checkpoint.rs`, `src/dbsp/circuit/checkpoint.rs` |
| Manifest, publication, cleanup | `src/dbsp/checkpoint.rs` |
| Seed, worker and checkpoint pins | `src/cdc/log.rs` |
| CREATE and DROP | `src/db/views.rs`, `src/db/catalog.rs`, `src/dbsp/view.rs` |
| Triggers and the maintenance thread | `src/db/view_checkpoint.rs`, `src/db/checkpoint.rs` |
| Open | `src/db/view_recovery.rs` |

New public API: `Database::checkpoint_view`, `Database::view_checkpoint_commit_ts`, `ExecutionConfig::view_checkpoint_delta_bytes` (64 MiB), `DatabaseStats::{view_recovery, view_checkpoints}`, `Error::ViewCheckpointCorrupt`. `CdcLog::remove_view_watermark` is gone.

## Decisions

- **The same plan on every open.** Views are optimized without table statistics or indexes, also when they are created, so growth of the tables cannot change the circuit. CREATE plans the stored form a second time and refuses a view whose layout differs.
- **Layout check.** The manifest stores a description of the plan and of each operator's state. A build that plans a view differently reports `ViewCheckpointCorrupt` instead of misreading the state.
- **Damage is never repaired silently.** A missing manifest, missing history or an unprojected WAL tail leads to a recomputation, which is counted by reason. A damaged checkpoint fails the open and keeps all files.
- **Too little memory fails the open** with the original error. The plan rules out a hidden full scan.
- **The directory stays locked while a snapshot of restored state is alive,** even after the database is dropped. Otherwise another open could delete files the snapshot still reads.
- **If the first checkpoint runs out of memory,** CREATE succeeds and the maintenance thread retries.
- **A failed async view** keeps its checkpoint and its history. Full passes skip it, so it does not block the database checkpoint.
- The recovery scenarios are in a new file, `tests/view_recovery_tests.rs`. `recovery_tests.rs` already has over 2100 lines.

## Crash and fault matrix

| Scenario | Evidence |
| --- | --- |
| Acceptance scenario: checkpoint, more commits, vacuum, crash, retraction, second open | `view_checkpoint_replays_vacuumed_tail_without_base_scans` |
| Every stateful operator, restored and then retracted from, sync and async, in memory and spilled | `every_operator_survives_...` (4 tests, 16 queries each) |
| Failure before and after each publication step, with and without retry | `a_failure_at_any_step_leaves_one_complete_checkpoint` |
| Process killed 12 times at arbitrary points between commits, checkpoints and DDL | `a_killed_process_leaves_recoverable_views` |
| Torn or complete staged manifest, orphaned runs | `torn_view_manifest_tmp_keeps_current` |
| No manifest, and a child whose parent was recomputed | `missing_first_manifest_reseeds_once` |
| History evicted, and the boundary where the floor is exactly one past the checkpoint | `forced_eviction_reseeds_only_affected_views`, `a_floor_right_after_the_checkpoint_is_enough` |
| Commit durable in the WAL but missing from the CDC log, also with the segment cut short | `replay_works_across_wal_truncation_...` |
| WAL tail that cannot be projected, then repaired | `an_unprojected_wal_tail_reseeds_and_keeps_the_wal` |
| Chains and diamonds at unequal checkpoints | `chains_and_diamonds_recover_from_unequal_cuts`, `a_parent_is_not_published_past_a_child_that_failed` |
| DROP, CREATE and dependents racing a checkpoint | `drop_wins_over_a_checkpoint_in_progress`, `commits_finish_while_a_checkpoint_is_written`, `a_child_seeded_before_its_parents_checkpoint_...`, `view_checkpoints_race_commits_ddl_and_vacuum` |
| Failed DROP | `a_failed_drop_is_either_undone_or_recoverable` |
| Damaged manifest, run or catalog | `a_damaged_checkpoint_fails_the_open_...`, `damaged_manifests_are_rejected`, `an_inconsistent_view_catalog_fails_the_open` |
| Slots next to views, including an expired slot | `scoped_slots_and_views_resume_independently`, `an_expired_slot_does_not_reseed_a_covered_view` |
| SQL, spill, sync, async and signed CDC compared after a reopen at every change | `differential_matrix_tests` |

## Verification of Phase 6B

Run on the final tree, on local ext4 under `/var/tmp/fdb6a-work`.

- **All targets, debug** — 1049 passed, 0 failed, 5 ignored: 723 library tests and 326 in 26 integration files, run as parallel groups. The three binaries have no tests. Ignored are three timing samples, one existing spill test, which was not run, and the child process of the kill test, which that test starts itself.
- **Release** — `concurrency_tests` 13, `zz_recursion` 13, `db::tests::adversarial` 4, `db::tests::view_checkpoint` 13 and `view_recovery_tests` 28 passed. No LTO, 16 codegen units.
- Strict Clippy, formatting and `git diff --check` passed.
- One existing assertion changed: `dbsp_circuit_tests` expected no CDC pin once all async views were dropped. A sync view now pins its checkpoint too.

## Cost sample

`cargo test --locked --release --test view_recovery_tests -- --ignored --nocapture --test-threads=1 restart_costs commit_latency`, with data on local ext4, no LTO and 16 codegen units. Two sync views, a join and a grouped aggregate, over a table of three columns. Opens of intact databases are the median of five. Recomputations were measured once.

| Base rows | Commits after the checkpoint | Open with checkpoint | Open without checkpoint |
| ---: | ---: | ---: | ---: |
| 20,000 | 0 | 0.7 ms | 270 ms |
| 200,000 | 0 | 0.9 ms | 1,377 ms |
| 200,000 | 100 | 134 ms | 1,220 ms |
| 200,000 | 1,000 | 1,060 ms | 1,896 ms |
| 20,000 | 1,000 | 1,076 ms | 454 ms |

- The same database without views opens in 0.4 ms.
- **A clean restore decodes no data block** and reads no base row. Its peak admitted memory was 14 KB and 26 KB. Replay peaked at 2.4 MB, recomputation at 4.1 MB.
- The checkpoints take 2.1 MB and 16.0 MB.
- **Replay costs about 1 ms per commit of 10 rows, whatever the base size.** A profile attributes most of it to reading, checking and decoding about 16 whole blocks per commit for a few keys. That is the existing lookup path of spilled spines.
- Commit latency with two views over 100,000 rows, 10 rows per commit, synced, 6 s per row:

| Threshold | Checkpoints published | p50 | p99 | Maximum |
| ---: | ---: | ---: | ---: | ---: |
| off | 0 | 2.11 ms | 4.70 ms | 70 ms |
| 64 KiB | 32 | 2.06 ms | 6.45 ms | 61 ms |
| 64 MiB | 0 | 2.01 ms | 4.07 ms | 62 ms |

## Open limits of Phase 6B

- **A long tail of tiny commits makes `open` slow.** The sample's commits take 282 bytes each in the log, so the default threshold of 64 MiB allows over 200,000 of them. At 1 ms each that extrapolates to about 4 minutes. This was not measured. Workloads like that need a lower threshold or a checkpoint before shutdown. Two changes would help: replaying several commits in one step, as the async worker does, or caching decoded blocks. The first departs from the per-commit replay that the plan asks for and 6C builds on, so it is left as a decision.
- A changed spine is written in full, so a large view with constant small changes rewrites its whole state at every checkpoint.
- The default threshold was never reached in a test or in the sample. The automatic trigger was exercised with thresholds of 4 to 64 KiB.
- The time the commit gate is held, the peak number of open files and restores under a tight file limit were not measured.
- The memory for the short-lived lists of a capture is not charged to the memory manager.
- The plan's hooks for 6C subscriptions (output boundaries and epochs) do not exist yet. Without subscriptions the conditions are vacuous.
- A crash is simulated by killing the process or copying the files. No test cuts the power, so the syncs are covered by injected failures and by inspection.
