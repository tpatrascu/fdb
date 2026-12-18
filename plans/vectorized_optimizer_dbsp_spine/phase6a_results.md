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
