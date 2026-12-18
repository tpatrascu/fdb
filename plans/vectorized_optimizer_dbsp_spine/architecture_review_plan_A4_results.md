# A4 implementation and verification

[Workstream A4](architecture_review_plan.md) · [A3 results](architecture_review_plan_A3_results.md)

## Entry gate

Started from `0903f06` (A3) on 2026-12-18. A4 covers atomic publication, off-gate seeding, per-component locking, CDC durability and cancellation: F-011, F-025 (view flush), F-034, `e82b170/F-043`, the `recording_complete_since` reopen gap, the `begin_enrollment` panic leak, the premature DDL frontier, the Stage-3 release-mode zero-allocation proof, OLTP stalls during view creation, global Tier-2 serialization and incomplete DBSP cancellation.

## Implementation

### Publication, frontier and Stage-3 allocation

- **DDL frontier.** `reserve_ddl_commit_ts_locked` no longer advances `published_frontier`. A `PendingDdlFrame` guard carries the DDL `commit_ts` and payload. Its `Drop` advances the frontier after the WAL write and the CDC append, or on any error path. A view barrier or catch-up reader can no longer run ahead of a DDL frame.
- **Release-mode zero allocation.** `RetireSlots<T>` (`src/dbsp/retire.rs`) is a fixed boxed slice sized before WAL. Circuit, aggregate, join and view retirement use it. An overflow cannot allocate in any build profile: the value is dropped in place, counted in `retire_slot_overflows()`, and asserted in debug. Previously only a `debug_assert!` kept the `Vec` from growing.
- **CDC rotation off Stage 3.** `CdcLog::prepare_append` runs before Stage 1, under a new `rotate_lock`. It opens or rotates the active segment, accounting for every outstanding promise in `reserved_bytes`, and returns a `CdcAppendTicket`. Stage 3 calls `append_committed_ticketed`, which consumes the promise and never rotates, so seal fsyncs, the manifest write and GC stay outside `commit_publish_state`. Dropping an unconsumed ticket (an aborted commit) withdraws the promise.

### CDC durability

- **Persisted arming floor.** The F-003 floor moved from in-memory `CdcLogInner` state to `CdcManifest::recording_complete_from`, stored as `A + 1`, where `A` is the commit at which a consumer armed recording (`0` = unset). The `A + 1` encoding lets a log armed at commit 0 keep a floor. The floor is persisted whenever it is set. `create_slot_acked` sets it in the same manifest write as the slot. `CdcLog::open` reconciles `min_available_commit_ts` with it and clears it when nothing records. `Database::open` re-arms it when recording is configured.
- **Up-front slot check.** `create_cdc_slot` rejects `from_commit_ts` below `history_available_from(latest)` with `CdcSlotExpired` instead of handing out a stream with a silent gap.
- **Format.** The manifest gains one `u64` after `min_available_commit_ts` (`docs/STORAGE_FORMAT.md`). Following the project policy, `MANIFEST_FORMAT_VERSION` stays `1` and older manifests are not read.

### Streaming WAL recovery (`e82b170/F-043`)

`WalFrameIter` reads frames through a 64 KiB `BufReader` with one reusable payload buffer. The buffer is dropped if a frame grows it past 256 KiB. A payload length is checked against the remaining file bytes before allocating. `decode_wal_frame` is split into header and body halves that the iterator shares. `recover()` streams:

1. An analysis pass keeps only the newest META image, transaction statuses, chunk positions and DDL offsets, and truncates a corrupt tail.
2. CDC assembly re-reads chunk payloads by offset (`frame_at`).
3. The two redo passes each open a fresh iterator.

`read_all_frames` and `inspect_file` use the iterator as well. Nothing reads the whole WAL into memory any more.

### Registration and enrollment

- **F-011.** View creation re-validates table schema versions and upstream registrations under `commit_ddl_gate.write()`, in Phase A and again in Phase C (see below). The planner's `ViewScan` lowering filters on `registration_id`, so a dropped and recreated view of the same name is a stale reference.
- **F-034.** `ViewRegistry::register` rejects a duplicate `ViewId` before mutating either map.
- **Enrollment guard.** `ViewCdcHub::begin_enrollment` returns an `EnrollmentGuard`. Its `Drop` decrements `pending_enrollments` and notifies waiters unless `subscribe` consumed it, so an enrollment that panics or returns early no longer stalls publication.

### Off-gate seeding

`create_materialized_view_from_graph` now runs in three phases:

- **Phase A**, with `checkpoint_gate.read()` and `commit_ddl_gate.write()`, held briefly:
  - Check the name and plan stamps, lower and validate the circuit, and allocate the `ViewId`.
  - Arm delta recording.
  - Open a read-only MVCC transaction at `seed_ts`, the latest published commit. This pins the GC horizon. `drop_table` and index DDL already refuse while a transaction is active.
  - Pin a CDC view watermark at `seed_ts` and note the arming floor.
  - Open a `CdcReader` from `seed_ts + 1`, filtered to the source tables.
- **Phase B**, with no gate held:
  - Bootstrap from the `seed_ts` snapshot, then end the read-only transaction.
  - A `Sync` view replays the CDC frames committed meanwhile, in up to 8 rounds. Frames are coalesced into bounded steps of 256 frames or 16 × the target batch size in rows. Replay stops once a round applies at most 16 frames.
  - A frame stamped with another schema version of a source table makes the view stale.
- **Phase C**, with both gates held again:
  - Re-check the name (`IF NOT EXISTS` returns the winner) and every stamp.
  - **Async views:** hand the watermark to the worker started at `seed_ts + 1`.
  - **Sync views:** replay the last frames. Then require `ObservedFrontier::resolve` to report no gap up to the latest commit and a non-degraded log. Otherwise re-seed under the gate.
  - Register, then drop the temporary watermark.

`ViewSeedPin` releases the transaction and the watermark on every failure path.

A `Sync` view over other `Sync` views still seeds entirely under the gate. Its upstream outputs publish inside commits and have no replayable history.

A transaction that began before the first consumer armed recording still fails closed with `CdcConsumerRaced` and must be retried (the existing F-004 contract). Arming now happens in Phase A rather than at registration.

### Per-view Tier-2 locking

`Database::view_fallback_lock` is gone. `commit_deltas_with_publish` collects the topological closure of affected `Sync` views under a brief `ViewRegistry` read lock. It no longer holds that lock across WAL. Each view's `fallback_lock` is then taken in ascending `ViewId` order and held across preparation, WAL sync and publication. Commits on disjoint views proceed in parallel, and the global order makes deadlock impossible. Registration and DROP take `commit_ddl_gate.write()`, so the set cannot change under a commit.

### View flush coordination (F-025)

`ViewReservationState` gains `flush_in_progress`, set by `MaterializedView::flush_all_spines_to_disk`:

1. The flush waits until `in_flight == 0` and no exact step or other flush is active, then sets the flag.
2. While the flag is set, optimistic writers fall back to the exact path and `prepare_exact` waits.
3. The flush runs under the circuit lock, recomputes `max_abs_weight_upper_bound` from the flushed runs and republishes `output_snapshot`. The old snapshot drops outside the locks, so readers stop pinning pre-flush `MemSpineRun`s.
4. RAII clears the flag and notifies waiters.

`release_avoidable_async_workspace` goes through the same path.

### Cancellation

- **Token.** `SpineFactory` owns a cancellation token (`with_cancellation`, `cancelled`, `cancellation`). Every `ColumnarSpine` it creates (`create_spine`) and every `DeltaConsolidator` (`DeltaConsolidator::new`) shares it.
- **Coverage.** Every hardcoded `AtomicBool::new(false)` in the operators, spine staging, validation, compaction and flush paths, and the consolidator's merges, now polls the token. The join helpers without a factory take it as a parameter. `SpinePrefixCursor::first_positive_under_prefix` takes it too.
- **Circuit.** `DbspCircuit::prepare_step` polls the circuit's own token. `prepare_step_cancellable` was removed. `bootstrap_from_snapshot` polls it per scanned batch. `Window` uses the factory token.
- **Views.** A view's token is its circuit's token and also its async worker's stop flag. Registry close cancels every view.
- **DROP.** `ViewRegistry::begin_drop` commits to the drop under the registry lock before `drop_view` takes the gate. It checks for dependents and cancels the view. `register` then refuses any view over a cancelled upstream, so the drop can no longer fail after cancelling. In-flight `Sync` commits skip a cancelled view, both at collection and when its `prepare_exact` returns `Cancelled`. They do not fail the user's transaction. An async worker abandons its step unpublished. `drop_view` therefore never waits for a long step to finish.

### Docs

- `docs/STORAGE_FORMAT.md`: the CDC manifest layout gains `recording_complete_from`.
- `docs/GLOSSARY.md`: the manifest entry.
- `docs/TRANSACTIONS.md`: per-view fallback locks, lock order and seeding snapshots.
- `docs/DBSP_ZSETS.md`: the three-phase creation flow and Tier-2 locks.
- `tests/docs_tests.rs` now forbids `view_fallback_lock`, `prepare_step_cancellable` and `recording_complete_since`.

## Verification

Builds used `CARGO_PROFILE_DEV_DEBUG=0` and three Cargo jobs.

### Regression tests added

| Gate item | Test |
|---|---|
| Off-gate seeding, 50k rows with a concurrent OLTP writer, compared with the SQL oracle | `concurrency_tests::off_gate_view_seeding_under_concurrent_oltp_matches_sql_oracle`: Sync GROUP BY, Sync JOIN and Async GROUP BY are created while a writer inserts and deletes. Asserts that commits landed during creation and that each view equals the SQL result. |
| Seeding does not hold the gate | `db::tests::{sync,async}_view_seeding_lets_commits_through_and_catches_them_up`: a hook inside Phase B commits from another thread and must finish within 10 s. The row is applied exactly once, and the snapshot transaction and watermark are released. |
| Phase C re-validation and pin release | `view_seeding_rejects_a_schema_change_made_during_the_unlocked_scan` (Sync and Async), `view_seeding_rechecks_the_name_under_the_gate` |
| F-011 stale registration (Sync and Async) | `view_creation_rejects_a_plan_bound_to_a_replaced_upstream_registration` |
| F-034 | `registry_rejects_a_duplicate_view_id` |
| F-025 flush concurrency | `view_flush_waits_for_an_in_flight_exact_commit`: a Tier-2 commit pauses between WAL sync and publication, and the flush must not run until it resumes. Afterwards no in-memory runs remain, the published snapshot is entirely on disk, group totals match, and a later commit still applies. |
| Per-view Tier-2 locking | `tier2_commits_on_disjoint_views_do_not_serialize`: while one commit holds view `x`'s lock, a commit on view `y` completes. |
| Cancellation per stateful operator | `drop_view_cancels_every_stateful_operator_in_a_{sync_commit,async_worker}`: Join, GroupBy, Distinct, TopK and Window, each paused by a test hook at the start of its step. `drop_view` returns in under 5 s, the operator itself returns `Error::Cancelled`, and the Sync commit succeeds. |
| Spine compaction and consolidator cancellation | `dbsp::ops::tests::cancellation_token_stops_spine_compaction_flush_and_consolidation`: staging merge, `flush_all_to_disk`, `compact_into_single_disk_run` and `DeltaConsolidator::finish` |
| Irrevocable drop | `a_view_being_dropped_accepts_no_dependents` |
| CDC reopen floor (arm at `seed_ts`, empty transaction, reopen, real row) | `cdc_arming_floor_survives_reopen_before_the_first_frame`, and at log level `cdc::log::tests::recording_floor_survives_reopen_before_the_first_frame` |
| Up-front slot rejection | `cdc_slot_creation_refuses_unrecorded_history_up_front` |
| DDL frontier | `ddl_frontier_does_not_pass_the_ddl_before_its_cdc_frame` |
| Enrollment panic leak | `panicking_cdc_enrollment_releases_its_pending_count` |
| CDC tickets | `ticketed_appends_never_rotate_because_prepare_append_rotates_first`, `dropping_an_unconsumed_append_ticket_releases_its_reservation` |
| Streaming WAL recovery on a multi-MB WAL | `recovery_tests::streaming_recovery_of_a_multi_megabyte_wal_with_a_torn_tail` (WAL over 4 MB plus a torn tail; 30,000 rows recovered), `wal::manager::tests::frame_iter_streams_frames_and_rejects_an_oversized_tail_without_allocating_it` (a 4 GiB length is rejected before allocating; buffer capacity stays bounded) |
| Stage-3 zero allocation | `dbsp::retire` tests (slot order; no allocation under `test_alloc::Probe`) plus the existing Stage-3 allocation probe tests |

### Commands

| Command | Result |
|---|---|
| `cargo build --locked` | Succeeded (only the two pre-existing `fetch_update` deprecation warnings) |
| `cargo clippy --locked --all-targets` | Succeeded. No new warnings in touched code; the remaining warnings in touched files (`cdc/log.rs:353`, `wal/manager.rs:878`, `wal/recovery.rs:251`) and the two `fetch_update` deprecations predate A4. |
| `cargo test --locked --all-targets` | All targets passed: lib 616, CDC 28, concurrency (debug) 10, DBSP circuit 17, DBSP 8, docs 1, group commit 9, hint sweeper 12, index 11, MVCC 5, PAX page 8, recovery 24, spill 18, SQL index 11, SQL numeric 9, SQL optimizer 21, SQL query 11, SQL 8, SQL transaction 7, vectorized exec 30, vectorized scan 5, `zz_ir_probe` 2, `zz_recursion` 7 |
| `cargo test --locked --release --test concurrency_tests` × 5 | 10 passed on each of 5 runs |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test recovery_tests --test group_commit_tests --test sql_query_tests --test vectorized_exec_tests` | All passed (17, 28, 24, 9, 11, 30), within the all-targets run above |
| `rustfmt --check` on touched files | Clean. The formatting drift in `tests/recovery_tests.rs` lines 62–158 predates A4. |

### Remaining risks

- **Seeding fallback.** A `Sync` view over other `Sync` views still seeds under the gate. A `Sync` view whose CDC tail cannot be proven gap-free (lost frame, degraded log) also re-seeds under the gate. Both are correct but stall OLTP for that one creation.
- **DDL during seeding.** The seeding snapshot is an active read-only transaction until the scan ends. `drop_table`, `create_index` and `drop_index` refuse during that time ("while transactions are active"), where they previously waited on the gate.
- **Replay memory.** Phase B and C replay reads CDC frames with `next_batch` (not memory-admitted) and coalesces up to 256 frames or 16 × the target batch size in rows per step. The untracked footprint is bounded by that cap rather than by the memory manager.
- **Flush starvation.** A flush waits for `in_flight == 0`. Checkpoint holds `checkpoint_gate.write()`, so no commit is in flight there, but the async workspace-release path could in principle wait behind continuous optimistic commits on a `Sync` view. Async views take no optimistic reservations, so this path is currently only taken for async views.
- **Commit skipping on DROP.** Commits skip a cancelled view only because `begin_drop` makes the drop irrevocable. Any future path that cancels a view without that guarantee must not rely on the skip.
