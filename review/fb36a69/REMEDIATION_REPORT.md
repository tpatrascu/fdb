# Phase 6C durable view replication remediation

## Verdict

All eight findings are verified against the integrated Phase 6D checkout at `b50b70b0fd1bb97f6334fc230fa2fc1b5efc0f41` plus the working changes below. The [original audit](AUDIT_REPORT.md) is unchanged. The patch is ready for review and integration. Production deployment remains conditional on a tested backup and restore procedure and workload validation. Synced WAL loss can still prevent opening a database.

| Original | Verified | Invalid | Already resolved | Blocked | Deferred | Newly discovered |
| --- | --- | --- | --- | --- | --- | --- |
| 8 (1 high, 2 medium, 5 low) | 8 | 0 | 0 | 0 | 0 | 0 |

## Requirement compliance

Requirements use the [original Phase 6C plan](../../plans/vectorized_optimizer_dbsp_spine/phase6c_plan.md). Gate letters refer to the [serial verification log](REMEDIATION_STATE.md). The final run below covers all regression tests.

| Requirement | Finding | Fix | Regression evidence | Gate | Status |
| --- | --- | --- | --- | --- | --- |
| P6C.2/4, resource accounting | F-01 High | Charge fixed epoch metadata and rings separately from transient workspace. Queued output still counts as releasable pressure. | `durable_slot_does_not_hide_another_views_permanent_memory_error` reaches the step, sees a typed error within five seconds and checks the applied cut. | A | VERIFIED |
| P6C.4/5/7, replay loss and checkpoint progress | F-02 Medium | Expire the affected epoch’s slots durably when input is lost, the decoder reports permanent oversize or the checkpoint is confirmed corrupt. Keep fences on retryable errors. | `oversized_repair_input_expires_the_slot_and_releases_the_checkpoint` distinguishes pressure from permanent failure. `damaged_repair_checkpoint_expires_the_slot_and_can_be_replaced` also checks expiry and checkpoint success across reopen. | C | VERIFIED |
| P6C.4/8, bounded handoff | F-03 Medium | Use a shared byte budget for live queues and replay groups. Overflow latches missing output. Replay can write directly. | `stalled_view_writers_share_one_output_budget_and_replay_every_commit` checks two concurrent peaks, commit-by-commit signed changes and release. | A | VERIFIED |
| P6C.5, durable output above head | F-04 Low | Document base slot removal separately from fail-closed view recovery. Keep the plan’s required corruption error. | `durable_view_output_ahead_of_the_recovered_wal_stops_every_open` checks two failed opens, slot identity, and unchanged manifest and segment bytes. | D | VERIFIED |
| P6C.4/6, reader waits and terminal errors | F-05 Low | Poll and wait use the same reporting rule. Suppress brief retries and retain stalled-writer and terminal diagnostics. | `a_blocked_reader_waits_through_one_failed_segment_sync` checks timeout, polling, counters and eventual delivery. Existing persistent outage and async terminal tests also pass. | C | VERIFIED |
| P6C.4/5, consistent replay | F-06 Low | Share frame admission, creation-schema validation, ordered stepping and output flushing. Repair uses private circuits and includes inlined async dependencies. | `repair_checks_saved_schema_versions_across_add_column` exercises both modes and rejects a binding newer than the first frame. | B, C | VERIFIED |
| P6C.2/8, offline verification | F-07 Low | Group live slots by view and epoch. Decode each log once, validate every binding and bookmark, discard its indexes before the next group. | `offline_verification_reads_shared_output_once_and_checks_every_live_slot` counts segment reads and checks bad secondary slots. `durable_view_output_is_checked_by_pax_inspect` covers the CLI. | E | VERIFIED |
| P6C.2, descriptor ownership | F-08 Low | Both permit entry points document the lease rule. Method bodies are unchanged. | Inspected the move and ran `f017_run_fd_pool_bounds_128_sealed_and_reopened_runs`, both constrained descriptor tests and the documentation gate. | F | VERIFIED |

## Changes and rollout

- `src/exec/spill/memory.rs`, `src/dbsp/view.rs`, `src/cdc/view_log/{mod,writer,reader}.rs` implement accounting, handoff and reader behavior. Each epoch still admits at most 256 entries. The database-wide byte allowance is one eighth of the execution limit, clamped to 64 KiB–64 MiB. Estimates track retained snapshots without charging their spine memory twice. Draining, rearming, shutdown and retirement relinquish the allowance.
- `src/db/{view_recovery,view_replication}.rs` share replay logic. Restart still validates the committed prefix before use. Only live repair applies the new permanent-failure policy. A failed expiry write keeps the prior fence and history for retry.
- `src/bin/pax-inspect.rs` and `src/cdc/view_log/manifest.rs` implement batched offline verification. `src/exec/spill/run_file/fd_pool.rs` documents the no-lease precondition.
- Tests are in `src/db/tests/view_replication.rs`, `src/db/view_replication.rs` and `tests/recovery_tests.rs`. Operator guidance changed in `docs/{CDC,DBSP_ZSETS,ERRORS,OPERATIONS}.md`.
- No migration, dependency, configuration default, authentication or on-disk V1 change. Rebuild consumers of the Rust API. Exhaustive matches must account for `ReservationKind::ViewOutput` and `cdc::view_log::verify` now accepts a slot slice and returns optional cuts in slot order. No commit, push or deployment was performed.
- Before rollout, check backup coverage and monitor `view_cdc_stats` and `list_cdc_slots()`. If a slot expires, investigate the cause, drop the exact generation and bootstrap from a fresh snapshot. A persistent writer outage still blocks affected checkpoints. Fix the underlying cause and allow the writer to retry.

## Verification

The source, tests and docs diff hash is `755f8fd5889e1d07c5a1fd7f8f91899ac5d04509` using `git diff HEAD -- src tests docs | git hash-object --stdin`. No untracked code was used. The [state file](REMEDIATION_STATE.md) gives the environment and per-batch hashes. Rust and Cargo 1.100.1 ran with local ext4 database files and build artifacts. The initial build, check, Clippy, formatting and all-target tests passed. Baseline output truncation limited the original count to 760 known passing library tests.

| Gate | Executed evidence |
| --- | --- |
| A | Two new regressions, build and module milestone including 25 replication tests, one async pressure case, nine spill memory tests, 62 integration passes and one ignore. |
| B | 39 focused library and 29 recovery passes, three ignored. |
| C | Four focused passes, build and milestone with 41 library and 104 integration passes, four ignored. |
| D | 33 recovery and docs passes. |
| E | Two focused passes, binary harness built with zero unit tests. |
| F | Four passes. A combined filter matched zero tests, so both relevant filters were rerun separately. |

Every gate included formatting, whitespace, scoped typecheck and strict lint checks. Counts across gates overlap. Final commands ran on the same integrated tree.

| Final command | Exit | Result |
| --- | --- | --- |
| `cargo fmt --all -- --check` | 0 | PASS |
| `git diff --check` | 0 | PASS |
| `cargo build --locked` | 0 | PASS |
| `cargo check --locked --all-targets` | 0 | PASS |
| `cargo clippy --locked --all-targets -- -D warnings` | 0 | PASS |
| `cargo test --locked --all-targets` | 0 | PASS, 1,112 passed, 5 ignored |
| `cargo test --locked --doc` | 0 | PASS, 2 passed |
| `cargo test --locked --release --test concurrency_tests --test zz_recursion` | 0 | PASS, 17 concurrency and 13 recursion tests |
| `cargo test --locked --release --lib db::tests::adversarial` | 0 | PASS, 4 passed |
| `cargo test --locked --release --lib db::tests::view_replication` | 0 | PASS, 29 passed |
| `cargo test --locked --test spill_tests distinct_and_except_seeded_stress_under_256_kib_with_two_workers -- --ignored` | 0 | PASS, 1 passed |

The debug suite included 767 library tests, up from 760 at baseline, and one new integration test. Of the five default ignores, the spill stress case passed separately. Three timing samples and one child-process helper were left out of standalone runs. The parent crash-recovery test ran with the suite. All final checks used the same code and no failures were observed.

## Decisions and limitations

- The plan requires readers to report stalled production. Short retries remain visible through stats. Consecutive failures reaching the 2-second maximum backoff, or writer trouble holding back a failed async view’s last good output, still surface `CdcRepairRequired`. The final async error follows delivery of that output. This preserves existing outage tests while addressing the one-failure case.
- Unknown errors and contention stay retryable. A damaged checkpoint may still prevent reopen before successful replacement. A view output prefix beyond the recovered WAL head requires a consistent restore. Tests simulate failures on local files and do not establish physical power-loss tolerance.
- Shared capacity can increase replay under contention. Read counts and stalled-writer tests establish the specific bounds exercised here. No new throughput benchmark or large-fleet stress test was run.
- Host settings for the running orchestrator were neither changeable nor independently verifiable. The existing Codex session coordinated the work. The runtime accepted explicit `gpt-6.3-astra` high overrides for all six remediation specialists and `gpt-6-luna` high for verification. Named task prompts supplied the roles. The runtime has no thread-close operation, so specialists finished and remained inactive. Work proceeded serially.
