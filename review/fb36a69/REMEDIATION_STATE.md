# Phase 6C remediation state

**Complete.** All eight items verified through the final suite on `755f8fd5889e1d07c5a1fd7f8f91899ac5d04509`. No pending or blocked work. See the [final report](REMEDIATION_REPORT.md) for the matrix, commands and limitations.

## Baseline and resume

- HEAD `b50b70b0fd1bb97f6334fc230fa2fc1b5efc0f41` on main includes Phase 6D. Clean at intake. The sole original audit file is [AUDIT_REPORT.md](AUDIT_REPORT.md), against fb36a69. Code inspection confirmed all eight distinct findings. The notes in the table describe the original defects. Requirements refer to the [Phase 6C plan](../../plans/vectorized_optimizer_dbsp_spine/phase6c_plan.md).
- Use local ext4 for databases and builds. Source checkout is NFS and /tmp is tmpfs. Validation environment on this 8 CPU, 15 GiB host is `export TMPDIR=/var/tmp/fdb-fb36a69.jINCpnd4 CARGO_TARGET_DIR=/var/tmp/fdb-fb36a69.jINCpnd4/target CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=4`. Recreate a fresh directory under /var/tmp if needed.
- Rustc and Cargo 1.100.1. Baseline Luna ran `cargo fmt --all -- --check`, `cargo build --locked`, `cargo check --locked --all-targets`, `cargo clippy --locked --all-targets`, `cargo test --locked --all-targets`, all exit 0. No pre-existing failures. 760 library tests passed.
- Integrated tree identifiers below are prefixes of `git diff HEAD -- src tests docs | git hash-object --stdin` plus hashes of any untracked code. Tracking and report files are excluded.
- Run batches serially. Each gate includes scoped tests, check, Clippy, formatting and worktree inspection. After A and C run affected module/integration milestones, then a final all-target pass and Phase 6C release checks. No pushes or deployment.

## Execution order and findings

| ID | Sev | Req | Status | Deps | Files | Verification (tree + evidence) | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| F-01 | High | P6C.2/4 | VERIFIED | – | dbsp/view, cdc/view_log, exec/spill/memory | d4dc05c · A gate + milestone passed | A. Fixed epoch reservations enter the transient ViewCdc count at all three pressure decisions. |
| F-03 | Medium | P6C.4/8 | VERIFIED | – | cdc/view_log, db/view_replication | d4dc05c · A gate + milestone passed | A. Each queue separately admits 1/8. One shared retained-byte counter must also distinguish releasable output for F-01. |
| F-06 | Low | P6C.4/5 | VERIFIED | – | db/view_recovery, db/view_replication | efa4025 · B, 68 passed | B. Only recovery checks saved schema versions. Share frame admission and stepping before defining permanent repair errors. |
| F-02 | Medium | P6C.4/5/7 | VERIFIED | B | db/view_replication, cdc/view_log/writer | 720064f · C gate + milestone passed | C. Repair expires only lost history. Fencing repeats other failures indefinitely. |
| F-05 | Low | P6C.4/6 | VERIFIED | F-02 | cdc/view_log/reader, writer | 720064f · C gate + milestone passed | C. Both wait and examine currently surface one retryable failure. Share the writer failure policy. |
| F-04 | Low | P6C.5 | VERIFIED | – | docs/CDC, OPERATIONS, recovery tests | b333e32 · D, 33 passed | D. discard_after removes base slots only. Epoch validation rejects D > H. |
| F-07 | Low | P6C.2/8 | VERIFIED | – | bin/pax-inspect, cdc/view_log/manifest | a658dbd · E, 2 passed | E. verify loads and decodes once per live slot. Retain per-slot binding and bookmark validation. |
| F-08 | Low | P6C.2 | VERIFIED | – | exec/spill/run_file/fd_pool | 755f8fd · F, 4 passed | F. permit lacks its lease rule and with_permit has its comment. |

## Decisions and integration log

- Host orchestrator selection and effort are neither configurable nor verifiable from this session. The existing Codex orchestrator continues. Explicit specialist overrides are available for GPT-6.3 Astra high (remediation) and GPT-6 Luna high (verification). Use named role prompts, no nested agents. The runtime has no close operation, so completed specialists remain inactive.
- Keep V1 formats and Phase 6D retention. For F-04 the plan explicitly requires recovery failure on D > H. Correct both documents and test repeat opens with evidence preserved.
- For C, distinguish definitive loss (including oversized input and checkpoint corruption) from I/O and temporary pressure. Persist expiry before retirement. Preserve P6C.4 diagnostics for a sustained outage and terminal async failures without reporting a single transient error to a waiting reader.
- Baseline all-target output was truncated after the library count. Exit status confirms the full run succeeded. Final verification captures aggregate totals.
- A reviewed at d4dc05c. Fixed charges use ViewOutput. An atomic DB-wide retention budget covers live queues and replay groups, with direct writes on replay refusal.
- A passed on unchanged d4dc05c. Luna ran both new tests, fmt, diff --check, check and strict Clippy (--lib --tests), build, library view_replication (25), async pressure (1), spill memory (9), dbsp_circuit_tests and cdc_tests (62 passed, 1 ignored).
- B reviewed at efa4025. Replay shares admission, saved schema checks, circuit stepping, output and progress. Recovery uses its unpublished circuits while repair uses private copies. Added sync and inlined async schema regression.
- B passed on unchanged efa4025. Luna ran focused library tests (39), view_recovery_tests (29 passed, 3 ignored), fmt, diff --check, check and strict Clippy (--lib --tests).
- C reviewed at 720064f. Preserve retryable errors and expose sustained outages at maximum backoff or if blocking final async output to satisfy P6C.4 and existing fault tests. Shared restore corruption mapping across open and repair. Integrated queue monitoring and synchronous recovery wording. Recheck B with C as error transport changed.
- C passed on unchanged 720064f. Luna ran 4 focused tests (including B), fmt, diff --check, check and strict Clippy (--lib --tests), build, replication and checkpoint library suites (41), recovery_tests, cdc_tests, view_recovery_tests and docs_tests (104 passed, 4 ignored).
- D reviewed at b333e32. Only a disposable database loses its last WAL record. Both failed opens must retain the slot, manifest and exact segment bytes.
- D passed on unchanged b333e32. Luna ran recovery_tests + docs_tests (33 passed), fmt, diff --check, check and strict Clippy (--test recovery_tests).
- E reviewed at a658dbd. Offline verify now takes a slot slice and returns cuts in input order. Groups use one manifest at a time, retaining all per-slot checks.
- E passed on unchanged a658dbd. Luna ran offline read-count and pax-inspect integration regressions (2 passed), binary harness (0 tests), fmt, diff --check, check (--lib --bin pax-inspect), strict Clippy (also --tests).
- F reviewed at 755f8fd. Both helpers document the lease constraint. Function bodies unchanged.
- F passed on unchanged 755f8fd. Luna ran docs_tests, fmt, diff --check, check and strict Clippy (--lib). The combined test filter matched zero. Separate reruns exercised f017_run_fd_pool_bounds (1) and constrained_memory_and_descriptors (2). All targeted gates complete.
- Final integration reviewed queue and replay ownership, error propagation, writer shutdown, slot generation and expiry checks, coalescing, sync and async publication, checkpoint and WAL ordering, verification grouping, configuration and V1 persistence. No auth, dependency, format or migration changes.
- Final Luna run on unchanged 755f8fd passed formatting, whitespace, build, all-target check, strict Clippy, all-target tests (1,112 passed, 5 ignored), doctests (2), release concurrency (17), recursion (13), adversarial (4), replication (29), and a separate ignored spill stress case (1). No failures or stray edits. The only new files are this state and the report.
