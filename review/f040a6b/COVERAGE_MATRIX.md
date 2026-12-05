# Review Coverage Matrix — Commit `f040a6b`

## 1. Investigation Phases & Serial Subagent Coverage

| Phase / Reviewer | Scope Audited | Key Files Inspected | Outcome |
| :--- | :--- | :--- | :--- |
| **Phase 1: Lead Discovery** | Plan breakdown, git diff `f040a6b` vs `HEAD`, consumer graph, repo conventions | `progress/phase3_vectorized_push_pipelines.md`, `specs/vectorized_optimizer_dbsp_spine_spec.md`, `src/exec/pipeline/{mod,scheduler,plan}.rs`, `src/exec/mod.rs`, `src/lib.rs`, `src/sql/executor.rs` | Mapped 19 requirements (`R01–R19`) and exact `f040a6b`..`HEAD` delta |
| **Phase 2 / Subagent 1:** Plan Compliance & Architecture | Plan/spec compliance (`f040a6b` & `HEAD`), API surface, visibility, code duplication, maintainability | `src/exec/pipeline/{mod,scheduler,plan}.rs`, `src/exec/mod.rs`, `src/lib.rs`, `progress/phase3_vectorized_push_pipelines.md`, `specs/vectorized_optimizer_dbsp_spine_spec.md` | Identified 8 findings (missing `PipelinePlan` in `f040a6b`, `for_test` `pub` exposure, `Dyn*` surface, `push_stage_ops` duplication, `OwnedPaxCursor` duplication, `PipelineBatchIter` init panic) |
| **Phase 2 / Subagent 2:** Functional Correctness & Edge Cases | Line-by-line trace of `push_through_ops`, `run_worker`, `execute_pipeline`, `execute_pipelines`, `PipelineBatchIter`, zero-weight/empty/0-col batches | `src/exec/pipeline/{mod,scheduler,plan,spool,scan,join,agg,sort,window}.rs`, `src/exec/batch.rs`, `src/sql/executor.rs` | Confirmed Critical cancellation corruption bug, High `PipelineBatchIter` init panic & error buffer leak, cancel-while-buffered bug, zero-weight ordering bug (`LimitOffsetOp`/joins/`PipelineBatchIter`), empty-batch asymmetry |
| **Phase 2 / Subagent 3:** Concurrency, Performance, Resources & Safety | `std::thread::scope`, panics, atomics, MVCC `&OwnedTransaction` thread-safety, lock ordering, memory bounds, DoS/panic vectors, `unsafe` audit | `src/exec/pipeline/{mod,scheduler,plan,scan,spool,join,agg,sort,window}.rs`, `src/exec/{mod,batch}.rs`, `src/db.rs`, `src/sql/executor.rs` | Confirmed unbounded `worker_threads` + panicking `scope.spawn`, panic leaving siblings running, unbounded `PipelineBatchIter` `VecDeque` OOM risk, thread churn/eager `TopKLocal` alloc; verified zero `unsafe`, sound `Ordering::Relaxed`, sound MVCC snapshot isolation |
| **Phase 2 / Subagent 4:** Cross-Module Integration & Regressions | End-to-end SQL -> planner -> `PipelinePlan` -> `scheduler.rs` -> operators -> `SqlBatchStream` / DML / `PreparedStatement` | `src/sql/{mod,planner,executor}.rs`, `src/sql/ir/lower.rs`, `src/exec/pipeline/{plan,scan,spool,join,agg,sort,window}.rs` | Confirmed High ordered shared CTE scrambling bug under `worker_threads > 1`, `PointGet` stream stats loss, `StageAsSource` double-counting & missing cancel, `SqlBatchStream::schema()` mismatch; verified non-CTE ordering, `ReadOnlyGuard`, DML, `PreparedStatement` reuse |
| **Phase 2 / Subagent 5:** Test Quality & Coverage Gaps | Audit of all 5 `scheduler.rs` tests, `mod.rs` (0 tests), sibling module tests, and `tests/vectorized_exec_tests.rs` | `src/exec/pipeline/scheduler.rs`, `src/exec/pipeline/{scan,spool,join,agg,sort,window,plan}.rs`, `tests/vectorized_exec_tests.rs` | Confirmed vacuous early-stop test (`total1` unused), 0 tests hitting `ctx.is_cancelled()` anywhere in Component 3, 0 tests for `PipelineBatchIter` buffering/errors/early-stop, weak `[mixed, zero]` test order |
| **Phase 3: Lead Verification & Checks** | Independent source inspection of every cited line; `cargo test`, `cargo clippy`, `rustfmt` verification | All cited files & lines; `git show f040a6b:...` exact line verification | Eliminated duplicates, confirmed 18 distinct findings (`F-001`..`F-018`) with exact `f040a6b` and `HEAD` lines |
| **Phase 4: Lead Cross-Cutting Review** | End-to-end synthesis of cancellation, push-vs-pull impedance, Z-set zero-weight placement, ordering contracts, and public API boundary | Cross-subsystem analysis | Synthesized root causes and prioritized remediation plan |

## 2. Static & Runtime Verification Commands Executed (at `HEAD` `b2225e7`)

| Check | Command | Result | Notes |
| :--- | :--- | :---: | :--- |
| Scoped formatting (`HEAD`) | `rustfmt --edition 2024 --check src/exec/pipeline/mod.rs src/exec/pipeline/scheduler.rs` | **PASS** | Clean |
| Scoped formatting (`f040a6b`) | `git show f040a6b:src/exec/pipeline/{mod,scheduler}.rs \| rustfmt --edition 2024 --check` | **PASS** | Clean; `f040a6b:src/lib.rs` had 1 import-order diff (fixed by `HEAD`) |
| Workspace formatting (`HEAD`) | `cargo fmt --all -- --check` | **FAIL** | Pre-existing diffs in unrelated files (`src/bin/*`, `src/btree/mod.rs`, `src/exec/mod.rs`, `tests/zz_recursion.rs`) |
| Clippy (`HEAD`) | `cargo clippy --locked --all-targets` | **PASS (touched)** | 0 warnings in `src/exec/pipeline/*`; pre-existing warnings only in `pax-bench`, `pax-inspect`, `vectorized_scan_tests` |
| Scheduler unit tests | `cargo test --locked --lib exec::pipeline::scheduler` | **PASS (5/5)** | All 5 pass, but leave major branches untested (see `F-015`) |
| Full test suite (`HEAD`) | `cargo test --locked --all-targets -- --quiet` | **PASS** | 182 lib + 147 integration tests pass (0 failures) |

## 3. Unverified Items / Limitations

1. **`cargo test` checked out directly at commit `f040a6b`:** Per review instructions (read-only against repository/working tree), we did not checkout `f040a6b` or mutate the git working tree; `f040a6b` code was inspected directly via `git show f040a6b:...` and `git diff f040a6b HEAD`.
2. **Release-mode concurrency stress (`cargo test --locked --release --test concurrency_tests`) & multi-GB / OS thread-limit (`RLIMIT_NPROC`) stress runs:** Not executed during this read-only audit; thread exhaustion (`F-004`) and high-fanout streaming OOM (`F-009`) were verified by static code inspection and quantitative analysis.
3. **Runtime reproduction probes:** Per read-only rules, no temporary test files were written into the application tree; all confirmed defects (`F-001`–`F-018`) are proved directly from deterministic control-flow paths in the inspected code.
