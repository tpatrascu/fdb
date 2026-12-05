# Component 3 remediation report

Review target is `f040a6b` (Phase 3 Component 3 — Synchronous Push-Pipeline Traits, `ExecContext`, and Morsel Scheduler). Integration baseline is `b0cd20d5a237972299b73be397faeeb442dd187d` on `main`. See the [original audit](REPORT.md), [requirements](REQUIREMENTS.md), [coverage matrix](COVERAGE_MATRIX.md), and [progress ledger](REMEDIATION_PROGRESS.md).

## Executive summary and verdict

All **18 findings** from the independent audit (1 Critical, 5 High, 9 Medium, 3 Low) have been remediated and verified across unit, integration, doctest, Clippy, scoped formatting, and release concurrency gates.

Key outcomes:
- Query-wide cancellation (`ctx.is_cancelled()`) is now cleanly separated from pipeline-local early stop (`pipeline_stop`), returning `Err(Error::Cancelled)` without running `combine()` or `finalize()`, and halting buffered streaming iterators and storage scans immediately (`F-001`, `F-008`).
- `PipelineBatchIter` and `StageAsSource` now share a single pull state machine (`StageStepperState`) with atomic initialization, poison-on-error semantics (zero `.unwrap()` panics or leaked buffered batches), early single-pass zero-weight row stripping, adaptive input sub-slicing for amplifying join probes, and accurate `batches_processed` accounting (`F-002`, `F-003`, `F-007`, `F-009`, `F-013`).
- Parallel execution bounds `worker_threads` (`MAX_WORKER_THREADS = 256`), executes worker 0 inline on the calling thread with fallible `Builder::spawn_scoped` for `workers - 1` helpers, propagates worker panics via an RAII `StopOnDrop` guard with pipeline-name diagnostics, avoids thread fan-out on small spools, and allocates `TopKLocal` heaps lazily (`F-004`, `F-010`, `F-014`, `F-016`).
- Shared ordered CTEs now preserve `ordered = true` across order-preserving streaming operators (`Filter`, `Project`, `Negate`, `LimitOffset`), eliminating parallel row-order scrambling under `worker_threads > 1` (`F-006`).
- Public pipeline API boundaries are coherent and panic-free: `ExecContext::for_test` is gated to `#[cfg(test)]` with non-optional `db`/`txn` references in production builds; `Dyn*`/`LocalStateBox` are crate-internal with non-panicking `Result` downcasts; `BoxedSource`/`BoxedOp`/`BoxedSink`, `execute_pipeline`, `execute_pipelines`, and `MAX_WORKER_THREADS` are re-exported at crate root (`F-005`, `F-012`).
- `PaxRangeCursor` and `OwnedPaxCursor` now share one core state machine (`PaxLeafChunkState` + `PaxCursorCore`), downstream streaming `PointGet` / point DML telemetry and `UNION ALL` batch schemas match contract, and Phase 3 progress docs match the real module layout (`F-011`, `F-017`, `F-018`).

**Verdict:** **CONFORMANT / VERIFIED** for Phase 3 Component 3 in-memory execution scope.

## Finding dispositions

| Inventory | Count and disposition |
|---|---|
| Original findings | 18 total (1 Critical, 5 High, 9 Medium, 3 Low). |
| Verified resolutions | 18 (`F-001`–`F-018`). |
| Invalid, already resolved, or blocked | 0. |
| Deferred architectural items | Database-wide persistent worker pool (Spec §7.1) and global `MemoryManager` / spill enforcement remain tracked for Phase 4+. |

| Finding | Severity | Disposition | Result |
|---|---|---|---|
| F-001 | Critical | VERIFIED | Added `Error::Cancelled`; `execute_pipeline` and `execute_pipelines` abort without calling `combine()`/`finalize()` or incrementing `pipelines_executed` on pre-cancel. |
| F-002 | High | VERIFIED | Atomic init in `StageStepperState` poisons iterator on `init_local` errors; removed `.unwrap()` panics. |
| F-003 | High | VERIFIED | `fail_or_cancel()` clears `buffered`/`pending_input` and sets `done = true` on source/op runtime errors in both `PipelineBatchIter` and `StageAsSource`. |
| F-004 | High | VERIFIED | Added `MAX_WORKER_THREADS = 256` validation/clamping, inline caller worker 0, and fallible `Builder::spawn_scoped` for `workers - 1` helpers. |
| F-005 | High | VERIFIED | `ExecContext::for_test` gated to `#[cfg(test)] pub(crate)`; non-test builds store non-optional `&'a Database` and `&'a OwnedTransaction`. |
| F-006 | High | VERIFIED | `OpDesc::preserves_order()` preserves `ordered = true` on shared ordered CTEs across `Filter`, `Project`, `Negate`, and `LimitOffset`. |
| F-007 | Medium | VERIFIED | Single-pass `ExecBatch::into_nonzero_weights()` strips zero-weight rows (with sparse view compaction) right after source pulls and before sinks/buffering across `run_worker`, `PipelineBatchIter`, and `StageAsSource`. |
| F-008 | Medium | VERIFIED | Cancellation checked before draining `buffered`, inside emit closures, and in `PaxMorselSource`, `IndexScanSource`, `ViewScanSource`, `ValuesSource`, `ConcatSource`, and `StageAsSource`. |
| F-009 | Medium | VERIFIED | `VectorizedOp::can_amplify()` (`true` on join probes) + adaptive input sub-slicing in `StageStepperState` bounds buffered streaming batches. |
| F-010 | Medium | VERIFIED | RAII `StopOnDrop` guard sets `pipeline_stop` immediately on worker panic unwind; coordinator joins all helpers before re-panicking. |
| F-011 | Medium | VERIFIED | Synced `progress/phase3_vectorized_push_pipelines.md` §3 with `plan.rs`, `RuntimeState`, and final runtime symbols. |
| F-012 | Medium | VERIFIED | Opaque `BoxedSource`/`BoxedOp`/`BoxedSink` newtypes, `pub(crate)` `Dyn*`/`LocalStateBox` with `Result` downcasts, private `Pipeline` fields with `name()`, and complete crate-root re-exports in `src/lib.rs`. |
| F-013 | Medium | VERIFIED | Deleted duplicated `push_stage_ops`/`StageAsSourceLocal` in `plan.rs` in favor of shared `StageStepperState`, fixing `StageAsSource` `batches_processed` double-counting. |
| F-014 | Medium | VERIFIED | Inline caller worker, `SpoolSource::max_parallelism` row-count threshold (`2 * target_batch_size`), and lazy `TopKLocal` `BinaryHeap::new()`. |
| F-015 | Medium | VERIFIED | Fixed vacuous early-stop test and added 12 comprehensive unit and integration tests covering all previously untested paths. |
| F-016 | Low | VERIFIED | Immediate `pipeline_stop` inside sink closure, unconditional empty-batch skip before `sink.consume`, `Debug` for `Pipeline`, and `pipeline.name` in worker panic diagnostics. |
| F-017 | Low | VERIFIED | Unified `PaxLeafChunks`, `PaxRangeCursor`, and `OwnedPaxCursor` onto shared `PaxLeafChunkState` and `PaxCursorCore`. |
| F-018 | Low | VERIFIED | Preserved `PointGet` streaming `rows_scanned`, zero-copy aligned `SqlBatchStream` output batch schemas to `stream.schema()`, recorded `rows_scanned = 1` on `PointUpdate`/`PointDelete`, and clarified `SqlSession::last_exec_stats()` docs. |

## Architecture and compatibility

- **On-disk format & storage compatibility:** Unchanged. Page, WAL, index, and catalog formats require no migration or dependency updates.
- **API & behavioral updates:**
  - `Error::Cancelled` is a new `Error` variant returned by `execute_pipeline` and `execute_pipelines` when `ctx.is_cancelled()` is true.
  - `ExecutionConfig::validate()` now rejects `worker_threads > MAX_WORKER_THREADS` (256), and `ExecContext::worker_threads()` clamps to `1..=MAX_WORKER_THREADS`.
  - `ExecContext::for_test` is no longer exposed outside `#[cfg(test)]`.
  - `BoxedSource`, `BoxedOp`, and `BoxedSink` are opaque public newtypes (`::new` / `From<T>`) re-exported at crate root alongside `execute_pipeline`, `execute_pipelines`, and `MAX_WORKER_THREADS`; `DynPipelineSource`, `DynVectorizedOp`, `DynPipelineSink`, and `LocalStateBox` are now `pub(crate)`.
  - `Pipeline` fields are private with `Pipeline::name(&self) -> &str` and `fmt::Debug`.
  - `VectorizedOp` adds a defaulted `fn can_amplify(&self) -> bool { false }` method (backward-compatible for custom implementations).

## Regression tests added

Added **12 new tests** (331 baseline -> **343 total tests**) plus strengthened existing scheduler tests:

| Suite / File | Added & strengthened coverage |
|---|---|
| [src/exec/pipeline/mod.rs](../../src/exec/pipeline/mod.rs) | `ExecContext::for_test` `db()`/`txn()` error checks, `worker_threads`/`target_batch_size` clamping, `ExecutionConfig::validate()` upper-bound rejection, and non-panicking `Dyn*` downcast mismatch errors. |
| [src/exec/pipeline/scheduler.rs](../../src/exec/pipeline/scheduler.rs) | Strengthened single-thread and 4-worker paced early-stop assertions; pre-cancel, mid-run cancel (1 & 4 workers on `HashAggregateSink`), and `execute_pipelines` abort; `PipelineBatchIter` init/runtime error re-poll safety, buffering, cancel-while-buffered, `LIMIT 0`, and 16x amplifying-op bounded buffering; `[zero, mixed]` counting-sink, weighted `LimitOffsetOp`, `PipelineBatchIter` zero-weight + view compaction, and empty-batch skipping; `effective_workers` matrix, 4-thread `Barrier` concurrency proof, deterministic worker-0 error priority, worker panic sibling-stop with `pipeline.name`, misbehaving multi-emit early stop, and full lifecycle error matrix. |
| [src/exec/pipeline/spool.rs](../../src/exec/pipeline/spool.rs) | Small-spool (`16 x 1` rows) `effective_workers == 1` vs multi-batch large-spool parallel fan-out. |
| [src/exec/pipeline/sort.rs](../../src/exec/pipeline/sort.rs) | `TopKLocal::new(100_000)` zero eager heap allocation check. |
| [src/exec/pipeline/scan.rs](../../src/exec/pipeline/scan.rs) | Immediate cancellation on 0%-selectivity `PaxMorselSource` and `IndexScanSource` (`rows_scanned == 0`). |
| [tests/vectorized_exec_tests.rs](../../tests/vectorized_exec_tests.rs) | Multi-batch (`target_batch_size = 32`, 320 rows) `worker_threads = 1` vs `4` shared ordered CTE equivalence (hidden sort column & `OFFSET`), `UNION ALL` `batches_processed` parity, streaming `UNION ALL` schema equality, streaming `PointGet` & point DML `rows_scanned == 1`, streaming `CROSS JOIN` early drop, and crate-root `fdb::Pipeline` API usability. |

## Validation results

| Check | Result |
|---|---|
| `cargo test --locked --all-targets` | **343 passed**, 0 failed, 0 ignored across 22 binaries (193 library + 150 integration tests). |
| `cargo test --locked --doc` | **2 passed**, 0 failed (1 doc example + 1 compile-fail test). |
| `cargo test --locked --release --test concurrency_tests --test vectorized_exec_tests` | **13 passed**, 0 failed (8 concurrency + 5 vectorized execution tests). |
| `cargo clippy --locked --all-targets` | **0 warnings** in modified files (only pre-existing baseline warnings in untouched `page`, `wal`, `pax-inspect`, `pax-bench`, `mvcc_tests`). |
| Scoped `rustfmt --edition 2024` | Clean across all modified code (`src/error.rs` and untouched regions of `src/exec/mod.rs` kept scoped to avoid unrelated churn). |
| `git diff --check` | Passed (zero whitespace or conflict-marker issues). |

## Changed files

- Pipeline runtime & error handling: [src/error.rs](../../src/error.rs), [src/exec/batch.rs](../../src/exec/batch.rs), [src/exec/pipeline/mod.rs](../../src/exec/pipeline/mod.rs), [src/exec/pipeline/scheduler.rs](../../src/exec/pipeline/scheduler.rs), [src/exec/pipeline/plan.rs](../../src/exec/pipeline/plan.rs).
- Pipeline operators & scans: [src/exec/pipeline/scan.rs](../../src/exec/pipeline/scan.rs), [src/exec/pipeline/join.rs](../../src/exec/pipeline/join.rs), [src/exec/pipeline/spool.rs](../../src/exec/pipeline/spool.rs), [src/exec/pipeline/sort.rs](../../src/exec/pipeline/sort.rs), [src/exec/pipeline/agg.rs](../../src/exec/pipeline/agg.rs), [src/exec/pipeline/window.rs](../../src/exec/pipeline/window.rs).
- PAX cursors, config & exports: [src/exec/mod.rs](../../src/exec/mod.rs), [src/lib.rs](../../src/lib.rs).
- SQL planner, streaming & DML telemetry: [src/sql/planner.rs](../../src/sql/planner.rs), [src/sql/executor.rs](../../src/sql/executor.rs), [src/sql/mod.rs](../../src/sql/mod.rs).
- Tests & documentation: [tests/vectorized_exec_tests.rs](../../tests/vectorized_exec_tests.rs), [progress/phase3_vectorized_push_pipelines.md](../../progress/phase3_vectorized_push_pipelines.md).

## Remaining risks and future work

- **Multi-session global thread bounding:** `execute_pipeline` now bounds per-pipeline threads (`MAX_WORKER_THREADS`) and degrades gracefully on `EAGAIN`, but concurrent multi-session parallel queries still spawn per-stage scoped helper threads. Introducing a `Database`-scoped synchronous worker pool (Spec §7.1) remains a planned enhancement for multi-tenant workloads.
- **Extreme single-row join fan-out:** Adaptive sub-slicing shrinks streaming input chunks down to 1 left row per probe, reducing memory amplification by up to ~4096x; a single left row matching millions of right rows in a many-to-many join still buffers its emitted batches until Phase 4 `MemoryManager` / resumable probe cursors are introduced.
- **Global formatting drift:** Repository-wide `cargo fmt --all -- --check` retains pre-existing baseline diffs in untouched files; all changes in this patch conform to `rustfmt --edition 2024`.
