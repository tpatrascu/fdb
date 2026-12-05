# Change Inventory — Commit `f040a6b` ("phase 3 plan comp 3 impl")

- **Commit:** `f040a6ba69dbbf0d32737277d91b101ba8b998fc`
- **Parent:** `1cbbb70691dbf531aff09b0b073120dfe43de3ce` (Phase 3 Component 2)
- **Evaluated against repository `HEAD`:** `b2225e7` ("fix review/1cbbb70/")
- **Plan Reference:** `progress/phase3_vectorized_push_pipelines.md` Component 3 (plus Design Decisions 4–6, Detailed Breakdown §3, §7) and `specs/vectorized_optimizer_dbsp_spine_spec.md` (§4.1, §7.1–7.2, §7.4, §10.1, §10.3, §11 Phase 3)

## 1. Files Changed in `f040a6b`

| File | Status | Delta in `f040a6b` | Role |
| :--- | :---: | :---: | :--- |
| `src/exec/pipeline/mod.rs` | Added | +290 | `ExecContext`, `PipelineSource`, `VectorizedOp`, `PipelineSink`, `LocalStateBox`, `BoxedSource`/`BoxedOp`/`BoxedSink`, `DynPipelineSource`/`DynVectorizedOp`/`DynPipelineSink` + blanket impls |
| `src/exec/pipeline/scheduler.rs` | Added | +562 | `Pipeline`, `push_through_ops`, `run_worker`, `execute_pipeline`, `execute_pipelines`, `PipelineBatchIter`, 4 unit tests |
| `src/exec/mod.rs` | Modified | +5 | Added `pub mod pipeline;` and `pub use pipeline::{ExecContext, Pipeline, PipelineBatchIter, PipelineSink, PipelineSource, VectorizedOp, execute_pipeline, execute_pipelines};` |
| `src/lib.rs` | Modified | +3 / -1 | Re-exported `ExecContext`, `Pipeline`, `PipelineBatchIter`, `PipelineSink`, `PipelineSource`, `VectorizedOp` at crate root (omitting `execute_pipeline`, `execute_pipelines`) |
| `progress/phase3_vectorized_push_pipelines.md` | Modified | +1 / -1 | Checked off Component 3 `[x]` |

Total in `f040a6b`: 5 files changed, 860 insertions(+), 2 deletions(-).

## 2. Subsequent Edits to Component 3 Files Between `f040a6b` and `HEAD` (`b2225e7`)

| Commit | Subject | Impact on Component 3 Files |
| :--- | :--- | :--- |
| `9e88e40` | phase 3 plan comp 4 impl | Added `pub mod scan; pub mod spool;` and re-exports in `src/exec/pipeline/mod.rs` |
| `1ae5d85` | phase 3 plan comp 5 impl | Added `pub mod agg; pub mod join; pub mod sort; pub mod window;` and re-exports in `src/exec/pipeline/mod.rs` |
| `c11bb47` | phase 3 plan comp 6 impl | Added `pub mod plan;` (`PipelinePlan`, `RuntimeState`, `execute_pipeline_plan`, `open_pipeline_plan_stream`, `StageAsSource`, `push_stage_ops`) and re-exports in `src/exec/pipeline/mod.rs` |
| `35ca13c` | fix review/46612f7 | Added zero-weight row filtering in `src/exec/pipeline/scheduler.rs:99–110`, updated `PipelineSink::consume` doc comment in `src/exec/pipeline/mod.rs:175`, and added unit test `scheduler_spools_only_nonzero_rows_and_releases_sparse_view_buffers` (`scheduler.rs:431–483`) |

All other production logic in `src/exec/pipeline/mod.rs` (316 LOC at `HEAD`) and `src/exec/pipeline/scheduler.rs` (629 LOC at `HEAD`) is **verbatim from `f040a6b`**.

## 3. Downstream Subsystems & Consumers Inspected

- **Pipeline operators & plan runtime:** `src/exec/pipeline/{plan,scan,spool,join,agg,sort,window}.rs`
- **Columnar batch & cursor substrate:** `src/exec/batch.rs`, `src/exec/mod.rs` (`ExecutionConfig`, `ExecutionStats`, `AtomicExecutionStats`, `OwnedPaxCursor`)
- **SQL frontend & session streaming:** `src/sql/{mod,planner,executor}.rs`, `src/sql/ir/lower.rs`
- **Storage & MVCC concurrency:** `src/db.rs` (`Database`, `OwnedTransaction`, `TxnState`)
- **Test suites:** `src/exec/pipeline/scheduler.rs` (unit tests), `src/exec/pipeline/{scan,spool,join,agg,sort,window}.rs` (unit tests), `tests/vectorized_exec_tests.rs`
