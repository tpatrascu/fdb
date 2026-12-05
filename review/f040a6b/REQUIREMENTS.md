# Verifiable Requirements Breakdown — Phase 3 Component 3

Extracted from `progress/phase3_vectorized_push_pipelines.md` (Design Decisions 4–6, Progress Checklist Component 3, Detailed Breakdown §3, §7) and `specs/vectorized_optimizer_dbsp_spine_spec.md` (§4.1, §7.1–7.2, §7.4, §10.1, §10.3, §11 Phase 3).

| ID | Source | Verifiable Requirement |
| :--- | :--- | :--- |
| **R01** | Plan §3 L88; Spec §7.2 L348–353 | `PipelineSource` trait (`Send + Sync`, `type LocalState: Send`, `init_local`, `next_batch`) plus parallelism capability (`supports_parallel` / `max_parallelism`). |
| **R02** | Plan §3 L88; Spec §7.2 L356–366 | `VectorizedOp` trait (`Send + Sync`, `type LocalState: Send`, `init_local`, `process(..., emit) -> Result<bool>`) plus `supports_parallel(&self) -> bool`. |
| **R03** | Plan §3 L88; Spec §7.2 L369–375 | `PipelineSink` trait (`Send + Sync`, `type LocalState: Send`, `init_local`, `consume`, `combine`, `finalize`) plus `supports_parallel(&self) -> bool`. |
| **R04** | Plan §3 L88; Checklist L38 | Dynamic boxed adapters (`DynPipelineSource`, `DynVectorizedOp`, `DynPipelineSink`, `BoxedSource`/`BoxedOp`/`BoxedSink`) supporting heterogeneous pipeline composition safely. |
| **R05** | Plan §3 L89; DD5 L28 | `ExecContext<'a>` containing `{ db: &'a Database, txn: &'a OwnedTransaction, params: &'a [Value], config: &'a ExecutionConfig, stats: &'a AtomicExecutionStats, cancelled: &'a AtomicBool }`, safely borrowable across parallel workers. |
| **R06** | Plan Checklist L38; §3 L90 | `Pipeline` executable stage struct (`source -> ops* -> sink`) with effective worker calculation respecting `worker_threads`, source parallelism/morsel count, and operator/sink parallelism support. |
| **R07** | Plan Checklist L38; DD5 L26; §3 L90 | `PipelinePlan` (immutable reusable blueprint) -> `PipelineInstance` (fresh per-invocation runtime state holding spools and breaker states). |
| **R08** | Plan §3 L94; DD6 L30–31 | `execute_pipeline_plan_collect` (for `SqlSession::execute` and DML inputs) and `open_pipeline_stream` (running upstream breakers to completion then streaming final pipeline lazily). |
| **R09** | Plan DD5 L27; §3 L91–92; Spec §7.1 L343 | Single-thread inline fast path with zero thread-spawn overhead when `worker_threads <= 1`, non-parallel source/op/sink, or `morsel_count <= 1`. |
| **R10** | Plan DD5 L28; §3 L93; Spec §7.1 L343 | Synchronous parallel morsel execution (zero `tokio`) using `std::thread::scope` (Spec §7.1 notes worker pool) with per-worker `LocalState` and borrowed `&ExecContext`. |
| **R11** | Plan DD5 L28; §3 L93 | Cooperative cancellation: pipeline-local early stop (`Ok(false)`) halts peers within the pipeline without cancelling downstream pipelines; query-level `ctx.cancelled` aborts query execution cleanly without corrupting results. |
| **R12** | Plan §3 L93 | Error propagation in single-thread and parallel execution: worker error halts peer workers, propagates deterministically, and skips `combine()` and `finalize()`; worker panics handled safely. |
| **R13** | Plan DD5 L28; §3 L93 | Deterministic `combine()` and `finalize()` invoked on the coordinator thread after workers join. |
| **R14** | Spec §4.1 L134; Plan DD4 L22–24 | Z-set zero-weight row invariant: rows with `weights[i] == 0` are eliminated before entering stateful sinks (and handled consistently across pipeline execution modes). |
| **R15** | Plan DD2 L14; Checklist L38; Spec §10.3 L549 | `ExecutionStats` updates (`pipelines_executed`, `batches_processed`, `rows_scanned`, etc.) are accurate across single-thread, parallel, streaming, and multi-stage execution. |
| **R16** | Spec §7.1 L342; Plan §3 L94 | Topological multi-pipeline execution (`execute_pipelines`) executes dependent upstream pipelines sequentially, respecting errors and cancellation. |
| **R17** | Plan DD6 L30–32; §3 L94; Spec §7.4 L394 | Lazy streaming pull iterator (`PipelineBatchIter`) backing `SqlSession::execute_stream` without materializing full result sets, handling multi-emit ops, empty batches, early stop, cancellation, and errors cleanly. |
| **R18** | Plan Checklist L38; `AGENTS.md` | Module wiring, public crate-root / `exec` re-exports, progress checklist accuracy, and code formatting/lint cleanliness. |
| **R19** | Plan §7 L133, L138–142; `AGENTS.md` | Unit and integration tests actually validate Component 3 invariants, edge cases, concurrency, cancellation, and error paths. |
