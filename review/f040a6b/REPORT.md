# Independent Principal Engineer Audit — Commit `f040a6b` ("Phase 3 Plan Component 3")

- **Target Commit:** `f040a6ba69dbbf0d32737277d91b101ba8b998fc` (`vectorized_optimizer_dbsp_spine phase 3 plan comp 3 impl`)
- **Plan Input:** [`progress/phase3_vectorized_push_pipelines.md`](../../progress/phase3_vectorized_push_pipelines.md) — **Component 3** (plus Design Decisions 4–6, Detailed Breakdown §3, §7) & [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../../specs/vectorized_optimizer_dbsp_spine_spec.md) (§4.1, §7.1–7.2, §7.4, §10.1, §10.3, §11 Phase 3)
- **Repository Baseline Inspected:** Exact `f040a6b` tree (via `git show`) **and** current `HEAD` (`b2225e7`), including all downstream consumers in Components 4–6 (`src/exec/pipeline/*.rs`, `src/sql/*.rs`).
- **Audit Mode:** Read-only code inspection, serial specialized subagent investigations (5 reviewers), independent lead verification, and read-only build/test/clippy/fmt execution. Zero application files modified.
- **Supporting Documents:** [`CHANGE_INVENTORY.md`](CHANGE_INVENTORY.md) | [`REQUIREMENTS.md`](REQUIREMENTS.md) | [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md)

---

## 1. Executive Summary

Commit `f040a6b` introduces the synchronous morsel-driven push-pipeline runtime (`src/exec/pipeline/mod.rs`, 290 LOC at `f040a6b` / 316 LOC at `HEAD`; `src/exec/pipeline/scheduler.rs`, 562 LOC at `f040a6b` / 629 LOC at `HEAD`) and wires its exports in `src/exec/mod.rs` and `src/lib.rs`. Aside from sibling `pub mod`/`pub use` re-exports (Components 4–6) and a 12-line zero-weight row filter added to `run_worker` in commit `35ca13c`, Component 3's implementation at `HEAD` is **verbatim from `f040a6b`**.

**What works well:**
- The core single-thread inline fast path (`effective_workers <= 1`), `std::thread::scope` zero-`tokio` parallel morsel execution, zero-`unsafe` design, and MVCC snapshot borrowing (`&OwnedTransaction` is strictly immutable and `Send + Sync` with sound lock ordering and RAII `ReadOnlyGuard` cleanup) are fundamentally clean and well-structured.
- Normal-path operator composition (`push_through_ops` with multi-emit joins and chained early stop), `Ordering::Relaxed` happens-before across `thread::scope` joins, 0-column batch handling, and deterministic coordinator-thread `combine()`/`finalize()` on non-cancelled runs are sound.
- Full test suite at `HEAD` passes (182 library tests + 147 integration tests, 0 failures) with 0 Clippy warnings in `src/exec/pipeline/*`.

**Where the implementation falls short:**
Passing tests mask **substantial defects**, several of which exist in completely untested code paths:
- **1 Critical defect (`F-001`):** `execute_pipeline` and `execute_pipelines` conflate **query cancellation (`ctx.is_cancelled()`)** with **pipeline-local early stop (`pipeline_stop`)**, continuing to run `combine()` + `finalize()` and returning `Ok(())` on cancelled pipelines. This silently produces fabricated `COUNT(*) = 0` or partial aggregates, wrong `EXCEPT` outputs, truncated `ResultSink` results, and skipped join builds that leave `OnceLock`s uninitialized (panicking on probe).
- **5 High defects (`F-002`–`F-006`):**
  - `PipelineBatchIter::next_batch` panics on re-poll after an `init_local_dyn` error (`F-002`) and leaks partial `buffered` batches while continuing execution after runtime errors (`F-003`).
  - Unbounded `worker_threads` + panicking `scope.spawn` (with idle caller thread) creates an OS thread-exhaustion / crash vector (`F-004`).
  - `ExecContext::for_test` is unconditionally `pub` at crate root, weakening `db`/`txn` invariants from compile-time to runtime `Result` errors (`F-005`).
  - Cross-module ordering bug (`F-006`, introduced in Component 6 `c11bb47` interacting with Component 3's `SpoolSource` parallelism): shared ordered CTEs with any streaming op (`Project`, `Filter`, `LimitOffset`) drop `ordered = true`, causing parallel workers to scramble sorted output and return wrong rows for downstream `LIMIT`.
- **9 Medium defects (`F-007`–`F-015`):** Incomplete/late zero-weight Z-set row stripping (`F-007`), `PipelineBatchIter` ignoring cancellation while `buffered` is non-empty and inside multi-emit (`F-008`), unbounded `VecDeque` memory growth in streaming joins (`F-009`), worker panics failing to stop siblings (`F-010`), premature `[x]` completion checkbox in `f040a6b` omitting `PipelinePlan`/`PipelineInstance`/`execute_pipeline_plan_collect`/`open_pipeline_stream` (`F-011`), inconsistent crate-root API + exposed panicking `Dyn*` traits (`F-012`), duplicated `push_through_ops`/`PipelineBatchIter` in `plan.rs` causing double-counted `batches_processed` and ignored cancellation (`F-013`), per-pipeline thread churn + eager `TopKLocal` pre-allocation (`F-014`), and severe unit test weaknesses including a **vacuous early-stop test** and **zero test coverage of `ctx.cancel()`** (`F-015`).
- **3 Low defects (`F-016`–`F-018`):** Early-stop propagation delay & empty-batch asymmetry (`F-016`), `LocalState: 'static` driving `OwnedPaxCursor` duplication (`F-017`), and downstream streaming/DML telemetry & `SqlBatchStream::schema()` inconsistencies (`F-018`).

---

## 2. Overall Implementation Verdict

**CHANGES REQUIRED (DO NOT ACCEPT AS COMPLETE WITHOUT REMEDIATING `F-001`–`F-010`, `F-013`, `F-015`)**

- **At commit `f040a6b`:** **INCOMPLETE / PREMATURELY CHECKED OFF.** Half of §3's stated deliverables (`PipelinePlan`, `PipelineInstance`, `execute_pipeline_plan_collect`, `open_pipeline_stream`) did not exist, zero-weight row elimination was absent, cancellation semantics were broken and completely untested, `PipelineBatchIter` had panic and data-leak bugs on errors, and the early-stop test was vacuous.
- **At `HEAD` (`b2225e7`):** **FUNCTIONAL ON HAPPY PATHS, UNSAFE ON CANCELLATION, DIRECT `PipelineBatchIter` ERRORS, ORDERED SHARED CTES, AND HIGH-FANOUT STREAMING.** The happy-path SQL execution engine works and passes all 329 tests, but `F-001` (cancellation corruption), `F-002`/`F-003` (`PipelineBatchIter` error/panic bugs), `F-004` (thread spawn panic/DoS), `F-005` (`pub for_test`), `F-006` (parallel scrambling of shared ordered CTEs), and `F-007`–`F-015` remain live at `HEAD`.

---

## 3. Requirement-by-Requirement Compliance Matrix

Requirement IDs are defined in [`REQUIREMENTS.md`](REQUIREMENTS.md).

| ID | Requirement Summary | Status at `f040a6b` | Status at `HEAD` | Evidence & Linked Findings |
| :--- | :--- | :---: | :---: | :--- |
| **R01** | `PipelineSource` trait + parallelism capability | **PARTIAL** | **PARTIAL** | `mod.rs:127–144` (`f040a6b:102–119`): uses `max_parallelism(&self, ctx) -> usize` instead of `supports_parallel() -> bool`, and tightens `LocalState` to `Send + 'static` (`F-011`, `F-017`). |
| **R02** | `VectorizedOp` trait + `supports_parallel()` | **PARTIAL** | **PARTIAL** | `mod.rs:147–167` (`f040a6b:122–142`): matches spec §7.2 except `LocalState: Send + 'static` (`F-017`). |
| **R03** | `PipelineSink` trait + `supports_parallel()` | **PARTIAL** | **PARTIAL** | `mod.rs:170–195` (`f040a6b:145–169`): matches spec §7.2 except `LocalState: Send + 'static` (`F-017`). |
| **R04** | Dynamic boxed adapters (`Dyn*`, `Boxed*`) | **PARTIAL** | **PARTIAL** | `mod.rs:201–316` (`f040a6b:175–290`): works for internal composition, but exposes `pub Dyn*`/`LocalStateBox` with panicking `.expect()` downcasts (`F-012`). |
| **R05** | `ExecContext<'a>` fields & thread-safe borrowing | **DIVERGENT** | **DIVERGENT** | `mod.rs:45–124` (`f040a6b:20–99`): `db`/`txn` downgraded to private `Option`s behind fallible getters due to unconditionally `pub fn for_test` (`F-005`). Borrowing across threads verified sound. |
| **R06** | `Pipeline` & `effective_workers` calculation | **MET (with caps gap)** | **MET (with caps gap)** | `scheduler.rs:12–46`: correctly throttles on `worker_threads <= 1`, non-parallel op/sink, or `max_parallelism <= 1`; lacks upper bound on `worker_threads` (`F-004`) and `SpoolSource` row-count floor (`F-014`). |
| **R07** | `PipelinePlan` -> `PipelineInstance` | **MISSING** | **MET (divergent)** | Absent in `f040a6b` despite `[x]` checkbox (`F-011`). Added in Component 6 (`c11bb47`) in `src/exec/pipeline/plan.rs:44–54, 363–406` as `PipelinePlan` + private `RuntimeState`. |
| **R08** | `execute_pipeline_plan_collect` & `open_pipeline_stream` | **MISSING** | **MET (renamed)** | Absent in `f040a6b` (`F-011`). Added in `c11bb47` in `src/exec/pipeline/plan.rs:691–718` as `execute_pipeline_plan` & `open_pipeline_plan_stream`. |
| **R09** | Single-thread inline fast path | **MET** | **MET** | `scheduler.rs:129–134` (`f040a6b:117–122`): zero thread spawns when `effective_workers <= 1`. |
| **R10** | Synchronous `std::thread::scope` parallel morsel execution (zero `tokio`) | **PARTIAL** | **PARTIAL** | `scheduler.rs:136–162` (`f040a6b:124–150`): zero `tokio`, deterministic `combine`/`finalize`, but spawns `workers` new threads (idle caller), panics on `EAGAIN` (`F-004`), and creates per-stage threads vs Spec §7.1 worker pool (`F-014`). |
| **R11** | Atomic cancellation & pipeline-local early stop | **FAIL** | **FAIL** | Local early stop works (with minor delay `F-016`), but `ctx.is_cancelled()` silently finalizes corrupt/partial breaker results as `Ok(())` (`F-001`), is bypassed in `PipelineBatchIter` buffered/emit paths (`F-008`), and is ignored in `StageAsSource`/`PaxMorselSource`/`IndexScanSource` (`F-008`, `F-013`). |
| **R12** | Parallel error propagation & panic handling | **PARTIAL** | **PARTIAL** | `Result::Err` propagation is deterministic and skips `combine`/`finalize`, but worker panics skip `pipeline_stop` leaving siblings running to exhaustion (`F-010`). |
| **R13** | Deterministic coordinator `combine()` & `finalize()` | **PARTIAL** | **PARTIAL** | Verified sound on non-cancelled runs; erroneously invoked after `ctx.is_cancelled()` (`F-001`). Shared ordered CTEs lose `ordered = true`, scrambling parallel `combine` output (`F-006`). |
| **R14** | Zero-weight Z-set row elimination before sinks | **MISSING** | **PARTIAL** | Absent in `f040a6b`; `35ca13c` added `drop_zero_weights` before `consume_dyn` in `run_worker` only, missing `PipelineBatchIter`/`StageAsSource` and running too late (after `LimitOffsetOp` and joins) (`F-007`). |
| **R15** | Accurate `ExecutionStats` telemetry | **PARTIAL** | **PARTIAL** | `pipelines_executed` / `batches_processed` work on simple pipelines, but `StageAsSource` double-counts `batches_processed` (`F-013`), pre-cancelled `execute_pipeline` still increments `pipelines_executed` (`F-001`), and `PointGet` stream / `PointUpdate` / `PointDelete` drop `rows_scanned` (`F-018`). |
| **R16** | Sequential topological `execute_pipelines` | **PARTIAL** | **PARTIAL** | `scheduler.rs:166–174`: propagates errors cleanly, but on `ctx.is_cancelled()` silently `break`s and returns `Ok(())` leaving downstream join `OnceLock`s uninitialized (`F-001`). |
| **R17** | Lazy streaming `PipelineBatchIter` | **FAIL** | **FAIL** | Lazy on happy path, but panics on re-poll after `init_local_dyn` error (`F-002`), leaks `buffered` and continues after runtime error (`F-003`), ignores cancel while buffered (`F-008`), buffers unboundedly on amplifying joins (`F-009`), and skips zero-weight filtering (`F-007`). |
| **R18** | Exports, checklist accuracy, fmt/clippy | **PARTIAL** | **PARTIAL** | `src/lib.rs` omits `execute_pipeline`/`execute_pipelines` (`F-012`); `f040a6b` checked `[x]` prematurely (`F-011`) and had 1 import-sort fmt diff in `src/lib.rs` (fixed at `HEAD`). `mod.rs`/`scheduler.rs` fmt & clippy clean. |
| **R19** | Unit & integration test quality & coverage | **FAIL** | **FAIL** | 0 tests in `mod.rs`; vacuous early-stop test (`total1` unused); 0 tests for `ctx.cancel()`, `PipelineBatchIter` buffering/errors/early-stop, `effective_workers` caps, or worker panic handling (`F-015`). |

---

## 4. Findings Ranked by Severity

All 18 findings below are **confirmed defects** independently verified against exact source lines. Attribution explicitly distinguishes defects introduced in **`f040a6b`** from cross-module defects introduced in later commits (**`c11bb47`**, **`9e88e40`**, **`35ca13c`**) that interact with Component 3.

---

### `F-001` — Query Cancellation (`ctx.is_cancelled()`) Still Runs `combine()` + `finalize()` and Returns `Ok(())`, Producing Silently Corrupt Results and Uninitialized-`OnceLock` Panics

- **Severity:** Critical | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:89–174` (`HEAD`) / `src/exec/pipeline/scheduler.rs:89–162` (`f040a6b`)
  - Interacting consumers: `src/exec/pipeline/plan.rs:677–718`, `src/exec/pipeline/agg.rs:1017–1052`, `src/exec/pipeline/join.rs:346–350, 533–537`, `src/exec/pipeline/spool.rs:212–221`
- **Relevant Plan Requirement:** `R11`, `R13`, `R16` (Plan DD5 L28; §3 L93)
- **Description:**
  `run_worker` exits its pull-push loop cleanly with `Ok(sink_local)` for **both** pipeline-local early stop (`pipeline_stop`) and query-wide cancellation (`ctx.is_cancelled()`). Neither the single-thread nor parallel branch of `execute_pipeline` checks `ctx.is_cancelled()` before spawning workers, incrementing `pipelines_executed`, or calling `combine_dyn()` and `finalize_dyn()`. Similarly, `execute_pipelines` executes `if ctx.is_cancelled() { break; }` and returns `Ok(())`.
- **Concrete Failure Scenario:**
  1. **Fabricated / partial aggregate results returned as `Ok`:** Execute ungrouped `SELECT COUNT(*), SUM(v) FROM t` (`HashAggregateSink`). If `ctx.cancel()` fires before `execute_pipeline` starts, `run_worker` exits immediately with empty `LocalState`, `execute_pipeline` calls `combine_dyn` and `finalize_dyn`, `agg.rs:1020–1022` runs `ensure_ungrouped_slot()`, and `execute_pipeline_plan` returns **`Ok([[0, NULL]])`** — silently fabricating a valid aggregate for a cancelled query. If `ctx.cancel()` fires after 1 of 100 morsels, it returns **`Ok`** with a partial count/sum.
  2. **Wrong `EXCEPT` results returned as `Ok`:** In `A EXCEPT B` (`ConcatSource([A, Negate(B)]) -> DistinctSink`), cancelling after `A` is read and before `-B` is read still finalizes `DistinctSink`, emitting rows of `A` that must have been subtracted by `B`.
  3. **Truncated `ResultSink` returned as `Ok`:** Cancelling mid-`final_pipe` causes `execute_pipeline_plan` to return `Ok(partial_batches)` indistinguishable from a complete scan.
  4. **Skipped build pipeline leaves `OnceLock` uninitialized -> panic:** In `execute_pipelines(&[stage0, hash_join_build], &ctx)`, if `ctx.cancel()` fires during `stage0`, `hash_join_build` is skipped via `break` and `execute_pipelines` returns `Ok(())`. Any subsequent probe calling `HashJoinState::table()` (`join.rs:347–349`) or `NestedLoopJoinState::right_batch()` (`join.rs:534–536`) panics (`"HashJoinBuildSink::finalize must run before HashJoinProbeOp"`).
  5. **Wasted O(N log N) work on cancel:** Cancelled `SortSink`, `WindowSink`, and `HashJoinBuildSink` pipelines still sort, compute window frames, or build hash tables inside `finalize_dyn` after cancellation.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scheduler.rs:124-134, 158-174 (HEAD)
  pub fn execute_pipeline(pipeline: &Pipeline, ctx: &ExecContext<'_>) -> Result<()> {
      ctx.stats.inc_pipelines_executed();
      let workers = pipeline.effective_workers(ctx);
      let pipeline_stop = AtomicBool::new(false);

      if workers <= 1 {
          let sink_local = run_worker(pipeline, ctx, &pipeline_stop)?;
          pipeline.sink.combine_dyn(sink_local, ctx)?; // runs even if ctx.is_cancelled()!
          pipeline.sink.finalize_dyn(ctx)?;
          return Ok(());
      }
      ...
      for local in locals {
          pipeline.sink.combine_dyn(local, ctx)?;      // runs even if ctx.is_cancelled()!
      }
      pipeline.sink.finalize_dyn(ctx)?;
      Ok(())
  }

  pub fn execute_pipelines(pipelines: &[Pipeline], ctx: &ExecContext<'_>) -> Result<()> {
      for p in pipelines {
          if ctx.is_cancelled() {
              break; // returns Ok(()) with skipped upstream breakers!
          }
          execute_pipeline(p, ctx)?;
      }
      Ok(())
  }
  ```
- **Recommended Fix:**
  - Introduce a cancellation error (e.g. `Error::Cancelled` or `Error::SqlExec("query cancelled".into())`).
  - In `execute_pipeline`: check `if ctx.is_cancelled() { return Err(...); }` **at entry** (before `inc_pipelines_executed()` and thread spawning) AND **after workers finish** (after checking worker `Err`s, **before** `combine_dyn` and `finalize_dyn`).
  - In `execute_pipelines`: return `Err(...)` instead of `break; Ok(())` when `ctx.is_cancelled()`.
  - In `run_worker`: also check `if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() { break; }` immediately after `source.next_batch_dyn` returns `Some(batch)` before entering `push_through_ops`.
- **Suggested Regression Test:**
  Test pre-cancelled and mid-run cancelled `ctx` on single-thread and 4-worker `execute_pipeline` with `HashAggregateSink` (ungrouped `COUNT(*)`) and `SumSink`, plus `execute_pipelines(&[p1_cancels, p2_build], &ctx)`: assert `Err`, `finalize` never called, `SpoolBuffer` empty, and `pipelines_executed == 0` when pre-cancelled.

---

### `F-002` — `PipelineBatchIter::next_batch` Panics on Re-Poll After an `init_local_dyn` Error

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:210–221, 61` (`HEAD`) / `src/exec/pipeline/scheduler.rs:198–209, 61` (`f040a6b`)
  - Exported at `src/lib.rs:34` (`fdb::PipelineBatchIter`)
- **Relevant Plan Requirement:** `R17` (Plan DD6 L30–32; §3 L94)
- **Description:**
  `PipelineBatchIter::next_batch` sets `self.initialized = true` *before* calling the fallible `self.source.init_local_dyn(ctx)?` and `op.init_local_dyn(ctx)?` methods, and does not set `self.done = true` on error. Any second call to `next_batch` after an initialization error triggers an immediate `.unwrap()` panic.
- **Concrete Failure Scenario:**
  1. **Source `init_local` fails:** Call 1 sets `self.initialized = true` (line 211), then `self.source.init_local_dyn(ctx)?` (line 213) returns `Err(e)`. `self.src_local` remains `None`, `self.done` remains `false`. Call 2 skips `if !self.initialized` and panics at line 221 (`self.src_local.as_mut().unwrap()`).
  2. **Operator `ops[k].init_local` fails:** Call 1 initializes `src_local` and `ops[0..k]`, then `ops[k].init_local_dyn(ctx)?` (line 217) returns `Err(e)`. Call 2 skips init, pulls a batch, enters `push_through_ops`, and at depth `op_idx == k` panics at line 61 (`op_locals.split_first_mut().unwrap()`).
  *(Note: `SqlBatchStream::next_batch` at `src/sql/executor.rs:145–149` masks this by setting `self.inner = StreamInner::Done` on `Err`, but direct callers of the public `fdb::PipelineBatchIter` API hit the panic directly.)*
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scheduler.rs:210-221 (HEAD)
  if !self.initialized {
      self.initialized = true;
      ctx.stats.inc_pipelines_executed();
      self.src_local = Some(self.source.init_local_dyn(ctx)?);
      self.op_locals.clear();
      self.op_locals.reserve(self.ops.len());
      for op in &self.ops {
          self.op_locals.push(op.init_local_dyn(ctx)?);
      }
  }
  let src_local = self.src_local.as_mut().unwrap();
  ```
- **Recommended Fix:**
  Initialize into local variables `let src_local = ...; let mut op_locals = ...;`, setting `self.done = true` on any `Err`, and only assign `self.src_local`, `self.op_locals`, and `self.initialized = true` once all `init_local_dyn` calls succeed. Replace `.unwrap()` at lines 61 and 221 with explicit error/match handling.
- **Suggested Regression Test:**
  Two unit tests in `scheduler.rs`: (a) source `init_local` returns `Err`, (b) `ops[1].init_local` returns `Err`. Call `iter.next_batch(&ctx)` twice; assert call 1 returns `Err` and call 2 returns `Ok(None)` without panicking.

---

### `F-003` — `PipelineBatchIter::next_batch` (and `StageAsSource::next_batch`) Leaks Partial `buffered` Batches and Continues Pulling After Runtime Errors

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (and copied into `plan.rs` in `c11bb47`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:202–247` (`HEAD`) / `src/exec/pipeline/scheduler.rs:190–235` (`f040a6b`)
  - Duplicated sibling: `src/exec/pipeline/plan.rs:296–330` (`StageAsSource::next_batch`)
- **Relevant Plan Requirement:** `R17` (Plan DD6 L30–32; §3 L94)
- **Description:**
  Neither `source.next_batch_dyn(...)?` nor `push_through_ops(...)?` clears `self.buffered` or sets `self.done = true` on error, and the emit closure appends batches directly into `self.buffered` before `push_through_ops` finishes.
- **Concrete Failure Scenario:**
  1. **Multi-emit operator fails on 2nd emitted batch:** A multi-emit op (e.g., `HashJoinProbeOp` with a fallible `residual_on` throwing division-by-zero on chunk 2, or `[MultiEmitOp, FailingOp]`) emits batch `B1` into `self.buffered` (line 236), then returns `Err` on `B2` (line 239). Re-polling `iter.next_batch(&ctx)` pops `B1` at line 203 and returns **`Ok(Some(B1))`** from the failed execution, then pulls the next batch from `source` and continues returning `Ok(Some(...))`!
  2. **Source `next_batch_dyn` errors after advancing cursor:** In `ValuesSource` (`src/exec/pipeline/scan.rs:737–744`), `local.offset` advances before `eval_expr` runs; re-polling `PipelineBatchIter` after an error silently skips the failing chunk and yields subsequent rows as `Ok(Some(...))`.
- **Supporting Evidence:**
  `src/exec/pipeline/scheduler.rs:227–245`: `?` returns directly on lines 227 and 239 without setting `self.done = true` or clearing `self.buffered`. Identical defect in `src/exec/pipeline/plan.rs:308–325`.
- **Recommended Fix:**
  On any `Err(e)` from `next_batch_dyn` or `push_through_ops`, clear `self.buffered`, set `self.done = true`, and return `Err(e)`. Apply the same fix to `StageAsSource::next_batch` (or unify via a shared helper — see `F-013`).
- **Suggested Regression Test:**
  Unit test with a multi-emit op emitting `B1` then failing on `B2`: assert call 1 returns `Err` and call 2 returns `Ok(None)` (neither leaking `B1` nor pulling batch 2 from the source).

---

### `F-004` — Unbounded `worker_threads` + Panicking `scope.spawn` Risks OS Thread Exhaustion / Process Crash

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (and unguarded in `src/exec/mod.rs` from Component 1) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:35–45, 136–151` (`HEAD`) / `src/exec/pipeline/scheduler.rs:35–45, 124–139` (`f040a6b`)
  - `src/exec/mod.rs:110–136` (`ExecutionConfig::validate`)
  - `src/exec/pipeline/scan.rs:279` (`PaxMorselSource`), `src/exec/pipeline/spool.rs:146–152` (`SpoolSource::max_parallelism`)
- **Relevant Plan Requirement:** `R06`, `R10` (Plan DD5 L28; §3 L91–93; Spec §7.1 L343)
- **Description:**
  `ExecutionConfig::validate()` enforces `worker_threads > 0` with **no upper bound**, and `execute_pipeline` calls `scope.spawn(...)` `workers` times (while the calling thread sits idle in `join()`). `std::thread::Scope::spawn` internally calls `.expect("failed to spawn thread")`, so hitting OS thread/PID limits (`EAGAIN`/`ENOMEM`) crashes the process with a panic — and leaves already-spawned workers running uncancelled (`pipeline_stop` stays `false`) while `std::thread::scope` unwinds.
- **Concrete Failure Scenario:**
  1. Configuring `ExecutionConfig { worker_threads: 10_000, .. }` against a large table/spool attempts to spawn up to 10,000 OS threads in a single `execute_pipeline` call, crashing with `failed to spawn thread: WouldBlock (EAGAIN)`.
  2. Under concurrent multi-session load (`N` sessions × `W` workers, with no global thread pool cap), transient `N * W` thread creation can exceed container `pids.max` / `RLIMIT_NPROC` and panic instead of degrading gracefully to fewer threads.
  3. Even in normal operation, spawning `workers` threads instead of `workers - 1` + running one worker inline on the caller thread wastes 1 OS thread creation and 2 MiB stack reservation per parallel pipeline.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scheduler.rs:136-151 (HEAD)
  let results: Vec<Result<LocalStateBox>> = std::thread::scope(|scope| {
      let mut handles = Vec::with_capacity(workers);
      for _ in 0..workers {
          handles.push(scope.spawn(|| { // panics on EAGAIN; caller sits idle
              let res = run_worker(pipeline, ctx, &pipeline_stop);
  ```
- **Recommended Fix:**
  - Spawn at most `workers - 1` helper threads via `std::thread::Builder::new().spawn_scoped(scope, ...)`; on `Err(_)` stop spawning additional helpers and run cleanly with the helpers already spawned.
  - Run one worker inline on the calling thread while helpers run concurrently (eliminating 1 OS thread per parallel pipeline and guaranteeing graceful degradation to 1 thread on `EAGAIN`).
  - Cap `worker_threads` at a reasonable maximum (e.g., `256` or `available_parallelism() * 4`) in `ExecutionConfig::validate()` / `effective_workers()`, and consider a `Database`-scoped synchronous worker pool (per Spec §7.1) for global multi-session concurrency bounding.
- **Suggested Regression Test:**
  Verify `ExecutionConfig::validate()` rejects absurd `worker_threads` values (or `effective_workers` caps them) and verify `workers - 1` helpers + inline caller thread match `worker_threads = 1` across `workers in [1, 2, 4]`.

---

### `F-005` — `ExecContext::for_test` Is Unconditionally `pub` at Crate Root, Weakening `db`/`txn` Invariants to Runtime `Result` Errors

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/mod.rs:45–103` (`HEAD`) / `src/exec/pipeline/mod.rs:20–78` (`f040a6b`)
  - Re-exported at `src/exec/mod.rs:32` and `src/lib.rs:33`
- **Relevant Plan Requirement:** `R05` (Plan §3 L89: `ExecContext<'a>: { db: &'a Database, txn: &'a OwnedTransaction, params, config, stats, cancelled }`)
- **Description:**
  To support pure in-memory operator unit tests without a `Database`, `ExecContext` replaced `db: &'a Database` and `txn: &'a OwnedTransaction` with private `Option<&'a ...>` fields behind fallible `db() -> Result<...>` / `txn() -> Result<...>` accessors and exposed `pub fn for_test(...)` without `#[cfg(test)]`.
- **Concrete Failure Scenario:**
  External callers can construct `fdb::ExecContext::for_test(...)` in production builds and pass it into `PaxMorselSource`, `IndexScanSource`, `ViewScanSource`, `IndexNestedLoopJoinOp`, or `execute_pipeline_plan`, failing at runtime with `Error::SqlExec("execution context has no database handle attached")` / `"no active transaction attached"` — a failure mode that the planned non-optional signature prevented at compile time. All 100% of current callers of `for_test` are inside internal `#[cfg(test)]` modules.
- **Supporting Evidence:**
  `src/exec/pipeline/mod.rs:45–52, 75–103` (`pub fn for_test` has no `#[cfg(test)]` gate).
- **Recommended Fix:**
  Gate `for_test` with `#[cfg(test)] pub(crate) fn for_test(...)`, and consider removing `Option` in non-test builds (or splitting a minimal eval context for pure in-memory operators) so storage-backed operators have compile-time `db`/`txn` guarantees.
- **Suggested Regression Test:**
  Verify `db()`/`txn()` `Err` paths under `#[cfg(test)]` if `Option` is retained for unit tests, and confirm `for_test` is inaccessible from integration tests / external crates.

---

### `F-006` — Shared Ordered CTEs With Any Streaming Op Lose `ordered = true`, Scrambling Row Order and Corrupting `LIMIT`/`OFFSET` Under `worker_threads > 1`

- **Severity:** High | **Confidence:** High
- **Origin:** Downstream Component 6 (`c11bb47`, `src/sql/planner.rs`) interacting directly with Component 3's parallel `SpoolSource` scheduler — **still present at `HEAD`**
- **File & Line References:**
  - `src/sql/planner.rs:607–619, 1184–1194`
  - `src/sql/ir/lower.rs:84–92`
  - `src/exec/pipeline/spool.rs:89–92, 146–152, 212–217`
- **Relevant Plan Requirement:** `R13` & Plan DD5 L28 (deterministic parallel vs single-thread equivalence)
- **Description:**
  When materializing a shared DAG node (`ref_count > 1`) into a `CteSpool`, `src/sql/planner.rs:610–611` sets `ordered = true` *only* if `stage.ops.is_empty()`. Whenever an ordered CTE has **any** streaming operator attached — such as the trimming `ProjectOp` inserted by `lower.rs:84–92` for hidden `ORDER BY` columns (`SELECT id FROM orders ORDER BY amount DESC`) or the `LimitOffsetOp` appended by `planner.rs:1188–1193` for `ORDER BY ... OFFSET k` — `ordered` is set to `false`. Downstream consumers then build `SpoolSource::new` (`ordered = false`), so Component 3's scheduler computes `effective_workers = min(worker_threads, batches.len()) > 1`, pulls spool batches concurrently out of order, and `CteSpoolSink::combine` / `ResultSink::combine` concatenates per-worker vectors, **scrambling row order**.
- **Concrete Failure Scenario:**
  With `worker_threads = 4`, `target_batch_size = 64`, and 900 rows (15 batches):
  ```sql
  WITH
    c1 AS (SELECT id FROM orders ORDER BY amount DESC, id ASC),
    c2 AS (SELECT id + 0 AS id FROM c1)
  SELECT id FROM c2
  WHERE id >= (SELECT MIN(id) FROM c1)
    AND id <= (SELECT MAX(id) FROM c2)
  LIMIT 10;
  ```
  `c1` has a hidden sort column (`amount`) -> `Project([id])` -> `stage.ops` is non-empty -> `c1`'s spool is marked `ordered = false` -> `c2` reads `c1` with 4 parallel workers and scrambles batch order in `spool_2` -> outer `LIMIT 10` returns the **wrong 10 rows** compared to `worker_threads = 1`. Same scrambling occurs for `WITH c AS (SELECT id FROM orders ORDER BY id OFFSET 10) SELECT id FROM c WHERE id >= (SELECT MIN(id) FROM c)`.
- **Supporting Evidence:**
  ```rust
  // src/sql/planner.rs:608-619
  if id != graph.root && lowerer.ref_counts[id.0 as usize] > 1 {
      let (stage, cols) = lowerer.lower_node_uncached(id, None)?;
      let ordered = matches!(stage.source, SourceDesc::Spool { ordered: true, .. })
          && stage.ops.is_empty(); // false whenever Project / Filter / LimitOffset is present!
      let spool_id = lowerer.alloc_spool();
      ...
      lowerer.spool_ids.insert(id, (spool_id, cols, ordered));
  }
  ```
- **Recommended Fix:**
  Add `OpDesc::preserves_order(&self) -> bool` returning `true` for `Filter | Project | Negate | LimitOffset` (and `false` for join probes), and change `planner.rs:610–611` to `matches!(stage.source, SourceDesc::Spool { ordered: true, .. }) && stage.ops.iter().all(OpDesc::preserves_order)`.
- **Suggested Regression Test:**
  Add both SQL queries above to `tests/vectorized_exec_tests.rs` on a multi-batch table (`target_batch_size = 32`, 300+ rows) comparing `worker_threads = 1` vs `worker_threads = 4` for exact ordered equality.

---

### `F-007` — Zero-Weight Z-Set Row Stripping Was Absent in `f040a6b`, Remains Missing in `PipelineBatchIter`/`StageAsSource`, and Runs Too Late in `run_worker`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Missing in `f040a6b`; partially patched in `35ca13c` — **residual defects remain at `HEAD`**
- **File & Line References:**
  - `f040a6b`: `src/exec/pipeline/scheduler.rs:95–100` (absent)
  - `HEAD`: `src/exec/pipeline/scheduler.rs:94–112` (`run_worker`), `src/exec/pipeline/scheduler.rs:233–239` (`PipelineBatchIter`), `src/exec/pipeline/plan.rs:314–319` (`StageAsSource`), `src/exec/pipeline/spool.rs:387–415` (`LimitOffsetOp`), `src/exec/batch.rs:258–270`
- **Relevant Plan Requirement:** `R14` (Spec §4.1 L134: "rows with `w[i] == 0` are eliminated before entering stateful sinks")
- **Description:**
  1. In `f040a6b`, zero-weight rows were never stripped anywhere in the pipeline scheduler.
  2. Commit `35ca13c` added `drop_zero_weights()` inside `run_worker`'s `sink_fn` closure (`scheduler.rs:99–110`), leaving three remaining defects at `HEAD`:
     - **`PipelineBatchIter` & `StageAsSource` do not strip zero-weight rows**, so streaming execution (`PipelineBatchIter`) yields different rows (and retains sparse `StringViewArray` buffers) compared to `execute_pipeline` + `ResultSink`.
     - **Late placement in `run_worker`:** Stripping runs *after* `push_through_ops`. If a weighted batch `[w=0, w=0, w=1, w=0, w=1]` passes through `LimitOffsetOp(limit=2, offset=0)`, `LimitOffsetOp` slices the first 2 rows (both weight 0) and stops (`Ok(false)`), then `sink_fn` drops both rows -> **0 rows emitted instead of 2 live rows**. Similarly, if weighted rows with weight 0 enter `HashJoinProbeOp` / `NestedLoopJoinProbeOp` / `IndexNestedLoopJoinOp`, join output constructs unweighted `ExecBatch::new(...)`, **resurrecting weight-0 rows as weight `+1`**.
     - **Redundant passes:** When a zero weight is present, `scheduler.rs:101` (`contains(&0)`), `batch.rs:262` (`iter().all(|&v| v != 0)`), and `batch.rs:266` (`collect_bool`) scan `weights` 3 times.
- **Concrete Failure Scenario:**
  Run `VecMorselSource([5 rows with weights [0, 0, 1, 0, 1]]) -> [LimitOffsetOp(Some(2), 0)] -> ResultSink`: returns 0 rows instead of the 2 rows with weight `1`. Run the same batch through `PipelineBatchIter` with `ops = []`: emits all 5 rows including the 3 zero-weight rows.
- **Supporting Evidence:**
  `src/exec/pipeline/scheduler.rs:95–111` vs `234–239`; `src/exec/pipeline/spool.rs:387–415`.
- **Recommended Fix:**
  Add a single-pass consuming helper `ExecBatch::into_nonzero_weights(self) -> Result<Option<Self>>` and invoke it immediately after `source.next_batch_dyn` (before `push_through_ops`) in `run_worker`, `PipelineBatchIter`, and `StageAsSource` (and at sink entry if any future op can synthesize zero weights).
- **Suggested Regression Test:**
  Test weighted batches `[0, 0, 1, 0, 1]` through (a) `LimitOffsetOp(Some(2), 0) -> ResultSink` (expect 2 rows) and (b) `PipelineBatchIter` (expect only non-zero rows and compacted views).

---

### `F-008` — `PipelineBatchIter` Ignores `ctx.is_cancelled()` While `buffered` Is Non-Empty and During Multi-Emit; Scan Loops Ignore `ctx.is_cancelled()`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (`scheduler.rs`), plus `scan.rs` (`9e88e40`) and `plan.rs` (`c11bb47`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:202–209, 233–245` (`HEAD`) / `src/exec/pipeline/scheduler.rs:190–197, 221–233` (`f040a6b`)
  - `src/exec/pipeline/plan.rs:296–330` (`StageAsSource::next_batch`)
  - `src/exec/pipeline/scan.rs:314–374` (`PaxMorselSource::next_batch`), `575–607` (`IndexScanSource::next_batch`)
- **Relevant Plan Requirement:** `R11`, `R17` (Plan DD5 L28; DD6 L30–32)
- **Description:**
  1. In `PipelineBatchIter::next_batch`, `if let Some(batch) = self.buffered.pop_front()` (line 203) runs **before** `if self.done || ctx.is_cancelled()` (line 206). When cancelled while buffered batches remain from a 1-to-N op, `PipelineBatchIter` keeps yielding batches.
  2. Inside `PipelineBatchIter`'s `push_through_ops` closure (lines 234–239), `ctx.is_cancelled()` is never checked (always returning `Ok(true)`), so a high-fanout op keeps buffering all batches after cancellation, and line 243 returns `Ok(Some(first))` even if `ctx.is_cancelled()` became true mid-emit.
  3. `PaxMorselSource::next_batch`, `IndexScanSource::next_batch`, and `StageAsSource::next_batch` never check `ctx.is_cancelled()` inside their inner filtering loops; a 0%-selectivity scan over a large table runs to full exhaustion before observing cancellation.
- **Concrete Failure Scenario:**
  A multi-emit op emits `[B1, B2, B3]` on pull 1; caller invokes `ctx.cancel()`; pull 2 on `PipelineBatchIter` still returns `Ok(Some(B2))` instead of `Ok(None)`. (Note: `SqlBatchStream` masks scenario 1 via its own cancel check at `executor.rs:114`, but does **not** mask scenario 2 or 3 during an active `next_batch()` call.)
- **Supporting Evidence:**
  `src/exec/pipeline/scheduler.rs:202–209, 234–245`; `src/exec/pipeline/scan.rs:314–374`.
- **Recommended Fix:**
  Check `if ctx.is_cancelled() { self.buffered.clear(); self.done = true; return Ok(None); }` **before** `self.buffered.pop_front()` (keeping `if self.done { return Ok(None); }` *after* `pop_front()` so normal `LIMIT` early-stop drains its emitted batches); check `if ctx.is_cancelled() { return Ok(false); }` inside `PipelineBatchIter`'s emit closure and before popping after `push_through_ops`; check `ctx.is_cancelled()` in `StageAsSource`, `PaxMorselSource`, and `IndexScanSource` loops.
- **Suggested Regression Test:**
  Multi-emit op emitting 3 batches -> pull 1 -> `ctx.cancel()` -> assert next call returns `Ok(None)`. Selective 0%-match `PaxMorselSource` with pre-cancelled / mid-scan cancelled `ctx` stops immediately.

---

### `F-009` — Unbounded `VecDeque<ExecBatch>` Memory Growth in `PipelineBatchIter` Under Amplifying Multi-Emit Operators

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (and mirrored in `StageAsSource` in `c11bb47`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:183, 232–246` (`HEAD`) / `src/exec/pipeline/scheduler.rs:171, 220–234` (`f040a6b`)
  - Interacting ops: `src/exec/pipeline/join.rs:497–508, 649–678, 1187–1198`; `src/exec/pipeline/plan.rs:314–319`
- **Relevant Plan Requirement:** `R17` (Plan DD6 L31: "streams `ExecBatch`es lazily on demand without materializing full result sets"; Spec §7.4 L394)
- **Description:**
  Because `VectorizedOp::process` is purely push-based with no incremental resume protocol, `PipelineBatchIter::next_batch` pushes an entire source batch (default 4,096 rows) through `self.ops`, accumulating *all* emitted output batches in `self.buffered: VecDeque<ExecBatch>` with `emit` unconditionally returning `Ok(true)`.
- **Concrete Failure Scenario:**
  Execute `SELECT * FROM a CROSS JOIN b` via `SqlSession::execute_stream` where `a` has 4,096 rows and `b` has 10,000 rows, and the caller only wants the first batch (`stream.next()`). On the **very first** pull, `NestedLoopJoinProbeOp::process` evaluates all 4,096 × 10,000 = **40.96M rows (~10,000 `ExecBatch`es, multi-GiB RAM)** into `self.buffered` before returning batch 0. Chained many-to-many joins amplify multiplicatively and can OOM the process even when streaming with early drop.
- **Supporting Evidence:**
  `src/exec/pipeline/scheduler.rs:232–245`: `buffered.push_back(out); Ok(true)` with zero cap or source-batch sub-slicing.
- **Recommended Fix:**
  Either add adaptive source-batch sub-slicing inside `PipelineBatchIter` (holding the remainder of the current source batch and slicing smaller input chunks when `ops` amplify output beyond a threshold), or introduce an optional pull/resumable cursor protocol for amplifying join probe operators (especially important before Phase 4 `MemoryManager` enforcement).
- **Suggested Regression Test:**
  Stream `SELECT * FROM a CROSS JOIN b` (e.g., 4,096 × 256 rows) via `execute_stream`, pull 1 batch, drop stream, and assert buffered batch count / peak rows materialized per pull stays bounded.

---

### `F-010` — Worker Thread Panic Fails to Set `pipeline_stop`, Leaving Sibling Workers Running to Exhaustion

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:136–151` (`HEAD`) / `src/exec/pipeline/scheduler.rs:124–139` (`f040a6b`)
- **Relevant Plan Requirement:** `R12` (Plan §3 L93)
- **Description:**
  In `execute_pipeline`'s parallel loop, `pipeline_stop.store(true, Ordering::Relaxed)` runs only when `run_worker` returns `Err(_)`. If a worker panics, unwinding skips that store, and the coordinator immediately panics out of `handles.into_iter().map(|h| h.join().expect(...))` on the first panicked handle without setting `pipeline_stop`. `std::thread::scope` then blocks unwinding until all remaining sibling workers run to full source exhaustion.
- **Concrete Failure Scenario:**
  On a 4-worker scan of a large table, if worker 0 panics on morsel 0, workers 1–3 never see `pipeline_stop == true` and scan the entire table to completion before the panic surfaces to the caller.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scheduler.rs:139-150 (HEAD)
  handles.push(scope.spawn(|| {
      let res = run_worker(pipeline, ctx, &pipeline_stop);
      if res.is_err() {
          pipeline_stop.store(true, Ordering::Relaxed); // skipped on panic unwind
      }
      res
  }));
  ...
  handles
      .into_iter()
      .map(|h| h.join().expect("pipeline worker thread panicked"))
      .collect()
  ```
- **Recommended Fix:**
  Add a tiny RAII drop guard inside each worker closure (`struct StopOnDrop<'a>(&'a AtomicBool, bool)`) that sets `pipeline_stop.store(true, Ordering::Relaxed)` on unwind (or error) unless disarmed after `Ok(_)`. In the coordinator, join all handles before re-panicking (with `pipeline.name` included in the panic context or converting to `Error`), setting `pipeline_stop` if any join returns `Err(_)`.
- **Suggested Regression Test:**
  Unit test with 4 workers and a paced 100-batch source where worker 0 panics on batch 0; catch unwind and assert `batches_processed` stops well below 100.

---

### `F-011` — Premature Component 3 `[x]` Checkbox in `f040a6b` Omitting `PipelinePlan`/`PipelineInstance`/`execute_pipeline_plan_collect`/`open_pipeline_stream` + Subsequent API Drift

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b`; functionality added later in `c11bb47` (`src/exec/pipeline/plan.rs`) with renamed APIs
- **File & Line References:**
  - `progress/phase3_vectorized_push_pipelines.md:38, 87–94`
  - `src/exec/pipeline/mod.rs`, `src/exec/pipeline/scheduler.rs`, `src/exec/pipeline/plan.rs:44–54, 363–406, 691–718`
- **Relevant Plan Requirement:** `R01`, `R07`, `R08`, `R18`
- **Description:**
  Commit `f040a6b` checked off Component 3 (`[x]`) even though `PipelinePlan`, `PipelineInstance`, `execute_pipeline_plan_collect`, and `open_pipeline_stream` were not implemented (they were deferred until Component 6 `c11bb47` because they depended on Components 4–5's operator descriptors). At `HEAD`, the functionality exists in `src/exec/pipeline/plan.rs`, but with systematic symbol/module drift from the plan:
  - `run_pipeline` -> `execute_pipeline` (+ `execute_pipelines`)
  - `PipelineInstance` -> private `RuntimeState` (`plan.rs:363`)
  - `execute_pipeline_plan_collect` -> `execute_pipeline_plan` (`plan.rs:691`)
  - `open_pipeline_stream` -> `open_pipeline_plan_stream` (`plan.rs:709`)
  - `PipelineSource::supports_parallel()` -> `PipelineSource::max_parallelism(&self, ctx)`
- **Concrete Failure Scenario:**
  Agents or engineers implementing Phases 4–7 (Spill-to-Disk, DBSP Circuits, Recursive SQL) from the plan/progress documents will look for `PipelineInstance` / `run_pipeline` / `open_pipeline_stream` in `scheduler.rs` or misread completion history.
- **Supporting Evidence:**
  `git show --stat f040a6b` contains only `mod.rs`, `scheduler.rs`, `src/exec/mod.rs`, `src/lib.rs`, and `progress/phase3_vectorized_push_pipelines.md`; `plan.rs` was created in `c11bb47`.
- **Recommended Fix:**
  Update `progress/phase3_vectorized_push_pipelines.md` §3 (and `docs/ARCHITECTURE.md`) to accurately document the real module layout (`plan.rs`) and final symbol names.
- **Suggested Regression Test:** N/A (documentation / governance accuracy).

---

### `F-012` — Public API Boundary Mismatch: Incomplete Crate-Root Re-Exports & Exposed Panicking `Dyn*` Type-Erasure Traits

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/lib.rs:29–36`, `src/exec/mod.rs:31–34`
  - `src/exec/pipeline/mod.rs:201–316` (`HEAD`) / `175–290` (`f040a6b`)
  - `src/exec/pipeline/scheduler.rs:12–17`
- **Relevant Plan Requirement:** `R04`, `R18`
- **Description:**
  1. `src/lib.rs:33–34` re-exports `ExecContext`, `Pipeline`, `PipelineBatchIter`, `PipelineSink`, `PipelineSource`, and `VectorizedOp` at the crate root, yet **omits** `execute_pipeline` and `execute_pipelines` (which are re-exported in `src/exec/mod.rs:33`) as well as `BoxedSource`/`BoxedOp`/`BoxedSink` and `PipelinePlan`. A user importing from `fdb::*` can construct a `Pipeline` but cannot execute it.
  2. Conversely, `DynPipelineSource`, `DynVectorizedOp`, `DynPipelineSink`, `LocalStateBox` (`Box<dyn Any + Send>`), and `Pipeline`'s raw fields are all `pub`. Calling any `*_dyn` method with a mismatched `LocalStateBox` panics via `.expect("... LocalState type mismatch")` (`mod.rs:228, 263, 298, 305`) even though all four methods already return `Result<...>`.
- **Concrete Failure Scenario:**
  An external library caller implementing a custom source/op/sink hits missing `fdb::execute_pipeline` imports, or invokes `op.process_dyn(batch, &mut wrong_state, &ctx, ...)` and crashes the process instead of receiving `Err`.
- **Supporting Evidence:**
  `src/lib.rs:33–34` vs `src/exec/mod.rs:31–34`; `src/exec/pipeline/mod.rs:201–316`.
- **Recommended Fix:**
  Either make the low-level pipeline runtime `pub(crate)` (keeping SQL streaming via `SqlBatchStream` public), or make the public API coherent: re-export `execute_pipeline`/`execute_pipelines` in `src/lib.rs`, wrap `BoxedSource`/`BoxedOp`/`BoxedSink` in opaque newtypes, downgrade `Dyn*`/`LocalStateBox` to `pub(crate)`, and replace the 4 `.expect()` downcasts with `.ok_or_else(|| Error::SqlExec(...))?`.
- **Suggested Regression Test:**
  Compile-time / unit test confirming mismatched `LocalStateBox` returns `Err` (not panic) if `Dyn*` remains accessible, and verifying crate-root API usability.

---

### `F-013` — Duplicated Push/Pull Machinery (`push_through_ops` vs `push_stage_ops`, `PipelineBatchIter` vs `StageAsSource`) Causes Double-Counted `batches_processed` and Ignored Cancellation

- **Severity:** Medium | **Confidence:** High
- **Origin:** Private `push_through_ops` in `f040a6b` led Component 6 (`c11bb47`) to copy-paste it into `plan.rs` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:50–74, 93, 178–248` (`HEAD`)
  - `src/exec/pipeline/plan.rs:267–357` (`StageAsSource`, `push_stage_ops`)
- **Relevant Plan Requirement:** `R11`, `R15` (Plan DD2 L14; Spec §10.3 L549)
- **Description:**
  Because `push_through_ops` was private in `scheduler.rs`, `plan.rs` duplicated both `push_through_ops` (25 identical lines as `push_stage_ops`) and `PipelineBatchIter`'s buffering loop (as `StageAsSource`). The duplicate diverged with two defects affecting `UNION ALL` / `EXCEPT` branches that contain operators (`Filter`, `Project`, `Negate`, `LimitOffset`, `HashJoinProbe`):
  1. `StageAsSource::next_batch` calls `ctx.stats.add_batches_processed(1)` (`plan.rs:312`), and the enclosing `run_worker` / `PipelineBatchIter` calls `ctx.stats.add_batches_processed(1)` **again** (`scheduler.rs:93, 231`), inflating `batches_processed` by 2x (or 3x+ on nested `UNION ALL`).
  2. `StageAsSource::next_batch` never checks `ctx.is_cancelled()` (`plan.rs:296–330`), so cancelling a query during a selective branch inside `ConcatSource` scans the entire branch before returning.
- **Concrete Failure Scenario:**
  Execute `SELECT id + 1 FROM t1 UNION ALL SELECT id + 2 FROM t2` on two 1-batch tables: `last_exec_stats().batches_processed` reports `4` instead of `2` (whereas `SELECT id FROM t1 UNION ALL SELECT id FROM t2` reports `2`).
- **Supporting Evidence:**
  `src/exec/pipeline/plan.rs:307–329, 333–357` vs `src/exec/pipeline/scheduler.rs:50–74, 93, 231`.
- **Recommended Fix:**
  Expose a shared `pub(crate) fn push_through_ops` (or `pub(crate) struct StageStepper`) in `scheduler.rs`, delete `push_stage_ops` from `plan.rs`, add `ctx.is_cancelled()` checks in `StageAsSource::next_batch`, and count `batches_processed` once at a consistent boundary.
- **Suggested Regression Test:**
  Compare `batches_processed` of `SELECT id FROM t1 UNION ALL SELECT id FROM t2` vs `SELECT id + 1 FROM t1 UNION ALL SELECT id + 2 FROM t2` on identical 1-batch tables; test `StageAsSource` cancellation on a 0%-match filter.

---

### `F-014` — Per-Pipeline OS Thread Churn, Small-Spool Fan-Out, and Eager Per-Worker `init_local_dyn` Pre-Allocation

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (interacting with `spool.rs` `9e88e40` and `sort.rs` `1ae5d85`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:82–89, 136–151` (`HEAD`) / `82–89, 124–139` (`f040a6b`)
  - `src/exec/pipeline/spool.rs:146–152` (`SpoolSource::max_parallelism`)
  - `src/exec/pipeline/sort.rs:270–277` (`TopKLocal::new`)
- **Relevant Plan Requirement:** `R10` (Spec §7.1 L343: "lightweight synchronous `std::thread` worker pool"; Plan DD5 L27–28)
- **Description:**
  1. `execute_pipeline` spawns `workers` brand-new OS threads on every parallel pipeline stage rather than reusing a worker pool (a 4-stage query with `worker_threads = 8` creates and destroys 32 OS threads).
  2. `SpoolSource::max_parallelism` returns `self.buffer.batches().len().max(1)` regardless of row count, so 8 tiny 1-row batches spawn 8 OS threads.
  3. `run_worker` invokes `init_local_dyn` on source, all ops, and sink *before* checking `pipeline_stop`/`ctx.is_cancelled()` or claiming any batch. For `TopKSink` with large `LIMIT` (e.g. `LIMIT 100000`), `TopKLocal::new` eagerly allocates `BinaryHeap::with_capacity(cap.min(65_536) + 1)` (~2 MiB per worker) even for late workers that immediately observe `next_batch == None`.
- **Concrete Failure Scenario:**
  An analytical query with `LIMIT 100000` over a small multi-batch spool on an 8-core machine spawns 8 OS threads and eagerly allocates ~16 MiB of `BinaryHeap` buffers even when only 1 worker claims batches.
- **Supporting Evidence:**
  `scheduler.rs:82–89`; `spool.rs:146–152`; `sort.rs:274` (`BinaryHeap::with_capacity(cap.min(65_536) + 1)`).
- **Recommended Fix:**
  Short-term: run 1 worker inline on the caller thread (`workers - 1` spawned), gate `SpoolSource::max_parallelism` on total rows (e.g. `total_rows >= 2 * target_batch_size`), and make `TopKLocal`'s heap grow lazily (initial cap `cap.min(1024)`). Longer-term: add a `Database`-scoped synchronous thread pool (per Spec §7.1).
- **Suggested Regression Test:**
  Verify `SpoolSource` with 16 single-row batches reports `effective_workers == 1`; verify `TopKLocal` does not pre-allocate 65,536 slots on empty/tiny input.

---

### `F-015` — Severe Test Quality & Coverage Gaps (Vacuous Early-Stop Test, Zero Cancellation Tests, Untested `PipelineBatchIter` Error/Buffering/Early-Stop Paths)

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `f040a6b` (plus weak batch ordering in `35ca13c`'s test) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/mod.rs` (0 unit tests)
  - `src/exec/pipeline/scheduler.rs:431–628` (`HEAD`) / `419–562` (`f040a6b`)
  - `tests/vectorized_exec_tests.rs:499–724`
- **Relevant Plan Requirement:** `R19` (Plan §7 L133, L138–142)
- **Description:**
  Independent inspection of all 5 unit tests in `scheduler.rs` and all integration tests in `tests/vectorized_exec_tests.rs` revealed major blind spots that directly allowed `F-001`–`F-003` and `F-007`–`F-008` to go undetected:
  1. **Vacuous early-stop test (`scheduler.rs:524–569`):** `early_stop_is_pipeline_local_and_does_not_cancel_downstream_pipelines` allocates `total1` (`line 535`) and **never reads or asserts it**, nor does it assert `batches_processed` or `seen_rows`. Deleting lines 113–116 (`if !keep_going { pipeline_stop.store(true); break; }`) in `run_worker` still passes this test! It also uses `ops: vec![]`, never exercising `push_through_ops` early-stop propagation.
  2. **Zero cancellation coverage across the entire repository:** `ExecContext::cancel()` (`mod.rs:111–113`) has **0 callers** anywhere in `src/` or `tests/`. In `tests/vectorized_exec_tests.rs:636`, `cancel_stream.cancel()` is intercepted by `SqlBatchStream::next_batch` (`executor.rs:114`) *before* calling `PipelineBatchIter::next_batch`. Every `ctx.is_cancelled() == true` branch in `scheduler.rs` (`lines 89, 96, 168, 206, 223`) has **0% test execution**.
  3. **Zero `PipelineBatchIter` coverage for buffering, early stop, idempotency, or errors:** `pipeline_batch_iter_streams_lazily_on_demand` only uses 1-to-1 `EvenFilterOp` (never hits `self.buffered.pop_front()` at line 203, never tests `!keep_going` at line 240, never tests empty emitted batch skip at line 235, never re-polls after `Ok(None)`, and never tests `init_local`/`next_batch`/`process` errors).
  4. **Weak error test (`scheduler.rs:572–599`):** `parallel_worker_error_propagates_without_calling_finalize` never verifies `combine` was skipped (`total` is moved and never checked), never tests deterministic worker-0 error priority, never tests single-thread errors, `init_local`/`next_batch`/`consume`/`combine`/`finalize` errors, or `execute_pipelines` aborting remaining pipelines.
  5. **Weak zero-weight test (`scheduler.rs:431–483`, added in `35ca13c`):** Feeds `[mixed, zero]` instead of `[zero, mixed]` (so returning `Ok(false)` on all-zero would still pass at `worker_threads = 1`) and uses `CteSpoolSink` (which ignores empty batches itself, masking whether `run_worker` skipped `consume_dyn`).
  6. **Untested `effective_workers` caps & real concurrency:** No test covers `!sink.supports_parallel()`, `!op.supports_parallel()` with `worker_threads > 1`, `src_par == 0`, `worker_threads == 0` clamping, `ExecContext::db()`/`txn()` `None` errors, or uses a `Barrier` to prove multiple threads actually execute concurrently and combine on the coordinator thread.
- **Concrete Failure Scenario:**
  Any regression in `ctx.cancel()`, `pipeline_stop`, `PipelineBatchIter` buffering/errors, or `combine` skipping on error passes the entire test suite undetected.
- **Supporting Evidence:**
  Direct inspection of `src/exec/pipeline/scheduler.rs:431–628` and repo-wide grep for `ctx.cancel()` / `for_test`.
- **Recommended Fix:**
  Implement the 8 prioritized test cases detailed in Section 7 below.
- **Suggested Regression Test:** See Section 7 (Test Coverage Gaps).

---

### `F-016` — Parallel Early-Stop Propagation Delay, Empty-Batch Asymmetry, and Unused `Pipeline.name`

- **Severity:** Low | **Confidence:** High
- **Origin:** Introduced in `f040a6b` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scheduler.rs:13, 94–116, 234–239` (`HEAD`) / `13, 94–105, 222–227` (`f040a6b`)
  - `src/exec/pipeline/plan.rs:683`
- **Relevant Plan Requirement:** `R11`, `R17`, `R18`
- **Description:**
  1. When `pipeline.sink.consume_dyn` returns `Ok(false)` (`scheduler.rs:111`), `pipeline_stop.store(true, Ordering::Relaxed)` is delayed until `push_through_ops` finishes unwinding back to line 114, allowing sibling workers in multi-emit pipelines to pull extra batches before noticing early stop.
  2. When a source yields an already-empty batch (`num_rows() == 0`, `weights == None` or `Some([])`) and `ops` is empty, `PipelineBatchIter` skips it (`if !out.is_empty()`), whereas `run_worker` forwards it into `pipeline.sink.consume_dyn` (even though `run_worker` skips batches that *became* empty after `drop_zero_weights()`). Built-in sinks guard `batch.is_empty()`, so only custom sinks observe the mismatch.
  3. `Pipeline.name` (`scheduler.rs:13`) is cloned on every query execution (`plan.rs:683`) yet never read anywhere — not even in the worker panic message (`scheduler.rs:149`), and `Pipeline` does not implement `Debug`.
- **Concrete Failure Scenario:**
  A custom parallel sink returning `Ok(false)` behind a multi-emit op sees extra sibling batches; a custom sink assuming non-empty batches (like `PipelineBatchIter` guarantees) receives 0-row batches from `run_worker`; panicking worker diagnostics omit which pipeline stage failed.
- **Supporting Evidence:**
  `src/exec/pipeline/scheduler.rs:13, 99–116, 149, 235`.
- **Recommended Fix:**
  Set `pipeline_stop.store(true, Ordering::Relaxed)` immediately inside the closure when `consume_dyn` returns `Ok(false)`; skip `out.is_empty()` unconditionally before `consume_dyn`; include `pipeline.name` in panic/error diagnostics and implement `Debug` for `Pipeline`.
- **Suggested Regression Test:**
  Verify `run_worker` never invokes `sink.consume` on a source-emitted 0-row batch (`weights = None` and `weights = Some([])`), matching `PipelineBatchIter`.

---

### `F-017` — `LocalState: Send + 'static` Bound Contributed to Duplicating `PaxRangeCursor` Into `OwnedPaxCursor`

- **Severity:** Low | **Confidence:** High
- **Origin:** `f040a6b` (`mod.rs`) + `9e88e40` (`OwnedPaxCursor` in `src/exec/mod.rs`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/mod.rs:128, 148, 171` (`HEAD`) / `103, 123, 146` (`f040a6b`)
  - `src/exec/mod.rs:578–767` (`PaxRangeCursor`) vs `769–1005` (`OwnedPaxCursor`)
- **Relevant Plan Requirement:** `R01`–`R03` (Spec §7.2 specifies `type LocalState: Send;`)
- **Description:**
  Erasing `LocalState` into `Box<dyn Any + Send>` forced `LocalState: Send + 'static` (which is also needed by self-contained `SqlBatchStream<'a>` owning both `StreamTxn<'a>` and `PipelineBatchIter`). While `'static` itself is a defensible design tradeoff for streaming, Component 4 responded by copy-pasting `PaxRangeCursor` into a parallel 236-line `OwnedPaxCursor` in `src/exec/mod.rs` instead of making `PaxRangeCursor<'a>` a thin borrowing wrapper over `OwnedPaxCursor`.
- **Concrete Failure Scenario:**
  Future storage-scan bug fixes (SMO fence-key validation, MVCC history retention, hint sweeping, leaf occupancy stats) applied to `PaxRangeCursor` can easily miss `OwnedPaxCursor` (or vice versa), creating subtle divergence between direct PAX scans and SQL pipeline scans.
- **Supporting Evidence:**
  `src/exec/mod.rs:769–774` explicitly states `/// Owned 'static + Send fence-key PAX cursor state... Mirrors [PaxRangeCursor]`.
- **Recommended Fix:**
  Document the `Send + 'static` refinement in Spec §7.2, and refactor `PaxRangeCursor<'a>` to delegate to `OwnedPaxCursor` internally, eliminating ~200 lines of duplicated cursor state-machine code.
- **Suggested Regression Test:**
  Existing `tests/vectorized_scan_tests.rs` and `tests/concurrency_tests.rs` cover `PaxRangeCursor`; adding a parity check ensures both APIs share one implementation.

---

### `F-018` — Downstream Streaming & DML Telemetry and `SqlBatchStream::schema()` Inconsistencies

- **Severity:** Low | **Confidence:** High
- **Origin:** Downstream Component 6 (`c11bb47`, `src/sql/{mod,planner,executor}.rs`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/sql/executor.rs:589, 595–623, 739, 854–895, 938–977`
  - `src/sql/mod.rs:76–79, 93–101, 193–200`
  - `src/sql/planner.rs:625–639, 953–988`
- **Relevant Plan Requirement:** `R15`, `R17` (Plan DD2 L14, DD6 L30)
- **Description:**
  1. **`PointGet` streaming discards stats (`executor.rs:600–622`):** `execute_plan_stream` computes `stats_val.rows_scanned = 1` via `execute_read_plan`, then discards `stats_val` and passes `AtomicExecutionStats::default()` into `SqlBatchStream` (`stream.stats().rows_scanned == 0`).
  2. **`SqlBatchStream::schema()` vs batch schema mismatch (`executor.rs:589`, `planner.rs:953–988`):** For `SELECT a FROM t1 UNION ALL SELECT b FROM t2` (or `NOT NULL` scans), `stream.schema()` reports `[Field("a", Int64, nullable: true)]`, whereas yielded `ExecBatch`es carry `[Field("a", Int64, nullable: false)]` and `[Field("b", Int64, nullable: false)]`, breaking strict Arrow IPC/Flight consumers expecting `batch.schema() == stream.schema()`.
  3. **`SqlSession::last_exec_stats()` vs `execute_stream*` & `PointUpdate`/`PointDelete`:** `execute_stream*(&self)` never updates `SqlSession::last_exec_stats()` (only `stream.stats()`), and `PointUpdate`/`PointDelete` omit `last_stats.rows_scanned = 1` unlike `PointGet`/`ScanUpdate`/`ScanDelete`.
- **Concrete Failure Scenario:**
  A caller streaming `SELECT * FROM items WHERE _row_id = 1` observes `stream.stats().rows_scanned == 0`; an Arrow Flight / IPC writer validating `batch.schema() == stream.schema()` rejects batch 1 of a `UNION ALL` stream.
- **Supporting Evidence:**
  `src/sql/executor.rs:600–622` (`stats: AtomicExecutionStats::default()` ignores `stats_val`); `src/sql/executor.rs:866, 951` (no `rows_scanned` update).
- **Recommended Fix:**
  Copy `stats_val.rows_scanned` into `SqlBatchStream`'s `AtomicExecutionStats` on `PointGet`; align batch schema to `self.schema` zero-copy in `SqlBatchStream::next_batch` (or `ConcatSource`) when `batch.batch.schema() != self.schema`; update `PointUpdate`/`PointDelete` `rows_scanned` and clarify `SqlSession::last_exec_stats()` docs.
- **Suggested Regression Test:**
  Assert `stream.stats().rows_scanned == 1` for streaming `PointGet`, and assert `eb.batch.schema() == stream.schema()` across all batches of `execute_stream("SELECT a FROM t1 UNION ALL SELECT b FROM t2")`.

---

## 5. Missing or Incomplete Functionality

| Item | At `f040a6b` | At `HEAD` (`b2225e7`) |
| :--- | :--- | :--- |
| `PipelinePlan` / `PipelineInstance` / `execute_pipeline_plan_collect` / `open_pipeline_stream` | **Missing** (checked `[x]` prematurely — `F-011`) | Present in `src/exec/pipeline/plan.rs` under renamed APIs (`RuntimeState`, `execute_pipeline_plan`, `open_pipeline_plan_stream`) |
| Proper query cancellation abort semantics (skipping `combine`/`finalize`, returning cancellation `Err`, halting scan/buffered loops) | **Missing** (`F-001`, `F-008`) | **Still missing** (`F-001`, `F-008`) |
| Complete zero-weight row elimination across all pipeline paths (`PipelineBatchIter`, `StageAsSource`, pre-`LimitOffsetOp`, pre-join) | **Missing** (`F-007`) | **Incomplete** — `run_worker` sink-entry only (`F-007`) |
| Graceful OS thread-spawn fallback / bounded concurrency / worker pool (Spec §7.1) | **Missing** (`F-004`, `F-014`) | **Still missing** (`F-004`, `F-014`) |
| Bounded-memory streaming for high-fanout join probes in `PipelineBatchIter` | **Missing** (`F-009`) | **Still missing** (`F-009`) |
| Crate-root re-export of `execute_pipeline` / `execute_pipelines` (or deliberate `pub(crate)` encapsulation) | **Incomplete** (`F-012`) | **Still incomplete** (`F-012`) |

---

## 6. Regression Risks

1. **Silent wrong-result risk on parallel shared ordered CTEs (`F-006`):** Any query with a multi-consumer CTE containing `ORDER BY` + hidden sort column or `OFFSET` can silently return scrambled rows / wrong `LIMIT` rows whenever `worker_threads > 1` and the CTE spans >1 batch (`rows > target_batch_size`). Because this depends on thread scheduling, small tests with `< 4096` rows will not catch it.
2. **Silent data corruption if external query cancellation is ever wired to `ExecContext::cancelled` (`F-001`, `F-008`):** Today `SqlSession::execute` never flips `cancelled`, so `F-001` is latent in standard `execute()`, and `SqlBatchStream::cancel()` masks `F-008` between calls. The moment timeouts, Ctrl-C interrupts (`fdb-sql`), or Flight SQL stream cancellation trigger `ExecContext::cancelled` concurrently, queries will silently return wrong aggregates, wrong `EXCEPT` outputs, or panic on uninitialized join `OnceLock`s.
3. **Process crash / OOM under adversarial or production load (`F-002`, `F-004`, `F-009`, `F-010`):** Direct `PipelineBatchIter` callers panic on retry after init errors; concurrent multi-session parallel queries or high `worker_threads` can panic on `scope.spawn` (`EAGAIN`); streaming `CROSS JOIN` / many-to-many joins materialize multi-GiB in `PipelineBatchIter.buffered` on the first pull.
4. **Future Phase 4 (`MemoryManager`) & Phase 5 (DBSP Z-sets) regressions (`F-007`, `F-009`, `F-013`, `F-017`):** Untracked `VecDeque` buffering in `PipelineBatchIter`/`StageAsSource`, late zero-weight stripping after `LimitOffsetOp`/joins, duplicated `push_stage_ops`, and duplicated `OwnedPaxCursor` will directly complicate Phase 4 memory accounting and Phase 5 weighted Z-set pipelines if not cleaned up first.

---

## 7. Test Coverage Gaps

Full matrix in [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) and root-cause analysis in `F-015`. Priority tests to add in `src/exec/pipeline/scheduler.rs`, `src/exec/pipeline/mod.rs`, and `tests/vectorized_exec_tests.rs`:

1. **Fix vacuous early-stop test (`scheduler.rs:524–569`):** Assert `total1` and `batches_processed` deterministically at `workers = 1` (exact 1 batch consumed), and at `workers = 4` over 200 paced batches (`batches_processed < 200`). Add operator-initiated and behind-multi-emit-op early-stop tests (including a misbehaving op that calls `emit` again after `Ok(false)`).
2. **Query cancellation suite (`scheduler.rs`):** Pre-cancelled and mid-run cancelled `execute_pipeline` (1 and 4 workers) on `HashAggregateSink` (ungrouped `COUNT(*)`) and `SumSink`; mid-chain cancel in `execute_pipelines`; `PipelineBatchIter` pre-cancelled, mid-stream cancelled, and cancelled while `self.buffered` is non-empty.
3. **`PipelineBatchIter` state-machine suite (`scheduler.rs`):** 1-to-N multi-emit buffering (`batches_processed` stays constant while draining `buffered`); empty emitted batch skip; operator early stop with buffered batches remaining AND with 0 batches emitted (`LIMIT 0`); post-exhaustion idempotency; error-then-repoll for `source.init_local`, `op.init_local`, `source.next_batch`, and mid-multi-emit `op.process`.
4. **Full error & panic matrix (`scheduler.rs`):** Verify `combine_calls == 0` AND `finalize_calls == 0` across single-thread and parallel errors in every lifecycle stage (`init_local`, `next_batch`, `process`, `consume`, `combine`, `finalize`), deterministic worker-0 error priority via `Barrier`, `execute_pipelines` aborting remaining stages, and worker panic setting `pipeline_stop` (via `catch_unwind`).
5. **`effective_workers`, real concurrency, & `ExecContext` unit tests (`scheduler.rs` & `mod.rs`):** Parameterized matrix for `worker_threads = 0/1/4/8`, `!sink.supports_parallel()`, `!op.supports_parallel()`, `src_par = 0/3/8`; `Barrier::new(4)` test proving 4 distinct worker `ThreadId`s, isolated non-`()` `LocalState`, and coordinator-thread `combine` before `finalize`; `ExecContext::db()`/`txn()` `None -> Err` and `.max(1)` clamps.
6. **Strengthen zero-weight & empty-batch tests (`scheduler.rs`):** Reverse `[mixed, zero]` to `[zero, mixed]` with a counting sink asserting `consume_calls == 1`; add `LimitOffsetOp` + weighted `[0, 0, 1, 0, 1]` test; add `PipelineBatchIter` zero-weight test; test source-emitted 0-row batch skipping.
7. **Cross-module integration tests (`tests/vectorized_exec_tests.rs`):** Shared ordered CTEs with hidden sort column / `OFFSET` under `worker_threads = 1` vs `4` (`target_batch_size = 32`, 300+ rows); `UNION ALL` with ops `batches_processed` parity; streaming `PointGet` `rows_scanned == 1`; streaming `UNION ALL` schema equality (`eb.batch.schema() == stream.schema()`).

---

## 8. Architectural Concerns

1. **Conflation of local early-stop and global cancellation (`F-001`):** A clean pipeline runtime must treat normal early termination (`Ok(false)` -> combine + finalize + `Ok(())`) and abort/cancellation (`ctx.is_cancelled()` -> drop local state + skip combine/finalize + `Err(Cancelled)`) as fundamentally distinct outcomes.
2. **Push-vs-pull impedance mismatch (`F-009`, `F-013`):** Bridging push-only `VectorizedOp::process` into pull iterators (`PipelineBatchIter`, `StageAsSource`) via an unbounded `VecDeque<ExecBatch>` both breaks streaming memory guarantees on amplifying joins and triggered code duplication across `scheduler.rs` and `plan.rs`. Sharing a single bounded/sub-slicing `StageStepper` (or adding resumable yield for amplifying ops) resolves both.
3. **Public vs internal API clarity (`F-005`, `F-012`):** Component 3 currently sits awkwardly halfway between a crate-internal engine (`pub(crate)`) and a public library API (`src/lib.rs` exports `Pipeline` and `ExecContext::for_test` but omits `execute_pipeline`, while exposing raw `Dyn*` downcasting traits). Deciding cleanly whether low-level pipeline traits are public or `pub(crate)` will eliminate `Option<&Database>`/`Option<&OwnedTransaction>` compromises and panicking public traits.
4. **Concurrency lifecycle vs Spec §7.1 (`F-004`, `F-014`):** Per-pipeline `std::thread::scope` works for single-session benchmarks but lacks global thread bounding across concurrent sessions and incurs repeated OS thread creation/teardown per pipeline stage. Running the caller thread inline (`workers - 1` helpers via fallible `spawn_scoped`) is an immediate win; a `Database`-owned synchronous worker pool aligns with Spec §7.1 before multi-tenant / Phase 4 workloads.
5. **Cursor duplication debt (`F-017`):** Maintaining both `PaxRangeCursor` and `OwnedPaxCursor` (~430 combined LOC in `src/exec/mod.rs`) creates long-term correctness drift risk; `PaxRangeCursor` should wrap `OwnedPaxCursor`.

---

## 9. Prioritized Remediation Plan

| Priority | Findings | Concrete Action |
| :---: | :--- | :--- |
| **P0 — Fix Immediately (Correctness & Crash Safety)** | `F-001`, `F-006`, `F-002`, `F-003` | 1. Separate `ctx.is_cancelled()` from `pipeline_stop`: return cancellation `Err` in `execute_pipeline`/`execute_pipelines` and skip `combine`/`finalize`.<br>2. Fix `src/sql/planner.rs:610–611` to preserve `ordered = true` across order-preserving `OpDesc`s (`Filter`, `Project`, `Negate`, `LimitOffset`) on shared CTEs.<br>3. Fix `PipelineBatchIter::next_batch` (and `StageAsSource`): atomic init before setting `initialized = true`, clear `buffered` and set `done = true` on any `Err`, remove `.unwrap()` panics. |
| **P1 — Fix Before Phase 4 (Safety, Streaming & Z-Set Parity)** | `F-004`, `F-007`, `F-008`, `F-010`, `F-005`, `F-015` | 4. Run 1 worker inline on caller thread + `Builder::spawn_scoped` (`workers - 1`) with graceful `EAGAIN` fallback, cap `worker_threads`, and add RAII `pipeline_stop` guard on worker panic.<br>5. Strip zero-weight rows via single-pass `into_nonzero_weights()` right after `source.next_batch_dyn` in `run_worker`, `PipelineBatchIter`, and `StageAsSource`.<br>6. Check `ctx.is_cancelled()` before `buffered.pop_front()`, inside `PipelineBatchIter`'s emit closure, and in `StageAsSource`/`PaxMorselSource`/`IndexScanSource` loops.<br>7. Gate `ExecContext::for_test` with `#[cfg(test)]` (and tighten `db`/`txn` invariants).<br>8. Land the prioritized regression test suite (Section 7) covering all P0/P1 fixes. |
| **P2 — Fix Before Phase 4 Spill/MemoryManager** | `F-009`, `F-013`, `F-012`, `F-014` | 9. Unify `push_through_ops`/`StageAsSource` into a shared `pub(crate)` helper in `scheduler.rs`, fixing `StageAsSource` `batches_processed` double-counting.<br>10. Bound `PipelineBatchIter` buffering on amplifying joins via adaptive source-batch sub-slicing or resumable probe chunks.<br>11. Reconcile `src/lib.rs` exports & make `Dyn*`/`LocalStateBox` `pub(crate)` with non-panicking downcasts.<br>12. Gate `SpoolSource::max_parallelism` on row count and make `TopKLocal` heap allocation lazy (and evaluate a `Database`-scoped worker pool per Spec §7.1). |
| **P3 — Cleanup & Documentation** | `F-011`, `F-016`, `F-017`, `F-018` | 13. Set `pipeline_stop` immediately inside `run_worker`'s sink closure, skip empty batches before `consume_dyn`, and wire `Pipeline.name` into diagnostics/Debug.<br>14. Refactor `PaxRangeCursor` to wrap `OwnedPaxCursor`.<br>15. Fix `PointGet` stream `rows_scanned`, `PointUpdate`/`PointDelete` `rows_scanned`, and `SqlBatchStream::schema()` unification on `UNION ALL`.<br>16. Sync `progress/phase3_vectorized_push_pipelines.md` §3 naming/layout with `plan.rs`. |

---

## 10. Review Coverage & Remaining Uncertainties

- **Requirements accounted for:** All 19 Component 3 requirements (`R01–R19`) from `progress/phase3_vectorized_push_pipelines.md` and `specs/vectorized_optimizer_dbsp_spine_spec.md` were traced end to end at both `f040a6b` and `HEAD` (`b2225e7`).
- **Sound subsystems independently verified (no defects found):**
  - Zero `unsafe` code across `src/exec/pipeline/*`.
  - `Ordering::Relaxed` memory ordering and happens-before synchronization across `std::thread::scope` joins and `OnceLock` publication.
  - `&OwnedTransaction` read-only immutability, MVCC snapshot consistency across parallel workers, lock-ordering safety (`smo_lock` -> `BufferPool` -> page latches), and RAII `ReadOnlyGuard` MVCC horizon cleanup on normal completion, errors, early stream drops, and panics.
  - Multi-consumer `SpoolBuffer` sharing (`Arc<SpoolBuffer>` + per-`SpoolSource` `AtomicUsize`), `RuntimeState::run_upstream` pipeline construction ordering, `PreparedStatement` multi-execution parameter isolation, and non-CTE `ORDER BY`/`TopK` ordering preservation.
  - 0-column batch support and multi-emit early-stop handling inside `push_through_ops`.
- **What could not be verified (explicitly noted):**
  1. Direct `cargo test` execution on a checked-out `f040a6b` tree (prohibited by read-only working-tree policy; verified statically via `git show f040a6b:...` and dynamically on `HEAD`, where Component 3's logic is identical except `35ca13c`'s 12-line zero-weight block).
  2. Release-mode long-running concurrency soak tests (`cargo test --locked --release --test concurrency_tests`), OS `RLIMIT_NPROC` thread-exhaustion stress tests, and multi-GB streaming memory profiling (`F-004` and `F-009` were proved via code inspection and quantitative bounds rather than live OOM/EAGAIN induction).
  3. Any external out-of-tree callers relying on `fdb::ExecContext::for_test` or `fdb::exec::pipeline::Dyn*` traits (unknown outside this repository).
