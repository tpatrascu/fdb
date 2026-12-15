# Workstream A1.1 — Remaining Implementation Plan (Steps 4–6)

**Scope:** Complete the remaining three steps of Workstream A1.1 (*Ownership and bounded execution hardening*) from [`architecture_review_plan.md`](./architecture_review_plan.md#a11), closing all remaining Tier 1 and Tier 2 findings in [`review/b5b2afc/AUDIT_REPORT.md`](../../review/b5b2afc/AUDIT_REPORT.md) and executing the full `#a11-gate` and Part VI verification and benchmark gates.

**Policy:** Do not preserve backward compatibility or keep obsolete shims/wrappers (`try_stage_into`, `unstage_for_spill`, `StageOutcome`, `attach_batch_charges`). Replace superseded interfaces directly and update all callers, tests, and docs.

---

## 0. Current Baseline in Working Tree

Steps 1–3 are **complete and verified**, and Step 4 sub-phases 4A–4D are **edited in the working tree** (pending compile/test together with 4E–4F):

| Completed / Applied | Files | Status |
|---|---|---|
| Step 1 — Probes (`CountingAlloc`/`AllocScope`, `LiveAllocReport`, `MemoryManager` wait/notify & `reservation_ops`), replayable async CDC (`F-001`, `F-002`), subscriber ring retirement (`F-017`) | `src/lib.rs`, `src/exec/spill/memory.rs`, `src/cdc/{segment,codec,reader}.rs`, `src/dbsp/view.rs`, `src/db.rs` | Verified (`cdc_tests`, Stage-3 zero-alloc, async pressure + eviction unit tests passing) |
| Step 2 — Composable `BatchOwnership` (`OwnerGroup`), transactional `StagedBatch`, single-pass `detach_rows_direct`, `BatchRowSizer`, `OpContext<'a>`, `MIN_TARGET_BATCH_BYTES = 16 KiB` (`F-014`) | `src/exec/batch.rs`, `src/exec/mod.rs`, `src/exec/spill/mod.rs`, `src/exec/pipeline/mod.rs`, `src/exec/spill/spine.rs` | Verified (`exec::batch`, `exec::spill::memory`, `exec::tests` passing) |
| Step 3 — Raw merge block owners (`F-003`), flat zero-`Vec<Vec<u8>>` key encoding + separate `OwnedEncodedKeys` across spine retry + zero-alloc singleton refusal (`F-008`), `RadixPartitionWriter` transactional `StagedBatch` (`F-012`), payload-only scan paths + admitted key slices/takes (`F-013`), OLAP read wrapper removal (`F-018`) | `src/index/key.rs`, `src/exec/spill/{merge,spine,hash_part,run_file}.rs`, `src/dbsp/view.rs`, `src/dbsp/ops/agg.rs` | Verified (`exec::spill`: 76 passed, 0 failed) |
| Step 4A–4D — Byte-bounded PAX leaf chunking (`chunk_selection_by_bytes`, `PendingLeafExtraction`), `PaxMorselSource`/`IndexScanSource`/`ValuesSource`/`SpineScanSource` byte caps; `SortLocal`/`SortShared`/`TopKSink`, `SpoolBuffer`/`CteSpoolSink`, `ResultSink`/`ResultBuffer` (`F-010`), `FilterOp`/`ProjectOp`/`NegateOp`, `WindowPartition`/`WindowSink` (`F-009`), `HashAggregateSink`/`DistinctSink` (`F-009`, `F-011`, `F-012`) | `src/page/pax_leaf.rs`, `src/exec/mod.rs`, `src/db.rs`, `src/exec/pipeline/{scan,sort,spool,window,agg}.rs` | Edited; verify together with 4E–4F |

---

## Step 4 (Remaining: 4E–4F) — Finish OLAP Joins, Streaming Queue, and Legacy Shim Removal

**Findings closed:** `F-003` (join outputs), `F-004` (derived join/queue ownership), `F-005` (`HashJoinBuildSink` / `NestedLoopJoinBuildSink` transactional staging), `F-010` (`StageStepperState`), `F-014` (byte-bounded join probes).

### 4E. `src/exec/pipeline/join.rs` — Transactional Build Staging, Derived Output Ownership, and Byte-Bounded Probes

1. **Migrate `HashJoinBuildSink` and `HashJoinState` to `Vec<StagedBatch>` (`F-005`):**
   - Replace `HashJoinBuildLocal.staged: Vec<RecordBatch>` + `reservation: MemoryReservation` with `staged: Vec<StagedBatch>`, `staged_bytes: usize`, `staged_rows: usize`, `template: MemoryReservation`.
   - Replace `HashJoinState.staged: Mutex<Vec<RecordBatch>>` + `staged_res: Mutex<Option<MemoryReservation>>` with `staged: Mutex<Vec<StagedBatch>>`.
   - In `HashJoinBuildSink::consume` (`~lines 868–941`):
     - Replace `try_stage_into` / `unstage_for_spill` with `StagedBatch::prepare(batch, &local.template, local.staged_bytes, Some(ctx.memory_manager().spill_trigger_bytes()))?`.
     - If `PrepareStage::Ready { staged, pressure }` and `pressure == MemoryPressure::Ok` and `est_ht - next_bytes <= local.template.available_bytes()`, push `staged` and update `staged_bytes`/`staged_rows`.
     - Otherwise preserve the admitted charge via `pending_batch = staged.into_charged_batch()` (or `returned` on `NeedCapacity`), spill each existing `StagedBatch` in `local.staged` dropping `existing` immediately after writing (releasing its exact per-batch reservation), then spill and drop `pending_batch`.
   - In `HashJoinBuildSink::combine` (`~lines 943–993`): move `Vec<StagedBatch>` directly into `self.state.staged` with zero pooled-reservation arithmetic; when spilling, write and drop each `StagedBatch` individually.
   - In `HashJoinBuildSink::finalize` (`~lines 995–1053`):
     - On the in-memory path, compute `raw_bytes` from `staged.iter().map(StagedBatch::reserved_bytes).sum()`, grow `ht_res` by `est_ht.saturating_sub(raw_bytes)` (while absorbing each `StagedBatch`'s reservation via `staged.absorb_into(&mut ht_res)` into `Vec<RecordBatch>` for `HashJoinTable::build`), and attach right-batch ownership via `table.attach_right_reservation(&mut ht_res)`.
     - On the spilled Grace path, write and drop each `StagedBatch` cleanly.

2. **Migrate `NestedLoopJoinBuildSink` and `NestedLoopJoinState` to `Vec<StagedBatch>` (`F-005`):**
   - Same `Vec<StagedBatch>` migration on `NestedLoopJoinBuildLocal` (`~lines 3476–3568`) and `NestedLoopJoinState` (`~lines 3420–3427`, `3570–3724`), eliminating `staged_res` and `unstage_for_spill`.
   - Change `NestedLoopJoinMode::InMemory` (`~line 3412`) to hold `batch: ExecBatch` (owning `res` via `ExecBatch::new(rb).attach_reservation(res)`) instead of raw `(RecordBatch, _reservation)`.

3. **Keep Source Owners on Every Escaping Join Output (`F-003`):**
   - Add `right_exec: ExecBatch` to `HashJoinTable` (`~line 148`) and `HashJoinTable::attach_right_reservation(&mut self, table_res: &mut MemoryReservation)`:
     - Splits `record_batch_memory_bytes(&self.right_batch)` out of `table_res` via `try_split_off(..., "hash_join_right_batch")` and attaches `Arc<MemoryReservation>` onto `self.right_exec`.
     - Call `table.attach_right_reservation(&mut res)` at all three construction sites: `HashJoinBuildSink::finalize` (`~line 1036`), `load_grace_table` (`~line 2950`), and `load_grace_block_slice` (`~line 3009`).
     - Benefit: when `HashJoinTable` drops (e.g., `GraceSkewChunk` advances or `HashJoinState` drops), hash buckets/keys free immediately while any emitted output aliasing `right_batch` retains `right_res` until dropped.
   - Add helper `finalize_derived_join_batch(rb: RecordBatch, parents: &[&ExecBatch], ctx: &ExecContext<'_>, label: &'static str) -> Result<ExecBatch>`:
     - If no parent is charged/pinned, returns `ExecBatch::new(rb)` (zero overhead on uncharged fast path).
     - Otherwise computes `uncovered = uncovered_batch_bytes(&rb, None, parents)`, reserves `uncovered` (if `> 0`), and returns `ExecBatch::from_derived(rb, None, parents, res)`.
   - Split `build_combined_batch` into:
     - `build_combined_batch_raw(&RecordBatch, &RecordBatch, &[u32], &[u32], &SchemaRef) -> Result<RecordBatch>` for non-escaping temporary residual evaluation (`Semi`/`Anti`/`Mark`/`Single` inside `SpilledSingleMatches::flush`, `JoinStreamEvaluator`, `NestedLoopJoinProbeOp`, `IndexNestedLoopJoinOp`).
     - `build_combined_batch(&ExecBatch, &ExecBatch, &[u32], &[u32], &SchemaRef, &ExecContext<'_>) -> Result<ExecBatch>` using `finalize_derived_join_batch` for all escaping `Inner`/`Cross`/`Left` outputs (and use `out.into_filtered(&mask)?` on residual filter).
   - Update `build_single_join_batch(&ExecBatch, &ExecBatch, &[Option<u32>], &SchemaRef, &ExecContext<'_>) -> Result<ExecBatch>` (`~line 5602`) to return `finalize_derived_join_batch(rb, &[left_batch, right_batch], ctx, "join_single_output")`!
   - Update ALL callers so `&ExecBatch` (not `&RecordBatch`) flows into every output builder:
     - `JoinStreamEvaluator` (`~line 4381`): store `left_batch: &'a ExecBatch`, `right_batch: &'a ExecBatch`; pass `&table.right_exec`, `&tile.batch`, `&sub_left` (`batch.slice(offset, take_l)`), and `ExecBatch::new(right).attach_reservation(gathered_memory)` in `flush_fallback_candidates` (`~line 2634`).
     - `emit_fallback_single` (`~line 2669`): pass `&tile.left.slice(start, rows)` and `&right` into `build_single_join_batch` and emit directly.
     - `SpilledSingleMatches::emit_next` (`~line 4254`): take `left: &ExecBatch`, pass `&left.slice(self.next_output, rows.len())` and `&right` into `build_single_join_batch` and emit directly (also update `step_skew_single` `~line 1906` and `probe_spilled_single` `~line 3753`).
     - `emit_unmatched_left_rows` (`~line 1105`), `emit_left_unmatched_chunks` (`~line 4690`), `emit_semi_anti_chunks` (`~line 4734` — use `left_batch.take(&idx)?`), `emit_single_chunks` (`~line 4773`), `emit_mark_exists_chunks` (`~line 4802`), `emit_mark_in_chunks` (`~line 4831`), `NestedLoopJoinProbeOp::process` (`~lines 3845–4120` — keep `sub_left: ExecBatch` and pass `&r_eb`), `emit_skew_final_block` (`~line 2130`), and `IndexNestedLoopJoinOp` (`~lines 5075–5440` — keep `sub_left: ExecBatch`).

4. **Bound Join Probe Output Chunks by Actual Row Width (`F-014` + Bounded Execution Gate):**
   - In `JoinStreamEvaluator`: add `left_sizer: BatchRowSizer<'a>`, `right_sizer: BatchRowSizer<'a>`, `byte_budget: usize` (`ctx.op_context().chunk_budget_bytes(4)`), and `cand_bytes: usize`. Flush candidates whenever `cand_l.len() >= chunk_size || cand_bytes >= byte_budget`.
   - Apply the same `cand_bytes >= byte_budget` check in `step_skew_tile` (`~line 2022`), `NestedLoopJoinProbeOp::process` spilled arm (`~line 4036`), and `IndexNestedLoopJoinOp::process` (`~line 5406`, summing `left_sizer.row_bytes(l_idx)` + compact right row bytes).
   - Bound slice lengths by `BatchRowSizer` + `byte_budget` in `emit_unmatched_left_rows`, `emit_left_unmatched_chunks`, `emit_semi_anti_chunks`, `emit_single_chunks`, `emit_mark_exists_chunks`, `emit_mark_in_chunks`, `emit_fallback_single`, and `SpilledSingleMatches::emit_next`.

### 4F. `src/exec/pipeline/scheduler.rs` (`F-010`) and Obsolete Shim Removal (`src/exec/batch.rs`)

1. **Charge `StageStepperState` Pending Input and Output Queue (`src/exec/pipeline/scheduler.rs:534–808`, `F-010`):**
   - Replace uncharged `buffered: VecDeque<ExecBatch>` with:
     - `buffered: VecDeque<StagedBatch>` + `buffered_bytes: usize`
     - `spilled_overflow: Option<SequentialSpillRuns>` (when a single amplifying step emits more batches than fit in RAM `queue_byte_cap`) + `overflow_readers: VecDeque<(Arc<RunFileReader>, usize)>` (drained in strict FIFO order after `buffered` empties, reading one block at a time via `read_batch_retained`).
     - `queue_template: Option<MemoryReservation>` (initialized from `ctx.reserve_memory("stage_stepper_queue")` on first enqueue).
   - **Charge `pending_input` BEFORE retaining it (`~lines 749–756`):**
     - When a pulled source batch is split (`self.input_chunk_rows < total` or its byte width exceeds `ctx.op_context().chunk_budget_bytes(4)`):
       - Use `BatchRowSizer::from_exec_batch(&batch)` + `chunk_budget_bytes(4)` alongside `self.input_chunk_rows` to pick `take`.
       - Stage the remainder (`batch.slice_owned(take, total - take)`) via `StagedBatch::prepare_strict` (or `StagedBatch::prepare` with spill fallback if needed — storing `pending_input: Option<(StagedBatch, usize)>` or charged `ExecBatch`) BEFORE holding it across yields!
     - On `pending_input` sub-slicing (`~lines 716–727`): advance by both `self.input_chunk_rows` AND `byte_budget` via `BatchRowSizer`; on the final slice drop the `StagedBatch` / transfer its charge cleanly (`slice_owned`).
   - **Charge every emitted batch BEFORE enqueuing (`process` `~line 775` and `flush_op` `~line 697`):**
     - Compute `queue_byte_cap = ctx.op_context().chunk_budget_bytes(4).min(ctx.memory_manager().spill_trigger_bytes() / 2).max(16 * 1024)`.
     - Helper `enqueue_output(&mut self, out: ExecBatch, ctx: &ExecContext<'_>) -> Result<()>`:
       - If `spilled_overflow` is already active (to preserve strict FIFO ordering), append `out` directly to `spilled_overflow`.
       - Else call `StagedBatch::prepare(out, &template, self.buffered_bytes, Some(queue_byte_cap))?`:
         - `Ready { staged, MemoryPressure::Ok }` -> `self.buffered_bytes += staged.reserved_bytes(); self.buffered.push_back(staged);`
         - `Ready { staged, MemoryPressure::ShouldSpill }` -> if `self.buffered.is_empty()` and single batch fits hard limit, keep it in `buffered` (so the immediate next `pop_front` returns it without an unnecessary disk round-trip!); else spill `staged.into_charged_batch()` to `spilled_overflow`.
         - `NeedCapacity { batch, .. }` -> spill `batch` to `spilled_overflow` (`SequentialSpillRuns::writer_for_batch` + `append_spool_batch`).
     - On dequeue (`~line 668`):
       - First pop from `self.buffered` (`staged.into_charged_batch()`, decrementing `self.buffered_bytes`) — transfers the exact `Arc<MemoryReservation>` to the caller!
       - Once `self.buffered` is empty, if `self.spilled_overflow` is `Some(spill)`, finish it into `self.overflow_readers` and pop/read the next block via `read_batch_retained`!
       - Only pull new input / call `flush_op` when BOTH `self.buffered` AND `self.overflow_readers` AND `self.spilled_overflow` are empty (naturally pauses streaming producers at the byte limit!).
     - On cancellation, error, `finish()`, and `Drop`: clear `buffered`, `spilled_overflow`, `overflow_readers`, and `pending_input` so all reservations and ephemeral spill files drop immediately back to 0.
     - Keep `#[cfg(test)] pub(crate) fn buffered_len(&self) -> usize` counting `self.buffered.len()` (plus spilled blocks if inspected).

2. **Delete Obsolete Staging Shims (`src/exec/batch.rs`) — right after Step 5 migrates the last `try_stage_into` in `src/dbsp/ops/window.rs`:**
   - Remove `ExecBatch::try_stage_into`, `ExecBatch::unstage_for_spill`, `StageOutcome`, and `attach_batch_charges` from `src/exec/batch.rs` (zero remaining callers across the repo).

3. **Step 4 Verification Checkpoint:**
   - `cargo test --locked --lib -- exec::pipeline exec::tests page::pax_leaf`
   - `cargo test --locked --test spill_tests`
   - Verify `sort_parallel_workers_flush_large_batches_under_tight_budget` and `all_retaining_sinks_absorb_sole_owner_charged_batches_zero_copy_without_double_count` both pass cleanly.

---

## Step 5 — Unify Bounded DBSP Evaluation and Operators

**Findings closed:** `F-004` (DBSP projection/negate/filter ownership), `F-006` (zero allocation after hard denial across 4 DBSP operators), `F-007` (bounded streaming linear + exact evaluation), `F-013` (payload-only DBSP scans), `F-015` (`Values` cardinality for `EXPLAIN DBSP`).

### 5A. `src/dbsp/ops/mod.rs` — `SpineFactory::op_context`, Bounded `PositiveWeightExpander`, and `DeltaConsolidator`

1. **`SpineFactory` + `OpContext` integration (`~lines 100–160`):**
   - Store `target_batch_bytes: usize` (default `DEFAULT_TARGET_BATCH_BYTES`, validated/clamped `>= MIN_TARGET_BATCH_BYTES`) on `SpineFactory`.
   - Add `pub(crate) fn op_context<'a>(&'a self, cancelled: &'a AtomicBool) -> OpContext<'a>` returning `OpContext::new(&self.memory, &self.spill, self.stats.as_deref(), cancelled, self.target_batch_size, self.target_batch_bytes, self.query_id)`.
   - Update `SpineFactory::exec_config(&self)` (`~line 130`) so `target_batch_bytes` respects `MIN_TARGET_BATCH_BYTES` (never setting `< 16 KiB` which would fail `ExecutionConfig::validate()`).

2. **Fix `PositiveWeightExpander` (`~lines 1182–1340`, `F-006`):**
   - Currently allocates `Vec::with_capacity(self.chunk_size.min(4096))` (`16 KiB` for `u32` indices!) BEFORE calling `chunk_res.try_grow(est)?`, and ignores exact per-row byte widths when selecting how many repeated rows fit in `max_chunk_bytes`.
   - Fix:
     - Store `sizer: BatchRowSizer` (or compute per-row payload bytes once per source row via `BatchRowSizer::from_exec_batch(&self.batch)`).
     - **Pass 1 (zero heap allocation!):** scan from `(self.row_idx, self.rem_weight)` counting `(take_count, est_payload_bytes)` up to `self.chunk_size` rows and `self.max_chunk_bytes` bytes (stopping before exceeding `max_chunk_bytes` once `take_count >= 1`).
     - **Pass 2 (pre-admit before allocating `indices`!):** compute exact `need = est_payload_bytes + take_count * size_of::<u32>() + wrapper_overhead` (with `2×` for ByteView compaction if view cols exist, or exact single-pass detached peak).
       - Call `chunk_res.try_grow(need)`:
       - On `Err(Error::MemoryLimitExceeded { .. })` when `take_count > 1`: bisect `max_take = (take_count / 2).max(1)` and recompute `need` in Pass 1 (zero allocations!).
       - **On `Err(Error::MemoryLimitExceeded { .. })` when `take_count == 1` (refused singleton): return `Err(err)` IMMEDIATELY with ZERO allocations (`alloc_count == 0`)!**
     - **Pass 3 (materialization):** allocate `Vec::with_capacity(take_count)` (exact `take_count`, NOT `4096`!), fill `indices`, advance `(self.row_idx, self.rem_weight)`, gather via `self.batch.take_detached(&idx_arr)?`, resize `chunk_res` to `exec_batch_memory_bytes(&out)`, return `out.attach_reservation(chunk_res)`.

3. **Bound `DeltaConsolidator` (`~lines 340–840`):**
   - Pass `OpContext` / check `cancelled` during wide-batch staging and flush; eliminate silent `if res.try_grow(...).is_ok()` uncharged fallthroughs where an allocation proceeds without reservation.

### 5B. `src/dbsp/circuit.rs` & `src/sql/views.rs` — Shared `eval_stateless_op`, Streaming Linear + Exact Eval, `F-013`, `F-015`

1. **Preserve `Values` Cardinality for `EXPLAIN DBSP` (`F-015`):**
   - Add `init_row_count: usize` to `CircuitOp::Values { init_batch, init_row_count, output_schema }` (`~line 761`, `2037`).
   - Initialize `init_row_count: init_batch.num_rows()` at construction (`src/dbsp/circuit.rs:2037`).
   - In `initialize_empty_state` (`~line 1466`), still consume/clear `init_batch` payload (`ExecBatch::empty(...)`) so constant rows are emitted once and memory is released, while keeping `init_row_count` intact.
   - In `explain_dbsp` (`~line 1762`), print `init_row_count` instead of `init_batch.num_rows()`.

2. **Extract Shared `eval_stateless_op` (`F-004`, `F-007`, Pillar 3):**
   - Create a single streaming stateless evaluator function/helper in `src/dbsp/circuit.rs`:
     ```rust
     fn eval_stateless_batch(
         op: &StatelessCircuitOp, // Filter | Project | Negate
         batch: ExecBatch,
         op_ctx: &OpContext<'_>,
         emit: &mut impl FnMut(ExecBatch) -> Result<()>,
     ) -> Result<()>
     ```
     - **`Filter`:** check `op_ctx.check_cancelled()?`, evaluate mask, pre-admit filtered output bytes into `filter_res` (`op_ctx.reserve_spine("dbsp_filter")`) — **propagating `Err(MemoryLimitExceeded)` instead of `let _ =`** (fixes `push_scan_batch_chunked` lines `806`!) — emit via `batch.into_filtered_with_reservation(&mask, Some(filter_res))?.compact_sparse_views()?`.
     - **`Project`:**
       - Pure `VecExpr::Column` passthrough: zero new buffers, emit `batch.into_projected(projected)` directly.
       - Computed / widening expressions (e.g., `4,096` narrow rows -> `4 KiB` string literal under `2 MiB` cap): probe 1 row if any computed `VarChar`/`VarBytes` expr exists, size `chunk_rows = (op_ctx.chunk_budget_bytes(4) / per_row_est).clamp(1, n)`, loop in bounded slices, pre-admit `proj_res = op_ctx.reserve_spine("dbsp_project")` for `per_row_est * len` (bisecting `len` on refusal, failing cleanly on refused singleton without allocating!), evaluate expressions, resize `proj_res` to `sub.uncovered_output_bytes(&projected, sub.weights.as_ref())`, and emit via `sub.into_projected_with_reservation(projected, Some(proj_res))` (moving `batch` on the final/single chunk!).
     - **`Negate`:** pre-admit `batch.num_rows() * size_of::<i64>()` in `w_res = op_ctx.reserve_spine("dbsp_negate")`, emit via `batch.negate_owned_with_reservation(Some(w_res))?`.
   - **Use `eval_stateless_batch` across ALL THREE execution paths:**
     1. **`LinearCircuitEval::eval_optimistic` (`~lines 373–585`, `F-007`):**
        - Instead of materializing one giant `ExecBatch` per operator and concatenating all `UnionAll` branches in RAM:
        - Process each input delta in bounded chunks (`BatchRowSizer` + `op_ctx.chunk_budget_bytes(4)`), streaming chunks through `Scan -> Filter -> Project -> Negate -> UnionAll` into a bounded `Vec<ExecBatch>` (or directly into ONE output `MemSpineRun` / `DeltaConsolidator` when `LinearCircuitEval` targets the output spine) with an optimistic RAM byte cap (`op_ctx.chunk_budget_bytes(2)` / `mem_budget_bytes`).
        - Track `remaining_refs` for fan-out nodes and drop intermediate chunk buffers immediately when `remaining_refs` hits 0.
        - If any step hits `MemoryLimitExceeded` or exceeds the optimistic RAM budget (e.g., wide `UnionAll` fan-out or huge projection), return `LinearEvalOutcome::NeedsExactFallback` immediately — **having never materialized more than 1–2 bounded chunks!**
     2. **`DbspCircuit::prepare_step_cancellable` (`~lines 1121–1385`) and `initialize_empty_state` (`~lines 1442–1660`):**
        - Fix `push_scan_batch_chunked` (`~line 806`) to use `eval_stateless_batch` (eliminating `let _ = filter_res.try_grow(...)`!).
        - Stream `Filter`, `Project`, `Negate`, and `UnionAll` via `eval_stateless_batch` directly into the downstream `DeltaConsolidator` using `next_payload_batch()` (NOT `next_batch()`!).
        - **Avoid unnecessary intermediate full-row consolidation:** for stateless chains feeding directly into another stateless op or `output_spine` (when `remaining_refs == 1` and the node does not require cancelling weights before a non-linear/narrowing step — note: **preserve** consolidation whenever cancelling weights could change downstream error semantics, e.g., before narrowing/division/cast `Project` or `Filter` on a Z-set with `+1/-1` rows!), stream chunks directly or collapse linear chains so a single 24 KiB row through `SELECT id, payload FROM t` avoids 3 redundant `MemSpineRun` copies (reducing the 324 KiB `13×` overhead noted in Step 1!).
        - Release `stream_deltas[src]` (`Option<SpineSnapshot>`) immediately once `remaining_refs[src] == 0`.

3. **Switch All Payload-Only Scans in `src/dbsp/circuit.rs` to `next_payload_batch()` (`F-013`):**
   - Update all 10 key-discarding scan sites: lines `1178`, `1209`, `1231`, `1254`, `1278`, `1499`, `1521`, `1544`, `1570`, `1625` (plus test line `2528` if payload-only).

### 5C. `src/dbsp/ops/{join,agg,window,distinct,topk}.rs` — Zero Allocation After Hard Rejection (`F-006`) and Payload-Only Scans (`F-013`)

1. **`src/dbsp/ops/join.rs` (`F-006`, `F-013`):**
   - **Pre-admit candidate index/weight vectors BEFORE pushing (`~lines 461–530`, `974–1006`):**
     - Replace uncharged `cand_l`/`cand_r`/`cand_w` accumulation with an admitted `cand_res` grown in chunks before `Vec::reserve_exact`, bounded by BOTH `target_batch_size` AND `op_ctx.chunk_budget_bytes(4)` using `BatchRowSizer` on `pb` and `bb` (accumulating exact `est_bytes` per pair, NOT dividing by row count!).
   - **Fix `flush_join_tile` (`~lines 604–665`) and `eval_residual_tile_matches` (`~lines 884–940`):**
     - Compute exact byte requirement for each split half from its OWN rows (`(left_sizer.row_bytes(l) + right_sizer.row_bytes(r) + 8)` summed over the slice, NOT `est_bytes.div_ceil(2)`!).
     - Remove `let _ = tile_res.try_grow(est_bytes.max(64));` (`lines 649, 931`) and any ignored `resize`!
     - **On `MemoryLimitExceeded` with `slice.len() == 1` (refused singleton): propagate `Err(err)` IMMEDIATELY with zero `take_record_batch` / `concat` / residual allocation!**
     - Pre-admit post-residual gather overlap (`taken_rb + weights`) before materializing surviving matches.
   - **Payload-only scans (`F-013`):** switch lines `496`, `997`, `1611`, `1740` from `next_batch()` to `next_payload_batch()`.

2. **`src/dbsp/ops/agg.rs` (`F-006`, `F-013`):**
   - **Fix `SpineGroupByOp::finalize_group` (`~lines 1444–1561`):**
     - Remove `let _ = state_res.try_grow(added_bytes)` (`line 1474`) and `let _ = out_res.try_grow(added_bytes)` (`line 1542`), and stop treating hard `MemoryLimitExceeded` as soft `ShouldSpill`!
     - Order of operations when pushing a state or output transition:
       1. Pre-compute exact `added_bytes` (row payload + encoded key + weight + builder overhead) BEFORE encoding/pushing into buffers.
       2. Call `res.try_grow(added_bytes)`:
          - On `Ok(MemoryPressure::Ok)`: encode & push.
          - On `Ok(MemoryPressure::ShouldSpill)`: encode & push, then flush buffer (pre-admitting Arrow conversion!).
          - On `Err(Error::MemoryLimitExceeded { .. })`:
            - If buffer is non-empty: flush buffer FIRST (releasing `res`!), then retry `res.try_grow(added_bytes)?`.
            - **If buffer is empty (singleton transition refused): propagate `Err(MemoryLimitExceeded)` IMMEDIATELY with ZERO encoding/state allocation!**
     - Pre-admit Arrow array conversion workspace in flush helpers before converting buffered rows to `RecordBatch`.
   - **Payload-only scan (`F-013`):** switch line `1570` (`iter.next_batch()?`) to `iter.next_payload_batch()?`.

3. **`src/dbsp/ops/window.rs` (`F-006`, `F-013`):**
   - **Migrate `pending_res` staging (`~line 322`)** from `compacted.try_stage_into(&mut pending_res, Some(flush_bytes_cap))?` to `StagedBatch::prepare` (unlocking removal of `try_stage_into` in `src/exec/batch.rs`!).
   - **Fix callback & `flush_pending` (`~lines 270–355`):**
     - Include `Int64Array` weight bytes (`rows * size_of::<i64>()`) in EVERY admission check (including the `NeedSpill` / `NeedCapacity` callback fallback path where weights are attached!).
     - Propagate hard `MemoryLimitExceeded` on singleton refusal instead of ignoring failed `try_grow`.
   - **Fix prefix collection (`~lines 440–468`):**
     - Remove `let _ = batch_prefix_res.try_grow(entry_bytes)` (`line 457`); flush/spill accumulated prefix batch on refusal when non-empty, or **propagate `Err(MemoryLimitExceeded)` on a refused single long partition prefix with zero allocation!**
   - **Fix prefix replay (`~lines 475–510`):**
     - Do not copy every row's prefix from `peb` before reserving; iterate `peb` rows in bounded chunks or pre-admit prefix extraction workspace using `OpContext`.
   - **Payload-only scans (`F-013`):** switch lines `214` and `481` from `next_batch()` to `next_payload_batch()`.

4. **`src/dbsp/ops/distinct.rs` & `src/dbsp/ops/topk.rs` (`F-004`, `F-006`, `F-013`):**
   - **`ops/distinct.rs`:** pre-admit gathered surviving rows & weights before materializing; pass `OpContext`.
   - **`ops/topk.rs`:**
     - Switch lines `153` and `171` (`old_iter.next_batch()?` / `new_iter.next_batch()?`) to `next_payload_batch()?` (`F-013`)!
     - Pre-admit negated weights on line `165` via `eb.negate_owned_with_reservation(Some(w_res))?` (`F-004`, preserving ownership!).

5. **Delete obsolete shims in `src/exec/batch.rs`** (`try_stage_into`, `unstage_for_spill`, `StageOutcome`, `attach_batch_charges`) now that `src/dbsp/ops/window.rs:322` is migrated.

6. **Step 5 Verification Checkpoint:**
   - `cargo test --locked --lib -- dbsp`
   - `cargo test --locked --test dbsp_circuit_tests`

---

## Step 6 — Independent Verification Probes (`F-016`), Full Gates, and Performance Comparison vs `e9749bf`

### 6A. Implement All 6 Verification Gate Probes (`architecture_review_plan.md#a11-gate` & `AUDIT_REPORT.md` §6)

Place unit-level internal probes (using `#[cfg(test)]` hooks, `AllocScope`, `inspect_live_allocations`, `total_batch_copy_count`, `scan_output_keys_built`) in dedicated `#[cfg(test)]` test modules (e.g., `src/exec/batch.rs`, `src/exec/pipeline/sort.rs`, `src/exec/spill/spine.rs`, `src/db.rs`) and end-to-end SQL/DBSP/spill probes in `tests/spill_tests.rs` and `tests/dbsp_circuit_tests.rs`.

| Probe | Concrete Test Cases & Independent Pass Conditions |
|---|---|
| **1. Allocation accounting** | Wrap each operation in `AllocScope` + call `inspect_live_allocations(&batches, &keys)` independently of `MemoryManager` counters. Verify: (a) aliased buffers deduplicated once; (b) pre-admitted slack tracked separately from live allocations; (c) **zero allocations (`alloc_count == 0`) after hard denial** in: (i) filtered DBSP join singleton tile, (ii) wide DBSP `MAX` transition, (iii) long DBSP window partition prefix, (iv) weight-2 `PositiveWeightExpander` row, (v) oversized spine singleton (`spill_oversized_batch` with `len == 1`); (d) peak live bytes `<= cap` and global + per-query `used_bytes() == 0` after cleanup. |
| **2. Ownership and handoff** | (a) Chain `slice`, `filter`, `take`, mixed `project` (shared + computed columns), `negate` (implicit -> explicit weights), and `slice(off, 0)` across fixed, Boolean, inline (`<= 12B`) and long (`> 12B`) `Utf8View`/`BinaryView`, nulls, and explicit weights — verify buffer identity (inline filter drops parent immediately; empty slice drops parent immediately; mixed project keeps only shared source group + charges computed column; outputs match eager copy). (b) Two foreign `MemoryManager`s through `StagedBatch::prepare`, `DistinctSink`, and `RadixPartitionWriter` — verify copy into destination manager (never panic / never cross-transfer) and exact cleanup on both managers. (c) Multiple `SpoolSource` readers over in-memory `SpoolBuffer` in varied drop orders (including dropping `SpoolBuffer` first). (d) Deterministic pause tests using hooks: (i) raw merge paused before gather (`set_test_before_raw_gather_hook`), (ii) held spilled `Single` join output after dropping tile/reader/build block, (iii) paused ordinary hash agg spill before conversion (`set_test_before_agg_spill_convert_hook`), (iv) failed spine sort retry with a wide zero-filled `BinaryView` row among short rows (`set_test_before_spine_spill_retry_hook`) — assert a competing `MemoryReservation::try_grow` fails while live, and cleanup returns to baseline on cancel and writer error. |
| **3. Zero-copy paths and keys** | (a) Real PAX table `ORDER BY` via `SqlSession` (`total_batch_copy_count() == 0` on staging). (b) Direct-flush of an oversized batch (`0` detaches). (c) Feed a real `SpoolSource(SpilledRuns)` into ALL 7 consumers separately — `SortSink`, `TopKSink`, `WindowSink` (full sink, not just `WindowPartition`), `HashJoinBuildSink`, `NestedLoopJoinBuildSink`, `CteSpoolSink`, `DistinctSink` — assert `0` detaches, `peak_bytes <= 1.25×` steady-state, exact rows, and `used_bytes() == 0` on drop. (d) 5 true chained `compact_runs_to_mem` compactions of the previous compaction's result — assert only 1× run footprint remains after each compaction. (e) Retain a wide sliced `OwnedEncodedKeys` from `SpineScanIter` and a partial `SpinePositiveRangeIter` after dropping payload, iterator, and run — assert `used_bytes() == keys.memory_bytes()`. (f) `reset_scan_output_keys_built()` -> run payload-only DBSP window, agg, join, topk, and view materialization scans -> assert `scan_output_keys_built() == 0`. (g) Unweighted 0-column and `NullArray` pinned/charged lifetimes. (h) `F-015`: 2-row `VALUES` view `EXPLAIN DBSP` still reports `rows=2` after `initialize_empty_state` clears payload. (i) `F-018`: short wide spill block fan-in bound comparison showing obsolete wrapper allowance removed from OLAP read headroom. |
| **4. Bounded execution** | (a) `4,096` rows × `16 KiB` strings (`64 MiB` logical) under a `2 MiB` `memory_limit_bytes` cap across: PAX scan, hash join, hash aggregate, window, and DBSP materialized view — compare exact rows and signed weights against a high-budget (`256 MiB`) reference. (b) Config validation: reject `target_batch_bytes = 16_383`, accept `16_384`. (c) Skewed rows (wide-first and narrow-first), weighted `ExecBatchCoalescer`, widening projection (`4,096` narrow rows -> `4 KiB` string literal under `2 MiB` cap in both OLAP and DBSP), `UNION ALL` fan-out. (d) Slow/paused/dropped streaming `PipelineBatchIter` mid-fan-out — assert bounded queue bytes/occupancy and zero residual charge/spill files on early drop. (e) Denied singleton under tight cap — verify `Error::MemoryLimitExceeded` and zero partial publication (watermark/snapshot unchanged). |
| **5. Async progress** | Already implemented in `src/db.rs` (`async_view_recovers_from_first_frame_lookahead_and_concat_pressure` and `view_cdc_subscriber_eviction_retires_storage_and_reservation_together`); verify it also asserts ordered deltas + final watermark against single-commit replay oracle, schema version mismatch (`ALTER TABLE ADD COLUMN`) across retry, subscriber enrollment during pressure wait, and prompt cancellation. |
| **6. Performance vs `e9749bf`** | Create a temporary clean worktree at `/tmp/fdb_e9749bf_perf` (`git worktree add --detach /tmp/fdb_e9749bf_perf e9749bf`), run an identical `--release` benchmark harness (dense PAX scan/sort, mixed projection/join/agg, spilling sort/agg/join/DBSP) measuring throughput, latency, copied bytes, live allocation peaks, reservation ops, and spill volume on both `e9749bf` and A1.1. Investigate and fix any material regression before sign-off. Remove `/tmp/fdb_e9749bf_perf` (`git worktree remove`) after recording exact numbers. |

### 6B. Documentation and Public API Check

- Inspect `tests/docs_tests.rs`, `docs/ARCHITECTURE.md`, `docs/SQL.md`, `docs/CDC.md`, `docs/STORAGE_FORMAT.md`, and `AGENTS.md`:
  - Confirm any removed public identifier is listed in `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs` (if applicable) and no stale references remain.
  - Note any public API changes (e.g., `SpineSnapshot::first_positive_under_prefix` returning `(ExecBatch, usize)`, `MIN_TARGET_BATCH_BYTES`, `OpContext`).

### 6C. Mandatory Sign-Off Commands (Part VI & `#a11-gate`)

Run all of the following on the final clean working tree and confirm zero failures:

```bash
cargo fmt --all -- --check
cargo build --locked
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
cargo test --locked --test docs_tests
cargo test --locked --test cdc_tests

# 5x parallel spill_tests + dbsp_circuit_tests
for i in $(seq 1 5); do
    cargo test --locked --test spill_tests -- --test-threads=8 || exit 1
    cargo test --locked --test dbsp_circuit_tests -- --test-threads=8 || exit 1
done

# 60-run loaded spill_tests stress gate
for i in $(seq 1 60); do
    cargo test --locked --test spill_tests -- --test-threads=8 || exit 1
done
```

Record the probe results table and `e9749bf` vs A1.1 benchmark comparison table before closing Workstream A1.1 and moving on to Workstream A3.
