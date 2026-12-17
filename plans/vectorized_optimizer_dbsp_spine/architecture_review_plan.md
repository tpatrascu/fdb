# Architecture Review & Refactoring Plan: Reliability, Semantic Parity, and Vectorized Performance

**Baseline:** `8386ae1` (`main`, post-Phase 5 remediation Part 1: `B1`–`B8a` in [`review/e2f07bf/REMEDIATION_STATE.md`](../../review/e2f07bf/REMEDIATION_STATE.md))  
**Scope:** Cross-cutting architectural redesign across `src/exec/`, `src/exec/spill/`, `src/exec/pipeline/`, `src/dbsp/`, `src/cdc/`, `src/sql/`, and `src/db.rs`  
**Target:** Eliminate the recurring architectural fault lines identified across 15 sequential audits (`review/*`), resolve the remaining Phase 5 remediation backlog (`B9`–`B21`) structurally instead of via ad-hoc per-operator workarounds, unlock sustained OLAP/HTAP/DBSP throughput, and establish a rock-solid foundation for **Phase 6** (Durable View Checkpoints & Recovery) and **Phase 7** (Recursive SQL / Band / ASOF Joins).

---

## Backward compatibility policy

**Do not preserve backward compatibility in any workstream.** Design for the current engine. Breaking changes are allowed across Rust APIs and module paths, SQL syntax and behavior, CLI flags, configuration, serialized data and on-disk formats.

- Replace obsolete interfaces directly. Update all affected repository callers, tests, tools and documentation in the same change. Remove superseded code instead of maintaining shims, aliases, forwarding wrappers or deprecation periods for older callers.
- Support one current encoding per artifact. Do not add old-format readers or writers, version-specific fallbacks, upgrade utilities or data migration paths. Remove tests and fixtures whose only purpose is cross-version compatibility.
- Keep current-format validation, crash recovery and data integrity checks. Reject unsupported durable data with a clear error before writing to it. Never silently reset or overwrite a database to make it open.

## Executive Summary

**Execution goal — maximize zero-copy Arrow and use Arrow compute kernels by default.** Across OLAP, spill, CDC and DBSP, share or transfer existing buffers, compute only changed columns and gather only at a consumer that requires it. Follow the [specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §4.4. Every workstream must identify any copy or custom kernel it adds, explain the constraint and verify the actual path.

Remediation finding `N-001` (`SortLocal::consume` double-counting spool-retained batches and forcing an unconditional `detach_staged_batch` copy on every input batch) is not an isolated bug. Reviewing the original baseline (`8386ae1`, ~130k LOC) alongside all **15 historical audits** in `review/` (`a209c47` through `e2f07bf`) reveals **six structural fault lines** that regenerate High-severity reliability bugs and performance regressions every time a new phase or operator is added:

1. **Split-brain memory accounting & Arrow 60.2.0 shared-buffer friction:** The engine mixes invisible buffer-embedded reservations (`Buffer::from_custom_allocation` in `retain_shared_batch_reservation`) with opt-in operator-local `MemoryReservation`s, with no handoff contract between them. Every retaining sink (`Sort`, `Window`, `TopK`, `HashJoin`, `NLJ`, `CteSpool`, `Distinct`, `ColumnarSpine`) either double-counts, permanently nests custom allocations (`compact_runs_to_mem`), drops charges silently (0-column / `NullArray` / `DistinctPrefixIter`), leaks uncharged windows before spilling, or pays defensive double-copies (`detach_staged_batch`).
2. **Four divergent implementations of SQL execution semantics & six key codecs:** Scalar (`src/sql/expr.rs`), RAM OLAP (`src/exec/pipeline/*.rs`), Spilled OLAP (fallback branches inside `pipeline/*.rs`), and Incremental DBSP (`src/dbsp/`) separately re-implement type inference (`CASE`/`COALESCE` first-branch bug), join key coercion/NULL gating, residual short-circuiting (`AndChain`), exact float summation, window frames, `i128`/`i256` accumulation, and key encoding (including DBSP double-encoding `VarBytes`). This pattern recurred in **10 of 15 audits**.
3. **Asymmetric, high-overhead run/merge/spine storage substrate:** `RunFileWriter`/`RunFileReader` carry three divergent block-index formats (including the `AggregateRun` wrapper); `RunFileReader::open_file` simultaneously bypasses the 64-FD cap, bypasses `MemoryManager` admission, drops `total_abs_weight` to `u128::MAX`, and drops `distinct_prefixes`; runs past the 64th FD pay `open(2)+fstat(2)+close(2)` on **every single block read**; `MergeCursor` runs 2× `interleave` + 2× forced `.gc()` per key; `DeltaConsolidator::finish` re-encodes and re-sorts already-sorted batches; and `SpineBacking::Directory` has no RAII cleanup on failure.
4. **Coarse locking, publication/frontier seams & missing cancellation:** `MaterializedView::flush_all_spines_to_disk` races with in-flight Tier-2 `prepare_exact`; `create_materialized_view` holds `commit_ddl_gate.write()` across full-table per-chunk seeding (stalling all OLTP writes and causing prefix overflow `F-010`) without revalidating captured registration/schema stamps (`F-011`); Tier-2 views serialize globally across WAL `fdatasync`; `CdcLog::recording_complete_since` is lost across reopen; `ViewCdcHub::begin_enrollment` lacks an RAII guard; and every stateful DBSP operator except `Window` hardcodes `AtomicBool::new(false)`, causing `drop_view()` / `Database::drop()` to hang until in-flight work completes.
5. **Hot-path execution & memory-churn bottlenecks:** PAX scans copy up to three times before reaching operators; `SortLocal` copies every batch unconditionally (even fresh PAX scans and direct-flush batches); `execute_pipeline` spawns fresh OS threads via `std::thread::scope` on every parallel stage; `HashAggregateSink` executes a global `MemoryManager` CAS on every batch and stores hash keys twice; and almost all OLAP/DBSP operators chunk strictly by row count (`4096`) instead of byte budgets.
6. **Extreme monolith sprawl, baseline lint/fmt debt & implementation-confirming tests:** Six files span 3,900–10,200 LOC each (`join.rs` 10.2k, `db.rs` 7.7k, `agg.rs` 7.5k, `window.rs` 6.0k, `binder.rs` 5.9k, `vec_expr.rs` 5.8k) with ~22k LOC of inline tests obscuring invariants; pre-existing `rustfmt` and Clippy warnings prevent repo-wide gating; and 13 of 15 audits flagged weak/self-referential test oracles.

### Strategic Decision: Refactor Now, Absorb `review/e2f07bf` `B9`–`B21` Cleanly

**Implementation order** — `A1 → A2 → A1.1 → A1.2 → A1.3 → V → A3 → A4 → A5 → A6`

**Next milestone — [V, vectorized execution before A3](vectorization_drift_plan.md).** Keep the A1 ownership and spill guarantees. Prove that a synchronous operator chain can delay gathering rows, that a PAX scan can skip rejected payload, and that a fixed-width join can run without key serialization. A3 builds on these paths.

A1 landed in `b5b2afc`, A2 in `e9749bf`, [A1.1](#a11) in `ff190ce` and [A1.2](#a12) in `5cb33ab`. [A1.3](architecture_review_plan_A1.3.md) closed on 2026-12-17. Use `cb99a76` including the source-read fix as the V baseline. The [closure record](architecture_review_plan_A1.3_results.md#closure) distinguishes completed checks from the partial final run. The [A1.2 deferrals](architecture_review_plan_A1.2_results.md#deferred-items) still assign async progress to A3 and paged locations and descriptor bounds to Tier 2 after A3.

| Introduced in [A1.1](#a11) | Later work that uses it |
|---|---|
| Shared stateless evaluation for bounded DBSP chunks | A3 unifies SQL semantics and snapshot initialization |
| `OpContext` with memory, spill, statistics, cancellation and batch targets | A4 completes cancellation propagation and shutdown guarantees |
| Byte-bounded execution across scans, joins, aggregates, windows and CDC | A5 optimizes copies, scheduling and throughput under the same limits |

[A1.2 — Spill progress and bounded memory admission](architecture_review_plan_A1.2.md) makes the capacity to spill part of admission. It brings aggregate pre-admission and deterministic pressure tests forward from A5 and A6 and extends A2's compact indexes to writing and reopening.

Part I records the original `8386ae1` diagnosis. [Part IV](#part-iv--complete-traceability-matrix) tracks the original backlog and the A1 audit separately.

---

## Part I — Root-Cause Diagnosis (Code & Audit Evidence)

### 1. Memory Ownership, Double-Counting & Arrow 60.2.0 Friction

Verified against `HEAD` (`8386ae1`) and `arrow-buffer`/`arrow-array`/`arrow-select` `60.2.0`:

| Defect Pattern | Exact Location(s) at `8386ae1` | Impact |
| :--- | :--- | :--- |
| **Hidden buffer-level charges (`unsafe` custom alloc)** | `src/exec/spill/run_file.rs:1888-1962` (`retain_batch_reservation`, `retain_shared_batch_reservation`) | Operators cannot inspect, unwrap, or absorb a producer's charge. Adds `512 B/col` synthetic wrapper overhead; disables `Buffer::shrink_to_fit`; hides parent slack capacity (`buffer.len()` vs inner `_buffer.capacity()`); slicing 1 row or projecting 1 column pins 100% of upstream batch + `EncodedKeys`. |
| **Silent charge drop on 0-col / `NullArray` batches** | `src/exec/spill/run_file.rs:1953-1954` | When `columns.is_empty()` and `weights.is_none()`, `reservation` is attached to nothing and drops immediately. |
| **Permanent 2× double-count + nested custom alloc** | `src/exec/spill/spine.rs:2136-2189` (`compact_runs_to_mem` -> `MemSpineRun::new_charged`) | `MergeCursor` attaches `"merge_spine_output"` to `eb.batch`. Loop charges `acc_res` simultaneously. When `batches.len() == 1`, `MemSpineRun::new_charged` wraps the already-wrapped buffers in a **second** `Buffer::from_custom_allocation` holding `"spine_l1_mem_run"`, permanently double-counting (and stacking on later compactions). |
| **N-001 class across ALL retaining sinks** | `sort.rs:1067,1734`, `spool.rs:245,425`, `join.rs:884,2202,3475`, `agg.rs:3236,3687`, `window.rs:702,741,839`, `dbsp/ops/window.rs:203` | Every sink retaining batches from `SpoolSource(SpilledRuns\|SortedMerge)`, `MergeCursor`, `RunFileReader::read_batch_retained`, or `SpineScanSource` double-counts unless it copies. `SortLocal::consume` now copies *every* batch (including uncharged PAX scans and direct-flush batches) via `detach_staged_batch` (`sort.rs:1067,1143`). |
| **`EncodedKeys` bundled onto `ExecBatch` reservation** | `merge.rs:820,1075,1186`; `dbsp/ops/join.rs:614-621` (`DistinctPrefixIter::next_prefix`) | `DistinctPrefixIter` drops `eb` while keeping `enc`, dropping `enc`'s charge while `enc` stays live. Conversely, every `(eb, _)` caller (`SpoolSource`, `SpineScanSource`, `WindowSink`, `SpineGroupByOp`, `SpineTopKOp`, `SpineWindowOp`) pays for dead `EncodedKeys` bytes until `eb` drops. |
| **Finalize-to-`SpoolBuffer` double-counting** | `sort.rs:1352,1859`, `window.rs:876,1918`, `agg.rs:3173` | Sinks hold `_output_memory` / `global_res` alive while calling `output.push_batches_checked(...)`, charging outputs twice and triggering spurious spool spills. |
| **Release-before-spill uncharged race windows** | `spool.rs:433,443`, `agg.rs:2950,3685`, `join.rs:912,3479`, `spine.rs:1231,1760,2318`, `merge.rs:1578` | Sinks call `reservation.release_all()` (or `drop(admission)`) before passing live batches to spill/concat/build; concurrent threads can claim the freed headroom and fail the live allocation. |
| **Arrow 60.2.0 slice-capacity inflation** | `memory.rs:369-387` (`get_array_memory_size` sums full parent `Buffer::capacity()` on slices); `batch.rs:684-737` (compacts only `ByteView`) | Zero-copy slices (`LimitOffsetOp`, `WindowPartition`, `SingleMem`, `PositiveWeightExpander`, `StageStepperState`) charge 100% of parent fixed/weight buffers. `logical_array_bytes` exists only as a private helper in `spine.rs:1812`. |
| **Uncharged buffers & metadata (`F-006`)** | `run_file.rs:1972-2242` (`open_file` sets `_reservation: None`); `view.rs:186,1515,1137`; `dbsp/ops/{agg,join,window}.rs`; `spool.rs:652`; `scheduler.rs:537` | Reopened `.spine` indexes/Blooms (up to 256 MiB), `ViewCdcHub` rings, async burst coalescing, Tier-1 `LinearCircuitEval`, DBSP operator staging buffers, `ResultBuffer`, and `StageStepperState` bypass `MemoryManager`. |

### 2. SQL / OLAP / Spill / DBSP Semantic Divergence & Key Fragmentation

| Divergence Area | Exact Locations at `8386ae1` | Failure Mode |
| :--- | :--- | :--- |
| **`CASE`/`COALESCE` & unary `-` type inference** | `binder.rs:394,422-442`, `ir/mod.rs:270,296-316`, `vec_expr.rs:472-482,856` | `HirExpr`/`MirExpr`/`ExprProperties` pick the *first non-`None`* branch instead of degrading mixed-family / lossy numeric branches to `None` (`Unknown`), and infer `-u64` as `UInt64` vs `VecExpr`'s `Int64`. Breaks DBSP join keys (`F-012`) and Window `expr_array_may_fail`/`eval_window_avg` (`window.rs:2139,2895`). |
| **DBSP vs OLAP join keys & residuals** | `dbsp/ops/join.rs:107-375`, `dbsp/circuit.rs:239,1929,1955` vs `pipeline/join.rs:146-558,4404`, `planner.rs:1501` | DBSP resolves join keys statically (`(None,None) -> Int64`), parses `VarChar->Timestamp` before NULL gating or checking empty opposite side, rejects `0x20` tags in `scan_dynamic_join_prefix`, omits `AndChain` short-circuiting on residuals (`F-012`, `F-013`), and runs fallible residuals before cancelling transient pairs (`F-013`). |
| **Window RAM vs Spill & float precision** | `pipeline/window.rs:324,944-1135,1559-1600,2652-3004` | Spill rejects valid frames (`UNBOUNDED PRECEDING..N PRECEDING`, `CURRENT ROW..UNBOUNDED FOLLOWING`, `RANGE CURRENT ROW..CURRENT ROW`) with synthetic `MemoryLimitExceeded` (`F-015`) and omits `Int32`/`Float32` `SUM`. Both RAM and spill use naive `f64` `+` instead of `ExactFloatSum`/`RetractableFloatSum`. |
| **6 key codecs + DBSP double-encoding** | `index/key.rs`, `spine.rs:47-151`, `join.rs:90`, `sort.rs:262`, `agg/distinct_keys.rs:272`, `dbsp/ops/{agg:723,window:110}` | `SpineGroupByOp` and `SpineWindowOp` encode keys via `encode_value_ordered`, wrap as `Value::VarBytes`, then call `encode_value_ordered` a second time (re-escaping every `0x00`). `WindowSink` discards sort keys and re-encodes twice; `HashJoin` re-encodes at every Grace depth; `SpineGroupByOp` encodes group keys `2 + #ext + #dist` times. |
| **Empty-state evaluation & per-chunk seeding (`F-010`)** | `circuit.rs:1198-1426`, `db.rs:1814-1860`, `sql/views.rs:81` | `CREATE`/`EXPLAIN` evaluate synthetic empty ungrouped `COUNT=0` (breaking `10 / COUNT(*)`), and seeding runs `seed_batch` per PAX chunk (overflowing `i64` prefix sums that cancel in `i128` over the full snapshot). |
| **3 aggregate stacks & `LIMIT 0` TopK (`F-029`)** | `pipeline/agg.rs:465`, `dbsp/ops/agg.rs:45` (208-LOC hand-rolled `I256`), `dbsp/operator.rs:253` (naive `f64`); `dbsp/ops/topk.rs:111-139` | Duplicated arithmetic (`arrow_buffer::i256` already exists in `Cargo.lock`). `SpineTopKOp` stages spine updates and evaluates fallible sort keys before checking `self.limit == 0`. |

### 3. Run / Merge / Spine Substrate Gaps

- **Three divergent block-index structures** (`run_file.rs:852-854,1747-1762,1820-1877`): `RunFileReader.index` with fences, `RunFileReader.index` with emptied `Vec`s (`seek_block` degrades to block 0 linear scan, `F-019`; `validate_block_keys` loses inter-block ordering check), and `AggregateRun` wrapping a `RunFileReader` whose `index` is empty.
- **FD cap bypass & per-block reopen cliff (`F-017`)**: `RunFileReader::open_file` (`run_file.rs:1972-2242`) and `create_file` hold unguarded `File`s forever. Conversely, managed spill files and spine run #65+ (`file: None`) call `FileIdentity::reopen` (`open(2)+fstat(2)+close(2)`) on **every single block I/O** (`run_file.rs:1512,2509`).
- **Missing persisted run metadata**: `RunFileReader::open_file` sets `total_abs_weight: None` (`abs_weight_bound() == u128::MAX`, permanently breaking optimistic bounds & triggering O(delta) `get_exact_weight` validation on every commit) and drops `distinct_prefixes` (over-sizing future Blooms).
- **Wide-weight & split-piece complexity (`F-014`, `F-020`)**: `DeltaConsolidator::push_wide_weighted_batch` (`dbsp/ops/mod.rs:197-220`) expands `|w| / i64::MAX` into physical row copies; `reduce_sorted_runs` (`merge.rs:1537`) forwards `split_overflow_pieces = false` to intermediate fan-in merges; L0→L1 RAM compaction (`spine.rs:1841`) checks adjacency only at batch boundaries; `MergeMode::ZSetConsolidate` accumulates in order-dependent `i64`.
- **Hot-path overhead & hot-prefix scans (`F-018`, `F-022`)**: `MergeCursor::seek_prefix` leaks bound charges (`merge.rs:569`); `MergeCursor` runs `gather_interleaved` **twice** per distinct key with unconditional `.gc()` and clones two `Arc`s per heap push; `DeltaConsolidator::finish` (`dbsp/ops/mod.rs:356-385`) re-encodes and re-sorts already-sorted output; `SpineOuterJoinOp`/`SpineSemiJoinOp` rescan the entire right prefix per touched key; `SpineGroupByOp` opens two fresh `MergeCursor`s per touched group for `Min`/`Max` and replays leading tombstones linearly; `get_exact_weight` performs uncached per-row disk block decodes.
- **No RAII cleanup on durable staging (`F-025`)**: `RunFileWriter::create_directory_spine` (`run_file.rs:999-1025`) creates the final path directly with `spill_file: None` and no `Drop` unlink guard.

### 4. Concurrency, Publication, CDC & Cancellation Seams

- **Flush vs. Prepare race (`view.rs:875-881` vs `1223-1250`, `F-025`)**: `flush_all_spines_to_disk` acquires only `self.circuit`, bypassing `reservations.exact_in_progress`/`in_flight` and leaving `output_snapshot` and `max_abs_weight_upper_bound` stale; an in-flight Stage-2 commit then overwrites flushed `OnDisk` runs with pre-flush `next_levels`.
- **View creation stalls all OLTP commits & skips stamp revalidation (`db.rs:1743-1860`, `F-011`, `F-027`)**: `commit_ddl_gate.write()` is held across the entire base-table scan and per-batch seeding; neither `create_materialized_view_from_graph`, `inline_async_view_scans`, nor `planner.rs:925` revalidates captured `schema_version` / `registration_id` under the DDL lock; `LIMIT 0` rewrites can drop bound dependencies before registration; `inline_async_view_scans` uses one global counter instead of true nesting depth.
- **Coarse Tier-2 locking across WAL `fdatasync`**: Global `view_fallback_lock` (`db.rs:3865`) and `ViewRegistry::inner.read()` (`view.rs:1939`) are held across Stage 1 + Stage 2 disk sync + Stage 3, serializing disjoint tables/views and blocking DDL.
- **CDC & frontier edge cases**: `CdcLogInner::recording_complete_since` (`cdc/log.rs:56`) is in-memory only (lost on reopen before first frame); `reserve_ddl_commit_ts_locked` (`db.rs:2116`) advances `published_frontier` before WAL flush & CDC append; concurrent commits racing past `prepare_append` perform segment rotation (`3-4 fsyncs` + GC) inside `commit_publish_state`; `ViewCdcHub::begin_enrollment` (`view.rs:307`) leaks `pending_enrollments` on panic; `RetiredViewResources::push` relies on `debug_assert!` for Stage-3 zero-allocation; `WalManager::read_all_frames` still `std::fs::read`s the whole WAL into RAM (`e82b170/F-043`).
- **Incomplete cancellation**: Every stateful DBSP operator except `Window` (`ops/{distinct,join,agg,topk,mod}.rs`, `spine.rs`) hardcodes `AtomicBool::new(false)`, stalling `drop_view()` and `Database::drop()`.

### 5. Monolith Sprawl & Verification Blind Spots

Twelve files account for **66,017 LOC** (>50% of `src/`): `join.rs` (10,199), `db.rs` (7,670), `agg.rs` (7,474), `window.rs` (5,982), `binder.rs` (5,932), `vec_expr.rs` (5,775), `sort.rs` (4,087), `run_file.rs` (3,906), `spine.rs` (3,036), `circuit.rs` (3,033), `merge.rs` (2,825), `scheduler.rs` (2,824) — of which ~22k LOC are inline unit tests. Across 13 of 15 audits, tests confirmed local happy paths with self-referential oracles or wrong metrics (`F-030`, `F-031`), while pre-existing `rustfmt` diffs and 24 Clippy warnings prevented clean automated repo-wide gates.

---

## Part II — Target Architecture & Core Invariants

```mermaid
flowchart TB
    subgraph Ownership["1. Unified Ownership & Memory Admission (A1 through A1.3)"]
        VIEW["V: zero-copy Arrow views + kernels\nLeaf or detached input, bounded scratch"]
        EB["Dense ExecBatch ownership\nShared allocation groups + newly owned buffers"]
        KEYS["OwnedEncodedKeys { keys, res }\nDecoupled from ExecBatch"]
        STAGE["StagedBatch\nTransfer to sink or writer with continuous admission"]
        WORK["SpillWorkspace (A1.2)\nProtected scratch and mandatory metadata through the next release"]
        MEM["MemoryManager + Byte-Budgeted Chunking\ntarget_batch_bytes | try_split_off | transfer_to | OLAP vs Spine telemetry"]
    end

    subgraph Bounded["Bounded execution (A1.1)"]
        CTX["OpContext | row and byte targets"]
        CHUNK["Admitted chunks and queues"]
        BURST["Replayable CDC bursts"]
    end

    subgraph Storage["2. Unified Run / Merge / Spine Substrate (A2, A1.2)"]
        INDEX["Bounded index construction and reopen\nStream full fences, retain budgeted anchors and locations"]
        RUN["RunFileReader + Unified RunIndex (FullFences | CompactSampled)\nPersisted abs_weight_bound & distinct_prefixes | Charged open_managed"]
        FD["Bounded LRU FdPool (shared by sealed & reopened runs)"]
        MRG["Single-Pass MergeCursor (index heap, hoisted ColumnReader, wide i128)\nDirect DeltaConsolidator::finish | Match-count & Extremum caches"]
        RAII["PendingFileGuard (temp-file + atomic rename + writer poisoning)"]
    end

    subgraph Semantics["3. Single-Source SQL / OLAP / Spill / DBSP Core (A3)"]
        TY["Unified Type Lattice (sql/types.rs)\nExact branch unification + Unary::Neg(UInt64)->Int64"]
        KC["Key semantics (exec/keys.rs)\nTyped hot paths and canonical encoders"]
        JC["Shared Join Core (exec/join_core.rs)\nComposite NULL gate + Dynamic/Timestamp coercion + AndChain"]
        WE["Unified Window & Exact Agg Core\nExactFloatSum/RetractableFloatSum + full RAM==Spill frames + arrow_buffer::i256"]
    end

    subgraph Runtime["4. Atomic Publication, Concurrency & Execution (A4–A5)"]
        PUB["ViewPublicationCoordinator\nFlush-vs-Prepare epoch | EnrollmentGuard | Static Stage-3 slots"]
        SEED["Off-Gate Two-Phase View Seeding + Stamp Revalidation\nSingle logical snapshot boundary; zero OLTP write stall"]
        LOCK["Per-Component Tier-2 Locking + Persisted CDC Arming Floor"]
        POOL["ExecThreadPool (A5)"]
    end

    VIEW -->|dense output| EB
    VIEW -->|admitted scratch| MEM
    EB --> STAGE --> MEM
    STAGE --> WORK --> MEM
    WORK --> MRG
    WORK --> INDEX --> RUN
    KEYS --> MRG
    RUN --> FD
    RUN --> MRG
    RAII --> RUN
    TY --> JC
    TY --> WE
    KC --> VIEW
    KC --> JC
    KC --> MRG
    PUB --> SEED
    PUB --> LOCK
    CTX --> CHUNK --> STAGE
    BURST --> CHUNK
    POOL --> CTX
    CTX --> MRG
    CTX --> PUB
```

### Core Architectural Invariants (Enforced by Types & Tests)

1. **Charge each live allocation once.** A shared buffer keeps its reservation until the last alias drops. Newly allocated buffers and scratch have their own coverage. Retaining sinks use a single staging API that transfers the exact admitted amount. Encoded keys and payloads have independent lifetimes.
2. **No Nested Custom Allocations:** `Buffer::from_custom_allocation` is restricted **exclusively** to `MemSpineRun::new_charged` (for zero-copy `SpineSnapshot` aliases that outlive `ExecBatch`), which unwraps any incoming `BatchOwnership::Charged` before wrapping once and tags the batch `BatchOwnership::PinnedExternal`.
3. **Continuous admission.** Staging, spill and finalization keep the payload and its reservation together. A staging refusal preserves the original input for retry. A successful handoff transfers the charge before the producer can release it. Soft pressure permits use of admitted bytes. Hard rejection permits no allocation against the refused request.
4. **Wide-Until-Boundary Z-Set Arithmetic:** Intermediate merges (`reduce_sorted_runs`, L0→L1 RAM compaction, intermediate disk levels, bilinear join products) preserve exact `i128` multiplicities without physical row expansion; `i64` narrowing occurs **exclusively** at final logical emission or checked-commit validation.
5. **One Semantic Truth Across Four Paths:** For any SQL query `Q`, `RAM OLAP(Q) == Forced-Spill OLAP(Q) == Sync DBSP(Q) == Async DBSP(Q) == ViewCDC Reconstruction(Q)` — including errors (`div-by-zero`, overflow, cast), `-0.0`/`+0.0`/`NaN`, mixed `CASE`/`COALESCE`, composite `NULL` join keys, guarded/transient residuals, all window frames, and `LIMIT 0`.
6. **Provably Allocation-Free & Contention-Bounded Stage 3:** Stage-3 publication uses statically sized pre-allocated handoff slots (no `debug_assert!`-only release fallbacks), never performs `fsync` or `unlink` under publication locks, never runs view creation scans under `commit_ddl_gate.write()`, and propagates `OpContext::cancelled` through every operator and spine loop.
7. **Spill progress under contention.** Before accepting spillable state, protect the capacity needed to release an independently owned unit even if competitors claim every remaining byte. Include input refills, conversion, writing and mandatory metadata. Keep scratch reserved through use and charge retained indexes until their last reader drops. The trigger starts spilling early. It provides no guaranteed capacity.
8. **Separate selection from retention.** Compose row mappings on borrowed input. Admit scratch, preserve the full physical owners and gather only demanded columns at a dense boundary. Page aliases stay inside the cursor. Every new operator specifies its active-row behavior and where it materializes.
9. **Share semantics across representations.** Dispatch typed kernels once per batch. Canonical encoding is a consumer requirement for specific storage, ordering and generic paths. Measure fallback, copies and encoding alongside memory and throughput. Keep error order, exact arithmetic and signed weights independent of representation.
10. **Prefer Arrow compute on existing buffers.** Verify identity, projection and contiguous slicing by backing allocation and offset. Count output allocation separately from input copies. Prefer Arrow comparison, Boolean, arithmetic, reduction and selection kernels. Justify a custom loop by semantic tests, admission constraints or measured copy and throughput evidence. Keep it columnar.

---

## Part III — Phased Refactoring Plan (A1 → A2 → A1.1 → A1.2 → A1.3 → V → A3 → A4 → A5 → A6)

Each workstream must be independently shippable and pass the [sign-off checks](#part-vi--verification-commands--milestone-sign-off) before advancing. Require clean formatting on touched files and repo-wide after A6.

---

The A1 through A1.3 sections record earlier designs. For current staging use A1.1’s composable ownership and `StagedBatch::prepare`, with A1.2 and A1.3 funding and relief. V defines the transient execution contract.

### Workstream A1: Unified `ExecBatch` Ownership, `OwnedEncodedKeys` & Zero-Copy Memory Admission

> **Original A1 design, implemented in `b5b2afc`.** [A1.1](#a11) supersedes the single-reservation representation, staging algorithm and projection rules below. The A1 verification requirements remain in force. Implementation status does not establish that these gates passed.

**Solves structurally:** `N-001` (proper zero-copy fix), `F-006`, `F-007`/`F-008` residuals, `compact_runs_to_mem` permanent 2× leak, `DistinctPrefixIter` early-drop leak, 0-column/`NullArray` silent charge drop, all 5 finalize-to-`SpoolBuffer` double-counts, and all 6 release-before-spill race windows.

#### Key Type & API Designs

1. **`BatchOwnership` on `ExecBatch` (`src/exec/batch.rs`)**:
   ```rust
   #[derive(Debug, Clone)]
   pub(crate) enum BatchOwnership {
       /// Freshly owned, uncharged buffers (PAX scan, IndexScan, Values, detached copy).
       Uncharged,
       /// Charge lives directly on ExecBatch (covers `batch` + `weights` ONLY, never EncodedKeys).
       Charged {
           reservation: Arc<MemoryReservation>,
           /// Set when produced by slice/filter/project over a larger parent allocation.
           derived: bool,
       },
       /// Charge is embedded in Arrow custom allocations (MemSpineRun zero-copy aliases).
       /// Also retains an Arc anchor so 0-column / NullArray batches never drop charges silently.
       PinnedExternal(Arc<MemoryReservation>),
   }
   ```
   - Replace internal `ExecBatch { .. }` literals with explicit constructors. Restrict field visibility so callers cannot bypass ownership checks. Update all affected call sites directly.
   - **`ExecBatch::attach_reservation(self, res: MemoryReservation) -> Self`**: wraps `res` in `BatchOwnership::Charged { reservation: Arc::new(res), derived: false }` — zero `unsafe`, zero 512 B/col synthetic overhead, works for 0-column and `NullArray` batches.
   - **`ExecBatch::stage_into(self, dst: &mut MemoryReservation) -> Result<(ExecBatch, MemoryPressure)>`**:
     - `Uncharged`: run `self.detach_if_oversized()?`, measure `bytes = exec_batch_memory_bytes(&b)`, `let pressure = dst.try_grow(bytes)?;`, return `(b, pressure)` — **zero copy** for PAX scans!
     - `Charged { reservation, derived }`:
       - Compute `logical = logical_exec_batch_bytes(&self)`.
       - If `!derived || logical.saturating_mul(2) >= reservation.reserved()`: attempt `Arc::try_unwrap(reservation)`:
         - `Ok(mut res)`: `dst.absorb(&mut res)` (**zero copy, zero global churn, zero double-count!**), return `(ExecBatch { batch, weights, ownership: Uncharged }, pressure)`.
         - `Err(shared)`: detach into right-sized owned buffers via bounded admission (`detach_into_reservation`), then drop `self` (`shared` refcount--).
       - Else (sparse derived slice/projection): detach right-sized copy into `dst` and drop `self` (releasing the oversized parent charge immediately).
     - `PinnedExternal(_)`: detach right-sized copy into `dst` and drop alias (releasing spine run refcount).
   - **Stateless op propagation** (`ExecBatch::{slice, filter, take, negate}`, `FilterOp`, `ProjectOp`, `LimitOffsetOp`, `NegateOp`):
     - `slice(off, len)`: preserves `Charged { derived: len < rows }` and `PinnedExternal`.
     - `filter(mask)`: all-true preserves ownership; empty returns `Uncharged`; partial subset preserves `Charged { derived: true }` only if any `ByteView` column shares input `data_buffers`, otherwise `Uncharged` (dropping upstream charge immediately).
     - `ProjectOp`: preserves `Charged { derived: true }` iff at least one output column reuses an input `ArrayRef` or `ByteView` data buffer; newly evaluated projections return `Uncharged`.
   - **Slice-aware accounting & right-sizing**:
     - Promote `logical_array_bytes` from `spine.rs:1812` to `src/exec/spill/memory.rs` as `pub(crate) fn logical_exec_batch_bytes(batch: &ExecBatch) -> usize`.
     - Add `ExecBatch::detach_if_oversized(self) -> Result<Self>` extending `compact_sparse_views` to also detach fixed-width / boolean / weight slices when `exec_batch_memory_bytes(&self) > logical_exec_batch_bytes(&self) * 2 && exec_batch_memory_bytes(&self) > 4096`.

2. **`OwnedEncodedKeys` (`src/cdc/codec.rs` & `src/exec/spill/merge.rs`)**:
   ```rust
   #[derive(Debug, Clone)]
   pub(crate) struct OwnedEncodedKeys {
       keys: Arc<EncodedKeys>,
       _reservation: Option<Arc<MemoryReservation>>,
   }
   ```
   - `MergeCursor` charges output `ExecBatch` and `OwnedEncodedKeys` in **independent** reservations.
   - `MergeCursor::next_payload_batch` never materializes or charges `EncodedKeys` (eliminating dead key charges across `SpoolSource`, `SpineScanSource`, `WindowSink`, `SpineGroupByOp`, `SpineTopKOp`, `SpineWindowOp`).
   - `DistinctPrefixIter` stores `OwnedEncodedKeys`, keeping its charge alive after dropping `eb`.

3. **`MemoryReservation` Atomic Handoff & Byte-Budgeted Admission (`src/exec/spill/memory.rs`, `src/exec/mod.rs`)**:
   - Add `MemoryReservation::try_split_off(&mut self, bytes: usize, label: &'static str) -> MemoryReservation` (clamps to `self.reserved`, never panics, allows relabeling).
   - Add `MemoryReservation::transfer_to(&mut self, dst: &mut MemoryReservation, bytes: usize)` (atomic move with zero global churn and exact `QueryMemoryAccount` transfer).
   - Add `MemoryReservation::try_admit(&mut self, delta: usize) -> Option<MemoryPressure>` (non-error soft check for spill-capable operators).
   - Add `ExecutionConfig::target_batch_bytes: usize` (default `4 * 1024 * 1024`, i.e., `4 MiB`, validated `>= 16 KiB`) alongside `target_batch_size: usize` (`4096`).
   - Track `spine_used_bytes: AtomicUsize` inside `MemoryManager` (via a `ReservationKind::{Olap, Spine, ViewCdc}` tag) for clear observability and optional cooperative L0/L1 spine pressure flushing under OLAP contention.

#### Concrete File Changes

- `[MODIFY]` [`src/exec/batch.rs`](../../src/exec/batch.rs): Add `BatchOwnership`, `attach_reservation`, `stage_into`, `detach_if_oversized`, ownership-preserving `slice`/`filter`/`take`/`negate`; teach `ExecBatchCoalescer` to flush on `rows >= target_batch_size || buffered_bytes >= target_batch_bytes`.
- `[MODIFY]` [`src/exec/spill/memory.rs`](../../src/exec/spill/memory.rs): Add `logical_exec_batch_bytes`, `try_split_off`, `transfer_to`, `try_admit`, `ReservationKind` telemetry.
- `[MODIFY]` [`src/exec/spill/run_file.rs`](../../src/exec/spill/run_file.rs): Replace `retain_batch_reservation` on `read_batch_retained` with `batch.attach_reservation(batch_res)` (removing `unsafe Buffer::from_custom_allocation` from the OLAP spill read path!). Restrict `retain_shared_batch_reservation` exclusively to `MemSpineRun::new_charged` (and anchor 0-col/NullArray batches via `BatchOwnership::PinnedExternal(Arc::clone(&reservation))`).
- `[MODIFY]` [`src/exec/spill/merge.rs`](../../src/exec/spill/merge.rs): Attach `batch_res` via `ExecBatch::attach_reservation` and `keys_res` via `OwnedEncodedKeys`; skip `EncodedKeys` construction on `next_payload_batch`.
- `[MODIFY]` [`src/exec/spill/spine.rs`](../../src/exec/spill/spine.rs):
  - `MemSpineRun::new_charged`: unwrap any `BatchOwnership::Charged` directly into `MemSpineRun`'s single reservation before calling `retain_shared_batch_reservation` once, and set `BatchOwnership::PinnedExternal` — permanently fixing the `compact_runs_to_mem` 2× leak.
  - Eliminate uncharged `drop(admission)` gaps in `build_mem_run`, `build_standalone_fullrow_mem_run`, `stage_unkeyed_batch`, `spill_oversized_batch`, and `merge_chunk_to_disk` using `transfer_to` / pre-admission before `detach_rows` and `encode_keys`.
- `[MODIFY]` **All retaining OLAP sinks** (`sort.rs`, `window.rs`, `spool.rs`, `join.rs`, `agg.rs`, `hash_part.rs`):
  - Remove `detach_staged_batch` from the top of `SortLocal::consume` (`sort.rs:1067`); direct-flush borrows `batch` zero-copy; staging calls `batch.stage_into(&mut self.reservation)`.
  - Route `TopKSink`, `WindowPartition`, `CteSpoolSink`, `SpoolBuffer::push_batch_checked`, `HashJoinBuildSink`, `NestedLoopJoinBuildSink`, `DistinctSink`, and `RadixPartitionWriter` through `ExecBatch::stage_into`.
  - Replace all 5 finalize-to-`SpoolBuffer` double-counts and all 6 `release_all()`-before-spill race windows with `attach_reservation(res.try_split_off(...))` atomic handoffs.
  - Charge `ResultBuffer` / `StageStepperState` bounded buffering under `ctx.reserve_memory` when non-empty.
- `[MODIFY]` **DBSP & View `F-006` admission closure** (`src/dbsp/circuit.rs`, `src/dbsp/view.rs`, `src/dbsp/ops/{mod,agg,join,window}.rs`):
  - Chunk `LinearCircuitEval` (`Scan`, `Filter`, `Project`, `UnionAll`) by byte budget and release intermediate streams as soon as `remaining_refs` hits 0; consume one-time `Values` batch instead of pinning it forever.
  - Admit `PositiveWeightExpander`, `SpineGroupByOp` staging buffers, `SpineBilinearJoinOp` tiles, `SpineWindowOp` callback outputs & prefix buffers, `ViewCdcHub` subscriber ring allocations, and `async_view_worker_loop` coalescing workspace by bytes BEFORE allocating.

#### Verification Gate (A1)
- Add a `#[cfg(test)]` counter `BATCH_DETACH_COUNT` in `src/exec/batch.rs`:
  - Plain `ORDER BY` over a PAX table: **0 detaches** in `SortLocal::consume`.
  - Direct-flush oversized batch in `SortLocal::consume`: **0 detaches**.
  - `SpoolSource(SpilledRuns)` -> `SortSink` / `TopKSink` / `WindowSink` / `HashJoinBuildSink` / `NestedLoopJoinBuildSink` / `CteSpoolSink` / `DistinctSink`: **0 detaches** and `peak_bytes <= 1.25×` batch size (zero double-counting).
  - `ColumnarSpine::compact_runs_to_mem` with single consolidated batch: assert `mgr.used_bytes() == mem_run.mem_bytes()` (no 2× leak across 5 chained compactions).
  - `DistinctPrefixIter` holding `OwnedEncodedKeys` after dropping `ExecBatch`: assert `mgr.used_bytes() == enc.memory_bytes()`.
  - 0-column unweighted `attach_reservation` and `PinnedExternal`: assert charge stays live until drop.
  - All `F-006` scenarios (wide scan, `UNION ALL` fan-out, repeated wide view row expansion, window spill callback, async burst coalescing, subscriber ring admission) stay strictly `<= memory_limit_bytes`.
  - `cargo test --locked --all-targets` + 60× loaded `spill_tests` stress loop: 0 failures.

---

### Workstream A2: Unified Run / Merge / Spine Storage Substrate & Hot-Prefix Acceleration

**Solves structurally:** `F-014`, `F-017`, `F-018`, `F-019`, `F-020`, `F-021` (spine key contract), `F-022`, `F-025` (durable writer staging), `F-026` (`ExecutionStats::spine_compactions`), `MergeCursor` 2× `interleave`+`.gc()`, `DeltaConsolidator::finish` double-sort, and Phase 6 reopen regressions.

#### Key Architectural Changes

1. **Unified `RunIndex` & Persisted Run Metadata (`src/exec/spill/run_file.rs`)**:
   - Delete `AggregateRun` (`run_file.rs:1820-1877`) and `compact_in_memory_fences` empty-`Vec` mutation. Replace with a single `RunIndex` enum inside `RunFileReader`:
     ```rust
     enum RunIndex {
         /// Full per-block min/max fences: O(log B) seek + exact block pruning.
         FullFences(Vec<BlockIndexEntry>),
         /// Compact runs (spilled DeltaConsolidator / HashAgg): 16B BlockLocations +
         /// sampled fence anchors (every K blocks, bounded by budget) so prefix seek
         /// and upper-bound block skipping still prune without O(B) full fences.
         CompactSampled {
             locs: Vec<BlockLocation>,
             stride: usize,
             anchors: Vec<(usize, Vec<u8>, Vec<u8>)>, // (block_idx, min_key, max_key)
         },
     }
     ```
     - Fixes `F-019` (compact delta runs regain seekable block pruning and upper-bound cutoff) and preserves inter-block order validation!
   - Persist `total_abs_weight: u128`, `max_key_abs_weight: u128`, `has_split_pieces: bool`, and `distinct_prefixes: u64` in the current checksummed `"FDBR"` descriptor (covered by `schema_crc32c`).
     - Reopened `.spine` files immediately restore exact `key_weight_bound()` (no `u128::MAX` cliff!) and exact `bloom_key_bound()`.
   - Add `RunFileReader::open_managed(path, memory: &Arc<MemoryManager>, fd_pool: &Arc<RunFdPool>) -> Result<Arc<Self>>` that reserves index + Bloom metadata in `MemoryManager` before decoding (closing the Phase 6 reopen memory-cap bypass!).

2. **Bounded LRU `RunFdPool` (`src/exec/spill/run_file.rs`, `src/exec/spill/manager.rs`)**:
   - Replace permanent first-come-first-served `SpineFdGuard` slots (`run_file.rs:80-116`) with a database-scoped bounded LRU FD cache (`RunFdPool`, default `64` open descriptors) shared by **all** `RunFileReader`s (`seal`, `open_path`, `open_file`, `open_managed`, `create_file`, and managed spill runs).
   - Every read checks the pool by `(run_uid, FileIdentity)` in O(1); cache hits reuse the open `Arc<File>` via lock-free `pread`; cache misses evict the LRU descriptor and reopen with `FileIdentity` verification.
   - Fixes `F-017` (public reopen can no longer bypass the FD cap) **and** eliminates the per-block `open(2)` cliff once >64 runs exist!

3. **RAII Atomic Durable Staging & Writer Poisoning (`src/exec/spill/run_file.rs`)**:
   - `RunFileWriter::create_directory_spine` creates `run_<id>.spine.tmp` guarded by a `PendingFileGuard { path, armed: bool }` that unlinks on `Drop` if not disarmed by `seal()`.
   - `seal()` syncs data (if requested), atomically `rename`s `.tmp -> run_<id>.spine`, syncs the parent directory (if `sync_data`), and disarms `PendingFileGuard` (`F-025`).
   - Add a `poisoned: bool` flag on `RunFileWriter` set on any write/I/O error so failed writers fail closed instead of appending onto torn offsets.
   - Enforce `bloom_extractor` and `sort_dirs` validation on `append_block` even when Bloom is disabled.

4. **Wide `i128` Consolidation & Strict Final-Only Narrowing (`src/exec/spill/merge.rs`, `src/exec/spill/spine.rs`, `src/dbsp/ops/mod.rs`)**:
   - Add `WideWeightedBatch { batch: ExecBatch, weights_i128: Vec<i128> }` (or `DeltaConsolidator::push_wide_batch(&mut self, batch: &RecordBatch, weights: &[i128])`) so `SpineBilinearJoinOp` and `DeltaConsolidator` consolidate `i128` products **without ever expanding `|w| / i64::MAX` physical row copies** (`F-014`).
   - Fix `reduce_sorted_runs` (`merge.rs:1537`): intermediate fan-in passes ALWAYS use `SpineConsolidate { split_overflow_pieces: true }`; only the final logical pass narrows to `i64` (`F-020`).
   - Fix checked spine preparation (`spine.rs:1525`) to validate `old_weight_i128 + delta_weight_i128` in `i128` before narrowing, and fix L0→L1 RAM compaction (`spine.rs:1841`) to detect adjacent identical keys row-by-row inside every batch (`F-020`).
   - Enforce `SpineKeySpec::SortPrefix` injectivity at construction: reject `append_row_tiebreaker == false` unless `prefix_cols` covers every payload column (`F-021`).

5. **`MergeCursor` & `DeltaConsolidator` Hot-Path Overhaul + Hot-Prefix Acceleration (`F-018`, `F-022`, `F-026`)**:
   - Fix `MergeCursor::seek_prefix` / `seek` (`merge.rs:558-577`): resize live `bound_reservation` in place (zero leak across repeated seeks, `F-018`).
   - **Single-pass `MergeCursor` gather:** Store `(run_idx, batch_handle, row_idx)` for each surviving key in the output window and run **one** `arrow_select::interleave::interleave` per output batch (eliminating the per-key 1-row `RecordBatch` materialization + 2nd `interleave` + 2× forced `.gc()`!).
   - **Zero-`Arc`-clone heap & hoisted `ColumnReader`:** Store `(run_idx: usize, row_idx: usize)` entries in an index-based min-heap comparing directly into `cursors[run_idx].current_keys` (zero `Arc::clone` per row!) and construct `Vec<ColumnReader>` once per batch instead of once per row in `encode_row_payload`.
   - **Zero-re-sort `DeltaConsolidator::finish`:** When `MergeCursor` emits already-sorted consolidated `FullRow` batches + `OwnedEncodedKeys`, assemble `MemSpineRun` / `SpineSnapshot` directly without feeding back through `ColumnarSpine::insert_delta`!
   - **Hot-prefix acceleration (`F-022`):**
     - `SpineOuterJoinOp` / `SpineSemiJoinOp` (residual-free): maintain an admitted per-key match-count `ColumnarSpine` (`join_key -> i64 count`, 1 row/key) updated incrementally in $O(|\Delta|)$ so left-only changes probe in $O(\log B)$ (1 key lookup) instead of scanning the entire right prefix!
     - `SpineGroupByOp` `Min`/`Max`: reuse one seekable `MergeCursor` across sorted touched groups (instead of instantiating 2 fresh cursors per group), and maintain a bounded per-group cached extremum / trigger prefix-local tombstone cleanup when leading cancelled entries exceed a threshold (e.g., 64 skipped keys in `first_positive_under_prefix`) so hot groups stay $O(\log B)$!
     - Batch-sort `get_exact_weight` probes (`SpineDistinctOp`, `SpineGroupByOp` DISTINCT, `validate_final_i64_weights`) into a single forward cursor sweep over sorted keys instead of uncached per-row disk block reads.
   - Wire `AtomicExecutionStats::inc_spine_compactions()` (`F-026`) through `SpineFactory`. Preserve the same counters when A1.1 introduces `OpContext`.

#### Verification Gate (A2)
- `F-014` bounded-work test: join pair with product `> 10 * i64::MAX` cancelled in the same step executes in `O(1)` intermediate rows (assert write-row counter `< 16`).
- `F-017` FD-cap test: open 128 sealed + reopened `.spine` runs under a 16-FD `RunFdPool`; assert live OS FDs `<= 16`, positive LRU cache hit rate `> 0`, and zero per-block reopen churn on active merge runs.
- `F-018` seek test: 1,000 alternating `seek_prefix` / `seek` calls under tight cap keep reservation flat.
- `F-019` compact-reader test: narrow prefix probe decodes identical bounded blocks on regular, compact, and reopened readers.
- `F-020` wide-weight test: fan-in 2 with `i64::MAX, +1, -1`; old `-1` + delta `i64::MAX, +1`; 4-insert L0→L1 RAM compaction with split pieces all match exact `i128` oracle.
- `F-022` hot-prefix benchmark test: assert decoded block count is `O(1)` (not `O(prefix_rows)`) for both hot-group `Min`/`Max` after 5,000 cancellations and residual-free `Semi`/`Anti`/`Left` join on a 10,000-row right prefix.
- `F-025` fault test: inject admission/I/O error mid-`create_directory_spine`; assert zero `.tmp` or partial `.spine` files remain in directory.
- `F-026` stats test: trigger spine compaction and assert both `DatabaseStats.spine_compactions > 0` and `ExecutionStats.spine_compactions > 0`.
- Reopen `.spine` file and assert `key_weight_bound() < u128::MAX` and `MemoryManager::used_bytes() > 0` under `open_managed`.

---

<a id="a11"></a>

### Workstream A1.1 — Ownership and bounded execution hardening

> **Implemented in `ff190ce`.** The [original steps 4E–6](architecture_review_plan_A1.1_leftovers.md) and [results](architecture_review_plan_A1.1_results.md) record the work. The design below describes that milestone. [A1.2](#a12) carries forward the outstanding verification items.

**Entry point** — A2 at `e9749bf`. Build on Arrow, `MemoryManager`, reservation transfers, separate encoded keys and the A2 run substrate. Use the [audit findings](../../review/b5b2afc/AUDIT_REPORT.md) and [mapping in Part IV](#a11-findings) to track closure.

Start with independent probes and reproduce the affected paths. Protect async progress immediately by reserving concat space before accepting another frame or processing one admitted commit at a time. Then migrate ownership, staging and bounded execution in that order. Finish the CDC migration on those primitives. Keep each change buildable and verify the A2 storage invariants.

#### 1. Composable batch ownership

- In `src/exec/batch.rs` and `src/exec/spill/memory.rs`, represent a result as the allocation groups it still references plus any new allocations it owns. Keep a single-owner fast path for dense batches. Share a group when an alias escapes and deduplicate repeated references to that group. Avoid per-row tracking. Keep the existing anchor for pinned, bufferless spine batches.
- A projection that keeps `id` and computes `price * quantity` retains the source group for `id` and admits the computed column separately. Apply the same rule to weights, negation, slice, filter, take, schema alignment and DBSP projection. Check actual view-buffer sharing. Return fresh empty arrays for empty results that release their parent.
- Keep owners with raw merge picks, scalar join output, spool readers and prefix iterators until their last use. Admit newly copied key ranges independently and skip output keys on payload-only scans. Allow a borrowed Arrow batch to escape only with its owners or as an admitted independent copy.

#### 2. Transactional staging and spill handoff

- Make `StagedBatch` own the payload and its exact admitted charges. Preparing a batch returns either a ready value or the original input with the required capacity for retry. A sink or writer consumes the ready value. Dropping it releases its resources on cancellation or error. Eliminate caller-side reconstruction from `was_charged`, reservation differences or estimated batch size.
- Transfer exclusive, dense, same-manager input without copying or changing global usage. For copies, pre-admit overlapping source, output capacity, padding and scratch. Preserve existing source coverage and reserve only the additional peak. Shrink unused capacity after successful construction. On refusal, spill existing state, split the input or return a typed error. For a foreign manager, admit an independent copy against the destination or return a typed error. Never transfer a reservation between managers.
- Migrate sort, TopK, window, CTE, spool, join builds, DISTINCT, radix partitioning, aggregate finalization and spine writers. Keep keys, group tables and pending output covered through writer completion. Preserve the A1 direct-flush borrowing path. Remove obsolete wrapper allowances from OLAP read estimates while retaining the actual cost of pinned memory runs.

#### 3. Shared execution context and bounded operators

- Introduce `OpContext<'a>` in `src/exec/spill/mod.rs` with memory, spill, stats, the caller’s cancellation signal, `target_batch_size` and `target_batch_bytes`. Pass it through the operators migrated here. A4 completes end-to-end cancellation. Keep the 4,096-row and 4 MiB defaults and reject configured byte targets below 16 KiB.
- Use one chunking policy for PAX selection and coalescing, weighted and unweighted batches, hash/NLJ/INLJ probes, expansion, bilinear joins, group flushes, window callbacks and CDC bursts. Bound input, output and scratch before materialization. Use actual row widths or conservative bounds for the next chunk, including variable-width expansion. A single row may exceed the target only if its full working set fits the hard limit. Otherwise spill where supported or return a typed error.
- Extract `eval_stateless_op` in `src/dbsp/circuit.rs` for `LinearCircuitEval`, `prepare_step_cancellable` and `initialize_empty_state`. Stream scan, filter, project and union chunks through both linear and exact evaluation. Avoid full-row consolidation where the next operator does not require it. Release fan-out inputs after their final consumer. Retain the original Values cardinality for explanation after moving its payload.
- Preserve one logical delta across chunks. Consolidate cancelling weights before narrowing, preserve error semantics and publish once per logical step. Never expose a partial step on cancellation or retry.
- Charge `ResultBuffer` and `StageStepperState` before enqueue, including pending input and flush output. Pause streaming producers at the byte limit. Spill or fail cleanly for materialization that cannot drain. Transfer or release charges on dequeue, cancellation, error and drop.

#### 4. Replayable async CDC bursts

- In `src/dbsp/view.rs` and the CDC reader, distinguish read-ahead from published progress. Reserve decoding capacity before materializing frames. Keep each pending frame with its reservation or retain a replay position protected from log reclamation. Move entries into the burst and keep commit boundaries available until publication.
- Coalesce only when schema versions, subscriber enrollment and workspace permit it. On temporary concat refusal, apply smaller admitted groups in order. If even one frame cannot currently fit, release avoidable workspace and retry with a cancellation-aware wait outside the coalescing guard. Recheck subscriber enrollment and require matching schema versions per table before regrouping on retry. Detect a permanently oversized frame and report a typed error without advancing past it. Preserve terminal handling for corruption and log gaps.
- Advance the applied timestamp and CDC watermark only through successfully published work, including valid empty commits. Release evicted subscriber queue storage and its reservation together outside the lock, even when the queue has zero entries but retains capacity.

<a id="a11-gate"></a>

#### Verification Gate (A1.1)

Run the A1 gates against production paths and retain A2’s spill and compaction coverage. Record the observed path, independent measurement and result for each case. Close all [Tier 1 findings](#a11-findings) before A3. Record an owner and follow-up milestone for each deferred Tier 2 item.

| Probe | Required evidence |
|---|---|
| Allocation accounting | Test-only instrumentation records distinct live backing allocations, capacities, scratch and copy events independently of reservation counters. Deduplicate aliases, account for pre-admitted slack separately and detect allocation after denial. Require each observed allocation to be covered exactly once, peak live execution bytes to stay within the cap and global and per-query usage to return to baseline after cleanup. |
| Ownership and handoff | Exercise mixed projections, inline and long views, weights, empty slices, two managers and multiple spool readers in varied drop orders. Pause raw gather, scalar join, failed sort and aggregate spill. Competing claims cannot reuse live bytes. Failure, cancellation and writer error release all temporary charges. |
| Zero-copy paths and keys | Exercise real PAX sort, direct flush and all seven A1 spilled-spool consumers. Require zero detaches and the A1 1.25× bound per spilled consumer. Force five successive RAM compactions, measure retained key capacity after payload drop and verify payload-only scans build no output keys. |
| Bounded execution | Run 4,096 rows of 16 KiB strings under a 2 MiB limit across scan, join, aggregate, window and DBSP. Reject 16,383-byte targets and accept 16,384. Vary skew, weight, widening projection, fan-out and slow consumers. Compare rows, signed weights and error classes with a high-budget reference. Deny a singleton separately and verify clean failure without partial publication. |
| Async progress | Deny first-frame, lookahead and concat admission separately, release pressure and send another commit. Compare with single-commit replay. Verify no loss or duplication, correct watermarks, subscriber granularity, enrollment progress and prompt cancellation. For F-017 (Tier 2), exercise first-event and full-ring eviction. |
| Performance | Compare with `e9749bf` under identical settings. Record throughput, latency, copied bytes, live allocation peaks, reservation operations and spill volume for dense, mixed and spilling workloads. Investigate regressions before sign-off. |

---

<a id="a12"></a>

### Workstream A1.2 — Spill progress and bounded memory admission

> **Closed with deferred items.** The [results](architecture_review_plan_A1.2_results.md) record the work, the verification gates and the items deferred to A1.3, A3 and Tier 2. The design below describes the full milestone.

Follow the [detailed design, implementation steps and tests](architecture_review_plan_A1.2.md). Keep A1.1 ownership and rejection guarantees. A worker that stages input must also be able to drain it. A local byte cap, a snapshot of free bytes or a wait for another worker cannot provide that guarantee.

| Step | Deliverable |
|---|---|
| A1.2.1 | Instrument admission failures and introduce a shared `SpillWorkspace`. Admit new payload, overlapping scratch and mandatory metadata together. |
| A1.2.2 | Protect sequential writes for CTEs, output spools, queue overflow and window partitions. Propagate pressure upstream before materialization. |
| A1.2.3 | Carry the reservation through sort, top-k, join builds, radix scatter and merge refills. Coordinate concurrent drains without circular waits. |
| A1.2.4 | Admit aggregate, set and DBSP state growth before mutation. Trace aggregate DISTINCT separately from set DISTINCT. |
| A1.2.5 | Bound writer and reader metadata during append, seal and reopen. Preserve exact on-disk fences, validation and prefix seek semantics. |
| A1.2.6 | Close outstanding A1.1 probes and run deterministic contention, wide-row, cleanup, stress and performance gates. |

<a id="a12-gate"></a>

#### Verification Gate (A1.2)

- Pause after admission, fill all remaining manager capacity and force a drain through an actual release. Repeat with charged, shared and fresh input, one and multiple workers, and trigger ratios `0.75` and `1.0`. Verify exact output, no uncovered allocation, cancellation and cleanup.
- Maintain the DBSP view over 4,096 rows at 1, 4 and 16 KiB under 2 MiB with the default spine budget. Compare with a 256 MiB reference. Check signed changes, bounded metadata, current-format reopen, seeks, corruption and I/O faults.
- Complete the [A1.1 evidence](#a11-gate) and [A1.2 verification matrix](architecture_review_plan_A1.2.md#verification) on the final tree, including the loaded 60-run gate and post-fix benchmarks. Record any unresolved cause explicitly.

---

### Workstream A1.3 — Funded progress and worker relief

Closed. Preserve the [drain and relief contracts](architecture_review_plan_A1.3.md) for all new operator paths. Extend the deterministic sibling-relief test to any new mandatory input refill. Check the [remaining run-read risk](architecture_review_plan_A1.3_results.md#closure) when changing join, top-k or window reads.

### Workstream V — Vectorized execution before A3

Follow the [implementation sequence and exit criteria](vectorization_drift_plan.md). See §§3.4, 4, 6–8 and 10 of the [specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) for the contract.

| Before A3 | Later expansion |
|---|---|
| Zero-copy Arrow selections and shared Arrow filter/project kernels in SQL and weighted DBSP | A3 extends exact semantics and uses the same kernel for bootstrap and residuals |
| Leaf-local safe predicates, late payload extraction, independent page release | A4 reuses projected seed scans. A5 tunes coalescing, scan choice and reductions |
| One typed Int64 RAM join and a tested Grace fallback | A3 generalizes key semantics. A5 expands fixed-width coverage and optimizes generic encoding |
| Counters and independent parity, progress and performance checks | A6 incorporates the cases into the permanent matrix |

### Workstream A3: Shared SQL, OLAP, spill and DBSP semantics

**Entry gate** — Require the [V sign-off](vectorization_drift_plan.md#v5) on top of A1.3. Apply the spill contract to bootstrap runs, shared keys and window replay, including any new frame buffers.

**Solves structurally:** `F-010`, `F-012`, `F-013`, `F-015`, `F-021` (operators), `F-027`, `F-028`, `F-029`, `F-032`, and eliminates the 4-way semantic divergence that recurred in 10 of 15 audits.

#### Key Architectural Changes

1. **Single Expression Type Lattice (`src/sql/types.rs`)**:
   - Introduce `unify_branch_types`, `infer_unary_type`, and `infer_binary_type` in `src/sql/types.rs`, called by ALL three layers (`HirExpr::inferred_type`, `MirExpr::inferred_type`, `VecExpr::analyze`):
     - `CASE` / `COALESCE`: unify all non-`None` branches with lossless rules; return `None` (`RuntimeType::Unknown` / dynamic) whenever branches span different families (e.g. `Int64` + `VarChar`) or lossy numeric pairs (`Int64` + `Float64`).
     - `UnaryOp::Neg(UInt64)` -> `Some(DataType::Int64)` identically in HIR, MIR, and `VecExpr`.
   - Make active-row evaluation part of the type and fallibility contract. Preserve scalar constants, exact child types, SQL UNKNOWN and evaluation order through selection composition. Check the locked Arrow kernels first against an independent scalar oracle, including same-type float comparisons. Reuse passing kernels in scans, expressions and DBSP. Retain typed Arrow-buffer fallbacks for uncovered semantics.
   - Update `window.rs` (`expr_array_may_fail`, `eval_window_avg`) to consult `VecExpr::runtime_type()` instead of `inferred_type()`.

2. **Key semantics, dispatch and canonical encoders (`src/exec/keys.rs`)**
   - Extend V’s strategy descriptor with operation-specific equality, coercion, NULL policy, order, partition hash and encoding capabilities. Choose matching typed or generic implementations for the entire operator at lowering or binding. Retain the typed RAM join. Keep index order, grouping, DISTINCT, join and full-row spine semantics explicit and independently tested.
   - Use shared primitives for compatible encodings. Require canonical bytes for ordered fences, persisted keys and generic consumers. Fund conversion at the boundary. Keep identical partition routing across participating paths and validate equality on collisions.
   - **Eliminate DBSP `VarBytes` double-encoding:** `SpineGroupByOp` (`ops/agg.rs:723`) and `SpineWindowOp` (`ops/window.rs:110`) encode directly into self-delimiting multi-column `SortPrefix` keys (`group_cols || row_tiebreaker`, `partition_cols || order_cols || row_tiebreaker`) instead of wrapping encoded bytes in `Value::VarBytes` and encoding a second time.
   - **Preserve keys across stages:**
     - `SortSink` -> `WindowSink`: reuse a compatible typed ordering or an already admitted encoded prefix. Check column order, types, nulls, direction and tie boundaries before reuse.
     - `SpineGroupByOp`: encode only required spine prefixes and share compatible slices with their owners across state, extremum and DISTINCT spines.

3. **Shared Join Key & Residual Engine (`[NEW] src/exec/join_core.rs`) (`F-012`, `F-013`, `F-021`)**:
   - Extract canonical join-key normalization, composite NULL gating, mixed-family / `Timestamp`-vs-`VarChar` dynamic comparison, and `VecExpr::AndChain` residual evaluation from `src/exec/pipeline/join.rs` into `src/exec/join_core.rs`.
   - Wire DBSP `Spine{Bilinear,Outer,Semi}JoinOp` (`src/dbsp/ops/join.rs`) and `src/dbsp/circuit.rs` directly onto `join_core.rs`:
     - Defer `VarChar -> Timestamp` parsing behind the composite NULL gate and skip parsing when no opposite-side comparison is needed (`F-012`).
     - Support runtime dynamic / mixed-family `CASE` keys via tagged join-key encoding (including tag `0x20` in `scan_dynamic_join_prefix`, fixing `(None, None)` and `(Timestamp, None)` gaps in `resolve_join_key_pair`, `F-012`).
     - Lower `RelNode::Join.residual` to `VecExpr::AndChain` in `src/dbsp/circuit.rs:1955` (matching `Filter`/`Scan`), and cancel identical candidate pairs across bilinear terms (`ΔA ⋈ I(B)_{t-1}` vs `(I(A)_{t-1}+ΔA) ⋈ ΔB`) **before** evaluating fallible residuals (`F-013`).
     - Force right-side fields nullable in `SpineOuterJoinOp::new`, validate `group_exprs.len() == group_types.len()` in `SpineGroupByOp::new`, and normalize input key layout in `SpineDistinctOp` (`F-021`).

4. **Unified Window Evaluator & Exact Float Summation (`src/exec/pipeline/window.rs`) (`F-015`)**:
   - Wire `ExactFloatSum` / `RetractableFloatSum` (`src/exec/pipeline/agg/exact_float_sum.rs`) into **both** RAM and spilled `WindowSink` evaluators (eliminating RAM-vs-spill float precision drift and matching `HashAggregate` and DBSP `SpineGroupByOp`).
   - Complete `StreamingWinState` (`window.rs:1559-1600`) to support **every** valid SQL window frame without synthetic `MemoryLimitExceeded` fallback (`F-015`):
     - `ROWS BETWEEN UNBOUNDED PRECEDING AND N PRECEDING/FOLLOWING`: delayed-prefix ring buffer of length `N`.
     - `ROWS/RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING` (and `N PRECEDING/FOLLOWING .. UNBOUNDED FOLLOWING`): two-pass partition-total subtraction for retractable aggregates (`COUNT`, `SUM`, `AVG`) and reverse-order suffix sweep over the spilled partition for non-retractable aggregates (`MIN`, `MAX`, `LAST_VALUE`).
     - `RANGE BETWEEN CURRENT ROW AND CURRENT ROW`: peer-group accumulator over the existing peer boundary stream.
     - Add `Int32` and `Float32` support to `StreamAggAcc::new` (matching RAM `eval_window_sum`) and fix `build_partial_agg_schema` (`agg.rs:1273`) for `Int32`/`Float32`.

5. **Unified Aggregate Arithmetic, Structural `EXPLAIN DBSP`, Single-Snapshot Seeding & SQL DDL Hygiene (`F-010`, `F-027`, `F-028`, `F-029`, `F-032`)**:
   - Replace hand-rolled 208-LOC `I256` (`src/dbsp/ops/agg.rs:45-253`) with `arrow_buffer::i256`.
   - Use V’s shared kernels in `eval_stateless_batch` and `eval_stateless_op_snapshot`. Verify identical rows and error classes across linear, exact and initialization paths.
   - **Structural `EXPLAIN DBSP` & Single-Boundary Seeding (`F-010`)**:
     - `EXPLAIN DBSP` compiles and inspects the circuit DAG structurally without running `initialize_empty_state` over synthetic zero counts.
     - Collect the union of needed columns per source across consumers, preserve an explicit original-to-projected slot map for each scan and adapt full-width CDC input to the same schema. View creation stages projected snapshot batches into bounded (spillable) input runs and executes **one** logical `bootstrap_from_snapshot` step over the complete snapshot (with `i128` accumulation finalized once at the snapshot boundary), avoiding both artificial `10 / COUNT(*)` errors and per-batch `i64` prefix overflows!
   - Short-circuit `SpineTopKOp::prepare_step` when `self.limit == 0` **before** key encoding or spine staging (`F-029`).
   - Update `IncrementalGroupBy` (`src/dbsp/operator.rs`) to use `RetractableFloatSum` for exact float semantics.
   - **SQL Binder & Dependency Hygiene (`F-027`, `F-028`, `F-032`)**:
     - Tokenize and slice the **same** SQL input string for `CREATE MATERIALIZED VIEW`; stop `REFRESH` prefix scanning at `;` (`F-032`); extract rebindable query text cleanly across all accepted header forms including column-name lists (`F-028`).
     - Preserve bound table/view dependency sets `(TableId, schema_version)` and `(ViewId, registration_id)` on `BoundViewPlan` **before** optimizer rewrites (so `LIMIT 0` pruning can never erase DDL dependencies or bypass `Sync`-over-`Async` validation, `F-027`).
     - Classify numeric `RANGE` frame bounds as `Error::ViewNotIncremental` at the DBSP validation boundary (`F-027`).
     - Track actual recursion stack depth (and memoize shared `ViewScan` expansions) in `inline_async_view_scans` instead of counting total expansions against `128` (`F-027`).

#### Verification Gate (A3)
- Repeat V’s selection, typed/generic key, alias and forced-spill tests. Verify cancelled pairs never evaluate guarded residuals. Compare seed, live and replay for multiple projections of the same table, including an empty projection.
- Complete the [deferred async progress gate](architecture_review_plan_A1.2_results.md#deferred-items) for first frame, lookahead, concat refusal and subscriber changes. Verify watermark and publication boundaries on retry.
- Differential tests for `F-010` (`10 / COUNT(*)` on populated table; `SUM` with overflowing prefix and representable total across multiple PAX leaves).
- Differential tests for `F-012` / `F-013` (composite NULL + invalid timestamp, empty opposite input, mixed numeric/text `CASE` keys, `AndChain`-guarded div-by-zero residual, simultaneous left insert + right delete transient pair).
- Forced-RAM vs forced-spill vs DBSP differential tests for `F-015` covering ALL window frames (`UNBOUNDED PRECEDING..1 PRECEDING`, `CURRENT ROW..UNBOUNDED FOLLOWING`, `RANGE CURRENT ROW..CURRENT ROW`, `Int32`/`Float32`/`Float64` compensated sums, mixed `CASE` expressions).
- `F-021`, `F-027`, `F-028`, `F-029`, `F-032` targeted regression tests (leading whitespace/comments/Unicode/column-list `CREATE MATERIALIZED VIEW`, semicolon inside `REFRESH`, `LIMIT 0` dependency preservation & TopK short-circuit, wide 200-scan shallow async inline graph, numeric `RANGE` returning `ViewNotIncremental`).

---

### Workstream A4: Atomic Publication, Off-Gate Seeding, Per-Component Locking, CDC Durability & Cancellation

**Solves structurally:** `F-011`, `F-025` (view flush coordination), `F-034`, `e82b170/F-043` (streaming WAL recovery), `recording_complete_since` reopen gap, `begin_enrollment` panic leak, `reserve_ddl_commit_ts_locked` premature frontier, Stage-3 release-mode zero-alloc proof, OLTP write stalls during view creation, coarse global Tier-2 serialization, and incomplete DBSP cancellation.

#### Key Architectural Changes

1. **Coordinated `MaterializedView` Publication & Flush Protocol (`src/dbsp/view.rs`)**:
   - **Serialize `flush_all_spines_to_disk` against commits (`F-025`):** Add a `flush_lock` / epoch protocol inside `MaterializedView::reservations`: `flush_all_spines_to_disk` drains `in_flight` and waits while `exact_in_progress` is set (marking `flush_in_progress = true` so concurrent Tier-1 writers take exact fallback rather than racing), flushes spines under `self.circuit`, **republishes `self.output_snapshot`** (releasing pre-flush `MemSpineRun` reservations!), recomputes `max_abs_weight_upper_bound`, and clears `flush_in_progress`.
   - **RAII `EnrollmentGuard` (`view.rs:307`):** `ViewCdcHub::begin_enrollment` returns `EnrollmentGuard<'a>` whose `Drop` decrements `pending_enrollments` and notifies `cv` if `subscribe()` was never called (panic/early-return safe).
   - **Statically Proven Stage-3 Zero-Allocation (`view.rs:535`, `circuit.rs:700`):** Replace `Vec` + `debug_assert!` in `RetiredViewResources` / `RetiredCircuitResources` with fixed-size pre-allocated boxed slices (`Box<[Option<RetiredSpineResources>]>` with explicit write cursor) so release builds can **never** allocate in Stage 3.
   - Reject duplicate `ViewId` in `ViewRegistry::register` before mutating either map (`F-034`).

2. **Off-Gate Two-Phase View Seeding & Strict Stamp Revalidation (`src/db.rs`, `src/sql/planner.rs`)**:
   - **Revalidate all bound stamps under `commit_ddl_gate.write()` (`F-011`):** Both `create_materialized_view_from_graph` and `inline_async_view_scans` verify every `RelNode::Scan` (`table_id`, `schema_version`) and every `RelNode::ViewScan` (`view_name`, `registration_id`) under the DDL guard, returning a stale-registration error if any source was altered or dropped+recreated since binding. Propagate `registration_id` validation into `src/sql/planner.rs:925` as well.
   - **Two-Phase Non-Blocking View Seeding (eliminates OLTP stalls!):**
     1. *Phase A (brief `commit_ddl_gate.write()`):* Validate stamps, reserve `view_id`, arm delta recording (`arm_delta_recording()`), capture `seed_ts = latest_commit_ts()`, pin MVCC history (`txn_mgr.retain_history(seed_ts)`), and pin a temporary `CdcLog` watermark at `seed_ts` (cleaned up via RAII guard on failure). **Release `commit_ddl_gate.write()` immediately.**
     2. *Phase B (unlocked, OLTP runs at full speed!):* Use A3’s projected source maps and V’s page release rules at `seed_ts` to scan into bounded dense spillable staging and run single-boundary `bootstrap_from_snapshot` (`F-010`). For `Sync` views, catch up committed CDC deltas `(seed_ts, cur_ts]` iteratively outside the DDL lock until the remaining tail is tiny (e.g., `<= 16` commits).
     3. *Phase C (brief `commit_ddl_gate.write()`):* Re-check name collision & dependency stamps (aborting cleanly if a source table/view was dropped/altered during Phase B), apply the tiny final CDC tail `(cur_ts, latest_ts]` for `Sync` views (or start async worker at `seed_ts + 1` for `Async`), and register the view atomically.

3. **Per-Component Tier-2 Serialization (`src/db.rs`, `src/dbsp/view.rs`)**:
   - Replace the single global `view_fallback_lock` + holding `ViewRegistry::inner.read()` across WAL `fdatasync` with a lightweight `ViewFallbackCoordinator`:
     - Under a brief `ViewRegistry::inner.read()`, collect the topological closure of affected `Arc<MaterializedView>` handles for the transaction's touched tables and drop `ViewRegistry::inner.read()` immediately.
     - Acquire per-view fallback locks in canonical ascending `ViewId` order (strictly acyclic!). Commits touching disjoint views/tables now prepare and `fdatasync` completely in parallel, and DDL on unrelated views is never blocked behind WAL sync.
   - Fix `reserve_ddl_commit_ts_locked` (`db.rs:2116`): advance `published_frontier` **after** WAL flush and `append_ddl_cdc_frame` (not before!).

4. **CDC Reopen Durability, Stage-3 Rotation Isolation & Streaming WAL Recovery (`src/cdc/`, `src/wal/`)**:
   - Persist `recording_complete_since: Option<u64>` in `CdcManifest` (`src/cdc/manifest.rs`) so reopening before the first frame preserves the `F-003` arming floor across crashes/restarts.
   - Fail `Database::create_cdc_slot` upfront when `from_commit_ts < latest_commit_ts` and CDC was unarmed over that range.
   - Serialize CDC segment pre-rotation (`prepare_append`) under a dedicated `cdc.rotate_lock` **before** Stage 3 (`commit_publish_state`) so concurrent writers racing at the segment boundary never execute `3–4 fsyncs` + GC inside the global Stage-3 sequencer.
   - Resolve deferred **`e82b170/F-043`**: replace `std::fs::read` in `WalManager::read_all_frames` (`src/wal/manager.rs`, `src/wal/recovery.rs`) with a streaming buffered frame reader (`WalFrameIter` using a reusable bounded `BufReader` / chunk buffer) so large WAL files never spike recovery RAM.

5. **End-to-End `OpContext` & Cooperative Cancellation (`src/exec/spill/mod.rs`, `src/dbsp/`)**:
   - Use the A1.1 `OpContext` to propagate the owning operation’s cancellation signal through the remaining execution paths.
   - Thread `OpContext` through `ColumnarSpine`, `MergeCursor`, `DeltaConsolidator`, and **every** DBSP operator (`SpineDistinctOp`, `Spine*JoinOp`, `SpineGroupByOp`, `SpineWindowOp`, `SpineTopKOp`), deleting all 14+ hardcoded `AtomicBool::new(false)` sites.
   - Check `ctx.is_cancelled()` at every batch/prefix/block boundary so `drop_view()` and `Database::drop()` cancel in-flight joins, aggregations, compactions, TopK, and window replays promptly.

#### Verification Gate (A4)
- Cancel during a split leaf, selection evaluation and dense handoff. Verify page references, scratch, history and CDC pins are released, with no partial state or watermark movement. Verify that publication never gathers, encodes or allocates.
- `F-011` race test: bind a view query, swap an identically-typed upstream view/table before `create_materialized_view_from_graph` acquires `commit_ddl_gate.write()`; assert stale-registration error for both `Sync` and `Async`.
- Off-gate seeding concurrency test: start creating a view over 50k rows while an OLTP writer thread commits transactions continuously; verify OLTP commits proceed concurrently *during* seeding and final view rows equal SQL oracle after seeding finishes.
- `F-025` flush concurrency test: pause a Tier-2 commit in WAL sync, invoke `flush_all_spines_to_disk`, resume commit; assert no flushed runs are lost, old `MemSpineRun` reservations drop immediately after flush, and committed view matches SQL.
- CDC reopen floor test: arm async view/slot at `seed_ts`, commit empty txn, reopen DB, commit real row -> verify zero false `CdcSlotExpired`.
- Cancellation test: pause each stateful DBSP operator (`Join`, `GroupBy`, `Distinct`, `TopK`, `Window`, `Spine` compaction) via test hook, call `drop_view()`, assert `drop_view()` returns promptly without completing the step or publishing.
- Streaming WAL recovery test: recover a multi-megabyte WAL without reading the entire file into a single `Vec<u8>`.
- `cargo test --locked --release --test concurrency_tests` clean across 5× repeat loop.

---

### Workstream A5: Expand vectorized execution and tune the runtime

**Goal:** Remove the remaining structural CPU, copy, synchronization, and thread-spawning bottlenecks once ownership and bounded execution (A1 through A1.3 and V), storage (`A2`), semantics (`A3`), and concurrency (`A4`) are clean.

#### Concrete Changes

1. **Synchronous Database-Owned Worker Thread Pool (`src/exec/pipeline/scheduler.rs`, `src/db.rs`)**:
   - Replace per-stage `std::thread::scope` OS thread creation (`scheduler.rs:384-399`) with a lightweight, 100% synchronous, zero-`tokio` `ExecThreadPool` stored on `Database` (lazy-spawned on first parallel stage up to `ExecutionConfig::worker_threads`, parking idle workers on a `Condvar`, joining cleanly on `Database::drop`).
   - Uses scoped work submission (mutex + condvar + panic propagation matching current `execute_pipeline` semantics) so multi-stage OLAP queries incur zero OS thread-creation overhead while keeping `worker_threads == 1` / single-morsel inline execution untouched.

2. **Eliminate Redundant Copies & Allocations in Hot Paths**:
   - **PAX scan and coalescing** — Benchmark direct append of selected rows into admitted owned output. Remove a copy only after proving that no coalescer tail, full-batch fast path, view buffer or validity bitmap pins a mutable page. Preserve uncoalesced detachment. Compare mixed-overflow descriptor work with a checked per-column scan before the format decision in Part V.
   - **Selection-aware consumers** — Extend V’s synchronous chains to aggregate updates and join probes that can borrow Arrow input without retaining it. Prove a filtered COUNT scans a bitmap without gathering payload. Reuse contiguous winners during merge and validate immutable buffer sharing on run and CDC reads. Keep one admitted decode where the layout requires conversion.
   - **`TopKSink::gather_entries_into_batch` (`src/exec/pipeline/sort.rs:1553-1608`):** Use `arrow_select::interleave::interleave` over the surviving `(batch_idx, row_idx)` entries directly instead of concatenating ALL staged batches (including evicted rows!) and then calling `take`.
   - **`HashAggregateSink` & `DistinctSink` (`src/exec/pipeline/agg.rs`):**
     - Expand V’s typed dispatch to single Int32, Int64 and UInt64 groups, DISTINCT and joins. Measure direct indexing only for bounded dense domains with admitted capacity. For generic keys, replace duplicate owned bytes with a single admitted arena and checked offsets.
     - Use Arrow validity and aggregate kernels for ungrouped COUNT and MIN/MAX where equivalent. Use checked wide partials for integer SUM and exact float state. Compare selected and dense input, including a fused leaf partial when legal. Require parity before enabling SIMD.
     - Tune the size of the aggregate growth reservations introduced in A1.2. Return optional excess under pressure while retaining the workspace needed to drain.
   - **`ColumnarSpine::write_single_mem_run_to_disk` (`src/exec/spill/spine.rs:2019-2055`):** Encode slice `[off..off+len]` directly into `ColumnarBlock` bytes without calling `compact_sparse_views()` on a throwaway slice that is dropped two lines later.
   - **`SpineGroupByOp` (`src/dbsp/ops/agg.rs`):** Construct throwaway `temp_sort_spine` with `enable_bloom = false` (saving pointless Bloom hashing/allocation on a linear-scan sort), and write `state_delta` directly in `SortPrefix` order (eliminating the `FullRow` `DeltaConsolidator` -> `SortPrefix` re-encode round trip).
   - **`HashJoin` Grace repartition (`src/exec/pipeline/join.rs`):** Reuse canonical keys when already needed and compatible with the run descriptor. For fixed-width keys, benchmark typed repartitioning directly from payload. Never force encoding at RAM build time to anticipate a possible spill.

3. **Tune the A1.1 batch targets**
   - Benchmark the shared chunker on narrow and skewed wide rows. Tune estimates and reuse admitted scratch while preserving A1.1 hard limits, A1.2 spill progress, cancellation points and ordered output. Re-run both wide-column and contention gates after tuning.

4. **Pruning and scan selection**
   - In `sql/opt/{stats,access_path}.rs`, compare projected PAX scan cost with index traversal, visibility rechecks and row fetches using selectivity and NDV estimates. Explain choices and retain a deterministic fallback when statistics are absent or stale.
   - Replace all-column `ScanUpdate` and `ScanDelete` input in `sql/planner.rs` and `sql/executor.rs` with mapped projections. Include RowId, predicates, assignments and RETURNING dependencies. Preserve old and new row images for indexes, constraints and CDC through the mutation path. Preserve conflict handling and mutation order.

#### Verification Gate (A5)
- For each new specialization compare with the equivalent Arrow kernel where available. Repeat V’s buffer identity, dispatch, copy and performance checks. Exercise low and high selectivity, stale estimates, nullable keys, extreme domains, grouped skew, DML RETURNING and CDC reconstruction. Record the PAX metadata decision before freezing the format.
- Run `cargo run --release --bin pax-bench` before and after `A1`–`A5` and record throughput/latency deltas (point reads, scans, `ORDER BY`, `GROUP BY`, `HashJoin`, concurrent HTAP sync/async view commits, spilled multi-stage OLAP).
- Wide-column stress test (`4096` rows × `16 KiB` `VarChar` = 64 MiB logical table under `2 MiB` `memory_limit_bytes`): succeeds cleanly with byte-bounded chunks across scan, join, aggregate, window, and DBSP view maintenance.
- `ExecThreadPool` panic-safety & clean `Database::drop` thread-leak test (assert active thread count returns to baseline after drop).

---

### Workstream A6: Monolith Decomposition, Baseline Hygiene & Adversarial Verification Harness

**Solves structurally:** Module maintainability across the 6 largest monoliths, repo-wide `rustfmt` & Clippy debt, `c11bb47/N-001` recursive stack safety, `F-033` CLI/doc alignment, and `F-030`/`F-031` plus systemic adversarial test coverage.

#### Concrete Changes

1. **Decompose the 6 Largest Monoliths**
   - Update imports and exports directly. Expose only the intended public API at its new locations.
   - `[SPLIT]` `src/exec/pipeline/join.rs` (10,199 LOC) → `src/exec/pipeline/join/{mod.rs, table.rs, build.rs, grace.rs, probe.rs, nlj.rs, inlj.rs, tests.rs}` (with shared key/residual logic already extracted to `src/exec/keys.rs` & `src/exec/join_core.rs` in `A3`).
   - `[SPLIT]` `src/exec/pipeline/agg.rs` (7,474 LOC) → `src/exec/pipeline/agg/{mod.rs, acc.rs, exact_float_sum.rs, distinct_keys.rs, hash_table.rs, spill.rs, distinct_sink.rs, tests.rs}`.
   - `[SPLIT]` `src/exec/pipeline/window.rs` (5,982 LOC) → `src/exec/pipeline/window/{mod.rs, partition.rs, ram_eval.rs, stream_eval.rs, sink.rs, tests.rs}`.
   - `[SPLIT]` `src/db.rs` (7,670 LOC) → `src/db/{mod.rs, catalog.rs, txn.rs, commit.rs, checkpoint.rs, cdc.rs, views.rs, tests.rs}`:
     - Move `inline_single_view_scan` (`db.rs:2563-2779`) into `src/sql/ir/inline.rs`.
     - Deduplicate the ~550 LOC of `Transaction` / `OwnedTransaction` forwarding methods via a shared internal `TxnOps` helper/trait.
   - `[SPLIT]` `src/sql/binder.rs` (5,932 LOC) → `src/sql/binder/{mod.rs, preprocess.rs, hir.rs, ddl.rs, dml.rs, query.rs, window.rs, expr.rs}`.
   - `[SPLIT]` `src/exec/spill/run_file.rs` (3,906 LOC) → `src/exec/spill/run_file/{mod.rs, fd_pool.rs, bloom.rs, descriptor.rs, writer.rs, reader.rs, tests.rs}`.
   - Move large inline `#[cfg(test)] mod tests` blocks out of `sort.rs`, `spine.rs`, `merge.rs`, `circuit.rs`, `scheduler.rs`, and `vec_expr.rs` into sibling `tests.rs` files so every production module stays focused (`<= 1,500` LOC).

2. **Baseline Code Hygiene, Stack Safety & Docs (`F-033`)**:
   - Fix all 24 pre-existing Clippy warnings (including deprecated `fetch_update` in `spool.rs`, `log.rs:318`, `run_file.rs:505`) and clear the repo-wide `cargo fmt --all -- --check` baseline in one clean formatting commit so CI/local gates enforce `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings`.
   - Convert remaining deep recursive traversals in `src/sql/ir/` and `src/sql/opt/` (`UNION ALL` chains, nested subqueries — deferred `c11bb47/N-001`) to explicit work-stack iteration, verified with a depth-64 nested query test on a 2 MiB thread stack.
   - Clean up unused `CatalogState::views_catalog` wiring or explicitly document its Phase 6 ownership boundary; tighten internal-only `pub` constructors so external callers cannot violate operator invariants.
   - Fix `src/bin/fdb-sql.rs` help text (`EXPLAIN [LOGICAL | DBSP]`, separate `CREATE`/`DROP MATERIALIZED VIEW` syntax) and stale paragraphs in `docs/GLOSSARY.md`, `docs/CONTRIBUTING.md`, `docs/STORAGE_FORMAT.md`, `docs/ARCHITECTURE.md`, and `docs/EXECUTION.md` (`F-033`). Update `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs` if any public identifier is removed.

3. **Adversarial & Differential Verification Harness (`F-030`, `F-031`, Systemic Oracles)**:
   - **Four-Way Equivalence Oracle (`tests/differential_matrix_tests.rs`):** Runs a deterministic + seeded-random workload across **five surfaces**:
     1. Unoptimized / RAM OLAP SQL
     2. Forced-Spill OLAP SQL (`memory_limit_bytes = 256 KiB`)
     3. `ViewRefreshMode::Sync` DBSP materialized view
     4. `ViewRefreshMode::Async` DBSP materialized view (after causal barrier)
     5. Independent reconstruction from `open_view_cdc_reader_with_snapshot` (snapshot + per-commit signed deltas)
     - Asserts exact multiset equality (and exact error-class parity) **after every single transaction** (never only at the end, never self-referential!), covering 20,000+ rows, high-cardinality `GROUP BY`, 3-table joins, residual-free `LEFT`, non-nullable `NOT IN`, spilled `AVG`/peer/offset/all window frames, `-0.0`/`+0.0`/`NaN`, `i64::MAX` cancellations, and mixed `CASE` keys (`F-031`).
     - Run eligible cases through selected and dense execution, typed and generic keys, with counters proving the intended paths. Vary chunk boundaries and require the same result and error class. Gate zero-copy paths on buffer identity, copy counts and Arrow kernel use.
   - **HTAP, Post-Admission & Fault-Injection Suite (`F-030`):**
     - Isolate linear-only writers (asserting actual Tier-1 optimistic success + reordered publication) and exact writers alongside active OLAP spill (asserting `ExecutionStats.bytes_spilled > 0`).
     - Pause after pre-WAL view admission, fill remaining `MemoryManager` headroom with an OLAP reservation, permit WAL sync, and assert **0 heap allocations** and **0 spill I/O** during Stage-3 publication.
     - Inject a real `.spine` preparation I/O fault before WAL, assert exact unchanged base & view state, zero orphan files, clean retry, and base durability after reopen.
   - **Concurrency gates (`F-031`)**
     - Gate lagged vacuum *before* async catch-up, gate CDC enrollment *between* swap and enqueue, and synchronize `DROP VIEW` / `Database::drop` wakeups without relying on timeouts.

---

## Part IV — Complete Traceability Matrix

<a id="a11-findings"></a>

### A1 implementation audit at `b5b2afc`

IDs in this table refer only to the [A1 audit](../../review/b5b2afc/AUDIT_REPORT.md). The historical findings below use a separate numbering scheme. [A1.1](#a11) implemented the changes. [A1.2](#a12) owns remaining verification and fixes. Tier 1 blocks A3. Track any deferred Tier 2 work explicitly at sign-off.

| Audit IDs | Tier | Change and verification |
|---|---|---|
| F-001, F-002 | 1 | Replayable CDC bursts and pressure recovery |
| F-003, F-004, F-012, F-013 | 1 | Composable ownership, spool aliases and independent key lifetimes |
| F-005, F-008, F-009, F-011 | 1 | Transactional staging, writer handoffs, manager mismatch and rejection |
| F-006, F-007, F-010, F-014 | 1 | Bounded DBSP execution, byte targets and queue admission |
| F-016 | 1 | Independent measurements and production-path verification |
| F-015 | 2 | Explain a two-row Values node after releasing its initialization payload |
| F-017 | 2 | Retire subscriber capacity with its reservation on eviction |
| F-018 | 2 | Check short, wide spill blocks near the merge fan-in threshold |

### A1.1 results and A1.2 follow-up

These entries refer to the [A1.1 results](architecture_review_plan_A1.1_results.md) and the [A1.2 plan](architecture_review_plan_A1.2.md). They supplement the audit IDs above.

| Evidence | Follow-up | Steps |
|---|---|---|
| Fixes 3–6, staging pressure and direct-flush race | Protect the drain before staging, including upstream expansion and writer scratch | A1.2.1–A1.2.3 |
| Fix 2 and the unresolved aggregate DISTINCT refusal | Pre-admit growth and conversion, trace the failing phase and test retries independently | A1.2.1, A1.2.4 |
| Wide-key spine failure | Bound fence retention and merge refill capacity together, including seal and reopen | A1.2.3, A1.2.5 |
| Partial probes, unfinished stress loop and benchmarks predating fixes 4–6 | Complete the combined evidence on the final revision | A1.2.6 |

### Original backlog and baseline findings

This table covers [the original remediation backlog](../../review/e2f07bf/REMEDIATION_STATE.md) (`B9`–`B21`), `N-001`, deferred findings and defects identified at the original baseline.

| ID | Origin | Severity | Defect Summary | Owning Workstream |
| :--- | :--- | :---: | :--- | :---: |
| **N-001** | `e2f07bf` (B8a) | Med | Unconditional `detach_staged_batch` double-copy & retained-input double-counting in `Sort`/`Window` + 6 sibling retaining sinks | **A1 → A1.1** (exclusive transfer and shared staging) |
| **F-006** | `e2f07bf` (B9) | High | Large circuit, scan, `UNION`, join-tile, window-callback, async-coalesce & CDC-ring buffers bypass `MemoryManager` | **A1 → A1.1** (bounded execution) |
| **F-007/F-008** | `e2f07bf` residuals | High | 0-col/`NullArray` silent drop; `compact_runs_to_mem` permanent 2× nested-alloc leak; `DistinctPrefixIter` drop leak; slice inflation across OLAP | **A1 → A1.1** |
| **F-010** | `e2f07bf` (B10) | High | `CREATE`/`EXPLAIN` evaluate artificial empty state; per-chunk seeding overflows `i64` prefix sums | **A3** (+ off-gate bulk seeding in **A4**) |
| **F-011** | `e2f07bf` (B11) | High | Cascade view binding resolves by name under DDL lock, silently following dropped/recreated view | **A4** |
| **F-012** | `e2f07bf` (B12) | High | DBSP join keys eagerly parse `VarChar->Timestamp` before NULL gate & reject mixed-family `CASE` keys | **A3** |
| **F-013** | `e2f07bf` (B12) | High | DBSP join residuals skip `AndChain` short-circuiting and run on transient cancelled pairs | **A3** |
| **F-014** | `e2f07bf` (B13) | High | Wide join products expand into magnitude-proportional physical rows before cancellation | **A2** |
| **F-015** | `e2f07bf` (B14) | High | Valid `ROWS`/`RANGE` window frames succeed in RAM and fail with synthetic `MemoryLimitExceeded` on spill | **A3** |
| **F-017** | `e2f07bf` (B15) | Med | Public `RunFileReader::open_path`/`open_file` bypasses 64-FD cap (and per-block reopen cliff >64 FDs) | **A2** |
| **F-018** | `e2f07bf` (B15) | Med | `MergeCursor::seek_prefix` accumulates reservations across repeated seeks | **A2** |
| **F-019** | `e2f07bf` (B15) | Med | Compact delta runs discard per-block fences and degrade prefix reads to block-0 linear scan | **A2** |
| **F-020** | `e2f07bf` (B13) | Med | `reduce_sorted_runs`, checked spine prep, and L0→L1 RAM compaction apply `i64` weight narrowing prematurely | **A2** |
| **F-021** | `e2f07bf` (B16) | Med | Public `SortPrefix`, `SpineDistinctOp`, `SpineOuterJoinOp`, `SpineGroupByOp` accept incompatible key/schema/arity configs | **A2** (spine) & **A3** (ops) |
| **F-022** | `e2f07bf` (B17) | Med | Hot prefixes require full scans for `Min`/`Max` extrema after tombstones and semi/anti/outer match existence | **A2** |
| **F-025** | `e2f07bf` (B18) | Med | Durable directory staging leaks orphan `.spine` files on failure; `flush_all_spines_to_disk` races `prepare_exact` & leaves stale snapshot | **A2** (writer RAII) & **A4** (view flush) |
| **F-026** | `e2f07bf` (B18) | Med | `ExecutionStats.spine_compactions` unwired in production | **A2** |
| **F-027** | `e2f07bf` (B11) | Med | Numeric `RANGE` returns `SqlPlan`; `LIMIT 0` pruning erases bound dependencies; async inliner counts total expansions not depth | **A3** |
| **F-028** | `e2f07bf` (B19) | Med | `CREATE MATERIALIZED VIEW` token-offset mismatch & column-list header save corrupt/empty SQL definition | **A3** |
| **F-029** | `e2f07bf` (B19) | Med | `LIMIT 0 OFFSET k` in DBSP `SpineTopKOp` stages state and evaluates fallible sort keys | **A3** |
| **F-030** | `e2f07bf` (B21) | Med | HTAP / failure tests miss isolated Tier-1 optimistic path, OLAP spill assertion, post-admission cap pressure & `.spine` write fault | **A6** |
| **F-031** | `e2f07bf` (B21) | Med | Stress & differential tests under-sized (5k vs 20k rows, 2-way vs 3-way join), self-referential CDC check | **A6** |
| **F-032** | `e2f07bf` (B19) | Low | `REFRESH` preprocessor skips semicolons and erases statement delimiters | **A3** |
| **F-033** | `e2f07bf` (B20) | Low | `fdb-sql` CLI help & docs misdescribe `EXPLAIN`, async views and the current spine format | **A6** |
| **F-034** | `e2f07bf` (B16) | Low | Standalone `ViewRegistry::register` silently overwrites duplicate `ViewId` | **A4** |
| **NEW-A** | `HEAD` audit | High | Finalize-to-`SpoolBuffer` double-counts (5 sinks) & release-before-spill race windows (6 sinks) | **A1 → A1.1** |
| **NEW-B** | `HEAD` audit | High | Reopened `.spine` files uncharged (`_reservation: None`) & `abs_weight_bound == u128::MAX` (Phase 6 blocker) | **A2** |
| **NEW-C** | `HEAD` audit | Med | `CdcLog::recording_complete_since` lost on reopen; `begin_enrollment` panic leak; `reserve_ddl_commit_ts_locked` premature frontier | **A4** |
| **NEW-D** | `HEAD` audit | Med | Hardcoded `AtomicBool::new(false)` in all stateful DBSP ops (except `Window`) blocks `drop_view()` / `Database::drop()` | **A4** |
| **F-043** | `e82b170` (deferred) | Med | `WalManager::read_all_frames` reads entire `wal.log` into RAM via `std::fs::read` | **A4** |
| **N-001** | `c11bb47` (deferred) | Med | Deep relational/expression recursion stack spike at depth ~20 | **A6** |

---

## Part V — Storage formats, risks and non-goals

### Current storage formats

Apply the [backward compatibility policy](#backward-compatibility-policy) to PAX pages, WAL records, CDC frames and manifests, and spill and spine files. When a layout changes, update its identifier as needed to distinguish unsupported data. Change the encoder, decoder, inspection tools, tests and `docs/STORAGE_FORMAT.md` together.

- **PAX decision before format freeze.** V leaves Format v1 unchanged. A5 records the decision for per-column overflow metadata and optional conservative zone maps using the [storage criteria](vectorization_drift_plan.md#format). Apply the same review earlier if the format freezes sooner. No page flags, reserved bytes or unchecked Arrow constructors are implicit in the scan optimization.
- **A2 run and spine descriptors.** Include `total_abs_weight: u128`, `max_key_abs_weight: u128`, `has_split_pieces: bool` and `distinct_prefixes: u64` in the checksummed `FDBR` descriptor. Verify these values after reopening a run written by the current implementation.
- **A1.2 run indexes.** Preserve the current checksummed `FDBR` layout. Stream full entries while bounding resident metadata. Temporary index storage belongs to the spill manager and may be discarded after its last user releases it. A sealed run must reopen independently.
- **A4 CDC manifest.** Encode `recording_complete_since` in the checksummed `cdc/manifest.current` layout. Use zero for an unset floor. Verify both unset and armed states across reopen in `tests/cdc_tests.rs`.

### Key Risks & Mitigations
1. **Loss of ownership across aliases and spill retries (A1 and A1.1).** Keep `ExecBatch.ownership` crate-private with no `Default`. Verify exact handoffs, retained capacity, detaches and cleanup using the [A1.1 probes](#a11-gate).
2. **Risk: Off-gate two-phase view seeding (`A4`) racing with concurrent DDL (`DROP TABLE` / `ALTER TABLE` / `DROP VIEW`).**  
   *Mitigation:* Pin MVCC history and CDC watermark before releasing `commit_ddl_gate.write()`; revalidate all `(TableId, schema_version)` and `(ViewId, registration_id)` stamps in Phase C under `commit_ddl_gate.write()`, returning a clean retriable/stale error and rolling back pins via RAII guards if any dependency changed mid-seed.
3. **Risk: Large diff churn when splitting monoliths (`A6`).**  
   *Mitigation:* Keep `A6` splits strictly mechanical (zero logic edits inside split commits) and execute **after** `A1`–`A5` behavioral changes have landed and passed all differential gates.
4. **Spill starvation and unbounded metadata (A1.2).** Fund the next release before mutation, test at zero free capacity and bound metadata across concurrent readers. Include merge refills and nested drains in the same budget.

### Explicit Non-Goals
- No async runtime (`tokio` / `async-trait`) — the engine remains 100% synchronous (`ExecThreadPool` uses `std::thread`).
- No Phase 6 durable `CatalogData::views` / `views/v_<id>/manifest.current` recovery implementation (this plan hardens every hook Phase 6 depends on so Phase 6 lands cleanly on top).
- No Phase 7 `WITH RECURSIVE` / `ASOF JOIN` / rolling `RANGE` time-window features.

---

## Part VI — Verification Commands & Milestone Sign-Off

At sign-off, confirm that affected callers and documentation use the current interfaces and that no compatibility-only code or fixtures remain in the changed paths. For format changes, verify round trips and recovery using data written by the current implementation.

Run at the end of **every** workstream, including **A1.1** and **A1.2**.

```bash
cargo build --locked
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
cargo test --locked --test docs_tests
```

Additional workstream-specific gates:
- **After each of `A1`, `A2`, `A1.1` and `A1.2`** run five rounds of `spill_tests` and `dbsp_circuit_tests` with `--test-threads=8`.
- **A1.2 sign-off** requires the [verification matrix and commands](architecture_review_plan_A1.2.md#verification), including CDC, all outstanding [A1.1 probes](#a11-gate), 60 consecutive loaded spill runs and the benchmark comparison. Run all gates on the same final revision. Keep the historical [A1.1 results](architecture_review_plan_A1.1_results.md) intact.
- **At V** run the [V verification gates](vectorization_drift_plan.md#v5). Carry the structural counters and regression cases through A3–A6.
- **After `A3` & `A4`:** `cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test recovery_tests --test group_commit_tests --test sql_query_tests --test vectorized_exec_tests`.
- **After `A5`:** `cargo run --release --bin pax-bench` (record before/after numbers) and `cargo run --locked --bin pax-inspect -- <db_dir> verify`.
- **After `A6`:** Repo-wide `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings`, plus the new four-way `differential_matrix_tests` suite.
