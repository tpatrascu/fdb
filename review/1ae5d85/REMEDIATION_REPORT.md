# Remediation Report: Audit `review/1ae5d85` (Phase 3 Component 5 — Vectorized Pipeline Breakers)

- **Audit Source:** `review/1ae5d85/AUDIT_REPORT.md` (auditing commit `1ae5d85f5dbac287fbf4ddd3dbd618059a01ab38`)
- **Remediation Base Revision:** `8fda6ad9400b31c8bab6715c1ecb9c65bc65cf3c`
- **Living State File:** `review/1ae5d85/REMEDIATION_STATE.md`
- **Date:** 2026-12-06

---

## 1. Executive Summary & Production-Readiness Verdict

**Verdict: `Ready for Production / Cutover`**

All 24 canonical findings from `review/1ae5d85/AUDIT_REPORT.md` have been resolved and independently verified on the final integrated working tree (23 newly implemented and `VERIFIED`, 1 `ALREADY_RESOLVED` prior to remediation and additionally backed by a new runtime memory-bound regression test).

Key outcomes:
- **Zero silent corruption or crashes on valid SQL:** Fixed `Single` join non-nullable right schema crashes (`F-001`), `Left` join matched/unmatched schema heterogeneity (`F-003`), `TopKSink` cross-batch concrete type eviction (`F-002`), `WindowSink` `isize` frame bound overflow/wrap-around (`F-008`), eager evaluation of inactive fallible `LAG`/`LEAD` and frame arguments (`F-009`), Rust 2024 `driftsort` `Ord`-violation panics on fallible `Dynamic` sorts (`F-010`), `SUM`/`AVG(DISTINCT)` silent deduplication omission (`F-015`), 0-column 0-func `WindowSink` panic (`F-017`), and 1-row `SortSink` skipped `ORDER BY` evaluation (`F-018`).
- **Concurrency, security, and bounded-memory guarantees:** Eliminated thread-schedule-dependent `SUM(INT64)` and `DistinctSink` Z-set weight overflows via `i128` accumulation (`F-006`, `F-016`), added `ctx.is_cancelled()` guards across all 7 breaker sinks and join/window loops (`F-011`), hardened `HashJoinTable` with randomized `RandomState` hashing (`F-019`), `(usize, usize)` deduplicated key spans and checked `u32` bounds across all breakers (`F-004`), refactored all three join probe operators into bounded-chunk streaming with 2D NLJ tiling and INLJ short-circuiting (`F-005`), compacted sparse `Utf8View`/`BinaryView` buffers and eliminated clone-doubling in `agg.rs` (`F-014`), and aligned Z-set `ExecBatch.weights` lockstep preservation / fail-closed semantics (`F-013`).
- **Comprehensive verification:** Added 54 new unit and adversarial regression tests across `src/index/key.rs` and `src/exec/pipeline/{join,agg,sort,window}.rs` (`F-012`). The full test suite passes **411/411** tests in debug mode, **95/95** `index::key` + `exec::pipeline` tests and **52/52** SQL & concurrency integration tests in release mode, with **0 clippy warnings** and **0 `rustfmt` diffs** across all 7 touched files.

---

## 2. Disposition Counts

| Category | Count | Finding IDs |
| :--- | :---: | :--- |
| **Original Audit Findings** | **24** | `F-001` – `F-024` |
| **Verified (Remediated)** | **23** | `F-001`, `F-002`, `F-003`, `F-004`, `F-005`, `F-006`, `F-008`, `F-009`, `F-010`, `F-011`, `F-012`, `F-013`, `F-014`, `F-015`, `F-016`, `F-017`, `F-018`, `F-019`, `F-020`, `F-021`, `F-022`, `F-023`, `F-024` |
| **Already Resolved (Verified)** | **1** | `F-007` (compaction already added in `sort.rs` prior to `8fda6ad`; runtime `<= 8 KiB` memory-bound test added under `F-012`) |
| **Invalid** | **0** | — |
| **Blocked / Deferred** | **0** | — |
| **Newly Discovered** | **0** | — |

---

## 3. Requirement Compliance Matrix

| Req | Findings | Root-Cause Fix | Regression / Adversarial Tests | Executed Evidence (Final Tree) | Final Status |
| :--- | :--- | :--- | :--- | :--- | :---: |
| **R1** | `F-023`, `F-012` | Replaced `debug_assert_eq!` in `encode_sort_key_column` with explicit `Err(Error::InvalidSchema)` length check. | `sort_key_column_rejects_row_key_length_mismatch`; 10-type × 4-mode parity, sliced arrays, composite `(VarBytes DESC, Int64 ASC)` prefix-freeness in `src/index/key.rs`. | `index::key` debug & release pass (`cargo test --locked --all-targets`, `--release --lib -- index::key`). | **COMPLIANT** |
| **R2** | `F-004`, `F-019`, `F-022` | Widened `HashJoinTable::key_spans` to `(usize, usize)`, deduplicated `key_bytes`, enforced `< EMPTY_SLOT` before allocations, replaced FNV-1a with per-table `RandomState`, deduplicated `null_safe` via `HashJoinState`, validated key arities. | Key deduplication, `EMPTY_SLOT` 0-col overflow, `RandomState` consistency, key arity validation, `-0.0`/`±NaN`/`u64::MAX`/`Timestamp` vs `VarChar` tests in `src/exec/pipeline/join.rs`. | `exec::pipeline::join::tests` pass in debug & release; `sql_query_tests` 12/12. | **COMPLIANT** |
| **R3** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013` | Per-column `take::take` + `output_schema` in `build_single_join_batch`; single-batch schema rewrap in `concat_record_batches`; `output_schema` for `Left`/`Inner`/`Cross` matched chunks; forward-chained `HashJoinTable` + `JoinStreamEvaluator` chunked streaming & chunked final outputs; cancellation guards; fail-closed weighted batch check. | Non-nullable right `Single`/`Left` tests, 5k×5k skewed `LIMIT 3` early-stop, chunked final outputs for all 7 kinds, cancellation & weighted rejection tests in `src/exec/pipeline/join.rs`. | `exec::pipeline::join::tests` pass in debug & release; `vectorized_exec_tests` 8/8. | **COMPLIANT** |
| **R4** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013` | 2D left/right streaming tiling through `JoinStreamEvaluator` in `NestedLoopJoinProbeOp`, nullable `output_schema` parity, checked `u32` bounds, cancellation guards, fail-closed weighted batch check. | Non-nullable `Single`/`Left` NLJ, 200×200 2D-tiled `LIMIT 5` early-stop, `Cross`/`Single` >1 match, cancellation & weighted rejection tests in `src/exec/pipeline/join.rs`. | `exec::pipeline::join::tests` & `sql_query_tests` pass in debug & release. | **COMPLIANT** |
| **R5** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013`, `F-022` | Incremental chunked index fetching & flushing in `IndexNestedLoopJoinOp`, immediate `Semi`/`Anti`/`Mark` short-circuit, bounded cross-chunk `Single` tracking, cancellation check inside `index_scan_range`, reject `Mark { is_in: true }` & arity mismatches, fail-closed weighted batch check. | Real-DB INLJ tests: non-nullable `Single`/`Left`, bounded streaming + `Semi`/`Anti` short-circuit (`rows_scanned < 50`), cross-chunk `Single` >1 match, MVCC visibility (aborted/uncommitted/deleted/future) + `right_widen_exprs`/`right_filters`/`residual_on`, invariant validation in `src/exec/pipeline/join.rs`. | `exec::pipeline::join::tests` & `sql_index_tests` (8/8) pass in debug & release. | **COMPLIANT** |
| **R6** | `F-006`, `F-013`, `F-014`, `F-015`, `F-021`, `F-022` | Widened `SumI64` to `i128` with final `i64::try_from`; implemented `Sum{I64,U64,F64}Distinct` & `AvgDistinct`; zero-clone consuming `into_arrow_array(self)`, drain-merging & immediate global drop; `encode_columnar_sort_key` rejects `Dynamic`; fail-closed weighted batches; `validate_config` arity/`output_type` checks. | Parallel cancelling `SUM(Int64)` permutations, `SUM`/`AVG(DISTINCT)` single & parallel, 9-type `MIN`/`MAX`, `SumU64`/`SumF64`, empty grouped agg, 0-col `COUNT(*)`, `AVG` assertion fix, global state release, invariant & weighted rejection tests in `src/exec/pipeline/agg.rs`. | `exec::pipeline::agg::tests` pass in debug & release; `sql_numeric_tests` 9/9. | **COMPLIANT** |
| **R7** | `F-014`, `F-016` | Widened `DistinctLocal::map` net weights to `i128`; compacted sparse `Utf8View`/`BinaryView` in `consume`/`combine`/`finalize`; consuming `std::mem::take` in `finalize`; checked `u32` indices. | Parallel `[i64::MAX, 1, -1]` net-weight test, parallel cross-worker `EXCEPT` cancellation, 100×512×256B `Utf8View` & 512→2 `EXCEPT` memory bound (`<= 8 KiB`), global state release in `src/exec/pipeline/agg.rs`. | `exec::pipeline::agg::tests` pass in debug & release. | **COMPLIANT** |
| **R8** | `F-002`, `F-004`, `F-007`, `F-011`, `F-013`, `F-024` | Tracked `observed_types` in `TopKLocal` with `switch_to_fallback` compacting prior homogeneous prefix; removed dead bool from `staged`; verified `compact_sparse_byte_view_record_batch` compaction (`F-007`); checked `u32` bounds; cancellation guards; lockstep `ExecBatch` weights; `heap_cap = 0` when `limit == 0`. | Cross-batch `COALESCE`/`CASE`/all-null `TopKSink` vs `SortSink` parity, 20×1,000 reverse 256B `Utf8View` compaction (`<= 8 KiB`), `LIMIT 0 OFFSET 100_000`, `offset >= N`, weighted batches, cancellation, 0-col overflow in `src/exec/pipeline/sort.rs`. | `exec::pipeline::sort::tests` pass in debug & release. | **COMPLIANT** |
| **R9** | `F-004`, `F-010`, `F-011`, `F-013`, `F-018`, `F-021` | Added `try_sort_by` stable fallible merge sort replacing `slice::sort_by` on `Dynamic` keys; evaluated `order_by` on `n == 1`; checked `u32` bounds; cancellation guards; lockstep `ExecBatch` weights. | 64-row `Dynamic` mixed-type `ORDER BY` error (no panic), 1-row `ORDER BY 1 / x`, multi-col sort, chunking, 0-col, weighted batches, cancellation in `src/exec/pipeline/sort.rs`. | `exec::pipeline::sort::tests` pass in debug & release. | **COMPLIANT** |
| **R10** | `F-004`, `F-006`, `F-008`, `F-009`, `F-010`, `F-017`, `F-021`, `F-022` | `i128` `resolve_frame_bounds` returning `Option<(usize, usize)>`; active-row lazy evaluation for fallible args/coercions across `LAG`/`LEAD` and all 7 frame functions; `try_sort_by` + `OrdValue` `Dynamic` `PARTITION BY`; `i128` `eval_window_sum`; `zero_col_record_batch` for 0-col/0-func; lockstep weights; `validate_config` (arity, `output_type`, `RANGE` numeric bounds). | `i64::MAX`/`u64::MAX` bounds, lazy `LAG`/`LEAD` & all 7 frame functions, 64-row `Dynamic` `ORDER BY`/`PARTITION BY`, parallel `SUM(Int64)`, 0-col 0-func, unsorted 13-function parallel parity, weighted batches, invariant checks in `src/exec/pipeline/window.rs`. | `exec::pipeline::window::tests` pass in debug & release. | **COMPLIANT** |
| **R11** | `F-005`, `F-006`, `F-011`, `F-013`, `F-014`, `F-016`, `F-017`, `F-020` | Cancellation checks across all 7 sinks & probes (`Err(Error::Cancelled)`, zero partial state published); fallible join state accessors, checked `OnceLock::set`, poison-safe `lock_staged`; consistent Z-set weight contract; bounded streaming & memory release. | Direct `consume`/`combine`/`finalize` & mid-run cancellation tests across all 4 modules; unfinalized probe / double-finalize / poisoned mutex tests; parallel determinism tests. | `exec::pipeline` (all modules) + `concurrency_tests` (8/8) pass in debug & release. | **COMPLIANT** |
| **R12** | `F-012` | Added 54 new unit & adversarial tests covering every single §6 item and blind spot across all 5 files. | All tests enumerated above across `key.rs`, `join.rs`, `agg.rs`, `sort.rs`, `window.rs`. | `cargo test --locked --all-targets`: **411 passed, 0 failed** (baseline: 357). | **COMPLIANT** |

---

## 4. Architectural Changes, Changed Files & Deployment/Migration Notes

### Architectural Changes
1. **Bounded Streaming Join Execution (`join.rs`):** Replaced per-batch full candidate materialization with forward-chained `HashJoinTable` buckets, a shared `JoinStreamEvaluator` flushing at `target_batch_size` pairs across `HashJoinProbeOp` and 2D-tiled `NestedLoopJoinProbeOp`, incremental chunked index fetching/flushing in `IndexNestedLoopJoinOp`, and chunked final output emitters for all 7 `JoinKind`s.
2. **Fallible Merge Sort & Cross-Batch Type Tracking (`sort.rs`, `window.rs`):** Introduced `pub(crate) fn try_sort_by` (single-buffer stable ping-pong merge sort) for `Dynamic` sort paths to prevent `driftsort` `Ord`-violation panics; added per-column `observed_types` tracking and `switch_to_fallback` prefix compaction in `TopKLocal`.
3. **Lockstep Z-Set Batch Concatenation (`join.rs`, `sort.rs`, `window.rs`):** Added `concat_exec_batches` preserving schema rewrapping, `checked_add` row-count overflow checks, sparse byte-view compaction, and lockstep `ExecBatch.weights` propagation for order-preserving breakers (`SortSink`, `TopKSink`, `WindowSink`), while failing closed with `Error::Unsupported` on weighted inputs to `HashAggregateSink` and join operators.
4. **Active-Row Lazy Evaluation in Windows (`window.rs`):** Added O(N) difference-array frame coverage (`frame_active_rows`) and masked evaluation helpers (`eval_array_active_mask`, `eval_cv_active_mask`) gated by `expr_array_may_fail` so infallible paths keep full SIMD throughput while fallible branches/coercions only run on referenced rows.
5. **Deduplicated `HashJoinProbeOp` `null_safe` Contract (`join.rs`, `plan.rs`, `planner.rs`):** Removed the redundant `null_safe` field from `HashJoinProbeOp` and `OpDesc::HashJoinProbe`; probe now reads `&self.state.null_safe` directly, preventing build/probe divergence.

### Changed Files (7 files, no audit documents modified)
- `src/index/key.rs`
- `src/exec/pipeline/join.rs`
- `src/exec/pipeline/agg.rs`
- `src/exec/pipeline/sort.rs`
- `src/exec/pipeline/window.rs`
- `src/exec/pipeline/plan.rs`
- `src/sql/planner.rs`

### Deployment & Migration Notes
- **On-Disk / Storage Format:** None. No persisted page, WAL, catalog, or index key encoding bytes were changed (`encode_sort_key_column` retains byte-for-byte identical encoding; only its length check was upgraded from `debug_assert_eq!` to `Result`).
- **API Signature Change (crate-internal / pipeline):** `HashJoinProbeOp::new` no longer takes the redundant `null_safe: Vec<bool>` parameter (it reads `state.null_safe`), and `HashJoinState::table()` / `NestedLoopJoinState::right_batch()` return `Result<&_>` instead of panicking. All in-repo callers (`src/exec/pipeline/plan.rs`, `src/sql/planner.rs`, tests) are updated.

---

## 5. Final Validation Commands & Actual Results

All commands were executed read-only on the exact final integrated working tree:

| Command | Exit Code | Result | Observed Output Summary |
| :--- | :---: | :---: | :--- |
| `rustfmt --edition 2024 --check src/index/key.rs src/exec/pipeline/join.rs src/exec/pipeline/agg.rs src/exec/pipeline/sort.rs src/exec/pipeline/window.rs src/exec/pipeline/plan.rs src/sql/planner.rs` | `0` | **Pass** | Clean; 0 formatting diffs across all 7 touched files. |
| `cargo build --locked` | `0` | **Pass** | Clean dev build of library and all binaries. |
| `cargo clippy --locked --all-targets` | `0` | **Pass** | **0 warnings** in all 7 touched files (only pre-existing warnings in unrelated baseline files). |
| `cargo test --locked --all-targets` | `0` | **Pass** | **411 passed, 0 failed, 0 ignored** (257 lib unit tests + 154 integration tests across 18 suites). |
| `cargo test --locked --release --lib -- index::key exec::pipeline` | `0` | **Pass** | **95 passed, 0 failed, 0 ignored** (release-mode overflow, bounds, and pipeline tests). |
| `cargo test --locked --release --test vectorized_exec_tests --test sql_query_tests --test sql_tests --test sql_numeric_tests --test sql_index_tests --test concurrency_tests` | `0` | **Pass** | **52 passed, 0 failed, 0 ignored** (release-mode SQL & concurrency integration suites). |
| `git status --short` | `0` | **Pass** | Only the 7 modified `.rs` files and `review/1ae5d85/REMEDIATION_STATE.md` / `REMEDIATION_REPORT.md`; original `AUDIT_REPORT.md` untouched. |

---

## 6. Remaining Risks & Verification Limitations

- **Pre-existing unrelated formatting & clippy warnings:** As recorded in the baseline (`8fda6ad`), 20 unrelated files outside Component 5 have pre-existing `cargo fmt --all -- --check` diffs and 7 unrelated files have pre-existing clippy warnings. Per repository policy ("keep formatting changes scoped to your patch"), those unrelated files were intentionally left untouched.
- **Weighted Z-set inputs to joins & `HashAggregateSink` (`F-013`):** Currently `HashAggregateSink` and the three join operators fail closed with `Error::Unsupported` when given `weights: Some(_)`, which is safe for all current SQL plans (only `EXCEPT` produces weighted batches via `NegateOp -> DistinctSink`). If future DBSP/incremental query plans route weighted streams directly into vectorized joins or aggregates, those operators will need explicit weighted multiplicity handling rather than failing closed.
- **4 GiB+ physical allocation testing (`F-004`):** Overflow boundaries for `u32::MAX` row counts and `usize` sums were verified cheaply using 0-column `RecordBatch`es and key-deduplication assertions rather than allocating >4 GiB of live heap in unit tests.
