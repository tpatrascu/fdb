# Independent Audit Report: Commit `1ae5d85` (Phase 3 Component 5 — Vectorized Pipeline Breakers)

- **Spec / Plan:** `progress/phase3_vectorized_push_pipelines.md` (Component 5 & Design Decisions §1, §3, §4, §5) and `specs/vectorized_optimizer_dbsp_spine_spec.md` (§4.1, §7.1–§7.3, §8.2)
- **Target Commit:** `1ae5d85f5dbac287fbf4ddd3dbd618059a01ab38` (`vectorized_optimizer_dbsp_spine phase 3 plan comp 5 impl`, +5,502 / -1 lines across 7 files)
- **Audit Mode:** Static read-only audit against exact `1ae5d85` tree snapshot (no build/test/lint executed)

---

## 1. Executive Summary & Verdict

**Verdict: `Needs Remediation`**

Component 5 delivers the structural implementations of `encode_sort_key_column`, `HashJoin` (all 7 `JoinKind`s), `NestedLoopJoin`, `IndexNestedLoopJoinOp`, `HashAggregateSink`, `DistinctSink`, `SortSink`, `TopKSink`, and `WindowSink`. However, independent verification against `1ae5d85` confirmed **2 Critical**, **10 High**, **9 Medium**, and **3 Low** defects (24 canonical findings total) that block safe cutover to Component 6:

- **Silent data corruption & crashes on valid SQL:** `Single` join crashes on non-nullable right schemas with partial matches (`F-001`); `TopKSink` silently evicts winning rows when `CASE`/`COALESCE` produces different concrete types across batches (`F-002`); `Left` join emits mismatched Arrow schemas between matched and unmatched chunks (`F-003`); `WindowSink` overflows/wraps `isize` on large `ROWS` frame bounds (`F-008`) and eagerly fails on inactive `LAG`/`LEAD` branches (`F-009`); `Dynamic` sort fallback can panic inside Rust 2024 `driftsort` on mid-sort errors (`F-010`).
- **Concurrency & resource-safety failures:** Non-associative `i64::checked_add` causes thread-schedule-dependent `SUM(INT64)` overflow (`F-006`); all 4 breaker modules completely ignore `ctx.is_cancelled()`, publishing corrupted partial results when `scheduler.rs` runs `combine`/`finalize` after cancellation (`F-011`); `HashJoinTable` truncates/overflows `u32` key offsets above 4 GiB and collides with `EMPTY_SLOT` (`F-004`); join probes materialize unbounded candidate arrays before emitting/stopping (`F-005`); `TopKSink` leaks O(N) `Utf8View`/`BinaryView` backing buffers during compaction (`F-007`).
- **Severe test-coverage gaps:** Only 6 unit tests cover ~5,500 lines; several assertions are missing or misleading (`join.rs` claims `-0.0` testing without any `-0.0` input; `agg.rs` never asserts `AVG` and runs `DistinctSink` single-threaded; `sort.rs`'s compaction test falls below `compact_threshold`; `window.rs` only tests 4 already-sorted rows, skipping `reorder_batch` and 7 of 13 window functions) (`F-012`). Marking Component 5 `[x]` in `progress/phase3_vectorized_push_pipelines.md` is premature.

---

## 2. Subsystem Slice Map

Every file changed in `1ae5d85` was assigned to exactly one mutually exclusive slice (zero overlap):

| Slice | Changed Files (in `1ae5d85`) | Changed Lines | Assigned Requirements | Auditor |
| :--- | :--- | :---: | :--- | :--- |
| **Slice 1: Joins** | `src/exec/pipeline/join.rs` (new) | +1,499 | R2, R3, R4, R5, R11, R12 | Read-only `research` subagent |
| **Slice 2: Aggregates & Distinct** | `src/exec/pipeline/agg.rs` (new) | +1,562 | R6, R7, R11, R12 | Read-only `research` subagent |
| **Slice 3: Sort Key Encoding, Sort & TopK** | `src/index/key.rs` (+294), `src/exec/pipeline/sort.rs` (+661, new) | +955 | R1, R8, R9, R11, R12 | Read-only `research` subagent |
| **Slice 4: Window Functions** | `src/exec/pipeline/window.rs` (new) | +1,474 | R10, R11, R12 | Read-only `research` subagent |
| **Glue & Cross-Slice Seams** | `src/exec/pipeline/mod.rs` (+11), `progress/phase3_vectorized_push_pipelines.md` (+1/-1) | +12 / -1 | R11 + cross-slice seams (`scheduler.rs`, `batch.rs`, `vec_expr.rs`, `concat_record_batches`, `encode_columnar_sort_key`) | Coordinator |

---

## 3. Requirement Compliance Matrix

| Req ID | Requirement | Slice | Status | Finding IDs |
| :--- | :--- | :---: | :---: | :--- |
| **R1** | `src/index/key.rs`: `encode_sort_key_column` for all `fdb` Arrow types, `DESC` inversion, `NULLS FIRST`/`LAST`, `total_cmp` parity & multi-column prefix-freeness | 3 | **Pass with Conditions** | `F-023` |
| **R2** | `join.rs`: `HashJoinBuildSink` + `HashJoinProbeOp` flat-chain hash table, canonical `SqlNumber` & `null_safe` keys, all 7 `JoinKind`s | 1 | **Partial** | `F-004`, `F-019`, `F-022` |
| **R3** | `join.rs`: Batched `take_record_batch` emission in `target_batch_size` chunks, vectorized `residual_on`, exact `JoinKind` / NULL / `Single` semantics, weights, early-stop, cancel | 1 | **Fail** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013` |
| **R4** | `join.rs`: `NestedLoopJoinBuildSink` + `NestedLoopJoinProbeOp` tiled vectorized probing for all 7 `JoinKind`s | 1 | **Partial** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013` |
| **R5** | `join.rs`: Streaming `IndexNestedLoopJoinOp` secondary-index probing, batched fetches, `right_widen_exprs` / `right_filters` / `residual_on`, MVCC visibility | 1 | **Partial** | `F-001`, `F-003`, `F-004`, `F-005`, `F-011`, `F-013`, `F-022` |
| **R6** | `agg.rs`: `HashAggregateSink` SoA accumulators (`Count*`, `CountDistinct`, checked `Sum`, `i128`+`f64` `Avg`, `total_cmp` `Min`/`Max`), parallel `combine`, ungrouped empty fast path | 2 | **Partial** | `F-006`, `F-013`, `F-014`, `F-015`, `F-021`, `F-022` |
| **R7** | `agg.rs`: Unified Z-set `DistinctSink` summing weights (`SELECT DISTINCT` + `EXCEPT`), parallel `combine`, 0-col & chunked output | 2 | **Partial** | `F-014`, `F-016` |
| **R8** | `sort.rs`: `TopKSink` O(k) per-worker bounded max-heap, dead-batch compaction, parallel `combine`, offset/limit slicing, chunked gather | 3 | **Fail** | `F-002`, `F-004`, `F-007`, `F-011`, `F-013`, `F-024` |
| **R9** | `sort.rs`: `SortSink` vectorized key encoding, full sort with `ASC`/`DESC` & `NULLS FIRST`/`LAST`, parallel `combine`, chunked output | 3 | **Partial** | `F-004`, `F-010`, `F-011`, `F-013`, `F-018`, `F-021` |
| **R10** | `window.rs`: `WindowSink` sorted-partition evaluation of all `WindowFuncKind`s, O(N) prefix fast paths & sliding frames, exact `fdb` semantics | 4 | **Partial** | `F-004`, `F-006`, `F-008`, `F-009`, `F-010`, `F-017`, `F-021`, `F-022` |
| **R11** | Pipeline trait conformance (`PipelineSink`/`VectorizedOp`, concurrency, cancellation, `SpoolBuffer`/state handoff, `weights`, `mod.rs` exports) | All + Glue | **Fail** | `F-005`, `F-006`, `F-011`, `F-013`, `F-014`, `F-016`, `F-017`, `F-020` |
| **R12** | Unit tests covering all Component 5 operators, edge cases, overflow, floats, parallelism, and Z-set distinct | All | **Fail** | `F-012` |

---

## 4. Canonical Findings

### F-001
- **Severity:** `Critical` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R3, R4, R5`
- **Location:** `src/exec/pipeline/join.rs:1271-1299`, `src/exec/pipeline/join.rs:1211-1213`
- **Issue & Concrete Failure Scenario:** `build_single_join_batch` crashes with `ArrowError::InvalidArgumentError` on any `JoinKind::Single` (scalar subquery) batch containing both matched and unmatched left rows whenever any right column is declared `NOT NULL` (e.g., `PRIMARY KEY`, `NOT NULL` column, or `COUNT(*)`). `take::take_record_batch(right_batch, &r_idx)` validates the nullable gather result against `right_batch.schema()` instead of the nullable `output_schema`. Even if a caller passes a nullable `right_schema` to `HashJoinState`/`NestedLoopJoinState`, `concat_record_batches` returns `batches[0].clone()` verbatim when `batches.len() == 1`, retaining the source batch's `nullable = false` schema.
- **Evidence:** `join.rs:1293-1295`: `let r_idx = UInt32Array::from(right_matches.to_vec()); let rt = take::take_record_batch(right_batch, &r_idx)?;` (`arrow-select` 60 constructs the output `RecordBatch` using `right_batch.schema()`, rejecting null indices into non-nullable fields). `join.rs:1211-1213`: `if batches.len() == 1 { return Ok(batches[0].clone()); }`.
- **Recommended Fix & Adversarial / Regression Test:** Replace `take::take_record_batch` in `build_single_join_batch` with per-column `take::take(col.as_ref(), &r_idx, None)?` and assemble the `RecordBatch` once against `output_schema`. In `concat_record_batches`, when `batches.len() == 1` and `batches[0].schema() != *schema`, rewrap its columns under `Arc::clone(schema)`. Add a regression test across `HashJoin`, `NestedLoopJoin`, and `IndexNestedLoopJoin` with a `nullable = false` right PK column, 1 build batch, and mixed matched/unmatched probe rows.

### F-002
- **Severity:** `Critical` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R8`
- **Location:** `src/exec/pipeline/sort.rs:403-454` (unused flag at `:352, :464, :474`)
- **Issue & Concrete Failure Scenario:** `TopKSink::consume` encodes sort keys per batch into a single untagged byte `BinaryHeap` without checking that each sort column's runtime `DataType` stays identical across batches. `VecExpr`'s `assemble_segments` (`src/exec/vec_expr.rs:2976`) returns the active branch's concrete type when all rows in a batch take one `CASE`/`COALESCE` branch. For `ORDER BY COALESCE(int32_col, 100) ASC LIMIT 1`:
  - Batch 0 (non-null `Int32(5)`) encodes as 5 bytes `[0x01, 0x80, 0x00, 0x00, 0x05]`.
  - Batch 1 (all-null `int32_col`, fallback `Scalar(Int64(100))`) encodes as 9 bytes `[0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x64]`.
  - Byte 4 compares `0x00 < 0x05`, so `Int64(100)` evicts `Int32(5)` and is permanently returned as the minimum. Likewise `UInt64(5)` (`0x00...`) evicts `Int64(-100)` (`0x7F...`), and rows dropped on mismatched earlier batches are unrecoverable even if a later batch triggers `has_dynamic`.
- **Evidence:** `sort.rs:405-417` only tests `matches!(cv, ColumnarValue::Dynamic(_))`, never comparing `cv.data_type()` across batches; `:434-444` compares raw `key < worst.key`; `:352, :464, :474` track `is_dyn` in `self.staged` then discard it (`let (staged, _) = ...`).
- **Recommended Fix & Adversarial / Regression Test:** Track `observed_types: Vec<Option<DataType>>` in `TopKLocal`. If `cv` is `Dynamic(_)` OR `cv.data_type()` is `Some(cur)` differing from a previously seen `Some(prev)`, set `local.fallback_dynamic = true` BEFORE heap comparison (keeping the prior homogeneous prefix's surviving heap rows—by monotonicity, its exact top-k—plus the new batch, compacted into `local.batches`). Remove the dead `bool` from `staged`. Add a test feeding heterogeneous-per-batch `COALESCE(int32_col, 100)` and `CASE WHEN b THEN Int64(-100) ELSE UInt64(5) END` into `TopKSink(limit=2)` and asserting parity with `SortSink`.

### F-003
- **Severity:** `High` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R3, R4, R5`
- **Location:** `src/exec/pipeline/join.rs:729-776`
- **Issue & Concrete Failure Scenario:** For `JoinKind::Left`, matched candidate chunks are built and emitted with `combined_schema` (`:736, :754`), whereas unmatched NULL-padded rows are built and emitted with `output_schema` (`:769, :771`). When `combined_schema` retains non-nullable right scan fields while `output_schema` marks right fields nullable (standard `LEFT JOIN`), the operator emits heterogeneous `SchemaRef`s on the same stream, crashing downstream Arrow consumers (`concat_batches`, `SortSink`, `HashJoinBuildSink`).
- **Evidence:** `join.rs:736`: `build_combined_batch(left_batch, right_batch, sl, sr, combined_schema)?` emitted at `:754`; `join.rs:765-771`: `build_null_padded_left(..., output_schema)?` emitted at `:771`.
- **Recommended Fix & Adversarial / Regression Test:** Pass `output_schema` (nullable right fields accept non-null arrays and work identically for `residual_on`) to `build_combined_batch` in the `JoinKind::Left` arm. Add a test with `nullable = false` right fields in `combined_schema`, `nullable = true` in `output_schema`, feeding all emitted batches into `arrow_select::concat::concat_batches(&output_schema, ...)`.

### F-004
- **Severity:** `High` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R2, R3, R4, R5, R8, R9, R10`
- **Location:** `src/exec/pipeline/join.rs:161, 165, 196-198, 207, 213, 217, 266, 316, 490, 656-657, 762, 821, 1128, 1184, 1215`; `src/exec/pipeline/sort.rs:40, 288, 333, 424, 431, 441`; `src/exec/pipeline/window.rs:201, 588, 645, 1168, 1187`
- **Issue & Concrete Failure Scenario:**
  1. `HashJoinTable::build` copies `tmp_key` into `key_bytes` for **every** build row (including duplicate keys) and stores `(key_bytes.len() as u32, tmp_key.len() as u32)` in `key_spans`. Exceeding 4 GiB of total key bytes silently truncates `start` mod `2^32`, comparing unrelated key slices (silent wrong join results) or panicking when `u32` addition `hs + hl` (`join.rs:213, 266`) overflows/wraps before casting to `usize`.
  2. Row/batch indices across `join.rs`, `sort.rs`, and `window.rs` use unchecked `as u32` casts and `u32` addition (`total += b.num_rows() as u32` at `sort.rs:333`). Reachable cheaply with 0-column `RecordBatch`es (which carry arbitrary `row_count: usize` at 0-byte payload): `r_idx as u32` collides with `EMPTY_SLOT (u32::MAX)` in `HashJoinTable` or truncates `0..n as u32` in `sort.rs`/`window.rs`, silently dropping rows or panicking OOB. `bucket_cap` (`join.rs:161`), `key_bytes` capacity (`:165`), and 0-col `.sum()` (`:1215`) also use unchecked arithmetic.
- **Evidence:** `join.rs:196-198` (`key_bytes.len() as u32` before duplicate lookup), `:213` & `:266` (`&key_bytes[hs as usize..(hs + hl) as usize]`); `sort.rs:40, 333`; `window.rs:201`.
- **Recommended Fix & Adversarial / Regression Test:** Store `key_spans: Vec<(usize, usize)>`, append `tmp_key` to `key_bytes` only on newly inserted distinct keys (deduplicating key storage), validate row/batch counts against `u32::MAX - 1` (`EMPTY_SLOT`) via `u32::try_from` / `checked_add` returning `Err(Error::SqlExec(...))`, and use `checked_mul`/`checked_add` for capacity/row-count sums. Add unit tests verifying clean `Err` on overflow boundaries and verifying duplicate keys do not bloat `key_bytes`.

### F-005
- **Severity:** `High` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R3, R4, R5, R11`
- **Location:** `src/exec/pipeline/join.rs:467-493, 647-676, 764-774, 826-827, 866-868, 915-916, 974-975, 1071-1149`
- **Issue & Concrete Failure Scenario:**
  1. `HashJoinProbeOp::process` collects all `(l_idx, r_idx)` candidate pairs for the entire `left_batch` into `cand_l`/`cand_r` before emitting a single chunk. A 4,096-row left batch probing a skewed key with 500k build rows under `LIMIT 1` allocates 2B pairs (~16 GiB) and OOMs before `emit` can return `Ok(false)`.
  2. `IndexNestedLoopJoinOp::process` scans the secondary index and fetches all matching right rows for the entire `left_batch` into `Vec<Vec<Value>>` before evaluating `right_filters`, `residual_on`, emitting any chunk, or short-circuiting `Semi`/`Anti` (unlike legacy `src/sql/join.rs:496-500`).
  3. `NestedLoopJoinProbeOp::process` only tiles the left side; when `n_right > target_batch_size`, each 1-row left tile allocates `cand_l`/`cand_r` of length `n_right` before checking `emit` early-stop.
  4. `emit_join_candidates` emits `Left` unmatched (`:764-774`), `Semi`/`Anti` (`:826-827`), `Single` (`:866-868`), and `Mark` (`:915-916, :974-975`) as single unchunked batches even when `n_left > target_batch_size`.
- **Evidence:** `join.rs:473-493` (full loop before `emit_join_candidates`), `:1076-1149` (full index fetch loop before filtering/emitting), `:654-661` (`take_l * n_right`).
- **Recommended Fix & Adversarial / Regression Test:** Flush candidate chunks at `target_batch_size` inside `HashJoinProbeOp` and `IndexNestedLoopJoinOp` (streaming per-chunk for `Inner`/`Cross`, and flushing in bounded left sub-tiles / carrying per-row match state for `Left`/`Semi`/`Anti`/`Single`/`Mark`), tile both sides in `NestedLoopJoinProbeOp`, short-circuit `Semi`/`Anti` on first match in INLJ, and chunk final outputs by `target_batch_size`. Add a skewed many-to-many join + `LimitOffsetOp(Some(3), 0)` test verifying bounded memory and immediate early-stop.

### F-006
- **Severity:** `High` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R6, R10, R11`
- **Location:** `src/exec/pipeline/agg.rs:425-428, 570-573, 718-733`; `src/exec/pipeline/window.rs:894, 914-916, 944, 949-951`
- **Issue & Concrete Failure Scenario:** `ColAggAcc::SumI64` accumulates in `i64` with `checked_add` during both `update_batch()` and `merge_group()`. Because checked signed addition is non-associative, parallel morsel partitioning produces thread-schedule-dependent spurious overflows on valid inputs whose true mathematical sum fits in `i64` (e.g., `[i64::MAX, -10, 1]`, true sum `i64::MAX - 9`: single-threaded succeeds, while parallel morsels `[i64::MAX]`, `[1]`, `[-10]` fail in `combine()` with `SUM(INT64) overflow`, violating parallel-vs-single-thread equivalence and contradicting `src/dbsp/operator.rs:372-376`). The same non-deterministic overflow occurs in `WindowSink::eval_window_sum` (`window.rs:914, 949`) when parallel worker staging orders tied peer rows differently under `RANGE` or `UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING` frames.
- **Evidence:** `agg.rs:426` (`sums: Vec<i64>`), `:570-572`, `:728-730`; `window.rs:894, 914-916, 944, 949-951`.
- **Recommended Fix & Adversarial / Regression Test:** Accumulate `SumI64` in `i128` (`Vec<i128>` in `HashAggregateSink`; `i128` running/frame sum in `WindowSink`, checking `i64::try_from` once per group in `finalize()` / once per window frame). Add a test running `SUM(Int64)` over morsels `[[i64::MAX], [1], [-10]]` under `worker_threads = 1` and `4` across all permutations, asserting `i64::MAX - 9` without overflow and asserting `Err` on true overflow `[i64::MAX, i64::MAX, -1]`.

### F-007
- **Severity:** `High` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R8`
- **Location:** `src/exec/pipeline/sort.rs:275-310`
- **Issue & Concrete Failure Scenario:** `TopKLocal::compact` and `into_surviving_batch` call `gather_entries_into_batch` (`concat_record_batches` + `take::take_record_batch`) without calling `compact_byte_view_record_batch` (`.gc()`). In Arrow 60, `take_record_batch` on `Utf8View`/`BinaryView` columns shallow-clones the full `Arc<[Buffer]>` data-buffer list without copying out only live overflow strings (>12B). On a stream of N long strings in descending order with `LIMIT 10`, every compaction retains all dead view buffers from earlier accepted batches, causing unbounded O(N) memory growth / OOM and violating `TopKSink`'s O(k) memory bound.
- **Evidence:** `sort.rs:282-285` stores raw `take_record_batch` output in `self.batches`; `:305-309` does the same in `into_surviving_batch` (compare `src/exec/batch.rs:434-463`, `compact_byte_view_record_batch`).
- **Recommended Fix & Adversarial / Regression Test:** Apply `compact_byte_view_record_batch` inside `TopKLocal::compact` and `into_surviving_batch`. Add a single-threaded `TopKSink(limit=5)` test over 20 batches x 1,000 rows of 256-byte `Utf8View` strings in reverse key order asserting `data_buffers()` byte size stays O(k).

### F-008
- **Severity:** `High` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R10`
- **Location:** `src/exec/pipeline/window.rs:429-447`
- **Issue & Concrete Failure Scenario:** `resolve_frame_bounds` casts `WindowFrameBoundSpec::Preceding(u64)` / `Following(u64)` to `isize` and computes unchecked `i_s - (n as isize)` and `i_s + (n as isize)`. The SQL binder (`src/sql/binder.rs:4569-4570`) accepts offsets up to `i64::MAX` (`9223372036854775807`). On a 2-row table, `SUM(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING)` computes `1isize + isize::MAX` at `pos = 1`:
  - **Debug builds:** panics (`attempt to add with overflow`).
  - **Release builds:** silently wraps to `isize::MIN < 0`, treating the frame as empty (`NULL` / `0`).
  - Via Rust API, `Preceding(u64::MAX)` casts to `-1isize` and looks forward (`i_s + 1`).
- **Evidence:** `window.rs:435, 437, 442, 444`.
- **Recommended Fix & Adversarial / Regression Test:** Compute frame bounds in `i128` (`i128::from(pos as u64) ± i128::from(n)`) and compare against `0i128` and `i128::from(part_len as u64)` before clamping to `usize`. Add a regression test with `i64::MAX` and `u64::MAX` `Preceding`/`Following` bounds.

### F-009
- **Severity:** `High` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R10`
- **Location:** `src/exec/pipeline/window.rs:593-618` (and `:630, 662, 715, 797, 883, 979, 1100`)
- **Issue & Concrete Failure Scenario:** `eval_lag_lead` unconditionally evaluates `wf.args[0]` (value) and `wf.args[2]` (default) across all `n` rows before checking `target_idx` or `offset_is_null`, violating Plan Design Decision §3 (error-safe branch evaluation) and diverging from `src/sql/executor.rs:1972-1998`:
  - `LAG(x, 1, 100 / y) OVER (ORDER BY id)` where row 0 has `y = 2` and row 1 has `y = 0` (in-bounds, never uses default) -> spurious division by zero.
  - `LAG(x, 0, 1 / 0)` and `LAG(x, NULL, 1 / 0)` -> spurious division by zero.
  - `LAG(100 / x, 1, 0)` where only the last row has `x = 0` (never targeted) -> spurious division by zero.
  - Same eager evaluation occurs on frame functions (`FIRST_VALUE`/`SUM`/etc.) when `args[0]` is fallible and rows are excluded from all non-empty frames (e.g., `ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING` on a 2-row table).
- **Evidence:** `window.rs:593-598` unconditionally calls `wf.args[0].eval_array(...)` and `wf.args[2].eval_array(...)` on full `sorted_batch`, ignoring `VecExpr::is_fallible()`.
- **Recommended Fix & Adversarial / Regression Test:** Collect active default rows (`!offset_is_null[i] && target_idx[i].is_none()`): if empty, skip `args[2]` completely (using the `take::take` fast path); if non-empty and `args[2].is_fallible()`, evaluate `args[2]` on `take_record_batch` of only those rows. Similarly evaluate fallible `args[0]` only on referenced `target_idx` / frame-covered rows. Add tests for all 4 `LAG`/`LEAD` short-circuit scenarios above.

### F-010
- **Severity:** `High` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R9, R10`
- **Location:** `src/exec/pipeline/sort.rs:64-100`, `src/exec/pipeline/window.rs:278-354`
- **Issue & Concrete Failure Scenario:**
  1. Both `sort_batch_indices` (`sort.rs:65-97`) and `partition_and_sort` (`window.rs:278-335`) run `slice::sort_by` on `ColumnarValue::Dynamic` keys, capturing `compare_sort_values` errors into `sort_err` and returning `Ordering::Equal` for all subsequent comparisons. Abruptly returning `Equal` after returning `Less`/`Greater` violates strict weak ordering and can **panic** inside Rust 2024 `driftsort` (`"user-provided comparison function does not correctly implement a total order"`) on `n >= 20` rows (e.g., `ORDER BY CASE WHEN id % 2 = 0 THEN 1 ELSE 'bad' END`) instead of returning `Err(Error::SqlExec(_))`.
  2. In `window.rs:298`, `PARTITION BY` on a `Dynamic` column uses `compare_sort_values` (`sql_compare`), erroring on mixed-type partitions (`PARTITION BY CASE WHEN flag THEN 1 ELSE 'a' END`), whereas legacy `src/sql/executor.rs:1811` groups via infallible `OrdValue`.
- **Evidence:** `sort.rs:67-91` and `window.rs:280-330` (`if sort_err.is_some() { return Ordering::Equal; }`); `src/sql/executor.rs:1811`.
- **Recommended Fix & Adversarial / Regression Test:** Replace `slice::sort_by` on the `Dynamic` path with a small fallible merge sort returning `Result<()>` on the first error (or pre-validate comparability across all rows before sorting). For `Dynamic` `PARTITION BY` in `window.rs`, compare with infallible `OrdValue` to match `executor.rs`. Add a 64-row test mixing `Int64` and `VarChar` in `Dynamic` `ORDER BY` (assert clean `Err`, no panic) and `PARTITION BY` (assert clean grouping).

### F-011
- **Severity:** `High` | **Confidence:** `High` | **Category:** `concurrency` | **Req ID:** `R11`
- **Location:** `src/exec/pipeline/join.rs` (all sinks/ops), `src/exec/pipeline/agg.rs:1012-1052, 1151-1221`, `src/exec/pipeline/sort.rs:211-224, 459-495`, `src/exec/pipeline/window.rs:98-144` (seam with `src/exec/pipeline/scheduler.rs:89-150`)
- **Issue & Concrete Failure Scenario:** Zero calls to `ctx.is_cancelled()` exist across all 5,500 lines of Component 5. In `src/exec/pipeline/scheduler.rs:89-150`, when `ctx.is_cancelled()` becomes `true` mid-scan, `run_worker` exits early returning partial `Ok(sink_local)` and `execute_pipeline` **still invokes `combine_dyn` and `finalize_dyn`**. As a result, cancelled queries still perform full O(N log N) sorts, hash-table builds, hash-agg merges, and window evaluations over truncated input and seal **corrupted partial results** into `SpoolBuffer`/`HashJoinState` (e.g., `DistinctSink` emits uncancelled `EXCEPT` rows whose `-1` batches were skipped; ungrouped `HashAggregateSink` emits synthetic `[0, NULL]`). Long-running join build/probe/INLJ loops also fail to abort on cancel.
- **Evidence:** `rg is_cancelled` across `join.rs`, `agg.rs`, `sort.rs`, `window.rs` returns 0 matches; `scheduler.rs:118-120, 146-150` unconditionally call `combine_dyn` and `finalize_dyn`.
- **Recommended Fix & Adversarial / Regression Test:** Short-circuit `combine()` and `finalize()` on `if ctx.is_cancelled()` (clearing staged/global state, sealing empty `SpoolBuffer`, and returning `Ok(())`) in all 6 sinks, and poll `ctx.is_cancelled()` periodically inside `HashJoinTable::build`, join probe/INLJ loops, and per-function loop in `WindowSink::finalize`. Add cancellation tests verifying empty sealed output and prompt abort for every breaker.

### F-012
- **Severity:** `High` | **Confidence:** `High` | **Category:** `test-gap` | **Req ID:** `R12`
- **Location:** `src/exec/pipeline/join.rs:1301-1499`, `src/exec/pipeline/agg.rs:1252-1562`, `src/exec/pipeline/sort.rs:498-661`, `src/exec/pipeline/window.rs:1289-1474`, `src/index/key.rs:789-850`
- **Issue & Concrete Failure Scenario:** Only 6 unit tests cover ~5,500 lines of critical query execution code, with major blind spots and broken assertions:
  - `join.rs`: 1 test total; comment at `:1341` claims `-0.0` is tested, yet neither `-0.0` nor `0` appears in the data (`:1332-1350`); `inner`/`inner_ns`/`single` only assert `.len()`; **0% coverage** of `IndexNestedLoopJoinOp` (`:985-1198`), `residual_on`, `Single` >1 match error, non-nullable schemas, `Cross`, `probe_fallback`, parallel workers, chunking, early-stop, and cancellation.
  - `agg.rs`: 2 tests total; `AVG` (col 5) is computed and commented (`:1403, 1408`) but **never asserted**; `DistinctSink` hardcodes `worker_threads: 1` (`:1522`), leaving parallel `combine` untested; 8 of 9 `Min`/`Max` types, `SumU64`/`SumF64`, empty grouped agg, and 0-col batches untested.
  - `sort.rs`: `topk_compacts_over_large_input_stream` (`:610-660`) pushes 10,000 rows to 4 workers (~2,500/worker), which is **below** `compact_threshold = 4096` (`:450`), so `TopKLocal::compact()` does not reliably run; `Dynamic`, `limit = 0`, `offset >= N`, `n = 1` fallible expr, multi-col sort, and chunking are untested.
  - `window.rs`: 1 test total on 4 **already-sorted** rows (`is_identity == true`), so `reorder_batch`'s `take` path (`:417-418`), 7 of 13 `WindowFuncKind`s (`LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `COUNT*`, `COUNT`, `AVG`, `MIN`, `MAX`), `Dynamic` fallback, empty frames, `RANGE` vs `ROWS`, overflow, and parallel workers have 0% coverage.
  - `key.rs`: only 2 of 10 Arrow types tested (`Float64`, `Utf8View`), no composite `DESC` varlen key test, no sliced-array test.
- **Evidence:** Direct line inspection of all 5 test modules cited above.
- **Recommended Fix & Adversarial / Regression Test:** Implement the high-leverage adversarial test suite in §6 below.

### F-013
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R3, R4, R5, R6, R9, R10, R11`
- **Location:** `src/exec/pipeline/join.rs:376, 458, 562, 633, 718-975, 1064`; `src/exec/pipeline/agg.rs:952-1010`; `src/exec/pipeline/sort.rs:186-225, 256-495`; `src/exec/pipeline/window.rs:47-144`
- **Issue & Concrete Failure Scenario:** While `DistinctSink` handles Z-set `ExecBatch.weights`, every other Component 5 operator (`HashJoin*`, `NestedLoopJoin*`, `IndexNestedLoopJoinOp`, `HashAggregateSink`, `SortSink`, `TopKSink`, `WindowSink`) silently strips `batch.weights` via `batch.batch` and emits `ExecBatch::new(...)` (`weights: None`), turning negative/zero/multiplicity Z-set rows into `+1` rows without error.
- **Evidence:** `sort.rs:199, 399, 415, 448, 157`; `window.rs:86, 138`; `join.rs:376, 562, 826`; `agg.rs:954-1009` (never inspects `batch.weights`).
- **Recommended Fix & Adversarial / Regression Test:** Preserve `ExecBatch` weights lockstep in `SortSink`, `TopKSink`, and `WindowSink` using `ExecBatch::concat` / `ExecBatch::take` (zero cost when `weights` is `None`). In `HashAggregateSink` and join operators, either propagate Z-set weights accurately or explicitly fail closed (`if batch.weights.is_some() { return Err(Error::Unsupported(...)); }`). Add weighted-batch regression tests for all breakers.

### F-014
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R2, R6, R7, R11`
- **Location:** `src/exec/pipeline/agg.rs:123-153, 387-417, 707-716, 789-834, 1017-1052, 1137-1221`; `src/exec/pipeline/join.rs:376, 562`
- **Issue & Concrete Failure Scenario:**
  1. `DistinctSink` calls `take::take_record_batch` (`agg.rs:1144, 1184, 1214`) without `compact_byte_view_record_batch`, pinning dead backing buffers of duplicate and `EXCEPT`-eliminated long `Utf8View`/`BinaryView` rows across `kept_batches` and every emitted output chunk. `HashJoinBuildSink`/`NestedLoopJoinBuildSink` (`join.rs:376, 562`) similarly buffer uncompacted view batches.
  2. `HashAggregateSink::finalize` (`agg.rs:1018-1051`) clones every group/accumulator `Vec` via `to_arrow_array(&self)` instead of taking ownership, doubling peak memory, and both `HashAggregateSink` and `DistinctSink` leave their full hash tables (`key_map`, `CountDistinct` sets, `kept_batches`) resident in `self.global` until the entire pipeline DAG drops. `ColAggAcc::merge_group` (`:712-716`) clones `OrdValue` strings instead of draining owned `other`.
- **Evidence:** `agg.rs:125-131, 389-395, 712-716, 1018-1051, 1144, 1184, 1192-1220`; `join.rs:376, 562`.
- **Recommended Fix & Adversarial / Regression Test:** Call `compact_byte_view_record_batch` on retained/emitted view batches in `DistinctSink` and join build sinks. Take ownership via `std::mem::replace` in `HashAggregateSink::finalize` and `DistinctSink::finalize`, convert `to_arrow_array` to consuming `into_arrow_array(self)`, and `.drain()` `CountDistinct` sets during `merge_group`. Add a `DistinctSink` long-`Utf8View` memory-bound test.

### F-015
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R6`
- **Location:** `src/exec/pipeline/agg.rs:447-479`
- **Issue & Concrete Failure Scenario:** `VecAggSpec` includes `pub distinct: bool` and the SQL binder (`src/sql/binder.rs:4463-4522`) permits `SUM(DISTINCT x)` and `AVG(DISTINCT x)`, but `ColAggAcc::new` only inspects `spec.distinct` for `AggKind::Count` and silently ignores it for `AggKind::Sum` and `AggKind::Avg`, returning wrong totals (`SUM(DISTINCT [10, 10, 20]) -> 40` instead of `30`).
- **Evidence:** `agg.rs:450-475` checks `if spec.distinct` exclusively inside `AggKind::Count`.
- **Recommended Fix & Adversarial / Regression Test:** Support per-group `HashSet<OrdValue>` deduplication for `Sum`/`Avg` when `spec.distinct` is true (or reject `distinct: true` on non-`Count` with `Error::Unsupported` rather than returning silent wrong results). Add unit tests for `SUM(DISTINCT x)` and `AVG(DISTINCT x)`.

### F-016
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R7, R11`
- **Location:** `src/exec/pipeline/agg.rs:1061, 1124-1127, 1164-1167`
- **Issue & Concrete Failure Scenario:** `DistinctSink` accumulates per-key net Z-set weights in `i64` with `checked_add`. Cancelling large weights for the same key (e.g., `[i64::MAX, 1, -1]`, true net weight `= i64::MAX > 0`) spuriously fail with `Z-set weight overflow in DISTINCT` depending on batch order or parallel worker scheduling.
- **Evidence:** `agg.rs:1061` (`HashMap<Vec<u8>, (i64, usize)>`), `:1125-1127`, `:1165-1167`.
- **Recommended Fix & Adversarial / Regression Test:** Store net weights in `i128` (`HashMap<Vec<u8>, (i128, usize)>`) with `i128::checked_add`. Add a parallel `DistinctSink` test with `[i64::MAX, 1, -1]` verifying survival regardless of batch ordering.

### F-017
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R10, R11`
- **Location:** `src/exec/pipeline/window.rs:132-140`
- **Issue & Concrete Failure Scenario:** When `input_schema` has 0 columns, `n > 0` rows arrive, and `self.funcs` is empty, `out_cols` is empty. `RecordBatch::try_new(output_schema, vec![])` produces a `RecordBatch` with `num_rows() == 0`, causing `full_out.slice(offset, len)` at `:138` to panic immediately (`offset + length > num_rows`).
- **Evidence:** `window.rs:132` omits the `zero_col_record_batch` check present in `sort.rs:151-152` and `agg.rs:1028-1029`.
- **Recommended Fix & Adversarial / Regression Test:** If `out_cols.is_empty()`, build `full_out` with `zero_col_record_batch(Arc::clone(&self.output_schema), n)?`. Add a 0-column, 0-func `WindowSink` test with `n = 5`.

### F-018
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R9`
- **Location:** `src/exec/pipeline/sort.rs:41-43`
- **Issue & Concrete Failure Scenario:** `sort_batch_indices` returns early on `if n <= 1 || order_by.is_empty()` before evaluating `order_by` expressions. On a 1-row table, `SELECT x FROM t ORDER BY 1 / x` (with `x = 0`), `ORDER BY CAST('bad' AS INT64)`, or `ORDER BY $99` silently succeeds in `SortSink`, diverging from `n >= 2` rows and `TopKSink` (with finite `LIMIT`).
- **Evidence:** `sort.rs:41-43` precedes the `ob.expr.eval(batch, params)?` loop at `:47-53`.
- **Recommended Fix & Adversarial / Regression Test:** When `n == 1 && !order_by.is_empty()`, still evaluate `for ob in order_by { ob.expr.eval(batch, params)?; }` before returning `Ok(indices)`. Add a 1-row `SortSink` test with `ORDER BY 1 / 0` asserting `Err(Error::SqlExec(_))`.

### F-019
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R2`
- **Location:** `src/exec/pipeline/join.rs:50-58, 195-222, 256-278`
- **Issue & Concrete Failure Scenario:** `HashJoinTable` uses fixed unkeyed FNV-1a hashing with open-addressed linear probing, enabling deterministic hash-collision flooding ($O(N^2)$ CPU DoS) on attacker-controlled join keys and poor clustering on sequential big-endian integer keys.
- **Evidence:** `join.rs:50-58` hardcodes FNV-1a constants `0xcbf2_9ce4_8422_2325` / `0x0100_0000_01b3`.
- **Recommended Fix & Adversarial / Regression Test:** Seed hashing per `HashJoinTable` using `std::collections::hash_map::RandomState` (or a randomly keyed wyhash/siphash).

### F-020
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `concurrency` | **Req ID:** `R11`
- **Location:** `src/exec/pipeline/join.rs:344-348, 383, 389, 397, 531-535, 569, 575, 577`
- **Issue & Concrete Failure Scenario:** `HashJoinState::table()` and `NestedLoopJoinState::right_batch()` panic via `.expect(...)` if probe runs after a cancelled/skipped build; `let _ = self.state.table.set(tbl)` silently drops new state if `finalize()` is ever called twice on a reused state; `staged.lock().unwrap()` panics on poisoned mutexes.
- **Evidence:** `join.rs:345-347, 397, 532-534, 577`.
- **Recommended Fix & Adversarial / Regression Test:** Return `Result<&HashJoinTable>` / `Result<&RecordBatch>`, return `Err` if `OnceLock::set` fails, and map lock poisoning to `Error::SqlExec`.

### F-021
- **Severity:** `Medium` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R6, R9, R10`
- **Location:** `src/exec/pipeline/agg.rs:1243-1248`
- **Issue & Concrete Failure Scenario:** Latent cross-module seam defect: `pub(crate) fn encode_columnar_sort_key` handles `ColumnarValue::Dynamic(vals)` by calling `encode_value_ordered` per element without normalizing cross-numeric types (`UInt64(5)` encodes as `[0x01, 0x00, ...]` sorting before `Int64(-100)` `[0x01, 0x7F, ...]`; `Int32` 5B vs `Int64` 9B corrupts multi-column keys) or rejecting incomparable types (`Int64` vs `VarChar`). All 3 current callers (`sort.rs:55, 413`, `window.rs:203`) guard with `if !has_dynamic`, preventing immediate reachability, but the public crate helper is broken if invoked directly.
- **Evidence:** `agg.rs:1243-1248` vs `sort.rs:55, 413` and `window.rs:203`.
- **Recommended Fix & Adversarial / Regression Test:** Either return `Err(Error::Unsupported("encode_columnar_sort_key does not support Dynamic values"))` so callers cannot silently misuse it, or normalize numeric `Dynamic` values via a canonical order-preserving `SqlNumber` key and validate type compatibility. Add a unit test directly targeting `encode_columnar_sort_key` with mixed-type `Dynamic` input.

### F-022
- **Severity:** `Low` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R2, R5, R6, R10`
- **Location:** `src/exec/pipeline/join.rs:299, 407, 1006-1042, 1079-1091`; `src/exec/pipeline/agg.rs:458, 523, 926-942`; `src/exec/pipeline/window.rs:454, 460, 593, 714`
- **Issue & Concrete Failure Scenario:** Missing defensive API invariant checks across breaker constructors/helpers:
  1. `HashJoinProbeOp` duplicates `null_safe` (`join.rs:407`) instead of reading `state.null_safe` and omits `left_keys.len() == state.right_keys.len()` (OOB panic at `:299` in `probe_fallback`).
  2. `IndexNestedLoopJoinOp::new` accepts `JoinKind::Mark { is_in: true }` (where a `NULL` left probe key hits `coerce_index_eq_value -> Ok(None)` at `:1086`, returning `Some(false)` instead of `NULL`) and zips key/widen vectors without verifying equal lengths.
  3. `HashAggregateSink::new` omits `group_by.len() == group_types.len()` (OOB panic at `agg.rs:986`) and `arg.is_some()` checks for non-`CountStar` (`.unwrap()` panic at `:523`); both `ColAggAcc::new` (`agg.rs:458`) and `eval_window_sum` (`window.rs:714`) accept `Float32`/`Int32` `output_type` while emitting `Float64Array`/`Int64Array`.
  4. `WindowSink::resolve_frame_bounds` (`window.rs:454, 460`) silently treats `RANGE` `Preceding(n)`/`Following(n)` as `UNBOUNDED` instead of returning `Err`, and `wf.args[0]` panics on empty `args`.
- **Evidence:** Exact lines cited above.
- **Recommended Fix & Adversarial / Regression Test:** Reuse `&self.state.null_safe`, validate vector/arg arities and rejected `JoinKind`/`WindowFrameUnits::Range` numeric bounds explicitly, and return `Err` on mismatched `output_type` instead of panicking or silently altering semantics.

### F-023
- **Severity:** `Low` | **Confidence:** `High` | **Category:** `security` | **Req ID:** `R1`
- **Location:** `src/index/key.rs:133`
- **Issue & Concrete Failure Scenario:** `pub fn encode_sort_key_column` validates `array.len() == row_keys.len()` only via `debug_assert_eq!`. In release builds, `row_keys.len() > array.len()` panics OOB on typed arrays or pushes spurious `null_tag`s for `ArrowDataType::Null`; `row_keys.len() < array.len()` silently encodes only a prefix.
- **Evidence:** `src/index/key.rs:133`: `debug_assert_eq!(array.len(), row_keys.len());`.
- **Recommended Fix & Adversarial / Regression Test:** Replace with `if array.len() != row_keys.len() { return Err(Error::InvalidSchema(...)); }` and test both mismatch directions.

### F-024
- **Severity:** `Low` | **Confidence:** `High` | **Category:** `bug` | **Req ID:** `R8`
- **Location:** `src/exec/pipeline/sort.rs:364, 269`
- **Issue & Concrete Failure Scenario:** When `limit == 0` and `offset` is large (e.g., `LIMIT 0 OFFSET 100000`), `heap_cap = offset.saturating_add(limit)` equals `offset`, pre-allocating a `BinaryHeap` of capacity `65_537` per worker thread even though `consume` immediately returns `Ok(false)`.
- **Evidence:** `sort.rs:364` (`offset.saturating_add(limit)` without `if limit == 0 { 0 }`).
- **Recommended Fix & Adversarial / Regression Test:** Set `let heap_cap = if limit == 0 { 0 } else { offset.saturating_add(limit) };` and test `LIMIT 0 OFFSET 100_000`.

---

## 5. Prioritized Remediation Plan

### Tier 1: Must-Fix (Critical / High / Missing Req)
1. **Schema & Nullability Correctness in Joins (`F-001`, `F-003`):**
   - Fix `build_single_join_batch` to use per-column `take::take` + `output_schema`, fix `concat_record_batches` to enforce `schema` on single-batch inputs, and emit `JoinKind::Left` matched chunks with `output_schema`.
2. **Dynamic / Cross-Batch Key Handling & Fallible Sort Safety (`F-002`, `F-010`, `F-021`):**
   - Track per-column observed `DataType` in `TopKLocal` to trigger `fallback_dynamic` before raw-byte comparison on cross-batch type changes.
   - Replace `slice::sort_by` on `Dynamic` paths in `sort.rs` and `window.rs` with a fallible merge sort (no `driftsort` `Ord`-violation panics); use `OrdValue` for `Dynamic` `PARTITION BY` in `window.rs`.
   - Harden `encode_columnar_sort_key` against `Dynamic` misuse.
3. **Cancellation Contract Across All Breakers (`F-011`):**
   - Add `ctx.is_cancelled()` guards to `combine()` and `finalize()` of all 6 sinks (`HashJoinBuildSink`, `NestedLoopJoinBuildSink`, `HashAggregateSink`, `DistinctSink`, `SortSink`, `TopKSink`, `WindowSink`) and inside join build/probe/INLJ and window loops so cancelled queries never waste O(N log N) work or publish partial results.
4. **Window Semantics Parity (`F-008`, `F-009`):**
   - Move `resolve_frame_bounds` arithmetic to `i128` to eliminate `isize` overflow/wrap-around.
   - Gate fallible `LAG`/`LEAD` default & value evaluation (and fallible frame arguments) to active/referenced rows using `VecExpr::is_fallible()`.
5. **Parallel Determinism (`F-006`):**
   - Widen `SumI64` accumulators in `HashAggregateSink` and `WindowSink` to `i128` with a single `i64::try_from` check per group/frame.
6. **Memory, Overflow & Streaming Bounds (`F-004`, `F-005`, `F-007`):**
   - Fix `HashJoinTable` `key_spans` to `(usize, usize)`, deduplicate stored key bytes, and replace unchecked `as u32` casts / `u32` sums with checked conversions across `join.rs`, `sort.rs`, `window.rs`.
   - Stream/flush candidate chunks in `HashJoinProbeOp`, `IndexNestedLoopJoinOp`, and `NestedLoopJoinProbeOp` at `target_batch_size`, short-circuit `Semi`/`Anti` in INLJ, and chunk final join batches.
   - Call `compact_byte_view_record_batch` in `TopKLocal::compact` and `into_surviving_batch`.
7. **Component 5 Unit & Adversarial Test Suite (`F-012`):**
   - Add the adversarial tests in §6 across all 5 files before checking off Component 5.

### Tier 2: Optional / Polish (Medium / Low)
1. **Z-Set Weight Contract Consistency (`F-013`, `F-016`):**
   - Preserve `ExecBatch.weights` lockstep in `SortSink`, `TopKSink`, and `WindowSink`; preserve or fail closed in `HashAggregateSink` and joins; widen `DistinctSink` net weights to `i128`.
2. **Memory Footprint & Buffer GC Polish (`F-014`, `F-024`):**
   - Compact `Utf8View`/`BinaryView` in `DistinctSink` and join build sinks; take ownership via `std::mem::replace` + consuming `into_arrow_array(self)` in `HashAggregateSink`/`DistinctSink::finalize`; avoid `heap_cap` pre-allocation when `limit == 0`.
3. **Edge-Case & Security Hardening (`F-015`, `F-017`, `F-018`, `F-019`, `F-020`, `F-022`, `F-023`):**
   - Support or reject `SUM`/`AVG(DISTINCT)` explicitly; fix 0-col 0-func `WindowSink` panic; evaluate `order_by` on `n == 1` in `SortSink`; randomize `HashJoinTable` hash seed; return `Result` instead of `.expect()`/`.unwrap()` in join states; enforce constructor/arity invariants and `array.len() == row_keys.len()` in `encode_sort_key_column`.

---

## 6. High-Leverage Adversarial / Differential Tests to Add

1. **`join.rs` — `Single` & `Left` non-nullable right schema parity (`F-001`, `F-003`):** `right_schema` with `nullable = false` PK column, 1 build batch (and 2+ build batches), mixed matched/unmatched left rows across `HashJoin`, `NestedLoopJoin`, and `IndexNestedLoopJoin`; concatenate all `Left` output batches with `concat_batches(&output_schema, ...)`.
2. **`sort.rs` — Cross-batch `COALESCE`/`CASE` `TopKSink` differential test (`F-002`):** Batch 0 all non-null `Int32(5)`, Batch 1 all-null `Int32` falling back to `Scalar(Int64(100))`, plus `CASE WHEN b THEN Int64(-100) ELSE UInt64(5) END` across homogeneous-per-batch inputs; assert `TopKSink` matches `SortSink`.
3. **`sort.rs` & `agg.rs` — `Utf8View`/`BinaryView` compaction memory bound (`F-007`, `F-014`):** Single-threaded `TopKSink(limit=5)` over 20 batches x 1,000 rows of 256B strings in reverse order (deterministically triggering `compact()` >= 4 times) and `DistinctSink` over 100 batches of 1,024 long strings with 2 distinct keys; assert output `data_buffers()` memory is O(k) / O(distinct), not O(N).
4. **`agg.rs` & `window.rs` — Parallel cancelling `SUM(Int64)` equivalence (`F-006`):** Morsels `[[i64::MAX], [1], [-10]]` and `[[-9223372036854775803], [-10], [30]]` under `worker_threads = 1` vs `4` across all permutations; assert exact `i64::MAX - 9` / `i64::MIN + 25` without spurious overflow, plus `Err` on `[i64::MAX, i64::MAX, -1]`.
5. **`window.rs` — Large `ROWS` frame bounds & `LAG`/`LEAD` short-circuiting (`F-008`, `F-009`):** `ROWS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING` / `Preceding(u64::MAX)` over 3 rows; `LAG(x, 1, 100/y)` with `y = 0` on in-bounds rows, `LAG(x, 0, 1/0)`, `LAG(x, NULL, 1/0)`, and `LAG(100/x, 1, 0)` with `x = 0` on the last row.
6. **`sort.rs` & `window.rs` — `Dynamic` mixed-type `driftsort` safety (`F-010`):** 64 rows with `Dynamic` `CASE` mixing `Int64` and `VarChar`: assert `ORDER BY` returns clean `Err(Error::SqlExec(_))` (no panic) in `SortSink`/`TopKSink`/`WindowSink`, and `WindowSink` `PARTITION BY` partitions cleanly.
7. **All breakers — Pre-cancel and mid-run `ctx.cancel()` test (`F-011`):** Cancel `ctx` before `combine`/`finalize` for all 7 sinks; assert `Ok(())` and empty sealed output (no partial sorted rows, no uncancelled `EXCEPT` rows, no synthetic ungrouped `[0, NULL]` row).
8. **`join.rs` — Skewed join + `LIMIT` early stop, `INLJ` MVCC end-to-end, `Mark { is_in: true }` 3VL, & canonical float extremes (`F-005`, `F-012`):** Test `-0.0` vs `+0.0`, `Float32(NaN)` vs `Float64(NaN)`, `-NaN` vs `+NaN`, `u64::MAX` vs `f64`, `Timestamp` vs `VarChar` (`probe_fallback`), `Single` >1 match across chunk boundaries, `Mark { is_in: true }` on empty build + NULL left key (`false`), and real-DB `IndexNestedLoopJoinOp` with MVCC-invisible rows, `right_widen_exprs`, `right_filters`, and `residual_on`.
9. **`key.rs` — Exhaustive 10-type, 4-mode, sliced-array & composite `DESC` varlen test (`R1`, `F-012`, `F-023`):** Verify `encode_sort_key_column` matches `encode_value_ordered` for all 10 Arrow types (`Null`, `Boolean`, `Int32`, `Int64`, `UInt64`, `Float32`, `Float64`, `Timestamp`, `Utf8View`, `BinaryView`) across all 4 `(asc, nulls_first)` modes, sliced arrays, and 2-column `(VarBytes DESC, Int64 ASC)` with prefix/NUL pairs (`""`, `"\0"`, `"a"`, `"a\0"`, `"ab"`, `"\xff"`).
10. **All breakers — 0-column, empty-input, weighted-batch, and parallel `DistinctSink` parity (`F-012`, `F-013`, `F-016`, `F-017`, `F-018`):** 0-col `WindowSink` with 0 funcs, 1-row `SortSink` with `ORDER BY 1/0`, parallel (`worker_threads = 4`) `DistinctSink` with cross-worker `EXCEPT` cancellation and `[i64::MAX, 1, -1]` weights, and `AVG`/`MIN`/`MAX` assertions across all 9 `DataType`s.

---

## 7. Unverified Areas & Remaining Uncertainties

- **Runtime build / test execution:** Per review-only instructions, no `cargo build`, `cargo test`, or `cargo clippy` commands were executed against `1ae5d85`. All findings were verified via static code inspection of the exact `1ae5d85` snapshot.
- **Component 6 planner wiring:** In commit `1ae5d85`, `src/sql/planner.rs` still lowers queries to legacy `QueryNode` (Component 6 was not yet implemented). Consequently, live planner contracts—such as whether `planner.rs` passes `combined_schema` with non-nullable right fields into `HashJoinProbeOp` (`F-001`, `F-003`), passes `VecAggSpec.output_type = Float32`/`Int32` (`F-022`), or routes weighted batches into non-`Distinct` breakers (`F-013`)—were inferred from operator APIs, doc comments, and existing `PlanGraph`/binder types rather than observed end-to-end call sites.
- **`VectorizedOp::can_amplify` trait method:** Mentioned in the updated Phase 3 plan (§3), but `VectorizedOp` in `src/exec/pipeline/mod.rs` at commit `1ae5d85` does not declare `can_amplify`, so join amplification signaling could not be audited at this commit.
- **Later commits (`1ae5d85..HEAD`):** Subsequent commits on `main` modified `join.rs`, `agg.rs`, `sort.rs`, `window.rs`, and `mod.rs`; this report strictly audits `1ae5d85` and does not evaluate whether later commits already remediated any subset of these findings.
