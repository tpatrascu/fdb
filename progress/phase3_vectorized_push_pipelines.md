# Phase 3 Plan & Progress: In-Memory Vectorized Push Pipelines

Source spec: [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../specs/vectorized_optimizer_dbsp_spine_spec.md) (§4, §7, §10.1, §10.3 & §11 Phase 3)

## Design Decisions (No Backward Compatibility)

1. **Full Cutover to Vectorized Push Pipelines (Delete Legacy Row Query Engine):**
   - Delete `src/sql/join.rs`, `QueryNode`, and all row-oriented query execution in `src/sql/executor.rs` (`eval_query_node`, `AggAcc`, `execute_hash_aggregate`, `execute_sort`, `execute_window`, `eval_spools`).
   - All `SELECT` queries, CTEs, subqueries, set operations, joins, aggregates, windows, `ORDER BY`/`TopK`, and the scan/query inputs of `InsertSelect`, `ScanUpdate`, and `ScanDelete` lower directly from the optimized `PlanGraph` into a reusable immutable `PipelinePlan` (DAG of push pipelines) and execute strictly over Arrow 60 `ExecBatch`es.
   - Keep lightweight scalar `eval_expr` (`src/sql/expr.rs`) **only** for 1-row OLTP fast paths (`PointGet`, `ValuesInsert`, `PointUpdate`, `PointDelete`, DML `RETURNING`, `ON CONFLICT`, constant/bound evaluation), for the per-row `SET` assignments of `ScanUpdate` (its row-oriented **write** loop is out of scope here per Design Decision §1, which scopes this component to the *scan/query inputs* of `InsertSelect`/`ScanUpdate`/`ScanDelete`; parity with `VecExpr` is guaranteed by the differential suite in `src/exec/vec_expr.rs`), and for differential tests verifying exact parity against `VecExpr`.
2. **Unify `DbConfig::scan` into `DbConfig::exec: ExecutionConfig`:**
   - Replace `DbConfig::scan: PaxScanConfig` with `DbConfig::exec: ExecutionConfig` (`worker_threads`, `target_batch_size`, `cursor_chunk_leaves`, plus Phase 4/5 configuration fields `memory_limit_bytes`, `spill_trigger_ratio`, `spill_dir`, `spine_mem_budget_bytes` with spec defaults).
   - Provide `ExecutionConfig::pax_scan_config(&self) -> PaxScanConfig` for `PaxRangeCursor` and update existing `DbConfig` literals across `src/` and `tests/` directly.
   - Add `ExecutionStats` (`rows_scanned`, `batches_processed`, `pipelines_executed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`) exposed on `SqlSession::last_exec_stats()` and `SqlBatchStream::stats()`.
3. **Exact `fdb` Semantics in `VecExpr` (Zero Semantic Regressions):**
   - Internal `ColumnarValue::{Array(ArrayRef), Scalar(Value), Dynamic(Vec<Value>)}`:
     - Common path stays 100% in Arrow `ArrayRef` + `Scalar` using `arrow_arith`, `arrow_ord`, and `arrow_select` kernels.
     - `Float32`/`Float64` comparisons use tight typed slice loops with `f32::total_cmp` / `f64::total_cmp` (`-0.0 < +0.0`, `-0.0 = +0.0` is `false`, NaN orders by bit pattern).
     - Integer arithmetic uses checked Arrow kernels (`add_checked`/`sub_checked`/`mul_checked`) and checked `div`/`rem`; float `Div`/`Mod` explicitly reject `0.0` / `-0.0` with `Error::SqlExec("division by zero")`.
     - Short-circuiting & error safety: `AND`, `OR`, `CASE WHEN`, `COALESCE`, and `IN` evaluate fallible branches **only** on active/unresolved rows so untaken branches (`CASE WHEN y != 0 THEN x / y ELSE 0 END`, `FALSE AND (1/0 = 1)`) never error.
     - `ColumnarValue::Dynamic(Vec<Value>)` handles rare heterogeneous-type runtime expressions (e.g. `CASE WHEN b THEN CAST($1 AS UINT64) ELSE $2 END` with `UInt64` + `Float64` or untyped mixed `$1`/`$2` params) without precision loss on `u64::MAX`, coercing cleanly when projected into a typed `RecordBatch`.
4. **Unified Z-Set `ExecBatch` & Eliminating Special-Case `ZSetDistinct`:**
   - `ExecBatch { batch: RecordBatch, weights: Option<Int64Array> }` carries `None` (implicit `+1` OLAP fast path) or `Some(w)` (signed Z-set multiplicity).
   - `EXCEPT` (`Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))`) executes cleanly via `NegateOp` (setting `weights = -1`) feeding into the unified `DistinctSink` (summing weights and emitting rows with net weight `> 0`), eliminating any special-case `ZSetDistinct` node.
5. **Synchronous Morsel-Driven Scheduler (`std::thread::scope`, Zero `tokio`):**
   - `PipelinePlan` is an immutable blueprint stored in `PreparedStatement`; each execution creates fresh per-invocation runtime state so `PreparedStatement` remains safely reusable across calls with different `params`.
   - When `worker_threads <= 1`, source is non-parallel, or `morsel_count <= 1`, pipelines execute **inline on the caller's thread** with zero thread-spawn overhead.
   - When `worker_threads > 1` and `morsel_count > 1`, workers execute inside `std::thread::scope`, borrowing `&ExecContext` (including `&OwnedTransaction` with its consistent MVCC `Snapshot` and `&[Value]` params) with per-worker `LocalState`, atomic morsel claiming, early-stop `AtomicBool` cancellation, and deterministic `combine()` + `finalize()`.
6. **Streaming `SqlBatchStream<'a>` & RAII `ReadOnlyGuard`:**
   - `SqlSession::execute_stream` / `execute_stream_params` / `execute_prepared_stream` return `SqlBatchStream<'a>` implementing `Iterator<Item = Result<ExecBatch>>`.
   - Upstream breaker pipelines run to completion up front; the final pipeline streams `ExecBatch`es lazily on demand without materializing full result sets.
   - Outside an explicit `BEGIN` block, `ReadOnlyGuard` owns the autocommit `OwnedTransaction` and calls `finish_readonly()` on `Drop`, guaranteeing early-stops, errors, or dropped streams never leak `TxnManager::oldest_active_read_ts()`.

## Progress Checklist

- [x] **Component 1:** `ExecutionConfig`, `ExecutionStats`, and `ExecBatch` (`src/exec/batch.rs`, `src/exec/mod.rs`, `src/db.rs`, `src/lib.rs`) — unify `DbConfig::scan` into `DbConfig::exec: ExecutionConfig`, implement `ExecBatch` (lockstep `filter`/`take`/`slice`/`concat`/`negate`/`drop_zero_weights`/`compact_views`, 0-column batch support, `ExecBatchCoalescer`, `rows_to_record_batch` / `extract_value_at` converters)
- [x] **Component 2:** Vectorized Expression Evaluator (`src/exec/vec_expr.rs`) — `VecExpr` lowering from `MirExpr`/`BoundExpr`, `ColumnarValue`, Arrow 60 checked arithmetic, `total_cmp` float & exact cross-numeric `SqlNumber` comparisons, Kleene 3-valued booleans with fallible-branch short-circuiting, `BETWEEN`, `IN`, linear-time `LIKE`/`ILIKE` over `StringViewArray` slices, active-row `CASE`, `CAST`, and all `ScalarFunc`s
- [x] **Component 3:** Synchronous Push-Pipeline Traits, `ExecContext`, and Morsel Scheduler (`src/exec/pipeline/mod.rs`, `src/exec/pipeline/scheduler.rs`, `src/exec/pipeline/plan.rs`) — `PipelineSource`, `VectorizedOp`, `PipelineSink`, opaque boxed adapters (`BoxedSource`/`BoxedOp`/`BoxedSink`), `Pipeline` / `PipelinePlan` / `PipelineBatchIter`, single-thread inline & `std::thread::scope` parallel morsel scheduler (`execute_pipeline`, `execute_pipelines`, `execute_pipeline_plan`, `open_pipeline_plan_stream`) with cancellation (`Error::Cancelled`) & `ExecutionStats`
- [x] **Component 4:** Sources & Streaming Operators (`src/exec/pipeline/scan.rs`, `src/exec/pipeline/spool.rs`) — `PaxMorselSource` (`split_table_morsels` + `PaxRangeCursor` + pushed `ColumnPredicate`/`VecExpr`), `IndexScanSource`, `ViewScanSource`, `ValuesSource`, `EmptySource`, `ConcatSource`, `SpoolSource`/`CteSpoolSink`, `FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`, `ResultSink`
- [x] **Component 5:** Vectorized Pipeline Breakers (`src/exec/pipeline/join.rs`, `src/exec/pipeline/agg.rs`, `src/exec/pipeline/sort.rs`, `src/exec/pipeline/window.rs`) — `HashJoin` (`Inner`/`Left`/`Semi`/`Anti`/`Cross`/`Single`/`Mark { is_in }`, canonical numeric & `null_safe` keys, flat-chain hash table), `NestedLoopJoin`, `IndexNestedLoopJoinOp`, `HashAggregate` (SoA columnar accumulators + parallel pre-agg + ungrouped fast path), unified Z-set `DistinctSink`, order-preserving key encoder (`src/index/key.rs` DESC/`NULLS FIRST` support), `SortSink` & O(k) `TopKSink`, and sorted-partition vectorized `WindowSink`
- [x] **Component 6:** Planner, Executor & Session Cutover (`src/sql/planner.rs`, `src/sql/executor.rs`, `src/sql/mod.rs`, delete `src/sql/join.rs`) — lower optimized `PlanGraph` directly into `PipelinePlan`, update `EXPLAIN` formatting, wire `ReadOnlyGuard` + `SqlSession::execute_stream*` + `SqlBatchStream`, cut `InsertSelect`/`ScanUpdate`/`ScanDelete` over to `PipelinePlan`, and remove legacy row query code
- [x] **Component 7:** Unit, Differential & Integration Tests (`src/exec/batch.rs`, `src/exec/vec_expr.rs`, `src/exec/pipeline/*`, `tests/vectorized_exec_tests.rs`, update `DbConfig::scan` test sites) — differential scalar-vs-vectorized expression tests on all edge cases (`-0.0`, `+0.0`, `NaN`/`-NaN`, `i32`/`i64`/`u64` `MIN`/`MAX`, overflow, div-by-zero, short-circuiting, `NULL`, long `Utf8View` overflow strings), parallel (`worker_threads = 4`) vs single-thread (`worker_threads = 1`) equivalence tests, `execute_stream` early-drop MVCC horizon leak tests, and full existing SQL test suite verification
- [x] **Verification:** `cargo test --locked --all-targets`, `cargo test --locked --release --all-targets`, `cargo clippy --locked --all-targets` (0 warnings in touched files), and scoped `cargo fmt --all -- --check`

## Detailed Component Breakdown

### 1. `ExecutionConfig`, `ExecutionStats` & `ExecBatch` (`src/exec/batch.rs`, `src/exec/mod.rs`, `src/db.rs`)
- **`ExecutionConfig`** (in `src/exec/mod.rs`, re-exported from `src/lib.rs`, field `exec` on `DbConfig`):
  - `memory_limit_bytes: usize` (default 512 MiB)
  - `spill_trigger_ratio: f64` (default 0.75)
  - `spill_dir: Option<PathBuf>` (default `None`)
  - `worker_threads: usize` (default `available_parallelism().unwrap_or(1).max(1)`)
  - `target_batch_size: usize` (default 4096)
  - `cursor_chunk_leaves: usize` (default 64)
  - `spine_mem_budget_bytes: usize` (default 32 MiB)
- **`ExecutionStats`** (atomic counters during execution, snapshotted into `ExecutionStats`):
  - `rows_scanned`, `batches_processed`, `pipelines_executed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`.
- **`ExecBatch`** (`src/exec/batch.rs`):
  - `{ pub batch: RecordBatch, pub weights: Option<Int64Array> }` with invariant: if `Some(w)`, `w.len() == batch.num_rows()` and `w.null_count() == 0`.
  - Full 0-column batch support (`RecordBatchOptions::new().with_row_count(Some(n))`) across `filter`, `take`, `slice`, `concat`, and `ExecBatchCoalescer`.
  - Lockstep `filter`, `take`, `slice`, `concat` (promoting `None` weights to `+1`s if any input carries `Some`), `negate`, `drop_zero_weights`, `compact_views`.
  - Columnar conversion helpers: `rows_to_record_batch`, `record_batch_to_rows` / `append_exec_batch_rows`, `arrow_schema_from_metas`, `value_to_array`.

### 2. Vectorized Expression Evaluator (`src/exec/vec_expr.rs`)
- **`VecExpr`** compiled directly from `MirExpr` (with `ColId -> usize` slot map) or `BoundExpr`:
  - Tracks static `is_fallible(&self) -> bool` so infallible `AND`/`OR`/`CASE`/`COALESCE`/`IN` run at full SIMD width without active-index slicing, while fallible subexpressions (division, modulo, checked integer arithmetic, `Cast`, `Substring`, `Param`) run strictly on active rows.
  - `eval(&self, batch: &RecordBatch, params: &[Value]) -> Result<ColumnarValue>`
  - `eval_array(&self, batch: &RecordBatch, params: &[Value], target_type: DataType) -> Result<ArrayRef>`
  - `eval_bool_mask(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray>` (non-null mask: SQL `NULL` -> `false`)
  - `eval_bool_3vl(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray>` (nullable 3-valued boolean for `Mark { is_in: true }`)
- **Operator kernels:**
  - `Unary`: `Not` (`arrow_arith::boolean::not`), `Pos`, checked `Neg` (`Int32`/`Int64`/`UInt64 -> Int64`, float `-x`).
  - `Binary`:
    - Iterative `And`/`Or` chains (`and_kleene`/`or_kleene`, active-row short-circuiting when fallible).
    - Checked arithmetic (`add_checked`/`sub_checked`/`mul_checked`, checked `div`/`rem` skipping null lanes, explicit float div/mod-by-zero rejection).
    - Same-type comparisons via `arrow_ord::cmp` for non-floats; typed `total_cmp` slice loops for `Float32`/`Float64`; `SqlNumber::cmp` typed slice loops for cross-numeric; `parse_timestamp_micros` for `Timestamp` vs `VarChar`.
    - `IsDistinctFrom` / `IsNotDistinctFrom` with NULL-safe equality and `total_cmp` float parity.
    - `Concat` (`||`) building `StringViewArray` with NULL propagation.
  - `IsNull`/`IsNotNull` via `NullBuffer` bitmap operations.
  - `Between` (single evaluation of `expr` + `and_kleene`).
  - `InList` (pre-hashed fast path for constant same-type non-null lists; 3-valued Kleene fallback).
  - `Like`/`ILike` operating directly on `StringViewArray` `&str` slices with constant-pattern fast paths (exact, prefix, suffix, contains) + general `like_match`.
  - `Case` (active-row masked evaluation, searched & operand forms, lossless type promotion or `Dynamic` fallback).
  - `Cast` (vectorized kernels matching `coerce_value` range/format rules 1-for-1).
  - `ScalarFunc`: `Lower`, `Upper`, `Trim`, `Length`, `Substring`, `Concat`, `Coalesce`, `NullIf`, `Abs`.

### 3. Push-Pipeline Runtime & Morsel Scheduler (`src/exec/pipeline/mod.rs`, `scheduler.rs`, `plan.rs`)
- Generic traits `PipelineSource` (with `max_parallelism(&self, ctx)` and `LocalState: Send + 'static`), `VectorizedOp` (`supports_parallel`, `can_amplify`, `LocalState: Send + 'static`), `PipelineSink` (`supports_parallel`, `LocalState: Send + 'static`), plus opaque boxed wrappers (`BoxedSource`, `BoxedOp`, `BoxedSink`) over crate-internal `Dyn*` adapters.
- `ExecContext<'a>`: `{ db: &'a Database, txn: &'a OwnedTransaction, params: &'a [Value], config: &'a ExecutionConfig, stats: &'a AtomicExecutionStats, cancelled: &'a AtomicBool }` (`for_test` gated to `#[cfg(test)]`).
- `PipelinePlan` (immutable blueprint in `src/exec/pipeline/plan.rs`) -> private `RuntimeState` (per-execution runtime state with `SpoolBuffer`s, `HashJoinState`s, `NestedLoopJoinState`s).
- `execute_pipeline(pipeline, ctx)` & `execute_pipelines(pipelines, ctx)`:
  - Single-thread inline fast path when `worker_threads <= 1`, non-parallel op/sink, or `max_parallelism <= 1`.
  - Parallel `std::thread::scope` morsel execution spawning up to `effective_workers - 1` helper threads via fallible `Builder::spawn_scoped` plus 1 inline worker on the calling thread, with pipeline-local early stop (`pipeline_stop`), query cancellation (`Error::Cancelled`, skipping `combine()`/`finalize()`), RAII panic stop propagation, per-worker `LocalState`, deterministic error propagation, `combine()`, and `finalize()`.
- `execute_pipeline_plan` (for `SqlSession::execute` and DML inputs) & `open_pipeline_plan_stream` (for `SqlSession::execute_stream`, running upstream pipelines to completion then streaming the final pipeline lazily via `PipelineBatchIter`).

### 4. Sources & Streaming Ops (`src/exec/pipeline/scan.rs`, `spool.rs`)
- `PaxMorselSource`: evaluates `RowIdBounds` & `limit_hint`, partitions via `db.split_table_morsels` into `Vec<Range<RowId>>` claimed via `AtomicUsize`, opens `txn.pax_cursor`, applies `ColumnPredicate` + residual `VecExpr`s, coalesces to `target_batch_size` (or per-leaf when `limit_hint < target_batch_size`).
- `IndexScanSource`: evaluates prefix/range bounds with `coerce_index_eq_value`/`coerce_index_range_bound`, scans `txn.index_scan_range`, fetches via `txn.get_projected` in `target_batch_size` chunks, builds `RecordBatch`, applies `VecExpr` MVCC recheck filters.
- `ViewScanSource`: validates `prepared_view`, chunks `materialize_view_rows` into `ExecBatch`es, applies optional `VecExpr` filter.
- `ValuesSource`, `EmptySource`, `ConcatSource`, `SpoolSource`, `CteSpoolSink`, `ResultSink`.
- `FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`.

### 5. Pipeline Breakers (`join.rs`, `agg.rs`, `sort.rs`, `window.rs`, `src/index/key.rs`)
- **Sort Key Encoding (`src/index/key.rs`):** Add `encode_sort_key_column(array: &dyn Array, asc: bool, nulls_first: bool, out_keys: &mut [Vec<u8>])` reusing `index::key`'s exact `total_cmp` / sign-flipped / escaped-varlen encoding with `DESC` bitwise inversion and `NULLS FIRST`/`NULLS LAST` tag selection.
- **Joins (`join.rs`):**
  - `HashJoinBuildSink` + `HashJoinProbeOp`: flat-chain hash table over concatenated build `RecordBatch`, canonical `SqlNumber` key hashing + per-key `null_safe`, full support for `Inner`, `Left`, `Semi`, `Anti`, `Cross`, `Single`, `Mark { is_in: false | true }`, batched `take_record_batch` emission in `target_batch_size` chunks, and vectorized `residual_on` evaluation.
  - `NestedLoopJoinProbeOp`: tiled vectorized probing for non-equi/cross joins supporting all `JoinKind`s.
  - `IndexNestedLoopJoinOp`: streaming `VectorizedOp` probing secondary index per outer row, batching right fetches, evaluating `right_widen_exprs` / `right_filters` / `residual_on` vectorially.
- **Aggregates & Distinct (`agg.rs`):**
  - `HashAggregateSink`: per-worker columnar SoA accumulators (`CountStar`, `Count`, `CountDistinct`, checked `SumI64`/`SumU64`, `SumF64`, `Avg` with `i128`+`f64`, typed `Min`/`Max` via `total_cmp`), parallel `combine()`, ungrouped fast path (emitting 1 row on empty input), zero-`Value` columnar output batch construction.
  - `DistinctSink`: unified Z-set distinct summing weights (`+1` when `weights = None`, else `w[i]`), emitting rows with net weight `> 0` once (covers both `SELECT DISTINCT` and `EXCEPT` via `NegateOp`).
- **Sort & TopK (`sort.rs`):**
  - `TopKSink`: O(k) per-worker bounded max-heap over `(encoded_key, batch_idx, row_idx)` with periodic dead-batch compaction, parallel heap `combine()`, offset slicing, and `take_record_batch` gather.
  - `SortSink`: vectorized key encoding, full sort, and chunked `take_record_batch` output.
- **Window (`window.rs`):**
  - `WindowSink`: sorts by `(PARTITION BY, ORDER BY)` using the shared sort key encoder, reorders batch once, computes peer groups and dense ranks in O(N), evaluates all `WindowFuncKind`s column-at-a-time (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with O(N) prefix fast paths for `UNBOUNDED PRECEDING` frames and exact slice loops for sliding frames, appends computed Arrow columns zero-copy.

### 6. Planner, Executor & Session Cutover (`src/sql/planner.rs`, `executor.rs`, `mod.rs`)
- Replace `QueryNode` lowering in `src/sql/planner.rs` with direct `PlanGraph -> PipelinePlan` lowering:
  - Shared DAG nodes (`ref_count > 1`) become `CteSpoolSink` upstream pipelines feeding `SpoolSource`s.
  - Joins decompose into right build pipeline -> `HashJoinBuildSink` + left probe pipeline containing `HashJoinProbeOp` (or `IndexNestedLoopJoinOp` when right is selective indexed scan, or `NestedLoopJoinProbeOp` when `eq_keys.is_empty()`).
  - `Aggregate`, `Distinct`, `Window`, `Sort`/`TopK` terminate their input pipeline into a breaker sink and start a downstream pipeline reading from that breaker's output source.
  - `RelNode::TopK` with both `order_by` and `limit` lowers to fused O(k) `TopKSink`; `order_by` alone lowers to `SortSink`; `limit`/`offset` alone lowers to streaming `LimitOffsetOp` (plus `limit_hint` pushdown to `PaxMorselSource` / `IndexScanSource`).
  - `RelNode::UnionAll` lowers to `ConcatSource` (streaming) or multi-input sink feeding directly into `DistinctSink` (for `UNION`/`EXCEPT`).
  - Update `PhysicalPlan::explain()` to print pipeline stages while retaining `PointGet`, `ValuesInsert`, `PointUpdate`, `PointDelete`, `IndexScan`, `IndexNestedLoopJoin`, `HashJoin`, `PaxMorselSource`, `HashAggregate`, `TopK`, `Sort`, `Window`, `CteSpool` tags.
- Delete `src/sql/join.rs` and all row-oriented query execution from `src/sql/executor.rs`.
- Add `ReadOnlyGuard`, `SqlBatchStream<'a>`, `SqlSession::execute_stream*`, and `SqlSession::last_exec_stats` in `src/sql/mod.rs` + re-exports in `src/lib.rs`.
- **Row order contract:** a `SELECT` without `ORDER BY` has unspecified row order, because parallel morsel workers append their batches in claim order. Plans whose row order is load-bearing set `PipelinePlan::serial`, which pins every pipeline of the plan to one worker: the `ScanUpdate`/`ScanDelete` scans (so `RETURNING` follows scan order) and the `INSERT INTO ... SELECT` source query (so `RowId` assignment is deterministic).

### 7. Tests & Verification Strategy
1. **Unit tests in new modules:**
   - `src/exec/batch.rs`: lockstep `filter`/`take`/`slice`/`concat`/`negate`/`drop_zero_weights`, 0-column batches, `ExecBatchCoalescer`, `StringViewArray` compaction.
   - `src/exec/vec_expr.rs`: differential fuzz/edge-case test suite comparing scalar `eval_expr` vs `VecExpr` across ALL operators, types, NULL combinations, `-0.0` vs `+0.0`, `NaN`/`-NaN`/payload NaNs, `i32`/`i64`/`u64` `MIN`/`MAX`, checked overflow errors, integer & float division/modulo by zero, short-circuiting (`FALSE AND 1/0 = 1`, `TRUE OR 1/0 = 1`, `CASE WHEN`, `COALESCE`), cross-numeric comparisons, `LIKE`/`ILIKE` over inline (≤ 12B) & overflow (> 12B) `Utf8View` strings, `SUBSTRING` edge cases, and `Dynamic` mixed-type `CASE`.
   - `src/exec/pipeline/*`: per-operator tests (`PaxMorselSource`, `HashJoin` all 7 kinds, `HashAggregate` overflow & empty-table, `Distinct` + `Negate` Z-set `EXCEPT`, `TopK` O(k) heap, `Sort` DESC/`NULLS FIRST`, `Window` all functions & frames, `CteSpool` multi-consumer).
2. **End-to-end integration tests (`tests/vectorized_exec_tests.rs`):**
   - Multi-morsel parallel (`worker_threads = 4`) vs single-thread (`worker_threads = 1`) exact equivalence across multi-leaf tables (joins, group by, distinct, except, intersect, sort, top-k, windows, CTEs, subqueries).
   - `SqlSession::execute_stream` tests: streaming multi-batch iteration, early drop after 1 batch verifying `TxnManager` oldest-active-read-ts / MVCC GC horizon does not leak, error mid-stream cleanup, explicit `BEGIN` transaction snapshot visibility, and `ExecutionStats` reporting.
   - Differential SQL tests over long overflow `Utf8View`/`BinaryView` strings, `total_cmp` floats, and checked integer boundaries.
3. **Full repository validation:**
   - `cargo test --locked --all-targets` (including `tests/sql_tests.rs`, `tests/sql_index_tests.rs`, `tests/sql_numeric_tests.rs`, `tests/sql_query_tests.rs`, `tests/sql_transaction_tests.rs`, `tests/sql_optimizer_tests.rs`, `tests/concurrency_tests.rs`, `tests/group_commit_tests.rs`, etc.)
   - `cargo test --locked --release --all-targets`
   - `cargo clippy --locked --all-targets`
   - `cargo fmt --all -- --check` (scoped to modified/new files)
