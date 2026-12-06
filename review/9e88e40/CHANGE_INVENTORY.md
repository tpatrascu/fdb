# Change Inventory — Commit `9e88e40` ("Phase 3 Plan Component 4")

- **Target Commit:** `9e88e401a756e2c2564615224c1caede83caf409` (`vectorized_optimizer_dbsp_spine phase 3 plan comp 4 impl`)
- **Commit Date:** `2026-12-04 22:31:03 +0200`
- **Current Repository `HEAD` Inspected:** `50c29c6` (`fix review/f040a6b/`)

## 1. Files Changed in Commit `9e88e40`

| File | Action | Delta in `9e88e40` | Lines at `9e88e40` | Lines at `HEAD` (`50c29c6`) | Purpose |
| :--- | :---: | :---: | ---: | ---: | :--- |
| `src/exec/pipeline/scan.rs` | Added | `+1133` | 1,133 | 1,256 | Bound/limit/index-key coercion helpers, `PaxMorselSource`, `IndexScanSource`, `ViewScanSource`, `ValuesSource`, `EmptySource`, `ConcatSource`, unit tests |
| `src/exec/pipeline/spool.rs` | Added | `+548` | 548 | 611 | `SpoolBuffer`, `CteSpoolSink`, `SpoolSource`, `ResultBuffer`, `ResultSink`, `FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`, unit tests |
| `src/exec/mod.rs` | Modified | `+238` | 1,808 | 1,762 | Added `OwnedPaxCursor` (`'static + Send` fence-key PAX cursor state for push pipelines) |
| `src/db.rs` | Modified | `+48 / -2` | 4,380 | 4,395 | Added `OwnedTransaction::open_owned_pax_cursor` and `OwnedTransaction::next_owned_pax_batch` |
| `src/exec/pipeline/mod.rs` | Modified | `+9` | 299 | 453 | Declared `pub mod scan; pub mod spool;` and re-exported Component 4 sources, ops, buffers, and sinks |
| `progress/phase3_vectorized_push_pipelines.md` | Modified | `+1 / -1` | 142 | 142 | Checked `[x]` on Component 4 checklist item |

**Total in `9e88e40`:** 6 files changed, +1,977 / -3 lines (2 new files, 4 modified, 0 deleted, 0 renamed).

## 2. Post-`9e88e40` Commits Touching Component 4 Files (up to `HEAD` `50c29c6`)

| Commit | Subject | Summary of Changes to Component 4 Files |
| :--- | :--- | :--- |
| `1ae5d85` | `phase 3 plan comp 5 impl` | Added sibling pipeline breakers (`join.rs`, `agg.rs`, `sort.rs`, `window.rs`) consuming `SpoolBuffer`, `SpoolSource`, and `coerce_index_eq_value`. |
| `c11bb47` | `phase 3 plan comp 6 impl` | Added `SpoolSource::new_ordered` (`ordered: bool`) in `spool.rs`; wired all Component 4 types into `plan.rs`, `planner.rs`, and `executor.rs`. |
| `35ca13c` | `fix review/46612f7` | Added `compact_sparse_views()` to `ViewScanSource` (`scan.rs:715`), `CteSpoolSink` (`spool.rs:84`), and `ResultSink` (`spool.rs:214`); updated byte-view compaction in `src/exec/mod.rs`. **Missed** `IndexScanSource`, `PaxMorselSource`, `FilterOp`, and `LimitOffsetOp`. |
| `50c29c6` | `fix review/f040a6b/` | Deduplicated `OwnedPaxCursor` + `PaxRangeCursor` into shared `PaxCursorCore` + `ExecBatchCoalescer` in `src/exec/mod.rs`; added `ctx.is_cancelled()` checks to `scan.rs` sources (**missed** `SpoolSource` and `ViewScanSource` post-loop); added small-spool threshold (`total_rows < 2 * target_batch_size`) to `SpoolSource::max_parallelism`; migrated tests to `BoxedSource`/`BoxedOp`/`BoxedSink`; added 2 tests (`pax_morsel_source_stops_immediately_on_cancellation`, `small_spool_avoids_parallel_thread_fan_out`). |

*(Note: `src/db.rs`'s `open_owned_pax_cursor` and `next_owned_pax_batch` have remained unchanged since `9e88e40`.)*

## 3. Affected Subsystems, Dependencies & Consumers

- **Upstream Storage / Index / MVCC Dependencies:**
  - `src/storage/buffer_pool.rs` (`BufferPool::fetch_arrow_snapshot_with_hint`, `FetchHint::BulkScan`, `fetch_read`)
  - `src/btree/mod.rs` (`TableHandle`, `smo_lock`, `smo_epoch`, `split_table_morsels`, `descend_to_leaf`, `point_get_with_sweeper`, `record_leaf_occupancy`)
  - `src/index/mod.rs` & `src/index/key.rs` (`index_scan_range`, `IndexHandle::smo_lock`, `encode_scan_bounds`)
  - `src/mvcc/` (`TxnManager`, `Snapshot`, `HintSweeper`)
  - `src/dbsp/view.rs` & `src/sql/views.rs` (`RegisteredView`, `materialize_view_rows`)
- **Core Vectorized Dependencies:**
  - `src/exec/batch.rs` (`ExecBatch`, `ExecBatchCoalescer`, `rows_to_record_batch`, `zero_col_record_batch`, `compact_sparse_views`)
  - `src/exec/vec_expr.rs` (`VecExpr`)
  - `src/exec/pipeline/mod.rs` & `scheduler.rs` (`PipelineSource`, `VectorizedOp`, `PipelineSink`, `ExecContext`, `Pipeline`, `PipelineBatchIter`, `StageStepperState`)
  - `src/sql/expr.rs` & `src/sql/types.rs` (`BoundExpr`, `eval_expr`, `try_to_column_predicate`, `coerce_value`, `numeric_comparison_pivot`, `value_data_type`)
- **Downstream Consumers:**
  - `src/exec/pipeline/plan.rs` (`SourceDesc`, `OpDesc`, `SinkDesc`, `StageAsSource`, `RuntimeState`, `execute_pipeline_plan`, `open_pipeline_plan_stream`)
  - `src/exec/pipeline/join.rs`, `agg.rs`, `sort.rs`, `window.rs` (`SpoolBuffer`, `SpoolSource`, `coerce_index_eq_value`, `ExecBatch` flow from `FilterOp`/`LimitOffsetOp`/`PaxMorselSource`)
  - `src/sql/planner.rs` & `src/sql/opt/access_path.rs` (lowering `RelNode`s and DML scans into Component 4 descriptors)
  - `src/sql/executor.rs` (`SqlBatchStream`, `align_batch_schema`, `prepared_view`, `row_id_comparison_pivot`)
  - `src/lib.rs` (crate-root exports)
  - `tests/vectorized_exec_tests.rs`, `tests/sql_*_tests.rs` (end-to-end SQL and streaming verification)
