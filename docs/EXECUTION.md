# Vectorized Execution Engine

Every SQL query that does not take an OLTP point fast path (`PointGet`, `PointUpdate`, `PointDelete`, `ValuesInsert`) executes inside `fdb`'s synchronous, bounded-memory, morsel-driven vectorized execution engine ([crates/fdb-query/src/exec/](../crates/fdb-query/src/exec/mod.rs)). The engine operates column-at-a-time over Apache Arrow `RecordBatch`es wrapped in `ExecBatch`, fans out across the database's own worker threads (`ExecThreadPool`, no async runtime), and enforces a shared database-wide RAM budget with out-of-core spill for every pipeline breaker.

| Audience | What to read first |
| :--- | :--- |
| **Operators & embedders** | [Structure and Run a Multi-Stage `PipelinePlan`](#structure-and-run-a-multi-stage-pipelineplan), [Ordering Guarantees](#ordering-guarantees), [Monitor and Configure Execution (`ExecutionStats` and `ExecutionConfig`)](#monitor-and-configure-execution-executionstats-and-executionconfig), and [Manage Memory and Out-of-Core Spill](#manage-memory-and-out-of-core-spill) |
| **Engine contributors** | [Understand the Columnar Data Model (`ExecBatch` and Coalescing)](#understand-the-columnar-data-model-execbatch-and-coalescing), [Compile and Evaluate Vectorized Expressions (`VecExpr`)](#compile-and-evaluate-vectorized-expressions-vecexpr), [Sources and Morsel Splitting](#sources-and-morsel-splitting), [Streaming Operators](#streaming-operators), [Join Execution](#join-execution-hash-grace-nested-loop-and-index-nested-loop), [Pipeline Breakers](#pipeline-breakers-aggregates-distinct-sort-topk-window-and-cte-spools), and [Scheduling, Parallelism, Cancellation, and Result Streaming](#scheduling-parallelism-cancellation-and-result-streaming) |

For SQL parsing, logical IR, and cost-based optimization upstream of the execution engine, see [SQL_INTERNALS.md](SQL_INTERNALS.md) and [SQL.md](SQL.md). For exact on-disk `.run` / `.spine` byte layouts, see [STORAGE_FORMAT.md](STORAGE_FORMAT.md).

---

**Maximize zero-copy Arrow execution and use Arrow kernels by default.** Reuse unchanged buffers with their owners, evaluate total predicates where the data lives and delay gathers until a consumer needs dense output. New values, validity masks, independent retention and page detachment can require allocation. Preserve SQL error order, MVCC visibility and signed weights when deciding where a kernel may run.

## Understand the Columnar Data Model (`ExecBatch` and Coalescing)

### `ExecBatch` and Z-Set Weight Columns ([batch.rs](../crates/fdb-query/src/exec/batch.rs))

`ExecBatch` is the universal batch passed between every `PipelineSource`, `VectorizedOp`, and `PipelineSink`:

```rust
pub struct ExecBatch {
    pub batch: RecordBatch,
    pub weights: Option<Int64Array>,
}
```

- **Unweighted OLAP fast path (`weights: None`)**: Every row has an implicit Z-set multiplicity of `+1`, avoiding weight array allocations on ordinary relational queries.
- **Weighted Z-set mode (`weights: Some(Int64Array)`)**: Carries a signed per-row multiplicity (used by `NegateOp` for `EXCEPT`, `DistinctSink` Z-set consolidation, and DBSP integration; see [DBSP_ZSETS.md](DBSP_ZSETS.md)). `ExecBatch::with_weights` enforces two invariants: `weights.len() == batch.num_rows()` and `weights.null_count() == 0`.
- **Zero-column batches (`ExecBatch::new_zero_column`, `zero_col_record_batch`)**: Queries such as `SELECT COUNT(*) FROM t` project zero columns while preserving exact row counts via `RecordBatchOptions::with_row_count(Some(row_count))`.

Core batch transformations keep `batch` and `weights` in lockstep:

| Method | Behaviour |
| :--- | :--- |
| `ExecBatch::slice(offset, length)` | Zero-copy slice of `[offset .. offset + length)` on both `batch` and `weights`. Panics if out of bounds. |
| `ExecBatch::filter(mask)` | Filters `batch` and `weights` with a `BooleanArray` (`NULL` treated as `false`); returns a clone when all rows are selected and non-null, or an empty batch when `true_count() == 0`. |
| `ExecBatch::take(indices)` | Gathers rows by `UInt32Array`. Rejects nullable indices when `weights` is `Some` because weights are always non-null. |
| `ExecBatch::negate()` | Multiplies weights by `-1` (`checked_neg`; overflow returns `Error::SqlExec`). Unweighted batches become `Some(Int64Array)` filled with `-1`. |
| `ExecBatch::drop_zero_weights()` / `into_nonzero_weights()` | Removes rows whose weight is `0` without cloning on the unweighted or all-non-zero fast paths. `into_nonzero_weights` returns `Ok(None)` when empty and compacts sparse byte-view buffers if rows were dropped. The scheduler runs `into_nonzero_weights` automatically between operators and before sinks. |
| `ExecBatch::concat(schema, batches)` | Concatenates batches sharing `schema`. If *any* input carries explicit `weights`, unweighted inputs are promoted to `+1` so mixed streams retain exact Z-set multiplicities. Compacts sparse byte-view columns on output. |
| `ExecBatch::append_rows(out)` | Materializes columnar rows into `Vec<Vec<Value>>` at SQL collection boundaries. |

### `ByteView` Detachment and Sparse View Compaction

`fdb` represents `VarChar` and `VarBytes` as Apache Arrow `StringViewArray` (`Utf8View`) and `BinaryViewArray` (`BinaryView`), which store inline strings (`<= 12 B`) in 16-byte view descriptors and reference out-of-line payloads in shared `data_buffers()`.

Without compaction, slicing or filtering a batch (or scanning a PAX leaf page) would keep whole 32 KiB page frames or megabyte buffers alive for a handful of surviving rows:

- **PAX scan detachment** ([exec/mod.rs](../crates/fdb-query/src/exec/mod.rs), `extract_selected_rows`, `detach_full_batch`, `compact_byte_view_columns`):
  - When 100% of a leaf's slots are visible, `detach_full_batch` bulk-copies fixed-width arrays and runs `.gc()` on view columns (skipping Arrow's zero-copy `IterationStrategy::All` filter path) so the buffer pool's `Arc` reference count drops back to `1` immediately.
  - Dense selections (`>= 25%` of leaf slots with a `BooleanArray` mask) use `arrow_select::filter::filter_record_batch`; selective or range-trimmed scans use `arrow_select::take::take_record_batch` with a `UInt16Array`. Both then call `compact_owned_byte_view_record_batch` (forced `.gc()`) so no output `RecordBatch` retains `page_buf`.
- **Pipeline sparse compaction** ([batch.rs](../crates/fdb-query/src/exec/batch.rs), `ExecBatch::compact_views`, `compact_sparse_views`, `compact_byte_view_array`):
  - `compact_views` always compacts payload buffers when `payload_bytes > 0` (`force_payload = true`).
  - `compact_sparse_views` uses Arrow's 2:1 cost threshold (`payload_bytes > total_buffer_bytes_used * 2`) and also detaches oversized view descriptor buffers (`> max(len * 32, 64)`) and validity bitmaps (`> max(ceil(len / 8) * 2, 64)`).

### `ExecBatchCoalescer` ([batch.rs](../crates/fdb-query/src/exec/batch.rs))

`ExecBatchCoalescer` accumulates irregular batches (for example per-leaf PAX scans) into `target_batch_size`-row chunks:

- **Unweighted fast path**: When the schema has at least one column and no weighted batch has arrived, it delegates to Arrow's `BatchCoalescer`. For `Utf8View`/`BinaryView` batches whose trailing slice would stay buffered across calls, it slices and compacts the tail before pushing so the buffered tail cannot pin the full upstream input buffer.
- **Weighted or 0-column path**: As soon as a weighted batch arrives (or on 0-column schemas), any buffered unweighted Arrow rows are flushed into a `VecDeque<ExecBatch>` and subsequent chunks are assembled via `ExecBatch::concat`.
- **State machine**: Transitions `Open -> Finished` on `finish()` (idempotent; pushing after finish errors) or `Open -> Failed` on internal error (poisoning further output and keeping the error visible on `finish()`).

### Byte-bounded chunks (`BatchRowSizer`)

Every operator that splits a batch by size uses `BatchRowSizer::next_chunk(offset, max_rows, max_bytes)`. It takes the first row, then every following row while the total fits, so one oversized row forms its own chunk. Fixed-width batches divide. Batches with text or binary columns add view lengths column by column over blocks of 64 rows and place the cut row by row inside the first block that does not fit.

### Low-Level Scan Primitives ([exec/mod.rs](../crates/fdb-query/src/exec/mod.rs))

Embedders using the storage layer directly can scan PAX tables outside the SQL pipeline:

- `PaxRangeCursor`: Borrowed fence-key cursor over `[range.start, range.end)` with `next_batch()` (coalesced to `target_batch_size`) and `next_leaf_batch()` (per-leaf). On read error, transitions to a poisoned state and returns `Error::ScanCursorFailed` on subsequent polls.
- `OwnedPaxCursor`: `'static + Send` crate-internal counterpart sharing `PaxCursorCore`, used by `PaxMorselSource` so workers can hold cursors across morsels while borrowing `&BufferPool`, `&TxnManager`, and `&Snapshot` only during each poll.
- `ArrowPaxBatch`: Wrapper over a detached dense visible `RecordBatch` exposing `filter_visible()` and `filter_with_predicate(&ColumnPredicate)`.
- `ColumnPredicate`: Vectorized pushdown predicate (`Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`, `IsNull`, `IsNotNull`, `And`, `Or`) evaluated directly through `arrow_ord::cmp` and `arrow_arith::boolean::{and_kleene, or_kleene, is_null, is_not_null}`.
- `aggregate_i64_batches` / `aggregate_f64_batches`: Standalone Arrow kernel helpers returning `NumericAggSummary`.

---

## Compile and Evaluate Vectorized Expressions (`VecExpr`)

`VecExpr` ([vec_expr.rs](../crates/fdb-query/src/exec/vec_expr/mod.rs)) evaluates SQL scalar expressions column-at-a-time over Arrow `RecordBatch`es while preserving 1-for-1 parity with `fdb`'s row-oriented SQL evaluator ([expr.rs](../crates/fdb-query/src/sql/expr.rs)).

### Lowering and Static Property Analysis

Expressions enter the executor via two constructors, both driven by `lower_vec_expr!`:

- `VecExpr::from_mir(expr, col_slots, cols)`: Lowers logical IR `MirExpr` nodes using the stage's `ColId -> slot` map.
- `VecExpr::from_bound(expr)`: Lowers positional `BoundExpr` nodes (for example residual filters in scan sources).
- `VecExpr::compile(self)`: Idempotent compilation pass for manually constructed `VecExpr` trees.

During lowering/compilation:

1. **Boolean chain flattening**: Nested `AND` / `OR` trees flatten into `VecExpr::AndChain(Vec<VecExpr>)` and `VecExpr::OrChain(Vec<VecExpr>)`.
2. **Constant `IN` lookup sets (`ConstInSet`)**: When every item in `InList` is a non-null `Literal` of the same non-float `DataType` (`Bool`, `Int32`, `Int64`, `UInt64`, `Timestamp`, `VarChar`, `VarBytes`), `ConstInSet::try_compile` builds a `HashSet` for O(1) membership probing. Floats stay on the general comparison path so IEEE-754 `total_cmp` and cross-numeric `SqlNumber` rules apply.
3. **Precompiled `LIKE` / `ILIKE` (`CompiledLike`)**: When `Like.pattern` is a `Literal(Value::VarChar(text))`, lowering precompiles a `CompiledLike` matcher once.
4. **Cached static properties (`CompiledVecExpr`)**: Every composite node is wrapped in `VecExpr::Compiled(Arc<CompiledVecExpr>)`, caching `ExprProperties`:
   - `inferred_type: Option<DataType>`: SQL inferred result type (used to construct typed empty arrays on 0-row batches without evaluating fallible children).
   - `runtime_type: RuntimeType` (`Null`, `Fixed(DataType)`, or `Unknown`): Guaranteed runtime type on successful evaluation.
   - `fallible: bool`: Conservative flag indicating whether evaluation can fail (for example checked integer arithmetic, division/modulo, `CAST` to a different type, `ABS` on signed integers, `SUBSTRING`, `Param`, or incompatible comparisons).
   - `batch_dependent: bool`: True when evaluating inactive rows alongside active rows could alter the result's representation (for example `CASE` or `COALESCE` with heterogeneous branch types, or `NULLIF` where an all-equal sub-batch yields untyped `Scalar(Value::Null)`).

Uncompiled composite `VecExpr` trees remain valid; `eval_properties()` conservatively treats them as `ExprProperties::UNKNOWN` (`fallible = true`, `batch_dependent = true`).

### `ColumnarValue` and `BranchTypes`

`VecExpr::eval` returns a `ColumnarValue`:

| Variant | Representation | When produced |
| :--- | :--- | :--- |
| `Array(ArrayRef)` | Uniform Arrow column of length `batch.num_rows()` | Column reads, typed arithmetic, comparisons, casts, homogeneous `CASE`/`COALESCE` |
| `Scalar(Value)` | Broadcast constant of any `Value` (including `Value::Null`) | `Literal`, `Param`, folded scalar-on-scalar ops, all-null short-circuits |
| `Dynamic(Vec<Value>)` | Exact per-row heterogeneous `Value` vector | Multi-branch `CASE`/`COALESCE` with differing branch types (or numeric mixes lacking a lossless common Arrow type) |

`VecExpr::eval` distinguishes root evaluation (`BranchTypes::LosslessArrow`) from child evaluation (`BranchTypes::Exact`):

- Children keep exact per-row branch types (`BranchTypes::Exact`) so parent operations such as checked arithmetic preserve exact overflow/coercion semantics.
- At the root boundary, `BranchTypes::LosslessArrow` may widen compatible homogeneous numeric branches (`Int32`+`Int64 -> Int64`, `Float32`+`Float64 -> Float64`, `Int32`+`Float64 -> Float64`) into a single Arrow array via `lossless_common_type`. Mixing `Int64`/`UInt64` with `Float64` stays `Dynamic` unless explicitly coerced, preventing silent precision loss.
- Callers needing specific representations use `eval_array(batch, params, target_type)`, `eval_bool_3vl(batch, params)` (nullable 3-valued `BooleanArray`), or `eval_bool_mask(batch, params)` (non-null filter mask where `NULL -> false`). On 0-row batches, all four entry points return empty results immediately without evaluating fallible expressions.

### Exact SQL Semantics in Vectorized Kernels

- **3-valued Kleene boolean chains (`eval_bool_chain`)**: `AndChain` (stop value `false`) and `OrChain` (stop value `true`) evaluate terms left-to-right. When a term is infallible and boolean (`!needs_predicate_selection()`), it runs over the whole batch and combines via `arrow_arith::boolean::{and_kleene, or_kleene}`. When a term is fallible or batch-dependent and some rows are already resolved, `VecExpr::active_operands` gathers only referenced columns for unresolved rows (`NULL` rows remain active in both `AND` and `OR`), evaluates the term on that sub-batch, and merges results back.
- **Short-circuiting `CASE`, `COALESCE`, `IN`, and `SUBSTRING`**:
  - `eval_case` and `eval_coalesce` track a `remaining: Vec<u32>` index list, evaluating fallible/batch-dependent `WHEN`/`THEN`/`ELSE`/argument expressions only on rows still active, then scattering typed segments into a single Arrow array (`scatter_typed_segments`) or `ColumnarValue::Dynamic`.
  - `eval_in_list` uses `ConstInSet` when applicable; otherwise it tracks `matched` and `saw_null` per row and sub-batches fallible list items for unresolved non-null left rows.
  - `eval_substring` evaluates `start` only where input string is non-null, and optional `length` only where both string and `start` are non-null.
- **Checked arithmetic (`eval_binary_arith`, `eval_unary`, `eval_abs`)**: Uses Arrow's checked `add`/`sub`/`mul` kernels and `apply_checked_binary` with `ArrowNativeTypeOp::{div_checked, mod_checked}` (avoiding Arrow's wrapping `MIN % -1` and signed-zero float quirks). Integer overflow returns `Error::SqlExec("<TYPE> arithmetic overflow")`, division by zero returns `"division by zero"`, and integer modulo by zero returns `"modulo by zero"`. `UnaryOp::Neg` on `UInt64` produces `Int64` (checked).
- **Comparisons (`eval_binary_cmp`)**:
  - Same-type columns and compatible scalar operands use `arrow_ord::cmp` (`eq`, `neq`, `lt`, `lt_eq`, `gt`, `gt_eq`, `distinct`, `not_distinct`).
  - Like-type `Float32` and `Float64` comparisons use Arrow total order, including distinctness. Differential tests cover both scalar directions, signed zero, infinities and signed NaN payloads.
  - `Int32` vs `Int64` widens losslessly to `Int64`; other cross-numeric pairs compare exact `SqlNumber` values (`eval_cmp_cross_numeric`) without float rounding on large `i64`/`u64`.
  - `Timestamp` vs `VarChar` parses strings via `parse_timestamp_micros` on non-null pairs.
  - Incompatible types error only if at least one non-null pair exists.
- **`CAST` (`eval_cast`, `cast_array`)**: Mirrors `sql::types::coerce_value` across all 9 `DataType`s, including checked integer narrowing, `float_to_integer`, ISO-8601 timestamp parsing, UTF-8 validation for `VarBytes -> VarChar`, and `format_value` for `-> VarChar`.
- **Scalar functions (`eval_scalar_func`)**: `COALESCE`, `NULLIF` (zero-copy `replace_null_buffer` on Arrow arrays), `GREATEST`, `LEAST` (`CASE`/`COALESCE` lossless branch unification with `NULL` ignoring), `LOWER`, `UPPER`, `TRIM`, `LENGTH` (character count for `VarChar`, byte count for `VarBytes`), `CONCAT` (skips `NULL`s), `SUBSTRING` (1-based character offset with `i128` arithmetic), `ABS` (checked on signed ints), and math functions (`POWER`/`POW`, `SQRT`, `CBRT`, `EXP`, `LN`, `LOG`/`LOG10`/`LOG2`, `FLOOR`, `CEIL`/`CEILING`, `ROUND`, `TRUNC`, `SIGN`, `MOD`, `PI`, `DEGREES`, `RADIANS`) matching `eval_expr` bit-for-bit.

### Differential Verification ([differential.rs](../crates/fdb-query/src/exec/vec_expr/tests/differential.rs))

`crates/fdb-query/src/exec/vec_expr/tests/differential.rs` cross-checks `VecExpr` against the row-by-row `eval_expr` reference across all 9 `DataType`s, all binary/unary/cast/scalar operators, NaN payloads, boundary integers (`i64::MIN`, `u64::MAX`, `1 << 63`), `NULL` combinations, and short-circuiting error cases.

---

## Structure and Run a Multi-Stage `PipelinePlan`

### Plan Descriptors ([plan.rs](../crates/fdb-query/src/exec/pipeline/plan.rs))

A `PipelinePlan` is an immutable, reusable execution DAG stored inside `PreparedStatement`. Every execution instantiates fresh runtime buffers and hash tables in `RuntimeState`, so a prepared plan can run repeatedly with different parameter bindings:

```rust
pub struct PipelinePlan {
    pub num_spools: usize,
    pub num_hash_joins: usize,
    pub num_nljs: usize,
    pub stages: Vec<PipelineStageDesc>,     // topological order; each ends in a breaker SinkDesc
    pub final_stage: StreamingStageDesc,    // source -> ops* (collected or streamed lazily)
    pub output_schema: SchemaRef,
    pub serial: bool,                       // true => 1 worker per stage (deterministic row order)
}
```

- Each `PipelineStageDesc` pairs a `StreamingStageDesc` (`source: SourceDesc`, `ops: Vec<OpDesc>`) with a pipeline-breaking `SinkDesc`.
- Breaker sinks publish their outputs into shared handles indexed by integer IDs in `RuntimeState`:
  - `spools: Vec<Arc<SpoolBuffer>>` (`CteSpool`, `HashAggregate`, `Distinct`, `Sort`, `TopK`, `Window`)
  - `hash_joins: Vec<Option<Arc<HashJoinState>>>` (`HashJoinBuild`)
  - `nljs: Vec<Option<Arc<NestedLoopJoinState>>>` (`NestedLoopJoinBuild`)

### Validation, Liveness Pruning, and Stage Scoping

1. **Construction-time validation (`PipelinePlan::validate`)**: Checks that every spool, hash-join, and nested-loop-join ID is in range, written by *exactly one* upstream stage sink, and produced by a stage with strictly smaller index (`writer < i`) than any stage consuming it (recursing through `SourceDesc::Concat` branches). Violations return `Error::SqlPlan`.
2. **Entry points**:
   - `execute_pipeline_plan(plan, ctx)` runs all required upstream stages and drives `final_stage` into a `ResultSink` -> `ResultBuffer` (returning `Vec<ExecBatch>`).
   - `execute_pipeline_plan_to_rows(plan, ctx)` uses `RowResultSink` to convert final batches directly into owned `Vec<Vec<Value>>` so final output rows never pin spill buffers.
   - `open_pipeline_plan_stream(plan, ctx)` runs all required upstream stages eagerly, increments `pipelines_executed` for the final stage immediately, and returns a lazy single-threaded `PipelineBatchIter` over `final_stage`.
3. **Final-stage parameter validation & backwards liveness walk (`RuntimeState::prepare_final_stage`)**:
   - Builds `final_stage` first so invalid `LIMIT`/`OFFSET` parameters fail before any upstream stage executes.
   - Walks `stages` in reverse using `RequiredProducers` (purely descriptor-level, allocating nothing). Only stages whose producer is reachable from a live consumer execute.
   - **Zero-limit short-circuit (`StageLimits::ZeroLimit`)**: If any `OpDesc::LimitOffset` or `SinkDesc::TopK` resolves to `LIMIT 0` (after validating its own `OFFSET`), that stage's input is replaced with `(EmptySource, [LimitOffsetOp])` and nothing upstream of it is marked required.
   - **Per-probe reference counting**: `RequiredProducers::hash_joins` counts every live `HashJoinProbe` (including inside `Concat` branches) and passes the count to `HashJoinBuildSink::new_for_plan`, allowing the final spilled Grace probe to take ownership of build readers and drop spill files promptly.
4. **Tight stage scoping (`run_upstream_stage`)**: Required stages execute in topological order, constructing each stage's `Pipeline` right before running it and dropping its source, operators, and sink immediately after. Peak runtime memory is bounded to the largest single stage plus live sealed spools and join build states.

### Reading a Multi-Stage `EXPLAIN` Plan

`PipelinePlan::fmt_explain` renders each upstream stage as `Pipeline #i [<name>]:` (source, `->` operators, `=>` sink) followed by `FinalPipeline:`. For example, given tables `customers(id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, region VARCHAR NOT NULL)` and `orders(id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, amount BIGINT NOT NULL)`:

```sql
EXPLAIN
WITH regional_totals AS (
    SELECT c.region, c.name, SUM(o.amount) AS total
    FROM customers c
    INNER JOIN orders o ON c.id = o.customer_id
    GROUP BY c.region, c.name
)
SELECT a.region, a.name, a.total, b.total AS peer_total
FROM regional_totals a
INNER JOIN regional_totals b ON a.region = b.region
ORDER BY a.total DESC, b.total DESC
LIMIT 5;
```

`fdb-sql` outputs:

```text
Pipeline #0 [hash_agg_0]:
  PaxMorselSource [table=orders, projection=[1, 2], row_id=false]
  -> IndexNestedLoopJoin [Inner, table=customers, index=customers_pkey, probes=[customer_id]]
  => HashAggregate [spool=#0, groups=2, aggs=1]
Pipeline #1 [cte_spool_1]:
  SpoolSource [spool=#0, ordered=false]
  -> Project [cols=3]
  => CteSpoolSink [spool=#1]
Pipeline #2 [hash_join_build_0]:
  SpoolSource [spool=#1, ordered=false]
  -> Project [cols=2]
  => HashJoinBuildSink [#0, build_keys=[region]]
Pipeline #3 [topk_2]:
  SpoolSource [spool=#1, ordered=false]
  -> Project [cols=3]
  -> HashJoin [#0, Inner, probe_keys=[region]]
  -> Project [cols=4]
  => TopK [spool=#2, keys=2, limit=5]
FinalPipeline:
  SpoolSource [spool=#2, ordered=true]
```

```mermaid
flowchart TD
    subgraph P0["Pipeline #0 (hash_agg_0)"]
        S0["PaxMorselSource (orders)"] --> INLJ["IndexNestedLoopJoin (customers_pkey)"]
        INLJ --> AGG["=> HashAggregateSink"]
    end

    SP0(["SpoolBuffer #0"])
    AGG --> SP0

    subgraph P1["Pipeline #1 (cte_spool_1)"]
        R0["SpoolSource (#0, ordered=false)"] --> PR1["Project (3 cols)"]
        PR1 --> CTE["=> CteSpoolSink"]
    end

    SP0 --> R0
    SP1(["SpoolBuffer #1 (shared CTE)"])
    CTE --> SP1

    subgraph P2["Pipeline #2 (hash_join_build_0)"]
        R1A["SpoolSource (#1, ordered=false)"] --> PR2["Project (2 cols)"]
        PR2 --> HJB["=> HashJoinBuildSink"]
    end

    SP1 --> R1A
    HJ0(["HashJoinState #0"])
    HJB --> HJ0

    subgraph P3["Pipeline #3 (topk_2)"]
        R1B["SpoolSource (#1, ordered=false)"] --> PR3A["Project (3 cols)"]
        PR3A --> HJP["HashJoinProbe (#0, Inner)"]
        HJP --> PR3B["Project (4 cols)"]
        PR3B --> TOPK["=> TopKSink (limit=5)"]
    end

    SP1 --> R1B
    HJ0 -. "probe" .-> HJP
    SP2(["SpoolBuffer #2 (sorted)"])
    TOPK --> SP2

    subgraph PF["FinalPipeline"]
        R2["SpoolSource (#2, ordered=true)"] --> OUT["ResultSink or PipelineBatchIter"]
    end

    SP2 --> R2
```

Notice how `SpoolBuffer #1` materializes the shared CTE once and feeds both `Pipeline #2` (build side) and `Pipeline #3` (probe side), and how `FinalPipeline` reads `SpoolBuffer #2` with `ordered=true` so the `TopK` order is preserved.

---

## Sources and Morsel Splitting

All pipeline sources implement `PipelineSource` ([pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs)) and live in [pipeline/scan.rs](../crates/fdb-query/src/exec/pipeline/scan.rs), [spool.rs](../crates/fdb-query/src/exec/pipeline/spool.rs) and, if they read pages, [storage/scan.rs](../src/exec/storage/scan.rs). A pipeline knows no storage: it asks the `TableAccess` ([access.rs](../crates/fdb-query/src/exec/pipeline/access.rs)) in its `ExecContext` for the source of a table, view or index, and for the join that probes an index. In `fdb`, that is the statement's `OwnedTransaction` ([storage/mod.rs](../src/exec/storage/mod.rs)):

| `SourceDesc` | Runtime Struct | `max_parallelism` | Key Behaviour |
| :--- | :--- | :--- | :--- |
| `MultiwayJoin` | `MultiwayJoinSource` | Up to `worker_threads` | Intersects keys of spooled cyclic inputs, dividing work by first-variable runs or spill cells |
| `PaxScan` | `PaxMorselSource` | `1` if `selective_limit_hint`, else `morsels.len().max(1)` | Parallel `RowId` morsel table scan with `ColumnPredicate` pushdown and residual `VecExpr` filters |
| `IndexScan` | `IndexScanSource` | `1` | Secondary B+ tree range scan + projected PAX point lookups + MVCC recheck + residual filters |
| `ViewScan` | `SpineScanSource` | `1` | Clones an immutable `SpineSnapshot` lock-free, streams `PositiveWeightExpander` batches from memory/disk runs, checks drop/recreate registration stamp, optional `VecExpr` filter |
| `Values` | `ValuesSource` | `1` | Eagerly folds every `VALUES` cell once at construction (`eval_expr`), streams pre-built `target_batch_size` chunks |
| `TableFunc` | `TableFuncSource` | `1` | Streams bounded `target_batch_size` chunks from standalone `generate_series` or `unnest` ([table_func.rs](../crates/fdb-query/src/exec/pipeline/table_func.rs)) |
| `Empty` | `EmptySource` | `1` | Immediately yields `Ok(None)` (used for `WHERE FALSE` and `LIMIT 0` short-circuits) |
| `Concat` | `ConcatSource` | `min` across branches (at least `1`) | Streams multiple branches sequentially per worker (`UNION ALL`, `EXCEPT` inputs) without intermediate materialization |
| `Spool` | `SpoolSource` | `1` if `ordered` or `SortedMerge` or tiny spool; otherwise batch count (in-memory) or memory-capped block count (spilled) | Lock-free reader over a finalized `SpoolBuffer` (`InMemory`, `SpilledRuns` via `pread`, or lazy `SortedMerge`) |

### `PaxMorselSource` and Internal-Node Morsel Splitting ([scan.rs](../src/exec/storage/scan.rs), [btree/mod.rs](../src/btree/mod.rs))

1. **Range & predicate preparation (`PaxMorselSource::new`)**:
   - Evaluates optional `limit_hint` and `row_id_bounds` (`eval_row_id_range`) against `ctx.params`. `limit_hint == Some(0)` or an empty/contradictory `RowId` range yields zero morsels.
   - Splits `filters` into pushable `ColumnPredicate`s (folded into a balanced `And` tree via `fold_balanced_col_pred`) and remaining `VecExpr` residual filters.
   - Computes two limit flags:
     - `leaf_only = limit_hint < target_batch_size`: instructs `OwnedPaxCursor` to deliver uncoalesced per-leaf batches so small `LIMIT`s stop after minimal leaf reads.
     - `selective_limit_hint = limit_hint <= ctx.parallel_limit_threshold()` (where `parallel_limit_threshold() = target_batch_size * worker_threads`): keeps the scan as a single unsplit morsel on one worker, matching `LimitOffsetOp::resolved`'s serial/parallel boundary.
2. **Morsel splitting (`Database::split_table_morsels` -> `btree::split_table_morsels`)**:
   - When parallel (`!leaf_only && !selective_limit_hint && worker_threads > 1`), requests `target_morsels = worker_threads * 4` disjoint half-open `Range<RowId>` morsels.
   - For trees of height 1 (single leaf root), returns the single range. For height `>= 2`, walks **internal B+ tree nodes only** (zero leaf page I/O) under `smo_lock.read()` until the frontier has at least `target_morsels` pointers or reaches level 1 (leaf pointers), then groups the frontier into `min(target, frontier.len())` contiguous `Range<RowId>` buckets.
3. **Chunked leaf scanning (`PaxLeafChunkState` & `OwnedPaxCursor` in [exec/cursor.rs](../src/exec/cursor.rs))**:
   - Workers atomically claim morsel indices via `next_morsel.fetch_add(1, Relaxed)`.
   - Each `OwnedPaxCursor` snapshots a bounded chunk of PAX leaf `Buffer`s under a brief `smo_lock.read()` using `FetchHint::BulkScan`. The chunk size starts at `min(4, cursor_chunk_leaves)` and doubles each refill up to `cursor_chunk_leaves` (default `64`).
   - `smo_lock.read()` is released before MVCC visibility mask generation, range trimming, Arrow extraction, detachment, and quiet hint-bit sweeper notification (`on_quiet_scan_leaf`).
   - Between chunks, if `table.smo_epoch()` is unchanged, traversal resumes directly at `cached_next_leaf`; after a concurrent split or compaction, it re-descends from the root using the fence key `next_cursor = last_max` and trims any overlapping `RowId`s.
4. **Filtering and shared `limit_hint` cap**:
   - When the full predicate lowers to fixed-width comparisons or null tests and there is no limit hint, `LeafFilter` maps its inputs separately from the output columns. An adjacent passthrough project can drop predicate-only columns and restore aliases, repeated columns and RowId order after extraction.
   - After range trimming, count visible candidates once in `rows_scanned`. Evaluate the bound predicate on borrowed page arrays and retain only visible slots where the result is TRUE. Size chunks, fetch overflow values and resume a pending page from that filtered list. When the predicate or the range trim removed slots, rebuild the slot mask from the filtered list, so a single-chunk leaf is still extracted through the mask and never searches the list for each slot. The original visibility bitmap is never used once the list has changed. Physical occupancy still samples the whole leaf. Poll cancellation even on rejected leaves.
   - Gathered primitive values can escape if owned. Detach remaining page aliases, including out-of-line views, before coalescing. Only cursor snapshots and a pending leaf retain pages across calls. Drop the final page reference before notifying the quiet hint sweeper.
   - Other scans count detached candidates, apply `pushed_pred` through `ArrowPaxBatch::filter_with_predicate` and evaluate residuals through the shared selection path. Public low-level cursors retain their original semantics.
   - Applies `limit_hint` *after* all filters using a shared atomic `emitted_rows` counter so concurrent workers collectively emit at most `limit_hint` qualifying rows (truncating the straddling batch). Compacts sparse views if filtering or slicing reduced row count.

### `IndexScanSource`, `SpineScanSource`, `ValuesSource`, and `ConcatSource`

- **`IndexScanSource`**: `index_key_ranges` evaluates the `IndexKeys` once at construction using `coerce_index_eq_value` and `coerce_index_range_bound` (preserving cross-numeric inequality semantics) and encodes byte bounds via `encode_scan_bounds`. The scan reads the resulting ranges one after the other, in the order of the index. For `ORDER BY … LIMIT`, it can also read them backwards or merged, and only as many entries as its `EntryBudget` has. Pulls up to `min(target_batch_size, limit_hint)` visible projected rows per poll via `OwnedTransaction::next_owned_index_rows` (which handles index traversal, `RowId` lookup, and MVCC recheck). An `IndexBatchBudget` ends a batch at `chunk_budget_bytes(4)` as a table scan does: the leaf has the lengths of long values, so a row that no longer fits is not read, and the next batch begins with it. Only the first row of a batch can be longer. The source then converts to `RecordBatch` (`rows_to_record_batch`), applies residual `VecExpr` filters, enforces `limit_hint`, and compacts sparse views. On error, transitions to `IndexScanState::Failed` and returns `Error::ScanCursorFailed` on any subsequent call.
- **`SpineScanSource`**: Asks `TableAccess::view`, which validates the materialized view's `registration_id` via `prepared_view`, clones an immutable `SpineSnapshot` lock-free in $O(1)$ without holding any view lock during scanning, streams positive-weight output rows in bounded `target_batch_size` chunks (expanding multiplicities via `PositiveWeightExpander`), re-checks the `registration_id` stamp on every batch to detect concurrent `DROP MATERIALIZED VIEW`, records `rows_scanned`, and applies its optional `VecExpr` filter.
- **`ValuesSource`**: Eagerly evaluates all row-independent `BoundExpr` cells once at construction (`ValuesSource::build`), moving parameter/fold errors out of the hot loop and reporting `max_parallelism = 1`.
- **`ConcatSource`**: Wraps each branch that has operators in `StageAsSource` ([plan.rs](../crates/fdb-query/src/exec/pipeline/plan.rs), backed by `StageStepperState`). Each worker maintains its own `ConcatLocal { cur_idx, cur_local }` starting at branch 0 and pulling from the shared branch source objects. Because a single non-concurrency-safe branch (such as `ValuesSource` or a `StageAsSource` containing a serial `LimitOffsetOp`) would duplicate rows if pulled by multiple workers, `ConcatSource::max_parallelism` returns the **minimum** `max_parallelism` across all branches (clamped to `>= 1`).

---

## Streaming Operators

Streaming operators implement `VectorizedOp` ([pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs)), transforming each input `ExecBatch` into `0..N` output batches via an `emit` callback (returning `Ok(false)` to request early stop) and optionally flushing buffered/spilled state at EOF via incremental `flush_next`:

| `OpDesc` | Runtime Struct | `supports_parallel` | `can_amplify` | Weighted Z-Set Batches |
| :--- | :--- | :--- | :--- | :--- |
| `Filter` | `FilterOp` | `true` | `false` | Preserved in lockstep |
| `Project` | `ProjectOp` | `true` | `false` | Preserved unchanged |
| `Negate` | `NegateOp` | `true` | `false` | Flips `None -> -1` or `w -> -w` |
| `LimitOffset` | `LimitOffsetOp` | `true` iff parallel mode (`budget.is_some()`) | `false` | Preserved in lockstep |
| `HashJoinProbe` | `HashJoinProbeOp` | `!state.is_spilled() && kind != JoinKind::Full` | `true` | Rejected (`Error::Unsupported`) |
| `NestedLoopJoinProbe` | `NestedLoopJoinProbeOp` | `kind != JoinKind::Full` | `true` | Rejected (`Error::Unsupported`) |
| `IndexNestedLoopJoin` | `IndexNestedLoopJoinOp` | `true` | `true` | Rejected (`Error::Unsupported`) |
| `TableFunc` | `TableFuncOp` | `true` | `true` | Rejected (`Error::Unsupported`) |

- **`TableFuncOp` ([table_func.rs](../crates/fdb-query/src/exec/pipeline/table_func.rs))**: Evaluates correlated `generate_series` / `unnest` (with optional `WITH ORDINALITY`) over each input batch in bounded `target_batch_size` output chunks, repeating surviving outer columns via Arrow `take` and reading `ListArray` child buffers directly for `unnest`. Marks `can_amplify() == true` so lazy streaming (`StageStepperState`) slices input batches adaptively.
- **Vectorized array kernels & XXH3-64 ([vec_expr/array.rs](../crates/fdb-query/src/exec/vec_expr/array.rs), [xxh3.rs](../crates/fdb-query/src/exec/xxh3.rs))**: Array construction, concatenation/append/prepend, indexing/slicing, containment/overlap, and quantified `ANY`/`ALL` run vectorially over Arrow `ListArray` offsets and child buffers (with direct primitive fast paths for 1-D `Int64[]`), and recursive `List` buffer sizing/ownership/detachment feeds `MemoryManager` and `.run`/`.spine` spilling. `hash64` runs pure-Rust XXH3-64 with zero-allocation integer fast lanes; `random()` / `setseed()` share a lock-free `StatementExecState` propagated via RAII `StatementExecGuard` across both serial and parallel worker threads.

### `FilterOp`, `ProjectOp`, `NegateOp`, and `LimitOffsetOp` ([spool.rs](../crates/fdb-query/src/exec/pipeline/spool.rs))

- **`FilterOp`** uses [the shared selection evaluator](../crates/fdb-query/src/exec/selection.rs). `RuntimeState::build_ops` combines adjacent filters and an optional passthrough project. Computed projects, limits, joins, fan-out and flush points end the chain. Both push and lazy execution receive a dense `ExecBatch` at emission.
- A synchronous `BatchView` borrows the input. Identity and contiguous intervals use ranges. Other selections use physical bitmaps or increasing u32 positions. A total predicate may intersect its result with the physical mask. Fallible or batch-dependent expressions run on active rows only. A guarded gather leaves unused slots bufferless. UNKNOWN stays active within Kleene chains and drops at the completed predicate.
- At emission, reuse ranges or apply an Arrow filter or take to each distinct demanded column and the optional signed weights. Keep aliased owner groups and compact sparse views at this boundary. A range slice keeps repeated projections aliased, so compaction copies each payload once. The gather reservation covers only the out-of-line payload of the selected rows. A bounded chunk of a large DBSP delta still shares the delta's whole data buffers, and charging those would refuse any update larger than the limit. Charged and pinned inputs always charge their output. For a fresh uncharged input the caller decides (`FreshOutput`). DBSP charges every derived delta, as its filter always has. SQL leaves a fresh source batch's filtered output uncharged, as `FilterOp` and scan residuals did, because the sink charges those rows when it stages them. Charging both would count the same rows twice and starve a 256 KiB DISTINCT/EXCEPT. Queues and breakers still stage independently. A SQL admission retry releases temporary selections first.
- DBSP uses the same filter in linear evaluation, exact snapshots and initialization. Only an adjacent private passthrough project in a linear stream can fuse. Consolidation, shared streams, retained state and publication keep their existing boundaries.
- **`ProjectOp`**: Evaluates each `(expr, output_type)` with `expr.eval_array`, handles 0-column projections with `zero_col_record_batch`, and forwards `batch.weights` unchanged.
- **`NegateOp`**: Calls `batch.negate()`, converting unweighted batches to explicit `-1` weights for Z-set `EXCEPT`.
- **`LimitOffsetOp`**: Fixed at construction into one of two modes:
  - **Serial mode (`LimitOffsetOp::new`, or `LimitOffsetOp::resolved` when `offset > 0`, `limit.is_none()`, `worker_threads <= 1`, or `limit <= parallel_limit_threshold()`)**: `supports_parallel() == false`. Uses per-worker `LimitOffsetLocal::Serial { skipped, emitted }` counters, preserving exact source order.
  - **Parallel mode (`LimitOffsetOp::resolved` when `offset == 0 && worker_threads > 1 && limit > parallel_limit_threshold()`)**: `supports_parallel() == true`. Uses a lock-free `SharedLimitBudget { remaining, delivered }`. Workers atomically reserve `min(batch_rows, remaining)` via `fetch_update`, slice and emit that exact count, then add to `delivered`. Crucially, early stop (`Ok(false)`) is requested only once `delivered >= limit`, ensuring a worker never trips the pipeline-wide stop flag while a sibling still holds an undelivered reservation.
  - **Zero-limit shortcut**: `LimitOffsetOp::requires_input()` returns `self.limit != Some(0)`, allowing the scheduler and `PipelinePlan` to skip source initialization entirely.

---

## Join Execution (Hash, Grace, Nested-Loop, and Index Nested-Loop)

The hash and nested-loop joins live in [join/mod.rs](../crates/fdb-query/src/exec/pipeline/join/mod.rs), the index join in [storage/inlj.rs](../src/exec/storage/inlj.rs). They support `fdb`'s 8 `JoinKind` variants (except `IndexNestedLoopJoinOp`, which rejects `Full` and `Mark { is_in: true }`). None of the join operators accept weighted Z-set batches (`weights.is_some()` returns `Error::Unsupported`).

### Join Kinds and Bounded-Chunk Candidate Evaluation (`JoinStreamEvaluator`)

| `JoinKind` | Output Schema | Match Semantics |
| :--- | :--- | :--- |
| `Inner` / `Cross` | `left + right` | Emits every `(l, r)` passing equi-keys and `residual_on`. |
| `Left` | `left + right` | Emits matched pairs plus unmatched left rows padded with right `NULL`s. |
| `Full` | `left + right` | Emits matched pairs, unmatched left rows padded with right `NULL`s, and unmatched right rows padded with left `NULL`s (tracked via a per-partition/build `matched_right` bitmap; probes run serially so build-match bits stay contention-free). |
| `Semi` | `left` | Emits each left row at most once if any right row matches; short-circuits (`ProbeAction::SkipLeftRow`) on first match. |
| `Anti` | `left` | Emits each left row that has no matching right row; short-circuits on first match. |
| `Single` | `left + right` | Scalar subquery join: emits at most one matching right row per left row (or right `NULL`s if zero matches); errors with `"scalar subquery produced more than one row"` on a second match. |
| `Mark { is_in: false }` | `left + Bool` | Correlated `EXISTS`: appends non-null `true` if matched, `false` otherwise; short-circuits on first match. |
| `Mark { is_in: true }` | `left + nullable Bool` | `IN` / `NOT IN`: evaluates `residual_on` with 3-valued `eval_bool_3vl`, tracking `saw_true` and `saw_null` per left row (`true` if any match, `NULL` if no match and any `NULL`, else `false`). |

In-memory hash join and nested-loop join probe outer batches in tiles of `target_batch_size` rows and stream candidate `(l_idx, r_idx)` pairs into `JoinStreamEvaluator`. The evaluator buffers at most `chunk_size` candidate pairs before gathering combined columns (`build_combined_batch`), evaluating `residual_on`, and emitting — keeping working memory strictly `O(chunk_size + n_left)` and honoring downstream early stop immediately.

### Canonical Join Keys and Cross-Family Fallback

`encode_join_key_value` normalizes equi-join keys so cross-numeric joins hash identically:

- `NULL`: returns `false` (cannot match) unless the key's `null_safe` flag is `true` (as in `IS NOT DISTINCT FROM`), in which case byte `0x00` is emitted.
- Any numeric (`Int32`, `Int64`, `UInt64`, `Float32`, `Float64`): normalized through `SqlNumber::canonical_value()` with type tag `0x10` (`Int64`), `0x11` (`UInt64`), or `0x12` (`Float64` bit pattern), preserving `total_cmp` identity (`-0.0 != +0.0`, `NaN` bit patterns, `u64::MAX`).
- `List`: tag `0x21` + `depth: u8` + per-element canonical encodings (`0x01` for `NULL` element, recursive element tags otherwise) + `0x00` terminator (unifying numeric element arrays such as `Int32[]` and `Float64[]` consistently with `sql_compare`).
- Non-numeric scalar types: tag `0x20` (+ optional `DataType::encode` tag when `tagged = true`, as used by `hash64`) followed by `encode_value`.

Each key column also records its `KeyFamily` (`Numeric` or `Other(DataType)`). If build and probe families differ (for example `Timestamp` vs `VarChar` or mixed-type dynamic keys), probing falls back to `HashJoinTable::probe_fallback_each`, which compares rows using exact `sql_compare`.

### In-Memory Hash Join (`HashJoinBuildSink`, `HashJoinTable`, `HashJoinProbeOp`)

[Join key selection](../crates/fdb-query/src/exec/keys.rs) checks the build and every probe, including nested concat branches. A single plain Int32, Int64 or UInt64 column on both sides of an ordinary equijoin of any kind uses Arrow values and validity directly. Int32 and Int64 sides can be mixed, signed and unsigned sides cannot. NULL rows are skipped. Randomized hashing finds a bucket and typed equality resolves collisions. A forward chain preserves duplicate order. The owning batch keeps the array live. The table estimate includes buckets, temporary tails and links. Multiple build chunks also need concatenation space. A single batch reuses its columns. Contiguous dense matches can use slices and other matches use Arrow take.

A spill switches the entire build and all probes to canonical encoded keys. The protected Grace drain stays funded during staging and table construction. Mixed, composite, computed and null-safe keys use the generic path throughout.

- **Build (`HashJoinBuildSink`)**: Workers compact sparse byte views and buffer right-side batches under `hash_join_build_local` reservations. Global spill pressure or insufficient hard-limit headroom for the estimated working set can transition the build to Grace spill mode. Finalization extends the staging reservation to cover the estimated table. If global usage remains at or below `spill_trigger_bytes` and the build has fewer than `u32::MAX` (`EMPTY_SLOT`) rows, `HashJoinTable::build_with_workspace` constructs a single immutable flat-chain hash table:
  - Open-addressed `buckets: Vec<u32>` (size `next_power_of_two(max(2 * n, 16))`) using a per-table randomized `RandomState` hasher (HashDoS defense).
  - The encoded strategy uses contiguous `key_bytes` storage with deduplicated `(start, len)` spans and forward singly-linked `next: Vec<u32>` chains appended at bucket tails so duplicate-key matches stream in build order with O(1) memory (`HashJoinMatchIter`).
- **Probe (`HashJoinProbeOp`)**: Before publishing a RAM table, the planner budgets a probe tile, key and residual work, an output tile, downstream work and any spilled spool input. The build rechecks the handoff against the actual table while it can still spill the staged input. It keeps the grant for mandatory reads and outputs. A grant for all configured workers allows concurrent probes of the immutable table. If only one worker fits, the probe runs serially. If neither fits, the build uses Grace. A spilled sort read through a lazy merge, directly or under `UNION ALL`, reports the merge's workspace as its spool input. The merge takes that share out of the grant and keeps it for the whole probe. A probe that reads only such merges asks for one worker's grant, because one cursor serves them all. A join whose output passes through a stage queue, in a `UNION ALL` branch or a streamed final stage, also sets aside the queue's working memory and its spill overflow in the grant. `ram_hash_builds` and `grace_hash_builds` count published modes.

### Out-of-Core Grace Hash Join, Recursive Re-Partitioning, and Skew Fallback

When the build side spills, `HashJoinBuildSink` partitions right-side rows into `P = choose_partition_count(spill_trigger_bytes)` unsorted `.run` files using `RadixPartitionWriter` and a per-join randomized `PartitionHasher`. Rows with non-`null_safe` `NULL` keys receive partition ID `u16::MAX` and are skipped unless `preserve_unmatched_build` is set (for `JoinKind::Full`), in which case they are preserved in a dedicated `null_key_rows` run and emitted NULL-padded at probe EOF. Build-only partitions (empty probe side) similarly stream through `EmitUnmatchedBuild`.

```mermaid
flowchart TD
    BUILD["HashJoinBuildSink"] -->|"Table and probe grant fit"| INMEM["HashJoinMode::InMemory\nFunded serial or parallel probe"]
    BUILD -->|"ShouldSpill or overflow"| GRACE["HashJoinMode::Spilled\nGrace probe partitioning (1 worker)"]

    GRACE -->|"NULL keys or empty build partition"| UNMATCH["emit_unmatched_left_rows\n(Left / Anti / Single / Mark)"]
    GRACE -->|"Probe EOF"| POP["Pop next (build_p, probe_p) task"]

    POP -->|"est_mem <= 75% spill_trigger"| PART_MEM["ActiveGraceTask::InMemoryBuild\nProbe 1 block per flush_next"]
    POP -->|"Oversized and depth < 4"| REPART["try_repartition_grace_pair\nRe-hash with next_depth(depth + 1)"]
    POP -->|"depth == 4"| SKEW["ActiveGraceTask::ChunkedSkew\n1-bit matched_bits / saw_null_bits"]

    PART_MEM -->|"Partition done"| POP
    REPART -->|">= 10% max-child reduction"| POP
    REPART -->|"< 10% reduction (key skew)"| SKEW

    SKEW --> LOAD["SkewPhase::LoadNextBuildChunk"]
    LOAD -->|"More build blocks"| PROBE["SkewPhase::ProbingChunk\nProbe all blocks, update bitsets"]
    PROBE --> LOAD
    LOAD -->|"All build chunks done (non-Inner)"| FINAL["SkewPhase::EmitFinal\nEmit Left / Semi / Anti / Single / Mark"]
    FINAL --> POP
    LOAD -->|"All build chunks done (Inner / Cross)"| POP
```

Key behavioural details of Grace mode:

- **Single-worker probe**: When `state.is_spilled()` is `true`, `HashJoinProbeOp::supports_parallel()` returns `false` so one worker owns the probe partitioner and incremental flush state machine.
- **Reader ownership (`GraceBuildReaderStorage`)**: Planned executions use `Planned(pending_probes)`; when the last probe acquires the build readers, ownership transfers out of `HashJoinState` so build `.run` files unlink as each partition completes. Standalone callers use `Reusable`.
- **During `process()`**: Probe rows with non-`null_safe` `NULL` keys or hashing to an empty build partition are never written to disk — `emit_unmatched_left_rows` emits them immediately for `Left`, `Single`, `Anti`, and `Mark`. Surviving probe rows are scattered via a matching `RadixPartitionWriter`.
- **Incremental `flush_next()`**: At EOF, the probe partitioner seals and pushes `(build_reader, probe_reader)` tasks onto `pending_tasks`. Each call to `flush_next()` advances by at most **one probe block**, keeping buffered memory bounded in both push pipelines and lazy `SqlBatchStream` iterators:
  - **Case A (`InMemoryBuild`)**: If `est_mem <= part_budget` (`(spill_trigger_bytes * 3 / 4).max(64 KiB)`) and reservation succeeds, loads the partition's build blocks into a `HashJoinTable` and probes one `probe_reader` block per `flush_next()`.
  - **Case B (Recursive re-partitioning)**: If oversized and `depth < MAX_GRACE_DEPTH` (`4`), re-partitions the build side using `hasher.next_depth(depth + 1)`. If the largest child partition shrunk by at least 10% (`max_child_rows * 10 < parent_rows * 9`), re-partitions the probe side with the same seed and pushes child tasks.
  - **Case C (`ChunkedSkew`)**: If re-partitioning cannot reduce the largest partition by 10% (extreme key skew) or `depth == 4`, switches to chunked build probing. Loads as many build blocks as fit in `part_budget`, builds a chunk `HashJoinTable`, and probes all blocks of `probe_reader`. For non-`Inner`/`Cross` joins, tracks 1 bit per probe row in compact `matched_bits` (and `saw_null_bits` for `Mark { is_in: true }`, reserved against `MemoryManager`), then streams a final pass (`SkewPhase::EmitFinal`) to emit unmatched `Left`/`Single` rows or `Semi`/`Anti`/`Mark` outputs.
  - **Cross-family fallback (`ActiveGraceTask::CrossFamilyFallback`)**: If `mixed_families` was observed during build spill or a probe batch contains incompatible key families, probe batches spill to `fallback_probe_writer` and are checked against build blocks via `probe_fallback_each`.

### Nested-Loop Join (`NestedLoopJoinBuildSink`, `NestedLoopJoinProbeOp`)

Used for cross joins and non-equi joins (for example inequality or `OR` join predicates):

- **Build**: Stages right-side batches under memory reservations, spilling to a single unsorted `.run` file (`NestedLoopJoinMode::Spilled`) if memory reaches `spill_trigger_bytes / 2` or `should_spill()` fires (or if final concatenation reservation fails).
- **Probe**: `supports_parallel() == true` in both in-memory and spilled modes for non-`Full` joins (`false` for `JoinKind::Full`, which tracks a `matched_right` bitmap across build blocks and streams unmatched right rows during `flush_next`). Processes left batches in `target_batch_size` tiles across all right rows/blocks, supporting all 8 `JoinKind`s.

### Index Nested-Loop Join (`IndexNestedLoopJoinOp`)

Streaming probe operator (no build stage) that probes a secondary B+ tree index on the right table for each outer row:

- Evaluates `probe_exprs` per left tile (`target_batch_size` rows), coerces each row's probe values via `coerce_index_eq_value`, encodes index scan bounds, and calls `IndexLookup::rows` ([txn.rs](../src/db/txn.rs)). That returns each visible row once, with the projected columns.
- **Neighbours are found in the same leaf.** Outer rows often need neighbouring rows, one after the other. So a lookup keeps a snapshot of the last leaf of the index, and one of the last leaf of the table (`LastLeaf` in [buffer_pool.rs](../src/storage/buffer_pool.rs)). If the next key or row belongs there, it does not begin at the root again.
  - A leaf is only kept from the second visit in a row on. Scattered rows never keep one, so writers need not copy pages because of them.
  - The results are the same. Each row is still checked against the snapshot of the transaction, which is older than the copy. Scans read from such copies too.
  - The table and the index are looked up in the catalog once for each outer batch, not for each row.
- **Fast short-circuit**: For `Semi`, `Anti`, and `Mark { is_in: false }` with empty `right_filters` and no `residual_on`, stops the index scan on the very first visible row (`can_short_circuit_first_live_row`).
- Otherwise buffers matched `(cand_l, compact_rows)` up to `chunk_size`, converts to `RecordBatch`, applies `right_widen_exprs` and `right_filters` vectorially, evaluates `residual_on`, and emits chunks.
- **Below a `LIMIT`** in the same pipeline (`first_rows`), the first tile and the first chunk only have as many rows as the limit and the offset need. Each further one is twice as large, up to `target_batch_size`. So `LIMIT 20` does not look up thousands of rows first, and a filter that removes most matches causes few small batches.
- Supports `Inner`, `Cross`, `Left`, `Semi`, `Anti`, `Single`, and `Mark { is_in: false }`; rejects `Full` and `Mark { is_in: true }` with `Error::Unsupported`. Parallel-safe (`supports_parallel() == true`).

### Cyclic joins with [`MultiwayJoinSource`](../crates/fdb-query/src/exec/pipeline/multiway_join.rs)

A multiway join reads its inputs from sealed spools. It drops rows with null join keys, maps signed integers to order-preserving 64-bit keys, keeps unsigned keys unchanged and interns canonical bytes for other supported domains. Each input sorts by its subset of the chosen variable order. A trie node is a range of rows with the same prefix.

At each depth the smallest candidate range proposes distinct values. The other inputs holding the variable must all contain each proposed value. Comparisons such as `a < b` narrow the candidates as soon as the other variable is bound. Small ranges use binary search. For ranges of at least 64 rows a worker can build a child hash table on demand, subject to the query memory budget. At a complete binding the operator gathers the product of matching row ranges in batches with Arrow `take`, preserving duplicate rows.

In memory, workers claim chunks of runs of the first variable. Under pressure, HyperCube partitioning hashes up to three variables into a grid. For a triangle, partitioning on just `a` would leave all of `S(b,c)` in every partition. Using both `a` and `b` lets every input split on a variable it holds. A radix writer stores each row in one stripe. A worker loading a cell checks the remaining grid coordinates present in that input, so each complete binding belongs to exactly one cell. Inputs with no grid variable are shared. The operator limits the number of stripe readers and concurrent cells according to available memory. If a cell cannot fit during loading, the worker splits each coordinate on one more hash bit and reads the finer cells from the same files. No output has escaped from the failed load. After five subdivisions an oversized cell still raises a memory error, for example when many rows share identical keys.

---

## Pipeline Breakers (Aggregates, Distinct, Sort, TopK, Window, and CTE Spools)

Every breaker sink implements `PipelineSink` ([pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs)) with `supports_parallel() == true` (default): workers accumulate into thread-local `LocalState`, the coordinator merges them sequentially in `combine()`, and `finalize()` seals the output into a shared `SpoolBuffer` or join state.

| `SinkDesc` | Runtime Struct | Weighted Input | Spill Strategy |
| :--- | :--- | :--- | :--- |
| `HashJoinBuild` | `HashJoinBuildSink` | Rejected | `RadixPartitionWriter` -> Grace Hash Join |
| `NestedLoopJoinBuild` | `NestedLoopJoinBuildSink` | Rejected | Unsorted `.run` file read block-by-block |
| `HashAggregate` | `HashAggregateSink` | Rejected | Radix-partitioned partial aggregates and DISTINCT argument keys |
| `Distinct` | `DistinctSink` | **Supported (Z-set mode)** | Radix-partitioned weighted `.run` files (`MAX_AGG_SPILL_DEPTH = 4`) |
| `Sort` | `SortSink` | Preserved | Sorted `.run` files -> `reduce_sorted_runs` (fan-in `<= 64`) -> lazy `SealedSpool::SortedMerge` |
| `TopK` | `TopKSink` | Preserved | Per-worker O(k + o) max-heap with compaction; downgrades to external merge sort if `k + o` exceeds budget |
| `Window` | `WindowSink` | Preserved | External sort by `(PARTITION BY, ORDER BY)` -> partition-at-a-time `MergeCursor` -> `StreamingWinState` for oversized partitions |
| `CteSpool` | `CteSpoolSink` | Preserved | Sequential `.run` file in `SpoolBuffer` (`SealedSpool::SpilledRuns`). Batches with other types, weights or `NULL`s start a new file, but other names do not |
| *(final)* | `ResultSink` / `RowResultSink` | Preserved / dropped on row conversion | In-memory final collection (`execute_pipeline_plan` / `execute_pipeline_plan_to_rows`) |

### `HashAggregateSink` ([agg.rs](../crates/fdb-query/src/exec/pipeline/agg/mod.rs))

- **Key index ([`GroupIndex`](../crates/fdb-query/src/exec/group_index.rs))**: Maps group keys to dense group IDs `0..num_groups`, in first-seen order. `DISTINCT` aggregate arguments use the same index.
  - A single Int32, Int64 or UInt64 key keeps its native values. Lookups hash the value with a per-table seed and compare integers.
  - Any other key is order-encoded (`encode_sort_key_column` with `asc = true, nulls_first = false`) and stored once, in an arena of append-only chunks with checked 32-bit offsets. Every growth is admitted before it is allocated.
- **Structure-of-Arrays (SoA) storage (`HashAggTable`)**: Group keys live in typed `GroupKeyCol` vectors and accumulators live in `ColAggAcc` vectors (zero `Value` boxing for primitive accumulators).
- **Supported aggregate functions (`VecAggSpec`)**:

| `AggKind` | `distinct: false` State | `distinct: true` State | Output Type & Overflow / Precision Rules |
| :--- | :--- | :--- | :--- |
| `CountStar` | `Vec<i64>` | N/A | `Int64`; `0` on empty ungrouped input |
| `Count` | `Vec<i64>` (skips `NULL`) | Deduplicates typed arguments | `Int64`; `0` on empty / all-null |
| `Sum` (`Int64`) | `sums: Vec<i128>`, `seen: Vec<bool>` | Deduplicates coerced `Int64` arguments | `Int64`; accumulates in `i128` and checks final `i64::try_from` (`SUM(INT64) overflow`); `NULL` if no non-null input |
| `Sum` (`UInt64`) | `sums: Vec<u64>`, `seen: Vec<bool>` | Deduplicates coerced `UInt64` arguments | `UInt64`; checked `u64::checked_add` (`SUM(UINT64) overflow`); `NULL` if unseen |
| `Sum` (`Float64`) | Optional exact floating subtotal per group | Deduplicates coerced `Float64` bit patterns | `Float64`; rounds the exact subtotal to nearest with ties to even |
| `Avg` | `int_sums: Vec<i128>`, optional exact floating subtotal per group, `counts: Vec<u64>` | Deduplicates typed arguments | `Float64`; converts each subtotal to `f64`, adds them, then divides by the count as `f64`; `NULL` if `count == 0` |
| `Min` / `Max` | `ExtremeCol` (typed per `DataType`) | Same as non-distinct | Same as input; floats compared via `f32::total_cmp` / `f64::total_cmp` |
| `BitAnd` / `BitOr` / `BitXor` | [`BitAggState`](../crates/fdb-query/src/exec/pipeline/agg/bits.rs) holds a 64-bit pattern and a seen flag per group | Only XOR needs deduplication | One nullable partial of the original integer type. Replay applies the same fold. |
| `ArgMin` / `ArgMax` | `ArgExtremeState` (`best_key: ExtremeCol`, `best_arg: ExtremeCol`) | Rejected | Output type of `arg`; ignores `NULL` keys; ties on equal `key` break deterministically by smallest `arg` (`NULL` last); spills and merges via 2-column `(best_key, best_arg)` partials |
| `ArrayAgg` | `ArrayAggState` (per group a [bag](../crates/fdb-query/src/exec/pipeline/agg/bag.rs) of encoded sort keys and values in a few large buffers, + tracked byte sizes) | Deduplicates finalized elements via canonical join key | `List` of `arg` type (depth `<= 4`); retains `NULL` elements; `ORDER BY` appends ENG-11 value tie-breaker; spills/combines via `BinaryViewArray` partial bags prefixed by a 12-byte `[count: u32 LE, payload_bytes: u64 LE]` header for O(1) replay admission. A partial bag has the bytes of the bag itself |
| `StringAgg` | `StringAggState` (the same bags, with sort key, text and separator) | Deduplicates finalized values | `VarChar`; ignores rows with `NULL` value or separator; `ORDER BY` appends ENG-11 value tie-breaker; spills/combines via the same 12-byte-header `BinaryViewArray` partial bag layout |

`BOOL_AND` and `EVERY` use Boolean minimum. `BOOL_OR` uses Boolean maximum. The ordinary extremum partials handle parallel merges and spilling. Both Boolean and bitwise aggregates ignore null inputs and return null when no value was seen.

`VAR_*` and `STDDEV_*` ([stat.rs](../crates/fdb-query/src/exec/pipeline/agg/stat.rs)) keep a count and the exact sums of `x` and `x²`, about 0.6 KiB per group. Exact sums merge in any order, so threads and spilling do not change the result. The final step also subtracts exactly, so values close together with a large mean keep their digits. Materialized views use a form of this state from which rows can be removed. `MODE` keeps a sorted map of value counts per group. Partial maps merge by adding counts and spill as `BinaryView` values.

- **Per-aggregate `FILTER (WHERE ...)`**: Each `VecAggSpec` carries an optional `filter: Option<VecExpr>`. Before evaluating an aggregate's argument expressions, the sink evaluates `filter` into an active-row mask and runs the argument expressions only on rows where `filter` is `TRUE`, while preserving empty-filter groups via group-presence tracking.

- **Ungrouped input** skips group IDs. `COUNT(col)` reads the validity count, `COUNT(*)` the row count, and `MIN`/`MAX` use Arrow's kernels. Integer `SUM` and `AVG` use exact 128-bit partials, because Arrow's sums wrap or fail at 64 bits. A filtered `COUNT` counts the selection bitmap and gathers no payload.
- Ungrouped aggregation produces one row on empty input. Counts return zero and the remaining aggregates return `NULL`. Grouped aggregation produces zero rows.
- **Parallel pre-aggregation and partial-aggregate spilling**:
  - Workers pre-aggregate locally and spill under memory pressure. For queries with DISTINCT argument sets, worker state can also spill when the combined table cannot admit its growth.
  - A worker checks its memory after every step of at most `min(target_batch_bytes, limit_bytes / 32)`. For grouped aggregates this counts the input and the exact sums that new groups could need: about 280 bytes each for `SUM` and `AVG` of floating-point values, and about 570 for variances and standard deviations.
  - Ordinary aggregate partials partition by group. The partial schema stores an `i128` subtotal as `(hi: Int64, lo: UInt64)` and an exact floating subtotal as a compact `BinaryView`. Group-presence partials preserve groups whose DISTINCT arguments are all `NULL`.
  - DISTINCT COUNT, SUM, AVG and BIT_XOR keep one key per group, aggregate position, and non-NULL normalized argument. Spill partitions by that full key, so a hot group can span several partitions. Replay deduplicates each partition, reduces the unique arguments to ordinary partials, then merges all partials by group. Grouped and ungrouped queries can mix these DISTINCT aggregates with ordinary aggregates.
  - A drain converts the whole table when the conversion fits, and otherwise one range of groups at a time. The memory of the dropped key index pays for the conversion before the drain asks for more. What is left over is lent to the gather and the radix writer, so competing workers cannot take it and cut the output into tiny blocks.
  - Unsorted aggregate spill streams retain a 16-byte location per block in memory. Their files use the same Format v1 index layout as other runs.
  - Oversized replay partitions use up to `MAX_AGG_SPILL_DEPTH` (4) radix splits, then isolate keys if needed to fit the budget. The replay table's charge funds each split: it moves into the split's workspace when the table is dropped, before the partition is read, so a competing query cannot take it in between.

### `DistinctSink` in Z-Set Mode ([agg.rs](../crates/fdb-query/src/exec/pipeline/agg/mod.rs))

`DistinctSink` unifies `SELECT DISTINCT` and set difference (`EXCEPT`) using `ExecBatch.weights`:

- A `GroupIndex` maps each distinct row to an ID. One fixed-width column uses typed keys, and other rows their encoded full-row key.
- Each row adds `i128::from(weight)` (or `+1` when `weights` is `None`) to the net weight of its ID. Only the first occurrence of a key is retained in `kept_batches`.
- In `finalize()`, every unique key with `net_weight > 0` is emitted **once** (unweighted) into `output`. Keys whose net weight reaches `<= 0` (including zero-cancelled rows from `A EXCEPT B`) are dropped.
- **Spill path**: When the reservation signals global spill pressure or the hard limit leaves too little room to gather rows, the worker's drain (`DistinctLocal::spill_weights`) emits non-zero entries as weighted `ExecBatch`es (splitting rare `|net_w| > i64::MAX` values into exact `i64` pieces) into a weighted `RadixPartitionWriter`. A drain gathers up to 4,096 rows at a time within `limit_bytes / 32`, and the writer keeps partitions staged up to its own cap, so blocks stay large. `finalize()` consolidates one partition at a time, recursively re-partitioning up to `MAX_AGG_SPILL_DEPTH = 4` if a partition overflows.

Real `EXPLAIN` output from `fdb-sql` for `SELECT region FROM customers EXCEPT SELECT region FROM customers WHERE name = 'Bob';` illustrates how `ConcatSource` + `NegateOp` feed `DistinctSink`:

```text
Pipeline #0 [distinct_0]:
  PaxMorselSource [table=customers, projection=[2], row_id=false]
  => Distinct [spool=#0]
Pipeline #1 [distinct_1]:
  PaxMorselSource [table=customers, projection=[1, 2], row_id=false, filters=[(name = 'Bob')]]
  -> Project [cols=1]
  => Distinct [spool=#1]
Pipeline #2 [distinct_2]:
  ConcatSource [branches=2]
    SpoolSource [spool=#0, ordered=false]
    SpoolSource [spool=#1, ordered=false]
    -> Negate
  => Distinct [spool=#2]
FinalPipeline:
  SpoolSource [spool=#2, ordered=false]
```

### `SortSink` and `TopKSink` ([sort.rs](../crates/fdb-query/src/exec/pipeline/sort/mod.rs))

Both sinks sort using order-preserving byte keys (`EncodedKeys` from [`row_keys.rs`](../crates/fdb-query/src/exec/pipeline/sort/row_keys.rs), respecting each `SortKeySpec { expr, asc, nulls_first }`). They fall back to a stable, fallible merge sort (`try_sort_by` + `compare_sort_values` / `sql_compare`) if any sort key evaluates to `ColumnarValue::Dynamic`.

**Both can be cancelled at any time,** which takes four things:

- `stop::sort` ([stop.rs](../crates/fdb-query/src/exec/stop.rs)) sorts 4,096 rows at a time, then merges them, and looks at the token in between. Equal rows keep their order, as with the sort of the standard library. That one is used if nobody can cancel the thread.
- `stop::concat` and `stop::take` copy large columns in parts, and expressions over many rows are evaluated in parts.
- **All keys are in one buffer.** Freeing an allocation takes about 20 ns and cannot be interrupted, so with one for each row, freeing 3 million keys took 66 ms. The bags of `ARRAY_AGG` and `STRING_AGG` and the heap of a top-k work in the same way.
- **Another thread closes the run files of a cancelled query** ([closer.rs](../crates/fdb-query/src/exec/spill/closer.rs)). The last `close` waits until the kernel has written the pages that are on their way to the disk, which took up to 5 s on a busy one. The thread ends when no file is left. If 64 are waiting, whoever deletes a file closes it.

What each of them does:

- **`SortSink` (full `ORDER BY`)**:
  - Global spill pressure or insufficient hard-limit headroom for the estimated sort workspace triggers writing a sorted `.run` file (`flush_sorted_run`) carrying `EncodedKeys` for every block. Once external sorting starts, a per-run staging cap limits subsequent run sizes. Dynamic sort keys use the in-memory fallback.
  - When runs were spilled, `finalize()` calls `reduce_sorted_runs` (`MergeMode::RawSort`, `max_fanin = 64`) and seals the output spool as `SealedSpool::SortedMerge` (offset `0`, limit `None`), so downstream `SpoolSource` merges lazily without materializing the sorted output a second time.
  - When everything stayed in RAM, concatenates, sorts indices, gathers `target_batch_size` chunks, and pushes them into `output`.
- **`TopKSink` (fused `ORDER BY ... LIMIT k [OFFSET o]`)**:
  - Sets `heap_cap = offset.saturating_add(limit)` (or `0` when `limit == 0`, which returns `Ok(false)` immediately on first `consume`).
  - Each worker maintains a `BinaryHeap<TopKEntry>` max-heap of size `<= heap_cap`, ordered by `(key, batch_idx, row_idx)` so `heap.peek()` gives the worst surviving key in O(1) for instant rejection of incoming rows. The keys point into the buffer of their batch, which lives until the next compaction.
  - **Input in the order of an index** (`with_sorted_keys`): the sink ends the stage as soon as no later row can be among the first ones. If all keys are in order, that is when the heap is full. Otherwise it is when a row is worse than the worst of the heap in the keys that are in order. `RuntimeState::run_first_rows` gives the scan an `EntryBudget`, and runs [the other plan](SQL_INTERNALS.md) into a new sink if it is used up.
  - **Dead-row compaction**: Retained batches are compacted (`local.compact`) whenever `retained_rows > max(heap_cap * 4, 4096)` or memory pressure triggers, keeping live memory O(`k + offset`).
  - **Automatic downgrade**:
    - If the compacted heap still faces global spill pressure or needs more hard-limit headroom, `switch_to_spilled_mode` flushes it as a sorted `.run` file and switches the worker to external merge sort. `finalize()` calls `reduce_sorted_runs` and seals `SealedSpool::SortedMerge` with `(offset, Some(limit))`.
    - If a key yields `ColumnarValue::Dynamic` or changes concrete non-null `DataType` across batches, `switch_to_fallback` compacts prior heap survivors and falls back to full sort in `finalize()`.

### `WindowSink` ([window.rs](../crates/fdb-query/src/exec/pipeline/window/mod.rs))

`WindowSink` appends `[window_cols...]` to `[input_cols...]` for all 14 `WindowFuncKind`s: `RowNumber`, `Rank`, `DenseRank`, `Lag`, `Lead`, `FirstValue`, `LastValue`, `NthValue`, `CountStar`, `Count`, `Sum`, `Avg`, `Min`, and `Max`.

- **Frame rules**:
  - `ROWS` counts positions. Offset `RANGE` uses one integral or timestamp key and widened distances in sort order. Peer groups share advancing endpoints. RAM extrema use a monotone deque. Spill replay splits a moving extremum into a shrinking suffix and a growing prefix, reconstructing winning positions one block at a time. Numeric reductions retract departing values with wide integer or exact float state.
- **Active-row evaluation**: For fallible expressions (or coercions that may fail), `frame_active_rows` computes the exact union of rows referenced by any non-empty frame (using a difference array in O(N)), and `eval_array_active_mask` / `eval_cv_active_mask` evaluate the argument only on active rows so errors in unreferenced rows are never triggered. `LAG`/`LEAD` similarly mask value and default expressions to referenced rows only.
- **In-memory O(N) fast paths**:
  - `COUNT(expr)` builds a per-partition prefix sum (`prefix[hi + 1] - prefix[lo]`) to answer *any* frame in O(1) per row.
  - `SUM` and `AVG` advance both endpoints monotonically. Each active row enters and leaves at most once. RAM and spill share the checked integer accumulator and exact retractable float sum.
  - `MIN` and `MAX` use a forward cursor for `UNBOUNDED PRECEDING` frames.
  - `FIRST_VALUE`, `LAST_VALUE`, `MIN`, `MAX`, and default-less `LAG`/`LEAD` gather outputs in a single Arrow `take::take`.
- **External sort & partition-at-a-time streaming (`finalize_spilled`)**:
  - Uses the same global pressure and hard-limit headroom checks as `SortSink` and spills sorted `.run` files keyed by `(partition_by [ASC, NULLS FIRST], order_by)`.
  - Reduces runs via `reduce_sorted_runs` (`max_fanin = 64`), streams through `MergeCursor`, and reuses the admitted partition prefix up to the first order column. Dynamic ordering keeps its comparison validation. Marks `output.spill_output()` so completed output batches go straight to disk while the merge reader is active.
  - Partitions that fit under `partition_cap = (spill_trigger_bytes / 2).max(64 KiB)` are evaluated via `eval_and_emit_single_partition`.
  - **Oversized spilled partitions (`eval_and_emit_spilled_partition` / `StreamingWinState`)**: When a single partition exceeds `partition_cap` (such as an unpartitioned `OVER (ORDER BY x)` over a huge table), it spills to a temporary partition `.run` file and streams block by block.

| Streamable over oversized spilled partition | Strategy |
| :--- | :--- |
| `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()` | 1-pass streaming with peer comparisons across blocks. Without `ORDER BY`, the partition is one peer group. |
| `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `FIRST_VALUE`, `LAST_VALUE` with `UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING` (or `RANGE .. CURRENT ROW` with no `ORDER BY`) | 2-pass streaming (`needs_prepass()` reduces the whole partition on pass 1, broadcasts constant on pass 2) |
| Same aggregates / `FIRST_VALUE` / `LAST_VALUE` with `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | 1-pass per-row streaming (`PrefixRows`) |
| Same aggregates / `FIRST_VALUE` / `LAST_VALUE` with `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (with `ORDER BY`) | Compare peers across block boundaries and reduce each peer group before emitting its results. `FIRST_VALUE` uses the partition's first row. |
| `LAG` and `LEAD`, including row-dependent offsets and defaults | Read the selected rows through a retained spill-block cache. Evaluate the default on rows that need it. A NULL offset yields NULL. |
| Bounded `ROWS` frames such as `BETWEEN N PRECEDING AND M FOLLOWING` | Retain active aggregate inputs under a memory reservation and release them as the frame advances. `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` read only the selected row. |
| `UNBOUNDED PRECEDING` through an offset | A cursor over admitted spill blocks advances to the delayed endpoint. Memory usage is independent of the offset. |
| Frames ending at `UNBOUNDED FOLLOWING` | Reduce the first active suffix and retract outgoing rows for counts, sums and averages. For extrema, sweep backwards, retaining a winner position per block and local positions for one block. Value functions read the selected endpoint. |
| `RANGE BETWEEN CURRENT ROW AND CURRENT ROW` | Reduce each peer group once, including peers that span runs. |

#### Only the first rows of each partition

If nobody needs more than `most` rows of a partition ([the optimizer decides that](SQL_INTERNALS.md#59-the-first-rows-of-each-partition-cratesfdb-querysrcsqloptphysicalpartitionsrs)), `WindowSink` does not sort its whole input. Each thread keeps the places of the first rows of each partition in a hash table ([`first_rows.rs`](../crates/fdb-query/src/exec/pipeline/window/first_rows.rs)), and the window then sorts and numbers only those.

- **Batches stay in memory** until they have more than 16,384 rows and less than a quarter of these are first rows. Then the first rows are copied into one batch. A batch without any first row is dropped at once.
- **The threads' rows are combined** in the same way, one thread after another.
- **It gives up and sorts everything** if memory is short, if a batch has weights, or if more than 90 % of over 65,536 rows are first rows. This is always correct, because the filter above the window still decides.
- **Not with sort keys of a type that is only known later,** and not with a limit above 32.

### `CteSpoolSink`, `SpoolBuffer`, and Recursive CTE Status ([spool.rs](../crates/fdb-query/src/exec/pipeline/spool.rs))

`CteSpoolSink` materializes shared CTEs (referenced more than once) and decorrelation domains into a `SpoolBuffer`. Once sealed (`OnceLock<SealedSpool>`), a `SpoolBuffer` holds one of four immutable representations:

1. **`InMemory`**: `Vec<ExecBatch>` plus its `MemoryReservation`; zero-copy `Arc` clones to consumers.
2. **`SpilledRuns`**: One or more sequential `.run` `Arc<RunFileReader>`s; `SpoolSource` maps a flat atomic block counter across runs and reads blocks lock-free via `pread` (`read_batch_retained`), capping parallelism by `available_bytes / (2 * max_block_read_bytes)`.
3. **`SortedMerge`**: Sorted `.run` readers plus `(offset, limit)`; `SpoolSource` opens a lazy single-threaded `MergeCursor` (`MergeMode::RawSort`) in `init_local()` and applies `offset`/`limit` on the fly.
4. **`Chain`**: Sealed `InMemory` and `SpilledRuns` spools read one after another. `SpoolBuffer::concat` builds it without copying rows. When every part is in memory and they hold at most a given row count, it shares their batches as one `InMemory` spool instead. Readers stream a chain through `SpoolSource`, so `is_spilled()` is true for it.

**Recursive groups (ENG-5).** A `RecursiveGroup` sink evaluates one strongly connected component of recursive CTEs: a single CTE or a mutually recursive group. Each member keeps its own state (a `UNION` row index, keyed state, or a `UNION ALL` frontier), its own `R_old` and `Δ` per round, and its own step variants. A step that reads group members `k` times is expanded by the semi-naive product rule into `k` variants: variant `j` reads `Δ` at reference `j`, `R_new = R_old ∪ Δ` at references before `j`, and the round-start state `R_old` at references after it, so each new derivation is produced exactly once. All members advance together, and the group stops when every member's frontier is empty. A multi-row index over `R_old` or `Δ` (`MultiRowKeyedStore`, spillable) serves equality lookups into a member that is not keyed on the join columns. `RecursiveOutput` reads one member's final state for the rest of the query.

**Nested groups (REC-8).** The step of a keyed group may contain another `RecursiveGroup` stage. If it reads the outer frontier or state, those relations are spooled as its captured inputs, and the stage runs again in every outer round. If it reads neither, it runs once. A step subplan with several consumers is spooled once per round.

**Early end (REC-9, PL-16).** Each of the `row_stops` (`stop_after` in `EXPLAIN`) names a number of rows and a filter. After each round, the driver counts the new rows that pass the filter, and the recursion ends as soon as one of the numbers is reached. The planner only adds them if no later round changes a row (`final_rows` and `one_row` in [`opt/recursion.rs`](../crates/fdb-query/src/sql/opt/recursion.rs)). The filters still run on the result. `EXPLAIN ANALYZE` then reports `termination=row limit`.

The [recursive driver](../crates/fdb-query/src/exec/pipeline/recursive.rs) reuses one step plan. `StepRunner` executes invariant producers once, keeping their RAM tables or reusable Grace readers. `EXPLAIN` labels them `[hoisted]`. Each round replaces the working input and resets dependent producers. Frontiers of at most one target batch run on the calling thread. Stateless RAM pipelines can reuse worker locals. The frontier promotes to a spill spool under pressure. A step that scans `R_old` or `R_new` without an index reads a chain of the earlier frontiers, so a round adds its frontier without copying the rows before it. Under memory pressure the driver moves the parts still in memory to one spilled part, writing each row at most once. A lookup into the `R_old` or `Δ` index gathers the matches of a probe batch into one right-hand batch per chunk.

**Adaptive frontier expansion (ENG-4).** A step input that is a plain scan of a base table with a secondary index is not materialized into an outer spool before the recursion. The planner lowers such a step variant twice. The hash template reads the table directly in a hoisted `HashJoinBuild` stage. The index template (`AdaptiveIndexVariant` in `EXPLAIN`) probes the table's index with `IndexNestedLoopJoin` under the statement snapshot. Both templates turn an inner equi-join so the table is on the inner side, unless the other side is a recursive index lookup. The pair is kept only when the index template uses at least one index join and neither template reads a table in a stage that runs every round. Otherwise the variant falls back to the materialized spool. At each round the driver adds the variant's exact delta rows to its cumulative frontier `F`. It probes the index while the rows those probes are expected to fetch stay within the build size: `F · Σ(|E| / NDV(key)) ≤ θ · Σ|E|`, where θ is `recursive_lazy_build_threshold`, `|E|` is each probed table's estimated rows and `NDV(key)` the product of the ENG-6 distinct counts of the index prefix columns the probe binds, all read once from the statement's catalog. Without column statistics the per-probe fanout is 1, which compares `F` itself with `θ · Σ|E|`. Measured on an RMAT graph (4,096 vertices, 65,536 edges), an index probe costs about 2.5 µs per fetched row and the hash build about 0.15 µs per row, so the default θ = 0.05 sits near the break-even point. On the first round above the bound it creates the hash runner, which builds the table once and shares it with other variants and templates hashing the same input. Every later round hashes. `θ = 1.0` never builds and `θ = 0.0` always hashes. `ExecutionStats::recursive_inlj_rounds` and `recursive_hash_rounds` count each mode's rounds. Dropping a probed index invalidates prepared plans through the index stamp.

`UNION ALL` preserves multiplicity. The `UNION` sink feeds only new rows back, and [`Seen`](../crates/fdb-query/src/exec/pipeline/seen.rs) knows which ones are new. Rows of one or two integer columns (`INT`, `BIGINT`, `UINT64`, `TIMESTAMP`) are kept as numbers in a set with 32 parts, each with its own lock, so workers rarely wait for each other. Rows with a `NULL`, and rows of all other schemas, go into one shared index over the whole row. If the set would need more than a quarter of the memory at which spilling starts, or gets no more memory, one worker moves its rows to that index, which can spill, and the recursion goes on with it. [Keyed state](../crates/fdb-query/src/exec/pipeline/keyed_state.rs) indexes Arrow rows by ordered key bytes. Under pressure it promotes to an ephemeral spine with a key prefix and full-row tiebreaker. Replacement retracts the previous row and adds the new one. All step readers finish before updates begin. `KeyedStateLookupJoin` probes matching keys directly. Plans labeled `[recurring scan O(|S|)/round]` materialize the current state once per round for general readers. Cancellation or an error drops the private state and temporary files.

[Temporal joins](../crates/fdb-query/src/exec/pipeline/join/temporal.rs) build a sorted right spine. Each key contains an equality prefix, time and row tie. Band probes widen search fences to retain possible arithmetic errors and recheck the ordered condition. ASOF seeks backwards through consolidated runs. Disk seeks use exact or paged fences, and a Bloom rejection requires an exact compatible prefix.

### Sideways information passing

[`ScanPushdownFilter`](../crates/fdb-query/src/exec/pipeline/join/sip.rs) runs on batches leaving a PAX or captured spool scan before an inner or semi join on one integer column. It can look through plain column projections. It rejects keys outside the build range or missing from a memory-accounted `BlockedBloomFilter`. The exact join still checks survivors, including nulls. This saves probes and can discard whole batches after reading them. The test profiler counts discarded rows in `sip_rows_skipped`.

A round-local in-memory hash build supplies its current keys. For indexed recursion the driver extends the summary as each frontier enters the index, including when the index spills. A keyed lookup needs all keys admitted so far. The old index excludes the current delta, while the new index covers all deltas through the current round. Retaining those earlier keys prevents false negatives. The filter leaves hoisted builds, outer joins and anti joins alone. If optional memory is scarce, the scan can use just the range or forward the original batch.

---

## Scheduling, Parallelism, Cancellation, and Result Streaming

### Threading Model and Worker Fan-Out ([scheduler.rs](../crates/fdb-query/src/exec/pipeline/scheduler/mod.rs))

`fdb` uses no async runtime. `execute_pipeline(pipeline, ctx)` computes the worker count via `Pipeline::effective_workers(ctx)`:

```text
if pipeline.serial                                     -> 1
else if ctx.worker_threads() <= 1                      -> 1
else if !sink.supports_parallel()                      -> 1
else if ops.any(|op| !op.supports_parallel())          -> 1
else                                                   -> min(ctx.worker_threads(), source.max_parallelism(ctx).max(1))
```

- **Zero-input shortcut**: If any operator reports `requires_input() == false` (such as `LimitOffsetOp` with `LIMIT 0`), the scheduler skips source/operator initialization and runs `init_local` -> `combine` -> `finalize` on the sink on 1 thread.
- **Single-worker fast path (`workers <= 1`)**: Runs `run_worker` inline on the calling thread with zero thread-spawn overhead, then calls `sink.combine` and `sink.finalize`.
- **Parallel fan-out (`workers > 1`)**: Runs worker `0` inline on the calling thread inside `catch_unwind` and up to `workers - 1` helpers on the database's [`ExecThreadPool`](../crates/fdb-query/src/exec/pipeline/pool.rs). The pool spawns its threads (`fdb-pipe-1` ..) on first use, at most `ExecutionConfig::worker_threads - 1` for all queries together, and parks them between stages. A helper is never queued behind another one: a stage claims threads that are parked or can be spawned right now and runs with as many as it got. Helpers take over the cancellation and the stack budget of the calling thread, and whatever the owner of the pool adds with `passing_on`. In `fdb`, that is how much of the [reserve](OPERATIONS.md#a-full-database) the thread may use. Dropping the `Database` joins every pool thread.
- **Worker loop (`run_worker`)**:
  1. Initializes `src_local`, each `op_locals[i]`, and `sink_local`.
  2. Pulls batches from `source.next_batch`, increments `stats.batches_processed`, strips zero-weight rows via `into_nonzero_weights()`, and pushes each batch recursively through `ops[0..k]` into `sink.consume`.
  3. After source EOF or an operator early stop, drains stateful operators upstream-to-downstream via `flush_next`, starting at `pipeline_stop.first_flush_op` (the first operator *after* the furthest stopped operator).
- **Early stop, errors, and panics**:
  - `PipelineStop` shares `first_flush_op: AtomicUsize` (for operator early stops like `LIMIT`) and `aborted: AtomicBool` (for sink stop, worker error, or panic).
  - Each worker holds a `StopOnDrop` guard disarmed only on `Ok(_)`; any error or panic aborts sibling workers immediately.
  - After all helpers finish, any panic is re-panicked with `"pipeline '<name>' worker thread panicked: <msg>"`; otherwise the first worker `Err` in deterministic worker order (`0, 1, ...`) propagates before `combine`.
  - On success, the coordinator calls `sink.combine(local, ctx)` sequentially in worker order (`0, 1, ...`), then `sink.finalize(ctx)`.

### Parallel-Safety Contract ([pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs))

Contributors implementing custom sources, operators, or sinks must satisfy this contract:

| Trait | Method | Contract |
| :--- | :--- | :--- |
| `PipelineSource` | `max_parallelism(&self, ctx)` | Default `1`. Returning `> 1` promises `next_batch` is safe to call concurrently from multiple workers sharing `&self` (each with its own `LocalState`) without duplicating or skipping rows (e.g. atomic morsel or block index). Sources returning `1` may store progress purely in `LocalState`. |
| `VectorizedOp` | `supports_parallel(&self)` | Default `true`. Must return `false` if concurrent calls to `process` / `flush_next` across independent `LocalState`s would produce wrong or non-deterministic results (e.g., serial `LimitOffsetOp`, spilled Grace `HashJoinProbeOp`). |
| `VectorizedOp` | `requires_input(&self)` | Default `true`. Return `false` only when guaranteed to emit zero rows regardless of input. |
| `VectorizedOp` | `can_amplify(&self)` | Default `false`. Return `true` when one input batch can emit many output batches (joins), enabling adaptive sub-slicing in `StageStepperState`. |
| `VectorizedOp` | `flush_next(...)` | Must make bounded progress per call (`FlushStatus::More` / `Done` / `Stopped`) so lazy streams stay bounded in memory. |
| `PipelineSink` | `supports_parallel(&self)` | Default `true`. Returning `true` promises `consume` only mutates its own `LocalState` (or synchronizes shared spill writers safely), and `combine` is associative/commutative across worker orderings. |

### Cancellation vs Pipeline-Local Early Stop

`CancelToken` ([sql/executor.rs](../src/sql/executor.rs)) is `Send + Sync`, can be cloned across threads, and feeds `ExecContext::cancelled`:

- **Query-wide cancellation (`ctx.is_cancelled() == true`)**: Workers exit promptly, and `execute_pipeline` returns `Err(Error::Cancelled)` **without** calling `combine` or `finalize` (releasing all RAII `MemoryReservation`s and `SpillFile`s on drop).
- **Pipeline-local early stop (`Ok(false)` from an operator or sink, e.g. `LIMIT` satisfied)**: Stops pulling upstream batches, drains downstream flushers, and **cleanly runs `combine` and `finalize`** so collected rows are preserved.
- **Lazy final stage**: Sources and operators that notice the token may stop as if there were no more rows. `PipelineBatchIter::next_batch` then returns `Err(Error::Cancelled)`, so `Ok(None)` always means that all rows were read. `SqlBatchStream` turns the error into `None` if only its own token was cancelled.

Everything outside of the pipelines finds the token of the session through the thread, in [`exec/stop.rs`](../crates/fdb-query/src/exec/stop.rs):

- **`stop::check()` belongs into every loop** over rows, pages or batches. It fails once the statement was cancelled. The threads of the pool take the token over from the one that gives them work.
- **`stop::shield()` hides the token** for work that has to be finished: undoing a write, freeing pages, and a commit from its log record on. Take a last look at the token right before it.
- **`stop::link()` calls a function when the token is cancelled,** for work that polls a flag of its own, such as the step of a view, or that sleeps.

### Lazy Result Streaming (`PipelineBatchIter`, `StageStepperState`, `SqlBatchStream`)

Materializing an entire result set is avoided by `SqlSession::execute_stream*` ([sql/mod.rs](../src/sql/mod.rs), [sql/executor.rs](../src/sql/executor.rs)), backed by `PipelineBatchIter` and `StageStepperState` ([scheduler.rs](../crates/fdb-query/src/exec/pipeline/scheduler/mod.rs)):

1. **Eager upstream breakers, lazy final stage**: `open_pipeline_plan_stream` executes all required upstream breaker stages first (honoring a caller-supplied `CancelToken` during that phase), then returns a single-threaded `PipelineBatchIter` over `final_stage`.
2. **Adaptive input sub-slicing for amplifying operators**: If any operator in the streaming stage reports `can_amplify() == true`, `StageStepperState` initializes `input_chunk_rows = INITIAL_AMPLIFYING_CHUNK_ROWS` (`16`). Incoming batches larger than `input_chunk_rows` are sliced and held in `pending_input`:
   - If pushing a chunk emits `> 2` batches or `> 2 * target_batch_size` rows, `input_chunk_rows` scales down proportionally (`chunk_rows * target_batch / emitted_rows`, min `1`).
   - If pushing emits `<= 1` batch and `< target_batch_size` rows, `input_chunk_rows` doubles up to `target_batch_size`.
3. **Incremental EOF flush & early resource release**: Once the source reaches EOF (or an upstream operator stops), `StageStepperState` releases the source and finished prefix operators/locals immediately (`StageResources::Owned`), stepping remaining `flush_next` operators one bounded emission at a time.
4. **Catalog re-check & MVCC snapshot lifetime**: `SqlBatchStream::next_batch` re-validates `PreparedStamps` before every batch (protecting against concurrent `ALTER TABLE ADD COLUMN` or `DROP MATERIALIZED VIEW`). An autocommit stream owns a `ReadOnlyGuard` that pins `oldest_active_read_ts()` until the stream is exhausted, cancelled (`stream.cancel()` / `token.cancel()`), errors, or drops.

### Native Scalar Functions in Vectorized Execution

Native scalar function calls (`VecExpr::Udf`) evaluate through the [`Udf`](../crates/fdb-query/src/exec/udf.rs) trait implemented by `UdfRuntime` ([`src/udf/`](../src/udf/mod.rs)). Active-row masks from `WHERE`, `CASE`, `COALESCE`, and aggregate `FILTER` are intersected with argument validity bitmaps before acquiring a worker slot so inactive and `NULL`-argument rows are never sent to a worker (empty or all-`NULL` batches skip the worker completely). Dense fixed-width Arrow columns are borrowed directly without copying, while sparse selections and variable-length columns pack into memory-accounted staging buffers charged to `MemoryManager` alongside worker image, scratch, and shared-ring reservations. Returned errors map worker-local dense row indices back to original batch row indices via the inverse row map, and cancellation propagates cooperatively through `stop::check` / `stop::link` across pool waits, crash-throttle backoff, worker startup, and in-flight calls.

```rust
use std::sync::Arc;
use fdb::{CancelToken, Database, SqlSession, Value};

fn stream_orders(db: Arc<Database>, min_amount: i64) -> fdb::Result<()> {
    let session = SqlSession::new(db);
    let token = CancelToken::new();

    // Pass `token.clone()` to another thread if you want to cancel mid-query.
    let mut stream = session.execute_stream_params_with_token(
        "SELECT id, amount FROM orders WHERE amount >= $1 ORDER BY amount DESC",
        &[Value::Int64(min_amount)],
        token,
    )?;

    let mut total_rows = 0usize;
    while let Some(batch_res) = stream.next_batch() {
        let batch = batch_res?;
        total_rows += batch.num_rows();
    }

    let stats = stream.stats();
    println!(
        "streamed {total_rows} rows (scanned={}, peak_mem={} B, spilled={} B)",
        stats.rows_scanned, stats.peak_memory_bytes, stats.bytes_spilled
    );
    Ok(())
}
```

---

## Manage Memory and Out-of-Core Spill

All bounded-memory primitives live in [crates/fdb-query/src/exec/spill/](../crates/fdb-query/src/exec/spill/mod.rs) and are shared by every pipeline breaker and live DBSP spine.

### Lock-Free `MemoryManager` and RAII `MemoryReservation` ([memory.rs](../crates/fdb-query/src/exec/spill/memory.rs))

`Database` owns a single `Arc<MemoryManager>` configured from `ExecutionConfig`:

- `limit_bytes = memory_limit_bytes.max(1)` (default `512 MiB`)
- `spill_trigger_bytes = floor(limit_bytes * spill_trigger_ratio)`, clamped to `1..=limit_bytes` (default `0.75 * 512 MiB = 384 MiB`)
- Atomic counters `used_bytes` and `peak_bytes` updated via lock-free CAS loops.

Each query also owns a `QueryMemoryAccount` inside `AtomicExecutionStats` so `ExecutionStats::peak_memory_bytes` tracks *that query's* exact peak memory even when multiple queries share the database's `MemoryManager`.

Operators request capacity through RAII `MemoryReservation` guards (`ctx.reserve_memory("label")`):

| Method | Behaviour |
| :--- | :--- |
| `try_grow(delta)` | Atomically adds `delta` if `used + delta <= limit_bytes`. Returns `Ok(MemoryPressure::Ok)` (`<= spill_trigger_bytes`) or `Ok(MemoryPressure::ShouldSpill)` (`> spill_trigger_bytes`). Exceeding the hard cap returns `Err(Error::MemoryLimitExceeded { requested, limit, scope })` and leaves the reservation unchanged. |
| `shrink(delta)` / `release_all()` | Releases bytes from both `QueryMemoryAccount` and `MemoryManager`. |
| `resize(new_bytes)` | Grows or shrinks to exactly `new_bytes`. |
| `absorb(&mut other)` | Moves reserved bytes between two guards on the same `MemoryManager` with zero global CAS churn. |
| `sibling(label)` | Creates a linked guard sharing the same `MemoryManager` and `QueryMemoryAccount` for transient scratch allocations. |
| `Drop` | Calls `release_all()`, guaranteeing zero memory leaks on normal exit, early `LIMIT`, cancellation, error, or panic unwind. |

```mermaid
flowchart LR
    OP["Operator / Sink"] --> GROW["reservation.try_grow(bytes)"]
    GROW --> OK["Ok(MemoryPressure::Ok)\nKeep state in RAM"]
    GROW --> SPILL["Ok(MemoryPressure::ShouldSpill)\nor Err(MemoryLimitExceeded)"]
    SPILL --> FLUSH["Flush staged data to\nRunFileWriter / RadixPartitionWriter"]
    FLUSH --> REL["reservation.release_all()\nFree RAM immediately"]
    REL --> RETRY["Retry or continue\nin spilled mode"]
    RETRY -->|"Cannot spill (e.g. insufficient block headroom)"| OOM["Error::MemoryLimitExceeded"]
```

**Batch sizing and buffer-attached reservations**:

- `record_batch_memory_bytes` / `exec_batch_memory_bytes` sum `Array::get_array_memory_size()` across payload columns (and optional `weights`), applying a small floor (`max(num_rows * 8, 64)`) for non-empty 0-column batches.
- `retain_batch_reservation` / `retain_shared_batch_reservation` ([run_file.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs)) wrap Arrow `Buffer`s via `Buffer::from_custom_allocation` holding an `Arc<MemoryReservation>`. This ensures blocks read back from spilled spools or `MergeCursor` stay charged against the memory budget for as long as downstream slices or projections retain their buffers.

### Protected Drain Workspaces, Loans, and the Admission Trace ([workspace.rs](../crates/fdb-query/src/exec/spill/workspace.rs))

A spilling stage must be able to drain what it retained even after other reservations have claimed every free byte. Each such stage therefore funds a **protected workspace** (`SpillWorkspace`) *before* it retains spillable state, and runs every drain inside it:

- **Funding.** `SpillWorkspace::ensure(required)` admits the shortfall in one atomic `try_grow`; a refusal changes nothing. The stage sizes `required` from the widest row it has seen and recomputes it when a wider row, a new schema or a new weight mode arrives.
- **Loans.** `SpillWorkspace::drain(f)` (or `drain_for(labels, f)`, which lends only to the named reservations) pushes the workspace onto a per-thread loan stack, up to 4 nested drains. When a reservation without an admission ceiling is refused by the hard limit on that thread, it borrows the *whole* request from the innermost workspace that can cover it, and records the debt. Shrinking or dropping the borrowing reservation repays the workspace, not the manager, so the protected bytes cannot leak to a competitor mid-drain. Debt follows bytes across `split_off` and `transfer_to`. After a drain, `restore()` re-admits whatever persistent charges (run index entries, reader metadata) kept.
- **Optional work never borrows.** `MemoryReservation::try_grow_optional` is used for growth that has a fallback: Bloom filters, geometric index growth, anchors, larger merge output batches, speculative writer headroom. It is refused without consulting any loan, so it cannot consume capacity protected for a mandatory step.
- **Users.**
  - `SequentialSpillRuns` serves output and CTE spools, window partitions, stage queue overflow, and nested-loop join builds. It funds a block of `limit_bytes / 32` (1–64 KiB), or one wider row, plus slices, schema scratch, the run's fixed charge and its first index entry. A queue can pass its head directly to a consumer.
  - Sort and top-k share a workspace across the sink's workers. It covers `3 × widest row + 8 × widest sort key` plus schema and per-column scratch. Top-k admits candidate keys by column and funds the workspace before staging survivors. Its external-sort fallback drains under that funding.
  - Grace hash join protects the build scatter before admitting a batch to shared staging. The workspace covers one gathered and encoded row, key scratch, schema, and partition index entries. Probe routing adds space for the partition and row-index arrays. Radix writers preserve write scratch while routing and gathering and can write a borrowed singleton when its gather cannot fit.
  - Sorted run reduction admits each merge group from its decoded heads, largest physical refill, first output row, and writer scratch. The largest admitted group sets fan-in. Raw sort readback protects heads, refill and first-row gather across pulls. While a sort is still ingesting, it also merges its run list once that passes `limit_bytes / (16 × run descriptor)` runs (4–64). That merge is optional: a refusal keeps the original runs and retries after a quarter as many again, and only fails the sort past four times the threshold. Spine compaction also protects the next disk-block refill and lends to `merge_disk_block` and `merge_spine_output`.
  - Aggregate DISTINCT, SELECT DISTINCT and EXCEPT share per-worker progress credits. The initial credit is `limit_bytes / 64` (2–16 KiB). Aggregate DISTINCT raises it to `4 × widest row + 1 KiB`. Set operators allow `7 × widest row` plus gather metadata and 2 KiB. Set workers admit candidate keys and row retention before applying weights, and can drain before retrying a refused singleton.
  - DBSP aggregate transition buffers admit row or blob construction and the Arrow conversion together. Window output protects a weight column alongside retained results. Wide-weight consolidation admits conversion in bounded chunks and preserves the input owner until handoff.
- **Pressure relief.** A refused projection singleton, sort direct flush, or spilled block read by a pipeline source (a sealed spool or the stage output queue's overflow) retries after asking its local sink to drain. The query then posts a relief generation to its registered workers. Each worker acknowledges once, between batches, at a flush boundary or where it blocks on the stage output queue or a `SpoolBuffer` consumer. It releases its own staged bytes if possible (sort staging, grouped and DISTINCT aggregate tables, set tables) and wakes the requester. A worker already requesting relief, or parked at the sort gate waiting for an independent release, counts as an acknowledgement with zero available bytes. A sort worker that holds charged input can finish under its write workspace after the requester yields the write gate. Cancellation and worker exit wake requesters. Query relief uses no timed retry. Each query coordinates its own workers. Competing queries still share the database hard limit.
- **Admission trace.** `MemoryManager::admission_trace()` returns the last 256 events from a preallocated ring. The trace records loans, optional refusals, successful fallback and terminal failure. A terminal query that has exhausted its workers' relief records `NoRelief` and the acknowledgement count. Hard-limit refusals caused by another query retain the `HardLimit` cause. Operator, phase, worker, radix partition, requested bytes, observed use, ceiling and protected bytes are recorded.

### Retained block reads and retry boundaries

A retained read admits the serialized and decoded block together. On denial, the reader has no new block and the operator still owns the same cursor. The relief helper asks the active worker's sink to drain, then requests one round of sibling acknowledgements. A single worker can only reclaim its own eligible state. Cancellation and I/O errors propagate immediately. An unrelated query cannot be asked to drain. The scheduler removes the thread-local hooks before it returns the worker to the pool, including during unwinding.

| Reservation | State and retry point |
|---|---|
| `spool_read_block`, `stage_stepper_overflow_block` | Read a sealed run at the current block. The source can use the local sink and sibling workers. |
| `grace_probe_read`, `grace_skew_single_probe_block` | Keep the partition table or skew state. Retry the same probe block before matching or emitting. |
| `grace_repartition_build_read`, `grace_repartition_probe_read` | First try a direct read. Flush local radix staging on refusal before asking for relief. Advance only after acquiring the block. |
| `grace_build_read` | Direct read into a tentative partition table. A refusal discards the attempt so the caller can shrink the chunk or repartition before probing. |
| `hash_join_fallback_build_block`, `hash_join_fallback_probe_block`, `nlj_build_block`, `spilled_single_build_block` | Retain the opposite input or the current match state. Retry the same block before consuming its pairs. |
| `topk_run_read`, `window_run_read` | Replay against retained candidates or a sealed partition. Finalization runs without a worker relief hook. A refusal without a releaser terminates the operation. |

### `SpillManager` and Ephemeral `SpillFile` Lifecycle ([manager.rs](../crates/fdb-query/src/exec/spill/manager.rs))

- **Location & namespacing**:
  - When `ExecutionConfig::spill_dir` is `None` (default), spills live in `<db_dir>/tmp_spill/`.
  - When `ExecutionConfig::spill_dir` is `Some(root)`, `SpillManager::open_for_database` canonicalizes `db_dir`, hashes it with 64-bit FNV-1a, and creates a database-private child `<root>/fdb-spill-<hash16>/`.
- **Locking & permissions**:
  - Directories are created lazily on first spill (with mode `0o700` on Unix; legacy permissions on existing directories are restricted to owner-only).
  - An exclusive OS file lock on `<spill_dir>/.fdb-spill.lock` (`0o600` on Unix, with `(dev, ino)` identity verification) protects live spill files; contention returns an I/O error of kind `WouldBlock`.
- **File naming & cleanup**:
  - Each spill file is created with `create_new(true)` (`0o600` on Unix) as `q_<query_id>_<seq>.run` without `fsync`.
  - Wrapped in `Arc<SpillFile>` shared across all `RunFileReader` clones; dropping the last `Arc` immediately unlinks the file and decrements `active_file_count()`.
  - A run writer whose sparse index outgrows its resident budget streams index entries to a temporary `x_<seq>.idx` file in the same directory. Sealing the run copies it into the run file, and dropping the writer unlinks it.
  - On `Database::open()`, `SpillManager` locks an existing spill directory and sweeps any crash-orphaned regular files matching `q_<u64>_<u64>.run`, `x_<u64>.idx` or `l_<u64>_<u64>.loc` (`sweep_orphan_spill_files`).
- **Counting**: before a file grows, a [`SpillAccounting`](../crates/fdb-query/src/exec/spill/accounting.rs) is asked, if there is one. In `fdb` it is `DiskUsage`, which counts the bytes for `DbConfig::max_database_bytes`. A run that is kept, such as the saved state of a view, counts as a file of `views/`.

### Seeded Radix Hash Partitioning ([hash_part.rs](../crates/fdb-query/src/exec/spill/hash_part.rs))

Shared by Grace `HashJoin`, spilled `HashAggregate`, and spilled `Distinct`:

- **`PartitionHasher`**: Initialized once per operator via `PartitionHasher::random()` (seeded from `RandomState`) and hashes canonical key bytes with `hash_bytes_seeded` (`splitmix64` mixing). `next_depth(depth)` derives an independent deterministic seed (`splitmix64(seed ^ (depth * 0x9E37_79B9_7F4A_7C15))`) so recursive re-partitioning stays deterministic between build and probe sides.
- **`choose_partition_count(budget_bytes)`** ([spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs)): Selects a power-of-2 fan-out scaled to memory budget: `64` (`>= 8 MiB`), `32` (`>= 2 MiB`), `16` (`>= 512 KiB`), or `8` (`< 512 KiB`).
- **`RadixPartitionWriter`**:
  - Clamps partition count to power-of-2 in `2..=256`, caps total staging at `min(budget_bytes, limit_bytes / 4)`, and sets per-partition flush size to `(total_stage_cap / P).clamp(1, 128 KiB)`.
  - `write_batch_by_partitions` processes rows in chunks of up to 4,096 rows (halving chunk size or flushing the largest partition on memory pressure), skipping rows tagged `u16::MAX`, compacting gathered views, and lazily creating `.run` files only for non-empty partitions.
  - `finish(stats)` flushes all non-empty partitions and returns `Vec<Option<Arc<RunFileReader>>>` (`None` for empty partitions).

### Columnar Run Files and K-Way Merging ([run_file.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs), [merge.rs](../crates/fdb-query/src/exec/spill/merge/mod.rs))

For the exact `"FDBR"` Format v1 binary specification (64-byte header, checksummed schema, sort, Bloom policy and run statistics descriptor, `ColumnarBlock` data blocks, sparse block index, optional blocked Bloom filter, and 16-byte footer), see [STORAGE_FORMAT.md](STORAGE_FORMAT.md). At the behavioural level:

- **`RunFileWriter`**:
  - Validates column types, nullability, weight presence, and monotonic non-decreasing key order on sorted runs.
  - **Bounded block splitting (`append_bounded`, `append_spool_batch`)**: Splits large batches into smaller blocks (`limit_bytes / 8` for sorted runs, `limit_bytes / 4` for unsorted runs, `limit_bytes / 32` for spools) and recursively halves ranges on `MemoryLimitExceeded` so later multi-way merges can hold multiple run heads simultaneously.
  - **File-descriptor conservation**: Managed writers, temporary indexes and sealed readers use separate identities in the same `RunFdPool`. Positional writes reuse a writable lease. Eviction removes cache ownership, and an in-flight lease retains its permit until its last user releases it. A new file takes its permit before it is opened. Sealing and reopening lease the run for each read or write, so no thread waits for a second handle while holding one, and live handles never exceed the pool. There are two exceptions: a handle the caller opened and passed to `create_file` or `open_file`, and up to 65 deleted files of [cancelled queries](#sortsink-and-topksink-sortrs) that wait to be closed. Temporary index files written without a spill manager sit beside their run as `l_<pid>_<seq>.loc`, and the startup sweep of a spill directory removes them. Reopening checks the device and inode.
  - **Optional `BlockedBloomFilter`**: 64-byte (512-bit) cache-line-aligned blocks, 10 bits/key, 8 probes per key (available for sorted runs; enabled via `RunWriteOptions.enable_bloom`).
  - **Bounded sparse index (paged index)**: The writer keeps full block fences in memory only while they fit in a resident budget of `limit_bytes / 64`, clamped to 4 KiB–1 MiB (1 MiB for an unmanaged writer). Every retained run holds up to this much, so the floor stays small. Past that it pages: entries stream to the `x_<seq>.idx` temporary file, and the writer keeps a bounded directory of 24-byte locations, the exact previous maximum key (for the ordering check), and a sample of in-memory anchor fences. The sample lives within `limit_bytes / 256` (2–16 KiB) and its stride doubles as it fills. Sealing copies the entries into the run under an incremental CRC32C, so the on-disk format is unchanged.
- **`RunFileReader`**:
  - Validates footer CRC32C, header CRC32C, section offsets, sparse block index CRC32C and fence ordering, and optional Bloom CRC32C on open. Truncated reads return `Error::SpillCorrupt`; other OS errors stay `Error::Io`.
  - Reads blocks lock-free via positional `pread` (`FileExt::read_exact_at`), verifying `ColumnarBlock` CRC32C, row count, and key fences on every read.
  - Exposes O(1) `may_contain_key(key)` (global min/max fence + Bloom filter) and O(log B) `seek_block(key) -> Result<Option<usize>>` (`partition_point` over the block maximum keys). A reopened run whose index exceeds the resident budget streams the index through a 64 KiB chunk, verifying the CRC32C before parsing any entry, and keeps the paged form. A paged reader narrows each seek with its anchors and then binary-searches the on-disk fences with bounded stack scratch, so seeks stay exact. `block_index_entry(idx)` reads one entry's fences from disk when paged, and `block_location(idx)` returns a fallible optional location. A missing block and an I/O failure are distinct. Sorted staging and intermediate merges charge the run descriptor and list slots. Sorted ingestion reduces the list in run order at a memory-dependent threshold of 4 to 64 runs.
- **`MergeCursor` and `reduce_sorted_runs`**:
  - Merges any mix of `MergeRunSource::InMemory { batch, keys }` and `MergeRunSource::OnDisk(Arc<RunFileReader>)` using a min-heap ordered by `(key, run_idx, row_idx)` for deterministic stability across runs.
  - Supports two modes:
    - `MergeMode::RawSort`: Emits all rows in sorted key order via `arrow_select::interleave`, deferring exhausted block reloads until the next batch call so output buffers and replacement reads do not double-peak memory.
    - `MergeMode::ZSetConsolidate`: Groups equal keys, consolidates matching full-row payloads with checked `i64` weight addition, and drops entries whose net weight becomes `0`.
  - `MergeCursor::seek(target_key)` repositions every run in O(log B + log rows_per_block).
  - `MergeCursor::seek_prefix(prefix)` serves sorted point lookups, such as a grouped view reading the old state of each changed group. A run keeps its decoded block when a lookup leaves or skips it, so the next lookup in that block does not read, verify and decode it again. Kept blocks use at most about a quarter of the free memory. A refused read releases them and tries once more.
  - `reduce_sorted_runs` repeatedly merges groups of at most `max_fanin` (clamped `2..=64`) runs whose combined read budget fits within `memory.available_bytes() / 2` into new sorted `.run` files, dropping consumed child runs immediately until all remaining runs can be merged in one final pass.

---

## Ordering Guarantees

| Query / Operation | Row Order Guarantee | Mechanism |
| :--- | :--- | :--- |
| `SELECT ... ORDER BY ...` | **Guaranteed** (exact SQL `ORDER BY` with `ASC`/`DESC` and `NULLS FIRST`/`NULLS LAST`) | `SortSink` / `TopKSink` feeds `SpoolSource::new_ordered` (`max_parallelism = 1`); tie-breaking within an in-memory batch or `MergeCursor` is stable |
| `SELECT ...` (no `ORDER BY`, no `LIMIT`) | **Unspecified** | `PaxMorselSource` / `SpoolSource` distribute morsels/blocks across parallel workers emitting in claim order |
| `SELECT ... LIMIT n` (`OFFSET 0`, `n <= target_batch_size * worker_threads`) | **Scan order** (single worker) | Both `PaxMorselSource` (`selective_limit_hint`) and `LimitOffsetOp::resolved` stay serial |
| `SELECT ... LIMIT n` (`OFFSET 0`, `n > target_batch_size * worker_threads`, no `ORDER BY`) | **Unspecified qualifying subset of size `min(n, total)`** | `LimitOffsetOp` runs in parallel with `SharedLimitBudget` and `PaxMorselSource` splits morsels |
| `SELECT ... OFFSET k` (`k > 0`, no `ORDER BY`) | **Scan order** (single worker) | Non-zero `OFFSET` forces serial `LimitOffsetOp` |
| `UPDATE ... RETURNING` / `DELETE ... RETURNING` | **Deterministic scan order** (`RowId` order for PAX scans, index order for index scans) | Planner sets `PipelinePlan::serial = true` |
| `INSERT INTO t SELECT ...` | **Deterministic source order** (`RowId`s assigned deterministically) | Planner sets `PipelinePlan::serial = true` |
| Streaming operators (`OpDesc::preserves_order`) | `Filter`, `Project`, `Negate`, `LimitOffset` preserve order when run sequentially | `HashJoinProbe`, `NestedLoopJoinProbe`, and `IndexNestedLoopJoin` do not preserve order |

---

## Monitor and Configure Execution (`ExecutionStats` and `ExecutionConfig`)

### Runtime Telemetry (`ExecutionStats` & `AtomicExecutionStats`)

Every query updates a thread-safe `AtomicExecutionStats` ([exec/mod.rs](../crates/fdb-query/src/exec/mod.rs)) and exposes a point-in-time `ExecutionStats` snapshot:

- For materialized SQL execution (`SqlSession::execute`, `execute_params`, `execute_prepared`, `execute_batch`): call `session.last_exec_stats()`.
- For streaming SQL execution (`SqlSession::execute_stream*`): call `stream.stats()`.

| `ExecutionStats` Field | Type | Meaning |
| :--- | :--- | :--- |
| `rows_scanned` | `u64` | Total MVCC-visible rows read from PAX leaves, secondary index lookups, INLJ probes, and materialized view scans (before residual filters and limits) |
| `batches_processed` | `u64` | Non-empty batches pulled from sources across all executed pipelines (including streaming polls) |
| `pipelines_executed` | `u64` | Number of pipelines executed (for `open_pipeline_plan_stream`, the final stage is counted on open so unpolled streams match materialized counts) |
| `peak_memory_bytes` | `u64` | Peak tracked execution memory reserved by this specific query via its `QueryMemoryAccount` |
| `bytes_spilled` | `u64` | Total bytes written to temporary `.run` spill files (headers, schema descriptors, blocks, indexes, Bloom filters, footers) |
| `spill_files_created` | `u64` | Total ephemeral `.run` files created for this query |
| `spine_compactions` | `u64` | Spine compactions performed by synchronous DBSP materialized views during `CREATE MATERIALIZED VIEW`, `COMMIT`, and autocommit DML |
| `multiway_joins` | `u64` | Multiway joins executed |
| `multiway_partitions` | `u64` | Grid cells processed out of core, zero for in-memory joins |
| `multiway_peak_rows` | `u64` | Largest count of successful bindings at one variable depth, summed across workers and cells for that join. `EXPLAIN ANALYZE` reports this as `peak_intermediate_rows`. |
| `recursive_rounds` | `u64` | Step rounds executed by recursive CTE groups (the anchor is not a round; the last round may produce nothing) |
| `recursive_frontier_rows` | `u64` | Rows of all nonempty frontiers, anchors included. For `UNION` this is the number of distinct rows found |
| `recursive_max_frontier_rows` | `u64` | Largest single frontier |
| `recursive_invariant_builds` | `u64` | Hash tables and spools of loop-invariant step inputs built once and shared by every round (ENG-1). Constant in the round count |
| `recursive_inlj_rounds`, `recursive_hash_rounds` | `u64` | Rounds of adaptive step variants that probed an index or the hoisted hash table (ENG-4) |

`AtomicExecutionStats::snapshot()` reads each atomic counter with `Ordering::Relaxed`; for exact totals, read after the query completes or the stream reaches `None`.

### Recursion progress and `EXPLAIN ANALYZE` ([telemetry.rs](../crates/fdb-query/src/exec/telemetry.rs))

`AtomicExecutionStats` also carries an `ExecutionProgress`. The recursive driver names the group at its start (members joined by `,`) and publishes `RecursionProgress { cte_name, rounds_completed, current_frontier_rows, cumulative_rows }` after the anchor and after each round, with relaxed atomics, so readers never block the driver. A streaming SQL query shares its progress with its `CancelToken`, which lets another thread watch a recursion that runs while the stream is opening. Nested step pipelines use the same stats object, so every counter above includes them.

For `EXPLAIN ANALYZE`, the executor attaches an `AnalyzeTelemetry` and runs the plan through `execute_pipeline_plan_analyzed`. Each top-level upstream stage and the final stage gets a `StageTelemetry`: rows reaching its sink (a pass-through `RowCountOp` counts weight-expanded rows; a recursive stage reports its total output), wall time, spill bytes written, and peak memory. Peak memory comes from a window over the query's `QueryMemoryAccount`, reopened at the start of each stage. Stages that a recursion runs per round are not measured separately; their work is part of the recursive stage. A recursive stage adds `RecursiveTelemetry`: step rounds, termination reason (`fixpoint` when deduplication or keyed state stops changing, `empty frontier` for `UNION ALL` and `KEEP UNCHANGED`), invariant builds, first/last/max/total frontier rows, a log-scale frontier histogram with bucket bounds `[1, 8, 64, 512, 4096]`, and the adaptive index and hash rounds with the switch round. `fmt_explain_with_telemetry` prints these beside the plan; see [Reading `EXPLAIN ANALYZE` output](SQL.md#reading-explain-analyze-output).

### `ExecutionConfig` Reference ([exec/mod.rs](../crates/fdb-query/src/exec/mod.rs))

Embedded in `DbConfig::exec` and validated on `Database::open()` (`ExecutionConfig::validate()` rejects any zero size, non-finite or out-of-`(0.0, 1.0]` `spill_trigger_ratio`, or `worker_threads > MAX_WORKER_THREADS`):

| Field | Default | Constraints | Operational Impact |
| :--- | :--- | :--- | :--- |
| `memory_limit_bytes` | `512 MiB` (`DEFAULT_MEMORY_LIMIT_BYTES`) | `> 0` | Hard cap on tracked execution RAM across concurrent queries |
| `spill_trigger_ratio` | `0.75` (`DEFAULT_SPILL_TRIGGER_RATIO`) | Finite in `(0.0, 1.0]` | Fraction of `memory_limit_bytes` where `MemoryPressure::ShouldSpill` activates and breaker flush thresholds scale from |
| `spill_dir` | `None` (`<db_dir>/tmp_spill`) | Trusted directory | Root for per-database spill namespaces (`fdb-spill-<hash>` child when `Some`) |
| `worker_threads` | `available_parallelism()` clamped to `1..=256` | `1..=256` (`MAX_WORKER_THREADS`) | Max scoped worker threads per parallel pipeline; also scales `parallel_limit_threshold()` |
| `target_batch_size` | `4,096` (`DEFAULT_TARGET_BATCH_SIZE`) | `> 0` | Target row count for `ExecBatchCoalescer`, join tiling, spill output chunking, and `parallel_limit_threshold()` |
| `cursor_chunk_leaves` | `64` (`DEFAULT_CURSOR_CHUNK_LEAVES`) | `> 0` | Maximum PAX leaf pages snapshotted under a single `smo_lock.read()` chunk |
| `spine_mem_budget_bytes` | `32 MiB` (`DEFAULT_SPINE_MEM_BUDGET_BYTES`) | `> 0` | Per-DBSP-Spine in-memory run budget |
| `in_memory_view_budget_bytes` | `256 MiB` (`DEFAULT_IN_MEMORY_VIEW_BUDGET_BYTES`) | Any, `0` turns them off | Hard cap on total live reserved memory across all in-memory views (lazy), separate from `memory_limit_bytes` |
| `in_memory_view_user_budget_bytes` | `0` | `0`, or 1 MiB to `u32::MAX` and at most `in_memory_view_budget_bytes` | Cap on live memory that the in-memory views of one user share under the global budget |
| `in_memory_view_default_limit_bytes` | `64 MiB` (`DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES`) | 1 MiB to `u32::MAX` | Limit of an in-memory view created without `limit_bytes` |
| `in_memory_view_default_limit_step_ms` | `0` | Any, `0` means no limit | Computing time per commit of an in-memory `REFRESH SYNC` view created without `limit_step_ms`, and the most for a view of a user |
| `in_memory_view_user_limit_step_ms` | `0` | Any, `0` means no limit | Computing time per commit of all in-memory `REFRESH SYNC` views of one user together |
| `user_views_in_memory_only` | `false` | Any | Whether users can create materialized views only `IN MEMORY` |

See [CONFIGURATION.md](CONFIGURATION.md) for full `DbConfig` tuning guidance and [ERRORS.md](ERRORS.md) for handling `Error::MemoryLimitExceeded`, `Error::Cancelled`, `Error::SpillCorrupt`, and `Error::ScanCursorFailed`.

---

## Related Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — End-to-end storage, buffer pool, MVCC, and pipeline overview.
- [SQL_INTERNALS.md](SQL_INTERNALS.md) — Binder, `PlanGraph` IR, cost-based optimizer, and lowering to `PipelinePlan`.
- [SQL.md](SQL.md) — SQL dialect reference, `EXPLAIN` usage, and `fdb-sql` CLI.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — Exact binary specification of `"FDBR"` `.run` / `.spine` files and `ColumnarBlock`s.
- [DBSP_ZSETS.md](DBSP_ZSETS.md) — Z-set algebra and incremental materialized views.
- [CONFIGURATION.md](CONFIGURATION.md) — Database and execution configuration reference.
- [ERRORS.md](ERRORS.md) — Error variants, recovery, and operational handling.
- [RUST_API.md](RUST_API.md) — Embedding `fdb` in Rust applications.


## Measuring Arrow reuse

[Test-only execution probes](../crates/fdb-query/src/exec/profile.rs) observe one thread at a time. The tests that use them on queries are in [database_tests/profile.rs](../src/exec/database_tests/profile.rs). Run `cargo test --locked --lib vector_profile -- --nocapture --test-threads=1` for the inline SQL fixtures. They compare live allocation addresses, offsets and lengths for values, validity, view payloads and weights. The reference control disables selected SQL chains, leaf pushdown and typed lookups on that thread.

The probes distinguish predicate dispatch, selection storage, operand and output gathers, sparse compaction, page detachment, staging, build concatenation, join gathers, key encoding and conversion to public rows. Reused allocations, logical coalescer volume, copied bytes and charged peak memory measure different things. Do not sum them. See the [implementation results](../plans/vectorized_optimizer_dbsp_spine/vectorization_drift_results.md) for controlled comparisons. Release timings exclude the probes.
