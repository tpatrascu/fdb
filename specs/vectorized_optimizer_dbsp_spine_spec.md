# Specification: Unified Synchronous Vectorized Executor, Optimizer, and LSM-Spine Engine for `fdb`

**Status:** Draft Architecture & Implementation Specification  
**Scope:** SQL IR (`PlanGraph`), Stratified Optimizer, Vectorized Push-Pipeline Executor, Bounded-Memory Spill-to-Disk, Storage Scan Concurrency Upgrades, and Composable Out-of-Core DBSP Circuits  
**Target Crate:** `fdb` (Rust 2024, `arrow-* 60`, `sqlparser 0.64`, zero `tokio` in core library)

---

## 1. Executive Summary & Design Principles

`fdb` already has an Arrow-native mutable PAX B+ tree with a 64B-aligned CoW `BufferPool`, append-only in-page MVCC, group-commit WAL, secondary B+ tree indexes, a synchronous `sqlparser`-based SQL layer (`src/sql/`), and native Z-set weights on every PAX leaf (`weights: [i64; N]`).

However, two architectural ceilings currently limit analytical scale and incremental view expressiveness:
1. **Row-oriented, unbounded in-memory SQL execution:** [`src/sql/executor.rs`](../src/sql/executor.rs) converts Arrow PAX batches into heap-allocated `Vec<Vec<Value>>` rows immediately after scanning, runs single-threaded without spill-to-disk, and lacks CTEs, subqueries, set operations, window functions, and cost-based join ordering.
2. **In-memory, fixed-shape DBSP views:** [`src/dbsp/view.rs`](../src/dbsp/view.rs) only supports three hardcoded view patterns (`DistinctView`, `GroupByView`, `JoinView`) backed by unbounded in-memory `BTreeMap<RowTuple, i64>` state that must be re-seeded on restart.

This specification defines a **single, unified, 100% synchronous architecture**—without Apache DataFusion or an async runtime—that solves both problems together:

- **One SQL Frontend & Semantics:** Built solely on `sqlparser 0.64`. Preserves `fdb`'s exact rules everywhere (IEEE-754 `total_cmp` floats, checked integer overflow, strict 3-valued SQL NULL logic, `_row_id`/`_weight` virtual columns, PostgreSQL identifier folding).
- **Keep PAX B+ Tree for Base Tables:** Base tables remain in `fdb`'s transactional PAX B+ tree (preserving ~1.4 µs point reads, ~3.5 µs in-place MVCC updates, First-Updater-Wins conflict detection, and `UNIQUE`/`PRIMARY KEY` indexes) with **zero on-disk format changes** to `data.pax` or WAL.
- **One Arena-Based Logical DAG IR (`PlanGraph`):** Decouples relational/Z-set algebra from physical execution. One optimizer optimizes OLTP, OLAP, and DBSP materialized views simultaneously.
- **One Columnar Data Unit (`ExecBatch`) & Push-Pipeline Model:** Vectorized Arrow operators (`Filter`, `Project`, `UnionAll`, `Negate`, `VecExpr`) are shared verbatim between batch OLAP queries and incremental DBSP circuits. No row-at-a-time bytecode VM.
- **One Shared Spill-to-Disk Layer (Partitioned Hash + LSM-Spine):** An **LSM-Spine** of immutable sorted columnar runs powers **both** OLAP external sort/window/sort-merge-join **and** out-of-core, durably checkpointed DBSP materialized views.
- **Optional Future Wire Protocol:** Arrow Flight SQL (`arrow-flight = "60"`, feature-gated) can later stream `ExecBatch`es directly from this engine without pulling in DataFusion.

---

## 2. End-to-End Architecture

```mermaid
flowchart TB
    SQL["SQL String + Params ($1, $2, ...)"] --> PARSE["1. sqlparser 0.64 (PostgreSqlDialect)"]
    PARSE --> HIR["2. Binder / HIR (src/sql/binder.rs)\nCatalog/Scope/Type Resolution + Invalidation Stamps"]
    HIR --> IR["3. Logical IR: PlanGraph (src/sql/ir/)\nArena DAG (NodeId, ColId) + Z-Set Algebra"]
    IR --> OPT["4. Stratified Optimizer (src/sql/opt/)\nDecorrelate Apply, CNF Pushdown, ColId Pruning, Join Order"]

    OPT -- "Point / Selective Index" --> OLTP["5a. OLTP Fast Paths\nPointGet, IndexScan, IndexNLJ, DML"]
    OPT -- "Ad-hoc SELECT" --> OLAP["5b. Vectorized Push Pipelines (src/exec/pipeline/)\nMorsel-driven over ExecBatch (weights = None)"]
    OPT -- "CREATE MATERIALIZED VIEW" --> DBSP["5c. Composable DBSP Circuits (src/dbsp/circuit.rs)\nCommit-ordered delta push over ExecBatch (weights = Some)"]

    subgraph SharedExec["Shared Vectorized & Out-of-Core Core"]
        VEC["VecExpr & Arrow Kernels (src/exec/vec_expr.rs)\narrow-arith / arrow-ord / arrow-select"]
        MEM["MemoryManager & SpillManager (src/exec/spill/)"]
        HASH["Partitioned Spillable Hash Table\n(Grace HashJoin, Spilling HashAggregate)"]
        SPINE["Sorted Columnar Runs & LSM-Spine (src/exec/spill/spine.rs)\nExternal Sort, Window, SMJ + Durable DBSP Traces"]
    end

    subgraph Storage["Existing PAX B+ Tree Storage Core (Upgraded Concurrency)"]
        SCAN["Cursor-Chunked PAX Scanner & Morsel Splitter\nShort smo_lock, Vectorized Take, Coalesced 4K-8K Batches"]
        BP["Arrow CoW BufferPool\nUnlocked Disk I/O + Scan-Resistant Eviction"]
        MVCC["MVCC TxnManager + diff_zset(from_ts, to_ts)"]
    end

    OLAP --> VEC
    DBSP --> VEC
    OLAP --> HASH
    OLAP --> SPINE
    DBSP --> SPINE
    HASH --> MEM
    SPINE --> MEM

    OLTP --> MVCC
    OLAP --> SCAN
    DBSP -- "Recovery Catch-up (diff_zset)" --> MVCC
    SCAN --> BP
    SCAN --> MVCC
```

### Proposed Module Layout

| Module | Status | Responsibility |
| :--- | :---: | :--- |
| `src/sql/binder.rs` | Extend | HIR binding: add CTEs (`WITH`), derived tables, `UNION`/`INTERSECT`/`EXCEPT`, `IN`/`EXISTS`/scalar subqueries, and `OVER (...)` window specs |
| `src/sql/ir/mod.rs`, `lower.rs`, `validate.rs` | New | Arena DAG `PlanGraph` (`NodeId`, `ColId`), HIR → `PlanGraph` lowering, schema/linearity/DAG invariants, `EXPLAIN LOGICAL` |
| `src/sql/opt/` (`decorrelate.rs`, `rewrite.rs`, `join_order.rs`, `stats.rs`) | New | Stratified optimizer: Neumann & Kemper `Apply` unnesting, CNF pushdown, `ColId` dead-column pruning, CTE sharing, DPccp/greedy join ordering |
| `src/sql/planner.rs` | Refactor | Target lowering from optimized `PlanGraph` to OLTP fast paths, OLAP push pipelines, or DBSP circuits; `PreparedStatement` caching |
| `src/exec/batch.rs` | New | `ExecBatch` (`RecordBatch` + `Option<Int64Array>`), coalescing buffer, vectorized `take`/`filter` helpers |
| `src/exec/vec_expr.rs` | New | Column-at-a-time Arrow expression evaluator (`VecExpr`) preserving exact `fdb` NULL, overflow, and `total_cmp` semantics |
| `src/exec/pipeline/` (`mod.rs`, `scheduler.rs`, `scan.rs`, `join.rs`, `agg.rs`, `sort.rs`, `window.rs`, `spool.rs`) | New | Synchronous morsel-driven push-pipeline runtime (`Source → VectorizedOp* → Sink`) and all vectorized operators |
| `src/exec/spill/` (`memory.rs`, `manager.rs`, `hash_part.rs`, `run_file.rs`, `merge.rs`, `spine.rs`) | New | `MemoryManager`, `SpillManager`, partitioned hash spill, sorted columnar run binary format, k-way `MergeCursor`, and `ColumnarSpine` (LSM-Spine) |
| `src/dbsp/circuit.rs`, `checkpoint.rs` | New | General composable DBSP circuit DAG lowered from `PlanGraph`, `ColumnarSpine`-backed stateful ops, atomic manifest checkpoints + `diff_zset` catch-up |
| `src/storage/buffer_pool.rs`, `src/btree/mod.rs`, `src/exec/mod.rs` | Upgrade | Unlocked `BufferPool` disk I/O, scan-resistant eviction, fence-key cursor scans, internal-node morsel splitting |

---

## 3. Storage-Engine Prerequisites for Multi-GB Parallel HTAP

Before multi-GB vectorized execution can saturate CPU cores and NVMe without disrupting OLTP, four bottlenecks in the current storage scan path must be resolved. None require on-disk format changes to `data.pax` or WAL.

### 3.1 Fence-Key Cursor Scans (Eliminate Long `smo_lock.read()` Holds)
- **Current behavior:** [`scan_arrow_batches_streaming_with_sweeper`](../src/exec/mod.rs#L216-L278) holds `table.smo_lock.read()` for the entire scan, starving OLTP leaf splits, compactions, and vacuum (`smo_lock.write()`).
- **New primitive:** `PaxRangeCursor` scanning `[cursor_start, range.end)` in bounded leaf chunks (e.g., `morsel_leaf_count = 64` leaves or ~2 MiB):
  1. Acquire `table.smo_lock.read()`.
  2. Descend to the leaf containing `cursor_start` (or continue via cached `next_leaf` if `table.smo_epoch` is unchanged).
  3. Snapshot up to `chunk_leaves` `PageBuf`s (or collect their `(PageId, min_key, max_key)` within one chunk), record `next_cursor = last_leaf.max_key()`.
  4. **Drop `table.smo_lock.read()` immediately** before filtering, detaching, and pushing batches downstream.
  5. Repeat until `next_cursor >= range.end` or `next_cursor == RowId(u64::MAX)`.
- **Correctness invariant:** Because `RowId`s are immutable and splits partition `[min_key, max_key)` cleanly without moving rows across already-visited `max_key` boundaries, cursor re-descent under a single MVCC `Snapshot` visits every visible row in `[start, end)` **exactly once**.
- **Lock order preserved:** `checkpoint_gate -> index_maintenance_lock -> unique_lock -> table smo_lock -> index smo_lock -> page latches`.

### 3.2 Concurrent `BufferPool` I/O & Scan-Resistant Eviction
- **Current behavior:** [`BufferPool::pin_frame`](../src/storage/buffer_pool.rs#L137-L182) holds the single global `self.state: Mutex<PoolState>` across `flush_victim` (`wal.sync_up_to` + `disk.write_page`) and `disk.read_page`, serializing parallel disk misses. Clock-Sweep also sets `ref_bit = true` on every scanned leaf, causing multi-GB OLAP scans to evict hot OLTP pages.
- **Required changes:**
  1. **Per-frame loading state (`FrameState::Loading` + `Condvar`):** Reserve a victim frame under `state.lock()`, mark it `Loading(page_id)` (pinning it so no other thread evicts it), **release `state.lock()`**, perform `flush_victim` and `disk.read_page(page_id)` concurrently (leveraging `DiskManager`'s already lock-free `FileExt::read_exact_at`), then publish `FrameState::Ready` and wake waiters.
  2. **Scan-resistant hint (`FetchHint::Oltp` vs. `FetchHint::BulkScan`):** Bulk OLAP leaf fetches do **not** set `ref_bit = true` on cache miss (or reuse a small bounded ring of frames, e.g., ≤ 12.5% of pool capacity), preventing a 10 GB scan from polluting the hot OLTP working set.

### 3.3 Internal-Node Morsel Partitioning (Eliminate Double Leaf Pass)
- **Current behavior:** [`collect_leaf_chain_locked`](../src/btree/mod.rs#L258-L285) reads every leaf page upfront into the buffer pool just to collect `Vec<PageId>`, doubling I/O when table size > buffer pool.
- **New primitive:** `split_table_morsels(bp, table, range, target_morsels) -> Vec<Range<RowId>>`:
  - Walks only **internal B+ tree nodes** down to a level with `>= target_morsels` child pointers (O(internal nodes), zero leaf I/O).
  - Extracts separator `RowId`s to produce disjoint half-open `Range<RowId>` morsels covering `range`.
  - Falls back to a single morsel for small trees (height ≤ 1).
  - Also returns an O(1)-ish **approximate leaf count / row count** for the optimizer's `PlanStats`.

### 3.4 Vectorized Leaf Extraction & Batch Coalescing
- Replace the scalar slot loop in [`copy_selected_rows`](../src/exec/mod.rs#L52-L96) with Arrow's `arrow_select::filter::filter_record_batch` (when `vis.arrow_mask` is dense) or `arrow_select::take::take_record_batch` (when selective), ensuring `StringViewArray`/`BinaryViewArray` views are compacted (`gc()` / copied buffers) so detached batches never hold `page_buf` references across long-lived OLAP operators or spills.
- Coalesce consecutive PAX leaves (typically 288–500 rows per 32 KiB leaf) into `ExecBatch`es of **`target_batch_size` = 4,096–8,192 rows** (configurable) before pushing into downstream operators.

---

## 4. Universal Data Unit (`ExecBatch`) & Vectorized Expressions

### 4.1 `ExecBatch`
```rust
#[derive(Debug, Clone)]
pub struct ExecBatch {
    /// Columnar Arrow 60 batch matching the operator's output schema.
    pub batch: RecordBatch,
    /// `None` => implicit weight +1 for every row (OLAP zero-overhead fast path).
    /// `Some(w)` => signed DBSP Z-set multiplicity per row (`w.len() == batch.num_rows()`).
    pub weights: Option<Int64Array>,
}
```
- **Invariant:** When `weights` is `Some(w)`, `w` has zero nulls; rows with `w[i] == 0` are eliminated before entering stateful sinks.
- **Arrow Type Mapping:** Uses `fdb`'s existing 1-to-1 mapping ([`DataType::to_arrow_type`](../src/types.rs#L221-L233)): `Boolean`, `Int32`, `Int64`, `UInt64`, `Float32`, `Float64`, `Timestamp(Microsecond, None)`, `Utf8View`, `BinaryView`.

### 4.2 Vectorized Expression Evaluator (`VecExpr`)
No bytecode VM is used. `MirExpr` lowers into a flat, arena-backed or boxed `VecExpr` whose `eval(&self, batch: &RecordBatch, params: &[Value]) -> Result<ArrayRef>` operates **column-at-a-time** over 4,096–8,192 rows per call:
- **Arithmetic (`+`, `-`, `*`, `/`, `%`, unary `-`):** Uses `arrow_arith::numeric::{add_checked, sub_checked, mul_checked, div, rem}` for `Int32`/`Int64`/`UInt64` so overflow and division-by-zero return `Error::SqlExec` identically to [`src/sql/expr.rs`](../src/sql/expr.rs).
- **Comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`):**
  - Integer, Timestamp, Bool, `Utf8View`, `BinaryView`: `arrow_ord::cmp` kernels.
  - **`Float32` / `Float64` parity requirement:** `fdb` specifies IEEE-754 `total_cmp` everywhere ([`docs/SQL.md`](../docs/SQL.md#L78): `-0.0 < +0.0`, `-0.0 = +0.0` is `false`, NaN orders after `+inf` by bit pattern). `VecExpr` MUST implement a tight SIMD-friendly typed loop over `&[f32]`/`&[f64]` slices using `f32::total_cmp` / `f64::total_cmp` rather than `arrow_ord::cmp` if Arrow's float kernel diverges on `-0.0 == +0.0` or NaN equality.
- **Boolean logic (`AND`, `OR`, `NOT`):** `arrow_arith::boolean::{and_kleene, or_kleene, not}` for exact SQL 3-valued truth tables (`TRUE OR NULL -> TRUE`, `FALSE AND NULL -> FALSE`).
- **`CASE WHEN`, `COALESCE`, `NULLIF`, `IS [NOT] NULL`, `BETWEEN`, `IN (...)`, `LIKE`/`ILIKE`, `CAST`, Scalar Functions:** Evaluated vectorially with `arrow_select::zip::zip` / null bitmask propagation; linear-time `LIKE`/`ILIKE` matcher runs directly over `StringViewArray` slices without allocating per-row `String`s.
- **OLTP scalar fast path:** Point operators (`PointGet`, `PointUpdate`, `ValuesInsert`) continue using lightweight scalar evaluation over `Value` without constructing 1-row `RecordBatch`es.

---

## 5. Logical IR (`PlanGraph`)

### 5.1 Two-Level Design
- **HIR (`BoundStatement` / `BoundQuery` in `src/sql/binder.rs`):** Retains SQL-level constructs (`SELECT *`, `HAVING`, `ORDER BY` aliases/ordinals, `ON CONFLICT`, `RETURNING`, DML). Extended to bind `WITH` CTEs, derived tables, set operations (`UNION`/`INTERSECT`/`EXCEPT`), subqueries (`IN`/`EXISTS`/scalar), and window functions (`OVER`).
- **Core Logical IR (`PlanGraph` in `src/sql/ir/`):** Pure normalized **Relational + Z-Set Algebra** stored in a flat arena with globally unique `ColId`s so rewrites never remap positional indices.

### 5.2 Core Types
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ColId(pub u32);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColInfo {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Debug, Clone)]
pub struct PlanGraph {
    pub nodes: Vec<RelNode>,
    pub cols: Vec<ColInfo>,          // indexed by ColId.0
    pub root: NodeId,
    /// Ordered final output columns (preserving SQL SELECT projection order & aliases).
    pub output_cols: Vec<ColId>,
}
```

### 5.3 Minimal Complete Operator Set (`RelNode`)
```rust
#[derive(Debug, Clone)]
pub enum RelNode {
    // --- Sources ---
    Scan {
        table_id: TableId,
        /// (TableColumnRef::User(idx) | RowId | Weight, minted ColId)
        cols: Vec<(TableColRef, ColId)>,
        row_id_range: Option<RowIdBounds>,
        pushed_filters: Vec<MirExpr>,       // flat CNF conjuncts
        index_hint: Option<IndexAccessPath>,
    },
    ViewScan {
        view_name: String,
        registration_id: u64,
        cols: Vec<(usize, ColId)>,
    },
    Values {
        cols: Vec<ColId>,
        rows: Vec<Vec<MirExpr>>,
    },
    Empty {
        cols: Vec<ColId>,
    },

    // --- Linear (stateless vectorized Arrow ops in BOTH OLAP & DBSP) ---
    Filter {
        input: NodeId,
        predicates: Vec<MirExpr>,           // flat CNF list
    },
    Project {
        input: NodeId,
        exprs: Vec<(ColId, MirExpr)>,
    },
    UnionAll {
        inputs: Vec<NodeId>,                // Z-set addition: A + B
        output_cols: Vec<ColId>,            // unified column IDs mapped by position
    },
    Negate {
        input: NodeId,                      // Z-set negation: -A (weight *= -1)
    },

    // --- Bilinear ---
    Join {
        left: NodeId,
        right: NodeId,
        kind: JoinKind,                     // Inner | Left | Semi | Anti | Cross
        eq_keys: Vec<(MirExpr, MirExpr)>,
        residual: Vec<MirExpr>,             // non-equi CNF predicates
    },

    // --- Non-Linear / Stateful (Spillable Hash or LSM-Spine) ---
    Aggregate {
        input: NodeId,
        group_by: Vec<ColId>,
        aggs: Vec<(ColId, MirAggExpr)>,
    },
    Distinct {
        input: NodeId,                      // DBSP distinct: w > 0 => 1, w <= 0 => 0
    },
    Window {
        input: NodeId,
        partition_by: Vec<MirExpr>,
        order_by: Vec<OrderKey>,
        funcs: Vec<(ColId, MirWindowExpr)>,
    },
    TopK {
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: Option<MirExpr>,
        offset: Option<MirExpr>,
    },

    // --- Transient (eliminated by decorrelation pass before lowering) ---
    Apply {
        outer: NodeId,
        inner: NodeId,                      // may reference outer ColIds
        kind: ApplyKind,                    // Semi | Anti | Left | Scalar { out_col: ColId }
        correlated_cols: Vec<ColId>,
    },
}
```

### 5.4 Z-Set Algebraic Lowerings (Shared by OLAP & DBSP)
- **`A UNION ALL B`** → `UnionAll([A, B])`
- **`A UNION B`** → `Distinct(UnionAll([A, B]))`
- **`A EXCEPT B`** → `Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))`
- **`A INTERSECT B`** → `Distinct(Join(Semi, A, B, eq_all_cols))`
- **CTE (`WITH x AS (Q) ...`)** → Single `NodeId` for `Q`, referenced by all consumers in `PlanGraph`.

### 5.5 Side-Table Metadata (`PlanMeta`)
Computed on demand as parallel `Vec`s indexed by `NodeId.0`:
- `output_schema: Vec<Vec<ColId>>` — exact `ColId`s produced by each node.
- `ref_counts: Vec<u32>` — parent count per node (`> 1` indicates a shared CTE/DAG node).
- `unique_keys: Vec<Vec<Vec<ColId>>>` — sets of `ColId`s guaranteed unique (seeded from `PRIMARY KEY` / `UNIQUE` NOT NULL indexes and `GROUP BY` keys).
- `stats: Vec<PlanStats>` — `{ est_rows: f64, est_row_bytes: usize }`.
- `dbsp_compat: Vec<DbspCompat>` — `Linear | Bilinear | Stateful | BatchOnly(String)`.

### 5.6 Validator Invariants (`src/sql/ir/validate.rs`)
Run in debug/test builds after every optimizer pass:
1. `PlanGraph` is strictly acyclic (topologically sortable).
2. Every `ColId` referenced in a node's `MirExpr` is produced by its child(ren) (or listed in an enclosing `Apply::correlated_cols`).
3. Every `ColId` is defined by at most one producing node (SSA-like uniqueness).
4. After Phase 1 optimization, zero `RelNode::Apply` nodes remain.

---

## 6. Stratified Optimizer (`src/sql/opt/`)

Rather than a heavy Cascades e-graph, `fdb` uses **four deterministic, easily testable passes** over `PlanGraph`:

### Phase 1: Normalization & Subquery Decorrelation
1. **Expression simplification & constant folding:** Fold constant literals, simplify `x AND TRUE`, `x OR FALSE`, `NOT (a = b)` → `a != b`, flatten nested `AND`s into CNF lists, normalize `BETWEEN` and simple `IN (lit1, ...)` expressions.
2. **Neumann & Kemper `Apply` Unnesting (`decorrelate.rs`):**
   - If `inner` has no references to `outer` `ColId`s: rewrite `Apply` directly to `Join(Semi/Anti/Left)` (or scalar `CrossJoin` with 1-row assertion).
   - If `inner` is correlated: push `Apply` down through `Filter`, `Project`, `Aggregate`, `Join`, and `UnionAll` using standard unnesting equivalences (introducing a `Distinct` domain of correlated keys from `outer` when needed, and turning `Apply(Scalar, Aggregate)` into `LeftJoin` on the correlated keys).
   - Any non-unnestable pattern returns a clear `Error::SqlPlan` (or falls back to OLAP correlated nested-loop only for non-DBSP queries if explicitly allowed).

### Phase 2: Fixed-Point Logical Rewrites
Iterated until convergence (capped at e.g. 16 rounds):
1. **CNF Predicate Pushdown:**
   - Split filter conjuncts and push each conjunct as deep as its referenced `ColId`s allow:
     - Past `Project` (substituting projected expressions when safe/cheap).
     - Into `Join` left/right inputs (respecting `Left`/`Anti` NULL-preservation rules: predicates on the nullable side of a `LeftJoin` cannot cross into the right scan unless they are `ON` predicates, whereas non-null-rejecting `WHERE` predicates convert `LeftJoin` → `InnerJoin`!).
     - Into `UnionAll` branches and past `Distinct` / `Aggregate` (when referencing only `group_by` keys).
     - Into `Scan::pushed_filters`.
2. **Dead-Column Projection Pruning:**
   - Top-down liveness pass computes the exact `BTreeSet<ColId>` required by each parent (taking the union across all parents for shared DAG `NodeId`s).
   - Strips unused columns from `Scan::cols`, `Project::exprs`, and `Aggregate::aggs` so PAX leaves skip unread columns completely and DBSP traces store minimal payloads.
3. **Redundant Operator Elimination:**
   - Merge adjacent `Filter(Filter(x))` and fuse trivial `Project(Project(x))`.
   - Inline single-use CTEs (`ref_count == 1`); keep `ref_count > 1` shared.
   - Drop `Distinct` when `unique_keys` already proves uniqueness; drop inner `TopK` without `limit`/`offset` beneath non-order-preserving operators.
   - Propagate `Empty` (`Join(Inner, Empty, X)` → `Empty`, `Filter(FALSE, X)` → `Empty`).

### Phase 3: Lightweight Statistics & Cost-Based Join Ordering
- **Statistics (`stats.rs`):**
  - Base table `est_rows`: derived quickly from B+ tree leaf count × sampled average occupied rows/leaf (cached per `TableHandle` and updated loosely on splits/vacuum — zero extra disk I/O).
  - Simple selectivity heuristics: equality `0.1` (or `1 / est_rows` on `PRIMARY KEY`/`UNIQUE`), range `0.33`, `IS NULL` `0.05`, combined multiplicatively with a floor.
- **Join Reordering (`join_order.rs`):**
  - Extracts connected `Inner` join hypergraphs (respecting `Left`/`Semi`/`Anti` reordering barriers).
  - Runs **DPccp** for ≤ 10 relations (exact optimal join tree), falling back to greedy min-cardinality joins for > 10 relations.
  - Orients every `HashJoin` so the **smaller estimated input is the build side** (right).
  - Extracts equi-join pairs `(MirExpr, MirExpr)` from `ON` + pushed `WHERE` predicates into `Join::eq_keys`, leaving non-equi conjuncts in `Join::residual`.

### Phase 4: Access-Path Extraction & Target Lowering
- Inspects `Scan::pushed_filters` to extract:
  1. `_row_id` equality (`PointGet` fast path) or half-open range bounds `RowIdBounds` (`_row_id >= a AND _row_id < b`).
  2. Secondary B+ tree index prefix/range bounds (`IndexScan` / `IndexNestedLoopJoin`), reusing `fdb`'s existing index selection rules when selective (PK/UNIQUE point lookup or bounded index range).
- Branches cleanly into:
  - **OLTP Fast Path** (`PointGet`, `PointUpdate`, `PointDelete`, `ValuesInsert`, `IndexScan`, `IndexNestedLoopJoin`).
  - **OLAP Push Pipelines** (resolves `ColId -> usize` slot indices, breaks DAG into pipelines at pipeline breakers).
  - **DBSP Circuit** (validates `dbsp_compat`, lowers DAG in topological order to stateful/stateless DBSP operators).

---

## 7. Synchronous Morsel-Driven Vectorized Executor (`src/exec/pipeline/`)

### 7.1 Execution Model: Push Pipelines (`Source → Op* → Sink`)
Every OLAP query decomposes into a **DAG of `Pipeline`s** separated by **pipeline breakers**:
- **Pipeline breakers:** `HashJoinBuildSink`, `HashAggregateSink`, `SortSink` / `TopKSink`, `WindowSink`, `DistinctSink`, `CteSpoolSink`, `ResultSink`.
- **Execution order:** Pipelines execute in topological dependency order (e.g., `HashJoin` build pipeline finishes and finalizes/spills before the probe pipeline runs).
- **Zero `tokio`:** Parallelism uses a lightweight synchronous `std::thread` worker pool (configured via `ExecutionConfig::worker_threads`; `worker_threads == 1` or small tables run inline on the caller's thread with zero thread-hop latency).

### 7.2 Core Traits
```rust
/// Pulls work units (morsels) and produces coalesced `ExecBatch`es.
pub trait PipelineSource: Send + Sync {
    type LocalState: Send;
    fn init_local(&self, ctx: &ExecContext) -> Result<Self::LocalState>;
    /// Returns `Ok(None)` when no more batches remain for this worker.
    fn next_batch(&self, local: &mut Self::LocalState, ctx: &ExecContext) -> Result<Option<ExecBatch>>;
}

/// Stateless or per-worker streaming operator transforming `ExecBatch` -> 0..N `ExecBatch`es.
pub trait VectorizedOp: Send + Sync {
    type LocalState: Send;
    fn init_local(&self, ctx: &ExecContext) -> Result<Self::LocalState>;
    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>, // `false` => early LIMIT stop
    ) -> Result<bool>;
}

/// Pipeline breaker consuming `ExecBatch`es (with memory reservation & optional spill).
pub trait PipelineSink: Send + Sync {
    type LocalState: Send;
    fn init_local(&self, ctx: &ExecContext) -> Result<Self::LocalState>;
    fn consume(&self, batch: ExecBatch, local: &mut Self::LocalState, ctx: &ExecContext) -> Result<bool>;
    fn combine(&self, local: Self::LocalState, ctx: &ExecContext) -> Result<()>;
    fn finalize(&self, ctx: &ExecContext) -> Result<()>;
}
```

### 7.3 Physical Operator Specifications

| Operator | In-Memory Fast Path | Out-of-Core Spill Behavior |
| :--- | :--- | :--- |
| **`PaxMorselSource`** | Workers atomically claim `Range<RowId>` morsels from `split_table_morsels`, scan via `PaxRangeCursor` (short `smo_lock`), apply vectorized `ColumnPredicate`, coalesce to 4K–8K rows | Streaming only — O(1) memory per worker |
| **`SpineScanSource`** | Streams `ExecBatch`es directly from a DBSP `ColumnarSpine` via `MergeCursor` | Streaming — O(active levels) memory |
| **`FilterOp` / `ProjectOp`** | Runs `VecExpr` on `ExecBatch.batch` + `filter_record_batch` (filtering `weights` in lockstep when `Some`) | Stateless — O(batch size) memory |
| **`HashJoin` (`Inner`/`Left`/`Semi`/`Anti`)** | Build side hashes encoded equi-keys into a compact open-addressed hash table + contiguous row/columnar payload chunks; probe streams directly. Numeric key promotion (`Int32`/`Int64`/`UInt64`) handled via canonical normalized key encoding | **Grace Hash Join:** When `MemoryManager` hits budget, partition build tuples by top hash bits into $P$ (e.g., 64) columnar spill files; probe partitions incoming batches by the same $P$ hash bits, then joins one partition at a time (recursively re-partitioning skewed partitions with a new hash seed) |
| **`HashAggregate` & `Distinct`** | Thread-local pre-aggregation into compact open-addressed group table (fixed-width accumulator slots + `Min`/`Max` via `total_cmp` + checked `i64` sum) combined in `finalize` | **Partitioned Hash Agg:** Spill overflow groups into $P$ radix hash partitions as partial-aggregate batches; merge one partition at a time. `COUNT(DISTINCT x)` hashes `(group_key, x)` via partitioned `Distinct` first |
| **`Sort` / `TopK`** | `ORDER BY ... LIMIT k`: bounded per-worker binary heap of size `k + offset`, merged at `finalize` (O(k) memory). Unbounded `ORDER BY`: encode sort keys via [`src/index/key.rs`](../src/index/key.rs), radix/timsort in RAM | **External Merge Sort:** Flush sorted columnar runs (`.run` files) when memory cap is reached; stream output via k-way `MergeCursor` |
| **`Window`** | Group by `PARTITION BY` hash (or sort directly by `(PARTITION BY, ORDER BY)`) and evaluate `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`/`LEAD`, running `SUM`/`COUNT`/`AVG`/`MIN`/`MAX` vectorially per partition | Uses the **exact same sorted columnar run + k-way `MergeCursor`** ordered by `(PARTITION BY, ORDER BY)`, evaluating one partition at a time in O(partition frame) memory |
| **`CteSpoolSink`** | Stores `Vec<ExecBatch>` in RAM for multi-consumer CTEs (`ref_count > 1`) | Spills chunks to a sequential `.run` file under `MemoryManager`, re-readable concurrently by all downstream pipelines |

### 7.4 MVCC Snapshot & Cancellation Safety
- One `OwnedTransaction` (either from `SqlSession`'s active explicit `BEGIN` block or a fresh read-only autocommit transaction) owns the query's `Snapshot` for all pipelines.
- A RAII `ReadOnlyGuard` calls `OwnedTransaction::finish_readonly()` on drop — guaranteeing that `LIMIT` early-stops, runtime errors (e.g., division by zero), or dropped streaming iterators **never** leak `TxnManager::oldest_active_read_ts()`.
- **Streaming API:** Add `SqlSession::execute_stream(&mut self, sql: &str) -> Result<SqlBatchStream>` alongside `SqlSession::execute(...) -> Result<SqlResult>` so multi-GB callers (and future Arrow Flight SQL) never have to materialize `Vec<Vec<Value>>`.

---

## 8. Unified `MemoryManager`, `SpillManager` & LSM-Spine (`src/exec/spill/`)

### 8.1 `MemoryManager`
```rust
pub struct MemoryManager {
    limit_bytes: usize,
    spill_trigger_bytes: usize,     // e.g., 75% of limit_bytes
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}
```
- Every pipeline breaker and DBSP `ColumnarSpine` acquires `MemoryReservation` guards (`try_grow(bytes)` / `shrink(bytes)` / automatic `Drop` release).
- When `used_bytes >= spill_trigger_bytes`, spillable operators flush their largest partition / in-memory L0 run to disk and shrink their reservation.
- If a non-spillable allocation exceeds `limit_bytes` even after spilling, returns `Error::MemoryLimitExceeded { requested, limit }`.

### 8.2 Shared Sorted Columnar Run Format (`.run` / `.spine`)
Both **OLAP spill** (`ExternalSort`, `Window`, `SortMergeJoin`) and **DBSP `ColumnarSpine`** share one immutable, checksummed, sorted columnar file format:

```text
┌───────────────────────────────────────────────────────────────────────┐
│ Run Header (64 B): magic ("FDBR"), version=1, flags (has_weights),    │
│   total_rows, num_blocks, key_col_count, payload_col_count,           │
│   block_index_offset, bloom_offset, header_crc32c                     │
├───────────────────────────────────────────────────────────────────────┤
│ Schema Descriptor: serialized ColumnDefs + SortOrder (ASC/DESC/NULLS) │
├───────────────────────────────────────────────────────────────────────┤
│ Data Block 0..M-1 (64 KiB – 256 KiB uncompressed / optional LZ4):     │
│   - Block Header: row_count, min_key_len/bytes, max_key_len/bytes,    │
│                   block_crc32c                                        │
│   - Encoded Keys: packed order-preserving key bytes (src/index/key.rs)│
│                   + u32 key offsets                                   │
│   - Payload Columns: Arrow-aligned validity bitmaps + typed value     │
│                      buffers (or Utf8View/BinaryView byte buffers)    │
│   - Optional Weights: [i64; row_count] (present iff has_weights)      │
├───────────────────────────────────────────────────────────────────────┤
│ Sparse Block Index: [ { first_key, last_key, file_offset, byte_len } ]│
├───────────────────────────────────────────────────────────────────────┤
│ Optional Blocked Bloom Filter (for point/join seeks on DBSP Spines)   │
├───────────────────────────────────────────────────────────────────────┤
│ Footer (16 B): magic ("FDBR"), header_offset, footer_crc32c           │
└───────────────────────────────────────────────────────────────────────┘
```

- **Exact `fdb` key order:** Reuses [`src/index/key.rs`](../src/index/key.rs) order-preserving encoding (extended with `DESC` bitwise inversion and `NULLS FIRST` / `NULLS LAST` flags), guaranteeing byte-wise `Ord` matches `fdb`'s `total_cmp` SQL ordering identically.
- **Directory hygiene:**
  - Ephemeral OLAP spill files live in `<db_dir>/tmp_spill/q_<query_id>_<seq>.run`, deleted immediately when the operator drops, and swept unconditionally on `Database::open`.
  - Durable DBSP Spine run files live in `<db_dir>/views/v_<view_id>/run_<run_id>.spine`.

### 8.3 Streaming `MergeCursor`
A reusable $K$-way merging cursor over any mix of in-memory sorted `ExecBatch` runs and on-disk `.run`/`.spine` block readers:
- Uses a small binary min-heap (or loser tree) comparing encoded key bytes.
- Supports two modes:
  - **Raw Sort Mode (`weights = None`):** Emits every row in sorted order into output `ExecBatch`es (powers OLAP `ExternalSort`, `Window`, `SortMergeJoin`).
  - **Z-Set Consolidate Mode (`weights = Some`):** Sums `i64` weights of adjacent equal `(key, payload)` entries (`checked_add`), **dropping entries whose net weight reaches `0`** (powers DBSP compaction and point/range reads).
- Supports `seek(encoded_key)` using each run's Sparse Block Index + Bloom Filter, skipping irrelevant blocks and runs in $O(\log B)$.

### 8.4 LSM-Spine (`ColumnarSpine`)
```rust
pub struct ColumnarSpine {
    schema: Arc<ArrowSchema>,
    key_spec: KeySpec,
    /// Size-tiered levels: L0..L1 in-memory immutable sorted runs;
    /// L2..Lk on-disk immutable `.spine` files once mem budget is exceeded.
    levels: Vec<Vec<SpineRun>>,
    mem_budget_bytes: usize,
    total_mem_bytes: usize,
}
```
- **Append (`insert_delta(&mut self, delta: ExecBatch)`):**
  1. Sort `delta` by encoded key in RAM, consolidate duplicates (summing weights, dropping zeros).
  2. Push as an immutable L0 run in $O(|\Delta| \log |\Delta|)$.
  3. If level $i$ exceeds its fanout threshold (e.g., 4 runs) or `total_mem_bytes > mem_budget_bytes`, merge level $i$ runs via `MergeCursor` (Z-Set Consolidate Mode) into a single run at level $i + 1$ (writing a `.spine` file to disk once run size exceeds the RAM threshold).
- **Point / Prefix Probe (`seek_prefix(&self, key_prefix)`):**
  - Checks bloom filter and `[min_key, max_key]` per run, opens a `MergeCursor` only across candidate runs, and yields consolidated non-zero `(payload, net_weight)` rows.
- **Full Snapshot Scan (`scan_all(&self)`):**
  - Streams consolidated non-zero `ExecBatch`es across all levels — directly consumed by `SpineScanSource` when a SQL query reads `SELECT ... FROM my_view`.

---

## 9. Composable Out-of-Core DBSP Circuits & Durable Checkpoints (`src/dbsp/`)

### 9.1 Mechanical Lowering from `PlanGraph` → `DbspCircuit`
Walking the optimized `PlanGraph` in topological order constructs a general DAG of incremental operators (`NodeId -> StreamId`), replacing the 3 hardcoded view types while keeping full backward compatibility with existing `DistinctView`/`GroupByView`/`JoinView` APIs:

| `PlanGraph` Node | DBSP Circuit Operator | State Storage | Delta Rule |
| :--- | :--- | :--- | :--- |
| `Scan(t)` | Input subscription on `TableId` | None | Receives committed `ArrowZSetBatch` |
| `Filter`, `Project` | Reuses **`VecExpr` + `FilterOp`/`ProjectOp`** verbatim | None (stateless) | $\Delta(\sigma(A)) = \sigma(\Delta A)$ |
| `UnionAll` | Concatenate / stream sum | None (stateless) | $\Delta(A + B) = \Delta A + \Delta B$ |
| `Negate` | Negate `weights` array (`-w`) | None (stateless) | $\Delta(-A) = -\Delta A$ |
| `Distinct` | `SpineDistinctOp` | 1 `ColumnarSpine` (key = full row) | Emit `+1` on `old <= 0 && new > 0`; `-1` on `old > 0 && new <= 0` |
| `Join(Inner)` | `SpineBilinearJoinOp` | 2 `ColumnarSpine`s (`I(A)` keyed by `eq_keys`, `I(B)` keyed by `eq_keys`) | $\Delta A \bowtie \Delta B + I(A)_{t-1} \bowtie \Delta B + \Delta A \bowtie I(B)_{t-1}$ |
| `Join(Left / Semi / Anti)` | `SpineOuterJoinOp` / `SpineSemiJoinOp` | 2 `ColumnarSpine`s + match count per left key | Retracts NULL-padded row when match count goes $0 \to >0$ (and vice versa) |
| `Aggregate` | `SpineGroupByOp` | 1 `ColumnarSpine` per group (`Count`, checked `SumI64`, `SumF64`, `Avg`) + optional sorted `ColumnarSpine` for retraction-safe `Min`/`Max` | Retracts old group row (`-1`), inserts new group row (`+1`); deletes group when `count == 0` |
| `TopK` / `Window` | `SpineWindowOp` | 1 `ColumnarSpine` ordered by `(PARTITION BY, ORDER BY)` | Recomputes only partitions touched by keys in $\Delta$, diffing old vs. new partition output |
| Shared `NodeId` (`ref_count > 1`) | Multi-consumer stream fan-out | None | Passes `ExecBatch::clone()` (O(1) Arrow `Arc` refcount bump) to each downstream edge |

### 9.2 Commit-Pipeline & Overflow Preservation
- Retains `fdb`'s existing 3-stage concurrent commit pipeline ([`docs/ARCHITECTURE.md`](../docs/ARCHITECTURE.md#L232-L240)):
  - Stage 1 validates/reserves `i64` sum headroom (or uses checked `i128` internal accumulators with `i64` overflow checks before commit publication).
  - Stage 3 dispatches `ArrowZSetBatch` deltas to all subscribed `DbspCircuit`s in strict `commit_ts` order under the commit publication frontier.
- **View reads:** Querying a materialized view (`SELECT ... FROM my_view`) snapshots the output `ColumnarSpine`'s immutable run list (`Arc<SpineRun>` clones — **O(1), lock-free during scan!**) so long OLAP queries over a view never block OLTP commits from appending to L0.

### 9.3 Durable View Definitions, Checkpoints & `diff_zset` Crash Recovery
1. **Catalog persistence:** Store `ViewCatalogEntry { view_id, name, sql_definition, source_table_ids, created_at_commit_ts }` in `CatalogPage` (or a dedicated view catalog record on `CREATE/DROP MATERIALIZED VIEW`), keeping backward compatibility via a versioned catalog bump only when durable views are enabled.
2. **Atomic View Checkpoint (triggered on `CHECKPOINT` or periodic threshold):**
   - Under a brief view snapshot lock, flush each operator's in-memory L0/L1 runs to immutable `.spine` files in `<db_dir>/views/v_<view_id>/` and `fsync` them.
   - Write `<db_dir>/views/v_<view_id>/manifest.<commit_ts>.tmp` containing `{ view_id, checkpoint_commit_ts, operator_run_ids }`, `fsync` file, atomic `rename` to `manifest.current`, `fsync` directory.
   - Delete obsolete unreferenced `.spine` files from older manifests.
3. **Instant Restart & Exact Crash Recovery (Leveraging `diff_zset`):**
   - On `Database::open`, after WAL recovery completes at `latest_commit_ts`:
     - Re-parse & lower each persisted `sql_definition` into its `DbspCircuit`.
     - Load its `manifest.current` (restoring all `ColumnarSpine`s in milliseconds without re-scanning base tables).
     - If `checkpoint_commit_ts < latest_commit_ts`: call `fdb`'s existing storage-native **`diff_zset_batches(checkpoint_commit_ts, latest_commit_ts)`** ([`src/exec/mod.rs`](../src/exec/mod.rs#L282-L322)) for each source table and step the circuit once with the catch-up delta!
     - If no checkpoint manifest exists yet (e.g., crash right after `CREATE MATERIALIZED VIEW`), seed from the recovered MVCC snapshot.
   - **GC horizon safeguard:** If a view's `checkpoint_commit_ts` lags behind `latest_commit_ts`, `vacuum` must not reclaim MVCC slots with `xmax >= min_view_checkpoint_ts` unless the view is checkpointed first (preventing `diff_zset` holes on crash).

---

## 10. Configuration, Errors & Observability

### 10.1 `ExecutionConfig` (Added to `DbConfig`)
```rust
#[derive(Debug, Clone)]
pub struct ExecutionConfig {
    /// Total RAM budget across active OLAP spills and in-memory DBSP Spine levels (default: 512 MiB).
    pub memory_limit_bytes: usize,
    /// Spill trigger ratio of `memory_limit_bytes` (default: 0.75).
    pub spill_trigger_ratio: f64,
    /// Directory for temporary OLAP spill files (default: `<db_dir>/tmp_spill`).
    pub spill_dir: Option<PathBuf>,
    /// Worker threads for morsel-driven parallel pipelines (default: available parallelism, min 1).
    pub worker_threads: usize,
    /// Target rows per coalesced `ExecBatch` (default: 4096).
    pub target_batch_size: usize,
    /// PAX leaves scanned per `smo_lock.read()` chunk (default: 64).
    pub cursor_chunk_leaves: usize,
    /// Per-DBSP-Spine in-memory run budget before flushing L2+ to disk (default: 32 MiB).
    pub spine_mem_budget_bytes: usize,
}
```

### 10.2 New `Error` Variants (`src/error.rs`)
- `Error::MemoryLimitExceeded { requested: usize, limit: usize }`
- `Error::SpillCorrupt { path: PathBuf, reason: String }`
- `Error::ViewNotIncremental(String)` (clear diagnostic when a `CREATE MATERIALIZED VIEW` query uses a non-DBSP construct such as unbounded `ORDER BY` without `LIMIT` or volatile functions)

### 10.3 `EXPLAIN` & Runtime Telemetry
- `EXPLAIN <sql>` — prints optimized physical pipelines / OLTP fast paths (backward-compatible default).
- `EXPLAIN LOGICAL <sql>` — prints the normalized & optimized `PlanGraph` DAG with `ColId`s, `ref_counts`, and estimated cardinalities.
- `EXPLAIN DBSP <sql>` — prints the lowered `DbspCircuit` topology and per-operator state classification (`Stateless` vs. `ColumnarSpine`).
- `ExecutionStats` exposed on `SqlSession` / `DatabaseStats`: `rows_scanned`, `batches_processed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`.

---

## 11. Phased Implementation Plan & Verification Strategy

Each phase is self-contained and must keep `cargo test --locked --all-targets` and `cargo clippy --locked --all-targets` green before advancing.

| Phase | Deliverables | Key Verification & Regression Tests |
| :---: | :--- | :--- |
| **1. Storage Scan Upgrades** | `PaxRangeCursor` (chunked `smo_lock`), unlocked `BufferPool::pin_frame` disk I/O (`FrameState::Loading`), `FetchHint::BulkScan` eviction resistance, `split_table_morsels`, vectorized `copy_selected_rows` + batch coalescing | `tests/concurrency_tests.rs` (`--release`): continuous full-table scans concurrent with heavy OLTP splitting writers; verify zero split starvation, zero duplicate/missing rows across splits, and OLTP hit-rate preservation |
| **2. `PlanGraph` IR & Stratified Optimizer** | `src/sql/ir/` (`PlanGraph`, `NodeId`, `ColId`, validator), HIR extensions (CTEs, derived tables, `UNION`/`EXCEPT`/`INTERSECT`, `IN`/`EXISTS`/scalar subqueries, `OVER`), `src/sql/opt/` (`Apply` decorrelation, CNF pushdown, `ColId` pruning, DPccp/greedy join ordering) | Unit tests per rewrite pass + `validate()` after every pass; `EXPLAIN LOGICAL` golden tests; equivalence tests verifying unoptimized vs. optimized plans produce identical results across NULLs, duplicates, and `total_cmp` floats |
| **3. In-Memory Vectorized Push Pipelines** | `ExecBatch`, `VecExpr` (full Arrow 60 kernels + `total_cmp` floats + checked overflow), synchronous push-pipeline traits & single-thread/morsel scheduler, vectorized `Filter`, `Project`, `HashJoin`, `HashAggregate`, `Distinct`, `Sort`/`TopK`, `Window`, `CteSpool`, `SqlSession::execute_stream` | All existing `tests/sql_tests.rs` & `tests/sql_index_tests.rs` pass via the new executor; differential tests comparing scalar vs. vectorized expression evaluation on edge cases (`-0.0`, `+0.0`, `NaN`, `i64::MIN/MAX`, `NULL`, long `Utf8View` overflow strings) |
| **4. `MemoryManager` & Spill-to-Disk** | `MemoryManager`, `SpillManager`, `.run` sorted columnar file format (CRC32C + `src/index/key.rs` keys), `MergeCursor`, Grace `HashJoin` spill, partitioned `HashAggregate` spill, external `Sort` & `Window` spill, `CteSpool` spill | Low-memory stress tests (e.g., `memory_limit_bytes = 2 MiB` running 50+ MiB multi-way joins, skewed-key joins, high-cardinality `GROUP BY`, `ORDER BY`, `Window`); verify byte-exact equality against in-memory results and zero leaked files in `tmp_spill/` |
| **5. `ColumnarSpine` & Composable DBSP Circuits** | `ColumnarSpine` (size-tiered RAM + disk runs, weight-summing compaction, bloom/index seek), `PlanGraph` → `DbspCircuit` lowering (multi-way joins, filters, projects, CTE fan-out, `UNION`/`EXCEPT`, `GroupBy`, `Distinct`, `TopK`/windows) | Algebraic DBSP property tests (`I(D(s)) == s`, `snapshot(t) == circuit(t)` across random inserts/updates/deletes/rollbacks); out-of-core DBSP test with tiny `spine_mem_budget_bytes`; concurrent OLTP commits + view queries |
| **6. Durable View Checkpoints & Recovery** | View catalog persistence, atomic `manifest.current` checkpoints, `Database::open` recovery using `diff_zset_batches(checkpoint_ts, latest_ts)`, vacuum GC-horizon coordination | Crash/reopen tests in `tests/recovery_tests.rs`: checkpoint view → commit more txns → reopen without checkpoint → verify view matches full fresh SQL query exactly; verify torn `.tmp` manifest cleanup |
| **7. Recursive SQL, Rolling Time-Window & ASOF Joins** | Purely additive layer on Phases 1–6 (§12): `INTERVAL` duration arithmetic, `RecursiveCte` + semi-naive OLAP & nested DBSP `FixedPointOp`, `(equi_key, ts)` `ColumnarSpine` range/band joins, `ASOF JOIN`, rolling `RANGE BETWEEN` windows, and watermark-based temporal Spine GC | Cyclic/acyclic graph reachability & retraction tests (OLAP vs. DBSP equivalence under inserts & deletes); rolling 1h/24h band-join & `ASOF JOIN` differential tests against brute-force reference; watermark GC test verifying bounded disk/RAM usage over continuous event-time ingestion |

---

## 12. Phase 7 Detail: Recursive SQL, Rolling Time-Window & ASOF Joins (Additive Layer)

Phase 7 builds directly on Phases 1–6 with **no breaking changes** to `PlanGraph`'s acyclic DAG invariants, the push-pipeline traits, the `.run`/`.spine` binary layout, or Phases 1–6's operators. Every addition is strictly opt-in and reuses `ColumnarSpine`, `MergeCursor`, and `VecExpr`.

### 12.1 `INTERVAL` Duration Arithmetic
- Extend [`src/sql/expr.rs`](../src/sql/expr.rs) and `VecExpr` with microsecond `Interval` literals (e.g., `INTERVAL '1 hour'`, `INTERVAL '30 seconds'`, `INTERVAL '7 days'`) and checked `Timestamp ± Interval` / `Timestamp - Timestamp` arithmetic (no new on-disk PAX `DataType` required; durations lower to checked `i64` microsecond offsets).

### 12.2 Recursive SQL (`WITH RECURSIVE`)
- **Additive `PlanGraph` nodes:**
  ```rust
  RelNode::RecursiveCte {
      base: NodeId,       // non-recursive anchor query
      step: NodeId,       // references `RecursiveSelfRef(cte_id)`
      distinct: bool,     // UNION (set fixed point) vs UNION ALL (bag)
      output_cols: Vec<ColId>,
  }
  RelNode::RecursiveSelfRef {
      cte_id: u32,
      cols: Vec<ColId>,
  }
  ```
  Encapsulating the feedback edge inside `RecursiveCte` keeps the outer `PlanGraph` strictly acyclic so Phases 2–6 optimizer passes remain unchanged.
- **OLAP Execution (Semi-Naive Fixed Point):**
  1. Execute `base` pipeline → `delta_0` (populating a `seen` `ColumnarSpine` when `distinct == true`).
  2. Loop while `!delta.is_empty()` (with configurable cycle-guard iteration limit for `UNION ALL`):
     - Feed `delta` into `step` (binding `RecursiveSelfRef` to `delta`).
     - If `distinct`, anti-probe `seen` `ColumnarSpine` to retain only unseen tuples, then append them to `seen`.
     - Emit `delta` downstream and advance `delta = next_delta`.
- **DBSP Materialized Views (`FixedPointOp`):**
  - Wraps the incrementalized `step` sub-circuit in an inner iteration loop (DBSP nested fixed-point theorem): injects the outer commit delta $\Delta_t$, iterates the exact same `VecExpr` + `ColumnarSpine` operators until the inner delta converges to zero, and emits the summed inner deltas as $\Delta R_t$.
  - Handles both **insertions and deletions/retractions** cleanly (including cyclic graphs under `UNION` distinct).

### 12.3 Rolling Time-Window Joins, `ASOF JOIN` & Rolling `RANGE` Windows
- **Additive `PlanGraph` & Optimizer support:**
  - Extract band/range predicates (`r.ts BETWEEN l.ts - W1 AND l.ts + W2`, or `r.ts >= l.ts AND r.ts <= l.ts + W`) from `Join::residual` into an optional `Join::range_pred: Option<RangeJoinPred>`.
  - Add `JoinKind::Asof` (`ASOF JOIN ... ON l.k = r.k AND l.ts >= r.ts`) and `WindowFrame::Range { preceding, following }` on `RelNode::Window`.
- **Additive `ColumnarSpine` / `MergeCursor` operations (no `.spine` format break):**
  - `seek_range(lo_encoded_key, hi_encoded_key)` — range scan using each run's existing Sparse Block Index `[first_key, last_key]` fence keys, skipping out-of-window blocks in $O(\log B)$.
  - `seek_le(encoded_key)` — predecessor seek returning the greatest matching key $\le$ target (for `ASOF JOIN`).
- **Execution across OLAP and DBSP (keying Spines by `(equi_key, ts)`):**
  - **Rolling Time-Window / Band Join:** Both sides are keyed by `(equi_key, ts)`. OLAP runs a sorted range-probe over `.run` files (avoiding $O(N \times M)$ nested loops); DBSP runs the standard bilinear rule $\Delta A \bowtie_{range} \Delta B + I(A)\bowtie_{range}\Delta B + \Delta A \bowtie_{range} I(B)$ using `seek_range` on both Spines.
  - **`ASOF JOIN`:** Right side is keyed by `(equi_key, ts)`. OLAP probes with `seek_le((k, l.ts))`; DBSP handles right-side inserts at `(k, r.ts)` by range-seeking left rows in `[r.ts, next_r_ts)` to retract their old match (`-1`) and emit the updated match (`+1`).
  - **Rolling `RANGE BETWEEN` Window Aggregations:** OLAP performs a single $O(N)$ two-pointer sliding pass over runs sorted by `(PARTITION BY, ts)`; DBSP reacts to a delta at `(p, t)` by range-seeking `[t - W, t + W]` in the `(p, ts)` `ColumnarSpine` and emitting exact `-1`/`+1` diffs for affected timestamps only.
- **Temporal State GC (Watermarks / Retention):**
  - When a rolling window or temporal join carries a retention/watermark bound (`min_ts = watermark - max_window`), `ColumnarSpine` compaction invokes `retain_since(min_ts)` to drop expired runs/blocks whose `last_key` timestamp precedes `min_ts` in $O(1)$ without per-row deletes (bounding long-running DBSP state permanently).

---

## 13. Hardware Parallelism & Optional Tuning Extensions

All core phases are designed to exploit SIMD (2K–4K L1/L2-resident `ExecBatch`es + Arrow kernels + batched hash probing), multi-core CPUs (morsel work-stealing + per-worker `LocalState` + radix-partitioned parallel spill finalize), and concurrent NVMe `pread`s. Additional non-breaking tuning upgrades cleanly enabled by this spec:

1. **Sharded `BufferPool` Page Table (32+ Core Scaling):** Replace the single `Mutex<PoolState>` page-table lookup in [`src/storage/buffer_pool.rs`](../src/storage/buffer_pool.rs) with 64 striped locks so cached parallel morsel scans scale linearly on high-core-count CPUs.
2. **Parallel Range-Split Final Merge Sort:** Partition sorted `.run` files using $N - 1$ quantile key splitters so $N$ workers run `MergeCursor` over disjoint key ranges in parallel during multi-GB `ORDER BY`.
3. **Deep NVMe Prefetching (`fadvise` / Optional `io_uring`):** Issue `posix_fadvise(WILLNEED)` ahead on the next leaf chunk / `.spine` block (or use optional Linux `io_uring` strictly inside `DiskManager`/`SpillManager`) to reach deep NVMe queue depths while keeping the query engine 100% synchronous.
4. **Feature-Gated Arrow Flight SQL (`features = ["flight-sql"]`):** Thin `arrow-flight = "60"` (`FlightSqlService`) binary streaming `SqlSession::execute_stream()` directly over gRPC via `spawn_blocking` — zero DataFusion dependency.
5. **Per-Leaf Column Zone Maps (Optional Future Format Bump):** Storing min/max column bounds in PAX leaf headers would plug straight into `PaxRangeCursor` to skip non-matching leaves during multi-GB filtered scans.
6. **Cold Analytical Spine Tier:** Freezing old read-only `RowId` ranges below `oldest_active_read_ts()` into compressed immutable `.spine` runs for append-heavy time-series tables while keeping hot mutations in PAX B+ tree leaves.
