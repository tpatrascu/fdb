# Specification: Unified Synchronous Vectorized Executor, Optimizer, Z-Set CDC Log, and LSM-Spine Engine for `fdb`

**Status:** Architecture & Implementation Specification (Format v1 Clean-Slate)  
**Scope:** Format v1 Storage Cleanup, Pure Z-Set Logical CDC Log (`src/cdc/`), SQL IR (`PlanGraph`), Stratified Optimizer, Vectorized Push-Pipeline Executor, Bounded-Memory Spill-to-Disk, Storage Scan Concurrency Upgrades, and Composable Out-of-Core DBSP Circuits  
**Target Crate:** `fdb` (Rust 2024, `arrow-* 60`, `sqlparser 0.64`, zero `tokio` in core library)

---

## 1. Executive Summary & Design Principles

**Primary execution goal — maximize zero-copy Apache Arrow execution and use Arrow compute kernels by default.** Keep data in Arrow arrays from scan through OLAP and DBSP to columnar output. Pass existing buffers, validity and weights by reference or transfer their ownership. Allocate only the changed columns, masks or state that the next operation actually needs. Every payload copy and custom kernel needs a specific reason and a test (§4.4).

**Post-A1.3 design.** Phases 1–5 have implementations. The [architecture review](../plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md) tracks remaining work before Phase 6. The [vectorization plan](../plans/vectorized_optimizer_dbsp_spine/vectorization_drift_plan.md) implements the next changes in §§3–8. These sections describe the target where the plan identifies a gap. [Execution documentation](../docs/EXECUTION.md) and [storage layouts](../docs/STORAGE_FORMAT.md) describe the running engine and persisted formats.

`fdb` is built around an Arrow-native mutable PAX B+ tree with a 64B-aligned CoW `BufferPool`, append-only in-page MVCC, group-commit WAL, secondary B+ tree indexes, and a synchronous `sqlparser`-based SQL layer (`src/sql/`).

Previously, `fdb` stored per-slot DBSP Z-set weights (`weights: [i64; N]`) directly inside every PAX B+ tree leaf and derived historical DBSP catch-up deltas via full-table MVCC scans (`diff_zset`). That conflated two incompatible models: a `RowId`-clustered B+ tree cannot perform key-based weight consolidation or zero-weight elimination, SQL base tables always have implicit weight `+1`, and pinning OLTP `VACUUM` to lagging views degrades base-table storage.

This specification defines a **clean three-layer, 100% synchronous architecture**—without Apache DataFusion or an async runtime—and resets the on-disk format to a clean **Format v1** (removing all legacy compatibility paths):

- **Layer 1 — Pure Relational MVCC Storage (`data.pax` + `wal.log`, Format v1):** Base tables remain in `fdb`'s transactional PAX B+ tree (preserving ~1.4 µs point reads, ~3.5 µs in-place MVCC updates, First-Updater-Wins conflict detection, and `UNIQUE`/`PRIMARY KEY` indexes) with **no on-disk Z-set weights** (`weights[]` removed from `PaxLeaf`, reclaiming 8 B/slot, and all legacy WAL/format compatibility code deleted).
- **Layer 2 — Pure Z-Set Logical CDC Log (`src/cdc/`, enabled by default):** Every committed base-table mutation emits a compact, columnar **Z-set delta** (`ExecBatch` with `weights: Some(Int64Array)` — `+1` insert, `-1` delete, `-1`/`+1` update) recorded atomically via `wal.log` in **one group `fdatasync`**, then projected in strict `commit_ts` order into a segmented, independently retained `cdc/` log. Both external Z-set CDC subscribers and internal DBSP circuits (live, async, and crash recovery) consume this exact same stream—completely decoupling OLTP `VACUUM` from lagging views and CDC consumers.
- **Layer 3 — Unified Vectorized OLAP & Out-of-Core DBSP (`PlanGraph`, Push Pipelines, `ColumnarSpine`):**
  - **One SQL Frontend & Semantics:** Built solely on `sqlparser 0.64` (IEEE-754 `total_cmp` floats, checked integer overflow, strict 3-valued SQL NULL logic, `_row_id` virtual column on base tables, PostgreSQL identifier folding).
  - **One Arena-Based Logical DAG IR (`PlanGraph`):** Decouples relational/Z-set algebra from physical execution. One optimizer optimizes OLTP, OLAP, and DBSP materialized views simultaneously.
  - **Shared vector execution:** Dense Arrow `ExecBatch`es cross ownership boundaries. Within a synchronous chain, operators compose row selections and share typed expression kernels across batch queries and signed DBSP deltas. Only consumers that need dense rows pay for gathering them.
  - **One Shared Columnar Block Format & LSM-Spine:** Immutable checksummed columnar blocks power **all three** out-of-core subsystems: OLAP spill (`.run`), DBSP `ColumnarSpine` traces (`.spine`), and logical Z-set CDC segments (`.clog`).
  - **Sync-by-Default, Async-Optional DBSP Views:** Materialized views update synchronously on commit by default (preserving read-your-writes consistency), with an optional asynchronous mode tailing `CdcReader` on a background worker.
  - **Optional Future Wire Protocol:** Arrow Flight SQL (`arrow-flight = "60"`, feature-gated) can stream `ExecBatch`es (both query results and Z-set CDC streams) without pulling in DataFusion.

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
    OPT -- "CREATE MATERIALIZED VIEW" --> DBSP["5c. Composable DBSP Circuits (src/dbsp/circuit.rs)\nSync (commit) or Optional Async (CDC tail) over ExecBatch (weights = Some)"]

    subgraph SharedExec["Shared Vectorized & Out-of-Core Core"]
        VEC["Zero-copy Arrow views & compute kernels (src/exec/vec_expr.rs)\narrow-arith / arrow-ord / arrow-select"]
        MEM["MemoryManager & SpillManager (src/exec/spill/)"]
        HASH["Partitioned Spillable Hash Table\n(Grace HashJoin, Spilling HashAggregate)"]
        SPINE["Sorted Columnar Runs & LSM-Spine (src/exec/spill/spine.rs)\nExternal Sort, Window, SMJ + Durable DBSP Traces"]
    end

    subgraph CdcLayer["Layer 2: Logical Z-Set CDC Log (src/cdc/, enabled by default)"]
        CDCLOG["Segmented CDC Log (cdc/seg_NNNNNNNNNNNNNNNN.clog + manifest)\nStrict commit_ts order • Committed txns only • Independent GC"]
        CDCAPI["Public Z-Set CDC Interface\nCdcReader (poll/blocking tail) + Durable Slots\n(Base Tables & Materialized Views)"]
    end

    subgraph Storage["Layer 1: Pure Relational PAX B+ Tree (Format v1, No weights[])"]
        SCAN["Cursor-Chunked PAX Scanner & Morsel Splitter\nShort smo_lock, leaf predicates, detached row/byte chunks"]
        BP["Arrow CoW BufferPool\nUnlocked Disk I/O + Scan-Resistant Eviction"]
        WAL["Physical WAL + LogicalDeltaChunk + TxnCommit\n(Single commit authority, 1 group fdatasync)"]
        MVCC["MVCC TxnManager (VACUUM tracks active snapshots only)"]
    end

    OLAP --> VEC
    DBSP --> VEC
    OLAP --> HASH
    OLAP --> SPINE
    DBSP --> SPINE
    HASH --> MEM
    SPINE --> MEM

    OLTP --> MVCC
    OLTP --> WAL
    WAL -- "Stage 3 publish &\ncrash tail projection" --> CDCLOG
    CDCLOG --> CDCAPI
    CDCLOG -- "Live / Async tail &\nO(|Δ|) Recovery Catch-up" --> DBSP
    DBSP -- "View Z-set deltas" --> CDCAPI
    OLAP --> SCAN
    SCAN --> BP
    SCAN --> MVCC
```

### Module Layout & Implementation Status

| Module | Status | Responsibility |
| :--- | :---: | :--- |
| `src/storage/buffer_pool.rs`, `src/btree/mod.rs`, `src/exec/mod.rs` | Done (Ph. 1) | Unlocked `BufferPool` disk I/O, scan-resistant eviction, fence-key cursor scans, internal-node morsel splitting |
| `src/sql/binder.rs`, `src/sql/ir/`, `src/sql/opt/`, `src/sql/planner.rs` | Done (Ph. 2) | HIR extensions, Arena DAG `PlanGraph` (`NodeId`, `ColId`), validator, stratified optimizer, target lowering |
| `src/exec/batch.rs`, `src/exec/vec_expr.rs`, `src/exec/pipeline/` | Done (Ph. 3) | `ExecBatch`, `VecExpr`, synchronous morsel-driven push pipelines and all in-memory vectorized operators |
| `src/page/pax_leaf.rs`, `src/page/meta.rs`, `src/wal/`, `src/btree/`, `src/db.rs` | **Phase 4A** | **Format v1 clean-slate:** strip `PaxLeaf::weights[]`, remove legacy WAL/format compat & weighted-table APIs, add `WalRecord::LogicalDeltaChunk` & durable `ViewCatalogEntry` |
| `src/cdc/` (`mod.rs`, `log.rs`, `segment.rs`, `manifest.rs`, `reader.rs`, `slot.rs`) | **Phase 4A** | Pure Z-set logical CDC log (`cdc/seg_*.clog`), atomic manifest, WAL-to-CDC crash projection, durable replication slots, `CdcReader` |
| `src/exec/spill/` (`memory.rs`, `manager.rs`, `hash_part.rs`, `run_file.rs`, `merge.rs`, `spine.rs`) | **Phase 4B / 5** | `MemoryManager`, `SpillManager`, partitioned hash spill, shared columnar block/run format, k-way `MergeCursor`, and `ColumnarSpine` |
| `src/dbsp/circuit.rs`, `src/dbsp/checkpoint.rs` | **Phase 5 / 6** | Composable DBSP circuit DAG lowered from `PlanGraph`, `ColumnarSpine`-backed ops, sync (default) + async CDC-tailed modes, atomic manifests & `CdcLog` crash catch-up |

---

## 3. Storage-Engine Concurrency & Format v1 Clean-Slate Boundary

### 3.1 Fence-Key Cursor Scans (Eliminate Long `smo_lock.read()` Holds) — *Implemented*
- `PaxRangeCursor` scans `[cursor_start, range.end)` in bounded leaf chunks (`cursor_chunk_leaves = 64`):
  1. Acquire `table.smo_lock.read()`, descend (or follow cached `next_leaf` if `table.smo_epoch` is unchanged), snapshot up to `chunk_leaves` `PageBuf`s, record `next_cursor = last_leaf.max_key()`.
  2. **Drop `table.smo_lock.read()` immediately** before filtering, detaching, and pushing batches downstream.
  3. Repeat until `next_cursor >= range.end` or `RowId(u64::MAX)`.
- **Lock order preserved:** `checkpoint_gate -> commit_ddl_gate -> index_maintenance_lock -> unique_lock -> table smo_lock -> index smo_lock -> page latches`.

### 3.2 Concurrent `BufferPool` I/O & Scan-Resistant Eviction — *Implemented*
- Per-frame `FrameState::Loading` + `Condvar` releases `BufferPool::state` mutex across `flush_victim` and `disk.read_page` (exploiting lock-free `pread`).
- `FetchHint::Oltp` vs. `FetchHint::BulkScan` prevents multi-GB OLAP leaf scans from evicting hot OLTP working sets.

### 3.3 Internal-Node Morsel Partitioning — *Implemented*
- `split_table_morsels(bp, table, range, target_morsels) -> TableMorselPlan` walks internal nodes only (zero leaf I/O) to produce disjoint `Range<RowId>` morsels and approximate row-count statistics for the optimizer.

### 3.4 Leaf-local filtering and late materialization

A PAX leaf is a unit of storage. The worker forms vectors across leaves, bounded by both row and byte targets (§8.1). Partial vectors, selective limits and wide single rows are normal.

1. After releasing the structural lock, intersect MVCC visibility and the active half-open RowId range. Preserve slot order. Fences bound RowIds, while bitmap allocation permits holes and unordered slots.
2. On eligible scans, read just the predicate columns on those slots. Evaluate an exact, safe predicate (§6), intersect SQL TRUE with the candidates, then size and extract the surviving payload and residual inputs. Recompute any dense mask after trimming. Fetch overflow payload only for demanded slots. Preserve schema defaults, nulls and virtual RowIds.
3. A leaf lends zero-copy Arrow slices to eligible synchronous filters, projections and reductions. Aim for zero payload copies for leaf-local work and one direct transfer of surviving values into detached Arrow storage when materialization is required. Only the bounded cursor snapshot queue and a pending split leaf may keep page references between polls. Detach **all** output buffers, including validity, view descriptors and payload, before coalescer retention or downstream emission. Release the last cursor reference before notifying the quiet hint sweeper. A direct append must prove detachment even for full, sliced, partial and single-input batches.
4. Keep checked descriptor, bounds and UTF-8 validation. A checksum alone cannot establish Arrow invariants. Fused partial reductions may consume visible slots locally when they satisfy §4.2. Cross-operator borrowing from storage is reserved for independently owned immutable runs (§14).

### 3.5 Format v1 Storage Cleanup (Pure Relational PAX B+ Tree, Zero Legacy Compat)
All persisted Z-set weight hacks and legacy format compatibility paths are deleted in a single clean-slate **Format v1** (`FORMAT_VERSION = 1`, `file_magic = "PAXDB002"`, `wal_magic = "WAL2"`):

1. **PAX Leaf Layout ([`src/page/pax_leaf.rs`](../src/page/pax_leaf.rs)):**
   - Remove the `weights: [i64; N]` system column array (`weights_off`, `weight_at`, `set_weight`, `include_weight` projection flags). Every live visible row in a base table has implicit multiplicity `+1`. This reclaims **8 bytes per slot** (~15–25% leaf and buffer-pool capacity on narrow OLTP rows).
   - Typed system arrays in a `PaxLeaf` are now strictly: `row_ids: [u64; N]`, `xmin: [u64; N]`, `xmax: [u64; N]`, followed by user columns `0..num_columns`.
2. **MetaPage & CatalogPage ([`src/page/meta.rs`](../src/page/meta.rs)):**
   - Reset `FORMAT_VERSION` to `1` (exact equality check on open; no v2/v3 compatibility shims).
   - Bump `FILE_MAGIC` to `b"PAXDB002"` (and `WAL_MAGIC` to `"WAL2"`): version `1` was itself a real historical format, so the version number alone cannot fail closed against it. The legacy `"PAXDB001"` / `"WAL1"` identities are rejected with `Error::UnsupportedFileFormat`, and that check runs *before* recovery reads or truncates `wal.log`. There is no migration — any database directory written before this bump must be recreated.
   - Add `next_view_id: u32` and `cdc_flushed_commit_ts: u64` to `MetaPageData`.
   - Extend `CatalogData` to persist `views: Vec<ViewCatalogEntry>` alongside `tables` and `indexes`.
3. **WAL Records & Recovery ([`src/wal/record.rs`](../src/wal/record.rs), [`src/wal/recovery.rs`](../src/wal/recovery.rs)):**
   - **Remove legacy records completely:** delete `WalRecord::UpdateInPlace` (superseded by `UpdateColumns`), `WalRecord::LeafSplit` (superseded by `TreeSplit`), and `WalRecord::UpdateWeight`.
   - **Remove `weight` from `WalRecord::InsertSlot`.**
   - **Add `WalRecord::LogicalDeltaChunk { txn_id: TxnId, seq: u32, payload: Vec<u8> }`** (columnar Z-set delta chunk for crash-atomic CDC projection) and **`cdc_flushed_commit_ts: u64`** on `WalRecord::Checkpoint`.
   - Renumber `WalRecordType` contiguously starting at `1` (`InsertSlot`, `UpdateColumns`, `MarkDeleted`, `ClearSlot`, `PageImage`, `LeafCompaction`, `TreeSplit`, `DropTable`, `IndexInsert`, `IndexDelete`, `IndexTreeSplit`, `DropIndex`, `IndexBuildBegin`, `LogicalDeltaChunk`, `TxnCommit`, `TxnAbort`, `Checkpoint`).
4. **B+ Tree, MVCC, Database & SQL Surface Cleanup:**
   - Remove `insert_weighted`, `add_weight`, `WeightUpdateOutcome`, `Row::weight`, `TableColRef::Weight`, the `_weight` virtual column on base tables, `include_weight` plumbing across `src/exec/` and `src/sql/`, `TxnManager::build_diff_weights`, `diff_zset_batches`, and weighted `snapshot_zset` base-table APIs.
   - Z-set types (`ExecBatch.weights`, `ArrowZSetBatch`, `ZSet`, `IndexedZSet`) remain exclusively in `src/exec/batch.rs`, `src/cdc/`, and `src/dbsp/`.

---

## 4. Dense batches, active rows and vectorized expressions

### 4.1 Dense `ExecBatch` at boundaries
```rust
#[derive(Debug, Clone)]
pub struct ExecBatch {
    /// Columnar Arrow 60 batch matching the operator's output schema.
    pub batch: RecordBatch,
    /// `None` => implicit weight +1 for every row (base-table scans & OLAP pipelines).
    /// `Some(w)` => signed Z-set multiplicity per row (`w.len() == batch.num_rows()`),
    ///              used by signed set operations, CDC, DBSP and ColumnarSpine.
    pub weights: Option<Int64Array>,
    pub(crate) ownership: BatchOwnership,
}
```
- **Invariant:** When `weights` is `Some(w)`, `w` has zero nulls; rows with `w[i] == 0` are eliminated before writing to `cdc/`, entering stateful DBSP operators, or emitting from `ColumnarSpine`.
- **Arrow Type Mapping:** Uses `fdb`'s 1-to-1 mapping ([`DataType::to_arrow_type`](../src/types.rs)): `Boolean`, `Int32`, `Int64`, `UInt64`, `Float32`, `Float64`, `Timestamp(Microsecond, None)`, `Utf8View`, `BinaryView`.

### 4.2 Kernel contract

Lower expressions to `VecExpr`. Dispatch once per vector or typed column, process arrays and validity in bulk, and keep literals and parameters scalar until a consumer requires expansion. Use Arrow kernels whenever they satisfy the contract in §4.4. Verify equivalence to the scalar reference for every dispatch path. Keep an explicit fallback for dynamic or unsupported expressions. Point operations retain scalar evaluation.

- Apply checked arithmetic, division and modulo rules only to active operands. Preserve expression order and the observable error class. Exact mixed numeric comparison uses `SqlNumber` semantics without rounding large integers to floats. Float order and equality follow `total_cmp`, including signed zeros and NaN bits.
- Carry SQL UNKNOWN through Boolean evaluation. Only a completed filter discards UNKNOWN. In `AND`, FALSE stops evaluation and in `OR`, TRUE stops it. Evaluate fallible or batch-dependent children only on unresolved lanes, including in `CASE`, `COALESCE` and `IN`. Empty selections evaluate nothing. Preserve exact child types and lossless root coercion.
- Aggregate, parallel combine, window replay, spill and retraction use the same wide integer and exact float states (`ExactFloatSum` or its retractable equivalent for floating SUM/AVG). Finalize at the logical boundary. A change in batch width, run order or SIMD width cannot change rounding, overflow or cancellation.

### 4.3 Active row contract

Within a synchronous call, a `BatchView` borrows a dense input and carries a column mapping and a `Selection`. Identity needs no index allocation. A range or strictly increasing, unique, in-bounds indices map logical positions to the original physical rows. A bitmap may implement the same contract. Check widths and split before narrowing. A filter composes into that mapping, never a chain of indirections. Duplicating or reordering rows requires an explicit gather or a separate join output.

Use logical length for evaluation, limits and zero-column cardinality. Resolve every referenced column, null bit and optional weight through the same mapping. A computed vector over selected rows is indexed by logical position. Projecting a reference only changes metadata. Future dictionary vectors must preserve validity and compare values across dictionaries. Keep encoding choices internal.

Selections and scratch expire before the next input, suspension, worker transfer or retained fan-out. A consumer either processes the view synchronously or materializes bounded dense output (§7.1). Encoders, public iterators and storage never need to interpret selections.

### 4.4 Zero-copy Arrow and kernel selection

Apply the following order to each operator, including scans, joins, aggregates, sorting, windows, CDC and DBSP.

1. **Reuse.** Forward an identity batch, project existing `ArrayRef`s, slice contiguous ranges with their original offsets and validity, pass scalar `Datum`s, and transfer owned results. Keep non-contiguous rows as an Arrow bitmap or indices for as long as possible. Dense describes row layout. Dense output can share buffers.
2. **Compute in Arrow.** Prefer `arrow_ord::cmp` for like-typed comparisons, `arrow_arith` for Kleene logic, checked arithmetic and compatible reductions, and Arrow validity operations for nulls. Reuse an existing mask across columns. A computed result may need a new buffer. Its unchanged inputs should never be copied merely to invoke a kernel.
3. **Gather only on demand.** Prefer Arrow `filter`, `take` or `interleave` on just the required arrays. For sparse fallible expressions restrict the operands first. Share byte-view payloads where lifetime and admission permit. Fuse gathering, right-sizing and page detachment when a single owned output can satisfy all three. Avoid concatenate-then-take and unconditional view compaction.
4. **Justify exceptions.** Use a typed kernel directly over Arrow buffers when a library operation lacks the required semantics, violates lifetime or memory bounds, or a measured alternative avoids materialization. Examples include exact float accumulation, mixed numeric comparisons and typed hash probes. Keep row conversion at explicit row APIs, point paths or demonstrably necessary dynamic fallbacks. Document each exception and test it against a reference. Recheck on Arrow upgrades.

Count bytes actually moved separately from newly computed values and metadata. Verify shared backing and offsets through the last consumer, observe which kernels ran and benchmark dense as well as sparse workloads. A call to an Arrow API alone proves neither zero-copy behavior nor semantic parity.

---

## 5. Logical IR (`PlanGraph`)

### 5.1 Two-Level Design
- **HIR (`BoundStatement` / `BoundQuery` in `src/sql/binder.rs`):** Retains SQL-level constructs (`SELECT *`, `HAVING`, `ORDER BY` aliases/ordinals, `WITH` CTEs, derived tables, `UNION`/`INTERSECT`/`EXCEPT`, subqueries, `OVER` windows, `ON CONFLICT`, `RETURNING`, DML, `CREATE MATERIALIZED VIEW [REFRESH SYNC | ASYNC]`).
- **Core Logical IR (`PlanGraph` in `src/sql/ir/`):** Pure normalized **Relational + Z-Set Algebra** stored in a flat arena with globally unique `ColId`s so rewrites never remap positional indices.

### 5.2 Core Types & `RelNode`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ColId(pub u32);

#[derive(Debug, Clone)]
pub enum RelNode {
    // --- Sources ---
    Scan {
        table_id: TableId,
        /// `(TableColRef::User(idx) | TableColRef::RowId, minted ColId)`.
        /// Note: `TableColRef::RowId` is BatchOnly (disallowed in DBSP materialized views).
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
    Values { cols: Vec<ColId>, rows: Vec<Vec<MirExpr>> },
    Empty  { cols: Vec<ColId> },

    // --- Linear (stateless vectorized Arrow ops in BOTH OLAP & DBSP) ---
    Filter   { input: NodeId, predicates: Vec<MirExpr> },
    Project  { input: NodeId, exprs: Vec<(ColId, MirExpr)> },
    UnionAll { inputs: Vec<NodeId>, output_cols: Vec<ColId> },
    Negate   { input: NodeId },             // Z-set negation: -A (weight *= -1)

    // --- Bilinear ---
    Join {
        left: NodeId,
        right: NodeId,
        kind: JoinKind,                     // Inner | Left | Semi | Anti | Cross
        eq_keys: Vec<(MirExpr, MirExpr)>,
        residual: Vec<MirExpr>,
    },

    // --- Non-Linear / Stateful (Spillable Hash or LSM-Spine) ---
    Aggregate { input: NodeId, group_by: Vec<ColId>, aggs: Vec<(ColId, MirAggExpr)> },
    Distinct  { input: NodeId },            // DBSP distinct: w > 0 => 1, w <= 0 => 0
    Window    { input: NodeId, partition_by: Vec<MirExpr>, order_by: Vec<OrderKey>, funcs: Vec<(ColId, MirWindowExpr)> },
    TopK      { input: NodeId, order_by: Vec<OrderKey>, limit: Option<MirExpr>, offset: Option<MirExpr> },

    // --- Transient (eliminated by decorrelation pass before lowering) ---
    Apply { outer: NodeId, inner: NodeId, kind: ApplyKind, correlated_cols: Vec<ColId> },
}
```

### 5.3 Z-Set Algebraic Lowerings (Shared by OLAP & DBSP)
- **`A UNION ALL B`** → `UnionAll([A, B])`
- **`A UNION B`** → `Distinct(UnionAll([A, B]))`
- **`A EXCEPT B`** → `Distinct(UnionAll([Distinct(A), Negate(Distinct(B))]))`
- **`A INTERSECT B`** → `Distinct(Join(Semi, A, B, eq_all_cols))`
- **CTE (`WITH x AS (Q) ...`)** → Single `NodeId` for `Q`, referenced by all consumers in `PlanGraph`.

### 5.4 Side-Table Metadata (`PlanMeta`) & Validator Invariants
- `PlanMeta` computes `output_schema`, `ref_counts`, `unique_keys`, `stats`, and `dbsp_compat` (`Linear | Bilinear | Stateful | BatchOnly(String)`). Selecting `_row_id` marks a `Scan` as `BatchOnly` for DBSP views.
- `validate()` enforces acyclicity, scoped `ColId` references, SSA-unique `ColId` definitions, and zero remaining `Apply` nodes after Phase 1 optimization.

---

## 6. Stratified Optimizer (`src/sql/opt/`)

Four deterministic passes over `PlanGraph`:
1. **Phase 1 — Normalization & Subquery Decorrelation (`decorrelate.rs`):** Constant folding, CNF flattening, Neumann & Kemper `Apply` unnesting into `Join(Semi/Anti/Left)` / `Distinct` domains.
2. **Phase 2 — Fixed-Point Logical Rewrites (`rewrite.rs`):** CNF predicate pushdown (respecting outer-join NULL preservation), top-down `ColId` dead-column pruning (minimizing PAX column reads and DBSP `ColumnarSpine` payload width), redundant operator fusion, single-use CTE inlining, unique-key `Distinct` elimination, `Empty` propagation.
3. **Phase 3 — Statistics & Cost-Based Join Ordering (`stats.rs`, `join_order.rs`):** B+ tree internal-node cardinality estimates, DPccp for ≤ 10 relations (greedy fallback for > 10), smaller side oriented as `HashJoin` build side, equi-key extraction.
4. **Phase 4 — Access-Path Extraction & Target Lowering (`access_path.rs`, `planner.rs`):** `_row_id` bounds and secondary index selection, branching cleanly into OLTP fast paths, OLAP push pipelines, or DBSP circuits.

**Physical scan contract.** Carry separate mappings for predicate inputs, residual inputs and outputs through pruning and lowering. A leaf predicate must be equivalent under §4.2 and safe to move across preceding expressions, including UNKNOWN and errors. Keep uncertain terms in their ordered residual. A partial pruning test always needs a recheck. Apply limit hints only after qualification. Index scans retain MVCC and predicate rechecks. Cost PAX scan and coalescing against index traversal plus projected row fetches using selectivity, distinct counts, width and confidence when available. Preserve point lookups and a deterministic fallback for missing statistics.

---

## 7. Synchronous Morsel-Driven Vectorized Executor (`src/exec/pipeline/`)

### 7.1 Push-Pipeline Model (`Source → VectorizedOp* → Sink`)
- Queries decompose into a DAG of `Pipeline`s separated by pipeline breakers (`HashJoinBuildSink`, `HashAggregateSink`, `SortSink`/`TopKSink`, `WindowSink`, `DistinctSink`, `CteSpoolSink`, `ResultSink`).
- Zero `tokio`: synchronous `std::thread` worker pool (`worker_threads == 1` or small tables run inline on caller's thread).
- Traits: `PipelineSource`, `VectorizedOp`, `PipelineSink` (with per-worker `LocalState`, `combine`, and `finalize`).

Compile adjacent eligible stateless operations into a synchronous chain (§4.3) behind these traits. Sources may use the same kernels locally. A filter followed by a passthrough project must avoid copying discarded columns. Extend the chain through consumers that can finish within the call, such as a partial COUNT over a mask or a probe over selected Arrow keys. An operator that retains only its own aggregate state can borrow its inputs. Retained queues, spools, builds, runs, result buffers and stateful DBSP inputs accept only dense, independently admissible data. A dense-only kernel may gather the referenced inputs once for a bounded chunk. Record why a fallback ran. Preserve cancellation, flush, early stop and limit accounting in eager and lazy execution.

### 7.2 Physical Operators (In-Memory & Spillable)

| Operator | In-Memory Fast Path | Out-of-Core Spill Behavior |
| :--- | :--- | :--- |
| **`PaxMorselSource`** | Claims `Range<RowId>` morsels from `split_table_morsels`, applies §3.4 through the shared cursor core, coalesces detached rows | Streaming — O(1) memory per worker |
| **`SpineScanSource`** | Streams consolidated `ExecBatch`es directly from a DBSP `ColumnarSpine` via `MergeCursor` | Streaming — O(active levels) memory |
| **`FilterOp` / `ProjectOp`** | Composes selections and projections, computes only required active values, keeps weights aligned | Stateless — O(batch size) memory |
| **`HashJoin` (`Inner`/`Left`/`Semi`/`Anti`)** | Typed or generic hash table over normalized equi-keys with columnar payload chunks | **Grace Hash Join:** Radix-partition build & probe into $P$ (e.g., 64) `.run` spill files; join one partition at a time (recursively re-partitioning skewed partitions) |
| **`HashAggregate` & `Distinct`** | Typed ungrouped reductions or local group tables with exact states (§4.2) | **Partitioned Hash Agg:** Spill overflow groups into $P$ radix hash partitions as partial-aggregate batches; merge per partition |
| **`Sort` / `TopK`** | Bounded heap for `LIMIT k`; typed or encoded sort in RAM for unbounded `ORDER BY` | **External Merge Sort:** Flush sorted `.run` files at memory cap; stream output via k-way `MergeCursor` |
| **`Window`** | Group/sort by `(PARTITION BY, ORDER BY)` and evaluate window functions vectorially | Same sorted `.run` + k-way `MergeCursor`, evaluating one partition at a time |
| **`CteSpoolSink`** | Shares immutable admitted Arrow batches among readers of reused CTEs | Spills sequential chunks to `.run` file under `MemoryManager` |

**Key semantics and representation.** Define equality, ordering, null treatment, coercion and compatible partition hashing per operation. Group NULLs together, apply the join’s ordinary or null-safe policy, and honor direction, null placement and tie rules in ordered operators. Dispatch homogeneous fixed-width keys directly over typed Arrow arrays without per-row serialization. Use a generic path for composite, dynamic and variable-width keys. Require equal keys to land in the same partition across workers, build/probe, spill and replay for a given seed. Verify equality on collisions.

Canonical bytes are required where the consumer needs them, including ordered run fences, seeks and persisted key channels. Convert at that boundary, reuse only compatible prefixes and account for encoded buffers separately. A payload-only scan can omit keys. Index, hash and ordering contracts may require distinct encodings.

### 7.3 MVCC Snapshot & Cancellation Safety
- One `OwnedTransaction` owns the query's `Snapshot` across all pipelines, guarded by a RAII `ReadOnlyGuard` so `LIMIT` early stops, runtime errors, or dropped `SqlBatchStream` iterators never leak `oldest_active_read_ts()`.

---

## 8. Unified `MemoryManager`, Shared Columnar Block Format & LSM-Spine (`src/exec/spill/`)

### 8.1 `MemoryManager`
```rust
pub struct MemoryManager {
    limit_bytes: usize,
    spill_trigger_bytes: usize,     // e.g., 75% of limit_bytes
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}
```
- Bound vectors by `target_batch_size` (4,096), `target_batch_bytes` (4 MiB) and available operator workspace. A singleton may exceed a target only if its entire working set fits. Logical size guides chunking. Physical capacity governs admission.
- A transient selection can reference a large parent without compaction. Preserve every owner through the last alias. Admit additional masks, indices, computed buffers, key storage and scratch before allocation. Count shared backing once, including weights, and preserve bufferless anchors. Fresh scan buffers remain bounded under their source contract.
- Reuse immutable admitted Arrow owners for read-only consumers. For independent retention use transactional staging. Transfer eligible exclusive dense input. Right-size sparse input under the existing retained-capacity test (over both 4 KiB and twice logical bytes) and byte-view rules. Pre-admit the overlapping copy peak for shared, pinned or foreign input. On refusal preserve the original input and charges for retry.
- Protect enough workspace to drain an independent unit before accepting spillable state. The spill trigger is advisory. Split, drain or request cooperative worker relief on pressure. Hard refusal permits no allocation against that request. Return `Error::MemoryLimitExceeded` when progress is impossible. Cancellation releases all reservations and temporary files.

### 8.2 Shared Columnar Block & Sorted Run Format (`.run` / `.spine` / `.clog`)
**One shared, checksummed columnar block encoding** powers OLAP spills (`.run`), DBSP `ColumnarSpine` runs (`.spine`), and CDC Z-set frames (`.clog`):

```text
Columnar Data Block (shared across .run, .spine, and .clog):
  - Block Header (24 B): magic ("FDBB"), row_count: u32, col_count: u32,
                  flags: u32 (has_weights | has_keys [reserved for .run / .spine]),
                  payload_len: u32,
                  crc32c: u32  (over [4..20] || payload -- the header's own fields
                                are inside the checksum; only the magic is excluded,
                                being compared directly before the CRC is read)
  - Schema Tags: [DataType u8; col_count] + `nullable` / `has_nulls` column bitsets
                 (self-describing, so blocks stay decodable after DROP TABLE)
  - [Optional] Encoded Sort Keys: packed order-preserving key bytes (src/index/key.rs)
                                  + u32 key offsets  (present in .run / .spine)
  - Payload Columns: Arrow-aligned validity bitmaps (only for columns that have nulls)
                     + typed fixed buffers
                     (or packed Utf8View/BinaryView byte buffers)
  - [Optional] Weights: [i64; row_count]  (present iff has_weights)
```

Sorted run files (`.run` / `.spine`) wrap blocks with a 64B header (`"FDBR"`), schema + sort order descriptor, `Data Block 0..M-1` (with `min_key`/`max_key`), a **Sparse Block Index**, an optional **Blocked Bloom Filter** (for DBSP point/join seeks), and a 16B checksummed footer.
- **Exact key order:** Encoded sort keys use order-preserving primitives with direction and null placement, matching §7.2. Only dense data and format-defined keys enter blocks. Selections, typed hash tables and process-local dictionary IDs stay in memory.
- **Directory layout:**
  - Ephemeral OLAP spills: `<db_dir>/tmp_spill/q_<query_id>_<seq>.run` (deleted on drop, swept on `Database::open`).
  - Durable CDC log: `<db_dir>/cdc/seg_<seg_id>.clog` + `<db_dir>/cdc/manifest.current`.
  - Durable DBSP spines: `<db_dir>/views/v_<view_id>/run_<run_id>.spine` + `manifest.current`.

On read, reuse validated, aligned immutable block buffers as Arrow arrays when layout, endianness and lifetime allow. Keep their reservation with the last alias. Otherwise decode once into owned Arrow buffers. On write, encode directly from the demanded arrays. Avoid copying a temporary dense slice before encoding.

### 8.3 Streaming `MergeCursor`
A reusable $K$-way merging cursor handles a mix of in-memory sorted `ExecBatch` runs and on-disk `.run`/`.spine` readers. Forward a contiguous winning range as an owned Arrow slice when no consolidation or right-sizing is needed. Otherwise gather selected rows once with Arrow interleave. Skip key output for payload-only readers.
- **Raw Sort Mode (`weights = None`):** Emits every row in sorted order (OLAP `ExternalSort`, `Window`, `SortMergeJoin`).
- **Z-Set Consolidate Mode (`weights = Some`):** Combines adjacent equal `(key, payload)` entries with checked wide accumulation, drops net zeros and narrows to `i64` only at logical emission (DBSP compaction and reads).
- Supports `seek(encoded_key)` via Sparse Block Index + Bloom Filter in $O(\log B)$.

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
- **`insert_delta(&mut self, delta: ExecBatch)`:** Sorts `delta` by encoded key in RAM, consolidates duplicates (summing weights, dropping zeros), pushes an immutable L0 run in $O(|\Delta| \log |\Delta|)$, and merges level $i$ into $i + 1$ via `MergeCursor` (Z-Set Consolidate Mode) when fanout or RAM budget is exceeded.
- **`seek_prefix` / `scan_all`:** Checks bloom filters and `[min_key, max_key]` fence keys, streaming consolidated non-zero `ExecBatch`es.
- **O(1) lock-free read snapshots:** Readers clone the immutable `Vec<Arc<SpineRun>>` run list under a brief lock, never blocking commits from appending to L0.

---

## 9. Pure Z-Set Logical CDC Log & Public CDC Interface (`src/cdc/`)

Enabled by default (`CdcConfig::enabled = true`). Provides a **single, Feldera-style pure Z-set change stream** for both external subscribers and the DBSP engine.

### 9.1 Pure Z-Set Data Model
No classical Debezium `Insert`/`Update`/`Delete` envelopes and no `row_ids` column: every base-table mutation is differentiated directly into Z-set weights (`INSERT → +1`, `DELETE → -1`, `UPDATE → (-1, old) + (+1, new)`), and identical tuples within a transaction consolidate before logging (`(+1, v) + (-1, v) = 0`):

```rust
#[derive(Debug, Clone)]
pub struct CdcBatch {
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub entries: Vec<CdcEntry>,
}

#[derive(Debug, Clone)]
pub enum CdcEntry {
    /// Columnar Z-set delta for a base table (or a derived materialized view).
    ZSetDelta {
        table_id: TableId,
        schema_version: u32,
        /// `delta.weights` is always `Some(Int64Array)` with zero nulls and zero 0-weights.
        delta: ExecBatch,
    },
    /// Schema/lifecycle boundary recorded in commit order.
    Ddl(CdcDdlEvent),
}

#[derive(Debug, Clone)]
pub enum CdcDdlEvent {
    CreateTable { table_id: TableId, schema: TableSchema },
    AddColumn   { table_id: TableId, schema_version: u32, column: ColumnDef },
    DropTable   { table_id: TableId },
}
```
- **Schema evolution and buffer reuse.** `AddColumn` is append-only with an immutable default. Reuse unchanged Arrow columns and weights by reference. Map each bound projection explicitly and synthesize only demanded missing columns from their defaults or NULL. Never emit a pruned base-table image to a full-width CDC subscriber.
- **Uniformity across base tables and views:** Materialized view step outputs have the exact same `ExecBatch` (`weights = Some`) Z-set type, allowing downstream subscribers to tail either base tables or materialized views through one interface.

### 9.2 Segmented On-Disk Layout (`<db_dir>/cdc/`)
- **Segment files (`cdc/seg_0000000001.clog`, rotating at `segment_size_bytes`, default 64 MiB):**
  ```text
  ┌─────────────────────────────────────────────────────────────────────┐
  │ Segment Header (32 B): magic ("FDBC"), version=1, seg_id: u64,      │
  │                        first_commit_ts: u64, header_crc32c: u32     │
  ├─────────────────────────────────────────────────────────────────────┤
  │ Frame 0..K-1 (one committed txn per frame, strictly increasing ts): │
  │   - Frame Header (28 B): frame_magic ("CFRM"), crc32c: u32,         │
  │                          commit_ts: u64, txn_id: u64, payload_len   │
  │   - Payload: entry_count + encoded CdcEntry items (reusing §8.2     │
  │              columnar block encoding for ZSetDelta ExecBatches)     │
  ├─────────────────────────────────────────────────────────────────────┤
  │ [Written on segment seal] Sparse Timestamp Index + Footer (24 B):   │
  │   - [(commit_ts: u64, file_offset: u64)] (every ~64 KiB)            │
  │   - Footer: index_offset, min_commit_ts, max_commit_ts,             │
  │             frame_count, magic ("FDBC"), footer_crc32c              │
  └─────────────────────────────────────────────────────────────────────┘
  ```
- **Atomic Manifest (`cdc/manifest.current`):**
  - Written via `manifest.<seq>.tmp` → `fsync` → atomic `rename` → directory `fsync`.
  - Records `{ segments: Vec<CdcSegmentMeta>, flushed_commit_ts: u64, slots: Vec<CdcSlotMeta> }`.
  - Sparse segment footers allow seeking directly to any `from_commit_ts` in $O(\log S + \log B)$.

### 9.3 Two-Log Atomicity with `wal.log` (Zero Split-Brain, Zero Extra Commit `fdatasync`)
`wal.log` remains the **single commit authority**; `cdc/` is a durable, strictly commit-ordered projection of committed transactions:

1. **Commit Path (3-Stage Pipeline in [`src/db.rs`](../src/db.rs)):**
   - **Stage 1 (`commit_assign_lock`):** Reserve monotonic `commit_ts`. When CDC logging is active (`cdc.enabled` or any durable view/slot exists) and the transaction has non-empty consolidated deltas (or DDL), append bounded `WalRecord::LogicalDeltaChunk { txn_id, seq, payload }` frame(s) (chunked at e.g. 4,096 rows) followed by `WalRecord::TxnCommit { txn_id, commit_ts }` into `wal.log`. Release `commit_assign_lock` (under group commit).
   - **Stage 2 (unlocked):** Single group `wal.flush_up_to(commit_lsn)` (`fdatasync`). **Both physical page writes and logical Z-set deltas become durable atomically in ONE fsync.**
   - **Stage 3 (`commit_publish_state`, strict `commit_ts` order):**
     1. Publish `TxnStatus::Committed` in `TxnManager`.
     2. Append the committed `CdcBatch` to `CdcLog` (strictly monotonic `commit_ts`; aborted transactions never enter `cdc/`) and notify waiting `CdcReader`s via `Condvar`.
     3. Publish prepared synchronous view updates (§10.2). Wake async views via the same `CdcLog` `Condvar`.
2. **Database Checkpoint Ordering (`Database::checkpoint()`):**
   1. Flush & `fsync` `CdcLog` up to `latest_commit_ts` and persist `cdc/manifest.current`.
   2. Flush dirty pages to `data.pax` and persist `CatalogPage`.
   3. Write `WalRecord::Checkpoint { ..., cdc_flushed_commit_ts: latest_commit_ts }`, update `MetaPage`, and truncate `wal.log`.
   - **Invariant:** `wal.log` is **never** truncated past `cdc_flushed_commit_ts`, so no committed delta can be lost before reaching `cdc/`.
3. **Crash Recovery (`Database::open()`):**
   1. **Open & sanitize `CdcLog`:** Scan the active tail `.clog` segment, verify CRC32C per frame, truncate any torn trailing bytes after the last complete committed frame → yields `cdc_last_ts`.
   2. **Run physical WAL recovery:** Restores `data.pax` and `TxnManager` to `wal_latest_commit_ts` while collecting `WalRecord::LogicalDeltaChunk` payloads for **committed** transactions with `commit_ts > cdc_last_ts` (aborted/uncommitted chunks are discarded).
   3. **Project missing tail into `CdcLog`:** Write recovered committed transactions `(cdc_last_ts, wal_latest_commit_ts]` into `CdcLog` in strict `commit_ts` order, `fsync`, and update `cdc/manifest.current`.
   4. **Recover DBSP views** (see §10.4).

### 9.4 Public Synchronous CDC Interface
```rust
/// Durable consumer bookmark pinned in `cdc/manifest.current`.
pub struct CdcSlot {
    pub name: String,
    pub acked_commit_ts: u64,
    pub table_filter: Option<Vec<TableId>>,
}

/// Synchronous, zero-tokio cursor streaming committed Z-set deltas.
pub struct CdcReader { /* ... */ }

impl CdcReader {
    /// Non-blocking read of the next committed `CdcBatch`.
    pub fn next_batch(&mut self) -> Result<Option<CdcBatch>>;
    /// Blocking tail wait using `CdcLog`'s `Condvar` (returns `Ok(None)` on timeout or DB close).
    pub fn next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>>;
    /// Current `commit_ts` position of this reader.
    pub fn position(&self) -> u64;
}
```
- **Gap-free Snapshot + Tail Bootstrap:** `db.create_cdc_slot_with_snapshot(name, table_filter) -> Result<(CdcSlot, OwnedTransaction)>` pins the durable slot at `snap_ts = latest_commit_ts()` and returns a consistent read-only `OwnedTransaction` at `snap_ts`. The caller scans initial base-table rows via normal SQL / `PaxMorselSource` (`+1`) and then opens `db.open_cdc_slot(name)` starting at `snap_ts + 1` with zero gaps or duplicates.
- **Lifecycle APIs on `Database`:** `create_cdc_slot`, `open_cdc_reader(from_commit_ts, table_filter)`, `open_cdc_slot(name)`, `ack_cdc_slot(name, commit_ts)`, `drop_cdc_slot(name)`, and `open_view_cdc_reader(view_name)` (for subscribing to a materialized view's live Z-set output stream).

### 9.5 Segment Retention & GC (Decoupled from `VACUUM`)
- `min_pinned_ts = min(all durable CDC slot acked_commit_ts, all durable DBSP view checkpoint_commit_ts)`.
- Any sealed segment with `max_commit_ts <= min_pinned_ts` (and exceeding optional `min_retention_segments`) is unlinked in $O(1)$.
- If total retained `cdc/` bytes exceed `CdcConfig::max_retention_bytes`, oldest segments are evicted and any slot whose `acked_commit_ts` was evicted receives `Error::CdcSlotExpired` on next read (requiring re-bootstrap).
- **OLTP `VACUUM` isolation:** `Database::vacuum` inspects `TxnManager::oldest_active_read_ts()` **only** — lagging views and external CDC consumers never retain dead slots in `data.pax` or secondary indexes.

---

## 10. Composable Out-of-Core DBSP Circuits & Durable Checkpoints (`src/dbsp/`)

### 10.1 Mechanical Lowering from `PlanGraph` → `DbspCircuit`
Walking the optimized `PlanGraph` in topological order constructs a general DAG of incremental operators (`NodeId -> StreamId`), **completely replacing** the legacy hardcoded `DistinctView`/`GroupByView`/`JoinView` implementations (no backward-compat wrappers):

| `PlanGraph` Node | DBSP Circuit Operator | State Storage | Delta Rule |
| :--- | :--- | :--- | :--- |
| `Scan(t)` | Input subscription on `TableId` | None | Receives `CdcEntry::ZSetDelta` (`ExecBatch`, `weights = Some`) |
| `Filter`, `Project` | Shares active-row kernels (§4) with OLAP through the DBSP stateless evaluator | None (stateless) | $\Delta(\sigma(A)) = \sigma(\Delta A)$ |
| `UnionAll` | Concatenate / stream sum | None (stateless) | $\Delta(A + B) = \Delta A + \Delta B$ |
| `Negate` | Negate `weights` array (`-w`) | None (stateless) | $\Delta(-A) = -\Delta A$ |
| `Distinct` | `SpineDistinctOp` | 1 `ColumnarSpine` (key = full row) | Emit `+1` on `old <= 0 && new > 0`; `-1` on `old > 0 && new <= 0` |
| `Join(Inner)` | `SpineBilinearJoinOp` | 2 `ColumnarSpine`s (`I(A)` & `I(B)` keyed by `eq_keys`) | $\Delta A \bowtie \Delta B + I(A)_{t-1} \bowtie \Delta B + \Delta A \bowtie I(B)_{t-1}$ |
| `Join(Left / Semi / Anti)` | `SpineOuterJoinOp` / `SpineSemiJoinOp` | 2 `ColumnarSpine`s + match count per left key | Retracts NULL-padded row when match count goes $0 \to >0$ (and vice versa) |
| `Aggregate` | `SpineGroupByOp` | Group state in a `ColumnarSpine` with §4.2 arithmetic + optional sorted `ColumnarSpine` for retraction-safe `Min`/`Max` | Retracts old group row (`-1`), inserts new group row (`+1`); deletes group when `count == 0` |
| `TopK` / `Window` | `SpineWindowOp` | 1 `ColumnarSpine` ordered by `(PARTITION BY, ORDER BY)` | Recomputes only partitions touched by keys in $\Delta$, diffing old vs. new partition output |
| Shared `NodeId` (`ref_count > 1`) | Multi-consumer stream fan-out | None | Shares admitted immutable dense batches or snapshots until the final reader drops |

A linear chain may carry active rows within one synchronous step. Preserve consolidation before fallible work on cancelling deltas, signed weight alignment and one publication per logical step. Consolidation, shared snapshots, replayable bursts and publication end borrowed lifetimes. Prepare all conversions and reservations before Stage 3.

### 10.2 Maintenance Modes: Synchronous Default, Asynchronous Optional
Every `CREATE MATERIALIZED VIEW` supports a `ViewRefreshMode`:
- **`ViewRefreshMode::Sync` (Default — `CREATE MATERIALIZED VIEW v AS SELECT ...`):**
  - Pre-commit validation (Stage 1): checks `i64` sum overflow headroom before appending `TxnCommit` (or validates against internal `i128` accumulators).
  - Stage 3 publishes prepared state in strict `commit_ts` order before `txn.commit()` returns. `SELECT * FROM v` immediately reflects the committed transaction (**read-your-writes consistency**).
- **`ViewRefreshMode::Async` (Optional — `CREATE MATERIALIZED VIEW v REFRESH ASYNC AS SELECT ...`):**
  - Decouples heavy multi-way join / window view maintenance from OLTP commit latency.
  - A lightweight synchronous background worker tails `CdcReader` from `view.applied_commit_ts + 1` in bounded groups of Arrow batches, sharing immutable buffers where possible, stepping `DbspCircuit` and advancing `view.applied_commit_ts`.
  - Exposes `db.view_applied_commit_ts(name)` and `db.wait_for_view_commit_ts(name, target_ts, timeout)` for callers that need causal read-after-write barriers.
- **Lock-free view reads (both modes):** Querying `SELECT ... FROM my_view` snapshots the output `ColumnarSpine`'s immutable `Vec<Arc<SpineRun>>` (**O(1), lock-free during scan**), so long OLAP queries over a view never block commits or async catch-up.

### 10.3 View Output Z-Set Streaming
Because every `DbspCircuit::step(commit_ts, deltas)` produces an output `ExecBatch` (`weights = Some`), materialized views naturally act as Z-set producers:
- Optional downstream consumers can subscribe via `db.open_view_cdc_reader(view_name)` to receive the exact same `CdcBatch` Z-set stream emitted by the view.
- Views referencing other views (`ViewScan`) either compose directly in a single `DbspCircuit` or cascade cleanly across circuit outputs.

### 10.4 Durable View Definitions, Checkpoints & $O(|\Delta|)$ Log-Based Crash Recovery
1. **Catalog persistence (Format v1):**
   - `CatalogPage` stores `ViewCatalogEntry { view_id, name, sql_definition, refresh_mode, source_table_ids, created_at_commit_ts }`.
   - `CREATE MATERIALIZED VIEW` seeds the circuit from a consistent MVCC snapshot at `seed_ts = latest_commit_ts()` using projected PAX scans (implicit `+1`). Pin history and CDC, stage bounded dense inputs off the DDL gate and bootstrap once for the complete snapshot. Persist only canonical state at `seed_ts`. Revalidate dependencies, close the sync tail or arrange async replay, and register atomically under the gate. Reseeding follows the same contract.
2. **Atomic View Checkpoint (triggered on `Database::checkpoint()`, periodic delta threshold, or `db.checkpoint_view(name)`):**
   - Under a brief snapshot lock at `applied_ts`, flush each operator's in-memory L0/L1 runs to immutable `.spine` files in `<db_dir>/views/v_<view_id>/` and `fsync` them.
   - Write `<db_dir>/views/v_<view_id>/manifest.<applied_ts>.tmp` (`{ view_id, checkpoint_commit_ts: applied_ts, operator_run_ids }`), `fsync`, atomic `rename` to `manifest.current`, `fsync` directory.
   - Delete unreferenced `.spine` files from older manifests and notify `CdcLog` so newly unpinned `.clog` segments can be garbage-collected.
3. **Instant Restart & $O(|\Delta|)$ Log-Based Crash Recovery (`Database::open`):**
   - After `CdcLog` tail projection completes at `wal_latest_commit_ts` (§9.3):
     - Re-parse & lower each persisted `ViewCatalogEntry.sql_definition` into its `DbspCircuit`.
     - Load `manifest.current` (restoring all `ColumnarSpine`s in milliseconds with zero base-table reads).
     - If `checkpoint_commit_ts < wal_latest_commit_ts`:
       - **Sync views:** open a `CdcReader` on `(checkpoint_commit_ts, wal_latest_commit_ts]` and step the circuit in $O(|\Delta|)$ before `Database::open` returns!
       - **Async views:** start their background worker from `checkpoint_commit_ts + 1` (or catch up immediately if configured).
     - If no checkpoint manifest exists yet (e.g., crash before first manifest) or `checkpoint_commit_ts` precedes `CdcLog::min_available_commit_ts()` (e.g., after forced retention eviction): re-seed cleanly from the recovered MVCC snapshot at `wal_latest_commit_ts`.

---

## 11. Configuration, Errors & Observability

### 11.1 `ExecutionConfig` & `CdcConfig` (on `DbConfig`)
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
    /// Target logical bytes per batch (default 4 MiB, minimum 16 KiB).
    pub target_batch_bytes: usize,
    /// PAX leaves scanned per `smo_lock.read()` chunk (default: 64).
    pub cursor_chunk_leaves: usize,
    /// Per-DBSP-Spine in-memory run budget before flushing L2+ to disk (default: 32 MiB).
    pub spine_mem_budget_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct CdcConfig {
    /// Enable the logical Z-set CDC log by default (default: `true`).
    /// Always forced active when any durable materialized view or CDC slot exists.
    pub enabled: bool,
    /// Target size per `.clog` segment before rotation (default: 64 MiB).
    pub segment_size_bytes: usize,
    /// Hard cap on retained `cdc/` disk usage before evicting oldest segments (default: 4 GiB).
    pub max_retention_bytes: usize,
    /// Maximum rows per `WalRecord::LogicalDeltaChunk` frame (default: 4096).
    pub wal_chunk_rows: usize,
    /// If `true`, `fdatasync` each `.clog` append in Stage 3; default `false` because
    /// `wal.log` already guarantees durability until `Database::checkpoint()` fsyncs `cdc/`.
    pub sync_on_append: bool,
}
```

### 11.2 New `Error` Variants (`src/error.rs`)
- `Error::MemoryLimitExceeded { requested: usize, limit: usize }`
- `Error::SpillCorrupt { path: PathBuf, reason: String }`
- `Error::CdcCorrupt { path: PathBuf, offset: u64, reason: String }`
- `Error::CdcSlotExpired { slot: String, requested_ts: u64, min_available_ts: u64 }`
- `Error::ViewNotIncremental(String)` (e.g., unbounded `ORDER BY` without `LIMIT`, `_row_id` reference, or volatile functions)

### 11.3 `EXPLAIN` & Runtime Telemetry
- `EXPLAIN <sql>` — optimized physical pipelines / OLTP fast paths.
- `EXPLAIN LOGICAL <sql>` — normalized & optimized `PlanGraph` DAG with `ColId`s, `ref_counts`, and cardinality estimates.
- `EXPLAIN DBSP <sql>` — lowered `DbspCircuit` topology (`Stateless` vs. `ColumnarSpine`, `Sync` vs. `Async`).
- `ExecutionStats` / `DatabaseStats`: `rows_scanned`, `batches_processed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`, `cdc_segments`, `cdc_bytes_retained`, `cdc_last_commit_ts`, `cdc_min_pinned_ts`.

Track logical and physical rows, selected rows, Arrow kernel dispatches, reused buffers, payload gathers and bytes by reason, leaf overflow reads, typed versus encoded key rows, fallback reasons and peak selection scratch. Collect detailed counters in tests or profiling builds, outside per-row synchronization.

---

## 12. Phased Implementation Plan & Verification Strategy

Check each phase with `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets` and `cargo fmt --all -- --check`. The [review gates](../plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md#part-vi--verification-commands--milestone-sign-off) track existing formatting and lint debt through A6. Require buffer reuse and Arrow kernel evidence for every new execution path.

| Phase | Status | Deliverables | Key Verification & Regression Tests |
| :---: | :---: | :--- | :--- |
| **1. Storage Scan Upgrades** | Done | `PaxRangeCursor`, unlocked `BufferPool::pin_frame` I/O, `FetchHint::BulkScan`, `split_table_morsels`, vectorized extraction & coalescing | `tests/concurrency_tests.rs` (`--release`): concurrent full-table scans + splitting writers |
| **2. `PlanGraph` IR & Stratified Optimizer** | Done | `src/sql/ir/`, HIR extensions (CTEs, set ops, subqueries, windows), `src/sql/opt/` (`Apply` decorrelation, CNF pushdown, `ColId` pruning, DPccp join order) | Pass unit tests + `validate()`, `EXPLAIN LOGICAL`, optimized vs. unoptimized equivalence tests |
| **3. In-Memory Vectorized Push Pipelines** | Done | `ExecBatch`, `VecExpr`, synchronous push-pipeline scheduler, vectorized `Filter`/`Project`/`HashJoin`/`HashAggregate`/`Distinct`/`Sort`/`TopK`/`Window`/`CteSpool`, `execute_stream` | All SQL tests + scalar vs. vectorized differential tests (`-0.0`, `+0.0`, `NaN`, overflow, `NULL`, long `Utf8View`) |
| **4A. Format v1 Cleanup & Logical Z-Set CDC Log** | Implemented | Reset `FORMAT_VERSION = 1`; strip `PaxLeaf::weights[]`, legacy `UpdateInPlace`/`LeafSplit`/`UpdateWeight`, `insert_weighted`/`add_weight`/`_weight`/`diff_zset`; add `WalRecord::LogicalDeltaChunk`, `CatalogData::views`, `src/cdc/` (`CdcLog`, `.clog` segments + sparse index, atomic manifest, `CdcReader`, durable slots, retention GC), Stage 1/3 commit + checkpoint + crash tail projection | New `tests/cdc_tests.rs` + `tests/recovery_tests.rs`: crash before `TxnCommit` (discarded), crash after `TxnCommit` before `cdc/` append (tail-projected cleanly), torn `.clog` tail truncation, `checkpoint()` WAL truncation safety, segment rotation & GC decoupled from `VACUUM`, `AddColumn` replay, gap-free snapshot+tail bootstrap, `pax-inspect verify` on Format v1 |
| **4B. `MemoryManager` & Spill-to-Disk** | Implemented | `MemoryManager`, `SpillManager`, `.run` sorted columnar file format (shared block codec), `MergeCursor`, Grace `HashJoin`, partitioned `HashAggregate`, external `Sort` & `Window`, `CteSpool` spill | Low-memory stress tests (`memory_limit_bytes = 2 MiB` on 50+ MiB joins/skew/agg/sort/window); byte-exact equality vs. RAM; zero leaked `tmp_spill/` files |
| **5. `ColumnarSpine` & Composable DBSP Circuits** | Implemented, under review | `ColumnarSpine` (size-tiered RAM + `.spine` runs, weight-summing compaction, bloom/index seek), `PlanGraph → DbspCircuit` lowering replacing legacy views, `ViewRefreshMode::Sync` (default) + `ViewRefreshMode::Async` (CDC-tailed worker), `open_view_cdc_reader` | DBSP algebraic property tests (`I(D(s)) == s`, `snapshot(t) == circuit(t)` across inserts/updates/deletes/rollbacks); tiny `spine_mem_budget_bytes` out-of-core test; concurrent OLTP commits + view queries; async view lag & barrier tests |
| **Post-5 architecture review** | A1.3 closed | [Vectorization plan](../plans/vectorized_optimizer_dbsp_spine/vectorization_drift_plan.md) before A3, then A3–A6 | Prove Arrow buffer reuse and kernel dispatch, delayed gathers, page release, typed key dispatch, exact semantics and funded spill under contention |
| **6. Durable View Checkpoints & Log-Based Recovery** | Planned | Durable `ViewCatalogEntry` in Format v1 catalog, atomic `views/v_<id>/manifest.current` checkpoints, $O(\lvert\Delta\rvert)$ `CdcReader` catch-up on `Database::open`, CDC GC watermark integration | Crash/reopen tests in `tests/recovery_tests.rs`: checkpoint view → commit more txns → vacuum base table → reopen without view checkpoint → verify exact view state via CDC catch-up with zero base-table scan; torn `.tmp` manifest cleanup; forced-eviction re-seed fallback |
| **7. Recursive SQL, Rolling Time-Window & ASOF Joins** | Planned | Additive layer (§13): `INTERVAL` arithmetic, `RecursiveCte` + semi-naive OLAP & nested DBSP `FixedPointOp`, `(equi_key, ts)` `ColumnarSpine` range/band joins, `ASOF JOIN`, rolling `RANGE BETWEEN` windows, watermark temporal GC | Cyclic/acyclic reachability + retraction tests; rolling band-join & `ASOF JOIN` differential tests; watermark GC bounded-disk/RAM test |

---

## 13. Phase 7 Detail: Recursive SQL, Rolling Time-Window & ASOF Joins (Additive Layer)

Phase 7 builds directly on Phases 1–6 with **no breaking changes** to `PlanGraph`'s acyclic DAG invariants, the push-pipeline traits, the shared `.run`/`.spine`/`.clog` columnar block format, or Phases 1–6's operators.

Recursive feedback, window replay and temporal joins use the same active-row and key contracts. Materialize admitted dense deltas at iteration and state boundaries. Encode seek bounds once per probe range, process matching blocks in vectors and verify RAM, spill and incremental equivalence.

### 13.1 `INTERVAL` Duration Arithmetic
- Extend [`src/sql/expr.rs`](../src/sql/expr.rs) and `VecExpr` with microsecond `Interval` literals (e.g., `INTERVAL '1 hour'`, `INTERVAL '30 seconds'`, `INTERVAL '7 days'`) and checked `Timestamp ± Interval` / `Timestamp - Timestamp` arithmetic (durations lower to checked `i64` microsecond offsets; no new on-disk PAX `DataType`).

### 13.2 Recursive SQL (`WITH RECURSIVE`)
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
  Encapsulating the feedback edge inside `RecursiveCte` keeps the outer `PlanGraph` strictly acyclic.
- **OLAP Execution (Semi-Naive Fixed Point):** Runs `base` → `delta_0`, iterates `step` over `delta` (anti-probing a `seen` `ColumnarSpine` when `distinct == true`) until `delta.is_empty()`.
- **DBSP Materialized Views (`FixedPointOp`):** Wraps the incrementalized `step` sub-circuit in an inner fixed-point loop (DBSP nested fixed-point theorem), handling both insertions and retractions cleanly (including cyclic graphs under `UNION` distinct).

### 13.3 Rolling Time-Window Joins, `ASOF JOIN` & Rolling `RANGE` Windows
- **Additive `PlanGraph` & Optimizer support:** Extract band/range predicates into `Join::range_pred: Option<RangeJoinPred>`, add `JoinKind::Asof`, and `WindowFrame::Range { preceding, following }` on `RelNode::Window`.
- **Additive `ColumnarSpine` / `MergeCursor` operations (no `.spine` format break):**
  - `seek_range(lo_encoded_key, hi_encoded_key)` — range scan skipping out-of-window blocks in $O(\log B)$ via Sparse Block Index fence keys.
  - `seek_le(encoded_key)` — predecessor seek for `ASOF JOIN`.
- **Execution (keying Spines by `(equi_key, ts)`):**
  - **Band Join:** Sorted range-probe in OLAP; bilinear rule with `seek_range` on both Spines in DBSP.
  - **`ASOF JOIN`:** `seek_le((k, l.ts))` in OLAP; right-side inserts range-seek left rows in `[r.ts, next_r_ts)` to emit exact `-1`/`+1` updates in DBSP.
  - **Rolling `RANGE BETWEEN` Windows:** $O(N)$ two-pointer pass in OLAP; `[t - W, t + W]` range-seek diff in DBSP.
- **Temporal State GC (Watermarks / Retention):** `ColumnarSpine::retain_since(min_ts)` drops expired runs/blocks whose `last_key` precedes `min_ts` in $O(1)$.

---

## 14. Hardware Parallelism & Optional Tuning Extensions

1. **Sharded `BufferPool` Page Table (32+ Core Scaling):** Replace the single `Mutex<PoolState>` page-table lookup in [`src/storage/buffer_pool.rs`](../src/storage/buffer_pool.rs) with 64 striped locks.
2. **Parallel Range-Split Final Merge Sort:** Partition sorted `.run` files using $N - 1$ quantile splitters so $N$ workers run `MergeCursor` in parallel during multi-GB `ORDER BY`.
3. **Deep NVMe Prefetching (`fadvise` / Optional `io_uring`):** Issue `posix_fadvise(WILLNEED)` ahead on leaf chunks, `.spine` blocks, and `.clog` segments while keeping the query engine 100% synchronous.
4. **Feature-Gated Arrow Flight SQL (`features = ["flight-sql"]`):** Thin `arrow-flight = "60"` service streaming both `SqlSession::execute_stream()` and `CdcReader` Z-set streams over gRPC via `spawn_blocking`.
5. **PAX metadata decision before format freeze.** Keep the current 56-byte header and page-wide overflow count for the vectorization work. Measure mixed overflow columns and leaf pruning potential. Evaluate per-column overflow bits separately from optional conservative min/max/null summaries. Include all potentially visible versions and added-column defaults. Unknown metadata always requires a scan. Any persisted change needs a distinct format identity, write and recovery maintenance, inspection and reopen tests under the [format policy](../plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md#backward-compatibility-policy).
6. **Cold Analytical Spine Tier:** Freezing old read-only `RowId` ranges below `oldest_active_read_ts()` into compressed immutable `.spine` runs for append-heavy time-series tables while keeping hot mutations in PAX B+ tree leaves.
