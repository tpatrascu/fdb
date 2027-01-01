# `fdb` Glossary

Alphabetical reference of storage, concurrency, execution, SQL optimizer, CDC, and DBSP terms used across `fdb`. Every entry links to the defining source file(s) and the documentation page(s) that cover it in detail.

[A](#a) | [B](#b) | [C](#c) | [D](#d) | [E](#e) | [F](#f) | [G](#g) | [H](#h) | [I](#i) | [J](#j) | [L](#l) | [M](#m) | [O](#o) | [P](#p) | [R](#r) | [S](#s) | [T](#t) | [V](#v) | [W](#w) | [Z](#z)

---

## A

### `AbelianGroup`
Algebraic trait (`zero`, `is_zero`, `add_assign`, `neg`, `add`, `sub`) required by DBSP stream operators such as `Delay`, `Integrate`, and `Differentiate`. In `fdb`, `ZSet<K>` and `IndexedZSet<K, V>` implement `AbelianGroup`, allowing insertions, updates, and retractions to compose associatively and commutatively with exact inverses.
- **Code:** [crates/fdb-query/src/dbsp/zset.rs](../crates/fdb-query/src/dbsp/zset.rs)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md)

### Access path
Optimizer metadata attached to a `RelNode::Scan` during Phase 4a (`extract_access_paths`) that records `_row_id` range bounds (`MirRowIdBounds`) and an optional secondary B+ tree lookup hint (`IndexAccessPath`). Access-path extraction *adds* hints without removing the underlying `pushed_filters`, so physical lowering uses them as an optimization while residual predicates remain enforced for correctness. Exact `_row_id = <const/param>` point lookups take precedence over secondary index selection.
- **Code:** [crates/fdb-query/src/sql/opt/access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) (`extract_access_paths`), [crates/fdb-query/src/sql/ir/mod.rs](../crates/fdb-query/src/sql/ir/mod.rs) (`IndexAccessPath`, `MirRowIdBounds`)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md), [INDEXES.md](INDEXES.md)

### `ArrowPaxBatch`
Result unit returned by low-level PAX table scans (`Transaction::scan_arrow`, `scan_all_arrow`, and `PaxRangeCursor`), pairing a zero-copy Apache Arrow `RecordBatch` projected from a `PaxLeaf` page with its MVCC visibility mask (`VisibilityMask`). Callers can inspect `visible_count()`, materialize only visible rows into a compact `RecordBatch`, or pass batches directly into vectorized Arrow aggregates (`aggregate_i64_batches`, `aggregate_f64_batches`).
- **Code:** [crates/fdb-query/src/exec/mod.rs](../crates/fdb-query/src/exec/mod.rs) (`ArrowPaxBatch`)
- **Docs:** [RUST_API.md](RUST_API.md), [EXECUTION.md](EXECUTION.md)

---

## B

### B+ tree (clustered index)
Primary storage index for every base table, keyed directly by monotonic `u64` `RowId` values. Internal nodes (`BTreeInternal`) route lookups by separator keys to doubly-linked `PaxLeaf` pages covering contiguous half-open `[min_key, max_key)` ranges, while `TableHandle` coordinates concurrent access via `smo_lock` and page latches.
- **Code:** [src/btree/mod.rs](../src/btree/mod.rs) (`TableHandle`, `descend_to_leaf`), [src/page/btree_internal.rs](../src/page/btree_internal.rs) (`BTreeInternalRef`, `BTreeInternalMut`)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Buffer pool
Fixed-capacity in-memory page cache (`BufferPool`, configured via `DbConfig::buffer_pool_pages`, minimum 16 frames) holding 64-byte-aligned `PageBuf` frames backed by `arrow_buffer::Buffer`. Eviction uses clock-sweep for `FetchHint::Oltp` pages and a bounded reuse ring (`cap / 8`, minimum 2 frames) for `FetchHint::BulkScan` sequential scans so analytical scans do not evict hot OLTP pages. Dirty evictions enforce WAL-before-data (`wal.sync_up_to(page.lsn)`) before writing to `DiskManager`.
- **Code:** [src/storage/buffer_pool.rs](../src/storage/buffer_pool.rs) (`BufferPool`, `BufferPoolStats`, `FetchHint`)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [CONFIGURATION.md](CONFIGURATION.md), [OPERATIONS.md](OPERATIONS.md)

### ByteView / `VarSlot`
16-byte, 16-byte-aligned Apache Arrow-native variable-length descriptor (`VarSlot`, bit-for-bit identical to Arrow's 128-bit `StringView` / `BinaryView`) used for `VarChar` and `VarBytes` columns in `PaxLeaf` pages. It implements three storage tiers (`VarKind`): **Inline** (`len <= 12 B`, stored directly inside the 16-byte slot), **Heap** (`12 B < len <= page_size / 8`, stored in the leaf's downward-growing heap with `buf_idx = 0` for zero-copy Arrow scans), and **Overflow** (`len > page_size / 8`, pointing via `buf_idx = u32::MAX` to a chained `OverflowPage`).
- **Code:** [src/page/varlen.rs](../src/page/varlen.rs) (`VarSlot`, `VarKind`, `INLINE_MAX_LEN`, `HEAP_BUF_IDX`, `OVERFLOW_BUF_IDX`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [ARCHITECTURE.md](ARCHITECTURE.md)

---

## C

### `CancelToken`
Cloneable, thread-safe handle that cancels SQL statements. `SqlSession::set_cancel_token()` applies one to every later call of a session. For a single stream, obtain one from `SqlBatchStream::cancel_token()`, or create one up front and pass it to `SqlSession::execute_stream_params_with_token()` so cancellation can also interrupt eager upstream pipeline breakers (such as sorts or hash builds) before the first batch is yielded. Cancellation takes effect at operator and batch boundaries.
- **Code:** [src/sql/executor.rs](../src/sql/executor.rs) (`CancelToken`)
- **Docs:** [RUST_API.md](RUST_API.md), [EXECUTION.md](EXECUTION.md)

### `CatalogPage`
Dedicated metadata page at `PageId::CATALOG` (`PageId(1)`) storing the serialized `CatalogData` for tables (`TableCatalogEntry`), secondary indexes (`IndexCatalogEntry`), and view catalog entries (`ViewCatalogEntry`), plus monotonic ID watermarks (`next_table_id`, `next_index_id`, `next_view_id`). Its header stamps `schema_version = FORMAT_VERSION` and is checked for exact equality on open; all decoded collection counts are validated against remaining bytes before allocation.
- **Code:** [src/page/meta.rs](../src/page/meta.rs) (`CatalogData`, `TableCatalogEntry`, `IndexCatalogEntry`, `ViewCatalogEntry`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [ARCHITECTURE.md](ARCHITECTURE.md)

### CDC slot (`CdcSlot`)
Named consumer bookmark persisted in `cdc/manifest.current`. A checked generation binds its subscription, pending status and acknowledged cut. A `CdcSnapshot` exposes only the selected schemas and visible rows. Use `CdcSlotReader::ack` after durable destination application. A slow slot can expire at the hard retention cap.
- **Code:** [src/cdc/mod.rs](../src/cdc/mod.rs) (`CdcSlot`), [src/cdc/manifest.rs](../src/cdc/manifest.rs), [src/db/mod.rs](../src/db/mod.rs) (`create_cdc_slot`, `create_cdc_slot_with_snapshot`, `open_cdc_slot`, `CdcSlotReader::ack`)
- **Docs:** [CDC.md](CDC.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Checkpoint
Coordinated durability barrier (`Database::checkpoint`, SQL `CHECKPOINT`, or `.checkpoint` in `fdb-sql`) executed under `checkpoint_gate.write()`. It flushes and syncs the CDC log (`cdc.flush_and_sync()`) before persisting the catalog, syncing the WAL, flushing all dirty buffer-pool pages to `data.pax`, writing a `WalRecord::Checkpoint` record, and updating `MetaPage`. When no active transactions or retryable CDC degradation hold back the tail, checkpoint replaces `wal.log` so subsequent recovery starts from the new checkpoint LSN.
- **Code:** [src/db/mod.rs](../src/db/mod.rs) (`Database::checkpoint`), [src/wal/recovery.rs](../src/wal/recovery.rs), [src/wal/record.rs](../src/wal/record.rs) (`WalRecord::Checkpoint`)
- **Docs:** [OPERATIONS.md](OPERATIONS.md), [TRANSACTIONS.md](TRANSACTIONS.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### `ColumnarBlock`
Self-describing, CRC32C-checksummed columnar wire frame (`BLOCK_MAGIC = b"FDBB"`, 24-byte header) used to serialize `ExecBatch` payloads across Layer 2 CDC frames (`wal.log` / `.clog`) and Layer 4B out-of-core spill `.run` files. It embeds column data types and nullability bits so CDC entries stay decodable even after `DROP TABLE`, and uses `FLAG_HAS_WEIGHTS` (bit 0) for signed `i64` Z-set weights and `FLAG_HAS_KEYS` (bit 1) for packed order-preserving sort keys (`EncodedKeys`) in `.run` blocks.
- **Code:** [crates/fdb-query/src/exec/block.rs](../crates/fdb-query/src/exec/block.rs) (`BLOCK_MAGIC`, `FLAG_HAS_WEIGHTS`, `FLAG_HAS_KEYS`, `EncodedKeys`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [CDC.md](CDC.md)

### `commit_ts`
Monotonically increasing `u64` logical commit timestamp assigned during Stage 1 of transaction commit (`commit_assign_lock`) and published in strict order during Stage 3 (`publish_cursor` / `published_commit_ts`). Every MVCC snapshot reads at a fixed `read_ts`, every `PaxLeaf` tracks `max_commit_ts` for its visibility fast path, and the logical CDC log emits committed transactions and DDL events in strict `commit_ts` order.
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnManager`, `TxnStatus::Committed`), [src/db/mod.rs](../src/db/mod.rs)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [CDC.md](CDC.md)

### Consolidation
Algebraic folding of multiple Z-set delta rows with identical tuple values into a single row with their summed `i64` weight (checked against overflow), eliminating any tuple whose net weight reaches `0`. On transaction commit, `consolidate_pending_deltas` pads any `ALTER TABLE ADD COLUMN` defaults, folds identical tuples using `OrdValue` total ordering (`total_cmp` floats and exact `NULL` equality), and drops zero-weight self-cancellations so a no-op insert+delete emits no CDC delta. Streaming k-way consolidation is also implemented by `MergeCursor` in `MergeMode::ZSetConsolidate`.
- **Code:** [src/cdc/mod.rs](../src/cdc/mod.rs) (`consolidate_pending_deltas`), [crates/fdb-query/src/dbsp/zset.rs](../crates/fdb-query/src/dbsp/zset.rs) (`ZSet`), [crates/fdb-query/src/exec/spill/merge/mod.rs](../crates/fdb-query/src/exec/spill/merge/mod.rs) (`MergeMode::ZSetConsolidate`)
- **Docs:** [CDC.md](CDC.md), [DBSP_ZSETS.md](DBSP_ZSETS.md)

### CoW frame
Buffer-pool slot (`Frame`) whose payload is a 64-byte-aligned `PageBuf` wrapping a reference-counted `arrow_buffer::Buffer`. Readers obtain an $O(1)$ wait-free snapshot via `BufferPool::fetch_arrow_snapshot` (briefly latching the frame, cloning the `Buffer`, and releasing the latch). Writers call `PageBuf::with_mut` (`Buffer::into_mutable()`), mutating the page **in place** with zero copies when uniquely owned (`inplace_mutations`) and transparently cloning the buffer only when an active scan still holds a snapshot of that exact page (`cow_clones`).
- **Code:** [src/storage/buffer_pool.rs](../src/storage/buffer_pool.rs) (`Frame`, `BufferPool`, `BufferPoolStats`), [src/page/mod.rs](../src/page/mod.rs) (`PageBuf`)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [OPERATIONS.md](OPERATIONS.md)

---

## D

### Decorrelation
Phase 1 optimizer pass implementing Neumann & Kemper `Apply` subquery unnesting (`decorrelate`), transforming correlated `EXISTS`, `IN`, `NOT IN`, scalar subqueries, and correlated derived tables or CTEs into ordinary relational joins, semi/anti/mark joins, and shared domain spools. Every transient `RelNode::Apply` node must be eliminated before Phase 2 rewrites and physical lowering; `validate(&graph, false)` and physical lowering reject any surviving `Apply` node.
- **Code:** [crates/fdb-query/src/sql/opt/decorrelate.rs](../crates/fdb-query/src/sql/opt/decorrelate.rs) (`decorrelate`), [crates/fdb-query/src/sql/ir/validate.rs](../crates/fdb-query/src/sql/ir/validate.rs)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md), [ARCHITECTURE.md](ARCHITECTURE.md)

### `DbspCircuit`
Composable topological incremental query DAG compiled from any incrementalizable optimizer `PlanGraph` by `lower_plan_graph_to_circuit`. Combines stateless Arrow operators (`Scan`, `ViewScan`, `Filter`, `Project`, `UnionAll`, `Negate`, `Values`, `Empty`) with out-of-core `ColumnarSpine`-backed stateful DBSP operators (`SpineDistinctOp`, `SpineBilinearJoinOp`, `SpineOuterJoinOp`, `SpineSemiJoinOp`, `SpineGroupByOp`, `SpineWindowOp`, `SpineTopKOp`) feeding a canonical `FullRow` output `ColumnarSpine`.
- **Code:** [crates/fdb-query/src/dbsp/circuit/mod.rs](../crates/fdb-query/src/dbsp/circuit/mod.rs) (`DbspCircuit`, `validate_dbsp_plan`, `lower_plan_graph_to_circuit`), [crates/fdb-query/src/dbsp/ops/](../crates/fdb-query/src/dbsp/ops/)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md), [SQL.md](SQL.md)

---

## E

### Edition (of statistics)
A number for the statistics of a table. It goes up when the table has become so different that another plan may be better, for example when it has twice as many rows.
- **Code:** [src/db/statistics.rs](../src/db/statistics.rs) (`TableStatistics`, `StatisticsThread`)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md#column-statistics-eng-6), [OPERATIONS.md](OPERATIONS.md)

### `ExecBatch`
Universal columnar data unit flowing through vectorized push pipelines, spill run files, and CDC delta entries. It wraps an Apache Arrow 60 `RecordBatch` plus `weights: Option<Int64Array>`: `None` represents implicit weight `+1` per row (zero-overhead OLAP path), while `Some(w)` carries non-null signed `i64` DBSP Z-set multiplicities with `w.len() == batch.num_rows()`. Zero-column batches (`ExecBatch::new_zero_column`) preserve row counts for queries such as `SELECT COUNT(*)`.
- **Code:** [crates/fdb-query/src/exec/batch.rs](../crates/fdb-query/src/exec/batch.rs) (`ExecBatch`, `ExecBatchCoalescer`)
- **Docs:** [EXECUTION.md](EXECUTION.md), [RUST_API.md](RUST_API.md)

---

## F

### Fast path
`fdb` has two distinct fast paths in different layers:
1. **SQL OLTP fast paths** ([src/sql/statement_plan.rs](../src/sql/statement_plan.rs)): `PhysicalPlan::PointGet`, `ValuesInsert`, `PointUpdate`, and `PointDelete` bypass the general push-pipeline executor and call `Transaction::get_projected`, `insert`, `update`, or `delete` directly when a query targets an exact `_row_id` or literal `VALUES` insert.
2. **MVCC all-visible hint-bit fast path** ([src/mvcc/txn.rs](../src/mvcc/txn.rs)): in `TxnManager::build_visibility`, when a `PaxLeaf` has `active_delete_count() == 0`, `max_commit_ts() > 0`, `max_commit_ts() <= snap.all_visible_ts`, and `all_occupied_xmin_hinted()`, visibility copies the occupancy bitmap directly in $O(N/64)$ bitwise word operations instead of checking per-slot transaction statuses.
- **Code:** [src/sql/statement_plan.rs](../src/sql/statement_plan.rs) (`PhysicalPlan`), [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnManager::build_visibility`)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md), [TRANSACTIONS.md](TRANSACTIONS.md), [ARCHITECTURE.md](ARCHITECTURE.md)

### First-Updater-Wins
Write-write conflict rule enforced by `fdb`'s Snapshot Isolation MVCC layer. When a transaction attempts to update or delete a row version whose latest version is held by another active transaction or was committed after the caller's `snap.read_ts`, the operation fails immediately with `Error::WriteConflict` (and similarly for concurrent unique-index collisions via `UniqueSlotState::Concurrent`). The application must abort and retry from a fresh snapshot.
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnManager`, `UniqueSlotState`), [crates/fdb-query/src/error.rs](../crates/fdb-query/src/error.rs) (`Error::WriteConflict`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [ERRORS.md](ERRORS.md), [RUST_API.md](RUST_API.md)

### `FreePage` (free list)
Page type (`PageType::Free = 5`) forming a singly-linked on-disk list of reclaimed pages rooted at `MetaPageData::free_list_head` (terminated by `PageId::NONE`). Dropped tables, dropped or failed secondary index builds, empty leaves of tables and indexes, and retired overflow chains push pages onto this list under `DiskManager`, and future page allocations pop from the head before extending `data.pax`.
- **Code:** [src/page/mod.rs](../src/page/mod.rs) (`PageType::Free`, `init_free_page`, `read_free_page_next`), [src/storage/disk.rs](../src/storage/disk.rs) (`DiskManager`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

---

## G

### Grace hash join
Out-of-core hash-join spill strategy implemented by `HashJoinBuildSink` and `HashJoinProbeOp` for all 7 `JoinKind`s (`Inner`, `Left`, `Semi`, `Anti`, `Cross`, `Single`, `Mark`). When the build side crosses `MemoryManager`'s spill pressure threshold, both build and probe inputs are radix-partitioned (`RadixPartitionWriter`) into ephemeral `.run` files using a per-execution seeded `PartitionHasher`, then joined partition-by-partition in memory. Oversized partitions recursively re-partition up to `MAX_GRACE_DEPTH = 4` using `PartitionHasher::next_depth`, falling back gracefully on extreme single-key skew.
- **Code:** [crates/fdb-query/src/exec/pipeline/join/mod.rs](../crates/fdb-query/src/exec/pipeline/join/mod.rs) (`HashJoinBuildSink`, `HashJoinProbeOp`, `MAX_GRACE_DEPTH`), [crates/fdb-query/src/exec/spill/hash_part.rs](../crates/fdb-query/src/exec/spill/hash_part.rs)
- **Docs:** [EXECUTION.md](EXECUTION.md)

### Group commit
Leader-follower WAL durability batching in `WalManager` (configured by `GroupCommitConfig`, enabled by default with `max_delay_us = 0`). Concurrent threads committing with `sync_on_commit = true`, except for replicated commits, append their WAL records to the in-memory append buffer and then share a single leader `write_all` + `fdatasync` call per sync epoch rather than issuing one disk sync per transaction. Setting `max_delay_us > 0` adds an optional leader coalescing window (bounded by `max_batch_size`); setting `enabled = false` serializes `fdatasync` per commit for benchmarking.
- **Code:** [src/wal/manager.rs](../src/wal/manager.rs) (`WalManager`, `GroupCommitConfig`, `WalStats`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [CONFIGURATION.md](CONFIGURATION.md), [OPERATIONS.md](OPERATIONS.md)

---

## H

### Hint bit
Per-slot commit-status cache bits stored in two 16-byte-aligned bitmaps inside every `PaxLeaf` page (`xmin_hint` and `xmax_hint`). When `xmin_hint` is set for an occupied slot, the creator transaction is durably known to be committed without consulting `TxnManager`'s status table; combined with `active_delete_count == 0` and `max_commit_ts <= snap.all_visible_ts`, it unlocks the $O(N/64)$ all-visible fast path. Hint stamps never emit WAL records, but advance the frame's WAL watermark so the referenced `TxnCommit` records are always synced before the page hits disk.
- **Code:** [src/page/pax_leaf.rs](../src/page/pax_leaf.rs) (`PaxLayout`, `PaxLeafRef`, `PaxLeafMut`), [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`HintStampPlan`, `build_visibility`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Hint sweeper
Subcomponent (`HintSweeper`, configured by `HintSweeperConfig`) that lazily stamps `xmin_committed_hint` and `max_commit_ts` onto resident `PaxLeaf` pages through both a background worker thread (default `sweep_interval_ms = 100`, asleep while the database is idle) and non-blocking quiet-read inline stamping during scans. Every stamp holds `checkpoint_gate.try_read()` and uses a latch-only non-blocking page acquisition that skips busy latches and Arrow-snapshot-shared pages so it causes **zero CoW clones**. Cumulative activity is exposed via `HintSweeperStats`, and callers can also run explicit synchronous sweeps (`HintSweepResult`).
- **Code:** [src/mvcc/hint_sweeper.rs](../src/mvcc/hint_sweeper.rs) (`HintSweeper`, `HintSweeperConfig`, `HintSweeperStats`, `HintSweepResult`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [CONFIGURATION.md](CONFIGURATION.md), [OPERATIONS.md](OPERATIONS.md)

### HIR (High-level Intermediate Representation)
Typed semantic AST (`BoundStatement`, `BoundQuery`, `BoundSelect`, `HirExpr`, `BoundExpr`) produced by the SQL binder from `sqlparser::ast::Statement` using `PostgreSqlDialect`. Binding resolves table, column, index, view, and CTE names, performs type promotion and coercion, and enforces relational recursion budgets (`MAX_RELATION_NESTING_DEPTH = 64`, `MAX_SET_OP_BRANCHES = 65`) before lowering queries into `PlanGraph`.
- **Code:** [src/sql/statement/](../src/sql/statement/mod.rs) (`parse_and_bind`, `BoundStatement`), [crates/fdb-query/src/sql/binder/](../crates/fdb-query/src/sql/binder/mod.rs) (`BoundQuery`, `HirExpr`)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md)

### Horizon (GC / reclamation horizon)
Oldest timestamp still needed by any live transaction snapshot or non-transactional `HistoryRead` guard, computed by `TxnManager::oldest_active_read_ts()`. A long-lived transaction or unconsumed `SqlBatchStream` holds it back, so that a checkpoint cannot truncate the log and some DDL has to wait. `VACUUM` (`VacuumLeafPlan`) looks at all these timestamps and reclaims every row version that [none of them sees](TRANSACTIONS.md#which-versions-are-dead). It is completely decoupled from CDC consumer lag.
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnManager::oldest_active_read_ts`, `HistoryRead`, `VacuumLeafPlan`), [src/btree/mod.rs](../src/btree/mod.rs)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [OPERATIONS.md](OPERATIONS.md), [CDC.md](CDC.md)

---

## I

### Ingest stream (`IngestStream`)
A named sequence of numbered Z-set deltas. The number of the last applied batch is stored in the same transaction as its rows, so a batch that is sent again is applied once.
- **Code:** [src/ingest/stream.rs](../src/ingest/stream.rs), [src/ingest/positions.rs](../src/ingest/positions.rs)
- **Docs:** [RUST_API.md](RUST_API.md#applying-each-batch-once-ingeststreamrs)

### Index Nested-Loop Join (INLJ)
Streaming join operator (`IndexNestedLoopJoinOp`) selected when a join can probe a secondary B+ tree index on the inner table using keys from each outer `ExecBatch`. Unlike `HashJoin`, INLJ requires no build-side pipeline breaker and streams matching inner rows via secondary-index lookups followed by MVCC snapshot recheck and residual predicate evaluation.
- **Code:** [src/exec/storage/inlj.rs](../src/exec/storage/inlj.rs) (`IndexNestedLoopJoinOp`), [crates/fdb-query/src/sql/planner.rs](../crates/fdb-query/src/sql/planner.rs)
- **Docs:** [INDEXES.md](INDEXES.md), [EXECUTION.md](EXECUTION.md), [SQL_INTERNALS.md](SQL_INTERNALS.md)

---

## L

### Latch coupling (optimistic)
Tree-concurrency protocol used by both clustered (`src/btree/mod.rs`) and secondary (`src/index/mod.rs`) B+ trees. Reads and non-splitting writes take `smo_lock.read()` and acquire short per-page `RwLock` latches during descent, enabling concurrent access across distinct leaves; structural modifications (splits, compactions, page collection) take `smo_lock.write()`, eliminating latch-crabbing deadlocks. A strict global lock order (`checkpoint_gate` → `index_maintenance_lock` → `unique_lock` → `TableHandle::smo_lock` → `IndexHandle::smo_lock` → page latches) keeps all paths acyclic.
- **Code:** [src/btree/mod.rs](../src/btree/mod.rs), [src/index/mod.rs](../src/index/mod.rs)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [INDEXES.md](INDEXES.md)

### `LogicalDeltaChunk` / `LogicalDdl`
WAL record variants (`WalRecordType::LogicalDeltaChunk = 14`, `WalRecordType::LogicalDdl = 15`) that make the optional logical Z-set CDC log crash-atomic with `wal.log`. When CDC recording is active, per-table Z-set deltas are chunked by both `CdcConfig::wal_chunk_rows` (default 4096) and `CdcConfig::wal_chunk_bytes` (default 8 MiB, minimum 64 KiB) and logged atomically ahead of `TxnCommit`; DDL events (`CreateTable`, `AddColumn`, `DropTable`) are logged as `LogicalDdl` on the same `commit_ts` timeline so crash recovery can project any missing tail into `<db_dir>/cdc/`.
- **Code:** [src/wal/record.rs](../src/wal/record.rs) (`WalRecord`, `WalRecordType`), [src/cdc/mod.rs](../src/cdc/mod.rs) (`CdcConfig`)
- **Docs:** [CDC.md](CDC.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### LSN (`Lsn`)
Monotonically increasing `u64` Write-Ahead Log Sequence Number (`Lsn(0)` is `Lsn::ZERO`) assigned sequentially by `WalManager` to every WAL frame. Every disk page stores the LSN of the last modification applied to it in `PageHeader::lsn`, enforcing WAL-before-data on buffer-pool eviction and guiding idempotent Redo during crash recovery.
- **Code:** [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) (`Lsn`), [src/wal/manager.rs](../src/wal/manager.rs) (`WalManager`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [TRANSACTIONS.md](TRANSACTIONS.md)

---

## M

### Manifest (`manifest.current`)
CRC32C-checksummed CDC metadata file (`MANIFEST_MAGIC = b"FDSM"`, `MANIFEST_FORMAT_VERSION = 1`) stored in `<db_dir>/cdc/manifest.current`. It tracks `seq`, `next_seg_id`, `flushed_commit_ts`, `min_available_commit_ts`, the `all_tables_complete_from` / `all_tables_min_available` and per-table `table_complete_from` / `table_min_available` coverage floors, the ordered list of `CdcSegmentMeta` records (with wall-clock bounds and per-table byte maps), and all durable `CdcSlot` bookmarks. Updates write to `manifest.<seq>.tmp`, call `sync_all`, atomically `rename`, and `fsync` the directory; on recovery, a missing or corrupt `manifest.current` adopts a verified `.tmp` file or rebuilds state by scanning `.clog` segments.
- **Code:** [src/cdc/manifest.rs](../src/cdc/manifest.rs) (`CdcManifest`, `MANIFEST_MAGIC`, `MANIFEST_FORMAT_VERSION`)
- **Docs:** [CDC.md](CDC.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Materialized view (`MaterializedView`)
Unified live incremental view backed by a composable `DbspCircuit` and out-of-core size-tiered `ColumnarSpine`s. Supports `ViewRefreshMode::Sync` (updated inline in strict `commit_ts` order at Stage 3, including cascading `Sync -> Sync` views) and `ViewRefreshMode::Async` (maintained by a background worker tailing `CdcReader` and pins its position in the `CdcLog`), lock-free streaming SQL queries via `SpineScanSource`, and view delta streaming via `open_view_cdc_reader`. Created via `Database::create_materialized_view` or SQL `CREATE MATERIALIZED VIEW ... [REFRESH SYNC | ASYNC] AS <query>`. The catalog stores its definition, and checkpoints in `views/` store its state, so it survives restarts.
- **Code:** [src/dbsp/view.rs](../src/dbsp/view.rs) (`MaterializedView`, `ViewRegistry`), [crates/fdb-query/src/dbsp/circuit/mod.rs](../crates/fdb-query/src/dbsp/circuit/mod.rs) (`DbspCircuit`), [crates/fdb-query/src/exec/spill/spine/mod.rs](../crates/fdb-query/src/exec/spill/spine/mod.rs) (`ColumnarSpine`), [src/sql/views.rs](../src/sql/views.rs), [src/page/meta.rs](../src/page/meta.rs) (`ViewCatalogEntry`, `ViewRefreshMode`)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md), [SQL.md](SQL.md)

### `MemoryManager` / `MemoryReservation`
Lock-free database-wide execution memory budget tracker (`MemoryManager`, default `512 MiB` via `ExecutionConfig::memory_limit_bytes`) and RAII accounting guard (`MemoryReservation`). Every pipeline breaker and spill buffer reserves bytes before growing; crossing `spill_trigger_bytes` (default `75%` of limit) returns `MemoryPressure::ShouldSpill` to trigger spilling, while exceeding `limit_bytes` fails cleanly with `Error::MemoryLimitExceeded`. Per-query peaks are tracked separately in `QueryMemoryAccount`.
- **Code:** [crates/fdb-query/src/exec/spill/memory.rs](../crates/fdb-query/src/exec/spill/memory.rs) (`MemoryManager`, `MemoryReservation`, `MemoryPressure`, `QueryMemoryAccount`)
- **Docs:** [EXECUTION.md](EXECUTION.md), [CONFIGURATION.md](CONFIGURATION.md)

### `MergeCursor`
Reusable streaming k-way heap merge over any mix of in-memory sorted `ExecBatch` runs and on-disk `.run` files (`MergeRunSource`). Supports `MergeMode::RawSort` for OLAP external merge sort, window sorting, and bounded `TopK`, and `MergeMode::ZSetConsolidate` for summing adjacent equal-key `i64` weights and dropping net-zero rows; also provides $O(\log B)$ `seek` via sparse block indexes and multi-pass fan-in reduction (`reduce_sorted_runs`).
- **Code:** [crates/fdb-query/src/exec/spill/merge/mod.rs](../crates/fdb-query/src/exec/spill/merge/mod.rs) (`MergeCursor`, `MergeMode`, `MergeRunSource`, `reduce_sorted_runs`)
- **Docs:** [EXECUTION.md](EXECUTION.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### `MetaPage`
Bootstrap page at `PageId::META` (`PageId(0)`) storing file identity (`FILE_MAGIC = b"PAXDB004"`), `FORMAT_VERSION = 1`, `page_size`, `next_page_id`, `free_list_head`, `free_pages`, `checkpoint_lsn`, `cdc_flushed_commit_ts`, and catalog page pointer. `Database::open` validates `FILE_MAGIC` (rejecting older ones such as `PAXDB003` with `Error::UnsupportedFileFormat`) and `FORMAT_VERSION` (rejecting mismatches with `Error::UnsupportedFormatVersion`) before reading or truncating `wal.log`.
- **Code:** [src/page/meta.rs](../src/page/meta.rs) (`MetaPageData`, `FILE_MAGIC`, `FORMAT_VERSION`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [OPERATIONS.md](OPERATIONS.md)

### Morsel (`TableMorselPlan`)
Disjoint, contiguous half-open `Range<RowId>` work partition scheduled across worker threads in `fdb`'s morsel-driven push pipelines. `TableMorselPlan` partitions a table's `RowId` range using internal B+ tree separator keys (also returning lightweight `est_leaf_count`, `est_row_count`, and `tree_height` estimates without leaf I/O for trees of height $\ge 2$), allowing `PaxMorselSource` and the pipeline scheduler to fan out across `ExecThreadPool` workers with no async runtime.
- **Code:** [src/btree/mod.rs](../src/btree/mod.rs) (`TableMorselPlan`), [src/exec/storage/scan.rs](../src/exec/storage/scan.rs) (`PaxMorselSource`), [crates/fdb-query/src/exec/pipeline/scheduler/mod.rs](../crates/fdb-query/src/exec/pipeline/scheduler/mod.rs)
- **Docs:** [EXECUTION.md](EXECUTION.md), [ARCHITECTURE.md](ARCHITECTURE.md)

### MVCC (Multi-Version Concurrency Control)
Append-only in-page versioning scheme providing Snapshot Isolation without read locks. Every `PaxLeaf` slot stores `xmin` (creating `TxnId`) and `xmax` (deleting/superseding `TxnId`, or `TxnId::NONE` when live); updates mark the old version's `xmax` and append a new version with the same `RowId`, while readers filter slots against their `Snapshot` via `TxnManager::build_visibility`.
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnManager`, `Snapshot`, `VisibilityMask`), [src/page/pax_leaf.rs](../src/page/pax_leaf.rs)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [ARCHITECTURE.md](ARCHITECTURE.md)

---

## O

### `OrdValue`
Total-ordering wrapper around `Value` (`RowTuple = Vec<OrdValue>`) that orders floating-point values via IEEE-754 `f32::total_cmp` / `f64::total_cmp` and hashes them bit-for-bit, distinguishing `-0.0` from `+0.0` and `-NaN` from `+NaN` and placing `NULL` at a fixed deterministic tag. Used as the key type in `ZSet`, `IndexedZSet`, `consolidate_pending_deltas`, and `SpineGroupByOp` so rows with floats or `NULL`s behave deterministically in maps, sets, and spines.
- **Code:** [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) (`OrdValue`, `RowTuple`, `values_to_tuple`)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md), [INDEXES.md](INDEXES.md)

### Overflow page (`OverflowPage`)
Page type (`PageType::Overflow = 3`) storing variable-length `VarChar` or `VarBytes` payloads larger than `page_size / 8` bytes, and the longest ones of a row that would keep more than a quarter of a page in its leaf, as a singly-linked chain of pages. Each overflow page carries an 8-byte header (`next_page: u32`, `data_len: u32`) after the 32-byte common `PageHeader`, referenced from a `PaxLeaf` `VarSlot` with `buf_idx = OVERFLOW_BUF_IDX` (`u32::MAX`) and `offset = first_overflow_page_id`. Compaction retires abandoned overflow chains atomically inside `WalRecord::LeafCompaction`.
- **Code:** [src/page/varlen.rs](../src/page/varlen.rs) (`OVERFLOW_BUF_IDX`, `OVERFLOW_HEADER_SIZE`, `read_overflow_page`, `write_overflow_page`), [src/wal/record.rs](../src/wal/record.rs) (`WalRecord::LeafCompaction`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [ARCHITECTURE.md](ARCHITECTURE.md)

---

## P

### PAX (Partition Attributes Across)
Hybrid page layout that groups a horizontal slice of rows (a contiguous `RowId` range) onto one B+ tree leaf page while vertically partitioning columns inside that page into 16-byte-aligned contiguous arrays. PAX combines OLTP point-write locality (updating one row touches a single page) with OLAP scan efficiency (projected scans slice only the requested column arrays directly into Apache Arrow buffers without touching unused columns).
- **Code:** [src/page/pax_leaf.rs](../src/page/pax_leaf.rs) (`PaxLayout`, `PaxLeafRef`, `PaxLeafMut`)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### `PaxLeaf` (`PaxLeafRef` / `PaxLeafMut`)
Read-only (`PaxLeafRef`) and mutable (`PaxLeafMut`) zero-copy views over a `PageType::PaxLeaf` (`2`) page buffer. Each leaf contains a 56-byte leaf header, the `xmin_hint` bitmap, an 8-byte-per-column directory (`ColumnDirEntry`), further 16-byte-aligned bitmaps (`occupancy`, `xmax_hint`, and per-nullable-column Arrow validity bitmaps), 16-byte-aligned `row_ids`/`xmin`/`xmax` and typed user column arrays (1-bit packed `Bool`, fixed scalars, 16B `VarSlot`s), and a downward-growing variable-length heap. `PaxLeaf` pages carry **no** Z-set weight column.
- **Code:** [src/page/pax_leaf.rs](../src/page/pax_leaf.rs) (`PaxLeafRef`, `PaxLeafMut`, `ColumnDirEntry`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [ARCHITECTURE.md](ARCHITECTURE.md)

### `PaxRangeCursor`
Streaming low-level scan iterator (`Transaction::pax_cursor`) over a `RowId` range on a single table. It snapshots leaves in chunks (`PaxScanConfig::cursor_chunk_leaves`, default 64) under brief `smo_lock.read()` acquisitions, validates sibling pointers in $O(1)$ using `TableHandle::smo_epoch`, and yields zero-copy `ArrowPaxBatch`es one at a time while borrowing its transaction.
- **Code:** [src/exec/cursor.rs](../src/exec/cursor.rs) (`PaxRangeCursor`), [crates/fdb-query/src/exec/mod.rs](../crates/fdb-query/src/exec/mod.rs) (`PaxScanConfig`, `DEFAULT_CURSOR_CHUNK_LEAVES`)
- **Docs:** [RUST_API.md](RUST_API.md), [EXECUTION.md](EXECUTION.md)

### Pipeline breaker
Stateful sink operator (`PipelineSink`) that must consume all input `ExecBatch`es from a pipeline stage before downstream consumers can read its materialized result. In `fdb`, every pipeline breaker—`HashJoinBuildSink`, `NestedLoopJoinBuildSink`, `HashAggregateSink`, `DistinctSink`, `SortSink`, `TopKSink`, `WindowSink`, and `CteSpoolSink`—merges per-worker `LocalState` via `combine` and can spill to disk under `MemoryManager` pressure. Upstream breaker stages execute sequentially and drop their working state before the next stage builds.
- **Code:** [crates/fdb-query/src/exec/pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs) (`PipelineSink`), [crates/fdb-query/src/exec/pipeline/plan.rs](../crates/fdb-query/src/exec/pipeline/plan.rs) (`PipelineStageDesc`, `SinkDesc`)
- **Docs:** [EXECUTION.md](EXECUTION.md)

### `PipelinePlan`
Executable DAG of morsel-driven push-pipeline stages lowered from an optimized `PlanGraph` by the SQL planner. It consists of zero or more upstream breaker stages (`PipelineStageDesc`) feeding shared `SpoolBuffer`s or join build states, followed by a final stage (`StreamingStageDesc`) that can either be collected (`execute_pipeline_plan`) or streamed lazily batch-by-batch (`open_pipeline_plan_stream` / `SqlBatchStream`).
- **Code:** [crates/fdb-query/src/exec/pipeline/plan.rs](../crates/fdb-query/src/exec/pipeline/plan.rs) (`PipelinePlan`, `PipelineStageDesc`, `StreamingStageDesc`), [crates/fdb-query/src/sql/planner.rs](../crates/fdb-query/src/sql/planner.rs)
- **Docs:** [EXECUTION.md](EXECUTION.md), [SQL_INTERNALS.md](SQL_INTERNALS.md)

### `PlanGraph`
Arena-based logical DAG intermediate representation (`Vec<RelNode>` indexed by `NodeId`, with globally unique SSA-style `ColId`s and `ColInfo` metadata) produced by lowering a `BoundQuery`. All four phases of the deterministic stratified optimizer (decorrelation, fixed-point rewrites, DPccp/greedy join ordering, and access-path extraction) transform `PlanGraph` in place, and `PlanGraph::explain_logical` renders it for `EXPLAIN LOGICAL`.
- **Code:** [crates/fdb-query/src/sql/ir/mod.rs](../crates/fdb-query/src/sql/ir/mod.rs) (`PlanGraph`, `RelNode`, `NodeId`, `ColId`, `MirExpr`), [crates/fdb-query/src/sql/ir/validate.rs](../crates/fdb-query/src/sql/ir/validate.rs), [crates/fdb-query/src/sql/opt/mod.rs](../crates/fdb-query/src/sql/opt/mod.rs)
- **Docs:** [SQL_INTERNALS.md](SQL_INTERNALS.md)

---

## R

### Radix partitioning
Hash-based out-of-core partitioning (`RadixPartitionWriter`, `PartitionHasher`) shared by Grace `HashJoin`, partitioned `HashAggregate`, and partitioned `Distinct`. `choose_partition_count` selects a power-of-two fan-out (`8`, `16`, `32`, or `64` based on budget), hashes canonical key bytes with a per-execution randomized `RandomState` seed to resist hash-collision attacks, and lazily creates `.run` files only for non-empty partitions.
- **Code:** [crates/fdb-query/src/exec/spill/hash_part.rs](../crates/fdb-query/src/exec/spill/hash_part.rs) (`PartitionHasher`, `RadixPartitionWriter`), [crates/fdb-query/src/exec/spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs) (`choose_partition_count`)
- **Docs:** [EXECUTION.md](EXECUTION.md)

### `ReadOnlyGuard`
RAII wrapper around an autocommit read-only `OwnedTransaction` used by streaming SQL queries (`SqlBatchStream`). It guarantees `OwnedTransaction::finish_readonly()` runs on normal completion, error, cancellation, or early drop so a forgotten stream cannot permanently pin `TxnManager::oldest_active_read_ts()`, keep old row versions and block `DROP TABLE`.
- **Code:** [src/sql/executor.rs](../src/sql/executor.rs) (`ReadOnlyGuard`)
- **Docs:** [RUST_API.md](RUST_API.md), [EXECUTION.md](EXECUTION.md)

### `RowId`
Stable, monotonically allocated `u64` primary clustered key (`RowId(pub u64)`) assigned to every row inserted into a table (`TableHandle::next_row_id`). Exposed in SQL as the virtual `_row_id` column, `RowId` orders every table's clustered B+ tree and is appended to every secondary-index key (`(indexed_cols || RowId)`) so secondary index entries remain immune to PAX leaf compactions and splits.
- **Code:** [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) (`RowId`), [src/btree/mod.rs](../src/btree/mod.rs)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [SQL.md](SQL.md), [INDEXES.md](INDEXES.md)

### Run file (`.run`)
Ephemeral columnar spill file (`RUN_MAGIC = b"FDBR"`, `RUN_VERSION = 1`) written sequentially without `fsync` by `RunFileWriter` and read lock-free via positional `pread` by `RunFileReader`. Its layout comprises a 64-byte CRC32C-checked header, schema/sort descriptor, zero or more `ColumnarBlock` (`"FDBB"`) frames, a CRC32C-checked sparse block index (`BlockIndexEntry`) for $O(\log B)$ seeks, an optional cache-line-aligned `BlockedBloomFilter`, and a 16-byte footer. Files are named `q_<query_id>_<seq>.run` and automatically unlinked when their last `SpillFile` handle drops.
- **Code:** [crates/fdb-query/src/exec/spill/run_file/mod.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs) (`RunFileWriter`, `RunFileReader`, `RUN_MAGIC`, `RUN_VERSION`, `BlockIndexEntry`, `BlockedBloomFilter`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [EXECUTION.md](EXECUTION.md)

---

## S

### Schema evolution (`schema_version`)
Lazy, non-rewriting `ALTER TABLE ADD COLUMN` mechanism tracked by `TableSchema::version` (`u32`) and stamped onto every `PaxLeaf` page header (`PageHeader::schema_version`). Newly initialized leaves store the added columns directly, while older leaves with a lower `schema_version` are read seamlessly by padding missing trailing columns with their column default (or `NULL`); `PlannedStatement::schema_stamps` invalidates cached SQL plans whenever a referenced table's version changes.
- **Code:** [src/page/pax_leaf.rs](../src/page/pax_leaf.rs), [src/db/mod.rs](../src/db/mod.rs) (`Database::alter_table_add_column`), [src/sql/statement_plan.rs](../src/sql/statement_plan.rs) (`PlannedStatement`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [SQL.md](SQL.md)

### Secondary index
Auxiliary B+ tree (`IndexHandle`, `IndexDef`, `IndexId`) stored in `data.pax` using `IndexInternal` (`PageType::IndexInternal = 6`) and `IndexLeaf` (`PageType::IndexLeaf = 7`) pages. Entries encode `(indexed_cols || RowId)` in order-preserving byte format (including IEEE-754 `total_cmp` floats and composite keys) without storing MVCC timestamps; index lookups therefore return candidate `RowId`s that are rechecked against the base `PaxLeaf` under the caller's MVCC snapshot.
- **Code:** [src/index/mod.rs](../src/index/mod.rs) (`IndexHandle`), [crates/fdb-query/src/index/key.rs](../crates/fdb-query/src/index/key.rs), [src/page/index_page.rs](../src/page/index_page.rs)
- **Docs:** [INDEXES.md](INDEXES.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Segment (`.clog`)
Append-only, CRC32C-checksummed CDC log file (`SEGMENT_MAGIC = b"FDBC"`, `SEGMENT_VERSION = 1`) stored under `<db_dir>/cdc/seg_<16-digit-id>.clog`. Each frame (`FRAME_MAGIC = b"CFRM"`) carries one committed transaction or DDL event in strict `commit_ts` order (capped at `MAX_FRAME_PAYLOAD_LEN = 256 MiB`). When the active segment reaches `CdcConfig::segment_size_bytes` (default 64 MiB), it is sealed with a sparse timestamp index (`INDEX_MAGIC = b"CIDX"`, sampled roughly every 64 KiB) and a 36-byte footer for $O(\log B)$ seeks and independent retention GC.
- **Code:** [src/cdc/segment.rs](../src/cdc/segment.rs) (`SEGMENT_MAGIC`, `SEGMENT_VERSION`, `FRAME_MAGIC`, `INDEX_MAGIC`, `SegmentReader`, `MAX_FRAME_PAYLOAD_LEN`)
- **Docs:** [CDC.md](CDC.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### SMO (Structure Modification Operation)
Any B+ tree mutation that alters page structure, sibling links, or parent routing—specifically `PaxLeaf` compaction, leaf splits, internal-node splits, unlinking of empty leaves, and secondary-index splits or page collection. SMOs run under `TableHandle::smo_lock.write()` (or `IndexHandle::smo_lock.write()`), increment `TableHandle::smo_epoch` so chunked `PaxRangeCursor`s detect structural changes in $O(1)$, and log atomic `WalRecord::LeafCompaction`, `TreeSplit`, `TreeUnlink`, `IndexTreeSplit`, or `IndexTreeUnlink` records.
- **Code:** [src/btree/mod.rs](../src/btree/mod.rs) (`TableHandle::smo_lock`, `smo_epoch`), [src/index/mod.rs](../src/index/mod.rs) (`IndexHandle::smo_lock`)
- **Docs:** [ARCHITECTURE.md](ARCHITECTURE.md), [INDEXES.md](INDEXES.md)

### Snapshot
Point-in-time MVCC visibility view (`Snapshot`) acquired at transaction start (`Database::begin_txn` / `begin_owned_txn`), recording `own_txn_id`, `read_ts`, `all_visible_ts`, and the set of concurrently `active_txns`. A transaction sees its own uncommitted writes plus all transactions committed at or before `read_ts` that were not active when the snapshot was taken, preventing dirty reads and non-repeatable reads. While a snapshot remains open it holds back `oldest_active_read_ts()`.
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`Snapshot`, `TxnManager`), [src/db/mod.rs](../src/db/mod.rs) (`Transaction`, `OwnedTransaction`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [RUST_API.md](RUST_API.md)

### Spill (`SpillManager`)
Out-of-core temporary file manager (`SpillManager`) that creates, tracks, and cleans up ephemeral `.run` files when pipeline breakers exceed `MemoryManager`'s spill trigger. By default it operates in `<db_dir>/tmp_spill`; when `ExecutionConfig::spill_dir` is set, it isolates each database in a private `fdb-spill-<hash>` child locked by `.fdb-spill.lock` (`0700` dirs / `0600` files on Unix) and sweeps orphaned runs only after acquiring that lock on open.
- **Code:** [crates/fdb-query/src/exec/spill/manager.rs](../crates/fdb-query/src/exec/spill/manager.rs) (`SpillManager`, `SpillFile`, `sweep_orphan_spill_files`), [crates/fdb-query/src/exec/spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs)
- **Docs:** [EXECUTION.md](EXECUTION.md), [CONFIGURATION.md](CONFIGURATION.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

### Spine (`.spine`)
A `ColumnarSpine` maintains sorted, weighted runs for DBSP operators and live view output. Runs spill to ephemeral `.spine` files and compact across levels. They share the checksummed FDBR v1 descriptor with `.run` files. A snapshot retains the runs it reads until its last owner releases them.
- **Code:** [crates/fdb-query/src/exec/mod.rs](../crates/fdb-query/src/exec/mod.rs) (`DEFAULT_SPINE_MEM_BUDGET_BYTES`, `ExecutionConfig::spine_mem_budget_bytes`, `ExecutionStats::spine_compactions`), [crates/fdb-query/src/exec/spill/run_file/mod.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs), [crates/fdb-query/src/exec/spill/merge/mod.rs](../crates/fdb-query/src/exec/spill/merge/mod.rs)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [CONFIGURATION.md](CONFIGURATION.md)

### Spool (`SpoolBuffer`)
Immutable-once-finalized intermediate batch buffer shared between a breaker sink (`CteSpoolSink`, `SortSink`, `TopKSink`, `HashAggregateSink`, `DistinctSink`, or `WindowSink`) and one or more downstream `SpoolSource` consumers (such as multi-reference CTEs or decorrelation domains). When within budget, a `SpoolBuffer` stays in RAM (`SealedSpool::InMemory`) for $O(1)$ `Arc` batch sharing; under memory pressure it spills transparently to sequential `.run` files (`SealedSpool::SpilledRuns`) or streams lazily through a `MergeCursor` (`SealedSpool::SortedMerge`).
- **Code:** [crates/fdb-query/src/exec/pipeline/spool.rs](../crates/fdb-query/src/exec/pipeline/spool.rs) (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`)
- **Docs:** [EXECUTION.md](EXECUTION.md)

### Sync epoch
Single leader-driven `write_all` + `fdatasync` cycle executed by `WalManager`'s group-commit coordinator (`SyncCoord`). All committing threads whose frames are drained into that epoch share one durable disk sync; `WalStats` tracks `sync_epochs`, `synced_commits`, `max_commits_per_sync`, `piggybacked_waiters`, `fast_path_syncs`, and `sync_epoch_errors`.
- **Code:** [src/wal/manager.rs](../src/wal/manager.rs) (`WalManager`, `WalStats`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [OPERATIONS.md](OPERATIONS.md)

---

## T

### `TxnId`
Monotonically allocated `u64` transaction identifier (`TxnId(0)` is `TxnId::NONE`, denoting no transaction or system-generated metadata records). Stored in every `PaxLeaf` slot's `xmin` and `xmax` arrays and in every WAL frame header, and mapped by `TxnManager` to `TxnStatus::{Active, Committed { commit_ts, commit_lsn }, Settled, Aborted}`.
- **Code:** [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) (`TxnId`), [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`TxnStatus`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md)

---

## V

### Vacuum (`VacuumStats`)
Table maintenance pass (`Database::vacuum`, `Database::vacuum_all`, or SQL `VACUUM [<table>]`) that scans a table's `PaxLeaf` pages to reclaim dead MVCC slots whose creator aborted or which [no reader sees](TRANSACTIONS.md#which-versions-are-dead), clears aborted `xmax` markers, compacts fragmented leaf heaps and frees abandoned overflow chains, stamps `xmin_committed_hint` bits, frees empty leaves, and prunes stale secondary-index entries under `index_maintenance_lock.write()`, with the index leaves that get empty. It works in small batches, and `Database::vacuum_step` lets the host decide when to go on. Reports work done in `VacuumStats`.
- **Code:** [src/btree/mod.rs](../src/btree/mod.rs) (`VacuumStats`), [src/db/checkpoint.rs](../src/db/checkpoint.rs) (`Database::vacuum`, `Database::vacuum_step`, `Database::vacuum_all`), [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`VacuumLeafPlan`)
- **Docs:** [OPERATIONS.md](OPERATIONS.md), [TRANSACTIONS.md](TRANSACTIONS.md)

### `VarSlot`
See [ByteView / `VarSlot`](#byteview--varslot).

### `VisibilityMask`
Per-`PaxLeaf` MVCC visibility result produced by `TxnManager::build_visibility` for a given `Snapshot`. It carries a compact `selection: Vec<u16>` of visible slot indices, an Apache Arrow `BooleanArray` (`arrow_mask`) ready for `arrow_select::filter`, a raw packed LSB-first `u64` bitmap, and flags recording whether the $O(N/64)$ fast path fired (`used_fast_path`) or whether quiet-read hint stamping is worthwhile (`has_unhinted_committed`).
- **Code:** [src/mvcc/txn.rs](../src/mvcc/txn.rs) (`VisibilityMask`, `TxnManager::build_visibility`)
- **Docs:** [TRANSACTIONS.md](TRANSACTIONS.md), [EXECUTION.md](EXECUTION.md)

---

## W

### WAL (Write-Ahead Log)
Append-only, CRC32C-framed recovery log at `<db_dir>/wal.log` (`WAL_MAGIC = 0x5741_4C32` / `"WAL2"`, 18 `WalRecordType` variants `1..=18`). Physical/physiological page modifications, structural splits, `LogicalDeltaChunk`s, `LogicalDdl` events, and `TxnCommit`/`TxnAbort`/`Checkpoint` markers are written before modified pages reach disk; on open after an unclean shutdown, `recover` executes ARIES-inspired **Analysis → Redo → Undo**, truncating any torn tail and projecting uncommitted CDC tails into `<db_dir>/cdc/`.
- **Code:** [src/wal/manager.rs](../src/wal/manager.rs) (`WalManager`), [src/wal/record.rs](../src/wal/record.rs) (`WalRecord`, `WalRecordType`, `WAL_MAGIC`), [src/wal/recovery.rs](../src/wal/recovery.rs) (`recover`, `RecoveryResult`)
- **Docs:** [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [TRANSACTIONS.md](TRANSACTIONS.md), [OPERATIONS.md](OPERATIONS.md)

### `Weight`
Signed 64-bit integer multiplicity (`pub type Weight = i64`) attached to tuples in DBSP Z-sets, `ExecBatch::weights`, and Layer 2 CDC deltas: `+1` denotes an insertion, `-1` a deletion/retraction, `0` absence (dropped by zero-weight elimination), and arbitrary signed integers represent net consolidated multiplicities. Base-table `PaxLeaf` pages store no `Weight` column; weights exist exclusively in logical deltas, CDC streams, and DBSP operators.
- **Code:** [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) (`Weight`), [crates/fdb-query/src/dbsp/zset.rs](../crates/fdb-query/src/dbsp/zset.rs), [src/cdc/mod.rs](../src/cdc/mod.rs)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md), [CDC.md](CDC.md)

---

## Z

### Z-set (`ZSet` / `IndexedZSet` / `ArrowZSetBatch`)
Finite-support function $f: A \to \mathbb{Z}$ mapping tuples to non-zero signed `i64` weights, forming an `AbelianGroup` that unifies tables, multisets, and incremental deltas under DBSP. `fdb` provides three representations: `ZSet<K>` (`BTreeMap<K, i64>`, zero-eliminating), `IndexedZSet<K, V>` (`BTreeMap<K, ZSet<V>>`, key-partitioned for incremental joins), and `ArrowZSetBatch` (`RecordBatch` + `Int64Array` weights, constructible from unweighted scans via `ArrowZSetBatch::from_unweighted`).
- **Code:** [crates/fdb-query/src/dbsp/zset.rs](../crates/fdb-query/src/dbsp/zset.rs) (`ZSet`, `IndexedZSet`, `ArrowZSetBatch`)
- **Docs:** [DBSP_ZSETS.md](DBSP_ZSETS.md), [CDC.md](CDC.md)
