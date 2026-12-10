# `fdb` Implementation Plan & Architectural Decision Records (ADRs)

> ### HISTORICAL DOCUMENT — records the pre-Phase-4A design
>
> This is a **decision record**, not a description of the engine as it stands. It captures the
> blueprint and the reasoning as they were when `fdb` was designed, and is deliberately kept
> intact so the *why* behind each choice survives.
>
> **Phase 4A superseded ADR-6 ("Unified Z-Sets Everywhere").** A PAX leaf no longer carries a
> Z-set weight column, there is no MVCC Z-set differencing API over `xmin`/`xmax`, and there is
> no weight-update WAL record. Z-set weights now travel **out of band**: every commit
> consolidates its mutations into logical Z-set deltas that are logged with `TxnCommit` and
> appended to the logical CDC log (`src/cdc/`, `<db_dir>/cdc/`), where live DBSP views and
> external consumers read them via `CdcReader` and durable slots.
>
> For the system as it actually is, read [ARCHITECTURE.md](ARCHITECTURE.md),
> [CDC.md](CDC.md), [DBSP_ZSETS.md](DBSP_ZSETS.md) §2, and
> [STORAGE_FORMAT.md](STORAGE_FORMAT.md) §7–§8.
> Sections below that a reader could mistake for the current API carry an inline
> **(superseded)** note; the rest of the text is left as written.

This document records the engineering blueprint, architectural decisions, module dependency structure, verification strategy, and future roadmap for `fdb`.

---

## 1. Problem Statement & Core Requirements

Design and implement an on-disk storage format and Rust OLTP/HTAP storage engine built around **mutable PAX pages inside a B+ tree** with typed column arrays, delivering:
- **Fast OLTP writes & point reads**: Locate a page via B+ tree and read/modify individual column slots without row-wide rewrites.
- **Vectorized execution**: Expose typed, aligned column arrays directly to Apache Arrow compute kernels with projection pushdown and MVCC visibility bitmaps / selection vectors.
- **MVCC & Durability**: Snapshot Isolation transactions with conventional WAL and checkpointing crash recovery.
- **First-class DBSP Z-sets**: Native algebraic Z-sets, columnar `ArrowZSetBatch` deltas, durable Z-set tables, and $O(|\Delta|)$ incremental materialized views.
- **Principled solutions to the 4 classic PAX engineering challenges**: variable-length data, page splits, free space management, and stable row identifiers without expensive transactional writes.

---

## 2. Architectural Decision Records (ADRs)

### ADR-1: Apache Arrow `Buffer`-Backed CoW Buffer Pool (vs. Decoded `RecordBatch` Frames)
- **Decision**: Back every buffer pool frame with a 64-byte aligned `arrow_buffer::Buffer` (`PageBuf`), align on-disk PAX leaf columns to 16 bytes, use Arrow-native validity bitmaps (`1 = valid, 0 = null`), 1-bit packed `Bool`, and 16-byte Arrow `ByteView` (`StringViewArray`/`BinaryViewArray`) descriptors.
- **Rationale**:
  - Scans acquire an $O(1)$ ref-counted `Buffer::clone()`, immediately drop the buffer pool latch, and construct Arrow `RecordBatch`es **zero-copy** — enabling wait-free OLAP execution alongside OLTP writes.
  - Writers invoke `Buffer::into_mutable()`, mutating pages **in-place with zero copies** >99.6% of the time and transparently copying on write only when a concurrent scan holds that page.
  - Avoids the decode/re-pack overhead and WAL complexity of keeping decoupled in-memory `RecordBatch` + write-delta structures.

### ADR-2: Clustered B+ Tree Keyed Directly by `u64` `RowId`
- **Decision**: Key the B+ tree directly by monotonic `RowId(u64)` with half-open fence keys `[min_key, max_key)` on leaves.
- **Rationale**: `RowId` is inherently stable across slot reallocations, compactions, and page splits with **zero external indirection table** (`RowId -> (PageId, Slot)`) to maintain or WAL-log on splits. Secondary indexes point cleanly to `RowId`.

### ADR-3: Append-Only In-Page MVCC + Same-Transaction In-Place Fast Path
- **Decision**: Store contiguous `xmin: [u64; N]` and `xmax: [u64; N]` arrays + hint bitmaps inside every PAX leaf page. Cross-transaction updates mark `xmax` on the old slot and append a new slot (same page if space permits); same-transaction updates (`xmin == own_txn_id`) mutate fixed/local columns in-place.
- **Rationale**: Keeps all versions of a `RowId` co-located on one leaf page (no out-of-page undo chain traversal during vectorized scans), enables fast vectorized visibility mask generation, and was intended to support storage-native DBSP differencing directly over the `xmin`/`xmax` arrays. *(Superseded: that MVCC differencing API was removed in Phase 4A; historical deltas now come from the commit-ordered CDC log.)*

### ADR-4: Hybrid Physiological + Full-Page-Image (FPI) WAL
- **Decision**: Log compact physiological records for OLTP row writes (as planned: slot insert, in-place update, weight update, deletion mark, commit/abort markers, index insert/delete), and idempotent full-page images (`PageImage`, `TreeSplit`, `IndexTreeSplit`, `DropTable`, `DropIndex`) for rare structural modifications (compactions, splits, internal nodes, overflows, catalog).
  - *(Superseded in part: the in-place-update record shipped as `UpdateColumns`, the planned weight-update record was never needed and does not exist, and the log additionally carries `ClearSlot`, `LeafCompaction`, `IndexBuildBegin`, `LogicalDeltaChunk`, `LogicalDdl` and `Checkpoint`. [STORAGE_FORMAT.md](STORAGE_FORMAT.md) §7 is the authoritative record list.)*
- **Rationale**: Keeps hot-path OLTP WAL records tiny while eliminating fragile partial-SMO recovery edge cases. Overflow-containing inserts log an undo anchor `InsertSlot(txn_id, values=[])` followed by `PageImage(leaf)`, guaranteeing both Redo and Undo safety without leaking duplicate overflow pages.

### ADR-5: Runtime-Configurable Page Size (Default 32 KB)
- **Decision**: Store `page_size` (power of 2 in `8 KB..=64 KB`) in `MetaPage` (Page 0) and default to **32 KB**.
- **Rationale**: 32 KB delivers ~288–500 rows/leaf for strong Arrow vectorization throughput (0.66 ms for 20k-row projected filtered scans) while preserving ~730K point reads/sec, ~289K updates/sec, and 0.37% HTAP CoW clone rate.

### ADR-6: Unified Z-Sets Everywhere (No `Standard` vs `ZSet` Split) — **SUPERSEDED BY PHASE 4A**
- **Status**: Superseded. Phase 4A deleted the weighted storage API: PAX leaves are purely relational (no 16-byte aligned `[i64; N]` weight column, no zero-copy `_weight` projection), the MVCC differencing API is gone, and the Z-set layer is now reached through the logical CDC log instead of through storage. What survives is the *goal* — one uniform Z-set primitive — reached through commit-time logical deltas (`src/cdc/`) rather than through a per-leaf system column. Columnar `ArrowZSetBatch` and the commit-ordered view registry dispatch did ship.
- **Original decision**: Make **every** table natively a DBSP Z-set table by unconditionally storing a 16-byte aligned `[i64; N]` weight system column on every PAX leaf page, combined with an MVCC Z-set differencing API over `(from_ts, to_ts)`, columnar `ArrowZSetBatch`, and commit-ordered view registry dispatch under a dedicated commit-order lock.
- **Original rationale** *(superseded)*: Eliminate the API and binary-format split between plain and weighted tables — a table-kind discriminator, a page flag, and a separate constructor — so base OLTP tables, SQL bags, change streams, and persisted materialized view traces would be one uniform storage primitive with a zero-copy Arrow weight projection on every table. Phase 4A reached the same uniformity without the storage-format cost: the delta stream is uniform instead of the page layout.

### ADR-7: Synchronous OLTP-First Custom SQL Engine (`sqlparser`) vs. Apache DataFusion
- **Decision**: Implement SQL directly in `src/sql/` using `sqlparser` (`0.64`, `PostgreSqlDialect`) + a custom synchronous binder, rule-based planner, and executor (always compiled, zero `tokio` / async runtime) alongside an interactive `fdb-sql` REPL (`src/bin/fdb-sql.rs`).
- **Alternatives Considered**:
  - *Full Apache DataFusion `56`* (Arrow 60 compatible): Delivers broad OLAP SQL immediately, but imposes ~200 µs–1+ ms per-query planning/async-stream/RecordBatch-roundtrip overhead (100×–1,000× slower than `fdb`'s ~1.4 µs point reads), introduces `tokio` async vs. synchronous blocking storage friction, lacks OLTP index-aware cost planning / physical prepared plan caching / `RETURNING` / transaction management, and adds ~200+ crates.
  - *Modular DataFusion front-end (`datafusion-sql`/`expr`/`optimizer`) + custom sync executor*: Synchronous, but still requires implementing physical operators while pulling ~60–90 crates.
  - *GlueSQL / Polars SQL*: Row-oriented (`gluesql-core`) or DataFrame/OLAP-only (`polars-sql`), poorly aligned with Arrow PAX scans and transactional MVCC DML.
- **Rationale**: A synchronous `sqlparser`-backed engine preserves `fdb`'s microsecond OLTP latency through dedicated `PointGet`/`PointUpdate`/`PointDelete`/`ValuesInsert` fast paths, secondary B+ tree `IndexScan` / `IndexNestedLoopJoin` operators, and cached `PreparedStatement`s, pushes projections/`RowId` ranges/`ColumnPredicate`s into streaming Arrow PAX scans, integrates `BEGIN`/`COMMIT`/`ROLLBACK` MVCC transactions (`OwnedTransaction` + zero-WAL `finish_readonly` autocommit reads), and compiles `CREATE MATERIALIZED VIEW` directly into DBSP `DistinctView`/`GroupByView`/`JoinView`.

### ADR-8: Secondary B+ Tree Indexes Mapping `(indexed_cols -> RowId)` with MVCC Recheck
- **Decision**: Implement slotted variable-length-key secondary B+ tree pages (`IndexInternal = 6`, `IndexLeaf = 7`) using order-preserving binary key encoding (`NULLS LAST`, 8-byte BE `RowId` suffix, max key `(page_size - 128) / 4` with a single Lehman-Yao `high_key`), compact `IndexInsert`/`IndexDelete` + FPI `IndexTreeSplit`/`DropIndex` WAL records, and PostgreSQL-style MVCC recheck against base PAX leaves.
- **Rationale**:
  - Mapping to stable `RowId` makes secondary indexes 100% immune to PAX leaf compactions, lazy schema upgrades, non-indexed column updates (HOT-like skip), and leaf splits.
  - Omitting `xmin`/`xmax` from secondary index leaves keeps index entries compact while MVCC recheck via `point_get` preserves strict Snapshot Isolation; per-table `unique_lock` serializes concurrent `UNIQUE`/`PRIMARY KEY` validation cleanly without deadlocks.
  - Enables leftmost-prefix `IndexScan`, `IndexNestedLoopJoin`, and `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE` with full DBSP materialized view delta consistency.

---

## 3. Module Dependency Blueprint

| Layer | Module(s) | Responsibility |
| :---: | :--- | :--- |
| **1** | `error.rs`, `checksum.rs`, `types.rs` | Typed errors (incl. SQL & unique constraint violations), pure-Rust CRC32C table, identifiers (`TableId`, `IndexId`, `RowId`), versioned `TableSchema`, `IndexDef`, `Value`, `OrdValue`, Arrow schema mapping |
| **2** | `page/{mod,varlen,meta,btree_internal,index_page,pax_leaf}.rs` | CoW `PageBuf` (`arrow_buffer::Buffer`), 16-byte `ByteView` + overflow framing, Format v1 Meta/Catalog (tables + indexes + reserved view entries), clustered & secondary B+ tree pages, purely relational Arrow-native mutable PAX leaf pages |
| **3** | `storage/{disk,buffer_pool}.rs`, `wal/{record,manager,recovery}.rs`, `cdc/{mod,log,codec,segment,manifest,reader}.rs` | Paged positional disk I/O, Arrow CoW BufferPool with Clock-Sweep eviction & page freeing, CRC32C WAL (incl. index and logical-delta records), group commit, Analysis->Redo->Undo recovery, checkpointing, and the append-only logical Z-set CDC log (`.clog` segments, atomic manifest, durable slots, `CdcReader`) |
| **4** | `mvcc/{txn,hint_sweeper}.rs`, `btree/mod.rs`, `index/{mod,key}.rs`, `exec/{mod,batch,vec_expr}.rs` | Snapshot Isolation, unique-slot MVCC classification, visibility masks, background hint-bit sweeping, clustered & secondary B+ trees with splits/vacuum/page reclamation, `ExecBatch`, vectorized expressions, wait-free & streaming Arrow scans |
| **5** | `dbsp/{mod,zset,operator,view}.rs`, `exec/pipeline/*.rs`, `exec/spill/*.rs` | `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, `Delay`/`Integrate`/`Differentiate`, linear/distinct/join/group-by operators, live `MaterializedView`s & named `ViewRegistry` lookup/drop; morsel-driven push pipelines (scan/join/agg/sort/window/spool/scheduler) and the shared `MemoryManager` + `SpillManager` out-of-core layer (`.run`/`.spine`, `MergeCursor`, radix partitioning) |
| **6** | `db.rs`, `lib.rs`, `bin/{pax-inspect,pax-bench}.rs` | `Database`, `Transaction`, `OwnedTransaction` facade, schema evolution, secondary index lifecycle, `DROP TABLE`/`DROP INDEX`, diagnostics CLI, and page-size HTAP benchmark harness |
| **7** | `sql/{mod,types,expr,binder,planner,executor,views}.rs`, `sql/ir/*.rs`, `sql/opt/*.rs`, `bin/fdb-sql.rs` | Synchronous OLTP-first SQL engine (`SqlSession`, `PreparedStatement`, OLTP fast paths, `IndexScan`, `IndexNestedLoopJoin`, `ON CONFLICT` upserts, vectorized scan pushdown, aggregates, window functions, CTEs, set operations, 3-valued NULLs, SQL ↔ DBSP materialized views), the logical `PlanGraph` IR and its validator, the stratified optimizer (decorrelation, rewrites, DPccp join ordering, access-path extraction, statistics), and the interactive `fdb-sql` CLI REPL. Relational operators themselves live in `exec/pipeline/`. |

---

## 4. Verification Matrix

| Test Suite | Target Properties Verified |
| :--- | :--- |
| `src/checksum.rs`, `src/index/key.rs`, `src/page/index_page.rs`, `src/wal/record.rs` (unit) | RFC 3720 CRC32C, order-preserving key encoding across all 9 types + `NULLS LAST`, max-key index page splits/compaction across 8–64 KiB pages, WAL framing |
| `tests/pax_page_tests.rs` | 16-byte alignment, Arrow `validate_full()` across 16/32/64 KB, CoW `PageBuf` uniqueness vs shared snapshots, 3-tier `ByteView` + multi-page overflow + splits + vacuum |
| `tests/index_tests.rs` | Secondary B+ tree multi-level splits, composite & varlen keys, PAX compaction/split/ALTER immunity, MVCC snapshot recheck, dead index entry vacuum, crash recovery & `DROP INDEX` / `DROP TABLE` reclamation |
| `tests/sql_index_tests.rs` | `PRIMARY KEY` / `UNIQUE` constraints, `CREATE [UNIQUE] INDEX` backfill & `DROP INDEX`, `IndexScan` & `IndexNestedLoopJoin` planner rules (`EXPLAIN`) & cross-numeric bounds, `PreparedStatement` index invalidation, `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE` with `EXCLUDED`/`WHERE`/`RETURNING` & live DBSP views |
| `tests/mvcc_tests.rs` | Snapshot Isolation (no dirty/non-repeatable reads), First-Updater-Wins write conflicts, GC horizon vacuum protection, auto-abort cleanup |
| `tests/dbsp_tests.rs` | Abelian group laws, $I(D(s))=s$ & $D(I(s))=s$, `IncrementalDistinct`, live `GroupByView` (incl. `Max` retraction & group removal), live bilinear `JoinView`, per-step view deltas & zero-weight elimination |
| `tests/recovery_tests.rs` | Crash without checkpoint, torn WAL tail truncation, uncommitted txn undo, split recovery, post-recovery `RowId` monotonicity, checkpoint + WAL truncation + post-checkpoint recovery |
| `tests/vectorized_scan_tests.rs` | Zero-copy Arrow range scans, column projection, NULLs, `StringView` predicates, Arrow `sum`/`min`/`max`, `ALTER TABLE ADD COLUMN` across old & new PAX pages |
| `tests/sql_tests.rs` | End-to-end SQL DDL (all 9 types, `ALTER TABLE ADD COLUMN`, `DROP TABLE` + reopen), OLTP fast paths (`PointGet`/`PointUpdate`/`PointDelete`/`ValuesInsert` via `EXPLAIN`) & `PreparedStatement` parameter binding/invalidation, 3-valued NULL logic & scalar functions, `GROUP BY`/`HAVING`/aggregates/`DISTINCT`/`ORDER BY`/`LIMIT`/`OFFSET`, MVCC transactions (`BEGIN`/`COMMIT`/`ROLLBACK`, isolation, `WriteConflict`, zero-WAL autocommit reads, Halloween protection), `INNER`/`LEFT`/`CROSS`/multi-way joins, and live SQL `CREATE MATERIALIZED VIEW` over DBSP |
| `tests/cdc_tests.rs` | Logical Z-set delta consolidation & zero-weight cancellation, chunked `LogicalDeltaChunk` framing, `.clog` segment rotation/sealing/sparse index, atomic manifest replacement, torn-tail sanitation, WAL-tail projection on open, durable slot create/ack/drop & expiry, gap-free snapshot + tail bootstrap, DDL ordering, and retention GC |
| `tests/group_commit_tests.rs` | Leader-follower epoch `fdatasync` batching, 3-stage commit pipeline ordering, prefix-consistent MVCC publication |
| `tests/hint_sweeper_tests.rs` | Quiet-read and background hint stamping, all-visible fast-path hits, WAL-before-data frame LSN tracking |
| `tests/sql_optimizer_tests.rs` | Decorrelation of correlated subqueries into semi/anti/mark/single joins, predicate pushdown & column pruning fixed point, DPccp vs greedy join ordering, access-path and index selection, `EXPLAIN LOGICAL` shape |
| `tests/vectorized_exec_tests.rs` | Morsel-driven pipeline execution across sources/ops/sinks, parallel worker fan-out, streaming and cancellation |
| `tests/spill_tests.rs` | Memory reservation accounting with zero leaked bytes on completion/error/cancel/early-stop, `.run` file round-trip & corruption detection, k-way merge, Grace hash-join re-partitioning, external sort/window/aggregate/distinct correctness under a forced-spill budget |
| `tests/sql_query_tests.rs`, `tests/sql_transaction_tests.rs`, `tests/sql_numeric_tests.rs` | Query surface (CTEs, derived tables, subqueries, set operations, window functions), transaction-control semantics, and numeric promotion/overflow behaviour |
| `tests/docs_tests.rs` | Documentation gate: no `README.md`, `AGENTS.md` or `docs/*.md` file mentions an identifier that has been deleted from `src/` |
| `tests/concurrency_tests.rs` | Multi-threaded HTAP stress test (4 OLTP writers + 2 wait-free Arrow scanners + vacuum + checkpoint) + concurrent unique-key contention & indexed HTAP stress test |
| `pax-inspect verify` | Full-file CRC32C audit, clustered & secondary index B+ tree key bounds, leaf doubly-linked sibling pointers, free-list acyclicity, WAL frame integrity, and `<db_dir>/cdc/` segment + manifest integrity |

---

## 5. Future Extension Roadmap

1. ~~**Background Hint-Bit Sweeper**~~ *(Implemented in `src/mvcc/hint_sweeper.rs`)*: Lazily stamps `xmin_committed_hint` / `max_commit_ts` during vacuum, quiet reads, and background sweeps (with `Snapshot::all_visible_ts` and WAL-before-data frame LSN tracking) to maximize hits on the $O(N/64)$ all-visible fast path.
2. ~~**Group Commit WAL**~~ *(Implemented in `src/wal/manager.rs`, `src/mvcc/txn.rs`, `src/dbsp/view.rs`, and `src/db.rs`)*: Double-buffered leader-follower epoch `fdatasync` batching (`GroupCommitConfig`, `WalStats`) paired with a 3-stage concurrent commit pipeline, prefix-consistent MVCC publication, and optimistic `GroupByView` headroom reservations.
3. ~~**CTEs, Subqueries & Window Functions**~~ *(Implemented in `src/sql/binder.rs`, `src/sql/ir/`, `src/sql/opt/decorrelate.rs`, `src/exec/pipeline/{window,spool}.rs`)*: Non-recursive `WITH`, derived tables, scalar/`EXISTS`/`IN` subqueries decorrelated into semi/anti/mark/single joins, set operations, and `OVER (...)` window functions with `ROWS`/`RANGE` frames. `WITH RECURSIVE` remains unsupported and is rejected at bind time.
4. **Wire Protocol & Optional OLAP Path**: Optional Arrow Flight SQL integration and an optional feature-gated Apache DataFusion path for heavy multi-GB analytical queries.
5. **General Multi-Operator DBSP Circuits & Durable View Checkpoints**: Compose arbitrary DAGs of DBSP operators (e.g., `Filter -> Join -> GroupBy -> Distinct`) and store view integrals directly inside `fdb` tables for instant restart without view re-seeding. The `CatalogPage` already reserves a `ViewCatalogEntry` record (name, defining SQL, refresh mode, source tables) and a `Sync`/`Async` refresh tag, but nothing writes those entries yet and views are still in-memory only, so this item also covers asynchronous views driven by a background `CdcReader` tail.
