# `fdb` Implementation Plan & Architectural Decision Records (ADRs)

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
- **Rationale**: `RowId` is inherently stable across slot reallocations, compactions, and page splits with **zero external indirection table** (`RowId -> (PageId, Slot)`) to maintain or WAL-log on splits. Secondary indexes added in the future can point cleanly to `RowId`.

### ADR-3: Append-Only In-Page MVCC + Same-Transaction In-Place Fast Path
- **Decision**: Store contiguous `xmin: [u64; N]` and `xmax: [u64; N]` arrays + hint bitmaps inside every PAX leaf page. Cross-transaction updates mark `xmax` on the old slot and append a new slot (same page if space permits); same-transaction updates (`xmin == own_txn_id`) mutate fixed/local columns in-place.
- **Rationale**: Keeps all versions of a `RowId` co-located on one leaf page (no out-of-page undo chain traversal during vectorized scans), enables fast vectorized visibility mask generation, and supports storage-native DBSP `diff_zset(from_ts, to_ts)` directly over `xmin`/`xmax` arrays.

### ADR-4: Hybrid Physiological + Full-Page-Image (FPI) WAL
- **Decision**: Log compact physiological records (`InsertSlot`, `UpdateInPlace`, `UpdateWeight`, `MarkDeleted`, `TxnCommit`, `TxnAbort`) for OLTP row writes, and idempotent full-page images (`PageImage`, `LeafSplit`) for rare structural modifications (compactions, splits, internal nodes, overflows, catalog).
- **Rationale**: Keeps hot-path OLTP WAL records tiny while eliminating fragile partial-SMO recovery edge cases. Overflow-containing inserts log an undo anchor `InsertSlot(txn_id, values=[])` followed by `PageImage(leaf)`, guaranteeing both Redo and Undo safety without leaking duplicate overflow pages.

### ADR-5: Runtime-Configurable Page Size (Default 32 KB)
- **Decision**: Store `page_size` (power of 2 in `8 KB..=64 KB`) in `MetaPage` (Page 0) and default to **32 KB**.
- **Rationale**: 32 KB delivers ~288–500 rows/leaf for strong Arrow vectorization throughput (0.66 ms for 20k-row projected filtered scans) while preserving ~730K point reads/sec, ~289K updates/sec, and 0.37% HTAP CoW clone rate.

### ADR-6: Unified Z-Sets Everywhere (No `Standard` vs `ZSet` Split)
- **Decision**: Make **every** table natively a DBSP Z-set table by unconditionally storing the 16-byte aligned `weights: [i64; N]` system column on every PAX leaf page, combined with MVCC `diff_zset(from_ts, to_ts)`, columnar `ArrowZSetBatch`, and commit-ordered `ViewRegistry` dispatch (`commit_order_lock`).
- **Rationale**: Eliminates API and binary-format bifurcation (`TableKind` / `PAX_FLAG_HAS_WEIGHTS` / `create_zset_table`), makes base OLTP tables, SQL bags, CDC streams, and persisted materialized view traces one uniform storage primitive, and guarantees zero-copy Arrow `_weight` projection on every table.

---

## 3. Module Dependency Blueprint

| Layer | Module(s) | Responsibility |
| :---: | :--- | :--- |
| **1** | `error.rs`, `checksum.rs`, `types.rs` | Typed errors, pure-Rust CRC32C table, identifiers, versioned `TableSchema`, `Value`, `OrdValue`, Arrow schema mapping |
| **2** | `page/{mod,varlen,meta,btree_internal,pax_leaf}.rs` | CoW `PageBuf` (`arrow_buffer::Buffer`), 16-byte `ByteView` + overflow framing, Meta/Catalog, B+ tree internal nodes, Arrow-native mutable PAX leaf pages |
| **3** | `storage/{disk,buffer_pool}.rs`, `wal/{record,manager,recovery}.rs` | Paged positional disk I/O, Arrow CoW BufferPool with Clock-Sweep eviction, CRC32C WAL, Analysis->Redo->Undo recovery, checkpointing |
| **4** | `mvcc/txn.rs`, `btree/mod.rs`, `exec/mod.rs` | Snapshot Isolation, visibility masks, `diff_zset` weights, clustered B+ tree with optimistic latch coupling & splits, wait-free Arrow scans & compute |
| **5** | `dbsp/{mod,zset,operator,view}.rs` | `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, `Delay`/`Integrate`/`Differentiate`, linear/distinct/join/group-by operators, live `MaterializedView`s |
| **6** | `db.rs`, `lib.rs`, `bin/{pax-inspect,pax-bench}.rs` | `Database` & `Transaction` public facade, schema evolution, diagnostics CLI, and page-size HTAP benchmark harness |

---

## 4. Verification Matrix

| Test Suite | Target Properties Verified |
| :--- | :--- |
| `src/checksum.rs` (unit) | RFC 3720 CRC32C test vector & streaming update |
| `tests/pax_page_tests.rs` | 16-byte alignment, Arrow `validate_full()` across 16/32/64 KB with zero-copy `_weight` column, CoW `PageBuf` uniqueness vs shared snapshots, 3-tier `ByteView` + multi-page overflow + splits + vacuum |
| `tests/mvcc_tests.rs` | Snapshot Isolation (no dirty/non-repeatable reads), First-Updater-Wins write conflicts, GC horizon vacuum protection, auto-abort cleanup, `diff_zset` self-cancellation & `snapshot(t1) + diff(t1, t3) == snapshot(t3)` |
| `tests/dbsp_tests.rs` | Abelian group laws, $I(D(s))=s$ & $D(I(s))=s$, `IncrementalDistinct`, live `GroupByView` (incl. `Max` retraction & group removal), live bilinear `JoinView`, unified on-disk Z-set weights (`insert`/`insert_weighted`/`add_weight`), zero-elimination & crash recovery |
| `tests/recovery_tests.rs` | Crash without checkpoint, torn WAL tail truncation, uncommitted txn undo, split recovery, post-recovery `RowId` monotonicity, checkpoint + WAL truncation + post-checkpoint recovery |
| `tests/vectorized_scan_tests.rs` | Zero-copy Arrow range scans, column projection, NULLs, `StringView` predicates, Arrow `sum`/`min`/`max`, `ALTER TABLE ADD COLUMN` across old & new PAX pages |
| `tests/concurrency_tests.rs` | Multi-threaded HTAP stress test (4 OLTP writers + 2 wait-free Arrow scanners + vacuum + checkpoint), checking live DBSP view equivalence and post-reopen row counts |
| `pax-inspect verify` | Full-file CRC32C audit, B+ tree fence-key bounds, leaf doubly-linked sibling pointers, free-list acyclicity, and WAL frame integrity |

---

## 5. Future Extension Roadmap

1. **Secondary Indexes**: B+ tree secondary indexes mapping `(indexed_cols -> RowId)` — naturally immune to PAX leaf compactions and splits thanks to stable `RowId`s.
2. **Background Hint-Bit Sweeper**: Lazily stamp `xmin_committed_hint` / `max_commit_ts` during vacuum or quiet reads to maximize hits on the $O(N/64)$ all-visible fast path.
3. **Group Commit WAL**: Batch concurrent `Transaction::commit()` `fdatasync` calls into a single disk sync per epoch for high-concurrency durable throughput.
4. **Apache DataFusion Integration**: Implement DataFusion's `TableProvider` over `scan_arrow_batches` to unlock full SQL queries directly over `fdb`'s zero-copy Arrow PAX pages.
5. **General Multi-Operator DBSP Circuits & Durable View Checkpoints**: Compose arbitrary DAGs of DBSP operators (e.g., `Filter -> Join -> GroupBy -> Distinct`) and persist view integrals directly inside `fdb` tables (since every table is natively a Z-set!) for instant restart without view re-seeding.
