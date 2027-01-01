# `fdb` System Architecture

`fdb` is an OLTP/HTAP storage engine written in Rust that unifies five core ideas into a single cohesive storage layer:

1. **Mutable PAX (Partition Attributes Across) leaf pages** inside a **`RowId`-clustered B+ tree** (configurable 8 KB / 16 KB / 32 KB default / 64 KB pages).
2. **Apache Arrow `Buffer`-backed Copy-on-Write (CoW) buffer pool**, supporting short page latches, private Arrow projections, and in-place OLTP writes.
3. **Append-only in-page MVCC** (`xmin`/`xmax` arrays + hint bitmaps) with Snapshot Isolation, First-Updater-Wins conflict detection, and vectorized visibility mask generation.
4. **Native DBSP Z-sets & Out-of-Core Incremental View Maintenance (IVM)** layered over purely relational storage: PAX leaves carry **no** Z-set weight column. Base-table CDC configuration (`CdcConfig`) is persisted inside `CatalogData` with default selective capture (`CdcCaptureMode::Auto`), so transactions consolidate and log logical Z-set deltas only for watched tables (tables explicitly captured or needed by an active durable base slot or non-constant materialized view), automatically disabling unshared tables on `DROP MATERIALIZED VIEW` and enforcing granular per-table and per-view time/byte retention. Watched deltas feed unified spine-backed `MaterializedView`s (`DbspCircuit`, backed by size-tiered `ColumnarSpine`s) — synchronously in strict `commit_ts` order at commit Stage 3 (`ViewRefreshMode::Sync`) or asynchronously via a background worker tailing `CdcReader` (`ViewRefreshMode::Async`).
5. **A synchronous, bounded-memory vectorized query engine**: a logical `PlanGraph` IR and stratified cost-based optimizer feeding morsel-driven push pipelines, with every pipeline breaker able to spill to disk under a shared memory budget — no async runtime anywhere.

This document is the high-level architectural map across all seven layers. For subsystem deep dives, see [TRANSACTIONS.md](TRANSACTIONS.md), [INDEXES.md](INDEXES.md), [SQL_INTERNALS.md](SQL_INTERNALS.md), [EXECUTION.md](EXECUTION.md), [CDC.md](CDC.md), [DBSP_ZSETS.md](DBSP_ZSETS.md), and [STORAGE_FORMAT.md](STORAGE_FORMAT.md).

---

## 1. Layered Architecture

The workspace has four crates, which always have the same version:

| Crate | Folder | Contains |
| --- | --- | --- |
| `fdb-query` | [`crates/fdb-query/`](../crates/fdb-query/) | Types, errors, SQL queries with their optimizer, execution and spilling, Z-sets, incremental operators and the circuits of views, views without a database, and the `Udf`/`UdfProvider` traits |
| `fdb` | [the root](../src/lib.rs) | Pages, transactions, the log, CDC, indexes, rights, ingestion, native scalar function catalog and worker pool (`src/udf/`), sessions, all other statements, the views of a database, and the programs |
| `fdb-udf` | [`crates/fdb-udf/`](../crates/fdb-udf/) | Dependency-free `no_std` author macros (`scalar!`, `batch!`, `runtime!`), C header (`include/fdb_udf.h`), and buildable Rust/C fixtures for compiled native scalar functions |
| `fdb-udf-worker` | [`crates/fdb-udf-worker/`](../crates/fdb-udf-worker/) | Host channel library and separate confined worker executable (`fdb-udf-worker`) that alone parses ELF images, installs seccomp filters, and executes native scalar function code on Linux x86-64 |

`fdb` uses `fdb-query` and `fdb-udf-worker`, never the other way round. `fdb-query` has no dependency on `fdb`, `fdb-udf`, or `fdb-udf-worker`. What a query needs from a database, it gets through traits of `fdb-query`:

| Trait | Gives a query | In `fdb` | In a `LocalView` |
| --- | --- | --- | --- |
| [`RelationCatalog`](../crates/fdb-query/src/sql/binder/catalog.rs) | Names, columns, rights, and native function lookup while bound | `Database`, `SessionCatalog` for temporary tables, `SavedCatalog` and `OrdinaryCatalog` inside of views | The declared tables and optional `UdfProvider` |
| [`UdfProvider` / `Udf`](../crates/fdb-query/src/exec/udf.rs) | Metadata and batch invocation for compiled native scalar functions | `UdfRuntime` in [`src/udf/`](../src/udf/mod.rs) (per-open opt-in via `DbConfig::udf.enabled`) | Optional `Arc<dyn UdfProvider>` passed to `LocalQuery::new` (`None` starts no processes) |
| [`TableStatsProvider`](../crates/fdb-query/src/sql/opt/stats.rs) and [`PlanCatalog`](../crates/fdb-query/src/sql/planner.rs) | Sizes, statistics and indexes, for its plan | `SessionCatalog`, `CatalogStats` for views | Fixed sizes, no `PlanCatalog` |
| [`TableAccess`](../crates/fdb-query/src/exec/pipeline/access.rs) | Scans, index scans and joins, contents of views | `OwnedTransaction` | Not needed |
| [`ExecResources`](../crates/fdb-query/src/exec/pipeline/access.rs) | Memory, space for spilling, helper threads | `Database` | Not needed |
| [`SpillAccounting`](../crates/fdb-query/src/exec/spill/accounting.rs) | Permission to let a temporary file grow | `DiskUsage`, for `max_database_bytes` | Never asked, there are no files |
| [`CircuitCatalog`](../crates/fdb-query/src/dbsp/circuit/mod.rs) | Tables and views that a circuit reads | `Database` | The declared tables |

A query over tables that are neither in `fdb` nor in a `LocalView` needs the first four. [`memory_tables.rs`](../crates/fdb-query/src/exec/pipeline/memory_tables.rs), which the tests of `fdb-query` use, is a short example.

`fdb` exports the modules of `fdb-query` under its own paths, so users only need `fdb`. An app without a database can use `fdb-query` alone: [`fdb_query::local`](../crates/fdb-query/src/local.rs) keeps the result of a query over the app's own rows up to date, with the same circuits as the views of `fdb`, see [Views without a database](RUST_API.md#views-without-a-database-localrs). [The specification](../specs/crates.md) has the reasons.

```mermaid
flowchart TB
    subgraph SQLInterface["Layer 7 — Synchronous OLTP-First SQL Engine & REPL"]
        SQL["SQL Engine (src/sql/, crates/fdb-query/src/sql/)\nsqlparser -> Binder (HIR) -> PlanGraph IR (crates/fdb-query/src/sql/ir/)\n-> Stratified Optimizer (crates/fdb-query/src/sql/opt/) -> OLTP Fast Path or PipelinePlan -> Executor"]
        REPL["fdb-sql Interactive CLI REPL & Script Runner (src/bin/fdb-sql.rs)"]
    end

    subgraph PublicAPI["Layer 6 — Public API & Tooling"]
        DB["Database / Catalog / Schema Evolution / DROP TABLE (src/db/mod.rs)"]
        TXN["Transaction & OwnedTransaction (Point R/W, Streaming Scans, Auto-Abort, Delta Capture)"]
        CLI["pax-inspect CLI & Benchmarks (src/bin/)"]
    end

    subgraph Execution["Layer 4–5 — Vectorized Arrow & DBSP Engines"]
        EXEC["Arrow Vectorized Engine (crates/fdb-query/src/exec/mod.rs)\nExecBatch, ArrowPaxBatch, PaxRangeCursor, ColumnPredicate, arrow-select/arith/ord"]
        PIPE["Morsel-Driven Push Pipelines (crates/fdb-query/src/exec/pipeline/)\nSource -> Op* -> Sink; scan, join, agg, sort, window, spool, scheduler"]
        SPILL["Bounded Memory & Spill (crates/fdb-query/src/exec/spill/)\nMemoryManager, SpillManager, .run files, MergeCursor, radix partitioning"]
        DBSP["DBSP Z-Sets & IVM (crates/fdb-query/src/dbsp/, src/dbsp/)\nZSet, IndexedZSet, ArrowZSetBatch, Distinct, Join, GroupBy, Views"]
    end

    subgraph StorageCore["Layer 2–4 — Transactional PAX B+ Tree Core"]
        MVCC["MVCC TxnManager (src/mvcc/txn.rs)\nSnapshots, Conflict Check, VisibilityMask, Vacuum & Hint-Stamp Plans"]
        BTREE["Clustered B+ Tree (src/btree/mod.rs)\nOptimistic Latch Coupling, Splits, Compaction, Vacuum, Page Reclamation"]
        INDEX["Secondary B+ Trees (src/index/)\nOrder-preserving (cols then RowId) keys, MVCC recheck, own SMO protocol"]
        PAX["Arrow-Native Page Views (src/page/)\nPaxLeafRef/Mut, BTreeInternal, VarSlot (ByteView), Overflow, Meta/Catalog"]
    end

    subgraph Durability["Layer 3 — Arrow CoW Buffer Pool & Durability"]
        BP["Arrow CoW Buffer Pool (src/storage/buffer_pool.rs)\n64B-aligned arrow_buffer::Buffer Frames, RwLock, Clock-Sweep + Bulk Ring"]
        WAL["WAL & Recovery (src/wal/)\nCRC32C Framing, Analysis -> Redo -> Undo, Group Commit, Checkpointing"]
        CDC["Logical Z-Set CDC Log (src/cdc/)\n.clog Segments, manifest.current, Scoped CdcSlotReader, raw CdcReader"]
        DISK["DiskManager (src/storage/disk.rs)\nPositional pread/pwrite, Free Page List, fsync"]
    end

    REPL --> SQL
    SQL --> DB
    SQL --> TXN
    SQL --> DBSP
    DB --> TXN
    DB --> DBSP
    TXN --> MVCC
    TXN --> BTREE
    TXN --> INDEX
    TXN -- "Commit ArrowZSetBatch delta" --> DBSP
    TXN -- "Committed Z-Set delta (commit_ts order)" --> CDC
    WAL -- "Tail Projection on open()" --> CDC
    EXEC --> BTREE
    EXEC --> INDEX
    EXEC --> MVCC
    EXEC -- "View Seeding Scans (ArrowZSetBatch)" --> DBSP
    BTREE --> PAX
    INDEX --> PAX
    PAX --> BP
    BTREE --> WAL
    INDEX --> WAL
    TXN --> WAL
    BP -- "WAL-before-data" --> WAL
    BP --> DISK
    WAL --> DISK
```

---

## 2. Arrow-Native Mutable PAX Leaf Pages

Traditional row stores (`NSM`) suffer on analytical scans because every cache line pulls unused columns; traditional column stores (`DSM` / Parquet) make OLTP point inserts, updates, and deletes expensive because a single row touches many separate files or stripes.

**Mutable PAX inside a B+ tree** resolves this tension: each leaf page stores a horizontal partition of rows (a contiguous `RowId` range `[min_key, max_key)`), while **vertically partitioning columns inside the page** into typed, 16-byte aligned arrays.

### Key Layout Invariants ([`src/page/pax_leaf.rs`](../src/page/pax_leaf.rs))

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ Common Page Header (32 B): magic, type, flags, crc32c, lsn, schema_ver     │
├────────────────────────────────────────────────────────────────────────────┤
│ PAX Leaf Header (56 B): prev/next leaf, [min_key, max_key), N, occupied,   │
│   num_columns, overflow_ref_count, heap_lower/upper/dead, max_commit_ts    │
├────────────────────────────────────────────────────────────────────────────┤
│ xmin_hint bitmap (in the first 512 B, which a disk writes as a whole)      │
├────────────────────────────────────────────────────────────────────────────┤
│ Column Directory ([ColumnDirEntry; num_columns], 8 B each)                 │
├────────────────────────────────────────────────────────────────────────────┤
│ 16B-Aligned Bitmaps (W = ceil(N/64) u64 words):                            │
│   occupancy | xmax_hint | validity_bitmap[nullable cols]                   │
├────────────────────────────────────────────────────────────────────────────┤
│ 16B-Aligned Typed Column Arrays (length N):                                │
│   row_ids [u64; N] | xmin [u64; N] | xmax [u64; N]  (no Z-set weights)     │
│   user cols: 1-bit Bool | i32/f32 | i64/u64/f64/Timestamp | ByteView(16B)  │
├────────────────────────────────────────────────────────────────────────────┤
│              FREE SPACE  (heap_lower ─────► ◄───── heap_upper)             │
├────────────────────────────────────────────────────────────────────────────┤
│ Variable-Length Heap (grows downward from page_size; Arrow buf_idx = 0)    │
└────────────────────────────────────────────────────────────────────────────┘
```

1. **16-byte alignment everywhere**: Buffer pool frames are 64-byte aligned (`arrow_buffer::MutableBuffer`), and every bitmap and column array offset inside a PAX page is aligned to 16 bytes. This allows safe, zero-copy construction of `ScalarBuffer<u128>` (`StringViewArray`), `ScalarBuffer<i64/f64/u64/i32/f32>`, and `BooleanBuffer` straight over the page buffer.
2. **Arrow-native validity bitmaps (`1 = valid, 0 = null`)**: Matches Arrow's `NullBuffer` polarity directly with zero bit inversion. Unoccupied slots always keep validity = `0` and `VarSlot = 0u128` (a valid 0-byte inline view), so every slot `0..N` is valid Arrow memory even before MVCC visibility filtering.
3. **1-bit packed `Bool` columns**: Stored as LSB-first `[u64; ceil(N/64)]`, reducing boolean storage 8× relative to byte arrays and wrapping zero-copy into `arrow_array::BooleanArray`.
4. **Zero-copy Arrow projection (`PaxLeafRef::to_arrow_record_batch`)**:
   - Slices `page_buf` by byte offset (`Buffer::slice_with_length`) for each requested column only (**column projection** skips untouched columns entirely).
   - When the column itself has no overflow reference (the page count `overflow_ref_count` is 0, or a scan of the column's own descriptors finds none), `StringViewArray` / `BinaryViewArray` passes `Arc::from([page_buf.clone()])` as `buffers` and slices the raw `views` array directly — **0 heap allocations, 0 byte copies, 0 deserialization** while the scan filters the page.

### 3-Tier 16-Byte Arrow `ByteView` Variable-Length Storage ([`src/page/varlen.rs`](../src/page/varlen.rs))

Variable-length columns (`VarChar` / `VarBytes`) use Apache Arrow's exact 16-byte `ByteView` (`u128`) format:

| Tier | Size Condition | Storage Location | Arrow `buf_idx` / `offset` | Performance Property |
| :--- | :--- | :--- | :--- | :--- |
| **Inline** | `len ≤ 12 B` | Inside the 16-byte `VarSlot` (`bytes 4..16`, zero-padded) | N/A (inline) | 0 heap bytes, 0 pointer chasing, 0 fragmentation |
| **In-Page Heap** | `12 B < len ≤ page_size / 8` | Downward-growing heap at bottom of PAX leaf | `buf_idx = 0`, `offset = heap_offset` + 4-byte inline `prefix` | Zero-copy Arrow `StringViewArray` (`buffers[0] = page_buf`); fast 4-byte prefix reject; lazy compaction |
| **Overflow Chain** | `len > page_size / 8`, and the longest values of a row with more than a quarter of a page | Singly-linked chain of `OverflowPage`s | On disk: `buf_idx = u32::MAX`, `offset = first_overflow_page_id` | Supports large values; materialized into `buffers[1..]` on Arrow scan |

For exact byte offsets, bitmasks, and annotated hex dumps of every page type, see [STORAGE_FORMAT.md](STORAGE_FORMAT.md).

---

## 3. Apache Arrow Copy-on-Write Buffer Pool

A classic conflict in HTAP engines is that Apache Arrow `Buffer`s / `RecordBatch`es are **immutable and reference-counted**, whereas OLTP buffer pools must **mutate pages in place** at microsecond latency.

`fdb` resolves this using **`arrow_buffer::Buffer::into_mutable()`** inside [`PageBuf`](../src/page/mod.rs) and [`BufferPool`](../src/storage/buffer_pool.rs):

```mermaid
sequenceDiagram
    participant Scanner as Arrow Scanner
    participant BP as Arrow CoW BufferPool
    participant Writer as OLTP Writer

    Scanner->>BP: fetch_arrow_snapshot(page_id)
    BP->>BP: Shared latch -> Buffer::clone() (O(1) refcount++)
    BP-->>Scanner: Owned arrow_buffer::Buffer (latch RELEASED!)
    Note over Scanner: Filters visible slots and detaches retained values

    Writer->>BP: fetch_write(page_id) -> with_mut()
    alt strong_count == 1 (no active scan on this page)
        BP->>BP: Buffer::into_mutable() -> Ok(MutableBuffer)
        Note over BP: Mutates 64B-aligned page IN-PLACE (0 copies!)
    else strong_count > 1 (Scanner holds snapshot)
        BP->>BP: Buffer::into_mutable() -> Err(shared)
        Note over BP: Single CoW clone of page into new MutableBuffer
    end
```

### Copy-on-Write Mechanics ([`src/page/mod.rs`](../src/page/mod.rs))

Each frame stores a `RwLock<PageBuf>` whose `inner` field is an `arrow_buffer::Buffer` backed by a 64-byte-aligned allocation:

- **`PageBuf::with_mut_tracked` (used by `PageWriteGuard::with_mut`)**: Temporarily moves `self.inner` out behind an RAII `RestorePageBuffer` guard and calls `Buffer::into_mutable()`.
  - If the frame is the sole owner (`Ok(mutable)`), mutation happens in place with zero allocation and increments `BufferPoolStats::inplace_mutations`.
  - If an Arrow scan holds a cloned `Buffer` (`Err(shared)`), `PageBuf` allocates a new `MutableBuffer` of `shared.len()`, copies the page bytes once, mutates the private copy, and increments `BufferPoolStats::cow_clones`.
  - When `RestorePageBuffer` drops (including on unwind), `MutableBuffer::into()` converts the buffer back into an immutable `Buffer` with zero copies.
- **`PageBuf::try_with_mut_inplace`**: Attempts `Buffer::into_mutable()` and returns `None` without copying when shared. Quiet read-path hint stamping uses this together with `BufferPool::try_fetch_write_if_quiet` so stamping visibility hints never triggers a CoW clone or blocks a writer.
- **Empirical CoW efficiency**: Under concurrent HTAP load (2 OLTP writers + 2 continuous full Arrow scanners in `pax-bench`), **99.63%** of mutations on 32 KB pages execute **in place with zero copies** (`0.37%` CoW clone rate).

### Frame Lifecycle & Eviction Policy ([`src/storage/buffer_pool.rs`](../src/storage/buffer_pool.rs))

`BufferPool::new` clamps capacity to at least `16` frames (`cap = capacity_pages.max(16)`). A single `Mutex<PoolState>` coordinates the `page_table` (`HashMap<PageId, usize>`), `free_frames`, per-frame `FrameState`, and eviction hands, while a `Condvar` (`io_cv`) parks waiters without holding the mutex across disk I/O:

| `FrameState` | Meaning | Behaviour for concurrent requests |
| :--- | :--- | :--- |
| `Free` | Unmapped frame on `free_frames` | Claimed immediately before any eviction |
| `Ready` | Mapped to `page_id` with valid bytes | Shared/exclusive latch via `Frame::data`; evictable only when `pin_count == 0` |
| `Evicting { seq }` | Dirty victim flushing to disk | Victim stays mapped in `page_table` so concurrent fetches wait on `io_cv` instead of reading a stale disk image |
| `Loading` | Allocated to incoming `page_id` | Other threads requesting the same `page_id` wait on `io_cv` and share the single disk read |

Two eviction strategies prevent sequential scans from thrashing the OLTP working set:

- **`FetchHint::Oltp`** (point reads, internal B+ tree nodes, writes): Marks `ref_bit = true` on hit or load. Eviction runs a **2-pass Clock-Sweep** (`acquire_victim_frame`): the first pass clears `ref_bit` on unpinned `Ready` frames, and the second pass evicts the first frame with `ref_bit == false`. If every frame is pinned or in flight, returns `Err(Error::BufferPoolFull)`.
- **`FetchHint::BulkScan`** (sequential leaf scans): Loads frames with `ref_bit = false` and prefers a bounded reuse ring (`bulk_ring_cap = (cap / 8).max(2)`). It consumes genuinely free frames first, then recycles unpinned cold frames in `bulk_ring` without advancing `clock_hand` across hot OLTP pages. If an OLTP access promotes a ring frame (`ref_bit == true`), that frame graduates out of `bulk_ring`. Only when the ring is below `bulk_ring_cap` or every ring frame is pinned does `BulkScan` fall back to Clock-Sweep.
- **WAL-Before-Data**: Before `flush_victim` or `flush_all` writes any dirty page to `data.pax`, it calls `wal.sync_up_to(Lsn(frame.lsn))` under the frame latch. This holds even when `DbConfig::sync_on_commit` is `false` and even for unlogged hint-bit stamps (which advance `Frame::lsn` via `bump_wal_lsn` without mutating `PageHeader::lsn`).
- **Early writeback**: After evictions have written 1 MiB of pages to `data.pax`, `start_writeback` asks a thread of the buffer pool to let the disk begin with them (`sync_file_range` on Linux). Evictions do not wait for that thread. If it is still busy, its next call includes the new pages as well. Evicted pages would otherwise pile up in the page cache, and the next sync of a commit or checkpoint would have to wait for all of them. A second thread syncs `wal.log` at the same time, because a page can only be evicted once the log is on the disk up to its last change. Both threads start with the first request, so a database whose pages fit into the pool has neither. An error is treated like a failed sync: nothing is written until the database is opened again. Pages of temporary tables are left out, because they need not reach the disk. Freeing the pages of a cancelled index build does the same after each batch, and waits for it.

### Chunked Arrow Scans ([`crates/fdb-query/src/exec/mod.rs`](../crates/fdb-query/src/exec/mod.rs))

`Transaction::pax_cursor` and `OwnedTransaction::pax_cursor` create a `PaxRangeCursor` that snapshots a bounded chunk of leaf buffers (`FetchHint::BulkScan`) while holding the table's `smo_lock.read()`, then drops the lock before MVCC filtering, ByteView detachment, quiet hint stamping, and delivery:

- **Adaptive chunk growth**: Starts at up to 4 leaves and grows up to `ExecutionConfig::cursor_chunk_leaves` (default `64`), coalescing visible rows toward `target_batch_size` (default `4,096`) in `next_batch()` or returning per-leaf batches in `next_leaf_batch()` for small `LIMIT` early exit.
- **SMO resilience**: Each chunk advances to the last leaf's half-open `max_key` fence. An unchanged structure epoch lets the cursor follow cached sibling pointers; after a split or compaction, it re-descends to the fence from the root and trims overlap.
- **Snapshot history pinning**: Active transactions hold the GC horizon through `TxnManager`. Standalone historical snapshots (`TxnManager::snapshot_at`) do not register a horizon by themselves, but opening a `PaxRangeCursor` on one (`PaxRangeCursor::with_sweeper`, used by `scan_arrow_batches_with_sweeper` and view seeding) calls `txn_mgr.retain_history(snap.read_ts)` under `smo_lock.read()` so versions and overflow chains are not reclaimed mid-scan.
- **Morsel planning**: `Database::split_table_morsels` holds `checkpoint_gate.read()` and walks internal B+ tree nodes only (reading zero leaves for trees of height ≥ 2) to split a `RowId` range into disjoint morsels.

---

## 4. Clustered B+ Tree, Secondary Indexes & Schema Evolution

### Clustered B+ Tree ([`src/btree/mod.rs`](../src/btree/mod.rs))

Every table is a **clustered B+ tree keyed by monotonic `RowId(u64)`** (`TableHandle::allocate_row_id`), with half-open leaf fences `[min_key, max_key)`:

- **Stable `RowId`s**: Compactions and leaf splits never change a row's `RowId` and need no indirection table. On reopen after recovery, `Database::open` descends to each table's rightmost leaf to restore `next_row_id = max(catalog_next_row_id, max_existing + 1)`.
- **Unsorted slots inside leaves**: Free slots are found in $O(1)$ via `(!occupancy_bitmap[w]).trailing_zeros()`. Point lookup scans the contiguous `[u64; N]` `row_ids` array (e.g., ~2.3 KB on a 32 KB page) to collect all MVCC versions of `target_row_id` in one pass.
- **Adaptive compaction & version-co-located splits**: On `Error::PageFull`, the writer upgrades to `smo_lock.write()`, vacuums the versions that nobody sees, and rebuilds the page with an adaptive `slot_capacity` `N'` fitted to observed varlen heap density (`build_compacted`). If the row still does not fit, all versions of each `RowId` stay grouped together across the split: **80/20 right-biased** on sequential right-edge appends (~89.8% fill factor) and **byte-weight-balanced 50/50** on interior inserts, logged atomically in one `WalRecord::TreeSplit` frame.
- **Lazy schema evolution (`ALTER TABLE ADD COLUMN`)**: Appends the `ColumnDef` and increments `schema.version` in `CatalogPage` without rewriting existing leaves. Reads synthesize trailing defaults/`NULL`, while writes and vacuum lazily upgrade touched leaves. If the rows of a leaf do not fit with the added columns, `VACUUM` leaves its columns as they are, and the next insert or update in it splits it until they fit.

### Secondary B+ Tree Indexes ([`src/index/`](../src/index/))

Tables support primary-key, `UNIQUE`, and non-unique secondary B+ tree indexes (`IndexInternal` / `IndexLeaf` slotted pages) mapping order-preserving `(indexed_cols || RowId)` keys to stable `RowId`s:

- **Zero maintenance on physical movement**: Secondary indexes need no updates during PAX leaf splits, compactions, lazy schema upgrades, or updates to non-indexed columns. Readers deduplicate candidate `RowId`s and recheck predicates against the MVCC-visible PAX version.
- **Concurrency & durability**: `TableHandle::index_maintenance_lock` coordinates indexed writers (shared) against `Database::vacuum` pruning (exclusive) so a revived `(key, RowId)` entry can never be pruned concurrently. `IndexId`s are durably reserved via `WalRecord::IndexBuildBegin` before page allocation and never reused, letting crash recovery reclaim incomplete builds cleanly. The stored catalog also lists the root of an unfinished index as a pending drop, so a checkpoint can start a new log during a build. `CREATE INDEX` fills the index while others write ([details](INDEXES.md#14-how-an-index-is-built)).
- **Storage lock hierarchy**: `checkpoint_gate -> index_maintenance_lock -> unique_lock -> table smo_lock -> index smo_lock -> page latches`.

See [INDEXES.md](INDEXES.md) for key encoding per type, unique enforcement under MVCC, vacuum pruning, and optimizer selection rules.

---

## 5. Append-Only In-Page MVCC & Visibility

Every PAX leaf page stores contiguous `xmin: [u64; N]` and `xmax: [u64; N]` arrays alongside `xmin_committed_hint` and `xmax_hint` bitmaps. (`xmax_hint_bitmap` is allocated and cleared on mutations, while current visibility fast paths use `active_delete_count == 0` plus `xmin_committed_hint`.)

- **Snapshot Isolation & First-Updater-Wins ([`src/mvcc/txn.rs`](../src/mvcc/txn.rs))**: Each transaction reads against `Snapshot { own_txn_id, read_ts, active_txns, all_visible_ts }`. Modifying a row checks `xmax`; an `Active` or `Committed(ts > read_ts)` holder immediately returns `Err(Error::WriteConflict)` with no lock waits. Same-transaction updates mutate in place when space permits (`WalRecord::UpdateColumns`); cross-transaction updates append a new slot and mark the old slot's `xmax` (`WalRecord::MarkDeleted`).
- **Vectorized visibility & all-visible fast path**: `TxnManager::build_visibility(leaf, snap)` produces an Arrow `BooleanArray` mask and compact `Vec<u16>` selection vector with at most one read lock per page. When `active_delete_count == 0`, `0 < max_commit_ts <= snap.all_visible_ts`, and every occupied slot has `xmin_committed_hint` set, it skips `TxnManager` completely and copies `occupancy_bitmap` in $O(N/64)$ word ops.
- **Hint-bit sweeper ([`src/mvcc/hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs))**: Stamps committed `xmin_committed_hint` and `max_commit_ts` via three non-intrusive paths — vacuum/compaction, quiet post-scan in-place stamps, and a background thread sweeping candidate queues and resident frames without loading evicted pages or writing WAL records.
- **Garbage collection**: `VACUUM` reclaims each version that was replaced before the first reader after its creation. Readers are the active transactions and pinned historical scan cursors. An old one therefore keeps the versions that it sees, but [none that came and went later](TRANSACTIONS.md#which-versions-are-dead). `VACUUM` works in small batches and frees leaves that became empty.

See [TRANSACTIONS.md](TRANSACTIONS.md) for worked snapshot timelines, version chains, `TxnNeedsAbort`, hint-sweeper mechanics, and the full lock ordering specification.

---

## 6. WAL, Group Commit, CDC & Crash Recovery

`fdb` uses a **hybrid physiological + full-page-image (FPI)** WAL ([`src/wal/`](../src/wal/)) paired with a commit-ordered logical Z-set CDC log ([`src/cdc/`](../src/cdc/)):

```mermaid
flowchart LR
    T["TxnState::commit()\nConsolidate per-table Z-set deltas\nValidate DBSP view headroom"]
    G["commit_ddl_gate.read()"]
    S1["Stage 1: Serialize assignment\nAssign monotonic (commit_ts, lsn)\nBuffer LogicalDeltaChunk + TxnCommit"]
    S2["Stage 2: WAL durability\nLeader-follower group commit\nSingle fdatasync per sync epoch"]
    S3["Stage 3: Commit-order publication\nPublish MVCC status -> Append CDC .clog\n-> Apply live DBSP views"]
    R["Return Ok / CommittedWithDegradedCdc\n(or abort & Undo / CommitOutcomeUnknown on I/O fail)"]

    T --> G --> S1 --> S2 --> S3 --> R
```

- **Hybrid WAL records**: Small physiological frames (`InsertSlot`, `MarkDeleted`, `UpdateColumns`) keep OLTP writes compact, and have the [old bytes](TRANSACTIONS.md#a-partly-written-leaf) of what they change, so that a partly written leaf can be repaired; structural changes, overflow inserts, compactions, and checkpoints emit idempotent `PageImage` / `TreeSplit` / `Checkpoint` frames; logical changes travel as `LogicalDeltaChunk` and `LogicalDdl` frames atomic with `TxnCommit` or the committing catalog image.
- **Group commit & prefix-consistent visibility ([`src/wal/manager.rs`](../src/wal/manager.rs), [`src/db/mod.rs`](../src/db/mod.rs))**: Double-buffered leader-follower batching shares a single `fdatasync` across concurrent commits when `sync_on_commit` is enabled. Stage 3 publishes MVCC status, CDC frames, and DBSP view updates strictly in `commit_ts` order, while `TxnManager` anchors new snapshots to the contiguously published frontier.
- **Crash recovery (Analysis → Redo → logical Undo)**: `wal::recovery::recover` reconstructs transaction outcomes, replays `PageImage`/`TreeSplit` and physiological slot records newer than each page's LSN, reclaims uncommitted index builds, and relies on MVCC ownership so uncommitted inserts/deletes remain invisible until vacuumed. `Database::open` then projects any committed logical WAL tail not yet durable in `<db_dir>/cdc/`.
- **Checkpointing & two-log atomicity**: After saving the materialized views, and under an exclusive `checkpoint_gate`, `Database::checkpoint()` flushes dirty pages and syncs CDC segments + manifest *before* replacing `wal.log`, recording `cdc_flushed_commit_ts` in both the `Checkpoint` record and `MetaPage`. Active snapshots or retryable CDC degradation keep the non-truncating branch so no unprojected WAL frames are lost. Before it takes the gate, `write_before_checkpoint` writes most dirty pages and syncs `data.pax` while commits go on, also if few pages are dirty, because evicted ones may not have reached the disk yet. The sync under the gate then has little left to do.

See [TRANSACTIONS.md](TRANSACTIONS.md) for the step-by-step commit protocol, ambiguous commit outcomes, and recovery phases, and [CDC.md](CDC.md) for slot retention and two-log crash atomicity.

---

## 7. Page Size Trade-Offs (Empirical `pax-bench` Findings)

Benchmarking 20,000 rows (6 columns: `i64`, `i32`, `f64`, `bool`, inline `VarChar`, heap `VarChar`) across 16 KB, 32 KB, and 64 KB pages demonstrates why page size is configurable at database creation:

| Workload Characteristic | 16 KB | 32 KB (Default) | 64 KB |
| :--- | :---: | :---: | :---: |
| **Point Read Throughput** | **1.23M ops/s** (smallest `row_ids` scan) | 730K ops/s | 484K ops/s |
| **MVCC Point Updates** | **314K ops/s** | 289K ops/s | 152K ops/s |
| **Arrow 2-Col Projected Filtered Scan** | 2.44 ms | **0.66 ms** (~30M rows/s) | 0.90 ms |
| **HTAP Concurrent CoW Clone Rate** | 0.81% | **0.37%** | **0.34%** |
| **Checkpoint / WAL Recovery** | 25.0 ms / **7.9 ms** | **17.9 ms** / 12.5 ms | 22.6 ms / 23.5 ms |

- **Choose 16 KB** (or 8 KB) for point-lookup / high-update OLTP workloads with small rows and tight cache budgets.
- **Choose 32 KB (default)** for balanced HTAP workloads: minimizes per-page Arrow batch overhead for 30M+ rows/sec vectorized scans while maintaining ~300K updates/sec and 0.37% CoW overhead.
- **Choose 64 KB** for wide schemas, large catalog/index keys, or scan-dominant analytical workloads wanting maximum rows per Arrow `RecordBatch`.

---

## 8. Synchronous OLTP-First SQL Layer & `fdb-sql` CLI

Layer 7 ([`src/sql/`](../src/sql/), [`crates/fdb-query/src/sql/`](../crates/fdb-query/src/sql/) and [`src/bin/fdb-sql.rs`](../src/bin/fdb-sql.rs)) is a 100% synchronous SQL engine built on `sqlparser` (`PostgreSqlDialect`) with zero async runtime:

```mermaid
flowchart LR
    SQL["SQL text"] --> P["sqlparser\nAST"]
    P --> B["Binder (sql/statement/, sql/binder/)\nTyped HIR"]
    B --> L["Lower & Validate\nPlanGraph IR (crates/fdb-query/src/sql/ir/)"]
    L --> O["Stratified Optimizer (crates/fdb-query/src/sql/opt/)\n1. Simplify & Decorrelate\n2. Fixed-point Rewrites\n3. DPccp / Greedy Join Order\n4. Access Path Selection"]
    O --> PL["Physical Planner (planner.rs)"]
    PL -- "Single-row _row_id / VALUES" --> FP["OLTP Fast Paths\nPointGet / PointUpdate / PointDelete / ValuesInsert"]
    PL -- "General queries & bulk DML" --> PP["PipelinePlan (crates/fdb-query/src/exec/pipeline/)\nMorsel-driven push stages + spill"]
    FP --> EX["Executor & SqlBatchStream"]
    PP --> EX
```

**Statistics for the optimizer ([`src/db/statistics.rs`](../src/db/statistics.rs)).** Each table counts its changes. After enough of them, a write wakes the thread `fdb-statistics`, which compares the table with its last edition, and replaces its sample if statements use one. It reads one page at a time and sleeps without a timer. See [column statistics](SQL_INTERNALS.md#column-statistics-eng-6).

- **OLTP fast paths & prepared statements**: Single-row `_row_id` predicates (`PointGet`, `PointUpdate`, `PointDelete`) and `ValuesInsert` (with `ON CONFLICT DO NOTHING / DO UPDATE`) run directly against `OwnedTransaction`. `SqlSession::prepare()` caches planned `PhysicalPlan`s with per-table `(TableId, schema_version)` and per-index `(IndexId, TableId)` invalidation stamps.
- **Zero-WAL autocommit reads & MVCC sessions**: Explicit `BEGIN`/`COMMIT`/`ROLLBACK` blocks share one `OwnedTransaction` (with Halloween-safe bulk `UPDATE`/`DELETE`), while autocommit `SELECT`s release via `OwnedTransaction::finish_readonly()` without writing WAL frames.
- **Live DBSP materialized views**: `CREATE MATERIALIZED VIEW ... [REFRESH SYNC | ASYNC]` compiles any incrementalizable SQL query through the optimizer (`PlanGraph -> DbspCircuit`) into a unified out-of-core `MaterializedView` backed by `ColumnarSpine`s, queryable lock-free as a normal SQL table (`SpineScanSource`) and streamable via `open_view_cdc_reader`. Use `open_view_cdc_reader_with_snapshot` for a snapshot and signed changes at one publication boundary. For asynchronous reads, wait for the desired commit with `wait_for_view_commit_ts`. Views survive restarts: [view checkpoints](DBSP_ZSETS.md#keep-views-across-restarts) hold their state, and the CDC log supplies the changes since. A [durable view subscription](CDC.md#durable-view-subscriptions) adds a log of the view's own output: the commit hands each delta to a bounded queue, a thread per view writes and syncs it, and a delta that did not fit the queue is computed again from the checkpoint. Views created `IN MEMORY` keep their state in a bounded pool instead, their own or that of their user, and do not survive a restart. One whose query fails, or that needs more memory or time than it may use, is evicted, and the commit goes on. A view with a TTL is dropped once nobody has used it for that long.

See [SQL.md](SQL.md) for the full SQL dialect, function/operator reference, and `fdb-sql` CLI; see [SQL_INTERNALS.md](SQL_INTERNALS.md) for the rewrite catalog, decorrelation patterns, DPccp join enumeration, cost model, and a worked multi-stage query trace.

---

### Users and rights ([`src/rights/`](../src/rights/))

The boundary is between the **host**, the process that opens the database, and the **apps** whose SQL and Z-sets it runs. A user stands for an app. The host sets the user on a session, and whoever holds a `Database` can do everything. [What an app may reach](RUST_API.md#what-an-app-may-reach) lists both sides.

```mermaid
flowchart LR
    APP["SQL or Z-set of an app"] --> S["SqlSession\nwith a user"]
    R["Rights (rights/mod.rs)\nimmutable, one version per change"] --> B
    R --> W
    R --> C
    S --> B["Binder\nreadable columns, conditions, boundaries"]
    B --> O["Optimizer and pipelines"]
    S --> W["TxnState\nWritePolicy for each written row"]
    SUB["DatabaseSource::with_user"] --> C["CDC slot\ncondition as its predicate"]
    O --> E["Errors and batches\nwithout anything hidden"]
    W --> E
```

- **Reading** is limited while a statement is bound. A relation gets only the readable columns and a filter below a [boundary](SQL_INTERNALS.md#boundaries), so nothing above it runs on a hidden row. The pipelines know nothing of rights.
- **Writing** is checked in `TxnState`, which every row of SQL, a trigger or a Z-set passes. In a session with a user, writing to a table without a policy fails.
- **Statements are refused unless they are on a list,** also those that are added later.
- **A materialized view can serve several users** who read the same of its sources. `sql/view_reader.rs` compares the hashes of their rights, and a change of rights ends the readers for which they differ.
- **Results leave through few places.** `rights/errors.rs` decides what an error may say, and `ExecBatch::detached` copies batches, because Arrow arrays can share buffers with rows that a filter has removed.
- **A change of rights replaces them as a whole.** Every user for whom something changed gets a new version, which is never used again. Prepared statements, streams and ingest targets carry the version of their user and those of the creators of all ordinary views that they were bound with. `Creator::of` in [`rights/creator.rs`](../src/rights/creator.rs) is the only way to the rights of a creator, and notes whose were used. Materialized views store a hash of the rights that they were built with and are dropped if it changes, also while the database opens.
- **Rights are rows** of the internal table [`fdb_rights`](STORAGE_FORMAT.md), so recovery treats them like other data.

See [SQL_INTERNALS.md](SQL_INTERNALS.md#relations-read-by-a-user) for the steps in the binder.

### Session-owned temporary PAX tables

[SessionTempStore](../src/sql/temp_store.rs) reuses the clustered PAX tree, secondary indexes, MVCC visibility and optimizer statistics. This keeps eviction, uniqueness and scan behavior consistent across temporary and permanent tables. A session allocates its store on demand. The store owns a private spill file through its disk manager, a memory-charged buffer pool and a local transaction manager. WAL helpers take lazy record builders. With WAL disabled they skip record construction, page image copies and synchronization. Checkpoint and recovery only see the durable catalog.

The session catalog resolves temporary names first. The high bit of a table or index ID selects temporary storage. The transaction, which `ExecContext` holds as its `TableAccess`, has both snapshots and routes point reads, parallel PAX scans and index probes to the appropriate store. This lets a single pipeline join the two kinds of table. Prepared plans record the owning session and temporary schema versions. DDL that looks up a name when it runs records only whether the name was temporary. Temporary IDs come from a per-session counter, and permanent IDs stop below the high bit. A [transaction journal](TRANSACTIONS.md#session-temporary-tables) retains old roots until commit or rollback.

## 9. Vectorized Execution Pipeline & Out-of-Core Spill

Everything outside the OLTP fast paths runs as a **morsel-driven push pipeline** ([`crates/fdb-query/src/exec/pipeline/`](../crates/fdb-query/src/exec/pipeline/)) over `ExecBatch` (Arrow column arrays plus an optional `Int64Array` of Z-set weights):

- **Stages (`Source -> Op* -> Sink`)**: Sources (`PaxMorselSource`, `IndexScanSource`, `SpineScanSource`, `ValuesSource`, `SpoolSource`, `ConcatSource`, `EmptySource`) feed streaming operators (`FilterOp`, `ProjectOp`, `LimitOffsetOp`, `NegateOp`, and join probe operators) into pipeline-breaking sinks (`HashJoinBuildSink`, `HashAggregateSink`, `DistinctSink`, `SortSink`, `TopKSink`, `WindowSink`, `CteSpoolSink`, `ResultSink`).
- **Scheduling & streaming ([`scheduler.rs`](../crates/fdb-query/src/exec/pipeline/scheduler/mod.rs))**: Parallel-safe stages fan out over the database's `ExecThreadPool` ([`pool.rs`](../crates/fdb-query/src/exec/pipeline/pool.rs)), bounded by `ExecutionConfig::worker_threads`. Its threads start on first use, park between stages and are joined when the `Database` is dropped; serial stages run on the coordinator thread. Results stream lazily through `PipelineBatchIter` / `SqlBatchStream` with cooperative `CancelToken` checks. Unordered `SELECT` row order is unspecified; DML scans run serially so `RETURNING` and `INSERT ... SELECT` are deterministic.
- **Bounded memory & spilling ([`crates/fdb-query/src/exec/spill/`](../crates/fdb-query/src/exec/spill/))**: A lock-free `MemoryManager` enforces `memory_limit_bytes` with a soft `spill_trigger_ratio` via RAII `MemoryReservation` guards. Under pressure, `SortSink`/`TopKSink`/`WindowSink` spill sorted `.run` files and k-way merge (with streaming for oversized window partitions); `HashAggregateSink` and `DistinctSink` radix-partition to disk; `HashJoin` degrades to Grace hash join with recursive re-partitioning and a chunked skew fallback; `CteSpoolSink` spills sealed spools; and DBSP `ColumnarSpine`s tier into `.spine` runs bounded by `spine_mem_budget_bytes`.
- **Run files & spill isolation**: Ephemeral `.run` and `.spine` files live under `<db_dir>/tmp_spill/` (or a database-specific child of `ExecutionConfig::spill_dir`), protected by a namespace lock with orphan cleanup on `Database::open`. Checksummed `"FDBR"` Format v1 run files (see [STORAGE_FORMAT.md §8.5](STORAGE_FORMAT.md#85-columnar-run-files-run--spine-fdbr-format-v1)) carry mandatory descriptor CRCs and persisted Bloom policies, are written without `fsync` in ephemeral mode, and unlink on last handle drop.

See [EXECUTION.md](EXECUTION.md) for every operator, Grace/skew join mechanics, memory reservation transitions, and `ExecutionStats`.

---

## 10. Follow a Write or Query Through the Source

### Indexed insert through commit

1. A SQL `INSERT ... VALUES` can lower to `ValuesInsert`. The executor evaluates those values and calls `OwnedTransaction::insert`. Embedded callers use `Transaction::insert` or `OwnedTransaction::insert` on the same storage path. ([`src/sql/executor.rs`](../src/sql/executor.rs), [`src/db/mod.rs`](../src/db/mod.rs))
2. The transaction validates the row, allocates a `RowId`, and encodes secondary keys before mutating storage. Under `TableHandle::index_maintenance_lock` (shared) it checks uniqueness constraints, writes the PAX version with `xmin = own_txn_id`, and inserts secondary index entries. It records the write for rollback and buffers a `+1` logical delta when delta recording is armed. ([`src/db/mod.rs`](../src/db/mod.rs), [`src/btree/mod.rs`](../src/btree/mod.rs), [`src/index/mod.rs`](../src/index/mod.rs))
3. `TxnState::commit` consolidates buffered deltas when CDC recording or a subscribed view needs them, then validates view headroom. Stage 1 assigns `(commit_ts, lsn)` and buffers `TxnCommit` in the WAL, with `LogicalDeltaChunk` records when CDC recording is active; Stage 2 shares a WAL `fdatasync` epoch via group commit. ([`src/db/mod.rs`](../src/db/mod.rs), [`src/wal/manager.rs`](../src/wal/manager.rs))
4. Stage 3 publishes the MVCC status, appends a committed CDC frame when one was prepared, and applies subscribed DBSP views in strict `commit_ts` order. WAL recovery supplies committed CDC frames that were not yet durable in `cdc/`. ([`src/mvcc/txn.rs`](../src/mvcc/txn.rs), [`src/cdc/log.rs`](../src/cdc/log.rs), [`src/dbsp/view.rs`](../src/dbsp/view.rs), [`src/wal/recovery.rs`](../src/wal/recovery.rs))

### Ordered query through scan, sort, and spill

1. The binder resolves names into typed HIR, lowering builds a logical `PlanGraph`, and the stratified optimizer simplifies expressions, decorrelates subqueries, pushes filters, prunes columns, orders joins, and selects secondary access paths. `EXPLAIN LOGICAL` prints the optimized graph. ([`crates/fdb-query/src/sql/binder/`](../crates/fdb-query/src/sql/binder/mod.rs), [`crates/fdb-query/src/sql/ir/lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs), [`crates/fdb-query/src/sql/opt/mod.rs`](../crates/fdb-query/src/sql/opt/mod.rs))
2. The physical planner builds a `PipelinePlan` choosing `PaxMorselSource` or `IndexScanSource` feeding a `SortSink` (or `TopKSink` when `LIMIT` is present). With `LIMIT`, an index that has the order can be read instead of sorting, if that costs less. Index scans fetch candidate `RowId`s and recheck MVCC visibility and residual predicates; both emit columnar `ExecBatch`es. ([`crates/fdb-query/src/sql/planner.rs`](../crates/fdb-query/src/sql/planner.rs), [`crates/fdb-query/src/exec/pipeline/scan.rs`](../crates/fdb-query/src/exec/pipeline/scan.rs))
3. The scheduler drives batches into `SortSink`. Under memory pressure, `SortSink` writes sorted `.run` files, drops in-memory reservations, and finishes via k-way `MergeCursor` into the output stream (`SqlBatchStream` or collected `SqlResult`). ([`crates/fdb-query/src/exec/pipeline/scheduler/mod.rs`](../crates/fdb-query/src/exec/pipeline/scheduler/mod.rs), [`crates/fdb-query/src/exec/pipeline/sort/mod.rs`](../crates/fdb-query/src/exec/pipeline/sort/mod.rs), [`crates/fdb-query/src/exec/spill/merge/mod.rs`](../crates/fdb-query/src/exec/spill/merge/mod.rs), [`src/sql/executor.rs`](../src/sql/executor.rs))

---

## Related Documentation

- [Documentation index](README.md) — Task-oriented map of every guide and reference.
- [TRANSACTIONS.md](TRANSACTIONS.md) — Snapshot isolation, MVCC version chains, hint sweeper, commit protocol, recovery, and lock ordering.
- [INDEXES.md](INDEXES.md) — Order-preserving key encoding, unique enforcement under MVCC, vacuum pruning, and index scans.
- [SQL.md](SQL.md) — Complete SQL dialect, function/operator reference, type rules, and `fdb-sql` REPL guide.
- [SQL_INTERNALS.md](SQL_INTERNALS.md) — Binder, `PlanGraph` IR, rewrite catalog, decorrelation, DPccp join ordering, cost model, and lowering.
- [EXECUTION.md](EXECUTION.md) — `ExecBatch`, `VecExpr`, pipeline operators, Grace hash join, spilling, threading, and `ExecutionStats`.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — Exact byte-level specification and annotated hex dumps of pages, WAL frames, CDC segments, and `.run` files.
- [CDC.md](CDC.md) — Logical Z-set CDC log, slots, snapshot bootstrap, retention, and two-log crash atomicity.
- [DBSP_ZSETS.md](DBSP_ZSETS.md) — Algebraic Z-sets, incremental operators, and materialized view lifecycle.
- [CONFIGURATION.md](CONFIGURATION.md) & [ERRORS.md](ERRORS.md) — Exhaustive config and error-handling references.
- [GLOSSARY.md](GLOSSARY.md) — Engine terminology defined and cross-linked.
