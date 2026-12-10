# `fdb` System Architecture

`fdb` is an OLTP/HTAP storage engine written in Rust that unifies five core ideas into a single cohesive storage layer:

1. **Mutable PAX (Partition Attributes Across) leaf pages** inside a **`RowId`-clustered B+ tree** (configurable 16 KB / 32 KB default / 64 KB pages).
2. **Apache Arrow `Buffer`-backed Copy-on-Write (CoW) buffer pool**, supporting short page latches, private Arrow projections, and in-place OLTP writes.
3. **Append-only in-page MVCC** (`xmin`/`xmax` arrays + hint bitmaps) with Snapshot Isolation, First-Updater-Wins conflict detection, and vectorized visibility mask generation.
4. **Native DBSP Z-sets & Incremental View Maintenance (IVM)** layered over purely relational storage: PAX leaves carry **no** Z-set weight column, and instead every committed transaction consolidates its mutations per table into logical Z-set deltas (signed `i64` weights) that are logged atomically with `TxnCommit`, appended to the `<db_dir>/cdc/` log in strict `commit_ts` order, and published to live `DistinctView`/`GroupByView`/`JoinView` instances during commit Stage 3.
5. **A synchronous, bounded-memory vectorized query engine**: a logical `PlanGraph` IR and stratified cost-based optimizer feeding morsel-driven push pipelines, with every pipeline breaker able to spill to disk under a shared memory budget — no async runtime anywhere.

---

## 1. Layered Architecture

```mermaid
flowchart TB
    subgraph SQLInterface["Layer 7 — Synchronous OLTP-First SQL Engine & REPL"]
        SQL["SQL Engine (src/sql/)\nsqlparser -> Binder (HIR) -> PlanGraph IR (src/sql/ir/)\n-> Stratified Optimizer (src/sql/opt/) -> OLTP Fast Path or PipelinePlan -> Executor"]
        REPL["fdb-sql Interactive CLI REPL & Script Runner (src/bin/fdb-sql.rs)"]
    end

    subgraph PublicAPI["Layer 6 — Public API & Tooling"]
        DB["Database / Catalog / Schema Evolution / DROP TABLE (src/db.rs)"]
        TXN["Transaction & OwnedTransaction (Point R/W, Streaming Scans, Auto-Abort, Delta Capture)"]
        CLI["pax-inspect CLI & pax-bench Harness (src/bin/)"]
    end

    subgraph Execution["Layer 4–5 — Vectorized Arrow & DBSP Engines"]
        EXEC["Arrow Vectorized Engine (src/exec/mod.rs)\nExecBatch, ArrowPaxBatch, PaxRangeCursor, ColumnPredicate, arrow-select/arith/ord"]
        PIPE["Morsel-Driven Push Pipelines (src/exec/pipeline/)\nSource -> Op* -> Sink; scan, join, agg, sort, window, spool, scheduler"]
        SPILL["Bounded Memory & Spill (src/exec/spill/)\nMemoryManager, SpillManager, .run/.spine, MergeCursor, radix partitioning"]
        DBSP["DBSP Z-Sets & IVM (src/dbsp/)\nZSet, IndexedZSet, ArrowZSetBatch, Distinct, Join, GroupBy, Views"]
    end

    subgraph StorageCore["Layer 2–4 — Transactional PAX B+ Tree Core"]
        MVCC["MVCC TxnManager (src/mvcc/txn.rs)\nSnapshots, Conflict Check, VisibilityMask, Vacuum & Hint-Stamp Plans"]
        BTREE["Clustered B+ Tree (src/btree/mod.rs)\nOptimistic Latch Coupling, Splits, Compaction, Vacuum, Page Reclamation"]
        INDEX["Secondary B+ Trees (src/index/)\nOrder-preserving (cols then RowId) keys, MVCC recheck, own SMO protocol"]
        PAX["Arrow-Native Page Views (src/page/)\nPaxLeafRef/Mut, BTreeInternal, VarSlot (ByteView), Overflow, Meta/Catalog"]
    end

    subgraph Durability["Layer 3 — Arrow CoW Buffer Pool & Durability"]
        BP["Arrow CoW Buffer Pool (src/storage/buffer_pool.rs)\n64B-aligned arrow_buffer::Buffer Frames, RwLock, Clock-Sweep"]
        WAL["WAL & Recovery (src/wal/)\nCRC32C Framing, Analysis -> Redo -> Undo, Checkpointing"]
        CDC["Logical Z-Set CDC Log (src/cdc/)\n.clog Segments, manifest.current, Durable Slots, CdcReader"]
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
    TXN -- "Commit ArrowZSetBatch Δ" --> DBSP
    TXN -- "Committed Z-Set Δ (commit_ts order)" --> CDC
    WAL -- "Tail Projection on open()" --> CDC
    EXEC --> BTREE
    EXEC --> MVCC
    EXEC -- "View Seeding Scans (ArrowZSetBatch)" --> DBSP
    BTREE --> PAX
    PAX --> BP
    BTREE --> WAL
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
│ Column Directory ([ColumnDirEntry; num_columns], 8 B each)                 │
├────────────────────────────────────────────────────────────────────────────┤
│ 16B-Aligned Bitmaps (W = ceil(N/64) u64 words):                            │
│   occupancy | xmin_hint | xmax_hint | validity_bitmap[nullable cols]       │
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
   - When `overflow_ref_count == 0` (the common OLTP case), `StringViewArray` / `BinaryViewArray` passes `Arc::from([page_buf.clone()])` as `buffers` and slices the raw `views` array directly — **0 heap allocations, 0 byte copies, 0 deserialization**.

### 3-Tier 16-Byte Arrow `ByteView` Variable-Length Storage ([`src/page/varlen.rs`](../src/page/varlen.rs))

Variable-length columns (`VarChar` / `VarBytes`) use Apache Arrow's exact 16-byte `ByteView` (`u128`) format:

| Tier | Size Condition | Storage Location | Arrow `buf_idx` / `offset` | Performance Property |
| :--- | :--- | :--- | :--- | :--- |
| **Inline** | `len ≤ 12 B` | Inside the 16-byte `VarSlot` (`bytes 4..16`, zero-padded) | N/A (inline) | 0 heap bytes, 0 pointer chasing, 0 fragmentation |
| **In-Page Heap** | `12 B < len ≤ page_size / 8` | Downward-growing heap at bottom of PAX leaf | `buf_idx = 0`, `offset = heap_offset` + 4-byte inline `prefix` | Zero-copy Arrow `StringViewArray` (`buffers[0] = page_buf`); fast 4-byte prefix reject; lazy compaction |
| **Overflow Chain** | `len > page_size / 8` | Singly-linked chain of `OverflowPage`s | On disk: `buf_idx = u32::MAX`, `offset = first_overflow_page_id` | Supports arbitrarily large values (up to 1 GB); materialized into `buffers[1..]` on Arrow scan |

---

## 3. Apache Arrow Copy-on-Write Buffer Pool

A classic conflict in HTAP engines is that Apache Arrow `Buffer`s / `RecordBatch`es are **immutable and reference-counted**, whereas OLTP buffer pools must **mutate pages in place** at microsecond latency.

`fdb` resolves this cleanly using **`arrow_buffer::Buffer::into_mutable()`** inside [`PageBuf`](../src/page/mod.rs) and [`BufferPool`](../src/storage/buffer_pool.rs):

```mermaid
sequenceDiagram
    participant Scanner as Arrow Scanner
    participant BP as Arrow CoW BufferPool
    participant Writer as OLTP Writer

    Scanner->>BP: fetch_arrow_snapshot(page_id)
    BP->>BP: Shared latch -> Buffer::clone() (O(1) refcount++)
    BP-->>Scanner: Owned arrow_buffer::Buffer (latch RELEASED!)
    Note over Scanner: Copies visible values into a dense Arrow batch

    Writer->>BP: fetch_write(page_id) -> with_mut()
    alt strong_count == 1 (no active scan on this page)
        BP->>BP: Buffer::into_mutable() -> Ok(MutableBuffer)
        Note over BP: Mutates 64B-aligned page IN-PLACE (0 copies!)
    else strong_count > 1 (Scanner holds snapshot)
        BP->>BP: Buffer::into_mutable() -> Err(shared)
        Note over BP: Single CoW clone of 16/32 KB page — Scanner stays isolated
    end
```

### Chunked Arrow Scans

`Transaction::pax_cursor` and `OwnedTransaction::pax_cursor` borrow the transaction snapshot. `PaxRangeCursor` snapshots a bounded chunk of leaf buffers while holding the table structure read lock. The lock is released before filtering, detaching, quiet hint stamping and delivery to the consumer. Each chunk advances to the last half-open upper fence. An unchanged structure epoch permits cached sibling continuation. After a split or compaction, the cursor resolves the same fence from the root and trims any overlap.

Only selected slots are used to read overflow chains. Active transaction snapshots prevent reclamation of versions visible to the reader. View seeding reads a historical `read_ts` via `TxnManager::snapshot_at`, which registers nothing with that horizon. History that was reclaimed before a scan started remains unavailable. Arrow output owns its fixed-width data and any string or binary payloads it retains.

`DbConfig::exec` holds the execution config. Its `cursor_chunk_leaves` defaults to 64 and `target_batch_size` defaults to 4,096 rows. The leaf chunk starts at up to four pages, then grows to the configured cap. Use `next_batch` for coalesced output or `next_leaf_batch` for per-leaf delivery. Eligible small SQL limits use per-leaf delivery to stop after filtering. View seeding shares the configured chunk bound and turns each visible per-leaf batch into an `ArrowZSetBatch` whose weights are all `+1` (`ArrowZSetBatch::from_unweighted`).

`worker_threads` defaults to the available parallelism. Database open requires positive worker, batch, and chunk sizes. Execution config also defines the memory and spill budget: the memory limit defaults to 512 MiB, the spill trigger ratio to 0.75, and the per-Spine budget to 32 MiB. A `spill_dir` of `None` specifies the database-local `tmp_spill` directory. Spilling is live for every pipeline breaker — see [§9](#9-vectorized-execution-pipeline--out-of-core-spill); the per-Spine budget is reserved for durable DBSP spines.

`Database::split_table_morsels` holds the checkpoint read gate through table lookup and planning. It partitions a half-open range into disjoint morsels and estimates row and leaf counts. For trees of height two or more, planning visits internal nodes without reading leaf pages. The storage lock order places the checkpoint gate before table index maintenance and uniqueness locks, then table and index structure locks, then page latches.

### Buffer Pool Mechanics

- **Frame metadata.** Each frame holds its page buffer, pin count, reference bit, dirty bit and WAL watermark.
- **Concurrent I/O.** Frame states distinguish free, ready, evicting and loading frames. Page reads and dirty writeback happen outside the pool-state mutex. Requests for the same in-flight page wait on a condition variable. Dirty victims remain mapped through writeback so readers cannot fetch an older disk image.
- **Eviction policy.** Point and internal-node reads use `FetchHint::Oltp` and the Clock-Sweep policy. `FetchHint::BulkScan` reads leaf snapshots without setting the hot reference bit and reuses a bounded ring of `max(capacity / 8, 2)` frames when free frames run out. Pinned frames are excluded from eviction.
- **WAL-Before-Data Rule**: Before evicting or flushing any dirty frame, `BufferPool` syncs the WAL through the page’s LSN before writing it to `data.pax`. This applies even when commits themselves use asynchronous WAL flushing.
- **Empirical CoW Efficiency**: Under concurrent HTAP load (2 OLTP writers + 2 continuous full Arrow scanners in `pax-bench`), **99.63%** of mutations on 32 KB pages execute **in-place with zero copies** (`0.37%` CoW clone rate).

---

## 4. Clustered B+ Tree, Splits, Free Space & Stable Row IDs

### Stable Row Identifiers
Every table is organized as a **clustered B+ tree keyed directly by monotonic `RowId(u64)`** (`TableHandle::allocate_row_id`). Leaf pages carry half-open fence keys `[min_key, max_key)`.
- Moving a row to another slot during compaction or across pages during a split **never changes its `RowId`** and requires **zero external indirection tables**.
- After crash recovery, `Database::open` descends to each table's rightmost leaf (`RowId(u64::MAX)`) to restore `next_row_id = max(catalog_next_row_id, max_existing + 1)`, eliminating per-insert catalog writes while guaranteeing non-colliding `RowId`s.

### Unsorted Slots Within PAX Leaves
Keeping `K + 3` column arrays sorted by `RowId` on every insert would require `K + 3` `memmove`s per insert. Instead:
- Slots inside a PAX leaf are **unsorted**; free slots are allocated in $O(1)$ via `(!occupancy_bitmap[w]).trailing_zeros()`.
- Point lookup scans the contiguous `[u64; N]` `row_ids` array (e.g., 288 `u64`s = 2.3 KB = 36 cache lines on a 32 KB page — ~30 ns), collecting all MVCC version slots matching `target_row_id` in one pass.

### Free Space, Adaptive Capacity `N`, and Leaf Splits
When an insert or cross-txn update encounters `Error::PageFull` (either no free slot or insufficient local heap space):
1. **Upgrade to `smo_lock.write()`** (normal reads and non-splitting writes hold `smo_lock.read()` + per-page latches, making B+ tree latching 100% deadlock-free).
2. **Step 1 — In-Page Vacuum & Adaptive Compaction**: Reclaim dead MVCC versions below `oldest_active_read_ts()`, free their overflow chains, and rebuild the page via `build_compacted`. Because each PAX page is self-describing (`slot_capacity` + `ColumnDirEntry` offsets stored in the page header), compaction computes an **adaptive `slot_capacity` `N'`** from the page's actual observed average heap bytes per varlen column — preventing stranded slots or stranded heap on skewed workloads!
3. **Step 2 — Version-Co-Located Leaf Split**: If the row still does not fit:
   - Group all occupied slots by `RowId` in a `BTreeMap<RowId, Vec<u16>>` so **all MVCC versions of a `RowId` stay together on the same side of the split**.
   - **80/20 right-biased split** when inserting at the right edge (`insert_hint >= last_key` and `groups.len() >= 4`), achieving **~89.8% fill factor** on sequential OLTP workloads (vs ~50% for naive midpoint splits).
   - **Byte-weight balanced 50/50 split** for random/interior inserts so skewed varlen rows split evenly by byte volume.
   - Stage the leaf, sibling, and internal page changes. Log their full images and any new root together in one `WalRecord::TreeSplit` frame before installing the pages.

### Lazy Schema Evolution (`ALTER TABLE ADD COLUMN`)
- `alter_table_add_column` appends the new `ColumnDef` (with default value or `NULL`), increments `schema.version`, and persists `CatalogPage`.
- Existing PAX leaf pages retain their older `num_columns` and `schema_version` without an expensive full-table rewrite:
  - **Reads & Arrow scans** serve columns `0..page.num_columns` directly from the page and synthesize the default/`NULL` for trailing columns.
  - **Writes & vacuum** detect `page.num_columns < schema.columns.len()` and lazily compact/upgrade that page to the latest schema version.

---

## 5. Append-Only In-Page MVCC

Every PAX leaf page stores contiguous `xmin: [u64; N]` and `xmax: [u64; N]` arrays alongside `xmin_committed_hint` and `xmax_committed_hint` bitmaps.

### Snapshot Isolation Rules ([`src/mvcc/txn.rs`](../src/mvcc/txn.rs))
A transaction starts with `Snapshot { own_txn_id, read_ts, active_txns }`. An occupied slot `s` is visible iff:
- **Created visibly**: `xmin == own_txn_id`, OR (`xmin ∉ active_txns` AND `status(xmin) == Committed(ts)` with `ts <= read_ts`).
- **Not deleted visibly**: `xmax == 0`, OR `status(xmax) == Aborted`, OR (`xmax != own_txn_id` AND (`xmax ∈ active_txns` OR `status(xmax) == Active` OR `status(xmax) == Committed(ts)` with `ts > read_ts`)).

### Updates, Deletes & Conflicts
- **First-Updater-Wins conflict detection**: Before modifying a visible slot, `check_modifiable` verifies `xmax` is `0` or `Aborted`. If another `Active` transaction or a `Committed(ts > snap.read_ts)` transaction already wrote `xmax`, the operation immediately returns `Err(Error::WriteConflict)` (deadlock-free Snapshot Isolation).
- **Same-transaction in-place update**: If `xmin[slot] == own_txn_id && xmax[slot] == 0` and the new values fit locally, `update_row` mutates the slot **in-place** (logging `WalRecord::UpdateColumns` with the changed column indices and values), avoiding slot churn within a single transaction.
- **Cross-transaction MVCC update**: Marks the old slot's `xmax = own_txn_id` (`WalRecord::MarkDeleted`) and appends a new slot with `xmin = own_txn_id` on the same leaf (or splits if full). An operational failure during this sequence requires transaction abort.
- **Deletes**: Set `xmax[slot] = own_txn_id` without moving column data.
- **Explicit abort**: Mark the transaction aborted and resolve each touched row by table and `RowId` to clear its inserts and deletion marks on their current page.
- **Garbage Collection Horizon**: `TxnManager::oldest_active_read_ts()` computes the minimum `read_ts` across all active transactions. Vacuum only reclaims slots where `xmin` is `Aborted` or `xmax` committed strictly before `oldest_active_read_ts()`.

### Vectorized Visibility Generation & Background Hint-Bit Sweeper
`TxnManager::build_visibility(leaf, snap)` acquires the `TxnManager` read lock **once per page** (not per row!) and outputs:
- `arrow_mask: BooleanArray` (backed by a packed `u64` bitmap) directly consumable by `arrow_select::filter::filter_record_batch`.
- `selection: Vec<u16>` compact selection vector of visible slot indices.
- **All-visible fast path ($O(N/64)$)**: Each `Snapshot` records `all_visible_ts = min(read_ts, min_committing_ts - 1)`, guaranteeing no transaction in `snap.active_txns` can ever commit at `<= all_visible_ts`. If `active_delete_count == 0`, `max_commit_ts > 0 && max_commit_ts <= snap.all_visible_ts`, and every occupied slot has `xmin_committed_hint` set, `build_visibility` skips the `TxnManager` lock and per-row `HashMap` lookups completely—copying `occupancy_bitmap` directly in $O(N/64)$ word ops even during concurrent HTAP scans.
- **Lazy & Background Hint-Bit Sweeper ([`src/mvcc/hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs))**:
  - **Vacuum & compaction** stamp committed `xmin_committed_hint` / `max_commit_ts` (and clear crash-aborted `xmax` marks) while already holding the exclusive leaf latch.
  - **Quiet reads** (`scan_arrow_batches` / `scan_arrow_batches_streaming`) attempt a non-blocking, zero-CoW in-place stamp (`try_fetch_write_if_quiet` + `try_with_mut_inplace`) after dropping their `arrow_buffer::Buffer` snapshot, falling back to the background candidate queue if the page is busy.
  - **Background sweeper thread** drains committed/read-queued candidate leaves and periodically sweeps resident buffer-pool frames via clock hand without loading evicted pages from disk or writing WAL records. WAL-before-data durability is preserved even when `sync_on_commit == false` by advancing only the in-memory `Frame::lsn` watermark (`bump_wal_lsn`) to the highest stamped `commit_lsn` without mutating `PageHeader::lsn`.

---

## 6. WAL, Checkpointing & Crash Recovery

`fdb` uses a **hybrid physiological + full-page-image (FPI)** WAL protocol ([`src/wal/`](../src/wal/)):

| Operation | WAL Record | Rationale |
| :--- | :--- | :--- |
| Standard Insert / Delete / Same-Txn Update | `InsertSlot`, `MarkDeleted`, `UpdateColumns` | Tiny physiological records (tens of bytes) keep OLTP commit latency minimal |
| Logical Z-Set CDC delta / DDL event | `LogicalDeltaChunk`, `LogicalDdl` | Bounded delta chunks are appended in the same atomic frame batch as `TxnCommit`, and a DDL event immediately before its committing catalog image, so a committed change can never lose its CDC event |
| Overflow-Containing Row Insert | `InsertSlot(txn_id, values=[])` + `PageImage(leaf)` | The full image preserves exact overflow references. Transaction status governs visibility. |
| Compaction, overflow, and catalog | `PageImage` | Full images allow idempotent replay |
| B+ tree split | `TreeSplit` | A single frame records the full structural change |
| Transaction Outcome | `TxnCommit { txn_id, commit_ts }`, `TxnAbort { txn_id }` | Defines exact MVCC commit visibility and recovery undo set |
| Checkpoint | `Checkpoint` and meta `PageImage` | Persist transaction outcomes and a backup of the meta page |

### Group Commit WAL & Pipelined Commits ([`src/wal/manager.rs`](../src/wal/manager.rs), [`src/db.rs`](../src/db.rs))

If commit I/O fails after the commit marker is buffered, FDB syncs an abort marker before
returning a definite failure and undoing the transaction's row versions. A second I/O failure
returns `CommitOutcomeUnknown` and leaves the affected versions for reopen and WAL replay.
The abort marker can reach storage after the error, so callers should determine the outcome
after recovery before retrying the transaction.

When `sync_on_commit` is enabled (the default), concurrent `Transaction::commit()` and `OwnedTransaction::commit()` calls batch their `fdatasync` syscalls into a single disk sync per epoch:

1. **Double-Buffered Leader-Follower `WalManager`**: Separates the short-lived `append_buf` lock from disk I/O (`io_file`) and epoch coordination (`sync_coord` + `Condvar`). Threads buffer WAL frames during `fdatasync`. A write-only spill waits for the file lock if the buffer crosses its threshold. Followers can share sync epochs, and the optional linger window starts when there is already evidence of another arrival.
2. **Three-Stage Concurrent Commit Pipeline**: `Database` uses a shared/exclusive `commit_ddl_gate` (draining in-flight commits for DDL and view registration/drop), assigns monotonic `(commit_ts, lsn)` pairs in Stage 1, syncs WAL in Stage 2, and publishes MVCC status and DBSP deltas in `commit_ts` order in Stage 3. Group commit releases the assignment lock before sync. The disabled mode holds it through publication.
3. **Prefix-Consistent MVCC & DBSP View Headroom**: `TxnManager` anchors `begin()` snapshots and `latest_commit_ts()` to the contiguously published commit frontier (preserving a hole-free CDC `commit_ts` timeline and the $O(N/64)$ hint-bit fast path), while `GroupByView` reserves checked `i64` headroom optimistically (falling back to serialized exact validation near `i64::MIN`/`i64::MAX`) so tables with live `COUNT`/`SUM(BIGINT)` views still batch `fdatasync`s cleanly.

The exact aggregate fallback drains prior reservations before preparing and keeps the view's
writer reservation and registry subscription stable through publication. View readers can still
take a snapshot during the WAL sync.

### Crash Recovery and Checkpointing

1. **Analysis** reconstructs transaction outcomes from valid WAL frames and classifies incomplete transactions as aborted.
2. **Redo** restores page images and tree roots, then applies slot records newer than each page’s LSN. A page’s LSN advances after successful replay.
3. **Undo** uses MVCC ownership. Aborted inserts are invisible, aborted deletes have no effect, and vacuum reclaims the aborted versions.

A writable handle holds an exclusive `fdb.lock` file lock for the database lifetime. Checkpointing holds a database-wide write gate while it flushes the WAL and data pages, captures transaction outcomes, and installs the checkpoint. With active transactions, the checkpoint is appended. Otherwise, a synced replacement WAL is renamed into place and the directory is synced before updating the data-file meta page.

Checkpointing is interlocked with the logical CDC log, because `wal.log` is the only durable
source for logical frames that `cdc/` has not yet absorbed:
- The checkpoint flushes and fsyncs CDC segments and the manifest **before** truncating
  `wal.log`, and records the resulting `cdc_flushed_commit_ts` in both the `Checkpoint` WAL
  record and the meta page.
- `Database::open` projects the committed logical tail of `wal.log` into `cdc/` after recovery,
  so a crash between a commit's WAL sync and its segment append loses nothing.
- While the CDC log is *retryably* degraded (an I/O-class failure left part of that tail
  unprojected), the checkpoint takes the non-truncating branch: truncating would convert a
  transient failure into a permanent gap in the stream. `wal.log` grows until a reopen heals it,
  which is observable through `CdcStats::degraded_retryable`.

See [`CDC.md`](CDC.md) for the full two-log atomicity argument.

---

## 7. Page Size Trade-Offs (Empirical `pax-bench` Findings)

Benchmarking 20,000 rows (6 columns: `i64`, `i32`, `f64`, `bool`, inline `VarChar`, heap `VarChar`) across 16 KB, 32 KB, and 64 KB pages demonstrates why page size is runtime-configurable:

| Workload Characteristic | 16 KB | 32 KB (Default) | 64 KB |
| :--- | :---: | :---: | :---: |
| **Point Read Throughput** | **1.23M ops/s** (smallest `row_ids` scan) | 730K ops/s | 484K ops/s |
| **MVCC Point Updates** | **314K ops/s** | 289K ops/s | 152K ops/s |
| **Arrow 2-Col Projected Filtered Scan** | 2.44 ms | **0.66 ms** (~30M rows/s) | 0.90 ms |
| **HTAP Concurrent CoW Clone Rate** | 0.81% | **0.37%** | **0.34%** |
| **Checkpoint / WAL Recovery** | 25.0 ms / **7.9 ms** | **17.9 ms** / 12.5 ms | 22.6 ms / 23.5 ms |

- **Choose 16 KB** for pure point-lookup / high-update OLTP workloads with small rows.
- **Choose 32 KB (default)** for balanced HTAP workloads: minimizes per-page Arrow batch overhead for 30M+ rows/sec vectorized scans while maintaining ~300K updates/sec and 0.37% CoW overhead.
- **Choose 64 KB** for wide schemas or scan-dominant analytical workloads wanting maximum rows per Arrow `RecordBatch`.

---

## 8. Synchronous OLTP-First SQL Layer & `fdb-sql` CLI

Layer 7 ([`src/sql/`](../src/sql/) and [`src/bin/fdb-sql.rs`](../src/bin/fdb-sql.rs)) provides a 100% synchronous SQL front-end and execution engine built on `sqlparser` (`PostgreSqlDialect`) with zero async runtime overhead:
- **Secondary B+ Tree Indexes ([`src/index/`](../src/index/))**: Every table supports primary-key, unique, and non-unique secondary B+ tree indexes (`IndexInternal`/`IndexLeaf` slotted pages) mapping order-preserving `(indexed_cols || RowId)` keys directly to stable `RowId`s. Secondary indexes require zero updates during PAX leaf compactions, lazy schema upgrades, leaf splits, or updates to non-indexed columns; reads deduplicate candidate `RowId`s and recheck predicates against the MVCC-visible PAX version.
  - **Index maintenance protocol**: MVCC recheck can discard a surplus candidate but cannot reconstruct a missing one, so secondary completeness is an invariant spanning *three* operations — the base-row write, the secondary insert, and vacuum's prune — that each take different latches. `TableHandle::index_maintenance_lock` spans all three: indexed writers hold it **shared** across uniqueness validation, the base write and the secondary inserts, and `Database::vacuum` holds it **exclusively** across its liveness decision and the prune that acts on it. Without that exclusion a writer can revive a `(key, RowId)` pair in between, take the idempotent no-op path on the still-present stale entry, and have the prune delete an entry that is live again. Lock order is `checkpoint_gate -> index_maintenance_lock -> unique_lock -> table smo_lock -> index smo_lock -> page latches`.
  - **Index DDL lifecycle**: `IndexId`s are reserved (and durably recorded with an `IndexBuildBegin` WAL frame) *before* a build allocates its first page, and never reused — so a failed build, or an index dropped together with its table, can never hand its identity to a later index whose root would then be replaced by the older incarnation's split records during recovery. Recovery reclaims the pages of any build that never reached the durable catalog, and index DDL validates the prospective serialized catalog *before* publishing anything into the live catalog maps.
- **OLTP Fast Paths, Index Scans & Prepared Statements**: Single-row `_row_id` predicates (`PointGet`, `PointUpdate`, `PointDelete`), secondary-index `IndexScan` / `IndexNestedLoopJoin`, and `ValuesInsert` (with `ON CONFLICT DO NOTHING / DO UPDATE` upserts) execute directly against `OwnedTransaction` without unnecessary full-table scans. `SqlSession::prepare()` caches planned `PhysicalPlan`s with per-table `(TableId, schema_version)` and per-index `(IndexId, TableId)` invalidation stamps.
- **Vectorized PAX Scan Pushdown**: Table scans push minimal column projections, B+ tree `RowId` range bounds, vectorized `ColumnPredicate` filters, and early `LIMIT` termination into `scan_arrow_batches_streaming`.
- **Zero-WAL Autocommit Reads & MVCC Sessions**: Explicit `BEGIN`/`COMMIT`/`ROLLBACK` blocks share a single `OwnedTransaction` Snapshot Isolation view (with First-Updater-Wins conflict detection and Halloween-safe bulk `UPDATE`/`DELETE`), while autocommit `SELECT`s pin the GC horizon and release via `TxnManager::finish_readonly()` without writing WAL frames.
- **Live DBSP Views**: `CREATE MATERIALIZED VIEW` compiles `SELECT DISTINCT`, `GROUP BY` aggregations, and two-table `INNER JOIN`s directly into live `DistinctView`, `GroupByView`, and `JoinView` instances queryable as normal SQL tables.

See [SQL.md](SQL.md) for the complete SQL dialect reference, planner rules, library examples, and `fdb-sql` REPL documentation.

---

## 9. Vectorized Execution Pipeline & Out-of-Core Spill

Everything that is not an OLTP fast path executes as a **morsel-driven push pipeline**
([`src/exec/pipeline/`](../src/exec/pipeline/)). A `PipelinePlan` is a graph of stages, each a
`Source -> Op* -> Sink` chain over `ExecBatch` (the universal columnar unit: Arrow arrays plus an
optional `Int64Array` of Z-set weights).

- **Sources** ([`scan.rs`](../src/exec/pipeline/scan.rs)): `PaxMorselSource` claims disjoint
  `RowId` morsels from `Database::split_table_morsels` (which walks internal nodes only, so
  planning reads no leaves for trees of height ≥ 2), plus `IndexScanSource`, `ValuesSource`,
  `ViewScanSource`, `ConcatSource` and `EmptySource`.
- **Operators**: `FilterOp`, `ProjectOp`, `LimitOffsetOp`, `NegateOp`, and the probe sides of
  hash, nested-loop and index-nested-loop joins.
- **Sinks** (pipeline breakers): `HashJoinBuildSink`, `HashAggregateSink`, `DistinctSink`,
  `SortSink`, `TopKSink`, `WindowSink`, `CteSpoolSink`, `ResultSink`.
- **Scheduling** ([`scheduler.rs`](../src/exec/pipeline/scheduler.rs)): worker fan-out via
  `std::thread::scope`, bounded by `ExecutionConfig::worker_threads`. Operators that cannot run
  in parallel report so and the stage runs on a single coordinator thread. Results are delivered
  lazily through `PipelineBatchIter` / `SqlBatchStream`, which honours a `CancelToken`.

Because a `SELECT` without `ORDER BY` is served by parallel workers emitting batches in claim
order, its row order is unspecified. DML scans are pinned to scan order instead, so
`UPDATE`/`DELETE ... RETURNING` and `INSERT INTO t SELECT ...` are deterministic.

### Bounded Memory & Spilling ([`src/exec/spill/`](../src/exec/spill/))

A lock-free `MemoryManager` owned by `Database` tracks `used`/`peak` bytes against
`memory_limit_bytes`, with a soft `spill_trigger_bytes = limit * spill_trigger_ratio`. Operators
hold RAII `MemoryReservation` guards, so bytes are released on normal completion, error,
cancellation, an early `LIMIT` stop, or a dropped stream alike.

Growing a reservation returns one of three outcomes: proceed, **should spill**, or
`Error::MemoryLimitExceeded` when even spilling cannot make room. On "should spill" an operator
flushes its buffered state to disk, releases its reservation, and retries:

- `SortSink` / `TopKSink` / `WindowSink` write sorted `.run` files and finish with a k-way merge;
  an oversized window partition streams rather than materializing.
- `HashAggregateSink` and `DistinctSink` partition by hash and consolidate partition-at-a-time —
  `DistinctSink` in Z-set mode, summing weights and eliminating zeros.
- `HashJoin` degrades to a **Grace hash join** with recursive re-partitioning and a chunked
  fallback for skewed keys, emitting incrementally at one-partition memory cost.
- `CteSpoolSink` backs a sealed spool with memory, spilled runs, or a lazy sorted merge.

Spill files live in `<db_dir>/tmp_spill/` by default or in a database-specific child of
`ExecutionConfig::spill_dir`. The namespace lock protects live spills and scopes orphan cleanup
on `Database::open`. Files are written without `fsync` and unlinked when their last file handle
drops. The `.run` format — a checksummed header, schema and sort
descriptor, `ColumnarBlock` data blocks, a sparse block index with per-block min/max keys, and an
optional blocked Bloom filter — is specified in
[`STORAGE_FORMAT.md` §8.5](STORAGE_FORMAT.md#85-columnar-run-files-run--spine-fdbr-format-v1) and
is shared with durable DBSP spine runs. `ExecutionStats` reports `peak_memory_bytes`,
`bytes_spilled`, and `spill_files_created` per query.

---

## Related Documentation
- [SQL.md](SQL.md) — Synchronous OLTP-first SQL engine architecture, dialect reference, OLTP fast paths, SQL ↔ DBSP views, and `fdb-sql` CLI REPL guide.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — Exact byte-level binary specification of all page types and WAL frames.
- [CDC.md](CDC.md) — Logical Z-set CDC log: commit path, durable slots and readers, gap-free snapshot bootstrap, retention, and crash atomicity.
- [DBSP_ZSETS.md](DBSP_ZSETS.md) — Mathematical & systems guide to DBSP Z-sets and incremental views.
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) — Full implementation plan, architectural decision records (ADRs), and roadmap.
