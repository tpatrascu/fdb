# Phase 4A Implementation Plan: Format v1 Clean-Slate Storage & Pure Z-Set Logical CDC Log

Implements **Phase 4A** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§1, §3.5, §8.2, §9, §11, §12).

No backwards compatibility will be preserved with prior on-disk formats (v1–v3), legacy WAL record variants, or B+ tree weighted-table APIs. All storage pages, WAL records, catalog metadata, and CDC segments cut over cleanly to **Format v1** (`FORMAT_VERSION = 1`), with **Option A** unchanged for two-log atomicity (1 group `fdatasync` via `wal.log` → commit-ordered `CdcLog` projection).

---

## Goal Description

1. **Pure Relational PAX B+ Tree (Format v1 Clean-Slate, §3.5):**
   - Strip `weights: [i64; N]` from `PaxLeaf` (reclaiming 8 bytes/slot across data pages and buffer-pool frames) and remove all B+ tree Z-set weight plumbing (`insert_weighted`, `add_weight`, `WeightUpdateOutcome`, `Row::weight`, `TableColRef::Weight`, `_weight`, `include_weight`, `TxnManager::build_diff_weights`, `diff_zset_batches`, weighted base-table `snapshot_zset`).
   - Reset `FORMAT_VERSION` to `1` in `MetaPageData`, extend `MetaPageData` with `next_view_id: u32` and `cdc_flushed_commit_ts: u64`, and extend `CatalogData` with `views: Vec<ViewCatalogEntry>` (ready for Phase 6 durable views without a second format bump).
   - Delete all legacy WAL compatibility records (`UpdateInPlace`, `LeafSplit`, `UpdateWeight`, `InsertSlot.weight`), renumber `WalRecordType` cleanly starting at `1`, and add `WalRecord::LogicalDeltaChunk`, `WalRecord::LogicalDdl`, and `cdc_flushed_commit_ts` on `WalRecord::Checkpoint`.
2. **Shared Columnar Block Codec (§8.2):**
   - Implement a reusable, CRC32C-checksummed Arrow-aligned columnar block codec supporting all `fdb` `DataType`s + optional `weights: [i64; N]` (and optional encoded keys for Phase 4B/5 `.run`/`.spine` files), shared directly by `.clog` CDC segments now and by `.run`/`.spine` runs in Phases 4B–5.
3. **Pure Z-Set Logical CDC Log (`src/cdc/`, §9 — Enabled by Default):**
   - Implement `CdcBatch` / `CdcEntry::{ZSetDelta, Ddl}` (no `row_ids`, no classical `Insert`/`Update`/`Delete` envelopes; in-transaction tuple consolidation eliminates `(v, +1) + (v, -1) = 0` before logging).
   - Store committed frames in segmented `cdc/seg_NNNNNNNNNNNNNNNN.clog` files (exactly 16 zero-padded digits; rotating at 64 MiB default) with sparse `commit_ts` index footers for $O(\log S + \log B)$ seek and an atomic `cdc/manifest.current` (segments, `flushed_commit_ts`, durable `CdcSlotMeta`).
   - Provide a 100% synchronous public CDC API (`CdcReader::next_batch`, `next_batch_blocking(timeout)`, gap-free `create_cdc_slot_with_snapshot`, `open_cdc_reader`, `open_cdc_slot`, `ack_cdc_slot`, `drop_cdc_slot`).
4. **Two-Log Atomicity & Crash-Safe Recovery (Option A, §9.3):**
   - **Stage 1 (`commit_assign_lock`):** Pre-encode consolidated Z-set deltas before taking the lock; reserve `commit_ts`, atomically append `LogicalDeltaChunk`(s) + `TxnCommit` into `wal.log`.
   - **Stage 2 (unlocked):** Single group `wal.flush_up_to(commit_lsn)` (`fdatasync`).
   - **Stage 3 (`commit_publish_state`, strict `commit_ts` order):** Publish `TxnStatus::Committed`, append the committed `CdcBatch` to `CdcLog` + notify `Condvar`, and apply synchronous views.
   - **DDL emission:** Under `commit_ddl_gate.write()`, reserve a monotonic system `commit_ts`, append `WalRecord::LogicalDdl` before the single DDL WAL flush, and append the `CdcEntry::Ddl` frame to `CdcLog`.
   - **Checkpoint:** Flush & `fsync` `CdcLog` up to `latest_commit_ts` and persist `cdc/manifest.current` **before** truncating `wal.log`.
   - **Recovery (`Database::open`):** Truncate any torn `.clog` tail → run physical WAL recovery collecting committed `LogicalDeltaChunk`s and `LogicalDdl`s with `commit_ts > cdc_last_ts` → project `(cdc_last_ts, wal_latest_commit_ts]` into `CdcLog` in strict `commit_ts` order and `fsync`.
   - **GC Isolation:** `CdcLog` segment retention pins only to `min(durable CDC slots, durable view checkpoints)` (capped by `max_retention_bytes`), while OLTP `Database::vacuum` tracks `TxnManager::oldest_active_read_ts()` exclusively.

---

## Architecture & Key Invariants

### 1. Lock Hierarchy (Strictly Acyclic)
Extends the existing lock hierarchy in [`src/btree/mod.rs`](file:///home/gigid/dev/fdb/src/btree/mod.rs#L9-L22) and [`src/db.rs`](file:///home/gigid/dev/fdb/src/db.rs#L143-L156):

```text
checkpoint_gate
  -> commit_ddl_gate
       -> catalog_persist_lock -> catalog -> TableHandle::schema
       -> view_fallback_lock
            -> commit_assign_lock -> txn_mgr.state / wal (sync_coord -> io_file -> append_buf)
            -> commit_publish_state -> txn_mgr.state / cdc_log.write_state / views
       -> index_maintenance_lock -> unique_lock -> TableHandle::smo_lock -> IndexHandle::smo_lock -> page latches
```

- `cdc_log.write_state` is a **leaf** below `commit_publish_state` (Stage 3) and `checkpoint_gate.write()` (`checkpoint()`). `CdcLog` never calls back into `Database`, `TxnManager`, `WalManager`, or `BufferPool`.
- `CdcReader` opens sealed segments read-only using independent `File` descriptors (`pread`) and acquires `cdc_log.state` briefly only to check `last_commit_ts`, read the manifest segment list, or wait on `cdc_log.notify_cv` — never blocking Stage 3 appends across disk reads.
- Pre-encoding `LogicalDeltaChunk` bytes happens **before** acquiring `commit_assign_lock`, so `commit_assign_lock` hold time stays in the nanosecond range.

### 2. Crash-Consistency Matrix (Option A)

| Crash Point | On-Disk State After Crash | Recovery Action in `Database::open()` |
| :--- | :--- | :--- |
| **C1:** After `LogicalDeltaChunk`, before `TxnCommit` durable | Uncommitted chunks in `wal.log`; nothing in `cdc/` | WAL analysis marks `txn_id` aborted and discards its chunks. Zero impact on `data.pax` or `cdc/`. |
| **C2:** After `TxnCommit` durable, before Stage 3 appends to `cdc/` | `TxnCommit(T)` durable in `wal.log`; `cdc/` ends at `T - 1` | WAL recovery collects committed chunks for `(cdc_last_ts, wal_latest_ts]` and projects them into `cdc/` in strict `commit_ts` order, then `fsync`s `cdc/`. |
| **C3:** Mid-append to active `.clog` segment (torn frame) | Partial or CRC-invalid tail bytes in active `.clog` | `CdcLog::open` validates frames from segment start, truncates to last intact frame (`cdc_last_ts`), and WAL recovery projects any committed tail `(cdc_last_ts, wal_latest_ts]`. |
| **C4:** Mid-`Database::checkpoint()` before `wal.log` truncation | `cdc/` already fsynced up to `latest_ts`; `wal.log` intact | `CdcLog` already has frames up to `latest_ts`; WAL recovery finds `wal_latest_ts <= cdc_last_ts` (no-op tail projection). **The observable outcome is identical to a completed `checkpoint()`** — the un-truncated `wal.log` can only re-offer frames `cdc/` already holds — so the obligation this row creates is *post-checkpoint stream continuity across the truncation*, verified without a `checkpoint()`-abort injection point (see Component 6, *Crash-Recovery Matrix Tests*, C4). |
| **C5:** Mid-`cdc/manifest.current` write | Orphaned `manifest.<seq>.tmp` alongside intact `manifest.current` | `CdcLog::open` removes `.tmp` files, loads `manifest.current`, and scans the active tail segment beyond `flushed_commit_ts` to reconcile any frames flushed after the manifest. |
| **C6:** Mid-DDL (`create_table` / `add_column` / `drop_table`) | Either both catalog image & `LogicalDdl` are durable in `wal.log`, or neither is | `LogicalDdl` is appended in the same WAL flush as the catalog mutation; WAL recovery projects committed `LogicalDdl` events in exact `commit_ts` order alongside `LogicalDeltaChunk`s. |

### 3. Existing In-Memory Views During Phase 4A
Existing in-memory views (`DistinctView`, `GroupByView`, `JoinView` in [`src/dbsp/view.rs`](file:///home/gigid/dev/fdb/src/dbsp/view.rs)) remain operational through Phase 4A–4B until Phase 5 replaces them with `DbspCircuit`, with two clean adjustments:
- Initial view seeding in [`src/db.rs`](file:///home/gigid/dev/fdb/src/db.rs#L1395-L1510) switches from weighted `snapshot_zset_locked` to standard unweighted PAX scans wrapped with implicit `+1` weights (`ArrowZSetBatch::from_unweighted(...)`).
- Stage 3 view dispatch reuses the exact consolidated `ExecBatch` deltas built for CDC (converted to `ArrowZSetBatch` with zero copy since both hold `(RecordBatch, Int64Array)`!).

---

## Proposed Changes

### Component 1: Format v1 Clean-Slate Storage Cleanup

#### [MODIFY] [meta.rs](file:///home/gigid/dev/fdb/src/page/meta.rs)
- Reset `pub const FORMAT_VERSION: u32 = 1;` and update doc comments to reflect clean Format v1 (remove v1/v2/v3 history).
- Add fields to `MetaPageData`:
  - `pub next_view_id: u32` (initialized to `1`, encoded at bytes `92..96`)
  - `pub cdc_flushed_commit_ts: u64` (initialized to `0`, encoded at bytes `96..104`)
- Add `ViewRefreshMode` (`Sync = 0`, `Async = 1`) and `ViewCatalogEntry` to `CatalogData`:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  #[repr(u8)]
  pub enum ViewRefreshMode {
      Sync = 0,
      Async = 1,
  }

  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct ViewCatalogEntry {
      pub view_id: u32,
      pub name: String,
      pub sql_definition: String,
      pub refresh_mode: ViewRefreshMode,
      pub source_table_ids: Vec<TableId>,
      pub created_at_commit_ts: u64,
  }
  ```
- Serialize/deserialize `views: Vec<ViewCatalogEntry>` immediately after `indexes` in `CatalogData::write_to` / `read_from`.

#### [MODIFY] [pax_leaf.rs](file:///home/gigid/dev/fdb/src/page/pax_leaf.rs)
- Remove `weights_off` from `PaxLayout` and remove the `weights: [i64; N]` typed array allocation in `PaxLayout::try_for_capacity` (reclaiming `align_up(slot_capacity * 8, 16)` bytes per page).
- Remove `weights()`, `weights_mut()`, `weights_offset()`, `weight_at()`, `set_weight()`.
- Remove `weight: Weight` parameter from `PaxLeafMut::insert_row` and `PaxLeafMut::insert_row_at_slot`.
- Remove `include_weight: bool` parameter from `to_arrow_record_batch` and `to_arrow_record_batch_selected` (and remove `_weight` column slicing).
- Update split / compaction / vacuum slot-copy loops so they copy `row_ids`, `xmin`, `xmax`, and user columns only.

#### [MODIFY] [types.rs](file:///home/gigid/dev/fdb/src/types.rs)
- Remove `pub weight: Weight` from `Row`.
- Remove `include_weight: bool` from `TableSchema::to_arrow_schema`.
- Keep `pub type Weight = i64;` (used by `src/cdc/`, `src/dbsp/`, and `ExecBatch`).
- Add `pub struct ViewId(pub u32);` (or keep `u32` consistent with `TableId`/`IndexId` — prefer `#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)] pub struct ViewId(pub u32);`).

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/btree/mod.rs)
- Remove `pub fn add_weight(...)` and `pub struct WeightUpdateOutcome`.
- Remove `weight: Weight` from `insert_row`, `insert_row_under_smo_write`, `log_inserted_slot`, `UpdateOutcome`, `DeleteOutcome`.
- Update `point_get` / `point_get_with_sweeper` and `update_row` / `delete_row` to omit weight reads/writes (`Row { row_id, values }`).

#### [MODIFY] [txn.rs](file:///home/gigid/dev/fdb/src/mvcc/txn.rs)
- Remove `DiffSelection` and `TxnManager::build_diff_weights`.
- Add `pub(crate) fn reserve_and_publish_system_commit_ts(&self) -> u64` (callable only under `commit_ddl_gate.write()`, when zero user commits are in flight, to allocate and immediately advance `next_commit_ts` / `publish_cursor` / `published_commit_ts` for DDL CDC events).

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs) & [pipeline/](file:///home/gigid/dev/fdb/src/exec/pipeline/)
- Remove `diff_zset_batches`, `diff_zset_batches_with_chunk_size`, and `extract_selected_rows_u32` from [`src/exec/mod.rs`](file:///home/gigid/dev/fdb/src/exec/mod.rs).
- Remove `include_weight: bool` from `PaxRangeCursor`, `CoalescedPaxCursor`, `OwnedPaxCursor`, `scan_arrow_batches*`, `SourceDesc::PaxScan`, `SourceDesc::IndexScan`, `IndexNestedLoopJoinOp` ([`src/exec/pipeline/scan.rs`](file:///home/gigid/dev/fdb/src/exec/pipeline/scan.rs), [`src/exec/pipeline/join.rs`](file:///home/gigid/dev/fdb/src/exec/pipeline/join.rs), [`src/exec/pipeline/plan.rs`](file:///home/gigid/dev/fdb/src/exec/pipeline/plan.rs)).
- **Keep** `ExecBatch.weights: Option<Int64Array>` and all weighted `ExecBatch` operations in [`src/exec/batch.rs`](file:///home/gigid/dev/fdb/src/exec/batch.rs) and pipeline ops — they power CDC and DBSP.

#### [MODIFY] [binder.rs](file:///home/gigid/dev/fdb/src/sql/binder.rs), [ir/mod.rs](file:///home/gigid/dev/fdb/src/sql/ir/mod.rs), [planner.rs](file:///home/gigid/dev/fdb/src/sql/planner.rs), [executor.rs](file:///home/gigid/dev/fdb/src/sql/executor.rs), [opt/stats.rs](file:///home/gigid/dev/fdb/src/sql/opt/stats.rs)
- Remove `TableColRef::Weight` and the `_weight` virtual column from SQL base-table binding, IR, planner (`PointGet`, `PaxScan`, `IndexScan`, `IndexNestedLoopJoin`, `ScanUpdate`/`ScanDelete`), and executor.
- Mark `RelNode::Scan` referencing `TableColRef::RowId` as `DbspCompat::BatchOnly("_row_id is not supported in materialized views")` in [`src/sql/opt/stats.rs`](file:///home/gigid/dev/fdb/src/sql/opt/stats.rs).

#### [MODIFY] [pax-inspect.rs](file:///home/gigid/dev/fdb/src/bin/pax-inspect.rs)
- Remove `weights_off` and `leaf.weight_at(s)` display; print `next_view_id` and `cdc_flushed_commit_ts` in `MetaPage` summary; update WAL inspection for the cleaned Format v1 `WalRecord` variants.

---

### Component 2: WAL Format v1 Cleanup & Logical Delta Records

#### [MODIFY] [record.rs](file:///home/gigid/dev/fdb/src/wal/record.rs)
- **Remove legacy variants completely:** `UpdateInPlace`, `UpdateWeight`, `LeafSplit`.
- **Remove `weight` from `WalRecord::InsertSlot`.**
- **Add:**
  - `WalRecord::LogicalDeltaChunk { seq: u32, is_last: bool, payload: Vec<u8> }` (`txn_id` carried in the `WalFrame` header; `payload` holds encoded `CdcEntry::ZSetDelta` columnar block bytes).
  - `WalRecord::LogicalDdl { commit_ts: u64, payload: Vec<u8> }` (`txn_id = TxnId::NONE`; `payload` holds encoded `CdcDdlEvent`).
- **Update `WalRecord::Checkpoint`:** add `cdc_flushed_commit_ts: u64`.
- **Renumber `WalRecordType` cleanly (`1..=18`):**
  1. `InsertSlot = 1`
  2. `UpdateColumns = 2`
  3. `MarkDeleted = 3`
  4. `ClearSlot = 4`
  5. `PageImage = 5`
  6. `LeafCompaction = 6`
  7. `TreeSplit = 7`
  8. `DropTable = 8`
  9. `IndexInsert = 9`
  10. `IndexDelete = 10`
  11. `IndexTreeSplit = 11`
  12. `DropIndex = 12`
  13. `IndexBuildBegin = 13`
  14. `LogicalDeltaChunk = 14`
  15. `LogicalDdl = 15`
  16. `TxnCommit = 16`
  17. `TxnAbort = 17`
  18. `Checkpoint = 18`

#### [MODIFY] [manager.rs](file:///home/gigid/dev/fdb/src/wal/manager.rs)
- Add `pub fn append_batch(&self, txn_id: TxnId, records: &[WalRecord]) -> Result<Lsn>`:
  - Acquires `append_buf` **once**, assigns contiguous LSNs and appends all encoded records atomically into `pending` (so a transaction's `LogicalDeltaChunk`(s) + `TxnCommit`, or DDL `PageImage`/`DropTable` + `LogicalDdl`, land together in the WAL buffer with zero partial-append risk), returns the last assigned `Lsn`, and runs the existing `auto_flush_bytes` check.
- Update `WalStats::synced_commits` counting inside `append_batch` when `WalRecord::TxnCommit` is included.

#### [MODIFY] [recovery.rs](file:///home/gigid/dev/fdb/src/wal/recovery.rs)
- Delete all legacy `UpdateInPlace`, `UpdateWeight`, and `LeafSplit` replay branches and helpers.
- Update `InsertSlot` redo to omit `weight`.
- Track `next_view_id: u32` and `cdc_flushed_commit_ts: u64` from `MetaPageData` / `WalRecord::Checkpoint`.
- Collect logical recovery records during Analysis/Redo:
  - Buffer `WalRecord::LogicalDeltaChunk { seq, is_last, payload }` per `txn_id` (only for frames after the latest checkpoint LSN or where `commit_ts > cdc_flushed_commit_ts`; verify sequential `seq = 0..k` and `is_last == true` on the final chunk for committed transactions — returning `Error::CorruptWal` if a committed transaction has missing/out-of-sequence chunks).
  - Discard chunks belonging to aborted or uncommitted transactions.
  - Collect all `WalRecord::LogicalDdl { commit_ts, payload }` records (tracking `next_commit_ts = next_commit_ts.max(commit_ts + 1)`).
- Return `recovered_cdc_batches: Vec<RecoveredCdcFrame>` (sorted strictly by `commit_ts`, containing raw/decoded `(commit_ts, txn_id, payloads)`) and `cdc_flushed_commit_ts` in `RecoveryResult` so `Database::open` can project `(cdc_last_ts, wal_latest_commit_ts]` directly into `CdcLog`.

---

### Component 3: Shared Columnar Block Codec

#### [NEW] [codec.rs](file:///home/gigid/dev/fdb/src/cdc/codec.rs) *(designed as a self-contained columnar block codec reusable by `src/exec/spill/` in Phases 4B–5)*
Implements §8.2's shared checksummed columnar block format:

```text
ColumnarBlock Wire Format (24 B header + payload):
  [0..4]   magic: "FDBB" (0x4242_4446)
  [4..8]   row_count: u32
  [8..12]  col_count: u32
  [12..16] flags: u32  (bit 0: HAS_WEIGHTS, bit 1: HAS_KEYS [reserved for Ph 4B/5])
  [16..20] payload_len: u32
  [20..24] crc32c: u32  (CRC32C over [4..20] || payload: the header's own fields
                         are covered too, only the magic is excluded)
  [24..]   Schema tags: [DataType u8; col_count] + `nullable` bitset
                        + `has_nulls` bitset ([u8; ceil(col_count / 8)] each)
           Columns 0..col_count:
             - If the column has nulls: validity_bitmap ([u8; ceil(row_count / 8)], LSB-first, 1 = valid)
             - Fixed types (Int32, Int64, UInt64, Float32, Float64, Timestamp):
               raw little-endian contiguous value slice (`row_count * width` bytes)
             - Bool: LSB-first bitpacked bytes (`ceil(row_count / 8)` bytes)
             - VarChar / VarBytes (`Utf8View` / `BinaryView`):
               packed offsets `[u32; row_count + 1]` + contiguous UTF-8/raw byte buffer
           If HAS_WEIGHTS:
             - weights: `[i64; row_count]` raw little-endian bytes
```

- **`payload_len` and CRC coverage are both deliberate** (see [STORAGE_FORMAT.md](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md) §8.1): the decoder is a cursor over a buffer holding several consecutive entries, so it must know where each block ends; and because `.run` / `.spine` files carry no outer checksum of their own, a flipped `row_count` / `col_count` / `flags` / `payload_len` bit must be caught by this CRC rather than by an enclosing `.clog` / `wal.log` frame CRC.

- `encode_exec_batch(batch: &ExecBatch, out: &mut Vec<u8>) -> Result<()>`
- `decode_exec_batch(bytes: &mut &[u8], schema: &Arc<ArrowSchema>) -> Result<ExecBatch>` (validates magic, CRC32C, column types matching `schema`, UTF-8 validity for `VarChar`, zero nulls & zero 0-weights when `HAS_WEIGHTS`).
- `encode_cdc_entry` / `decode_cdc_entry` & `encode_cdc_ddl` / `decode_cdc_ddl`:
  - `ZSetDelta` carries `table_id: u32`, `schema_version: u32`, followed by the `ColumnarBlock` (with `HAS_WEIGHTS`).
  - `Ddl` carries `CreateTable(TableSchema)` / `AddColumn { table_id, schema_version, ColumnDef }` / `DropTable { table_id }` using `TableSchema::encode`/`decode` and `ColumnDef::encode`/`decode` (exposing `ColumnDef::encode`/`decode` as `pub(crate)` in `src/types.rs`).
- **Schema evolution normalization helper:** `normalize_delta_to_schema(delta: ExecBatch, recorded_schema: &TableSchema, target_schema: &TableSchema) -> Result<ExecBatch>` pads any columns added by subsequent `ALTER TABLE ADD COLUMN` with constant Arrow arrays filled with `col.default.unwrap_or(Value::Null)` in $O(1)$ per column.
- **Note on self-describing decoding:** Include column names/types or keep a lightweight schema-by-version cache inside `CdcLog` (populated from `CatalogData` + `Ddl` events in the log!) — better yet, **encode `[DataType u8; col_count]` right in the `ColumnarBlock` header** so `CdcReader` can decode historical `ZSetDelta` blocks even *after* a table was `DROP TABLE`'d! (The caller/catalog supplies column names if the table still exists, or positional `c0, c1, ...` / schema from `CreateTable` DDL if dropped.)

---

### Component 4: Pure Z-Set Logical CDC Log (`src/cdc/`)

#### [NEW] [mod.rs](file:///home/gigid/dev/fdb/src/cdc/mod.rs)
- Public types & configuration:
  - `CdcConfig { enabled: bool /* default true */, segment_size_bytes: usize /* 64 MiB */, max_retention_bytes: usize /* 4 GiB */, wal_chunk_rows: usize /* 4096 */, sync_on_append: bool /* false */ }` with `validate()`.
  - `CdcBatch { commit_ts: u64, txn_id: TxnId, entries: Vec<CdcEntry> }`.
  - `CdcEntry::{ ZSetDelta { table_id, schema_version, delta: ExecBatch }, Ddl(CdcDdlEvent) }`.
  - `CdcDdlEvent::{ CreateTable { table_id, schema }, AddColumn { table_id, schema_version, column }, DropTable { table_id } }`.
  - `CdcSlot { name: String, acked_commit_ts: u64, table_filter: Option<Vec<TableId>> }`.
  - `CdcStats { segments: usize, bytes_retained: u64, last_commit_ts: u64, min_available_commit_ts: u64, min_pinned_commit_ts: u64, total_batches_appended: u64, segments_gc_deleted: u64 }`.
  - `pub fn consolidate_pending_deltas(schema: &TableSchema, raw: &[(Vec<Value>, Weight)]) -> Result<Option<ExecBatch>>`:
    - Pads short rows to `schema.columns.len()` using column defaults.
    - Consolidates identical `RowTuple`s using `OrdValue` (`total_cmp` floats + exact NULL equality), summing `i64` weights (`checked_add`), dropping all rows whose net weight reaches `0`.
    - Returns `Ok(None)` if all mutations in the transaction self-cancelled, otherwise builds a compact `ExecBatch` with `weights: Some(Int64Array)`.

#### [NEW] [segment.rs](file:///home/gigid/dev/fdb/src/cdc/segment.rs)
- Binary `.clog` segment writer & reader:
  - **Segment Header (32 B):** `magic ("FDBC")`, `version = 1u32`, `seg_id: u64`, `first_commit_ts: u64`, `reserved: u32`, `header_crc32c: u32`.
  - **Frame Header (28 B):** `frame_magic ("CFRM")`, `crc32c: u32` (over `commit_ts || txn_id || payload_len || payload`), `commit_ts: u64`, `txn_id: u64`, `payload_len: u32`, followed by `payload` bytes.
  - **Sealed Sparse Index + Footer:** When rotating/sealing a segment, writes `SparseIndex` (`[(commit_ts: u64, file_offset: u64)]` sampled every ~64 KiB) + 36 B Footer (`index_offset: u64`, `min_commit_ts: u64`, `max_commit_ts: u64`, `frame_count: u32`, `magic ("FDBC")`, `footer_crc32c: u32`).
- `SegmentWriter`: tracks `file`, `write_offset`, `min_commit_ts`, `max_commit_ts`, `frame_count`, `sparse_index`, `last_indexed_offset`; supports `append_frame`, `sync_data`, and `seal_and_sync`.
- `SegmentReader`: opens a `.clog` file read-only; reads sealed footer (or linearly scans an active unsealed segment up to `valid_end_offset`), supports `seek_commit_ts(target_ts)` via binary search over `sparse_index` ($O(\log B)$) + short scan, and `next_frame()`.
- `sanitize_active_segment(path)`: scans from offset 32, verifies each frame's magic + CRC32C + strictly increasing `commit_ts`, truncates any torn/corrupt tail bytes (`file.set_len(valid_end)` + `sync_data`), and returns `(valid_end, min_ts, max_ts, frame_count)`.

#### [NEW] [manifest.rs](file:///home/gigid/dev/fdb/src/cdc/manifest.rs)
- `CdcSegmentMeta { seg_id: u64, min_commit_ts: u64, max_commit_ts: u64, byte_len: u64, sealed: bool }`.
- `CdcManifest { format_version: u32 /* 1 */, seq: u64, next_seg_id: u64, flushed_commit_ts: u64, min_available_commit_ts: u64, segments: Vec<CdcSegmentMeta>, slots: Vec<CdcSlot> }`.
- Checksummed binary encoding (`magic ("FDBM")`, `crc32c`).
- `write_manifest_atomic(cdc_dir, manifest)`: writes `manifest.<seq>.tmp` → `sync_all` → `std::fs::rename` to `manifest.current` → `fsync` `cdc_dir`.
- `load_manifest(cdc_dir)`: deletes any leftover `manifest.*.tmp` files; loads and verifies `manifest.current` (or returns empty initial manifest on fresh DB).

#### [NEW] [log.rs](file:///home/gigid/dev/fdb/src/cdc/log.rs)
- `CdcLog` managing `<db_dir>/cdc/`:
  - `open(cdc_dir, config) -> Result<Self>`:
    1. Creates `cdc/` directory if absent.
    2. Loads `manifest.current` (sweeping orphaned `.tmp` files and unreferenced orphan `.clog` files not in manifest or newer than `next_seg_id`).
    3. Sanitizes the active tail segment (if any) via `sanitize_active_segment`, reconciling `last_commit_ts` and `byte_len`.
    4. Initializes `notify_cv: Condvar`, `closed: AtomicBool`, and view checkpoint watermark registry (`view_watermarks: HashMap<ViewId, u64>` for Phase 6 integration).
  - `append_committed(commit_ts, txn_id, encoded_payload: &[u8]) -> Result<()>`:
    - Asserts strict monotonic `commit_ts > last_commit_ts`.
    - Rotates & seals the active segment when `write_offset + frame_len > segment_size_bytes` (fsyncing the sealed segment and persisting `manifest.current`).
    - Appends the frame; if `config.sync_on_append`, calls `sync_data()`.
    - Updates `last_commit_ts`, `stats`, and calls `notify_cv.notify_all()`.
  - `flush_and_sync(&self) -> Result<u64>`:
    - Syncs active `.clog` segment + writes `manifest.current` with `flushed_commit_ts = last_commit_ts`, returns `last_commit_ts`. Called by `Database::checkpoint()` **before** truncating `wal.log` and at the end of WAL recovery tail projection.
  - **Slot management:** `create_slot`, `ack_slot`, `drop_slot`, `get_slot`, `list_slots` (each persists `manifest.current` atomically and triggers segment GC if `min_pinned_ts` advanced).
  - **Segment GC (`maybe_gc_segments`):**
    - Computes `min_pinned_ts = min(slots.acked_commit_ts, view_watermarks.values())`.
    - Deletes sealed segments with `seg.max_commit_ts <= min_pinned_ts` (never deleting the active segment).
    - Enforces `max_retention_bytes`: if retained bytes still exceed cap, evicts oldest sealed segments, persists manifest, and unlinks evicted files (expired slots subsequently receive `Error::CdcSlotExpired`).
    - **Both** phases advance the retention floor to `min_available_commit_ts = max(min_available_commit_ts, removed.max_commit_ts + 1)` — *not* `next_oldest.min_commit_ts`. The two agree on contiguous history, but across a gap (e.g. after a truncated-tail reconciliation at open) `next_oldest.min_commit_ts` would advertise timestamps the log cannot serve. `removed.max_commit_ts + 1` is exactly "everything at or below this is gone", which is what `create_slot` / `segment_for_commit_ts` need for their `Error::CdcSlotExpired` checks, and the `max` keeps it monotonic.
  - `close(&self)`: sets `closed = true` and `notify_cv.notify_all()` so any blocked `CdcReader::next_batch_blocking` exits cleanly on `Database` drop.

#### [NEW] [reader.rs](file:///home/gigid/dev/fdb/src/cdc/reader.rs)
- `CdcReader`:
  - Holds `Arc<CdcLog>`, `next_commit_ts: u64`, `slot_name: Option<String>`, `table_filter: Option<HashSet<TableId>>`, current open `SegmentReader`, and current segment `seg_id`.
  - Checks `next_commit_ts < min_available_commit_ts` (when a slot or explicit `from_commit_ts` fell behind evicted segments) → returns `Error::CdcSlotExpired`.
  - `next_batch(&mut self) -> Result<Option<CdcBatch>>`:
    - Reads frames sequentially across segments (`seek_commit_ts` on initial open or segment transition), decodes `CdcEntry` items, applies `table_filter` (keeping matching `ZSetDelta`s and matching `Ddl` events), advances `next_commit_ts = batch.commit_ts + 1`, and skips transactions whose filtered entry list is empty.
  - `next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>>`:
    - Calls `next_batch()`; if `Ok(None)`, waits on `cdc_log.notify_cv` until `cdc_log.last_commit_ts() >= self.next_commit_ts`, `closed`, or `timeout` expires.
  - `position(&self) -> u64`: returns `self.next_commit_ts.saturating_sub(1)`.

---

### Component 5: Database Integration, Errors & Public Exports

#### [MODIFY] [error.rs](file:///home/gigid/dev/fdb/src/error.rs)
- Add:
  - `CdcCorrupt { path: PathBuf, offset: u64, reason: String }`
  - `CdcSlotExpired { slot: String, requested_ts: u64, min_available_ts: u64 }`
  - `CdcSlotNotFound(String)`
  - `CdcSlotAlreadyExists(String)`

#### [MODIFY] [db.rs](file:///home/gigid/dev/fdb/src/db.rs)
1. **`DbConfig` & `DatabaseStats`:**
   - Add `pub cdc: CdcConfig` to `DbConfig` (defaulting to `CdcConfig::default()` with `enabled: true`).
   - Add `pub cdc: CdcStats` to `DatabaseStats`.
   - Hold `cdc: Arc<CdcLog>` on `Database` (and call `self.cdc.close()` in `Database::drop` before closing files).
   - Store `next_view_id: u32` and `views_catalog: Vec<ViewCatalogEntry>` in `CatalogState` (persisted via `CatalogPage` and `MetaPage`).
2. **Remove B+ tree Z-set weight APIs:**
   - Remove `insert_weighted`, `add_weight`, `diff_zset`, `diff_zset_batches`, `snapshot_zset`, `snapshot_zset_locked`, and `include_weight` arguments across `Database`, `Transaction`, and `OwnedTransaction`.
   - Update `register_distinct_view` / `register_group_by_view` / `register_join_view` seeding to scan via unweighted `scan_arrow_batches_with_sweeper` and wrap each batch with implicit `+1` weights (`ArrowZSetBatch::from_unweighted`).
3. **Commit Path Integration (Option A, §9.3):**
   - `TransactionInner::pending_deltas: HashMap<TableId, Vec<(Vec<Value>, Weight)>>` records `+1` on insert, `-1` on delete, and `(-1, old)` + `(+1, new)` on update (no B+ tree weights involved).
   - At `commit()`:
     - Determine `record_cdc = db.config.cdc.enabled || db.cdc.has_pinned_consumers() || has_subscribed_views`.
     - If `!self.pending_deltas.is_empty()` and `record_cdc`:
       - Call `consolidate_pending_deltas` per modified table (in ascending `TableId` order for deterministic log frames) → produces `Vec<CdcEntry>` and (if views are subscribed) `HashMap<TableId, ArrowZSetBatch>` with zero extra row conversion.
       - Pre-encode bounded `WalRecord::LogicalDeltaChunk` records (chunked at `cdc.wal_chunk_rows`) and the single encoded `CdcBatch` payload **outside** `commit_assign_lock`.
     - Inside `execute_commit_stages`:
       - **Stage 1 (`commit_assign_lock`):** Reserve `commit_ts`, append `[LogicalDeltaChunk..., TxnCommit { txn_id, commit_ts }]` via `wal.append_batch(txn_id, &records)`! Release `commit_assign_lock` (when group commit is enabled).
       - **Stage 2 (unlocked):** Single group `wal.flush_up_to(commit_lsn)`.
       - **Stage 3 (`commit_publish_state`, strict `commit_ts` order):**
         1. `txn_mgr.publish_commit(txn_id, commit_ts, lsn)`.
         2. If logical CDC payload is non-empty and `record_cdc`: `db.cdc.append_committed(commit_ts, txn_id, &encoded_cdc_payload)?`. (Note: if `append_committed` fails with an I/O error after `TxnCommit` is already durable, log/surface cleanly — on reopen, WAL tail projection guarantees exact recovery!)
         3. Run `apply_views()` for synchronous views.
4. **DDL CDC Emission:**
   - In `create_table_with_indexes`, `alter_table_add_column`, and `drop_table` (all under `commit_ddl_gate.write()`):
     - When CDC is active, reserve `ddl_ts = self.txn_mgr.reserve_and_publish_system_commit_ts()`, append `WalRecord::LogicalDdl { commit_ts: ddl_ts, payload }` in the same WAL flush as the catalog / `DropTable` WAL write, and immediately call `self.cdc.append_committed(ddl_ts, TxnId::NONE, &encoded_ddl_entry)?`.
5. **Checkpoint Ordering (`Database::checkpoint()`):**
   - Step 1: `let cdc_flushed_commit_ts = self.cdc.flush_and_sync()?;` (guaranteed `>=` every committed txn because `checkpoint_gate.write()` drains all commits!).
   - Step 2: Persist catalog, `wal.flush_sync()`, `bp.flush_all()`.
   - Step 3: Write `WalRecord::Checkpoint { ..., cdc_flushed_commit_ts }` and `MetaPageData { ..., cdc_flushed_commit_ts, next_view_id }`, then truncate `wal.log`.
6. **Crash Recovery Ordering (`Database::open()`):**
   - Step 1: `let cdc = Arc::new(CdcLog::open(dir.join("cdc"), config.cdc.clone())?);` (sanitizes/truncates any torn `.clog` tail → `cdc_last_ts`).
   - Step 2: Run `recover(&disk, &wal)?` (recovers `data.pax`, `TxnManager`, and `recovered_cdc_batches`).
   - Step 3: Project every `frame` in `recovered_cdc_batches` with `frame.commit_ts > cdc_last_ts` into `cdc` in strict `commit_ts` order, then call `cdc.flush_and_sync()?`.
   - Step 4: Bring `BufferPool`, `TxnManager`, and `HintSweeper` online.
7. **Public CDC API on `Database`:**
   - `create_cdc_slot(&self, name: &str, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcSlot>`
   - `create_cdc_slot_with_snapshot(&self, name: &str, table_filter: Option<Vec<TableId>>) -> Result<(CdcSlot, OwnedTransaction)>` (acquires `commit_ddl_gate.read()` + `commit_publish_state` snapshot order so `snap.read_ts == slot.acked_commit_ts` atomically — guaranteeing zero gaps and zero duplicates between the snapshot scan and tailing from `snap.read_ts + 1`!)
   - `open_cdc_reader(&self, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcReader>`
   - `open_cdc_slot(&self, name: &str) -> Result<CdcReader>`
   - `ack_cdc_slot(&self, name: &str, commit_ts: u64) -> Result<()>`
   - `drop_cdc_slot(&self, name: &str) -> Result<()>`
   - `list_cdc_slots(&self) -> Vec<CdcSlot>`
   - `#[cfg(test)]` crash-injection hook `test_before_cdc_append_hook` (mirroring `test_vacuum_prune_hook` / `test_apply_views_hook`) for deterministic Crash Point C2 testing!

#### [MODIFY] [lib.rs](file:///home/gigid/dev/fdb/src/lib.rs)
- Export `pub mod cdc;` and re-export `CdcBatch`, `CdcConfig`, `CdcDdlEvent`, `CdcEntry`, `CdcReader`, `CdcSlot`, `CdcStats`, `ViewId`, `ViewRefreshMode`.

#### [MODIFY] Docs ([STORAGE_FORMAT.md](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md), [DBSP_ZSETS.md](file:///home/gigid/dev/fdb/docs/DBSP_ZSETS.md), [SQL.md](file:///home/gigid/dev/fdb/docs/SQL.md))
- Update [docs/STORAGE_FORMAT.md](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md) to document clean **Format v1** (no `weights[]` in `PaxLeaf`, cleaned WAL record table with `LogicalDeltaChunk`/`LogicalDdl`, `next_view_id`/`cdc_flushed_commit_ts`, `CatalogData::views`, and `.clog` segment/manifest layout).
- Update [docs/DBSP_ZSETS.md](file:///home/gigid/dev/fdb/docs/DBSP_ZSETS.md) and [docs/SQL.md](file:///home/gigid/dev/fdb/docs/SQL.md) to remove `_weight` / `insert_weighted` / `add_weight` / `diff_zset` and document the Z-set CDC log.

---

### Component 6: Test Suite Cutover & New Verification Tests

1. **Update existing tests impacted by Format v1 removal of B+ tree weights & legacy WAL:**
   - [`tests/pax_page_tests.rs`](file:///home/gigid/dev/fdb/tests/pax_page_tests.rs), [`tests/mvcc_tests.rs`](file:///home/gigid/dev/fdb/tests/mvcc_tests.rs), [`tests/dbsp_tests.rs`](file:///home/gigid/dev/fdb/tests/dbsp_tests.rs), [`tests/group_commit_tests.rs`](file:///home/gigid/dev/fdb/tests/group_commit_tests.rs), [`tests/sql_query_tests.rs`](file:///home/gigid/dev/fdb/tests/sql_query_tests.rs), [`tests/hint_sweeper_tests.rs`](file:///home/gigid/dev/fdb/tests/hint_sweeper_tests.rs), [`tests/vectorized_exec_tests.rs`](file:///home/gigid/dev/fdb/tests/vectorized_exec_tests.rs), and unit tests in `src/wal/recovery.rs` / `src/page/meta.rs` / `src/db.rs`:
     - Replace `insert_weighted(..., 1)` calls with `insert(...)`; remove tests exclusively exercising removed `add_weight` / negative B+ tree weights / `_weight` / `diff_zset` / legacy `UpdateInPlace` & `LeafSplit` decoding / old v2→v3 format mismatch cases (keeping an explicit `UnsupportedFormatVersion` check for `found != 1`).
2. **New CDC & Recovery Integration Suite ([NEW] `tests/cdc_tests.rs`):**
   - **Pure Z-set semantics:** `INSERT` (`+1`), `UPDATE` (`-1` old, `+1` new), `DELETE` (`-1`), same-txn self-cancellation (`INSERT` + `DELETE` emits zero rows), same-txn update folding (`INSERT(v1)` + `UPDATE(v1→v2)` emits only `(+1, v2)`), multi-table commits, `total_cmp` floats (`-0.0`, `+0.0`, `NaN`), NULLs, and overflow `VarChar`/`VarBytes` (> `page_size / 8`).
   - **Chunked large transactions:** Transaction with 15,000 rows spanning multiple `WalRecord::LogicalDeltaChunk` frames (`wal_chunk_rows = 4096`) commits, reads back intact, and recovers cleanly after crash.
   - **DDL events & schema evolution:** `CreateTable`, `AddColumn` (with default), `DropTable` appear in strict `commit_ts` order; reading historical deltas written before `AddColumn` and after `DropTable` succeeds cleanly.
   - **Blocking tailing & concurrency:** Multi-threaded writers with group commit enabled concurrent with multiple `CdcReader::next_batch_blocking` consumers; verify strict monotonic `commit_ts`, zero gaps, zero duplicates, and clean wakeup/exit on `Database` drop.
   - **Gap-free snapshot + tail bootstrap:** Active writers modifying a table while a consumer calls `create_cdc_slot_with_snapshot`, scans the snapshot, then tails the slot; verify `snapshot + sum(cdc_deltas) == final_table_state` exactly!
   - **Segment rotation, sparse index seek & GC decoupled from `VACUUM`:** Tiny `segment_size_bytes` (e.g., 4 KiB) forces many segment rotations; verify `open_cdc_reader(mid_commit_ts)` seeks accurately; verify `Database::vacuum` reclaims dead B+ tree slots while a lagging CDC slot pins old `.clog` segments; verify `ack_cdc_slot` deletes old `.clog` segments; verify `max_retention_bytes` eviction returns `Error::CdcSlotExpired` for an abandoned slot.
3. **Crash-Recovery Matrix Tests (extend [`tests/recovery_tests.rs`](file:///home/gigid/dev/fdb/tests/recovery_tests.rs)):**
   - **C1 (uncommitted/aborted chunks):** Write `LogicalDeltaChunk` without `TxnCommit` → reopen → verify absent from `CdcReader`.
   - **C2 (durable `TxnCommit`, crash before Stage 3 `CdcLog` append):** Use `test_before_cdc_append_hook` (or simulate missing `.clog` frames after `TxnCommit`) → reopen → verify WAL tail projection restores exact `commit_ts`-ordered frames into `cdc/`.
   - **C3 (torn `.clog` tail frame):** Append truncated/corrupt bytes to active `.clog` segment → reopen → verify clean truncation + exact WAL tail projection.
   - **C4 (`checkpoint()` WAL truncation safety):** Commit txns → `checkpoint()` (truncating `wal.log`) → commit more txns → reopen without a clean shutdown → verify full seamless CDC stream across the checkpoint boundary. This — **not** a crash injected inside `checkpoint()` itself — is C4's full verification obligation, because `flush_and_sync()` is durable before the truncation begins and an un-truncated `wal.log` only re-offers frames `cdc/` already holds (§2, C4). No `checkpoint()`-abort hook is required, and none is to be added under this row.
   - **C5 (torn `manifest.<seq>.tmp`):** Plant partial `.tmp` manifest alongside valid `manifest.current` → reopen → verify `.tmp` removed and all committed frames intact.
   - **C6 (DDL crash recovery):** Reopen after `CreateTable` + `AddColumn` + `DropTable` without checkpoint → verify `CdcDdlEvent`s recovered in exact `commit_ts` order.
   - **CLI verification:** `cargo run --locked --bin pax-inspect -- <db_dir> verify` passes on Format v1 databases.

---

## Verification Commands

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
```
