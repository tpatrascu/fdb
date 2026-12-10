# `fdb` On-Disk Storage Format Specification (Format v1 — Arrow-Native PAX + Secondary B+ Trees + Logical Z-Set CDC Log)

All multi-byte integers and IEEE-754 floats are encoded in **little-endian** byte order.
All pages in `data.pax` have a fixed runtime-configured `page_size` (power of 2 in `8192..=65536`; default `32768`), stored in 64-byte aligned `arrow_buffer::Buffer` frames in the Copy-on-Write buffer pool.
Every page is located at byte offset `page_id * page_size`.

---

## 0. Database Directory Layout

A database is a directory. `Database::open` creates or opens `fdb.lock`, `data.pax`,
`wal.log` and (when CDC is enabled) `cdc/`; `tmp_spill/` is created lazily, the first time a
query spills. Nothing else belongs in the directory:

| Entry | Purpose | Spec |
| :-- | :-- | :-- |
| `fdb.lock` | Advisory exclusive open lock. Acquired first; a second process opening the same directory fails rather than corrupting it. Holds no payload. | — |
| `data.pax` | The paged heap: meta page, catalog page, PAX leaves, B+ tree internals, overflow pages, and secondary index pages. | [§1](#1-common-page-header-32-bytes-offset-032)–[§6](#6-secondary-index-b-tree-pages-pagetypeindexinternal--6-pagetypeindexleaf--7) |
| `wal.log` | Write-ahead log; the source of truth for both page state and logical deltas. Truncated by checkpoints. | [§7](#7-write-ahead-log-wallog-framing) |
| `cdc/` | Logical Z-set CDC log: `seg_*.clog` segments plus `manifest.current`. Present whenever `cdc.enabled` (the default). | [§8](#8-logical-z-set-cdc-log-db_dircdc) |
| `tmp_spill/` | Default namespace for ephemeral query spill files and their advisory lock. `exec.spill_dir` selects a configured root instead. | [§8.5](#85-columnar-run-files-run--spine-fdbr-format-v1) |

Only `data.pax`, `wal.log` and `cdc/` carry durable state. See
[`docs/CDC.md`](CDC.md) for how `wal.log` and `cdc/` stay mutually consistent.

---

## 1. Common Page Header (32 bytes, offset `0..32`)

| Offset | Size | Field            | Description |
|-------:|-----:|------------------|-------------|
| 0      | 2    | `page_magic_type`| Low byte = `0x50` (`'P'`), high byte = `PageType` enum |
| 2      | 2    | `flags`          | Reserved page-type bitflags (`0`) |
| 4      | 4    | `checksum`       | CRC32C of entire page with bytes `4..8` zeroed |
| 8      | 4    | `page_id`        | Logical `PageId` (`u32`) |
| 12     | 4    | `table_id`       | Owning `TableId` (`0` for Meta/Catalog/Free) |
| 16     | 8    | `lsn`            | Log Sequence Number of last WAL record applied to this page |
| 24     | 4    | `schema_version` | Table schema version when this page was formatted |
| 28     | 4    | `reserved`       | Reserved (zero) |

### `PageType` Enum
- `0`: `Meta` (always `PageId(0)`)
- `1`: `BTreeInternal`
- `2`: `PaxLeaf`
- `3`: `Overflow`
- `4`: `Catalog` (always `PageId(1)`)
- `5`: `Free` (linked list of reusable pages)
- `6`: `IndexInternal` (secondary B+ tree internal node)
- `7`: `IndexLeaf` (secondary B+ tree leaf node)

---

## 2. Meta Page (`PageId(0)`, `PageType::Meta`)

Starts immediately after the 32-byte common header (offset `32`):

| Offset | Size | Field              | Description |
|-------:|-----:|--------------------|-------------|
| 32     | 8    | `file_magic`            | ASCII `"PAXDB002"` |
| 40     | 4    | `format_version`        | `1` (see [§9 Format versions](#9-format-versions-and-compatibility)) |
| 44     | 4    | `page_size`             | Page size in bytes (e.g. `16384`, `32768`, `65536`) |
| 48     | 4    | `next_page_id`          | Total allocated page count (high-water mark) |
| 52     | 4    | `free_list_head`        | Head `PageId` of free list (`0` = empty) |
| 56     | 4    | `catalog_page_id`       | Root `PageId` of catalog (`1`) |
| 60     | 4    | `next_table_id`         | Next `TableId` to allocate |
| 64     | 8    | `checkpoint_lsn`        | Last completed checkpoint LSN |
| 72     | 8    | `next_txn_id`           | Next `TxnId` watermark at checkpoint |
| 80     | 8    | `next_commit_ts`        | Next `commit_ts` watermark at checkpoint |
| 88     | 4    | `next_index_id`         | Next `IndexId` to allocate |
| 92     | 4    | `next_view_id`          | Next `ViewId` to allocate |
| 96     | 8    | `cdc_flushed_commit_ts` | Highest `commit_ts` durably flushed in `<db_dir>/cdc/` at checkpoint |

### Catalog Page (`PageId(1)`, `PageType::Catalog`)
- Bytes `32..36`: `payload_len: u32`
- Bytes `36..36 + payload_len`:
  1. `table_count: u32`, followed by `TableCatalogEntry` records (`TableSchema`, `root_page_id: u32`, `next_row_id: u64`, `avg_varlen_budget: u32`)
  2. `index_count: u32`, followed by `IndexCatalogEntry` records (`IndexDef`, `root_page_id: u32`)
  3. `view_count: u32`, followed by `ViewCatalogEntry` records (`view_id: u32`, `name_len: u32` + `name` UTF-8 bytes, `sql_definition_len: u32` + `sql_definition` UTF-8 bytes, `refresh_mode: u8` [`0 = Sync`, `1 = Async`], `source_table_count: u32` followed by that many `table_id: u32`, `created_at_commit_ts: u64`)
     - `created_at_commit_ts` is the `commit_ts` at which the view was **created**; it is not a refresh or checkpoint watermark.
     - This record is **reserved format headroom**: materialized views are currently maintained in memory only, nothing writes a `ViewCatalogEntry`, and `refresh_mode = Async` has no behaviour attached. A Format v1 catalog therefore encodes `view_count = 0` in practice, and a reader must still handle a non-zero count.
     - `source_table_count` is bounded against the bytes remaining before anything is reserved for it, so a corrupt count reports `Error::InvalidSchema` instead of attempting a huge allocation.

---

## 3. Arrow-Native Mutable PAX Leaf Page (`PageType::PaxLeaf`)

Every bitmap and column array inside a `PaxLeaf` page is **16-byte aligned**, matching Apache Arrow `ScalarBuffer` / `BooleanBuffer` / `StringViewArray` alignment directly inside the 64-byte aligned `arrow_buffer::Buffer` frame.

### 3.1 PAX Leaf Header (56 bytes, offset `32..88`)

| Offset | Size | Field                 | Description |
|-------:|-----:|-----------------------|-------------|
| 32     | 4    | `prev_leaf`           | Left sibling `PageId` (`0` = none) |
| 36     | 4    | `next_leaf`           | Right sibling `PageId` (`0` = none) |
| 40     | 8    | `min_key`             | Inclusive lower `RowId` fence key |
| 48     | 8    | `max_key`             | Exclusive upper `RowId` fence key (`u64::MAX` = +∞) |
| 56     | 2    | `slot_capacity`       | `N`: maximum slots in this page's column arrays |
| 58     | 2    | `occupied_count`      | Number of occupied slots (live + unvacuumed MVCC versions) |
| 60     | 2    | `num_columns`         | Number of user columns stored on this page |
| 62     | 2    | `overflow_ref_count`  | Number of live `VarSlot` entries referencing overflow pages (`0` => 100% zero-copy `StringViewArray`) |
| 64     | 4    | `heap_lower`          | End of fixed column arrays (start of free space) |
| 68     | 4    | `heap_upper`          | Current lowest byte offset of downward-growing varlen heap |
| 72     | 4    | `heap_dead_bytes`     | Reclaimable bytes in varlen heap from deleted/overwritten slots |
| 76     | 4    | `active_delete_cnt`   | Count of occupied slots with `xmax != 0` (`0` enables all-visible fast path) |
| 80     | 8    | `max_commit_ts`       | Upper bound on commit timestamps of versions on this page |

### 3.2 Column Directory (offset `88`, `8 * num_columns` bytes)

Each `ColumnDirEntry` (8 bytes):
- `value_offset: u32` — 16-byte aligned byte offset from page start to column value array.
- `validity_bitmap_offset: u32` — 16-byte aligned offset to Arrow validity bitmap (`1 = valid`, `0 = null`), or `0` if `NOT NULL`.

### 3.3 Bitmaps Section (each 16-byte aligned, `W = ceil(N / 64)` `u64` words; stride = `align_up(W * 8, 16)`)

1. `occupancy_bitmap: [u64; W]` — bit `i` is `1` iff slot `i` holds a row version.
2. `xmin_committed_hint: [u64; W]` — hint bit: `xmin[i]` is known committed.
3. `xmax_committed_hint: [u64; W]` — hint bit: `xmax[i]` is known committed.
4. Per-column Arrow `validity_bitmap: [u64; W]` for every nullable column (`1 = non-null / valid`, `0 = NULL` or unoccupied slot).

### 3.4 Typed Column Arrays (each 16-byte aligned, length `N`)

1. `row_ids: [u64; N]` -> zero-copy Arrow `UInt64Array`
2. `xmin: [u64; N]` (creating `TxnId`)
3. `xmax: [u64; N]` (deleting/updating `TxnId`, or `0` if live)
4. User columns `0..num_columns`:
   - `Bool`: `[u64; W]` LSB-first 1-bit packed -> zero-copy Arrow `BooleanArray`
   - `Int32`: `[i32; N]` -> zero-copy Arrow `Int32Array`
   - `Int64`: `[i64; N]` -> zero-copy Arrow `Int64Array`
   - `UInt64`: `[u64; N]` -> zero-copy Arrow `UInt64Array`
   - `Float32`: `[f32; N]` -> zero-copy Arrow `Float32Array`
   - `Float64`: `[f64; N]` -> zero-copy Arrow `Float64Array`
   - `Timestamp`: `[i64; N]` -> zero-copy Arrow `TimestampMicrosecondArray`
   - `VarChar` / `VarBytes`: `[VarSlot(16 B); N]` (`u128` Arrow `ByteView`) -> zero-copy Arrow `StringViewArray` / `BinaryViewArray`

### 3.5 Free Space & Variable-Length Heap

- Free space spans `heap_lower..heap_upper`.
- New heap allocations (`12 < len <= page_size / 8`) decrement `heap_upper` by `len` and write raw bytes at `heap_upper..heap_upper + len`.
- Compaction copies only live heap payloads into a contiguous region at the top of the page (`page_size` downward), resetting `heap_dead_bytes = 0` and optionally adapting `slot_capacity` `N` to observed average varlen size.

### 3.6 16-Byte Arrow `ByteView` (`VarSlot`) Descriptor

Matches Apache Arrow's 16-byte `ByteView` (`u128`) specification bit-for-bit:

```text
If len <= 12 (Inline):
  bytes  0..4  : len: u32
  bytes  4..16 : inline payload bytes (zero-padded to byte 16)

If 12 < len <= page_size / 8 (In-Page Heap):
  bytes  0..4  : len: u32
  bytes  4..8  : prefix: [u8; 4]   (first 4 bytes for fast vectorized filtering)
  bytes  8..12 : buf_idx: u32 = 0  (references buffers[0] == this page's Arrow Buffer!)
  bytes 12..16 : offset: u32       (byte offset within this page buffer)

If len > page_size / 8 (Overflow Chain):
  bytes  0..4  : len: u32
  bytes  4..8  : prefix: [u8; 4]
  bytes  8..12 : buf_idx: u32 = 0xFFFF_FFFF (OVERFLOW_BUF_IDX sentinel on disk)
  bytes 12..16 : first_overflow_page_id: u32
```

Unoccupied slots always hold `0u128` (valid 0-length inline view).

---

## 4. Overflow Page (`PageType::Overflow`)

| Offset | Size | Field        | Description |
|-------:|-----:|--------------|-------------|
| 32     | 4    | `next_page`  | Next `OverflowPage` in chain (`0` = end) |
| 36     | 4    | `data_len`   | Payload byte length stored on this page |
| 40     | `data_len` | `data` | Raw payload slice |

---

## 5. B+ Tree Internal Page (`PageType::BTreeInternal`)

| Offset | Size | Field            | Description |
|-------:|-----:|------------------|-------------|
| 32     | 2    | `key_count`      | Number of `(key, right_child)` separator entries |
| 34     | 2    | `level`          | Tree height above leaf (`1` = parent of leaves) |
| 36     | 4    | `leftmost_child` | `PageId` for keys `< keys[0]` |
| 40     | 8    | `min_key`        | Inclusive lower fence key |
| 48     | 8    | `max_key`        | Exclusive upper fence key |
| 56     | `16 * key_count` | `entries` | Sorted `[InternalEntry { key: u64, child: u32, pad: u32 }]` |

---

## 6. Secondary Index B+ Tree Pages (`PageType::IndexInternal = 6`, `PageType::IndexLeaf = 7`)

Both secondary index page types share a 32-byte index header at offset `32..64` (with `PageHeader::table_id` set to the owning table's `TableId`), a sorted slot directory starting at offset `64`, and a downward-growing variable-length key heap from `page_size`:

| Offset | Size | Field              | Description |
|-------:|-----:|--------------------|-------------|
| 32     | 4    | `index_id`         | Owning `IndexId` (`u32`) |
| 36     | 2    | `entry_count`      | Number of sorted slots on this page |
| 38     | 2    | `level`            | `0` for `IndexLeaf`, `>= 1` for `IndexInternal` |
| 40     | 4    | `prev_or_leftmost` | `prev_leaf` (`IndexLeaf`) or `leftmost_child` (`IndexInternal`) |
| 44     | 4    | `next_leaf`        | Right sibling `PageId` (`IndexLeaf`), `0` (`IndexInternal`) |
| 48     | 4    | `free_end`         | Lowest byte offset of the downward-growing key heap |
| 52     | 4    | `dead_bytes`       | Reclaimable heap bytes from deleted slots |
| 56     | 2    | `high_key_offset`  | Heap offset of the page's exclusive `high_key` |
| 58     | 2    | `high_key_len`     | Byte length of `high_key` |
| 60     | 2    | `high_key_flags`   | `0` = +∞ (rightmost node), `1` = `high_key` present |
| 62     | 2    | `reserved`         | Zero |

- **`IndexLeaf` slots (4 bytes each)**: `{ offset: u16, len: u16 }` referencing order-preserving encoded `(col_0 || ... || col_{k-1} || row_id_u64_be)` entries (`0x01` non-null tag, `0x02` NULL tag for `NULLS LAST`, sign-flipped big-endian ints, IEEE-754 **total-order** floats with no canonicalization, `0x00 -> 0x00 0xFF` escaped bytes terminated by `0x00 0x00`).
- **Float key contract**: byte order equals `f32::total_cmp` / `f64::total_cmp`, which is the single comparator the whole engine uses — SQL `=`/`<`/`>`, `ORDER BY`, DBSP keys and Arrow scan pushdown. So `-0.0` sorts strictly before `+0.0`, negative NaNs sort before `-inf` and positive NaNs after `+inf`, ordered by their bit patterns, and `UNIQUE` treats values as duplicates exactly when the SQL `=` operator reports them equal. Format version 2 canonicalized `-0.0` to `+0.0` here, which made an exclusive index bound exclude *both* zeros and made `UNIQUE` reject values SQL calls different; see §8.
- **`IndexInternal` slots (8 bytes each)**: `{ offset: u16, len: u16, child: u32 }` referencing separator keys and right-child `PageId`s.
- **Max encoded key length**: `(page_size - 128) / 4` (8,160 B on 32 KiB pages), guaranteeing every internal and leaf node fits at least 3 max-sized entries + `high_key` for non-degenerate splits.

---

## 7. Write-Ahead Log (`wal.log`) Framing

Sequential stream of CRC32C-checksummed frames:

| Offset | Size | Field         | Description |
|-------:|-----:|---------------|-------------|
| 0      | 4    | `magic`       | `0x57414C32` (`"WAL2"`) |
| 4      | 4    | `crc32c`      | CRC32C of bytes `8..32 + payload_len` |
| 8      | 8    | `lsn`         | Monotonic Log Sequence Number |
| 16     | 8    | `txn_id`      | Originating `TxnId` (`0` for system/checkpoint/SMO) |
| 24     | 1    | `record_type` | `WalRecordType` discriminator |
| 25     | 3    | `reserved`    | Zero |
| 28     | 4    | `payload_len` | Length of serialized record payload |
| 32     | `payload_len` | `payload` | Record-specific binary payload |


| Type | Record | Payload |
| ---: | --- | --- |
| 1 | `InsertSlot` | `table_id: u32`, `page_id: u32`, `slot: u16`, `row_id: u64`, `encoded Values` (empty values act as an undo anchor when followed by `PageImage` for overflow rows) |
| 2 | `UpdateColumns` | `table_id: u32`, `page_id: u32`, `slot: u16`, `update_count: u32`, then `(column_index: u16, encoded Value)` in write order |
| 3 | `MarkDeleted` | `table_id: u32`, `page_id: u32`, `slot: u16`, `xmax: u64` |
| 4 | `ClearSlot` | `table_id: u32`, `page_id: u32`, `slot: u16` |
| 5 | `PageImage` | `page_id: u32`, `image_len: u32`, full page bytes |
| 6 | `LeafCompaction` | `table_id: u32`, `page_id: u32`, `image_len: u32`, compacted leaf image, then a retired-page list (`page_encoding: u8`, `0` = list, `1` = bitmap) naming **every page of the overflow chains the image abandons**, not just their heads |
| 7 | `TreeSplit` | `table_id: u32`, `new_root: u32` (`PageId::NONE` if unchanged), `page_count: u32`, then `(page_id: u32, image_len: u32, image)` |
| 8 | `DropTable` | `table_id: u32`, `catalog_image_len: u32`, catalog image, and a retired-page list (`page_encoding: u8`, `0` = list, `1` = bitmap) of retired table + index pages |
| 9 | `IndexInsert` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes |
| 10 | `IndexDelete` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes |
| 11 | `IndexTreeSplit` | `table_id: u32`, `index_id: u32`, `new_root: u32`, `page_count: u32`, then `(page_id: u32, image_len: u32, image)` |
| 12 | `DropIndex` | `table_id: u32`, `index_id: u32`, `catalog_image_len: u32`, catalog image, and retired index page list/bitmap |
| 13 | `IndexBuildBegin` | `table_id: u32`, `index_id: u32`, `root_page_id: u32` |
| 14 | `LogicalDeltaChunk` | `seq: u32`, `is_last: u8`, `payload_len: u32`, encoded `CdcEntry::ZSetDelta` bytes (appended atomically before `TxnCommit`) |
| 15 | `LogicalDdl` | `commit_ts: u64`, `payload_len: u32`, encoded `CdcEntry::Ddl` bytes (appended atomically immediately before its committing `PageImage(CATALOG)` or `DropTable` record) |
| 16 | `TxnCommit` | `txn_id: u64`, `commit_ts: u64` |
| 17 | `TxnAbort` | `txn_id: u64` |
| 18 | `Checkpoint` | `checkpoint_lsn: u64`, `next_txn_id: u64`, `next_commit_ts: u64`, `cdc_flushed_commit_ts: u64`, committed and aborted txn tables |

Records 6, 8 and 12 share one **retired-page list** encoding. A leading `page_encoding: u8` selects between two shapes:

- `0` = **list**: `count: u32`, then `count` strictly ascending, unique `page_id: u32` values.
- `1` = **bitmap**: `bitmap_len = max_page_id / 8 + 1` raw bytes, where bit `i` (LSB-first) of byte `b` means `PageId(b * 8 + i)` is retired.

The writer keeps the list while `4 * count <= bitmap_len` (the ids cost no more than the bitmap would) and switches to the bitmap otherwise, which bounds the frame for dense drops that a fixed-width list could not fit under the `u32` `payload_len`. The reader rejects a list whose ids are not strictly ascending, rejects an empty bitmap, and rejects either shape claiming `PageId(0)` or `PageId(1)` (the Meta and Catalog pages, which are never retired). `LeafCompaction` enumerates the **whole** overflow chains its image abandons rather than their heads, because an eager in-memory reclamation overwrites the `next` links recovery would otherwise have to walk.

A `DropTable` frame atomically records catalog removal and retired tree/overflow/index pages. `IndexBuildBegin` reserves an `IndexId` and its root page before any index page image is logged so interrupted builds reclaim cleanly. Checkpoint WALs also retain a checksummed `PageImage` for page 0 so recovery can restore the meta page.

---

## 8. Logical Z-Set CDC Log (`<db_dir>/cdc/`)

Persisted in `<db_dir>/cdc/` as append-only CRC32C-checksummed `.clog` segment files (`seg_0000000000000001.clog`, ...) plus an atomically replaced `manifest.current`.

### 8.1 Segment File (`.clog`)
- **Header (32 B):** `magic ("FDBC")`, `version = 1u32`, `seg_id: u64`, `first_commit_ts: u64`, `reserved: u32`, `header_crc32c: u32`.
- **Frames (28 B header + payload):** `frame_magic ("CFRM")`, `crc32c: u32` (over `commit_ts || txn_id || payload_len || payload`), `commit_ts: u64`, `txn_id: u64`, `payload_len: u32`, followed by `[entry_count: u32, CdcEntry...]` where each `ZSetDelta` carries a self-describing `ColumnarBlock` (see below).
- **Sealed Trailer (written on segment rotation):** Sparse timestamp index (`magic "CIDX"`, `entry_count: u32`, `[(commit_ts: u64, file_offset: u64)]`) + 36 B footer (`index_offset`, `min_commit_ts`, `max_commit_ts`, `frame_count`, `magic "FDBC"`, `footer_crc32c`).

#### `ColumnarBlock` (24 B header + payload)

The shared self-describing columnar encoding, reused by the Phase 4B-5 spill `.run` and
`ColumnarSpine` `.spine` files:

| Range | Field |
| :-- | :-- |
| `[0..4]` | `magic` = `"FDBB"` |
| `[4..8]` | `row_count: u32` |
| `[8..12]` | `col_count: u32` |
| `[12..16]` | `flags: u32` — bit 0 `HAS_WEIGHTS`, bit 1 `HAS_KEYS` (present in sorted `.run`/`.spine` blocks; rejected by keyless CDC decoders) |
| `[16..20]` | `payload_len: u32` |
| `[20..24]` | `crc32c: u32` — **over `[4..20] || payload`** |
| `[24..]` | payload: `DataType` tags, `nullable`/`has_nulls` bitsets, optional packed encoded keys (`[u32; row_count + 1]` offsets + key bytes iff `HAS_KEYS`), Arrow validity bitmaps, column arrays, then `i64` Z-set weights if `HAS_WEIGHTS` |

`payload_len` is part of the header because the decoder is a cursor over a buffer holding
several consecutive entries and must know where each block ends.

The checksum covers the header's own fields, not just the payload: a flipped bit in `row_count`,
`col_count`, `flags` or `payload_len` is therefore detected. Only the magic is excluded, since it
is validated by direct comparison before the checksum is read. This matters most outside
`.clog`/`wal.log` — there the enclosing frame CRC would catch a header flip anyway, but a `.run`
or `.spine` file has no outer checksum of its own.

> **Wire-format change.** Widening the CRC from payload-only to `[4..20] || payload` changes the
> `ColumnarBlock` encoding, and therefore the `.clog` format. Blocks written by earlier builds
> fail the checksum. Phase 4A is pre-release and the `FILE_MAGIC`/`WAL_MAGIC` bump already
> invalidates such databases, so there is no migration: recreate the directory.

### 8.2 Manifest (`cdc/manifest.current`)

**Header (12 B):**

| Range | Field |
| :-- | :-- |
| `[0..4]` | `magic` = `"FDBM"` |
| `[4..8]` | `format_version` = `1u32` — checked for **exact equality**; a mismatch is `Error::UnsupportedFormatVersion` |
| `[8..12]` | `body_crc32c: u32` — CRC32C over **every byte from offset 12 to EOF** (the header's own fields are not covered; the magic and version are validated by direct comparison) |

**Body (from offset `12`):**

| Size | Field |
| --: | :-- |
| 8 | `seq: u64` — monotonic manifest generation; also names the `manifest.<seq>.tmp` staging file |
| 8 | `next_seg_id: u64` |
| 8 | `flushed_commit_ts: u64` |
| 8 | `min_available_commit_ts: u64` — oldest `commit_ts` this log can still serve (`0` = nothing pruned) |
| 4 | `segment_count: u32` |
| `45 * segment_count` | `CdcSegmentMeta` records, oldest first |
| 4 | `slot_count: u32` |
| variable | `CdcSlot` records |

Each **`CdcSegmentMeta`** is a fixed **45 bytes**:

| Size | Field |
| --: | :-- |
| 8 | `seg_id: u64` |
| 8 | `min_commit_ts: u64` |
| 8 | `max_commit_ts: u64` |
| 8 | `data_end_offset: u64` — end of frame payload data (equals `byte_len` while active, equals `index_offset` once sealed) |
| 8 | `byte_len: u64` — total file size, including the sparse index + footer once sealed |
| 4 | `frame_count: u32` |
| 1 | `sealed: u8` — `0` = active, `1` = sealed; any other value is rejected as corruption |

Each **`CdcSlot`** is variable-length:

| Size | Field |
| --: | :-- |
| 4 | `name_len: u32` |
| `name_len` | `name` UTF-8 bytes |
| 8 | `acked_commit_ts: u64` |
| 1 | `has_table_filter: u8` — `0` = no filter (all tables), `1` = a filter follows; any other value is rejected as corruption |
| 4 | `table_count: u32` — **present only when `has_table_filter == 1`** |
| `4 * table_count` | one `table_id: u32` per filtered table — **present only when `has_table_filter == 1`** |

- Every `u32` count (`segment_count`, `slot_count`, `name_len`, `table_count`) is bounded against the bytes that remain *before* anything is reserved for it, so a corrupt count reports `Error::CdcCorrupt` with the offending field's offset instead of attempting a huge allocation. Decoding also rejects **trailing bytes** after the last slot.
- Atomically written via `manifest.<seq>.tmp` -> `sync_all` -> `rename` -> directory `fsync`. `manifest.current` is read and CRC-verified **before** any leftover `manifest.*.tmp` is swept; if it is missing or undecodable, a CRC-verified `manifest.<seq>.tmp` is adopted and promoted in its place. If nothing decodes, the caller rebuilds state by scanning the `.clog` files rather than assuming empty history.

### 8.3 Two-Log Crash Atomicity
1. Stage 1 logs `[LogicalDeltaChunk..., TxnCommit]` atomically into `wal.log`; Stage 2 runs one group `fdatasync`.
2. Stage 3 appends the committed frame to `cdc/seg_*.clog` in strict `commit_ts` order.
3. `checkpoint()` calls `cdc.flush_and_sync()` **before** truncating `wal.log`.
4. `Database::open()` sanitizes/truncates any torn `.clog` tail, runs WAL recovery, and projects all committed frames with `commit_ts > cdc_last_ts` into `cdc/` before `sync`. A frame that cannot be projected never fails `open()`: the CDC log is marked degraded (`CdcStats::degraded`), an I/O-class failure stops projection and keeps the remaining frames in `wal.log` (`degraded_retryable`, so `checkpoint()` will not truncate it), and any other failure skips just that frame.

### 8.4 Size limits
- One `.clog` frame payload — i.e. one whole transaction's CDC frame — is capped at **256 MiB** (`MAX_FRAME_PAYLOAD_LEN`, tunable downward via `cdc.max_txn_frame_bytes`). The cap is enforced **before** the transaction is appended to `wal.log`, so an oversized transaction fails cleanly pre-commit with `Error::Unsupported` instead of committing durably with a CDC frame that can never be written. `Database::open()`'s WAL-tail projection applies the identical cap.
- One `WalRecord::LogicalDeltaChunk` payload is bounded by **both** `cdc.wal_chunk_rows` (default 4096 rows) and `cdc.wal_chunk_bytes` (default 8 MiB, minimum 64 KiB); whichever binds first determines the chunk. Rows alone are not a size bound, since a few thousand rows of large `VarBytes`/`VarChar` values can encode to gigabytes.
- A WAL frame whose payload would exceed `u32::MAX` is **rejected** at encode time rather than written with a truncated `payload_len`. A truncated length still passes its own CRC over the shorter range it claims, so recovery would have classified the frame as a torn tail and silently discarded the entire WAL suffix.

---

## 8.5 Columnar Run Files (`.run` / `.spine`, `"FDBR"` Format v1)

Ephemeral OLAP spills use Format v1. Phase 5 DBSP `ColumnarSpine` runs (`.spine`) are intended
to share the run layout with the descriptor protection described below.

An OLAP spill is named `q_<query_id>_<seq>.run`. By default it lives under
`<db_dir>/tmp_spill`. With `exec.spill_dir` configured, the database uses a child named
`fdb-spill-<hash>` under that root, derived from the canonical database path. The namespace
is created on first spill. On Unix, new namespace directories use mode `0700` and new runs
and lock files use mode `0600`, subject to the process umask.

The `.fdb-spill.lock` file provides exclusive namespace ownership for the spill manager and
its live file handles. Open sweeps orphaned runs only after acquiring that lock. The last
file handle unlinks its run, and spill files are written without `fsync`. The filesystem must
support advisory locking, and the namespace needs a trusted parent path. A database move
can leave the previous namespace behind. Legacy runs stored directly in a shared root need
separate cleanup after the older processes have closed.

- **File Header (64 B):** `magic ("FDBR")`, `version = 1u32`, `flags: u32` (`bit 0 = SORTED`, `bit 1 = HAS_WEIGHTS`, `bit 2 = HAS_BLOOM`), `block_count: u32`, `row_count: u64`, `index_offset: u64`, `bloom_offset: u64` (`0` if absent), `schema_offset: u64` (`64`), `schema_len: u32`, `reserved: [u8; 8]` (zero), `header_crc32c: u32` (CRC32C over `[4..60]`).
- **Schema & Sort Descriptor (at byte 64):** `col_count: u32`, per-column `(data_type: u8, nullable: u8, name_len: u32, name_utf8)`, `sort_key_count: u32`, per-key `flags: u8` (`bit 0 = asc`, `bit 1 = nulls_first`).
- **Data Blocks `0..M-1`:** Verbatim `ColumnarBlock` (`"FDBB"`) frames carrying `FLAG_HAS_KEYS` iff `SORTED` and `FLAG_HAS_WEIGHTS` iff `HAS_WEIGHTS`.
- **Sparse Block Index (at `index_offset`):** `entry_count: u32`, per-block `(file_offset: u64, block_len: u32, row_count: u32, min_key_len: u32, min_key, max_key_len: u32, max_key)`, trailing `index_crc32c: u32`. Enables $O(\log B)$ block seek.
- **Optional Blocked Bloom Filter (at `bloom_offset`, iff `HAS_BLOOM`):** `num_blocks: u32` (64-byte cache-line blocks), `hash_seed: u64`, `data: [u8; num_blocks * 64]`, trailing `bloom_crc32c: u32`.
- **File Footer (16 B at EOF − 16):** `index_offset: u64`, `magic ("FDBR")`, `footer_crc32c: u32` (CRC32C over `[0..12]`).

Run readers return `Error::SpillCorrupt` with the file path for format and codec violations,
including premature EOF while reading an expected section. Other filesystem I/O failures
propagate as `Error::Io` with their original diagnostics.

Format v1 validates the structure of the schema and sort descriptor, whose bytes lie
outside all CRC32C coverage. A change that preserves the structure, such as a valid column
name or sort flag, can pass validation. Durable adoption requires a new run format version
that covers the full descriptor with a checksum and verifies it before using the descriptor.

---

## 9. Format versions and compatibility

`format_version` in the MetaPage is checked for **exact equality** (`1`) on every open, in both directions. There is **no in-place migration and no downgrade**, and a checkpoint does **not** convert a database between versions.

| Version | Scope |
|--------:|-------|
| 1 | Clean-slate Format v1: relational Arrow-native PAX leaves (no per-slot `weights[]`), secondary B+ trees with IEEE-754 `total_cmp` float keys, `CatalogData` tables + indexes + views, WAL records `1..=18` with `LogicalDeltaChunk` and `LogicalDdl`, and the `<db_dir>/cdc/` Z-set CDC log. |

Opening a database whose version differs from `1` fails immediately with
`Error::UnsupportedFormatVersion { found, expected }` without modifying on-disk files. The same
check applies to the CatalogPage's `schema_version`.

Because `format_version` numbers have been reused across mutually incompatible layouts, file
identity -- not the version number -- is what separates this format from its predecessors. The
historical MetaPage magic `"PAXDB001"` is rejected with
`Error::UnsupportedFileFormat { found, expected }` instead of being reinterpreted, and the
historical WAL frame magic `"WAL1"` no longer decodes. There is no migration path: the data must
be exported with a build that reads that format. The identity rejection happens before recovery
reads or truncates `wal.log`, so a failed open leaves both files byte-identical.
