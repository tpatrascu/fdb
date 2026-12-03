# `fdb` On-Disk Storage Format Specification (v3 — Arrow-Native PAX + Secondary B+ Trees + DBSP Z-Sets)

All multi-byte integers and IEEE-754 floats are encoded in **little-endian** byte order.
All pages in `data.pax` have a fixed runtime-configured `page_size` (power of 2 in `8192..=65536`; default `32768`), stored in 64-byte aligned `arrow_buffer::Buffer` frames in the Copy-on-Write buffer pool.
Every page is located at byte offset `page_id * page_size`.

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
| 32     | 8    | `file_magic`       | ASCII `"PAXDB001"` |
| 40     | 4    | `format_version`   | `3` (see [§8 Format versions](#8-format-versions-and-compatibility)) |
| 44     | 4    | `page_size`        | Page size in bytes (e.g. `16384`, `32768`, `65536`) |
| 48     | 4    | `next_page_id`     | Total allocated page count (high-water mark) |
| 52     | 4    | `free_list_head`   | Head `PageId` of free list (`0` = empty) |
| 56     | 4    | `catalog_page_id`  | Root `PageId` of catalog (`1`) |
| 60     | 4    | `next_table_id`    | Next `TableId` to allocate |
| 64     | 8    | `checkpoint_lsn`   | Last completed checkpoint LSN |
| 72     | 8    | `next_txn_id`      | Next `TxnId` watermark at checkpoint |
| 80     | 8    | `next_commit_ts`   | Next `commit_ts` watermark at checkpoint |
| 88     | 4    | `next_index_id`    | Next `IndexId` to allocate |

### Catalog Page (`PageId(1)`, `PageType::Catalog`)
- Bytes `32..36`: `payload_len: u32`
- Bytes `36..36 + payload_len`: `table_count: u32`, followed by `TableCatalogEntry` records (`TableSchema`, `root_page_id: u32`, `next_row_id: u64`, `avg_varlen_budget: u32`), immediately followed by `index_count: u32` and `IndexCatalogEntry` records (`IndexDef`, `root_page_id: u32`).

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
4. `weights: [i64; N]` -> zero-copy Arrow `Int64Array` (DBSP Z-set signed multiplicity per slot, unconditionally present on every PAX leaf page)
5. User columns `0..num_columns`:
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
| 0      | 4    | `magic`       | `0x57414C31` (`"WAL1"`) |
| 4      | 4    | `crc32c`      | CRC32C of bytes `8..32 + payload_len` |
| 8      | 8    | `lsn`         | Monotonic Log Sequence Number |
| 16     | 8    | `txn_id`      | Originating `TxnId` (`0` for system/checkpoint/SMO) |
| 24     | 1    | `record_type` | `WalRecordType` discriminator |
| 25     | 3    | `reserved`    | Zero |
| 28     | 4    | `payload_len` | Length of serialized record payload |
| 32     | `payload_len` | `payload` | Record-specific binary payload |


New WAL record types use the existing framing and little-endian fields:

| Type | Record | Payload |
| ---: | --- | --- |
| 11 | `TreeSplit` | `table_id: u32`, `new_root: u32` (`PageId::NONE` if unchanged), `page_count: u32`, then `(page_id: u32, image_len: u32, image)` for each changed page |
| 12 | `UpdateColumns` | `table_id: u32`, `page_id: u32`, `slot: u16`, `update_count: u32`, then `(column_index: u16, encoded Value)` in write order |
| 13 | `DropTable` | `table_id: u32`, `catalog_image_len: u32`, the catalog image, and `page_encoding: u8`. Encoding 0 stores `page_count: u32` and ascending `page_id: u32` entries. Encoding 1 stores a bitmap through the end of the frame with low-bit-first indexing by page ID. Includes both table and dependent secondary index pages. |
| 14 | `IndexInsert` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes |
| 15 | `IndexDelete` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes |
| 16 | `IndexTreeSplit` | `table_id: u32`, `index_id: u32`, `new_root: u32` (`PageId::NONE` if unchanged), `page_count: u32`, then `(page_id: u32, image_len: u32, image)` |
| 17 | `DropIndex` | `table_id: u32`, `index_id: u32`, `catalog_image_len: u32`, catalog image, and `page_encoding: u8` + retired index page list/bitmap |
| 18 | `IndexBuildBegin` | `table_id: u32`, `index_id: u32`, `root_page_id: u32`. Logged before the root page of a new secondary index is written, before any root or child page image is logged. |

The current reader accepts legacy `LeafSplit` and `UpdateInPlace` frames. A `DropTable` frame atomically records catalog removal and the set of retired tree and overflow pages. A `DropIndex` frame does the same for one secondary index. An `IndexBuildBegin` frame reserves an `IndexId` together with its allocated root page *before* the root image is logged, so recovery can both keep the `next_index_id` watermark past every identity the log ever mentions and reclaim the pages of a build that never reached the durable catalog. Recovery keeps later page owners and reconstructs the free list when redo invalidates it. Checkpoint WALs also retain a checksummed `PageImage` for page 0 so recovery can restore the meta page.

Older binaries cannot read the new WAL records, and they cannot read the new disk format either — see §8.

---

## 8. Format versions and compatibility

`format_version` in the MetaPage is checked for **exact equality** on every open, in both
directions. There is **no in-place migration and no downgrade**, and a checkpoint does **not**
convert a database between versions: a checkpoint rewrites page 0 with the *current* version, so
checkpointing before swapping binaries does not make a newer database readable by an older one.

| Version | Introduced by | Change |
|--------:|---------------|--------|
| 1 | — | PAX leaves, clustered B+ tree keyed by `RowId`, catalog v1 (tables only). |
| 2 | secondary indexes | Catalog v2 adds secondary index entries; `IndexInternal` (6) and `IndexLeaf` (7) page types; index WAL records. |
| 3 | float key contract fix | Secondary index float keys use IEEE-754 **total order** with no signed-zero canonicalization, matching the comparator used by SQL comparisons, sort order, DBSP keys and Arrow scan pushdown. A version 2 float index encodes `-0.0` as `+0.0`, so it would answer range and `UNIQUE` queries inconsistently with every other comparison in the engine. |

Opening a database whose version differs from the running build fails with
`Error::UnsupportedFormatVersion { found, expected }`, which names both versions and states that
no in-place migration exists.

### Moving data between versions

The supported path is export and reload: read the data with a build that matches the file's
version (for example `fdb-sql -c "SELECT ... "` or the library API) and insert it into a database
created by the target build. `pax-inspect <dir> summary` reports the version of a file it can
open. There is no tool that rewrites a database in place.

### Upgrade and rollback checklist

1. Take a copy of the database directory before swapping binaries. This is the only rollback
   mechanism: the previous binary cannot open a database the new one has opened.
2. Open with the new binary. A version mismatch fails immediately and leaves the files untouched,
   so an accidental swap is detected on startup rather than part-way through a workload.
3. To go back, restore the copy. Do **not** expect a checkpoint, `VACUUM` or `DROP`/recreate cycle
   to produce a file the older binary accepts.
