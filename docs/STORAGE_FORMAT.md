# `fdb` On-Disk Storage Format Specification (Format v1 — Arrow-Native PAX + Secondary B+ Trees + Logical Z-Set CDC Log)

All multi-byte integers and IEEE-754 floats are encoded in **little-endian** byte order unless a
section explicitly specifies big-endian (notably secondary index and sort keys in [§6](#6-secondary-index-b-tree-pages-pagetypeindexinternal--6-pagetypeindexleaf--7)).
All pages in `data.pax` have a fixed runtime-configured `page_size` (power of 2 in `8192..=65536`;
default `32768`, validated by `validate_page_size` in [`page/mod.rs`](../src/page/mod.rs)), stored
in 64-byte aligned `arrow_buffer::Buffer` frames in the Copy-on-Write buffer pool. Every page is
located at byte offset `page_id * page_size`.

For operational procedures (inspecting files with `pax-inspect`, backups, and recovery), see
[OPERATIONS.md](OPERATIONS.md). For CDC consumer workflows, see [CDC.md](CDC.md).

---

## 0. Database Directory Layout

A database is a directory. `Database::open` ([`db.rs`](../src/db/mod.rs)) creates or opens `fdb.lock`,
`data.pax`, `wal.log`, and (when CDC is enabled) `cdc/`; `tmp_spill/` is created lazily on the
first query spill. Nothing else belongs in the directory:

| Entry | Purpose | Spec |
| :-- | :-- | :-- |
| `fdb.lock` | Advisory exclusive open lock (`File::try_lock`). Acquired first; a second process opening the same directory fails with `WouldBlock` rather than corrupting it. Holds no payload (0 bytes). | — |
| `data.pax` | The paged heap: meta page, catalog page, PAX leaves, B+ tree internals, overflow pages, free pages, and secondary index pages. | [§1](#1-common-page-header-32-bytes-offset-032)–[§6](#6-secondary-index-b-tree-pages-pagetypeindexinternal--6-pagetypeindexleaf--7) |
| `wal.log` | Write-ahead log; the source of truth for both page state and logical deltas. Replaced atomically via transient `wal.checkpoint.<pid>.<id>` during truncating checkpoints and when a database is opened ([`wal/manager.rs`](../src/wal/manager.rs)). | [§7](#7-write-ahead-log-wallog-framing) |
| `cdc/` | Logical Z-set CDC log: `seg_<16-digit-id>.clog` segments plus `generation.floor` and `manifest.current` (atomically staged via `manifest.<seq>.tmp`). Frames are recorded selectively for tables covered by persisted `CatalogData::cdc_config`, active durable base slots, or non-constant materialized views. | [§8](#8-logical-z-set-cdc-log-db_dircdc) |
| `views/` | Checkpoints of materialized views: one directory `v_<view_id>/` each, with `manifest.current` and the `.spine` runs it names. `cdc/` in there holds the [output log](#87-view-output-logs-viewsv_idcdce_epoch) of a durably subscribed view. | [§8.6](#86-view-checkpoints-viewsv_id) |
| `tmp_spill/` | Default namespace for ephemeral query spill files (`q_<query_id>_<seq>.run`), temporary paged run indexes (`x_<seq>.idx`), session tables (`t_<session_id>_<seq>.pax`) and their advisory lock (`.fdb-spill.lock`). `exec.spill_dir` selects a configured root instead. | [§8.5](#85-columnar-run-files-run--spine-fdbr-format-v1) |

Only `data.pax`, `wal.log`, `cdc/`, and `views/` carry durable state. See [`docs/CDC.md`](CDC.md) for how
`wal.log` and `cdc/` stay mutually consistent.

### Annotated Hex Dump Reference Database

All annotated hex dumps in this document were captured verbatim with `xxd` from a real 8 KiB-page
database created with `fdb-sql <db_dir> --page-size 8192` using the following SQL:

```sql
CREATE TABLE items (
    id INT NOT NULL PRIMARY KEY,
    category VARCHAR NOT NULL,
    price INT,
    note VARCHAR
);
CREATE INDEX idx_cat_price ON items (category, price);
INSERT INTO items VALUES
    (1, 'book', 10, 'short'),
    (2, 'book', 20, 'hardcover-edition-2026'),
    (3, 'game', 45, NULL),
    (4, 'tool', 30, 'precision-screwdriver-set');
UPDATE items SET price = 25 WHERE id = 2;
CHECKPOINT;
```

For the dumps of the meta page, the PAX leaf, the WAL and the CDC log, `ALTER DATABASE SET CDC CAPTURE ALL TABLES`
ran before these statements.

---

## 0.5 Checksum Algorithm and Coverage

Every checksum in `fdb` uses **CRC32C (Castagnoli)** implemented in pure Rust in
[`checksum.rs`](../crates/fdb-query/src/checksum.rs) (`crc32c` and `crc32c_update`):

- **Polynomial (reflected / bit-reversed):** `0x82F6_3B78` (standard Castagnoli polynomial `0x1EDC6F41` reflected).
- **Initialization & finalization:** initial accumulator `0xFFFF_FFFF` (`!prev` with `prev = 0`), final XOR `0xFFFF_FFFF` (`!crc`).
- **Incremental chaining:** `crc32c_update(prev, chunk)` continues an existing CRC32C value across discontiguous slices (used for page headers with zeroed checksum bytes and `ColumnarBlock` header+payload).
- **Standard test vector (RFC 3720 / iSCSI):** `crc32c(b"123456789") == 0xE306_9283`.
- **On-disk encoding:** 4-byte little-endian `u32`.

### Checksum Coverage Matrix

| Structure | File | Stored at | Covered byte range | Excluded from CRC | Source |
| --- | --- | --- | --- | --- | --- |
| Every page (`PageHeader`) | `data.pax` | `[4..8]` | `[0..4] \|\| [0,0,0,0] \|\| [8..page_size]` | Only the stored checksum field itself (zeroed in the CRC input) | `compute_page_checksum` in [`page/mod.rs`](../src/page/mod.rs) |
| WAL frame | `wal.log` | `[4..8]` | `[8..32 + payload_len]` (`lsn \|\| txn_id \|\| record_type \|\| reserved \|\| payload_len \|\| payload`) | `magic` (`[0..4]`) and `crc32c` (`[4..8]`) | `encode_wal_frame` / `decode_wal_frame` in [`wal/record.rs`](../src/wal/record.rs) |
| CDC `.clog` segment header | `cdc/seg_*.clog` | `[28..32]` | `[0..28]` (`magic \|\| version \|\| seg_id \|\| first_commit_ts \|\| reserved`) | `header_crc32c` (`[28..32]`) | `encode_segment_header` in [`cdc/segment.rs`](../src/cdc/segment.rs) |
| CDC `.clog` frame | `cdc/seg_*.clog` | `[4..8]` | `[8..28 + payload_len]` (`commit_ts \|\| txn_id \|\| payload_len \|\| payload`) | `frame_magic` (`[0..4]`) and `frame_crc32c` (`[4..8]`) | `SegmentWriter::append_frame` in [`cdc/segment.rs`](../src/cdc/segment.rs) |
| CDC `.clog` sparse index | `cdc/seg_*.clog` | — | **Not checksummed** (magic `"CIDX"` and bounds checked on read) | Entire sparse index section | `SegmentWriter::seal_and_sync` in [`cdc/segment.rs`](../src/cdc/segment.rs) |
| CDC `.clog` sealed footer | `cdc/seg_*.clog` | `[32..36]` (EOF − 4) | `[0..32]` (`index_offset \|\| min_commit_ts \|\| max_commit_ts \|\| frame_count \|\| magic`) | `footer_crc32c` (`[32..36]`) | `SegmentWriter::seal_and_sync` in [`cdc/segment.rs`](../src/cdc/segment.rs) |
| `ColumnarBlock` | `.clog`, `wal.log`, `.run`, `.spine` | `[20..24]` | `[4..20] \|\| [24..24 + payload_len]` (`row_count \|\| col_count \|\| flags \|\| payload_len \|\| payload`) | `magic` (`[0..4]`) and `crc32c` (`[20..24]`) | `block_crc` in [`exec/block.rs`](../crates/fdb-query/src/exec/block.rs) |
| CDC manifest | `cdc/manifest.current` | `[8..12]` | `[12..EOF]` (entire manifest body) | `magic` (`[0..4]`), `format_version` (`[4..8]`), and `body_crc32c` (`[8..12]`) | `CdcManifest::encode` / `decode` in [`cdc/manifest.rs`](../src/cdc/manifest.rs) |
| View output commit header | `seg_*.vclog` | `[48..52]` | `[0..48]` | Only the checksum itself | `Sink::commit` in [`view_log/codec.rs`](../src/cdc/view_log/codec.rs) |
| View output commit body | `seg_*.vclog` | Trailing 4 B | All blocks with their length prefixes, the trailer's count and length, then the header | — | `Sink::commit` in [`view_log/codec.rs`](../src/cdc/view_log/codec.rs) |
| View output manifest | `views/v_*/cdc/e_*/manifest.current` | Trailing 4 B | Everything before it | — | `Binding::publish` in [`view_log/manifest.rs`](../src/cdc/view_log/manifest.rs) |
| Run file header | `*.run` / `*.spine` | `[60..64]` | `[4..60]` (`version..reserved`, including `schema_crc32c` at `[52..56]`) | `magic` (`[0..4]`) and `header_crc32c` (`[60..64]`) | `RunFileWriter::finish` in [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |
| Run file schema descriptor | `*.run` / `*.spine` | Header `[52..56]` (`schema_crc32c`) | `[64..64 + schema_len]` (schema, sort keys, and Bloom key policy) | Checked before use when `RUN_FLAG_HAS_DESCRIPTOR_CRC` (mandatory in v1) is set | `encode_schema_descriptor` / `RunFileWriter::finish` in [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |
| Run file sparse block index | `*.run` / `*.spine` | Trailing 4 B | `entry_count \|\| entries...` up to trailing CRC | Trailing `index_crc32c` | `RunFileWriter::finish` in [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |
| Run file Bloom filter | `*.run` / `*.spine` | Trailing 4 B | `num_blocks \|\| hash_seed \|\| data` | Trailing `bloom_crc32c` | `BlockedBloomFilter::write_to` in [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |
| Run file footer | `*.run` / `*.spine` | `[12..16]` (EOF − 4) | `[0..12]` (`index_offset \|\| magic`) | `footer_crc32c` (`[12..16]`) | `RunFileWriter::finish` in [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |

---

## 1. Common Page Header (32 bytes, offset `0..32`)

Implemented by `PageHeader` in [`page/mod.rs`](../src/page/mod.rs):

| Offset | Size | Field            | Description |
|-------:|-----:|------------------|-------------|
| 0      | 2    | `page_magic_type`| Low byte (`0`) = `0x50` (`'P'`), high byte (`1`) = `PageType` enum |
| 2      | 2    | `flags`          | Reserved page-type bitflags (`0`) |
| 4      | 4    | `checksum`       | CRC32C of entire page with bytes `4..8` zeroed |
| 8      | 4    | `page_id`        | Logical `PageId` (`u32`) |
| 12     | 4    | `table_id`       | Owning `TableId` (`0` for `Meta`, `Catalog`, `Free`) |
| 16     | 8    | `lsn`            | Log Sequence Number of last WAL record applied to this page |
| 24     | 4    | `schema_version` | Table schema version on `PaxLeaf`; `FORMAT_VERSION` (`1`) on `Meta` and `Catalog`; `0` on `BTreeInternal`, `Overflow`, `Free`, `IndexInternal`, and `IndexLeaf` |
| 28     | 4    | `reserved`       | Reserved (zero) |

### `PageType` Enum
- `0`: `Meta` (always `PageId(0)`)
- `1`: `BTreeInternal`
- `2`: `PaxLeaf`
- `3`: `Overflow`
- `4`: `Catalog` (always `PageId(1)`)
- `5`: `Free` (linked list of reusable pages; bytes `32..36` store `next_free: PageId (u32)`, `0` = end of free list, rest of page zeroed; see `init_free_page` / `read_free_page_next` in [`page/mod.rs`](../src/page/mod.rs))
- `6`: `IndexInternal` (secondary B+ tree internal node)
- `7`: `IndexLeaf` (secondary B+ tree leaf node)

---

## 2. Meta Page (`PageId(0)`, `PageType::Meta`)

Implemented by `MetaPageData` in [`page/meta.rs`](../src/page/meta.rs). Starts immediately after the
32-byte common header (offset `32`):

| Offset | Size | Field                   | Description |
|-------:|-----:|-------------------------|-------------|
| 32     | 8    | `file_magic`            | ASCII `"PAXDB004"` (`50 41 58 44 42 30 30 34`) |
| 40     | 4    | `format_version`        | `1` (see [§9 Format versions](#9-format-versions-and-compatibility)) |
| 44     | 4    | `page_size`             | Page size in bytes (`8192`, `16384`, `32768`, or `65536`) |
| 48     | 4    | `next_page_id`          | Total allocated page count (high-water mark) |
| 52     | 4    | `free_list_head`        | Head `PageId` of free list (`0` = empty) |
| 56     | 4    | `catalog_page_id`       | Root `PageId` of catalog (`1`) |
| 60     | 4    | `next_table_id`         | Next `TableId` to allocate. System tables have fixed IDs and do not raise it, see [below](#system-tables) |
| 64     | 8    | `checkpoint_lsn`        | Last completed checkpoint LSN |
| 72     | 8    | `next_txn_id`           | Next `TxnId` watermark at checkpoint |
| 80     | 8    | `next_commit_ts`        | Next `commit_ts` watermark at checkpoint |
| 88     | 4    | `next_index_id`         | Next `IndexId` to allocate |
| 92     | 4    | `next_view_id`          | Next `ViewId` to allocate |
| 96     | 8    | `cdc_flushed_commit_ts` | Highest `commit_ts` durably flushed in `<db_dir>/cdc/` at checkpoint |
| 104 | 8 | `committed_head` | Highest committed timestamp including paired logical DDL |
| 112 | 16 | `database_id` | Random ID, drawn from the operating system when the database is created. It never changes, and a copy of the files has the same one. Zero is refused with `Error::CorruptPage` |
| 128 | 4 | `free_pages` | Length of the free list |

Bytes `132..page_size` are zero-filled.

### Annotated Hex Dump: Meta Page (`data.pax`, offset `0x0000..0x0080`)

Captured with `xxd -l 128 data.pax` after the checkpoint.

```text
00000000: 5000 0000 bca3 7f13 0000 0000 0000 0000  P...............
00000010: 1f00 0000 0000 0000 0100 0000 0000 0000  ................
00000020: 5041 5844 4230 3034 0100 0000 0020 0000  PAXDB004..... ..
00000030: 0500 0000 0000 0000 0100 0000 0200 0000  ................
00000040: 1e00 0000 0000 0000 0300 0000 0000 0000  ................
00000050: 0400 0000 0000 0000 0300 0000 0100 0000  ................
00000060: 0300 0000 0000 0000 0300 0000 0000 0000  ................
00000070: 2d29 2a41 13b9 9950 f28d 496c e759 6e98  -)*A...P..Il.Yn.
```

| Offset | Hex bytes (LE) | Field | Decoded value |
| ---: | --- | --- | --- |
| `0..2` | `50 00` | `page_magic_type` | `0x50` (`'P'`), `PageType::Meta` (`0`) |
| `2..4` | `00 00` | `flags` | `0` |
| `4..8` | `bc a3 7f 13` | `checksum` | `0x137fa3bc` (verified CRC32C of 8192 B page with `4..8` zeroed) |
| `8..12` | `00 00 00 00` | `page_id` | `PageId(0)` |
| `12..16` | `00 00 00 00` | `table_id` | `TableId(0)` |
| `16..24` | `1f 00 00 00 00 00 00 00` | `lsn` | `Lsn(31)` (LSN of checkpoint's `PageImage(META)` frame) |
| `24..28` | `01 00 00 00` | `schema_version` | `1` (`FORMAT_VERSION`) |
| `28..32` | `00 00 00 00` | `reserved` | `0` |
| `32..40` | `50 41 58 44 42 30 30 34` | `file_magic` | `"PAXDB004"` |
| `40..44` | `01 00 00 00` | `format_version` | `1` |
| `44..48` | `00 20 00 00` | `page_size` | `8192` (`0x2000`) |
| `48..52` | `05 00 00 00` | `next_page_id` | `5` (pages `0..=4` allocated) |
| `52..56` | `00 00 00 00` | `free_list_head` | `PageId(0)` (empty free list) |
| `56..60` | `01 00 00 00` | `catalog_page_id` | `PageId(1)` |
| `60..64` | `02 00 00 00` | `next_table_id` | `2` (`items` took `TableId(1)`) |
| `64..72` | `1e 00 00 00 00 00 00 00` | `checkpoint_lsn` | `Lsn(30)` |
| `72..80` | `03 00 00 00 00 00 00 00` | `next_txn_id` | `TxnId(3)` |
| `80..88` | `04 00 00 00 00 00 00 00` | `next_commit_ts` | `4` |
| `88..92` | `03 00 00 00` | `next_index_id` | `3` (`items_pkey` = 1, `idx_cat_price` = 2) |
| `92..96` | `01 00 00 00` | `next_view_id` | `1` |
| `96..104` | `03 00 00 00 00 00 00 00` | `cdc_flushed_commit_ts` | `3` |
| `104..112` | `03 00 00 00 00 00 00 00` | `committed_head` | `3` |
| `112..128` | `2d 29 2a 41 13 b9 99 50 f2 8d 49 6c e7 59 6e 98` | `database_id` | `2d292a4113b99950f28d496ce7596e98`, random |
| `128..132` | `00 00 00 00` | `free_pages` | `0` |

### Catalog Page (`PageId(1)`, `PageType::Catalog`)

Implemented by `CatalogData` in [`page/meta.rs`](../src/page/meta.rs) using `TableSchema::encode`
and `IndexDef::encode` in [`types.rs`](../crates/fdb-query/src/types.rs):
- Bytes `32..36`: `payload_len: u32`
- Bytes `36..36 + payload_len`:
  1. `table_count: u32`, followed by `TableCatalogEntry` records (`TableSchema`, `root_page_id: u32`, `next_row_id: u64`, `avg_varlen_budget: u32`, `owner: u32`, `creator: u32`)
     - `owner` is the ID of the subscription that fills the table, or `0`. It has to agree with the relations of that subscription in item 10.
     - `creator` is the ID of the [user](SQL.md#users-and-rights) who created the table, or `0` for the host. The user may have been dropped since. IDs of users are not reused.
     - `TableSchema`: `table_id: u32`, `version: u32`, `name` (`u32` len + UTF-8), `col_count: u16`, per-column `ColumnDef` (`name`, `data_type` via `DataType::encode` [1 byte `1..=9` for scalars, or 2 bytes `[9 + depth, elem]` with `depth ∈ 1..=4` for `List`], `nullable: u8`, `has_default: u8`, optional encoded `Value`).
  2. `index_count: u32`, followed by `IndexCatalogEntry` records (`IndexDef`, `root_page_id: u32`)
     - `IndexDef`: `index_id: u32`, `table_id: u32`, `name` (`u32` len + UTF-8), `col_count: u16`, `[col_idx: u16; col_count]`, `unique: u8`, `is_primary: u8`.
  3. `view_count: u32`, followed by `ViewCatalogEntry` records (`view_id: u32`, `name_len: u32` + `name` UTF-8 bytes, `sql_definition_len: u32` + `sql_definition` UTF-8 bytes, `refresh_mode: u8` [`0 = Sync`, `1 = Async`], `source_table_count: u32` followed by that many `table_id: u32`, `created_at_commit_ts: u64`, `output_count: u32` followed by that many output column names (`u32` len + UTF-8), `source_view_count: u32` followed by that many `view_id: u32`, `binding_count: u32` followed by that many `(table_id: u32, schema_version: u32, visible_columns: u32)`, `function_count: u32` followed by that many `function_id: u64`)
     - `created_at_commit_ts` is the `commit_ts` at which the view was **created**; it is not a refresh or checkpoint watermark.
     - `source_table_ids` are the tables whose changes the view consumes, including those reached through inlined upstream views. `source_view_ids` are the views its text names. `function_ids` are the permanent IDs of native scalar functions referenced directly by the view (including calls optimized out). The bindings record each table the text reads with the schema version and the number of leading columns it was bound against, so `ADD COLUMN` never changes a reloaded definition. All four lists are ascending without duplicates.
  4. `next_view_id: u32`, one past the highest `ViewId` ever assigned, or `0` if there never was a view. The copy in MetaPage is only written by checkpoints. This one is logged with every CREATE and DROP, so the ID of a dropped view is not assigned again after a crash.
  5. `cdc_config`: persisted `CdcConfig` record (`capture_tag: u8` [`0 = Auto`, `1 = AllTables`, `2 = Tables` + `u32` count + ascending `TableId`s], `segment_size_bytes: u64`, `min_retention_secs: u64`, `max_retention_secs: u64`, `max_retention_bytes: u64`, `view_min_retention_secs: u64`, `view_max_retention_secs: u64`, `view_max_retention_bytes: u64`, `wal_chunk_rows: u64`, `wal_chunk_bytes: u64`, `max_txn_frame_bytes: u64`, `max_txn_delta_rows: u64`, `max_txn_delta_bytes: u64`, `sync_on_append: u8`, `table_retention_count: u32` + `(table_id: u32, flags: u8, optional u64 fields)`, `view_retention_count: u32` + `(view_id: u32, flags: u8, optional u64 fields)`). Validated on decode against live `tables` and `views` IDs and `CdcConfig::validate()`.
  6. Event-time floor count (`u32`), then entries sorted by immutable view ID. Each entry holds `view_id: u32`, `floor_micros: i64`, `effective_commit_ts: u64`, a `u32` source count and strictly sorted pairs of `table_id: u32` and zero-based `column: u32`. The catalog page WAL image carries the update. Recovery checks the cut and rebinds direct non-null timestamp sources. This changes the v1 catalog layout in place. Recreate older databases.
  7. View TTL count (`u32`), then entries sorted by view ID, without duplicates. Each entry holds `view_id: u32` and `ttl_secs: u32` (at least 1). Views without a TTL have no entry. Only CREATE, ALTER and DROP change it. The time since a view was last used is not stored. This changes the v1 catalog layout in place. Recreate older databases.
  8. View creator count (`u32`), then entries sorted by view ID, without duplicates. Each entry holds `view_id: u32`, the ID of the user who created the view (`u32`, at least 1) and `rights_hash: u64`, a hash of the `SELECT` rights to its sources and direct `EXECUTE` rights to its native functions that the view was built with. A right without limits has the same hash whether the user has it by a grant or because it created the source. Views of the host have no entry. If the user does not exist or the hash is not that of its current rights, the next open drops the view, its slots and the materialized views above it.
  9. Ordinary view count (`u32`), then `OrdinaryViewEntry` records in ascending durable view ID order. Each holds a `view_id: u32`, name and defining query (each a `u32` byte length and UTF-8 bytes), a `u32` output count and, per column, its length-prefixed name, encoded `DataType` and `nullable: u8` (0 or 1). Next come a `u32` count of direct ordinary view dependencies and their `u32` IDs, a `u32` table binding count and the same triples as in item 3, and a `u32` count of direct native `function_ids` (`u64`). Then `check_option: u8` (0 none, 1 local, 2 cascaded) and a `u32` trigger count with the trigger records described below, and last `creator: u32` as in item 1. All dependency ID lists are strictly ascending. Every referenced view has a lower ID. Ordinary views share `next_view_id` with durable materialized views. On open, the engine rebinds the queries against the saved column prefixes (using metadata-only function lookup when native functions are disabled) and verifies dependencies, outputs, check options and triggers. It never runs a trigger. No rows, checkpoint or CDC history belong to an ordinary view. This extends the V1 layout in place. Recreate databases written with the previous layout.
     - A trigger record holds its name, `event: u8` (0 insert, 1 update, 2 delete), a `u8` flag and, if it is 1, the text of the `WHEN` condition, and a `u32` action count of at least 1. Each action holds its SQL text, `table_id: u32`, `schema_version: u32`, `visible_columns: u32`, and a `u32` count of the zero-based `u32` ordinals of the columns it writes. The ordinals keep an `INSERT` without a column list correct after `ADD COLUMN`. Strings are length-prefixed as above. Names and events are unique within a view.
  10. Subscription count (`u32`), then `SubscriptionEntry` records in ascending ID order, then `next_subscription_id: u32`, one past the highest ID ever assigned, or `0` if there never was one. IDs are not reused. Each record, implemented in [`ingest/subscription.rs`](../src/ingest/subscription.rs), holds:
     - `subscription_id: u32` and the unique, nonempty name.
     - The scope: `tag: u8`. `0` stands for all tables. `1` is followed by a `u32` count of at least 1 and that many table names, each with an optional predicate. `2` is followed by the name of a view, an optional predicate, a `u32` count and that many key column names. An optional string is a `u8` flag and, if it is 1, the string.
     - The prefix for the names of the local tables.
     - The 16-byte `database_id` of the source, then a `u32` count and the ascending IDs of the databases that the source follows itself.
     - The name of the CDC slot on the source and `slot_generation: u64`.
     - `state: u8`: `0` while the initial copy is incomplete, `1` after that, `2` while its tables are being dropped one by one. The generation is `0` in the first state, not `0` in the second, and either in the third.
     - `ddl_applied_ts: u64`, the source commit of the last applied DDL, or the cut of the initial copy.
     - A `u32` count of relations, ascending by source. Each holds the source as `kind: u8` (`0` table, `1` view) and `id: u32`, the `u32` schema version of the source and the `u32` ID of the local table. The kind has to fit the scope. Every local table exists, is the copy of only one relation and has this subscription as its `owner`.
  11. Pending drop count (`u32`), then `PendingDropEntry` records awaiting deferred physical page reclamation after a `drop_index` or `drop_table` performed while read snapshots were active. They also stand for every index that is being built or was given up, with its current root, so that a crash loses none of its pages. Each entry starts with `tag: u8`, `root_page_id: u32` (`>= 2`), and `table_id: u32`:
      - `tag = 0` (`Index`): followed by `index_id: u32`.
      - `tag = 1` (`Table`): followed by a `u16` count of zero-based `u16` variable-length column indices (used to locate overflow page chains on leaves), then a `u16` count of `(index_id: u32, root_page_id: u32)` pairs for indexes dropped with the table.
      Pending entries must not duplicate `root_page_id` or reference live tables/indexes. Reclaimed once all pre-drop readers end (during `checkpoint()`, subsequent drops, or immediately on `Database::open`).
  12. Blocked view flags: one fixed status byte (`0` = active, `1` = blocked after a native UDF recovery failure) per entry in `views`, in the same order as item 3. Reserving this byte at view creation guarantees that persisting a blocked flag during recovery adds zero bytes and cannot fail with `Error::PageFull`. Because it lives outside `ViewCatalogEntry`, view checkpoints and durable view CDC slots never observe it.

     This, `owner`, every creator, `pending_drops`, `function_ids`, and the blocked view flags extend the V1 layout in place. Recreate databases written with the previous layout.

   Notes for the whole catalog:
     - In-memory views leave no trace in any file. Their IDs have the highest bit set, and no stored view ID has.
     - The catalog alone decides which views exist and what CDC configuration is active. CREATE, DROP, and CDC config mutations log its page image before they return. The saved materialized view state is in [`views/`](#86-view-checkpoints-viewsv_id).
     - `table_count`, `index_count`, `view_count`, the subscription count, and the counts inside a view, subscription or `cdc_config` record are all bounded against the bytes remaining before anything is reserved for them, so a corrupt count reports `Error::CorruptPage` (top-level counts) or `Error::InvalidSchema` (inner records) instead of attempting a huge allocation.

---

### System Tables

The engine stores some of its own state in ordinary tables with fixed IDs directly below the range of temporary tables. They have a catalog entry like every table, but no name lookup finds them, and neither CDC frames nor `next_table_id` mention them. The IDs of other tables, indexes and views stay below `0x7fff_fffd`.

| `TableId` | Name | Columns | Contents |
| --- | --- | --- | --- |
| `0x7fff_ffff` | `fdb_positions` | `name VARCHAR`, `epoch BIGINT`, `position BIGINT`, all `NOT NULL` | One row per ingest stream: how often it was opened and the number of its last batch, both as the bits of a `u64`. A subscription has a row named `\0subscription/<id>` with how often it was attached and the last source commit whose rows were applied. Its position is the larger of that and `ddl_applied_ts` in its catalog entry. Created with the first stream or subscription. It has no index. |
| `0x7fff_fffe` | `fdb_rights` | `kind BIGINT NOT NULL`, `user_id BIGINT NOT NULL`, `name VARCHAR`, `relation_kind BIGINT`, `relation_id BIGINT`, `action BIGINT`, `columns VARBYTES`, `condition VARCHAR` | Users and their rights, see below. Created with the first user. It has no index. |
| `0x7fff_fffd` | `fdb_functions` | `kind BIGINT NOT NULL`, `function_id BIGINT NOT NULL`, `name VARCHAR`, `export VARCHAR`, `parameters VARBYTES`, `return_type BIGINT`, `immutable BOOL`, `memory_bytes BIGINT`, `timeout_nanos BIGINT`, `code VARBYTES` | Registered native scalar functions, written by [`udf/store.rs`](../src/udf/store.rs). Created lazily on first `CREATE FUNCTION`. It has no index. `kind = 0` holds the single monotonic `next_id` row (all other columns `NULL`); `kind = 1` holds one row per live function definition (`parameters` stores 1-byte `ScalarType` tags; `code` stores the opaque ELF shared object up to 4 MiB using PAX overflow pages transparently). |

The rows of `fdb_rights` are written by [`rights/store.rs`](../src/rights/store.rs). `kind` says what a row is, and columns that are not mentioned are `NULL`:

| `kind` | Row | Columns |
| --- | --- | --- |
| `0` | The ID of the next user, exactly one row | `user_id`. Without it, the ID of a dropped user could be used again. |
| `1` | A user | `user_id` (at least 1) and `name` |
| `2` | A right, at most one for each user, target and action | `user_id`. `relation_kind`: `0` table, `1` view, `2` native function, `NULL` the database. `relation_id`: the ID of the table, view, or function, or `NULL`. `action`: `0` `SELECT`, `1` `INSERT`, `2` `UPDATE`, `3` `DELETE`, for the database `4` `CREATE TABLE`, `5` `CREATE VIEW`, and for functions `6` `EXECUTE`. `columns`: the ascending zero-based positions as `u32`, little-endian, or `NULL` for all columns (always `NULL` for functions). `condition`: the text after `WHERE`, or `NULL` (always `NULL` for functions). `name`: the name that the relation had when the condition was written, `NULL` without a condition. |

A change deletes and inserts rows in one transaction, whose commit is synced before the change applies. When the database opens, it binds every condition again. A row that makes no sense, a right that is stored twice and a condition that cannot be bound grant nothing and do not keep the database from opening. Rights to relations or users that do not exist are deleted then. If a page of the table cannot be read, nobody has any rights and every change of rights fails. Rights to in-memory views are not stored.

## 3. Arrow-Native Mutable PAX Leaf Page (`PageType::PaxLeaf`)

Implemented in [`page/pax_leaf.rs`](../src/page/pax_leaf.rs). Every bitmap and column array inside a
`PaxLeaf` page is **16-byte aligned**, matching Apache Arrow `ScalarBuffer` / `BooleanBuffer` /
`StringViewArray` alignment directly inside the 64-byte aligned `arrow_buffer::Buffer` frame.

```mermaid
flowchart LR
    HDR["0..32\nCommon Header\n(32 B)"] --> PHDR["32..88\nPAX Leaf Header\n(56 B)"]
    PHDR --> HINT["96..96+S\nxmin_hint bitmap\n(16 B aligned)"]
    HINT --> DIR["96+S..96+S+8C\nColumn Directory\n+ pad to 16 B"]
    DIR --> BM["Bitmaps (16 B aligned)\noccupancy, xmax_hint,\nnullable validities"]
    BM --> SYS["System Arrays (16 B aligned)\nrow_ids[N], xmin[N], xmax[N]"]
    SYS --> COLS["User Column Arrays\n(16 B aligned)\nends at heap_lower"]
    COLS --> FREE["Free Space\nheap_lower..heap_upper"]
    FREE --> HEAP["Varlen Heap\nheap_upper..page_size\n(grows downward)"]
```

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
| 62     | 2    | `overflow_ref_count`  | Number of live `VarSlot` entries referencing overflow pages, over all columns (`0` => every text column is a zero-copy `StringViewArray`; otherwise a reader checks each projected column's own slots) |
| 64     | 4    | `heap_lower`          | End of fixed column arrays (start of free space) |
| 68     | 4    | `heap_upper`          | Current lowest byte offset of downward-growing varlen heap |
| 72     | 4    | `heap_dead_bytes`     | Reclaimable bytes in varlen heap from deleted/overwritten slots |
| 76     | 4    | `active_delete_cnt`   | Count of occupied slots with `xmax != 0` (`0` enables all-visible fast path) |
| 80     | 8    | `max_commit_ts`       | Upper bound on commit timestamps of versions on this page |

### 3.2 Hints and Column Directory

`xmin_committed_hint` begins at offset `96` (`PAX_XMIN_HINT_OFFSET`) and takes
`S = align_up(ceil(N / 64) * 8, 16)` bytes, like every other bitmap. The column directory follows at
`96 + S` with `8 * num_columns` bytes. Bytes `88..96` are zero.

**The hints come first so that a disk writes all that they change as a whole.** Hints are set
without a record in the log. If the power fails while such a leaf is written, recovery does not know
about it and cannot repair it. Setting hints only changes `checksum`, `max_commit_ts` and this
bitmap, and the bitmap ends at byte `448` even with the most slots that a page of 64 KB can have. So
all of it is in the first 512 bytes (`ATOMIC_WRITE_BYTES`), which are either all old or all new after
a power failure. A compile-time check in [`page/pax_leaf.rs`](../src/page/pax_leaf.rs) keeps it that
way. Anything else that changes without a record has to fit in there too.

Each `ColumnDirEntry` (8 bytes, `#[repr(C)]`):
- `value_offset: u32` — 16-byte aligned byte offset from page start to column value array.
- `validity_bitmap_offset: u32` — 16-byte aligned offset to Arrow validity bitmap (`1 = valid`, `0 = null`), or `0` if `NOT NULL`.

### Annotated Hex Dump: PAX Leaf Header + Column Directory (`data.pax`, Page 2, file offset `0x4000..0x4090`)

Captured with `xxd -s 16384 -l 144 data.pax` from the reference database (`items` table root leaf,
before `VACUUM`):

```text
00004000: 5002 0000 a14b 7120 0200 0000 0100 0000  P....Kq ........
00004010: 1900 0000 0000 0000 0100 0000 0000 0000  ................
00004020: 0000 0000 0000 0000 0000 0000 0000 0000  ................
00004030: ffff ffff ffff ffff 3e00 0500 0400 0000  ........>.......
00004040: 6010 0000 bb1f 0000 0000 0000 0100 0000  `...............
00004050: 0200 0000 0000 0000 0000 0000 0000 0000  ................
00004060: 0f00 0000 0000 0000 0000 0000 0000 0000  ................
00004070: a006 0000 0000 0000 a007 0000 0000 0000  ................
00004080: 800b 0000 b000 0000 800c 0000 c000 0000  ................
```

| Page offset | Hex bytes (LE) | Field | Decoded value |
| ---: | --- | --- | --- |
| `0..2` | `50 02` | `page_magic_type` | `0x50` (`'P'`), `PageType::PaxLeaf` (`2`) |
| `2..4` | `00 00` | `flags` | `0` |
| `4..8` | `a1 4b 71 20` | `checksum` | `0x20714ba1` (verified CRC32C of 8192 B page with `4..8` zeroed) |
| `8..12` | `02 00 00 00` | `page_id` | `PageId(2)` |
| `12..16` | `01 00 00 00` | `table_id` | `TableId(1)` (`items`) |
| `16..24` | `19 00 00 00 00 00 00 00` | `lsn` | `Lsn(25)` (last WAL mutation: `UPDATE`'s `InsertSlot`) |
| `24..28` | `01 00 00 00` | `schema_version` | `1` |
| `28..32` | `00 00 00 00` | `reserved` | `0` |
| `32..36` | `00 00 00 00` | `prev_leaf` | `PageId(0)` (none) |
| `36..40` | `00 00 00 00` | `next_leaf` | `PageId(0)` (none) |
| `40..48` | `00 00 00 00 00 00 00 00` | `min_key` | `RowId(0)` |
| `48..56` | `ff ff ff ff ff ff ff ff` | `max_key` | `RowId(u64::MAX)` (+∞) |
| `56..58` | `3e 00` | `slot_capacity` | `N = 62` (`0x003e`) |
| `58..60` | `05 00` | `occupied_count` | `5` (4 live rows + 1 superseded MVCC version) |
| `60..62` | `04 00` | `num_columns` | `4` |
| `62..64` | `00 00` | `overflow_ref_count` | `0` |
| `64..68` | `60 10 00 00` | `heap_lower` | `4192` (`0x1060`) |
| `68..72` | `bb 1f 00 00` | `heap_upper` | `8123` (`0x1fbb`; `8192 - 8123 = 69 B` used in heap) |
| `72..76` | `00 00 00 00` | `heap_dead_bytes` | `0` |
| `76..80` | `01 00 00 00` | `active_delete_cnt` | `1` (superseded slot from `UPDATE`) |
| `80..88` | `02 00 00 00 00 00 00 00` | `max_commit_ts` | `2` (of the `INSERT`) |
| `88..96` | `00 00 00 00 00 00 00 00` | alignment pad | 8 zero bytes aligning the hints to `96` (`0x0060`) |
| `96..104` | `0f 00 00 00 00 00 00 00` | `xmin_committed_hint` | Slots `0..=3`, the rows of the `INSERT`. The one of the `UPDATE` in slot `4` has no hint yet |
| `104..112` | `00 00 00 00 00 00 00 00` | alignment pad | Stride of a bitmap is `16` |
| `112..120` | `a0 06 00 00 00 00 00 00` | `col_dir[0]` (`id INT32 NOT NULL`) | `value_offset = 1696` (`0x06a0`), `validity_bitmap_offset = 0` |
| `120..128` | `a0 07 00 00 00 00 00 00` | `col_dir[1]` (`category VARCHAR NOT NULL`) | `value_offset = 1952` (`0x07a0`), `validity_bitmap_offset = 0` |
| `128..136` | `80 0b 00 00 b0 00 00 00` | `col_dir[2]` (`price INT32 NULL`) | `value_offset = 2944` (`0x0b80`), `validity_bitmap_offset = 176` (`0x00b0`) |
| `136..144` | `80 0c 00 00 c0 00 00 00` | `col_dir[3]` (`note VARCHAR NULL`) | `value_offset = 3200` (`0x0c80`), `validity_bitmap_offset = 192` (`0x00c0`) |

Note how the remaining layout offsets follow directly from `N = 62` (`W = ceil(62 / 64) = 1`,
`bitmap_stride = align_up(8, 16) = 16`, `sys_stride = align_up(62 * 8, 16) = 496`):
- `xmin_committed_hint`: `96..112`, column directory: `112..144`
- `occupancy_bitmap`: `144..160`, `xmax_committed_hint`: `160..176`
- `price` validity: `176..192`, `note` validity: `192..208`
- `row_ids`: `208..704`, `xmin`: `704..1200`, `xmax`: `1200..1696`
- `id`: `1696..1944` (padded to `1952`), `category`: `1952..2944`, `price`: `2944..3192` (padded to `3200`), `note`: `3200..4192` (`heap_lower = 4192`).

### 3.3 Bitmaps Section (each 16-byte aligned, `W = ceil(N / 64)` `u64` words; stride = `align_up(W * 8, 16)`)

1. `occupancy_bitmap: [u64; W]` — bit `i` is `1` iff slot `i` holds a row version.
2. `xmin_committed_hint: [u64; W]` — hint bit: `xmin[i]` is known committed. It is not next to the others but [before the column directory](#32-hints-and-column-directory).
3. `xmax_committed_hint: [u64; W]` — reserved hint bit: `xmax[i]` is known committed (allocated, cleared on mutations, and preserved across compaction/splits; not currently set or read by visibility checks, which use `active_delete_count == 0`). If it is ever set without a record in the log, it has to move into the first 512 bytes too.
4. Per-column Arrow `validity_bitmap: [u64; W]` for every nullable column (`1 = non-null / valid`, `0 = NULL` or unoccupied slot).

### 3.4 Typed Column Arrays (each 16-byte aligned, length `N`)

1. `row_ids: [u64; N]` -> zero-copy Arrow `UInt64Array`
2. `xmin: [u64; N]` (creating `TxnId`)
3. `xmax: [u64; N]` (deleting/updating `TxnId`, or `0` if live)
4. User columns `0..num_columns` (scalar tags `1..=9` and list tags `10..=13` in [`types.rs`](../crates/fdb-query/src/types.rs)):
   - `Bool` (`1`): `[u64; W]` LSB-first 1-bit packed -> zero-copy Arrow `BooleanArray`
   - `Int32` (`2`): `[i32; N]` -> zero-copy Arrow `Int32Array`
   - `Int64` (`3`): `[i64; N]` -> zero-copy Arrow `Int64Array`
   - `UInt64` (`4`): `[u64; N]` -> zero-copy Arrow `UInt64Array`
   - `Float32` (`5`): `[f32; N]` -> zero-copy Arrow `Float32Array`
   - `Float64` (`6`): `[f64; N]` -> zero-copy Arrow `Float64Array`
   - `Timestamp` (`7`): `[i64; N]` -> zero-copy Arrow `TimestampMicrosecondArray`
   - `VarChar` (`8`) / `VarBytes` (`9`): `[VarSlot(16 B); N]` (`u128` Arrow `ByteView`) -> zero-copy Arrow `StringViewArray` / `BinaryViewArray`

   - `List` (depth `1..=4`) uses `[VarSlot(16 B); N]`. The schema supplies the depth and scalar type. Selected rows decode to nested Arrow `ListArray` values.

### 3.5 Free Space & Variable-Length Heap

- Free space spans `heap_lower..heap_upper`.
- New heap allocations (`12 < len <= page_size / 8`, see below for rows with several long values) decrement `heap_upper` by `len` and write raw bytes at `heap_upper..heap_upper + len`.
- A row keeps at most `row_heap_limit` bytes in the heap: a quarter of the page, or a third of what an otherwise empty leaf with four slots has, if that is less. Above that, `longest_in_leaf` sends its longest values to overflow chains, however short they are. So a leaf can always hold two versions of a row.
- Compaction copies only live heap payloads into a contiguous region at the top of the page (`page_size` downward), resetting `heap_dead_bytes = 0` and optionally adapting `slot_capacity` `N` to observed average varlen size.

### 3.6 16-Byte Arrow `ByteView` (`VarSlot`) Descriptor

Implemented by `VarSlot` in [`page/varlen.rs`](../src/page/varlen.rs). Matches Apache Arrow's
16-byte `ByteView` (`u128`) specification bit-for-bit:

```text
If len <= 12 (Inline):
  bytes  0..4  : len: u32
  bytes  4..16 : inline payload bytes (zero-padded to byte 16)

If 12 < len <= page_size / 8 and the row is within its limit (In-Page Heap):
  bytes  0..4  : len: u32
  bytes  4..8  : prefix: [u8; 4]   (first 4 bytes for fast vectorized filtering)
  bytes  8..12 : buf_idx: u32 = 0  (references buffers[0] == this page's Arrow Buffer!)
  bytes 12..16 : offset: u32       (byte offset within this page buffer)

Otherwise (Overflow Chain):
  bytes  0..4  : len: u32
  bytes  4..8  : prefix: [u8; 4]
  bytes  8..12 : buf_idx: u32 = 0xFFFF_FFFF (OVERFLOW_BUF_IDX sentinel on disk)
  bytes 12..16 : first_overflow_page_id: u32
```

Unoccupied slots always hold `0u128` (valid 0-length inline view).

---

### 3.7 Packed list payloads

The [V1 list codec](../src/page/list.rs) places a payload of at most 12 bytes inline. Larger payloads up to `page_size / 8` occupy the leaf heap, within the [limit of the row](#35-free-space--variable-length-heap). Longer values use an overflow chain. The column validity bitmap distinguishes a NULL list from a non-NULL empty list. Scans skip the slots and overflow chains of unselected rows.

Each level starts with a little-endian `u32` element count and a `u8` flags byte. Bit 0 indicates null elements. Other bits must be zero. If bit 0 is set, the next `ceil(count / 8)` bytes hold validity bits in element order, least significant bit first, with 1 for valid elements. Only valid elements occupy the following data region, in order with no padding between elements.

| Element | Encoding |
| --- | --- |
| Boolean | One bit per valid element, low bit first, rounded up to whole bytes |
| Int32, Float32 | 4 bytes, little-endian |
| Int64, UInt64, Float64, Timestamp | 8 bytes, little-endian |
| VarChar, VarBytes | Little-endian `u32` byte length followed by UTF-8 or raw bytes |
| Nested list | Little-endian `u32` payload byte length followed by one complete child payload |

Depth is limited to four and element counts across the whole value sum to at most `1 << 24`. Decoding consumes the declared payload exactly.

## 4. Overflow Page (`PageType::Overflow`)

Implemented in [`page/varlen.rs`](../src/page/varlen.rs) (`write_overflow_page`, `read_overflow_page`):

| Offset | Size | Field        | Description |
|-------:|-----:|--------------|-------------|
| 32     | 4    | `next_page`  | Next `OverflowPage` in chain (`0` = end) |
| 36     | 4    | `data_len`   | Payload byte length stored on this page (max `page_size - 40`) |
| 40     | `data_len` | `data` | Raw payload slice |

---

## 5. B+ Tree Internal Page (`PageType::BTreeInternal`)

Implemented by `BTreeInternalRef` / `BTreeInternalMut` in [`page/btree_internal.rs`](../src/page/btree_internal.rs):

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

Implemented in [`page/index_page.rs`](../src/page/index_page.rs) and [`index/key.rs`](../crates/fdb-query/src/index/key.rs).
Both secondary index page types share a 32-byte index header at offset `32..64` (with
`PageHeader::table_id` set to the owning table's `TableId`), a sorted slot directory starting at
offset `64`, and a downward-growing variable-length key heap from `page_size`:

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

- **`IndexLeaf` slots (4 bytes each)**: `{ offset: u16, len: u16 }` referencing order-preserving encoded `(col_0 || ... || col_{k-1} || row_id_u64_be)` entries (`0x01` non-null tag, `0x02` NULL tag for `NULLS LAST`, sign-flipped big-endian ints, IEEE-754 **total-order** floats with no canonicalization, `0x00 -> 0x00 0xFF` escaped bytes terminated by `0x00 0x00`; in sort/group keys, `DataType::List` values encode recursively as `0x01 || elem_0 || ... || 0x00` with element `NULL` as `0x02`, preserving `sql_compare` lexicographic order).
- **Float key contract**: byte order equals `f32::total_cmp` / `f64::total_cmp`, which is the single comparator the whole engine uses — SQL `=`/`<`/`>`, `ORDER BY`, DBSP keys and Arrow scan pushdown. So `-0.0` sorts strictly before `+0.0`, negative NaNs sort before `-inf` and positive NaNs after `+inf`, ordered by their bit patterns, and `UNIQUE` treats values as duplicates exactly when the SQL `=` operator reports them equal. Historical format version 2 canonicalized `-0.0` to `+0.0` here, which made an exclusive index bound exclude *both* zeros and made `UNIQUE` reject values SQL calls different; see [§9](#9-format-versions-and-compatibility).
- **`IndexInternal` slots (8 bytes each)**: `{ offset: u16, len: u16, child: u32 }` referencing separator keys and right-child `PageId`s.
- **Max encoded key length**: `(page_size - 128) / 4` (2,016 B on 8 KiB pages; 8,160 B on 32 KiB pages; 16,352 B on 64 KiB pages), guaranteeing every internal and leaf node fits at least 3 max-sized entries + `high_key` for non-degenerate splits.

---

## 7. Write-Ahead Log (`wal.log`) Framing

Implemented in [`wal/record.rs`](../src/wal/record.rs) (`encode_wal_frame`, `decode_wal_frame`).
Sequential stream of CRC32C-checksummed frames:

| Offset | Size | Field         | Description |
|-------:|-----:|---------------|-------------|
| 0      | 4    | `magic`       | `WAL_MAGIC = 0x5741_4C32u32` encoded **little-endian**, so raw bytes on disk are `32 4C 41 57` (ASCII `"2LAW"`, the byte-reversal of `"WAL2"`) |
| 4      | 4    | `crc32c`      | CRC32C of bytes `8..32 + payload_len` |
| 8      | 8    | `lsn`         | Monotonic Log Sequence Number |
| 16     | 8    | `txn_id`      | Originating `TxnId` (`0` for system/checkpoint/SMO/DDL) |
| 24     | 1    | `record_type` | `WalRecordType` discriminator (`1..=22`) |
| 25     | 3    | `reserved`    | Zero |
| 28     | 4    | `payload_len` | Length of serialized record payload |
| 32     | `payload_len` | `payload` | Record-specific binary payload |

> **Byte-order note on `WAL_MAGIC`:** Unlike `FILE_MAGIC` (`b"PAXDB004"`) and the CDC/Run byte-array
> magics (`b"FDBC"`, `b"CFRM"`, `b"FDBB"`, `b"FDSM"`, `b"FDBR"`), `WAL_MAGIC` is defined as the
> `u32` constant `0x5741_4C32` and written with `.to_le_bytes()`. In a hex dump, every WAL frame
> therefore starts with `32 4c 41 57` (`"2LAW"`).

| Type | Record | Payload |
| ---: | --- | --- |
| 1 | `InsertSlot` | `table_id: u32`, `page_id: u32`, `slot: u16`, `row_id: u64`, `encoded Values` (`count: u16`, then tagged `Value` records; empty values act as an undo anchor when followed by `PageImage` for overflow rows), and [`old_bytes`](#old-bytes) |
| 2 | `UpdateColumns` | `table_id: u32`, `page_id: u32`, `slot: u16`, `update_count: u32`, then `(column_index: u16, encoded Value)` in write order, and [`old_bytes`](#old-bytes) |
| 3 | `MarkDeleted` | `table_id: u32`, `page_id: u32`, `slot: u16`, `xmax: u64`, and [`old_bytes`](#old-bytes) |
| 4 | `ClearSlot` | `table_id: u32`, `page_id: u32`, `slot: u16` |
| 5 | `PageImage` | `page_id: u32`, `image_len: u32`, full page bytes |
| 6 | `LeafCompaction` | `table_id: u32`, `page_id: u32`, `image_len: u32`, compacted leaf image, then a retired-page list (`page_encoding: u8`, `0` = list, `1` = bitmap) naming **every page of the overflow chains the image abandons**, not just their heads. If the image replaces a whole system table by one leaf, the list names all other pages of its tree |
| 7 | `TreeSplit` | `table_id: u32`, `new_root: u32` (`PageId::NONE` if unchanged), `page_count: u32`, then `(page_id: u32, image_len: u32, image)` |
| 8 | `DropTable` | `table_id: u32`, `catalog_image_len: u32`, catalog image, and a retired-page list (`page_encoding: u8`, `0` = list, `1` = bitmap) of retired table + index pages |
| 9 | `IndexInsert` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes, and [`old_bytes`](#old-bytes) |
| 10 | `IndexDelete` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_len: u32`, `key` bytes, and [`old_bytes`](#old-bytes) |
| 11 | `IndexTreeSplit` | `table_id: u32`, `index_id: u32`, `new_root: u32`, `page_count: u32`, then `(page_id: u32, image_len: u32, image)` |
| 12 | `DropIndex` | `table_id: u32`, `index_id: u32`, `catalog_image_len: u32`, catalog image, and retired index page list/bitmap |
| 13 | `IndexBuildBegin` | `table_id: u32`, `index_id: u32`, `root_page_id: u32` |
| 14 | `LogicalDeltaChunk` | `seq: u32`, `is_last: u8`, `payload_len: u32`, encoded `CdcEntry::ZSetDelta` bytes (appended atomically before `TxnCommit`) |
| 15 | `LogicalDdl` | `commit_ts: u64`, `payload_len: u32`, encoded `CdcEntry::Ddl` bytes (appended atomically immediately before its committing `PageImage(CATALOG)` or `DropTable` record) |
| 16 | `TxnCommit` | `txn_id: u64`, `commit_ts: u64` |
| 17 | `TxnAbort` | `txn_id: u64` |
| 18 | `Checkpoint` | `checkpoint_lsn: u64`, `next_txn_id: u64`, `next_commit_ts: u64`, `committed_head: u64`, `cdc_flushed_commit_ts: u64`, `settled_before: u64`, `committed_count: u32`, `[(txn_id: u64, commit_ts: u64); committed_count]`, `aborted_count: u32`, `[txn_id: u64; aborted_count]` |
| 19 | `TruncateTable` | `table_id: u32`, `catalog_image_len: u32`, catalog image (with fresh empty root pages and `next_row_id = 1`), and a retired-page list (`page_encoding: u8`, `0` = list, `1` = bitmap) of retired pre-truncate table, overflow, and index pages |
| 20 | `TreeUnlink` | `table_id: u32`, `page_count: u32` (at least 2), then `(page_id: u32, image_len: u32, image)` for each changed page, and a retired-page list of the empty leaves and internal pages that left the tree |
| 21 | `FreePages` | `table_id: u32`, then a retired-page list. With table `0`, these are pages that were free at the last checkpoint and still are. Recovery writes it before it links them anew, so that a torn one is known to be free. A checkpoint on a full disk writes it for new pages that could not be put on the free list: into the new log behind the meta page, or, if it goes on with the old log, directly in front of its `Checkpoint` record. Otherwise nothing in this table refers to them any more: they are leaves of an index whose build was given up, or pages of a long value that failed |
| 22 | `IndexTreeUnlink` | `table_id: u32`, `index_id: u32`, and the rest as in `TreeUnlink`, for empty leaves of an index |
| 23 | `IndexInsertMany` | `table_id: u32`, `index_id: u32`, `page_id: u32`, `key_count: u32`, then for each key, in strictly ascending order, `key_len: u16` and its bytes, and [`old_bytes`](#old-bytes) |

Catalog, WAL and CDC type descriptors use two bytes for a list, `[9 + depth, scalar_tag]`. WAL row values and catalog defaults use the tagged `Value` format. A list value starts with that descriptor, followed by a little-endian `u32` element count and recursively tagged values including `0` for NULL. Page images retain the packed slot payload in section 3.7.

Records 6, 8, 12, 19, 20, 21, and 22 share one **retired-page list** encoding (`encode_drop_page_list` /
`decode_drop_page_list` in [`wal/record.rs`](../src/wal/record.rs)). A leading `page_encoding: u8`
selects between two shapes:

- `0` = **list**: `count: u32`, then `count` strictly ascending, unique `page_id: u32` values.
- `1` = **bitmap**: `bitmap_len = max_page_id / 8 + 1` raw bytes, where bit `i` (LSB-first) of byte `b` means `PageId(b * 8 + i)` is retired.

The writer keeps the list while `4 * count <= bitmap_len` (equivalently `count <= bitmap_len / 4`,
so the ids cost no more than the bitmap would) and switches to the bitmap otherwise, which bounds
the frame for dense drops that a fixed-width list could not fit under the `u32` `payload_len`. The
reader rejects a list whose ids are not strictly ascending, rejects an empty bitmap, and rejects
either shape claiming `PageId(0)` or `PageId(1)` (the Meta and Catalog pages, which are never
retired). `LeafCompaction` enumerates the **whole** overflow chains its image abandons rather than
their heads, because an eager in-memory reclamation overwrites the `next` links recovery would
otherwise have to walk. Redo skips older slot records of retired pages, because a crash can tear
those pages while they are written to the free list.

### Old bytes

Records 1, 2, 3, 9 and 10 end with what the bytes of the leaf were before the change
([`wal/old_bytes.rs`](../src/wal/old_bytes.rs)). Recovery uses them to
[repair a partly written leaf](TRANSACTIONS.md#a-partly-written-leaf).

| Size | Field | Description |
| ---: | --- | --- |
| 1 | `flags` | Bit 0: there are runs. Bit 1: there is a checksum. The others are zero |
| 4 | `checksum` | Only with bit 1, which the first change of a leaf since the log began has. CRC32C of the whole leaf before it. Its stored checksum and, in a `PaxLeaf`, both hint bitmaps and `max_commit_ts` count as zero |
| 4 | `runs_len` | Only with bit 0. Length of the runs in bytes |
| `runs_len` | `runs` | `first_word: u16`, `word_count: u16` (at least 1), then `word_count` words of 8 bytes. Word `n` begins at offset `8 * n` of the page |

A word is only there if its value has changed and no earlier record of the log has it. The first change
also has word 2, the old LSN. If the log has an image of the leaf already, both bits are zero.

A `DropTable` frame atomically records catalog removal and retired tree/overflow/index pages.
`IndexBuildBegin` reserves an `IndexId` and its root page before any index page image is logged so
interrupted builds reclaim cleanly. Checkpoint WALs also retain a checksummed `PageImage` for
`PageId(0)` so recovery can restore the meta page.

Every transaction below `settled_before` of a checkpoint has committed, unless `aborted_txns` lists it.
`committed_txns` has only the later ones, so usually none.
See [How transactions are forgotten](TRANSACTIONS.md#how-transactions-are-forgotten).

### Annotated Hex Dump: WAL Frame (`wal.log`, offset `0x0000..0x0058`)

Example checkpoint frame with a 32-byte header and a 56-byte payload. The meta image follows at `0x0058`.

```text
00000000: 324c 4157 c570 2ca5 1e00 0000 0000 0000  2LAW.p,.........
00000010: 0000 0000 0000 0000 1200 0000 3800 0000  ............8...
00000020: 1e00 0000 0000 0000 0300 0000 0000 0000  ................
00000030: 0400 0000 0000 0000 0300 0000 0000 0000  ................
00000040: 0300 0000 0000 0000 0300 0000 0000 0000  ................
00000050: 0000 0000 0000 0000                      ........
```

| Offset | Hex bytes (LE) | Field | Decoded value |
| ---: | --- | --- | --- |
| `0..4` | `32 4c 41 57` | `magic` | `0x57414C32` (`"WAL2"` stored LE -> raw ASCII `"2LAW"`) |
| `4..8` | `c5 70 2c a5` | `crc32c` | `0xa52c70c5` (CRC32C over bytes `8..88`) |
| `8..16` | `1e 00 00 00 00 00 00 00` | `lsn` | `Lsn(30)` |
| `16..24` | `00 00 00 00 00 00 00 00` | `txn_id` | `TxnId(0)` (`TxnId::NONE`) |
| `24` | `12` | `record_type` | `18` (`WalRecordType::Checkpoint`) |
| `25..28` | `00 00 00` | `reserved` | `0` |
| `28..32` | `38 00 00 00` | `payload_len` | `56` (`0x38`) |
| `32..40` | `1e 00 00 00 00 00 00 00` | `checkpoint_lsn` | `Lsn(30)` |
| `40..48` | `03 00 00 00 00 00 00 00` | `next_txn_id` | `TxnId(3)` |
| `48..56` | `04 00 00 00 00 00 00 00` | `next_commit_ts` | `4` |
| `56..64` | `03 00 00 00 00 00 00 00` | `committed_head` | `3` |
| `64..72` | `03 00 00 00 00 00 00 00` | `cdc_flushed_commit_ts` | `3` |
| `72..80` | `03 00 00 00 00 00 00 00` | `settled_before` | `TxnId(3)`: transactions 1 and 2 have committed |
| `80..84` | `00 00 00 00` | `committed_count` | `0` |
| `84..88` | `00 00 00 00` | `aborted_count` | `0` |

---

## 8. Logical Z-Set CDC Log (`<db_dir>/cdc/`)

Persisted in `<db_dir>/cdc/` as append-only CRC32C-checksummed `.clog` segment files
(`seg_0000000000000001.clog`, ...) plus an atomically replaced `manifest.current`. Implemented in
[`cdc/segment.rs`](../src/cdc/segment.rs), [`cdc/codec.rs`](../src/cdc/codec.rs),
[`cdc/manifest.rs`](../src/cdc/manifest.rs), and [`cdc/log.rs`](../src/cdc/log.rs).

### 8.1 Segment File (`.clog`)

- **Header (32 B):** `magic ("FDBC")`, `version = 1u32`, `seg_id: u64`, `first_commit_ts: u64`, `reserved: u32`, `header_crc32c: u32` (CRC32C over `[0..28]`, including `magic`).
- **Frames (36 B header + payload):** `frame_magic ("CFRM")`, `crc32c: u32` (over `[8..36 + payload_len]`, i.e., `commit_ts || txn_id || wall_time_ms || payload_len || payload`), `commit_ts: u64`, `txn_id: u64`, `wall_time_ms: u64` (monotonic UTC Unix milliseconds), `payload_len: u32`, followed by `[entry_count: u32, CdcEntry...]`:
  - `CdcEntry::ZSetDelta`: `entry_tag = 1u8`, `table_id: u32`, `schema_version: u32`, followed by one self-describing `ColumnarBlock` (see below).
  - `CdcEntry::Ddl`: `entry_tag = 2u8`, `ddl_tag: u8` (`1 = CreateTable` -> `table_id: u32`, `TableSchema`, `u16` count and `u16` ordinals of the primary key columns in key order; `2 = AddColumn` -> `table_id: u32`, `schema_version: u32`, `ColumnDef`; `3 = DropTable` -> `table_id: u32`; `4 = RenameTable` -> `table_id: u32`, `schema_version: u32`, old and new names in that order, each a `u32` byte length followed by UTF-8).
- **Sealed Trailer (written on segment rotation):**
  - Sparse timestamp index at `index_offset` (not checksummed): `magic ("CIDX")`, `entry_count: u32`, `[(commit_ts: u64, file_offset: u64); entry_count]`.
  - Footer (36 B at EOF − 36): `index_offset: u64`, `min_commit_ts: u64`, `max_commit_ts: u64`, `frame_count: u32`, `magic ("FDBC")`, `footer_crc32c: u32` (CRC32C over `[0..32]`, including `magic`).

#### `ColumnarBlock` (24 B header + payload)

The shared self-describing columnar encoding (`append_keyed_exec_batch` / `decode_exec_batch_inner`
in [`exec/block.rs`](../crates/fdb-query/src/exec/block.rs)), reused by the Phase 4B-5 spill `.run` and `ColumnarSpine`
`.spine` files:

| Range | Field |
| :-- | :-- |
| `[0..4]` | `magic` = `"FDBB"` |
| `[4..8]` | `row_count: u32` |
| `[8..12]` | `col_count: u32` |
| `[12..16]` | `flags: u32` — bit 0 `HAS_WEIGHTS`, bit 1 `HAS_KEYS` (present in sorted `.run`/`.spine` blocks; rejected by keyless CDC decoders) |
| `[16..20]` | `payload_len: u32` |
| `[20..24]` | `crc32c: u32` — **over `[4..20] \|\| payload`** |
| `[24..]` | payload: `col_types` (`col_count` sequential `DataType::encode` tags: 1 byte `1..=9` for scalars, 2 bytes `[9 + depth, elem]` in `10..=13` for `List`), `nullable_bits: [u8; ceil(col_count / 8)]`, `has_nulls_bits: [u8; ceil(col_count / 8)]`, optional packed encoded keys (`[u32; row_count + 1]` offsets + key bytes iff `HAS_KEYS`), then per-column `(optional Arrow validity bitmap [u8; ceil(row_count / 8)] if has_nulls_bits[col], column data — for List: [i32; row_count + 1] offsets followed recursively by (child_has_nulls: u8, optional child validity bitmap, child column data))`, then `[i64; row_count]` Z-set weights if `HAS_WEIGHTS` |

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

#### Annotated Hex Dump: CDC Frame + `ColumnarBlock` Header (`cdc/seg_0000000000000001.clog`, offset `0x0094..0x00e4`)

Captured with `xxd -s 0x94 -l 80 cdc/seg_0000000000000001.clog` from the reference database
(Frame 1: `commit_ts = 2`, `txn_id = 1`, 4-row `INSERT` into `items`, with `NULL` in `note` on row
3). The 24-byte `ColumnarBlock` header begins at file offset `0x00c5` (`"FDBB"`):

```text
00000094: 4346 524d 067f 663b 0200 0000 0000 0000  CFRM..f;........
000000a4: 0100 0000 0000 0000 1adc 2c9f a201 0000  ..........,.....
000000b4: d800 0000 0100 0000 0101 0000 0001 0000  ................
000000c4: 0046 4442 4204 0000 0004 0000 0001 0000  .FDBB...........
000000d4: 00b3 0000 0027 9537 6602 0802 080c 0801  .....'.7f.......
```

| File offset | Block offset | Hex bytes (LE) | Field | Decoded value |
| ---: | ---: | --- | --- | --- |
| `0x0094..0x0098` | — | `43 46 52 4d` | `frame_magic` | `"CFRM"` |
| `0x0098..0x009c` | — | `06 7f 66 3b` | `frame_crc32c` | `0x3b667f06` (verified CRC32C over `0x009c..0x0190`) |
| `0x009c..0x00a4` | — | `02 00 00 00 00 00 00 00` | `commit_ts` | `2` |
| `0x00a4..0x00ac` | — | `01 00 00 00 00 00 00 00` | `txn_id` | `TxnId(1)` |
| `0x00ac..0x00b4` | — | `1a dc 2c 9f a2 01 00 00` | `wall_time_ms` | `1797966847002` |
| `0x00b4..0x00b8` | — | `d8 00 00 00` | `payload_len` | `216` (`0xd8`; frame ends at `0x0190`) |
| `0x00b8..0x00bc` | — | `01 00 00 00` | `entry_count` | `1` |
| `0x00bc` | — | `01` | `entry_tag` | `1` (`CdcEntry::ZSetDelta`) |
| `0x00bd..0x00c1` | — | `01 00 00 00` | `table_id` | `TableId(1)` (`items`) |
| `0x00c1..0x00c5` | — | `01 00 00 00` | `schema_version` | `1` |
| `0x00c5..0x00c9` | `0..4` | `46 44 42 42` | `ColumnarBlock::magic` | `"FDBB"` |
| `0x00c9..0x00cd` | `4..8` | `04 00 00 00` | `row_count` | `4` |
| `0x00cd..0x00d1` | `8..12` | `04 00 00 00` | `col_count` | `4` |
| `0x00d1..0x00d5` | `12..16` | `01 00 00 00` | `flags` | `0x00000001` (`FLAG_HAS_WEIGHTS`) |
| `0x00d5..0x00d9` | `16..20` | `b3 00 00 00` | `payload_len` | `179` (`0xb3`; block ends at `0x0190`) |
| `0x00d9..0x00dd` | `20..24` | `27 95 37 66` | `crc32c` | `0x66379527` (verified CRC32C over `[4..20] \|\| [24..203]`) |
| `0x00dd..0x00e1` | `24..28` | `02 08 02 08` | `col_types` | `[Int32(2), VarChar(8), Int32(2), VarChar(8)]` |
| `0x00e1` | `28` | `0c` | `nullable_bits` | `0b0000_1100` (columns 2 `price` and 3 `note` nullable) |
| `0x00e2` | `29` | `08` | `has_nulls_bits` | `0b0000_1000` (column 3 `note` carries a validity bitmap) |
| `0x00e3` | `30` | `01` | start of `col[0]` data | First byte of `id[0] = Int32(1)` (`01 00 00 00`) |

### 8.2 Manifest (`cdc/manifest.current`)

**Header (12 B):**

| Range | Field |
| :-- | :-- |
| `[0..4]` | `magic` = `"FDSM"` |
| `[4..8]` | `format_version` = `1u32` — checked for **exact equality**; a mismatch is `Error::UnsupportedFormatVersion` |
| `[8..12]` | `body_crc32c: u32` — CRC32C over **every byte from offset 12 to EOF** (the header's own fields are not covered; the magic and version are validated by direct comparison) |

**Body (from offset `12`):**

| Size | Field |
| --: | :-- |
| 8 | `seq: u64` — monotonic manifest generation; also names the `manifest.<seq>.tmp` staging file |
| 8 | `next_seg_id: u64` |
| 8 | `flushed_commit_ts: u64` |
| 8 | `min_available_commit_ts: u64` — oldest physical `commit_ts` retained across all segments (`0` = empty) |
| 8 | `all_tables_complete_from: u64` — inclusive start of continuous `AllTables` recording (`0` when not recording all tables) |
| 8 | `all_tables_min_available: u64` — oldest `commit_ts` servable to unfiltered/`AllTables` consumers |
| 8 | `next_generation: u64` — nonzero, checked allocator shared by all slots |
| 8 | `reseed_through: u64` — a cut below this boundary cannot prove continuous coverage |
| 1 | `pending_gap: u8` — resolve unknown history loss against the recovered head before projecting |
| 4 | `table_complete_from_count: u32`, followed by sorted `(table_id: u32, from_commit_ts: u64)` pairs |
| 4 | `table_min_available_count: u32`, followed by sorted `(table_id: u32, min_commit_ts: u64)` pairs |
| 4 | `segment_count: u32` |
| variable | `CdcSegmentMeta` records, ordered by ascending `min_commit_ts` |
| 4 | `slot_count: u32` |
| variable | `CdcSlot` records |

Each **`CdcSegmentMeta`** consists of 65 fixed header bytes followed by its per-table byte map:

| Size | Field |
| --: | :-- |
| 8 | `seg_id: u64` (unique `< next_seg_id`; compacted segments take a fresh `seg_id` while staying in `min_commit_ts` order) |
| 8 | `min_commit_ts: u64` |
| 8 | `max_commit_ts: u64` |
| 8 | `min_wall_time_ms: u64` |
| 8 | `max_wall_time_ms: u64` |
| 8 | `data_end_offset: u64` — end of frame payload data (equals `byte_len` while active, equals `index_offset` once sealed) |
| 8 | `byte_len: u64` — total file size, including the sparse index + footer once sealed |
| 4 | `frame_count: u32` |
| 1 | `sealed: u8` — `0` = active, `1` = sealed; any other value is rejected as corruption |
| 4 | `table_bytes_count: u32`, followed by sorted `(table_id: u32, bytes: u64)` entries |

Each **`CdcSlot`** is variable-length:

| Size | Field |
| --: | :-- |
| 4 | `name_len: u32` |
| `name_len` | `name` UTF-8 bytes |
| 8 | `acked_commit_ts: u64` |
| 8 | `generation: u64` — unique, nonzero and below `next_generation` |
| 1 | `bootstrap_pending: u8` — zero or one |
| 1 | `scope: u8` — zero for all base tables, one for a fixed set, two for a view |
| 4 | Fixed set only, nonzero `table_count: u32` |
| variable | Per selected ID in ascending order, a full `TableSchema` with ID, version, name and ordered column definitions including defaults, then `has_predicate: u8` and, if set, a length-prefixed UTF-8 expression |
| variable | View only: `view_epoch: u64`, `expired_at: u64` (zero while usable, else the first position still available when it expired), the view's `ViewCatalogEntry` record, its output as a `TableSchema`, then `has_predicate: u8` and the expression as above |

Slot names are limited to 1024 bytes and predicates to 1 MiB. Before publishing a new generation the engine syncs `cdc/generation.tmp`, renames it to `cdc/generation.floor` and syncs the directory. This file holds a little-endian u64 next-generation floor followed by its CRC32C. It prevents ID reuse when the manifest must be rebuilt from segments. If only the floor is damaged, it is rewritten from the verified manifest. If the manifest is lost too, the open fails, because unused generations can no longer be told apart. A temporary manifest supplies only segment metadata during salvage. Recreate subscriptions after loss of the authoritative directory.

- Every `u32` count (`segment_count`, `slot_count`, `name_len`, `table_count`) is bounded against the bytes that remain *before* anything is reserved for it, so a corrupt count reports `Error::CdcCorrupt` with the offending field's offset instead of attempting a huge allocation. Decoding also rejects **trailing bytes** after the last slot.
- Atomically written via `manifest.<seq>.tmp` -> `sync_all` -> `rename` -> directory `fsync`. `manifest.current` is read and CRC-verified **before** any leftover `manifest.*.tmp` is swept; if it is missing or undecodable, a CRC-verified `manifest.<seq>.tmp` is adopted and promoted in its place. If nothing decodes, the caller rebuilds state by scanning the `.clog` files rather than assuming empty history.

### 8.3 Two-Log Crash Atomicity
1. Stage 1 logs `[LogicalDeltaChunk..., TxnCommit]` atomically into `wal.log`; Stage 2 runs one group `fdatasync`.
2. Stage 3 appends the committed frame to `cdc/seg_*.clog` in strict `commit_ts` order.
3. `checkpoint()` calls `cdc.flush_and_sync()` **before** truncating `wal.log`.
4. `Database::open()` sanitizes/truncates any torn `.clog` tail, runs WAL recovery, discards frames above the recovered committed head (whole segment files, then the manifest, then the cut of the last file), and projects all committed frames with `commit_ts > cdc_last_ts` into `cdc/` before `sync`. A frame that cannot be projected never fails `open()`: the CDC log is marked degraded (`CdcStats::degraded`), an I/O-class failure stops projection and keeps the remaining frames in `wal.log` (appends stay blocked, so `checkpoint()` will not truncate it), and any other failure skips just that frame.

### 8.4 Size limits
- One `.clog` frame payload — i.e. one whole transaction's CDC frame — is capped at **256 MiB** (`MAX_FRAME_PAYLOAD_LEN`, tunable downward via `cdc.max_txn_frame_bytes`). The cap is enforced **before** the transaction is appended to `wal.log`, so an oversized transaction fails cleanly pre-commit with `Error::Unsupported` instead of committing durably with a CDC frame that can never be written. `Database::open()`'s WAL-tail projection applies the identical cap.
- One `WalRecord::LogicalDeltaChunk` payload is bounded by **both** `cdc.wal_chunk_rows` (default 4096 rows) and `cdc.wal_chunk_bytes` (default 8 MiB, minimum 64 KiB); whichever binds first determines the chunk. Rows alone are not a size bound, since a few thousand rows of large `VarBytes`/`VarChar` values can encode to gigabytes.
- A WAL frame whose payload would exceed `u32::MAX` is **rejected** at encode time rather than written with a truncated `payload_len`. A truncated length still passes its own CRC over the shorter range it claims, so recovery would have classified the frame as a torn tail and silently discarded the entire WAL suffix.

---

## 8.5 Columnar Run Files (`.run` / `.spine`, `"FDBR"` Format v1)

Implemented in [`exec/spill/run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs),
[`exec/spill/manager.rs`](../crates/fdb-query/src/exec/spill/manager.rs), and
[`exec/spill/spine.rs`](../crates/fdb-query/src/exec/spill/spine/mod.rs). Both ephemeral OLAP query spills (`.run`) and
out-of-core DBSP `ColumnarSpine` LSM runs (`.spine`) use `"FDBR"` Format v1 with mandatory
descriptor checksums and persisted Bloom key policies.

An OLAP spill is named `q_<query_id>_<seq>.run` and an ephemeral spine run is named
`s_<spine_id>_<run_id>.spine`. By default both live under `<db_dir>/tmp_spill`. With
`exec.spill_dir` configured, the database uses a child named `fdb-spill-<hash>` (16-hex-digit
FNV-1a hash of the canonical database path) under that root. The namespace is created on first
spill. On Unix, new namespace directories use mode `0700` and new runs and lock files use mode
`0600`, subject to the process umask.

The `.fdb-spill.lock` file provides exclusive namespace ownership for the spill manager and its
live file handles. Open sweeps orphaned `.run`, `.spine` and temporary `x_<seq>.idx` index files
only after acquiring that lock. The sweep also removes orphaned regular files matching `t_<session_id>_<seq>.pax` with canonical decimal identifiers. Each session file uses mode `0600` on Unix and holds PAX, internal, overflow, index and free pages. The catalog exists only in memory. Logical page IDs begin at 2, at file offset `(page_id - 2) * page_size`. These files have no WAL or checkpoint and are unlinked when the last owner releases them.
For ephemeral runs, dropping the last `Arc<SpillRunFile>` unlinks the file; `.spine` files are
re-opened on demand under a bounded reader FD cache so large spine trees do not exhaust OS file
descriptors. Ephemeral spills are written without `fsync`. The runs of a view checkpoint have the
same format, live in [`views/`](#86-view-checkpoints-viewsv_id) and are synced.

```mermaid
flowchart LR
    FH["File Header\n(64 B, CRC over 4..60,\nschema_crc32c at 52..56)"] --> SD["Schema, Sort, Bloom & Run-Stats Descriptor\n(at 64, len schema_len,\ncovered by schema_crc32c)"]
    SD --> BLKS["Data Blocks 0..M-1\n(ColumnarBlock FDBB,\nper-block CRC)"]
    BLKS --> IDX["Sparse Block Index\n(at index_offset,\ntrailing index_crc32c)"]
    IDX --> BLM["Optional Bloom Filter\n(at bloom_offset,\ntrailing bloom_crc32c)"]
    BLM --> FT["File Footer\n(16 B at EOF-16,\nCRC over 0..12)"]
```

- **File Header (64 B):** `magic ("FDBR")`, `version = 1u32`, `flags: u32` (`bit 0 = SORTED`, `bit 1 = HAS_WEIGHTS`, `bit 2 = HAS_BLOOM`, `bit 3 = RUN_FLAG_HAS_DESCRIPTOR_CRC` — mandatory), `block_count: u32`, `row_count: u64`, `index_offset: u64`, `bloom_offset: u64` (`0` if absent), `schema_offset: u64` (`64`), `schema_len: u32`, `schema_crc32c: u32` (`[52..56]`, CRC32C over `[64..64 + schema_len]`), `reserved: [u8; 4]` (`[56..60]`, zero), `header_crc32c: u32` (`[60..64]`, CRC32C over `[4..60]`).
- **Schema, Sort, Bloom & Run-Stats Descriptor (at byte 64):** `col_count: u32`, per-column (`data_type` via `DataType::encode` [1 byte `1..=9` for scalars, 2 bytes `[9 + depth, elem]` for `List`], `nullable: u8`, `name_len: u32`, `name_utf8`), `sort_key_count: u32`, per-key `flags: u8` (`bit 0 = asc`, `bit 1 = nulls_first`), `bloom_policy_tag: u8` (`0 = FullKey`, `1 = SortPrefix`, `2 = JoinPrefix`) and optional policy payload, followed by a fixed 57-byte run-stats trailer (`meta_flags: u8` [`bit 0 = has_split_pieces`, `bit 1 = has_distinct_prefixes`], `total_abs_weight: u128`, `max_key_abs_weight: u128`, `distinct_prefixes: u64`, `net_weight: i128`, the sum of all weights). All bytes `[64..64 + schema_len]` are covered by `schema_crc32c`.
- **Data Blocks `0..M-1`:** Verbatim `ColumnarBlock` (`"FDBB"`) frames carrying `FLAG_HAS_KEYS` iff `SORTED` and `FLAG_HAS_WEIGHTS` iff `HAS_WEIGHTS`.
- **Sparse Block Index (at `index_offset`):** `entry_count: u32`, per-block `(file_offset: u64, block_len: u32, row_count: u32, min_key_len: u32, min_key, max_key_len: u32, max_key)`, trailing `index_crc32c: u32` (over `entry_count` and every entry). Enables $O(\log B)$ block seek. The bytes are identical whether the writer kept the index in memory or paged it. A writer whose index exceeds its resident budget (`memory_limit_bytes / 64`, clamped to 4 KiB–1 MiB) streams finished entries to a temporary `x_<seq>.idx` file in the spill namespace, or to `l_<pid>_<seq>.loc` beside the run for an unmanaged writer. It copies them into this section at seal under an incremental CRC32C, and the temporary file is unlinked on seal or drop. Readers verify `index_crc32c` in a bounded streaming pass before parsing any entry, then validate every entry's offsets, lengths and fence order. A paged index keeps sampled anchors and reads exact fences on demand. When the location directory also exceeds the budget, the writer or reopening reader streams fixed 24-byte records (data offset, block length, row count and index entry offset) to another such file. Readers sharing a directory share one 32-record cache page. These files are rebuilt from the V1 index and never form part of a checkpoint.
- **Optional Blocked Bloom Filter (at `bloom_offset`, iff `HAS_BLOOM`):** `num_blocks: u32` (64-byte cache-line blocks), `hash_seed: u64`, `data: [u8; num_blocks * 64]`, trailing `bloom_crc32c: u32`.
- **File Footer (16 B at EOF − 16):** `index_offset: u64`, `magic ("FDBR")`, `footer_crc32c: u32` (CRC32C over `[0..12]`).

Run readers require `RUN_FLAG_HAS_DESCRIPTOR_CRC` and verify `schema_crc32c` before trusting the
descriptor (rejecting pre-Phase 5 standalone runs without `RUN_FLAG_HAS_DESCRIPTOR_CRC` as
`Error::SpillCorrupt`). Format and codec violations — including premature EOF — return
`Error::SpillCorrupt` with the file path; other filesystem I/O failures propagate as `Error::Io`.

### 8.6 View checkpoints (`views/v_<id>/`)

Each materialized view has a directory `views/v_<view_id>/` holding its last durable state
([`src/dbsp/checkpoint.rs`](../src/dbsp/checkpoint.rs)):

| File | Contents |
| --- | --- |
| `manifest.current` | The view's one checkpoint. Replaced atomically. |
| `run_<id>.spine` | One [`FDBR`](#85-columnar-run-files-run--spine-fdbr-format-v1) run with the consolidated contents of one spine of the circuit. Immutable, and shared by consecutive manifests while that spine does not change. |
| `manifest.<seq>.tmp`, `run_<id>.spine.tmp` | Staged files. Never read. Deleted at the next open. |

A directory or manifest never creates a view. At open, directories of views missing from the catalog
are emptied of the files named above. Files with other names, and directories that contain them, are
left alone.

`manifest.current` is little-endian:

| Offset | Size | Field |
| :--- | :--- | :--- |
| `0..4` | 4 | `magic ("FDBV")` |
| `4..8` | 4 | `version: u32` (`1`) |
| `8..16` | 8 | `length: u64`, the whole file including the checksum |
| `16..20` | 4 | `view_id: u32` |
| `20..28` | 8 | `created_at_commit_ts: u64` |
| `28..36` | 8 | `checkpoint_ts: u64`. The state contains every commit up to this one and none after it. |
| `36..` | var | `definition_len: u64` + the view's `ViewCatalogEntry` record from the [catalog page](#catalog-page-pageid1-pagetypecatalog) |
| | var | `layout_len: u64` + a canonical description of the optimized plan, its operators and the state format of each |
| | 4 | `slot_count: u32` |
| | var | per slot, in ascending order: `op: u32`, `role: u8`, `has_agg: u8`, `agg: u32` (`0` without one), `run_count: u32` (`0` for an empty spine, else `1`), `partial: u8` (`1` if a `LIMIT` keeps only the first rows of its input, which only role `9` allows), then per run `run_id: u64`, `file_len: u64`, `row_count: u64` |
| last 4 | 4 | `crc32c: u32` over everything before it |

Roles: `0` output, `1` distinct input, `2` join left, `3` join right, `4` join right match count,
`5` group state, `6` `MIN`/`MAX` values, `7` `DISTINCT` aggregate values, `8` window input,
`9` top-k input, `10` recursion candidates, `11` recursion discovery rounds, `12` recursion join
side, `13` recursion join input, `14` `ARG_MIN`/`ARG_MAX` entries, `15` `ARRAY_AGG` elements,
`16` join left match count of a `FULL JOIN`, `17` recursion join side count, `18` `STRING_AGG`
values and separators. `agg` is the aggregate's position for roles `6`, `7`, `14`, `15` and `18`.

Publication order:

1. Sync `wal.log` up to the copied state, so a manifest is never ahead of the log.
2. Write and sync each new run under its temporary name, rename it, then sync the directory.
3. Write and sync `manifest.<seq>.tmp`.
4. Rename it to `manifest.current` and sync the directory.
5. Delete runs that only the previous manifest named. A run that a reader still uses is deleted when
   the reader closes.

A crash at any step leaves one complete checkpoint. If the sync in step 4 fails, either manifest may
be the durable one, so the runs of both are kept.

Opening compares the definition and the layout byte for byte with what the current build derives from
the catalog, and checks each run's length, row count, schema and checksummed metadata. If only the
layout differs, another build has planned the view differently, and it is computed again from its
tables. Any other difference is `Error::ViewCheckpointCorrupt`. Data blocks are checked when they are first read.

### 8.7 View output logs (`views/v_<id>/cdc/e_<epoch>/`)

The output of a view with [durable subscriptions](CDC.md#durable-view-subscriptions), one log for all its
slots ([`src/cdc/view_log/`](../src/cdc/view_log/)). `<epoch>` is the generation of the first slot and is
never reused. The slots themselves are in [`cdc/manifest.current`](#82-manifest-cdcmanifestcurrent).

| File | Contents |
| --- | --- |
| `manifest.current` | What is committed: the available range, and the length of each segment. Replaced atomically. |
| `seg_<first_commit_ts>.vclog` | Commits, in ascending order. Bytes past the length in the manifest are not part of the log and are cut off at the next open. |
| `manifest.tmp` | Staged manifest. Never read. |

All numbers are little-endian. The manifest and every commit begin with the same **identity** (24 B):

| Offset | Field |
| :-- | :-- |
| `[0..4]` | `magic` = `"FVDM"` for the manifest, `"FVCM"` for a commit |
| `[4..8]` | `version: u32` (`1`) |
| `[8..12]` | `view_id: u32` |
| `[12..20]` | `epoch: u64` |
| `[20..24]` | `fingerprint: u32`, CRC32C of the view's catalog record and output schema |

**Manifest**

| Offset | Field |
| :-- | :-- |
| `[0..24]` | identity |
| `[24..32]` | `initial: u64`, the cut the log began after |
| `[32..40]` | `floor: u64`, oldest commit still available |
| `[40..48]` | `durable: u64`. The log is complete through this commit. Commits in the range that have no record changed nothing in the view. |
| `[48..52]` | `segment_count: u32` |
| 48 each | `first_commit_ts`, `last_commit_ts`, `min_wall_time_ms`, `max_wall_time_ms`, `commit_count`, `byte_len`, all `u64`, oldest first |
| last 4 | CRC32C over everything before it |

**Commit**

| Size | Field |
| --: | :-- |
| 24 | identity |
| 8, 8, 8 | `commit_ts: u64`, `txn_id: u64`, `wall_time_ms: u64` |
| 8 | `total_len: u64`, header and trailer included |
| 4 | CRC32C over the 56 bytes before it |
| variable | Blocks, each `len: u32` and a [`ColumnarBlock`](#columnarblock-24-b-header--payload) with nonzero weights, at most 256 MiB |
| 4, 8 | `block_count: u32`, `total_len: u64` again |
| 4 | CRC32C over blocks with their lengths, the 12 bytes before it and the header, in this order |

A commit is never split across segments and may be larger than the segment size. It is written before its
length is known, so the header stays zero until the last block is in the file.

Publication order: sync `wal.log` through the last commit of the group, write and sync the segments,
sync the directory if a segment is new, write and sync `manifest.tmp`, rename it, sync the directory. Only
then do readers and checkpoints see the group. If the last sync fails, the same manifest is published
again before anything else is written. Expired slots are recorded in `cdc/manifest.current` before the
floor moves, and files are deleted after that, once their last reader is done.

Opening checks the identity, the framing and every checksum of the committed range. Damage there is
`Error::CdcCorrupt`, and nothing is deleted. Logs that no usable slot refers to are removed.

### 8.8 Frames for other processes (`"FDBZ"` Format v1)

These frames are never stored by fdb. They carry deltas, snapshots and commits to another process,
see the [Rust API](RUST_API.md#frames-for-another-process-ingestframers). Implemented in
[`ingest/frame.rs`](../src/ingest/frame.rs).

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | `magic` = `"FDBZ"` |
| 4 | 4 | `version: u32` = 1 |
| 8 | 1 | `kind: u8` |
| 9 | 3 | Zero |
| 12 | 4 | `payload_len: u32`, at most 256 MiB |
| 16 | 4 | `crc32c: u32` over bytes `4..16` and the payload |
| 20 | `payload_len` | Payload |

A string is a `u32` byte length and UTF-8. A relation is `kind: u8` (`0` table, `1` view) and
`id: u32`, not zero. Every `ColumnarBlock` has weights, none of them zero.

| Kind | Payload |
| --- | --- |
| 1 `Push` | Stream name, `epoch: u64`, `seq: u64`, `u32` count of deltas. Each delta: name of the table or view, `u16` column count, column names, `ColumnarBlock` |
| 2 `SnapshotBegin` | 16-byte `database_id`, `slot_generation: u64`, `cut: u64`, `u32` count of shapes. Each shape: relation, name, `version: u32`, `u16` column count, `ColumnDef`s, `u16` count and `u16` ordinals of the primary key columns |
| 3 `SnapshotRows` | Relation, `ColumnarBlock` with positive weights only |
| 4 `SnapshotEnd` | `u32` count of relations, each with the sum of its weights as `u64` |
| 5 `CommitPart` | `commit_ts: u64`, `txn_id: u64`, `part: u32` from 0, `last: u8` (0 or 1), `u32` count of entries |
| 6 `Progress` | `through_commit_ts: u64` |

An entry of a `CommitPart` is encoded [as in a `.clog` file](#81-segment-file-clog). In addition,
tag `3u8` stands for rows of a view: `view_id: u32` and a `ColumnarBlock`. A `.clog` file with this
tag is corrupt. The schemas in a `SnapshotBegin`, the counts in a `SnapshotEnd` and each DDL entry
take at most 256 KiB, more than a catalog page can hold.

---

## 9. Format versions and compatibility

`format_version` in the MetaPage (offset `40..44`) is checked for **exact equality** (`1`) on every
open, in both directions (`MetaPageData::read_from` in [`page/meta.rs`](../src/page/meta.rs)).
There is **no in-place migration and no downgrade**, and a checkpoint does **not** convert a
database between versions.

| Version | Scope |
|--------:|-------|
| 1 | Clean-slate Format v1: relational Arrow-native PAX leaves (no per-slot `weights[]`), secondary B+ trees with IEEE-754 `total_cmp` float keys, `CatalogData` tables + indexes + views, WAL records `1..=18` with `LogicalDeltaChunk` and `LogicalDdl`, the `<db_dir>/cdc/` Z-set CDC log, and the `<db_dir>/views/` view checkpoints and output logs. |

Opening a database whose `MetaPage::format_version` differs from `1` fails immediately with
`Error::UnsupportedFormatVersion { found, expected }` without modifying `data.pax` or `wal.log`
(`recover()` in [`wal/recovery.rs`](../src/wal/recovery.rs) checks `MetaPage` identity and version
*before* reading or truncating `wal.log`). `CatalogData::read_from` also enforces exact equality of
`CatalogPage`'s `PageHeader::schema_version` against `FORMAT_VERSION` (`1`) when loading the
catalog page; `CdcManifest::decode` and `.clog` segment header decoding similarly reject any
version other than `1` with `Error::UnsupportedFormatVersion`.

Because `format_version` numbers have been reused across mutually incompatible layouts, file
identity -- not the version number -- is what separates this format from its predecessors. The
historical MetaPage magics `"PAXDB001"`, `"PAXDB002"` (the hints of a leaf came after its column
directory, until 2026-12-27) and `"PAXDB003"` (an unfinished index was only in the log, until
2026-12-28) are rejected with
`Error::UnsupportedFileFormat { found, expected }` instead of being reinterpreted, and the
historical WAL frame magic `"WAL1"` no longer decodes. There is no migration path: the data must
be exported with a build that reads that format. Because `MetaPage` identity rejection happens
before recovery reads or truncates `wal.log`, a failed open leaves both files byte-identical.

Not every change of a layout can be recognized by itself. The records of changed rows and index
entries got [old bytes](#old-bytes) on 2026-12-27. In a log from before, they would look like a
damaged tail. Such a database has the magic `"PAXDB002"`, so it is refused before its log is read.

Recursive checkpoint slots use tags 10 through 13 for candidates, discoveries, independent sides and feedback inputs. Temporal joins reuse both join slots. Frame units use tags 0 for ROWS, 1 for RANGE and 2 for timestamp RANGE with microsecond offsets. Native scalar function expressions (`MirExpr::Udf`) encode with layout tag 14 followed by the permanent `FunctionId`, so recreating a function with a new ID invalidates matching checkpoint layouts while reopening the same ID restores checkpoints cleanly. Reclamation changes trace content versions while preserving output fingerprints and shared block encodings.
