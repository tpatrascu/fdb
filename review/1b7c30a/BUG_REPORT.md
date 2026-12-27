# A partly written leaf with only new hints makes its table unreadable

| | |
| --- | --- |
| **Severity** | Medium: after a power failure, a table can be unreadable for good. Its rows are intact, but fdb has no way to repair the leaf. Only some tables are affected |
| **Found** | 2026-12-27, as the case that the fix for [partly written leaves](../51f530f/BUG_REPORT.md#not-checked) does not cover |
| **Status** | Fixed on 2026-12-27, see [Fix](#fix). Reproduced at `1b7c30a` with constructed files, not with a real power failure |
| **Affected** | Disks that only guarantee blocks of 512 bytes: tables with about 48 columns or more, and in pages of 64 KB also tables with one or two. Blocks of 4 KB: only tables with about 500 columns |

## Summary

[Hint bits](../../docs/TRANSACTIONS.md#visibility-hint-bits-and-the-hint-sweeper) are set in a leaf without a record in the log. The leaf is then written to `data.pax` again, with new hints and a new checksum. If the power fails during that and the hints and the checksum are in different blocks, one can be new and the other old. The checksum is then wrong.

Since `1b7c30a`, recovery repairs partly written leaves with the old bytes in the log. **It does not know about this leaf,** because no record names it. So the database opens without an error, and every statement that reads the leaf fails with `CorruptPage`.

## When it can happen

1. Rows are written, and a checkpoint saves them and begins a new log.
2. The sweeper or a scan sets the hints of their leaves. No change of such a leaf is logged afterwards.
3. The leaf is written again, by the next checkpoint or because the pool needs room, and the power fails.

The default configuration is enough for that. In `many_columns_in_the_background`, nobody touched the table after the checkpoint, and the sweeper alone left 23 leaves in this state.

If a row of the leaf was changed since the log began, the leaf can be repaired, with its hints.

## Which tables

Setting hints changes three places in a leaf: the checksum (bytes 4 to 7), `max_commit_ts` (80 to 87) and the bitmap `xmin_committed_hint`. The first two are always in the first block. The bitmap comes after the directory of the columns and another bitmap, so **more columns or more rows in a leaf move it back:**

| Page size | Blocks | The hints reach the second block |
| --- | --- | --- |
| 8 and 16 KB | 512 bytes | From 50 columns on |
| 32 KB, the default | 512 bytes | From 48 columns on |
| 64 KB | 512 bytes | With 1 or 2 columns, and again from 44 columns on |
| 32 KB | 4 KB | From 498 columns on |

Measured with a `BIGINT` key and otherwise `INT` columns that can be `NULL`. Other types move the limits, because they change how many rows fit. Between the limits, only some numbers of columns were tried.

The leaves of indexes have no hints.

## Results

[`torn_hints.rs`](torn_hints.rs) takes the files before and after a `CHECKPOINT` that only writes hints, and tries every mixture of old and new blocks of one leaf:

| Test | Page, block, columns | Mixtures that cannot be read |
| --- | --- | --- |
| `few_columns` | 32 KB, 512, 3 | None: only one block differs |
| `large_pages` | 64 KB, 512, 3 | None: only one block differs |
| `many_columns_and_blocks_of_4_kb` | 32 KB, 4 KB, 60 | None: only one block differs |
| `many_columns` | 32 KB, 512, 60 | **2 of 2** |
| `many_columns_in_the_background` | The same, hints set by the sweeper | **2 of 2** |
| `small_pages_with_many_columns` | 16 KB, 512, 60 | **2 of 2** |
| `large_pages_with_one_column` | 64 KB, 512, 1 | **2 of 2** |
| `very_many_columns_and_blocks_of_4_kb` | 32 KB, 4 KB, 510 | **2 of 2** |

In each of these ten cases:

- **Opening works,** and another table can be read.
- **`SELECT`, `DELETE` and `VACUUM`** of the table fail with `corrupt page 35: CRC32C mismatch: stored 0x…, computed 0x…`.
- **`CHECKPOINT` succeeds.** Nothing tells the host that something is damaged until the leaf is read.
- **Opening again does not help.**

**The rows are intact.** `the_rows_are_intact` damages all 55 changed leaves of a table, then clears their hints and `max_commit_ts` and writes a new checksum. After that, all rows are right. This is no repair that fdb could simply do: without a right checksum, it cannot tell this from other damage.

To run it at `1b7c30a`, where five tests fail:

```sh
cp review/1b7c30a/torn_hints.rs tests/
TMPDIR=/path/on/a/local/disk cargo test --locked --test torn_hints
```

With `-- --ignored --nocapture`, it prints the limits above, which takes about a minute.

## Cause in the code

- [`BufferPool`](../../src/storage/buffer_pool.rs) marks a leaf as changed in `try_apply_xmin_hints`, without a record. That is intended: hints are only a cache.
- `compute_page_checksum` in [`page/mod.rs`](../../src/page/mod.rs) covers the hints too. So they have to reach the disk together with the checksum.
- `PaxLayout::try_for_capacity` in [`pax_leaf.rs`](../../src/page/pax_leaf.rs) puts the hints after the directory of the columns (8 bytes for each) and `occupancy_bitmap`. Nothing keeps them in the first 512 bytes.

## Fix

The fix is the one [proposed below](#proposed-fix), in [`pax_leaf.rs`](../../src/page/pax_leaf.rs). [`docs/STORAGE_FORMAT.md`](../../docs/STORAGE_FORMAT.md#32-hints-and-column-directory) has the new layout. These things were added:

- **The compiler checks that it fits.** If a larger page size or a longer header pushed the hints of any leaf out of the first 512 bytes, fdb would not build.
- **The magic of `data.pax` is `PAXDB003`.** A database of an older build is refused with `UnsupportedFileFormat`, and its files stay as they are. Otherwise its leaves would have looked damaged. There is no migration.
- **A leaf with an odd number of columns needs 16 bytes more,** because the directory is now aligned at its beginning too. With an even number, nothing gets larger.

**Tests:**

- `hints_only_change_what_a_disk_writes_as_a_whole` in `tests/pax_page_tests.rs` sets all hints of leaves of 8 to 64 KB with 1 to 1,000 columns of three types. Nothing after byte 511 may change.
- `only_hints_in_blocks_of_512_bytes` in `tests/torn_page_tests.rs` tears every leaf of a table, for the limits [above](#which-tables), and reads all rows. It fails with the old layout.
- `random_blocks` there now has a table with 60 columns whose hints are set after the checkpoint. It fails with the old layout too. With the fix, 32 more seeds passed.

`torn_hints.rs` is kept as it was, for `1b7c30a`. With the fix, its test `the_rows_are_intact` fails, because it can no longer damage a leaf. `many_columns_in_the_background` can fail with `no leaf has new hints`, with and without the fix, if the sweeper is done before the test copies the files. That happened in 1 of 12 runs.

**What remains:** a disk that does not even write 512 bytes as a whole. No real power failure was tested.

## Proposed fix

**Put `xmin_committed_hint` directly after the fixed header,** before the directory of the columns. Everything that a hint changes is then in the first 512 bytes, which a disk writes as a whole. It can only be completely old or completely new, and both are right.

**It always fits.** The fixed header ends at byte 88, so the bitmap begins at 96. A leaf has at most `page_size / 24` slots, so 2,730 in the largest page of 64 KB. That is 43 words, or 352 bytes with alignment, and the bitmap ends at byte 448.

- **What changes:** the directory no longer begins at the constant `PAX_COL_DIR_OFFSET`, but after the bitmap. Its place follows from `slot_capacity` in the header. The readers in `pax_leaf.rs` have to compute it, and check it before they use it.
- **What stays:** the log, recovery, the cost of a commit and the size of a leaf, apart from alignment.
- **`xmax_committed_hint` can stay where it is,** because nothing sets it. If that changes, it has to move as well. It would not fit into 512 bytes in pages of 64 KB.
- **The format of `data.pax` changes.** By the [policy of the project](../../AGENTS.md#backwards-compatibility-policy), old files need not be readable.

### Alternatives

- **A checksum of their own for the hints.** The one of the page leaves them out, and if theirs is wrong, reading clears them. This works for every block size, but every read and write of a page has to find the hints before it can check anything. It also changes the format.
- **Log the first hint of a leaf,** as PostgreSQL does with [`wal_log_hints`](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-WAL-LOG-HINTS). The repair of `1b7c30a` could then be used. But reading would write to the log.
- **Write each page twice.** This covers everything, at the cost of another sync for each group of pages, see the [earlier report](../51f530f/BUG_REPORT.md#alternatives).

## Done when

- the tests of `torn_hints.rs` pass and are part of `tests/`;
- a test checks for every page size, and for the smallest and largest number of slots and columns, that all bytes which hints change are in the first 512;
- the random mixtures in `torn_page_tests.rs` with blocks of 512 bytes also have a table with many columns, and hints set after the checkpoint;
- `docs/STORAGE_FORMAT.md` has the new layout and says why the hints come first.

## Until it is fixed

- **Tables with fewer than 48 columns in pages of 32 KB** were not affected in any test. Prefer this page size to 64 KB.
- **Turning the hints off avoids it:** `hint_sweeper.enabled = false` and `hint_sweeper.quiet_read_stamping = false`. `VACUUM` and `sweep_hints` still set them. Scans then have to look up how transactions have ended, which makes them slower.
- **If it has happened,** keep a copy of the files. The rows are still in them.
- **`pax-inspect verify`** reads every page, and so finds such a leaf before a query does.

## Not checked

- **A real power failure,** and how often a disk leaves such a leaf. Many disks report blocks of 512 bytes but write 4 KB at once.
- **Whether a mixture of old and new hints could be wrong with a right checksum.** With the proposed fix there is no such mixture.
- **`pax-inspect verify` on these files.** What it finds follows from its code.
- **Pages on the free list,** see the [earlier report](../51f530f/BUG_REPORT.md#not-checked).
