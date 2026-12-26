# A partly written leaf in `data.pax` keeps the database from opening

| | |
| --- | --- |
| **Severity** | High: after a power failure, the whole database can be unusable. The data is not silently wrong |
| **Found** | 2026-12-26, while fixing [failed syncs](../66196af/BUG_REPORT.md) |
| **Status** | Open. Reproduced at `51f530f` with constructed files, not with a real power failure |
| **Affected** | Every table and index whose rows were changed since the last checkpoint. Only `51f530f` was tested here |

## Summary

The damaged page is a B+tree leaf in `data.pax`: a PAX leaf of a table, or a leaf of an index. It has 32 KB, but a disk usually guarantees only much smaller blocks, such as 4 KB. If the power fails while fdb or Linux writes the leaf over its old version, some blocks can be new and others old. The checksum is then wrong.

**The log is not damaged.** `wal.log` has no such pages, but records with a checksum each, and recovery cuts off an incomplete end. It has all changes since the last checkpoint, but most records describe only one row, for example "mark slot 7 of page 2 as deleted". To apply that, recovery needs the rest of the leaf from `data.pax`. It cannot read it, so `Database::open` fails with `CorruptPage`, and does so every time.

One such leaf is enough. All other tables cannot be reached either.

## When it can happen

- **A power failure or a crash of the operating system** while changed pages are on their way to the disk. That can be during a checkpoint, when the buffer pool makes room, during recovery itself, or when Linux writes pages on its own.
- **No failed sync is needed.** The disk may work correctly.
- **Killing only the process** did not cause it: in 6,646 attempts with a small program that writes pages of 32 KB (ext4, Linux 7.0), none was partly written.

How often it happens with a real disk is not known. The disk of the test computer reports blocks of 512 bytes and no larger atomic writes.

## Results

[`torn_page.rs`](torn_page.rs) takes the files before a `CHECKPOINT`, and replaces the first 1 to 7 blocks of one page by those after it. The log is complete:

| Test | What has changed in the page | Opening |
| --- | --- | --- |
| `updated_row` | One row | **Fails** with 1 to 6 new blocks |
| `new_row` | One new row | **Fails** with 1 to 6 new blocks |
| `index` | One entry of an index | **Fails** with 1 to 3 new blocks |
| `page_with_an_image` | Many rows, then `VACUUM`, which logs the whole page | Works, all rows are right |
| `only_hints` | Only the [hint bits](../../docs/TRANSACTIONS.md#visibility-hint-bits-and-the-hint-sweeper), which are not logged | Works: only the first block differs |
| `failed_opening_destroys_nothing` | As the first, then the damaged page is replaced by the whole old one | Works, all rows are right |

- **If the page is completely old or completely new,** every case works. With more new blocks than listed, all that differ are new, so the page is whole.
- **The error** is `corrupt page 2: CRC32C mismatch: stored 0x…, computed 0x…`.

**Random histories.** The random test of [`failed_sync_tests.rs`](../../tests/failed_sync_tests.rs) normally treats a page as a whole (`DATA_PAGE`). Without failed syncs and with blocks of 4 KB instead, **52 of 60 histories** ended with `CorruptPage` when opening. With whole pages, none of the 60 did. This shows how easily the state is reached in the simulation, not how likely it is on a real disk.

To run the tests, of which three fail until this is fixed:

```sh
cp review/51f530f/torn_page.rs tests/
TMPDIR=/path/on/a/local/disk cargo test --locked --test torn_page
```

## Cause in the code

1. **Recovery needs a page that it can read.** For records of single rows and index entries, [`recover`](../../src/wal/recovery.rs) (lines 783 and 862) calls `load_page`, which returns the error of [`DiskManager::read_page`](../../src/storage/disk.rs). Skipping the page would be wrong, because the log does not have its other rows.
2. **The log rarely has the whole page.** Splits, compactions and rows with overflow log an image. Ordinary changes do not: `InsertSlot`, `UpdateColumns`, `MarkDeleted`, `IndexInsert` and `IndexDelete`, in ten places in [`btree/mod.rs`](../../src/btree/mod.rs) and [`index/mod.rs`](../../src/index/mod.rs).

`apply_page_image` in recovery already accepts a page that cannot be read. The meta page has a copy in the log for the same reason.

## Proposed fix

**At the first change of a leaf since the log began, also write a copy of the whole leaf to the log,** as a `PageImage` record. Recovery then takes the leaf from there and does not need the damaged one in `data.pax`. PostgreSQL does the same with [`full_page_writes`](https://www.postgresql.org/docs/current/wal-reliability.html).

1. The log remembers its first LSN. `reset_with_checkpoint` sets it, and opening reads it from the first record.
2. If the page had an older LSN before the change, a `PageImage` of the changed page follows the record. Rows with overflow are logged in this order already.
3. The room that `admit` sets aside has to include these images. Otherwise a commit could exceed `max_database_bytes`.

Recovery needs no change, and neither does the file format.

**Tried** in a copy, without number 3: all tests of `torn_page.rs` passed, as did 160 of 160 random histories with blocks of 4 KB, `recovery_tests` and `failed_sync_tests`. The other suites were not run.

**The price is a larger log.** Measured with single-row updates in a table of 100,000 rows without other indexes:

| Rows | Checkpoint after | Log for each commit today | With images |
| --- | --- | --- | --- |
| Random | 100 commits | 0.9 KB | 30.7 KB |
| Random | 1,000 commits | 0.3 KB | 16.1 KB |
| Random | 4,000 commits | 0.3 KB | 5.1 KB |
| The same ten | 1,000 commits | 0.8 KB | 0.8 KB |

A commit took between 4.4 and 5.0 ms in the undisturbed runs, with and without images. The sync takes most of that. Commits without a sync and many threads were not measured.

**Alternative: write each page twice,** first to a separate file, as InnoDB does with its [doublewrite buffer](https://dev.mysql.com/doc/refman/8.4/en/innodb-doublewrite-buffer.html). The log stays small, and hint bits are covered for every block size. But every group of pages needs another sync before it is written in place, also when the pool only makes room for one page, and recovery has to learn about the new file. I recommend the images, because recovery handles them already.

## Done when

- the tests of `torn_page.rs` pass and are part of `tests/`;
- the random test in `failed_sync_tests.rs` uses blocks of 4 KB for `data.pax` (`DATA_PAGE`), together with failed syncs;
- a power failure during recovery is covered too;
- `full_disk_tests` cover the additional room in the log;
- commit time and log size are measured with `ingest-bench` and `live-view-bench`;
- `docs/TRANSACTIONS.md`, `docs/STORAGE_FORMAT.md` and `docs/OPERATIONS.md` say when a page is logged as a whole.

## Until it is fixed

- **Keep the damaged files.** Copy the whole directory before trying anything. In the test, a failed opening destroyed nothing, and the log still had every change.
- **A backup helps only as a whole,** unless it was made after the last checkpoint that began a new log. Only then can the damaged page be replaced by the one from the backup, as in `failed_opening_destroys_nothing`. An older page would lack changes that the log no longer has.
- **Opening again does not help,** so a program should report the error and not try again and again.
- **Frequent checkpoints do not prevent it,** because writing the pages is what is interrupted.

## Not checked

- **A real power failure.**
- **Disks that only guarantee 512 bytes.** Then a page of which only hint bits have changed can be damaged too. No record names it, so opening could succeed and reading the table fail later. The images would not cover this. fdb would have to log an image for the first hint too, or write pages twice.
- **Pages on the free list.** The random histories include dropped indexes, but no test aims at them. `find_free_pages` also returns the error if such a page is damaged.
- **File systems that never overwrite in place,** such as Btrfs and ZFS. They may not have this problem.
