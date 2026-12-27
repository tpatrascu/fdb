# A partly written leaf in `data.pax` keeps the database from opening

| | |
| --- | --- |
| **Severity** | High: after a power failure, the whole database can be unusable. The data is not silently wrong |
| **Found** | 2026-12-26, while fixing [failed syncs](../66196af/BUG_REPORT.md) |
| **Status** | Fixed on 2026-12-27, see [Fix](#fix). Reproduced at `51f530f` with constructed files, not with a real power failure |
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
| `other_damage_is_found` | One row, and one more byte is damaged | Fails, as it should, also with the fix |
| `failed_opening_destroys_nothing` | As the first, then the damaged page is replaced by the whole old one | Works, all rows are right |

- **If the page is completely old or completely new,** every case works. With more new blocks than listed, all that differ are new, so the page is whole.
- **The error** is `corrupt page 2: CRC32C mismatch: stored 0x…, computed 0x…`.

**Random histories.** The random test of [`failed_sync_tests.rs`](../../tests/failed_sync_tests.rs) normally treats a page as a whole (`DATA_PAGE`). Without failed syncs and with blocks of 4 KB instead, **52 of 60 histories** ended with `CorruptPage` when opening. With whole pages, none of the 60 did. This shows how easily the state is reached in the simulation, not how likely it is on a real disk.

To run the tests at `51f530f`, where three of them fail:

```sh
cp review/51f530f/torn_page.rs tests/
TMPDIR=/path/on/a/local/disk cargo test --locked --test torn_page
```

## Cause in the code

1. **Recovery needs a page that it can read.** For records of single rows and index entries, [`recover`](../../src/wal/recovery.rs) (lines 783 and 862) calls `load_page`, which returns the error of [`DiskManager::read_page`](../../src/storage/disk.rs). Skipping the page would be wrong, because the log does not have its other rows.
2. **The log rarely has the whole page.** Splits, compactions and rows with overflow log an image. Ordinary changes do not: `InsertSlot`, `UpdateColumns`, `MarkDeleted`, `IndexInsert` and `IndexDelete`, in ten places in [`btree/mod.rs`](../../src/btree/mod.rs) and [`index/mod.rs`](../../src/index/mod.rs).

`apply_page_image` in recovery already accepts a page that cannot be read. The meta page has a copy in the log for the same reason.

## Fix

The fix is the one [proposed below](#proposed-fix), in [`old_bytes.rs`](../../src/wal/old_bytes.rs). The old bytes are part of the record of the change. [`docs/TRANSACTIONS.md`](../../docs/TRANSACTIONS.md#a-partly-written-leaf) describes the repair, and [`docs/STORAGE_FORMAT.md`](../../docs/STORAGE_FORMAT.md#old-bytes) the format. These things differ from the proposal or were added:

- **Each word is only logged once for each log.** The buffer pool remembers for every leaf in memory which words of 8 bytes the log has. Nothing is logged for a leaf after an image of it. This makes indexes much cheaper than in the trial.
- **A failed change is taken back.** Before, a row whose long value found no room could leave bytes in the leaf that no record names. Such a leaf could not have been repaired.
- **Index records of freed leaves are skipped,** as those of rows already were. A leaf that is free by now may be damaged in any way.
- **Changes are still found by comparing** the leaf with a copy from before, as in the trial. That cannot miss a byte, but costs time at every change.

**Tests.** `tests/torn_page_tests.rs` has the cases of `torn_page.rs`, freed leaves, and random mixtures of 4 KB and 512 byte blocks from before a checkpoint, from the checkpoint and from an interrupted recovery. `tests/failed_sync_tests.rs` now writes `data.pax` in blocks of 4 KB as well. For each of these parts, at least one test fails if only that part is missing: the first LSN of the log, the first value of a word, once for each log, taking back a failed change, skipping freed leaves, and setting aside room in the log.

**Longer runs** lost no commit: 105 random mixtures, and 160 random histories of `failed_sync_tests.rs`, 100 of them with blocks of 4 KB and 60 with 512 bytes. In two of these histories, no sync happened to fail.

**Cost,** with the same program as [below](#cost). The median of three runs, in turns with the version before the fix:

| Case | Log for each commit | Time for each commit |
| --- | --- | --- |
| No other index, checkpoint after 100 commits | 0.28 → 0.57 KB | 226 → 236 µs |
| No other index, after 1,000 | 0.28 → 0.53 KB | 144 → 161 µs |
| No other index, after 4,000 | 0.28 → 0.49 KB | 142 → 149 µs |
| The same ten rows, after 1,000 | 0.56 → 0.59 KB | 160 → 162 µs |
| Two indexes, both changed, after 1,000 | 0.40 → 1.47 KB | 160 → 195 µs |
| 8 threads, after 8,000 | 0.87 → 1.05 KB | 98 → 111 µs |
| With sync, one thread, after 1,000 | 0.28 → 0.53 KB | 4.63 → 4.69 ms |
| With sync, 8 threads, after 4,000 | 0.28 → 0.49 KB | 1.08 → 1.10 ms |

Opening a copy of the files of a running database, whose leaves are whole, did not become slower: the medians were between 79 and 240 ms with the fix, and between 117 and 257 ms before. One of the 24 openings with the fix took 992 ms, for which no cause was found.

**Bulk changes take longer.** `ingest-bench apply`, 10,000 rows in a table of 1,000,000, time to apply without the commit, average of two runs:

| Rows found through | Insert | Update | Delete |
| --- | --- | --- | --- |
| Primary key | 136 → 154 ms | 172 → 188 ms | 80 → 93 ms |
| Non-unique index | 67 → 88 ms | 243 → 308 ms | 490 → 497 ms |
| No index | 48 → 58 ms | 301 → 325 ms | 258 → 267 ms |

For single rows in `ingest-bench apply` and `live-view-bench views`, the differences are not larger than those between two runs.

**An older log is not read.** Run `CHECKPOINT` and close the database with the old build before using the new one, see [`docs/STORAGE_FORMAT.md`](../../docs/STORAGE_FORMAT.md#9-format-versions-and-compatibility).

**What remains:** a leaf of which only hint bits have changed, on a disk that only guarantees 512 bytes, see [Not checked](#not-checked). No real power failure was tested.

## Proposed fix

**Log only the changed bytes: with every change of a leaf, also log what those bytes were before.** A partly written leaf is a mix of old and new blocks, so it can only be wrong where something has changed. Recovery puts the old bytes back, which gives the leaf as it was when the log began, and then applies the records as usual.

For example, the checkpoint has written leaf 2 with 300 rows. Then row 7 is updated. The log gets the record of the change and about 270 bytes for the old values, not the 32 KB of the leaf. If the leaf is then partly written, only these bytes are in doubt, and the log has them. The other 299 rows are the same in the old and the new blocks.

1. **Old bytes.** `InsertSlot`, `UpdateColumns`, `MarkDeleted`, `IndexInsert` and `IndexDelete` also get the old values of all bytes that they change, as a list of `offset, length, bytes`. This has to be **part of the same record**. In the first trial it was a record of its own after the change. When the log ended between the two, a later power failure left a leaf that could not be repaired: 3 of 240 random histories failed.
2. **A checksum at the first change.** If the leaf has an older LSN than the first one of the log, the record also gets the old LSN and a checksum of the whole old leaf. The log has to remember its first LSN for that: `reset_with_checkpoint` sets it, and opening reads it from the first record.
3. **Recovery.** If `load_page` finds a wrong checksum, it takes the raw leaf and puts the old bytes back. If a byte is logged several times, the first value counts. The leaf is only used if the checksum from number 2 is then right. Otherwise opening still fails with `CorruptPage`, so other damage is not hidden.
4. **Hint bits** change without a record. The checksum leaves out both hint bitmaps, `max_commit_ts` and the checksum field of the leaf, and the repair clears them. They are only a cache, and `max_commit_ts` 0 means unknown.
5. **Room.** `admit` has to set aside room for the old bytes. Otherwise a commit could exceed `max_database_bytes`.

Splits, compactions and rows with overflow stay as they are, because they log the whole leaf already. The format of `wal.log` changes, that of `data.pax` does not.

**Tried** in a copy, without number 5, and with the old bytes as a separate record *before* the change, which is safe for the same reason. All tests of `torn_page.rs` passed, as did `recovery_tests`, `failed_sync_tests`, and 240 of 240 random histories: 60 each with blocks of 4 KB and 512 bytes, with and without failed syncs. The other suites were not run.

### Cost

Single-row updates in a table of 100,000 rows, in random order unless noted. "Whole leaf" is the first proposal: a `PageImage` at the first change of each leaf, like [`full_page_writes`](https://www.postgresql.org/docs/current/wal-reliability.html) in PostgreSQL.

Log for each commit:

| Case | Checkpoint after | Today | Changed bytes | Whole leaf |
| --- | --- | --- | --- | --- |
| No other index | 100 commits | 0.28 KB | **0.56 KB** | 29.96 KB |
| No other index | 1,000 commits | 0.28 KB | **0.55 KB** | 16.41 KB |
| No other index | 4,000 commits | 0.28 KB | **0.55 KB** | 5.38 KB |
| The same ten rows | 1,000 commits | 0.56 KB | **0.83 KB** | 0.60 KB |
| Two indexes, both changed | 1,000 commits | 0.40 KB | **5.87 KB** | 21.73 KB |

Time for each commit, median of three runs:

| Case | Today | Changed bytes | Whole leaf |
| --- | --- | --- | --- |
| With sync, one thread | 4.65 ms | 4.87 ms | 4.87 ms |
| With sync, 8 threads | 1.09 ms | 1.10 ms | 1.14 ms |
| Without sync, one thread, 1,000 commits | 148 µs | 170 µs | 167 µs |
| Without sync, 8 threads | 98 µs | 118 µs | 103 µs |
| Without sync, two indexes | 158 µs | 215 µs | 178 µs |

- **The log does not depend on the checkpoints any more.** It grows by about 0.27 KB for each commit without other indexes, however often a checkpoint is made.
- **Indexes cost more,** because an entry in the middle of a leaf moves the offsets of those after it. All of them count as changed. Logging "moved by one" instead of the old offsets would avoid most of that. This was not tried.
- **With sync,** the differences are within the noise of 4.6 to 5.5 ms.
- **Without sync,** commits took 9 to 36 % longer. The trial copies the whole leaf before each change and compares it afterwards. The functions that change a leaf know what they change, so a real implementation can avoid both.

### Alternatives

- **The whole leaf at its first change.** Recovery needs no change for it, but the log grew up to about a hundred times as fast.
- **Write each page twice,** first to a separate file, as InnoDB does with its [doublewrite buffer](https://dev.mysql.com/doc/refman/8.4/en/innodb-doublewrite-buffer.html). The log stays as it is, and changes of hint bits alone are covered for every block size. But every group of pages needs another sync before it is written in place, also when the pool only makes room for one page.

## Done when

- the tests of `torn_page.rs` pass and are part of `tests/`;
- the random test in `failed_sync_tests.rs` uses blocks of 4 KB for `data.pax` (`DATA_PAGE`), together with failed syncs;
- a power failure during recovery is covered too;
- a leaf with a damaged byte that the log does not explain is still refused (`other_damage_is_found`);
- `full_disk_tests` cover the additional room in the log;
- commit time and log size are measured with `ingest-bench` and `live-view-bench`;
- `docs/TRANSACTIONS.md`, `docs/STORAGE_FORMAT.md` and `docs/OPERATIONS.md` describe the old bytes and the repair.

## Until it is fixed

- **Keep the damaged files.** Copy the whole directory before trying anything. In the test, a failed opening destroyed nothing, and the log still had every change.
- **A backup helps only as a whole,** unless it was made after the last checkpoint that began a new log. Only then can the damaged page be replaced by the one from the backup, as in `failed_opening_destroys_nothing`. An older page would lack changes that the log no longer has.
- **Opening again does not help,** so a program should report the error and not try again and again.
- **Frequent checkpoints do not prevent it,** because writing the pages is what is interrupted.

## Not checked

- **A real power failure.**
- **Disks that only guarantee 512 bytes.** Then a page of which only hint bits have changed can be damaged too. No record names it, so opening could succeed and reading the table fail later. The proposed fix does not cover this, and neither would whole leaves. The first hint of a leaf would need a record too, or pages would have to be written twice.
- **Pages on the free list.** The random histories include dropped indexes, but no test aims at them. `find_free_pages` also returns the error if such a page is damaged.
- **File systems that never overwrite in place,** such as Btrfs and ZFS. They may not have this problem.
