# Improvements for FRT, part 3: large indexes

**Status:** FI-18 is implemented since 2026-12-26 ([results and differences](../plans/frt_improvements_results.md#19-fi-18--create-index-adds-its-entries-in-order)). The text describes the state before that. The number continues those of [part 2](frt_improvements_2.md).
**Based on:** commit `e2eed3d`, its code and documentation, measurements and a trial patch ([appendix A](#appendix-a-measurements)).

The [store of FRT](../../frt/specs/frt_store.md) creates indexes that apps ask for while other apps write. With a large table, single writes then waited for seconds, and some ran into their time limit of 0.5 s. The [cause](../../frt/plans/store_s1_results.md#7--creating-a-large-index) can only be removed in fdb.

## 1. Summary

| # | Improvement | For | Measured today | When |
| --- | --- | --- | --- | --- |
| [FI-18](#fi-18-create-index-adds-its-entries-in-order) | `CREATE INDEX` adds its entries in order | Performance | 42 GB written for an index of about 0.4 GB. Commits waited for up to 5.7 s | Not needed for step S2 of the store. Until then, FRT should create large indexes only while the user is idle |

## 2. Performance

### FI-18: `CREATE INDEX` adds its entries in order

**Problem.** `IndexBuild::fill` ([index_build.rs](../src/db/index_build.rs)) reads the table leaf by leaf and adds the entries of each leaf at once. They are sorted within a leaf, but from one leaf to the next, the keys usually lie anywhere in the index. So nearly every entry belongs to another page of the index.

The buffer pool has 512 pages by default, which is 16 MiB. Once the index is larger, fdb has to write a changed page for about every seventh row, to make room for another one. For ten million rows, these were 1.36 million writes of 32 KiB, or 42 GB, for an index of about 0.4 GB.

**Why commits wait.** `write_page` does not sync, so Linux keeps the pages in memory at first, here up to 0.8 GB. After about 30 s it begins to write them to the disk. Every commit has to sync `wal.log`, and this sync then took up to 3.4 s. In the three runs where I looked at the moments, the waits began 25 to 31 s after the start. The build holds no lock for that long. FI-11 made the steps under a lock short, and this is about the disk.

**Proposal.**

- **Collect entries, sort them, then add them.** `fill` reads leaves until it has about 64 MiB of entries, sorts these and adds them in batches of 256, as today. Entries that follow each other then mostly go to the same page.
- **The memory needs a limit** that includes the `Vec` of each entry, not only its bytes. Whether 64 MiB should be a setting is open. A smaller limit means more passes through the index, and more writing.
- **Sort without a lock, and so that it can be cancelled.** 64 MiB in one step would bring back the problem of [FI-17](frt_improvements_2.md#fi-17-a-large-sort-ends-soon-after-it-is-cancelled). `stop::sort` can do it, but is private to `fdb-query`.
- **Very large tables:** each portion goes through the whole index once, so what is written still grows faster than the table. Sorting everything first, with files on the disk, would write each page about once. I propose the simple way first, and this only if a measurement shows the need.

**Risks to check.**

- **More time passes between reading an entry and adding it.** Meanwhile, others can delete the row, and `VACUUM` can remove it. The build then adds an entry without a row. This can already happen today, between reading a leaf and adding its entries, and readers check every row that an index finds. But it can now happen to far more entries. The next `VACUUM` has to remove them.
- **Unique indexes** are checked after filling, by looking at the rows. That should not depend on the order. The tests for it should run with several portions.
- **The tests stop the build at certain steps,** such as `LeafRead` and `BatchFilled`. With portions, many leaves are read before the first batch. The size of a portion must be adjustable in tests, so that small tables also have several.

**Also to measure: the checkpoint afterwards.** `flush_all` syncs `data.pax` in one go at the end. After the build this took 3.4 to 4.3 s, and commits waited for up to 4.2 s, or 2.5 s with sorted entries. Syncing `data.pax` after every few megabytes, without a lock, could divide this wait. For the log, `sync_backlog` already works like this.

- **Without sorting, this makes it worse.** The disk then really has to write all 42 GB: the build took 205 s, with about 100 slow commits instead of 3 to 35.
- **With sorting, the result is open.** In three runs, the longest wait after the build was 0.3 to 0.7 s, but some commits waited for 0.5 to 1.1 s during the build. So do the sorting first, then measure again and decide.

**Trial.** Only the sorting was added, about ten lines in `fill`. Ten million rows, while another app wrote:

| | Today, six runs | Sorted, four runs |
| --- | --- | --- |
| Written to `data.pax` | 42 GB | **2.3 GB** |
| Time | 72 to 121 s | **26, 26, 46 and 73 s** |
| Longest wait of a write during the build | 0.19, 0.31, 1.4, 2.0, 5.0 and 5.7 s | 0.04, 0.04, 1.0 and 2.7 s |
| `wal.log` at the end | 2.5 GB | 2.2 GB |

- **What is written hardly differs between runs, so this gain is certain.** The waits vary a lot.
- The run with 73 s and 2.7 s was the first one. Other programs used all processors then, and a sync alone took 9 ms instead of about 1 ms.
- The two runs with 26 s ended before the 30 s after which Linux begins to write. That is a part of their advantage, and a larger table would not have it.
- **I have not run the tests of fdb with this patch.** It shows the speed, not that it is correct.

**Done when**

- building an index with random keys on ten million rows writes at most 3 GB to `data.pax`, with the default buffer pool. The trial wrote 2.3 GB, more than five times the size of the index, because each of its portions goes through the whole index;
- the memory for entries stays below its limit, also with long keys;
- a build ends within 50 ms after it is cancelled, also while it sorts;
- the tests in [index_build.rs](../src/db/tests/index_build.rs) pass with several portions: random writes, two writers with the same key, a crash and a cancellation at every step. A new one runs `VACUUM` between reading and adding, and checks that the next `VACUUM` leaves no entry without a row;
- building an index whose keys are already in the order of the rows is at most 5 % slower;
- the longest waits during the build and during the checkpoint after it are measured again and described in [Operations](../docs/OPERATIONS.md).

## 3. Tests in FRT

None waits for this. After the change, `store_times index 10000000` in the examples of `frt-sim` measures it again. It shows the time, the size of the log and the longest wait, but not how much is written to `data.pax`. `DatabaseStats::data_bytes_written` counts that since 2026-12-26.

## Appendix A: Measurements

Made on 2026-12-25 on a virtual machine with 8 cores, 15 GB of memory and one virtual disk with ext4. fdb at `e2eed3d`, release build, through the store of FRT. Other programs also used the computer, so times and waits vary.

- **Table:** ten million rows, 3.0 GB. The index was on two columns, `(list, votes)`. Its size of about 0.4 GB is what all files grew by, without the log. Another app changed one row at a time, up to 50 times per second.
- **What was written, and slow calls:** a small library between the program and the system counted the bytes of all writes to `data.pax`, and noted each write and sync above 100 ms with its thread. The bytes were counted in four of the six runs of today's version, and in all four with sorted entries.
- **Other programs as the cause:** in the two runs where I compared it, the disk wrote about as much as the store alone.
- **More frequent syncs of `data.pax`:** a thread of the same library did them, after every 8 MB without sorting (two runs), and after every 32 or 8 MB with it (three runs).

**Trial patch.** It was made in a temporary copy that is deleted, and is not in this repository.
