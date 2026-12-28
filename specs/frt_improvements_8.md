# Improvements for FRT, part 8: `LIMIT` views, the log of index builds, and tests with real failures

**Status:** proposed on 2026-12-28. Only the defect in [FI-48](#fi-48-fuzz-everything-that-decodes-bytes) is fixed. The numbers continue those of [part 7](frt_improvements_7.md).
**Based on:** fdb `ceda72d`, plus trials with a changed copy of it ([appendix A](#appendix-a-trials)). Nothing in this repository has been changed for them.

With part 7, everything that was planned is implemented. This part has what earlier parts put off or only noticed, now measured and with a proposal for each.

## 1. Summary

| # | Improvement | Category | What was measured | Where in code |
| --- | --- | --- | --- | --- |
| [FI-45](#fi-45-limit-views-that-keep-only-the-rows-they-need) | `LIMIT` views that keep only the rows they need | Performance | A view of 20 rows over a million needs 77 MB and is refused. The query takes 30 ms | [topk.rs](../crates/fdb-query/src/dbsp/ops/topk.rs) |
| [FI-46](#fi-46-start-a-new-log-during-an-index-build) | Start a new log during an index build | Reliability | The log grows to 2.5 GB for 10 million rows, and no checkpoint can shorten it | [checkpoint.rs](../src/db/checkpoint.rs), [index_build.rs](../src/db/index_build.rs) |
| [FI-47](#fi-47-sync-the-log-before-evictions-need-it) | Sync the log before evictions need it | Performance | Since FI-41, large updates and deletes with a tiny buffer pool take 18 to 19 % longer. **With the change, 2 to 12 %** | [buffer_pool.rs](../src/storage/buffer_pool.rs) |
| [FI-48](#fi-48-fuzz-everything-that-decodes-bytes) | Fuzz everything that decodes bytes | Security, Reliability | A trial found a damaged log record that made fdb request 32 GB of memory (fixed) | [record.rs](../src/wal/record.rs), [frame.rs](../src/ingest/frame.rs) |
| [FI-49](#fi-49-write-less-to-the-log-during-an-index-build) | Write less to the log during an index build | Performance | 580 MiB of log for 86 MiB of index. More than half are page images of splits | [index/mod.rs](../src/index/mod.rs) |
| [FI-50](#fi-50-test-with-a-real-file-system-that-fails) | Test with a real file system that fails | Reliability | Not measured. All tests of power failures and full disks simulate them inside the process | [failed_sync_tests.rs](../tests/failed_sync_tests.rs), [full_disk_tests.rs](../tests/full_disk_tests.rs) |

**Recommended order:** as listed. FI-45 matters most, because apps will want `LIMIT` over large tables. FI-46 limits the log and FI-49 only makes it smaller, so FI-46 comes first. FI-50 needs root and finds nothing for certain.

---

## 2. Proposals

### FI-45: `LIMIT` views that keep only the rows they need

**Problem.** `SpineTopKOp` keeps every row of its input in order, not only those in the window. It needs them when a row in the window is deleted, because the next one then moves up. With a million rows in `tasks` and an index on `(list, votes)`:

| View | Result |
| --- | --- |
| `ORDER BY votes, id LIMIT 20`, in memory | Refused: needs 77 MB, the limit is 64 MiB |
| The same, stored on disk | Created in 7.8 s, and has 102 MiB of files |
| `WHERE list = 3 ORDER BY votes, id LIMIT 20`, in memory, 10,000 matching rows | Created in 110 to 141 ms |
| For comparison: `WHERE list = 3 AND votes < 2100`, in memory, few rows | Created in 0.4 to 0.5 ms |

The queries themselves take about 30 ms for the whole table and 17 ms for one list, also with `LIMIT 1020`. [Part 5](frt_improvements_5.md#5-later-if-a-measurement-shows-the-need) put this off because it needs a new kind of operator, which reads from the table again.

**Proposal.** Keep the first `OFFSET + LIMIT` rows and some spare ones, and remember where they end.

- **State.** The rows up to a *boundary*, which is a key in the order of the spine (order key, then the whole row), and whether these are all rows. The rule is: **every row of the input up to the boundary is in the state.** Start with 1,000 spare rows, about 80 KB for the rows above. `live-view-bench` should decide the number.
- **Changes** after the boundary are dropped. Changes before it are applied. If the state gets larger than twice its normal size, cut it and move the boundary back.
- **Creating.** While the table is read, keep only the smallest keys. Memory then depends on the limit and not on the table.
- **Refilling.** If fewer rows are left than `OFFSET + LIMIT` and the boundary is not the end, read the rows after the boundary. This can use the path that fills new views, `bootstrap_view_circuit`, including its choice of an index. Compare encoded keys, not SQL values, so that `NULL`, `NaN` and equal rows are ordered as in the spine.
- **In a commit** the refill reads the state before that commit, and then applies the changes of the commit to the new rows too, also those after the old boundary. It counts toward `limit_step_ms`.
- **Refill early.** Once half of the spare rows are gone, let a background thread read the next ones without a lock. Meanwhile, the operator remembers changes after the boundary and applies them at the end. A commit then only has to wait if it removes more than the other half.

**Which views.** Only those where nothing but a scan, filters and expressions over one table is below the `LIMIT`, and whose sort keys call no native function. The view must be in memory or `REFRESH SYNC`. All others stay as they are:

- **Joins, groups and other views as a source:** a refill would have to compute the whole input again.
- **`REFRESH ASYNC`:** the view may be behind, and `VACUUM` may have removed the version of the table that it would need.

**Restoring a stored view.** Its checkpoint has the boundary too. If a refill becomes necessary while `open` replays later commits, the tables are already newer than the view. Fill the view again from its table then, as for a [view with another layout](../plans/frt_improvements_7_results.md#p3-filters-from-join-keys-fi-43). That is fast now.

**To check first.** Whether an operator can read the table while a commit is prepared without waiting for a lock that the commit holds. Filling a new view does it at another point.

**Risks.**

- A commit that deletes most of the window has to read the table, 30 ms or more without a suitable index. That is once per 1,000 deleted rows at most, but it can exceed a tight `limit_step_ms`, and the view is then evicted. Today such a view cannot exist at all.
- An app could provoke refills. `limit_step_ms` limits each one, and `DatabaseStats` should count them.

**Done when**

- the first view in the table can be created in memory with 10 million rows, needs less than 1 MiB, and takes at most twice as long to create as its query;
- the view of one list is created in less than 40 ms;
- random inserts, updates and deletes, with equal keys, `NULL`, `NaN`, several copies of a row, `OFFSET`, and spare rows between 0 and 3, give the same rows as the query after every commit. Some run with concurrent writers, some while a background refill is running;
- a failed commit during a refill changes nothing;
- a stored view gives the same rows after a crash at any point of a refill, and after a reopen that has to refill;
- commits next to a `LIMIT` view are not slower than today in the `limit` part of `live-view-bench`.

### FI-46: Start a new log during an index build

**Problem.** `keeps_log` returns `true` as long as `unfinished_index_builds` is not zero. The reason is that only the log knows which pages belong to an unfinished index, and recovery has to free them. So a checkpoint during a build appends to the log, and the log keeps everything until the index is finished: [2.5 GB for 10 million rows](frt_improvements_7.md#3-seen-but-not-proposed), while the data file grew by 0.4 GB. That includes all commits of others. A cancelled build whose pages are not free yet has the same effect.

A device with little space can fail because of this although the index itself would fit. Opening after a crash also takes longer, because the whole log has to be read.

**Proposal.** Store in the catalog what only the log knows today. The catalog already has something very similar: a `PendingDropEntry` has the root page of a dropped index, and `open` frees the whole tree.

- When a checkpoint begins while indexes are being built or were abandoned, the catalog page that it writes gets a `PendingDropEntry` of kind `Index` for each, with the root page at that time.
- `keeps_log` then no longer asks for unfinished builds.
- **After a crash,** the entry is still there, so `open` frees the tree like that of a dropped index. Recovery already keeps the trees of such entries intact and applies later changes to them.
- **When the index is finished,** the same catalog page removes the entry and adds the index, so there is no moment with both or neither.
- **While fdb runs,** `reclaim_ready_pending_drops_locked` must not touch an index that is still being built. This needs a mark in memory, not in the file.
- `AbandonedBuild` can become an ordinary pending drop. That would remove `unfinished_index_builds` and `free_abandoned_index_builds`.

**Recovery needs one addition.** The root page can change after the checkpoint, through an `IndexTreeSplit` with a new root. `recover` applies `index_root_changes` only to finished indexes, because a dropped one never changes. It must do so for these entries too, with the same check of the page's owner. Otherwise `open` frees only a part of the tree.

fdb never makes a checkpoint by itself, so the host has to do it during the build, for example when `DatabaseStats::size.wal_bytes` exceeds a limit. [OPERATIONS.md](../docs/OPERATIONS.md) should say so.

**Done when**

- `live-view-bench index` makes a checkpoint whenever the log exceeds 256 MiB, and the log never exceeds 320 MiB with 10 million rows;
- no commit takes longer than 100 ms because of these checkpoints, if the disk alone is fast enough at that time;
- a crash after any record between the beginning and the end of a build, with 0 to 3 checkpoints in between, leaves a database without pages that belong to nobody (`pax-inspect verify`), and the same index can be created afterwards. The same holds for cancelled builds, unique indexes and two builds at once;
- [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md) describes the new use of the entry.

### FI-47: Sync the log before evictions need it

**Problem.** Since [FI-41](../plans/frt_improvements_7_results.md#p1-writeback-of-evicted-pages-fi-41), the disk begins early with pages that were evicted. This keeps commits of others fast, but with a buffer pool of 8 MiB, large changes got slower by up to 20 %. The limit was 10 %, and the cause was only a guess.

Before a changed page can be evicted, the log has to be on disk up to its last change. About every 256 evictions, once around the whole pool, one of them finds that it is not, and syncs the log. In a delete of 10,000 rows that happens 12 times. These syncs now also have to wait for the pages that the disk is writing.

**Tried out.** `ingest-bench apply pages=256` with a primary key, 24 rounds for each variant, taking turns within one process. Median ms for 10,000 rows, and in parentheses the time that evictions waited for the log:

| Variant | Update | Delete | Insert | Together |
| --- | --- | --- | --- | --- |
| No early writeback, as before FI-41 | 281 (28) | 184 (20) | 295 (41) | 760 |
| Today | 334 (28) | 218 (21) | 310 (40) | 862, **+13 %** |
| Today, and the log is synced early | 314 (11) | 188 (6) | 274 (10) | 776, **+2 %** |
| Only the log is synced early | 316 (6) | 192 (3) | 276 (4) | 784, +3 % |

- **These differences are only just larger than the noise.** The first quartiles agree with them, but an earlier run with 10 rounds for each variant varied by a factor of two. Only the shorter wait for the log is certain.
- **The waiting does not explain everything.** Today, the waits are as long as before FI-41, but the rest takes longer. So the two may only be related by chance, and the implementation has to be measured again.
- **The order of the rows is not the cause.** Deltas are already applied in the order of their contents. Sorting them by the primary key changed nothing.

**Proposal.** Whenever evictions have written 1 MiB, ask a thread to sync the log up to its current end, as `start_writeback` does for pages. If a request is already waiting, do nothing. The thread `fdb-writeback` could do both, but then a slow writeback would delay the log. A second thread is better, and like the first, it should only start when it is needed.

An error reaches the next one who writes or syncs through `syncs`, as for the writeback.

**Done when**

- in `ingest-bench apply pages=256`, no operation is more than 10 % slower than without early writeback. For this, the benchmark takes turns between both within one process, with at least 24 rounds each;
- the longest commit next to an index build and its checkpoint does not get worse;
- a database whose pages all fit into the buffer pool does not start the thread and syncs the log exactly as often as today;
- a failed early sync leads to `RecoveryRequired`, checked in `failed_sync_tests.rs`.

**If the first point fails,** leave it as it is. But the case is not as rare as it looks: the default buffer pool has only 16 MiB, and FRT does not change that. A larger default might be the better answer, and should be measured with it.

### FI-48: Fuzz everything that decodes bytes

**Problem.** `random_sql_tests.rs` sends broken and valid SQL to fdb, and `ingest_frame_tests.rs` damages frames. Both change their input blindly. A fuzzer that sees which code was reached finds more, and there is none.

**Tried out,** one minute each on one processor:

| Target | Inputs | Result |
| --- | --- | --- |
| `FrameDecoder::decode`, starting with 7 valid frames | 613,679 | No error. Reached code grew from 1,530 to 2,254 places |
| `WalRecord::decode_payload`, starting with nothing | About 30,000, a few seconds | **Ends the process:** `memory allocation of 32749125632 bytes failed` |

The second one is a real defect. When decoding a `Checkpoint` record, `committed_txns` and `aborted_txns` were created with `Vec::with_capacity` for a number from the file that nobody had checked ([record.rs](../src/wal/record.rs)). [CONTRIBUTING.md](../docs/CONTRIBUTING.md) requires that check. **It was not urgent:** the checksum of the record has to be right, so a defective disk practically never causes it, and whoever can write such a log has the database anyway.

*Fixed on 2026-12-28.* Such a record is now `CorruptWal`. As with a wrong checksum, `open` takes it for the end of the log.

**Proposal.**

1. **Fix the defect** (done): compare both numbers with the bytes that are left, 16 and 8 for each entry, before anything is allocated. The test is `checkpoint_counts_are_checked_before_memory_is_reserved`.
2. **A crate `fuzz/`** with a workspace of its own and `libfuzzer-sys`, so that the normal build gets no new dependency. It has a target for each of these:

   | Target | Why |
   | --- | --- |
   | `FrameDecoder` | **Most important:** the bytes come from other computers |
   | SQL text up to the finished plan, as a user without rights | Any app can send it |
   | `WalRecord`, the catalog and meta pages, leaves of tables and indexes | Decide whether a database can be opened |
   | CDC segments and manifest, checkpoints and runs of views | The same |

3. **Checksums.** Each target puts in the right checksums, as in the trial. Otherwise nearly every input ends there.
4. **What counts as a failure:** a panic, more than 512 MiB in one allocation, more than 5 s for one input, and a record that changes when it is encoded and decoded again.
5. **Findings become tests.** Every input that has failed goes into an ordinary test, so that `cargo test` covers it without the fuzzer.

The trial worked with the installed stable Rust and `RUSTC_BOOTSTRAP=1`, but without AddressSanitizer, whose library is missing from this installation. Unsafe code that reads beyond its memory is therefore only found if it crashes.

**Done when**

- every target has run for an hour without a failure, or its failures are fixed;
- [CONTRIBUTING.md](../docs/CONTRIBUTING.md) says how to run them, and `cargo build --locked` in the repository downloads and builds nothing new.

### FI-49: Write less to the log during an index build

**Problem.** An index with random keys on 3 million rows, with a buffer pool and portions of 30 % of the usual size, to resemble 10 million rows. The index has 86 MiB of pages and wrote 580 MiB of log:

| What | MiB | Why |
| --- | --- | --- |
| Page images of 2,770 splits | 332 | Each split logs about four whole pages, also those where little has changed |
| 3 million `IndexInsert` records, without their keys | 108 | Page, index and earlier bytes of the leaf |
| Headers of these records | 91 | 32 bytes each |
| The keys | 48 | The only thing that is new |

With a buffer pool of eight times the size, the numbers were the same. With keys in the order of the rows, it was still 414 MiB for 75 MiB of pages. All of this has to be synced, while commits of others wait for the same disk.

**Proposal.** The entries of a portion are already sorted, but `add_portion` still adds them one by one. Add all entries for the same leaf together instead:

- **They fit:** change the leaf once and write one record with all of them.
- **They do not fit:** distribute the old and new entries over as many leaves as necessary, and write one `IndexTreeSplit` with each new page once. Today, a leaf that ends up as five leaves is split four times, and its pages are logged each time.
- `FILL_BATCH` stays the limit for how much happens while `checkpoint_gate` is held. A large split counts by its number of pages.
- Ordinary writes stay as they are.

Building the whole tree from the bottom would need even less log. But writers add their entries from the beginning of the build, so it would need a second place for these, and a step that merges both. **That is not worth it before this is measured.**

**Done when**

- the log of the build above is at most half as large, 290 MiB;
- the build is not slower, and commits next to it are not either;
- the finished index has at most 5 % more pages than today;
- random builds with concurrent writers, crashes and partly written leaves give the same index as before, checked by the existing tests in `src/db/tests/index_build.rs` with the new record.

### FI-50: Test with a real file system that fails

**Problem.** `failed_sync_tests.rs` and `full_disk_tests.rs` replace functions of the C library. They are fast and can be repeated exactly, but they only know the rules that we have given them. These cases are missing:

- **ext4 often reports a full disk late.** It reserves the space only when it writes the pages, so an error can come from `fdatasync` and not from `write`.
- **The order of file system operations.** Whether a renamed `wal.log` or a new CDC segment survives depends on the journal of ext4. The tests assume an answer.
- **`sync_file_range`,** which FI-37 and FI-41 use, promises nothing about file sizes and new blocks.

The [reports](../review/51f530f/BUG_REPORT.md) about partly written pages also say that no real power failure was tested.

**Proposal.** A program outside `cargo test`, because it needs root and changes devices:

1. **Power failure.** Create ext4 on a loop device below `dm-log-writes`, which records every block and every flush. Run random statements, with checkpoints, index builds, views and `VACUUM`, and write down after each commit that it was reported. Then, for each flush and for random points in between, restore the device to that point, mount it, open the database, and compare: every reported commit is there, no other row is, and `pax-inspect verify` finds nothing.
2. **Full disk.** ext4 with 64 to 256 MiB on a loop device, and the statements of `full_disk_tests.rs` until it is full. Delete a file next to the database, and go on.
3. **A disk with errors.** `dm-flakey` lets writes fail for a few seconds, as a check of the model in `failed_sync_tests.rs`.

It only touches a loop device that it has created itself, in a directory below `$TMPDIR`. It refuses to start if a device or mount with its name already exists, and removes both at the end, also after an error. Its size counts toward the disk space that `bench_tmp::local_tmp` checks.

**Not tried.** The kernel of this computer has the modules `dm-log-writes` and `dm-flakey`. The program that replays such a recording is not installed. It belongs to xfstests, and a small one of our own would be enough.

**Done when**

- 100 random runs of each kind pass, or their failures are fixed;
- a deliberate mistake is found: without the sync of the directory after `wal.log` is replaced, or without `disk.sync()` before a new log, at least one run fails;
- each failure can be repeated from its seed and its recording, and becomes a simulated test where that is possible;
- [CONTRIBUTING.md](../docs/CONTRIBUTING.md) says how to run it and what it does as root.

---

## 3. Not part of this

- **Commits above 100 ms in bursts during a large build.** According to [part 7](../plans/frt_improvements_7_results.md#p1-writeback-of-evicted-pages-fi-41), the disk of the virtual machine causes them.
- **Going on after a full disk without opening again,** see [part 5](frt_improvements_5.md#5-later-if-a-measurement-shows-the-need). FI-50 would show how often it matters.
- **Using an index for the order of a query.** `ORDER BY votes LIMIT 20` reads the whole table although there is an index on `votes`. This would speed up queries and the refills of FI-45, but it concerns the planner and needs a proposal of its own.

## 4. Impact on FRT

| FRT | What changes | Enabled by |
| --- | --- | --- |
| Live queries with `LIMIT` | They work over tables of any size, if they read one table | FI-45 |
| Housekeeping | Can make checkpoints during an index build, which keeps `wal.log` small | FI-46 |
| Sync between devices | The decoder of received frames is tested more thoroughly | FI-48 |

## Appendix A: Trials

Made on 2026-12-28 on a virtual machine with 7 processors, 15 GiB of memory and a local ext4 disk. A sync of the disk alone took between 1.1 and 6.5 ms, depending on the time of day. Single runs unless noted. The programs are not part of the repository.

- **`LIMIT` views (FI-45):** release build with `fdb-sql`. `tasks` has a `BIGINT` key, two numbers, a flag and a short text, and indexes on `(votes)` and `(list, votes)`. The views and queries return `id`, `votes` and `title`.
- **Evictions (FI-47):** release build without LTO. Timers around the log syncs, writes and reads of evictions. Modes in the order 0, 1, 2, 3, 3, 2, 1, 0, which was repeated 12 times. An early sync was requested after every 32 written pages of 32 KiB.
- **Fuzzing (FI-48):** `libfuzzer-sys` 0.4 with inputs up to 8 KiB, and checks for overflows switched on. The input for the defect, with the type of the record as its first byte, is `12`, any 48 bytes, and `00 00 00 7a`, which stands for 2,046,820,352 transactions.
- **Log of a build (FI-49):** release build without LTO, `live-view-bench index rows=3000000` with `pages=154` and `pages=1229`, and portions of 19 MiB. The table of its log adds up the records by type.
