# FRT improvements 8

Work starts from `9b9ef3e`. FI-50 (P7) was added later. FRT integration follows the merge to main.

## P0. Baseline

Release binaries, seven processors, local ext4 under /var/tmp. The workspace itself is on NFS.
The guard estimates 9,765 MiB for ten million rows, more than half of all physical RAM here.
Use four million as the larger case for both comparisons. Measurements use a frozen copy of
the P0 sources. The log breakdown counts encoded records at append time across rotations,
excluding checkpoint replacement frames. The peak log size with log=N is sampled every 5 ms
between checkpoints. Disk latency is for 200 small writes followed individually by fdatasync.

## P1. LIMIT prefixes

P0 is `e3da12f`. The prefix collector copies selected values into a charged ordered map, so
one surviving row cannot pin an input batch. Each exact attempt shares the same cache for its
view under the fallback lock. A storage snapshot registered by the transaction manager pins
the latest committed state. Index probes can abandon a partial result and restart the collector.
Output repair also expires an exhausted epoch. V1 manifests add a partial flag per slot.

The 1,500-change model, the manifest tests, failed commit, 3,000 deletions during creation
and reopen after each injected checkpoint failure with a child view passed.

## P2. Query execution and early refills

P1 is `2d89378`. A snapshot-backed table source shares the PAX morsel scan with queries.
A selective index is used by the indexed seed reader, which handles a concurrent index drop.
At first, no such view used an index, because the plans of views do not name any. The full test
suite found that, and a commit of its own corrects it. That reader takes 6 to 7 us per row, so it
is used only if it is still cheaper then. One list of 10,000 rows among a million is read faster
from the table: 12 ms instead of 60 to 68. Opening a database reads the rows of such a view to count
them, and a test that expected no reads was adapted.

Missing order, incompatible types and a tie
across the last pair also use the seed reader. The detached read remembers up to 1 MiB
of changes and drops its result when a synchronous refill overtakes it.

The model and nullable float test passed. A concurrent insert and checkpoint during the
detached scan, an aborted commit, creation replay and recovery replay passed. The native
function test selected by the broad filter passed after building fdb-udf-worker.

## P3. Checkpoints during index builds

P2 is `24d26c0`. Catalog images now include unpublished roots. The work queue can be
empty while the active cleaner still owns the tree. Leaves can be reused after each
synced batch. Only pending index reclamation tolerates leaves with another owner.
A logged split that could not be installed still prevents rotation.

All 17 existing build tests, 43 recovery and nine torn-page tests passed. Additional
checks passed for an incomplete split during a build and after cancellation, and for
reopening before and after checkpoints with reused leaves. The file magic changed.

## P4. Early sync of the log

P3 is `5357501`. The second thread uses `sync_up_to`, and not `sync_without_blocking` as first
planned. With the latter, `durable_lsn` stays behind and evictions sync again.

The first comparison was not fair. A round without early writeback left its pages to the next
round with it, which then wrote both. `bench_early_writeback` now syncs before it switches.
Four modes in turn, 24 rounds each, 10,000 rows per delta, one million rows, `pages=256`,
median milliseconds:

| Rows found through | Operation | Off | Pages only | Pages and log, `sync_without_blocking` | Pages and log, `sync_up_to` |
| --- | --- | --- | --- | --- | --- |
| Primary key | Update | 345 | 363 | 374 | 352 (+2 %) |
| Primary key | Delete | 213 | 236 | 251 | 213 (0 %) |
| Primary key | Insert | 326 | 340 | 362 | 307 (-6 %) |
| Index | Update | 451 | 478 | 440 | 404 (-10 %) |
| Index | Delete | 494 | 439 | 452 | 479 (-3 %) |
| Index | Insert | 173 | 172 | 154 | 162 (-6 %) |

Commits took 1.8 to 7.1 ms with and without the thread. So no operation is more than 10 % slower,
and the pool keeps its default size.

`failed_sync_tests`, which also has random power failures, and `idle_tests` passed. Two new unit
tests check that the thread only starts after evictions, that the log is durable after an early
sync, that the next one who writes gets `RecoveryRequired` after a failed one, and that a
checkpoint can replace the log during an early sync.

## P5. Fuzzing

All eight targets are in `fuzz/`. They have found three defects, all older than this branch:

1. **A panic:** an empty key of an index page could have a position outside of the page. Now every
   page of an index, and every internal page of a table, is checked once when it is read from a file
   or the log.
2. **`CREATE INDEX` never ended** on a table leaf whose upper bound was not after the row that was
   looked for. The bounds are checked now, there and in `VACUUM`. Every descent in a tree also
   checks that a page is below its parent, so damaged pages cannot lead around in circles.

3. **Numbers near the largest possible one,** such as an LSN in the meta page of a checkpoint, were
   accepted on opening. The next one overflowed: a panic in debug, and in release a new start at 0,
   after which recovery would ignore newer changes. LSNs, transactions, commit timestamps and rows
   above half of the range are refused now, before anything is written.

The inputs are in `tests/data/fuzz/`, and `fuzz_findings_tests` runs them.

| Target | Longest run | Result |
| --- | --- | --- |
| `sql`, `frame`, `catalog` | 60 minutes | no finding |
| `leaf`, `view` | about 50 minutes | no finding |
| `wal` | 46 minutes | no finding |
| `cdc` | about 30 minutes | no finding |
| `open` | 20 minutes | the third defect |

So five targets have not run for the full hour that the plan asks for, and `open` not again after its
fix. Its input passes now. Without the fix of FI-48, `wal` finds that defect again.

Differences from the plan:

- **`open`** reads and changes the database instead of calling `verify`, which is part of a program
  and not of the library.
- **The limit of 512 MiB** for one allocation is in the allocator of the targets.
- **Time limit:** an input fails after 60 s and is reported after 5 s. With 5 s as the limit, four
  runs ended when the disk of this virtual machine stalled. Alone, these inputs took 0 to 139 ms.
- Syncs do nothing in these programs, because most of the time of `open` was spent with them.

## P6. Less log during index builds

Entries come sorted, so all for one leaf are added at once and get one record,
`IndexInsertMany`. If they do not fit, `index_insert_sorted` splits as many neighbouring leaves as
one call may change (16 pages), and logs all of them as one `IndexTreeSplit`. Before, each page was
logged again for every split.

`live-view-bench index`, three rounds before and after in turn, medians:

| Rows | Keys | Log before, MiB | Log after, MiB | Build before, s | Build after, s | Longest commit before, ms | Longest commit after, ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 million | Random | 526 | 166 | 8.3 | 2.8 | 27 | 18 |
| 3 million | Ascending | 414 | 87 | 5.5 | 1.2 | 20 | 5 |
| 4 million | Random | 799 | 263 | 11.2 | 4.0 | 20 | 19 |
| 4 million | Ascending | 553 | 116 | 14.0 | 1.6 | 146 | 10 |

- **Goal reached:** at most 290 MiB for three million random keys were allowed.
- **Stalls of the disk:** the disk of this virtual machine is much slower now and then. That hit three
  of the twelve builds before (14 to 29 s, longest commits 146 to 624 ms) and two of the twelve after
  (13 and 24 s, 543 and 457 ms), with the same processor time as the others. The medians for four
  million ascending keys before are from such a build; the one without a stall took 7.6 s. How long
  commits wait on a slow disk has not become better or worse as far as this shows.

Differences from the plan:

- The room in the log and in the pool is reserved inside of the insert functions, for the pages that
  a call really changes, and not for a whole portion before it.
- No new file magic. `PAXDB004` is from this branch and was never released.

Tests: the same leaves as with single entries, for random and ascending keys of several lengths. A
torn leaf with many new entries is repaired. Crashes at random steps of two builds with checkpoints
lose no page. Counts and the order of keys in the record are checked.

## P7. A real file system that fails

FI-50 was excluded at first and added later. `device-tests/` runs as a user and starts only
`modprobe`, `losetup`, `dmsetup`, `mount` and `umount` as root. The kernel modules `dm-log-writes`
and `dm-flakey` stay loaded until the next start of the computer.

| Kind | Runs | Result |
| --- | --- | --- |
| `power`, all with a journal | 100 | passed |
| `power`, every third without a journal | 100 | passed, 3 moments in 2 runs were skipped |
| `full` | 100 | passed after the fix below |
| `errors` | 100 | passed |
| With the final fix: `full`, `power`, `errors` | 100, 30, 30 | passed |

**A defect that it found:** new pages got lost on a full disk. A chain for a long value, or the root
of a new table or index, could fail after its pages were taken. Giving a page back means to write to
it, and a real file system refuses that too if nothing was written there before. No data was lost,
but `pax-inspect verify` reported a corrupt page, and nothing used it again. The defect is older than
this branch. Now such pages are remembered and used first, a checkpoint puts them on the free list,
and until then it names them in the log. Recovery also finds those that were taken after the last
checkpoint and never written completely.

`full_disk_tests.rs` had missed it, because it let every write succeed that did not make a file
longer. It now refuses to write into holes and runs `pax-inspect verify`. Without the fix, 2 of 60
seeds fail with the same message, one of them among the 24 that always run.

**Not a defect, but documented now:** if the log has filled the disk, `Database::open` can fail until
there is room, because it writes the pages that only the log has.

**The tool finds both deliberate mistakes,** in 21 runs each:

| Removed | Runs that failed |
| --- | --- |
| Sync of the directory after a new `wal.log` | 7 of 7 without a journal, 0 of 14 with one |
| `disk.sync()` before a new log | 15 of 21 |

ext4 has one journal for all files. So the first sync of the new log also saves its name, and the
missing sync cannot matter there. This is why every third run has no journal.

Without a journal, ext4 itself can lose a whole file: a sync of one file also writes the inodes next to
its own, and these can refer to a list of blocks that is not on the disk yet. One run failed because
of that. The tool now recognizes such moments by what `e2fsck` reports, and skips them.

These runs were before the last fix of P5, which only refuses impossible numbers on opening.

Two runs were killed with `kill -9` while devices were mounted. `clean` removed all mounts, mapped
devices, loop devices and files, and left other running programs alone.

Differences from the plan: `mkfs.ext4` needs no root, and `chown` is not used at all.
