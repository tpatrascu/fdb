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

So five targets had not run for the full hour that the plan asks for, and `open` not again after its
fix. *They have since then, and found two more defects, [see below](#afterwards-a-full-hour-of-fuzzing).* Its input passes now. Without the fix of FI-48, `wal` finds that defect again.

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

## P8. Documentation and verification

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt`, both runs of `cargo clippy` with `-D warnings` | clean |
| `cargo test --locked --all-targets`, in parallel parts | 94 programs, 2,105 passed, 0 failed, 14 ignored |
| In release: `concurrency_tests`, `recovery_tests`, `failed_sync_tests` | passed, except for the test described below. Before the third fix of P5 |
| `limit_views_equal_their_queries_after_every_commit` in release, 1,000 seeds | passed |

The first full run, before the last commits, found four problems that the tests of single phases had not:

- **`LIMIT` views did not use indexes any more,** see P2.
- **`src/fuzz.rs` created a file without `private_fs`,** so others could have read it.
- **`a_clean_restore_decodes_no_saved_rows`** expected no reads at all, see P2.
- **`benchmarks_do_not_start_in_memory`:** since P0, `ingest-bench` needs more room than `/dev/shm` has
  here, and that was its reason to refuse. Now the type of the file system comes first.

Clippy also found one leftover of P2 and two older ones, which are fixed.

**Known, not changed:** if the computer is very busy, `Database::open` right after closing can fail with
`WouldBlock`, when another thread starts processes all the time. A new process holds the lock of the
database for a moment, and the retries end after 500 ms. In the release run of `recovery_tests`, one
test failed like that next to one that does just this. Together they failed in 1 of 60 more runs, and
the first alone in none of 85. Eight more runs of the whole suite passed. Both tests and the limit are
older than this branch.

### Benchmarks

Binaries from before P1 and after P6, in turns, three rounds, medians. Four instead of ten million
rows, because the guard of the benchmarks refuses more. A sync of the disk alone took 1.1 to 1.3 ms.
The correction of P2 and the changes of P7 to how pages are given back came later. The first table was
measured again with them for one million rows and has not changed.

| `LIMIT 20` view in memory | Rows | Before | After |
| --- | --- | --- | --- |
| Whole table: create | 1 million | refused after 1.2 s | 20 ms, the query alone takes 21 |
| Whole table: create | 4 million | refused after 5.4 s | 101 ms, the query alone takes 93 |
| One list: create | 1 million | 67 ms | 12 ms |
| One list: create | 4 million | 431 ms | 64 ms |
| Memory of a view | 4 million | 3.4 MiB for one list | 97 KiB |

| Commits next to a `LIMIT` view, median ms | Before | After |
| --- | --- | --- |
| `LIMIT 10`, change outside / inside | 0.038 / 0.112 | 0.030 / 0.113 |
| `LIMIT 100`, change outside / inside | 0.031 / 0.320 | 0.027 / 0.166 |
| `LIMIT 1000`, change outside / inside | 0.033 / 0.857 | 0.027 / 0.685 |
| Delete the first row, 5,000 times | 0.013 | 0.131 |

- **Goals reached:** a view over the whole table takes at most twice as long to create as its query,
  one list takes less than 40 ms with a million rows, and today's cases are not slower.
- **Deleting the first row again and again is slower.** The view no longer has all rows, so it reads
  the table again after every 550 deletions or so. All nine refills came after a commit and none
  within one. The commit that starts one waits for it: 17 to 42 ms with one million rows, 102 to
  114 ms with four. Others go on, but one commit of a second app took 7 to 12 ms in three of six runs.
- **A commit that deletes 5,000 rows of the window** reads the table itself. With one million rows,
  it took 48 to 72 ms instead of 26 to 30. With four, the view was evicted, as the plan expected.

Index builds are in P6. The longest commit next to a build did not get worse (FI-47).

`ingest-bench apply pages=256`, one run, 10,000 rows: with early writeback, no operation takes more
than 10 % longer than without it. The largest differences are +10 % and +9 %, for deletions.

`view-cdc-bench` and `rights-bench` ran once without errors.

**Checkpoints during a build** (P3), four million rows and `log=64`: the log never had more than 64 MiB.
Cancelling a build of two million rows ended within 11 ms, before within 26.

### Left for later

- **Long commits next to checkpoints:** in one run with `log=64`, the longest commit during a build with
  random keys took 197 ms, and the plan allows 100. It was not compared with the disk alone, which
  stalls now and then here, so the cause is open. *Compared since then, see below.*
- **Fuzzing:** the missing hours, see P5. *Done since then, [see below](#afterwards-a-full-hour-of-fuzzing).*
- **FRT:** update it after the merge to `main`, run its tests, and check a live query with `LIMIT 20`
  over 10 million rows.

## Afterwards: ten million rows

Measured on 2027-01-01 on another computer, whose memory is large enough for the guard of the
benchmarks. A sync of the disk alone takes 2.6 to 3.3 ms there, so the times cannot be compared with
those above.

**Index builds,** `live-view-bench index rows=10000000 log=256`, six runs:

| | Keys at random | Keys in the order of the rows |
| --- | --- | --- |
| Build | 17.6 to 20.2 s | 6.1 to 6.6 s |
| Largest log | 256 MiB | 256 MiB |
| Commits meanwhile, median | 4.1 to 6.7 ms | 5.1 to 5.9 ms |
| 99 % of them | 25 to 31 ms | 21 to 28 ms |
| Longest | 40 to 60 ms, twice 139 and 154 | 36 to 62 ms |

- **The two long commits:** the benchmark can now sync a file of its own next to the build (`disk`). When
  a commit took 154 ms, this sync took 139 ms. So the disk stalled. The commit of 139 ms was in a run
  without this comparison.
- **Without checkpoints,** the log has 912 MiB with random keys and 292 in the order of the rows. The
  version before P6 needs 1,952 and 1,383 on this computer. It also takes 49 and 30 s for the builds
  instead of 19 and 6.

**An abandoned index held up commits.** `cancel` now also measures commits while a checkpoint frees the
pages of a cancelled build, 250 to 270 MiB:

| Longest commit | Before | After |
| --- | --- | --- |
| Nothing else happens | 7 to 11 ms | 7 to 8 ms |
| A checkpoint frees the index | **250 to 540 ms** | 29 to 44 ms |
| How long that checkpoint takes | 1.4 to 1.6 s | 1.7 to 1.9 s |

Giving back a page writes all of it. The pages collected in the cache of the operating system, and the
next sync of any file waited for all of them, also that of a commit. Now the disk writes each batch of
64 pages before the next one, while no lock is held.

**Views with `LIMIT 20`** over the whole table need 97 KiB with ten million rows. Creating one takes
163 ms, and 19 ms with one million. The query alone now takes only 0.5 ms with both, because it reads the
first rows in the order of an index (PL-6). Creating a view still reads the whole table. That is open.

**Fuzzing:** `fuzz/run.sh` had not built since `fdb-query` uses `hashbrown`, because `fuzz/Cargo.lock`
was too old. The results are in the next section.

## Afterwards: a full hour of fuzzing

On 2027-01-01, all eight targets ran at the same time, each for 60 minutes with one process:

| Target | Inputs | Result |
| --- | --- | --- |
| `wal` | 34.2 million | no finding |
| `catalog` | 29.2 million | no finding |
| `view` | 12.5 million | no finding |
| `cdc` | 12.2 million | no finding |
| `frame` | 12.2 million | no finding |
| `sql` | 10.9 million | no finding |
| `leaf` | 8.0 million | no finding |
| `open` | 39,000 | stopped after 46 minutes by a fault of the target |

**The fault of the target:** libFuzzer sends itself a timer signal. Once, the signal interrupted the copy
of the small database, and the target took that for a failure. Now it copies again. With the signal all
the time, the old target failed in three of three runs, and the new one in none of four.

**`open` is slow,** because every input opens a database. So it ran again with eight processes that share
what they learn. That found two defects, both only on a page that is damaged but has the right checksum:

1. **A panic in `VACUUM`:** it copied long values from where the page says they are, without checking that
   this is in the page. Splitting a leaf did the same. Reading already had the check, and now all of them
   share it.
2. **Up to 4 GiB of memory at once:** reading a value on overflow pages first reserved the length that the
   leaf states. Now it reserves memory as the pages arrive. It also ends when a page repeats, and not only
   after a million pages.

| Run of `open` with eight processes | Inputs | Result |
| --- | --- | --- |
| 12 minutes | about 74,000 | the first defect |
| 15 minutes, with its fix | about 58,000 | the second defect, three times |
| 20 minutes, with both fixes | 99,800 | no finding |

The last run is 160 minutes of one process. `leaf` also ran again with both fixes, with four processes
for 15 minutes: 5.4 million inputs, no finding. The other six ran before the fixes, which only add checks.
