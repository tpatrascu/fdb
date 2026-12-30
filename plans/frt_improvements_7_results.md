# FRT Improvements 7 Results

What came out of the [plan](frt_improvements_7_plan.md) for the [spec](../specs/frt_improvements_7.md).

All numbers are from one computer with 16 threads, 44 GiB of memory and an ext4 file system on a virtual disk (`vda` in QEMU). They were measured with a release build without link-time optimization, before and after each change alike. A sync of the disk alone takes 3.1 to 3.4 ms there, and 10 to 12.5 ms for the slowest percent.

## P0: Before any change

**`ingest-bench apply pages=256`**, ms to apply 10,000 rows, three runs:

| Index | Update | Delete | Insert |
| --- | --- | --- | --- |
| Primary key | 463, 455, 443 | 309, 318, 300 | 468, 481, 449 |
| Not unique | 578, 597, 614 | 574, 591, 571 | 196, 215, 204 |
| None | 529, 530, 512 | 299, 319, 293 | 62, 58, 58 |

**`live-view-bench index rows=10000000 rounds=3`**, while an app changes 50 rows per second:

| Work | Took ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits above 100 ms |
| --- | --- | --- | --- | --- | --- |
| `CREATE INDEX`, random keys | 68,631, 68,973, 68,949 | 6.24, 6.36, 6.34 | 18.79, 22.56, 28.90 | 344, 499, 450 | 13, 8, 4 |
| `CHECKPOINT` after it | 704, 689, 676 | 4.18, 3.74, 3.88 | 12.01, 4.21, 10.80 | 573, 573, 536 | 1, 1, 1 |

Each build evicted 1,188 MiB of changed pages, and wrote 1,282 MiB to `data.pax`.

**`live-view-bench open rows=10000000`**, views of 100 rows, with 100,000 lists:

| Query | Median ms | p99 ms | KiB of memory |
| --- | --- | --- | --- |
| Total | 22.54 | 44.37 | 4 |
| `DISTINCT` | 19.73 | 38.40 | 3 |
| `LIMIT` | 18.85 | 37.54 | 11 |
| Join, filters repeated | 20.18 | 35.12 | 25 |
| Join | 223.97 | 240.23 | 9,096 |

| Another app | Views per second | Commits | Median commit ms | p99 commit ms |
| --- | --- | --- | --- | --- |
| Does nothing | 0 | 2,113 | 3.46 | 12.51 |
| Opens views | 37 | 934 | 9.98 | 32.12 |

## P1: Writeback of evicted pages (FI-41)

Once evictions have written 1 MiB to `data.pax`, a thread of the buffer pool tells the disk to begin with it. `write_before_checkpoint` syncs `data.pax` before the checkpoint blocks commits.

**The checkpoint after building an index** is what this improves. The baseline was measured again next to it, because the speed of the disk changes over the day:

| | Took ms | Longest commit ms |
| --- | --- | --- |
| Before | 715, 734, 627 | 602, 617, 512 |
| After | 125, 137, 146 | 9, 10, 18 |

**The build itself** takes the same time, but it does not reach the target of no commit above 100 ms in three runs:

| | Took ms | Longest commit ms | Commits above 100 ms |
| --- | --- | --- | --- |
| Before | 69,131, 73,313, 72,497 | 500, 281, 510 | 4, 23, 24 |
| After | 75,332, 72,898, 69,257 | 490, 300, 54 | 19, 23, 0 |

These commits come in one burst of 2 to 6 s per build. A trace of the disk shows that fdb is not what they wait for: at most 2 MiB were dirty, the disk wrote 10 MiB/s instead of 60, each of its writes took 75 to 180 ms, and a sync of 4 KiB in a file that has nothing to do with fdb took just as long. The rest of the build has no commit above 100 ms, except for single ones. Why the disk does this is not known. Discarding freed blocks was a guess, but deleting a file of 2 GiB does not cause it.

**`ingest-bench apply pages=256`**, ms for 10,000 rows, three runs alternating with the baseline:

| Index | Operation | Before | After | Change of the mean |
| --- | --- | --- | --- | --- |
| Primary key | Update | 459, 471, 461 | 482, 499, 489 | +6 % |
| Primary key | Delete | 311, 307, 305 | 365, 372, 375 | **+20 %** |
| Primary key | Insert | 450, 478, 471 | 480, 458, 470 | +1 % |
| Not unique | Update | 611, 621, 587 | 666, 668, 669 | +10 % |
| Not unique | Delete | 604, 594, 580 | 589, 598, 565 | −1 % |
| Not unique | Insert | 200, 209, 205 | 216, 223, 209 | +6 % |
| None | Update | 536, 548, 514 | 621, 583, 592 | **+12 %** |
| None | Delete | 298, 294, 310 | 298, 319, 317 | +4 % |
| None | Insert | 61, 68, 61 | 61, 64, 60 | −3 % |

Two of nine are clearly over the limit of 10 %. The pool holds 8 MiB there, for a table of a million rows, so the same pages are evicted again and again, and a page that is on its way to the disk can only be changed after that. What was tried:

| Way | Slower than before |
| --- | --- |
| One call per page, as planned | 20 to 29 % for updates and deletes |
| One call per MiB, on the thread that evicts | 12 to 19 % |
| The same on a thread of its own | 6 to 20 %, the table above |
| 4 to 32 MiB at once | More than with 1 MiB |
| Less than 1 MiB at once | No clear difference |

**Different from the plan:** no sorted runs of pages. One call for the whole file only finds the pages that were written, and the kernel sorts them. Since a thread does it, its error reaches the next one who writes or syncs, as `PriorSyncFailure`.

## P2: Views in memory without a disk sync (FI-42)

What an in-memory view makes commits record is only remembered in memory, so creating or dropping one writes no manifest and syncs nothing. A test counts the syncs and compares the bytes of the manifest.

**`live-view-bench open rows=10000000`**, 1,000 views each. Both targets are met: p99 below 20 ms, and the other app does not notice the views.

| Query | Median ms, before | After | p99 ms, before | After |
| --- | --- | --- | --- | --- |
| Total | 22.54 | 2.16 | 44.37 | 3.02 |
| `DISTINCT` | 19.73 | 2.08 | 38.40 | 2.89 |
| `LIMIT` | 18.85 | 2.20 | 37.54 | 2.80 |
| Join, filters repeated | 20.18 | 2.73 | 35.12 | 3.86 |

| Another app | Views per second, before | After | Median commit ms, before | After | p99 commit ms, before | After |
| --- | --- | --- | --- | --- | --- | --- |
| Does nothing | 0 | 0 | 3.46 | 3.51 | 12.51 | 48.43 |
| Opens views | 37 | 147 | 9.98 | 3.58 | 32.12 | 13.23 |

An earlier run with the same code for this gave p99 12.94 without and 12.67 with the app that opens views, so the 48.43 is the disk.

## P3: Filters from join keys (FI-43)

**`live-view-bench open rows=10000000`**, the join whose filters are not repeated for the second table:

| | Median ms | p99 ms | KiB of memory |
| --- | --- | --- | --- |
| Before | 223.97 | 240.23 | 9,096 |
| After | 2.60 | 3.53 | 25 |

**Plans of queries:** a temporary comparison of all plans in eight test suites with SQL, with and without the new phase. 31,142 were the same. In 43 there was an additional filter, and in 13 of these an index then finds the rows that a scan of the table had to find before. No plan has lost an `IndexNestedLoopJoin`.

**Different from the plan:**

- It is a phase of its own after the order of joins was chosen, not a part of phase 2. The estimates for that order then never see the derived filters.
- **Stored views from an earlier build were refused.** The plan asked to check this. Their circuit has other filters, and opening the database ended with `ViewCheckpointCorrupt`. A saved view with another layout is now computed again from its tables, and `ViewRecoveryStats::reseeded_other_layout` counts it. This was checked with a database that the previous build had created.

**Compatibility:** the first open after this update computes stored views with such joins again.

**An older bug found by the random joins,** fixed in its own commit: the optimizer took `0.0` and `-0.0` for the same literal. `f >= -0.0 AND f >= 0.0` lost its second condition, and a view of `f IN (0.0, -0.0)` was filled without the rows that have `-0.0`.

## P4: Know whether more batches follow (FI-44)

`SqlBatchStream::look_ahead` computes the next batch if necessary, keeps it, and says whether there is one. Cancellation and rights are checked again when the kept batch is handed out. An index scan now also reports its end together with a full last batch.

**Time of index scans:** a query for 10 rows took 372 and 383 µs at the median in two rounds, and 385 and 369 without the change, so nothing that can be measured. `pax-bench`, which the plan names, has no index scans, so this used `fdb-sql`. The planner reads larger ranges with a scan of the table there. An index scan with more rows reads one key more for each full batch.

## P5: Checks

- `cargo fmt --check` and `cargo clippy` with and without `--all-targets` report nothing.
- The whole test suite in debug, and `concurrency_tests`, `recovery_tests` and `failed_sync_tests` in release, pass, except for one test. **`file_mode_tests::only_private_fs_creates_files` fails** because two tests in `src/udf/store.rs` create directories with `std::fs::create_dir_all`. That came with `47d5436`, before this plan, and is not changed here.
- Two more tests failed once while two suites and a build ran at the same time, both because of a time limit, and passed alone in every repetition: `udf::store::tests::refusal_at_function_id_limit_leaves_state_unchanged` and `no_view_reader_gets_a_row_after_its_right_was_revoked`.
- `rights-bench` and `view-cdc-bench`, once before and once after the changes, show nothing that has become slower. `SUM` over 50,000 rows looked slower at first. Repeated, it takes 0.62 to 1.07 ms with the changes and 0.76 to 1.05 ms without.

### FRT

FRT builds against the `main` branch of fdb, which does not have these commits yet. It was therefore built from copies, one with `main` and one with this branch and `look_ahead` instead of `Begun::second`. Nothing in its repository was changed.

**`store_times` with 10 million rows**, one run each:

| | Before | After |
| --- | --- | --- |
| Open a total, `DISTINCT` or `LIMIT` in fdb: median, p99 | 19.1 to 19.7 ms, 36.9 to 38.5 ms | 2.5 to 2.7 ms, 5.3 to 7.0 ms |
| The same through the store | 20.0 to 20.8 ms, 38.9 to 40.9 ms | 3.3 to 3.6 ms, 8.8 to 10.9 ms |
| Open a join with the list named once, in fdb | 211.5 ms, 253.8 ms | 2.6 ms, 6.5 ms |
| Memory of 20 such joins | 47.2 MB, then refused as `TooLarge` | 3.1 MB for each of 32 apps |
| Longest write during an index build and its checkpoint | 747 ms, refused with `Timeout` | 53 ms, none refused |

FRT's own test `a_filtered_scan_with_nothing_at_its_end_completes_without_allow` passes with `look_ahead`. All other tests of `frt-store`, `frt-sim`, `frt-sync` and `frt-broker` passed at least once. Several depend on time limits and fail now and then, also without these changes: the tests in `hostile` in 4 of 8 release runs before and 2 of 8 after.

**Still to do there,** once this is on `main`:

1. `cargo update fdb fdb-query`.
2. Decide what `Error::UdfFailed`, `InvalidFunction` and `UdfUnavailable` mean in `frt-sync/src/errors.rs` and `frt-store/src/answer.rs`. FRT does not compile without that, with the present `main` either. The copies treated them like `ViewNotIncremental`.
3. Replace `Begun::second` with `look_ahead`, and adapt `scans_do_not_announce_their_last_batch`.

## Measurements in full

The text above only gives the conclusions of these, or leaves them out. "Before" is without the changes of this plan.

**`live-view-bench index rows=10000000`, keys in the order of the rows,** one build per run, while an app changes 50 rows per second. The table in P1 only has random keys:

| Run | Took ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits above 100 ms | Checkpoint after it, ms | Longest commit during it, ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before, first run (P0) | 36078 | 6.59 | 18.79 | 81 | 0 | 353 | 245 |
| Before, next to P1 | 40580 | 6.80 | 18.06 | 3275 | 3 | 268 | 171 |
| After, 04:26 | 33734 | 5.80 | 10.60 | 167 | 1 | 96 | 11 |
| After, 05:11, the run in P1 | 42640 | 6.97 | 165.07 | 352 | 26 | 109 | 15 |
| After, 05:17, with a trace of the disk | 37206 | 6.83 | 18.14 | 198 | 1 | 108 | 14 |

One commit before the change took 3.3 s. No build after it had one like that, but one build is too few to say that the change is the reason: the bursts of the disk that P1 describes hit any run.

**Random keys, the runs after the change that are not in P1:**

| Run | Took ms | p99 commit ms | Longest commit ms | Commits above 100 ms | Checkpoint after it, ms | Longest commit during it, ms |
| --- | --- | --- | --- | --- | --- | --- |
| After, 04:26 | 72914 | 20.55 | 369 | 21 | 126 | 8 |
| After, 04:26 | 63615 | 25.35 | 369 | 23 | 126 | 12 |
| After, 04:26 | 59900 | 10.89 | 47 | 0 | 120 | 7 |
| After, 05:17, with a trace of the disk | 74009 | 18.98 | 623 | 16 | 135 | 8 |

**Writeback in smaller portions than 1 MiB,** `ingest-bench apply pages=256`, ms for 10,000 rows, two rounds. The file with the raw numbers has only a number for each way, most likely the size in KiB, and does not say what 0 stands for:

| Size | Primary key, update | Primary key, delete | Primary key, insert | Not unique, update | Not unique, delete | Not unique, insert | None, update | None, delete | None, insert |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 505, 579 | 366, 431 | 469, 551 | 698, 816 | 610, 625 | 215, 249 | 668, 676 | 300, 310 | 63, 67 |
| 128 | 547, 558 | 423, 420 | 549, 557 | 740, 740 | 586, 599 | 227, 235 | 660, 667 | 307, 302 | 62, 63 |
| 256 | 553, 556 | 424, 428 | 552, 555 | 728, 738 | 605, 602 | 221, 244 | 679, 675 | 319, 317 | 62, 65 |
| 512 | 572, 564 | 437, 422 | 566, 573 | 774, 732 | 593, 603 | 233, 230 | 666, 696 | 328, 341 | 67, 64 |
| 1024 | 578, 599 | 430, 432 | 594, 594 | 757, 780 | 599, 583 | 224, 229 | 699, 725 | 310, 314 | 60, 63 |

**`rights-bench`,** before / after, one run each:

Calls on 100000 rows including the commit, median µs of 31 rounds:

| call | host | host, view with the condition | user | user with a condition |
| --- | --- | --- | --- | --- |
| `SELECT` by primary key, prepared | 19.4 / 19.6 | 30.8 | 21.8 / 21.7 | 33.3 / 34.3 |
| `get_by_key` by primary key | 8.2 / 7.3 | - | 8.6 / 8.2 | 10.9 / 9.4 |
| The same as text | 301.3 / 277.4 | 513.4 / 490.6 | 338.2 / 343.3 | 416.7 / 420.1 |
| Join of 100 rows by primary key, prepared | 1172.6 / 1107.4 | 1344.9 / 1263.6 | 1230.3 / 1088.6 | 1449.5 / 1378.7 |
| `SUM` over 50,000 rows, prepared | 783.2 / 897.2 | 913.3 / 938.4 | 872.3 / 973.2 | 854.6 / 952.9 |
| `UPDATE` by primary key, prepared | 84.7 / 91.8 | 87.7 / 95.7 | 88.1 / 91.6 | 98.5 / 102.0 |
| Z-set that updates one row (prebuilt Arrow) | 61.1 / 56.0 | 94.2 / 89.1 | 92.8 / 85.1 | 107.0 / 94.4 |
| Z-set that updates one row (Arrow build + apply) | 65.9 / 68.9 | 93.3 / 101.8 | 92.9 / 98.4 | 100.3 / 106.5 |
| Z-set rows that updates one row (`apply_zset_rows`) | 59.0 / 56.7 | 88.0 / 82.1 | 81.6 / 79.8 | 94.6 / 91.8 |

A Z-set that updates one row, with a view that shows it, median µs of 31 rounds:

| view | host | host, view with the condition | user | user with a condition |
| --- | --- | --- | --- | --- |
| None | 73.1 / 64.8 | 102.1 / 99.9 | 93.8 / 95.8 | 111.1 / 105.9 |
| Of the host, `WHERE space = 1` | 207.5 / 202.2 | 239.4 / 226.7 | 227.0 / 224.0 | 243.4 / 230.7 |
| Of a user whose right has the condition | 205.2 / 200.2 | 233.7 / 235.0 | 235.8 / 227.7 | 242.5 / 234.1 |
| Of the host, in memory, `WHERE space = 1` | 179.7 / 172.7 | 202.3 / 203.4 | 201.6 / 192.9 | 214.5 / 207.0 |
| Of a user whose right has the condition, in memory | 159.3 / 167.7 | 195.9 / 204.1 | 191.4 / 194.5 | 207.0 / 203.8 |

Reading 5000 commits of one row from a slot, median µs per commit of 31 rounds:

| source | µs |
| --- | --- |
| Host | 19.02 / 18.33 |
| Host, `space = 1` | 23.09 / 22.39 |
| User | 35.29 / 36.27 |
| User with a condition | 37.57 / 38.43 |

Many users, each with a right to 20 tables, median ms of 31 rounds:

| users | rights | all rights at once | open | one `GRANT` | the same with a materialized view of each user | `SELECT` by primary key, prepared | the same as text |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 20 | 8.2 / 9.7 | 46.5 / 45.6 | 4.01 / 3.33 | 3.34 / 3.05 | 0.0211 / 0.0194 | 0.3606 / 0.3463 |
| 10 | 200 | 22.7 / 15.4 | 50.5 / 55.9 | 3.51 / 3.97 | 3.46 / 3.39 | 0.0209 / 0.0230 | 0.3487 / 0.4336 |
| 100 | 2000 | 70.0 / 71.9 | 88.8 / 85.9 | 6.15 | 6.32 / 6.44 | 0.0198 / 0.0187 | 0.3151 / 0.3191 |

**`view-cdc-bench`,** before / after, one run each:

1000 commits, sync_on_commit = true, median of 3 rounds:

| mode | slots | commits/s | p50 µs | p99 µs | applied after ms | WAL syncs |
| --- | --- | --- | --- | --- | --- | --- |
| sync | 0 | 194 / 232 | 3992 / 4016 | 13653 / 7405 | 0.0 | 1000 |
| sync | 1 | 131 / 125 | 6191 / 6524 | 17686 / 19099 | 0.0 | 1000 |
| sync | 4 | 129 / 126 | 6268 / 6215 | 19704 / 20978 | 0.0 | 1000 |
| async | 0 | 236 / 230 | 3185 / 3242 | 11227 / 11372 | 0.6 / 0.8 | 1000 |
| async | 1 | 133 / 131 | 6108 / 6299 | 18463 / 19577 | 1.3 / 1.0 | 1000 |
| async | 4 | 127 / 155 | 6249 / 5899 | 19621 / 11987 | 0.6 / 1.2 | 1000 |

10000 commits, sync_on_commit = false, median of 3 rounds:

| mode | slots | commits/s | p50 µs | p99 µs | applied after ms | WAL syncs |
| --- | --- | --- | --- | --- | --- | --- |
| sync | 0 | 1263 / 1414 | 697 / 623 | 1966 / 1748 | 0.0 | 1 |
| sync | 1 | 784 / 931 | 792 / 709 | 8755 / 5748 | 0.0 | 639 / 686 |
| sync | 4 | 701 / 852 | 801 / 749 | 10915 / 6993 | 0.0 | 677 / 720 |
| async | 0 | 32819 / 36519 | 15 / 12 | 40 / 39 | 206.8 / 203.8 | 1 |
| async | 1 | 17454 / 19936 | 17 | 65 / 66 | 8661.1 / 7458.4 | 24 / 26 |
| async | 4 | 16791 / 17196 | 17 / 18 | 77 / 72 | 9907.7 / 7631.6 | 24 / 28 |

One commit whose output exceeds the memory budget:

| mode | budget MiB | rows out | MiB spilled | commit s | durable after s | read s |
| --- | --- | --- | --- | --- | --- | --- |
| Sync | 16 | 1500000 | 3101 | 11.70 / 10.52 | 23.81 / 21.37 | 2.54 / 2.28 |
| Async | 16 | 1500000 | 3101 | 0.01 | 23.36 / 21.48 | 2.50 / 2.35 |

In-memory views, 10000 commits, median of 3 rounds:

| view | rows | storage | mode | commits/s | p50 µs | p99 µs | max ms | applied after ms | state MiB | peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sums | 1000 | no view |  | 11046 / 12697 | 8.9 / 7.3 | 38.6 / 29.8 | 2.9 / 0.2 | 0.0 | 0.0 | 0.0 |
| sums | 1000 | durable | sync | 569 / 661 | 1587.7 / 1382.5 | 3683.8 / 3067.4 | 22.2 / 11.2 | 0.0 | 0.0 | 0.0 |
| sums | 1000 | durable | async | 8167 / 9372 | 31.1 / 26.4 | 73.8 / 61.4 | 17.3 / 9.9 | 1220.4 / 976.7 | 0.0 | 0.0 |
| sums | 1000 | in memory | sync | 2815 / 3213 | 236.4 / 210.6 | 555.6 / 412.2 | 6.0 / 0.7 | 0.0 | 0.3 | 0.7 |
| sums | 1000 | in memory | async | 8397 / 9261 | 30.9 / 27.9 | 73.8 / 61.0 | 14.6 / 9.7 | 2.4 / 0.8 | 0.4 / 0.3 | 1.2 |
| many sums | 100000 | no view |  | 9265 / 9960 | 9.9 / 10.1 | 47.5 / 43.8 | 0.2 / 0.7 | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | durable | sync | 277 / 338 | 3294.5 / 2719.6 | 5840.9 / 4757.8 | 170.3 / 141.1 | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | durable | async | 6581 / 7540 | 35.1 / 31.1 | 94.2 / 84.0 | 21.5 / 10.1 | 3572.5 / 3095.8 | 0.0 | 0.0 |
| many sums | 100000 | in memory | sync | 2054 / 2514 | 323.0 / 263.9 | 833.6 / 636.3 | 23.8 / 23.4 | 0.0 | 25.3 | 63.5 |
| many sums | 100000 | in memory | async | 6717 / 7767 | 33.1 / 29.3 | 141.4 / 74.6 | 14.2 / 12.1 | 275.3 / 218.0 | 34.9 | 65.9 |
| copy | 100000 | no view |  | 8956 / 10327 | 11.1 / 9.9 | 50.9 / 44.2 | 0.2 / 0.5 | 0.0 | 0.0 | 0.0 |
| copy | 100000 | durable | sync | 3342 / 4077 | 79.1 / 65.9 | 1185.5 / 1040.8 | 88.7 / 61.1 | 0.0 | 0.0 | 0.0 |
| copy | 100000 | durable | async | 7033 / 7424 | 34.4 / 31.6 | 87.1 / 79.7 | 20.6 / 13.0 | 2.2 / 0.1 | 0.0 | 0.0 |
| copy | 100000 | in memory | sync | 4954 / 5438 | 60.6 / 58.6 | 322.4 / 264.7 | 18.0 / 13.5 | 0.0 | 6.1 | 17.7 |
| copy | 100000 | in memory | async | 6584 / 7438 | 35.4 / 31.7 | 99.6 / 76.8 | 11.9 / 9.2 | 4.1 / 5.2 | 6.1 | 17.7 |

The smallest `limit_bytes` that is enough for a view in memory did not change: 1 MiB for `sums` with 1,000 rows, 64 for `many sums` and 16 for `copy` with 100,000. `many sums` is evicted with 48 MiB and not created with less.

**`store_times` of FRT,** as it was printed. `frt` is with the changes, `frt0` before them. Loading: 10000000 rows, 3020 MB, in 244.5s.

```text
== frt live
disk alone: 3.22ms, 95 %: 8.47ms, 99 %: 12.18ms, longest: 19.78ms (200)
open a total: create 2.55ms, 95 %: 3.38ms, 99 %: 5.91ms, longest: 15.38ms (500)
  read its rows: 19.93µs, 95 %: 31.08µs, 99 %: 40.73µs, longest: 43.32µs (500)
open a join: create 2.56ms, 95 %: 4.25ms, 99 %: 6.48ms, longest: 10.16ms (500)
  read its rows: 20.26µs, 95 %: 33.79µs, 99 %: 49.09µs, longest: 102.62µs (500)
open a DISTINCT: create 2.72ms, 95 %: 3.91ms, 99 %: 7.02ms, longest: 9.64ms (500)
  read its rows: 21.89µs, 95 %: 56.90µs, 99 %: 82.44µs, longest: 206.85µs (500)
open a LIMIT: create 2.47ms, 95 %: 3.45ms, 99 %: 5.31ms, longest: 6.98ms (500)
  read its rows: 22.29µs, 95 %: 35.50µs, 99 %: 46.73µs, longest: 59.74µs (500)
open a join that names the list twice: create 2.67ms, 95 %: 4.03ms, 99 %: 7.99ms, longest: 11.19ms (500)
  read its rows: 22.54µs, 95 %: 37.50µs, 99 %: 90.70µs, longest: 121.58µs (500)
open a total through the store: 3.29ms, 95 %: 7.98ms, 99 %: 10.94ms, longest: 14.29ms (500)
open a join through the store: 4.28ms, 95 %: 8.90ms, 99 %: 10.83ms, longest: 19.55ms (500)
open a DISTINCT through the store: 3.44ms, 95 %: 7.85ms, 99 %: 10.45ms, longest: 13.61ms (500)
open a LIMIT through the store: 3.59ms, 95 %: 7.20ms, 99 %: 8.79ms, longest: 13.69ms (500)
open a join that names the list twice through the store: 4.00ms, 95 %: 8.81ms, 99 %: 11.23ms, longest: 22.52ms (500)
open a list through the store: 3.70ms, 95 %: 7.51ms, 99 %: 10.52ms, longest: 13.60ms (500)
1 apps, visible: true: 20 views, all 3.1 MB, the largest app 3.1 MB, 0 given up. The process has 311 and then 313 MB
1 apps, visible: false: 20 views, all 3.1 MB, the largest app 3.1 MB, 0 given up. The process has 313 and then 314 MB
16 apps, visible: true: 320 views, all 48.9 MB, the largest app 3.1 MB, 0 given up. The process has 314 and then 321 MB
16 apps, visible: false: 320 views, all 48.9 MB, the largest app 3.1 MB, 0 given up. The process has 321 and then 322 MB
32 apps, visible: false: 640 views, all 97.8 MB, the largest app 3.1 MB, 0 given up. The process has 322 and then 344 MB
20 joins with all lists each: 32 apps, all 103.7 MB, the largest app 3.1 MB, then: nothing
== frt index
disk alone: 3.18ms, 95 %: 9.96ms, 99 %: 16.58ms, longest: 18.96ms (200)
before, writes: 5.80ms, 95 %: 13.33ms, 99 %: 16.22ms, longest: 18.98ms (987)
create an index: 66.5s, writes: 8.44ms, 95 %: 16.19ms, 99 %: 20.51ms, longest: 53.32ms (3265)
until the next checkpoint (1): 204.6ms, writes: 5.39ms, 95 %: 17.31ms, 99 %: 17.31ms, longest: 17.31ms (10)
afterwards, writes: 5.92ms, 95 %: 14.17ms, 99 %: 141.74ms, longest: 153.23ms (919)
  3030 MB before, at most 2491 MB in the log, 5894 MB in all files
  slow at 20.1ms, Instant { tv_sec: 77981, tv_nsec: 256935866 }: 280.9ms, {"commits": 276.7ms, "committed": 280.9ms, "writes": 276.3ms}
drop it: 306.3ms, writes: 280.93ms, 95 %: 280.93ms, 99 %: 280.93ms, longest: 280.93ms (2)
  Housekept { indexes_created: 1, indexes_dropped: 1, vacuums: 0, checkpoints: 1, last_error: None }
== frt0 live
disk alone: 3.16ms, 95 %: 8.31ms, 99 %: 12.84ms, longest: 13.65ms (200)
open a total: create 19.12ms, 95 %: 32.72ms, 99 %: 37.75ms, longest: 44.28ms (500)
  read its rows: 62.32µs, 95 %: 91.10µs, 99 %: 135.45µs, longest: 921.77µs (500)
open a join: create 211.53ms, 95 %: 236.95ms, 99 %: 253.78ms, longest: 269.07ms (500)
  read its rows: 70.29µs, 95 %: 96.93µs, 99 %: 114.72µs, longest: 154.36µs (500)
open a DISTINCT: create 19.25ms, 95 %: 31.77ms, 99 %: 36.88ms, longest: 39.33ms (500)
  read its rows: 66.80µs, 95 %: 97.02µs, 99 %: 146.99µs, longest: 3.08ms (500)
open a LIMIT: create 19.71ms, 95 %: 33.83ms, 99 %: 38.54ms, longest: 44.54ms (500)
  read its rows: 78.01µs, 95 %: 108.19µs, 99 %: 131.60µs, longest: 219.61µs (500)
open a join that names the list twice: create 20.56ms, 95 %: 33.55ms, 99 %: 38.74ms, longest: 62.26ms (500)
  read its rows: 74.14µs, 95 %: 108.21µs, 99 %: 172.64µs, longest: 205.15µs (500)
open a total through the store: 20.03ms, 95 %: 35.43ms, 99 %: 40.87ms, longest: 58.30ms (500)
open a join through the store: 220.45ms, 95 %: 248.87ms, 99 %: 273.88ms, longest: 342.47ms (500)
open a DISTINCT through the store: 20.18ms, 95 %: 34.39ms, 99 %: 39.24ms, longest: 72.11ms (500)
open a LIMIT through the store: 20.77ms, 95 %: 34.28ms, 99 %: 38.92ms, longest: 43.18ms (500)
open a join that names the list twice through the store: 20.79ms, 95 %: 34.99ms, 99 %: 40.88ms, longest: 61.40ms (500)
open a list through the store: 20.00ms, 95 %: 33.61ms, 99 %: 38.43ms, longest: 40.54ms (500)
1 apps, visible: true: 20 views, all 3.1 MB, the largest app 3.1 MB, 0 given up. The process has 434 and then 435 MB
1 apps, visible: false: 20 views, all 3.1 MB, the largest app 3.1 MB, 0 given up. The process has 435 and then 435 MB
16 apps, visible: true: 320 views, all 48.9 MB, the largest app 3.1 MB, 0 given up. The process has 435 and then 442 MB
16 apps, visible: false: 320 views, all 48.9 MB, the largest app 3.1 MB, 0 given up. The process has 442 and then 443 MB
32 apps, visible: false: 640 views, all 97.8 MB, the largest app 3.1 MB, 0 given up. The process has 443 and then 451 MB
20 joins with all lists each: 0 apps, all 47.2 MB, the largest app 47.2 MB, then: the query has ended: TooLarge
== frt0 index
disk alone: 3.30ms, 95 %: 9.35ms, 99 %: 12.79ms, longest: 12.83ms (200)
before, writes: 5.68ms, 95 %: 13.22ms, 99 %: 16.11ms, longest: 19.47ms (984)
  slow at 37.3s, Instant { tv_sec: 78568, tv_nsec: 139768712 }: 514.0ms, {"commits": 2.4ms, "committed": 513.9ms, "writes": 1.5ms}
  slow at 66.8s, Instant { tv_sec: 78597, tv_nsec: 586030071 }: 747.1ms, {}
  refused at 67.5s, after 747.2ms: Rejected(Timeout)
create an index: 67.6s, writes: 8.48ms, 95 %: 16.76ms, 99 %: 22.03ms, longest: 747.12ms (3227)
until the next checkpoint (1): 140.6ms, writes: 4.85ms, 95 %: 13.51ms, 99 %: 13.51ms, longest: 13.51ms (7)
afterwards, writes: 6.75ms, 95 %: 16.64ms, 99 %: 21.44ms, longest: 28.46ms (985)
  3030 MB before, at most 2491 MB in the log, 5894 MB in all files
  slow at 2.2µs, Instant { tv_sec: 78618, tv_nsec: 502872366 }: 339.8ms, {"commits": 336.7ms, "committed": 339.7ms, "writes": 336.3ms}
drop it: 353.5ms, writes: 339.78ms, 95 %: 339.78ms, 99 %: 339.78ms, longest: 339.78ms (1)
  Housekept { indexes_created: 1, indexes_dropped: 1, vacuums: 0, checkpoints: 1, last_error: None }
```

## Seen, but not part of this plan

- For 2 to 6 s at a time, the virtual disk of this computer needs 0.1 to 0.5 s for each sync, see [P1](#p1-writeback-of-evicted-pages-fi-41). This may also be the pause of 0.25 to 0.34 s in section 3 of the spec: after the index build, one write in FRT still took 0.28 s.
