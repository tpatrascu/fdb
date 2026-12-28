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

## Seen, but not part of this plan

- For 2 to 6 s at a time, the virtual disk of this computer needs 0.1 to 0.5 s for each sync, see [P1](#p1-writeback-of-evicted-pages-fi-41). This may also be the pause of 0.25 to 0.34 s in section 3 of the spec: after the index build, one write in FRT still took 0.28 s.
