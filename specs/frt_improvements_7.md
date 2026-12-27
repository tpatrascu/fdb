# Improvements for FRT, part 7: what remained after measuring with ten million rows

**Status:** proposed on 2026-12-28. The numbers continue those of [part 6](frt_improvements_6.md).
**Based on:** fdb `77c7afb` and FRT `696e751`, measured for [FDB2 J](../../frt/plans/improvements_for_fdb2_results.md#j--verification-and-measurements), plus experiments with changed copies of both. Nothing in this repository has been changed for them.

FRT now uses all of part 6. Two of its targets are missed because of fdb, and one workaround has to stay. This part has the causes and a proposal for each.

## 1. Summary

| # | Improvement | Category | What FRT measured | Where in code |
| --- | --- | --- | --- | --- |
| [FI-41](#fi-41-start-writeback-for-evicted-pages) | Start writeback for evicted pages | Reliability, Performance | After an index build, commits wait 0.7 s and a batch is refused. **With two more lines: 0.05 s** | [buffer_pool.rs](../src/storage/buffer_pool.rs), [checkpoint.rs](../src/db/checkpoint.rs) |
| [FI-42](#fi-42-open-in-memory-views-without-a-disk-sync) | Open in-memory views without a disk sync | Performance, Security | Opening takes 17 ms, about 1 ms of it for work. No commit is possible during most of it | [cdc/log.rs](../src/cdc/log.rs), [db/views.rs](../src/db/views.rs) |
| [FI-43](#fi-43-derive-filters-through-join-keys) | Derive filters through join keys | Performance | A join opens in 170 ms instead of 17, and keeps a whole table in memory | [opt/rewrite.rs](../crates/fdb-query/src/sql/opt/rewrite.rs) |
| [FI-44](#fi-44-announce-the-end-of-filtered-scans) | Announce the end of filtered scans | Performance | FRT still computes one batch ahead | [exec/storage/scan.rs](../src/exec/storage/scan.rs), [executor.rs](../src/sql/executor.rs) |

**Recommended order:** as listed. FI-41 is small and tried out. FI-42 matters most for [store S2](../../frt/plans/store_s2_plan.md), since every live query needs it. FI-43 can be avoided by apps that know about it, and FI-44 only removes a workaround.

All numbers are from one computer with 16 threads, a disk whose sync takes 3.2 ms (median), and 10 million tasks unless stated otherwise.

---

## 2. Proposals

### FI-41: Start writeback for evicted pages

**Problem.** FI-37 paces the pages that `BufferPool::flush_dirty_paced` writes. But an index on 10 million rows does not fit into the buffer pool, so many of its pages are written by `flush_victim` when they are evicted. That only calls `write_page`, so they collect in the cache of the operating system. **The next sync of any file pays for all of them.** That is in two places:

1. **The checkpoint after the build.** `checkpoint_with_outcome` calls `flush_all` with `checkpoint_gate.write()` held, and that ends with `disk.sync()`. In a trace, this one `fdatasync` of `data.pax` took 4.3 s. No commit is possible meanwhile, and FRT refuses the batch that waits, because its 0.5 s are over.
2. **During the build,** always after about the same time, the log sync of a commit takes 0.3 to 0.5 s, once even 2.3 s.

The [benchmark of part 6](../plans/frt_improvements_6_results.md) did not show it: with 2 million rows, the longest commit took 20 ms.

**Tried out,** with one commit every 20 ms and an index on 10 million rows. Each line has the values of all its runs:

| Version | Runs | Commit during the build, p99 | Longest commit, build and checkpoint | Refused batches |
| --- | --- | --- | --- | --- |
| `77c7afb` | 3 | 45, 126, 22 ms | 0.66, 0.67, 0.78 s | 1 in each run |
| `disk.sync()` at the end of `write_before_checkpoint` | 2 | 23, 21 ms | 0.61, 2.3 s | None |
| The same, and `initiate_writeback(page_id, 1)` after the write in `flush_victim` | 2 | **14, 13 ms** | **0.05, 0.05 s** | **None** |

So **a sync before the gate is not enough.** Commits no longer wait for the gate, but their own log sync still waits for the disk. The build was not slower: 54 and 57 s, instead of 57 to 65 s.

**Proposal.**

- Start writeback for pages that `flush_victim` has written. One call per page was enough here. Collecting neighbouring pages into runs, like `flush_dirty_paced` does, would need fewer calls.
- End `write_before_checkpoint` with `disk.sync()`, so that pages from any source are on disk before `checkpoint_gate.write()`. The sync under the gate stays, because it is the one that counts. Whether the first point alone would do was not tried.
- Check the cost where pages are evicted and written again often, with `ingest-bench` and a buffer pool that is too small. The kernel can no longer combine such writes.

**Done when**

- with an index on 10 million rows and one commit every 20 ms, no commit takes longer than 100 ms, during the build and the checkpoint after it. The disk alone must be fast enough for that at the time;
- `live-view-bench` has a build that evicts most of its pages, and shows the longest commit;
- `ingest-bench` with a small buffer pool is at most 10 % slower;
- an error of `sync_file_range` after an eviction leads to `RecoveryRequired`, like one of `fdatasync`.

### FI-42: Open in-memory views without a disk sync

**Problem.** While a view reads its first rows, the CDC log records changes to its tables. So `cdc/manifest.current` is written two times for every in-memory view:

1. `note_recording_armed_at` adds the tables when the view begins to read.
2. `release_view`, called by `publish_in_memory_view`, removes them again once commits feed the view directly.

Each time, the file and its directory are synced. A trace of over a thousand views showed exactly these four syncs per view, 8.6 ms for each manifest. This has two effects:

- **Opening cannot be fast.** Medians for four kinds of queries, with 100 matching rows:

  | Where | Create the view |
  | --- | --- |
  | On the disk, 10 million rows with an index | 16.2 to 17.1 ms, p99 20.4 to 23.4 ms |
  | On the disk, 100,000 rows, without the join | 15.9 to 16.5 ms |
  | In a directory in memory, 100,000 rows | **0.7 to 1.0 ms,** p99 1.3 to 2.7 ms |

  FRT requires a p99 below 20 ms, and has its own work on top.
- **Nobody can commit meanwhile.** Both calls are made with `commit_ddl_gate.write()` held. While one app opened a live query again and again, about 30 per second, the median of changes of *another* app rose from 5.3 to 9.1 ms, and its p99 from 17 to 26 ms. So an app can slow down others just by opening queries.

The manifest is not needed for this. After a crash, an in-memory view does not exist anymore, so nobody asks whether the log is complete for it.

**Proposal.**

- Keep what only in-memory views need in memory: a second set of tables and the timestamps from which their changes are complete, next to `CdcManifest`. `desired_scope_for` decides what is written, and leaves out tables that only such views need. What is recorded, and which part of the log is kept, still includes them.
- `CdcReader::new` accepts a start that either of the two covers.
- If a slot or a stored view needs the same table later, write it to the manifest then, as today. The first timestamp must be one from which the log really is complete.
- The rule to write the manifest *before* recording stops stays for everything that is in the manifest. A table that never was in it needs no write.

**Done when**

- creating and dropping an in-memory view, with or without contents, does not write `manifest.current` and syncs no file, checked by a test that counts both;
- opening the four kinds of queries with 10 million rows and an index has a p99 below 20 ms in FRT, on the same disk;
- commits of others are not measurably slower while an app opens and drops views all the time;
- a crash at any point while such a view is created leaves a manifest that claims no changes that are missing. The same holds if a stored view or a slot for the same table is created or dropped at that time;
- random runs with concurrent writers give the same first rows and changes as before.

### FI-43: Derive filters through join keys

**Problem.** Every app with lists has a live query like this one:

```sql
SELECT t.id, t.votes, l.name FROM tasks t
JOIN lists l ON l.space = t.space AND l.id = t.list
WHERE t.space = $1 AND t.list = $2
```

Only one row of `lists` can match. But `pushdown_predicates` moves the filters only to `tasks`, so `EXPLAIN DBSP` shows `Scan [table=lists]` without `filtered`, and `extract_seed_index_plans` skips a scan without filters. The view then reads all of `lists`, and keeps it for later changes. With 50,000 lists in each of two spaces:

| Query | Create, median and p99 | Memory |
| --- | --- | --- |
| As above | 170 and 198 ms | About 10 MB |
| With `AND l.space = $1 AND l.id = $2` | 17.1 and 23.4 ms | 20 queries of all kinds need 3.1 MB together |

An app reaches its 64 MiB with a few of these. An ordinary query does not have the problem, because it looks up the list by its key with `IndexNestedLoopJoin`. So the same SQL is fast as a query and slow as a live query, which nobody expects.

**Proposal.** A rewrite before or within `pushdown_predicates`:

- For each pair of join keys `a = b`, copy filters that compare `a` with constants or bound parameters (`=`, `IN`, `<`, `BETWEEN` and so on) to `b`, also through several joins. `wcoj.rs` already groups equal columns for its own purpose.
- **Only where it is right:** in both directions for inner joins. For `LEFT`, `SEMI` and `ANTI`, only from the left side to the right side.
- Only if both columns have the same type, and the comparison treats `NULL`, `NaN` and `-0.0` like the join does. Only simple comparisons, which cannot fail.
- Include the filters that come from the rights of a user.
- Mark derived filters, so that they do not count two times when the number of rows is estimated, and are not derived again in each round.

**Done when**

- `EXPLAIN DBSP` shows `filtered` for both tables of the query above, and creating it takes as long and as much memory as with the filters written out;
- random joins of all kinds, with `NULL`, `NaN`, `-0.0` and keys of different types, return the same rows with and without the rewrite, as queries and as views with concurrent changes;
- the existing plans of ordinary queries are not worse.

### FI-44: Announce the end of filtered scans

**Problem.** `next_batch_with_eof` (FI-39) is right whenever it says that a batch is the last one, but it does not say so for each query. In 31 kinds of queries, [these did not](../../frt/plans/improvements_for_fdb2_results.md#h--the-last-batch-without-extra-credit):

- `WHERE id + 0 <= 5`: the scan has parts of the table left, and does not know that nothing in them matches.
- `WHERE id <= 4096` with an index: `IndexScanSource::is_exhausted` only knows the end after one more call.
- `UNION ALL` whose last part has no rows.

An app may only be sent as many bytes as it has asked for. A query that ends exactly with these, and does not say so, waits for the app and keeps its place and its version of the database until it gets `Timeout`. So FRT still computes the next batch in advance (`Begun::second` in [reader.rs](../../frt/crates/frt-store/src/reader.rs)).

**Proposal.**

- **Index scans:** when a batch is full, look at whether another entry follows in the range, without reading its row. An entry whose row turns out to be invisible is fine: the scan then just does not announce the end, as today.
- **Other scans cannot know it without reading on.** `next_batch_with_eof` must not do that by itself: the first rows would then wait for the rest of the table. Instead, add a call such as `SqlBatchStream::look_ahead() -> Result<bool>`. It computes the next batch, keeps it for the next call, and returns whether there is one. If there is none, it gives the snapshot free at once.
- Cancelling and changed rights work in `look_ahead` like in `next_batch`, also for a batch that is already kept.

This moves the workaround into fdb. It does not make queries faster, so it is worth doing only together with other work on these streams.

**Done when**

- `WHERE id <= 4096` with an index announces its last batch;
- after `look_ahead` returns `false`, the stream holds no snapshot;
- a right that is taken away between `look_ahead` and `next_batch` keeps the kept batch from the user;
- FRT works without `Begun::second`, including its test `a_filtered_scan_with_nothing_at_its_end_completes_without_allow`.

---

## 3. Seen, but not proposed

These were not examined enough for a proposal:

- **The log of an index build.** It grew to 2.5 GB for an index on 10 million rows, while the data file grew by about 0.4 GB. A checkpoint cannot begin a new log during a build. On a device with little space, this could matter more than time.
- **Dropping that index.** A change that waited for it took 0.25 s in two runs. The cause is not known.
- **A pause of 0.25 to 0.34 s** in each run with 5,000 changes by SQL, with old and new versions alike. Pages without writeback, as in FI-41, are a possible cause.

## 4. Impact on FRT

| FRT location | What changes | Enabled by |
| --- | --- | --- |
| [frt_store.md](../../frt/specs/frt_store.md#11-lifetime) | No batch gets `Timeout` because of housekeeping | FI-41 |
| [store_s2_plan.md](../../frt/plans/store_s2_plan.md#10-f--measure-and-decide) | The limit of 20 ms for opening can hold | FI-42 |
| Guide for apps, not written yet | No rule to repeat filters for each table of a join | FI-43 |
| [reader.rs](../../frt/crates/frt-store/src/reader.rs) | No `Begun::second` | FI-44 |
