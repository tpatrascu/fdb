# Implementation plan for the FRT improvements, part 8

- **Specification:** [Improvements for FRT, part 8](../specs/frt_improvements_8.md), FI-45 to FI-50
- **Starting point:** fdb `e3fe719` on the branch `frt-improvements-8`. It has the fix of the defect in FI-48. FRT is at `0aede16`.
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md), without compatibility code. P1, P3 and P6 change what is stored, see [section 10](#10-p8-documentation-and-verification).
- **Results** go to `plans/frt_improvements_8_results.md`: commits, measurements and deviations.

## 1. Overview

| Phase | Item | Main change | Depends on |
| --- | --- | --- | --- |
| [P0](#2-p0-measure-first) | – | Benchmarks that show the problems, and their numbers before any change | – |
| [P1](#3-p1-limit-views-that-keep-only-some-rows-fi-45) | FI-45 | `SpineTopKOp` keeps the first rows only, and reads them again in a commit if too few are left | P0 |
| [P2](#4-p2-read-the-first-rows-quickly-and-early-fi-45) | FI-45 | Read them with the query engine, and usually after a commit instead of in it | P1 |
| [P3](#5-p3-start-a-new-log-during-an-index-build-fi-46) | FI-46 | The catalog lists unfinished indexes, and their pages are freed with log records | P0 |
| [P4](#6-p4-sync-the-log-before-evictions-need-it-fi-47) | FI-47 | A second thread syncs the log | P0 |
| [P5](#7-p5-fuzz-everything-that-decodes-bytes-fi-48) | FI-48 | `fuzz/` with eight targets | – |
| [P6](#8-p6-write-less-to-the-log-during-an-index-build-fi-49) | FI-49 | One record for all entries of a leaf, one split for several leaves | P3, P5 |
| [P7](#9-p7-test-with-a-real-file-system-that-fails-fi-50) | FI-50 | A program that replays recorded writes of a real ext4 | P3 |
| [P8](#10-p8-documentation-and-verification) | – | Documentation, all checks, FRT | All |

One commit or more per phase, and each phase leaves a working state. P1 and P2 matter most. If time runs out, leave out P7 first, then P4.

### What was changed in the spec

Reading the code and [measuring](#appendix-a-measurements-for-this-plan) showed that some proposals in the first version of the spec (`5cd5ca1`) would not work. The spec has been corrected and now agrees with this plan. This table keeps the reasons:

| First version | Problem | Now |
| --- | --- | --- |
| **FI-45:** read the rows *after the boundary* through `bootstrap_view_circuit` | That path takes about 100 ms for a million rows and 76 ms for one list, because it uses one thread and fetches indexed rows one at a time. The goals are twice the time of the query, about 50 ms, and 40 ms | Read the first rows *from the start* with the query engine: 24 and 14 ms. The table is read completely either way. So a refill is the same as the first fill, and no boundary has to become a condition in SQL |
| **FI-45:** a background thread refills early | A thread cannot hold the `Database`, see [view_drop.rs](../src/db/view_drop.rs), and the query engine needs it | The commit that has used up half of the spare rows reads new ones after it has released its locks |
| **FI-46:** an abandoned build becomes an ordinary pending drop | Those are freed in one go while all commits wait, which is why abandoned builds are freed in batches | Keep the batches, and log each one |
| **FI-46:** recovery "applies later changes" to the trees of pending drops | It applies page images, but skips `IndexInsert` and `IndexDelete`. That is enough, because only the tree above the leaves has to be right | No change needed |
| **FI-49:** distribute the entries over the necessary leaves with a new algorithm | – | Do the existing splits on copies of the pages, and log each page once at the end. The tree stays the same as today, so it cannot need more pages |

### What would go wrong if missed

1. **Local views have no table (P1).** [local.rs](../crates/fdb-query/src/local.rs) uses the same circuit but cannot read rows again. There, the operator has to keep all rows as today.
2. **The first fill collects all rows (P1).** `bootstrap_from_snapshot_indexed` puts the whole input of a scan into a consolidator before any operator sees it. A smaller operator alone would save no time.
3. **Replaying after the first fill needs refills too (P1).** Not only `open` replays commits: `replay_view_seed_tail` also applies commits that are older than the table.
4. **A step is prepared several times (P1).** `prepare_in_memory_attempt` tries again if memory is short, up to eight times if others are evicted. Each would read the table again.
5. **Half of an abandoned index is free (P3).** `free_abandoned` frees pages without a record, and `collect_index_pages_from_root` fails at the first page that is not part of the index. With a new log, a crash at that time would leave a database that **cannot be opened.**
6. **Keeping the log does not help there (P3).** Recovery ignores the pages of `DropIndex` and `FreePages` records that are older than the last checkpoint, also if the log still has them.
7. **Other DDL would lose the entries (P3).** Every DDL statement writes the whole catalog. If only the checkpoint adds the entries for unfinished indexes, the next `CREATE TABLE` removes them.
8. **`sync_without_blocking` does not count (P4).** It leaves `durable_lsn` alone on purpose. An eviction therefore syncs again, which is short but not free.

## 2. P0: Measure first

1. **`live-view-bench limit`:** accept `rows=N` and `pages=N`. In addition to today's cases:
   - creating the two views of the spec, next to the time of their queries, and the memory of each view;
   - deleting the first row again and again, 5,000 times: p50, p99, the longest commit, and evictions. The same for a second app that writes to another table;
   - one commit that deletes 5,000 rows of the window.
2. **`live-view-bench index`:** print the log by type of record, as in the trial of the spec, and accept `log=N`. A second thread then makes a checkpoint whenever `size.wal_bytes` exceeds N MiB, as FRT does. Print the largest log and the longest commit during these checkpoints.
3. **`ingest-bench apply`:** take turns between early writeback on and off within one process, with at least 24 rounds each. This needs a hidden switch in `BufferPool`, not an option of `DbConfig`.
4. **Record the numbers before the change,** three runs each: `limit rows=1000000`, `limit rows=10000000`, `index rows=10000000`, `index rows=3000000 pages=154` and `ingest-bench apply pages=256`. Also record how long a sync of the disk alone takes at the time.

Use a `TMPDIR` on the local disk. The guard of `bench_tmp` stays as it is: if it refuses, use fewer rows.

## 3. P1: `LIMIT` views that keep only some rows (FI-45)

**Files:** [topk.rs](../crates/fdb-query/src/dbsp/ops/topk.rs), [circuit/mod.rs](../crates/fdb-query/src/dbsp/circuit/mod.rs), [lower.rs](../crates/fdb-query/src/dbsp/circuit/lower.rs), [circuit/checkpoint.rs](../crates/fdb-query/src/dbsp/circuit/checkpoint.rs), [retain.rs](../crates/fdb-query/src/exec/spill/spine/retain.rs), [views.rs](../src/db/views.rs), [view.rs](../src/dbsp/view.rs), [view_recovery.rs](../src/db/view_recovery.rs), [dbsp/checkpoint.rs](../src/dbsp/checkpoint.rs)

### Reading the table during a commit

**An operator can read the table while a commit is prepared.** An exact step holds the `fallback_lock` of its view from the preparation until the commit is published. So no other commit that concerns the view is between these points.

- **The right state is `txn_mgr.latest_commit_ts()`,** read after the lock was taken. It has every commit that the view has, and not the running one. `published_view_frontier()` would be wrong: it only moves on after the view was changed and its lock may be free again.
- `reading_rows_of` lets commits pass that only touch rows which the view does not want, such as those of other lists. They can be newer than the state of the view, but the filter of the view removes their rows.
- The commit holds `checkpoint_gate` and `commit_ddl_gate` for reading, and no page. Reading a table needs neither gate, as when a view is filled.
- Use a snapshot that `VACUUM` respects.

### State

```rust
/// The first rows of the input, if it can be read again. `None` keeps all of them, as in a view
/// without a database.
bounded: Option<Bounded>,

struct Bounded {
    /// Every row of the input with a key up to this one is in the spine. `None`: all rows are.
    end: Option<OwnedEncodedKeys>,
    /// How many rows the spine has, counting copies.
    rows: u64,
}
```

**After every step, `end` is `None` or `rows >= offset + limit`.** `SPARE_ROWS` is 1,000 for now.

| Situation in `prepare_step` | What happens |
| --- | --- |
| A change after `end` | Dropped |
| `rows` stays at least `offset + limit`, or `end` is `None` | As today |
| Too few rows are left | Refill |
| More than twice `offset + limit + SPARE_ROWS` rows | Keep the first ones, and set `end` to the last of them |

- **Refill.** Read the rows in the state before the commit, leave out those that it deletes, and keep the first `offset + limit + SPARE_ROWS` of the others. Then add the new rows up to the new `end`. So one refill is always enough, and a large `DELETE` needs no memory for each of its rows. Only if the query engine cannot sort the rows, or too few are left without those of the last sort value, as many more are kept as the commit deletes. The output is the difference between the old and the new window, as today.
- **Nothing changes before `apply_prepared`.** The new spine, `end` and `rows` belong to `PreparedTopKStep`, so a failed commit changes nothing.
- **Applying must not allocate,** which `test_stage3_view_allocs` checks.
- **Replacing the contents** works as in `retain_since`, which builds a `PreparedSpineUpdate` from an empty spine. Move that part into a function for both.

### Steps

1. **Which views.** In `lower.rs`, the operator is bounded if the circuit gets a source for rows (see 2), and if everything below the `TopK` is one `Scan` with `Filter` and `Project`, without a native function. The view must be `REFRESH SYNC`. `EXPLAIN DBSP` says `keeps the first rows`.
2. **Where rows come from.** `fdb-query` has no storage, so it gets a trait:

   ```rust
   /// Reads the input of a `TopK` again.
   pub trait FirstRows {
       /// Batches with the input of `node`. The caller keeps what it needs.
       fn read(&self, node: NodeId, rows: usize, emit: &mut dyn FnMut(ExecBatch) -> Result<()>) -> Result<()>;
   }
   ```

   `prepare_step` gets an `Option<&dyn FirstRows>`. In this phase, `fdb` implements it with the code of `bootstrap_view_circuit`, and P2 replaces that.
3. **`FirstRowsCollector`** keeps the smallest N rows of what it gets, by the keys of `encode_view_keys`. So `NULL`, `NaN`, equal sort values and copies are ordered as in the spine. It adds up copies, drops batches once few of their rows are left, and charges its memory to the view.
4. **First fill.** `bootstrap_from_snapshot_indexed` leaves out scans that only feed a bounded `TopK`, and fills that one with the collector. Scans with other consumers are read as today.
5. **Keep what was read** in `CommitSteps`, for each view, so that a second attempt of the same commit does not read it again.
6. **Replaying commits,** after the first fill and in recovery. The table is newer than the view then, so a refill would be wrong. `prepare_step` without a source returns the new error `Error::TopKNeedsRows`:
   - **After the first fill:** start again with a new snapshot. The loop `'snapshot` does this already in other cases. After two attempts, fill the view while commits wait, as for a tail that does not get shorter.
   - **In recovery:** the view gets the new `Reseed::TooFewRows`, and those that read it get `Reseed::Upstream`. As before a replay, expire the stored changes of its output with `epoch.expire`, so subscribers start anew instead of missing changes.
7. **Checkpoints.** `end` needs no place in the file: after loading, the largest key of the spine is a correct one. Only whether *all* rows are there has to be stored, as one byte for each slot in the manifest. Count `rows` when loading. The layout also says whether the operator is bounded, so views from before are filled again.
8. **Statistics.** `ViewSeedStats` counts refills in commits, after commits and in replays.

**Tests**

- **Extend [limit_view_tests.rs](../tests/limit_view_tests.rs),** which already compares with a model after every commit: 0 to 3 spare rows, `NULL`, `NaN`, `-0.0`, copies, `OFFSET`, no `ORDER BY`, mixed `ASC` and `DESC`, in memory and stored. A hidden setting changes the number of spare rows.
- **Order of commits:** stop a commit after the view was changed and before `advance_published_frontier`, and let the next one refill. This fails if the wrong timestamp is used.
- **Writers in parallel** in the same list, in other lists and in other tables, with `VACUUM` running.
- **A failed commit during a refill:** the view and its next change are as if it had not happened.
- **Several attempts:** a commit that has to evict others reads the table once.
- **Replays:** 3,000 deletions at the start of the window while the view is being created, and between its last checkpoint and a crash. Also with a view and a subscription that read from it.
- **Crashes** at every step of `CheckpointStep` with a bounded view.
- **Not bounded:** joins, groups, `ASYNC`, views as a source, native functions and local views keep all rows. Their `EXPLAIN DBSP` does not change.

**Done when**

- [x] All tests pass, and the random ones with 1,000 seeds
- [x] The view over the whole table can be created with 10 million rows and needs less than 1 MiB. *97 KiB*
- [x] Today's cases of `live-view-bench limit` are not slower

## 4. P2: Read the first rows quickly and early (FI-45)

**Files:** [views.rs](../src/db/views.rs), [txn.rs](../src/db/txn.rs), [executor.rs](../src/sql/executor.rs), [view.rs](../src/dbsp/view.rs), [topk.rs](../crates/fdb-query/src/dbsp/ops/topk.rs)

### Read with the query engine

1. **Build a query** from the part of the plan below the `TopK`, with the same `ORDER BY` and a limit of one row more than needed. Plan it when it is needed, so that it uses current statistics and indexes.
2. **Ties.** The engine does not order rows with the same sort value, so the last of them can be missing. Drop all rows with the last sort value, unless the result is shorter than the limit. If too few are left, as with `ORDER BY done`, use the path of P1. Adding all columns to the `ORDER BY` would be simpler, but takes 60 instead of 27 ms.
3. **Types.** The rows must have the schema of the operator before their keys are encoded. Check it, and use the path of P1 if it differs.
4. **How it runs.** The caller is always one of the workers and never waits for a free one, see [pool.rs](../crates/fdb-query/src/exec/pipeline/pool.rs), so this cannot block inside a commit. **Settle first** how a commit gets an `OwnedTransaction`, which holds an `Arc<Database>`. If that is awkward, implement `TableAccess` for a plain snapshot.

### Refill after a commit

A commit that leaves fewer than half of the spare rows refills the view once it has released its gates, at the place of `stop_feeding_evicted_views`:

1. Take the `fallback_lock`, begin a snapshot, and let the operator remember all changes from now on. Release the lock.
2. Read the first rows.
3. Take the lock again, apply the remembered changes, and replace the contents. The window stays the same, so the view has no change to report.

- **Only one at a time for each view.** If a commit had to refill meanwhile, the result is dropped.
- **Remembered changes** count toward the memory of the view, and are prepared with each step, because applying must not allocate. Above 1 MiB, give up this refill.
- **Errors, also a cancelled statement,** end the refill and not the commit, which has already happened.
- The app that deletes the rows waits, and others do not. This matters for FRT: all live queries of an app together may use 50 ms in a commit, and reading 10 million rows takes longer.

**Tests**

- The random tests of P1 with both ways to read, which must give the same rows. Also with many equal sort values, and with 1 and 8 workers.
- Stop between the three steps, and commit, drop the view, evict it, drop an index, make a checkpoint, or close the database.
- A refill that fails or is cancelled: the commit still succeeds, and the next one tries again.
- `limit_step_ms = 50`: 5,000 single deletions from the start of the window do not evict the view.

**Done when**

- [ ] Creating the view over the whole table takes at most twice as long as its query, with 1 and 10 million rows. *Reached at first. Since then the query reads the first rows in the order of the index and takes 0.5 ms, but the view still takes 163 ms with 10 million rows, see the [results](frt_improvements_8_results.md#afterwards-ten-million-rows)*
- [x] Creating the view of one list takes less than 40 ms. *With one million rows: 12 ms. With four million: 64*
- [x] In the 5,000 deletions, no refill happens inside a commit, and the second app does not notice them. *At first, one commit of the second app took 7 to 12 ms in three of six runs. In six later runs, none took more than 1.1 ms*

## 5. P3: Start a new log during an index build (FI-46)

**Files:** [index_build.rs](../src/db/index_build.rs), [checkpoint.rs](../src/db/checkpoint.rs), [catalog.rs](../src/db/catalog.rs), [view_drop.rs](../src/db/view_drop.rs), [recovery.rs](../src/wal/recovery.rs), [record.rs](../src/wal/record.rs), [index/mod.rs](../src/index/mod.rs)

### The catalog knows unfinished indexes

1. **`CatalogWriter::page`** is the only place that builds a catalog page. It adds a `PendingDropEntry` of kind `Index` with the current root for every index in `building`, and for every abandoned one. It leaves out those in `extra_indexes`, because an index must not be in both lists. So every DDL statement writes the entries, not only a checkpoint.
2. **Room.** The catalog is one page. `register` already checks that the finished index fits, and its entry is larger than the 13 bytes of a pending drop.
3. **They stay out of `CatalogState::pending_drops`,** so `reclaim_ready_pending_drops_locked` does not find them. No other mark is needed.
4. **`publish`** writes one page with the index and without the entry, as today.
5. **Recovery** applies `index_root_changes` to pending drops of kind `Index` as well, with the same check of the owner.
6. **`keeps_log`** no longer asks for unfinished builds, and `unfinished_index_builds` goes away. One case remains: if a page could not be replaced after its split was logged (`structure_failed`), only the log has it. The checkpoint must then keep the log, also for unfinished and abandoned indexes.

### Freeing an abandoned index

The entry stays in the catalog until the last page is free. So at any time, `open` must be able to go on:

1. **Leaves first,** in batches of 64 as today. Each batch is logged in a `FreePages` record, synced, and only then freed, all within one hold of `checkpoint_gate` for reading. A checkpoint is then before or after a batch, never in it.
2. **`FreePages` gets a `table_id`.** Recovery assumes today that its pages belong to no table, and refuses others.
3. **The rest,** about ten pages above the leaves, goes with one `DropIndex` record, which also removes the entry.
4. **`collect_index_pages_from_root`** gets a mode for these indexes that skips leaves whose page is free or belongs to something else. This is safe because the ID of an index is never used again. Everywhere else it stays strict.

**Tests**

- **[a_crash_at_any_moment_of_a_build…](../src/db/tests/index_build.rs)** already makes checkpoints and crashes at every record. Now they start a new log. Add 0 to 3 checkpoints at random steps, two builds at once, unique indexes, and other DDL during the build. `check_pages` must find no lost page.
- **Crashes while freeing:** after each batch, before and after a checkpoint, and with a new table that takes the freed pages. Then open, and create the same index again.
- **A new root after the checkpoint,** then a crash: all pages are freed. This fails without step 5 above.
- **`structure_failed`** during a build and in an abandoned one: the checkpoint keeps the log.
- **Full catalog:** other DDL fails with the usual error, and checkpoints go on.
- `cargo test --locked --test recovery_tests --test torn_page_tests`.

**Done when**

- [x] `index rows=10000000 log=256`: the log never exceeds 320 MiB. *256 MiB in six runs*
- [x] No commit takes longer than 100 ms because of these checkpoints. If one does, compare with the sync of the disk alone at that time. *In two of six runs, one commit took 139 and 154 ms. The second was compared: the disk alone took 139 ms at that time, see the [results](frt_improvements_8_results.md#afterwards-ten-million-rows)*
- [x] `pax-inspect verify` finds nothing after any crash
- [x] Freeing an abandoned index of 10 million rows does not delay commits more than today, although each batch now needs a sync. *It delayed one commit by 250 to 540 ms. Now the longest takes 29 to 44 ms, see the [results](frt_improvements_8_results.md#afterwards-ten-million-rows)*

## 6. P4: Sync the log before evictions need it (FI-47)

**Files:** [buffer_pool.rs](../src/storage/buffer_pool.rs), [failed_sync_tests.rs](../tests/failed_sync_tests.rs), [idle_tests.rs](../tests/idle_tests.rs), [ingest-bench.rs](../src/bin/ingest-bench.rs)

1. **Make `WritebackThread` general:** a name and a closure. `fdb-log-sync` is the second one, with `WalManager::sync_without_blocking`.
2. **`start_writeback` asks both,** every 1 MiB of evicted pages. Each has a queue for one request, and starts only when it is first needed. A pool without a log starts none.
3. **Leave `durable_lsn` alone** at first, as the trial did. If evictions still wait for long, let the thread use `sync_up_to` instead, and check that commits do not wait longer for it.
4. **Closing** waits for both threads, before the log is closed.

**Tests**

- A failed early sync gives `RecoveryRequired` to the next one who writes, and after a power failure, every reported commit is there.
- A database whose pages fit into the pool starts no thread and syncs as often as before.
- A checkpoint replaces the log during an early sync.

**Done when**

- [x] `ingest-bench apply pages=256`: no operation is more than 10 % slower than without early writeback
- [x] `index rows=10000000`: the longest commit is not worse. *With 3 and 4 million rows*

**If the first point fails,** remove the thread again. Then measure `pages=512`, `1024` and `2048` in the same way, and propose a larger default for the buffer pool with the numbers. Changing it needs a decision, because every database would use more memory.

## 7. P5: Fuzz everything that decodes bytes (FI-48)

**Files:** new `fuzz/`, [lib.rs](../src/lib.rs), [CONTRIBUTING.md](../docs/CONTRIBUTING.md)

1. **`fuzz/`** has its own `[workspace]`, its own `Cargo.lock`, and `libfuzzer-sys`. The main workspace does not mention it.
2. **Access to internals:** a module `fuzz` in `fdb` that only exists with `cfg(fuzzing)`. So nothing more becomes public.
3. **Eight targets:**

   | Target | Input | Also checked |
   | --- | --- | --- |
   | `frame` | A sequence of frames for `FrameDecoder` | Encode and decode again |
   | `sql` | Text up to the finished plan, as a user without rights | No table appears that the user cannot see |
   | `wal` | Type and payload of a `WalRecord`, including the old bytes | Encode and decode again |
   | `catalog` | The catalog and meta pages | Write and read again |
   | `leaf` | A table leaf and an index page, then all reads that a scan does | – |
   | `cdc` | A segment and the manifest | – |
   | `view` | The manifest and a run of a view checkpoint | – |
   | `open` | A small database with one damaged page or record, then `open` and `verify` | An error, or a database that can be read |

   `open` covers what the others cannot: records that are valid alone but do not fit together.
4. **Checksums** are put in by each target. The first inputs come from a program that writes a small database with every kind of object.
5. **Limits:** 512 MiB for one allocation, 5 s for one input, inputs up to 64 KiB.
6. **`fuzz/run.sh <target> <seconds>`** sets `RUSTC_BOOTSTRAP=1` and the flags, because `cargo fuzz` and a nightly compiler are not installed here. It keeps what it finds in `fuzz/artifacts/`, which git ignores.
7. **Each finding** becomes a file in `tests/data/fuzz/` and is run by the new `tests/fuzz_findings_tests.rs`.

**Done when**

- [ ] Every target has run for an hour without a failure since the last fix. *Open: only `sql`, `frame` and `catalog` have run for an hour. `cdc`, `leaf` and `wal` ran for 48 minutes more, `view` and `open` for less than 4, without a finding*
- [x] The target `wal` finds the defect of FI-48 again if its fix is removed
- [x] `cargo build --locked` in the repository downloads and builds nothing new. *`fuzz/` is a workspace of its own*

Run at most three targets at a time, so that the computer stays usable. The hours then take about three hours together.

## 8. P6: Write less to the log during an index build (FI-49)

**Files:** [index/mod.rs](../src/index/mod.rs), [index_page.rs](../src/page/index_page.rs), [record.rs](../src/wal/record.rs), [recovery.rs](../src/wal/recovery.rs), [index_build.rs](../src/db/index_build.rs)

1. **New record `IndexInsertMany`:** table, index, page, the sorted keys, and the old bytes. Check the number of keys against the bytes that are left before memory is reserved. Replaying adds the keys in the same order, so it changes the same bytes, which the repair of [partly written leaves](../src/wal/old_bytes.rs) needs.
2. **`index_insert_all`** takes sorted entries, in the manner of `index_delete_all`:
   - It finds the leaf of the first entry, and takes all entries below its high key.
   - **They fit:** change the leaf once and log one `IndexInsertMany`.
   - **They do not fit:** do the usual splits on copies of the pages. Go on with the next leaves as long as they overflow too, up to 16 changed pages. Then log one `IndexTreeSplit` with each page once.
3. **Why several leaves in one split:** each split today logs two leaves, the next leaf and the parent. For neighbors, the last two are often the same page. Without this, the page images would shrink little.
4. **`add_portion`** passes batches that end at a leaf, instead of 256 entries. One hold of `checkpoint_gate` covers at most 16 changed pages or 256 KiB of entries. Reserve the room for the log and new pages before that.
5. **Everything that knows `IndexInsert`** has to know the new record: the traces of builds in recovery, its rules for dropped tables and indexes, `retired_pages`, `pax-inspect wal`, and the fuzz target `wal`.

**Tests**

- The tests in [index_build.rs](../src/db/tests/index_build.rs) cover random writers, crashes and cancelled builds. Run them with portions of a few entries and of many leaves.
- Entries that exist already, long keys with only a few per leaf, a leaf with deleted entries, and a split that needs a new root.
- `torn_page_tests` with a leaf that was changed by the new record.
- The finished tree has the same entries in each leaf as if they had been added one by one.

**Done when**

- [x] `index rows=3000000 pages=154`: at most 290 MiB of log instead of 580. *166 MiB*
- [x] The build and commits next to it are not slower
- [x] `index rows=10000000` without checkpoints: at most half of today's log. *912 instead of 1,952 MiB*

If the log stays above 290 MiB, look at the table by type of record before changing more. The next step would be to fill leaves more than half when a portion goes through an empty tree.

## 9. P7: Test with a real file system that fails (FI-50)

**Files:** new `device-tests/`, [CONTRIBUTING.md](../docs/CONTRIBUTING.md)

**Needs a decision before it starts:** it loads the kernel modules `dm-log-writes` and `dm-flakey`, and creates loop devices and mounts as root. All of that is temporary, but it concerns the whole computer.

1. **A program with a workspace of its own,** like `fuzz/`. It runs as an ordinary user, and starts only `modprobe`, `losetup`, `dmsetup`, `mkfs.ext4`, `mount`, `umount` and `chown` with `sudo -n`. It uses their full paths below `/usr/sbin` and `/usr/bin`, because the `losetup` in this user's `PATH` comes from Homebrew.
2. **Devices.** Files below `$TMPDIR` as loop devices, with the prefix `fdbtest-` and the process ID. It stops if one of these names exists. A guard removes everything in reverse order, also after a panic, and `device-tests clean` removes what a killed run has left, but only with this prefix and only if its file is in `$TMPDIR`.
3. **Power failure.** Run random statements on `dm-log-writes`, and note each reported commit with a mark in the recording. A small reader of the recording replays it up to a flush, or to a random point between two, onto a second device. Then mount, open, compare and `verify`.
4. **Full disk.** ext4 with 64 to 256 MiB and the statements of `full_disk_tests.rs`.
5. **A disk with errors.** `dm-flakey` with writes that fail for a few seconds.
6. **Seeds.** Each run prints its seed and keeps its recording if it fails. Move the shared parts of the random statements from [tests/support](../tests/support) into a module that both use.

**Check the tool itself first:** remove the sync of the directory after `wal.log` is replaced, and then `disk.sync()` before a new log. At least one run has to fail for each. If none does, the tool does not test what it claims to.

**Done when**

- [x] 100 random runs of each kind pass, or their failures are fixed
- [x] Both deliberate mistakes are found
- [x] No device, mount or file is left after a normal end, an error and `kill -9` followed by `clean`
- [x] Each failure that can be simulated has become an ordinary test

## 10. P8: Documentation and verification

1. **Documentation**

   | File | What |
   | --- | --- |
   | [DBSP_ZSETS.md](../docs/DBSP_ZSETS.md), [SQL.md](../docs/SQL.md) | Which `LIMIT` views keep only the first rows, and what a refill costs |
   | [ARCHITECTURE.md](../docs/ARCHITECTURE.md) | Unfinished indexes in the catalog, and the second thread |
   | [OPERATIONS.md](../docs/OPERATIONS.md) | Make checkpoints during an index build. Remove that they keep the log then |
   | [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md) | The new use of pending drops, `FreePages`, `IndexInsertMany`, and the manifest of views |
   | [RUST_API.md](../docs/RUST_API.md) | New statistics, and `CheckpointOutcome::wal_truncated` |
   | [CONTRIBUTING.md](../docs/CONTRIBUTING.md) | Fuzzing and device tests. Its range of WAL record types, 1 to 18, is already outdated: there are 22 |

2. **Changes of stored data.** The log, the catalog and the manifests of views change. Follow the checklist in CONTRIBUTING.md. Version numbers stay at V1, and the commit messages say that databases have to be created anew.
3. **All checks.** Build first, then run what does not depend on each other at the same time:
   ```sh
   cargo fmt --all -- --check
   cargo clippy --locked --all-targets -- -D warnings
   cargo clippy --locked -- -D warnings
   cargo test --locked --all-targets
   cargo test --locked --release --test concurrency_tests
   cargo test --locked --release --test recovery_tests
   cargo test --locked --release --test failed_sync_tests
   ```
   If a test program is started directly, build `fdb-udf-worker` before. Otherwise nine tests of native functions fail.
4. **Benchmarks:** repeat those of P0, three runs each, and compare. Also run `view-cdc-bench` and `rights-bench` once.
5. **FRT,** in its own repository and as separate commits: update fdb, run its tests, and check a live query with `LIMIT 20` over 10 million rows. Its housekeeping already makes checkpoints depending on the size of the log, so FI-46 needs no change there. FRT uses the `main` branch of fdb, so this comes after the merge.
6. **Status lines** in the spec, item by item.

## 11. Risks

| Risk | Phase | What to do |
| --- | --- | --- |
| A bounded view misses a row, and nobody notices | P1 | The model tests after every commit, with 0 to 3 spare rows so that refills are the normal case |
| **A commit that deletes more than all spare rows still reads the table in the commit.** With 10 million rows this can exceed the 50 ms of FRT, and the view is evicted | P1, P2 | Measure it in P0's third case. More spare rows help: 10,000 need about 800 KB. Today such a view cannot exist at all |
| `limit_step_ms` only counts the thread of the commit, not the other workers of a refill | P2 | Document it. `ViewSeedStats` counts refills, so a host can see an app that provokes them |
| Views that are stored start anew more often, and their subscribers with them | P1 | Only if more than the spare rows were deleted since the last checkpoint. The counter in the statistics shows it |
| An index in the catalog that is neither finished nor dropped confuses other code | P3 | It looks like a dropped index, which every reader of the catalog already knows |
| `open` reads all leaves of an unfinished index to check their owner, about 290 MiB for 10 million rows | P3 | Still less than the 2.5 GB of log that it reads today. Measure it |
| The gain of FI-47 is only just larger than the noise | P4 | The benchmark takes turns, and the phase has an exit |
| More work under the lock of the index delays writers | P6 | At most 16 pages at a time. `index` shows it in p99 |
| The device tests damage something outside | P7 | Own names, own files, a check before the start, and your decision first |

## 12. Not part of this plan

- What [section 3 of the spec](../specs/frt_improvements_8.md#3-not-part-of-this) excludes, in particular using an index for the order of a query. If that comes later, refills get it for free, because they are ordinary queries.
- **`DROP INDEX` of a large index** also reads and frees all its pages while commits wait. The batches of P3 could solve that too, but nobody has measured it.

## Appendix A: Measurements for this plan

Made on 2026-12-28 with the release build of `fdb-sql` from `ceda72d`, 7 processors and a local ext4 disk. A million rows in `tasks` as in the spec, and indexes on `(votes)` and `(list, votes)`. Median of 5 runs, or of 15 for the queries of the second table. Other work on the computer was not excluded, so small differences mean nothing.

| Reading through the path that fills views | ms |
| --- | --- |
| The whole table, three columns, few rows match | 102 |
| The same without the text | 47 |
| One list through its index, 10,000 rows | 76 |
| The `LIMIT` view of one list, today | 96 |

| Reading 1,020 rows with the query engine | Default ms | One thread ms |
| --- | --- | --- |
| Whole table, `ORDER BY votes, id` | 24 to 27 | 75 to 79 |
| Whole table, with all columns added to the `ORDER BY` | 60 | 194 |
| One list, `ORDER BY votes, id` | 14 | 34 |
| One list, with all columns added | 18 | 70 |

For one list, the engine reads the whole table and not the index, which it estimates to be more expensive.
