# Implementation plan for the FRT improvements, part 7

- **Specification:** [Improvements for FRT, part 7](../specs/frt_improvements_7.md), FI-41 to FI-44
- **Starting point:** fdb `47d5436`. The spec was measured with `77c7afb`; since then only native functions were added. FRT is at `345476d`.
- **Policy:** V1 as in [AGENTS.md](../AGENTS.md), without compatibility code. No file format changes, see [section 7](#7-p5-documentation-and-verification) for stored views.
- **Results** go to `plans/frt_improvements_7_results.md`: commits, measurements and deviations.

## 1. Overview

| Phase | Item | Main change | Depends on |
| --- | --- | --- | --- |
| [P0](#2-p0-measure-first) | – | Benchmarks that show the problems, and their numbers before any change | – |
| [P1](#3-p1-start-writeback-for-evicted-pages-fi-41) | FI-41 | `flush_victim` starts writeback, and a sync before the gate | P0 |
| [P2](#4-p2-open-in-memory-views-without-a-disk-sync-fi-42) | FI-42 | Recording for in-memory views is only remembered in memory | P0 |
| [P3](#5-p3-derive-filters-through-join-keys-fi-43) | FI-43 | New rewrite in the optimizer | – |
| [P4](#6-p4-announce-the-end-of-filtered-scans-fi-44) | FI-44 | Index scans look one entry ahead, and `SqlBatchStream::look_ahead` | – |
| [P5](#7-p5-documentation-and-verification) | – | Documentation, all checks, FRT | All |

The items touch different code, so the order is that of the spec, with one commit or more per phase. If time runs out, P4 can be left out: it only removes a workaround.

### What the code adds to the spec

Reading the code showed five things that the proposals do not mention. Each would be a bug or a slower plan if missed:

1. **The first recorded frame can cut off the view that needs it (P2).** `CdcLog::append_locked` sets `min_available_commit_ts` from the manifest's earliest recording floor, or to the frame's own timestamp if there is none. If in-memory views leave the manifest, it finds none. The reader that starts at `seed + 1` then gets `CdcSlotExpired`.
2. **Dropping a view can write the manifest a second way (P2).** `ViewDropper::finish` also calls `collect_garbage`, which writes it when there is something to collect.
3. **A derived filter can make an ordinary query slower (P3).** `node_is_filtered_or_selective` in the planner calls any scan with a filter selective. If both sides are, an inner join no longer flips to look up the unfiltered side by its key.
4. **A filter with `NaN` would be derived for ever (P3).** `Value` derives `PartialEq`, so `NaN` is not equal to itself, and "is it already there?" is always no.
5. **Opening still waits for commits (P2).** A commit holds `commit_ddl_gate.read()` during its log sync, and opening takes the gate for writing two times. Without the manifest this is what remains, see [risks](#8-risks).

## 2. P0: Measure first

Without these, neither the problem nor its solution shows in this repository. In [live-view-bench.rs](../src/bin/live-view-bench.rs) and [ingest-bench.rs](../src/bin/ingest-bench.rs):

1. **`index`:** accept `pages=N` for the buffer pool, and print evictions next to the written MiB. Check that at least half of the pages of the index are evicted, and print a warning otherwise.
2. **`open`, a new part:** a table with an index, synced commits, and one app that opens and drops views without pause. It measures p50, p99 and the longest time for
   - creating each of the four kinds of queries of FRT: total, `DISTINCT`, `LIMIT` and the join of FI-43, with and without repeated filters, plus the memory of each view;
   - commits of a second app, with and without the first one.
3. **`ingest-bench`:** accept `pages=N` too, instead of the fixed 4096.
4. **Record the numbers before the change,** three runs each: `index rows=10000000`, `open rows=10000000` and `ingest-bench pages=256`. Also record how long a sync of the disk alone takes at the time.

Use a `TMPDIR` on the local disk, because `/tmp` is in memory here. The estimate for 10 million rows is 20 GB of disk and 10 GB of memory. The guard of `bench_tmp` stays as it is: if it refuses, use fewer rows and a smaller pool.

## 3. P1: Start writeback for evicted pages (FI-41)

**Files:** [buffer_pool.rs](../src/storage/buffer_pool.rs), [checkpoint.rs](../src/db/checkpoint.rs), [failed_sync_tests.rs](../tests/failed_sync_tests.rs), [maintenance.rs](../src/db/tests/maintenance.rs)

1. **`BufferPool::flush_victim`:** after a page was really written, call `disk.initiate_writeback(page_id, 1)`.
   - Release the latch of the frame before the call, because the call can wait for the disk.
   - Only if the pool has a log. Temporary tables never need to reach the disk.
   - An error already becomes `RecoveryRequired` in `Syncs::run`. The callers of `flush_victim` put the frame back to `Ready`; check this for both of them.
2. **`Database::write_before_checkpoint`:** end with `self.disk.sync()`, also if there were few dirty pages, since evicted ones do not count as dirty. The sync in `flush_all` under the gate stays.
3. **Runs of pages only if needed.** If `ingest-bench` gets more than 10 % slower, collect the numbers of evicted pages and start writeback for sorted runs of up to 1 MiB. Otherwise leave it at one call per page.

**Tests**

- `failed_sync_tests` replaces `fsync` and `fdatasync` of the C library. Replace `sync_file_range` in the same way, and let it fail after an eviction: the statement gets `RecoveryRequired`, later writes are refused, and reopening finds every commit.
- A pool without a log starts no writeback.
- `commits_go_on_while_a_checkpoint_writes_the_changed_pages` expects a fixed order of syncs. It gains one during which commits go on.
- The crash tests with `Recorder` pass unchanged.

**Done when**

- [ ] `index rows=10000000`: no commit takes longer than 100 ms, during the build and the checkpoint, in three runs. *Open: some builds still have a burst of slow commits, in which the disk itself is slow. See the [results](frt_improvements_7_results.md#p1-writeback-of-evicted-pages-fi-41). On another computer, one commit took longer in two of six later runs, and [the disk alone stalled as long in the one that was compared](frt_improvements_8_results.md#afterwards-ten-million-rows)*
- [x] The build is not slower than before, beyond the spread of the runs
- [x] `ingest-bench pages=256` is at most 10 % slower. *Not at first: deletions were 20 % slower. Reached with [improvements 8](frt_improvements_8_results.md#p4-early-sync-of-the-log)*

## 4. P2: Open in-memory views without a disk sync (FI-42)

**Files:** [cdc/log.rs](../src/cdc/log.rs), [view_drop.rs](../src/db/view_drop.rs), [views.rs](../src/db/views.rs)

### Design

`ViewId::is_in_memory()` already tells the two kinds of views apart, so no caller has to pass anything. `CdcLogInner` gets a second list of floors, only in memory:

```rust
/// From when on the changes to a table are complete, for tables that in-memory views need.
/// Kept also while the manifest has the table, so that neither depends on the other.
volatile_complete_from: Vec<(TableId, u64)>,
```

| Question | Answered by |
| --- | --- |
| What does a commit record, and which segments are kept? | Both, as today |
| What does the manifest claim? | Only config, slots and stored views |
| From when on can a reader or a new slot start now? | The earlier of the two floors |
| What does recovery trust? | Only the manifest |

### Steps

1. **Split `desired_scope_for`** into the scope that is recorded and the one that is stored. The second leaves out pins of in-memory views. Go through every caller:

   | Caller | Scope |
   | --- | --- |
   | `effective_scope_locked` | Recorded |
   | `plan_gc_with_mode` and `compact_mixed_segments_with_mode`: what can go | Recorded |
   | Every call of `reconcile_coverage_into`, also in `plan_gc_with_mode` and `plan_gc_locked_with_mode` | Stored |
   | `persist_reconciled_coverage_locked`, `create_slot_acked`, `ack_slot`, `drop_slot` | Stored |
   | `discard_after` | Stored; there are no in-memory views at that time |

2. **Update the volatile floors** in `persist_reconciled_coverage_locked`, before the manifest: add `head + 1` for new tables and remove those that no in-memory view needs. This cannot fail. If the manifest stays the same, nothing is written.
3. **When a table moves into the manifest,** `reconcile_coverage_into` uses its volatile floor if it has one, and `head + 1` otherwise. This is right because its frames were also written to the log, and a checkpoint syncs them before it cuts the log.
4. **When a table leaves the manifest** while an in-memory view still needs it, write the manifest as today. If that fails, `pending_disable_tables` keeps it, also as today.
5. **`append_locked`:** take the earliest floor of both lists for `min_available_commit_ts` (point 1 of the [overview](#what-the-code-adds-to-the-spec)).
6. **`table_status` and `history_available_from_subscription`** use the earlier floor, so `SHOW CDC OBJECTS` and slots with an older start work as today. `history_available_from_tables` is only used in recovery and keeps to the manifest.
7. **`ViewDropper::finish`:** no `collect_garbage` for an in-memory view with `REFRESH SYNC`. It pins no history once it is published, and a checkpoint collects the rest. An `ASYNC` one can hold back segments, so there it stays, and may write the manifest if it deletes some.
8. Correct the comments that say the manifest is written for these views, such as in `publish_in_memory_view`.

**Tests,** in [in_memory_views.rs](../src/db/tests/in_memory_views.rs) and next to the crash tests of [cdc_phase6d.rs](../src/db/tests/cdc_phase6d.rs)

- **No sync:** count syncs of `data.pax` and the log with the observers, and writes of the manifest with the `Slots*` steps of `fault::install`. Create and drop views with and without contents, also one that fails while reading and one that is cancelled. All counts stay zero, and the file has the same bytes.
- **First frame:** a commit during the first read of the first view of a new database reaches the view. This fails without step 5.
- **Moves between the lists,** each followed by a commit and a comparison of all changes: a stored view or a slot begins or ends while an in-memory view is reading, in all orders, also with a failing manifest write.
- **Crashes:** stop at each step of these moves and reopen. For each table in the manifest, the log has every commit from its floor on.
- **An older start:** a slot that begins inside the time covered only by an in-memory view gets every change, also after a crash.
- **Random runs** with writers, stored and in-memory views, slots, checkpoints and segments of a few KiB. First rows plus changes equal the query.
- `concurrency_tests` in release mode.

**Done when**

- [x] The first test passes: no sync and no write of the manifest
- [x] `open rows=10000000`: the p99 of creating is below 20 ms, except for the join without repeated filters (P3)
- [x] The p99 of the second app is the same with and without the first one, within the spread of the runs. If not, report how much the gate costs, see [risks](#8-risks)

## 5. P3: Derive filters through join keys (FI-43)

**Files:** new `crates/fdb-query/src/sql/opt/derive.rs`, [opt/mod.rs](../crates/fdb-query/src/sql/opt/mod.rs), [rewrite.rs](../crates/fdb-query/src/sql/opt/rewrite.rs), [stats.rs](../crates/fdb-query/src/sql/opt/stats.rs), [join_order.rs](../crates/fdb-query/src/sql/opt/join_order.rs), [planner.rs](../crates/fdb-query/src/sql/planner.rs), [ir/mod.rs](../crates/fdb-query/src/sql/ir/mod.rs), [layer_tests.rs](../tests/layer_tests.rs)

### The rewrite

`derive_join_filters` runs in the loop of phase 2, after `pushdown_predicates`, which moves the new filters down in the next round. `OptimizeConfig::derive_join_filters` turns it off for tests. It uses no statistics, so a stored view gets the same circuit at every open.

1. **Known filters, from the bottom up.** For each node, collect the filters that hold for all of its rows:

   | Node | Known |
   | --- | --- |
   | `Scan`, `Filter` | Its own, plus those of the input |
   | `Project` | Those of columns that are passed on, with the new names |
   | `Boundary`, `Distinct`, `Window`, `TopK` | Those of the input |
   | `Aggregate` | Those of columns in `GROUP BY` |
   | Inner join | Those of both sides |
   | `Left`, `Semi`, `Anti` | Those of the left side |
   | Everything else, such as unions and recursion | None |

   The filters that come from the rights of a user are below a `Boundary`, so they are included.
2. **Derive at each join.** For a key `a = b` of two plain columns, copy a known filter of `a` to the other side, unless it is known there. Inner joins go in both directions, `Left`, `Semi` and `Anti` only from left to right. Other kinds are left alone: `Mark` because `NOT IN` depends on `NULL`s on the right, `Full`, `Asof` and `Single` to stay simple. Nothing is derived into a side that refers to a recursion.
3. **Several joins** need nothing more. Each round goes one join further, and the loop ends when nothing is new. Check that `max_rewrite_rounds` is enough for a chain of 12 joins; if not, repeat inside the pass.

### Which filters

- **Only one column, compared with literals or parameters:** `=`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, and an `OR` of these on the same column. `is_infallible_pred` must accept it.
- **Only if both columns have the same `DataType`.** Then keys that match have the same value, bit by bit: `encode_join_key_value` keeps `-0.0`, `0.0` and `NaN` apart, just as comparisons do with `total_cmp`. So floats can take part. `INT = BIGINT` cannot.
- `NULL` needs no special case. A row whose key is `NULL` matches nothing, or with `IS NOT DISTINCT FROM` only another `NULL`, for which the filter gives the same result.
- **Compare filters with the total order of `OrdValue`,** not with `==`, because of `NaN`. `pushdown_predicates` uses `contains` on filters as well, so give both the same helper.

### Mark derived filters

`PlanGraph` gets a set of derived filters. `pushdown_predicates` changes the columns of a filter when it passes a `Project` or a `UnionAll`, and has to update the set there. A filter that is no longer found in it counts as an ordinary one, which affects only estimates and choices of plans. The set is used in three places:

1. **Estimates:** a scan returns fewer rows because of the filter, but the join must not count it again. `compute_meta` and `combine_dp_entries` pass the number of rows without derived filters to `estimate_join_rows`, and a derived `=` does not set the number of distinct values to 1.
2. **`node_is_filtered_or_selective`:** a scan is not selective only because of derived filters or an index chosen for them (point 3 of the [overview](#what-the-code-adds-to-the-spec)).
3. **`EXPLAIN`** marks them as `derived`, so that a surprising plan can be understood.

`extract_seed_index_plans` needs no change: it finds the new filter in the scan and reads the list by its key.

**Tests**

- **The query of the spec** as a view: `EXPLAIN DBSP` shows `filtered` for both tables, the counters of `ViewSeedStats` show no full scan, and the view uses at most 10 % more memory than with repeated filters. Also with the filter only on `lists`, with parameters, and with the filter coming from the rights of a user.
- **Each kind of join in both directions,** including those where nothing may be derived. A `LEFT JOIN` keeps its rows without a match.
- **It ends:** with `NaN`, with a cycle of keys (`a = b`, `b = c`, `c = a`) and with contradicting filters.
- **Plans of ordinary queries:** an inner join written in both orders still uses `IndexNestedLoopJoin`. For all queries in `sql_optimizer_tests`, compare the plans with and without the rewrite, and explain each difference in the results.
- **Random joins** in [random_sql_tests.rs](../tests/random_sql_tests.rs) and [differential_matrix_tests.rs](../tests/differential_matrix_tests.rs): make filters on join keys frequent, with `NULL`, `NaN`, `-0.0` and keys of different types. Compare the rewrite on and off, for queries and for views with concurrent changes.

**Done when**

- [x] `open rows=10000000`: the join takes as long and as much memory as with repeated filters
- [x] All random runs agree
- [x] No ordinary query has a worse plan

## 6. P4: Announce the end of filtered scans (FI-44)

**Files:** [index/mod.rs](../src/index/mod.rs), [txn.rs](../src/db/txn.rs), [exec/storage/scan.rs](../src/exec/storage/scan.rs), [executor.rs](../src/sql/executor.rs), [vectorized_exec_tests.rs](../tests/vectorized_exec_tests.rs)

### Index scans

1. `IndexRangeCursor::may_have_more(..) -> Result<bool>` returns `false` at once if there is no next position. Otherwise it reads one key with a copy of the cursor. A leaf that a vacuum has emptied returns no keys, so it goes on for up to four leaves and then answers `true`.
2. `IndexScanSource::pull_batch` calls it when a batch is full and the end is not known. If nothing follows, the state becomes `Finished`. This costs one descent per full batch and reads no row.
3. An error there does not lose the batch: answer "more", and the next call reports it.

### `SqlBatchStream::look_ahead`

```rust
/// Whether another batch follows. Computes it if necessary, and keeps it for the next call of
/// `next_batch`. If there is none, the snapshot is released.
pub fn look_ahead(&mut self) -> Result<bool>
```

The stream gets a field `kept: Option<ExecBatch>`:

| Situation | Behavior |
| --- | --- |
| A batch is already kept | `true`, without more work |
| The next batch exists | Keep it, return `true`. If it is known to be the last one, release the snapshot now |
| No batch, or cancelled by the token of the stream | `false`; the stream has ended and holds no snapshot |
| Error, or cancelled by the session | The error, as `next_batch` would return it; the stream has ended |
| `next_batch` with a kept batch | First check cancellation and rights, then return it. If a check fails, drop it |
| `is_exhausted` with a kept batch | `false` |
| `next_batch_with_eof` with a kept batch | The batch, and whether the stream has ended |

- Today, `next_batch_inner` skips its checks once the stream is `Done`. With a kept batch it must not, or a user would get rows after losing the right to them.
- A kept batch needs no check for changed tables, like the batches of `StreamInner::Static`: it has already been computed.
- `detached()` runs when the batch is handed out, not when it is kept.

**Tests**

- `WHERE id <= 4096` with an index announces its last batch. The same with deleted rows, emptied leaves, concurrent splits, `LIMIT`, and batches that end because of their size in bytes.
- `look_ahead` for the three queries of the spec, and for all kinds in the existing test of `next_batch_with_eof`. After `false`, `oldest_active_read_ts` moves on.
- Between `look_ahead` and `next_batch`: take a right away, cancel with either token, or drop the table. Each row of the table above has a test.
- Mixing `look_ahead`, `next_batch` and `next_batch_with_eof` at random returns the same rows as `next_batch` alone.

**Done when**

- [x] These tests pass, and index scans in `pax-bench` are not measurably slower. *`pax-bench` has no index scans, so `fdb-sql` measured them*
- [x] FRT works without `Begun::second` (P5)

## 7. P5: Documentation and verification

1. **Documentation**

   | File | What |
   | --- | --- |
   | [CDC.md](../docs/CDC.md) | Recording for in-memory views, and which floors are stored |
   | [ARCHITECTURE.md](../docs/ARCHITECTURE.md) | Checkpoints: the sync before the gate, and writeback of evicted pages |
   | [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md) | The rewrite, and `derived` in `EXPLAIN` |
   | [RUST_API.md](../docs/RUST_API.md) | `look_ahead` |

2. **Stored views.** The layout of their circuits contains the filters, and recovery compares it. A stored view with a join can therefore differ after the update. Check that it is computed again and not refused, and write this down as a compatibility change.
3. **All checks:**
   ```sh
   cargo fmt --all -- --check
   cargo clippy --locked --all-targets
   cargo clippy --locked
   cargo test --locked --all-targets
   cargo test --locked --release --test concurrency_tests
   cargo test --locked --release --test recovery_tests
   cargo test --locked --release --test failed_sync_tests
   ```
4. **Benchmarks:** repeat those of P0, three runs each, and compare. Also run `view-cdc-bench` and `rights-bench` once, to find anything that has become slower.
5. **FRT,** in its own repository and as separate commits: update fdb, replace `Begun::second` with `look_ahead`, and run its tests, including `a_filtered_scan_with_nothing_at_its_end_completes_without_allow`. Then repeat `store_times live` and `index` with 10 million rows for the targets of FI-41 and FI-42. FRT uses the `main` branch of fdb, so this comes after the commits here.

## 8. Risks

| Risk | Phase | What to do |
| --- | --- | --- |
| Pages that are evicted again and again are written each time, and the kernel cannot combine them | P1 | `ingest-bench pages=256` decides. Then collect runs |
| `sync_file_range` waits when the disk is busy, and readers of that page wait too | P1 | No latch is held. `index` shows it in the longest commit |
| The manifest claims changes that the log does not have | P2 | A table enters it only with a floor from which recording never stopped. Crash tests at every step |
| **Opening still waits for running commits, two times,** and new commits wait behind it | P2 | The spec did not measure this apart from the manifest. `open` does. If it matters, it needs its own proposal, because both gates protect the first rows of the view |
| A derived filter is wrong for some kind of join, and rows are missing | P3 | Only kinds with a clear argument, only equal types, random comparison with the rewrite off |
| Plans of ordinary queries change | P3 | Estimates and choices ignore derived filters. If one still gets worse, turn the rewrite off for queries and keep it for views |
| A kept batch reaches a user after a right was taken away | P4 | The checks run when it is handed out. Its own test |

## 9. Not part of this plan

The three observations in [section 3 of the spec](../specs/frt_improvements_7.md#3-seen-but-not-proposed). P1 may explain the pause of 0.25 to 0.34 s, so look for it in the measurements of P5 and record whether it is gone.
