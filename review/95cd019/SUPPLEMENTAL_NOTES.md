# Supplemental Audit Notes: Commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e`

This file records additional subtle defects, latent API hazards, and edge cases observed during the audit of commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e` that were not included in the main findings list ([REPORT.md](REPORT.md)). All line references are anchored to commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e`.

---

## S1 — `PageWriteGuard::set_lsn` Can Regress `frame.lsn` Below `bump_wal_lsn` (Latent WAL-Before-Data Hazard)

- **Location**: `src/storage/buffer_pool.rs:642-661`
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

Commit `95cd019` introduces `PageWriteGuard::bump_wal_lsn` (`frame.lsn.fetch_max(lsn.0, Ordering::AcqRel)`) to decouple the in-memory WAL-before-data watermark (`frame.lsn`) from the on-page `PageHeader::lsn`, so `frame.lsn` can legitimately exceed `PageHeader::lsn`. However, `PageWriteGuard::set_lsn` still overwrites `frame.lsn` unconditionally with `.store(lsn.0, Ordering::Release)` rather than `.fetch_max(...)`.

Current `Database` write paths acquire `fetch_write` before calling `wal.append`, so newly appended write LSNs happen to be strictly greater than prior `commit_lsn`s. Because `BufferPool` and `PageWriteGuard` are `pub` APIs, however, any caller that calls `bump_wal_lsn(higher_commit_lsn)` followed by `set_lsn(lower_write_lsn)` silently lowers `frame.lsn`, defeating WAL-before-data for the hinted slots on that frame.

### Steps to Reproduce

1. Obtain a `PageWriteGuard` on a resident page with `PageHeader::lsn == Lsn(5)`.
2. Call `guard.bump_wal_lsn(Lsn(20))` (simulating a WAL-free hint stamp referencing `TxnCommit` at LSN 20).
3. Call `guard.set_lsn(Lsn(10))`.
4. Flush via `bp.flush_all()`: `wal.sync_up_to` is called only with `Lsn(10)`, leaving `Lsn(20)` unsynced even though the page's bytes still reflect the LSN 20 hint stamp.

### Recommended Fix

Change `PageWriteGuard::set_lsn` to use `fetch_max(lsn.0, Ordering::AcqRel)` so `frame.lsn` is strictly monotonic for the lifetime of a resident frame.

---

## S2 — `PageWriteGuard::try_with_mut_inplace` Dirties the Frame Even When the Closure Returns `Err`

- **Locations**:
  - `src/storage/buffer_pool.rs:633-639`
  - `src/mvcc/hint_sweeper.rs:182-193`
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`PageWriteGuard::try_with_mut_inplace<R>` marks `frame.dirty = true` unconditionally whenever `self.guard.try_with_mut_inplace(f)` returns `Some(res)`, even if `R` is `Result<()>` and `res` is `Err(_)`. In `HintSweeperShared::try_stamp_page_if_quiet`, `Some(Err(_))` returns `StampOutcome::NoOp` without calling `bump_wal_lsn` or incrementing stats, yet the frame is left marked dirty and will trigger unnecessary disk write-back on eviction/checkpoint.

### Steps to Reproduce

1. Pin a clean, uniquely-owned page via `let mut guard = bp.try_fetch_write_if_quiet(pid).unwrap();`.
2. Call `guard.try_with_mut_inplace(|_| -> Result<()> { Err(Error::InvalidConfig("noop".into())) })`.
3. Observe `Some(Err(_))` returned, while the frame's `dirty` flag is now `true` and `bp.flush_all()` writes the unmodified page back to disk.

### Recommended Fix

Provide a fallible variant `try_with_mut_inplace_result` (or only set `dirty = true` on `Ok`), or check `PaxLeafMut::open` before dirtying the frame.

---

## S3 — `TxnManager::classify_vacuum_slots` Ignores Missing (`None`) `xmax` Statuses, Permanently Blocking Fast-Path Recovery

- **Locations**:
  - `src/mvcc/txn.rs:355-379` (`is_visible_locked`)
  - `src/mvcc/txn.rs:405-415` (`check_modifiable`)
  - `src/mvcc/txn.rs:451-481` (`classify_vacuum_slots`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

Both `is_visible_locked` and `check_modifiable` treat a non-zero `xmax` whose `TxnId` is absent from `st.statuses` (`None`) the same as `Some(TxnStatus::Aborted)` (i.e., the deletion never committed and the row remains live and modifiable).

By contrast, `classify_vacuum_slots` only adds a slot to `aborted_xmax_slots` when `matches!(st.statuses.get(&xmax), Some(TxnStatus::Aborted))` (line 472). If a page ever contains a non-zero `xmax` not present in `st.statuses` (for instance, from an incomplete recovery state or a `TxnId` dropped from `statuses`), `vacuum` will never clear that `xmax`, leaving `active_delete_count > 0` and permanently disabling the all-visible fast path on that page even though every reader considers the delete aborted. (The same asymmetry exists in `is_dead_locked` for `xmin` not in `st.statuses`: it is invisible to every snapshot, yet never reclaimed.)

### Steps to Reproduce

1. Construct a `PaxLeaf` with a committed slot `(xmin = T1, xmax = TxnId(9999))` where `T1` is `Committed` in `TxnManager` and `TxnId(9999)` is absent from `TxnManager::statuses`.
2. Call `txn_mgr.is_visible(T1, TxnId(9999), &snap)` -> returns `true` (slot is live).
3. Call `txn_mgr.classify_vacuum_slots(&leaf, gc_horizon)` -> both `dead_slots` and `aborted_xmax_slots` are empty; `vacuum` leaves `active_delete_count == 1` indefinitely.

### Recommended Fix

Match `Some(TxnStatus::Aborted) | None` in `classify_vacuum_slots` (for `!xmax.is_none()`) so vacuum's classification is consistent with `is_visible_locked` and `check_modifiable`.

---

## S4 — `Drop for HintSweeper` Calls `.lock().unwrap()` (Double-Panic Process Abort Risk)

- **Location**: `src/mvcc/hint_sweeper.rs:365-375`
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`HintSweeper::drop` locks `self.shared.queue` via `.lock().unwrap()`. If `queue` was ever poisoned (e.g., a thread panicked while holding `queue`), dropping `Database` / `HintSweeper` during stack unwinding panics inside `Drop`, causing an immediate process abort (`fatal runtime error: panic in a destructor during cleanup`).

### Steps to Reproduce

1. Poison `HintSweeperShared::queue` on any thread.
2. Drop the owning `HintSweeper` / `Database` while unwinding from a panic -> process aborts instead of cleanly joining the worker thread.

### Recommended Fix

Use `let _q = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());` inside `Drop for HintSweeper`.

---

## S5 — Transient Background Pins Can Trigger `Error::BufferPoolFull` on Small Buffer Pools

- **Locations**:
  - `src/storage/buffer_pool.rs:250-279` (`try_fetch_write_if_quiet`)
  - `src/storage/buffer_pool.rs:200-217` (`acquire_victim_frame`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`try_fetch_write_if_quiet` increments `pin_count` (`0 -> 1`) under `state.lock()` even before checking whether `data.try_write()` will succeed or whether the page is a `PaxLeaf`. On a small buffer pool (e.g., `buffer_pool_pages: 16`) where `N - 1` frames are concurrently pinned by active transactions, the background sweeper temporarily pinning the last unpinned frame causes `acquire_victim_frame` to see all `N` frames pinned and return `Err(Error::BufferPoolFull)` to a foreground query loading a non-resident page.

### Steps to Reproduce

1. Configure a `Database` with `buffer_pool_pages: 16` and `HintSweeperConfig { enabled: true, sweep_interval_ms: 1, .. }`.
2. Hold 15 concurrent page pins (e.g., active point reads/writes across 15 distinct pages) while a 16th resident page is sampled by the background sweeper.
3. Concurrently fetch a 17th non-resident page from disk: if the sweep pin overlaps `acquire_victim_frame`, the foreground call fails with `Error::BufferPoolFull`.

### Recommended Fix

Avoid pinning non-`PaxLeaf` frames (also fixes F2), and consider leaving a small unpinned headroom or skipping background sweeps when free/unpinned frame count is critically low.

---

## S6 — Periodic Resident Sweeps Take Exclusive Write Latches on Hot Non-Leaf Pages and Skew `pages_inspected`

- **Locations**:
  - `src/storage/buffer_pool.rs:283-302` (`sample_resident_pages`)
  - `src/mvcc/hint_sweeper.rs:162-177` (`try_stamp_page_if_quiet`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

Independent of the `Error::PagePinned` failure on `Overflow` pages (F2), `sample_resident_pages` returns every resident page with `page_id >= 2`, and `try_stamp_page_if_quiet` acquires an **exclusive** `RwLock` write latch (`try_fetch_write_if_quiet`) on `BTreeInternal`, `IndexInternal`, `IndexLeaf`, `Overflow`, and `Free` pages solely to read `PageHeader::page_type` and return `NoOp`.

This periodically blocks concurrent OLTP readers descending hot B+ tree roots/internal nodes and secondary index roots, and inflates `HintSweeperStats::pages_inspected` with non-leaf pages that can never be hinted.

### Steps to Reproduce

1. Create a database with secondary indexes and/or deep B+ trees (producing resident `BTreeInternal`, `IndexInternal`, and `IndexLeaf` pages) and `enabled: true, sweep_interval_ms: 5`.
2. Let the database sit idle for 50 ms after all leaves are already hinted.
3. Observe `db.hint_sweeper_stats().pages_inspected` rising continuously across non-leaf pages while `pages_hinted` stays flat.

### Recommended Fix

Store `page_type: AtomicU8` on each `BufferPool` `Frame` (updated on load/init/replace/reclaim) and filter `page_type == PageType::PaxLeaf` in `sample_resident_pages` and inside `try_fetch_write_if_quiet` before pinning or taking a write latch.

---

## S7 — `HintStampPlan::exact_max_commit_ts` Is Not Exact When Produced by `plan_hint_stamps` & Dead Public API `clear_aborted_xmax_slots`

- **Locations**:
  - `src/mvcc/txn.rs:50-65, 487-565` (`HintStampPlan`, `plan_hint_stamps`)
  - `src/page/pax_leaf.rs:1628-1662` (`PaxLeafMut::clear_aborted_xmax_slots`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

1. `HintStampPlan`'s doc comment states:
   ```rust
   /// Exact max `commit_ts` across all occupied slots (valid when `all_slots_committed` is true).
   pub exact_max_commit_ts: u64,
   ```
   However, `TxnManager::plan_hint_stamps` (lines `496-502` and `551-564`) skips already-hinted slots when `cur_max_ts > 0` and still sets `all_slots_committed: true` with `exact_max_commit_ts: cur_max_ts.max(max_commit_ts)`. If the slot that originally raised `cur_max_ts` was later cleared (without tightening `max_commit_ts`), `exact_max_commit_ts` returned by `plan_hint_stamps` is only a conservative upper bound, not the exact max. Currently only `plan_hint_stamps_exact` is passed to `set_max_commit_ts`, making this a latent API trap for external/future callers of `pub fn plan_hint_stamps`.
2. `PaxLeafMut::clear_aborted_xmax_slots` (`src/page/pax_leaf.rs:1630`) is a newly added `pub` method with zero callers anywhere in the codebase or tests (`btree/mod.rs` uses `classify_vacuum_slots` + `clear_xmax` instead).

### Recommended Fix

Make `exact_max_commit_ts: Option<u64>` (returning `None` from `plan_hint_stamps` and `Some(...)` from `plan_hint_stamps_exact`), and either remove `clear_aborted_xmax_slots` or add unit tests if it is intended as a supported public helper.

---

## S8 — `Database::latest_commit_ts()` Exposes Uncommitted In-Flight `commit_ts`, Creating a Visibility/Cursor Gap with `snapshot_zset` / `diff_zset`

- **Locations**:
  - `src/mvcc/txn.rs:194-225` (`latest_commit_ts`, `commit`)
  - `src/db.rs:280-282, 996-1035` (`latest_commit_ts`, `snapshot_zset`)
- **Status at `HEAD` (`1b27466`)**: Fixed in commit `6424f75` (`latest_commit_ts()` changed to return `st.published_commit_ts`).

### Description

At commit `95cd019`, `TxnManager::commit` increments `st.next_commit_ts` before flushing `TxnCommit` to WAL, and `TxnManager::latest_commit_ts()` returns `st.next_commit_ts.saturating_sub(1)`.

While a transaction `T1` is in `wal.flush_up_to(lsn)` with assigned `commit_ts = K`:
- `db.latest_commit_ts()` already returns `K`, even though `T1`'s status is still `TxnStatus::Active`.
- A caller that reads `let ts = db.latest_commit_ts();` and then calls `db.snapshot_zset(tid, ts, ...)` (which does **not** acquire `commit_order_lock`) sees a snapshot at `K` that **excludes `T1`** (still `Active`).
- If the caller then uses `ts = K` as `from_ts` in subsequent `db.diff_zset(tid, K, new_ts, ...)` calls (which filters `*commit_ts > from_ts`), **`T1`'s changes at `commit_ts == K` are permanently skipped** by both the initial snapshot and every subsequent delta!

### Steps to Reproduce

1. Begin `T1`, insert a row, and start `T1.commit()` with `sync_on_commit = true` (slow fsync) so `T1` pauses in `wal.flush_up_to` after incrementing `next_commit_ts` to `2` (`commit_ts = 1`).
2. Concurrently call `let ts = db.latest_commit_ts();` -> returns `1`.
3. Call `db.snapshot_zset(tid, ts, None, false)?` while `T1` is still flushing WAL -> returns 0 rows (`T1` is still `Active`).
4. Wait for `T1.commit()` to finish (`commit_ts = 1`).
5. Call `db.diff_zset(tid, ts, db.latest_commit_ts(), None, false)?` -> returns 0 rows because `1 > 1` is false. `T1`'s row was missed by both `snapshot_zset` and `diff_zset`.

### Recommended Fix

Return the highest contiguously published commit timestamp (`published_commit_ts`, as implemented in `6424f75`) from `latest_commit_ts()`.

---

## S9 — Minor Boundary & Configuration Clamping Quirks

- **Locations**:
  - `src/btree/mod.rs:1296` (`sweep_table_hints`)
  - `src/mvcc/hint_sweeper.rs:101, 240, 321-325` (`CandidateQueue::new`, `HintSweeper::start`, `on_point_read_unhinted_leaf`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Notes

1. **Half-open range in `sweep_table_hints`**: `collect_leaves_locked(bp, table, RowId(0)..RowId(u64::MAX))` excludes `RowId(u64::MAX)` (consistent with other scans in `fdb`, practically unreachable via monotonic `RowId` allocation).
2. **Silent configuration clamping**: `CandidateQueue::new` silently raises `max_queue_len < 16` up to `16` (`max_len.max(16)`), and `HintSweeper::start` silently raises `sweep_interval_ms == 0` to `1 ms` without documenting or returning an error.
3. **`point_get` with `enabled: false, quiet_read_stamping: true`**: `point_get_with_sweeper` calls `on_point_read_unhinted_leaf` -> `enqueue_page`, which is a no-op when `enabled == false`. Only Arrow scans (`scan_arrow` / `scan_arrow_streaming` / `snapshot_zset`) perform inline quiet-read stamping. This is intentional to avoid write-latch overhead on hot point reads, but worth stating clearly in `HintSweeperConfig::quiet_read_stamping` docs.
