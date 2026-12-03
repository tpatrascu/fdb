# Security & Correctness Review: Commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e`

- **Commit**: `95cd0195853e3c3f59cb31d629d2f93cc776f63e` (`implement Background & Quiet-Read Hint-Bit Sweeper`)
- **Scope**: All 18 files modified in commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e` and their interactions with MVCC visibility, WAL-before-data durability, crash recovery, buffer-pool latching/reclamation, and B+ tree maintenance.
- **Line references**: All file and line references below correspond to commit `95cd0195853e3c3f59cb31d629d2f93cc776f63e`.
- **Verification**: Findings were verified against a clean detached worktree at `95cd0195853e3c3f59cb31d629d2f93cc776f63e` (baseline `hint_sweeper_tests`: 8/8 passing) before removing the temporary worktree.

---

## F1 (Critical) — Failed Compaction Violates WAL-Before-Data and Resurrects Aborted Rows

- **Category**: Durability / Crash Recovery / Silent Data Corruption
- **Locations**:
  - `src/btree/mod.rs:549-607` (`insert_row_under_smo_write`)
  - `src/btree/mod.rs:1185-1255` (`vacuum_table_with_sweeper`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

Both `insert_row_under_smo_write` and `vacuum_table_with_sweeper` mutate the live buffer-pool frame (`guard`) **in-place** before `build_compacted(...)` and before logging `WalRecord::PageImage`:

1. Lines `549-560` / `1185-1196` call `guard.with_mut` to run `leaf.clear_slot(...)` and `leaf.clear_xmax(...)`, setting `frame.dirty = true` and collecting overflow page IDs in `freed_ovfs`.
2. Lines `567-578` / `1209-1221` call `plan_hint_stamps_exact` and then call `guard.with_mut` again to run `leaf.apply_xmin_hints(&hint_plan.hint_words, hint_plan.max_commit_ts)` (or `bump_max_commit_ts`), marking the live frame dirty **without calling `guard.bump_wal_lsn(hint_plan.max_commit_lsn)`**.
3. Only afterward do lines `579-603` / `1222-1250` invoke `build_compacted(...)` and `bp.wal().append(WalRecord::PageImage { ... })` and replace `guard`.

If `build_compacted(...)` returns an error (deterministically triggered by `ALTER TABLE ADD COLUMN` when expanding existing rows with a non-null default exceeds `page_size`, returning `Error::PageFull`) or `bp.wal().append(...)` fails (disk full / I/O error):

- **WAL-before-data violation & permanent resurrection of aborted rows**: When `sync_on_commit == false`, `guard` remains `dirty = true` in the buffer pool with `xmin_committed_hint` bits set and `max_commit_ts > 0`, while `frame.lsn` still reflects the pre-commit `InsertSlot` LSN (`< commit_lsn`). When the frame is later evicted by `flush_victim` (or flushed by `flush_all`), `wal.sync_up_to(frame.lsn)` does **not** sync `TxnCommit`. If a crash drops the unsynced `TxnCommit` tail, crash recovery marks the transaction `Aborted`, but the on-disk `PaxLeaf` retains `xmin_committed_hint = 1`, `max_commit_ts > 0`, and `active_delete_count == 0`. Once `next_commit_ts` advances past `max_commit_ts`, `TxnManager::build_visibility` takes the $O(N/64)$ all-visible fast path and **permanently returns the aborted rows** on Arrow scans, while `point_get` (which checks `TxnManager::statuses`) returns `None`.
- **Unlogged `clear_slot`/`clear_xmax` & leaked overflow chains**: Any dead slots or aborted `xmax` marks cleared on `guard` prior to the failed `build_compacted` / `wal.append` remain mutated in the live dirty frame without a WAL record, and all overflow page IDs collected in `freed_ovfs` are dropped without being freed (permanently leaking them on disk once the dirty page flushes).
- **Unnecessary CoW clone on the happy path**: Even when compaction succeeds, mutating `guard` before `build_compacted` triggers a full-page Copy-on-Write clone whenever a concurrent Arrow scan holds a snapshot of `guard`—and because the guard condition is `hint_plan.slots_hinted > 0 || hint_plan.max_commit_ts > 0` instead of `hint_plan.needs_update`, it mutates `guard` on **every** compaction of any previously-hinted page even when zero hint bits changed.

### Steps to Reproduce

1. Open a `Database` with `page_size: 8192`, `buffer_pool_pages: 16`, `sync_on_commit: false`, and `hint_sweeper: HintSweeperConfig { enabled: false, quiet_read_stamping: false, ..Default::default() }`.
2. Create table `t(a INT64)` and commit transaction `T1` inserting 35 rows; record `commit_lsn = db.stats().current_lsn`. (With `sync_on_commit: false`, `TxnCommit` is not fsynced.)
3. Call `db.alter_table_add_column(t, ColumnDef::new("pad", DataType::VarChar, false).with_default(Value::VarChar("x".repeat(300))))`.
4. Call `db.vacuum(t)` (or attempt another insert into `t`). It fails with `Err(Error::PageFull { .. })` inside `build_compacted`, after `guard.with_mut` already stamped `xmin_committed_hint` and `max_commit_ts = 1` onto the live frame without bumping `frame.lsn`.
5. Force eviction of `t`'s dirty leaf frame (e.g., create a second table and insert 24 overflow rows of 3,000 bytes each to cycle the 16-frame buffer pool).
6. Inspect `data.pax`: `t`'s leaf page is now on disk with `all_occupied_xmin_hinted() == true` and `max_commit_ts() == 1`, despite `vacuum` returning `Err` and `frame.lsn < commit_lsn`.
7. Simulate crash loss of the unsynced WAL records by truncating `wal.log` immediately before the `TxnCommit` frame at `commit_lsn`.
8. Reopen the database, commit one unrelated transaction on another table (advancing `next_commit_ts` past `1`), and read `t`:
   - `reader.get(t, rids[0])` returns `Ok(None)` (`T1` is `Aborted`).
   - `reader.scan_all_arrow(t, None)` hits the fast path (`visibility_fast_path_hits += 1`) and returns **all 35 aborted rows**.

**Observed verification output at `95cd019`**:
```text
F1 VERIFIED: point_get=None, scan_all_arrow=35 (fast_path_hits +1)
```

### Recommended Fix

Never mutate the live buffer-pool `guard` before `build_compacted` and `wal.append` succeed:
- Stage `clear_slot`, `clear_xmax`, and `apply_xmin_hints` onto a detached copy (or pass the dead-slot/aborted-`xmax`/hint plans directly into `build_compacted` so the compacted `PageBuf` is built directly from an immutable `&PaxLeafRef`).
- Only install the new buffer via `guard.replace_buf(compacted, lsn)` **after** `bp.wal().append(WalRecord::PageImage)` succeeds.
- This simultaneously eliminates the WAL-before-data violation, the unlogged mutation/overflow leak on error, and the unnecessary CoW clone on the happy path.

---

## F2 (High) — Background Sweeper Pins Overflow Pages and Breaks `free_overflow_chain` with `Error::PagePinned`

- **Category**: Concurrency / Page Reclamation / Partial Rollback & Storage Leak
- **Locations**:
  - `src/storage/buffer_pool.rs:250-302` (`try_fetch_write_if_quiet`, `sample_resident_pages`)
  - `src/storage/buffer_pool.rs:543-569` (`free_overflow_chain`, `ensure_unpinned`)
  - `src/mvcc/hint_sweeper.rs:162-177, 413-422` (`try_stamp_page_if_quiet`, `background_sweep_loop`)
  - `src/db.rs:1230, 1543, 1648, 1764, 1928` (`vacuum`, `insert`, `update`, `add_weight`, `abort_internal` hold `checkpoint_gate.read()`)
  - `src/btree/mod.rs:605-607, 1148-1150, 1253-1255` (`free_overflow_chain` callers)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`HintSweeper` documents the invariant:
> Holds `checkpoint_gate.try_read()` around every quiet/background page pin so `drop_table`, `drop_index`, and `checkpoint()` never encounter `Error::PagePinned`.

However, `drop_table` and `drop_index` are **not** the only callers that require pages to be unpinned. `BufferPool::free_overflow_chain` also calls `ensure_unpinned`, returning `Err(Error::PagePinned(page_id))` if any frame in the chain has `pin_count != 0`. Its three callers—`Database::vacuum`, `insert_row_under_smo_write` (via `insert`/`update`/`add_weight`), and `TxnState::abort_internal` (`undo_row`)—all hold **`checkpoint_gate.read()`**, which runs **concurrently** with `HintSweeper`'s `checkpoint_gate.try_read()`.

Meanwhile:
1. `BufferPool::sample_resident_pages` returns **every** resident unpinned `PageId >= 2` regardless of `PageType`—including `PageType::Overflow`, `PageType::IndexLeaf`, `PageType::IndexInternal`, and `PageType::BTreeInternal`. (Stale `PageId`s left in `CandidateQueue` after a `drop_table` and recycled as overflow pages hit the same path.)
2. `try_stamp_page_if_quiet` calls `bp.try_fetch_write_if_quiet(page_id)` **before** inspecting `PageHeader::page_type`, incrementing `frame.pin_count` (`0 -> 1`) and taking the exclusive frame latch on the `Overflow` page.
3. If `free_overflow_chain` checks `ensure_unpinned` during that window, it fails immediately with `Err(Error::PagePinned(ovf_pid))`.

### Impact

- **`Transaction::abort()` / `undo_row`**: Fails mid-rollback with `Error::PagePinned`, aborting the `written_rows` undo loop and skipping `written_index_entries` cleanup—leaving remaining uncommitted rows/deletes un-undone on disk, leaking secondary index entries, and permanently leaking overflow pages already detached from the leaf `PageImage`.
- **`Database::vacuum()`**: Fails mid-table with `Error::PagePinned`, leaving remaining leaves un-vacuumed, skipping secondary index pruning, and permanently leaking remaining overflow chains in `freed_ovfs`.
- **`insert`/`update`/`add_weight` (`insert_row_under_smo_write`)**: Fails the user write with `Error::PagePinned` and marks the transaction `abort_only = true` **after** the compacted `PageImage` (without the overflow pointers) was already WAL-logged and installed, permanently leaking the overflow chain.

### Steps to Reproduce

**Deterministic `BufferPool`-level proof**:
1. Create a `BufferPool` (32 frames, 8 KiB pages) and allocate an overflow chain via `let ovf_head = bp.write_overflow_chain(TableId(1), &vec![0xAA; 16_000])?;`.
2. Call `bp.sample_resident_pages(&mut 0, 32)` and verify `ovf_head` is returned.
3. Call `let _guard = bp.try_fetch_write_if_quiet(ovf_head).unwrap();` (simulating `try_stamp_page_if_quiet` before the `PageType::PaxLeaf` check).
4. Call `bp.free_overflow_chain(ovf_head, wal.current_lsn())` -> returns `Err(Error::PagePinned(ovf_head))`.

**End-to-end `Database` proof**:
1. Open a `Database` with `page_size: 8192`, `buffer_pool_pages: 32`, `sync_on_commit: false`, and `hint_sweeper: HintSweeperConfig { enabled: true, quiet_read_stamping: false, sweep_interval_ms: 1, max_queue_len: 1024, batch_pages_per_tick: 32 }`.
2. Create 8 tables `blobs_0..blobs_7` with a `VarBytes` column.
3. Spawn 8 worker threads; in a loop, each thread begins a transaction, inserts two 2,500-byte values (allocating overflow pages), and calls `txn.abort()`. (Because `abort` never enqueues to `CandidateQueue`, the sweeper periodically runs `sample_resident_pages` every 1 ms.)
4. Within ~1–2 seconds (~800 aborts), a worker's `txn.abort()` fails with `Err(Error::PagePinned(...))`.

**Observed verification output at `95cd019`**:
```text
F2a VERIFIED deterministically: sample_resident_pages -> try_fetch_write_if_quiet -> free_overflow_chain => PagePinned(PageId(2))
F2 END-TO-END VERIFIED: worker 4 Transaction::abort() failed with Error::PagePinned(PageId(22))!
aborts=798 sweeper_stats=HintSweeperStats { pages_inspected: 4154, ..., skipped_busy_pages: 2232 } hit=true
```

### Recommended Fix

1. Track page type (or a `is_pax_leaf` atomic/metadata bit) on `Frame` or check `PageType::PaxLeaf` inside `try_fetch_write_if_quiet` (e.g., `try_fetch_leaf_write_if_quiet`) **before** incrementing `pin_count`—or acquire `data.try_write()` before pinning, or skip non-`PaxLeaf` frames in `sample_resident_pages`.
2. Note that even checking `PageType` inside `try_fetch_write_if_quiet` requires acquiring `data.try_write()` under `state.lock()` (only non-blocking `try_write`, so no lock-order deadlock!) before incrementing `pin_count`—or storing `page_type: AtomicU8` in `Frame` updated whenever a page is loaded/initialized/replaced—so `Overflow` pages are **never** pinned by `HintSweeper` (neither via `sample_resident_pages` nor via recycled `CandidateQueue` IDs).

---

## F3 (High) — Concurrent `TxnManager::commit` Violates `all_visible_ts` Snapshot Isolation

- **Category**: MVCC Correctness / Snapshot Isolation Violation
- **Locations**:
  - `src/mvcc/txn.rs:162-180` (`TxnManager::begin`)
  - `src/mvcc/txn.rs:200-239` (`TxnManager::commit`)
  - `src/mvcc/txn.rs:662-674` (`TxnManager::build_visibility`)
- **Status at `HEAD` (`1b27466`)**: Fixed in commit `6424f75` (`reserve_commit_ts` added `|| st.committing.contains_key(&txn_id)`).

### Description

`TxnManager::commit(&self, txn_id, wal)` is a public `&self` API that guards against double-commit solely by checking:
```rust
if st.statuses.get(&txn_id) != Some(&TxnStatus::Active) {
    return Err(Error::TxnNotActive(txn_id));
}
let ts = st.next_commit_ts;
st.next_commit_ts += 1;
st.committing.insert(txn_id, ts);
```
Because `st.statuses[txn_id]` remains `TxnStatus::Active` while the WAL append/flush is in flight, and `st.committing.contains_key(&txn_id)` is never checked, a second concurrent call to `txn_mgr.commit(txn_id, wal)`:

1. Passes the `Active` check, allocates a **higher** timestamp `ts2 = ts1 + 1`, and **overwrites** `st.committing[txn_id]` from `ts1` to `ts2`—erasing `ts1` from `st.committing` while the first commit is still committing at `ts1`.
2. Any concurrent `TxnManager::begin()` now computes `read_ts = ts2`, `min(st.committing.values()) = ts2`, and therefore `all_visible_ts = ts2 - 1 == ts1`, while recording `txn_id` in `snap.active_txns`.
3. When the first commit completes and records `Committed { commit_ts: ts1 }`, hint stamping sets `leaf.max_commit_ts = ts1` and `all_occupied_xmin_hinted() == true`.
4. `build_visibility(&leaf, &snap)` evaluates `leaf.max_commit_ts() <= snap.all_visible_ts` (`ts1 <= ts1` -> `true`) and takes the fast path, **exposing `txn_id`'s rows to `snap` even though `snap.active_txns.contains(&txn_id)` and `is_visible(txn_id, NONE, &snap) == false`**.

Additionally, on WAL flush error after `wal.append` succeeded (`src/mvcc/txn.rs:233-237`), `st.committing.remove(&txn_id)` clears `committing` and leaves `txn_id` `Active`, even though `WalRecord::TxnCommit { txn_id, commit_ts }` was already appended to the WAL buffer.

### Steps to Reproduce

1. Create a `TxnManager::new(TxnId(1), 1, HashMap::new())` and `WalManager` with `sync_on_flush = true`.
2. Begin `T1`, insert a row with `xmin = T1` into a `PaxLeaf`.
3. Spawn two threads both calling `txn_mgr.commit(T1, &wal)` concurrently while the main thread repeatedly calls `txn_mgr.begin()` (collecting snapshots where `snap.active_txns.contains(&T1)`).
4. After both commits join, run `plan_hint_stamps` + `apply_xmin_hints` on the leaf.
5. For each collected snapshot, compare `txn_mgr.is_visible(T1, TxnId::NONE, &snap)` against `txn_mgr.build_visibility(&leaf, &snap)`: within ~100–200 rounds, a snapshot has `is_visible == false` yet `build_visibility` sets `used_fast_path == true` and returns the slot.

**Observed verification output at `95cd019`**:
```text
F3 VERIFIED on round 90: r1=Ok((181, Lsn(182))) r2=Ok((182, Lsn(181))) snap.read_ts=182 snap.all_visible_ts=181 leaf.max_commit_ts=181 -> is_visible=false BUT fast_path returned row!
```

### Recommended Fix

Reject `commit(txn_id)` if `st.committing.contains_key(&txn_id)` (as implemented later in `6424f75`'s `reserve_commit_ts`), and ensure failed WAL flushes after `wal.append` do not leave `txn_id` re-committable under a second `commit_ts`.

---

## F4 (Medium) — Leaf Split Overwrites Concurrent Hint Stamps with Stale Page Images

- **Category**: Concurrency / Stale Image Overwrite
- **Locations**:
  - `src/btree/mod.rs:609-673` (`insert_row_under_smo_write` Step 2)
  - `src/mvcc/hint_sweeper.rs:162-200` (`try_stamp_page_if_quiet`)
- **Status at `HEAD` (`1b27466`)**: Fixed in commit `1b27466` (holds exclusive `left_guard` and `next_guard` from snapshot through installation).

### Description

`HintSweeper` intentionally does not acquire `table.smo_lock`. In `insert_row_under_smo_write` Step 2:

1. Lines `611-618` acquire `bp.fetch_read(leaf_id)`, build `left_buf` and `right_buf`, and immediately **drop** the read guard.
2. Lines `621-629` acquire `bp.fetch_read(old_next_leaf)`, copy it into `next` with updated `prev_leaf`, and immediately **drop** the read guard.
3. Between dropping those guards and calling `bp.replace_page(page_id, buf, split_lsn)` at line `670`, both `leaf_id` and `old_next_leaf` are unpinned (`pin_count == 0`).
4. `HintSweeper` (background or quiet-read) can stamp newly committed hint bits onto `leaf_id` or `old_next_leaf` and call `bump_wal_lsn(commit_lsn)` during this window—only for `bp.replace_page` to clobber the frame with the pre-stamp image (silently losing the stamped hints and overwriting `frame.lsn` with `split_lsn`).

### Steps to Reproduce

1. Have a nearly-full leaf `L1` with a right neighbor `L2` (`old_next_leaf`) containing unhinted committed rows.
2. Pause a writer performing a split of `L1` right after `bp.fetch_read(old_next_leaf)` drops its read guard and before `bp.replace_page(old_next_leaf, next, split_lsn)`.
3. Allow `HintSweeper` to run `try_stamp_page_if_quiet(L2)` (succeeds and increments `pages_hinted`).
4. Resume the split: `bp.replace_page(L2, next, split_lsn)` overwrites `L2` with the unhinted snapshot `next`.

### Recommended Fix

Hold exclusive write guards on `leaf_id` and `old_next_leaf` across split image construction, WAL append, and replacement (as done in `1b27466`).

---

## F5 (Medium) — Resident Clock Sweep Starvation and Silently Dropped Busy Candidates

- **Category**: Liveness / Starvation / Performance Regression
- **Locations**:
  - `src/mvcc/hint_sweeper.rs:387-424` (`background_sweep_loop`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`background_sweep_loop` contains two compounding liveness defects:

1. **Busy candidates are permanently dropped** (`src/mvcc/hint_sweeper.rs:408`): `shared.try_stamp_page_if_quiet(pid, StampSource::Background)` discards its `StampOutcome`. If a leaf is temporarily busy when popped (e.g., pinned by a reader, shared with an Arrow snapshot, or blocked by `checkpoint()`), it is never re-enqueued.
2. **Periodic resident clock sweep is starved by light write traffic** (`src/mvcc/hint_sweeper.rs:389-397, 413`): The comment states:
   > On periodic timer ticks when the candidate queue was empty, sweep a small clock slice of resident buffer pool frames so pages missed under heavy queue load are still stamped.
   
   However, the fallback is gated on `if timed_out && batch.is_empty()`. Whenever any commit enqueues a page more frequently than `sweep_interval_ms` (default 100 ms, i.e., **>10 commits/sec**—precisely when queue overflow or busy contention occurs), `wake_cv.wait_timeout` is woken early (`timed_out == false`) or bypassed because `!q.is_empty()` (`timed_out = false`). Thus the periodic resident sweep **never runs** under any sustained write workload.

### Steps to Reproduce

1. Open a `Database` with `buffer_pool_pages: 128`, `hint_sweeper: HintSweeperConfig { enabled: true, quiet_read_stamping: false, sweep_interval_ms: 80, max_queue_len: 16, batch_pages_per_tick: 16 }`.
2. Create 25 tables (`t_0..t_23` + `target`) plus a table `noisy`.
3. In one transaction, insert 1 row into each of the 25 tables and commit (exceeding `max_queue_len = 16`, so 9 leaf pages are dropped from `CandidateQueue`).
4. Run 25 small commits on `noisy` spaced 15 ms apart (400 ms total = 5× `sweep_interval_ms`).
5. Scan all 25 tables with a new transaction and inspect `visibility_slow_path_scans`: the 9 overflowed tables remain permanently unhinted and still take the slow path.

**Observed verification output at `95cd019`**:
```text
F4 VERIFIED: after 400ms (5x sweep_interval_ms), 9/25 tables STILL missed fast path due to resident sweep starvation!
```

### Recommended Fix

Track elapsed wall-clock time since the last resident sweep (`last_resident_sweep: Instant`) and run a resident clock slice whenever `last_resident_sweep.elapsed() >= interval` regardless of whether `CandidateQueue` was active. Optionally re-enqueue `StampOutcome::Busy` pages with bounded retry or rely on the non-starving periodic resident sweep.

---

## F6 (Medium) — Leaf Splits Drop Migrated Sibling Pages from `written_leaf_pages`

- **Category**: Correctness / Hint Coverage
- **Locations**:
  - `src/db.rs:1584-1607, 1656-1665, 1742-1776` (`TxnState::written_leaf_pages`)
  - `src/btree/mod.rs:515-675` (`insert_row_under_smo_write`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

`TxnState` tracks candidate leaves to enqueue on commit in `written_leaf_pages: HashSet<PageId>`, recording only the single `outcome.page_id` returned by `insert_row`, `update_row`, or `add_weight`.

If transaction `T1` inserts uncommitted rows onto leaf `L1` (`T1.written_leaf_pages = {L1}`), and another transaction `T2` triggers a split of `L1` into `L1` (left) and `L2` (right):
- Half of `T1`'s uncommitted rows migrate onto `L2`.
- When `T2` commits, the background sweeper inspects `L2` while `T1` is still `Active`, so `T1`'s slots on `L2` cannot be hinted.
- When `T1` later commits, `T1` only enqueues `L1`—**never `L2`**.
- Combined with F5 (starvation of the periodic resident sweep), `L2` stays unhinted until an Arrow scan hits the slow path.

### Steps to Reproduce

1. Open a `Database` with `page_size: 8192`, `enabled: true`, `quiet_read_stamping: false`, `sweep_interval_ms: 60_000` (isolating `CandidateQueue`).
2. Create table `split_t(s VARCHAR)`. Commit `T0` with 4 rows of ~400 bytes each on the single root leaf `L1` (record `first_rid`).
3. Begin `T1` and insert 10 rows of ~400 bytes each (all land on `L1`; `T1.written_leaf_pages == {L1}`).
4. Begin `T2`, update `first_rid` to an 1,800-byte string (forcing a 50/50 split of `L1` into `L1` + `L2`, migrating `T1`'s higher-`RowId` rows to `L2`), and commit `T2`. Wait 50 ms for the sweeper to drain `T2`'s pages.
5. Commit `T1` and wait 50 ms for the sweeper to drain `T1`'s `written_leaf_pages`.
6. Scan `split_t` with a new transaction: `batches.len() == 2` and `visibility_slow_path_scans` increases by `1` because `L2` was never enqueued after `T1` committed.

**Observed verification output at `95cd019`**:
```text
F5 VERIFIED: scanned 2 leaves after T1 commit + bg drain; slow_path_scans=1
```

### Recommended Fix

Fixing F5 (non-starving periodic resident sweep) ensures migrated siblings are caught automatically on the next sweep tick. Additionally, `insert_row_under_smo_write` can enqueue `right_page_id` (or both halves) after a split whenever the split leaf contains uncommitted slots, or when `T1` has `quiet_read_stamping` / periodic resident sweeps enabled.

---

## F7 (Medium) — Unbounded `batch_pages_per_tick` Allocation DoS and Silent Thread-Spawn Failure

- **Category**: Security / Denial of Service / Configuration Validation
- **Locations**:
  - `src/mvcc/hint_sweeper.rs:239-248` (`HintSweeper::start`)
  - `src/mvcc/hint_sweeper.rs:378-379` (`background_sweep_loop`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

1. Unlike `CandidateQueue::new` (which caps initial capacity via `max_len.min(1024)`) and `Database::open` (which validates `page_size`), `HintSweeper::start` passes `config.batch_pages_per_tick.max(1)` without any upper bound into `background_sweep_loop`, which immediately executes:
   ```rust
   let mut batch = Vec::with_capacity(batch_size);
   ```
   A large `batch_pages_per_tick` (e.g., `usize::MAX`, or an untrusted/misconfigured value such as `1 << 30`) triggers an immediate `capacity overflow` panic or OOM abort inside `fdb-hint-sweeper`.
2. Furthermore, `HintSweeper::start` silently discards thread-spawn errors via `.ok()` (`src/mvcc/hint_sweeper.rs:245`) while leaving `self.config.enabled == true`. If the worker thread either fails to spawn or panics on startup, `enqueue_page` / `enqueue_pages` continue locking `queue` and allocating entries up to `max_queue_len` with no consumer to ever drain them.

### Steps to Reproduce

1. Open a `Database` with `HintSweeperConfig { enabled: true, quiet_read_stamping: false, sweep_interval_ms: 10, max_queue_len: 64, batch_pages_per_tick: usize::MAX }`.
2. Create a table, insert a row, commit, and wait 50 ms.
3. The `fdb-hint-sweeper` thread immediately panics with `capacity overflow` at `Vec::with_capacity`, and `db.hint_sweeper_stats().pages_hinted` remains `0` permanently while `enqueue_pages` keeps filling `CandidateQueue`.

**Observed verification output at `95cd019`**:
```text
thread 'fdb-hint-sweeper' panicked at library/alloc/src/raw_vec/mod.rs:28:5:
capacity overflow
```

### Recommended Fix

- Validate or clamp `batch_pages_per_tick` (e.g., `batch_pages_per_tick.clamp(1, bp.capacity().max(1).min(4096))`) and cap `Vec::with_capacity(batch_size.min(1024))`.
- If `thread::Builder::spawn` fails, either return an error from `Database::open` or mark an `active: AtomicBool` flag false so `enqueue_page`/`enqueue_pages` become no-ops instead of leaking queue memory.

---

## F8 (Medium) — Unvalidated `PaxLeaf` Bounds Poison Frame `RwLock` on Crafted Pages, `try_with_mut_inplace` Corrupts Length on Panic, and `apply_xmin_hints` Lacks Release Bounds Check

- **Category**: Security / Robustness / Panic Safety
- **Locations**:
  - `src/page/pax_leaf.rs:219-229, 390-405` (`PaxLeafRef::new`, `all_occupied_xmin_hinted`, `hinted_xmin_count`)
  - `src/mvcc/hint_sweeper.rs:178-198` (`try_stamp_page_if_quiet`)
  - `src/page/mod.rs:150-164` (`PageBuf::try_with_mut_inplace`)
  - `src/page/pax_leaf.rs:1524-1531` (`PaxLeafMut::apply_xmin_hints`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

Three related defensive-programming / untrusted-input issues were introduced or exposed by this commit:

1. **Crafted valid-CRC `PaxLeaf` panics and poisons buffer-pool frame `RwLock`**: `PaxLeafRef::new` only checks `PageHeader::read_from` and `hdr.page_type == PageType::PaxLeaf`; it never verifies that `slot_capacity`, `num_columns`, `bitmaps_start()`, `bitmap_words()`, or `system_arrays_start()` fit within `buf.len()`. On a crafted/corrupted database file whose page carries a valid CRC32C (e.g., `slot_capacity = u16::MAX`, `num_columns = 1000`), `PaxLeafRef::new` returns `Ok(leaf)`, and the subsequent call to `all_occupied_xmin_hinted()`, `hinted_xmin_count()` (including in `pax-inspect`), or `plan_hint_stamps(&leaf)` **panics** inside `aligned_slice` (`assert!(end <= buf.len())`). When this runs inside `HintSweeperShared::try_stamp_page_if_quiet`, the background thread panics **while holding `PageWriteGuard` (`frame.data.write()`)**, permanently poisoning that buffer-pool frame's `RwLock` and cascading panics to every thread that later reads, writes, or flushes the frame.
2. **`PageBuf::try_with_mut_inplace` leaves a 0-byte buffer on panic**: Lines `151-156` replace `self.inner` with an empty `Buffer::from_vec(Vec::new())` before calling `f(mutable.as_slice_mut())`. If `f` panics and is caught (`catch_unwind`), `self.inner` is left permanently empty (`len == 0`), violating `PageBuf` size invariants and causing panics on any subsequent slice/header access.
3. **`PaxLeafMut::apply_xmin_hints` omits release-mode length validation**: Line `1526` uses `debug_assert_eq!(hints.len(), hint_words.len())`, which is compiled out in `--release`. Passing a shorter `hint_words` slice silently leaves upper bitmap words un-hinted while still bumping `max_commit_ts`, and passing a longer slice silently drops trailing hint words.

### Steps to Reproduce

1. **Crafted `PaxLeaf` panic**: Construct an 8,192-byte `PageBuf` with a valid `PageType::PaxLeaf` header, write `u16::MAX` to bytes `56..58` (`slot_capacity`), `1u16` to `58..60` (`occupied_count`), `1000u16` to `60..62` (`num_columns`), and call `stamp_page_checksum`. `PaxLeafRef::new(&buf)` returns `Ok(leaf)`, and `leaf.all_occupied_xmin_hinted()` panics with `aligned_slice out of bounds: 16288 > 8192`.
2. **`try_with_mut_inplace` panic corruption**: Create `let mut buf = PageBuf::new(8192);`, invoke `buf.try_with_mut_inplace(|_| panic!("boom"))` inside `std::panic::catch_unwind`, and observe `buf.len() == 0`.

**Observed verification output at `95cd019`**:
```text
thread '...' panicked at src/page/mod.rs:213:5:
aligned_slice out of bounds: 16288 > 8192
F6a VERIFIED: PageBuf::try_with_mut_inplace left PageBuf empty (len=0) after panic
F6b VERIFIED: crafted valid-CRC PaxLeaf panics inside all_occupied_xmin_hinted()
```

### Recommended Fix

- Validate `PaxLeaf` structural invariants (header length, `num_columns`, `slot_capacity`, `bitmaps_start + 3 * bitmap_stride <= buf.len()`, `system_arrays_start + 4 * sys_array_stride <= buf.len()`, `heap_lower <= heap_upper <= buf.len()`) inside `PaxLeafRef::new` and `PaxLeafMut::open`, returning `Err(Error::CorruptPage { .. })` instead of panicking.
- Use a drop guard in `PageBuf::try_with_mut_inplace` (and `with_mut_tracked`) to restore `self.inner = Buffer::from(mutable)` even on unwind.
- Replace `debug_assert_eq!` in `PaxLeafMut::apply_xmin_hints` with a runtime `assert_eq!` (or return `Result<()>`).

---

## F9 (Low) — Explicit Sweep Metric Misattribution, Missing Structure Check, and Recursive `checkpoint_gate` Locking

- **Category**: Observability / Defensive Checks / Lock Discipline
- **Locations**:
  - `src/mvcc/hint_sweeper.rs:344-362` (`record_explicit_sweep`)
  - `src/btree/mod.rs:1289-1325` (`sweep_table_hints`)
  - `src/db.rs:1004-1035, 1091-1160` (`snapshot_zset`, `register_distinct_view_with_names`, `register_group_by_view_with_names`)
- **Status at `HEAD` (`1b27466`)**: Still open.

### Description

1. **Metric misattribution**: `HintSweeper::record_explicit_sweep` increments `self.shared.bg_pages_hinted` (`src/mvcc/hint_sweeper.rs:358`) for synchronous `Database::sweep_hints` / `sweep_all_hints` calls—even when `HintSweeperConfig::enabled == false` and no background thread exists.
2. **Missing structure-readiness check**: `sweep_table_hints` walks the B+ tree via `collect_leaves_locked` and mutates leaf pages without calling `table.ensure_structure_ready()?`, unlike `checkpoint()` and write paths that fail closed if a previous split failed (`structure_failed == true`).
3. **Recursive `checkpoint_gate` lock & `commit_order_lock` scope**: `Database::snapshot_zset`, `register_distinct_view_with_names`, and `register_group_by_view_with_names` hold `self.checkpoint_gate.read()` (and the view registration methods also hold `self.commit_order_lock.lock()`) while calling `snapshot_zset_locked` -> `scan_arrow_batches_with_sweeper` -> `sweeper.on_quiet_scan_leaf` -> `try_stamp_page_if_quiet` -> `self.checkpoint_gate.try_read()`. Re-entering `std::sync::RwLock` on the same thread fails with `WouldBlock` whenever a writer (`checkpoint`/`drop_table`) is waiting, and running quiet-read hint stamping while holding `commit_order_lock` unnecessarily extends the global commit-serialization critical section across exclusive page latches for every leaf of the source table.

### Steps to Reproduce

1. Open a `Database` with `HintSweeperConfig { enabled: false, quiet_read_stamping: false, ..Default::default() }`.
2. Create a table, insert 1 row, and commit.
3. Call `db.sweep_hints(tid)?` -> returns `pages_hinted == 1`, and `db.hint_sweeper_stats().bg_pages_hinted == 1` even though background sweeping is disabled.

**Observed verification output at `95cd019`**:
```text
F6c VERIFIED: synchronous sweep_hints incremented bg_pages_hinted even with enabled=false
```

### Recommended Fix

- Add a dedicated `explicit_pages_hinted` field (or keep `bg_pages_hinted` strictly for `StampSource::Background`).
- Call `table.ensure_structure_ready()?` at the start of `sweep_table_hints`.
- Pass `None` for `hint_sweeper` inside `snapshot_zset_locked` (or enqueue candidate pages asynchronously without inline `try_stamp_page_if_quiet` while holding `checkpoint_gate.read()` / `commit_order_lock`).
