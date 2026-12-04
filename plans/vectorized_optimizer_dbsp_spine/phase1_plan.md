# Phase 1 Implementation Plan: Storage Scan Upgrades

## Goal Description

Implement **Phase 1 (Storage Scan Upgrades)** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§3 & §11) to eliminate the four storage-scan bottlenecks that block multi-GB parallel HTAP without changing the on-disk `data.pax` or WAL formats:

1. **Concurrent `BufferPool` I/O & Scan-Resistant Eviction (§3.2):** Release `PoolState` across victim eviction flushes and disk reads using per-frame `FrameState::{Free, Ready, Evicting, Loading}` + `Condvar`, and add `FetchHint::{Oltp, BulkScan}` with a bounded 12.5% scan reuse ring so multi-GB scans never evict hot OLTP pages.
2. **Internal-Node Morsel Partitioning (§3.3):** Add `split_table_morsels(bp, table, range, target_morsels)` walking only internal B+ tree pages (zero leaf I/O for height $\ge 2$) to emit disjoint half-open `Range<RowId>` morsels plus approximate leaf and row counts for Phase 2/3 stats.
3. **Fence-Key Cursor Scans (§3.1):** Add `TableHandle::smo_epoch` and `PaxRangeCursor` to snapshot leaves in bounded chunks under brief `smo_lock.read()` holds, dropping `smo_lock.read()` before Arrow extraction, hint sweeping, and downstream callbacks, and re-descending cleanly by `max_key` if a concurrent split advances `smo_epoch`.
4. **Vectorized Leaf Extraction & Batch Coalescing (§3.4):** Replace the scalar slot loop in `copy_selected_rows` with Arrow 60's `arrow_select::filter::filter_record_batch` (dense), `arrow_select::take::take_record_batch` (selective), a bulk-copy detach path for 100%-visible leaves, and `StringViewArray`/`BinaryViewArray::gc()` compaction so returned batches never retain `page_buf` `Arc` references. Add `CoalescedPaxCursor` using `arrow_select::coalesce::BatchCoalescer` (default 4,096 rows).
5. **HTAP Concurrency & Regression Verification:** Add release-mode stress and deterministic tests verifying zero split starvation, zero missing/duplicate rows across splits, concurrent unlocked disk I/O, and OLTP hit-rate preservation under bulk scans.

---

## User Review Required

> [!IMPORTANT]
> **Key Design Decisions for Review:**
> 1. **Backward-compatible per-leaf `ArrowPaxBatch` APIs + new coalesced API:** Existing tests (e.g., [`src/db.rs`](file:///home/gigid/dev/fdb/src/db.rs#L3751) and [`tests/pax_page_tests.rs`](file:///home/gigid/dev/fdb/tests/pax_page_tests.rs#L252)) assert 1 `ArrowPaxBatch` per non-empty leaf (`batches.len() == 2`, `batches.len() > 1`) and `ArrowPaxBatch` exposes `pub page_id: PageId`. Therefore, `scan_arrow_batches` / `scan_arrow_batches_streaming` will remain per-leaf while gaining `PaxRangeCursor` (chunked `smo_lock`), `FetchHint::BulkScan`, and vectorized extraction; coalesced 4K–8K `RecordBatch` streaming is provided via the new `CoalescedPaxCursor` and `Transaction::scan_arrow_coalesced` / `OwnedTransaction::scan_arrow_coalesced` APIs (ready for Phase 3's `PaxMorselSource`).
> 2. **Bounded 12.5% BulkScan ring (not bare `ref_bit = false`):** Simply omitting `ref_bit = true` on `BulkScan` misses still lets Clock-Sweep's `clock_hand` wrap around and clear hot OLTP `ref_bit`s during long scans. Using a bounded reuse ring of `bulk_ring_cap = (cap / 8).max(2)` frames once `free_frames` is exhausted guarantees `BulkScan` never advances `clock_hand` across hot OLTP pages, preserving $\ge 87.5\%$ (and up to 100% when working set $\le 87.5\%$ of pool) OLTP hit rate.
> 3. **Scoped `PaxScanConfig` rather than premature Phase 4/5 `ExecutionConfig` fields on `DbConfig`:** `PaxRangeCursor` and `CoalescedPaxCursor` accept a lightweight `PaxScanConfig { cursor_chunk_leaves: 64, target_batch_size: 4096 }`. Full `ExecutionConfig` (including spill/memory/DBSP fields) will be added to `DbConfig` in Phases 3–4 when those fields are live.

---

## Proposed Changes

### Component 1: Concurrent `BufferPool` I/O & Scan-Resistant Eviction

#### [MODIFY] [buffer_pool.rs](file:///home/gigid/dev/fdb/src/storage/buffer_pool.rs)

1. **Add `FetchHint` and `FrameState`:**
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq)]
   pub enum FetchHint {
       /// Normal OLTP / point / internal-node / write access: marks frame hot (`ref_bit = true`).
       Oltp,
       /// Bulk OLAP / full-table leaf scan: scan-resistant eviction via bounded reuse ring.
       BulkScan,
   }

   #[derive(Debug, Clone, Copy, PartialEq, Eq)]
   enum FrameState {
       Free,
       Ready,
       Evicting { seq: u64 },
       Loading,
   }
   ```
   Store `frame_states: Vec<FrameState>`, `next_evict_seq: u64`, `bulk_ring: Vec<usize>`, and `bulk_hand: usize` inside `PoolState`, and add `io_cv: Condvar` and `bulk_ring_cap: usize` (`(cap / 8).max(2)`) on `BufferPool`.

2. **Unlocked `pin_frame` state machine:**

   ```mermaid
   stateDiagram-v2
       [*] --> Free
       Free --> Loading: claim free frame (pin=1, page_table.insert(P))
       Ready --> Evicting: dirty victim chosen (pin=1, keep old_pid in page_table)
       Ready --> Loading: clean victim chosen (pin=1, swap page_table old->P)
       Evicting --> Ready: flush error (pin=0, old_pid intact)
       Evicting --> Free: flush ok & P already loaded (pin=0, remove old_pid)
       Evicting --> Loading: flush ok (remove old_pid, insert P)
       Loading --> Free: disk read error (pin=0, remove P)
       Loading --> Ready: disk read ok & data installed (notify_all)
       Ready --> Free: reclaim_pages_locked
   ```

   Key concurrency invariants:
   - **Never hold `self.state` across WAL sync, `DiskManager` I/O, or blocking `frame.data` writes.**
   - **Concurrent miss deduplication:** When `page_id` is in `page_table` with `FrameState::Loading` or `FrameState::Evicting`, callers wait on `self.io_cv.wait(st)` and re-check `page_table` in a loop.
   - **No stale reads during dirty eviction:** `old_pid` remains in `st.page_table` under `FrameState::Evicting { seq }` until `flush_victim` finishes writing it to disk outside `st.lock()`. Any reader of `old_pid` waits until eviction completes before re-reading the newly flushed bytes from disk.
   - **No duplicate `page_table` entries after `Evicting`:** After `flush_victim` completes and `st` is re-acquired, remove `old_pid` and check `st.page_table.contains_key(&page_id)` before inserting `page_id`. If another thread loaded `page_id` concurrently, return `fid` to `st.free_frames` (`FrameState::Free`, `pin_count = 0`, `page_id = INVALID_PAGE_RAW`, `io_cv.notify_all()`) and retry the lookup loop.
   - **Clean visibility for `sample_resident` and `try_fetch_quiet`:**
     - During `Loading`, `frame.page_id` is set to `INVALID_PAGE_RAW` before releasing `st` and only published to `page_id.0` under `frame.data.write()` after `*data = loaded` is installed.
     - `try_fetch_quiet` checks `st.frame_states[fid] == FrameState::Ready` before attempting `try_write`.
     - `with_quiet_leaf_for_hint` remains compatible with `quiet_stamp_preserves_the_last_victim_for_demand_reads`: when evicting a clean victim, acquiring `frame.data.write()` outside `st.lock()` waits for any in-flight unpinned hint stamp to finish, and `frame.dirty`/`frame.lsn` are overwritten afterward so the discarded stamp cannot corrupt the newly loaded page.
   - **Error/failure cleanup:** If `disk.read_page(page_id)` fails during `Loading`, re-acquire `st`, remove `page_id`, reset `frame.page_id = INVALID_PAGE_RAW`, `frame.pin_count = 0`, `frame.dirty = false`, `st.frame_states[fid] = FrameState::Free`, push `fid` back to `st.free_frames`, and call `io_cv.notify_all()`.
   - **`replace_page` unlocked eviction & loading wait:** Waits on `io_cv` if `page_id` is currently `Loading`/`Evicting`; if `page_id` is absent and the chosen victim is dirty, evicts it outside `st.lock()` using the same `Evicting` transition; if `BufferPoolFull`, drops `st` before write-through (`wal.sync_up_to` + `disk.write_page_prechecksummed`).
   - **`flush_all` durability coordination:** Under `st.lock()`, snapshot `target_seq = st.next_evict_seq` and all `FrameState::Ready` `(PageId, usize)` entries. After flushing all dirty `Ready` frames, briefly lock `st` and wait on `io_cv` while any frame has `FrameState::Evicting { seq }` with `seq < target_seq`, then call `self.disk.sync()`. This guarantees every page that was dirty when `flush_all` began is on disk before `fsync`.

3. **Scan-resistant victim selection (`acquire_victim_frame_with_hint`):**
   - Keep `acquire_victim_frame(&self, st: &mut PoolState) -> Result<usize>` intact (selecting only `FrameState::Ready` frames with `pin_count == 0`, preserving existing unit test compatibility).
   - For `FetchHint::BulkScan`:
     1. If `st.free_frames` is non-empty, pop a free frame (allowing small tables to stay resident without eviction) and append `fid` to `st.bulk_ring` while `st.bulk_ring.len() < self.bulk_ring_cap`.
     2. Otherwise, scan `st.bulk_ring` from `st.bulk_hand`:
        - Remove any entry that is `FrameState::Free` or whose `ref_bit` is now `true` (promoted to hot by an OLTP access).
        - Select the first unpinned `FrameState::Ready` ring frame with `ref_bit == false`, advancing `st.bulk_hand` (does **not** touch `st.clock_hand` or any OLTP `ref_bit`).
     3. If `st.bulk_ring.len() < self.bulk_ring_cap`, claim one victim via `acquire_victim_frame(st)` and record it in `st.bulk_ring`.
     4. Fallback (only if all `bulk_ring` frames are simultaneously pinned by concurrent scanners): fall back to `acquire_victim_frame(st)`.
   - On `FetchHint::BulkScan` hit: do **not** modify `ref_bit`. On `BulkScan` miss completion: store `ref_bit = false`. On `FetchHint::Oltp` hit or miss: store `ref_bit = true`.
   - Expose:
     - `pub fn fetch_read_with_hint(&self, page_id: PageId, hint: FetchHint) -> Result<PageReadGuard<'_>>`
     - `pub fn fetch_arrow_snapshot_with_hint(&self, page_id: PageId, hint: FetchHint) -> Result<Buffer>`
     - Existing `fetch_read` and `fetch_arrow_snapshot` delegate with `FetchHint::Oltp`.

---

### Component 2: B+ Tree `smo_epoch`, Row-Count Cache & Internal-Node Morsel Partitioning

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/btree/mod.rs)

1. **Extend `TableHandle`:**
   - Add `pub smo_epoch: AtomicU64` (initialized to `0`), incremented (`fetch_add(1, Ordering::Release)`) whenever structural modifications occur under `smo_lock.write()` (after leaf/internal splits in `insert_row_under_smo_write`, and on leaf compaction/vacuum/undo under `smo_lock.write()`).
   - Add `est_rows_per_leaf: AtomicU64` (initialized to `0`) with a helper `pub(crate) fn observe_leaf_rows(&self, live_rows: usize)` using an exponential moving average / relaxed atomic update, and `pub(crate) fn estimated_rows_per_leaf(&self, page_size: usize) -> usize` (falling back to `(PaxLayout::compute(...).slot_capacity * 3 / 4).max(1)` when `0`).
   - Make `descend_to_leaf` `pub(crate)` so `crate::exec::PaxRangeCursor` can re-descend cleanly when `smo_epoch` advances.

2. **Add `TableMorselPlan` and `split_table_morsels`:**
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq)]
   pub struct TableMorselPlan {
       /// Disjoint, contiguous half-open `Range<RowId>` partitions covering `range`.
       pub morsels: Vec<Range<RowId>>,
       /// Estimated number of PAX leaves overlapping `range` (exact for height <= 2).
       pub est_leaf_count: usize,
       /// Estimated number of live rows overlapping `range` (zero leaf I/O for height >= 2).
       pub est_row_count: usize,
       /// B+ tree height (`1` = root leaf, `2` = root internal + leaves, ...).
       pub tree_height: usize,
   }

   pub fn split_table_morsels(
       bp: &BufferPool,
       table: &TableHandle,
       range: Range<RowId>,
       target_morsels: usize,
   ) -> Result<TableMorselPlan>
   ```
   Algorithm:
   - If `range.start >= range.end`, return empty plan.
   - Acquire `table.smo_lock.read()` and call `table.ensure_structure_ready()?`.
   - Fetch root via `bp.fetch_read(root_id)?` (`FetchHint::Oltp`).
   - If root is `PageType::PaxLeaf`: return single morsel `vec![range]`, `est_leaf_count = 1`, `est_row_count = leaf.occupied_count().saturating_sub(leaf.active_delete_count())`, `tree_height = 1`.
   - If root is `PageType::BTreeInternal`:
     - Extract overlapping children `(child_pid, child_start.max(range.start)..child_end.min(range.end))` from `leftmost_child()` and `entries()`.
     - While `cur_level > 1 && frontier.len() < target_morsels.max(1)`: expand all internal nodes in `frontier` into their overlapping children at `cur_level - 1` (strictly internal nodes, **zero leaf reads**).
     - Estimate `est_leaf_count`: exact `frontier.len()` if `cur_level == 1`; otherwise descend a single middle path through the remaining `cur_level - 1` internal levels (zero leaf reads) to multiply by observed child fanout per level.
     - Compute `est_row_count = est_leaf_count.saturating_mul(table.estimated_rows_per_leaf(bp.page_size()))`.
     - Partition the `M` contiguous frontier ranges evenly into `m = target_morsels.max(1).min(M)` disjoint contiguous half-open `Range<RowId>` buckets covering the union of `frontier` (and `range` when non-empty).

---

### Component 3: Fence-Key `PaxRangeCursor`, Vectorized Leaf Extraction & Batch Coalescing

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs)

1. **Configuration constants & `PaxScanConfig`:**
   ```rust
   pub const DEFAULT_CURSOR_CHUNK_LEAVES: usize = 64;
   pub const DEFAULT_TARGET_BATCH_SIZE: usize = 4096;

   #[derive(Debug, Clone, Copy, PartialEq, Eq)]
   pub struct PaxScanConfig {
       pub cursor_chunk_leaves: usize,
       pub target_batch_size: usize,
   }
   ```

2. **Vectorized leaf extraction (replacing scalar `copy_selected_rows`):**
   - `extract_selected_rows(raw_batch: &RecordBatch, selection: Vec<u16>, mask: Option<&BooleanArray>) -> Result<RecordBatch>`:
     - `raw_batch.num_columns() == 0` -> construct zero-column `RecordBatch` via `RecordBatchOptions::new().with_row_count(Some(selection.len()))`.
     - `selection.len() == raw_batch.num_rows()` -> call `detach_full_batch(raw_batch)`:
       - Copies each fixed-width column slice with `Buffer::from_slice_ref(...)`, boolean bitpacked buffer, and null bitmap via `detach_nulls(...)`; detaches `Utf8View`/`BinaryView` views + nulls and calls `.gc()` (or empty `data_buffers` if `total_buffer_bytes_used() == 0`).
       - Avoids `arrow_select::filter`'s `IterationStrategy::All` zero-copy slice so `page_buf` `Arc` strong count always returns to `1` immediately on drop!
     - Dense partial selection (`mask.is_some()` and `selection.len() * 4 >= raw_batch.num_rows()`):
       - Run `arrow_select::filter::filter_record_batch(raw_batch, mask)?` followed by `compact_byte_view_columns(filtered)?` (calling `.gc()` on any `Utf8View` / `BinaryView` columns).
     - Sparse / range-trimmed selection (`selection.len() * 4 < raw_batch.num_rows()` or `mask.is_none()`):
       - Construct `UInt16Array::from(selection)` (zero-copy over the `Vec<u16>`), run `arrow_select::take::take_record_batch(raw_batch, &indices)?`, followed by `compact_byte_view_columns(taken)?`.
   - `extract_selected_rows_u32(raw_batch: &RecordBatch, slots: Vec<u32>) -> Result<RecordBatch>` for `diff_zset_batches` (using `UInt32Array::from(slots)` + `take_record_batch` + `compact_byte_view_columns`, plus the same 0-column and full-batch detach handling).

3. **`PaxRangeCursor` (chunked `smo_lock` + fence-key re-descent + `FetchHint::BulkScan`):**
   - State:
     - References to `bp`, `txn_mgr`, `table`, `snap`, `hint_sweeper`.
     - Captured `schema: TableSchema`, `arrow_schema: SchemaRef`, `projection: Option<Vec<usize>>`, `include_row_id: bool`, `include_weight: bool`.
     - `range: Range<RowId>`, `next_cursor: RowId`, `chunk_floor: RowId`, `cached_next_leaf: PageId`, `last_smo_epoch: u64`, `exhausted: bool`, `leaves_visited: usize`.
     - `max_chunk_leaves: usize`, `cur_chunk_leaves: usize` (ramps `min(4, max) -> 8 -> 16 -> ... -> max` so `LIMIT` queries read at most 4 leaves while full scans quickly reach 64 leaves per `smo_lock` hold).
     - `buffered_leaves: VecDeque<(PageId, Buffer)>` (zero buffer pool pins held!).
   - `refill_chunk(&mut self)`:
     1. Acquire `let _smo = self.table.smo_lock.read().unwrap();` and `self.table.ensure_structure_ready()?;`.
     2. Read `epoch = self.table.smo_epoch.load(Ordering::Acquire)`.
     3. Pick `start_leaf`: use `self.cached_next_leaf` if `epoch == self.last_smo_epoch && !self.cached_next_leaf.is_none()`, else call `descend_to_leaf(self.bp, self.table, self.next_cursor)?.0`.
     4. Record `self.chunk_floor = self.next_cursor`.
     5. Walk up to `self.cur_chunk_leaves` leaves via `self.bp.fetch_arrow_snapshot_with_hint(cur, FetchHint::BulkScan)?`, checking `leaf.min_key() >= self.range.end` and the cycle guard (`leaves_visited > 10_000_000`).
     6. Update `self.exhausted`, `self.next_cursor = last_max`, `self.cached_next_leaf = last_next`, `self.last_smo_epoch = epoch`, and double `self.cur_chunk_leaves` (capped at `self.max_chunk_leaves`).
     7. **Drop `_smo` immediately** upon exiting the block!
   - `next_leaf_batch(&mut self) -> Result<Option<ArrowPaxBatch>>`:
     - Pops `(leaf_id, page_buf)` from `self.buffered_leaves` (calling `refill_chunk` when empty).
     - Computes `vis = self.txn_mgr.build_visibility(&leaf, self.snap)`.
     - Trims `vis.selection` if `leaf.min_key() < effective_start || leaf.max_key() > self.range.end` (where `effective_start = self.range.start.max(self.chunk_floor)`).
     - Updates `self.table.observe_leaf_rows(...)` loosely.
     - Extracts visible rows via `extract_selected_rows(...)`.
     - **Drops `page_buf` immediately** before calling `sweeper.on_quiet_scan_leaf(leaf_id)` so `strong_count == 1` (zero CoW clones!).
     - Returns `Ok(Some(ArrowPaxBatch { page_id: leaf_id, batch }))`.

4. **`CoalescedPaxCursor` (4K–8K row coalesced `RecordBatch` streaming):**
   - Wraps `PaxRangeCursor<'a>`, `coalescer: arrow_select::coalesce::BatchCoalescer`, and optional `predicate: Option<&'a ColumnPredicate>`.
   - `next_batch(&mut self) -> Result<Option<RecordBatch>>`:
     - Pulls leaf batches from `PaxRangeCursor`, applies optional `predicate` via `filter_with_predicate`, pushes non-empty batches into `BatchCoalescer::push_batch`, and returns `coalescer.next_completed_batch()` as soon as a full `target_batch_size` batch is ready; flushes the final partial batch via `coalescer.finish_buffered_batch()` when the cursor exhausts.

5. **Wire existing scan entry points to `PaxRangeCursor`:**
   - `scan_arrow_batches_with_sweeper` -> iterates `PaxRangeCursor::next_leaf_batch()`.
   - `scan_arrow_batches_streaming_with_sweeper` -> iterates `PaxRangeCursor::next_leaf_batch()`, invoking `on_batch` with `smo_lock` **released**!
   - `diff_zset_batches` -> uses chunked `smo_lock.read()` + fence-key `max_key` advancement + `FetchHint::BulkScan` + vectorized `extract_selected_rows_u32`.
   - Add `scan_arrow_batches_coalesced` / `scan_arrow_batches_coalesced_with_sweeper`.

#### [MODIFY] [db.rs](file:///home/gigid/dev/fdb/src/db.rs) & [lib.rs](file:///home/gigid/dev/fdb/src/lib.rs)

- Add `Database::split_table_morsels(&self, table_id: TableId, range: Range<RowId>, target_morsels: usize) -> Result<TableMorselPlan>`.
- Add `Transaction::scan_arrow_coalesced(...)` and `OwnedTransaction::scan_arrow_coalesced(...)` (streaming coalesced `RecordBatch`es with configurable `PaxScanConfig` and optional `ColumnPredicate`).
- Re-export `TableMorselPlan`, `FetchHint`, `PaxScanConfig`, `PaxRangeCursor`, `CoalescedPaxCursor`, `DEFAULT_CURSOR_CHUNK_LEAVES`, and `DEFAULT_TARGET_BATCH_SIZE` in `src/lib.rs`.

---

### Component 4: Comprehensive Unit, Regression & Concurrency Tests

#### [MODIFY] [buffer_pool.rs](file:///home/gigid/dev/fdb/src/storage/buffer_pool.rs) (`#[cfg(test)] mod tests`)
- `concurrent_cold_misses_run_disk_reads_in_parallel_without_blocking_other_pages`: verifies concurrent cold reads on distinct pages and duplicate-miss deduplication on the same page.
- `concurrent_dirty_eviction_never_exposes_stale_disk_bytes`: threads racing on evicting a dirty page and re-reading it always observe the flushed bytes, and `flush_all` waits for in-flight evictions before `disk.sync()`.
- `failed_disk_read_cleans_up_loading_frame_and_wakes_waiters`: verifies error cleanup leaves zero stuck frames or deadlocked waiters.
- `bulk_scan_hint_preserves_hot_oltp_working_set`: warms a hot OLTP working set ($\le 87.5\%$ of pool), streams many cold pages with `FetchHint::BulkScan`, and asserts the OLTP pages remain 100% resident (zero OLTP misses on re-read!).

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/btree/mod.rs) (`#[cfg(test)] mod tests`)
- `split_table_morsels_partitions_height_1_2_and_3_trees_with_zero_leaf_io`: builds height-1, height-2, and height-3 trees, verifies disjoint contiguous coverage of both full and bounded ranges, accurate `est_leaf_count`/`est_row_count`, and asserts **zero leaf reads** on height $\ge 2$!

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs) (`#[cfg(test)] mod tests`)
- `vectorized_extraction_detaches_page_buf_across_all_selectivity_paths`: verifies `Buffer` strong count drops to 1 and `StringView`/`BinaryView` buffers are compacted across 100%-full leaves, dense partial leaves (`filter`), sparse leaves (`take`), inline-only strings, heap strings, overflow strings, nullable columns, and 0-column projections.
- `pax_range_cursor_and_coalescer_match_exact_rows_with_small_chunks`: verifies `PaxRangeCursor` with `chunk_leaves = 1` and `CoalescedPaxCursor` with `target_batch_size = 4096` (and small custom sizes) preserve exact rows, types, NULLs, and batch sizing.

#### [MODIFY] [concurrency_tests.rs](file:///home/gigid/dev/fdb/tests/concurrency_tests.rs)
- `continuous_chunked_scans_and_parallel_morsels_do_not_starve_splits_or_miss_rows`:
  - Pre-seeds a multi-leaf table; launches heavy OLTP writer threads continuously inserting/splitting leaves alongside continuous full-table scanner threads (both `PaxRangeCursor` streaming with small chunks + `CoalescedPaxCursor` + parallel `split_table_morsels` workers).
  - Asserts writers achieve sustained split progress while scans run (zero split starvation), and every snapshot scan observes the **exact** expected row count and sum with **zero duplicate or missing rows** across concurrent leaf splits!
- `concurrent_bulk_scans_preserve_oltp_buffer_pool_hit_rate`:
  - Uses a small `buffer_pool_pages` (e.g., 64) with a hot OLTP table (~32 pages) and a cold OLAP table (~200+ pages).
  - Continuously scans the cold OLAP table while an OLTP thread repeatedly point-reads the hot table; asserts the OLTP working set maintains a high buffer-pool hit rate (e.g., $\ge 95\%$) instead of thrashing.

---

## Verification Plan

### Automated Tests
After implementation, run all repository verification checks from `/home/gigid/dev/fdb`:
1. `cargo fmt --all -- --check` — verify formatting matches `rustfmt`.
2. `cargo clippy --locked --all-targets` — verify zero clippy warnings across lib, bins, and tests.
3. `cargo test --locked --all-targets` — run all unit and integration tests (including existing `hint_sweeper_tests`, `vectorized_scan_tests`, `pax_page_tests`, `recovery_tests`, `sql_tests`, `concurrency_tests`, and all new Phase 1 tests).
4. `cargo test --locked --release --test concurrency_tests` — run release-mode concurrency stress suite as required by `AGENTS.md` and Spec §11 Phase 1.

### Manual Verification
- Optionally run `cargo run --release --bin pax-bench` to sanity-check scan throughput and confirm zero regressions in OLTP/OLAP metrics (note: `pax-bench` replaces `/tmp/fdb_bench_*`).
