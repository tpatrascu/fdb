# Phase 1 Plan & Progress: Storage Scan Upgrades

Source spec: [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../specs/vectorized_optimizer_dbsp_spine_spec.md) (§3 & §11 Phase 1)

## Confirmed Design Decisions

1. **No backward compatibility for per-leaf batching:** `ArrowPaxBatch` drops its per-leaf `page_id` field and represents a detached, coalesced Arrow `RecordBatch` (default `target_batch_size = 4096`). `scan_arrow_batches` and `scan_arrow_batches_streaming` coalesce consecutive PAX leaves directly via `PaxRangeCursor` + `arrow_select::coalesce::BatchCoalescer`. Existing tests that used `batches.len()` as a proxy for leaf count are updated to query `split_table_morsels` directly.
2. **Scan-resistant `BufferPool` eviction (`FetchHint::BulkScan`):** Uses a bounded `bulk_ring` of `(capacity / 8).max(2)` (12.5%) frames once `free_frames` is exhausted, reusing ring frames round-robin without advancing `clock_hand` across hot OLTP pages.
3. **Minimal required config:** Add `PaxScanConfig { cursor_chunk_leaves: 64, target_batch_size: 4096 }` (wired into `DbConfig::scan`), omitting unused Phase 3–5 spill/memory/DBSP config fields for now.

## Progress Checklist

- [x] Research codebase & finalize Phase 1 architecture
- [x] **Component 1:** Concurrent `BufferPool` I/O (`FrameState::{Free, Ready, Evicting, Loading}` + `Condvar`) & `FetchHint::{Oltp, BulkScan}` bounded 12.5% ring (`src/storage/buffer_pool.rs`)
- [x] **Component 2:** `TableHandle::smo_epoch`, `est_rows_per_leaf`, `descend_to_leaf` visibility, and `split_table_morsels` internal-node partitioning (`src/btree/mod.rs`)
- [x] **Component 3:** `PaxScanConfig`, vectorized `extract_selected_rows` (`filter`/`take`/bulk-detach + `ByteViewArray::gc()`), `PaxRangeCursor` (chunked `smo_lock` + fence-key re-descent), and `BatchCoalescer` integration in `src/exec/mod.rs`, `src/db.rs`, `src/lib.rs`
- [x] **Component 4:** Update leaf-count proxy assertions & add comprehensive unit + release-mode HTAP concurrency tests (`src/storage/buffer_pool.rs`, `src/btree/mod.rs`, `src/exec/mod.rs`, `tests/concurrency_tests.rs`)
- [x] **Verification:** `cargo clippy --locked --all-targets` (0 warnings in modified files), scoped `rustfmt --edition 2024 --check` (0 diffs in changed hunks), `cargo test --locked --all-targets` (all passed), `cargo test --locked --release --test concurrency_tests` (8/8 passed)

## Detailed Component Notes

### 1. `src/storage/buffer_pool.rs`
- Add `FetchHint::{Oltp, BulkScan}` and `FrameState::{Free, Ready, Evicting { seq }, Loading}` + `io_cv: Condvar`.
- Release `Mutex<PoolState>` before `flush_victim` and `disk.read_page`; keep evicted `old_pid` mapped in `page_table` under `FrameState::Evicting` until `disk.write_page` finishes so concurrent readers never observe stale disk bytes.
- Handle concurrent miss deduplication, post-eviction race re-check, error rollback to `FrameState::Free`, `replace_page` unlocked eviction/write-through, and `flush_all` waiting for pre-existing `Evicting` frames before `disk.sync()`.
- Add `fetch_read_with_hint` and `fetch_arrow_snapshot_with_hint`; `BulkScan` uses `bulk_ring` (12.5% cap) once `free_frames` is empty and never sets `ref_bit = true`.

### 2. `src/btree/mod.rs`
- Add `TableHandle::smo_epoch: AtomicU64` (bumped on structural modifications under `smo_lock.write()`) and `est_rows_per_leaf: AtomicU64`.
- Expose `pub(crate) fn descend_to_leaf`.
- Implement `TableMorselPlan` and `split_table_morsels(bp, table, range, target_morsels)` walking strictly internal nodes (zero leaf I/O for height >= 2).

### 3. `src/exec/mod.rs`, `src/db.rs`, `src/lib.rs`
- `PaxScanConfig { cursor_chunk_leaves: 64, target_batch_size: 4096 }` on `DbConfig::scan`.
- Replace scalar `copy_selected_rows` with vectorized `extract_selected_rows` (0-col fast path, full-page bulk-copy detach, dense `filter_record_batch`, selective `take_record_batch`, and `StringViewArray`/`BinaryViewArray::gc()`).
- Implement `PaxRangeCursor` (chunked `smo_lock.read()` with chunk ramp `min(4, max) -> ... -> max`, `smo_epoch` sibling cache + fence-key re-descent, `FetchHint::BulkScan`, immediate `smo_lock.read()` drop before extraction/hint-sweeping/callbacks).
- Coalesce leaves to `target_batch_size` via `arrow_select::coalesce::BatchCoalescer` directly inside `scan_arrow_batches*` and `PaxRangeCursor` / `CoalescedPaxCursor`; upgrade `diff_zset_batches` to chunked `smo_lock` + `FetchHint::BulkScan` + vectorized extraction.
- Expose `Database::split_table_morsels` and re-exports in `src/lib.rs`.

### 4. Tests & Verification
- Unit tests in `buffer_pool.rs`, `btree/mod.rs`, and `exec/mod.rs`.
- Concurrency stress tests in `tests/concurrency_tests.rs`: continuous scans + parallel morsels under heavy splitting writers (zero split starvation, exact visibility across splits) and OLTP hit-rate preservation under bulk scans.
