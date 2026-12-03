# Code Review: Commit `95cd019` (Background & Quiet-Read Hint-Bit Sweeper)

Remediation is tracked in [REMEDIATION_PROGRESS.md](REMEDIATION_PROGRESS.md), including integrated fixes and validation results. The findings and statuses below describe the original audit baseline.

- **Reviewed commit**: `95cd0195853e3c3f59cb31d629d2f93cc776f63e` (`implement Background & Quiet-Read Hint-Bit Sweeper`)
- **Verdict**: Changes required — **9 findings** (**1 Critical, 2 High, 5 Medium, 1 Low**); 7 remain unaddressed on `HEAD` (`1b27466`).
- **Application code modified**: None (audit only).

Start with [REPORT.md](REPORT.md) for full technical descriptions, root-cause traces, reproduction steps, observed verification results from a detached checkout of `95cd0195853e3c3f59cb31d629d2f93cc776f63e`, and recommended fixes. Additional lower-severity edge cases and latent API hazards are recorded in [SUPPLEMENTAL_NOTES.md](SUPPLEMENTAL_NOTES.md).

## Finding Index

| ID | Severity | Category | Summary | Verified at `95cd019` | Status at `HEAD` (`1b27466`) |
| --- | --- | --- | --- | --- | --- |
| [F1](REPORT.md#f1-critical--failed-compaction-violates-wal-before-data-and-resurrects-aborted-rows) | Critical | Durability / Data Corruption | Failed compaction mutates live page with hint bits & slot clears without `bump_wal_lsn`, resurrecting aborted rows on fast-path scans after crash | Repro passed | Open |
| [F2](REPORT.md#f2-high--background-sweeper-pins-overflow-pages-and-breaks-free_overflow_chain-with-errorpagepinned) | High | Concurrency / Leak | Background sweeper pins `Overflow` pages under `checkpoint_gate.try_read()`, racing with `free_overflow_chain` in `vacuum`, `abort`, and `insert` | Repro passed (unit + end-to-end) | Open |
| [F3](REPORT.md#f3-high--concurrent-txnmanagercommit-violates-all_visible_ts-snapshot-isolation) | High | MVCC Correctness | Concurrent `TxnManager::commit` overwrites `st.committing[txn_id]`, letting `begin()` compute a too-high `all_visible_ts` and read active rows on fast path | Repro passed | Fixed in `6424f75` |
| [F4](REPORT.md#f4-medium--leaf-split-overwrites-concurrent-hint-stamps-with-stale-page-images) | Medium | Concurrency | `insert_row_under_smo_write` drops leaf latches before `replace_page`, allowing `HintSweeper` stamps to be overwritten by stale split images | Code trace | Fixed in `1b27466` |
| [F5](REPORT.md#f5-medium--resident-clock-sweep-starvation-and-silently-dropped-busy-candidates) | Medium | Liveness / Starvation | `background_sweep_loop` drops `StampOutcome::Busy` and gates resident sampling on `timed_out && batch.is_empty()`, starving sweeps under continuous writes | Repro passed | Open |
| [F6](REPORT.md#f6-medium--leaf-splits-drop-migrated-sibling-pages-from-written_leaf_pages) | Medium | Correctness / Coverage | `TxnState::written_leaf_pages` omits right-sibling leaves created when another txn splits a leaf holding the txn's uncommitted rows | Repro passed | Open |
| [F7](REPORT.md#f7-medium--unbounded-batch_pages_per_tick-allocation-dos-and-silent-spawn-failure) | Medium | Security / DoS | Unvalidated `batch_pages_per_tick` passed to `Vec::with_capacity` panics/OOMs sweeper thread; `thread::spawn().ok()` leaves dead queue enabled | Repro passed | Open |
| [F8](REPORT.md#f8-medium--unvalidated-paxleaf-bounds-poison-frame-rwlock-on-crafted-page-and-try_with_mut_inplace-panic-corruption) | Medium | Security / Robustness | Crafted valid-CRC `PaxLeaf` panics inside `aligned_slice` while holding `frame.data.write()` (poisoning `RwLock`); `try_with_mut_inplace` leaves len `0` on panic; `apply_xmin_hints` omits release length check | Repro passed | Open |
| [F9](REPORT.md#f9-low--explicit-sweep-metric-misattribution-missing-structure-check-and-recursive-checkpoint_gate-locking) | Low | Observability / Locking | `sweep_hints` increments `bg_pages_hinted` when `enabled=false` and skips `ensure_structure_ready()`; `snapshot_zset`/view registration re-enter `checkpoint_gate` under `commit_order_lock` | Repro passed | Open |
