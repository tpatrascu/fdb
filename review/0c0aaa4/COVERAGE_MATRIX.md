# Review Coverage Matrix — `0c0aaa4`

## 1. Change inventory

| File | Δ | Subsystem | Reviewed | Consumers traced |
| :--- | :-- | :--- | :-: | :--- |
| `src/storage/buffer_pool.rs` | +744 / -? | Buffer pool, eviction, concurrent I/O | full read, line by line | `btree`, `exec`, `db`, `index`, `mvcc/hint_sweeper`, `wal/recovery` |
| `src/exec/mod.rs` | +974 | Arrow scan / extraction / coalescing | full read | `db::TxnState`, `db::snapshot_zset_locked`, `sql::executor`, `dbsp` |
| `src/btree/mod.rs` | +397 | `TableHandle`, morsel split, SMO epoch | full read of changed hunks + all `smo_lock` sites | `db`, `exec`, `index`, `sql::executor` |
| `src/db.rs` | +37 / -? | `DbConfig::scan`, `Database::split_table_morsels`, scan wiring | changed hunks + gate audit of all `pub fn` | `sql::*`, integration tests |
| `src/lib.rs` | +7 / -? | public re-exports | full read | external API surface |
| `tests/concurrency_tests.rs` | +357 | new Phase 1 concurrency tests | full read of new tests | — |
| `tests/group_commit_tests.rs` | +4 | `PaxScanConfig` wiring | read | — |
| `tests/hint_sweeper_tests.rs` | +10 / -6 | leaf-count proxy migration | read | — |
| `tests/pax_page_tests.rs` | +8 / -2 | leaf-count proxy migration | read | — |
| `progress/phase1_storage_scan_upgrades.md` | +42 | plan document | full read | — |

Files **not changed** but read to establish actual behavior:
`src/page/pax_leaf.rs` (fence-key semantics, `to_arrow_record_batch`,
`build_compacted`, `split`), `src/page/varlen.rs` (`read_overflow_page`,
`overflow_threshold`), `src/page/btree_internal.rs`, `src/mvcc/txn.rs`
(`build_visibility`, `build_diff_weights`), `src/mvcc/hint_sweeper.rs`,
`src/sql/executor.rs` (`PaxScan` eval), `src/sql/planner.rs` (projection
construction), `docs/ARCHITECTURE.md`, `docs/SQL.md`. Third-party behavior was
verified against the vendored sources of `arrow-select-60.2.0`
(`coalesce.rs`, `filter.rs`) and `arrow-array-60.2.0` (`byte_view_array.rs`).

## 2. Requirement decomposition

Each plan statement is split into an independently checkable requirement.

### Component 1 — Concurrent `BufferPool` I/O (plan §1, spec §3.2)

| ID | Requirement | Status | Evidence |
| :-- | :--- | :-- | :--- |
| R1.1 | `FetchHint::{Oltp, BulkScan}` added | Met | `buffer_pool.rs:30-37` |
| R1.2 | `FrameState::{Free, Ready, Evicting{seq}, Loading}` + `io_cv: Condvar` | Met | `buffer_pool.rs:39-45, 96` |
| R1.3 | `Mutex<PoolState>` released before `flush_victim` and `disk.read_page` | Met | `pin_frame` returns a `PinAction` out of the locked block; `flush_victim` (`:337`) and `finish_loading_frame` (`:283`) run unlocked |
| R1.4 | Evicted `old_pid` stays in `page_table` under `Evicting` until `write_page` finishes | Met | `:204-208`, `:245-270`; readers of `old_pid` wait on `io_cv` (`:188-191`) then re-miss and read the flushed bytes |
| R1.5 | Concurrent miss deduplication | Met | `:188-191` wait on `Loading`; verified by `concurrent_cold_misses_deduplicate_and_load_in_parallel` and re-derived by inspection |
| R1.6 | Post-eviction race re-check | Met | `:249-259` releases the frame when another thread installed `page_id` |
| R1.7 | Error rollback to `FrameState::Free` | Met | `:293-305` (read error), `:237-244` (flush error → rolls back to `Ready`, which is correct since the dirty page is still resident) |
| R1.8 | `replace_page` unlocked eviction / write-through | Met | `:605-755`; `WriteThrough` on `BufferPoolFull` at `:681-686` |
| R1.9 | `flush_all` waits for pre-existing `Evicting` frames before `disk.sync()` | Met | `:802-811`; wrap-aware `seq < target_evict_seq` predicate verified |
| R1.10 | `fetch_read_with_hint` + `fetch_arrow_snapshot_with_hint` | Met | `:435`, `:456` |
| R1.11 | `BulkScan` uses a `(cap/8).max(2)` ring once `free_frames` is empty, never sets `ref_bit` | Met | `:112`, `:354-406`; `ref_bit` only set when `hint == Oltp` (`:182-184`, `:329-331`) |
| R1.12 | Lock-order safety (no `PoolState` → blocking frame latch inversion in new code) | Met | every new `data.write()` scope closes before `state.lock()`; `try_fetch_quiet` still uses `try_lock`/`try_write` |

### Component 2 — `btree` (plan §2, spec §3.3)

| ID | Requirement | Status | Evidence |
| :-- | :--- | :-- | :--- |
| R2.1 | `TableHandle::smo_epoch: AtomicU64` bumped on structural modifications under `smo_lock.write()` | Met | `btree/mod.rs:66`; bump sites `:927`, `:1019`, `:1489`, `:1581`. All four table-level `smo_lock.write()` regions audited; the only sibling-chain mutation (leaf split, `:974`/`:1019`) is covered |
| R2.2 | `est_rows_per_leaf: AtomicU64` | Met (quality issue → F-05) | `:69`, `:120-143` |
| R2.3 | `descend_to_leaf` exposed `pub(crate)` | Met | `:359` |
| R2.4 | `TableMorselPlan` + `split_table_morsels(bp, table, range, target_morsels)` | Met | `:249-260`, `:365-497` |
| R2.5 | Walks strictly internal nodes; zero leaf I/O for height ≥ 2 | Met | unit test asserts exactly 1 cold miss at height 2; independently re-verified by PROBE 6 (3 internal fetches at height 3) |
| R2.6 | Disjoint half-open morsels covering `range` | Met | PROBE 4: gapless + disjoint for targets {1,2,3,4,7,16,1000} on full and sub-ranges; row conservation 600/600 |
| R2.7 | Single-morsel fallback for height ≤ 1 | Met | `:383-397`; unit test `h1` |
| R2.8 | Approximate leaf/row count returned | Met (quality issues → F-05, F-16) | `:435-464` |

### Component 3 — `exec` / `db` / `lib` (plan §3, spec §3.1, §3.4)

| ID | Requirement | Status | Evidence |
| :-- | :--- | :-- | :--- |
| R3.1 | `PaxScanConfig { cursor_chunk_leaves: 64, target_batch_size: 4096 }` on `DbConfig::scan` | Met (partially wired → F-07) | `exec/mod.rs:36-52`, `db.rs:74, 87` |
| R3.2 | `ArrowPaxBatch` drops `page_id`, represents a detached coalesced batch | Met | `exec/mod.rs:54-91`; no consumer used `page_id` (grepped `src/`, `tests/`, `src/bin/`) |
| R3.3 | `extract_selected_rows`: 0-col fast path | Met | `:227-234`; PROBE 2 (`COUNT(*)` = 900) and PROBE 4 (0-col morsel scan = 600 rows) |
| R3.4 | full-page bulk-copy detach | Met (type-allowlist nit → F-11) | `:127-178, 235-237` |
| R3.5 | dense `filter_record_batch` (≥ 25 %) | Met | `:238-242`; threshold `selected * 4 >= num_rows` |
| R3.6 | selective `take_record_batch` | Met | `:243-244` |
| R3.7 | `StringViewArray`/`BinaryViewArray::gc()` so batches never retain `page_buf` | Met | `:107-122, 182-210`; `arrow`'s `gc()` verified to always allocate fresh `data_buffers`; `detach_byte_view`'s `total_buffer_bytes_used() == 0` safety claim verified against `byte_view_array.rs:737-747` |
| R3.8 | `PaxRangeCursor` with chunked `smo_lock.read()` | Met | `:366-424` |
| R3.9 | Chunk ramp `min(4, max) → … → max` | Met | `:358`, `:421-422` |
| R3.10 | `smo_epoch` sibling cache + fence-key re-descent | Met | `:374-379`, `:415-418`; fence semantics confirmed half-open `[min_key, max_key)` from `pax_leaf.rs:920-958` |
| R3.11 | `FetchHint::BulkScan` for leaf fetches | Met | `:393-395`, `:672` |
| R3.12 | `smo_lock.read()` dropped before extraction / hint-sweeping / callbacks | **Met — and is the direct cause of F-01** | `:419-420`; the overflow resolution in `to_arrow_record_batch` now runs unprotected |
| R3.13 | `BatchCoalescer` inside `scan_arrow_batches*` and the cursor | Met (early-stop regression → F-02) | `:290, 360, 485-503` |
| R3.14 | `diff_zset_batches` upgraded to chunked lock + `BulkScan` + vectorized extraction | Met (config + F-03) | `:629-715` |
| R3.15 | `Database::split_table_morsels` + `lib.rs` re-exports | Met (gate + dead-export issues → F-04, F-10) | `db.rs:339-348`, `lib.rs:19, 29-32, 37` |
| R3.16 | `CoalescedPaxCursor` (named in plan §3) | Not implemented as a distinct type | folded into `PaxRangeCursor::next_batch`; naming-only deviation |

### Component 4 — Tests & Verification (plan §4)

| ID | Requirement | Status | Evidence |
| :-- | :--- | :-- | :--- |
| R4.1 | Leaf-count proxy assertions migrated to `split_table_morsels` | Met | `db.rs:3769-3775`, `hint_sweeper_tests.rs:135-146`, `pax_page_tests.rs:252-259`; no residual `batches.len()` leaf proxies |
| R4.2 | Unit tests in `buffer_pool.rs` | Met | 4 new tests (`bulk_scan_hint…`, `concurrent_cold_misses…`, `concurrent_dirty_eviction…`, `failed_disk_read…`); brittleness noted in F-17 |
| R4.3 | Unit tests in `btree/mod.rs` | Met | `split_table_morsels_partitions_height_1_2_and_3_trees_with_zero_leaf_io` |
| R4.4 | Unit tests in `exec/mod.rs` | Met | detach-across-all-paths + coalescing/chunk tests |
| R4.5 | Concurrency stress: continuous scans + parallel morsels under heavy splitters, zero starvation, exact visibility | Met for the insert-only workload; **gap** for delete/update/overflow/vacuum (F-01's blind spot) | `concurrency_tests.rs:630-857` |
| R4.6 | OLTP hit-rate preservation under bulk scans | Met | `concurrency_tests.rs:859-985`, ≥ 95 % asserted |
| R4.7 | `cargo clippy --locked --all-targets` → 0 warnings in modified files | Verified true | `logs/clippy.log` — all 10 warnings are in untouched files |
| R4.8 | scoped `rustfmt --edition 2024 --check` → 0 diffs in changed hunks | **Inaccurate** → F-14 | `buffer_pool.rs:354-358` (new code) is not rustfmt-clean |
| R4.9 | `cargo test --locked --all-targets` all pass | Verified true | `logs/cargo_test_all_targets.log` — 181 tests, 0 failures |
| R4.10 | `cargo test --locked --release --test concurrency_tests` 8/8 | Verified true | `logs/concurrency_release.log` |

## 3. Investigation lanes

| Lane | Method | Result |
| :--- | :--- | :--- |
| Plan compliance / missing implementation | statement-by-statement decomposition above | 1 naming deviation (R3.16); 1 false verification claim (R4.8) |
| Functional correctness & edge cases | end-to-end trace of `refill_chunk` → `next_leaf_batch` → `next_batch` against `pax_leaf` fence semantics; fence-key exactness argued for split, compaction and resume-mid-leaf cases | F-01, F-06 |
| Architecture / duplication / maintainability | compared `PaxRangeCursor` vs the duplicated inline chunk loop in `diff_zset_batches` | F-03, F-07, F-13 |
| Security / authn / authz | n/a (embedded library, no auth surface). Audited the adjacent concern: resource-exhaustion and gate coverage on new public APIs | F-04; frontier growth measured and found bounded by tree height (PROBE 6) |
| Cross-module integration & regressions | parent-commit differential probes; consumer grep for `ArrowPaxBatch::page_id`; gate audit of every `Database::pub fn` | F-01, F-02, F-04 |
| Test quality & coverage | read every new test; identified what each actually asserts vs. claims | §7 of `REPORT.md` |
| Performance / concurrency / resources | `LIMIT` I/O measurement; `est_row_count` accuracy; morsel frontier growth; pin/latch lifetime audit of the 64-leaf chunk | F-02, F-05, F-12 |

## 4. Not verified / out of scope

See `REPORT.md` §10.
