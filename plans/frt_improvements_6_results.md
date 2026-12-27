# FRT Improvements 6 — Implementation Results

This document records the implementation, commits, verification, and local-disk benchmark results for [plans/frt_improvements_6_plan.md](frt_improvements_6_plan.md) (specification: [specs/frt_improvements_6.md](../specs/frt_improvements_6.md)), covering all fourteen items (**FI-27** through **FI-40**) plus final verification (**P9**).

## 1. Commit Map

Each item was implemented and committed independently on `main`:

| Phase | Item | Commit | Summary |
| --- | --- | --- | --- |
| P1 | FI-30 | `db608b9` | Re-check session cancellation after pulling each `SqlBatchStream` batch so cancelled streams always return `Error::Cancelled`. |
| P1 | FI-32 | `c7f511a` | Clear `SqlSession::last_original_error` at the start of every user-scoped call and stream/reader pull. |
| P1 | FI-40 | `2c58c64` | Report `DatabaseSize::writable_bytes` (exact admission ceiling) and `CheckpointOutcome { lsn, wal_truncated }` (`checkpoint_with_outcome`). |
| P3 | FI-28 | `fd4d56c` | Add `DbConfig::always_buffer_logical_deltas` to buffer logical deltas in memory during commits without writing unwatched CDC frames or requiring a dummy view. |
| P1 | FI-33 | `7acdea4` | Replace `set_view_step_limit` with `set_view_step_limits(per_view, per_user)` preserving per-user step budgets. |
| P1 | FI-29 | `9b4af2e` | Carry typed `RecoveryCause` on `Error::RecoveryRequired` and add `Database::needs_recovery()`. |
| P1 | FI-31 | `ec56800` | Add `MemoryLimitScope` to `Error::MemoryLimitExceeded` (preserving scope while zeroing global totals for users). |
| P2 | FI-35 | `74c24d8` | Make `ViewMemoryBudget` per-user pools lazy parent-backed `MemoryManager` children with fair eviction of the largest consumer's largest view on `GlobalViewPool` exhaustion. |
| P4 | FI-34 | `2bffef9` | Add typed host APIs: `Database::create_index_with_cancel`, `Database::apply_rights` / atomic `Database::set_user_grants` (`TableGrantSpec`), and `Database` / `SqlSession::create_in_memory_view_params` (`InMemoryViewOptions`). |
| P5 | FI-36 | `aaaf375` | Seed selective materialized views through live secondary/primary indexes (`extract_seed_index_plans`, `IN`/`OR`-equality multi-probe up to 64 probes, `ViewSeedStats`, `DbspCircuit::bootstrap_from_snapshot_indexed`) with clean fallback to PAX scan. |
| P6 | FI-27 | `503ee8c` | Gate WAL truncation on active writers (`TxnManager::has_active_writers`) rather than read-only snapshots, and defer `drop_index` / `drop_table` / `drop_subscription` page reclamation via persisted `CatalogData::pending_drops` until pre-barrier snapshots finish (or on recovery open). |
| P7 | FI-37 | `3a92e3e` | Sort and pace dirty-page writeback (`BufferPool::flush_dirty_paced(8 MiB)` with Linux `sync_file_range` pipelining + `Syncs::run` error routing and non-Linux/ENOSYS fallback) before `checkpoint_gate.write()` and between large `IndexBuild` portions; add p50/p99 latency reporting to `live-view-bench`. |
| P8 | FI-39 | `862b4c2` | Add conservative `PipelineSource::is_exhausted` / `VectorizedOp::has_flush_output`, `PipelineBatchIter::is_exhausted`, and `SqlBatchStream::{is_exhausted, next_batch_with_eof}` (immediately releasing owned autocommit `ReadOnlyGuard` snapshots on `eof == true`). |
| P8 | FI-38 | `13bf7eb` | Add user-scoped `SqlSession::{get_by_key, get_many_by_key}`, direct row-slice `IngestRowsDelta` (`apply_zset_rows` / `check_zset_rows` on `OwnedTransaction` and `SqlSession`), and `IngestTarget::is_valid` / `SqlSession::is_ingest_target_valid` with process-unique `Database` instance validation. |

## 2. Key Architectural Decisions & Notes

- **FI-27 (Active-writer WAL gating vs segmented WAL):** Active-writer gating (`TxnManager::has_active_writers`) paired with persisted `CatalogData::pending_drops` eliminates both the read-snapshot WAL growth DoS and `drop_table`/`drop_index`/`drop_subscription` blocking under concurrent readers, while keeping V1 single-file WAL recovery simple. Full segmented WAL recycling (optional sub-step P6-C in the plan) was not needed for FRT's sequential short-batch writer model.
- **FI-27 pre-existing tests updated:** Four existing tests that explicitly relied on a read-only transaction blocking `DROP TABLE`, `DROP SUBSCRIPTION`, or WAL truncation (`src/db/tests/size_limit.rs`, `src/db/tests/subscriptions.rs`, `tests/sql_tests.rs`, `tests/subscription_tests.rs`, plus `tests/vectorized_exec_tests.rs`, `tests/concurrency_tests.rs`, `tests/replicated_ddl_tests.rs`) were updated to verify both the new non-blocking read-snapshot behavior (using `db.vacuum` to assert snapshot pinning) and that active writers / dependent views still block drops.
- **FI-37 pre-existing test updated:** `src/db/tests/maintenance.rs::commits_go_on_while_a_checkpoint_writes_the_changed_pages` previously observed an off-gate `IoEvent::DataSynced` from `write_before_checkpoint`. Because `flush_dirty_paced` uses `sync_file_range` writeback pacing (emitting `IoEvent::DataWritten` off-gate and reserving `IoEvent::DataSynced` for the authoritative `disk.sync()` under `checkpoint_gate.write()` and after `META`), the test was updated to trigger its first off-gate concurrent commit on off-gate `IoEvent::DataWritten` while keeping the `DataSynced` `[true, false]` and crash-recovery checks intact.
- **FI-38 optional batch-copy follow-up:** Region-writer detachment (`ExecBatch::detached_into`) remains deferred as planned until FRT Phase F profiling indicates copy CPU is material.
- **Out-of-scope FRT changes:** Per plan scope, only `/home/gigid/dev/fdb` was modified; follow-up FRT cleanup (`frt-store`, `frt-sync`, `frt-sim`) is tracked in the FRT repository.

## 3. Benchmark Results (Local ext4, Release Build)

All benchmarks ran in `--release` mode with `TMPDIR` on local ext4 (`/dev/vda1`, 148 GiB free, 12 GiB RAM available).

### FI-37: Paced Dirty-Page Writeback (`live-view-bench -- index`)

500,000 rows while an app commits 50 rows/s:

| Work | Took ms | CPU ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits | Above 100 ms | MiB to `data.pax` | MiB in `wal.log` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `CREATE INDEX`, random keys | 1044 | 926 | 2.24 | 3.84 | 21 | 52 | 0 | 14 | 69 |
| `CHECKPOINT` after it | 14 | 4 | 1.25 | 1.25 | 1 | 1 | 0 | 0 | 0 |
| `CREATE INDEX`, ordered keys | 1185 | 1055 | 2.04 | 3.47 | 4 | 59 | 0 | 14 | 69 |
| `CHECKPOINT` after it | 19 | 6 | 1.75 | 1.75 | 2 | 1 | 0 | 0 | 0 |

2,000,000 rows while an app commits 50 rows/s (index exceeds buffer pool; multi-chunk writeback pacing exercised):

| Work | Took ms | CPU ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits | Above 100 ms | MiB to `data.pax` | MiB in `wal.log` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `CREATE INDEX`, random keys | 5399 | 4864 | 2.09 | 7.55 | 11 | 269 | 0 | 104 | 280 |
| `CHECKPOINT` after it | 50 | 16 | 2.36 | 2.36 | 17 | 3 | 0 | 0 | 0 |
| `CREATE INDEX`, ordered keys | 4017 | 3538 | 2.19 | 8.81 | 13 | 200 | 0 | 54 | 276 |
| `CHECKPOINT` after it | 52 | 19 | 1.46 | 1.46 | 20 | 3 | 0 | 2 | 0 |

Cancellation response during the 2M-row index build: 0.1–7.2 ms across 6 cancel points. Max commit latency stayed at 11–20 ms with zero commits above 100 ms (vs multi-second `fdatasync` stalls in S1).

### FI-38: User-Scoped Point Lookups & Row-Slice Z-Sets (`rights-bench calls`)

100,000 rows, `sync_on_commit = false`, median µs across 31 rounds:

| Call | Host | Host (view w/ condition) | User | User w/ condition |
| --- | ---: | ---: | ---: | ---: |
| `SELECT` by primary key, prepared | 8.3 | 11.6 | 8.4 | 12.3 |
| `get_by_key` by primary key | 5.6 | — | 6.5 | 6.8 |
| `SELECT` by primary key, text | 102.2 | 187.0 | 124.8 | 163.6 |
| `Z-set` update 1 row (Arrow build + `apply_zset`) | 32.5 | 41.7 | 41.8 | 45.8 |
| `Z-set` update 1 row (`apply_zset_rows`) | 27.3 | 37.9 | 38.6 | 42.6 |

- `get_by_key` cuts user-with-condition lookup latency by **45%** vs prepared SQL (6.8 µs vs 12.3 µs) and **24×** vs text SQL (163.6 µs), while eliminating statement preparation/caching.
- `apply_zset_rows` eliminates `rows_to_record_batch` / `ExecBatch` construction, saving **7–16%** per single-row commit (~49.4 µs combined user lookup + update without `fsync`, well below the ~420 µs S1 baseline).

### FI-36: Index-Backed Materialized View Seeding

- `tests/in_memory_view_tests.rs::index_backed_view_seeding_equivalence_and_speed` passed in **0.56 s** in `--release` mode, verifying selective equality, compound prefix, `IN (...)` / `OR` multi-probe, range bounds, user row-level `WHERE space IN (...)` grants, multi-version MVCC rows, concurrent `DROP INDEX` fallback, and randomized equivalence against full PAX scans.

## 4. Verification Summary

All checks passed cleanly on local ext4 storage:

- `cargo fmt --all -- --check`: passed
- `cargo clippy --locked --all-targets`: passed (0 warnings)
- `cargo clippy --locked`: passed (0 warnings, verifying no `test-hooks` leaks)
- `cargo test --locked --all-targets`: passed (`fdb` 501 lib + 62 integration suites + 4 doctests + 1 compile-fail doctest; `fdb-query` 606 lib + 1 example test)
- `cargo test --locked --release --test concurrency_tests`: 36/36 passed (21.38 s)
- `cargo test --locked --release --test recovery_tests`: 43/43 passed (1.27 s)
- `cargo test --locked --test layer_tests --test docs_tests --test bench_tmp_tests`: all passed (4 + 2 + 2)
