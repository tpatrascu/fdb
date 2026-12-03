# Review Coverage Matrix — 6424f75 "group commit"

Plan: `~/.gemini/antigravity/brain/a0f3b70c-.../implementation_plan.md`
Diff under audit: `95cd019..6424f75` (12 files, +2361 / −137).
All line references are **at 6424f75** unless stated otherwise.

## A. Change inventory and consumer impact

| File | Status | Audited | Downstream consumers traced |
| :--- | :--- | :--- | :--- |
| `src/wal/manager.rs` | M (+814/−…) | full file re-read | `db.rs` commit/checkpoint, `storage/buffer_pool.rs` (`sync_up_to` WAL-before-data), `wal/recovery.rs`, `bin/pax-inspect.rs` (`inspect_file`) |
| `src/db.rs` | M (+209) | full diff + commit/checkpoint/DDL/view-registration paths | `Transaction::commit`, `OwnedTransaction::commit`, `SqlSession`, `sql/views.rs`, `mvcc/hint_sweeper.rs` |
| `src/mvcc/txn.rs` | M (+84) | full diff + `begin`, `is_visible_locked`, `classify_unique_slot`, `check_modifiable`, `oldest_active_read_ts`, `plan_hint_stamps` | MVCC visibility, unique-index enforcement, vacuum horizon, hint sweeper, checkpoint snapshot |
| `src/dbsp/view.rs` | M (+343) | full diff + `DistinctView`/`JoinView`/`ViewRegistry` | `db.rs` commit + view registration, `sql/views.rs` |
| `src/dbsp/operator.rs` | M (+164) | full diff + `AggAcc::apply`/`value`, `prepare_step`, `apply_step`, `GroupEntry` | `GroupByView` reservation math |
| `src/lib.rs` | M (+1) | re-export check | public API surface |
| `src/bin/pax-bench.rs` | M (+107) | full diff + executed | — |
| `tests/group_commit_tests.rs` | A (+757) | full file | — |
| `tests/hint_sweeper_tests.rs` | M (+1) | `..Default::default()` fix forced by the new `DbConfig` field | — |
| `docs/ARCHITECTURE.md` | M (+8) | claims cross-checked against code | — |
| `docs/IMPLEMENTATION_PLAN.md` | M (+1/−1) | roadmap item 2 marked done | — |
| `.claude/settings.local.json` | **A (unplanned)** | — | finding GC-11 |

## B. Requirement-by-requirement compliance

Legend: ✅ implemented & independently verified · ⚠️ implemented with a deviation/caveat · ❌ not implemented

### B.1 Double-buffered leader–follower epoch WAL

| # | Plan requirement | Verdict | Evidence |
| :-- | :--- | :-- | :--- |
| W1 | Three ordered domains `sync_coord` → `io_file` → `append_buf` | ✅ | `wal/manager.rs:4-7,91-126`; every acquisition site re-read: `append` (buf only, 288-299), `flush_write_only` (332→470), `sync_epoch_io` (431→470), `reset_with_checkpoint` (581-582), `set_next_lsn` (260-261), `current_lsn` (272). No cycle. |
| W2 | `append_buf` holds `next_lsn`, `pending`, `pending_commits`, `spare` | ✅ | `76-81` |
| W3 | `append()` assigns LSN + encodes + counts commits under a nanosecond lock | ✅ | `286-299` |
| W4 | `append()` never blocked by an in-flight `fdatasync` | ⚠️ | True for the buffer path; the `auto_flush_bytes` spill at `302-304` takes `io_file`, which a leader holds across `write_all`+`sync_data`. **GC-07** |
| W5 | Auto-spill at `auto_flush_bytes` without forcing an `fdatasync` | ✅ | `296-304`, `flush_write_only` 328-339 is write-only |
| W6 | `io_file` holds `file`, `pending_dir_sync`, `written_lsn`, `synced_lsn`, `written_unsynced_commits` | ✅ | `83-89` |
| W7 | Frames reach `wal.log` in strictly ascending LSN order | ✅ | LSN assignment and frame encoding share one `append_buf` critical section (`288-299`), so `pending` is always exactly the undrained LSN suffix; drains are serialized by `io_file` and take a contiguous prefix (`468-515`) |
| W8 | Drain by swapping `pending` with a reusable buffer, then write with `append_buf` unlocked | ✅ | `469-484` |
| W9 | Write rollback: truncate/seek to `start`, prepend failed bytes ahead of newly appended frames | ✅ | `486-497`; unit test `write_error_restores_pending_buffer_and_propagates_to_followers` (passes, and asserts LSN 1,2,3 contiguity on disk) |
| W10 | Lock-free `durable_lsn` fast path tracking `fast_path_syncs` | ✅ | `343-347` |
| W11 | Leader election under `sync_coord` | ✅ | `389-391` |
| W12 | Panic-safe RAII `LeaderGuard` | ⚠️ implemented, **untested** | `128-171`; **GC-04** |
| W13 | Optional linger on `sync_cv.wait_timeout` with early wakeup at `max_batch_size` | ⚠️ | `371-373, 392-409`; works, but lingers in full even for a lone waiter. **GC-02** (confirmed empirically) |
| W14 | Leader drops `sync_coord`, takes `io_file`, single `write_all`+`sync_data` (+dir sync), updates `durable_lsn`, bumps `completed_epoch`, clears `leader_active`, `notify_all` | ✅ | `410-422`, `134-151`, `430-464` |
| W15 | Followers with `target <= durable_lsn` return `Ok`; later arrivals elect the next leader | ✅ | `375-381, 389-391, 426` |
| W16 | Error propagation via `last_error = Some((completed_epoch, kind, msg))` | ⚠️ | `141-149, 382-388`; correct & conservative, but reports errors to callers whose frames were never in the failed write. **GC-03** |
| W17 | `GroupCommitConfig` defaults `true / 0 / 64 / 1 MiB` | ✅ | `40-49` |
| W18 | All 10 `WalStats` fields | ✅ | `51-74`, `243-256`; two accounting omissions → **GC-09** |
| W19 | `open_or_create(path, sync_on_flush)` kept; `open_or_create_with_config` added | ✅ | `174-176, 178-233` |
| W20 | `WalManager::stats()` | ✅ | `243-256` |
| W21 | Unit tests in `wal::manager` | ✅ | 4 tests, all pass (`logs/wal-unit.log`) |

### B.2 Three-stage concurrent commit pipeline

| # | Plan requirement | Verdict | Evidence |
| :-- | :--- | :-- | :--- |
| C1 | `commit_order_lock` replaced by `commit_ddl_gate: RwLock<()>` | ✅ | `db.rs:130, 284`; no `commit_order_lock` reference survives |
| C2 | Commits take a **shared** `read()` guard | ✅ | `db.rs:2040` (held for the whole of Stages 1–3) |
| C3 | DDL/view lifecycle take an **exclusive** `write()` guard — `alter_table_add_column`, `register_distinct/group_by/join_view`, `drop_view`, `create_index`, `drop_index`, `drop_table` | ✅ all 8 sites | `db.rs:525` (`create_index`), `:647` (`drop_index`), `:749` (`alter_table_add_column`), `:812` (`drop_table`), `:877` (`drop_view`), `:1124`/`:1175`/`:1220` (`register_distinct`/`group_by`/`join_view`) |
| C4 | `commit_assign_lock` atomically pairs `reserve_commit_ts` + `TxnCommit` append | ✅ | `db.rs:1410-1428` |
| C5 | `commit_ts` order == WAL `Lsn` order | ✅ | C4 + W7 |
| C6 | Stage 2 `flush_up_to` with no commit mutex held | ✅ | `db.rs:1430-1438` (`assign_guard` released at 1431 when group commit is on) |
| C7 | `commit_publish_state` + `commit_publish_cv` sequencer, strict `commit_ts` order | ✅ | `db.rs:134-136, 1454-1467` |
| C8 | Panic-safe RAII slot guard advancing `next_publish_ts` on panic/error | ⚠️ | `db.rs:1446-1493`; a panic *inside* `apply_views()` poisons the mutex and the `Drop` re-lock then double-panics → abort. **GC-01** |
| C9 | On `Ok`: publish `Committed{commit_ts, commit_lsn}`, apply view deltas in `commit_ts` order, mark finished, advance, notify | ✅ | `db.rs:1460-1466`; `finished` is set by the caller at `db.rs:2072` instead of inside Stage 3 — equivalent, since a non-`Ok` result leaves `finished == false` and aborts on drop |
| C10 | On `Err`: `abort_committing`, drop view reservations, advance, notify, return `Err` | ✅ | `db.rs:1424-1427, 1434-1438, 1469-1484`; reservations are released by `ReservedGroupByDelta::drop` when the unconsumed `apply_views` closure is dropped (`view.rs:208-220`) |
| C11 | `!group_commit.enabled` ⇒ hold `commit_assign_lock` across Stages 1–3 | ✅ | `db.rs:1430, 2042, 2053-2058`; integration test asserts `max_commits_per_sync == 1` |
| C12 | `group_by_fallback_lock` on `Database` | ✅ | `db.rs:137, 288, 2054, 2064` |
| C13 | `publish_cursor` = highest **contiguously resolved** slot | ⚠️ | `txn.rs:104,149,237,246` — plain `.max()`, and the field is **never read**. Harmless today because Stage 3 resolves in order, but it is not what the plan specified and is dead state. **GC-05** |
| C14 | `published_commit_ts` = highest committed `commit_ts <= publish_cursor` | ✅ | `txn.rs:106, 238`; `abort_committing` correctly does *not* advance it |
| C15 | `latest_commit_ts()` returns `published_commit_ts` | ✅ | `txn.rs:204-207` |
| C16 | `begin()` sets `read_ts = published_commit_ts` | ✅ | `txn.rs:175` |
| C17 | Hole-free committed prefix for `snapshot_zset`/`diff_zset`/view seeding | ✅ | Every in-flight `committing` entry has `commit_ts > published_commit_ts` (Stage-3 ordering), so no reader can observe a gap. Integration test `group_commit_preserves_mvcc_prefix_visibility_and_diff_zset` asserts `snapshot(t1)+diff(t1,t2)==snapshot(t2)` under 6 concurrent writers |
| C18 | Hint-bit `all_visible_ts == read_ts` preserved during concurrent `fdatasync` | ✅ | `txn.rs:176-181`: `min(committing) - 1 >= published_commit_ts = read_ts`, so the `.min()` is always a no-op. Cross-checked `plan_hint_stamps` (`txn.rs:517-598`): a `committing` txn still has `TxnStatus::Active`, so it is never hinted as committed |
| C19 | `TxnManager::commit()` kept for direct unit-test callers | ⚠️ | `txn.rs:249-270`; no production or test caller exists, and it now bypasses the Stage-3 sequencer. **GC-06** |

### B.3 DBSP materialized-view compatibility

| # | Plan requirement | Verdict | Evidence |
| :-- | :--- | :-- | :--- |
| V1 | Zero-view fast path skips `ArrowZSetBatch` construction | ✅ | `db.rs:2044-2050`, `view.rs:680-700`; side effect → **GC-08** |
| V2 | `DistinctView`/`JoinView` prepared before Stage 1, applied infallibly in Stage 3 | ✅ | `view.rs:736-752` (prepare) / `523-531` (apply). `prepare_delta` (`view.rs:68-81`) and `prepare_deltas` (`view.rs:447-474`) read no view state, so preparing outside the view lock is sound |
| V3 | `(reserved_pos, reserved_neg)` per checked `AggSpec` + `in_flight` counter + `Condvar` on `GroupByView` | ✅ | `view.rs:120-130, 247-252` |
| V4 | Checked specs = `Count`, `CountNonNull`, `SumI64` | ✅ | `operator.rs:500-510`; `AggAcc::checked_i256_value` (`331-337`) returns `Some` for exactly those three, and `AggAcc::from_spec` is 1:1 with `AggSpec`, so `can_reserve_checked`'s `checked_idx` walk over `group.accs` stays aligned with `checked_specs` |
| V5 | Reserve under a brief per-view lock, sorted by `Arc::as_ptr`, then drop the lock | ✅ | `view.rs:759-776, 322-371` (`drop(state); drop(res)` at 365-366) |
| V6 | Reservation is sound ⇒ Stage-3 apply is infallible | ✅ (proof traced) | `operator.rs:513-583, 590-646`. The last reserver for a group sees every still-in-flight commit's `max_pos`/`max_neg` in `reserved_*` and all already-applied deltas in `cur`, so `cur₀ + Σ_S d_c` and every intermediate prefix stay inside `i64`. `apply_step`'s only fallible outputs are `Count` (== `total_weight`) and `SumI64`, and `prepare_step` validates only `total_weight > 0` candidates (`operator.rs:711-715`) — a subset of what `can_reserve_checked` bounds. `compute_checked_bounds` mirrors `AggAcc::apply` term-for-term (`operator.rs:540-565` vs `339-351`) and reuses the same `last_column` bound check, so the `InvalidSchema` arm cannot diverge either. Group removal at `total_weight == 0` only ever shrinks `|cur|`, and native/seeding writers cannot interleave (V8) |
| V7 | Exact fallback near `i64::MIN`/`i64::MAX`: drop reservations, take `group_by_fallback_lock`, wait for `in_flight == 0`, run exact `prepare_batches` | ✅ | `view.rs:771-774` (drop), `db.rs:2064-2068` (lock), `view.rs:307-311` (wait), `842` (exact path). 100 % pre-commit rejection with zero WAL pollution confirmed by the integration test *and* by probe B (1500 consecutive rejections, verified absent after reopen) |
| V8 | Native `GroupByView::apply_batches()` callers also wait for `in_flight == 0` | ✅ | `view.rs:265-270 → 295-311`; this also covers view seeding at `db.rs:1187` |
| V9 | `ViewRegistry::has_views_for_any` | ✅ | `view.rs:680-700` |
| V10 | `prepare_for_group_commit` / `apply` split | ✅ | `view.rs:709-777`, `515-537` |
| V11 | Prepared-set parity with the serialized path | ✅ | filters, group-by `sort_unstable_by_key`+`dedup_by_key`, and apply order (distinct → group-by → join) are identical between `view.rs:736-776` and `811-853` |
| V12 | Multi-view deadlock freedom | ✅ | Reasoned (no cycle: a thread can only hold a lower `commit_ts` than a fallback thread if its reservation predated the fallback's `in_flight == 0` wait) **and** stress-probed: probe B ran 5 s / 5904 commits with 2 permanent-fallback threads + checkpoint + vacuum + register/drop view, zero stalls (`logs/probe.log`). Caveat on lock hold time → **GC-14** |

### B.4 Deliverables & verification plan

| # | Plan requirement | Verdict | Evidence |
| :-- | :--- | :-- | :--- |
| D1 | `GroupCommitConfig` on `DbConfig` | ✅ | `db.rs:67-82` |
| D2 | `WalStats` on `DatabaseStats` + `Database::wal_stats()` | ✅ | `db.rs:88-96, 315-317, 324-334` |
| D3 | `lib.rs` re-exports `GroupCommitConfig`, `WalStats` | ✅ | `lib.rs:42` |
| D4 | New `tests/group_commit_tests.rs` with the 5 listed scenarios | ✅ | 6 tests covering concurrent-durable+crash-reopen, disabled baseline, MVCC prefix + `diff_zset`, DBSP views + `SUM(INT64)` overflow, DDL/registration/checkpoint, concurrent durable `SqlSession`s |
| D5 | `pax-bench` multi-threaded durable A/B benchmark | ✅ | `bin/pax-bench.rs:41-144`; executed: **3.80x**, `sync_epochs` 82 vs 320 commits (`logs/bench.log`) |
| D6 | Docs updated (`ARCHITECTURE.md`, roadmap item 2) | ⚠️ | Both updated; `ARCHITECTURE.md`'s "Stage 2 … unlocked across all concurrent committers" does not hold for the `enabled:false` or view-fallback paths |
| V-1 | `cargo test --locked --lib wal::manager` | ✅ pass | 4/4 |
| V-2 | `cargo test --locked [--release] --test group_commit_tests` | ✅ pass | 6/6 debug + release; 8 consecutive release reruns clean (`logs/flake.log`) |
| V-3 | `cargo test --locked --all-targets` | ✅ pass | 109 passed / 0 failed (`logs/test-debug.log`) |
| V-4 | `cargo test --locked --release --test concurrency_tests`, `--test recovery_tests` | ✅ pass | 5/5 + 8/8 (`logs/test-release.log`) |
| V-5 | `cargo clippy --locked --all-targets` | ✅ no new lints | identical warning-site set vs parent `95cd019` (`logs/clippy-sites-*.txt`) |
| V-6 | `cargo fmt --all -- --check` | ⚠️ fails — **pre-existing** | 133 diffs at 6424f75 vs 134 at parent 95cd019, spread over files this commit never touched (rustfmt 1.9.0 drift). None of `wal/manager.rs`, `dbsp/view.rs`, `dbsp/operator.rs`, `tests/group_commit_tests.rs` has a diff. Not attributable to this change |
| V-7 | Empirical benchmark: speedup and `sync_epochs < total_commits` | ✅ | D5 |

## C. What was *not* verified

| Area | Why |
| :--- | :--- |
| Stage-2 WAL I/O failure through the public API (`CommitSlotGuard::finish_err`) | No error-injection seam is reachable from an integration test (`test_write_hook`/`test_sync_hook` are `#[cfg(test)]` on the lib). Verified by inspection only → **GC-04** |
| `LeaderGuard` unwind path | Same; requires a panic inside `sync_epoch_io` |
| Real power-loss durability (vs. process-exit "crash" simulation) | Needs a VM/`dm-flakey` harness; the tests drop the `Database` without checkpointing, which exercises WAL replay but not a mid-`fdatasync` power cut |
| `auto_flush_bytes` spill under concurrency | `write_flushes` stayed `0` in every run, including the 5 s stress probe — the path never executed |
| Behaviour on a 1-core / heavily serialized runner | Batching assertions are timing-dependent → **GC-12** |
| `GroupByView` headroom near `i64::MIN`, and `Count`-driven (as opposed to `SumI64`-driven) fallback | No test exercises either; the reservation code paths are symmetric but unproven |
| Weight/aggregate types other than `Int32`/`Int64` under `SumI64` reservation | `compute_checked_bounds` maps them to `i256::ZERO`, matching `AggAcc::apply`; verified by inspection only |
