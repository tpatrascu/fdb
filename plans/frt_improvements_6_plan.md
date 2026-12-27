# Implementation plan for the FRT improvements, part 6

- **Specification** — [Improvements for FRT, part 6](../specs/frt_improvements_6.md), FI-27 through FI-40
- **Starting point** — `fdb` at `c1ed686` (`2c54a2b` + spec), checked alongside `frt` at `275c362` ([store S2 Phase A](../../frt/plans/store_s2_results.md))
- **Policy** — V1 research-and-development policy per [AGENTS.md](../AGENTS.md): update V1 formats/APIs directly rather than carrying legacy compatibility shims; record any removed public identifiers in [`tests/docs_tests.rs`](../tests/docs_tests.rs) and any new source files in [`tests/layer_tests.rs`](../tests/layer_tests.rs)
- **Results** — Record progress, measurements, and deviations in `plans/frt_improvements_6_results.md` (or as new sections in [`frt_improvements_results.md`](frt_improvements_results.md))

---

## 1. S2 Phase A Issues Audit & How FI-27–FI-40 Help

Inspecting `frt` at `275c362` ([`store_s2_results.md`](../../frt/plans/store_s2_results.md), `frt-store`, `frt-sim/src/live.rs`, `frt-sim/tests/fdb_facts.rs`) alongside `fdb` at `c1ed686` reveals the exact cause of S2 Phase A's open hang and separates FRT-side defects from gaps that FI-27–FI-40 resolve in `fdb`.

### 1.1 Open S2 Phase A Hang (Seed 10129) — Root Cause in `frt-store`, Not `fdb`

**Verdict: None of FI-27–FI-40 fixes the S2 Phase A hang.** Auditing `fdb`'s lock hierarchy across `views.rs`, `view_drop.rs`, `checkpoint.rs`, `view_checkpoint.rs`, `commit.rs`, `cdc.rs`, and `revocation.rs` shows an acyclic lock order (`view_checkpoints.pass` -> `checkpoint_gate` -> `commit_ddl_gate` -> `view_checkpoints.publish` / `catalog_persist_lock` -> `views.inner` -> `catalog` -> `cdc.inner`).

Instead, there is a **confirmed lost-wakeup deadlock during `Store::drop` in `frt/crates/frt-store/src/follow.rs` (lines 100–122) and `inbox.rs` (`Wake`)**:

```rust
// frt/crates/frt-store/src/follow.rs
pub(crate) fn close(&self) {
    self.closing.store(true, Ordering::Release);
    self.wake.wake();               // swap(true): no unpark if `set` is already true
    if let Some(thread) = lock(&self.thread).take() {
        let _ = thread.join();      // blocks here forever
    }
}

fn work(&self) {
    ...
    loop {
        if !unfinished {
            self.wake.sleep();      // returns while `wake.set` is STILL true
        }
        if self.closing.load(Ordering::Acquire) { // <-- checked BEFORE wake.take()!
            break;
        }
        // <-- PREEMPTION WINDOW: `close()` sets `closing = true` and calls `wake()`,
        //     which sees `wake.set == true` and does NOT call `unpark()`.
        let woken = self.wake.take(); // <-- wipes `wake.set` to false!
        ...                         // runs `group.step`, sets `unfinished = false`
        // Next loop: `wake.sleep()` sees `set == false` and calls `std::thread::park()` FOREVER.
    }
}
```

This matches every observed symptom of seed 10129 in [`store_s2_results.md`](../../frt/plans/store_s2_results.md#open-a-run-that-hung):

1. **Late/end of run (~0.26 s for a ~0.2 s run):** triggers inside `Store::drop` -> `self.follower.close()` immediately after `wait_for_views(&store, 0)` returns and the final `Drop` job's `reply.send(Done::Dropped)` wakes `frt-follower`.
2. **Directory 128 left behind:** in `frt-sim/src/live.rs`, `let dir = TempDir::new()` is declared before `let store = Store::open_unsynced(...)`, so `Store::drop` runs before `TempDir::drop`; hanging in `Follower::close` leaves the directory on disk.
3. **WAL, `data.pax`, and `cdc/` last written at the exact same timestamp (14:16:38.52):** `Store::drop` closes `housekeeping` first (which finishes an in-flight checkpoint with `housekeeping_pause = 0..19 ms`), then `writer`, then blocks forever in `self.follower.close()`.
4. **None of the 10 s test timeouts fired:** `Store::drop` has no timeout.
5. **Non-deterministic on seed 10129 alone, seen only under 12-process contention:** preemption must land in the narrow window between `self.closing.load()` and `self.wake.take()`.

**Secondary minor hazard noticed in `follow.rs`:** in `Follower::work()` lines 127–134, if `group.step` panics repeatedly before `answer()`, `unfinished = true` causes an infinite retry loop without ever parking or exiting unless `closing` is checked.

**Recommended FRT fix (independent of this `fdb` plan, do before S2 Phase B):** check `self.closing.load(Ordering::Acquire)` *after* `self.wake.take()` (and before `group.step`), or fold `closing` into `Wake` (e.g., `Mutex + Condvar` matching `Writer`, `Reader`, `Housekeeping`, and `Deadlines`). Add a tight stress unit test in `frt-store` that repeatedly calls `wake()` concurrently with `Follower::close()`.

### 1.2 S2 Issues & Workarounds Directly Resolved by FI-27–FI-40

| S2 Issue / Workaround | Observed in | Resolved by | How it helps S2 |
| --- | --- | --- | --- |
| **4-app live-query ceiling & wrong error (`InvalidConfig` -> `Withheld`/`Internal`, not `Busy`)** | `store_s2_results.md` (Open for B), `store.rs:85–87` (`VIEWS_APPS = 4`) | **FI-35 + FI-31** | Lazy `ViewMemoryBudget` lets 32+ apps share 64–256 MiB without 1 GiB over-provisioning; `MemoryLimitScope` lets FRT map global/view-pool exhaustion directly to `Answer::Busy` and removes the racy `is_shortage` check in `reader.rs`. |
| **`shape.rs` `sqlparser` quoting bug, rejected `''`/`\'` in live query text, 256 MiB deep-stack spawn per `add`/`change`** | `store_s2_results.md` (Decided while building), `shape.rs` | **FI-34** (parameterized views) | `SqlSession::create_in_memory_view_params` binds `$1..$N` directly into `MirExpr::Literal` via `fdb-query`'s existing `view_graph`, removing `CAST(X'...' AS VARCHAR)`, lifting the `''`/`\'` install restriction, and removing `with_deep_stack` on `add`/`change`. |
| **Permanent dummy empty views (`frt_watch_*`, D5), `keeper_bytes` overhead, `Error::Raced` + 3× retry** | `store_s2_results.md`, `own.rs::keep_watching`, `writer.rs` | **FI-28** | Pre-arming in-memory delta buffering (`DbConfig::always_buffer_logical_deltas` / per-table opt-in) eliminates `CdcConsumerRaced` with zero dummy views, zero WAL/CDC writes, and zero `keeper_bytes` burned. |
| **Slow view creation on large tables (0.5–0.6 s at 1M rows, > 2 s timeout at 10M rows)** | `store_s2_plan.md` §2 (Phase A lists; permanent totals, joins, `DISTINCT`, `LIMIT`) | **FI-36** | Ephemeral index-backed seeding in `bootstrap_view_circuit` (including row-level rights predicates) drops selective view creation on 10M rows to `< 5 ms`. |
| **Stale `last_original_error` on pooled `UserSession`s** | `source.rs::in_session`, `reader.rs::run`, `app.rs` | **FI-32** | Clearing `last_original_error` on every `SqlSession` entry and `SqlBatchStream::next_batch` prevents misattributing an older private error from a pooled session. |
| **Cancelled `SqlBatchStream` ending with `Ok(None)` or partial post-cancel rows** | `reader.rs:647–652` defensive post-check | **FI-30** | Post-batch session cancellation check in `SqlBatchStream::next_batch_inner` guarantees `Error::Cancelled` without caller workarounds. |
| **Cannot override view step limit for bulk sync/catch-up commits without disabling per-user cap** | `store_s2_plan.md` §2 (D7 vs 100 hostile views) | **FI-33** | `set_view_step_limits(per_view, per_user)` lets bulk sync/join commits raise per-view and per-user limits together while preserving per-user eviction isolation. |
| **Active read snapshots (`QueryRows` / live snapshots) block WAL truncation and `drop_index` / `drop_subscription`** | S1 211 MB/30 s DoS, `join.rs` 500×2 ms string-matching retry loop, S2 housekeeping | **FI-27** | WAL truncates whenever no active *write* txn exists; `drop_index`/`drop_table` defer physical page reclamation past active read snapshots so drops succeed immediately and crash-safely. |
| **Multi-second checkpoint `fsync` stalls after large index builds / bulk joins** | S1 2.5–4.3 s stalls, S2 Phase F p99 targets | **FI-37** | Sorted, chunked, paced dirty-page writeback (`sync_file_range` / chunked `fdatasync`) before `checkpoint_gate.write()` keeps concurrent commit p99 well below 1 s. |
| **Speculative `checkpoint()` on `Error::Io`, hardcoded `FDB_RESERVE_PAGES`, WAL-reset guess, SQL `CREATE INDEX`, `grant.rs` + `deep.rs`, `Begun::second` lookahead, per-key SQL/Arrow write overhead** | `own.rs`, `grant.rs`, `deep.rs`, `reader.rs`, `app.rs`, `tx_fdb.rs` | **FI-29, FI-40, FI-34, FI-39, FI-38** | Replaces every remaining FRT workaround with typed, direct `fdb` APIs and lowers single-row write CPU. |

**Not an `fdb` issue:** the two other minor items noted in `store_s2_results.md` — `hostile` timing in debug builds under load and the untestable `take`-vs-wakeup comment in `follow.rs:269` (already handled by `if woken || !news.is_empty()`) — require no `fdb` change.

---

## 2. Phases & Ordering

Phases are ordered to unblock S2 Phase B/C/E/F first while grouping tightly coupled changes so each phase leaves the full test suite, `clippy`, and `layer_tests` / `docs_tests` green and can land as one commit (or one commit per FI inside P1/P4/P8).

| Phase | Deliverable | Items | Depends on | S2 / FRT Milestone Unblocked |
| --- | --- | --- | --- | --- |
| **P1** | Quick reliability, error hygiene & host diagnostics | FI-29, FI-30, FI-32, FI-40 | — | Removes `own.rs` Io probe, reserve hardcoding, WAL-reset guess; fixes pooled-session error & cancel leaks |
| **P2** | Scoped memory errors & lazy per-user view memory budget | FI-31, FI-35 | — | **Unblocks S2 Phase B** (32+ apps in 64 MiB, `Answer::Busy` without `is_shortage` heuristic) |
| **P3** | Zero-race delta buffering & per-user step limit overrides | FI-28, FI-33 | — | **Unblocks S2 Phase A/B cleanup & Y3** (removes D5 dummy views; enables bulk sync commits with live views) |
| **P4** | Typed host APIs: cancellable index build, structured rights, parameterized views | FI-34 | P1 (clean errors) | **Removes `shape.rs` quoting hack, `grant.rs`/`deep.rs` 256 MiB thread, `own.rs` SQL `CREATE INDEX`** |
| **P5** | Index-backed seeding for `CREATE MATERIALIZED VIEW` | FI-36 | P4 (benefits parameterized views) | **Unblocks S2 large-table totals/joins/`DISTINCT`/`LIMIT` (< 5 ms on 10M rows)** |
| **P6** | WAL truncation & deferred drops despite active read snapshots | FI-27 | P1 (`CheckpointOutcome`) | **Closes S1/S2 read-snapshot WAL DoS & removes `join.rs` retry loop** |
| **P7** | Paced dirty-page writeback before `checkpoint_gate.write()` | FI-37 | — | **Unblocks S2 Phase F / 10M-row index build p99 commit latency** |
| **P8** | End-of-stream indicator, user-scoped point gets & direct row-slice Z-set API | FI-39, FI-38 | — | Removes `Begun::second` lookahead in `reader.rs`; lowers per-row write CPU |
| **P9** | Docs, crate-layer gates, concurrency stress & FRT `fdb_facts` verification | all | P1–P8 | Release-ready handoff to FRT S2 Phase B–F |

**Recommended S2 fast-track:** land **P1 -> P2 -> P3 -> P4** first (all small-to-medium, zero on-disk format changes) alongside the `frt-store/src/follow.rs` hang fix; then land **P5 -> P6 -> P7 -> P8 -> P9**.

---

## 3. Architectural Decisions & Code-Verified Constraints

These decisions resolve subtleties discovered by inspecting `fdb` at `c1ed686`.

| # | Item | Decision | Reason / Code Fact |
| --- | --- | --- | --- |
| **D1** | FI-29 | Change `Error::RecoveryRequired` to carry a structured cause (`Error::RecoveryRequired(RecoveryCause)` or keep `Option<TableId>` plus dedicated `SyncFailed` helper, preferring `RecoveryCause::IncompleteDrop(TableId) \| RecoveryCause::SyncFailed { file, message } \| RecoveryCause::PriorSyncFailure`), AND propagate `RecoveryRequired` to WAL group-commit followers. | `Syncs::run` (`src/storage/syncs.rs`) currently returns `Error::Io` on the first failure. Additionally, `WalManager`'s `LeaderGuard::finish` (`src/wal/manager.rs:193`) flattens *all* leader errors to `(ErrorKind, String)` and reconstructs `Error::Io` for followers — followers waiting on a failed sync epoch must also receive `Error::RecoveryRequired`. Also preserve `src/ingest/retry.rs:40,91` distinguishing sync failure (`of_source`) from incomplete drop (`false`). |
| **D2** | FI-31 + FI-35 | Add `scope: MemoryLimitScope` (`Global \| Statement \| View \| UserViewPool \| GlobalViewPool`) to `Error::MemoryLimitExceeded` in `crates/fdb-query/src/error.rs`, and replace `ViewMemoryBudget`'s eager `claimed` reservation with a 3-tier `MemoryManager` hierarchy (`view -> user_pool -> global_view_pool`). | Because FI-35 makes view accounting lazy, hitting `in_memory_view_budget_bytes` moves from `Error::InvalidConfig` at view creation to `Error::MemoryLimitExceeded { scope: GlobalViewPool }` at allocation time. In `rights/errors.rs::for_user`, zero `requested`/`limit` when `scope` is `Global` or `GlobalViewPool` so no user learns database-wide usage, while keeping `scope` so FRT maps `Global`/`GlobalViewPool` directly to `Answer::Busy`. In `src/ingest/retry.rs::is_temporary`, treat `Global`/`GlobalViewPool` as temporary even when `requested > limit`. |
| **D3** | FI-35 | Keep `MemoryManager::user_pool()` distinct from `parent` (finding the ancestor with `scope == UserViewPool`), and implement fair-share eviction in `ViewRegistry::commit_deltas_with_publish` when `GlobalViewPool` is exhausted. | `ViewCdcHub::new` (`src/dbsp/view.rs:479`), `ViewCdcHub::publish` (`:657`), and `ViewMemoryStats::user_pool` (`:1686`) currently call `memory.shared_pool()` assuming `parent` is always the user pool. Under FI-35, host views have `parent = global_view_pool` and user views have `parent = user_pool -> global_view_pool`. On `GlobalViewPool` exhaustion: (a) during `CREATE`, fail the new view without touching other users; (b) during a commit step on the exact path, if flushing the failing view's spines still hits `GlobalViewPool` and another user pool uses more bytes than the failing view's user pool, evict the largest in-memory view of the largest user pool and retry the small view's step. |
| **D4** | FI-28 | Implement `DbConfig::always_buffer_logical_deltas: bool` (plus runtime `Database::set_delta_buffering(CdcRecordingScope)`) driving `RecordingPolicy::buffers()` **without** setting `includes()`. Do **not** wait for active transactions while holding `commit_ddl_gate.write()`. | **Deadlock trap:** `TxnState::commit_with_stats` (`src/db/txn.rs:1085`) acquires `commit_ddl_gate.read()`. Waiting for an active writer while holding `commit_ddl_gate.write()` would deadlock that writer's `commit()`. Meanwhile, `RecordingPolicy` (`src/cdc/log.rs:51–59`) already separates `includes(tid)` (disk WAL `LogicalDeltaChunk` + `.clog` writes) from `buffers(tid)` (RAM-only `pending_deltas` in `TxnState`). Setting `always_buffer_logical_deltas: true` adds **zero** WAL or `.clog` bytes when no consumer exists, eliminates `CdcConsumerRaced` completely, and requires zero dummy views. For databases with `always_buffer_logical_deltas: false`, optionally add an *off-gate* pre-arm + bounded cancellable wait for only active transactions that already have `dropped_delta_tables` intersecting the target tables (never blocking read-only txns, and never holding `commit_ddl_gate` while waiting). |
| **D5** | FI-33 | Replace `TxnOps::set_view_step_limit(Option<Duration>)` with `TxnOps::set_view_step_limits(per_view: Option<Duration>, per_user: Option<Duration>)` (and update `CommitSteps` + `tests/docs_tests.rs`). | Per V1 policy, avoid carrying two overlapping APIs. `Option<StepLimitOverride>` with `{ per_view: Option<Duration>, per_user: Option<Duration> }` lets callers raise both budgets independently (`Some(d)` = override to `d`, `None` = disable that cap) while keeping views that had no configured limit unmeasured. |
| **D6** | FI-34 | Expose: (1) `Database::create_index_with_cancel(..., token: &CancelToken)`, (2) `Database::apply_rights(&[RightsStatement])` + `Database::set_user_grants(user, &[TableGrantSpec], &[Action])` reusing the already-`pub` `RightsStatement` + `bind_row_predicate`, and (3) `SqlSession::create_in_memory_view_params(name, sql, params, options)` reusing `fdb-query`'s existing `view_graph(query, Some(params), ...)`. | `RightsStatement` (`src/rights/mod.rs:342`) is already public and `apply()` (`src/rights/store.rs:437`) already binds `condition` strictly via `bind_row_predicate` (`parse_expr` + `Token::EOF` check + `stack::with_syntax_headroom`). Likewise, `view_graph` (`crates/fdb-query/src/dbsp/view_plan.rs:43`) already lowers typed `values: Option<&[Value]>` directly into `MirExpr::Literal` nodes via `lower_query_with`. Because in-memory views are never persisted to `CatalogData` or re-parsed on reopen, zero SQL literal serialization is needed. |
| **D7** | FI-36 | Perform index selection **ephemerally during `bootstrap_view_circuit`** on a cloned/inspected `effective_graph: &PlanGraph` — never bake index dependencies into the persistent `DbspCircuit`. Support both prefix/range bounds (via existing `access_path.rs`) and bounded `IN (lit1, ...)` multi-probe lists (for row-level rights like `space IN (...)`). | `view_plan.rs:23` deliberately disables `enable_access_paths` in `view_graph` so views remain valid if an index is dropped later. Running `extract_access_paths` + `CatalogStats(self)` ephemerally against `effective_graph` at bootstrap time preserves index-independence while letting each `CircuitOp::Scan` consumer read only matching `RowId`s (deduplicated per scan, verified via `point_get_with_sweeper` against `snap`, rechecked by `CircuitOp::Scan`'s `pushed_filter`), with automatic fallback to full PAX scan if no selective index beats a scan or if a concurrent drop invalidates the index. |
| **D8** | FI-27 | Split WAL truncation and deferred drops cleanly using per-txn writer tracking in `TxnManager`: track `active_writers: HashMap<TxnId, ActiveWriter>` (written `TableId`s + first-write `Lsn`), populated lazily on first write (zero overhead on read-only txns). | Verified in `src/mvcc/outcomes.rs`: `Outcomes::settle()` and `WalRecord::Checkpoint` already preserve full MVCC visibility for active **read-only** snapshots across `wal.reset_with_checkpoint()`. Gating `keeps_log()` on `has_active_writers() \|\| cdc_retryably_degraded \|\| builds_index` immediately allows full `wal.log` truncation while arbitrary read snapshots stay open! On drops (`drop_index`, `drop_table`), fail with `Error::TransactionsActive` only if an active *write* txn has written to that table; otherwise unlink from live catalog maps immediately, persist a compact `PendingDrop` (root `PageId`, kind, overflow metadata, `until_txn_id`) in `CatalogData` + WAL, and reclaim pages once `oldest_active_txn_id() >= until_txn_id` (in `checkpoint()`, next DDL, or on `Database::open` recovery). Optional Stage 2 within P6 adds segmented WAL (`wal/NNNNNN.wal`) if long-running *write* txns or multi-minute index builds also need prefix recycling. |
| **D9** | FI-37 | Add `BufferPool::flush_dirty_paced(chunk_bytes)` that sorts dirty frames by `PageId` for sequential writes, writes in bounded chunks (8–16 MiB), and paces kernel writeback via Linux `sync_file_range` (pipelined async write + wait on previous chunk, falling back to chunked `fdatasync` on non-Linux) outside `checkpoint_gate.write()`. | Currently `write_before_checkpoint` calls `bp.flush_all()` up to 3× in random `HashMap` order followed by one giant blocking `fdatasync`, causing 2.5–4.3 s stalls. Sorting by `PageId` + pipelined chunk writeback prevents Linux page-cache writeback bursts while leaving `<= CHECKPOINT_DIRTY_PAGES` for the final sync under `checkpoint_gate.write()`. |

### Code-Verified Constraints to Respect Across All Phases

- **Crate boundary (`tests/layer_tests.rs`):** `crates/fdb-query` must never depend on `fdb` or add external crates beyond `arrow-*`, `getrandom`, `sqlparser`, `stacker`. Every new `.rs` file in either crate must be listed in `tests/layer_tests.rs`.
- **Exhaustive `Error` matches (no wildcards):** Any change to `Error` variants or fields must update all four exhaustive matches:
  1. `src/rights/errors.rs` (`ErrorScope::for_user` + `examples!` macro in tests),
  2. `src/dbsp/view.rs` (`evicts` + `ViewTerminalError`),
  3. `src/ingest/retry.rs` (`is_temporary`),
  4. `crates/fdb-query/src/error.rs` (`Display` / `Error`).
- **Two clippy builds:** Run both `cargo clippy --locked --all-targets` and `cargo clippy --locked` (without `--all-targets`, which disables `fdb-query/test-hooks`).
- **Docs gate (`tests/docs_tests.rs`):** Add any removed/renamed public symbol to `FORBIDDEN_IDENTIFIERS` and update `docs/*.md`, `README.md`, `AGENTS.md`.
- **`unsafe` blocks:** Document safety invariants on every new `unsafe` block (relevant only for Linux `libc::sync_file_range` in P7).

---

## 4. Detailed Phase Plans

### P1 — Quick Reliability, Error Hygiene & Host Diagnostics (FI-29, FI-30, FI-32, FI-40)

Small, isolated, zero-risk changes that remove four workarounds in FRT `own.rs`, `app.rs`, and `reader.rs`.

#### FI-29: Surface failed `fsync` immediately and expose `needs_recovery()`
- **Files:** `crates/fdb-query/src/error.rs`, `src/storage/syncs.rs`, `src/wal/manager.rs`, `src/db/mod.rs`, `src/rights/errors.rs`, `src/dbsp/view.rs`, `src/ingest/retry.rs`, `src/db/tests/failed_syncs.rs` (or existing failed-sync tests).
- **Changes:**
  1. Define `RecoveryCause` (or enrich `Error::RecoveryRequired`) in `crates/fdb-query/src/error.rs` so `Syncs::run` returns `Error::RecoveryRequired` on the *very first* failed sync while preserving the failing filename and underlying `io::Error` message (and distinguishing `IncompleteDrop(TableId)` from sync failure so `src/ingest/retry.rs` preserves `of_source` vs `false`).
  2. In `Syncs::run` (`src/storage/syncs.rs`), store `self.failed = true` and return `Err(Error::RecoveryRequired(...))` immediately instead of `Error::Io`.
  3. In `WalManager` (`src/wal/manager.rs`), track `sync_failed: bool` in `SyncEpochError` (populated by `LeaderGuard::finish` whenever `self.wal.syncs.have_failed()` or error is `RecoveryRequired`) so piggybacked group-commit followers also receive `Error::RecoveryRequired` instead of `Error::Io`.
  4. Expose `pub fn needs_recovery(&self) -> bool` on `Database` (`src/db/mod.rs`), returning `self.wal.syncs().have_failed() || self.catalog.read().unwrap().incomplete_drop.is_some()`.
- **Exit check:**
  - Fault-injection test on `data.pax` sync, `wal.log` sync (single commit + concurrent group-commit follower), and `checkpoint()` verifies the *very first* failing call returns `Error::RecoveryRequired` with the underlying I/O message and `db.needs_recovery() == true` immediately.
  - Incomplete drop test verifies `db.needs_recovery() == true` and `retry::is_temporary` still returns `false` for incomplete drop and `of_source` for failed sync.

#### FI-30: Check session cancellation after each batch in `SqlBatchStream`
- **Files:** `src/sql/executor.rs`.
- **Changes:**
  1. In `SqlBatchStream::next_batch_inner`, after `iter.next_batch(&ctx)` returns `Ok(Some(_))` or `Ok(None)`, re-check `self.cancelled.is_cancelled_by_session()`: if set, return `self.finish(Some(Error::Cancelled))`.
  2. If `!self.cancelled.is_cancelled_by_session() && self.cancelled.own.is_cancelled()`, return `self.finish(None)` (never yielding a partial batch computed during cancellation).
  3. Also apply the same post-check when `StreamInner::Static` yields a batch (if session token fired between entry and yield).
- **Exit check:**
  - Stress test cancelling a session's `CancelToken` from another thread during single-batch and multi-batch scans/joins/aggregates (1,000+ iterations): every cancelled pull returns `Err(Error::Cancelled)`, never `Ok(None)` or partial post-cancellation rows.

#### FI-32: Clear `last_original_error` on each `SqlSession` call
- **Files:** `src/sql/mod.rs`, `src/sql/executor.rs`, `src/rights/errors.rs`.
- **Changes:**
  1. Add `SqlSession::clear_last_original_error(&self)` (clearing `*self.last_original_error.lock() = None` only when `self.user.is_some()` — cheap single mutex store; or fast-path with an `AtomicBool` `has_original_error` so the common OK-to-OK path takes zero locks!).
  2. Call `clear_last_original_error()` at the entry of every user-scoped `SqlSession` operation: `prepare_mode`, `execute_prepared`, `execute_batch`, `open_stream` / `execute_prepared_stream_with_token`, `open_view_reader`, `ingest_target`, `apply_zset`, `check_zset` (and new FI-34/FI-38 methods).
  3. In `SqlBatchStream::next_batch` (`src/sql/executor.rs`) and `ViewReader::next_batch` / `ViewRows::next_batch` (`src/sql/view_reader.rs`), clear `user.last` at call entry before pulling the next batch (via a helper `UserErrors::clear()`).
- **Exit check:**
  - Unit tests: (a) failing user call -> `last_original_error().is_some()`, followed by succeeding user call -> `last_original_error().is_none()`; (b) failing call returning `Error::Withheld`, followed by a succeeding `SqlBatchStream::next_batch` -> `None`; (c) failing call returning a non-withheld error (e.g. `SqlParse`) records that exact error, never an older private error; (d) host session (`user == None`) stays unaffected.

#### FI-40: Expose writable-space budget and checkpoint truncation status
- **Files:** `src/storage/usage.rs`, `src/db/checkpoint.rs`, `src/db/mod.rs`, `src/lib.rs`.
- **Changes:**
  1. Add `pub writable_bytes: Option<u64>` (and `pub reserve_bytes: u64`, or `writable_bytes: Option<u64>` = `self.limits.map(|l| l.files)` matching `Limits::files` exact admission ceiling for ordinary writes) to `DatabaseSize` (`src/storage/usage.rs`). Note: the spec calls it `DatabaseSizeStats`; the live type in `fdb` is `DatabaseSize` (`src/storage/usage.rs:51`, re-exported in `src/lib.rs`).
  2. Define `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub struct CheckpointOutcome { pub lsn: Lsn, pub wal_truncated: bool }` in `src/db/checkpoint.rs` (re-export in `src/lib.rs`).
  3. Add `Database::checkpoint_with_outcome(&self) -> Result<CheckpointOutcome>` (and have `Database::checkpoint(&self) -> Result<Lsn>` delegate to it, or update `checkpoint()` directly if preferred — keeping `checkpoint() -> Result<Lsn>` plus `checkpoint_with_outcome() -> Result<CheckpointOutcome>` minimizes churn across 100+ test call sites while giving FRT the exact boolean!).
- **Exit check:**
  - Unit test verifying `db.stats().size.writable_bytes` equals the exact threshold where `DiskUsage::admit` rejects ordinary writes (`Limits::files`) across multiple page sizes and limits (both small-limit `MIN_RESERVE_PAGES` floor and large-limit `limit / 10`).
  - Unit test verifying `checkpoint_with_outcome().wal_truncated` is `true` when WAL resets and `false` when an active writer / index build / retryable CDC degradation keeps the log.

---

### P2 — Scoped Memory Errors & Lazy View Memory Budget (FI-31, FI-35)

**Highest-priority S2 Phase B unblocker.** Eliminates the 4-app ceiling and the racy `is_shortage` heuristic in FRT.

#### FI-31: Distinguish memory limit scopes in `Error::MemoryLimitExceeded`
- **Files:** `crates/fdb-query/src/error.rs`, `crates/fdb-query/src/exec/spill/memory.rs`, `crates/fdb-query/src/exec/spill/mod.rs`, `crates/fdb-query/src/lib.rs`, `src/lib.rs`, `src/rights/errors.rs`, `src/db/views.rs`, `src/dbsp/view.rs`, `src/ingest/retry.rs`.
- **Changes:**
  1. Add `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum MemoryLimitScope { Global, Statement, View, UserViewPool, GlobalViewPool }` in `crates/fdb-query/src/error.rs` (re-export in `fdb-query` and `fdb`).
  2. Add `scope: MemoryLimitScope` to `Error::MemoryLimitExceeded { requested: usize, limit: usize, scope: MemoryLimitScope }` (and update `Display` cleanly).
  3. Store `scope: MemoryLimitScope` on `MemoryManager`:
     - `MemoryManager::new(...)` -> `Global` (default), plus `new_with_scope(limit, ratio, scope)` and `child_with_scope(parent, limit, ratio, scope)`.
     - `SessionSettings::effective_memory_manager` creates child managers with `MemoryLimitScope::Statement`.
     - `ViewMemoryBudget` creates root with `GlobalViewPool`, user pools with `UserViewPool`, per-view managers with `View`.
     - `try_alloc` and `refusal` emit `closest.scope`!
     - `replay_view_seed_tail` (`src/db/views.rs:1322–1334`) stamps `memory.scope()` (`Global`) on `AdmittedReadOutcome::TemporaryPressure` / `PermanentlyOversized`.
  4. In `src/rights/errors.rs::ErrorScope::for_user`:
     - For `Statement | View | UserViewPool`: pass `requested`, `limit`, `scope` through unchanged.
     - For `Global | GlobalViewPool`: sanitize to `Error::MemoryLimitExceeded { requested: 0, limit: 0, scope: *scope }` (no cross-app memory side channel; host & FRT `answer()` match `Global | GlobalViewPool` -> `Answer::Busy`, and `Statement | View | UserViewPool` -> `Answer::TooLarge`).
  5. In `src/ingest/retry.rs::is_temporary`: `Error::MemoryLimitExceeded { requested, limit, scope } => matches!(scope, MemoryLimitScope::Global | MemoryLimitScope::GlobalViewPool) || requested <= limit`.
  6. Update `ViewTerminalErrorKind::MemoryLimitExceeded` in `src/dbsp/view.rs` to preserve `scope`.
- **Exit check:**
  - Dedicated tests trigger each of the 5 scopes (`Global`, `Statement`, `View`, `UserViewPool`, `GlobalViewPool`) independently and assert exact `scope`, host `requested`/`limit`, and user-sanitized values (`0`/`0` for `Global` & `GlobalViewPool`, preserved for `Statement`/`View`/`UserViewPool`).
  - Verify `rights/errors.rs` `every_error_has_its_treatment` covers both sanitized and kept scopes.

#### FI-35: Lazy per-user view memory accounting in `ViewMemoryBudget`
- **Files:** `crates/fdb-query/src/exec/spill/memory.rs`, `src/db/views.rs`, `src/db/mod.rs`, `src/dbsp/view.rs`, `src/db/tests/view_pools.rs`, `tests/in_memory_view_tests.rs`.
- **Changes:**
  1. Refactor `ViewMemoryBudget` (`crates/fdb-query/src/exec/spill/memory.rs`):
     - Replace eager `claimed: AtomicUsize` + `BudgetClaim` with `global: Arc<MemoryManager>` initialized with `(total.max(1), 1.0, MemoryLimitScope::GlobalViewPool)` (keeping `enabled: bool` for `total == 0` -> `Error::InvalidConfig("in-memory views are turned off...")`).
     - In `user_pool(user)`: construct a lazy child `MemoryManager::child_with_scope(Arc::clone(&self.global), self.user_pool_bytes, 1.0, MemoryLimitScope::UserViewPool)` with a lightweight `UserPoolDrop` cleanup guard (removes weak entry from `user_pools` map on last drop, claiming **zero** upfront bytes!).
     - In `memory_for_view(user, limit_bytes)`:
       - User view (`user_pool_bytes > 0`): `MemoryManager::child_with_scope(pool, limit_bytes, 1.0, MemoryLimitScope::View)`.
       - Host view (or `user_pool_bytes == 0`): `MemoryManager::child_with_scope(Arc::clone(&self.global), limit_bytes, 1.0, MemoryLimitScope::View)`.
     - Add `MemoryManager::user_pool(&self) -> Option<&Arc<MemoryManager>>` returning the first ancestor with `scope == MemoryLimitScope::UserViewPool` (replacing ambiguous `shared_pool()` checks in `ViewCdcHub::new`, `ViewMemoryStats::user_pool`, and tests).
     - Update `MemoryManager::room_for_waste(&self)` so it remains `self.available_bytes()` when `self.parent.is_some()` (naturally accounts for both user pool and global view pool headroom!) and `ViewCdcHub::publish` uses `self.memory.available_bytes() / 8`.
     - Update `InMemoryViewStats`: `claimed_bytes` becomes live `used_bytes` of `global` (or add `used_bytes: usize` and update `claimed_bytes` docs/tests per V1 policy).
  2. Update `out_of_memory` mapping in `src/db/views.rs` (`create_materialized_view_from_graph` & `replay_view_seed_tail`):
     - Only convert `Error::MemoryLimitExceeded` to `Error::ViewMemoryExceeded` when `scope` is `View` or `UserViewPool`!
     - Leave `MemoryLimitScope::GlobalViewPool` (and `Global`) as `Error::MemoryLimitExceeded { scope: GlobalViewPool | Global, .. }` so FRT's `open_view` distinguishes "global view budget full -> `Answer::Busy`" from "app's own view/pool too large -> `Answer::TooLarge`" (and `for_user` zeroes the global numbers)!
  3. **Fair eviction on `GlobalViewPool` exhaustion (`src/dbsp/view.rs`):**
     - In `ViewRegistry::commit_deltas_with_publish` (exact path): when a view's `prepare_or_evict` still fails with `MemoryLimitExceeded { scope: GlobalViewPool, .. }` after merging its own spines, inspect live in-memory views grouped by creator user pool usage.
     - If another user pool currently uses strictly more memory than the failing view's user pool, evict the largest in-memory view from the largest user pool (with `EvictionReason::OutOfMemory`), release its spines immediately, and retry preparing the smaller view (bounded retries to prevent infinite loops).
     - Otherwise (the failing view's user is already the largest consumer, or it is a host view), evict the failing view itself as before.
- **Exit check:**
  - Test: 32 distinct users each creating 1 small view (plus 1 `contents = none` view) succeed comfortably inside `in_memory_view_budget_bytes = 64 MiB` with `in_memory_view_user_budget_bytes = 64 MiB`.
  - Test: 1 hostile user filling its 64 MiB `UserViewPool` inside a 128 MiB global budget gets `ViewMemoryExceeded` / `OutOfMemory` on its own views while 10 other users' views are completely untouched.
  - Test: multiple hostile users filling a 16 MiB global budget trigger fair eviction of the largest consumer's view while an innocent user's small 160 KiB view survives commits.
  - Test: creating a new view when the global budget is already full fails the new view with `MemoryLimitExceeded { scope: GlobalViewPool, .. }` (sanitized to `0/0` for the user) without evicting any existing view.
  - All existing `src/db/tests/view_pools.rs` and `tests/in_memory_view_tests.rs` tests pass.

---

### P3 — Zero-Race Delta Buffering & Per-User Step Limit Overrides (FI-28, FI-33)

Directly eliminates FRT's D5 dummy views and unblocks bulk sync/catch-up commits alongside live views.

#### FI-28: Eliminate `CdcConsumerRaced` when attaching the first view or slot
- **Files:** `src/db/mod.rs` (`DbConfig`), `src/cdc/log.rs` (`RecordingPolicy`, `CdcLog`), `src/db/cdc.rs`, `src/db/views.rs`, `src/db/txn.rs`.
- **Changes:**
  1. Add `pub always_buffer_logical_deltas: bool` (default `false`) to `DbConfig` (`src/db/mod.rs`), plus runtime `Database::set_delta_buffering(&self, scope: CdcRecordingScope)` (in-memory only, takes `checkpoint_gate.read()` + `commit_ddl_gate.write()` briefly to swap the `RecordingPolicy`).
  2. In `src/cdc/log.rs`:
     - Add `always_buffer: CdcRecordingScope` (in-memory, initialized to `CdcRecordingScope::AllTables` when `DbConfig::always_buffer_logical_deltas` is `true`, else `Empty`) to `CdcLogInner` and include it in `RecordingPolicy::buffers(table_id)`:
       ```rust
       pub(crate) fn buffers(&self, table_id: TableId) -> bool {
           !table_id.is_system()
               && (self.includes(table_id)
                   || self.always_buffer.includes(table_id)
                   || self.feeds.binary_search(&table_id).is_ok())
       }
       ```
     - Crucially, `includes(table_id)` is **unchanged**: zero WAL `LogicalDeltaChunk` records and zero `.clog` frames are written unless an actual CDC slot or durable/async/seeding view requires them!
     - Verify `TxnState::commit_with_stats`: when `always_buffer` buffered `pending_deltas` on a table with `!live_policy.includes(tid) && !db.views.has_sync_views_for(tid)`, `prepare_commit_deltas` already skips that table in O(1) (`if !record_cdc && !need_views { continue; }`) and drops `pending_deltas` after commit.
  3. **Optional off-gate drain for non-pre-armed tables (`always_buffer_logical_deltas == false`):**
     - Add `TxnManager::active_dropped_delta_txns(&self, tables: &[TableId])` or a lightweight condvar wait *outside* `commit_ddl_gate` when transitioning a table from unbuffered to buffered:
       - Note carefully: check whether an explicitly-open uncommitted write transaction in a single-threaded test (such as `frt-sim/tests/fdb_facts.rs::live::only_the_first_view_of_a_table_lets_a_commit_fail`, where the SAME thread holds `txn` open and calls `create_view`!) would deadlock if `create_view` waited unconditionally!
       - **CRITICAL CATCH:** Look at `frt-sim/tests/fdb_facts.rs:344–349`! That test begins `txn`, writes a row on the main thread, calls `view(&mut app, ...)` on the **SAME** thread, and then calls `txn.commit()`! If `create_view` waited unconditionally for `txn` to finish, that single-threaded sequence would **deadlock**!
       - Therefore, **do NOT block `create_view` waiting for arbitrary open write transactions**. `DbConfig::always_buffer_logical_deltas: true` (and `Database::set_delta_buffering`) is the clean, 100% deadlock-free solution that satisfies FI-28's specification and allows FRT to delete `frt_watch_*` dummy views completely while preserving single-threaded `CdcConsumerRaced` safety when `always_buffer_logical_deltas == false`!
- **Exit check:**
  - Stress test with `always_buffer_logical_deltas: true`: 4 concurrent writer threads hammering a table while another thread repeatedly creates/drops the *first* in-memory view (both `contents = none` and `contents = full`) and durable CDC slot -> **0** `CdcConsumerRaced` failures across 10,000+ commits, zero missed or duplicated rows between seed snapshot and first delta, and zero `.clog` files created while no view/slot is attached.
  - Per-table opt-in test (`set_delta_buffering(CdcRecordingScope::Tables(...))`) verifies zero races on opted-in tables and unchanged behavior on non-opted-in tables.
  - Verify `always_buffer_logical_deltas: false` (default) preserves all existing `CdcConsumerRaced` tests (including single-threaded open-txn test).

#### FI-33: Preserve per-user step budgets in `set_view_step_limit`
- **Files:** `src/dbsp/step.rs`, `src/db/txn.rs`, `src/db/tests/` (step limit tests), `tests/in_memory_view_tests.rs`, `tests/docs_tests.rs`, `docs/RUST_API.md`.
- **Changes:**
  1. In `src/dbsp/step.rs`:
     - Define `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub(crate) struct StepLimitOverride { pub per_view: Option<Duration>, pub per_user: Option<Duration> }`.
     - Replace `CommitSteps::limit: Option<Option<Duration>>` with `override_limits: Option<StepLimitOverride>`.
     - In `CommitSteps::timer(view, limits)`:
       - `limit`: if `Some(ov)` -> `ov.per_view` (only if view had a configured `limits.own` or `limits.user`? Wait: preserve existing invariant "A view without a limit does not get one" — i.e., `limits.own.and_then(|own| match self.override_limits { Some(ov) => ov.per_view, None => Some(own) })`!).
       - `user`: if `limits.user` is `Some((user, default_user_limit))` -> apply `match self.override_limits { Some(ov) => ov.per_user, None => Some(default_user_limit) }`! If `Some(limit)`, keep `UserWatch { user, limit, ... }`; if `None`, turn off per-user limit for this commit.
  2. In `src/db/txn.rs`:
     - Add `pub fn set_view_step_limits(&mut self, per_view: Option<Duration>, per_user: Option<Duration>)` on `TxnOps<D>`.
     - Remove `set_view_step_limit` per V1 policy (and add `"set_view_step_limit"` to `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs` and update `docs/RUST_API.md`), OR if preferred keep `set_view_step_limits` as the sole API.
- **Exit check:**
  - Unit tests in `src/dbsp/step.rs` covering all combinations of `(per_view, per_user)`: `(Some, Some)`, `(Some, None)`, `(None, Some)`, `(None, None)`, plus views without limits.
  - Integration test in `tests/in_memory_view_tests.rs`: User A has 10 slow views, User B has 2 fast views; a bulk commit with `set_view_step_limits(Some(200ms), Some(80ms))` enforces the 80 ms aggregate cap across User A's views (evicting User A's views with `EvictionReason::UserTooSlow { limit: 80ms }`) while User B's views stay live and accurate.

---

### P4 — Typed Host APIs: Cancellable Index Build, Structured Rights & Parameterized Views (FI-34)

Removes SQL string construction and 256 MiB deep-stack round-trips from FRT `own.rs`, `grant.rs`, `deep.rs`, and `shape.rs`.

#### FI-34a: Cancellable `Database::create_index_with_cancel`
- **Files:** `src/db/index_build.rs`.
- **Changes:**
  1. Add:
     ```rust
     pub fn create_index_with_cancel(
         &self,
         name: impl Into<String>,
         table_id: TableId,
         column_indices: Vec<usize>,
         unique: bool,
         cancel: &CancelToken,
     ) -> Result<IndexId>
     ```
     wrapping `self.create_index(name, table_id, column_indices, unique)` in `stop::cancellable(Some(cancel.cancellation()), || ...)`.
- **Exit check:**
  - Integration test cancelling a large index build via `CancelToken` returns `Error::Cancelled`, frees/abandons index pages cleanly (verified via `pax-inspect` / next checkpoint), and leaves the table intact.

#### FI-34b: Structured Rights API
- **Files:** `src/rights/mod.rs`, `src/rights/store.rs`, `src/lib.rs`.
- **Changes:**
  1. Re-export `Action` and `RightsStatement` from `src/lib.rs` (already `pub` in `src/rights/mod.rs`).
  2. Add a typed `TableGrantSpec` struct in `src/rights/mod.rs`:
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq)]
     pub struct TableGrantSpec {
         pub relation: String,
         pub actions: Vec<(Action, Option<Vec<String>>)>,
         /// Optional SQL row predicate expression (strictly parsed via `bind_row_predicate`,
         /// never spliced into a SQL statement).
         pub condition: Option<String>,
     }
     ```
  3. Expose two host methods on `Database` (`src/rights/store.rs`):
     - `pub fn apply_rights(&self, statements: &[RightsStatement]) -> Result<()>` (makes existing `apply_rights_statements` public!).
     - `pub fn set_user_grants(&self, user: &str, database_actions: &[Action], grants: &[TableGrantSpec]) -> Result<()>`: atomically ensures `user` exists (creates if absent), replaces all of `user`'s grants in one `store_rights` transaction (so no intermediate revocation gap occurs, and unchanged reads preserve the user's `RightsStamp` and live views!).
     - Note: in `TableGrantSpec`, reject non-relation actions (`CreateTable`/`CreateView`) cleanly and reject relation actions in `database_actions` cleanly. Validate that `condition` is parsed solely by `bind_row_predicate` (already enforces single expression + `Token::EOF` + `check_token_budget` + `stack::with_syntax_headroom` + `is_infallible_pred`).
- **Exit check:**
  - Tests verifying `set_user_grants` atomically creates/updates grants, preserves `RightsStamp` and live views when read grants are unchanged, revokes affected views when read columns or condition change, and rejects adversarial SQL injection payloads in `condition` (e.g., `"true; DROP TABLE t"`, `"true) TO other"`, deeply nested parentheses `((((...))))` without overflowing a normal 2–8 MiB thread stack!).

#### FI-34c: Parameterized In-Memory Views
- **Files:** `crates/fdb-query/src/sql/binder/` (verify parameter binding on `SELECT` with `params`), `crates/fdb-query/src/dbsp/view_plan.rs`, `src/sql/views.rs`, `src/sql/mod.rs`, `src/db/views.rs`, `src/lib.rs`.
- **Changes:**
  1. Add a clean public options struct `InMemoryViewOptions` (or re-export `ViewOptions` / `RequestedStorage` or add builder methods):
     ```rust
     #[derive(Debug, Clone, Copy, Default)]
     pub struct InMemoryViewOptions {
         pub refresh_mode: ViewRefreshMode,
         pub limit_bytes: Option<usize>,
         pub limit_step_ms: Option<u32>,
         pub contents: bool, // default true
     }
     ```
  2. Add `SqlSession::create_in_memory_view_params(&self, name: &str, sql_query: &str, params: &[Value], options: InMemoryViewOptions) -> Result<()>` (and `Database::create_in_memory_view_params(&self, name, sql_query, params, options) -> Result<Arc<MaterializedView>>` for host calls):
     - Enforces `self.clear_last_original_error()`, `CancelToken`, `StatementKind::Schema` (or checks `Action::CreateView` right when a user is active — keep `self.allowed.check(StatementKind::Schema)?` consistent with `SqlSession::set_allowed`, or note in docs), and user `Rights` / `ViewCreator` exactly like SQL `CREATE MATERIALIZED VIEW`.
     - Parses `sql_query` as a **single** `SELECT` query (rejecting multi-statement SQL, DDL, DML) via `binder::parse_session(&catalog, sql_query)` -> `BoundStatement::Query(query)`!
     - Validates parameter count and types against `query.param_types` (matching `execute_prepared` coercion & `Value::Null` typing!). Check how `lower_query_with(&query, Some(&coerced_params))` handles `Value::Null`, `-0.0`, `NaN`, `-NaN`, `Infinity`, `-Infinity`, `Timestamp`, `VarChar` with quotes/backslashes/NUL, `VarBytes` with invalid UTF-8:
       - **Verify `lower_query_with` in `crates/fdb-query/src/sql/ir/lower.rs`:** confirm every `BoundExpr::Param` is replaced with `MirExpr::Literal(val, inferred_data_type)` preserving exact bit patterns for `-0.0`/`NaN` and exact `DataType` for `Value::Null`!
     - Passes `BoundViewPlan::bind_with_params(db, &query, Some(&coerced_params), view_options)` into `db.create_materialized_view_from_graph(...)`.
     - Records `sql_definition` as the original parameterized SQL (never re-parsed since the view is strictly `ViewStorage::InMemory`).
     - Rejects `CREATE MATERIALIZED VIEW` with parameters if durable (API only creates in-memory views, so durable views are unaffected).
- **Exit check:**
  - Randomized differential test (10,000+ cases across all 9+ `Value` types including `NULL`, `-0.0`, `NaN`, `-NaN`, `+/-Infinity`, quotes `''`, `\'`, `--` comments, `; DROP TABLE`, NUL bytes, invalid UTF-8 `VarBytes`): view snapshot + incremental deltas after random mutations equal parameterized `SELECT` executed with the exact same `params`.
  - Rights test: user without `CREATE VIEW` or without `SELECT` on a referenced table/column gets `AccessDenied` / `TableNotFound`; view respects user's row-level filter and is revoked when user's rights change; `contents = none` works with parameters too.

---

### P5 — Index-Backed Seeding for `CREATE MATERIALIZED VIEW` (FI-36)

Makes creating filtered materialized views (totals, joins, `DISTINCT`, `LIMIT`, and Phase A lists) O(matching rows) instead of O(table size), cutting 10M-row filtered view creation from > 2 s to < 5 ms.

- **Files:** `crates/fdb-query/src/sql/opt/access_path.rs`, `crates/fdb-query/src/dbsp/circuit/mod.rs`, `src/db/views.rs`, `src/exec/storage/` (reuse `index_key_bounds` / `IndexScan` helpers).
- **Changes:**
  1. **Extend `access_path.rs` for `IN (lit1, lit2, ...)` multi-probe predicates (when not already covered):**
     - Row-level rights in FRT frequently take the form `space IN (1, 2, 3)` combined with `AND list = 7`.
     - Add an optional `InList` / multi-prefix extraction helper (capped at e.g. `MAX_IN_PROBES = 64` constant values on the leading or next equality column of an index) so `WHERE space IN (1, 2, 3) AND list = 7` produces 3 exact prefix probes on index `(space, list)` instead of falling back to a full scan!
  2. **Ephemeral index plan selection for view bootstrap:**
     - In `Database::create_materialized_view_from_graph` (`src/db/views.rs`), pass `&effective_graph` into `bootstrap_view_circuit` (and `seed_view_circuit_locked` via `view.optimized_graph()` during recovery).
     - Before calling `circuit.bootstrap_from_snapshot(...)`, clone `effective_graph` (tiny: tens of nodes) and run `extract_access_paths(&mut seed_graph, &CatalogStats(self))` using live table/index stats!
     - Map each `RelNode::Scan` (matching by `table_id` + scan order / `NodeId` recorded during `lower_plan_graph_to_circuit`) to an optional `SeedIndexPlan { index_id, eq_prefix, range_lower, range_upper, in_probes, cost }` — keeping it ONLY when `cost.is_none_or(|c| c.prefers_index())` AND the index was complete at `snap.read_ts` (not currently in `catalog.building`).
  3. **Per-scan callback in `DbspCircuit::bootstrap_from_snapshot`:**
     - Currently (`crates/fdb-query/src/dbsp/circuit/mod.rs:884`), `bootstrap_from_snapshot` groups all `CircuitOp::Scan`s for the same `table_id` into one full-table `scan(id, &projection, emit)` call.
     - Enhance `bootstrap_from_snapshot` so scans with an index plan run independently via their selective index (only sharing a single PAX scan across scans of `table_id` that have *no* selective index plan!). This handles self-joins cleanly (e.g., `tasks a JOIN tasks b ON ... WHERE a.space = 7`).
  4. **Index-backed snapshot reader in `src/db/views.rs`:**
     - Given a `SeedIndexPlan` and `snap: &Snapshot`:
       - Acquire `Arc<IndexHandle>` via `self.get_index_handle(index_id)`. If missing (`IndexIdNotFound`, e.g., concurrently dropped), fall back transparently to the existing full PAX scan!
       - Stream candidate `RowId`s via `index_scan_range` (for each prefix/range or `IN` probe), deduplicating `RowId`s in a `HashSet<RowId>` (necessary because MVCC updates can leave multiple index entries pointing to the same `RowId`!) and checking `stop::check()` / `circuit.cancellation()` periodically.
       - Sort batches of `RowId`s (e.g. 1,024 at a time) for better PAX leaf locality, fetch visible rows via `point_get_with_sweeper(&self.bp, &self.txn_mgr, &handle, rid, Some(projection), snap, None)`, convert to Arrow `RecordBatch`, and pass to `emit(batch)` (where `CircuitOp::Scan`'s `pushed_filter` still performs the exact predicate recheck!).
       - Note: charge `HashSet<RowId>` memory against `self.memory_mgr` (or cap deduplication memory / fall back to PAX scan if candidate count exceeds e.g. 10% of table rows or memory budget!).
- **Exit check:**
  - Benchmark / timed test on a 1M-row and 10M-row table with index on `(space, list)`: `CREATE MATERIALIZED VIEW ... IN MEMORY AS SELECT count(*) FROM tasks WHERE space = 7 AND list = 3` (and with user row-level grant `WHERE space IN (7, 8)`) completes in `< 5 ms` (well under FRT's 2 s timeout).
  - Randomized equivalence test: 500+ random queries (aggregates, joins, self-joins, `DISTINCT`, `LIMIT`, user row-level rights, `NULL`, `-0.0`, `NaN`, `IN (...)`, ranges, multi-version updated rows, concurrent writers + concurrent `DROP INDEX`) produce identical initial snapshots AND subsequent incremental deltas to full-scan seeding.

---

### P6 — WAL Truncation & Deferred Drops Despite Active Read Snapshots (FI-27)

Closes the S1/S2 read-snapshot WAL DoS (211 MB / 30 s) and eliminates FRT's `500 × 2 ms` retry loop in `frt-sync/src/join.rs`.

#### P6-A: Track active write transactions and truncate WAL past read-only snapshots
- **Files:** `src/mvcc/txn.rs`, `src/db/txn.rs`, `src/db/checkpoint.rs`, `src/wal/recovery.rs` (verify invariants).
- **Changes:**
  1. In `TxnManagerState` (`src/mvcc/txn.rs`):
     - Add `active_writers: HashMap<TxnId, HashSet<TableId>>` (or `SmallVec` / `Vec<TableId>` since most txns touch 1–3 tables).
     - Add `TxnManager::mark_table_written(&self, txn_id: TxnId, table_id: TableId)` called once per `(txn, table)` on first write in `TxnState::write_row` (guarded by `self.written_tables.insert(table_id)` in `TxnState` so repeated writes to the same table take zero locks!).
     - Clear `st.active_writers.remove(&txn_id)` in `publish_commit`, `abort`, `abort_local`, `finish_readonly`, `mark_aborted`.
     - Expose `TxnManager::has_active_writers(&self) -> bool` and `TxnManager::has_active_writer_on(&self, table_id: TableId) -> bool`, plus `TxnManager::oldest_active_txn_id(&self) -> TxnId` (taking `min` across `active.keys()` and `retained_history.values().map(|r| r.oldest_txn)`, matching `TxnManagerState::oldest_txn()`).
  2. In `Database::keeps_log` (`src/db/checkpoint.rs`):
     - Replace `!no_active_txns` (`oldest_active_read_ts() < next_commit_ts`) with `self.txn_mgr.has_active_writers()`!
     - Keep `cdc_retryably_degraded || builds_index` as before.
     - **Double-check recovery soundness:**
       - `checkpoint()` holds `checkpoint_gate.write()` and runs `bp.flush_all()`, `cdc.flush_and_sync()`, `persist_catalog()`, `forget_ended_txns()`.
       - Any active read-only txn `R` has `R >= settled_before` (guaranteed by `Outcomes::settle()`), has written zero pages, and is absent from `committed_txns`/`aborted_txns`.
       - If crash happens before `R` writes: recovery treats `R` as aborted/unused — exact!
       - If `R` later begins writing after `checkpoint()` releases `checkpoint_gate`: its writes go into the *new* `wal.log` after the checkpoint, and `R` joins `active_writers`, so the next checkpoint preserves them until `R` commits or aborts — exact!
  3. **Evaluate Segmented WAL (optional sub-step P6-C, only if needed for long-running *write* txns / index builds):**
     - Note in implementation results whether active-writer gating alone already satisfies all FRT workloads (since FRT's writer commits short batches sequentially, only read queries stay open long!).
     - If long-running *write* transactions or multi-minute index builds must also recycle pre-writer WAL prefixes: split `wal.log` into `wal/<seg_id:016>.wal` (e.g., 16 MiB segments) with `first_write_lsn` tracked per active writer and `build_start_lsn` per active index build, recycling segments with `end_lsn < min(checkpoint_lsn, min_active_writer_lsn, min_index_build_lsn)` and updating `WalFrameIter`, `recover()`, `pax-inspect`, `DiskUsage`, `private_fs` tests, and `docs/STORAGE_FORMAT.md`.

#### P6-B: Deferred physical page reclamation for `drop_index`, `drop_table`, and `drop_subscription`
- **Files:** `src/page/meta.rs` (`CatalogData`), `src/wal/record.rs`, `src/wal/recovery.rs`, `src/db/catalog.rs`, `src/db/checkpoint.rs`, `src/db/subscriptions.rs`, `src/db/mod.rs`, `src/ingest/subscriber.rs`, `src/btree/mod.rs`.
- **Changes:**
  1. Add compact `PendingDrop` entries to `CatalogData` (`src/page/meta.rs`, V1 format update):
     ```rust
     pub enum PendingDropKind {
         Index,
         Table { varlen_columns: Vec<u16> }, // or schema-free overflow discovery from PAX leaf header
     }
     pub struct PendingDropEntry {
         pub root_page_id: PageId,
         pub kind: PendingDropKind,
     }
     ```
     (Check `src/btree/mod.rs::collect_table_pages`: if PAX leaf varlen/overflow pointers can be collected from `PaxLeafRef` + column types or `varlen_columns`, `PendingDropEntry` is ~16 bytes per pending drop so hundreds fit easily in Page 1!)
     Also track in-memory `pending_drops: Vec<(TxnId /* until_txn_id */, PendingDropEntry)>` in `CatalogState`.
  2. In `Database::drop_index_if` (`src/db/catalog.rs:426`) and `Database::drop_table_as` (`src/db/catalog.rs:803`):
     - Replace `self.check_no_transactions(...)` with:
       - If `self.txn_mgr.has_active_writer_on(table_id)` -> return `Err(Error::TransactionsActive(...))` (never rip a table/index out from under an active writer that already modified it!).
       - Otherwise:
         - **No active txns at all (fast path):** reclaim pages immediately via `free_pages_with_wal`, exactly as today.
         - **Active read txns (or writers on unrelated tables):**
           - Record `until_txn_id = self.txn_mgr.next_txn_id()` under `checkpoint_gate.write()` + `commit_ddl_gate.write()`.
           - Remove the index/table from live catalog lookup maps (`index_ids_by_name`, `table_indexes`, `indexes_by_id`, or `table_ids_by_name`, `tables_by_id`, `subscriptions`, `cdc_config`) and append `PendingDropEntry` to `CatalogData::pending_drops`.
           - Log the new catalog image (and `LogicalDdl::DropTable` if CDC-recorded) atomically in WAL and install Page 1.
           - **Do NOT free pages yet!** Any active read snapshot holding `Arc<TableHandle>` / `Arc<IndexHandle>` sees valid pages until it checks `stamps.validate` or finishes!
  3. **Reclamation path:**
     - Add `Database::reclaim_deferred_drops(&self)` (called inside `Database::checkpoint()` under `checkpoint_gate.write()`, and opportunistically on next `drop_index`/`drop_table` or when the last pre-barrier txn finishes):
       - For every entry with `until_txn_id <= self.txn_mgr.oldest_active_txn_id()`: collect its pages from `root_page_id`, free via `bp.free_pages_with_wal` (with `Reserve::Release`), and persist the updated `CatalogData` without the entry.
     - In `Database::open` (after `recover()`, before accepting transactions — when zero transactions are active!): immediately collect and free all `CatalogData::pending_drops` and persist the clean catalog!
  4. **Subscriptions (`src/db/subscriptions.rs` & `src/ingest/subscriber.rs`):**
     - Update `Database::check_droppable(table_id)` (`src/db/subscriptions.rs:189`) to check `self.txn_mgr.has_active_writer_on(table_id)` instead of `self.txn_mgr.has_active_except(&seeds.pins)`!
     - Verify `Database::drop_subscription(..., OnDrop::Drop)` always propagates typed `Error::TransactionsActive` directly when a writer on a subscription table actually blocks it (never formatting it into `SubscriptionInvalid` or another string error).
- **Exit check:**
  - **WAL DoS test:** continuous overlapping read queries (`SqlBatchStream` + explicit `BEGIN` read txns) running across sustained writes (10,000+ commits) while `checkpoint_with_outcome()` runs periodically -> `wal_truncated == true` every time, `wal.log` stays bounded (a few KiB after each checkpoint), and all read snapshots see exact MVCC visibility!
  - **Read-then-write upgrade test:** txn begins read-only -> checkpoint truncates WAL -> txn then writes and commits (and second variant: aborts / crashes before commit) -> crash recovery produces exact state with zero lost/phantom rows!
  - **Deferred drop + crash recovery tests:**
    - `drop_index` and `drop_table` and `drop_subscription(..., OnDrop::Drop)` succeed immediately while read snapshots on the *same* and *other* tables are open, and while write transactions on *other* tables are open.
    - Active `SqlBatchStream` on the dropped table invalidates cleanly (`StatementInvalidated`) without corrupt reads; active queries on other tables continue uninterrupted.
    - Once pre-drop readers finish and `checkpoint()` runs (or after simulated crash + reopen before reclamation), `pax-inspect verify` passes with zero leaked pages (`free_pages` matches expected) and zero ghost catalog entries.
  - Run `cargo test --locked --release --test concurrency_tests` and `cargo test --locked --test recovery_tests`.

---

### P7 — Paced Dirty-Page Writeback Before `checkpoint_gate.write()` (FI-37)

Eliminates multi-second `data.pax` `fdatasync` stalls during checkpoints after large index builds or bulk joins.

- **Files:** `src/storage/disk.rs`, `src/storage/buffer_pool.rs`, `src/db/checkpoint.rs`, `src/db/index_build.rs`, `src/bin/live-view-bench.rs`.
- **Changes:**
  1. In `src/storage/disk.rs`:
     - Add `DiskManager::initiate_writeback(&self, start_page: PageId, page_count: u32)` and `DiskManager::wait_writeback(&self, start_page: PageId, page_count: u32)`:
       - On `#[cfg(target_os = "linux")]`: use `libc::sync_file_range(self.file.as_raw_fd(), offset, nbytes, flags)` with documented `unsafe` invariants (`SYNC_FILE_RANGE_WRITE` to kick off async writeback; `SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER` to throttle the previous window so kernel dirty pages never pile up!). Handle `ENOSYS`/`EINVAL` (e.g., unusual FS) gracefully by falling back to `self.sync()`.
       - On non-Linux Unix: fall back to periodic `self.sync()`.
  2. In `src/storage/buffer_pool.rs`:
     - Add `BufferPool::flush_dirty_paced(&self, chunk_bytes: usize) -> Result<usize>` (default `chunk_bytes = 8 << 20`, i.e., 8 MiB):
       - Snapshot dirty `(PageId, fid)` pairs and **sort by `PageId`** so writes to `data.pax` are sequential.
       - Process in windows of `pages_per_chunk = (chunk_bytes / self.page_size()).max(1)`:
         1. Sync WAL up to the chunk's `max_dirty_lsn` (`sync_wal_up_to`).
         2. Write each still-dirty frame in the chunk via `disk.write_page` (checking `stop::check()` per page and taking per-frame write latch only for that single page).
         3. Kick off `disk.initiate_writeback` on the current chunk's page range, and `disk.wait_writeback` on the *previous* chunk's range (pipelined double-buffered writeback!), then yield briefly (`let_others_in()`) between chunks so concurrent OLTP commits aren't starved on disk queues.
       - Wait on the final chunk's writeback (no full `fdatasync` required on every intermediate chunk; final `flush_all()` under `checkpoint_gate.write()` still performs the authoritative `self.disk.sync()`!).
     - Also sort dirty entries by `PageId` in `BufferPool::flush_all()` itself for sequential I/O!
  3. In `src/db/checkpoint.rs`:
     - Update `Database::write_before_checkpoint` to call `self.bp.flush_dirty_paced(8 << 20)` across up to `CHECKPOINT_ROUNDS` until `dirty_pages() <= CHECKPOINT_DIRTY_PAGES`, syncing WAL backlog between rounds.
  4. Optional polish in `src/db/index_build.rs`:
     - After each 64 MiB sorted portion in `IndexBuild::fill` (`add_portion`), if `bp.dirty_pages() > bp.capacity_pages() / 2`, trigger a single paced writeback pass (off-gate!) so 10M-row index builds don't hand a 100%-dirty buffer pool to the subsequent checkpoint.
- **Exit check:**
  - Extend `live-view-bench` (`maintenance` / index-build subcommand) to measure p50/p99/max single-row commit latency during a large (1M–10M row) index build and the checkpoint immediately following it (local disk, `TMPDIR` on local FS, respecting memory/disk guards via `bench_tmp::local_tmp`).
  - Verify p99 single-row commit latency stays well below 1 s (no multi-second stalls) and total build + checkpoint wall time does not regress by > 10%.
  - Verify crash-recovery tests (`recovery_tests`, `failed_syncs`) still pass completely (`flush_all` under `checkpoint_gate.write()` still issues full `disk.sync()` and respects `Syncs::run`).

---

### P8 — Hot-Path Efficiency (FI-39, FI-38)

Removes `Begun::second` lookahead in FRT `reader.rs` and reduces per-row write/check CPU in FRT `app.rs` & `tx_fdb.rs`.

#### FI-39: End-of-stream indicator on `SqlBatchStream`
- **Files:** `crates/fdb-query/src/exec/pipeline/mod.rs` (`PipelineSource`), `crates/fdb-query/src/exec/pipeline/scheduler/mod.rs` (`StageStepperState`, `PipelineBatchIter`), `crates/fdb-query/src/exec/pipeline/operators/` (`MemoryBatchSource`, `ValuesSource`, etc.), `src/exec/storage/scan.rs` (`IndexScanSource`, `PaxMorselSource`), `src/sql/executor.rs` (`SqlBatchStream`).
- **Changes:**
  1. Add `fn is_exhausted(&self, _local: &Box<dyn Any + Send>) -> bool { false }` (default `false`) to `PipelineSource` trait, and implement exact `true` on sources that know EOF immediately after yielding their final batch:
     - `MemoryBatchSource` / `ValuesSource` / `EmptySource` (backs `Sort`, `HashAggregate`, `TopK`, `HashJoin`, `Distinct`, `VALUES`, `PointGet`!),
     - `IndexScanSource` (knows remaining candidate `RowId`s / cursor exhaustion),
     - `PaxMorselSource` (when leaf cursor & morsel queue are drained).
  2. Add `PipelineBatchIter::is_exhausted(&self) -> bool`: true iff `self.state.queue` is empty, `self.state.pending_input` is `None`, `self.source` is `None` or `source.is_exhausted(src_local)`, AND no remaining operator in `self.ops` can emit rows on flush (i.e., `ops` are all stateless / already flushed!).
  3. Expose on `SqlBatchStream`:
     - `pub fn is_exhausted(&self) -> bool`:
       - `StreamInner::Done` -> `true`,
       - `StreamInner::Static(iter)` -> `iter.len() == 0`,
       - `StreamInner::Pipeline { iter, .. }` -> `iter.is_exhausted()`.
     - `pub fn next_batch_with_eof(&mut self) -> Option<Result<(ExecBatch, bool)>>`: pulls the next batch and checks `self.is_exhausted()`; when `eof == true`, calls `self.finish(None)` immediately (propagating any `finish_readonly` error) so the owned `ReadOnlyGuard` MVCC snapshot is released on the *exact* call that delivers the final batch without requiring a follow-up `next_batch()` poll!
- **Exit check:**
  - Unit & integration tests for single-batch queries (`PointGet`, small `IndexScan`, `COUNT(*)`, `ORDER BY ... LIMIT`, `VALUES`, `SHOW TABLES`) and multi-batch queries: `next_batch_with_eof` returns `Some(Ok((batch, true)))` on the final batch and immediately releases the autocommit MVCC snapshot (`oldest_active_read_ts()` advances right after the final batch without a second poll!).
  - Test that multi-batch queries never spuriously report `eof == true` early, and that `SqlBatchStream::next_batch` remains 100% backwards-compatible in behavior.

#### FI-38: User-scoped point lookups and direct row-slice Z-set APIs
- **Files:** `src/sql/mod.rs`, `src/rights/policy.rs` / `src/rights/mod.rs`, `src/ingest/mod.rs`, `src/ingest/apply.rs`, `src/db/txn.rs`, `src/lib.rs`.
- **Changes:**
  1. **User-scoped point lookups (`SqlSession::get_by_key` / `get_many_by_key`):**
     - Add `SqlSession::get_by_key(&self, table: &str, key: &[Value]) -> Result<Option<Vec<Value>>>` and `SqlSession::get_many_by_key(&self, table: &str, keys: &[&[Value]]) -> Result<Vec<Option<Vec<Value>>>>`.
     - Behavior & security invariants (identical to `SELECT <readable cols> FROM <table> WHERE <pk> = $1`):
       - Calls `clear_last_original_error()`, checks `CancelToken`, checks `StatementKind::Query`, and sanitizes errors via `self.returned(..., Call::Statement)`.
       - Resolves `table` through user's `Action::Select` right (`Caller::read_right`): hidden table -> `TableNotFound`; no `SELECT` -> `AccessDenied`; table without primary key or key length/type mismatch -> `InvalidSchema` / `TypeMismatch`; primary key columns must be readable by the user (otherwise `AccessDenied` — cannot probe hidden key columns!).
       - Uses `self.active_txn` if open, or a short `ReadOnlyGuard` (for `get_many_by_key`, all keys share ONE snapshot!).
       - Performs direct `index_lookup_prefix` on the primary key index + `point_get_with_sweeper` with the table's full/needed columns, evaluates the user's `Action::Select` row `Condition` (`MirExpr` / `VecExpr`) — returning `None` if the condition is not `TRUE` (never leaking row existence!) — and projects strictly the user's readable columns in table column order (zero hidden column values!).
       - Re-checks `RightsStamp` after reading (identical to `SqlSession::check_still_readable`) so no row is returned after revocation.
  2. **Direct row-slice Z-set APIs (`check_zset_rows` / `apply_zset_rows`):**
     - Define `pub struct IngestRowsDelta<'a> { pub target: &'a IngestTarget, pub rows: &'a [(Vec<Value>, Weight)] }` (re-export in `src/lib.rs`).
     - In `src/ingest/apply.rs`: factor out `fold_row_slices` alongside `fold_weighted_rows` so `OwnedTransaction::apply_zset_rows` / `check_zset_rows` and `SqlSession::apply_zset_rows` / `check_zset_rows` feed directly into the exact same `TableDelta` validation, conflict detection, rights policy enforcement, and write pipeline — completely bypassing `rows_to_record_batch` and Arrow `RecordBatch` allocation!
     - Add `IngestTarget::is_valid(&self, db: &Database) -> bool` (and `SqlSession::is_ingest_target_valid(&self, target: &IngestTarget) -> bool`) so callers like `frt-sync/src/tx_fdb.rs` can cache `IngestTarget` across batches and re-resolve only on schema/index/rights changes.
  3. **Optional follow-up (deferred unless S2 Phase F profiling flags batch-copy CPU):** region-writer target for `ExecBatch::detached_into(...)`.
- **Exit check:**
  - Twin / information-leakage tests for `get_by_key` & `get_many_by_key`: hidden tables, hidden columns, row-level `WHERE` filters, `NULL`s, revoked rights mid-call, and key-type mismatches match parameterized `SELECT` identically and never leak hidden data.
  - Equivalence tests for `apply_zset_rows` / `check_zset_rows` vs `apply_zset` / `check_zset` across inserts, updates, deletes, duplicate rows canceling to weight 0, unique conflicts, user rights (`INSERT`/`UPDATE`/`DELETE` + column masks + `WHERE` conditions), and `IngestConfig::max_rows_per_txn`.
  - Microbenchmark comparing single-row `get_by_key` + `apply_zset_rows` (without `fsync`) against prepared SQL `SELECT` + Arrow `apply_zset` to confirm measurable CPU reduction below the ~0.42 ms S1 baseline.

---

### P9 — Documentation, Crate Hygiene & Full Verification

- **Files:** `docs/RUST_API.md`, `docs/STORAGE_FORMAT.md`, `docs/OPERATIONS.md`, `docs/ARCHITECTURE.md`, `tests/layer_tests.rs`, `tests/docs_tests.rs`, `plans/frt_improvements_6_results.md`.
- **Checklist:**
  1. Update `tests/layer_tests.rs` for any new source files in `crates/fdb-query/src/` or `src/`.
  2. Update `tests/docs_tests.rs` `FORBIDDEN_IDENTIFIERS` for any removed/renamed public API (e.g., `set_view_step_limit` if replaced by `set_view_step_limits`) and fix all referenced docs.
  3. Update `docs/STORAGE_FORMAT.md` for `CatalogData::pending_drops` (FI-27) and any WAL record changes.
  4. Run all repository verification commands:
     - `cargo fmt --all -- --check`
     - `cargo clippy --locked --all-targets`
     - `cargo clippy --locked` (without `--all-targets` to verify no `test-hooks` leaks)
     - `cargo test --locked --all-targets`
     - `cargo test --locked --release --test concurrency_tests`
     - `cargo test --locked --test recovery_tests`
     - `cargo test --locked --test layer_tests --test docs_tests --test bench_tmp_tests`
     - `pax-inspect verify` on databases exercised through FI-27 deferred drops + crash recovery
     - `live-view-bench` with `TMPDIR` on local disk for P5 (FI-36) and P7 (FI-37) numbers
  5. Cross-check against `frt`: update `frt` dependency and verify `cargo test -p frt-sim --test fdb_facts` and `--test live`!

---

## 5. Risks & Mitigations

| Risk | Phase | Mitigation |
| --- | --- | --- |
| Waiting for pre-arming write txns during view creation deadlocks single-threaded callers (`fdb_facts.rs`) or `commit_ddl_gate.read()` | P3 (FI-28) | Use `DbConfig::always_buffer_logical_deltas` (in-memory only, zero WAL/CDC cost); never wait under `commit_ddl_gate.write()`. |
| Lazy `ViewMemoryBudget` lets multiple hostile apps starve a small innocent app's view when global budget fills | P2 (FI-35) | Combine per-user `UserViewPool` cap with fair-share eviction of the largest consumer's largest view on `GlobalViewPool` exhaustion during exact commit steps; never evict existing views when a *new* view creation hits `GlobalViewPool`. |
| Changing `MemoryManager` parent chain breaks `ViewCdcHub` ring sizing or `ViewMemoryStats::user_pool` | P2 (FI-35) | Replace ambiguous `shared_pool()` with explicit `user_pool()` matching `MemoryLimitScope::UserViewPool`; keep `room_for_waste()` using `available_bytes()`. |
| Truncating WAL with active read-only txn loses an outcome if that txn later becomes a writer | P6 (FI-27) | Verified against `Outcomes::settle()`: active txn `>= settled_before`, so if it crashes before writing it stays aborted; once it writes after checkpoint, its writes land in the new WAL and it joins `active_writers`. Test explicitly with crash-after-upgrade! |
| Deferred drop frees pages still being read by an in-flight `PaxMorselSource` / `IndexScanSource`, or leaks pages on crash | P6 (FI-27) | Gate reclamation on `oldest_active_txn_id() >= until_txn_id` (including `retained_history`), refuse drop if an active *writer* touched that table, persist `PendingDropEntry` in Page 1 + WAL, and reclaim on `Database::open` recovery when 0 txns exist. |
| Index-backed view seeding diverges from full-scan seeding on MVCC multi-version rows, `NULL`s, `-0.0`/`NaN`, or concurrent `DROP INDEX` | P5 (FI-36) | Deduplicate `RowId`s per scan, always verify visibility via `point_get_with_sweeper` against `snap`, always run `CircuitOp::Scan`'s exact `pushed_filter` on emitted rows, and fall back to full PAX scan on missing/building index or non-selective estimate. |
| `sync_file_range` unavailable or behaves differently across filesystems | P7 (FI-37) | Gate behind `#[cfg(target_os = "linux")]`, fall back to chunked `disk.sync()` on `ENOSYS`/`EINVAL` or non-Linux, and always keep the authoritative `disk.sync()` in `flush_all()` under `checkpoint_gate.write()`. |
