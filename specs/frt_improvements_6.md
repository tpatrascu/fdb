# Improvements for FRT, part 6: performance, security, and reliability from code review

**Status:** proposed on 2026-12-27. The numbers continue those of [part 5](frt_improvements_5.md).
**Based on:** code inspection of fdb at `2c54a2b` and FRT at `a152c14` (without new runtime trials or benchmarks).

FI-1 to FI-26, sorted index builds, failed-sync stops, and torn-leaf repair are implemented. Reading the FRT call sites (`frt-store`, `frt-sync`, `frt-ipc`) alongside fdb's internals shows a set of remaining gaps where FRT still has to maintain workarounds, duplicate fdb's internal invariants, accept DoS/side-channel risks, or pay avoidable overhead on hot paths.

## 1. Summary

| # | Improvement | Category | Where in code | When |
| --- | --- | --- | --- | --- |
| [FI-27](#fi-27-truncate-wal-and-drop-indexes-or-temp-tables-despite-active-read-snapshots) | Truncate WAL and drop indexes/temp tables despite active read snapshots | Security, Reliability | [checkpoint.rs](../src/db/checkpoint.rs), [subscriptions.rs](../src/db/subscriptions.rs) | Before untrusted apps run concurrently (S2 / Y3) |
| [FI-28](#fi-28-eliminate-cdcconsumerraced-when-attaching-the-first-view-or-slot) | Eliminate `CdcConsumerRaced` when attaching the first view or slot | Reliability | [cdc.rs](../src/db/cdc.rs) | Before [store S2](../../frt/plans/store_s2_plan.md) phase A |
| [FI-29](#fi-29-surface-failed-fsync-immediately-and-expose-needs_recovery) | Surface failed `fsync` immediately as `RecoveryRequired` and expose `needs_recovery()` | Reliability | [syncs.rs](../src/storage/syncs.rs) | Any time, small change |
| [FI-30](#fi-30-check-session-cancellation-after-each-batch-in-sqlbatchstream) | Check session cancellation after `iter.next_batch()` in `SqlBatchStream` | Reliability | [executor.rs](../src/sql/executor.rs) | Any time, small change |
| [FI-31](#fi-31-distinguish-memory-limit-scopes-in-errormemorylimitexceeded) | Distinguish per-statement vs. global/view memory exhaustion in `Error::MemoryLimitExceeded` | Security, Reliability | [memory.rs](../crates/fdb-query/src/exec/spill/memory.rs), [errors.rs](../src/rights/errors.rs) | Before multi-app deployment |
| [FI-32](#fi-32-clear-last_original_error-on-each-sqlsession-call) | Clear `SqlSession::last_original_error` on each call | Security, Reliability | [sql/mod.rs](../src/sql/mod.rs) | Any time, small change |
| [FI-33](#fi-33-preserve-per-user-step-budgets-in-set_view_step_limit) | Preserve per-user step budgets when overriding `set_view_step_limit` | Security | [txn.rs](../src/db/txn.rs), [step.rs](../src/dbsp/step.rs) | Before bulk sync commits run alongside live views (S2 + Y3) |
| [FI-34](#fi-34-typed-host-apis-for-rights-cancellable-index-builds-and-parameterized-views) | Typed host APIs for rights, cancellable index builds, and parameterized views | Security | [db/rights.rs](../src/db/rights.rs), [index_build.rs](../src/db/index_build.rs), [views.rs](../src/db/views.rs) | Before S2 phase A (parameterized views) / S3 |
| [FI-35](#fi-35-lazy-per-user-view-memory-accounting-in-viewmemorybudget) | Lazy per-user view memory accounting in `ViewMemoryBudget` | Performance | [memory.rs](../crates/fdb-query/src/exec/spill/memory.rs) | Before S2 phase B/F |
| [FI-36](#fi-36-index-backed-seeding-for-create-materialized-view) | Index-backed seeding for `CREATE MATERIALIZED VIEW` | Performance | [views.rs](../src/db/views.rs) | S2 / large tables with totals and joins |
| [FI-37](#fi-37-paced-dirty-page-writeback-before-checkpoint_gatewrite) | Paced dirty-page writeback before `checkpoint_gate.write()` | Performance | [buffer_pool.rs](../src/storage/buffer_pool.rs), [checkpoint.rs](../src/db/checkpoint.rs) | Before 10M-row index builds / bulk joins |
| [FI-38](#fi-38-user-scoped-point-lookups-and-direct-z-set-apis) | User-scoped point lookups and direct Z-set ingestion without SQL/Arrow round-trips | Performance | [sql/mod.rs](../src/sql/mod.rs), [ingest/apply.rs](../src/ingest/apply.rs) | When profiles show write/check CPU matters |
| [FI-39](#fi-39-end-of-stream-indicator-on-sqlbatchstream) | End-of-stream indicator on `SqlBatchStream` to eliminate forced lookahead | Performance | [executor.rs](../src/sql/executor.rs) | Any time, small change |
| [FI-40](#fi-40-expose-writable-space-budget-and-checkpoint-truncation-status) | Expose writable-space budget and checkpoint WAL-truncation status directly | Reliability | [checkpoint.rs](../src/db/checkpoint.rs), [storage/usage.rs](../src/storage/usage.rs) | Any time, small change |

**Recommended order:**

1. **Quick reliability & security fixes:** FI-29, FI-30, FI-32, FI-40, FI-31.
2. **Pre-S2 enablers:** FI-28, FI-35, FI-34 (at minimum parameterized views), FI-33.
3. **DoS & large-table scaling:** FI-27, FI-36, FI-37.
4. **Hot-path efficiency:** FI-39, FI-38.

---

## 2. Security

### FI-27: Truncate WAL and drop indexes or temp tables despite active read snapshots

**Problem.** `Database::keeps_log` ([checkpoint.rs](../src/db/checkpoint.rs)) refuses to truncate `wal.log` whenever `self.txn_mgr.oldest_active_read_ts() < next_commit_ts`. Similarly, `Database::drop_index` and `Database::check_droppable` ([subscriptions.rs](../src/db/subscriptions.rs)) fail with `Error::TransactionsActive` whenever *any* transaction is active anywhere in the database.

In FRT, this has two consequences:

1. **Disk-exhaustion DoS by a single app:** as observed in [store S1 results](../../frt/plans/store_s1_results.md#several-apps), an app that keeps overlapping read queries open prevents WAL truncation indefinitely (211 MB in 30 s under 10,000 rows/s) and blocks dropping unused indexes.
2. **Brittle retry loop on space joins:** during a join, FRT creates temporary `join_<space>_*` tables via a subscription and drops them with `OnDrop::Drop`. Because unrelated spaces may be active at the same time, [join.rs](../../frt/crates/frt-sync/src/join.rs) currently retries `drop_subscription` in a `500 × 2 ms` sleep loop matching the error string `"while transactions are active"`.

**Proposal.**

- **Segmented WAL recycling:** replace single-file `reset_with_checkpoint` gating on "zero active transactions" with WAL segments recycled once their LSN is below `checkpoint_lsn` and not referenced by any active *write* transaction, unfinished index build, or retryable CDC repair window. Read-only MVCC snapshots read PAX pages and do not require old WAL segments.
- **Deferred physical reclamation on drops:** allow `drop_index` and `drop_table` (at minimum for tables/indexes that no active transaction references, or by unlinking from the catalog immediately and freeing pages once `oldest_active_read_ts` advances past the drop commit) instead of failing with `TransactionsActive`.
- Ensure `drop_subscription` propagates typed `Error::TransactionsActive` rather than formatting a string error when dropping still must wait.

**Done when**

- continuous overlapping read queries by one app do not prevent WAL truncation during `checkpoint()`; `wal.log` stays bounded under sustained writes;
- `drop_index` and `drop_subscription(..., OnDrop::Drop)` succeed while read transactions on other tables or spaces are open, and crash recovery leaves no leaked pages or ghost catalog entries;
- all existing MVCC visibility, crash recovery, and index-drop tests pass.

### FI-31: Distinguish memory limit scopes in `Error::MemoryLimitExceeded`

**Problem.** `Error::MemoryLimitExceeded { requested, limit }` is returned identically whether a query exceeded its own per-statement `statement_memory_limit_bytes`, the global `memory_limit_bytes` shared across all apps, a view's `limit_bytes`, or a user's view pool.

In FRT:

- [reader.rs](../../frt/crates/frt-store/src/reader.rs) tries to distinguish transient global pressure (`Answer::Busy`) from a query exceeding its own cap (`Answer::TooLarge`) using a racy post-hoc check (`own.query_memory() + limit > own.max_query_memory()`).
- [rights/errors.rs](../src/rights/errors.rs) passes `MemoryLimitExceeded { requested, limit }` straight through to the user; if the global limit triggered, `limit` reflects database-wide state rather than the app's own grant.

**Proposal.**

- Add a `scope: MemoryLimitScope` (`Statement | Global | View | UserViewPool`) field to `Error::MemoryLimitExceeded` (populated by `MemoryManager` from the failing manager's role).
- In `ErrorScope::for_user`, keep `Statement` / `View` / `UserViewPool` scoped to the user's own limits, and sanitize `Global` (for example zeroing `requested`/`limit` or withholding details) so an app cannot measure other apps' memory usage while the host can still map `Global` directly to `Answer::Busy`.

**Done when**

- unit tests trigger each scope independently and verify the exact `scope` reported to host and user;
- FRT can remove the `is_shortage` heuristic in [reader.rs](../../frt/crates/frt-store/src/reader.rs).

### FI-32: Clear `last_original_error` on each `SqlSession` call

**Problem.** `SqlSession::last_original_error` ([sql/mod.rs](../src/sql/mod.rs)) stores the original unredacted error in an `Arc<Mutex<Option<Arc<Error>>>>`, and nothing clears it when a subsequent call begins or succeeds.

In FRT, [app.rs](../../frt/crates/frt-store/src/app.rs) logs `"Last error of the session"` with a warning that it may be stale, and [own.rs](../../frt/crates/frt-store/src/own.rs) relies on inspecting `last_original_error()` immediately after `Error::Withheld` to detect `RecoveryRequired`. A missed clear or intervening call can misattribute an older private error to a later call.

**Proposal.**

- Clear `last_original_error` at the entry of every user-scoped `SqlSession` operation (and when a `SqlBatchStream::next_batch` call begins), so `last_original_error()` is `Some` if and only if the immediately preceding call failed with a user-sanitized error.

**Done when**

- a failing user call followed by a succeeding call leaves `last_original_error() == None`;
- a failing call whose error is not sanitized does not return an older private error from a previous call.

### FI-33: Preserve per-user step budgets in `set_view_step_limit`

**Problem.** `OwnedTransaction::set_view_step_limit` ([txn.rs](../src/db/txn.rs)) replaces each view's `limit_step_ms` for one transaction, **and turns off `in_memory_view_user_limit_step_ms` altogether**.

Because one hostile app can have up to 100 views (100 × 50 ms = 5 s on a single commit), [store S2](../../frt/plans/store_s2_plan.md#2-what-was-checked-beforehand) cannot use `set_view_step_limit` at all — even for legitimate large commits such as 5,000-row sync joins or 100+ entry catch-up chunks.

**Proposal.**

- Extend `set_view_step_limit` (or replace it with `set_view_step_limits(per_view: Option<Duration>, per_user: Option<Duration>)`) so the host can raise the per-view and per-user budgets together without disabling per-user isolation.

**Done when**

- a transaction with an overridden step limit still enforces the specified per-user aggregate limit across all views of a user and evicts only that user's views if exceeded;
- other users' views on the same commit are unaffected.

### FI-34: Typed host APIs for rights, cancellable index builds, and parameterized views

**Problem.** FRT currently has to construct SQL strings on the trusted host in three places because fdb only exposes the capability via SQL text:

1. **Rights:** [grant.rs](../../frt/crates/frt-store/src/grant.rs) splices app-supplied row conditions into `GRANT SELECT (...) ON "..." TO app_1 WHERE ...` strings and spawns a 256 MiB stack thread ([deep.rs](../../frt/crates/frt-store/src/deep.rs)) to parse-and-reprint them to defend against SQL injection into `Database::change_rights(&[&str])`.
2. **Cancellable index creation:** [own.rs](../../frt/crates/frt-store/src/own.rs) formats `"CREATE INDEX ... ON ... (...)"` into a `SqlSession` only because `Database::create_index` ([index_build.rs](../src/db/index_build.rs)) cannot take a `CancelToken`.
3. **Parameterized live views:** `CREATE MATERIALIZED VIEW` refuses `$1` parameters, forcing S2 (`shape.rs`) to format arbitrary runtime parameter values (strings, bytes, floats, `NaN`, timestamps) as escaped SQL literals inside the view definition text.

**Proposal.**

- Add `Database::create_index_with_cancel(name, table_id, column_indices, unique, token: &CancelToken)`.
- Add a structured rights API (e.g., `Database::set_user_grants(user, &[TableGrantSpec])`) where table/column identifiers are passed as typed data and the optional row filter is parsed by fdb strictly as a single expression via `parse_predicate`, never spliced into a `GRANT` statement.
- Support bound parameters at view creation time (e.g., `SqlSession::create_in_memory_view_params(name, sql, params, options)`) where parameter values are bound directly into the logical plan / IR as typed `BoundExpr::Literal` nodes instead of SQL text.

**Done when**

- `frt-store` creates indexes, sets user grants, and creates parameterized views without formatting untrusted values or predicates into SQL strings;
- adversarial values (quotes, comments, semicolons, `NULL`, `-0.0`, `NaN`, invalid UTF-8 bytes) bound via the typed API match parameterized `SELECT` semantics across random runs.

---

## 3. Reliability

### FI-28: Eliminate `CdcConsumerRaced` when attaching the first view or slot

**Problem.** As documented in [cdc.rs](../src/db/cdc.rs), transactions that begin when no view or CDC slot exists skip buffering logical deltas (`delta_recording_armed == false`). When the first view or CDC slot is created on a table, any in-flight write transaction that began earlier is aborted at commit time with `Error::CdcConsumerRaced`. In S2 testing, 61 of 100 concurrent commits failed this way.

To avoid breaking app writes whenever the first live query opens, [store S2 (D5)](../../frt/plans/store_s2_plan.md#4-decisions-and-one-change-in-fdb) plans to keep a dummy empty materialized view alive on every shared table for the entire lifetime of the store.

**Proposal.**

- Add a lightweight option (`DbConfig::always_record_logical_deltas: bool`, or per-table delta-recording opt-in) so hosts like `frt-store` can keep logical delta recording armed on shared tables without creating dummy DBSP views; **or**
- Under `commit_ddl_gate.write()` when transitioning `delta_recording_armed` from `false` to `true`, wait for the bounded set of already-started write transactions on the affected tables to finish before publishing the view/slot, so ordinary commits do not fail with `CdcConsumerRaced`.

**Done when**

- creating the first in-memory view (with or without contents) on an actively written table causes zero `CdcConsumerRaced` commit failures, without any dummy view;
- no committed write is missed between the view's seed snapshot and its first incremental delta.

### FI-29: Surface failed `fsync` immediately and expose `needs_recovery()`

**Problem.** `Syncs::run` ([syncs.rs](../src/storage/syncs.rs)) sets `Syncs::failed = true` when a file sync fails, but returns a plain `Error::Io` on that call. Only the *next* write receives `Error::RecoveryRequired`.

Because `frt-store` must stop accepting writes and reopen immediately when any sync fails — even if the store then goes idle — [own.rs](../../frt/crates/frt-store/src/own.rs) currently calls `self.store.db().checkpoint()` after *every* `Error::Io` purely as a probe to see if `Syncs::failed` was tripped.

**Proposal.**

- Return `Error::RecoveryRequired` (preserving the underlying `io::Error` message/source, or adding a dedicated `Error::SyncFailed` that FRT maps to reopen) immediately on the call where `Syncs::run` fails.
- Expose `Database::needs_recovery(&self) -> bool` (alongside `cdc_degradation()`), returning `true` when `wal.syncs().have_failed()` or `catalog.incomplete_drop.is_some()`.

**Done when**

- the very first failed sync returns `Error::RecoveryRequired` (or sets `needs_recovery() == true` immediately on return);
- FRT can drop the speculative `checkpoint()` probe on `Error::Io` in [own.rs](../../frt/crates/frt-store/src/own.rs).

### FI-30: Check session cancellation after each batch in `SqlBatchStream`

**Problem.** `SqlBatchStream::next_batch_inner` ([executor.rs](../src/sql/executor.rs)) checks `self.cancelled.is_cancelled_by_session()` *before* calling `iter.next_batch(&ctx)`, but does not check it *after*. If the session's `CancelToken` fires while an operator is running and the operator terminates early with `Ok(None)` or a partial `Ok(Some(batch))`, `SqlBatchStream` treats that as clean completion or valid rows.

[reader.rs](../../frt/crates/frt-store/src/reader.rs) still carries a defensive post-check (`if call.token.is_cancelled() { return Err(fdb::Error::Cancelled); }`) specifically because S1 observed cancelled streams ending with `None` in 1–54 of 60 attempts.

**Proposal.**

- After `iter.next_batch(&ctx)` returns `Ok(Some(_))` or `Ok(None)` in `SqlBatchStream::next_batch_inner`, re-check `self.cancelled.is_cancelled_by_session()` and return `self.finish(Some(Error::Cancelled))` if set (and `self.finish(None)` if only the stream's own token was cancelled).

**Done when**

- cancelling a session token during a multi-batch or single-batch query never returns `None` or partial post-cancellation rows without `Error::Cancelled`, across repeated stress runs.

### FI-40: Expose writable-space budget and checkpoint truncation status

**Problem.** FRT currently reverse-engineers two internal fdb facts:

1. **Reserve calculation:** [own.rs](../../frt/crates/frt-store/src/own.rs) hardcodes `const FDB_RESERVE_PAGES: u64 = 128` and `limit / 10` to compute how much room remains for apps before `DatabaseFull`. Any change to fdb's internal reserve formula silently breaks FRT's app-space accounting.
2. **WAL truncation check:** [own.rs](../../frt/crates/frt-store/src/own.rs) calls `db.checkpoint()` and guesses whether the WAL actually reset by comparing `log_bytes() <= log_written() - before`.

**Proposal.**

- Add `writable_bytes: Option<u64>` (or `reserve_bytes: u64`) to `DatabaseSizeStats` so callers read the exact admission ceiling fdb enforces.
- Return `CheckpointOutcome { lsn: Lsn, wal_truncated: bool }` from `Database::checkpoint()` (or add `checkpoint_with_outcome`).

**Done when**

- `DatabaseSizeStats::writable_bytes` matches fdb's `DiskUsage` admission threshold in tests;
- `checkpoint()` reports `wal_truncated == true` if and only if the WAL was reset/recycled.

---

## 4. Performance

### FI-35: Lazy per-user view memory accounting in `ViewMemoryBudget`

**Problem.** `ViewMemoryBudget::user_pool` ([memory.rs](../crates/fdb-query/src/exec/spill/memory.rs)) eagerly claims the entire `user_pool_bytes` (64 MiB) from `in_memory_view_budget_bytes` as soon as a user creates its first in-memory view, regardless of how much memory that view actually uses (e.g., ~160 KiB for a small view, or nearly zero for a `contents = none` view).

With `in_memory_view_budget_bytes = 256 MiB`, only 4 apps can open even a single live query before the 5th fails with `InvalidConfig`. [store S2](../../frt/plans/store_s2_plan.md#6-b--rights-limits-and-views-that-are-given-up) works around this by setting `in_memory_view_budget_bytes = 1 GiB` for 16 apps.

**Proposal.**

- Charge `ViewMemoryBudget` on actual reservation growth/shrink rather than reserving `user_pool_bytes` upfront per user: each user gets a child `MemoryManager` capped at `user_pool_bytes` whose parent is a shared `MemoryManager` capped at `in_memory_view_budget_bytes`.
- Keep fair eviction: when the global view budget is hit, evict from the user/view causing the allocation (or largest consumer) without affecting unrelated apps' existing small views.

**Done when**

- 32 apps with 1 small or `contents = none` view each fit comfortably inside a 64 MiB global `in_memory_view_budget_bytes`;
- a single hostile app still cannot exceed its own `in_memory_view_user_budget_bytes` or evict another app's views while global headroom exists.

### FI-36: Index-backed seeding for `CREATE MATERIALIZED VIEW`

**Problem.** `Database::bootstrap_view_circuit` ([views.rs](../src/db/views.rs)) always streams base tables via full PAX scans (`RowId(0)..RowId(u64::MAX)`).

FI-19 avoids seeding for linear filter lists, but totals (`COUNT(*)`, `SUM(...)`), joins, `DISTINCT`, and `LIMIT` live queries still require materialized views with contents. In S2 measurements, creating a filtered view over 200 matching rows took ~0.5–0.6 s on 1M rows and exceeds FRT's 2 s timeout on 10M rows even when an index on `(space, list)` exists.

**Proposal.**

- During view bootstrap, when the view's logical scan has pushed-down predicates that match a secondary or primary index (including predicates added by user row-level rights, such as `space IN (...)`), extract the index scan bounds and read only matching `RowId`s from the index instead of scanning the full table.
- Fall back to the existing full scan when no selective index applies.

**Done when**

- creating `SELECT count(*) FROM tasks WHERE space = 7 AND list = 3` (with an index on `(space, list)`) on a 10M-row table completes in under 5 ms (matching a point/range query) and produces identical state and subsequent deltas to a full-scan seed across random runs with concurrent writers.

### FI-37: Paced dirty-page writeback before `checkpoint_gate.write()`

**Problem.** `BufferPool::flush_all` ([buffer_pool.rs](../src/storage/buffer_pool.rs)) writes every dirty page in one loop followed by a single `disk.sync()`, and `Database::checkpoint` ([checkpoint.rs](../src/db/checkpoint.rs)) invokes `bp.flush_all()` while holding `checkpoint_gate.write()`.

Even with sorted index builds (`index_build.rs`), flushing a large dirty buffer pool (after a 10M-row index build, bulk join import, or schema migration) creates a multi-second `data.pax` fsync stall (2.5–4.3 s measured in S1) that pauses concurrent app commits.

**Proposal.**

- During `write_before_checkpoint` (before taking `checkpoint_gate.write()`), flush dirty pages in bounded portions (e.g., 8–16 MiB at a time) with paced writeback/sync (such as `sync_file_range` on Linux or periodic `fdatasync` outside locks), so the final `flush_all` under `checkpoint_gate.write()` only has a small delta (<= `CHECKPOINT_DIRTY_PAGES`) to sync.

**Done when**

- during a 10M-row index build and the checkpoint immediately following it, p99 write latency of concurrent single-row commits stays well below 1 s instead of multi-second stalls, without regressing total build+checkpoint throughput by more than 10%.

### FI-38: User-scoped point lookups and direct Z-set APIs

**Problem.** On FRT's per-batch write path, every app change incurs unnecessary SQL and Arrow conversion overhead:

- [app.rs](../../frt/crates/frt-store/src/app.rs) (`Checker::read`) executes a prepared `SELECT ... WHERE k1 = $1 AND k2 = $2` for each individual key lookup because `SqlSession` has no user-scoped point-get method.
- [tx_fdb.rs](../../frt/crates/frt-sync/src/tx_fdb.rs) (`write_portion`) and [app.rs](../../frt/crates/frt-store/src/app.rs) (`Checker::delta`) build `Vec<Vec<fdb::Value>>`, convert to Arrow via `rows_to_record_batch`, wrap in `ExecBatch`, and `tx_fdb.rs` re-resolves `db.ingest_target` and `db.list_indexes` on every write portion.
- On reads, `SqlBatchStream::next_batch` ([executor.rs](../src/sql/executor.rs)) allocates a fresh `.detached()` Arrow batch for user sessions, which `frt-ipc` ([arrow.rs](../../frt/crates/frt-ipc/src/arrow.rs)) then copies a second time into shared memory.

**Proposal.**

- Add `SqlSession::get_by_key` / `get_many_by_key` that enforces the session user's column/row rights via the primary key index without SQL execution overhead.
- Add a direct row-slice `check_zset_rows` / `apply_zset_rows` (or reusable `IngestTarget` validated against a cheap catalog stamp) for small OLTP batches where constructing Arrow `RecordBatch`es dominates CPU.
- Optional follow-up if S2 Phase F profiles show copy cost: allow `ExecBatch` detachment to write sanitized buffers into a caller-provided region writer.

**Done when**

- single-row app write CPU (without `fsync`) drops measurably below the S1 baseline (~0.42 ms) while passing all S1 twin tests (zero hidden-row/column leakage).

### FI-39: End-of-stream indicator on `SqlBatchStream`

**Problem.** `SqlBatchStream` ([executor.rs](../src/sql/executor.rs)) is a pull-only iterator that only reports exhaustion when a subsequent `next_batch()` returns `None`.

As shown in [improvements_for_fdb1_results.md](../../frt/plans/improvements_for_fdb1_results.md#f--remove-lookahead-only-if-the-reader-still-works), FRT must keep one-batch lookahead (`Begun::second` in [reader.rs](../../frt/crates/frt-store/src/reader.rs)) so queries whose final batch exhausts byte credit do not stay `Paused` holding an MVCC snapshot and an open-query slot until timeout.

**Proposal.**

- Expose `SqlBatchStream::is_exhausted(&self) -> bool` (or a `next_batch_with_eof() -> Option<Result<(ExecBatch, bool)>>`) for streams that already know no more rows remain (`StreamInner::Static` when the underlying iterator is empty, and pipeline operators that have drained their upstream).

**Done when**

- single-batch and exact-credit queries complete immediately without extra byte credit and without `Begun::second` lookahead in [reader.rs](../../frt/crates/frt-store/src/reader.rs).

---

## 5. Impact on FRT

Once these improvements land, FRT can delete or simplify the following workarounds:

| FRT location | Workaround removed | Enabled by |
| --- | --- | --- |
| [store_s2_plan.md](../../frt/plans/store_s2_plan.md#4-decisions-and-one-change-in-fdb) (D5) | Permanent dummy empty view on every shared table | FI-28 |
| [store_s2_plan.md](../../frt/plans/store_s2_plan.md#6-b--rights-limits-and-views-that-are-given-up) | 1 GiB `in_memory_view_budget_bytes` over-provisioning | FI-35 |
| [store_s2_plan.md](../../frt/plans/store_s2_plan.md#5-a--groups-and-bundles) (`shape.rs`) | SQL literal escaping for view parameters | FI-34 |
| [own.rs](../../frt/crates/frt-store/src/own.rs) | Speculative `checkpoint()` on `Error::Io`, hardcoded `FDB_RESERVE_PAGES`, `log_bytes <= log_written - before`, SQL string `CREATE INDEX` | FI-29, FI-40, FI-34 |
| [grant.rs](../../frt/crates/frt-store/src/grant.rs), [deep.rs](../../frt/crates/frt-store/src/deep.rs) | `GRANT ... WHERE ...` string splicing and 256 MiB stack thread for condition round-trip | FI-34 |
| [reader.rs](../../frt/crates/frt-store/src/reader.rs) | `is_shortage` heuristic, manual post-poll `is_cancelled()` check, `Begun::second` lookahead | FI-31, FI-30, FI-39 |
| [join.rs](../../frt/crates/frt-sync/src/join.rs) | `500 × 2 ms` sleep loop matching `"while transactions are active"` | FI-27 |
| [app.rs](../../frt/crates/frt-store/src/app.rs) | Stale `last_original_error` caveat, per-key prepared SQL reads | FI-32, FI-38 |
