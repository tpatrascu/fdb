# Phase G4 audit · session temporary tables

## 1. Summary and verdict

**Needs remediation** · 6 Medium, 4 Low. No Critical or High finding.

| ID | Severity | Finding | Location |
| --- | --- | --- | --- |
| F-01 | Medium | A failed temp rollback leaves the permanent transaction active | `src/db/txn.rs:1189` |
| F-02 | Medium | COMMIT reports an error after the permanent commit is durable | `src/db/txn.rs:1181` |
| F-03 | Medium | A failed temp undo step cannot be retried, and later undo is lost | `src/db/txn.rs:90`, `src/sql/temp_store.rs:362` |
| F-04 | Medium | Prepared name-resolved DDL fails after its first run | `src/sql/planner.rs:469`, `src/sql/executor.rs:1761` |
| F-05 | Medium | The shared spill limit fails async views permanently | `src/dbsp/view.rs:2483`, `src/exec/spill/manager.rs:46` |
| F-06 | Medium | The session temp pool can run out of frames under parallel scans | `src/sql/temp_store.rs:86`, `src/storage/buffer_pool.rs:119` |
| F-07 | Low | Repeated TRUNCATE in one transaction keeps every old tree | `src/sql/temp_store.rs:247` |
| F-08 | Low | The runtime range-scan check never succeeds for temp indexes | `src/exec/pipeline/plan.rs:1447` |
| F-09 | Low | Temp IDs are process-wide and never reused | `src/sql/temp_store.rs:23` |
| F-10 | Low | The permanent-ID ceiling is repeated at four allocation sites | `src/db/catalog.rs:28`, `:139`, `:145`, `:319` |

F-01 to F-03 share one cause: commit and rollback stop at the first temp-side error instead of finishing every step. None of the findings shows a committed permanent row being lost or a wrong query result being returned.

**Scope.** `0865cff..8f9dd1e`: 60 files, +3076 / −527. Line numbers refer to `8f9dd1e`.

**Method.** A cloud review produced the ten findings. Each was then checked by reading the code at `8f9dd1e`. Nothing was reproduced, no tests were run for this report, and no application code was changed. The cloud review rated F-01 to F-06 "normal" and F-07 to F-10 "nit". The severities here are from the second check. This is not a complete audit: code outside the findings was not checked again.

## 2. Findings

### F-01 · Medium · A failed temp rollback leaves the permanent transaction active

**Trigger.** An explicit transaction writes both permanent and temp tables and is then rolled back by `ROLLBACK`, `abort()` or `Drop`. `TempTxn::finish` fails, for example on an I/O error or a damaged page in the session's `t_*.pax` file during `collect_table_pages`, `undo_row` or `index_delete`.

**Cause.** `TxnOps::rollback` runs `t.finish(false)?` before `self.inner.abort_internal(&self.db)`. The `?` returns before the permanent abort runs. Before this commit, `Drop` always reached `abort_internal`.

**Effect.** The permanent transaction stays `Active` in `db.txn_mgr`. No `TxnAbort` is logged, and its row versions and index entries stay in the pages. It holds back `oldest_active_read_ts`, which stops garbage collection. Other writers see its versions as a concurrent writer and get unique-check and row conflicts until restart. Under `Drop` the error is thrown away, so nothing reports it.

**Fix.** Always run `abort_internal`, then return the first error from either side.

**Regression test.** Make the temp-side undo fail during rollback, for example with a test hook. Check that the permanent transaction is no longer active, that its rows are gone, and that a new writer to the same key succeeds.

### F-02 · Medium · COMMIT reports an error after the permanent commit is durable

**Trigger.** A transaction changes permanent rows and also retires temp trees through ON COMMIT DELETE ROWS, DROP, TRUNCATE or DROP INDEX on a temp table. Freeing a retired tree then fails, for example with an I/O error on `t_*.pax`, with `PagePinned` from `ensure_unpinned`, or with `RecoveryRequired` from a tree whose `structure_failed` flag is set.

**Cause.** `finish_commit` calls `commit_with_stats` first and `t.finish(...)?` afterwards. A temp-side error is returned in place of the successful result.

**Effect.** COMMIT returns `Err`, but the permanent writes are committed and visible. An application that retries a failed commit inserts the rows twice. Because of F-03, the remaining retired trees are also never freed.

**Fix.** Once the permanent commit succeeds, return its result. Log the temp cleanup error or report it as a separate non-fatal state, and keep the unfinished journal entries so that cleanup can run again.

**Regression test.** Make a temp free fail after a permanent commit. Expect COMMIT to succeed, the rows to be visible after a reopen, and the error to be recorded.

### F-03 · Medium · A failed temp undo step cannot be retried, and later undo is lost

**Trigger.** One free fails during the journal undo, with any of the errors listed under F-02. Example: `BEGIN; DROP TABLE a; CREATE TEMP TABLE b (...); ROLLBACK`. The undo runs in reverse order: it first takes `Replace(b_id, None)`, and freeing `b` fails.

**Cause.** `TempTxn::finish` sets `state.finished = true` before any step that can fail. `TempTxnJournal::finish` returns at the first failed `t.free(&store.bp)?`. Later calls to `finish` see the flag and return `Ok` without doing anything.

**Effect.** `Replace(a_id, Some(a_old))` is never applied, and the `written_rows` and `written_index_entries` undo loops are skipped. The `rollback()` from `Drop` then does nothing. Temp table `a` and its rows disappear from the session although the transaction rolled back, and its pages stay allocated in the spill file until the store closes. After a commit, the remaining old trees are never freed.

**Fix.** Apply every catalog restore first, then free the retired trees. Keep going after a failed free, and return the first error at the end. Set `finished` only when all steps have run, or keep the unfinished entries for a later retry.

**Regression test.** Make the first free fail in the example above. Expect `a` and its rows to be restored after ROLLBACK.

### F-04 · Medium · Prepared name-resolved DDL fails after its first run

**Trigger.** A client prepares `DROP TABLE IF EXISTS t` or `DROP INDEX IF EXISTS i` while the object exists and runs it more than once, for example in a loop that recreates `t` in between. Prepared TRUNCATE, VACUUM, DESCRIBE and SHOW INDEXES are also rejected after an unrelated `ALTER TABLE ... ADD COLUMN`.

**Cause.** The planner now pushes schema stamps for DDL that the executor resolves by name. An example is `BoundStatement::DropTable` at `planner.rs:469`. `validate_stamps` then fails with "prepared statement invalidated: table id N no longer exists" (`executor.rs:1761`) or the index equivalent.

**Effect.** Every run after the first fails, even after `t` is recreated. Before this commit the statement was re-resolved on every run.

**Fix.** Do not stamp name-resolved DDL in the permanent stamp check. If the stamps are only there to detect temp tables that shadow permanent names, use them only for that check.

**Regression test.** Prepare `DROP TABLE IF EXISTS t` and run it three times, recreating `t` between runs. Each run should succeed.

### F-05 · Medium · The shared spill limit fails async views permanently

**Trigger.** `exec.max_spill_bytes` is set, and other sessions' temp files or spilling queries hold most of the budget when an async view's spine has to write a run.

**Cause.** `Database::open` creates a single `SpillManager` with this limit, shared by the whole database. Async view spines write through it (`SpineFactory::ephemeral`), so their run writes call `try_reserve_spill_bytes`. The resulting `SpillLimitExceeded` reaches the generic `Err(err) => view.record_async_error(&err)` arms (`view.rs:2441`, `:2483`). This change also gives the error a `ViewTerminalErrorKind` (`view.rs:81`, `:126`). A temp page that has been freed still counts against the budget until its file closes.

**Effect.** The view's CDC hub fails, and the view stays broken until it is dropped and recreated. Another session's temporary use decides the outcome. In contrast, `MemoryLimitExceeded` caused by other holders is rewound and waited on (`view.rs:2460`, `:2523`).

**Fix.** Handle `SpillLimitExceeded` from shared use the way temporary memory pressure is handled: rewind and wait. Fail the view only when its own spill alone exceeds the limit. Alternatively, keep view spines outside the session temp budget.

**Regression test.** Fill the spill budget from a temp table in another session, drive an async view into a spill, and then drop the temp table. The view should catch up with no `last_error`.

### F-06 · Medium · The session temp pool can run out of frames under parallel scans

**Trigger.** A parallel scan of a temp table spans more leaves than the session pool has frames, while `exec.worker_threads` is larger than the frame count. At the default 512 MiB memory limit, the pool is 64 frames, so this needs more than 64 cores. With smaller `memory_limit_bytes` the pool shrinks toward 4 frames, and a few workers are enough.

**Cause.** `SessionTempStore::new` sizes the pool to `limit / page_size / 8`, clamped to 4..64 frames, whatever the worker count. `BufferPool::new_ephemeral` skips the `capacity_pages.max(16)` floor that `BufferPool::new` applies. `SessionCatalog::split_table_morsels` now gives temp tables `workers * 4` morsels, and each worker pins a frame on every fetch. `acquire_victim_frame` evicts only frames that are `Ready` and unpinned, and returns `Error::BufferPoolFull` at once when there are none (`buffer_pool.rs:492`).

**Effect.** SELECT, INSERT ... SELECT or UPDATE ... FROM over a temp table fails nondeterministically.

**Fix.** Size the session pool to at least the worker count plus room for a split, or cap temp-scan parallelism by the frame count. Making the pin wait for an unpin is a broader alternative.

**Regression test.** Use a small memory limit and more workers than temp frames, and scan a temp table larger than the pool. The query should succeed on repeated runs.

### F-07 · Low · Repeated TRUNCATE in one transaction keeps every old tree

Inside BEGIN, every TRUNCATE or DROP of a temp table journals the replaced tree with `Replace(id, old)`. The tree is freed only when the transaction ends. A rollback restores only the tree from before the transaction, so trees created and replaced within the same transaction can never be restored, yet they stay allocated. An iterative algorithm that runs N TRUNCATE + INSERT rounds in one transaction, such as a PageRank loop, keeps N copies of the table. With `exec.max_spill_bytes` set it fails partway with `SpillLimitExceeded` and the transaction can only be aborted. Without a limit it fills the spill volume. `docs/TRANSACTIONS.md:134` says that old trees stay allocated until the transaction ends, but not that the growth has no bound. Free a replaced tree at once when it was created in the same transaction, and journal only the first replacement of each table.

### F-08 · Low · The runtime range-scan check never succeeds for temp indexes

`split_table_morsels` now goes through `ctx.txn()?.catalog()` (`scan.rs:312`), but the runtime cost check for index range scans still calls `ctx.db()?.estimate_index_range` and `db.table_stats` (`plan.rs:1432`–`1448`). For a temp index, `get_index_handle` returns `IndexIdNotFound`, `.ok()?` turns it into `None`, and the original plan is kept. Selective range predicates with a parameter bound on indexed temp tables therefore never get the runtime index range scan. Get the estimator from the session catalog, which already handles temp IDs.

### F-09 · Low · Temp IDs are process-wide and never reused

`next_id` uses one static `AtomicU32` that starts at `TEMP_ID_BIT` (2^31) and only counts up. After about 2^31 temp tables and indexes in one process, every CREATE TEMP TABLE or INDEX in every session fails with "temporary IDs exhausted" until restart. At 1,000 temp tables per second with one index each, this takes about 12 days. Make the counter per session, together with the session check that prepared statements already do, or reuse IDs once no prepared stamp can refer to them.

### F-10 · Low · Repeated permanent-ID ceiling

The check `.checked_add(1).filter(|id| *id <= TEMP_ID_BIT)` is copied into four allocation sites in `src/db/catalog.rs`. If a future allocation path leaves it out, it could hand out a permanent ID with the high bit set. `TableId::is_temp` would then route that table to the session temp store. Move table and index ID allocation into one helper that applies the ceiling.

## 3. Suggested order

1. **F-01 to F-03 together.** They share one cause, and F-01 can block other writers until restart.
2. **F-04.** It is a deterministic regression that is easy to hit.
3. **F-06 and F-05.**
4. **F-08** to complete temp-table support.
5. **F-07, F-09 and F-10** as cleanup, or document F-07 and F-09 as limits.

F-01 to F-03 and F-06 affect transaction and concurrent code. Run the release concurrency suite for them as well as the full test suite.
