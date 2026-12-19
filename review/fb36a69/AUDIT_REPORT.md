# Phase 6C audit · durable view replication

## 1. Summary and verdict

**Needs remediation** · 1 High, 2 Medium, 5 Low. No Critical finding.

| ID | Severity | Finding | Location |
| --- | --- | --- | --- |
| F-01 | High | An async view can stall without an error while any durable view slot exists | `src/cdc/view_log/writer.rs:65`, `src/dbsp/view.rs:2054` |
| F-02 | Medium | A view writer that fails permanently blocks `Database::checkpoint` | `src/db/view_checkpoint.rs:333`, `src/db/view_replication.rs:431` |
| F-03 | Medium | Output queues are limited per view, not in total | `src/cdc/view_log/writer.rs:60` |
| F-04 | Low | A view slot ahead of the recovered commit stops `Database::open`, contrary to the docs | `src/cdc/log.rs:698`, `src/cdc/view_log/writer.rs:115` |
| F-05 | Low | Readers get an error for a writer failure that a retry may clear | `src/cdc/view_log/reader.rs:30`, `:104` |
| F-06 | Low | The repair replay duplicates the recovery replay, without its schema check | `src/db/view_replication.rs:443` |
| F-07 | Low | `pax-inspect verify` decodes a shared output log once per slot | `src/bin/pax-inspect.rs:1018` |
| F-08 | Low | The doc comment of `permit()` now sits on `with_permit()` | `src/exec/spill/run_file/fd_pool.rs:329` |

None of the findings shows wrong or missing output being delivered.

**Scope.** `1eb9d20..fb36a69`: 48 files, +6759 / −89. Line numbers refer to `fb36a69`.

**Method.** A cloud review produced the eight findings. Each was then checked by reading the code at `fb36a69`. Nothing was reproduced, no tests were run for this report, and no application code was changed. Severities are from the second check and differ from the cloud review for F-02, F-03 and F-04. This is not a complete audit: code outside the findings was not checked again.

## 2. Findings

### F-01 · High · An async view can stall without an error

**Trigger.** A durable slot is live on any view in the database, and an async view meets a step that cannot fit in `exec.memory_limit_bytes`, even with nothing else running.

**Cause.** The async worker calls `is_only_own_memory` to tell a permanent shortage from a temporary one. The check requires `view_cdc_used_bytes()` to be no more than this view's own subscriber rings. `Epoch::prepare` now books its queue (`2 * RING * size_of::<Output>()`) and manifest metadata under the same `ReservationKind::ViewCdc`, for the life of the epoch. The memory manager is shared by the database, so the check is false for every async view.

**Effect.** The three pressure branches at `view.rs:2147`, `:2361` and `:2424` treat the shortage as temporary and retry every 20 ms without end. The view stops advancing and `last_error` stays empty. Without a durable slot, the worker records `MemoryLimitExceeded`. A single frame larger than the whole limit still fails properly through `PermanentlyOversized`.

**Fix.** Book the permanent epoch memory under its own reservation kind, or subtract it in the check. Output held in epoch queues must still count as memory that can be released, as `has_queued_deltas` does for the hub queues.

**Regression test.** With a durable slot on one view, drive a second, async view into a step that cannot fit. Expect `MemoryLimitExceeded` in `last_error` within a deadline.

### F-02 · Medium · A view writer that fails permanently blocks checkpoints

**Trigger.** The output writer of a subscribed view fails the same way on every attempt, with an error other than `CdcSlotExpired`. An example is a base frame that exceeds the memory limit during a replay.

**Cause.** `write_view` waits for the output through `epoch.fence(cut)`, which fails when the writer fails. `RepairPlan::repair` expires the slots only for `CdcSlotExpired`. Every other error is retried, with a backoff of up to 2 s.

**Effect.** `Database::checkpoint` returns the error before it reaches the WAL, so `wal.log` is not truncated and the next recovery takes longer. Other views are still attempted.

**What limits it.** Once `cdc.max_retention_bytes` (4 GiB by default) evicts the base history that the replay needs, `CdcReader::new` returns `CdcSlotExpired`. The slots then expire and checkpoints work again. Two things weaken this limit:

- `wal.log` keeps growing until then, in addition to the CDC log.
- Errors raised before the reader is created never reach it. `replay` first loads the view checkpoint, opens its runs and restores the circuits. A permanent failure there, such as an unreadable run, has no limit.

Dropping the slots is the manual way out. `docs/DBSP_ZSETS.md` and `docs/OPERATIONS.md` say that checkpoints fail while the writer cannot write, so the behavior is intended for outages such as a full disk. Errors that never clear are not covered.

**Fix.** Sort writer errors into retryable and permanent, and expire the slots for permanent ones.

**Decision needed.** Expiring a slot makes its consumer start again from a new snapshot, so the list of permanent errors is a product choice. Suggested: an oversized frame and a damaged checkpoint are permanent. I/O errors and temporary memory pressure are retryable.

**Regression test.** Make the replay fail with a permanent error. Expect the slot to expire, `Database::checkpoint` to succeed, and both to hold after a reopen.

### F-03 · Medium · Output queues are limited per view, not in total

**Trigger.** Several views with durable slots, large output, and writers that fall behind.

**Cause.** Each epoch's queue may hold 1/8 of the memory limit, clamped to between 64 KiB and 64 MiB, and 256 commits. Queued items are `SpineSnapshot` clones that keep charged delta runs alive until the writer has made them durable. No limit covers all epochs together.

**Effect.** With a 256 MiB limit, eight stalled views can hold the whole budget. Queries, view updates and later commits can then fail with `MemoryLimitExceeded` or spill more. Phase 6C was measured with one subscribed view, so this case is untested.

**Fix.** Share one byte limit among all epochs. A commit that does not fit can use the existing overflow path, which latches the output as missing and replays it later.

**Regression test.** Hold the writers of several views at a segment sync, commit large deltas, and check that the total queued bytes stay below the shared limit. Release them and check that every commit is delivered.

### F-04 · Low · A view slot ahead of the recovered commit stops `Database::open`

**Trigger.** Storage loses WAL bytes that were already synced, after view output for those commits became durable.

**Cause.** `discard_after` drops base slots acknowledged above the recovered head and records a degradation. It now keeps all view slots and does not touch their output epochs. `Epoch::validate` then finds `durable > head` and returns a corruption error.

**Effect.** Every open fails, and there is no repair tool. `docs/CDC.md` (line 587) and `docs/OPERATIONS.md` (line 601) say that such a slot is removed and named in `cdc_degradation()`.

**Why Low.** The trigger needs storage that breaks its sync guarantee. A view checkpoint above the recovered head already stopped `open` with `ViewCheckpointCorrupt` before this commit. The Phase 6C results also say that damaged committed output stops `open` on purpose.

**Fix.** Expire the affected view slots, retire their epochs and record the degradation. If stopping is preferred, correct the two documents instead.

**Regression test.** Recover to a head below the durable output, and check the chosen behavior across two opens.

### F-05 · Low · Readers get an error for a failure that may clear

**Trigger.** One writer step fails while a reader is caught up.

**Cause.** `wait` returns as soon as `st.failure` is set. `examine` then returns `CdcRepairRequired`, although the writer will retry and clears the failure when it succeeds.

**Effect.** A consumer that treats `CdcRepairRequired` as final stops a stream that would have continued. No output is lost.

**Fix.** Keep waiting until the output advances, the deadline passes or the failure is final (`st.ended`). `view_cdc_stats` still shows the error in the meantime. Do this together with F-02, so that permanent errors still reach the reader.

**Regression test.** Fail one segment sync while a reader blocks. The reader should then receive the commit without an error.

### F-06 · Low · Duplicated replay loop

`RepairPlan::replay` and `Database::replay_sync_views` (`src/db/view_recovery.rs:434`) each read base frames, step a chain of circuits and collect the output. They already differ: recovery rejects frames with an older table schema than the view was created with, and repair does not. No case was found in which this gives a wrong result, because a live view's replay starts after the view was created. A shared helper would keep later fixes in one place.

### F-07 · Low · `pax-inspect verify` repeats work

`view_log::verify` runs for each live view slot and reads and decodes the whole output log. Slots of one view normally share an epoch, so N slots cost N full passes over up to `cdc.view_max_retention_bytes` (4 GiB by default). Load each `(view_id, view_epoch)` once, then check each slot against that manifest.

### F-08 · Low · Misplaced doc comment

`with_permit` was inserted between `permit()` and its doc comment. Move `with_permit` below `permit()` and give it its own comment. Both need the rule that no lease may be held while calling.

## 3. Suggested order

1. **F-01.** It hides a failure from the user and needs no design decision.
2. **F-02 and F-05 together,** after the decision on permanent errors.
3. **F-03.**
4. **F-04,** after choosing between a code change and a documentation change.
5. **F-06 to F-08** as cleanup.

F-01, F-02, F-03 and F-05 affect concurrent code. Run the release concurrency suite for them as well as the full test suite.
