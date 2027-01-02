# Audit report: `aa87325`

**inmemory views and views ttl**

- **Target:** `aa87325d068808353a04c180ecfe2a0d0c5aa082` (2026-12-22 15:24:59 +0200), range `aa87325^..aa87325`, without uncommitted changes
- **Plan / spec:** `specs/inmemory.md` (requirements `IMV-*` for in-memory views, `TTL-*` for the expiry of views) and `plans/inmemory_plan.md`. Measurements are in `plans/inmemory_results.md`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the findings by running them at this commit and at HEAD. Generated in-memory and durable views were compared with their own query, with evictions, reopening and copies of a running database
- **Line numbers:** those of `aa87325`. "At HEAD" says whether a finding still applies at `33e4c11`. There, parts of `src/exec`, `src/sql` and `src/dbsp` are in `crates/fdb-query/src`
- **Terms:** an *in-memory view* keeps its contents only in RAM, under a fixed limit. If it outgrows the limit, it is *evicted*: reading it then gives an error. A view with a *TTL* is deleted if nobody uses it for that long. A *subscriber* reads the changes of a view through the Rust interface

## 1. Executive summary and verdict

**Verdict: `Pass with Notes`**

Both features work, and no wrong result was found. In 3,645 comparisons, every view matched its query, and all 73 reads of evicted views gave the promised error. Commits write no contents of in-memory views to disk. Views in use, or read by other views, don't expire.

Three findings matter in practice, and all three are still open at HEAD:

- **A view with a TTL can be deleted while a new view is being created from it (F-001).** The source view and its history are gone for good, and creating the new view fails as well.
- **A subscriber that stops reading keeps an `ASYNC` in-memory view from being evicted (F-002).** The view then stays at an old state, for example 12,000 of 60,000 rows, without an error.
- **Subscribers that were cut off still use the view's memory (F-003).** Two of them were enough to evict a view with 63 KB of contents and a limit of 1 MB.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 9 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:in-memory` | `src/dbsp/**`, `src/exec/spill/**`, `src/exec/mod.rs`, `src/db/{views,view_replication,view_checkpoint,view_recovery}.rs`, in-memory parts of `src/cdc` and `src/db/cdc.rs`, in-memory tests | IMV-5 to IMV-39 |
| `sub:ttl-sql` | `src/db/{view_ttl,view_drop,catalog,mod}.rs`, `src/page/meta.rs`, `src/sql/**`, docs, `src/bin/view-cdc-bench.rs`, TTL tests | TTL-1 to TTL-16, IMV-1 to IMV-6 |
| Auditor | the seams: generated views with both kinds of storage, evictions, files on disk, expiry during other work | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| IMV-1 to IMV-4 | Syntax, limits, `SHOW TABLES`, `EXPLAIN DBSP` | `sub:ttl-sql` | Implemented | options in any order, repeats and bad values refused | F-012 |
| IMV-5, IMV-6 | Names, `IF NOT EXISTS` | both | Partial | works, except for a view whose source was evicted | F-008 |
| IMV-7 to IMV-9 | Not in the catalog or WAL, gone after a restart | `sub:in-memory` | Implemented | all 261 in-memory views were gone after reopening or copying the database | |
| IMV-10 to IMV-12 | Own memory with a hard limit, stalled subscribers don't cost the view | `sub:in-memory` | Partial | the budget is freed after `DROP`, 12 times in a row | F-002, F-003 |
| IMV-13 to IMV-15 | Contents never go to disk | `sub:in-memory` | Implemented | no temporary files from commits, `SYNC` and `ASYNC` | F-012 |
| IMV-16 to IMV-19 | Merging in RAM | `sub:in-memory` | Implemented | as specified, with a side effect | F-004 |
| IMV-20 to IMV-22 | Readers pay for their own memory | `sub:in-memory` | Partial | | F-011 |
| IMV-23 to IMV-30 | Eviction: the commit succeeds, reading fails | `sub:in-memory` | Implemented | 73 reads of evicted views, all refused; views that read them are evicted too | F-010 |
| IMV-31 to IMV-34 | Creation fails cleanly if the view doesn't fit | `sub:in-memory` | Implemented | the table stays usable, the budget is freed | F-011 |
| IMV-35 to IMV-37 | `ASYNC` in-memory views | `sub:in-memory` | Partial | | F-002 |
| TTL-1 to TTL-3 | Options, `ALTER`, real deletion | `sub:ttl-sql` | Implemented | also refused inside a transaction | F-007, F-009 |
| TTL-4 to TTL-6 | What counts as use | `sub:ttl-sql` | Partial | all SQL reads count (read) | F-006 |
| TTL-7 | A view that others read doesn't expire | `sub:ttl-sql` | Partial | right once the other view exists | F-001 |
| TTL-8 to TTL-16 | Saving the TTL, expiry, errors | `sub:ttl-sql` | Implemented | the unused view disappeared, the used one stayed | F-005 |

## 4. Canonical findings

### F-001: A view with a TTL can be deleted while a new view is created from it

- **Severity:** Medium
- **Confidence:** High (reproduced with plain SQL)
- **Category:** Data loss; new in this commit
- **Slice / Req:** `sub:ttl-sql` / TTL-7
- **Location:** `src/db/views.rs:471-475` (source views are read without counting as use), `src/db/views.rs:1000` (the later error)
- **Issue:** A view that other views read doesn't expire. But while a new view is still being created, it isn't registered yet, and reading the source for it doesn't count as use either. If the TTL runs out during this time, the source view is deleted.
- **Evidence:** `v` has a TTL of 1 second, and creating `w` from `v` takes longer than that:

  ```
  CREATE MATERIALIZED VIEW w AS SELECT a.g, COUNT(*) ... FROM v a JOIN v b ...
    -> stale upstream materialized view
  SHOW TABLES            -> only t
  SELECT COUNT(*) FROM v -> table 'v' not found
  ```

  The same happens with `REFRESH ASYNC`. With long TTLs, it is enough that the view was unused for nearly its whole TTL when the creation starts. `v` has to be created again, and its history is lost.
- **Fix and test:** Count the source views as used from the first lookup until the new view is registered, without restarting their idle time. Test with `SYNC`, `ASYNC`, durable and in-memory views.
- **At HEAD:** open, reproduced.

### F-002: A subscriber that stops reading keeps an `ASYNC` in-memory view from being evicted

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Old data without an error; new in this commit
- **Slice / Req:** `sub:in-memory` / IMV-12, IMV-36
- **Location:** `src/dbsp/view.rs:573-580,2574-2581`
- **Issue:** If the view has no room left, its worker waits as long as any subscriber still has unread changes, because these might be freed. If the subscriber never reads, the worker waits forever. The changes of a subscriber that was already cut off count as well.
- **Evidence:** View with a limit of 1 MiB, 60 commits of 1,000 rows each:

  | | Without a subscriber | With one that never reads |
  | --- | --- | --- |
  | Waiting for the last commit | error "evicted", at once | nothing after 12 s |
  | `SELECT COUNT(*)` on the view | error "evicted" | **12,000** of 60,000 rows, no error |
  | After the subscriber is closed | – | error "evicted", at once |

  `docs/SQL.md` says that a subscriber that falls behind gets `CdcSlotExpired` and the view stays. While the worker waits, the view also holds back the cleanup of the change log (read, not run).
- **Fix and test:** Free the changes of subscribers that were cut off (F-003). If that isn't enough, cut off the others, and then evict the view.
- **At HEAD:** open, with the same numbers.

### F-003: Subscribers that were cut off still use the view's memory

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Memory; new in this commit
- **Slice / Req:** `sub:in-memory` / IMV-12
- **Location:** `src/dbsp/view.rs:519-538`
- **Issue:** A subscriber may hold up to a quarter of the limit. If it holds more, it is cut off, so that it doesn't cost the view. But its unread changes stay in memory, charged to the view, until the subscriber calls again or is closed.
- **Evidence:** View with 50 rows and a limit of 1,024 KB, updated by commits of 20 KB:

  | | Memory used | Contents |
  | --- | --- | --- |
  | No subscriber | 4 KB | 4 KB |
  | One that never reads | 490 KB | 63 KB |
  | Two, opened one after the other | **evicted** | – |

  So stalled clients can take a view away from all its readers.
- **Fix and test:** Free the unread changes when the subscriber is cut off. Test `used_bytes`; the existing test only looks at `state_bytes`, which doesn't contain them.
- **At HEAD:** open, with the same numbers.

### F-004: Many tiny commits can evict a view that is only half full

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Memory; new in this commit, fixed at HEAD
- **Slice / Req:** `sub:in-memory` / IMV-16 to IMV-19
- **Location:** `src/exec/spill/spine/ram.rs:139-153`
- **Issue and evidence:** Small parts of the state are always merged together with the large one, which needs a second copy. If there's no room for it, the small parts pile up until the view is evicted. A view with 9,400 rows (424 KB, limit 1,024 KB) was evicted after 491 commits of one row, at 517 KB. With 9,000 rows, it survived 1,500 commits. The docs recommend a limit of 2.5 times the contents, which would have avoided this.
- **Fix and test:** Merge the small parts with each other first.
- **At HEAD:** fixed. The same view survives 1,500 commits. According to the reviewer, `4a1a9c1` fixed it.

### F-005: The test for reading during expiry never lets the view expire

- **Severity:** Low
- **Confidence:** High (read)
- **Category:** Tests; new in this commit
- **Slice / Req:** `sub:ttl-sql` / TTL-14
- **Location:** `tests/view_ttl_tests.rs:260-318`
- **Issue:** One reader reads `v` every 0.4 s, and the TTL is 1 s. So `v` practically never expires, and only `drop_view` removes it. The test doesn't check that an expiry happened. It accepts every error that contains the letter "v". The plan calls deleting a view in use the main risk of the TTL, and this is the test for it.

  Other tests that the plan asks for are missing or weaker than described (read):
  - the idle time after a crash
  - expiry while the database is being closed
  - whether the change log is released after expiry and reopening; only the files are checked
  - a real WAL error before the deletion is written; a different error stands in for it
  - the TTL tests for both kinds of view; in-memory views have only two
  - `advance_view_event_time` as use of a view
- **Fix:** Add these tests. Let all readers pause for about the TTL, check that `v` expired at least once, and compare the exact error.
- **At HEAD:** unchanged.

### F-006: Waiting on a view handle doesn't count as use

- **Severity:** Low
- **Confidence:** High for `wait_for_commit_ts` (reproduced), Medium for the others (read)
- **Category:** Documentation or missing function; new in this commit
- **Slice / Req:** `sub:ttl-sql` / TTL-4
- **Location:** `src/dbsp/view.rs:1424,1587`, `set_view_cdc_retention` in `src/db/cdc.rs`
- **Issue and evidence:** `docs/SQL.md` says that "reads and waits from Rust" are use. A program that waited on the view every 30 ms through its handle lost it after 1.0 s with a TTL of 1 s. With `Database::wait_for_view_commit_ts`, the view stayed. `last_delta` and setting the retention from Rust don't count either.
- **Fix and test:** Count them, or limit the statement in the docs.
- **At HEAD:** open, reproduced for the wait.

### F-007: A prepared `ALTER ... SET (ttl_secs)` applies to a different view of the same name

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Missing check; new in this commit
- **Slice / Req:** `sub:ttl-sql` / TTL-2
- **Location:** `AlterViewSetTtl` in `src/sql/planner.rs`
- **Issue and evidence:** Prepare `ALTER MATERIALIZED VIEW v SET (ttl_secs = 1)`, drop `v`, create a different `v`, run the prepared statement: it succeeds, and the new view has a TTL of 1 s and can therefore be deleted. The prepared form for the retention of changes carries the identity of the view and fails in this case (read).
- **Fix and test:** Save the identity of the view in the prepared statement.
- **At HEAD:** open, reproduced.

### F-008: `CREATE ... IF NOT EXISTS` fails if the source of an existing view was evicted

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Error handling; new in this commit
- **Slice / Req:** both / IMV-6
- **Location:** `src/sql/views.rs:97`
- **Issue and evidence:** `b` reads `a`, and both were evicted. `CREATE MATERIALIZED VIEW IF NOT EXISTS a ...` succeeds without doing anything, as documented. The same for `b` fails with "in-memory view 'a' was evicted", because the source is checked before the name.
- **Fix and test:** Check first whether the name exists.
- **At HEAD:** open, reproduced.

### F-009: `set_view_ttl` with a huge duration crashes in a debug build

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Error handling; new in this commit
- **Slice / Req:** `sub:ttl-sql` / TTL-1
- **Location:** `src/db/view_ttl.rs:170`
- **Issue and evidence:** `set_view_ttl("v", Some(Duration::MAX))` panics with "attempt to add with overflow". A release build at HEAD returns the right error, but only because the number wraps around to 0.
- **Fix and test:** Use `saturating_add`.
- **At HEAD:** the line is unchanged.

### F-010: After an internal error during a commit, an in-memory view may miss that commit

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Error handling; new in this commit
- **Slice / Req:** `sub:in-memory` / IMV-28
- **Location:** `src/db/commit.rs:314`, `src/dbsp/view.rs:3486-3497`
- **Issue:** If the code panics while the views take over a commit, the affected views are marked, so that they are repaired later. This applies only to durable views. An in-memory view would continue without this commit and without an error. No way to trigger it without another defect is known.
- **Fix and test:** Treat in-memory views as evicted in this case. Test with the existing hook.
- **At HEAD:** open, by reading.

### F-011: Memory charged to the wrong side, and misleading errors in rare cases

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Memory accounting, error handling; new in this commit, except the last point
- **Slice / Req:** `sub:in-memory` / IMV-20, IMV-21, IMV-33
- **Location:** `src/exec/spill/spine/snapshot.rs:887`; `src/dbsp/view.rs:689-710`; `src/db/views.rs:431-441`; `src/db/view_checkpoint.rs:298`
- **Issue:**
  - Scanning a view with keys through the Rust interface charges the keys to the view instead of the reader. SQL isn't affected.
  - Changes that were delivered and that the program keeps stay charged to the view. The docs mention only queued changes and long scans.
  - If a view's limit equals the limit for queries, a query memory shortage during creation is reported as if the view didn't fit. The reviewer found this fixed at HEAD by `ec56800`.
  - If memory runs out while the state is merged during creation (`src/db/views.rs:1277`), the error for a query memory shortage can be returned instead of "does not fit its limit". Creation may then wait or scan again, although IMV-33 asks it to fail at once. This needs a limit that is almost exactly used up.
  - Results of a SQL stream can share memory with the view. A program that keeps such a batch keeps the whole part of the view charged.
  - Small buffers for each batch in `src/dbsp/ops/agg.rs` aren't charged at all.
  - Creating a durable slot on a view can fail with "cancelled" while a view that reads it is being deleted. With `DROP`, this was possible before; now expiry can cause it without anyone doing anything.
- **Fix:** Charge the reader, document the kept changes, and skip views that are being deleted.
- **At HEAD:** the first and the last point are open by reading, and so is the line of the error during the merge. The third is fixed. The others weren't compared in full.

### F-012: Wrong or contradictory texts

- **Severity:** Low
- **Confidence:** High
- **Category:** Documentation, error texts; new in this commit
- **Slice / Req:** both
- **Location:** `src/sql/binder/preprocess.rs:195,199`; `specs/inmemory.md:230`; `docs/OPERATIONS.md:572-574`
- **Evidence:**
  - `WITH (ttl_secs = 1.5)` gives "invalid non-negative integer '1.5' for **CDC option** 'ttl_secs'". The same goes for `limit_bytes`. Neither has to do with CDC.
  - IMV-15 says that debug builds assert if an in-memory view tries to create a file. The code only refuses and counts it. The plan mentions this, but the spec calls itself "Implemented as described here".
  - The docs say that 64 MiB is enough for about 100,000 groups of 300 bytes. Their own rule, 2.5 times the contents, gives about 72 MiB. The measurements call this case "close to the edge".
- **At HEAD:** open.

## 5. Prioritized remediation

**Tier 1:** none.

**Tier 2**

1. F-001: count source views as used while a new view is created.
2. F-003, then F-002: free the memory of subscribers that were cut off, then evict the view if there is still no room.
3. F-005: a test that really lets a view expire while it is read.
4. F-006 to F-012.

## 6. Adversarial tests

1. **Expiry during creation:** source view with a short TTL, a new view that takes longer to create, all combinations of `SYNC`, `ASYNC`, durable and in-memory.
2. **Stalled subscribers:** one to four, opened one after the other, none reads. Check `used_bytes`, and that reading the view gives the current rows or an error.
3. **Evictions in random runs:** mixed views with limits of 1 to 64 MiB and bulk changes. Each read must equal the query or fail with the eviction error.
4. **Files:** watch the database folder while in-memory views are updated. No `.spine` file may appear.
5. **Crash:** copy the folder while an `ASYNC` in-memory view is open, open the copy, and check that nothing holds back the change log.

## 7. Validation results

**Targeted tests** (debug build): `in_memory_view_tests`, `view_ttl_tests`, `view_recovery_tests`, `differential_matrix_tests`, and the unit tests of `dbsp`, `exec::spill` and `db::tests::{in_memory_views, view_ttl, view_replication}`. 275 passed and 3 were ignored. `one_delta_larger_than_the_queue_is_replayed_async` stalled while the machine was under load. Alone, it passed three times out of three.

**Generated comparisons of views with their query** (about 70 % of the views in memory, the others durable)

| Kind | Compared | Different |
| --- | --- | --- |
| Views of all kinds, small changes, transactions, reopening | 2,990 | 0 |
| The same with bulk changes of 500 to 12,000 rows | 655 | 0 |

The bulk runs contain 73 reads of evicted views. All gave the eviction error. After reopening, all in-memory views were gone. The generator avoided the aggregate orders that stop a database from opening (F-001 of `9af53f1`, which also applies to durable views here).

**Files on disk:** six updates of a view with 20,000 groups, created on an empty table. `SYNC` and `ASYNC` created no temporary files. `SYNC` wrote exactly as much WAL as without the view. If the table already has data, a temporary file of 1.3 MB appeared while the view was created. The docs allow this.

**Expiry:** with a TTL of 2 s, the unused view disappeared after a few seconds. One that was read regularly, one that another view reads, and one without a TTL stayed.

**Checked and not confirmed, or not counted**

- No path was found that writes contents of in-memory views to the WAL, the catalog or a checkpoint (read).
- A view that is being read by SQL can't be deleted by expiry (read).
- A durable view that reads an in-memory one is refused with a clear error.
- A database from the previous commit fails to open with "unexpected EOF reading 4 bytes". The project doesn't require compatibility.

**Not verified**

- The full test suite was not run, at the user's request. `concurrency_tests`, which this commit also changes, was not run either.
- F-005, F-010 and F-011 were only read.
- Suspected, not checked: a view may be evicted although a second merge would have made enough room, because readers still hold the old output. Commits running at the same time near the limit, or creating a view from a busy in-memory view, might also cause an eviction that wouldn't happen otherwise.
- An older problem, found by reading: if the code panics while a commit is prepared, later commits to the same tables panic too. According to the reviewer, `858c95a` fixed this.
- Crashes with `ASYNC` in-memory views were tested only by copying the running database, not by a power failure.
- The measurements in `plans/inmemory_results.md` were not repeated.
