# Audit report: `e25a016`

**review/8f9dd1e/ and fix**

- **Target:** `e25a01616ebc842fb773aa36a3d7bf60a82d58db` (2026-12-21 16:50:10 +0200), range `e25a016^..e25a016`, without uncommitted changes
- **Plan / spec:** `review/8f9dd1e/AUDIT_REPORT.md`, findings F-01 to F-10, which this commit fixes; its `REMEDIATION_REPORT.md`; phase G4 of `plans/graph/graph_plan.md`. Those findings have two digits here ("F-05"), the findings of this report have three ("F-005")
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the reviewers' findings by running them at this commit and at HEAD. Random statement sequences were compared with SQLite and with a second `fdb` database without limits
- **Line numbers:** those of `e25a016`. "At HEAD" says whether a finding still applies at `33e4c11`

## 1. Executive summary and verdict

**Verdict: `Pass with Notes`**

Transactions with temporary tables work well after this commit. 72 random sequences of DDL, writes, `COMMIT` and `ROLLBACK` gave the same rows as SQLite. Another 46,879 statements under a tight disk limit left no table in a wrong state, although 6,761 of them were stopped by a limit. Damaged temporary files no longer block the permanent side.

Six of the ten findings are fixed. The other four are fixed only in part:

- **F-05, async views and the disk limit.** The worker now waits for space, but it cannot tell its own space from that of others. A view can wait forever without reporting an error, even when it is alone in the database. After a restart, or when two sessions release space shortly after each other, it still fails for good.
- **F-06, too few pages for parallel reads.** Scans of temporary tables are limited now. Index lookups into a temporary table aren't, and fail every time when there are about as many workers as pages.
- **F-04, prepared DDL.** It works for permanent objects. `DROP TABLE IF EXISTS` on a temporary table still fails on the second run.
- **F-07, repeated `TRUNCATE`.** The disk space for tables is bounded now. Dropped indexes and the undo entries for index keys still grow with each round.

All findings are still open at HEAD.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 6 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:temp-txn` | `src/db/{txn,catalog}.rs`, `src/sql/{temp_store,mod,planner,executor}.rs`, `tests/sql_transaction_tests.rs`, `docs/{TRANSACTIONS,SQL}.md` | F-01, F-02, F-03, F-04, F-07, F-09, F-10, N-01 |
| `sub:spill-scan` | `src/dbsp/view.rs`, `src/db/{views,view_recovery,tests}.rs`, `src/exec/pipeline/{scan,plan}.rs`, `src/storage/buffer_pool.rs`, `tests/{spill,sql_index}_tests.rs`, `docs/{ARCHITECTURE,CONFIGURATION,DBSP_ZSETS}.md` | F-05, F-06, F-08 |
| Auditor | the seams: failures in the middle of a statement, damaged files, joins between permanent and temporary tables | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| F-01 | A failed temporary undo doesn't leave the permanent transaction open | `sub:temp-txn` | Implemented | file damaged on purpose, then `ROLLBACK` or session dropped: another session can write the same key at once | – |
| F-02 | No error after a durable `COMMIT` | `sub:temp-txn` | Implemented | file damaged, `COMMIT` reports success, the row is there after a restart | – |
| F-03 | All tables are restored even if one step fails | `sub:temp-txn` | Implemented | `ROLLBACK` reports the error, the other table has its old rows, the session stays usable | F-009 |
| F-04 | Prepared DDL by name can run repeatedly | `sub:temp-txn` | Partial | fine for permanent objects, fails for temporary ones | F-005 |
| F-05 | Async views survive a disk limit that others use up | `sub:spill-scan` | Partial | works in the simple case; endless waits, and failures after a restart | F-002, F-003, F-004 |
| F-06 | Parallel reads of a temporary table don't run out of pages | `sub:spill-scan` | Partial | scans are limited, index lookups aren't | F-001 |
| F-07 | Repeated `TRUNCATE` in a transaction stays bounded | `sub:temp-txn` | Partial | table: 0.3 MB after 50 and after 200 rounds; indexes and undo entries grow | F-006, F-007 |
| F-08 | The choice of a range scan at run time sees temporary indexes | `sub:spill-scan` | Implemented | code read, regression test passes | – |
| F-09 | Temporary IDs are counted per session | `sub:temp-txn` | Implemented | code read, regression test passes; no shared map holds temporary IDs | – |
| F-10 | Permanent IDs stop below the temporary range | `sub:temp-txn` | Implemented | all three places that assign IDs use `take_permanent_id` | – |
| N-01 | Mixed `TRUNCATE` reports no error once it is durable | `sub:temp-txn` | Partial | one error that means "committed" is treated as a failure | F-008 |

## 4. Canonical findings

### F-001: Index lookups into a temporary table run out of pages

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Errors, concurrency
- **Slice / Req:** `sub:spill-scan` / F-06
- **Location:** `src/exec/pipeline/scan.rs:232`, `src/exec/pipeline/join/inlj.rs:527`
- **Issue:** The number of workers is limited only if the *scanned* table is temporary. If a permanent table is scanned and each row is looked up in a temporary table, all workers read the session's small page pool at once. The pool holds 4 to 64 pages and returns an error when all are in use.
- **Evidence:** 60,000 permanent rows, temporary table with a primary key, `SELECT count(*), sum(t.v) FROM p LEFT JOIN t ON t.k = p.k`:

  | Memory limit | Pages in the pool | Workers | Failed runs |
  | --- | --- | --- | --- |
  | 1 MB | 4 | 4 | 0 of 2 |
  | 1 MB | 4 | 8 | 6 of 6 |
  | 1 MB | 4 | 32 | 12 of 12 |
  | 4 MB | 16 | 16 | 0 of 3 |
  | 4 MB | 16 | 64 | 12 of 12 |
  | 1 GB | 64 | 64 | 0 of 3 |
  | 1 GB | 64 | 128 | 1 of 2 |

  The error is "buffer pool has no unpinned frames to evict". `EXISTS` and `LATERAL` with such a lookup fail too. With the default settings on the test machine (512 MB, 7 workers) it doesn't happen.
- **Fix and test:** Limit the workers of the whole pipeline if any of its steps reads a temporary table, or let a worker wait for a free page in session pools. Run the query above with 1 MB and 32 workers.
- **At HEAD:** open, `src/exec/storage/scan.rs:204`, `src/exec/storage/inlj.rs:564`. The planner picks a lookup less often there. When it does, 12 of 12 runs fail with 1 MB and 32 workers, and 3 of 12 with 4 MB and 64 workers.

### F-002: An async view can wait for disk space forever, without an error

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Liveness, diagnostics
- **Slice / Req:** `sub:spill-scan` / F-05
- **Location:** `src/dbsp/view.rs:2569-2592`
- **Issue:** After a refusal, the worker compares all used space with the size of the view's own state. If more is in use, it assumes that someone else will release it, and waits. This is wrong in three cases:
  1. **The view is alone.** It also keeps the files of its last change until the next step. They aren't counted as its own, so it waits for itself.
  2. **Someone holds a little.** The check whether the step can fit at all uses the size of a single refused write, not that of the step. One idle session with an empty temporary table is enough to make the view wait.
  3. **Two views share the limit.** Each waits for the other.
- **Evidence:** `last_error()` stays empty in all cases, and a call that waits for the view without a time limit would never return.

  | Case | Limit | Result |
  | --- | --- | --- |
  | One view, nobody else, 200 rows of 1 kB per commit | 2 MB | stops at commit 3; 0.80 MB own state, 1.19 MB in use |
  | Same | 6 MB | stops at commit 8; 2.78 MB own state, 3.18 MB in use |
  | 2,000 rows, nobody else holds anything | 256 kB | reports the error at once (right) |
  | 2,000 rows, idle session with an empty temporary table | 256 kB | waits, no error |
  | A session drops a table of 24 MB but keeps one with a single row | 24 MB | waits: the session's file keeps its size until its last table is gone |
  | Two views of the same table | 24 MB | both stop at 17 MB, no change in 12 s; one catches up once the other is dropped |

  Before this commit the view reported an error in these cases. `docs/CONFIGURATION.md` and `docs/DBSP_ZSETS.md` promise one when nobody else holds space or when the step can't fit.
- **Fix and test:** Count the space per view in `SpillManager`, including the last change. Remember the peak of the failed step and report the error if it can't fit beside the view's own state. Show on the view that it is waiting. Test the cases in the table.
- **At HEAD:** open, `src/dbsp/view.rs:3705-3742`, same results.

### F-003: After a restart, a view still fails for good when others use up the space

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Recovery
- **Slice / Req:** `sub:spill-scan` / F-05
- **Location:** `src/dbsp/view.rs:2570-2571`, `src/exec/spill/spine/checkpoint.rs:103`
- **Issue:** State that is restored from a checkpoint isn't counted in the used space, because checkpoints are outside the limit. But it is counted as the view's own state. The view then seems to own more than what is in use, and the worker concludes that waiting can't help.
- **Evidence:** View with 8,000 rows (15.8 MB), checkpoint, restart with a limit of 4 MB. A session fills the 4 MB with a temporary table, then 200 rows are added to the base table. The view reports "spill limit exceeded" and stays failed after the session is closed and 0 MB are in use. Without the session, it catches up.
- **Fix and test:** Same per-view count as in F-002, for charged bytes only. Add this sequence as a test.
- **At HEAD:** open, `src/dbsp/view.rs:3706`, same result.

### F-004: A view fails for good if space is released at the wrong moment

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Concurrency
- **Slice / Req:** `sub:spill-scan` / F-05
- **Location:** `src/dbsp/view.rs:2569`
- **Issue:** The used space is read only after the failed step has been cleaned up. If the last other holder releases its space in between, the worker finds nobody to wait for and gives up, although the space is free now. The similar code for memory checks for this case.
- **Evidence:** Two sessions hold the space and are closed 0 to 25 ms apart. Of 334 attempts, 330 caught up and 4 failed for good, with 0 MB in use afterwards. At HEAD, 1 of 310 failed.
- **Fix and test:** Count releases. Read the counter before the step and try again at once if it has changed. Test with a hook between the failure and the sample.
- **At HEAD:** open, `src/dbsp/view.rs:3705`.

### F-005: Prepared `DROP ... IF EXISTS` still fails for temporary objects

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Correctness, regression
- **Slice / Req:** `sub:temp-txn` / F-04
- **Location:** `src/sql/mod.rs:201-216`, `:266`, `:286`
- **Issue:** The statement remembers only whether a name was temporary. "Doesn't exist" is stored as "permanent". A temporary table that has been dropped therefore looks as if the name had moved to a permanent table.
- **Evidence:** The same text without preparing works in the first three cases.

  | Prepared statement | Second run |
  | --- | --- |
  | `DROP TABLE IF EXISTS t`, temporary `t` dropped by the first run | "temporary schema changed" |
  | Same, with another temporary table in the session | "'t' now names a permanent object", which doesn't exist |
  | `DROP TABLE IF EXISTS t`, prepared before temporary `t` was created | "'t' now names a temporary object" |
  | `DROP INDEX IF EXISTS ix` on a temporary table | "'ix' now names a permanent object" |
  | The same statements on permanent objects | fine |

  The third case worked before this commit, according to the old code. The remediation report names it as a deliberate rule, but `docs/SQL.md:274` says that `DROP TABLE IF EXISTS t` "can run again after `t` was dropped or recreated".
- **Fix and test:** Store three states: temporary, permanent, missing. Refuse only changes between temporary and permanent. Add the table above as a test.
- **At HEAD:** open, `src/sql/mod.rs:471`, `:529`, `:544`, same errors.

### F-006: Undo entries for index keys grow outside the memory limit

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Memory, performance
- **Slice / Req:** `sub:temp-txn` / F-07
- **Location:** `src/db/txn.rs:388`, `:523`, drained at `:122`
- **Issue:** Each insert into an indexed temporary table stores the key for `ROLLBACK`. When the table is replaced by `TRUNCATE`, its entries stay, although the rows they belong to are gone. They aren't counted in the memory limit. The list is older than this commit, but the loop of `TRUNCATE` and `INSERT` is exactly what F-07 is meant to bound.
- **Evidence:** 100,000 rows per round in one transaction:

  | Table | Memory of the process after 6, 12, 18, 24 rounds | Counted | `ROLLBACK` |
  | --- | --- | --- | --- |
  | without index | 49, 49, 49, 49 MB | 2 MB | 0.03 s |
  | with primary key | 87, 129, 171, 213 MB | 2 MB | 1.50 s |

  That is about 70 bytes per row and round. A million rows and 50 rounds would need about 3.5 GB.
- **Fix and test:** Drop a table's entries when a tree from the same transaction is replaced, and count the list in the memory limit. Measure a loop with a primary key.
- **At HEAD:** open, `src/db/txn.rs:637`, `:799`, same growth.

### F-007: Indexes dropped in a transaction keep their space

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Disk space
- **Slice / Req:** `sub:temp-txn` / F-07
- **Location:** `src/sql/temp_store.rs:417-433`
- **Issue:** `drop_index` always keeps the index for `ROLLBACK`, even if the same transaction created it. The usual "drop index, load, create index" keeps one index per round. `docs/TRANSACTIONS.md` says that such trees are freed at once.
- **Evidence:** 20,000 rows, `TRUNCATE`, `INSERT`, `CREATE INDEX`, `DROP INDEX` in one transaction: 1.4, 8.1, 13.4 and 18.7 MB after 0, 10, 20 and 30 rounds. If the index is kept: 3.9 MB from round 10 on.
- **Fix and test:** Free the index at once if this transaction created it or its table's tree. Extend the test for repeated `TRUNCATE`.
- **At HEAD:** open, `src/sql/temp_store.rs:470`, same numbers.

### F-008: `TRUNCATE` of temporary and permanent tables can undo one half

- **Severity:** Low
- **Confidence:** Medium (code read, not run)
- **Category:** Consistency
- **Slice / Req:** `sub:temp-txn` / N-01
- **Location:** `src/sql/executor.rs:828-833`
- **Issue:** The temporary side is kept only if `truncate_tables` returns success. For a table with a change log or a view, it can return `CommittedWithDegradedCdc`, which means that the rows are gone for good. The temporary tables then get their rows back. `finish_commit` handles this error correctly (`src/db/txn.rs:1192`).
- **Evidence:** Both paths read. It needs a failure while writing the change log, which wasn't produced here.
- **Fix and test:** Use the same check in both places. Add a case to the existing tests that make the change log fail.
- **At HEAD:** open, `src/sql/executor.rs:1208`.

### F-009: A tree that can't be read is tried again after every statement

- **Severity:** Low
- **Confidence:** High (measured)
- **Category:** Performance after damage
- **Slice / Req:** `sub:temp-txn` / F-03
- **Location:** `src/sql/temp_store.rs:145-146`, `src/db/txn.rs:100`
- **Issue:** Every error while listing the pages of a dropped tree counts as temporary. If a page is damaged, each later transaction of the session reads the tree again up to that page.
- **Evidence:** Temporary table of 60 MB with one damaged page, `DROP TABLE`, then 50 small queries: 0.104 s instead of 0.003 s.
- **Fix and test:** Retry only if pages are in use.
- **At HEAD:** open, `src/sql/temp_store.rs:178`, 0.220 s instead of 0.002 s.

### F-010: After `RENAME`, a table with the old name can't be created again

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Usability; older than this commit
- **Slice / Req:** Auditor / G4, `RENAME`
- **Location:** `src/sql/binder/ddl.rs:302`, `:357`
- **Issue:** The index of a primary key is called `<table>_pkey` and keeps this name when the table is renamed. The plan wants `RENAME` for loops that build a new table and put it in place of the old one. With a primary key, this works only once.
- **Evidence:** `CREATE TEMP TABLE nxt (id BIGINT PRIMARY KEY)`, `ALTER TABLE nxt RENAME TO cur`, `CREATE TEMP TABLE nxt (id BIGINT PRIMARY KEY)` fails with "index 'nxt_pkey' already exists". Permanent tables behave the same way.
- **Fix and test:** Choose a free name for automatic indexes, or rename them with the table. Test two rounds of the loop.
- **At HEAD:** open, `src/sql/statement/ddl.rs:390`, `:445`, same error.

### F-011: The new tests only cover the simple cases

- **Severity:** Low
- **Confidence:** High (code read)
- **Category:** Test coverage
- **Slice / Req:** both / F-04, F-05, F-07
- **Location:** `src/db/tests.rs:5697`, `tests/sql_transaction_tests.rs:555`, `:646-694`
- **Issue:**
  - The test for views uses a view without any state on disk, and releases the space only after the worker has sampled it. This hides F-002, F-003 and F-004.
  - The test for prepared DDL doesn't run `IF EXISTS` on a temporary object that is gone (F-005).
  - The test for created and dropped objects checks the used space only after the last temporary table is gone. The whole file is deleted then, so leaked pages can't be seen.
- **Fix and test:** See section 6.
- **At HEAD:** open, `src/db/tests.rs:5882`, `tests/sql_transaction_tests.rs:555`.

## 5. Prioritized remediation plan

**Tier 1: failures and endless waits that this commit was meant to remove**

1. F-002, F-003, F-004: count the space per view, count releases, show the waiting state (one change, open at HEAD)
2. F-001: limit workers for index lookups into temporary tables (open)

**Tier 2**

3. F-005: three states for prepared names (open)
4. F-006, F-007: free undo entries and indexes of the same transaction (open)
5. F-010: names of automatic indexes after `RENAME` (open)
6. F-008, F-009: two small conditions (open)
7. F-011: tests (open)

## 6. Adversarial tests to add

1. Async views with a small `max_spill_bytes`, mixed with temporary tables, spilling queries and restarts with a different limit. Once all other holders are gone, every view must equal its query or report an error within a time limit.
2. Joins, `EXISTS`, `LATERAL` and `UPDATE ... FROM` between permanent and temporary tables, with 4 to 64 pages and 1 to 128 workers, compared with one worker.
3. Every prepared DDL statement, run after each of: created, dropped, renamed, recreated, as a temporary and as a permanent object. It may fail only if the name really moved between the two.
4. Random DDL in transactions compared with SQLite, as in this audit, while another temporary table keeps the file open. The used space must level off when the sequence is repeated.
5. The same with a tight disk limit next to a database without one, as in this audit.

## 7. Validation results

| Check | Result |
| --- | --- |
| Targeted tests (`sql_transaction_tests`, `sql_index_tests`, `spill_tests`, and the unit tests of `async_view`, `permanent_table`, `sql::temp_store`, `exec::pipeline::scan`) | 76 passed, 0 failed, 1 ignored. The filter `db::txn` matched no test |
| 48 random sequences against SQLite: temporary tables that hide permanent ones, `CREATE`, `DROP`, `RENAME`, `TRUNCATE`, indexes, `ON COMMIT`, writes, `ROLLBACK`, restarts; 1 to 4 workers, batches of 16 and 1,024 rows, 2 MB and 256 MB | 24,179 statements, 45,968 rows, 0 different. 24 shorter sequences: 0 different |
| The same at HEAD | 24 sequences, 9,689 statements, 0 different |
| Random statements with 1 to 4 MB memory and 0.4 to 2 MB disk space, next to a database without limits | 46,879 statements, 6,761 stopped by a limit, 121,200 comparisons, 0 different, no space left behind. At HEAD: 29,827 statements, 0 different |
| `TRUNCATE` + `INSERT`, and new table + `DROP` + `RENAME`, 200 rounds in one transaction | 0.3 and 0.4 MB from round 50 on |
| Temporary file overwritten, then `COMMIT`, `ROLLBACK` or session dropped | permanent rows right, also after a restart; other sessions can write at once |
| Scans, joins and writes on temporary tables with 1, 4 and 32 MB and up to 32 workers | no error, apart from F-001 |

**Checked and not confirmed:**

- A reviewer expected waiting views to keep the processor busy and to make statements of other sessions fail. Two waiting views and a session that created 188 temporary tables used 0.62 s of processor time in 10 s, and no statement failed.
- A statement that reads one temporary table and writes another with a pool of 4 pages was named as untested by the author. It didn't fail with 16 workers.

**Not verified:**

- The full test suite was not run, at the user's request.
- F-008 was only read.
- Whether a view that waits for a long time loses its place in the change log wasn't tested.
