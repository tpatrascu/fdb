# Audit report: `5b3fa67`

**code review and fixes**

- **Target:** `5b3fa67def3e5e6f62a2e324ce370494b9d9e24f` (2026-12-02 19:57:46 +0200), range `5b3fa67^..5b3fa67`, without uncommitted changes
- **Plan / spec:** `review/REMEDIATION_PLAN.md` of the same commit: 13 findings of an earlier review of `281ef10`, and NEW-01 to NEW-10
- **Method:** read-only audit in three slices by the orchestrator, and probes of the findings at this commit and at `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `5b3fa67`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit repairs the SQL engine after a review. The repairs work: the probes for wrong `WHERE` results, partial writes, `DROP TABLE` with other sessions, a power failure after `DROP TABLE`, prepared queries on views, and views after `ALTER TABLE` all give the right result now. For `DROP TABLE`, the log, the locks and the recovery were designed again, and this is sound.

One new error is serious. Recovery now searches the file for free pages, and stops if one of them was only half written (F-001). After a power failure, the database then does not open any more. `main` no longer has this error.

The commit does not change other findings in `review/281ef10/AUDIT_REPORT.md`. Ignored clauses such as `DELETE ... LIMIT`, `SUM(DISTINCT x)`, the types of `CASE`, and very long expressions still behave as described there. In views, `SUM` over NULLs is still 0, and an aggregate over an empty table still has no row.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 2 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:drop-recovery` | `src/db.rs` (drop, gates, checkpoint), `src/btree/mod.rs`, `src/storage/buffer_pool.rs`, `src/storage/disk.rs`, `src/wal/record.rs`, `src/wal/recovery.rs`, `src/error.rs`, `tests/recovery_tests.rs`, `tests/concurrency_tests.rs` | R-01, R-02, R-15 |
| `sub:sql` | `src/sql/binder.rs`, `src/sql/executor.rs`, `src/sql/expr.rs`, `src/sql/join.rs`, `src/sql/mod.rs`, `src/sql/planner.rs`, `src/sql/types.rs`, `src/exec/mod.rs`, `src/bin/fdb-sql.rs`, `src/db.rs` (`write_statement`), `tests/sql_numeric_tests.rs`, `tests/sql_query_tests.rs`, `tests/sql_transaction_tests.rs` | R-03 to R-14 |
| `sub:live-views` | `src/dbsp/operator.rs`, `src/dbsp/view.rs`, `src/dbsp/zset.rs`, `src/sql/views.rs`, `src/db.rs` (registration of views), documents | R-10, R-16 to R-18 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Pages in use are never given back (finding 1) | `sub:drop-recovery` | Met | `ensure_unpinned` checks all pages under the lock of the page cache, before anything is logged | - |
| R-02 | `DROP TABLE` keeps other transactions and scans out (2) | `sub:drop-recovery` | Met | `checkpoint_gate.write()`; 583 drops during inserts did no damage | F-003 |
| R-03 | Conditions in the scan compare exactly, also for `_row_id` (3, NEW-01) | `sub:sql` | Met | `numeric_comparison_pivot` changes the bound instead of the constant; probes with 0.5 and 2.5 | - |
| R-04 | A failed write statement does not survive `COMMIT` (4) | `sub:sql` | Met | `write_statement` sets `abort_only` if a row was changed | - |
| R-05 | Only real dates are accepted (5) | `sub:sql` | Met | length of the month and range are checked | - |
| R-06 | Prepared statements notice changed tables and views, and another database (6, NEW-09, NEW-10) | `sub:sql` | Met | each view has an ID; `ALTER` and `CREATE VIEW` have stamps too | - |
| R-07 | Columns on the right side of a `LEFT JOIN` can be NULL (7) | `sub:sql` | Met | changed after the `ON` condition is bound | - |
| R-08 | Join keys of different number types match as in `WHERE` (8) | `sub:sql` | Met | `SqlNumber` is used by both | F-005 |
| R-09 | `SUBSTRING` as in PostgreSQL (9) | `sub:sql` | Met | calculated with 128 bits; a negative length is an error | - |
| R-10 | `AVG` of integers is exact, also in views (10, NEW-04) | `sub:live-views` | Met | sums with 128 and 256 bits | - |
| R-11 | A cast to an integer checks the range (11) | `sub:sql` | Met | limits are compared before the conversion, NaN is refused | - |
| R-12 | Scripts are split as the parser reads them (12) | `sub:sql` | Met | uses the tokenizer; four scripts ran | - |
| R-13 | `ORDER BY` with an aggregate that is not selected (13) | `sub:sql` | Met | hidden sort columns, removed before the output | - |
| R-14 | `AND` and `OR` with NULL in the scan (NEW-02) | `sub:sql` | Met | `and_kleene`, `or_kleene` | - |
| R-15 | `DROP TABLE` and the free list survive a crash (NEW-03) | `sub:drop-recovery` | Partial | the `DropTable` record is complete; pages that a vacuum gives back are not protected | F-001, F-002 |
| R-16 | Views keep their columns after `ALTER TABLE` (NEW-05) | `sub:live-views` | Met | the columns are fixed when the view is created | - |
| R-17 | Join views use the rules of SQL for keys (NEW-06) | `sub:live-views` | Met | NULL keys are left out; other select lists are refused | F-004 |
| R-18 | `COUNT(col)` in views, and overflow of `SUM` before the commit (NEW-07, NEW-08) | `sub:live-views` | Met | `CountNonNull`; new values are checked before the log is written | - |

## 4. Canonical findings

### F-001: A half-written free page keeps the database from opening after a power failure

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:drop-recovery` / R-15
- **Location:** `src/storage/disk.rs:126-149` (`find_free_pages`), `src/storage/disk.rs:196-207` (`free_page`)
- **Issue and failure scenario:** A vacuum, or an insert that compacts a page, gives overflow pages back by writing a free page over each one. These writes are neither logged nor synced before the next checkpoint. If the power fails in the middle of one, the page has a new header and old content. At the next start, `find_free_pages` sees the header `Free`, reads the whole page with its checksum, and passes the error on. `Database::open` then fails every time, although nobody needs the content of this page. This commit added the search; before it, such a page was tolerated.
- **Evidence:** a page with only its first 4 KiB written: `corrupt page 7: CRC32C mismatch`, for two of three pages. The third one is the head of the list, whose old content is the same in the second half. In a random workload with torn page writes, 3 of 144 simulated power failures ended like this. It needs a free list at the last checkpoint, values that are stored in overflow pages, and a later vacuum.
- **Fix and regression test:** treat a page with a free header and a wrong checksum as free, or log which pages are given back, as `DropTable` does. Test: tear each page that a vacuum gives back, then open the database.
- **At HEAD:** fixed. Given back pages are logged, and 136 simulated power failures with torn pages did no damage

### F-002: Each start can write a copy of every free page to the log, and the next start loads them all into memory

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:drop-recovery` / R-15
- **Location:** `src/wal/recovery.rs:440-521` (`recover_free_list`), `src/wal/manager.rs` (`read_all_frames`)
- **Issue and failure scenario:** The list is rebuilt in the order of the page numbers. Every free page whose link changes is logged as a full image, although only 4 bytes matter. After dropping large tables whose pages alternate, a start writes up to as much log as there are free pages. The log is not shortened after that, and the next start reads it into memory completely. With many GB of free pages, the memory can run out. Each start also reads the header of every page of the database.
- **Evidence:** a 78 MB file with two dropped tables: the log grew from 0 to 19 MB at the first start, and the peak memory from 19 to 50 MB at the second. Larger sizes are calculated, not measured.
- **Fix and regression test:** log the page numbers, as `DropTable` does, or keep the old links if they are valid. Test: limit the size of the log after such a start.
- **At HEAD:** fixed. One record names all pages, and the log stays below 1 MB

### F-003: `DROP TABLE` blocks all sessions while it reads and writes every page of the table

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:drop-recovery` / R-02
- **Location:** `src/db.rs:353-398`, `src/storage/buffer_pool.rs:429-477`
- **Issue and failure scenario:** The fix for concurrent transactions takes `checkpoint_gate` alone, and `free_pages_with_wal` also holds the lock of the whole page cache. Under both, all pages of the table are read, the log is synced, and each page is written. Until then, no other session can begin a statement, also on other tables.
- **Evidence:** dropping 39 MB took 1.1 s in a debug build, and a one-row query of another session waited for the same time.
- **Fix and regression test:** remove the table from the catalog under the lock, and give the pages back afterwards in small steps. Test: the longest wait of another session during a large `DROP`.
- **At HEAD:** fixed. The same `DROP` returns in under 1 ms, and others wait 2 ms at most

### F-004: A join view on `TIMESTAMP` and text refuses later rows with other text

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:live-views` / R-17
- **Location:** `src/sql/views.rs` (`sql_timestamp_join_key`), `src/dbsp/view.rs` (`commit_deltas`)
- **Issue and failure scenario:** With a view `a JOIN b ON a.t = b.s`, `INSERT INTO b VALUES ('hello')` fails with `invalid TIMESTAMP literal`. So the view limits what can be stored in its table. The same query fails as well, but only when it is read.
- **Evidence:** ran. The table still has one row.
- **Fix and regression test:** treat text that is not a timestamp as no match, or refuse such a view. Test: this insert.
- **At HEAD:** the same, and documented. `docs/SQL.md` §9 says that an error in such a view makes the commit fail

### F-005: A join between `TIMESTAMP` and text compares every pair of rows

- **Severity / Confidence / Category:** Low / Confirmed / perf
- **Slice / Req ID:** `sub:sql` / R-08
- **Location:** `src/sql/join.rs` (`has_families`, `keys_match`)
- **Issue and failure scenario:** If the types of both sides differ, the hash table is not used. Each left row is compared with each right row, and the text is read as a timestamp every time. For 10,000 rows on both sides, this is 100 million conversions. Before this commit, such a join found nothing.
- **Evidence:** read in the code; the result is right, the time was not measured.
- **Fix and regression test:** convert the text once per row when the keys are built. Test: count the conversions.
- **At HEAD:** not checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:drop-recovery`: A half-written free page keeps the database from opening after a power failure. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `dom:concurrency-perf`: Each start can write a copy of every free page to the log, and the next start loads them all into memory. At HEAD: fixed
- F-003 (Medium), `dom:concurrency-perf`: `DROP TABLE` blocks all sessions while it reads and writes every page of the table. At HEAD: fixed
- F-004 (Low), `sub:live-views`: A join view on `TIMESTAMP` and text refuses later rows with other text. At HEAD: the same, and documented
- F-005 (Low), `dom:concurrency-perf`: A join between `TIMESTAMP` and text compares every pair of rows. At HEAD: not checked

## 6. High-leverage adversarial and differential tests to add

- Random changes with long values, vacuum, `DROP TABLE` and checkpoints. Then lose or tear any page write since the last checkpoint, open the database, compare all rows, go on with changes, and open it again.
- The size of the log and the memory of a start with a large, fragmented free list.
- The longest wait of another session during each DDL statement on a large table.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `5b3fa67`, debug build | 65 passed, 0 failed, 0 ignored |
| Random workload, 144 simulated power failures that lose page writes | no errors |
| The same, with torn page writes | 3 of 144 databases do not open (F-001) |
| Probes of `281ef10`, run again at this commit | the repaired points are right |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- Errors of the disk in the middle of `DROP TABLE` were only followed in the code (`incomplete_drop`). They were not simulated.
- Times are from debug builds.
- A power failure was simulated by mixing old and new pages of the file. The disk itself was not tested.
