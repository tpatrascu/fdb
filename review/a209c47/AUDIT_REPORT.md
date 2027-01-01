# Audit report: `a209c47`

**add secondary indexes**

- **Target:** `a209c47e445cc17341d217e07a3da15fa9447e10` (2026-12-02 21:16:52 +0200), range `a209c47^..a209c47`, without uncommitted changes
- **Plan / spec:** `docs/IMPLEMENTATION_PLAN.md` of the same commit (ADR-8), `docs/STORAGE_FORMAT.md` §6 and §7, `docs/SQL.md` §3 and §4
- **Method:** read-only audit in three slices, two by subagents and one by the orchestrator, and probes of the findings at this commit and at `main`. While looking for the plan, the orchestrator saw the first lines of an earlier review in `review/a209c47/`, which mention a race with `VACUUM`, stale roots and the order of zeros. These points were checked independently. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `a209c47`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit adds indexes: a new tree with its own pages, keys that sort like the values, log records, recovery, `UNIQUE` and `PRIMARY KEY`, index scans, joins by index, and `ON CONFLICT`. The tree itself is sound. Splits, key lengths, NULLs, and the rules for concurrent unique values were checked and are right.

Three errors damage data. `VACUUM` can remove the entry of a living row, and a `UNIQUE` index then accepts a duplicate (F-001). After a failed `CREATE INDEX` and a crash, a later index can point to free pages, and the table cannot be changed or dropped any more (F-002). An upsert stores wrong values if another session adds a column meanwhile (F-003). **The last one is still in `main`.**

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 3 | 1 | 10 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:index-storage` | `src/index/key.rs`, `src/index/mod.rs`, `src/page/index_page.rs`, `src/page/meta.rs`, `src/page/mod.rs`, `src/types.rs`, `src/bin/pax-inspect.rs`, `tests/index_tests.rs` | R-01 to R-07 |
| `sub:index-sql` | `src/sql/binder.rs`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/sql/join.rs`, `src/sql/mod.rs`, `src/bin/fdb-sql.rs`, `tests/sql_index_tests.rs`, `docs/SQL.md` | R-08 to R-14 |
| `sub:index-database` | `src/db.rs`, `src/btree/mod.rs`, `src/mvcc/txn.rs`, `src/wal/record.rs`, `src/wal/recovery.rs`, `src/error.rs`, `src/lib.rs`, `tests/concurrency_tests.rs`, other documents | R-15 to R-17 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Keys sort like the values, for all types, NULLs last | `sub:index-storage` | Partial | right except for -0.0 | F-008 |
| R-02 | The length of a key is limited, and a full page can always be split | `sub:index-storage` | Met | calculated for all page sizes; checked before anything is written | - |
| R-03 | Layout of index pages | `sub:index-storage` | Partial | slots, free space and compaction are right; values from the disk are not checked | F-015 |
| R-04 | Insert, delete and search in several levels | `sub:index-storage` | Partial | splits at all positions are right; empty pages stay | F-012 |
| R-05 | Readers and writers of an index at the same time | `sub:index-storage` | Partial | one page lock at a time, no deadlock in the SQL engine | F-011, F-001 |
| R-06 | Every change is logged before the page is written | `sub:index-storage` | Partial | right unless writing the log fails | F-004, F-016 |
| R-07 | `pax-inspect` checks indexes | `sub:index-storage` | Partial | order, limits and links are checked | F-013 |
| R-08 | Create and drop indexes and constraints | `sub:index-sql` | Partial | unsupported expressions, `DESC` and partial indexes are refused, other options not | F-009, F-018 |
| R-09 | An index scan returns the same rows as a full scan | `sub:index-sql` | Partial | the random workload agrees; -0.0 and some parameters do not | F-008, F-017 |
| R-10 | A join by index returns the same rows as a hash join | `sub:index-sql` | Met | the whole condition is checked again for each row | - |
| R-11 | `ON CONFLICT` as in PostgreSQL | `sub:index-sql` | Broken | right without `ALTER TABLE` at the same time | F-003 |
| R-12 | `UPDATE` and `DELETE` through an index | `sub:index-sql` | Met | rows are collected first; an error leaves no partial change | - |
| R-13 | Prepared statements, `EXPLAIN` and the choice of plans | `sub:index-sql` | Partial | dropped indexes are noticed | F-010, F-019 |
| R-14 | Tests of the SQL part | `sub:index-sql` | Partial | values are checked well, but mostly for simple cases | F-014 |
| R-15 | Unique values with several sessions, and `VACUUM` of indexes | `sub:index-database` | Broken | `classify_unique_slot` is right for all states; `VACUUM` is not safe | F-001 |
| R-16 | `CREATE INDEX` and `DROP INDEX` are complete or have no effect | `sub:index-database` | Broken | `DROP INDEX` is right, also after a crash; `CREATE INDEX` is not | F-002, F-005, F-007, F-006 |
| R-17 | New log records, and undo of index entries | `sub:index-database` | Met | records are read back correctly; old entries are ignored because each row is checked again | - |

## 4. Canonical findings

### F-001: `VACUUM` removes the index entry of a row that got its earlier key back

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:index-database` / R-15
- **Location:** `src/db.rs:1198-1227` (`vacuum`), `src/index/mod.rs:534-563` (`prune_index_entries`)
- **Issue and failure scenario:** `vacuum` first collects all entries without a row version, and deletes them later without a second check. Writers go on meanwhile. If a session gives a row its earlier key back in between, `index_insert` finds the old entry and adds nothing. Then `vacuum` deletes this entry. The row exists, but the index does not find it, and a `UNIQUE` index or a primary key accepts the same value again. The deletion is logged, so the damage stays.
- **Evidence:** one session changed 20 keys back and forth while another ran `vacuum`. After 40 changes, a row was missing in the index: 1 row by a full scan, 0 by the index. An `INSERT` of the same unique value succeeded, and the full scan then found 2. The same happened inside one transaction.
- **Fix and regression test:** check each entry again when it is deleted, while writers of this table are kept out. Test: stop between the collection and the deletion, and give a row its key back.
- **At HEAD:** fixed. 10,980 changes during 1,324 vacuums lost nothing

### F-002: After a failed `CREATE INDEX` and a crash, a later index points to pages of the failed one

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-database` / R-16
- **Location:** `src/db.rs:485-493, 559-564` (the ID is not used up after an error), `src/wal/recovery.rs:286-308` (`index_root_changes`)
- **Issue and failure scenario:** An index that fails while it is built, for example `CREATE UNIQUE INDEX` with duplicate values, has already logged its splits. Its ID is not marked as used, so the next index gets the same ID. Recovery applies the last logged root of this ID to the catalog, also if the catalog was written later. If the second index is small and has no root split of its own, it gets the root of the failed index, whose pages are free.
- **Evidence:** 300 rows with a duplicate text. `CREATE UNIQUE INDEX i ON t (s)` fails and `CREATE UNIQUE INDEX i ON t (id)` succeeds. After a crash, queries by `id`, `INSERT`, `VACUUM`, `DROP INDEX` and `DROP TABLE` all fail with `corrupt page 56`. The random workload found it 4 times in 288 simulated power failures.
- **Fix and regression test:** use up the ID before the build starts, and ignore a root change that is older than the catalog image. Test: the steps above.
- **At HEAD:** fixed. The same steps work, and 144 simulated power failures did no damage

### F-003: `INSERT ... ON CONFLICT DO UPDATE` stores wrong values if a column is added meanwhile

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:index-sql` / R-11
- **Location:** `src/sql/executor.rs:787-797`, `src/sql/binder.rs:1187`, `src/db.rs:685-706` (`alter_table_add_column`)
- **Issue and failure scenario:** The statement puts the existing row and the new row next to each other, and `EXCLUDED` columns have a fixed position in this list. The existing row is read with all columns that the table has at that moment. `ALTER TABLE ADD COLUMN` does not wait for running statements. After it, the existing row is one value longer, and every `EXCLUDED` column reads its left neighbour. The statement ends without an error.
- **Evidence:** an upsert of 3,000 existing rows with `SET qty = EXCLUDED.qty`, and `ALTER TABLE t ADD COLUMN c INT` in another session. 2,589 rows got their `id` as `qty`, in the first attempt.
- **Fix and regression test:** read the existing row with the columns that the plan knows, and check the version of the table again inside the transaction. Test: add a column between two rows of an upsert.
- **At HEAD:** **still present.** The same test stored wrong values in 2,379 of 3,000 rows

### F-004: Recovery replays an index split that the running database had given up

- **Severity / Confidence / Category:** High / Confirmed (by reading) / bug
- **Slice / Req ID:** `sub:index-storage` / R-06
- **Location:** `src/index/mod.rs:310-318`, `src/wal/manager.rs:75-86`
- **Issue and failure scenario:** `append` puts the record into its buffer first. If the buffer is full, it is written, and this can fail on a full disk. The split then returns an error and is not done, but its record stays in the buffer and is written later. New keys go into the old, unsplit page. After a crash, recovery does the split and then puts these keys into the left half, where searches do not look for them. Rows are missing in the index, and a `UNIQUE` index accepts duplicates.
- **Evidence:** followed in the code: the buffer keeps the record, the `?` in line 318 leaves no mark, and the replay of `IndexInsert` does not check the high key. Not reproduced, as it needs a write error at this moment.
- **Fix and regression test:** make room in the buffer before the record is added, or set `structure_failed`. Test: one failed write during a split, more keys, a crash, and a search for every key.
- **At HEAD:** fixed. `make_room` runs before the record is added

### F-005: If the catalog page is full, `CREATE INDEX` fails but stays half done, and then checkpoints and inserts fail

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-database` / R-16
- **Location:** `src/db.rs:566-579, 411-438`, `src/page/meta.rs:142-147`
- **Issue and failure scenario:** The index is added in memory before the catalog is written. All tables and indexes must fit into one page. If they do not, the statement returns an error, but the index remains in memory. Every later write of the catalog fails as well, so there are no checkpoints, and an `INSERT` fails as soon as a tree gets a new root.
- **Evidence:** with pages of 8 KiB, the 147th index failed with `page 1 is full`. `index_exists` was true for it, `CHECKPOINT` failed, and so did the fourth `INSERT`.
- **Fix and regression test:** build the new catalog page first, and change the memory after it is logged. Test: create indexes until one is refused, then insert rows and make a checkpoint.
- **At HEAD:** fixed. The refused index is not there, and everything else works

### F-006: `CREATE INDEX` stops all other sessions until the index is built

- **Severity / Confidence / Category:** Medium / Confirmed (by reading) / concurrency
- **Slice / Req ID:** `sub:index-database` / R-16
- **Location:** `src/db.rs:454-577` (`checkpoint_gate.write()`)
- **Issue and failure scenario:** The function holds `checkpoint_gate` alone while it reads all rows and inserts them one by one into the new tree. Other sessions cannot begin a statement, also not a query of another table.
- **Evidence:** the build for 2,000 rows of 800 bytes took 1.2 s in a debug build. The wait of other sessions follows from the lock and was not measured.
- **Fix and regression test:** build the index from a snapshot while others work, and add the changes made meanwhile at the end. Test: the longest wait of another session during a build.
- **At HEAD:** fixed. Indexes are built in short steps

### F-007: A crash during `CREATE INDEX` leaves pages that are never freed

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-database` / R-16
- **Location:** `src/db.rs:516-577`, `src/wal/recovery.rs:301-312`
- **Issue and failure scenario:** The pages of the new tree are logged at once, but the index is in the catalog only at the end. After a crash in between, recovery restores the pages, and nothing refers to them.
- **Evidence:** after a crash during a build and `DROP TABLE` of the only table, 293 index pages without an owner remained in the file.
- **Fix and regression test:** log the start of a build, and free its pages in recovery. Test: crash at several moments, and compare the number of pages.
- **At HEAD:** fixed. Recovery finds unfinished builds and frees them

### F-008: An index on a `DOUBLE` column does not find -0.0 in `f < 0`

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-storage` / R-01
- **Location:** `src/index/key.rs:57, 68`
- **Issue and failure scenario:** The key stores -0.0 as 0.0, but comparisons in SQL sort -0.0 before 0.0. The same query therefore returns fewer rows when there is an index. `UPDATE` and `DELETE` miss the same rows, and a `UNIQUE` index refuses 0.0 next to -0.0, although `=` says that they differ.
- **Evidence:** `SELECT id FROM t WHERE f < 0.0` returned 3 rows without an index and 2 with it.
- **Fix and regression test:** keep the sign in the key. Test: all comparisons with and without an index, for zeros, NaN and infinity.
- **At HEAD:** fixed

### F-009: Options of indexes and constraints are accepted and ignored

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:index-sql` / R-08
- **Location:** `src/sql/binder.rs:696-710, 493-514, 592-679`
- **Issue and failure scenario:** `USING hash`, `CONCURRENTLY`, `WITH (...)`, `DEFERRABLE` and `INCLUDE` in a constraint have no effect, and there is no error. With `DEFERRABLE INITIALLY DEFERRED`, `UPDATE t SET pos = pos + 1` fails although the constraint allows it.
- **Evidence:** six such statements ran without an error.
- **Fix and regression test:** refuse what is not supported. Test: a list of statements that must fail.
- **At HEAD:** mostly fixed. Only `WITH (fillfactor = 70)` is still ignored

### F-010: An index is used even when reading the whole table is faster

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:index-sql` / R-13
- **Location:** `src/sql/planner.rs:1262-1405, 1010, 1607-1612`, `src/sql/executor.rs:1129-1165`
- **Issue and failure scenario:** Any condition on the first column of an index leads to `IndexScan`, also if it matches all rows. Each row is then searched in the table one by one. A join with `LIMIT` uses an index as if the limit stopped it early, but all rows of the left table are still read.
- **Evidence:** 30,000 rows, debug build: `COUNT(*) ... WHERE id >= 0` took 25 ms without an index and 171 ms with it. A join of 20,000 rows with `LIMIT 10` took 56 ms and 219 ms.
- **Fix and regression test:** use ranges only with an estimate of the rows, and pass the limit into the join. Test: `EXPLAIN` of both statements.
- **At HEAD:** fixed. Times are the same with and without an index

### F-011: A long index scan blocks inserts, and then all other uses of this index

- **Severity / Confidence / Category:** Medium / Confirmed (by reading) / concurrency
- **Slice / Req ID:** `sub:index-storage` / R-05
- **Location:** `src/index/mod.rs:427, 464-468`
- **Issue and failure scenario:** The scan holds `smo_lock` while it calls the caller's function for each row, which reads the table. An insert that must split a page waits for it, and new readers wait behind the insert. If the function itself uses the same index, which the public `Transaction::index_scan_range` allows, both wait forever.
- **Evidence:** followed in the code. The SQL engine does not use the index inside this function, so only the blocking concerns it.
- **Fix and regression test:** copy one page, release the lock, call the function, and go on after the last key. Test: split a page while a scan is stopped.
- **At HEAD:** fixed. The lock is held for one page at a time

### F-012: Empty pages of an index are never freed

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:index-storage` / R-04
- **Location:** `src/index/mod.rs:534-586`
- **Issue and failure scenario:** If old rows are deleted and new keys are always larger, as in a queue, the index grows forever, and scans read all the empty pages. The table itself had this problem before.
- **Evidence:** 1,000 rows inserted, deleted and vacuumed per round: the file had 127, 249, 371 and 492 pages after 3, 6, 9 and 12 rounds. Without the index it was 74 to 281.
- **Fix and regression test:** remove empty pages from the tree and free them. Test: this workload with a limit for the file.
- **At HEAD:** fixed. The file stays at 46 pages

### F-013: `pax-inspect` panics on damaged index pages and overlooks some damage

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-storage` / R-07
- **Location:** `src/bin/pax-inspect.rs:390-400, 519-557, 187-232, 305-346, 643-653`
- **Issue and failure scenario:** `page` is the command to look at a damaged page, but it uses offsets from the page without a check. `summary` and `tree` follow a cycle of pages until the stack overflows. `verify` does not check `level`, `free_end` and `dead_bytes`.
- **Evidence:** one wrong bit in a slot, in the high key or in the number of entries made `page` panic in 5 of 6 cases. The other points were only read.
- **Fix and regression test:** check the layout before keys are read, and remember visited pages. Test: every command on damaged pages.
- **At HEAD:** partly fixed. `verify` checks more, but `page` still panics in the same 5 cases

### F-014: The tests leave out the parts with the errors above

- **Severity / Confidence / Category:** Medium / Confirmed (by reading) / test-gap
- **Slice / Req ID:** `sub:index-sql` / R-14
- **Location:** `tests/index_tests.rs`, `tests/sql_index_tests.rs`, `tests/concurrency_tests.rs:228-346`
- **Issue and failure scenario:** No test compares an index with a full scan, runs `vacuum` against writers, or lets `CREATE INDEX` fail before a crash. The concurrency test says that its writers 'hammer unique index splits', but 150 keys of 17 bytes fit into one page, so nothing is split. No test reaches a tree with three levels. Some checks accept any error (`is_err()`).
- **Evidence:** the tests were read, and the page sizes calculated.
- **Fix and regression test:** add the tests of section 7.
- **At HEAD:** not checked, except that there is a test for the race with `VACUUM`

### F-015: The engine trusts offsets in index pages

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / security
- **Slice / Req ID:** `sub:index-storage` / R-03
- **Location:** `src/page/index_page.rs:59, 209, 585`, `src/index/mod.rs:107-138`
- **Issue and failure scenario:** A page with a valid checksum but a wrong slot makes the engine panic, and a cycle of pages makes a search run forever. This needs an error in the software or a file that was changed on purpose.
- **Evidence:** read in the code; `pax-inspect` panics in the same functions (F-013).
- **Fix and regression test:** check the layout once when a page is loaded. Test: change each field and correct the checksum.
- **At HEAD:** fixed. `validate_tree_page` checks pages

### F-016: A failed split loses its new page

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / bug
- **Slice / Req ID:** `sub:index-storage` / R-06
- **Location:** `src/index/mod.rs:281-292, 351-371`
- **Issue and failure scenario:** The new page is allocated before the last step that can fail. After an error, for example `BufferPoolFull`, nobody gives it back. If it was at the end of the file, `pax-inspect verify` later reports an invalid page.
- **Evidence:** followed in the code.
- **Fix and regression test:** allocate after the last step that can fail. Test: an error while the parent is read.
- **At HEAD:** fixed

### F-017: With an index, a query with a parameter of another type fails

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-sql` / R-09
- **Location:** `src/sql/planner.rs:1254`, `src/sql/join.rs:160-168, 221-229`
- **Issue and failure scenario:** `WHERE s = $1` on a text column accepts a `TIMESTAMP` value without an index. With an index on `s`, the value cannot become a key, and the query fails.
- **Evidence:** count 1 without the index, and `cannot compare VARCHAR and TIMESTAMP` with it.
- **Fix and regression test:** read the whole table in this case. Test: the same prepared query before and after `CREATE INDEX`.
- **At HEAD:** fixed

### F-018: Generated index names collide

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:index-sql` / R-08
- **Location:** `src/sql/binder.rs:576-578, 628, 672, 745`
- **Issue and failure scenario:** A table `order` with a unique `item_id` and a table `order_item` with a unique `id` both get `order_item_id_key`. The second `CREATE TABLE` fails. PostgreSQL adds a number.
- **Evidence:** ran; also `CREATE INDEX ON t (a)` fails the second time.
- **Fix and regression test:** add a number to generated names. Test: these statements.
- **At HEAD:** **still present**

### F-019: `EXPLAIN` does not show the remaining conditions of an index scan

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:index-sql` / R-13
- **Location:** `src/sql/planner.rs:1952-1978, 2016-2032`
- **Issue and failure scenario:** For `WHERE a = 5 AND b > 3`, the plan shows the scan by `a`, but not the check of `b`. Joins by index leave out their conditions too.
- **Evidence:** ran for the scan; the join was read.
- **Fix and regression test:** print the filters. Test: `EXPLAIN` contains the second condition.
- **At HEAD:** fixed for scans. Joins were not checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `dom:concurrency-perf`: `VACUUM` removes the index entry of a row that got its earlier key back. At HEAD: fixed
- F-002 (Critical), `sub:index-database`: After a failed `CREATE INDEX` and a crash, a later index points to pages of the failed one. At HEAD: fixed
- F-003 (Critical), `dom:concurrency-perf`: `INSERT ... ON CONFLICT DO UPDATE` stores wrong values if a column is added meanwhile. At HEAD: still present
- F-004 (High), `sub:index-storage`: Recovery replays an index split that the running database had given up. At HEAD: fixed
- F-009 (Medium), `sub:index-sql`: Options of indexes and constraints are accepted and ignored. At HEAD: mostly fixed

**Tier 2: optional or polish (Medium, Low)**

- F-005 (Medium), `sub:index-database`: If the catalog page is full, `CREATE INDEX` fails but stays half done, and then checkpoints and inserts fail. At HEAD: fixed
- F-006 (Medium), `dom:concurrency-perf`: `CREATE INDEX` stops all other sessions until the index is built. At HEAD: fixed
- F-007 (Medium), `sub:index-database`: A crash during `CREATE INDEX` leaves pages that are never freed. At HEAD: fixed
- F-008 (Medium), `sub:index-storage`: An index on a `DOUBLE` column does not find -0.0 in `f < 0`. At HEAD: fixed
- F-010 (Medium), `dom:concurrency-perf`: An index is used even when reading the whole table is faster. At HEAD: fixed
- F-011 (Medium), `dom:concurrency-perf`: A long index scan blocks inserts, and then all other uses of this index. At HEAD: fixed
- F-012 (Medium), `dom:concurrency-perf`: Empty pages of an index are never freed. At HEAD: fixed
- F-013 (Medium), `sub:index-storage`: `pax-inspect` panics on damaged index pages and overlooks some damage. At HEAD: partly fixed
- F-014 (Medium), `dom:testing`: The tests leave out the parts with the errors above. At HEAD: not checked, except that there is a test for the race with `VACUUM`
- F-015 (Low), `sub:index-storage`: The engine trusts offsets in index pages. At HEAD: fixed
- F-016 (Low), `sub:index-storage`: A failed split loses its new page. At HEAD: fixed
- F-017 (Low), `sub:index-sql`: With an index, a query with a parameter of another type fails. At HEAD: fixed
- F-018 (Low), `sub:index-sql`: Generated index names collide. At HEAD: still present
- F-019 (Low), `sub:index-sql`: `EXPLAIN` does not show the remaining conditions of an index scan. At HEAD: fixed for scans

## 6. High-leverage adversarial and differential tests to add

- Random changes of a table with three indexes, failed index builds, vacuum and checkpoints. Lose page writes, open the database, and compare each index with the full table.
- Run each query with and without indexes: all types, comparison operators, parameters of other types, and limits of numbers.
- Every DDL statement while an upsert, an index scan or `VACUUM` is running.
- One failed write at each position of the log and the data file during a split.
- Every command of `pax-inspect` on pages with one changed byte, with and without a correct checksum.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `a209c47`, debug build | 81 passed, 0 failed, 0 ignored |
| Random workload with three indexes, 288 simulated power failures | 4 failures, all from a wrong index root (F-002) |
| The same at `9d1cf28`, 144 power failures | no errors |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- A write error during a split was not simulated.
- Times are from debug builds.
- Opening a database in the old format (version 1) was not tested.
- The random workload used tables with at most a few hundred rows.
