# Audit report: `281ef10`

**add sql**

- **Target:** `281ef106a0d68c5ad135d9a1c1a53b01e2ed7058` (2026-12-02 16:13:49 +0200), range `281ef10^..281ef10`, without uncommitted changes
- **Plan / spec:** no written plan; the requirements come from the description in `src/sql/mod.rs`, the documents of the commit, and the PostgreSQL dialect that it names
- **Method:** read-only audit in three slices: two by separate read-only reviewers, one by the orchestrator, and then probes of the findings at this commit and at HEAD. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `281ef10`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit adds SQL to the engine: parser binding, planner, executor, materialized views, `DROP TABLE` and a command-line tool. The basics work. Integer overflow, sorting, single statements outside `BEGIN`, and NULL logic outside the scan are right.

It must not be used for real data as it is. Conditions can select wrong rows, also for `DELETE` (F-001, F-002). Clauses that are not supported are ignored instead of refused (F-003, F-007, F-008). After `DROP TABLE`, a power failure can make the whole database impossible to open (F-005). Materialized views differ from their query in many cases (F-015 to F-018).

Most of this has been fixed since. **Still wrong at HEAD without an error:** F-009 (a schema in a name is ignored), F-011 (`SUM` over mixed branches), F-027 (`ROLLBACK TO SAVEPOINT`), and parts of F-007, F-008 and F-014. An earlier review in `review/1st/` found several of these problems. Two of its findings are not repeated here: `AVG` of large integers is not exact, and join keys with parameters can miss equal numbers.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 5 | 13 | 17 | 4 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sql-frontend` | `src/sql/binder.rs`, `src/sql/types.rs`, `src/sql/mod.rs` | R-01 to R-06 |
| `sub:sql-exec` | `src/sql/expr.rs`, `src/sql/executor.rs`, `src/sql/join.rs`, `src/exec/mod.rs` | R-07 to R-13 |
| `sub:planner-views-engine` | `src/sql/planner.rs`, `src/sql/views.rs`, `src/dbsp/view.rs`, `src/db.rs`, `src/btree/mod.rs`, `src/mvcc/txn.rs`, `src/storage/buffer_pool.rs`, `src/bin/fdb-sql.rs`, `tests/sql_tests.rs`, the remaining small changes | R-14 to R-20 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Names follow PostgreSQL's rules | `sub:sql-frontend` | Partial | small letters and plain ambiguous names are right | F-009, F-028, F-037 |
| R-02 | Values keep their meaning when converted | `sub:sql-frontend` | Broken | `coerce_value` cuts and limits values without an error | F-002, F-011, F-014, F-029, F-030 |
| R-03 | Syntax that is not supported is refused | `sub:sql-frontend` | Broken | right for `UNION`, `WITH`, `USING`, `RIGHT JOIN` and others; many fields are not read | F-003, F-007, F-008, F-027 |
| R-04 | `SELECT` with groups, order and limits | `sub:sql-frontend` | Partial | the usual forms work | F-007, F-031, F-032, F-033 |
| R-05 | `INSERT`, `UPDATE`, `DELETE`, `RETURNING` | `sub:sql-frontend` | Broken | column lists, defaults and `RETURNING` are right | F-003, F-006 |
| R-06 | Sessions, scripts and prepared statements | `sub:sql-frontend` | Partial | statements on changed tables are refused; views are not checked | F-018, F-027, F-034, F-037 |
| R-07 | Logic with NULL | `sub:sql-exec` | Broken | the evaluator is right; conditions in the scan are not | F-001 |
| R-08 | Arithmetic and functions | `sub:sql-exec` | Partial | overflow and division by zero are errors | F-007, F-022, F-024, F-036 |
| R-09 | Conditions in the scan select the same rows | `sub:sql-exec` | Broken | the condition is not checked again | F-001, F-002 |
| R-10 | Aggregates, sorting, limits | `sub:sql-exec` | Partial | empty input, NULLs and overflow are right | F-010, F-011, F-036 |
| R-11 | Joins | `sub:sql-exec` | Partial | NULL keys, `LEFT JOIN` and `INT` with `DOUBLE` are right | F-012, F-022, F-023 |
| R-12 | A statement works completely or not at all | `sub:sql-exec` | Partial | right outside `BEGIN` | F-006, F-020 |
| R-13 | Limited memory, time and depth | `sub:sql-exec` | Broken | no limits | F-012, F-013, F-021, F-025, F-026 |
| R-14 | Fast paths give the same result as the general plan | `sub:planner-views-engine` | Partial | the planner keeps the filters for row ranges, and is careful with `LEFT JOIN`; the conversion of row IDs is wrong | F-002 |
| R-15 | `EXPLAIN` shows the plan that runs | `sub:planner-views-engine` | Met | prints the same tree that is executed | - |
| R-16 | Materialized views equal their query | `sub:planner-views-engine` | Broken | one test, without NULLs | F-015, F-016, F-017, F-018, F-019, F-020, F-039 |
| R-17 | `DROP TABLE` gives pages back and is safe in a crash | `sub:planner-views-engine` | Broken | the order of the log and the pages | F-004, F-005 |
| R-18 | Transactions that own the database handle behave like the others | `sub:planner-views-engine` | Met | both use `TxnState`; dropping one aborts it | - |
| R-19 | Command-line tool | `sub:planner-views-engine` | Partial | works for usual scripts | F-034, F-038 |
| R-20 | Tests cover the risky cases | `sub:planner-views-engine` | Partial | 33 tests, all pass | F-035 |

## 4. Canonical findings

### F-001: `WHERE a = 1 OR b = 2` loses rows in which the other side is NULL

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-07, R-09
- **Location:** `src/sql/expr.rs:1042-1049`, `src/exec/mod.rs:280-284`
- **Issue and failure scenario:** Simple comparisons joined by `OR` are pushed into the scan. There, Arrow's `or` is used, for which true OR NULL is NULL. The row (1, NULL) is dropped. `UPDATE` and `DELETE` miss it too, and a view with such a condition stays wrong.
- **Evidence:** the query returns nothing, while `SELECT a = 1 OR b = 2` gives true for the same row. The kernel is older than this commit, but only SQL reaches it with such conditions.
- **Fix and regression test:** use `or_kleene` and `and_kleene`. Test: the rows of `WHERE p` equal the rows for which `SELECT p` is true, for all combinations with NULL.
- **At HEAD:** fixed

### F-002: A constant is cut to the type of the column before the comparison, so `DELETE` removes wrong rows

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-02, R-09
- **Location:** `src/sql/expr.rs:1074-1075`, `src/sql/types.rs:198-203`, `src/sql/executor.rs:643-711`
- **Issue and failure scenario:** `DELETE FROM q WHERE qty = 0.5` on an `INT` column deletes the rows with 0. `qty < 2.5` misses 2. `_row_id = 2.5` finds row 2. The pushed comparison is the only filter, so nothing corrects it.
- **Evidence:** all three ran with these results. The evaluator, which is used when nothing is pushed, compares as `DOUBLE` and is right.
- **Fix and regression test:** push only constants that convert exactly, else change the bound or evaluate the condition afterwards. Test: every operator with 2.5, -2.5, 1e10 and NaN for every type of column.
- **At HEAD:** fixed

### F-003: `LIMIT`, `ORDER BY` and `ON CONFLICT` of write statements are ignored

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:sql-frontend` / R-03, R-05
- **Location:** `src/sql/binder.rs:589-694, 697-766, 769-809`
- **Issue and failure scenario:** `DELETE FROM t WHERE id > 1 ORDER BY id LIMIT 1` deletes all matching rows. `UPDATE ... LIMIT 1` changes all. `INSERT ... ON CONFLICT (id) DO NOTHING` inserts a second row.
- **Evidence:** 3 rows updated instead of 1, 2 deleted instead of 1, and a duplicate inserted. The binder never reads these fields of the syntax tree.
- **Fix and regression test:** take the syntax structures apart without `..`, and refuse each clause that is set but not supported. Test: each statement fails and changes nothing.
- **At HEAD:** fixed. `LIMIT` is refused, and `ON CONFLICT` works

### F-004: `DROP TABLE` can free pages that a new transaction or a vacuum is using

- **Severity / Confidence / Category:** Critical / Confirmed (by reading, not reproduced) / concurrency
- **Slice / Req ID:** `sub:planner-views-engine` / R-17
- **Location:** `src/db.rs:344-369, 448-465, 646-650`, `src/storage/buffer_pool.rs:421-437`
- **Issue and failure scenario:** `drop_table` checks that no transaction is active, but holds `checkpoint_gate` only shared, as `begin_txn` and `vacuum` do. A transaction that starts after the check can take the table handle and read or write pages that are being freed. `free_page` leaves a page that is in use in the cache but still puts it on the free list, so another table gets it while the old user can write to it.
- **Evidence:** the locks and the order of the steps, by reading. A probe with 3 inserting threads for 20 seconds did not show it: only one `DROP` got through, because a transaction was nearly always open.
- **Fix and regression test:** keep new transactions, vacuum and checkpoints out from the check until the pages are free, and never free a page that is in use. Test: a hook between the check and the first freed page.
- **At HEAD:** not seen. 1,035 drops during inserts damaged nothing

### F-005: A power failure after `DROP TABLE` can leave a database that does not open

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-17
- **Location:** `src/db.rs:366-367`, `src/wal/recovery.rs:249-252`
- **Issue and failure scenario:** The new catalog is made durable first. The pages are freed afterwards, one by one, and the data file is not synced. If the computer stops before the next checkpoint, the pages can have their old content. Replay then finds log records for a table that the catalog does not know, and returns an error. All other tables are out of reach too.
- **Evidence:** the data file from before the `DROP` together with the log from after it, as a power failure can leave them: `corrupt page 2: WAL references a missing table`.
- **Fix and regression test:** skip records of tables that were dropped later in the log, and free their pages during recovery. Test: cut the log and restore old pages after every step of `DROP TABLE`.
- **At HEAD:** fixed

### F-006: A failed statement in an open transaction leaves rows that `COMMIT` keeps

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-05, R-12
- **Location:** `src/sql/executor.rs:266-267, 378-413`, `src/db.rs:810-824`
- **Issue and failure scenario:** `BEGIN; INSERT INTO n VALUES (1), (NULL)` fails for a `NOT NULL` column. `COMMIT` then works and stores row 1. An `UPDATE` that meets a write conflict in the middle does the same, and repeating it changes the first rows twice.
- **Evidence:** the `INSERT` sequence ran like this. Only single statements without `BEGIN` are undone.
- **Fix and regression test:** undo the statement, or allow only `ROLLBACK` after a write statement failed. Test: errors from `NOT NULL`, conflicts and `RETURNING 1/0`.
- **At HEAD:** fixed

### F-007: Clauses of `SELECT` and of functions are ignored, and the result is wrong

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:sql-frontend` / R-03, R-04, R-08
- **Location:** `src/sql/binder.rs:520, 854-1219, 1106, 1411, 1495-1566, 1654-1675, 1730-1733`
- **Issue and failure scenario:** Ignored without an error: `FETCH FIRST n ROWS`, `FILTER (WHERE ...)`, `OVER (...)`, `LIKE ... ESCAPE`, `TRIM(LEADING ...)`, `TABLESAMPLE`, the column names in `t AS x(b, a)`, `INTO`, `FOR UPDATE`, `ORDER BY ... USING >`, and a missing `ON`.
- **Evidence:** each one ran and gave the result without the clause. For example, `COUNT(*) FILTER (WHERE x > 5)` counts all rows, and `SUM(x) OVER (...)` returns one row.
- **Fix and regression test:** refuse what is not supported, as in F-003. Test: one statement for each clause.
- **At HEAD:** **partly present.** `FETCH FIRST`, `ESCAPE`, `TRIM(LEADING ...)`, `FOR UPDATE`, `USING >` and a `JOIN` without `ON` are still ignored. `docs/SQL.md` §10 says that `FOR UPDATE` is rejected

### F-008: Constraints and options of `CREATE TABLE` are accepted without effect

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:sql-frontend` / R-03
- **Location:** `src/sql/binder.rs:330-343, 390-393, 403-414`, `src/sql/types.rs:81-88`
- **Issue and failure scenario:** `PRIMARY KEY` only means `NOT NULL`, so two rows with the same key are stored. `UNIQUE`, `CHECK`, `REFERENCES`, `GENERATED`, `TEMP` and the length of `VARCHAR(3)` do nothing.
- **Evidence:** each one ran, and rows that break the rule were stored.
- **Fix and regression test:** refuse what is not enforced. Test: one statement for each option.
- **At HEAD:** **partly present.** `CHECK`, `REFERENCES` and `GENERATED` on a column are still accepted without effect, while `CHECK` on the table is refused. The length of `VARCHAR(n)` is ignored by documented decision

### F-009: The schema in a table name is ignored, so another table is changed or dropped

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-01
- **Location:** `src/sql/types.rs:43-52`
- **Issue and failure scenario:** `DROP TABLE staging.users` drops `users`. `DELETE FROM backup.orders` empties `orders`.
- **Evidence:** both ran. `normalize_object_name` takes only the last part of the name.
- **Fix and regression test:** refuse names with more than one part, perhaps except `public`. Test: both statements fail and change nothing.
- **At HEAD:** **still present, and reproduced.** `crates/fdb-query/src/sql/types.rs:184`. `docs/SQL.md` §10 lists schemas as not supported and rejected

### F-010: `SUM(DISTINCT x)` and `AVG(DISTINCT x)` count equal values more than once

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-10
- **Location:** `src/sql/executor.rs:994-1015`
- **Issue and failure scenario:** For 5, 5 and 10, `SUM(DISTINCT x)` is 20 instead of 15.
- **Evidence:** ran. `AggAcc::new` looks at `distinct` only for `COUNT`.
- **Fix and regression test:** remove equal values for all aggregates. Test: this query.
- **At HEAD:** fixed for `SUM`. `AVG` was not run

### F-011: `CASE` and `COALESCE` take the type of the first branch, and `SUM` cuts the other values

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-02, R-10
- **Location:** `src/sql/expr.rs:140-160`, `src/sql/binder.rs:1543-1553`, `src/sql/executor.rs:1033-1040`
- **Issue and failure scenario:** `SUM(CASE WHEN refunded THEN 0 ELSE price END)` for 19.99 and 5.50 gives 24. `SUM(q * $1)` with the parameter 0.5 gives 1 instead of 2.
- **Evidence:** both ran. With the branches swapped, the sum is 25.49.
- **Fix and regression test:** find a common type for all branches and convert each one. Choose the type of a sum with parameters from the values, or ask for a `CAST`. Test: both queries, with the branches in both orders.
- **At HEAD:** **still present, and reproduced, now for both orders of the branches.** `SUM` gives 24, and `MAX` compares the values as text and gives `'5.5'`. `docs/SQL.md` §4.4 says that `INT64` with `FLOAT64` has no fixed type and that values keep their own types, but not that `SUM` cuts them. `SUM(q * $1)` still gives 1. With `0.0` instead of `0`, the sum is right

### F-012: `FROM a, b WHERE a.id = b.id` builds all pairs in memory

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:sql-exec` / R-11, R-13
- **Location:** `src/sql/planner.rs:719-727, 810-815`, `src/sql/join.rs:110-131`
- **Issue and failure scenario:** Two tables with 10,000 rows give 100 million pairs, which are all kept before the filter runs. That is more than 10 GB.
- **Evidence:** `EXPLAIN` shows `NestedLoopJoin [Cross, on=None]` below the filter, and the join collects every pair. The size is calculated, not measured.
- **Fix and regression test:** use equal conditions from `WHERE` as join keys. Test: the plan of this query has a hash join.
- **At HEAD:** fixed. The plan has a hash join

### F-013: A long expression ends the whole process

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / security
- **Slice / Req ID:** `sub:sql-exec` / R-13
- **Location:** `src/sql/binder.rs:1572-1619`, `src/sql/expr.rs:411, 982-998`
- **Issue and failure scenario:** `1+1+1+...` or `id = 1 OR id = 2 OR ...` is handled by functions that call themselves once per term, without a limit. The stack overflows, and Rust stops the process with all sessions.
- **Evidence:** 1,000 additions on a thread with 2 MiB of stack, debug build: the process ends with `SIGABRT`. A release build needs more terms; that number was not measured.
- **Fix and regression test:** limit the depth, or handle chains in a loop. Test: 100,000 terms on a small stack return an error or a result.
- **At HEAD:** fixed. Such statements are refused

### F-014: Values change silently when they are stored or cast

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-02
- **Location:** `src/sql/types.rs:72-75, 101, 198-203`
- **Issue and failure scenario:** `FLOAT` has single precision (PostgreSQL: double), so 16777217 becomes 16777216. 2.7 stored in an `INT` becomes 2 (PostgreSQL: 3). `CAST(1e30 AS INT)` gives 2147483647. 1e300 in a `REAL` becomes infinity.
- **Evidence:** all four ran.
- **Fix and regression test:** use double precision for `FLOAT`, round, and return an error for values out of range. Test: these values.
- **At HEAD:** **partly present.** `CAST(1e30 AS INT)` is an error now. The other three are unchanged

### F-015: `COUNT(col)` and `SUM` in materialized views are wrong for NULLs and for empty tables

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-16
- **Location:** `src/sql/views.rs:285-286`, `src/dbsp/operator.rs`
- **Issue and failure scenario:** `COUNT(col)` is compiled as `COUNT(*)`. `SUM` over NULLs is 0. A view with `COUNT(*)` over an empty table has no row.
- **Evidence:** for two NULLs, the view has the count 2 and the sum 0, and the query 0 and NULL. For an empty table, the view has no row and the query has 0.
- **Fix and regression test:** count values that are not NULL, and keep one row for aggregates without `GROUP BY`. Test: compare each view with its query after random changes.
- **At HEAD:** fixed

### F-016: Materialized views with a join give other rows than their query

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-16
- **Location:** `src/sql/views.rs:466-490`, `src/dbsp/view.rs`
- **Issue and failure scenario:** The list after `SELECT` is ignored, and all columns are returned. NULL matches NULL. `BIGINT` never matches `INT`.
- **Evidence:** `SELECT a.x ... ON a.k = b.k` as a view has 4 columns and an extra row for the NULL keys. The view that joins `BIGINT` with `INT` is empty, and the query has one row.
- **Fix and regression test:** apply the select list or refuse it, and compare keys as SQL does. Test: as in F-015, with NULL keys and mixed types.
- **At HEAD:** fixed

### F-017: `ALTER TABLE ADD COLUMN` breaks the views of the table

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-16
- **Location:** `src/dbsp/view.rs`, `src/db.rs`, `src/sql/executor.rs:826-845`
- **Issue and failure scenario:** The view keeps rows with N values, but new changes and the query use N+1. Reading the view fails, and deleted rows stay in it.
- **Evidence:** after `ALTER`, `SELECT * FROM v` returns `column index 1 out of bounds`. After deleting all rows of the table, the view still has 2.
- **Fix and regression test:** fix the columns of a view when it is created. Test: read, insert, update and delete after `ALTER`.
- **At HEAD:** fixed

### F-018: A prepared query on a view that was created again reads the wrong column

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-06, R-16
- **Location:** `src/sql/planner.rs:831-838`, `src/sql/executor.rs:826-845`
- **Issue and failure scenario:** Only tables get a version stamp. After dropping the view `v(x)` and creating `v(y, x)`, the prepared `SELECT x FROM v` returns y.
- **Evidence:** returned 100 under the name `x`; the value of x is 1.
- **Fix and regression test:** give each view an ID and check it, as for tables. Test: this sequence.
- **At HEAD:** fixed. The statement is refused

### F-019: Materialized views are gone after a restart

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:planner-views-engine` / R-16
- **Location:** `src/sql/views.rs`, `src/dbsp/view.rs`
- **Issue and failure scenario:** `CREATE MATERIALIZED VIEW` reports success, but the view exists only in memory. `docs/DBSP_ZSETS.md:67` of this commit speaks of persisted views.
- **Evidence:** after reopening: `table 'v' not found`.
- **Fix and regression test:** store the definition and build the view again when the database opens, or document it. Test: reopen.
- **At HEAD:** fixed

### F-020: Reading a view ignores the snapshot of the transaction

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:planner-views-engine` / R-12, R-16
- **Location:** `src/sql/executor.rs:826-845`
- **Issue and failure scenario:** In one transaction, a view shows what other sessions have committed since, and its table does not. Own changes are not in the view. A join of both mixes two states.
- **Evidence:** after another session's commit, the view has the count 2 and the table still 1.
- **Fix and regression test:** read the view at the snapshot, or document this. Test: both reads before and after another commit.
- **At HEAD:** **still present, and reproduced.** I did not find it in `docs/SQL.md`, `docs/TRANSACTIONS.md` or `docs/DBSP_ZSETS.md`

### F-021: Every step keeps all rows in memory, also for `COUNT(*)` and `ORDER BY ... LIMIT`

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:sql-exec` / R-13
- **Location:** `src/sql/executor.rs:773-977`, `src/sql/planner.rs:902-920`
- **Issue and failure scenario:** A scan collects all rows, and the next step widens each one to the full width of the table. Counting a large table needs many GB. `LIMIT 10 OFFSET 5` reads everything.
- **Evidence:** read in the code; not measured.
- **Fix and regression test:** pass batches from step to step, and keep only the first rows for a sort with a limit. Test: count a large table with limited memory.
- **At HEAD:** fixed. The executor was replaced

### F-022: `BIGINT UNSIGNED` values over 2^63-1 make comparisons and joins fail

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-08, R-11
- **Location:** `src/sql/expr.rs:677-680, 697-705`, `src/sql/types.rs:138`, `src/sql/join.rs:137`
- **Issue and failure scenario:** With 2^63 in the column, `u > -1`, `u = i` in a join and `u + 1` return `out of range for INT64`.
- **Evidence:** all ran.
- **Fix and regression test:** calculate and compare with 128 bits. Test: these expressions.
- **At HEAD:** **partly present.** Comparisons and joins work, `u + 1` still fails

### F-023: A join between `TIMESTAMP` and text finds nothing

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-11
- **Location:** `src/sql/join.rs:25-33, 135-140`
- **Issue and failure scenario:** `ON ts.t = tx.s` returns no row, while the same condition in `WHERE` finds it.
- **Evidence:** 0 rows and 1 row.
- **Fix and regression test:** convert keys as the comparison does, and refuse other pairs. Test: each pair of types as `ON` and as `WHERE`.
- **At HEAD:** fixed

### F-024: -0.0 and 0.0 are different values

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-08
- **Location:** `src/sql/expr.rs:657-658`, `src/sql/types.rs:485, 504`
- **Issue and failure scenario:** After `UPDATE z SET f = f * -1` for 0.0, `f = 0` misses the row and `f < 0` finds it.
- **Evidence:** ran.
- **Fix and regression test:** store 0.0 for -0.0 in comparisons and keys. Test: this update, `GROUP BY` and a join.
- **At HEAD:** **still present, and reproduced.** A comment in `crates/fdb-query/src/sql/expr.rs` describes it as intended

### F-025: `LIMIT 1` reads every page of the table

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:sql-exec` / R-13
- **Location:** `src/exec/mod.rs:163`, `src/btree/mod.rs:204-221`
- **Issue and failure scenario:** The scan visits all leaves to collect their page numbers before it returns the first rows. This also pushes other pages out of the cache.
- **Evidence:** `collect_leaves_locked` runs before the loop.
- **Fix and regression test:** follow the next leaf inside the loop. Test: count the pages read.
- **At HEAD:** fixed

### F-026: The callback of `scan_arrow_streaming` runs while the table is locked

- **Severity / Confidence / Category:** Medium / Confirmed / concurrency
- **Slice / Req ID:** `sub:sql-exec` / R-13
- **Location:** `src/exec/mod.rs:161, 188`
- **Issue and failure scenario:** A caller that inserts into the same table from the callback waits for its own lock as soon as a page must be split. SQL itself does not do this.
- **Evidence:** the read guard `_structure` lives for the whole loop, and `insert_row` asks for the write lock. Not run.
- **Fix and regression test:** release the lock before each call, or document it. Test: insert from the callback with a time limit.
- **At HEAD:** fixed

### F-027: `ROLLBACK TO SAVEPOINT` undoes the whole transaction, and transaction modes are ignored

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:sql-frontend` / R-03, R-06
- **Location:** `src/sql/binder.rs:347-349`
- **Issue and failure scenario:** After `ROLLBACK TO SAVEPOINT a`, all earlier changes are lost, and the next statements commit at once. `BEGIN READ ONLY` allows writes, and `COMMIT AND CHAIN` starts no transaction.
- **Evidence:** all three ran.
- **Fix and regression test:** refuse what is not supported. Test: each form.
- **At HEAD:** **still present, and reproduced.** `src/sql/statement/mod.rs:213`. `docs/SQL.md` §10 says that `ROLLBACK TO` is rejected

### F-028: `SELECT n.*` can return the columns of another table

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-01
- **Location:** `src/sql/binder.rs:1026-1032`
- **Issue and failure scenario:** In `SELECT n.* FROM n a CROSS JOIN n`, the first relation whose alias or name is `n` is used, which is `a`.
- **Evidence:** for `WHERE a.id = 2`, both rows show `a` (2, 1).
- **Fix and regression test:** compare only with the alias if there is one. Test: this query.
- **At HEAD:** fixed

### F-029: Wrong dates are accepted as timestamps

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-02
- **Location:** `src/sql/types.rs:258-345`
- **Issue and failure scenario:** `'2024-02-30'` becomes March 1. `'300000-01-01'` panics. `'2024-01-01 +05:30'` is stored as 05:30. `'20240101'` becomes 20 seconds after 1970.
- **Evidence:** all four ran (debug build).
- **Fix and regression test:** check the day, the range and signs, and refuse plain numbers. Test: these values.
- **At HEAD:** **partly present.** The last two are unchanged

### F-030: `BYTEA` stores the text `\xdeadbeef` instead of 4 bytes

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-02
- **Location:** `src/sql/types.rs:242, 402-409`
- **Issue and failure scenario:** The program prints binary values in this form, but reads them back as 10 letters.
- **Evidence:** ran.
- **Fix and regression test:** decode `\x`. Test: write, print and read a value.
- **At HEAD:** **still present, and reproduced.** `X'deadbeef'` is the documented form

### F-031: Positions and names in `ORDER BY` and `GROUP BY`

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-04
- **Location:** `src/sql/binder.rs:959-962, 1418-1436`
- **Issue and failure scenario:** `ORDER BY 5` with one column gives no error and no order. `ORDER BY a` takes the first of two columns `a`. `GROUP BY 1` and `GROUP BY` with an output name are refused.
- **Evidence:** all ran.
- **Fix and regression test:** resolve both in the same way, and refuse positions out of range and names with two meanings. Test: each case.
- **At HEAD:** **partly present.** Only `ORDER BY 5` is fixed

### F-032: `HAVING` with `IN` or `BETWEEN` is refused

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:sql-frontend` / R-04
- **Location:** `src/sql/binder.rs:1340-1405`
- **Issue and failure scenario:** `HAVING a IN (1, 5)` and `HAVING COUNT(*) BETWEEN 2 AND 5` return `must appear in GROUP BY`.
- **Evidence:** both ran.
- **Fix and regression test:** handle these expressions. Test: these queries.
- **At HEAD:** fixed

### F-033: `ORDER BY COUNT(*)` is always refused

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-04
- **Location:** `src/sql/binder.rs:1240-1245, 1313-1317`
- **Issue and failure scenario:** Also if `COUNT(*)` is selected. The comparison includes the internal names, which differ. An alias or a position works.
- **Evidence:** ran for both forms.
- **Fix and regression test:** compare by position, and allow sort columns that are not selected. Test: both forms.
- **At HEAD:** fixed

### F-034: Scripts are cut at `;` inside comments and strings

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-06
- **Location:** `src/sql/binder.rs:251-303`, `src/sql/mod.rs:84-91`, `src/bin/fdb-sql.rs`
- **Issue and failure scenario:** Block comments, `$$a;b$$` and `E'it\'s; x'` are cut or joined wrongly. Earlier statements are already committed then, and their results are not returned. The command-line tool has the same code, and reads its whole buffer again for each line.
- **Evidence:** four scripts ran and failed.
- **Fix and regression test:** split with the tokenizer of the parser. Test: these scripts.
- **At HEAD:** the splitting is fixed. Results before an error are still dropped (by reading)

### F-035: The tests miss NULLs, refused statements, crashes and concurrent sessions

- **Severity / Confidence / Category:** Medium / Confirmed / test-gap
- **Slice / Req ID:** `sub:planner-views-engine` / R-20
- **Location:** `tests/sql_tests.rs`
- **Issue and failure scenario:** Only 5 checks expect an error, and none is about syntax that is not supported. There is one test for views, without NULLs, `ALTER` or a restart. `DROP TABLE` is tested without a crash and without other sessions.
- **Evidence:** read. All 33 tests pass although the errors above exist.
- **Fix and regression test:** see section 6.
- **At HEAD:** not checked

### F-036: Small differences from PostgreSQL

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-exec` / R-08, R-10
- **Location:** `src/sql/expr.rs:443-447, 744, 891-904`, `src/sql/executor.rs:722`
- **Issue and failure scenario:** `-9223372036854775808` cannot be written. `SUBSTRING('hello', 0, 3)` gives `hel` instead of `he`. The smallest `BIGINT` `% -1` is an error instead of 0. `LIMIT NULL` is an error.
- **Evidence:** all ran.
- **Fix and regression test:** one check for each.
- **At HEAD:** **partly present.** Only `SUBSTRING` is fixed

### F-037: Small errors in names and output

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-frontend` / R-01, R-06
- **Location:** `src/sql/binder.rs:567, 1000, 1803`, `src/sql/mod.rs:134-173`
- **Issue and failure scenario:** `X'aéb'` panics. `SELECT t.a FROM t AS x` is accepted. Tables with `é` are not aligned, because bytes are counted. Columns of the right side of a `LEFT JOIN` are reported as `NOT NULL`.
- **Evidence:** the first two ran; the others were read.
- **Fix and regression test:** one check for each.
- **At HEAD:** the first two are fixed. The others were not run

### F-038: `.schema` of the command-line tool fails for names with capital letters

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:planner-views-engine` / R-19
- **Location:** `src/bin/fdb-sql.rs`
- **Issue and failure scenario:** The name is put into the statement without quotes, so it is changed to small letters.
- **Evidence:** read.
- **Fix and regression test:** quote the name. Test: a table `"Mixed"`.
- **At HEAD:** not checked

### F-039: Two sessions can create a view with the same name, or a view and a table

- **Severity / Confidence / Category:** Low / Plausible / concurrency
- **Slice / Req ID:** `sub:planner-views-engine` / R-16
- **Location:** `src/sql/views.rs`, `src/db.rs`
- **Issue and failure scenario:** The check for the name and the registration are two separate steps.
- **Evidence:** read, not run.
- **Fix and regression test:** check again when the view is registered. Test: two threads that create the same name.
- **At HEAD:** not checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:sql-exec`: `WHERE a = 1 OR b = 2` loses rows in which the other side is NULL. At HEAD: fixed
- F-002 (Critical), `sub:sql-exec`: A constant is cut to the type of the column before the comparison, so `DELETE` removes wrong rows. At HEAD: fixed
- F-003 (Critical), `sub:sql-frontend`: `LIMIT`, `ORDER BY` and `ON CONFLICT` of write statements are ignored. At HEAD: fixed
- F-004 (Critical), `dom:concurrency-perf`: `DROP TABLE` can free pages that a new transaction or a vacuum is using. At HEAD: not seen
- F-005 (Critical), `sub:planner-views-engine`: A power failure after `DROP TABLE` can leave a database that does not open. At HEAD: fixed
- F-006 (High), `sub:sql-exec`: A failed statement in an open transaction leaves rows that `COMMIT` keeps. At HEAD: fixed
- F-007 (High), `sub:sql-frontend`: Clauses of `SELECT` and of functions are ignored, and the result is wrong. At HEAD: partly present
- F-008 (High), `sub:sql-frontend`: Constraints and options of `CREATE TABLE` are accepted without effect. At HEAD: partly present
- F-009 (High), `sub:sql-frontend`: The schema in a table name is ignored, so another table is changed or dropped. At HEAD: still present, and reproduced
- F-010 (High), `sub:sql-exec`: `SUM(DISTINCT x)` and `AVG(DISTINCT x)` count equal values more than once. At HEAD: fixed for `SUM`
- F-011 (High), `sub:sql-exec`: `CASE` and `COALESCE` take the type of the first branch, and `SUM` cuts the other values. At HEAD: still present, and reproduced, now for both orders of the branches
- F-012 (High), `dom:concurrency-perf`: `FROM a, b WHERE a.id = b.id` builds all pairs in memory. At HEAD: fixed
- F-013 (High), `dom:security`: A long expression ends the whole process. At HEAD: fixed
- F-014 (High), `sub:sql-frontend`: Values change silently when they are stored or cast. At HEAD: partly present
- F-015 (High), `sub:planner-views-engine`: `COUNT(col)` and `SUM` in materialized views are wrong for NULLs and for empty tables. At HEAD: fixed
- F-016 (High), `sub:planner-views-engine`: Materialized views with a join give other rows than their query. At HEAD: fixed
- F-017 (High), `sub:planner-views-engine`: `ALTER TABLE ADD COLUMN` breaks the views of the table. At HEAD: fixed
- F-018 (High), `sub:planner-views-engine`: A prepared query on a view that was created again reads the wrong column. At HEAD: fixed
- F-019 (Medium), `sub:planner-views-engine`: Materialized views are gone after a restart. At HEAD: fixed
- F-027 (Medium), `sub:sql-frontend`: `ROLLBACK TO SAVEPOINT` undoes the whole transaction, and transaction modes are ignored. At HEAD: still present, and reproduced
- F-032 (Medium), `sub:sql-frontend`: `HAVING` with `IN` or `BETWEEN` is refused. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

- F-020 (Medium), `dom:concurrency-perf`: Reading a view ignores the snapshot of the transaction. At HEAD: still present, and reproduced
- F-021 (Medium), `dom:concurrency-perf`: Every step keeps all rows in memory, also for `COUNT(*)` and `ORDER BY ... LIMIT`. At HEAD: fixed
- F-022 (Medium), `sub:sql-exec`: `BIGINT UNSIGNED` values over 2^63-1 make comparisons and joins fail. At HEAD: partly present
- F-023 (Medium), `sub:sql-exec`: A join between `TIMESTAMP` and text finds nothing. At HEAD: fixed
- F-024 (Medium), `sub:sql-exec`: -0.0 and 0.0 are different values. At HEAD: still present, and reproduced
- F-025 (Medium), `dom:concurrency-perf`: `LIMIT 1` reads every page of the table. At HEAD: fixed
- F-026 (Medium), `dom:concurrency-perf`: The callback of `scan_arrow_streaming` runs while the table is locked. At HEAD: fixed
- F-028 (Medium), `sub:sql-frontend`: `SELECT n.*` can return the columns of another table. At HEAD: fixed
- F-029 (Medium), `sub:sql-frontend`: Wrong dates are accepted as timestamps. At HEAD: partly present
- F-030 (Medium), `sub:sql-frontend`: `BYTEA` stores the text `\xdeadbeef` instead of 4 bytes. At HEAD: still present, and reproduced
- F-031 (Medium), `sub:sql-frontend`: Positions and names in `ORDER BY` and `GROUP BY`. At HEAD: partly present
- F-033 (Medium), `sub:sql-frontend`: `ORDER BY COUNT(*)` is always refused. At HEAD: fixed
- F-034 (Medium), `sub:sql-frontend`: Scripts are cut at `;` inside comments and strings. At HEAD: the splitting is fixed
- F-035 (Medium), `dom:testing`: The tests miss NULLs, refused statements, crashes and concurrent sessions. At HEAD: not checked
- F-036 (Low), `sub:sql-exec`: Small differences from PostgreSQL. At HEAD: partly present
- F-037 (Low), `sub:sql-frontend`: Small errors in names and output. At HEAD: the first two are fixed
- F-038 (Low), `sub:planner-views-engine`: `.schema` of the command-line tool fails for names with capital letters. At HEAD: not checked
- F-039 (Low), `sub:planner-views-engine`: Two sessions can create a view with the same name, or a view and a table. At HEAD: not checked

## 6. High-leverage adversarial and differential tests to add

- Random conditions over columns of every type, with NULLs: the rows of `WHERE p` equal the rows for which `SELECT p` is true.
- Random changes, `ALTER TABLE` and restarts: each materialized view equals its query, and repeated reads in one transaction agree.
- One statement for each part of the syntax tree that is not supported: it must fail and change nothing.
- Cut the log and restore old pages after each step of `DROP TABLE`, then open the database and read the other tables.
- Write statements that fail at row k of n inside `BEGIN`, followed by `COMMIT` and a restart.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `281ef10`, debug build | 33 passed, 0 failed, 0 ignored |
| 5 probe programs with about 100 statements, at `281ef10` and `576b1a9` | results are in the findings |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The race in `DROP TABLE`, the callback under a lock and the race for view names were only read, not reproduced.
- Memory and time were calculated from the code, not measured.
- `ORDER BY` over values of different types could panic in the sort of the standard library. With 1,000 rows, it returned an error as it should.
- "At HEAD" comes from the probes. Where it says "fixed" for the points about memory, `LIMIT` and callbacks, it comes from reading only.
