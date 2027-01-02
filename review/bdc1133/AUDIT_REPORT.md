# Audit report: `bdc1133`

**graph G1 implementation**

- **Target:** `bdc1133` (2026-12-21), range `bdc1133^..bdc1133`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, phase G1 (steps G1.1 to G1.5 and the verification gates); `specs/graph_reqs.md` for `FN-1`, `FN-2`, `AGG-1`, `AGG-2`, `QRY-2`, `SES-1`, `SES-3`, `SES-4`, `SES-5`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran the targeted tests, checked each finding of the reviewers by running it at this commit and at HEAD, and wrote random tests: queries compared with SQLite, sequences of writes compared with SQLite, settings compared with a model, and `TRUNCATE` next to concurrent writers with copies of the running database
- **Line numbers:** those of `bdc1133`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit adds math functions, `GREATEST` / `LEAST`, aggregate `FILTER`, `ARG_MIN` / `ARG_MAX`, `RIGHT` and `FULL JOIN`, session settings, `CREATE TABLE ... AS`, `TRUNCATE`, `UPDATE ... FROM` and `DELETE ... USING`.

The largest part is right. The outer joins, also when they spill to disk, gave the same rows as SQLite in every query that ran. So did `FILTER` and `ARG_MIN` / `ARG_MAX` on keys with a fixed type. Session settings behaved like the model in 9,989 checks.

Three problems are serious:

- **`TRUNCATE` can leave rows behind** if a view or the change log watches the table and another session inserts at the same time. It reports success. Rows that were committed before it started stay in the table and in the view.
- **`CREATE TABLE ... AS` is two transactions, not one.** A crash in between leaves an empty table that looks complete. Running the same statement again with `IF NOT EXISTS` then does nothing.
- **`GREATEST` / `LEAST` over `BIGINT` and `DOUBLE` gives wrong numbers.** `GREATEST(w, 0.5) + 1` is 1 instead of 1.5, and the maximum of 9 and 10 is 9, because the values are compared as text.

At HEAD the first is fixed, and the third except for `UINT64`. The crash in `CREATE TABLE ... AS` is still there.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 3 | 5 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:query` | `src/exec/vec_expr/*`, `src/exec/pipeline/agg/*`, `src/exec/pipeline/join/*`, `src/exec/pipeline/{plan,recursive,spool}.rs`, `src/exec/pipeline/scheduler/tests.rs`, `src/dbsp/*`, `src/sql/expr.rs`, `src/sql/ir/*`, `src/sql/opt/*`, `src/sql/binder/{aggregate,budget,expr,hir,query}.rs`, `tests/sql_optimizer_tests.rs` | FN-1, FN-2, AGG-1, AGG-2, QRY-2 |
| `sub:session-dml` | `src/sql/{settings,mod,executor,planner}.rs`, `src/sql/binder/{dml,ddl,preprocess,mod}.rs`, `src/db/*`, `src/index/mod.rs`, `src/wal/*`, `src/exec/spill/memory.rs`, `src/exec/pipeline/mod.rs`, `tests/{recovery,graph_sql,sql_query}_tests.rs` | SES-1, SES-3, SES-4, SES-5 |
| Auditor | the seams: types of new functions in views and stored values, settings with spilling, `docs/*` | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| FN-1 | Math functions, integer types kept, errors outside the domain | `sub:query` | Partial | 500 queries give the same values as SQLite; limits such as `i64::MIN`, `NaN` and zero behave as documented | F-006, F-009 |
| FN-2 | `GREATEST` / `LEAST` ignore NULL, type like `CASE` / `COALESCE` | `sub:query` | Partial | NULL handling is right; the type rule as planned gives wrong results | F-003 |
| AGG-1 | `FILTER (WHERE ...)` | `sub:query` | Met | equal to SQLite, also with `DISTINCT`, empty groups and spilling; refused in views and windows, as planned | F-011 |
| AGG-2 | `ARG_MIN` / `ARG_MAX` with fixed tie rules | `sub:query` | Partial | ties and NULLs are right; keys of mixed types compare as text | F-003 |
| QRY-2 | `RIGHT` and `FULL OUTER JOIN` | `sub:query` | Met | 3,500 generated join queries and 780 more, mostly joins, on wide rows with small limits equal SQLite | F-005, F-012 |
| SES-1 | `SET`, `SHOW`, `RESET`, `SET LOCAL`, Rust API | `sub:session-dml` | Met | 9,989 checks against a model in 3 sessions, 0 wrong | F-008, F-013 |
| SES-3 | Permanent `CREATE TABLE ... AS`, one logged transaction | `sub:session-dml` | Broken | the table is created and filled in two steps | F-002, F-008 |
| SES-4 | Permanent `TRUNCATE`, full retraction if watched | `sub:session-dml` | Broken | the path for tables without views is right, also under concurrency and in copies; the watched path misses rows | F-001, F-004 |
| SES-5 | `UPDATE ... FROM`, `DELETE ... USING` | `sub:session-dml` | Partial | 20 random sequences of writes equal SQLite; parameters can store a wrong value | F-007, F-010 |
| Gates | Tests and docs of the plan | both | Partial | the tests exist and pass; some don't reach what they are named after | F-011, F-012, F-013 |

## 4. Canonical findings

### F-001: `TRUNCATE` of a table with a view or change log can leave old rows behind

- **Severity:** High
- **Confidence:** High (reproduced, with a control)
- **Category:** Data correctness, concurrency
- **Slice / Req:** `sub:session-dml` / SES-4
- **Location:** `src/db/catalog.rs:871-894` (`collect_visible_row_ids`)
- **Issue:** If a table is watched, `TRUNCATE` deletes its rows one by one in a transaction. It first collects the list of leaf pages, then reads each page. Nothing stops other sessions from inserting in between. When an insert splits a leaf, part of its rows move to a new page that isn't in the list. Those rows are never deleted, and the statement still reports success. A normal `DELETE FROM t` uses a cursor that notices the split.
- **Evidence:** Three sessions insert rows while another one runs `TRUNCATE` in a loop on a table with a view. After each `TRUNCATE`, the program counts the rows that were committed before it started.

  | Statement | Runs | Cases with old rows left |
  | --- | --- | --- |
  | `TRUNCATE w`, rows of 300 bytes | 65 | 11 (for example 12 rows, in the table and in the view) |
  | `TRUNCATE w`, rows of 1,500 bytes | 46 | 0 |
  | `DELETE FROM w` (control) | 60 | 0 |

- **Fix and test:** Read the row IDs with the cursor that `DELETE` uses. Test with concurrent inserts as above.
- **At HEAD:** fixed by `f57e88f`, `src/db/catalog.rs:1241`; 55 runs, no old rows.

### F-002: A crash or an error in `CREATE TABLE ... AS` leaves an empty table

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Durability, atomicity
- **Slice / Req:** `sub:session-dml` / SES-3
- **Location:** `src/sql/executor.rs:603-629`
- **Issue:** The plan, the spec and `docs/SQL.md:257` promise one logged transaction. The code creates the table first, which is durable at once, and then inserts the rows in a second transaction. This has three effects:
  - After a crash in between, the table exists and is empty. Nothing marks it as unfinished. `CREATE TABLE IF NOT EXISTS ... AS` then succeeds without doing anything, so a job that is simply run again goes on with an empty table.
  - Other sessions see the empty table, and can write to it, before the rows arrive.
  - If inserting fails, the code drops the table again, but ignores an error from that. `DROP TABLE` is refused while any transaction is open, so the empty table stays.
- **Evidence:**
  - With 150,000 rows, another session read `COUNT(*) = 0` from the new table while the statement ran. A copy of the database directory taken at that moment opens with the empty table. `CREATE TABLE IF NOT EXISTS c AS ...` in the copy reports success, and the table stays at 0 rows.
  - With a limit of 2 rows in `max_txn_delta_rows` and a second session in `BEGIN`, the statement fails, `SELECT COUNT(*) FROM c` returns 0, and running it again fails with "table 'c' already exists".
- **Fix and test:** Log the new table together with the commit of its rows, or mark it as unfinished so that recovery removes it and other sessions don't see it. Test with a copy of the directory during the statement: the table must be missing or complete.
- **At HEAD:** open for the crash and for other sessions, from `src/sql/executor.rs:1067` (same result). The case with an error is fixed in the test above, also next to an open transaction that has written. `drop_unfinished_table` (`src/sql/executor.rs:2591`) ignores errors after 50 attempts.

### F-003: `GREATEST` / `LEAST` over integers and floats gives wrong results

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** `sub:query` / FN-2, AGG-2
- **Location:** `src/sql/types.rs:103-131` (`lossless_common_type`, `unify_branch_types`), `src/sql/types.rs:42`, `src/sql/planner.rs:1373-1378` for the key of `ARG_MIN` / `ARG_MAX`
- **Issue:** `BIGINT` and `DOUBLE` have no common type under this rule, so the function has no type at all. Each place that reads it then guesses. Arithmetic and `SUM` take the integer type and cut the decimals. `MAX`, `ORDER BY`, the keys of `ARG_MIN` / `ARG_MAX` and the output column take text, so `'9'` is larger than `'10'`. There is no error. The rule is older (`CASE` and `COALESCE` have it too, see F-011 in `review/281ef10`), and the plan asked to use it here. But integer literals and `COUNT` are `BIGINT`, so the new functions reach it easily. The commit's own test avoids it by writing `CAST(1 AS INT32)` next to `2.5`.
- **Evidence:** With `w BIGINT` holding 0 and 2:

  | Expression | Result | Right |
  | --- | --- | --- |
  | `GREATEST(w, 0.5) + 1` for `w = 0` | 1 | 1.5 |
  | `SUM(GREATEST(w, 0.5))` | 2 | 2.5 |
  | `MOD(GREATEST(w, 0.5), 2)` for `w = 0` | 0 | 0.5 |
  | `GREATEST(1, 2.5)` | text `'2.5'` | number 2.5 |
  | `MAX(GREATEST(x, 2.5))` over 9 and 10 | text `'9'` | 10 |
  | `ARG_MIN(id, COALESCE(w, 1.5))` over keys 10 and 9 | the row with 10 | the row with 9 |

  In 72 of 500 generated function queries, a column came back as text. All 72 contain `GREATEST` or `LEAST`.
- **Fix and test:** Use `FLOAT64` if there is a float among numeric arguments. Refuse other mixes, or keep the values as they are and compare them as numbers. Test the table above without casts.
- **At HEAD:** fixed for integers with floats by `de6a7e8` (`crates/fdb-query/src/sql/binder/hir.rs:608`). Open for `UINT64` with other integers: over `UINT64` values 9 and 10, `MAX(GREATEST(x, 5))` returns text `'9'`, and `ARG_MAX(id, COALESCE(x, 0))` the row with 9.

### F-004: `TRUNCATE a, b` can fail after `a` has been emptied

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Atomicity
- **Slice / Req:** `sub:session-dml` / SES-4
- **Location:** `src/db/catalog.rs:815-869`
- **Issue:** Tables without views are truncated one after the other, each on its own. Watched tables follow in one transaction. If a later step fails, the earlier tables stay empty although the statement returns an error. This happens if another transaction starts in between, or if the watched part hits a limit or a write conflict.
- **Evidence:** `w` is captured by the change log and `max_txn_delta_rows` is 2, both tables have 3 rows. `TRUNCATE a, w` returns an error; then `a` has 0 rows and `w` has 3. The random test hit the other case too: `TRUNCATE t, o` was refused because of active transactions, and 37,485 committed rows of `t` were gone.
- **Fix and test:** Put all plain tables in one log record under one lock, and run the watched transaction first, since only it can still fail. At least document it. Test both cases.
- **At HEAD:** open, `src/db/catalog.rs:1187`, same result.

### F-005: A spilled `FULL JOIN` on a key without a fixed type is quadratic

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance
- **Slice / Req:** `sub:query` / QRY-2
- **Location:** `src/exec/pipeline/join/build.rs:278-292`, `src/exec/pipeline/join/repartition.rs:408`
- **Issue:** If the types of the join keys aren't known to fit, for example `a.k = COALESCE(b.u, 0)` with `BIGINT` and `UINT64`, or a key with a parameter, a `FULL JOIN` doesn't partition the right side. Once it is larger than memory, every left row reads the whole right side from disk again, block by block.
- **Evidence:** Both tables have the same number of rows, the right one with 200-byte strings; limit 1 MiB, 2 threads:

  | Rows per side | `LEFT JOIN`, same key | `FULL JOIN`, plain key | `FULL JOIN`, `COALESCE` key |
  | --- | --- | --- | --- |
  | 2,000 | 0.02 s | 0.02 s | 1.1 s |
  | 4,000 | 0.03 s | 0.02 s | 4.0 s |
  | 8,000 | 0.02 s | 0.02 s | 13.7 s |
  | 16,000 | – | – | more than 40 s (stopped) |

- **Fix and test:** Partition as the other joins do, and use the slow path only when different types really appear. At least read each right block once for a whole batch of left rows. Test that the time grows with the number of rows.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/join/build.rs:282`. 1.2, 4.3 and 16.3 s.

### F-006: `ROUND`, `CEIL`, `TRUNC` and `MOD` return `-0.0`, which doesn't equal 0

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results
- **Slice / Req:** `sub:query` / FN-1
- **Location:** `src/sql/expr.rs:1066-1067`, `:1107-1147`, `:1218`; `src/exec/vec_expr/scalar.rs:1333`, `:1475`, `:1667`
- **Issue:** In fdb `-0.0 = 0` is false, which is documented. Until now `-0.0` was rare. These functions produce it from ordinary numbers, so a filter on a rounded value misses rows and a group appears twice. `SIGN` already avoids it.
- **Evidence:** With -0.4, 0.4 and -4.0 in `x`: `WHERE ROUND(x) = 0` finds 1 row instead of 2, `WHERE MOD(x, 2) = 0` finds 0 instead of 1, and `GROUP BY ROUND(x)` over the first two returns two groups for zero.
- **Fix and test:** Add `+ 0.0` to the results in both evaluators. Test the three queries.
- **At HEAD:** open, `crates/fdb-query/src/sql/expr.rs:1500`, `:1548`, `:1659`.

### F-007: `UPDATE ... FROM` stores a float parameter without its decimals

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong data stored
- **Slice / Req:** `sub:session-dml` / SES-5
- **Location:** `src/sql/binder/dml.rs:525-531`, with the type rule in `src/sql/types.rs:42`
- **Issue:** The new values pass through the query pipeline as columns with a type. For an integer column combined with a parameter, that type is the integer one, whatever the parameter holds and whatever the target column is. The value is cut before it is stored. A plain `UPDATE` calculates row by row and is right.
- **Evidence:** `$1 = 1.5`, `t.i = 1`, and `f` is a `DOUBLE` column. `UPDATE t SET f = t.i + $1 FROM s WHERE t.id = s.id` stores 2.0. `UPDATE t SET f = i + $1 WHERE id = 1` stores 2.5.
- **Fix and test:** Give the column the type of the target column if the expression contains a parameter. Test both forms with the same parameters.
- **At HEAD:** no wrong value any more, but the statement fails: "got 2.5 in an expression of type INT64; add an explicit CAST". The plain `UPDATE` still works. `src/sql/statement/dml.rs:566-569`.

### F-008: `CREATE TABLE ... AS`, `UPDATE ... FROM` and `DELETE ... USING` ignore the memory limit

- **Severity:** Medium
- **Confidence:** High for `CREATE TABLE ... AS` (measured), Medium for the other two (read)
- **Category:** Resources
- **Slice / Req:** `sub:session-dml` / SES-1, SES-3
- **Location:** `src/exec/pipeline/spool.rs:1141-1170` (`RowResultSink`), `src/sql/executor.rs:575-601`
- **Issue:** The rows of the query are collected in plain vectors that no limit counts, and `CREATE TABLE ... AS` makes a second, converted copy. The plan asked for batches under the memory manager. `INSERT ... SELECT` already worked this way. But this commit adds `statement_memory_limit_bytes`, and users will expect it to hold for these statements.
- **Evidence:** With `statement_memory_limit_bytes` at 4 MB, `CREATE TABLE c AS SELECT * FROM a` over 200,000 rows (42 MB) succeeds, and the largest memory use of the process rises from 59 to 110 MB.
- **Fix and test:** Charge the rows to the limit, or write them in batches. Test that the statement stays near its limit or fails with the memory error.
- **At HEAD:** open, 65 to 120 MB.

### F-009: `TRUNC(x, n)` and `LOG(b, x)` are slightly off for simple numbers

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Precision
- **Slice / Req:** `sub:query` / FN-1
- **Location:** `src/sql/expr.rs:1120-1123`, `:989`
- **Issue and evidence:** `TRUNC(2.3, 2)` is 2.29 and `TRUNC(0.29, 2)` is 0.28, because `2.3 * 100` is slightly less than 230. `LOG(10, 1000)` is 2.9999999999999996 while `LOG(1000)` is 3, so `FLOOR(LOG(10, 1000))` is 2. The test for `LOG(b, x)` rounds the result first.
- **Fix and test:** Return `x` if it already has at most `n` decimals. Use `log10` and `log2` for bases 10 and 2.
- **At HEAD:** open, `crates/fdb-query/src/sql/expr.rs:1548`, `:1430`, same results.

### F-010: `DELETE ... USING ... RETURNING` returns different rows from run to run

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Determinism
- **Slice / Req:** `sub:session-dml` / SES-5
- **Location:** `src/sql/planner.rs:2545`, `:2614`
- **Issue:** Other writes set `serial` on their plan so that the order of `RETURNING` is fixed. These two don't. If a deleted row has several matches, the source columns come from whichever worker was first. The deleted rows themselves are always right.
- **Evidence:** 5,000 rows with 4 matches each, 4 threads: 30 runs on the same data returned 13 different sets of rows.
- **Fix and test:** Set `serial`, or sort by row ID and source order before removing duplicates.
- **At HEAD:** open, `src/sql/statement_plan.rs:1373`, `:1437`; 12 different sets in 30 runs.

### F-011: The docs say that subqueries in `FILTER` are refused, but they run

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Documentation
- **Slice / Req:** `sub:query` / AGG-1
- **Location:** `docs/SQL.md:595`; `src/sql/binder/aggregate.rs:917`, `src/sql/binder/query.rs:21-25`
- **Issue and evidence:** `COUNT(*) FILTER (WHERE id IN (SELECT id FROM q))` returns 1, which is right. No test covers it.
- **Fix and test:** Correct the docs and add a test.
- **At HEAD:** open, `docs/SQL.md:1003`.

### F-012: Some tests don't reach the code they are named after

- **Severity:** Low
- **Confidence:** High (spill files counted, rest read)
- **Category:** Tests
- **Slice / Req:** both / gates
- **Location:** `tests/sql_optimizer_tests.rs:3654-3735`, `tests/sql_query_tests.rs:1517`, `tests/recovery_tests.rs:2352`, `src/exec/pipeline/join/tests.rs:1366`
- **Issue and evidence:**
  - Of the four "spilled" `FULL JOIN` queries, the one with an empty left side and the nested loop write no spill file at the limit of the test. Nothing checks for it. The case called "mixed numeric families" has types that fit, so the fallback of F-005 never runs.
  - The `TRUNCATE` test with views and the change log never reads the change log.
  - The durability test for `TRUNCATE` closes the database normally. None simulates a crash, for `CREATE TABLE ... AS` neither.
  - No test runs `TRUNCATE` next to other sessions or with a table that fails.
- **Fix and test:** Assert the spill counters, select the wide column, and add the cases from section 6.
- **At HEAD:** the join tests are unchanged.

### F-013: Smaller problems

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Various
- **Slice / Req:** `sub:session-dml` / SES-1, SES-3, SES-4

| Problem | Location | At HEAD |
| --- | --- | --- |
| A statement gets two memory managers, each with the full `statement_memory_limit_bytes`, so it can use twice the limit. The limit of the database still holds. | `src/sql/mod.rs:229`, `:266`; `src/sql/executor.rs:1224`, `:1404` | open |
| A crash in `TRUNCATE` after the new root pages are allocated and before its log record loses those pages. | `src/db/catalog.rs:896-969` | same order; recovery not checked |
| Two sessions run `CREATE TABLE IF NOT EXISTS c AS ...` at the same time: the slower one runs its whole query and then fails with "already exists". | `src/sql/executor.rs:553`, `:603` | open |
| `docs/RUST_API.md:154` gives the argument of `truncate_tables` as `&[&str]`; it is `&[String]`. | `docs/RUST_API.md:154` | open, line 180 |

## 5. Prioritized remediation plan

**Tier 1: wrong or lost data**

1. F-002: make `CREATE TABLE ... AS` one transaction (open at HEAD)
2. F-003: give `UINT64` mixed with other integers a type, or compare the values as numbers (rest fixed at HEAD)
3. F-001: fixed at HEAD; add the concurrent test

**Tier 2: correctness in special cases, cost and limits**

4. F-004: truncate several tables together or not at all (open)
5. F-006: no `-0.0` from `ROUND`, `CEIL`, `TRUNC` and `MOD` (open)
6. F-005: partition the spilled `FULL JOIN` (open)
7. F-008: count collected rows against the memory limit (open)
8. F-007: accept a float parameter in `UPDATE ... FROM`, as in the plain `UPDATE` (an error at HEAD)
9. F-009 to F-013 (open)

## 6. Adversarial tests to add

1. Three sessions insert while another truncates a table with a view and with the change log. Rows committed before the start must be gone from the table, the view and the log.
2. Copy the directory at random moments during `CREATE TABLE ... AS`. In the copy, the table must be missing or complete.
3. `TRUNCATE` with one plain and one watched table, where the watched one fails: nothing may change.
4. `GREATEST`, `LEAST`, `COALESCE` and `CASE` over every pair of number types, each inside `+`, `SUM`, `MAX`, `ORDER BY` and as the key of `ARG_MAX`, compared with the same query on `DOUBLE` columns.
5. `UPDATE ... FROM` and the plain `UPDATE` with the same parameters of each type must store the same value.
6. A spilled `FULL JOIN` on `COALESCE(u64, 0)` with 2,000 and 8,000 rows: the time must grow about 4 times, not 16.
7. `ROUND`, `CEIL`, `TRUNC` and `MOD` of small negative numbers, compared with 0 and used in `GROUP BY`.

## 7. Validation results

| Check | Result |
| --- | --- |
| Targeted tests (`graph_sql_tests`, `sql_query_tests`, `sql_optimizer_tests`, `recovery_tests`, `sql_transaction_tests`, and the unit tests of `exec::pipeline::agg`, `exec::pipeline::join`, `exec::vec_expr`, `sql`, `db::tests`) | 395 passed, 0 failed |
| 3,500 join queries, each at 2 memory limits, against SQLite | 6,981 equal, 19 stopped by the memory limit, 0 different |
| 3,000 queries with `FILTER` and `ARG_MIN` / `ARG_MAX`, each at 2 limits | 6,000 equal |
| 780 queries on wide rows at limits from 128 KiB to 256 MiB, mostly `FULL` and `RIGHT JOIN` | 1,798 equal, 22 stopped by the memory limit, 0 different |
| 500 queries with math functions | same values everywhere; 72 with text instead of a number (F-003) |
| 20 sequences of writes with indexes, views, reopened databases and copies | 11,309 checks, 0 wrong |
| Session settings in 3 sessions against a model | 9,989 checks, 0 wrong |
| `TRUNCATE` of a table without views next to 3 writers and 2 readers | 85 truncates, 31 copies of the running database opened, 0 problems |

**Not verified:**

- The full test suite was not run, at the user's request.
- The change log output of a `TRUNCATE` was not read back.
- `FULL JOIN` on keys with parameters was not compared with SQLite when it spills; only `COALESCE` keys were.
- The findings in F-013 come from reading.
