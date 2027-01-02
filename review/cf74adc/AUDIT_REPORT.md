# Audit report: `cf74adc`

**graph G5 implementation part 2**

- **Target:** `cf74adccb2737dc82c86625b881a800fa49a4d7e` (2026-12-21 20:32:17 +0200), range `cf74adc^..cf74adc`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, Phase G5: mainly G5.4 (`ENG-6`, statistics for columns and recursions) and G5.5 (`ENG-10`, `EXPLAIN ANALYZE`, progress, `graph-bench`), and the refined rule of `ENG-4`. The author's results and deviations are in `plans/graph/graph_G5_results.md`
- **Method:** Two reviewers read one half of the commit each. The auditor built this commit and the one before it, ran targeted tests, and checked the reviewers' findings by running them at this commit and at HEAD. Estimates and join times were also compared with the previous commit. Generated recursive queries were compared with a simple loop in SQLite
- **Line numbers:** those of `cf74adc`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec` and `src/sql` are mostly in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

Results are correct: 3,565 generated recursive queries and 199 generated joins gave no wrong rows. `EXPLAIN ANALYZE` reports the right rounds and row counts for recursions, and refuses statements that change data. Progress can be read from another thread while a recursion runs.

The problem is the new column statistics. They are often much better than the old guesses: 100 groups are estimated as 100 instead of 75,067. But they have two serious side effects. Both are fixed at HEAD:

- **Planning reads long values (F-001).** Planning a query on a table with long texts reads all the texts in the sample into memory. With 200 texts of 500 kB, a plan takes 327 ms instead of 0.2 ms and about 200 MB more memory, whatever the memory limit is.
- **Joins got slower on average (F-002).** Over 199 generated joins, the time rose by 22% on average. 34 joins take at least twice as long, 8 at most half as long. One join takes 151 ms or 5 ms, depending on the order in which its two conditions are written.

These points are still open at HEAD: `EXPLAIN ANALYZE` through a stream doesn't see the rows of the open transaction (F-003). Two estimates can be far off, for columns with few values that have an index (F-007) and for join columns with many NULLs (F-008). Most of the small findings are open too.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 2 | 6 | 8 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:stats-opt` | `src/sql/opt/{stats,join_order,access_path,rewrite}.rs`, `src/btree/mod.rs`, `src/db/mod.rs`, `src/sql/temp_store.rs`, `src/sql/ir/**`, `src/sql/binder/query.rs`, `src/dbsp/circuit/lower.rs`, `tests/sql_optimizer_tests.rs`, `docs/SQL_INTERNALS.md` | ENG-6 |
| `sub:observability` | `src/exec/{telemetry,mod}.rs`, `src/exec/pipeline/{plan,recursive}.rs`, `src/exec/spill/memory.rs`, `src/sql/{executor,planner}.rs`, `src/sql/binder/{mod,preprocess,hir}.rs`, `src/lib.rs`, `src/bin/graph-bench.rs`, the other tests and documents | ENG-10, ENG-4 |
| Auditor | the seams: plans and times before and after, measured rows against real rows, sessions that share a database | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| ENG-6a | Number of distinct values, most frequent value and share of NULLs, from up to 8 leaves and from indexes | `sub:stats-opt` | Partial | all are calculated; the share of NULLs isn't used for joins | F-001, F-006, F-007, F-008 |
| ENG-6b | Cache: planning again costs nothing | `sub:stats-opt` | Partial | 0.2 ms for the second plan. Old values can stay, and temporary tables share entries | F-004, F-005 |
| ENG-6c | Estimate for recursive `UNION` (depth 8) and for `USING KEY` | `sub:stats-opt` | Implemented | limited by the distinct values of the source columns. One exception | F-011 |
| ENG-6d | Use the most frequent value in join estimates | `sub:stats-opt` | Partial | only for the first pair of keys, and only if both sides come from the same column | F-002 |
| ENG-4 | Rule for probing an index or building a hash table | `sub:observability` | Partial | uses expected rows instead of the frontier's size. This is declared, and better for simple steps. Uses the average, not the most frequent value (declared) | F-010 |
| ENG-10a | `EXPLAIN ANALYZE` for queries, "where safe" for changes, never for DDL | `sub:observability` | Partial | changes are always refused. The results file says so, but doesn't list it as a deviation | F-003 |
| ENG-10b | Rows, time, memory and spilled bytes per operator | `sub:observability` | Partial | per pipeline (declared) | F-013 |
| ENG-10c | Rounds, frontier sizes, histogram, builds, reason for the end | `sub:observability` | Partial | 2,765 recursive queries checked with their row counts and rounds. The reasons "row limit" and "round limit" are missing | F-012 |
| ENG-10d | Progress for the caller | `sub:observability` | Implemented | 76 growing values seen from another thread during 3,001 rounds | F-014 |
| ENG-10e | No cost when it is off | `sub:observability` | Unverified | one more atomic operation for each memory reservation, in every query (`src/exec/spill/memory.rs:94`); not measured | – |
| ENG-10f | `graph-bench` with a check of memory and disk, and cleanup | `sub:observability` | Partial | works with the default graph | F-009, F-015 |

## 4. Canonical findings

### F-001: Planning a query reads all long values of the sample into memory

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Performance, memory; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6a
- **Location:** `src/btree/mod.rs:508-534` (`read_row` with all columns), `src/sql/opt/stats.rs:60-112`
- **Issue:** The sample reads all columns of all rows on up to 8 leaves, and follows long values to their overflow pages. Everything is kept in memory, and each distinct value is copied once more. Nothing of this is counted against the memory limit, and it can't be cancelled. By reading, the table's structure lock and the checkpoint lock are held all the time, so splits and checkpoints wait. It also happens for `UPDATE` and `DELETE`, which don't need the values. On a small table, each `INSERT` makes the next plan read everything again.
- **Evidence:** 200 rows with texts of 500 kB, memory limit 64 MB:

  | Step | Before | `cf74adc` | HEAD |
  | --- | --- | --- | --- |
  | `EXPLAIN SELECT id FROM docs` | 0.2 ms, 3 pages | 327 ms, 3,206 pages | 0.2 ms, 2 pages |
  | the same again | 0.0 ms | 0.2 ms | 0.1 ms |
  | after an `INSERT` of one short row | 0.1 ms, 3 pages | 266 ms, 3,206 pages | 0.1 ms, 1 page |
  | `DELETE ... WHERE id = 1000` after an `INSERT` | 0.0 ms | 264 ms | 0.1 ms |
  | Highest memory of the process | 58 MB | 252 MB | 70 MB |

  A small table with 21 number columns shows the same effect on a small scale: a read by key after each `INSERT` takes 0.175 ms instead of 0.111 ms.
- **Fix and test:** Don't follow overflow values in the sample. Read only the columns that the plan needs, and only for plans that use them. Test: count the pages read by `EXPLAIN` on a table with long values.
- **At HEAD:** fixed.

### F-002: The estimated size of a join depends on the order of its conditions and tables

- **Severity:** High
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6d
- **Location:** `src/sql/opt/stats.rs:629-634,1190-1204`, `src/sql/opt/join_order.rs:450-454` and the cost formula below it
- **Issue:** There are three causes:
  1. With several join conditions, only the first one's number of distinct values is used. The others just halve the result.
  2. The statistics of the two sides aren't matched to the sides of the join, so each number can be limited by the wrong side's row count. By reading; no slow query was found for this alone.
  3. The same set of tables gets a different estimated size in each join order. The cost formula includes this size, also for the last join. So the optimizer prefers the order with the lowest guess, not the one with the least work.
- **Evidence:** Two conditions, 500 rows per table, true result 500 rows:

  | Join | Before | `cf74adc` | HEAD |
  | --- | --- | --- | --- |
  | `ON a.tenant = b.tenant AND a.oid = b.oid` | 1,182 | 62,500 | 500 |
  | `ON a.oid = b.oid AND a.tenant = b.tenant` | 1,182 | 250 | 500 |

  With 20,000 rows per table and a third table, the first spelling takes 151 ms and the second 4.8 ms. Before, both took 4.9 ms, and at HEAD both take about 5 ms.

  199 generated joins over tables with uneven values, 4 threads, best of 2 runs. All three versions return the same results:

  | | Before | `cf74adc` | HEAD |
  | --- | --- | --- | --- |
  | Average time compared with before (geometric mean) | 1 | 1.22 | 0.30 |
  | At least twice as slow as before (and over 2 ms) | – | 34 | 1 |
  | At least twice as fast as before (if that took over 2 ms) | – | 8 | 64 |
  | Worst three | 2.2, 1.7, 9.2 ms | 164, 61, 144 ms | 1.0, 0.6, 1.2 ms |

  The third of these shows cause 3. The new plan joins 56,475 rows first and keeps them for the next join. The old plan starts with 4,210 rows. By the cost formula, the new plan costs 450,904. The old plan would cost 82,165 plus the size of the result. The new plan estimates this result as 264,209 rows, and with that the old plan would have won. So the same result must have been estimated as more than 368,739 rows in the old order.
- **Fix and test:** Combine the distinct values of all conditions, limited by the table's rows. Match the statistics to the sides. Estimate the size of a set of tables once, for all join orders. Test: the same join with swapped conditions and tables gives the same estimate.
- **At HEAD:** fixed, by the measurements above.

### F-003: `EXPLAIN ANALYZE` through a stream ignores the open transaction

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong output; new in this commit
- **Slice / Req:** `sub:observability` / ENG-10a
- **Location:** `src/sql/executor.rs:1653-1673` (`let mut no_txn = None`), `1713-1724`
- **Issue:** For streams, `EXPLAIN ANALYZE` is handled like `SHOW TABLES`, without a transaction. It runs the query on a new snapshot, without the session's own changes. `docs/SQL.md:825` promises that it "runs the query in the current transaction". It also ignores the caller's token: a cancelled token doesn't stop it, it reports no progress, and its statistics are thrown away.
- **Evidence:** After `BEGIN` and an `INSERT` of 3 rows, `EXPLAIN ANALYZE SELECT a FROM t` shows `actual rows=3` with `execute` and `actual rows=0` as a stream. The same `SELECT` as a stream returns 3 rows. With a token that was cancelled before the start, a recursion of 9,000 rounds runs to the end (48.6 ms). Without `EXPLAIN ANALYZE` it stops after 0.7 ms.
- **Fix and test:** Give `EXPLAIN ANALYZE` its own branch that uses the open transaction, the token and the statistics. Test both cases above.
- **At HEAD:** the transaction and the progress are still open. Cancelling works.

### F-004: Statistics stay after the data was replaced

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6b
- **Location:** `src/sql/opt/stats.rs:160-164`, `src/db/mod.rs:878-921`, `src/db/catalog.rs:933`
- **Issue:** The cache notices only a new schema version, a split or merge of pages, or a different row count. An `UPDATE` that fits on the page changes none of these. `TRUNCATE` starts the counter at 0 again, so a new load with the same number of rows finds the old entry. By reading, `CREATE INDEX` and `DROP INDEX` aren't noticed either, although an index can supply the statistics.
- **Evidence:** 100 rows with the same value are estimated as 1 group, which is right. After `UPDATE t SET k = id` there are 100 groups, and the estimate is still 1. The same happens after `TRUNCATE` and a new load.
- **Fix and test:** Count the changed rows per table, and never start this counter again. Test both cases.
- **At HEAD:** fixed. After an `UPDATE`, the new values are used within about 10 seconds.

### F-005: Temporary tables of different sessions share their statistics

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6b
- **Location:** `src/db/mod.rs:261-263` (the comment), `src/sql/temp_store.rs:23-35`
- **Issue:** The cache belongs to the database, and its comment says that the IDs of temporary tables are never reused. But each session counts from the same start. So the first temporary table of every session has the same ID.
- **Evidence:** Two sessions create a temporary table with 100 rows. In the first, all rows have the same value. In the second, all values differ. The second session's estimate is 1 group instead of 100. By reading, with different row counts the sessions replace each other's entry, and each plan takes a new sample.
- **Fix and test:** Keep the statistics of temporary tables in the session. Test with two sessions.
- **At HEAD:** fixed.

### F-006: Far too few distinct values when equal values lie together

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6a
- **Location:** `src/sql/opt/stats.rs:93-102`
- **Issue:** The formula assumes random rows, but the sample consists of whole leaves. If each value fills a few neighbouring rows, like the lines of an order, every value is seen several times. The formula takes this as a sign that there are no other values.
- **Evidence:** 200,000 rows with 10 rows per value, so 20,000 distinct values. Estimate: 530. Before: 37,534. At HEAD: 18,767.
- **Fix and test:** Scale up the values that were seen on only one leaf. Test with this table.
- **At HEAD:** fixed.

### F-007: An index can make the estimate for its column worse

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6a
- **Location:** `src/sql/opt/stats.rs:168-181`, `src/index/mod.rs:593`
- **Issue:** The estimate from an index counts how often the value changes on a few index leaves. When one value fills many leaves, it hardly changes there. The result replaces the one from the sample, even when the sample has seen more values. If several indexes start with the same column, the last one is used.
- **Evidence:** 400,000 rows with 100 distinct values. Without an index the estimate is 100, which is right. With an index on the column it is 56.5. By reading, the error grows with the table, down to the number of leaves in the sample (8).
- **Fix and test:** Never use fewer values than the sample has seen. Test with this table, with and without an index.
- **At HEAD:** open, with the same number.

### F-008: NULLs count as matches in join estimates

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:stats-opt` / ENG-6a
- **Location:** `src/sql/opt/stats.rs:43,1190-1204`
- **Issue:** NULL never equals anything in a join. The share of NULLs is known but isn't used for the size of a join. The fewer distinct values there are besides NULL, the larger the error.
- **Evidence:** Two tables with 500 rows each, of which 490 are NULL. The join returns 10 rows. Estimate: 25,000. Before: 2,364.
- **Fix and test:** Multiply each side by its share of values that aren't NULL, except for `IS NOT DISTINCT FROM`. Test with these tables.
- **At HEAD:** open, with the same number.

### F-009: `graph-bench --topology path` fails with larger graphs

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Benchmark tool
- **Slice / Req:** `sub:observability` / ENG-10f
- **Location:** `src/bin/graph-bench.rs:315-328`
- **Issue:** A path needs as many rounds as it has vertices, but the limit stays at the default of 10,000 rounds. From scale 14 on, the first query always fails.
- **Evidence:** `--topology path --scale 14 --queries w1` ends with "exceeded max_recursion_rounds limit of 10000".
- **Fix and test:** Set the limit above the number of vertices when the database is opened.
- **At HEAD:** open, by reading.

### F-010: Steps that probe the same table twice use the index for too long

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Performance
- **Slice / Req:** `sub:observability` / ENG-4
- **Location:** `src/sql/planner.rs:2652-2666`, `src/exec/pipeline/recursive.rs:479-510`
- **Issue:** The rule keeps one entry per table. When a step follows two edges, only the rows of the first lookup count. The second lookup fetches many more.
- **Evidence:** 4,096 vertices with 16 edges each, two edges per step, 200 start vertices. With the default threshold, the first round uses the index: 190 ms. Always using a hash table: 116 ms. At HEAD: 116 ms and 35 ms.
- **Fix and test:** Keep one entry per lookup, and multiply the matches along the chain.
- **At HEAD:** open, and the difference is larger.

### F-011: A recursive member that only passes rows on is estimated as one row

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Performance
- **Slice / Req:** `sub:stats-opt` / ENG-6c
- **Location:** `src/sql/opt/stats.rs:1060-1066`
- **Issue:** The limit for a recursion comes from the distinct values of its source columns. Columns that come from the recursion itself are left out. If a member has no other source, the limit is 0.
- **Evidence:** `a` walks a ring of 200 vertices, and `b(v) AS (SELECT v FROM a)` belongs to the same group. The estimate for `b` is 1 row, the truth is 200. Before: 100.
- **Fix and test:** Pass the limits on between the members until they stay the same, or use no limit when the source is unknown.
- **At HEAD:** open.

### F-012: No statistics when a recursion hits a limit

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Missing requirement
- **Slice / Req:** `sub:observability` / ENG-10c
- **Location:** `src/exec/pipeline/recursive.rs:282,713`, `src/sql/executor.rs:434,1743`
- **Issue:** The plan wants to see that a row limit or round limit ended a recursion. But then there is only the error. `EXPLAIN ANALYZE` prints nothing, and `last_exec_stats()` is all zeros after any error. This is the case where the numbers would help most. The progress of a stream's token is still available.
- **Evidence:** With `max_recursion_rounds = 5`, `EXPLAIN ANALYZE` returns only the error. After a recursion of 20 rounds that ends with a division by zero, `recursive_rounds` is 0.
- **Fix and test:** Store the statistics after errors too, and add the last frontier sizes to the error.
- **At HEAD:** open.

### F-013: `actual rows` is wrong for `USING KEY` and `EXCEPT`

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Wrong output
- **Slice / Req:** `sub:observability` / ENG-10b
- **Location:** `src/exec/pipeline/plan.rs:2146-2148,2297`
- **Issue:** For `USING KEY`, a key that is updated several times counts each time. For `EXCEPT`, the rows of the right side have a negative weight and count as 0.
- **Evidence:** Shortest paths to 3 vertices: the recursion shows 4 rows, and the next pipeline, which reads them, shows 3. For `EXCEPT` of 10 and 4 rows, the last pipeline before the result shows 10 rows, but reads 14.
- **Fix and test:** Show the rows that the recursion returns. Count the rows, not their weights.
- **At HEAD:** open.

### F-014: A reused token shows the progress of an earlier statement

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Wrong output
- **Slice / Req:** `sub:observability` / ENG-10d
- **Location:** `src/sql/executor.rs:1548`
- **Issue:** `docs/RUST_API.md` says that each stream resets the token's progress. Only normal queries do. By reading, two open streams with the same token also show each other's progress.
- **Evidence:** After a recursion of 9,000 rounds, `SELECT ... WHERE _row_id = 1`, `SHOW TABLES` and `EXPLAIN` with the same token still show "r, 9000 rounds". `SELECT 1` resets it.
- **Fix and test:** Reset the progress at the start of every stream.
- **At HEAD:** open.

### F-015: `graph-bench` with unusual arguments or Ctrl-C

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Benchmark tool
- **Slice / Req:** `sub:observability` / ENG-10f
- **Location:** `src/bin/graph-bench.rs:266-269,309-318,680,692`
- **Issue and evidence:**
  - **Overflow.** The check of memory and disk multiplies without a limit. `--scale 16 --edge-factor 4398046511104` passes it with "774 MiB", and the program then crashes on an allocation of 6.9 EB.
  - **Files left behind.** After Ctrl-C the database stays in the temporary folder (115 MB with `--scale 15`). By reading, the program also deletes a folder of the same name at the start without checking whose it is.
  - **Wrong run checked.** With `--theta 0` or `--theta 1`, results are stored twice. The check for "multi-source" then reads the run with one source: it reports 5 hash rounds, but the run with 64 sources has 6.
- **Fix and test:** Use `checked_mul`. Create a folder with a random name, and remove it on Ctrl-C. Store the results by position.
- **At HEAD:** open, by reading.

### F-016: Tests and comments that promise more than they check

- **Severity:** Low
- **Confidence:** High (by reading)
- **Category:** Tests, documentation
- **Slice / Req:** both / ENG-6, ENG-10
- **Location:** `tests/graph_sql_tests.rs:2489,2580,2618`, the `eng6_*` tests, `src/sql/opt/stats.rs:19`, `src/sql/opt/join_order.rs:233`
- **Issue:**
  - The SQL tests for statistics use at most 600 short rows, which probably fit on one leaf. So they don't test a real sample, estimates from an index, or the cache of a larger table. No test updates or truncates a table, or uses temporary tables.
  - The progress test passes even if the other thread sees nothing.
  - `EXPLAIN ANALYZE` is tested only with one worker, never in a transaction or as a stream.
  - "zero leaf I/O" in `stats.rs:19` is no longer true, and the comment at `join_order.rs:233` now belongs to the wrong item.
- **Fix and test:** Add the tests from section 6, and correct the comments.
- **At HEAD:** the progress test is unchanged. The rest was not checked.

## 5. Prioritized remediation

**Tier 1: must fix**

1. F-001: don't read long values while planning. *Fixed at HEAD.*
2. F-002: the same size for the same tables, whatever the order. *Fixed at HEAD.*

**Tier 2: follow-up**

1. F-003: `EXPLAIN ANALYZE` in the open transaction, also as a stream
2. F-007 and F-008: at least as many values as the sample has seen; leave out NULLs in joins
3. F-010: count all lookups of a step
4. F-012, F-013, F-014: numbers and progress of `EXPLAIN ANALYZE` and tokens
5. F-011: limits for members that only pass rows on
6. F-009, F-015: `graph-bench`
7. F-016: tests and comments

F-004, F-005 and F-006 are fixed at HEAD.

## 6. Adversarial tests

- **Same join, other spelling:** swap the conditions and the tables of generated joins. Each spelling must get the same estimate for the same tables.
- **Estimate against truth:** tables of 1 to 50 leaves with random numbers of distinct values, NULLs, neighbouring equal values, with and without an index. Report errors above 100 times.
- **Old statistics:** random `UPDATE`, `TRUNCATE`, rollback, `CREATE INDEX` and `DROP INDEX`. Compare the estimates with those after reopening the database.
- **Cost of planning:** count the pages that `EXPLAIN` reads, with long values, many columns and an `INSERT` before each plan.
- **`EXPLAIN ANALYZE` in both ways:** the same query with `execute` and as a stream, in a transaction with own changes and temporary tables. Both must show the same rows.

## 7. Validation results

The full test suite was not run, at the user's request.

| Check | Result |
| --- | --- |
| Targeted tests: `zz_recursion`, `graph_sql_tests`, `sql_optimizer_tests`, unit tests of `exec::pipeline::{recursive,join,plan}`, `sql::{opt,ir,session}` | 169 passed, 0 failed, 1 ignored |
| Generated recursive queries against SQLite at `cf74adc`: `CYCLE`, `UNION`, `UNION ALL`, views, large ones, with random thresholds and `EXPLAIN ANALYZE` | 3,565 compared: 3,481 equal, 84 stopped by small memory limits, 0 wrong |
| The same at HEAD | 859 compared, all equal |
| 199 generated joins: previous commit, `cf74adc` and HEAD | the same results in all three (one more was stopped after 4 seconds) |
| `EXPLAIN ANALYZE` by hand: 21 statements, changes, DDL, options, nested, limits, subqueries | as documented |
| Statistics after a statement, and progress from another thread | right, except F-012 and F-014 |
| `graph-bench` with 7 sets of arguments and one interrupted run | F-009, F-015 |

**Checked and not confirmed**

- Mixed progress values when one recursion follows another: none in 205 million polls over 200 runs. By reading, it is possible for a very short time.

**Not verified**

- The cost of the additional atomic operation in each memory reservation
- How long other sessions wait for the locks during a sample
- Whether views from the previous commit are rebuilt when they are opened, because recursive estimates changed
- Whether each operator reports all its spilled bytes
