# Audit report: `9af53f1`

**graph G7 implementation**

- **Target:** `9af53f1cf22f43f0974b93fa9199ddb1ad415ebd` (2026-12-22 01:20:36 +0200), range `9af53f1^..9af53f1`, without uncommitted changes
- **Plan / spec:** `plans/graph/graph_plan.md`, Phase G7: incremental views for the graph features (`DBSP-2` to `DBSP-7`), recursion and types (`REC-5`, `REC-8`, `REC-9`, `TYP-2`, `TYP-5`), and the remaining SQL forms (`AGG-5`, `QRY-3` to `QRY-7`, `SES-3`, `SES-7`). The author's results and deviations are in `plans/graph/graph_G7_results.md`
- **Method:** Two reviewers read one half of the commit each. The auditor built the commit, ran targeted tests, and checked the reviewers' findings by running them at this commit, at the follow-up `d5c07db` and at HEAD. Generated queries were compared with SQLite or a calculation in Python, and generated views with their own query
- **Line numbers:** those of `9af53f1`. "At HEAD" says whether a finding still applies at `33e4c11`. There, `src/exec`, `src/sql` and parts of `src/dbsp` are in `crates/fdb-query/src`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

This is a large phase, and its queries are right: about 8,000 generated queries, `MERGE` statements and correlated recursions returned exactly the expected results. Views also matched their queries in about 7,400 comparisons, for as long as the database could be opened.

But one problem is critical, and it is still open at HEAD:

- **Some views stop the whole database from opening (F-001).** `SELECT g, ARG_MIN(v, k), MIN(v) FROM t GROUP BY g` as a materialized view is accepted and works. After closing, `Database::open` fails for the entire database, not only for the view. Creating the view is enough; nothing warns. The order matters: `MIN(v), ARG_MIN(v, k)` works. No table data is lost, and section 4 describes the way out.

Other problems are smaller. Variance silently returns 0 for very large values (F-002). Some valid statements need far too much time or memory (F-003, F-004, F-005). Two valid forms are refused or never end (F-006, F-007).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 6 | 8 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:views-exec` | `src/dbsp/**`, `src/exec/**`, `src/sql/views.rs`, view tests, `docs/{DBSP_ZSETS,EXECUTION,STORAGE_FORMAT}.md` | DBSP-2 to DBSP-7, AGG-5, REC-9 and QRY-6 (execution), TYP-2 |
| `sub:sql` | `src/sql/binder/**`, `src/sql/ir/**`, `src/sql/opt/**`, `src/sql/{planner,executor,expr}.rs`, SQL tests, `docs/{SQL,SQL_INTERNALS}.md` | REC-5, REC-8, REC-9, TYP-5, QRY-3 to QRY-7, SES-3, SES-7 |
| Auditor | the seams: generated queries, `MERGE`, recursion and views, reopening and copying a running database, memory limits, time on larger tables | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| DBSP-2 | `FILTER`, `BOOL_*`, `BIT_*`, table functions in views | `sub:views-exec` | Implemented | generated views equal their queries | |
| DBSP-3 | `ARG_*`, `ARRAY_AGG` in views | `sub:views-exec` | Partial | values are right, but many combinations can't be reopened | F-001 |
| DBSP-4, DBSP-6 | Several recursive steps, `LEFT`, `[NOT] EXISTS`, non-linear and mutual recursion in views | `sub:views-exec` | Partial | 2,542 comparisons right. Non-linear steps store far too much | F-005 |
| DBSP-5 | `FULL JOIN`, `LATERAL` in views | `sub:views-exec` | Implemented | also with changes on both sides in one transaction | |
| DBSP-7 | `USING KEY` in views | `sub:views-exec` | Implemented | refused with a clear error, as planned | |
| REC-5 | `SEARCH`, `CYCLE` over several columns | `sub:sql` | Implemented | generated trees and graphs right | |
| REC-8 | Nested and correlated recursion | `sub:sql` | Implemented | equals one recursion per outer row, with NULLs and duplicates | |
| REC-9 | `LIMIT` ends a recursion early | both | Partial | works for the simple form | F-007 |
| TYP-2 | `array_sort`, `array_distinct` | `sub:views-exec` | Implemented | read; also used in generated views | |
| TYP-5 | Rows in comparisons | `sub:sql` | Partial | results right. No row values (declared) | F-003, F-015 |
| AGG-5 | Variance, standard deviation, `MODE` | `sub:views-exec` | Partial | right for ordinary values | F-002, F-011 |
| QRY-3 | `DISTINCT ON` | `sub:sql` | Partial | right in queries | F-006, F-008 |
| QRY-4 | `USING`, `NATURAL` | `sub:sql` | Implemented | generated joins right | |
| QRY-5 | `ANY` / `ALL` with a subquery | `sub:sql` | Partial | results right, including NULLs | F-004 |
| QRY-6 | More windows, `INTERSECT ALL`, `EXCEPT ALL` | both | Partial | results right | F-010, F-012 |
| QRY-7 | `[NOT] MATERIALIZED` | `sub:sql` | Implemented | results right | F-009 |
| SES-3 | `SELECT INTO` | `sub:sql` | Implemented | read, author's tests | |
| SES-7 | `MERGE` | `sub:sql` | Implemented | 3,037 comparisons right, and 720 with views. No subqueries in conditions (declared) | F-012, F-013 |

## 4. Canonical findings

### F-001: Some views stop the whole database from opening

- **Severity:** Critical
- **Confidence:** High (reproduced at this commit, at `d5c07db` and at HEAD)
- **Category:** Availability; new in this commit
- **Slice / Req:** `sub:views-exec` / DBSP-3
- **Location:** `src/dbsp/ops/agg.rs:1110-1152` (order of the stored parts), `src/dbsp/ops/agg.rs:812-818`, `src/dbsp/checkpoint.rs:173-175` (check when reading)
- **Issue:** A view's checkpoint lists the parts of its state, and reading requires them in ascending order. Since this commit, `ARG_MIN`, `ARG_MAX` and `ARRAY_AGG` have part numbers higher than those of `MIN`, `MAX` and `DISTINCT`, but the list is still written in the order of the aggregates. Writing doesn't check the order. Reading then reports a corrupt checkpoint, and `Database::open` passes this error on.
- **Evidence:** A table with two rows, one view with `GROUP BY g`, then close and open:

  | Aggregates in the view | Opens again |
  | --- | --- |
  | `MIN(v), ARG_MIN(v, k)` | yes |
  | `ARG_MIN(v, k), MIN(v)` | **no** |
  | `ARRAY_AGG(v ORDER BY k), MAX(v)` | **no** |
  | `ARRAY_AGG(v ORDER BY k), ARG_MAX(v, k)` | **no** |
  | `ARG_MAX(v, k), ARRAY_AGG(v ORDER BY k)` | yes |
  | `ARG_MIN(v, k), COUNT(DISTINCT v)`, in either order | **no** |
  | `ARRAY_AGG(v ORDER BY k), SUM(DISTINCT v)` | **no** |

  Error: `corrupt checkpoint of materialized view 'm' ... slot operator 1 Extremum of aggregate 1 is duplicated or out of order`. `CREATE MATERIALIZED VIEW` writes the first checkpoint itself, so no further change is needed. In the generated view runs, 5 of 44 databases could no longer be opened for this reason.

  **The way out for an affected database** (tested): move `views/v_<id>/manifest.current` away. The database then opens and rebuilds the view. The view must be dropped immediately, because the next checkpoint has the same fault and the next open fails again. The tables are intact.
- **Fix and test:** Sort the parts by number in `slots` and `slots_mut`, as the recursion operator already does, and check the order when writing. For existing databases, accept any order without duplicates when reading. Test: views with 2 to 5 random aggregates in random order, closed and opened again after creation and after changes.
- **At HEAD:** open, with the same results. `d5c07db` adds `STRING_AGG` with an even higher number, so more combinations fail. In newly generated views with these aggregates, 10 of 24 databases could not be opened again at HEAD.

### F-002: Variance and standard deviation return 0 for very large values

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Wrong results; new in this commit
- **Slice / Req:** `sub:views-exec` / AGG-5
- **Location:** `src/exec/pipeline/agg/stat.rs:59-86`
- **Issue:** The code checks for an overflow of the sum of squares, but not in the last step. There, an intermediate result can become infinite or undefined, and `total.max(0.0)` turns that into 0.
- **Evidence:** `VAR_POP`, `VAR_SAMP` and `STDDEV_POP` of 1.2e154 and 1.0e154 are all 0. Right would be about 1e306, 2e306 and 1e153. The same happens for 0.9e154 and 0.8e154. At values ten times smaller the result is right, and at ten times larger there is a proper "out of range" error.
- **Fix and test:** Scale the values in the last step, or raise the existing error if the intermediate result isn't finite. Compare with exact fractions for values from 1e-160 to 1e154.
- **At HEAD:** open. `d5c07db` brings the same calculation into views.

### F-003: Nested row comparisons take exponential time and memory

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Performance, availability; new in this commit
- **Slice / Req:** `sub:sql` / TYP-5
- **Location:** `src/sql/binder/row.rs:60-103`; `src/sql/binder/expr.rs`, start of `bind_hir_expr_node`
- **Issue:** `(a, b) < (c, d)` is rewritten to `a < c OR (a = c AND b < d)`, which contains every field except the last one twice. If the field is itself such a comparison, the size doubles with every level. The limit for the complexity of an expression is only checked on the original text.
- **Evidence:** `CASE WHEN (<inner>, 1) < (5, 1) THEN 1 ELSE 0 END`, nested:

  | Levels | Time | Memory (limit 256 MB) |
  | --- | --- | --- |
  | 14 | 0.4 s | 83 MB |
  | 16 | 1.4 s | 237 MB |
  | 18 | 4.5 s | **852 MB** |
  | 20 | more than 9 s | – |

  This happens while the statement is being prepared, before the memory limit applies. Anyone who can send SQL can therefore use up the server's memory with a short statement.
- **Fix and test:** Count the rewritten expression against the complexity limit, or evaluate each field only once. Test 10 to 40 levels for `<`, `BETWEEN` and `IN`.
- **At HEAD:** open (18 levels: 3.0 s, 855 MB).

### F-004: `ANY` and `ALL` with a correlated subquery first build all pairs

- **Severity:** Medium
- **Confidence:** High (reproduced, plan checked)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:sql` / QRY-5
- **Location:** lowering of quantified subqueries in `src/sql/ir/lower.rs` and `src/sql/opt/decorrelate.rs`
- **Issue:** `v >= ALL (SELECT v FROM s WHERE s.k = t.k)` joins every distinct outer row with all matching rows, stores this result and only then decides. `NOT EXISTS` with the same meaning decides at the first match.
- **Evidence:** Two tables with 100,000 rows each, 100 rows per key, no NULLs, 2 workers. Both forms return the same rows:

  | Condition | Time |
  | --- | --- |
  | `v >= ALL (SELECT v FROM s WHERE s.k = t.k)` | 4.1 to 8.0 s |
  | `v < ANY (SELECT v FROM s WHERE s.k = t.k)` | 4.2 s |
  | `NOT EXISTS (... s.k = t.k AND s.v > t.v)` | less than 0.3 s |

  With 400,000 rows, `ALL` didn't finish in 20 s. Times vary because the machine had other work, but the difference is far larger than that.
- **Fix and test:** Keep the correlation as the key of the semi or anti join, with the comparison as a remaining condition. Or compare with `MIN` / `MAX` per key. Check the plan in a test.
- **At HEAD:** open (8.0 s).

### F-005: Non-linear recursive views store their result again for every round

- **Severity:** Medium
- **Confidence:** High (measured)
- **Category:** Performance, disk space; new in this commit, not documented
- **Slice / Req:** `sub:views-exec` / DBSP-6
- **Location:** `src/dbsp/ops/fixed_point.rs:890-921,1443-1520`
- **Issue:** If a recursive step reads the recursion twice, the view keeps all rows found so far separately for each round. Storage therefore grows with the number of rounds times the size of the result.
- **Evidence:** A view that counts from 0 to `n`, once with one and once with two references to itself:

  | `n` | One reference | Two references |
  | --- | --- | --- |
  | 300 | 0.2 s, 0.1 MB | 0.6 s, 3.4 MB |
  | 1,000 | 0.4 s, 0.2 MB | 5.7 s, 36.6 MB |
  | 3,000 | 1.0 s, 0.6 MB | not finished in 20 s |

- **Fix and test:** Store each row once with the round in which it was found, and filter when reading. Until then, document the cost. Test that storage grows in proportion to the result.
- **At HEAD:** open, with the same sizes.

### F-006: Views refuse `DISTINCT ON` with `ORDER BY` inside a derived table or CTE

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Missing function; new in this commit
- **Slice / Req:** `sub:sql` / QRY-3
- **Location:** `src/sql/views.rs:37`; `src/sql/opt/rewrite.rs`, step 2 of `eliminate_redundant`
- **Issue:** The `ORDER BY` of `DISTINCT ON` only chooses the rows. This is recognized only at the top level of a view.
- **Evidence:** `SELECT g, x FROM (SELECT DISTINCT ON (g) g, x FROM t ORDER BY g, x) q` fails with "unbounded ORDER BY without LIMIT", and so does the same query as a CTE. At the top level, or with `WHERE x > 0` outside, the view is created. `docs/SQL.md:1032` lists both `DISTINCT ON` and derived tables as supported.
- **Fix and test:** Drop this sort for every `DISTINCT ON` in a view. Test a derived table, a CTE that is used twice, and one below a window.
- **At HEAD:** open.

### F-007: `LIMIT` doesn't end a correlated or `MATERIALIZED` recursion

- **Severity:** Medium
- **Confidence:** High (reproduced)
- **Category:** Missing function, documentation; new in this commit
- **Slice / Req:** both / REC-9
- **Location:** `src/sql/opt/decorrelate.rs:1174`; `src/sql/planner.rs:2612-2632`
- **Issue:** A correlated `LIMIT` becomes a row number with a filter, which the early stop doesn't recognize. `MATERIALIZED` counts as a second reader, which switches the early stop off.
- **Evidence:** With `s` = 1, 10, this query fails with "exceeded max_recursion_rounds limit of 10000" instead of returning six rows:

  ```sql
  SELECT s.n, q.x FROM s, LATERAL (
    WITH RECURSIVE r(x) AS (SELECT s.n UNION ALL SELECT x + 1 FROM r)
    SELECT x FROM r LIMIT 3) q;
  ```

  The same happens for `c AS MATERIALIZED (SELECT x FROM n) SELECT x FROM c LIMIT 3` over an endless `n`. The first query meets the conditions in `docs/SQL.md:742`. If the recursion ends by itself, the result is right.
- **Fix and test:** Stop an outer row as soon as it has enough rows, or document the exception.
- **At HEAD:** open.

### F-008: `DISTINCT ON` in a recursive step gives an internal error

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Error handling; new in this commit
- **Slice / Req:** `sub:sql` / QRY-3
- **Location:** `src/sql/binder/query.rs:1409-1530`
- **Issue and evidence:** `... UNION ALL SELECT DISTINCT ON (r.x) e.b FROM r JOIN e ON e.a = r.x` fails with "PlanGraph validation failed: illegal operator n6 on recursive feedback path of group n10". `SELECT DISTINCT` in the same place gives a clear message that suggests `USING KEY`.
- **Fix and test:** Refuse it in the binder with the same message.
- **At HEAD:** open.

### F-009: Chains of `NOT MATERIALIZED` CTEs grow without a limit

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Performance; new in this commit
- **Slice / Req:** `sub:sql` / QRY-7
- **Location:** `src/sql/ir/lower.rs:817-840`; `src/sql/ir/lower/work.rs:85-95`
- **Issue and evidence:** Every reference copies the CTE. If each CTE reads the previous one twice, the plan doubles at every step: 8 steps take less than 0.1 s, 12 steps 11 s, and 16 steps more than 14 s. The same chain without the keyword stays below 0.1 s even for 24 steps. The user asks for copies, and PostgreSQL grows here too, so the severity is low.
- **Fix and test:** Limit the number of copied operators, then share the CTE or report an error.
- **At HEAD:** open (12 steps: 10 s).

### F-010: `NTILE` with an expression uses a different bucket count for each row

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Wrong results in a rare case; new in this commit
- **Slice / Req:** `sub:sql` / QRY-6
- **Location:** `src/sql/binder/window.rs:476`
- **Issue and evidence:** `NTILE(i) OVER (ORDER BY i)` for `i` = 1 to 4 returns 1, 1, 2, 4. PostgreSQL reads the argument once, at the first row of the partition, and returns 1, 1, 1, 1.
- **Fix and test:** Take the value of the partition's first row, or refuse arguments that aren't constant.
- **At HEAD:** open.

### F-011: Variance of integers above 2^53 isn't exact

- **Severity:** Low
- **Confidence:** High (reproduced)
- **Category:** Precision, documentation; new in this commit
- **Slice / Req:** `sub:views-exec` / AGG-5
- **Location:** `src/exec/pipeline/agg/acc.rs:2004-2011`
- **Issue and evidence:** Integers are converted to `FLOAT64` before the exact sums. `VAR_POP` of 9007199254740992 and 9007199254740993 is 0 instead of 0.25, although `docs/SQL.md` calls the sums exact.
- **Fix and test:** Add each integer as two exact parts, or document the conversion.
- **At HEAD:** open.

### F-012: Small errors that are missing or wrong

- **Severity:** Low
- **Confidence:** High (all reproduced)
- **Category:** Error handling; new in this commit
- **Slice / Req:** `sub:sql` / QRY-3, QRY-6, SES-7
- **Location:** `src/sql/binder/window.rs:230,376`; `src/sql/binder/merge.rs:220-233`; `src/sql/binder/query.rs:319`
- **Evidence:**

  | Statement | Result | Expected |
  | --- | --- | --- |
  | `SELECT a FROM t WINDOW w AS (ORDER BY nope)` | returns rows | unknown column |
  | `SELECT SUM(*) FILTER (WHERE true) OVER () FROM t` | returns the number of rows | an error, as without `FILTER` |
  | `MERGE INTO t USING UNNEST(ARRAY[1,2]) AS s(id) ... WHEN NOT MATCHED BY SOURCE THEN DELETE` | "requires an alias" | accepted, it has an alias |
  | A recursive `WITH` in which `DISTINCT ON ((SELECT y FROM b))` refers to a later CTE | "referenced before its columns are resolved" | accepted, as in the `SELECT` list |

- **At HEAD:** open, all four.

### F-013: Tests miss the cases that fail

- **Severity:** Low
- **Confidence:** High
- **Category:** Tests; new in this commit
- **Slice / Req:** both
- **Location:** `tests/view_recovery_tests.rs` (`g7_views_match_their_queries_under_random_changes`); `tests/sql_query_tests.rs:2930,3543,3551`
- **Issue:** The random view test claims to cover every kind of G7 view, but all its views list the aggregates in the order that works, so F-001 went unnoticed. It also has no transactions with several changes. Three error tests expect the text `""` or `"t"`, which nearly any error message contains. So neither the unique conflict nor the scope rule in `MERGE` is really checked.
  The plan also asks for tests of removed rows in `tests/dbsp_circuit_tests.rs`. The commit doesn't touch that file, and the results don't mention it.
- **Fix and test:** Generate the aggregates in random order, add transactions, and compare the kind of error.
- **At HEAD:** the views in `tests/view_recovery_tests.rs` still use the order that works.

### F-014: The version of the view state wasn't raised

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Format, documentation; new in this commit
- **Slice / Req:** `sub:views-exec` / DBSP-2
- **Location:** `src/dbsp/circuit/checkpoint.rs:19-20`; `src/dbsp/ops/agg.rs:449-452,515-526,536-538`; `plans/graph/graph_G7_results.md`
- **Issue:** The stored state of `COUNT(*)`, `MIN` and `MAX` changed. The comment on `CIRCUIT_STATE_VERSION` asks to raise it in this case, but it is still 1. A view from an older version would then open and fail only at the next change. `AGENTS.md` doesn't require compatibility, so only the clear error is missing. Also, the results file says checkpoints gained the part numbers 10 to 17, but 10 to 13 existed before. `docs/STORAGE_FORMAT.md`, section 8.6, explains the field `agg` only for the numbers 6, 7, 14 and 15. The recursion parts 10 to 13 and 17 use it too, for the position of the member or the join.
- **Fix and test:** Raise the constant and correct the text.
- **At HEAD:** the constant is still 1.

### F-015: Row comparisons can evaluate a field twice

- **Severity:** Low
- **Confidence:** Medium (read, not run)
- **Category:** Wrong results in a rare case, performance; new in this commit
- **Slice / Req:** `sub:sql` / TYP-5
- **Location:** `src/sql/binder/row.rs:59-103`
- **Issue:** `(a, b) < (c, d)` becomes `a < c OR (a = c AND b < d)`, so `a` and `c` appear twice. This applies to `<`, `<=`, `>`, `>=` and `BETWEEN`, for all fields except the last one. `IN` copies the left side for every row in the list. With a function like `random()`, the two parts could see different values, and a subquery could run twice. `=` and `<>` use each field once.
- **Fix and test:** Evaluate each field once, which would also solve F-003. Test with `random()` and with a subquery as the first field.
- **At HEAD:** open by reading, the file is identical.

## 5. Prioritized remediation

**Tier 1, before the next release**

1. F-001: sort the parts of the state when writing, check the order there, and accept existing checkpoints.

**Tier 2**

2. F-002: no silent 0 for large values.
3. F-003: count the rewritten row comparisons against the complexity limit. The older problem with nested projections (section 7) needs the same kind of limit.
4. F-004 and F-005: plan for `ANY`/`ALL`, storage of non-linear recursive views.
5. F-006 and F-007: `DISTINCT ON` in derived tables, `LIMIT` for correlated recursion.
6. F-008 to F-015.

## 6. Adversarial tests

1. **Reopening views.** `GROUP BY` views with 2 to 5 random aggregates in random order, with `DISTINCT` and `FILTER`: create, close, open, compare, change, and open again. Found F-001 within a few runs.
2. **Order of the state.** A unit test that the parts of every operator are strictly ascending.
3. **Variance.** Values from 1e-160 to 1e154 and large integers against exact fractions.
4. **Limits for rewritten statements.** Nest row comparisons, `BETWEEN`, CTE copies and projections 10 to 40 levels deep. Each must stay small or report the complexity limit.
5. **Plans for `ANY`/`ALL`.** The time must be close to that of `EXISTS` / `NOT EXISTS`.
6. **Recursive views.** Storage for chains of 300, 1,000 and 3,000 rows must grow in proportion.

## 7. Validation results

**Targeted tests** (debug build): `graph_sql_tests`, `sql_query_tests`, `view_recovery_tests`, `sql_optimizer_tests`, `zz_recursion`, and the unit tests of `dbsp`, `exec::pipeline`, `exec::vec_expr`, `sql` and `db::tests::view_replication`. 570 passed and 4 were ignored. Two tests of the view output (`one_delta_larger_than_the_queue_is_replayed_async`, `constrained_memory_and_descriptors_only_slow_output_down_async`) stalled while the machine was under load. Alone, both passed three times out of three.

**Generated comparisons at this commit**

| Kind | Compared | Different |
| --- | --- | --- |
| New SQL forms against SQLite (`DISTINCT ON`, `USING`, `ANY`/`ALL`, rows, windows, bag operations, `MODE`, variance) | 2,708 | 0 |
| `MERGE` against a calculation in Python | 3,037 | 0 |
| Correlated recursion, `SEARCH`, `CYCLE`, `LIMIT` | 2,251 | 0 (20 stopped at a memory limit of 0.5 MB; all fit in 1 MB) |
| Views of all kinds against their query, with transactions and reopening | 4,133 | 0, but 5 of 44 databases no longer opened (F-001) |
| Recursive views against their query | 2,542 | 0 |
| Views after `MERGE` | 720 | 0 |

At HEAD, 4,087 comparisons of the same kinds and 2,177 with the aggregates of `d5c07db` showed no difference either, apart from F-001.

**Checked and not confirmed, or not counted**

- `LATERAL` and nested recursion, `FULL JOIN` with changes on both sides in one transaction, and changing depths of a recursion: no error found.
- `SET v = DEFAULT` and `INSERT ... VALUES (DEFAULT)` are refused in `MERGE`. `INSERT` and `UPDATE` don't support them either, so this isn't specific to `MERGE`.
- `STRING_AGG(DISTINCT ...)` without `ORDER BY` has a different order in a view than in a query. This is documented.

**Older problems, not counted here**

- Nested projections such as `SELECT x + x AS x FROM (...)` double the expression at each level (`src/sql/opt/rewrite.rs:1699-1704`): 18 levels take 1.3 s and 190 MB. Open at HEAD.
- `LEFT JOIN` with `WHERE a.x NOT BETWEEN b.lo AND 5` loses rows, because the condition turns the join into an inner join (`src/sql/opt/rewrite.rs:535`). Reproduced here, fixed at HEAD.

**Not verified**

- The full test suite was not run, at the user's request.
- F-014 was only read, not run with a database of the older version. F-015 was only read.
- A recursion inside a `LATERAL` in a `UNION` step that reads the outer recursion: the docs allow nesting only without such a reference, but the reviewer found that the binder accepts it. Its results were not checked.
- `MERGE` with concurrent writers and with the change log was not tested.
- The benchmark of the results file was not repeated.
