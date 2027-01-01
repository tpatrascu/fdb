# Audit report: `5035d3c`

**vectorized_optimizer_dbsp_spine phase 2**

- **Target:** `5035d3ce72f9f71e666ad3075b56894ccd80ce29` (2026-12-04 15:59:15 +0200), range `5035d3c^..5035d3c`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md`, `progress/phase2_plan_graph_optimizer.md`; `specs/vectorized_optimizer_dbsp_spine_spec.md`, sections 5, 6, 10.3 and 11 (phase 2)
- **Method:** One auditor read the optimizer, the plan graph, the planner, the join operators and the new parts of the binder, and tested them by comparison with SQLite. The names of some test files of a later review of this commit were seen during the audit. Its report, `review/5035d3c/REPORT.md`, was read only afterwards. It led to one more finding, which names it, and lists further minor points that are not repeated here. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `5035d3c`. "At HEAD" says whether a finding still applies at `f0f6a3f`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit replaces the simple SQL planner by a plan graph with an optimizer. It adds `WITH`, `UNION`, `INTERSECT`, `EXCEPT`, subqueries, window functions, `EXPLAIN LOGICAL` and the ordering of joins. Most of it is right: if the crash described next is removed from a copy, 17,473 of 17,929 random queries return the same rows as SQLite. 441 others are refused only by the debug check of the plan, and 15 are wrong for an older reason.

The optimizer crashes, however, for ordinary joins that worked before (F-001), and `LEFT JOIN` with `NOT BETWEEN` silently loses rows (F-002). Subqueries on the table of the outer query return wrong values if the outer table has no alias (F-003), and `SELECT *` from a join below `UNION ALL` can return its columns in the wrong order (F-004). A condition with a few hundred `OR`s can end the whole process (F-005). These five must be fixed first. All findings except F-011 and F-014 are fixed in the current code.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 5 | 8 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:binder` | `src/sql/binder.rs`, `src/sql/expr.rs`, `src/sql/views.rs` | R-01, R-03 |
| `sub:plan-graph` | `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/ir/validate.rs` | R-02, R-04 |
| `sub:optimizer` | `src/sql/opt/*.rs`, `tests/sql_optimizer_tests.rs`, plan files | R-05, R-06, R-09 |
| `sub:planner-executor` | `src/sql/planner.rs`, `src/sql/executor.rs`, `src/sql/join.rs`, `src/sql/mod.rs` | R-07, R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The binder supports CTEs, derived tables, set operations, `IS [NOT] DISTINCT FROM` and window functions, and refuses what it does not support | `sub:binder` | Partial | 35 statements with expected results are right. Recursive CTEs, `LATERAL`, named windows and `RANGE` with distances are refused with a clear error. Long conditions end the process | F-005 |
| R-02 | Every bound query becomes a plan graph | `sub:plan-graph` | Partial | `src/sql/ir/lower.rs:20`. `NOT IN`, set operations and windows are right. Subqueries always run | F-011 |
| R-03 | Subqueries have the meaning of SQL, including NULL, empty groups and more than one row | `sub:plan-graph` | Partial | right for subqueries two levels deep, `COUNT` of empty groups, `HAVING`, `LIMIT` and NULL keys. Not if the inner table has the name of the outer one, for NULL in `VALUES`, and for branches that are not taken | F-003, F-006, F-011 |
| R-04 | The plan is checked in debug and test builds after each pass, and valid queries pass | `sub:plan-graph` | Partial | `src/sql/opt/mod.rs:28`. Three valid forms and some unions are refused | F-008, F-007 |
| R-05 | Moving conditions and changing `LEFT` to inner joins keeps the result | `sub:optimizer` | Broken | crash for joins with an extra condition, and lost rows with `NOT BETWEEN` | F-001, F-002 |
| R-06 | Joins are ordered by cost, exactly up to 10 tables and step by step above, without much planning time | `sub:optimizer` | Partial | the order is right for 8 to 14 tables, and 12 tables are planned and run in 4 ms. But a new order can swap columns, and short statements became slower | F-004, F-013 |
| R-07 | Fast access by key, index scans and index joins stay, and all joins run on the new plan | `sub:planner-executor` | Partial | `src/sql/planner.rs:581`. Prepared reads by key need 2.1 µs as before | F-010, F-014 |
| R-08 | Window functions follow the standard for partitions, equal rows and frames | `sub:planner-executor` | Partial | right in the random queries and in 12 selected statements, but slow for running totals and a crash for large distances | F-009, F-012 |
| R-09 | Tests compare optimized and unoptimized plans | `sub:optimizer` | Partial | 6 new test functions with many statements, all pass | F-015 |

## 4. Canonical findings

### F-001: Joins with an extra ON condition and a WHERE crash in the optimizer

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:optimizer` / R-05
- **Location:** `src/sql/opt/rewrite.rs:456` and `:473-474` (`pushdown_predicates`)
- **Issue and failure scenario:** The function computes the columns of all nodes once at the start. When it moves a `WHERE` condition below a join, it adds new `Filter` nodes and makes them the inputs of this join. When it visits the join afterwards, it looks up these new nodes in the old list and reads past its end. This happens whenever the `ON` has a condition that is not a plain equality of both sides. The check with `validate` does not help, because the crash comes first. In a program that embeds the database, the thread ends.
- **Evidence:** `SELECT o.id FROM o JOIN p ON o.a < p.lo WHERE p.id = 20` and `… JOIN p ON o.c = p.id AND o.a < 5 WHERE p.s = 'x'` crash in debug and optimized builds. Both are right in the parent commit. Of 17,929 random queries, 2,118 crash here. The session can be used afterwards, and an open transaction keeps its changes.
- **Fix and regression test:** compute the columns again after nodes were added, or ask the graph for the columns of a node. Test: both statements, and random queries compared with another database.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-002: A LEFT JOIN loses rows with NOT BETWEEN

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:optimizer` / R-05
- **Location:** `src/sql/opt/rewrite.rs:393` (`is_null_rejecting`)
- **Issue and failure scenario:** The optimizer turns a `LEFT JOIN` into an inner join if the `WHERE` cannot be true for rows without a partner. For `BETWEEN`, it assumes this as soon as one of the three values is NULL, and ignores `NOT`. But `a NOT BETWEEN b.lo AND 3` is true for `a = 5`, also when `b.lo` is NULL, because 5 is greater than 3. These rows disappear without an error.
- **Evidence:** `SELECT o.id FROM o LEFT JOIN p ON p.id = o.c AND p.id = 99 WHERE o.a NOT BETWEEN p.lo AND 3` returns no row instead of row 1. The parent commit returns it.
- **Fix and regression test:** with `NOT`, require that the value itself is NULL, or both bounds. Test: the statement above, and the four combinations of NULL bounds.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-003: A table with an alias is still found by its own name, so subqueries compare a column with itself

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:binder` / R-03
- **Location:** `src/sql/binder.rs:1790` (`resolve_qualified`) and `:2882`
- **Issue and failure scenario:** After `FROM a1 a2`, the name `a1` must no longer stand for this table. The binder accepts both names and looks in the subquery first. A subquery that uses the same table as the outer query, which is the usual way to compare rows of one table, then takes `a1.g` from its own table. The condition `a2.g = a1.g` becomes `a2.g = a2.g`, and the result is wrong without an error. The rule is older than this commit, but it did no harm without subqueries.
- **Evidence:** `SELECT a1.k, (SELECT MAX(a2.v) FROM a1 a2 WHERE a2.g = a1.g) FROM a1` returns 40 for all 8 rows instead of 20, 20, 40, 40, 10, NULL, 10, 20. With `FROM a1 o` and `o.g` it is right. The earlier review `review/5035d3c/REPORT.md` found this (its F-02), and the auditor missed it, because the random queries gave each table an alias. Its F-03, wrong results over two levels, is the same defect: of its shapes, the 6 tested here are all right with `a1 o`.
- **Fix and regression test:** if a table has an alias, accept only this name. Test: the statement above, and `SELECT x.k FROM a1 x WHERE a1.k = 1` must be refused.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-004: A new join order swaps columns below UNION ALL

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:optimizer` / R-06
- **Location:** `src/sql/opt/join_order.rs:125` (`reorder_joins`)
- **Issue and failure scenario:** The function builds the join again with the smaller table on the right and puts it in the place of the old one. The columns of a join are those of its left side and then those of its right side, so their order changes as well. Most parents find columns by their number, but `UNION ALL` takes them by position. The `Project` that would restore the order was removed before as useless. The values then come out in the wrong columns, without an error if the types fit.
- **Evidence:** `small (k, v)` with 2 rows and `big (k, w)` with 50: `SELECT * FROM small JOIN big ON small.k = big.k UNION ALL SELECT 7, 7, 7, 7` returns `1, 1001, 1, 100` instead of `1, 100, 1, 1001`. The same defect gives wrong counts if a `WITH` in a subquery refers to the outer query, holds `UNION ALL` and is used twice: 3, 0, 3 instead of 5, 1, 5, and 0 instead of 7, 4, 7 (right values from SQLite).
- **Fix and regression test:** put a `Project` with the old order above the new join if its parent is a `UnionAll`, or always. Test: both statements, with the smaller table on each side.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-005: A condition with a few hundred ORs ends the whole process

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:binder` / R-01
- **Location:** `src/sql/binder.rs:4344` (`bind_hir_expr_inner`)
- **Issue and failure scenario:** The function calls itself for each level of an expression, and a chain of `OR` or `AND` is as deep as it is long. It is much larger than the one it replaces, so each level needs more stack. The functions of the plan graph work in the same way. There is no limit. If the stack is used up, Rust ends the process, so all sessions are lost and not only this one. The parent commit had the same weakness, but at a much greater length.
- **Evidence:** `SELECT COUNT(*) FROM t WHERE a = 0 OR a = 1 …`, optimized build, in a thread with the usual 2 MiB: 200 terms work and 500 end the process (`SIGABRT`). Before the commit 1,000 worked. With 8 MiB, 1,000 work and 3,000 do not (before: 3,000 worked). In a debug build, 100 terms are too many for a test thread. With each stage run alone, the stack is already used up while the statement is bound. A chain of 1,000 `UNION ALL` ends the process too (300 work).
- **Fix and regression test:** limit the depth when the statement is bound, and return an error. Handle chains of `AND` and `OR` as lists. Test: 10,000 terms in a thread with 2 MiB must return a result or an error.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) runs 1,000 terms in 2 MiB and refuses more with 'expression complexity limit exceeded'

### F-006: NOT IN with VALUES returns rows although the list contains NULL

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:binder` / R-03
- **Location:** `src/sql/binder.rs:2611` (`bind_set_expr`), used in `src/sql/ir/lower.rs:603`
- **Issue and failure scenario:** `NOT IN` handles NULL only if the column of the subquery is marked as nullable. For `VALUES`, only the word `NULL` sets this mark. `CAST(NULL AS BIGINT)`, `NULLIF(7, 7)` and columns of the outer query do not, so their NULLs are ignored.
- **Evidence:** `SELECT k FROM a WHERE k NOT IN (VALUES (CAST(NULL AS BIGINT)), (7))` returns all rows instead of none. The same with `NULLIF(7, 7)`, with `VALUES (a.g)` and with `VALUES` in a derived table. 19 other kinds of subqueries are right.
- **Fix and regression test:** use the same rule as for `SELECT`, where everything except columns and literals counts as nullable. Test: the four statements above.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-007: UNION ALL below a query that uses none of its columns gets a wrong plan

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:optimizer` / R-04
- **Location:** `src/sql/opt/rewrite.rs:1148` (`prune_columns`)
- **Issue and failure scenario:** If nothing above a `UNION ALL` needs its columns, or if a branch is used twice, the union keeps its columns, but the branches are visited as usual and lose theirs. The plan is then inconsistent. Builds with debug checks refuse the query. Optimized builds run without this check and work in most cases, because no column is read.
- **Evidence:** `SELECT COUNT(*) FROM (SELECT a FROM o UNION ALL SELECT lo FROM p) q` fails in a debug build with 'UnionAll node n4 child n1 arity 0 != output arity 1', as do 33 of 17,929 random queries when F-001 is removed. An optimized build fails in 2 of 11,950 random queries with 'column index out of bounds', where the debug build reports this defect or the next one.
- **Fix and regression test:** if the union keeps a column, mark the same column of each branch as used. Test: the statement above, and a CTE that is used in two places.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-008: The plan check refuses valid queries in debug builds

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:plan-graph` / R-04
- **Location:** `src/sql/ir/validate.rs:49`, `src/sql/ir/lower.rs:668` (`lower_group_by_and_agg`)
- **Issue and failure scenario:** The plan requires that each column is made in one place and appears once per node. Three valid forms break this rule: a column that is twice in `GROUP BY`, a subquery in `IN` whose result is a column of the outer query, and the same in a scalar subquery. The check runs only in debug and test builds, so the tests of a program that uses the database fail, while the same program works when it is optimized.
- **Evidence:** `SELECT a, a, COUNT(*) FROM o GROUP BY a, a` ('outputs duplicate ColId', right in the parent commit), `SELECT k FROM a WHERE k IN (SELECT a.k FROM b)` and `SELECT k, (SELECT a.k FROM b LIMIT 1) FROM a` ('defined by multiple nodes'). An optimized build returns the right rows for all three.
- **Fix and regression test:** remove repeated columns from `GROUP BY`, and give outer columns a new name in the subquery. Test: the three statements.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-009: A window frame with a very large distance crashes

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:planner-executor` / R-08
- **Location:** `src/sql/executor.rs:2064` and `:2071` (`resolve_frame_bounds`)
- **Issue and failure scenario:** The distance may be as large as the largest `BIGINT`, and it is added to the row number without a check for overflow.
- **Evidence:** `SELECT COUNT(*) OVER (ORDER BY k ROWS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING) FROM a` crashes in this line in the second row, also in an optimized build of the test.
- **Fix and regression test:** use `saturating_add` and `saturating_sub`. Test: this statement and the same with `PRECEDING`.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-010: Planning time doubles with each LEFT JOIN

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:planner-executor` / R-07
- **Location:** `src/sql/planner.rs:1319` and `:1335` (`lower_join`)
- **Issue and failure scenario:** `lower_join` first plans its left input to try an index, and plans the same input again if there is no suitable index. Each level of a chain of joins does this, so the work doubles with each table. Inner joins are less affected, because they are put in a different order first.
- **Evidence:** `prepare` of a chain of `LEFT JOIN`s without an index: 2.4 ms for 12 tables, 8.7 ms for 14, 44.5 ms for 16 and 157.6 ms for 18. Before the commit 0.3 ms for 18. At this rate, 24 tables take about 10 s.
- **Fix and regression test:** check first whether an index fits, or keep the planned input. Test: prepare a chain of 24 tables with a time limit.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) needs 1.1 ms for 18 tables

### F-011: A subquery in a branch that is not taken can make the query fail

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:plan-graph` / R-02, R-03
- **Location:** `src/sql/ir/lower.rs:1164`
- **Issue and failure scenario:** Each subquery in an expression becomes a join that runs for all rows, also if it stands in a branch of `CASE` or `COALESCE` that the row does not reach. If it returns more than one row or divides by zero, the whole query fails. PostgreSQL computes it only when it is needed. Neither the plan nor `docs/SQL.md` mentions the difference.
- **Evidence:** `SELECT COALESCE(k, (SELECT g FROM a)) FROM b`, where `k` is never NULL, fails with 'scalar subquery produced more than one row'. `CASE WHEN k > 99 THEN (SELECT 1 / 0 FROM a y WHERE y.k = 1) ELSE 0 END` fails with 'division by zero', although no `k` is greater than 99.
- **Fix and regression test:** add the condition of the branch to the join, or describe the behavior. Test: both statements.
- **At HEAD:** **still there.** Both statements fail in the same way at `main` (`f0f6a3f`)

### F-012: Running totals need time that grows with the square of the rows

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:planner-executor` / R-08
- **Location:** `src/sql/executor.rs:2038` (`eval_window_cell`)
- **Issue and failure scenario:** For each row, `SUM`, `COUNT`, `AVG`, `MIN` and `MAX` go through all rows of the frame again. The usual frame starts at the first row.
- **Evidence:** `SELECT SUM(a) OVER (ORDER BY id) FROM t`, optimized build: 344 ms for 5,000 rows and 1,711 ms for 10,000. By this, 100,000 rows take about 3 minutes.
- **Fix and regression test:** keep the running value while the start of the frame does not move. Test: 50,000 rows with a time limit.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) needs 9 ms for 10,000 rows

### F-013: Short statements that are not prepared take almost three times as long

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:optimizer` / R-06
- **Location:** `src/sql/opt/stats.rs:35` (`table_stats`), `src/sql/opt/mod.rs`
- **Issue and failure scenario:** Each statement goes through all passes of the optimizer, and the passes ask for the statistics of each table again, which also counts pages in the tree. This also happens if the key of the row is given and nothing can be improved. Long conditions are slow as well, because each pass copies the whole expression.
- **Evidence:** optimized build: `SELECT v FROM t WHERE id = 77` 38.6 µs instead of 13.8 µs. 500 `OR`s: 448 ms instead of 10 ms. Prepared statements are as fast as before (2.1 µs), and a join that can now use an index needs 0.1 ms instead of 15 ms.
- **Fix and regression test:** get the statistics once per statement, and choose the access by key before the optimizer runs. Test: a benchmark of both forms.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) needs 8.5 µs and 14 ms

### F-014: IN in an expression and NOT IN with NULLs compare all pairs of rows

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:planner-executor` / R-07
- **Location:** `src/sql/ir/lower.rs:1239`, `src/sql/ir/lower.rs:592`, `src/sql/join.rs:85`
- **Issue and failure scenario:** For these two forms, the comparison stays in the condition of the join and is not a key, so every row is compared with every row of the subquery.
- **Evidence:** 10,000 rows and a subquery with 5,000 rows: `id = 3 OR a IN (…)` takes 415 ms and `a NOT IN (…)` 508 ms. A plain `a IN (…)` takes 8 ms.
- **Fix and regression test:** look up equal values in a hash table, and keep in addition whether the list contains NULL. Test: compare the results of both ways, and the time for 50,000 rows.
- **At HEAD:** **still there.** `main` (`f0f6a3f`) needs 328 ms and 337 ms

### F-015: The tests miss ordinary joins, and the user guide is not updated

- **Severity / Confidence / Category:** Low / Confirmed (code) / test-gap
- **Slice / Req ID:** `sub:optimizer` / R-09
- **Location:** `tests/sql_optimizer_tests.rs:748`, `docs/SQL.md`
- **Issue and failure scenario:** The tests compare optimized with unoptimized plans for selected queries. No test has a join with both an inequality in `ON` and a condition in `WHERE`, so the crash in F-001 was not found. Most branches of `UNION ALL` in the tests are single tables, so F-004 was not noticed either. Mistakes that both plans share, such as F-003 and F-006, cannot be found in this way. `docs/SQL.md` does not mention `WITH`, set operations, subqueries, window functions or `EXPLAIN LOGICAL`.
- **Evidence:** all 207 tests pass. A program that compares random queries with SQLite finds F-001, F-007 and F-008 within 12 seconds. The word `UNION` does not occur in `docs/SQL.md`.
- **Fix and regression test:** add random queries with a second database or a simple model as reference, and describe the new statements. Test: run it with a fixed seed.
- **At HEAD:** much better. `main` (`f0f6a3f`) returns the same as SQLite for all 17,929 queries

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:optimizer`: Joins with an extra ON condition and a WHERE crash in the optimizer. At HEAD: not there any more
- F-002 (High), `sub:optimizer`: A LEFT JOIN loses rows with NOT BETWEEN. At HEAD: not there any more
- F-003 (High), `sub:binder`: A table with an alias is still found by its own name, so subqueries compare a column with itself. At HEAD: not there any more
- F-004 (High), `sub:optimizer`: A new join order swaps columns below UNION ALL. At HEAD: not there any more
- F-005 (High), `dom:security`: A condition with a few hundred ORs ends the whole process. At HEAD: not there any more

**Tier 2: optional or polish (Medium, Low)**

- F-006 (Medium), `sub:binder`: NOT IN with VALUES returns rows although the list contains NULL. At HEAD: not there any more
- F-007 (Medium), `sub:optimizer`: UNION ALL below a query that uses none of its columns gets a wrong plan. At HEAD: not there any more
- F-008 (Medium), `sub:plan-graph`: The plan check refuses valid queries in debug builds. At HEAD: not there any more
- F-009 (Medium), `sub:planner-executor`: A window frame with a very large distance crashes. At HEAD: not there any more
- F-010 (Medium), `dom:concurrency-perf`: Planning time doubles with each LEFT JOIN. At HEAD: not there any more
- F-011 (Medium), `sub:plan-graph`: A subquery in a branch that is not taken can make the query fail. At HEAD: still there
- F-012 (Medium), `dom:concurrency-perf`: Running totals need time that grows with the square of the rows. At HEAD: not there any more
- F-013 (Medium), `dom:concurrency-perf`: Short statements that are not prepared take almost three times as long. At HEAD: not there any more
- F-014 (Low), `dom:concurrency-perf`: IN in an expression and NOT IN with NULLs compare all pairs of rows. At HEAD: still there
- F-015 (Low), `dom:testing`: The tests miss ordinary joins, and the user guide is not updated. At HEAD: much better

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-003, F-004, F-007, F-008, F-002:** random queries compared with SQLite, with a fixed seed and at least 5,000 queries. Some tables must have no alias, and some joins must stand with `SELECT *` below `UNION ALL`.
- **F-005:** 10,000 `OR`s in a thread with 2 MiB of stack.
- **F-010, F-012, F-013:** limits for the time to plan 24 joined tables, for a running total of 50,000 rows and for a read by key.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `5035d3c`, debug build | 207 passed, 0 failed, 0 ignored |
| Random queries against SQLite: three seeds, 120 databases, 17,929 queries with joins, subqueries, CTEs, set operations, grouping and windows, one seed also after `UPDATE`, `DELETE` and `INSERT … SELECT` | 15,360 right, 14 wrong, 2,555 errors (2,118 F-001, 408 F-008, 29 F-007). All 14 wrong results contain a `COALESCE` or `CASE` with `INT` and `BIGINT` values and fit one cause that is older than this commit: the two types are kept apart, so equal numbers form two groups (F-011 in `review/281ef10`) |
| The same queries with a copy of the commit without the crash | 17,473 right, 15 wrong (same cause), 441 refused by the check of the plan. No further defect |
| 21,454 further random queries in an optimized build: some tables without an alias, and 3,583 of them with subqueries in `ON` and with `WITH` and tables in `FROM` that refer to the outer query | 16,481 right, 105 wrong, 4,868 errors: mostly F-001, and wrong results from F-002, F-004 and the two types |
| About 120 selected statements: subqueries over two levels, `NOT IN` with 20 kinds of NULL, empty groups, `LIMIT` in subqueries, conditions on `_row_id` and on indexes with several bounds, parameters, window frames | F-002, F-006, F-008, F-009, F-011 |
| The shapes of the earlier review for subqueries over two levels, with the name of the table and with an alias for the outer table | wrong with the name (F-003), right with an alias |
| Prepared statements after `DROP INDEX`, `DROP TABLE`, `ALTER TABLE` and `DROP MATERIALIZED VIEW` | each is refused or returns the right rows |
| 18 kinds of materialized views | the same are accepted as before, and the accepted ones stay right after changes |
| Crash of F-001 in an open transaction | the session works afterwards, and `COMMIT` keeps its changes |
| Times and stack in an optimized build, compared with the parent commit and `main` | F-005, F-010, F-012, F-013, F-014 |

**Not verified**

- The estimates of the optimizer were read, but not compared with real numbers of rows.
- Ordering of more than 64 joined tables was only read.
