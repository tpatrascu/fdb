# Audit report: `3952179`

**fix review/5035d3c/**

- **Target:** `39521794ec31db41851e3a280e9461c95dd99121` (2026-12-04 18:40:16 +0200), range `3952179^..3952179`, without uncommitted changes
- **Plan / spec:** `review/5035d3c/REPORT.md` (F-01 to F-21), `review/5035d3c/REMEDIATION_PLAN.md`
- **Method:** One auditor read the changes outside the tests and compared the results with SQLite and with the parent commit. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `3952179`. "At HEAD" says whether a finding still applies at `f0f6a3f`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit fixes the findings of the earlier review of `5035d3c`. The important fixes work: joins no longer crash, subqueries on the same table are right, and conditions with 1,000 `OR`s run. Of 21,454 random queries, 21,047 now return the same rows as SQLite. Before, it was 16,481. 10 are wrong for older reasons.

397 valid queries are refused by the check of the plan, which now also runs in optimized builds (F-001, F-002). Columns can still change places below `UNION ALL` (F-002). The new limits also refuse long `IN` lists that worked before (F-003), which is the only finding that is still in the current code.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 4 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:binder` | `src/sql/binder.rs`, `src/sql/expr.rs`, `src/sql/mod.rs` | R-01 |
| `sub:plan-graph` | `src/sql/ir/mod.rs`, `src/sql/ir/lower.rs`, `src/sql/ir/validate.rs` | R-02, R-04 |
| `sub:optimizer` | `src/sql/opt/*.rs` | R-02, R-05 |
| `sub:tests-and-report` | `tests/sql_optimizer_tests.rs`, `progress/phase2_plan_graph_optimizer.md`, `review/5035d3c/*.md` | R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The binder follows SQL for aliases, `ORDER BY` positions, repeated `WITH` names and unsupported clauses, and long expressions do not end the process (F-02, F-08, F-12, F-15 to F-18, F-20) | `sub:binder` | Partial | 19 statements about aliases are right, and the unsupported clauses are refused. Long unions still end the process, and long lists are refused | F-003, F-004 |
| R-02 | The plan is checked in all builds, and valid queries pass (F-05, F-06) | `sub:optimizer` | Partial | `UNION ALL` without used columns works. Two valid forms are refused | F-001, F-002, F-005 |
| R-03 | Tests with an independent reference (F-14, F-21) | `sub:tests-and-report` | Partial | 15 new integration tests and 26 new unit tests, all pass | F-006 |
| R-04 | Subqueries work in `ON`, in tables in `FROM` and with columns of the outer query (F-03, F-04, F-10, F-11) | `sub:plan-graph` | Met | `src/sql/ir/lower.rs:1825`. 3,521 of 3,583 random queries of these kinds are right, 61 are refused (F-001, F-002), and one is wrong because of `NOT BETWEEN` | – |
| R-05 | Moving conditions no longer uses outdated columns, useless sorting is removed, and joins over unique keys come first (F-01, F-07, F-09, F-13) | `sub:optimizer` | Met | no crash in 21,454 random queries. `EXPLAIN LOGICAL` shows no sorting below `COUNT(*)` | – |

## 4. Canonical findings

### F-001: Repeated GROUP BY columns are now refused in optimized builds too

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:plan-graph` / R-02
- **Location:** `src/sql/opt/mod.rs:28`, `src/sql/ir/validate.rs:49`
- **Issue and failure scenario:** Until now, the plan was only checked in debug builds. The commit checks it in all builds, but the check still refuses a valid plan: an aggregate whose `GROUP BY` names the same column twice. Such queries worked in optimized builds before. Now they fail everywhere, with a message about the plan graph that does not help the user. Programs that generate SQL write such queries.
- **Evidence:** `SELECT a, COUNT(*) FROM t GROUP BY a, a`: right in an optimized build of `5035d3c`, now 'PlanGraph validation failed: node n1 outputs duplicate ColId c1'. Of 21,454 random queries, 388 fail for this reason.
- **Fix and regression test:** remove repeated columns from `GROUP BY` before the plan is built. Test: the statement above, and the same with the column twice in the result.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-002: The new check for UNION ALL turns only some wrong results into errors

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:optimizer` / R-02
- **Location:** `src/sql/ir/validate.rs:102`, `src/sql/opt/join_order.rs:125` (`reorder_joins`)
- **Issue and failure scenario:** The commit compares the types of the columns of each branch. This shows a defect that `5035d3c` brought (F-004 in `review/5035d3c`): a new join order changes the order of the columns below `UNION ALL`. But the cause is not fixed. If the types differ, a valid query is now refused. If they are the same, the values still come out in the wrong columns, without an error.
- **Evidence:** `SELECT * FROM small JOIN big ON small.k = big.k UNION ALL SELECT 7, 7, 7, 7` returns `1, 1001, 1, 100` instead of `1, 100, 1, 1001`. 9 of 3,583 random queries with correlated `WITH` fail with 'UnionAll node n11 child n10 col 0 type Int64 != output type Float64'.
- **Fix and regression test:** restore the order of the columns above a join that was built again. Keep the check. Test: the statement above, with equal and with different types.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) passes the same test

### F-003: Lists with more than about 8,190 values and long sums are refused

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:binder` / R-01
- **Location:** `src/sql/binder.rs:4918-4919`, `:4932` (`check_ast_expr_budget`)
- **Issue and failure scenario:** The new limits protect the stack, but they also count what does not need it. Each value of an `IN` list counts as a part of the expression, although a list is flat. So `IN` and `NOT IN` with 10,000 keys fail, also in `DELETE`, which is how many programs read or delete a batch of rows. In addition, a chain of 130 `+` or `||` counts as nested too deeply.
- **Evidence:** optimized build, 2 MiB of stack: `a IN (…)` with 10,000 values took 72 ms at `5035d3c`, and with 50,000 values 240 ms. Now both fail with 'expression complexity limit exceeded'. `a + a + …` with 300 terms worked, and now 130 terms fail with 'expression nesting too deep'. The report of the commit names the limits, but not that lists are affected.
- **Fix and regression test:** do not count constants in lists, or give lists a much higher limit of their own. Treat chains of `+` and `||` like those of `AND`. Test: 50,000 values in `SELECT` and `DELETE`, and 1,000 terms.
- **At HEAD:** **still there.** `main` (`f0f6a3f`) refuses the same statements. `docs/SQL.md` names both limits there

### F-004: Very long statements still end the process

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:binder` / R-01
- **Location:** `src/sql/binder.rs:2774` (`bind_set_expr`)
- **Issue and failure scenario:** The fix handles expressions, but not chains of `UNION`, which go one level deeper for each branch. For very long conditions, the limit is checked when the statement has already been parsed. It is refused, but the process still ends, presumably while the deep syntax tree is freed. All sessions are lost then.
- **Evidence:** optimized build, thread with 2 MiB: 300 `UNION ALL` work, and 1,000 end the process with `SIGABRT`. 20,000 `OR`s are refused, and 100,000 end the process.
- **Fix and regression test:** limit the number of set operations, and check the length of a statement before it is parsed. Test: 3,000 `UNION ALL` and 100,000 `OR`s must return an error.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) refuses both with an error

### F-005: Short statements that are not prepared take about a third longer

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:optimizer` / R-02
- **Location:** `src/sql/opt/mod.rs:28`
- **Issue and failure scenario:** The plan is checked after each step that changes it, now also in optimized builds. The report of the commit calls the cost negligible, but gives no measurement.
- **Evidence:** optimized builds, best of several hundred runs, `5035d3c` and then this commit: one row by key 25.6 and 33.2 µs, a join with a key 69 and 90 µs, 300 `UNION ALL` 12 and 29 ms. Prepared statements are as fast as before.
- **Fix and regression test:** check the plan once at the end in optimized builds. Test: a benchmark of short statements.
- **At HEAD:** not there any more. `main` (`f0f6a3f`) needs 7 and 14 µs

### F-006: The report says that no wrong results remain, but the comparison left out common forms

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / test-gap
- **Slice / Req ID:** `sub:tests-and-report` / R-03
- **Location:** `review/5035d3c/REMEDIATION_REPORT.md`, sections 1 and 15, `tests/sql_optimizer_tests.rs`
- **Issue and failure scenario:** The report declares the work ready because 819 of 819 queries agree with SQLite. But these queries did not show three common forms that fail: `LEFT JOIN` with `NOT BETWEEN`, a repeated `GROUP BY` column, and a join with `SELECT *` below `UNION ALL`. The first is F-002 in `review/5035d3c`, which the earlier review did not name.
- **Evidence:** `SELECT o.id FROM o LEFT JOIN p ON p.id = o.c AND p.id = 99 WHERE o.a NOT BETWEEN p.lo AND 3` still returns no row instead of row 1. For the others, see F-001 and F-002.
- **Fix and regression test:** keep the random comparison in the repository as a test, and add these forms.
- **At HEAD:** much better. `main` (`f0f6a3f`) returns the same as SQLite for all 21,454 queries

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-004 (Medium), `dom:security`: Very long statements still end the process. At HEAD: not there any more

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:plan-graph`: Repeated GROUP BY columns are now refused in optimized builds too. At HEAD: not there any more
- F-002 (Medium), `sub:optimizer`: The new check for UNION ALL turns only some wrong results into errors. At HEAD: not there any more
- F-003 (Medium), `sub:binder`: Lists with more than about 8,190 values and long sums are refused. At HEAD: still there
- F-005 (Low), `dom:concurrency-perf`: Short statements that are not prepared take about a third longer. At HEAD: not there any more
- F-006 (Low), `dom:testing`: The report says that no wrong results remain, but the comparison left out common forms. At HEAD: much better

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-002, F-006:** random queries compared with SQLite, with repeated `GROUP BY` columns, `SELECT *` from joins below `UNION ALL`, and `NOT BETWEEN` after `LEFT JOIN`.
- **F-003, F-004:** each kind of long statement with 1,000, 10,000 and 100,000 parts, in a thread with 2 MiB. It must return a result or an error.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `3952179`, debug build | 251 passed, 0 failed, 0 ignored |
| Random queries against SQLite in an optimized build: four seeds, 21,454 queries, 3,583 of them with subqueries in `ON` and with `WITH` and tables in `FROM` that refer to the outer query | 21,047 right, 10 wrong, 397 refused (388 F-001, 9 F-002). 2 of the wrong ones are `NOT BETWEEN` (F-002 in `review/5035d3c`), and 8 mix `INT` and `BIGINT` in `COALESCE` or `CASE` (F-011 in `review/281ef10`) |
| The same queries at `5035d3c` | 16,481 right, 105 wrong, 4,868 errors. 289 queries were right there and are refused now |
| Joins below `UNION`, `EXCEPT` and `INTERSECT` with a small and a large table | F-002 with `SELECT *`, otherwise right |
| 14 kinds of long statements with up to 100,000 parts | F-003, F-004 |
| Prepared statements after changes of tables, 18 kinds of materialized views, window frames, parameters | as at `5035d3c`. The crash for window frames with a very large distance is still there (F-009 in `review/5035d3c`) |

**Not verified**

- The cause of the crash with 100,000 `OR`s was not traced. That it happens while the syntax tree is freed is an assumption.
- The new estimates for joins were read, but not compared with real numbers of rows.
