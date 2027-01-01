# Audit report: `b2225e7`

**fix review/1cbbb70/**

- **Target:** `b2225e7edcadbc68c8777989ca65f93c45243014` (2026-12-05 17:55:45 +0200), range `b2225e7^..b2225e7`, without uncommitted changes
- **Plan / spec:** `review/1cbbb70/FINDINGS.md` and `review/1cbbb70/REMEDIATION_PLAN.md` (17 findings on `1cbbb70`)
- **Method:** One auditor read all changes, repeated the earlier tests and compared both evaluators and `LIKE` with random input. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `b2225e7`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit fixes the findings on the column evaluator, and the fixes work. NULL is now looked at before the conversion of large unsigned numbers, branches protect comparisons that can fail, and `LIKE` and `ILIKE` agree with a separate model for all letters.

In a debug build, 2,393,560 random expressions gave no other value and no other error than the row evaluator. In `1cbbb70`, 763 of 1,982,160 did. Two small gaps remain (F-001, F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:compile` | `src/exec/vec_expr.rs` (`compile`, `CompiledVecExpr`, `ConstInSet`), `src/sql/expr/like.rs`, `src/sql/expr.rs`, `src/sql/planner.rs` | R-02, R-03, R-04 |
| `sub:evaluator` | `src/exec/vec_expr.rs` (`eval_*`), `src/exec/vec_expr/tests/differential.rs`. Also settings for other agents in `.codex/`, without effect on the program | R-01, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The same values and errors as by row, for all types | `sub:evaluator` | Partial | no difference in the debug build. 476 in an optimized build, all with NaN | F-001, F-002 |
| R-02 | What can fail is evaluated only for rows that need it, also in comparisons | `sub:compile` | Met | `ok AND CASE ts WHEN s …` and `ts IN (ts, s)` are right now | – |
| R-03 | `LIKE` and `ILIKE` have the same rules in both evaluators | `sub:compile` | Met | `src/sql/expr/like.rs:97`. 3,862,720 comparisons with a model, 0 wrong | – |
| R-04 | Properties are calculated once, and branches copy only the columns that they use | `sub:compile` | Met | `src/exec/vec_expr.rs:625`. `CASE` with 100 columns takes 826 µs instead of 1,795 µs | – |
| R-05 | Tests that compare both evaluators for all types | `sub:evaluator` | Met | `src/exec/vec_expr/tests/differential.rs`, 9 new tests. They leave out F-002 | – |

## 4. Canonical findings

### F-001: The number type of `CASE` and `COALESCE` still depends on the batch

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:evaluator` / R-01
- **Location:** `src/exec/vec_expr.rs:2697` (`assemble_segments`), `:2679`
- **Issue and failure scenario:** The commit converts the branches to one type only for the result of the whole expression. Inside an expression, and if only one branch is used in a batch, each value keeps the type of its branch. So the type can change with the rows that happen to be in the same batch.
- **Evidence:** In two random tests, 1,058 of 973,440 and 1,620 of 1,420,120 results have another number type than by row. No value differs.
- **Fix and regression test:** choose the type when the expression is compiled. Test: the same rows in one batch and in batches of one row.
- **At HEAD:** no wrong results. SQL statements now get one type for all branches before they run (`unify_branch_types`)

### F-002: The sign of NaN from a calculation is not defined, but comparisons use it

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:evaluator` / R-01
- **Location:** `src/exec/vec_expr.rs:1436` (`eval_binary_arith`), `src/exec/vec_expr/tests/differential.rs:52`
- **Issue and failure scenario:** `inf - inf` gives NaN, and the processor sets its sign. Comparisons, sorting and groups treat NaN with and without the sign as different values. In an optimized build, the two evaluators can return different signs, so they can also disagree on `=`, `<` and `IN`. The new comparison test leaves this case out on purpose. The old code had the same problem.
- **Evidence:** 13,570,240 random expressions in an optimized build: 465 other values, 3 missing and 8 extra errors, all with NaN. In SQL, for a row with `a = inf`, `a - a = CAST('NaN' AS DOUBLE PRECISION)` is false, `a - a < 5.0` is true, and `GROUP BY a - a` makes two groups of NaN.
- **Fix and regression test:** give NaN from calculations one fixed sign. Test: `inf - inf` and `inf * 0` in both evaluators, compared with the constant.
- **At HEAD:** **still there** (`c7646b8`), with the same SQL results. The document describes the order of NaN with and without sign, but not which one a calculation returns

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:evaluator`: The number type of `CASE` and `COALESCE` still depends on the batch. At HEAD: no wrong results
- F-002 (Low), `sub:evaluator`: The sign of NaN from a calculation is not defined, but comparisons use it. At HEAD: still there (`c7646b8`), with the same SQL results

## 6. High-leverage adversarial and differential tests to add

- **F-001:** evaluate the same rows in one batch and one by one, and compare the types as well.
- **F-002:** use infinite values in the random tests, in an optimized build.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `b2225e7`, debug build | 331 passed, 0 failed, 0 ignored |
| Random expressions in both evaluators, debug build | 973,440 and 1,420,120 expressions: no other value or error (F-001) |
| The same in an optimized build | 13,570,240 expressions: 476 differences, all with NaN (F-002) |
| `LIKE` and `ILIKE` against a model, with letters outside ASCII | 3,862,720 comparisons, 584,545 matches, 0 wrong. The slowest pattern takes 431 µs for 3,000 letters |
| 21,454 random SQL queries, compared with `35ca13c` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |
| `CASE` with 4 branches over 4,096 rows, optimized build, before and after | 2 columns: 112 and 110 µs. 20 columns: 361 and 215 µs. 100 columns: 1,795 and 826 µs |
| Long chains of `+`, `||`, `OR` and nested `CASE` in a thread with a stack of 2 MiB, debug build | the same limits before and after: the process ends at 100 times `+` or `||`. `main` refuses such queries with an error |
| `IN` with 1,000 `BIGINT` values on an `INT` column | still slow (41.2 ms instead of 0.1 ms), see F-004 in the report on `1cbbb70`. The review that this commit answers does not name it |

**Not verified**

- The plan leaves one point open: patterns with many `_` and letters outside ASCII can still cost more than necessary.
