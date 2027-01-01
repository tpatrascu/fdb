# Audit report: `1cbbb70`

**vectorized_optimizer_dbsp_spine phase 3 plan comp 2 impl**

- **Target:** `1cbbb70691dbf531aff09b0b073120dfe43de3ce` (2026-12-04 22:15:35 +0200), range `1cbbb70^..1cbbb70`, without uncommitted changes
- **Plan / spec:** `progress/phase3_vectorized_push_pipelines.md` (Component 2, design decision 3), `specs/vectorized_optimizer_dbsp_spine_spec.md` §4.2
- **Method:** One auditor read the file and compared both evaluators with random expressions. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `1cbbb70`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds an evaluator that calculates expressions for whole columns. It must return exactly what the row evaluator returns. It nearly does: of 1,982,160 random expressions with matching types, 711 fail only in the new code, 43 miss an overflow error because of a wider type, and 9 return another value. Queries do not use it yet.

Two defects would make valid queries fail: NULL beside a large unsigned number (F-001), and invalid dates in rows that are not needed (F-002). Both are fixed in the current code. `IN` with a long list on an `INT` column is still 100 times slower there than on a `BIGINT` column (F-004).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 4 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:compile` | `src/exec/vec_expr.rs` (`VecExpr`, `ConstInSet`, `CompiledLike`, `is_fallible`), `src/sql/types.rs` | R-02, R-03 |
| `sub:evaluator` | `src/exec/vec_expr.rs` (`eval_*`, `cast_array`, tests) | R-01, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The same results as the row evaluator for arithmetic, comparisons, `CAST` and functions | `sub:evaluator` | Partial | all comparisons, casts and functions agree in the random test, also for NaN, -0.0 and the limits of integers | F-001, F-004, F-006 |
| R-02 | `AND`, `OR`, `CASE`, `COALESCE` and `IN` evaluate what can fail only for rows that need it | `sub:compile` | Partial | `src/exec/vec_expr.rs:828`. Arithmetic and casts are protected, and comparisons only in part | F-002, F-003 |
| R-03 | `LIKE` and `ILIKE` directly on the text, without copies | `sub:compile` | Partial | `src/exec/vec_expr.rs:392`. Simple patterns make no copies. Patterns with `_` or a `%` in the middle copy each text | F-005 |
| R-04 | Tests that compare both evaluators | `sub:evaluator` | Partial | 4 tests compare them, and all pass | F-007 |

## 4. Canonical findings

### F-001: Mixing unsigned and signed integers fails where one side is NULL

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:evaluator` / R-01
- **Location:** `src/exec/vec_expr.rs:1576-1577` (`eval_binary_arith`)
- **Issue and failure scenario:** `UINT64` with a signed type is calculated as `INT64`. The new code converts the whole column first and looks at NULL afterwards. So a large unsigned value causes an error although the other side is NULL and the result is NULL. One such row makes the whole query fail. The row evaluator looks at NULL first.
- **Evidence:** `u + i` with `u = 18446744073709551615` and `i = NULL`: NULL by row, 'integer 18446744073709551615 out of range for INT64' by column. The same for `-`, `*` and `%`. This is the most common difference in the random test.
- **Fix and regression test:** convert only rows where both sides have a value. Test: the largest value of each type next to NULL.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-002: Invalid dates in rows that should be skipped make the query fail

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:compile` / R-02
- **Location:** `src/exec/vec_expr.rs:915` (`is_fallible`), `:2546` (`eval_in_list`)
- **Issue and failure scenario:** `is_fallible` decides whether an expression may be evaluated for rows that do not need it. For `CASE x WHEN y`, it looks at `x` and `y`, but not at the comparison, which fails for a text that is not a date. `IN` has the same gap. So a check that should protect the comparison does not.
- **Evidence:** with the rows `(true, '1970-01-01')` and `(false, 'no date')`: `ok AND CASE ts WHEN s THEN true ELSE false END` is right by row, and fails by column with 'invalid TIMESTAMP literal'. `ts IN (TIMESTAMP …, s)` fails too, although the first value matches. `ok AND ts = s` is right.
- **Fix and regression test:** count comparisons between different types as fallible in both places. Test: the two expressions above.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-003: `CASE`, `COALESCE` and `AND` copy all columns of the batch for each branch

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:evaluator` / R-02
- **Location:** `src/exec/vec_expr.rs:1251` (`take_sub_batch`)
- **Issue and failure scenario:** To evaluate a branch only for some rows, the code copies these rows with all columns, although the branch may use one of them. With many columns, this is slower than the row evaluator that it replaces.
- **Evidence:** optimized build, `CASE` with 4 branches over 4,096 rows: 66 µs with 2 columns, 224 µs with 20, and 1,036 µs with 100. By row it takes about 380 µs in each case.
- **Fix and regression test:** copy only the columns that the branch uses. Test: the same measurement with 100 columns.
- **At HEAD:** not there any more. `main` (`c7646b8`) needs 82, 100 and 168 µs

### F-004: `IN` is slow if the values have another integer type than the column

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:compile` / R-01
- **Location:** `src/exec/vec_expr.rs:206` (`ConstInSet::try_compile`), `:2588`
- **Issue and failure scenario:** For a list of constants, the code builds a hash set, but uses it only if the column has exactly the type of the constants. Otherwise it compares the whole column with each value in turn. Integer constants in SQL are `BIGINT`, so this affects all `INT` columns.
- **Evidence:** optimized build, 1,000 values, 4,096 rows of an `INT` column: 62 µs with `INT` constants and 19,500 µs with `BIGINT` constants.
- **Fix and regression test:** convert the constants to the type of the column when the expression is compiled, and leave out those that do not fit. Test: both types must take about the same time.
- **At HEAD:** **still there.** In `main` (`c7646b8`), `SELECT COUNT(*) … WHERE c IN (1,000 values)` over 40,000 rows takes 70 ms for an `INT` column and 0.7 ms for a `BIGINT` column. `CAST(c AS BIGINT) IN (…)` avoids it

### F-005: `ILIKE` misses letters outside ASCII that are equal in lower case

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:compile` / R-03
- **Location:** `src/exec/vec_expr.rs:355-361` (`CompiledLike::matches`)
- **Issue and failure scenario:** If the pattern is ASCII, the text is compared with rules for ASCII only. But some other letters become ASCII in lower case, such as the Kelvin sign `K` and the Turkish `İ`. The row evaluator finds them. Only patterns with `%` on both sides do so here.
- **Evidence:** `'K' ILIKE 'k'` with the Kelvin sign: true by row, false by column. `'İ' ILIKE 'i%'` too.
- **Fix and regression test:** use the ASCII rules only if the text is ASCII as well. Test: both letters with all four forms of patterns.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-006: Mixed number types in `CASE` and `COALESCE` give another type than before

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:evaluator` / R-01
- **Location:** `src/exec/vec_expr.rs:2950` (`lossless_common_type`, `assemble_segments`)
- **Issue and failure scenario:** The row evaluator returns the value of the chosen branch in its own type. The new code converts all branches to one type, but only if more than one branch is used in the batch. So the type of a result can depend on which rows are in the same batch. For `FLOAT32`, the digits change as well.
- **Evidence:** `COALESCE(1.0 + c, …, c)` with a `FLOAT32` column: '1.1' by row, '1.100000023841858' by column. In the random test, 9 results have another value and 2,433 only another type, of 1,982,160 expressions.
- **Fix and regression test:** choose the type when the expression is compiled, and use it for every batch. Test: the same rows in one batch and in batches of one row.
- **At HEAD:** the two evaluators of `main` (`c7646b8`) still differ in the type, never in the value. SQL statements now get one type for all branches before they run (`unify_branch_types`)

### F-007: The comparison tests use only chosen examples

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / test-gap
- **Slice / Req ID:** `sub:evaluator` / R-04
- **Location:** `src/exec/vec_expr.rs:4187`
- **Issue and failure scenario:** The commit compares both evaluators in its tests, which is the right idea. But the expressions are written by hand, with few combinations. None of F-001, F-002, F-005 and F-006 is covered.
- **Evidence:** all tests pass, while a random test finds F-001 many times a second.
- **Fix and regression test:** add a test with random expressions and a fixed seed.
- **At HEAD:** better. `main` passes 2,333,320 random expressions without a wrong value

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:evaluator`: Mixing unsigned and signed integers fails where one side is NULL. At HEAD: not there any more
- F-002 (Medium), `sub:compile`: Invalid dates in rows that should be skipped make the query fail. At HEAD: not there any more
- F-003 (Medium), `dom:concurrency-perf`: `CASE`, `COALESCE` and `AND` copy all columns of the batch for each branch. At HEAD: not there any more
- F-004 (Medium), `dom:concurrency-perf`: `IN` is slow if the values have another integer type than the column. At HEAD: still there
- F-005 (Low), `sub:compile`: `ILIKE` misses letters outside ASCII that are equal in lower case. At HEAD: not there any more
- F-006 (Low), `sub:evaluator`: Mixed number types in `CASE` and `COALESCE` give another type than before. At HEAD: the two evaluators of `main` (`c7646b8`) still differ in the type, never in the value
- F-007 (Low), `dom:testing`: The comparison tests use only chosen examples. At HEAD: better

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-002, F-005, F-006:** random expressions over all types, with the limits of each type, NULL, NaN and letters outside ASCII. Both evaluators must return the same values, or both an error.
- **F-003, F-004:** measure both evaluators with 2 and 100 columns, and with lists of both integer types.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `1cbbb70`, debug build | 263 passed, 0 failed, 0 ignored |
| Random expressions in both evaluators, batches of 1 to 9 rows, types that fit | 1,982,160 expressions: 711 fail only by column (the 14 shortest are all F-001), 43 fail only by row and 2,433 have another type (F-006), and 9 have another value (F-006) |
| The same with types that do not fit and letters outside ASCII | 2,892,040 expressions: also F-005. `+` and `-` on a `BOOL` column with only NULL fail by column, and `SUBSTRING` of a number with NULL as start fails only by row. The binder should refuse both |
| Six chosen expressions | F-001, F-002, F-005 |
| Speed of `CASE` and `IN`, optimized build | F-003, F-004 |

**Not verified**

- Six small points come from the earlier review (`FINDINGS.md`) and were not tested again here: `is_fallible` is calculated again for each batch, constants in arithmetic become whole columns, `||` has no fast path, `AND` and `OR` copy parts of the expression that they do not use, `from_mir` panics if the list of columns is too short, and the public `into_array_inferred` is unused.
- Queries do not use the evaluator at this commit, so all tests call it directly.
