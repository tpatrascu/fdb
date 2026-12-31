# Audit report: `ce6de1f`

**Tell 0.0 from -0.0 when comparing expressions of a query**

- **Target:** `ce6de1f62741032b0b89489176fe7a648e299a6d` (2026-12-28 04:12:57 +0200), range `ce6de1f^..ce6de1f`, without uncommitted changes
- **Plan / spec:** none; from the commit message (found by random queries for `plans/frt_improvements_7_plan.md` P3)
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Expressions of the optimizer now tell `0.0` from `-0.0`, and treat `NaN` as equal to itself, like comparisons in SQL. But the binder works on another kind of expression before that, and still compares it in the old way. So the same mistake remains for aggregates and `GROUP BY`, and one query returns a wrong value because of it.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:float-literals` | `crates/fdb-query/src/sql/ir/mod.rs` (+135/-2), `crates/fdb-query/src/types.rs` (+1/-1), `tests/random_sql_tests.rs` (+24/-0) | R-01, R-02 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Literals in expressions of a query are compared like SQL compares them, wherever equal expressions are merged | `sub:float-literals` | Partial | `MirExpr` is right (`crates/fdb-query/src/sql/ir/mod.rs:180-192`), `HirExpr` is not | F-001 |
| R-02 | `f >= -0.0 AND f >= 0.0` keeps both conditions, and a view of `f IN (0.0, -0.0)` is complete | `sub:float-literals` | Met | Same place, with tests in `tests/random_sql_tests.rs` | - |

## 4. Canonical findings

### F-001: The binder still takes `0.0` and `-0.0` for the same, and `NaN` for different from itself

- **Severity:** Medium | **Confidence:** Confirmed (reproduced at HEAD) | **Category:** missing-req | **Slice:** `sub:float-literals` | **Req ID:** R-01
- **Location:** `crates/fdb-query/src/sql/binder/aggregate.rs:4`
- **Issue and concrete failure scenario:** Table `t(f DOUBLE)` has one row with `NULL`. `SELECT MIN(COALESCE(f, DOUBLE '0.0')), MIN(COALESCE(f, DOUBLE '-0.0')) FROM t` returns `0` and `0`. The second value should be `-0`, which the same aggregate returns if it stands alone. And `SELECT COALESCE(f, DOUBLE 'NaN') FROM t GROUP BY COALESCE(f, DOUBLE 'NaN')` is refused with "must appear in GROUP BY". A plain `-0.0` is not affected, because it is bound as a minus and `0.0`. The code of the binder is older than this commit, which fixed the same mistake one step later and missed this one.
- **Evidence:** `push_or_find_agg` compares with `==` (`aggregate.rs:4`), and so does `hir_expr_eq_at_depth` for literals (`:151`). `HirExpr` derives `PartialEq` (`binder/hir.rs:358`), so the comparison of `f64` decides. Both queries were run at HEAD with the results above.
- **Recommended fix and test:** Compare literals of `HirExpr` with `OrdValue::cmp_value`, and also in `hir_expr_eq_at_depth`. Test both queries.
- **At HEAD:** Present at the same lines.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Expressions of the binder still use the derived comparison of `Value` | F-001 | `sub:float-literals` |

## 6. High-leverage adversarial and differential tests to add

- Both queries of F-001, also as materialized views.
- A correlated subquery in `HAVING` with a `NaN` literal in the key of the group.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Nothing beyond what section 7 lists.
