# Audit report: `e6e4a40`

**Measure how good the plans of joins are**

- **Target:** `e6e4a4098273e4bf983466a120e511df5a7b4a7f` (2026-12-30 21:31:35 +0200), range `e6e4a40^..e6e4a40`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B1
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The benchmark and the hidden setting that forces a method of joining work as planned. But both tools hide what they are best placed to find: the benchmark does not compare the results of the methods, and the random test drops errors that only a forced method gives.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:plan-bench` | `AGENTS.md` (+2/-1), `Cargo.toml` (+4/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+20/-0), `crates/fdb-query/src/sql/planner.rs` (+15/-5), `plans/planner_results.md` (+16/-0), `src/bin/plan-bench.rs` (+412/-0), `src/db/mod.rs` (+15/-1), `src/sql/stats.rs` (+5/-1), `tests/bench_tmp_tests.rs` (+3/-1), `tests/random_sql_tests.rs` (+37/-17) | R-01, R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `plan-bench` runs each query with each method, in a safe directory | `sub:plan-bench` | Partial | 38 queries, `local_tmp` at `src/bin/plan-bench.rs:168`; results are not compared | F-002 |
| R-02 | A hidden setting forces the method; SQL cannot reach it | `sub:plan-bench` | Met | `src/db/mod.rs:1506`, default `No` | - |
| R-03 | Random queries run with each method and give the same rows | `sub:plan-bench` | Partial | Rows are compared, errors are not | F-001 |

## 4. Canonical findings

### F-001: Errors that only a forced method gives are dropped

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:plan-bench` | **Req ID:** R-03
- **Location:** `tests/random_sql_tests.rs:1374`
- **Issue and concrete failure scenario:** A forced lookup fails with "PlanGraph validation failed", `IndexIdNotFound` or an error of lowering, while the normal plan works. The test passes. The caller treats "PlanGraph" errors as wrong (`:1249`) but never sees these. The test also never shows that a lookup was forced at all.
- **Evidence:** `:1368` gets the error, `:1369` only compares `Ok` with `Ok`, `:1374` (`get_or_insert`) only keeps the first result, that of `ForcedJoin::No`, and `:1376` returns it.
- **Recommended fix and test:** Return errors of planning and internal errors for every method. Count the plans with an index join, and check that there are some.
- **At HEAD:** Present at `tests/random_sql_tests.rs:1374`.

### F-002: The benchmark would report a method that loses rows as the best plan

- **Severity:** Low | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:plan-bench` | **Req ID:** R-01
- **Location:** `src/bin/plan-bench.rs:322`
- **Issue and concrete failure scenario:** A forced index join that returns too few rows is fast because of that, and the quality of the chosen plan is measured against it.
- **Evidence:** `:320-323` and `:333` ignore the result of `execute_prepared`.
- **Recommended fix and test:** Compare the number of rows of all plans in the warm-up, and fail if they differ.
- **At HEAD:** Present at `src/bin/plan-bench.rs:322`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Only the result of the plan that was not forced is returned | F-001 | `dom:testing` |
| 2 | The results of the measured plans are ignored | F-002 | `dom:testing` |

## 6. High-leverage adversarial and differential tests to add

- For each forced method, check that an index join appears in some plans, and in none with `Hash`.
- Put a wrong residual into the index join on purpose, and check that the random test fails.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The numbers of the benchmark were not repeated.
