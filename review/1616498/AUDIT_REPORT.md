# Audit report: `1616498`

**Record what the first steps of the planner reached**

- **Target:** `16164988b417c163789e3cb9173e27303374bbea` (2026-12-30 23:08:09 +0200), range `1616498^..1616498`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B6
- **Method:** read-only audit by the orchestrator without a reviewer, because the commit only changes documents. Done twice. The second time, each number was compared with the tables of B4 and B5
- **Audited at:** `72bf819`, and again at `d20b9b8`. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit records what the steps B1 to B5 reached. All its numbers agree with the measurements in `plans/planner_results.md`, and three missed goals are stated openly and stay unchecked. One checked box claims slightly more than the test shows.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:docs` | `plans/implementation_order.md` (+1/-1), `plans/planner_plan.md` (+6/-6), `plans/planner_results.md` (+16/-0), `specs/planner.md` (+1/-1), `specs/statistics.md` (+1/-1) | R-01 to R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The results of part B are recorded and agree with the measurements of B4 and B5 | `sub:docs` | Met | `plans/planner_results.md`, sections B4 to B6: 1.4 times, 1.8 to 2.3 ms, 0.26 and up to 0.9 ms | - |
| R-02 | A box is only checked if its goal was reached | `sub:docs` | Partial | Three missed goals stay open, `plans/planner_plan.md:190-194` | F-001 |
| R-03 | The status in the specs says what is implemented | `sub:docs` | Met | `specs/planner.md:3`, `specs/statistics.md:3` | - |

## 4. Canonical findings

### F-001: The box for the tests with `EXPLAIN` is checked, but none asserts the method that is chosen with `LIMIT`

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:docs` / R-02
- **Location:** `plans/planner_plan.md:192`
- **Issue and failure scenario:** The spec (`specs/statistics.md`, section 6) wants tests that show the chosen method for `LIMIT`, among others. `the_method_of_a_join_follows_its_cost` in `tests/sql_optimizer_tests.rs` only compares the printed cost of the lookups with and without `LIMIT 10`. If the cost is right but the wrong method is chosen, this test does not fail.
- **Evidence:** The case with the comment "Only the first orders are needed" has no `LIMIT` and expects `hash`. The part with `LIMIT` only uses `look_up_right_cost=`.
- **Fix and regression test:** call `join_methods` for the query with `LIMIT 10` and assert the method. At HEAD: applies, `tests/sql_optimizer_tests.rs:4547`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:docs`

## 6. High-leverage adversarial and differential tests to add

- The chosen method for `LIMIT 10`, and for `ORDER BY ... LIMIT 10`, where all rows are needed.

## 7. Validation results and unverified areas

No code changed, so no build or test was run for this commit.

**Not verified**

- The benchmarks were not repeated.
