# Audit report: `c83dfbb`

**Let a complete unique key win over an empty index (FI-51)**

- **Target:** `c83dfbb4bdf040c8444e5837934ce8e31d77e2f3` (2026-12-30 18:32:53 +0200), range `c83dfbb^..c83dfbb`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md`, `specs/planner.md` (choice between indexes)
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

A small change that does what it says. Only the comparison between indexes uses at least one match, and the costs that decide between index and scan are not touched.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:index-choice` | `crates/fdb-query/src/sql/opt/access_path.rs` (+63/-2), `docs/INDEXES.md` (+2/-2), `docs/SQL.md` (+2/-0), `docs/SQL_INTERNALS.md` (+4/-4), `plans/frt_improvements_9_results.md` (+18/-0), `plans/implementation_order.md` (+2/-2), `specs/frt_improvements_9.md` (+1/-1), `tests/sql_index_tests.rs` (+76/-0) | R-01, R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Estimates below one match are equal when indexes are compared | `sub:index-choice` | Met | `crates/fdb-query/src/sql/opt/access_path.rs:172-174` | - |
| R-02 | Only the comparison changes | `sub:index-choice` | Met | `AccessCost` untouched; estimates that are not finite become unknown (`:155`) | - |
| R-03 | Tests for both orders of the indexes | `sub:index-choice` | Met | `tests/sql_index_tests.rs:1622-1633` and unit tests | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Estimates of NaN, infinity and none, mixed with a complete unique key, in every order of the indexes.
- Two complete unique keys on an empty table: the choice stays the same after reopening.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Nothing beyond what section 7 lists.
