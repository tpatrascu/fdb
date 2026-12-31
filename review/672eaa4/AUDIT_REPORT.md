# Audit report: `672eaa4`

**Use indexes for LIMIT views again (P2)**

- **Target:** `672eaa41a65be0550a4caa840db5815561578225` (2026-12-28 21:37:57 +0200), range `672eaa4^..672eaa4`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P2 (correction)
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

Views with a LIMIT can again be filled through an index if that is cheaper. The change is small and right.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:limit-seed-index` | `plans/frt_improvements_8_results.md` (+8/-2), `src/db/views.rs` (+27/-13), `tests/view_recovery_tests.rs` (+3/-3) | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Use an index for the first rows if it costs less than the engine's read | `sub:limit-seed-index` | Met | `src/db/views.rs:2032,2081` | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- One test on each side of the limit of the cost, which checks which reader ran, and that the rows are the same. The commit only changes an existing test.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Nothing beyond what section 7 lists.
