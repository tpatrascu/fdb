# Audit report: `6b7bcbc`

**Record that FRT no longer needs its workaround**

- **Target:** `6b7bcbc144d6fdd5e6c6b97baa8914d96dadf0c4` (2026-12-31 04:22:14 +0200), range `6b7bcbc^..6b7bcbc`, without uncommitted changes
- **Plan / spec:** `plans/implementation_order.md` step 9, `specs/frt_improvements_9.md` section 4
- **Method:** read-only audit by the orchestrator without a reviewer, because the commit only changes documents. Done twice. The second time, each statement was compared with the table of measurements, which led to F-001
- **Audited at:** `72bf819`, and again at `d20b9b8`. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit records that FRT no longer needs its workaround, and corrects the text about reads by key. It is honest about the goal of 0.2 µs, which was not shown and stays unchecked. But it says that the joins take the same time without the workaround, and the measurements show two of six queries that are a third to almost a half slower. One reference is out of date today.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:docs` | `plans/implementation_order.md` (+1/-1), `plans/statistics_plan.md` (+1/-1), `plans/statistics_results.md` (+1/-1), `specs/frt_improvements_9.md` (+2/-2) | R-01 to R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The joins of FRT are measured with and without the workaround before it is removed, and the text says what was measured | `sub:docs` | Partial | They were measured, `plans/statistics_results.md:226-237`. The text does not agree with two rows | F-001 |
| R-02 | The workaround is removed in FRT | `sub:docs` | Met | FRT commit `16f2a78`, which is in its `main` | F-002 |
| R-03 | The goal for reads by key is reported as measured | `sub:docs` | Met | `plans/statistics_results.md:147`; the box in `plans/statistics_plan.md:294` stays open | - |

## 4. Canonical findings

### F-001: "Take the same time" does not agree with two of the six measured queries

- **Severity / Confidence / Category:** Medium / Confirmed for the numbers, the cause is not known / perf
- **Slice / Req ID:** `sub:docs` / R-01
- **Location:** `specs/frt_improvements_9.md:235`, the commit message, and the table at `plans/statistics_results.md:226-237`
- **Issue and failure scenario:** The spec now says that the joins were measured with and without the workaround "and take the same time". This is the reason why FRT removed it. But two queries were slower without it:

  | Query, ms | With the new fdb | And without the workaround | Slower by |
  | --- | --- | --- | --- |
  | Number of tasks in each list | 19 | 25 | 32 % |
  | Tasks with many votes and their lists | 8.6 | 12.4 | 44 % |

  The second one is also slower than before all changes (9.0 ms). If this is real, some apps lost time that nobody looks for, because the documents rule it out.
- **Evidence:** The numbers are medians of only three turns, without their spread. So this can be noise, but the documents do not say so.
- **Fix and regression test:** measure both queries again with more turns, in turns with and without the workaround, and compare their plans. Then write down the spread, or the difference.

### F-002: The documents name a branch of FRT that no longer exists

- **Severity / Confidence / Category:** Low / Confirmed / integration
- **Slice / Req ID:** `sub:docs` / R-02
- **Location:** `plans/implementation_order.md:27`, `specs/frt_improvements_9.md:235`
- **Issue and failure scenario:** Both say that the branch `fdb-plans` of FRT removes the workaround. The local clone of FRT has no such branch today, so a reader cannot find the change by that name, or see that it is already in `main`.
- **Evidence:** `git branch -a --list '*fdb-plans*'` in FRT returns nothing. The change is `16f2a78` ("store: leave it to fdb to plan again as tables grow").
- **Fix and regression test:** name the commit instead of the branch. No test is needed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:docs`
- F-002 (Low), `sub:docs`

## 6. High-leverage adversarial and differential tests to add

- The two queries of F-001 with and without the workaround, at least ten turns each, together with their plans.

## 7. Validation results and unverified areas

No code changed, so no build or test was run for this commit.

**Not verified**

- The measurements in FRT were not repeated, and its code was not audited.
