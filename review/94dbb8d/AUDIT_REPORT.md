# Audit report: `94dbb8d`

**Plan prepared joins again when their tables have changed (FI-52)**

- **Target:** `94dbb8db3682fdf08dd2ba780ee4d8c385caae99` (2026-12-31 02:51:34 +0200), range `94dbb8d^..94dbb8d`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step C2, `specs/frt_improvements_9.md` FI-52, `specs/statistics.md` ST-5 and ST-10
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Prepared joins follow the editions of their tables, and recursions keep their plan. No wrong result was found. The rule for materialized views compares the number of entries in the runs of the view, and not its rows. So a view that shrinks looks as if it had grown, and the rule "half as many rows" does not work until its runs are merged. The test for this rule passes without the code that it is meant to test.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:replan-joins` | `crates/fdb-query/src/sql/planner.rs` (+2/-6), `docs/SQL.md` (+1/-1), `docs/SQL_INTERNALS.md` (+2/-2), `plans/implementation_order.md` (+1/-1), `plans/statistics_results.md` (+13/-0), `specs/frt_improvements_9.md` (+1/-1), `specs/statistics.md` (+1/-1), `src/db/mod.rs` (+1/-1), `src/db/statistics.rs` (+2/-2), `src/sql/mod.rs` (+3/-0), `src/sql/prepared.rs` (+42/-4), `src/sql/statement_plan.rs` (+7/-1), `src/sql/stats.rs` (+25/-11), `tests/prepared_statement_tests.rs` (+134/-5) | R-01, R-02, R-03, R-04, R-05, R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Joins follow the editions of all tables whose sizes were asked for | `sub:replan-joins` | Met | `crates/fdb-query/src/sql/planner.rs:210-215`, `src/sql/stats.rs:103-111` | - |
| R-02 | Recursions keep their plan for data, and still follow indexes | `sub:replan-joins` | Met | `src/sql/stats.rs:108` drops only the edition | - |
| R-03 | Views: twice the rows at once, half at most every 10 s, below 64 counts as 64 | `sub:replan-joins` | Partial | Rule right, but the number compared is not the rows | F-001, F-002 |
| R-04 | The plan remembers when it was made, for the 10 s | `sub:replan-joins` | Met | `src/sql/statement_plan.rs:620`; not renewed after a failure | F-003 |
| R-05 | Views that are dropped, replaced, evicted or without contents: today's errors, no loop | `sub:replan-joins` | Met | `rows_of_view` returns `None`, the plan counts as current, then the usual errors | - |
| R-06 | No storm of new plans; a failure is remembered | `sub:replan-joins` | Met | `src/sql/prepared.rs:266-277`, with one gap | F-003 |
| R-07 | Five joins and one with a view equal a new statement while tables grow | `sub:replan-joins` | Met | `joins_follow_tables_that_grow` compares plan, rows and `rows_scanned` | - |

## 4. Canonical findings

### F-001: Deleting from a view counts as growth

- **Severity:** Medium | **Confidence:** Confirmed (count and trigger); likely (slower plan) | **Category:** bug | **Slice:** `sub:replan-joins` | **Req ID:** R-03
- **Location:** `src/sql/stats.rs:38`
- **Issue and concrete failure scenario:** A join was planned while the view `picked` had 20,000 rows. `DELETE FROM source` empties it in one commit. The number is now 40,000, the entries plus their retractions, so the join is planned again at once for 40,000 rows although the view is empty. An `UPDATE` of all rows gives 60,000 entries for 20,000 rows. The rule for half as many rows cannot apply before the runs are merged, and if nothing is committed afterwards, the wrong number stays. The likely effect is a hash join that reads the other table completely. In the other direction, equal rows are one entry with a weight, so a view such as `SELECT list FROM tasks` can grow 100 times without a new plan.
- **Evidence:** A commit adds a run with retractions to level 0, which is merged from the fourth run on (`LEVEL_FANOUT` is 4). `SpineRun::row_count` is the number of physical entries (`spine/run.rs:231`), `rows_of_view` adds them up (`stats.rs:38`), and `ViewRead::other_rows` compares the sum (`prepared.rs:193`). ST-10 defines the estimate in this way and a comment admits the double count. This commit is the first to decide with it whether a view has grown or shrunk, and `docs/SQL.md:1196` promises a new plan for half as many rows.
- **Recommended fix and test:** Keep the sum of the weights for each run, which is known when it is written, and compare the net sum. Test: delete 90 % of a view in one commit; the number falls, and no new plan comes at once.
- **At HEAD:** Present at `src/sql/stats.rs:32-38` and `src/sql/prepared.rs:205-212`.

### F-002: "A smaller view has to wait" passes without the delay

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:replan-joins` | **Req ID:** R-03, R-04
- **Location:** `tests/prepared_statement_tests.rs:555-558`
- **Issue and concrete failure scenario:** If `planned_at.elapsed() >= EDITION_DELAY` is removed, the test still passes. The results document lists the behaviour as shown.
- **Evidence:** The view has runs with 100 and 19,900 entries. The `DELETE` adds a third one with 19,900 retractions, which is not merged. The sum is 39,900, so neither "at least 40,000" nor "at most 10,000" applies. No test covers the 10 seconds, a new plan after them, or the limit of 64 rows for views.
- **Recommended fix and test:** Fix F-001 or force a merge first, and check that the number is small. Then check that the plan stays before the 10 seconds and changes after them, with a clock that the test sets.
- **At HEAD:** Present at the same lines.

### F-003: A view that grows while planning fails is remembered with the wrong size

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:replan-joins` | **Req ID:** R-04, R-06
- **Location:** `src/sql/prepared.rs:272-276`
- **Issue and concrete failure scenario:** A view grows from 100 to 200 rows, and planning fails for a passing reason such as `MemoryLimitExceeded`. Meanwhile the view reaches 5,000 rows. 5,000 is remembered as known, so the next attempt only comes at 10,000. Also, `planned_at` stays old, so a view that has shrunk is tried again without the 10 seconds as long as planning fails.
- **Evidence:** `:253` reads the tables before planning, "so that nothing that changes meanwhile is missed". Views are read at `:273`, after `plan_again` at `:264`.
- **Recommended fix and test:** Read `other_rows` of the views together with the tables, and remember the time of the last attempt.
- **At HEAD:** Present at `src/sql/prepared.rs:336-340`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | The rows of a view are counted as entries of its runs, without their weights | F-001 | `sub:replan-joins` |
| 2 | The test does not reach the rule that it names | F-002 | `dom:testing` |
| 3 | After a failed planning, views are read later than tables | F-003 | `sub:replan-joins` |

## 6. High-leverage adversarial and differential tests to add

- Property: random inserts, updates and deletes in the source of a view. A new plan only comes if `COUNT(*)` of the view has doubled or halved.
- An in-memory view is evicted, revoked or dropped between two executions while a joined table gets a new edition: the same error as without the edition, and no loop.
- Planning fails once while the view grows: the next execution plans again.
- Eight threads share a join of two views and a table while these are filled and emptied: same rows as `prepare_unoptimized`, and a bounded number of new plans.
- Joins of temporary with permanent tables, and `UPDATE ... FROM` and `MERGE` with a view, from empty tables on: the plan equals that of a new statement.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- The rights of a user are compared before any view is read, so the number of rows is not exposed.
- `rows_of_view` reads the latest output and not the snapshot of a transaction. It only affects estimates.
- Checking a view does not count as a use of it, so it does not keep an unused view alive.

**Not verified**

- From which number on a join changes its method because of F-001. This depends on constants of the cost model.
- Whether joins with temporary tables equal those of a new statement. The code looks right, but only statements on one temporary table are tested.
