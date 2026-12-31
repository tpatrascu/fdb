# Audit report: `cb1d3d4`

**Know the rows of views, and of joins over keys (ST-10, ST-11)**

- **Target:** `cb1d3d4ed37b895eb31cc333c98769152d27aa24` (2026-12-30 22:23:38 +0200), range `cb1d3d4^..cb1d3d4`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B3, `specs/statistics.md` ST-10 and ST-11
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The rows of views and the new formula for joins are implemented as specified. But for keys of several columns that depend on each other, the formula gives far fewer rows than the rule for unique keys that it replaced. The shape `(space, id)` that FRT uses for its keys has this problem. A small example gives 4,697 instead of 50,000 rows. `ac497c7` later chooses the method of a join by this number.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:join-estimates` | `crates/fdb-query/src/sql/ir/mod.rs` (+3/-0), `crates/fdb-query/src/sql/opt/join_order.rs` (+8/-8), `crates/fdb-query/src/sql/opt/stats.rs` (+217/-36), `docs/SQL_INTERNALS.md` (+2/-2), `plans/planner_results.md` (+19/-0), `src/exec/storage/mod.rs` (+4/-0), `src/sql/stats.rs` (+71/-1) | R-01, R-02, R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Rows of a materialized view as the estimate; 100 if not known | `sub:join-estimates` | Met | `src/sql/stats.rs:274-293` | - |
| R-02 | `l * r / max(D_l, D_r)`, a unique key limits the rows, outer joins and unknown keys | `sub:join-estimates` | Partial | As specified, but wrong for keys that depend on each other | F-001 |
| R-03 | Never NaN or infinite | `sub:join-estimates` | Met | Divisors are at least 1; an empty side returns 0 first | - |
| R-04 | Circuits of views keep their former estimates | `sub:join-estimates` | Met | `src/sql/stats.rs:315` | - |

## 4. Canonical findings

### F-001: Joins over a complete unique key can be estimated far too small

- **Severity:** Medium | **Confidence:** Confirmed (reproduced at HEAD) | **Category:** perf | **Slice:** `sub:join-estimates` | **Req ID:** R-02
- **Location:** `crates/fdb-query/src/sql/opt/stats.rs:1238`
- **Issue and concrete failure scenario:** `lists` has 1,000 rows, the key `(space, id)`, and 10 spaces, and each `id` is in one space only. `tasks` has 50,000 rows. For `l.space = t.space AND l.id = t.list`, the estimate is about 5,000 rows, but each task has its list, so there are 50,000. Before this commit, the rule for unique keys gave exactly 50,000. With a third table, the factors of two tables on one side are multiplied without a limit: 5 instead of 100,000 rows, by the formula. Another order of the joins gives the right number, so the planner prefers the wrong one, and plans the next joins for 5 rows.
- **Evidence:** `distinct` multiplies the distinct values of the columns and only limits them by the rows of the table (`:1238-1251`). `matches` divides by the larger of the two sides (`:1256-1257`), here 10,000 for `tasks`. `estimate_join_rows` uses a unique key only to lower the result (`:1299`). Run at HEAD with the tables above: `COUNT(*)` is 50,000, and `EXPLAIN LOGICAL` says `est_rows=4696.5`.
- **Recommended fix and test:** If one side has a unique key over the columns, divide by the rows of its table without filters. This also limits the product over several tables. Add both examples to `filters_and_all_key_columns_count_in_join_estimates`, whose last case with two columns expects such a low number today.
- **At HEAD:** Present at `crates/fdb-query/src/sql/opt/stats.rs:1359-1377`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Distinct values of several columns are multiplied, although a unique key says how many there are | F-001 | `sub:join-estimates` |

## 6. High-leverage adversarial and differential tests to add

- A foreign key of two columns where the second decides the first: the estimate is within a factor of 2.
- The same join of three tables in all orders: the estimates agree.
- A view without contents, an evicted one, and one that was created again under the same name: 100 rows or the new number, and no error.
- `EXPLAIN DBSP` of a join of two `VALUES` lists with a table, before and after this commit.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The slowdown of a real query because of F-001 was not measured.
- Pairs of keys are now put on the right side for circuits too. This could change estimates between `VALUES` lists or recursive results in views. No view that changes was found.
