# Audit report: `a448bbf`

**Derive filters through join keys**

- **Target:** `a448bbfacf3e6d4d19cf1616b70c81f44f9eafc1` (2026-12-28 05:33:42 +0200), range `a448bbf^..a448bbf`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_7_plan.md` phase P3, `specs/frt_improvements_7.md`
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Conditions are carried over a join to the other side only where that is allowed: not for outer sides, `NOT IN`, or different types. One comparison does not follow the plan, and a query on `NaN` values with different signs loses rows because of it.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:derived-filters` | `crates/fdb-query/src/sql/ir/mod.rs` (+19/-5), `crates/fdb-query/src/sql/opt/derive.rs` (+412/-0), `crates/fdb-query/src/sql/opt/mod.rs` (+11/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+28/-2), `crates/fdb-query/src/sql/planner.rs` (+9/-0), `docs/OPERATIONS.md` (+3/-2), `docs/RUST_API.md` (+1/-1), `docs/SQL_INTERNALS.md` (+22/-2), `docs/STORAGE_FORMAT.md` (+3/-2), `plans/frt_improvements_7_results.md` (+20/-0), `src/db/tests/view_checkpoint.rs` (+47/-1), `src/db/view_recovery.rs` (+15/-2), `src/db/view_replication.rs` (+9/-6), `src/dbsp/checkpoint.rs` (+20/-11), `tests/derived_filter_tests.rs` (+566/-0) | R-01, R-02, R-03, R-04, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Only for joins where it changes nothing | `sub:derived-filters` | Met | `crates/fdb-query/src/sql/opt/derive.rs:123,193,287` | - |
| R-02 | `NULL`, `NaN` and `-0.0` as the join treats them; compare with the total order of `OrdValue` | `sub:derived-filters` | Partial | Compared as debug text | F-001 |
| R-03 | It ends, also with cycles | `sub:derived-filters` | Met | At most twice as many rounds as joins | - |
| R-04 | Shown in `EXPLAIN`, and conditions of rights do not leak | `sub:derived-filters` | Met | `derive.rs:74`; users cannot run `EXPLAIN` | - |
| R-05 | A view whose layout changes is computed again; real damage is still an error | `sub:derived-filters` | Met | `src/dbsp/checkpoint.rs:475` | - |

## 4. Canonical findings

### F-001: A query loses rows if a union has one branch for `NaN` and one for `-NaN`

- **Severity:** Medium | **Confidence:** Confirmed (reproduced at HEAD) | **Category:** bug | **Slice:** `sub:derived-filters` | **Req ID:** R-02
- **Location:** `crates/fdb-query/src/sql/opt/derive.rs:92`
- **Issue and concrete failure scenario:** `SELECT * FROM (SELECT f FROM a WHERE f = DOUBLE 'NaN' UNION ALL SELECT f FROM a WHERE f = DOUBLE '-NaN') u JOIN b ON b.f = u.f`. Both tables have one row of each kind. There should be 2 rows, but the query returns 1, because the condition `b.f = NaN` is derived for all of `u`. Such values are rare in practice, so this is not a higher severity.
- **Evidence:** `text` formats the expression with `{:?}` (`:92`), and both conditions become the same key, so the condition counts as one of all branches of the union. `EXPLAIN LOGICAL` at HEAD shows `Scan [table=b, derived=[(c5(f) = NaN)]]`. The union alone has 2 rows. The plan says: "Compare filters with the total order of `OrdValue`".
- **Recommended fix and test:** Make the key from the encoded value or from `OrdValue`. Test the query with and without this phase.
- **At HEAD:** Present, the file has not changed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Conditions are compared as debug text, which is the same for both signs of `NaN` | F-001 | `sub:derived-filters` |

## 6. High-leverage adversarial and differential tests to add

- Random joins with this phase on and off, over `NaN`, `-NaN`, `-0.0`, `NULL` and `IS NOT DISTINCT FROM`.
- `UNION ALL` with branches whose conditions are almost the same.
- A stored view with a `LIMIT`, ties and a slot, opened again with another layout: the slot and the view agree.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- If a view is computed again because of another layout while its log of changes is complete, the log is kept. If the new plan breaks ties below a `LIMIT` in another way, subscribers could keep other rows than the view. No pair of plans that differs like this was found.
