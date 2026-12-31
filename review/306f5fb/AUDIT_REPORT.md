# Audit report: `306f5fb`

**Decide the method of a join before lowering it**

- **Target:** `306f5fbad1708584d7dc9b16aa3999c48f2f73a1` (2026-12-30 21:51:35 +0200), range `306f5fb^..306f5fb`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B2, `specs/planner.md` PL-18
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

The choice of the method of a join moves from the planner into a last phase of the optimizer. The rules were compared with the old code line by line and are the same.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:join-method-ir` | `crates/fdb-query/src/dbsp/circuit/checkpoint.rs` (+3/-0), `crates/fdb-query/src/sql/ir/inline.rs` (+2/-0), `crates/fdb-query/src/sql/ir/lower.rs` (+4/-0), `crates/fdb-query/src/sql/ir/lower/work.rs` (+1/-0), `crates/fdb-query/src/sql/ir/mod.rs` (+56/-0), `crates/fdb-query/src/sql/ir/validate.rs` (+116/-3), `crates/fdb-query/src/sql/opt/decorrelate.rs` (+26/-0), `crates/fdb-query/src/sql/opt/join_order.rs` (+13/-0), `crates/fdb-query/src/sql/opt/mod.rs` (+8/-1), `crates/fdb-query/src/sql/opt/physical/join.rs` (+253/-0), `crates/fdb-query/src/sql/opt/physical/mod.rs` (+46/-0), `crates/fdb-query/src/sql/opt/rewrite.rs` (+11/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+4/-0), `crates/fdb-query/src/sql/planner.rs` (+93/-356), `docs/INDEXES.md` (+6/-6), `docs/SQL_INTERNALS.md` (+31/-13), `plans/planner_results.md` (+13/-0), `tests/sql_optimizer_tests.rs` (+32/-1) | R-01, R-02, R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Same plans as before | `sub:join-method-ir` | Met | Residuals, key types, ranking, sides and stamps compared with the old `lower_join`; phase at `crates/fdb-query/src/sql/opt/mod.rs:155` | - |
| R-02 | `validate` checks the method | `sub:join-method-ir` | Met | `sql/ir/validate.rs:381-425`; the phase runs last | - |
| R-03 | Joins in a recursion and circuits have no fixed method | `sub:join-method-ir` | Met | `opt/physical/mod.rs:39`, `dbsp/view_plan.rs:218`, `circuit/checkpoint.rs:732` | - |
| R-04 | An index that is gone gives `IndexIdNotFound` | `sub:join-method-ir` | Met | `sql/planner.rs:2573-2575` | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Random graphs with each forced method: `validate` accepts them, and the rows are those of the hash join.
- A join in an inner recursion that only reads the outer one has no fixed method.
- A scan that two joins share is never the inner side of a lookup.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- `validate` does not check that the index exists, as the results say. The planner reports it later.
- The claim that 351 lines of plans are equal was not repeated.
