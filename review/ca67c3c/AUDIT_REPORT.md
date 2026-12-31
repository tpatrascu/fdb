# Audit report: `ca67c3c`

**Recognise known rows of a recursion faster (PL-18)**

- **Target:** `ca67c3c26ffce753b1f506f6e5d1ee4491060190` (2026-12-30 21:15:26 +0200), range `ca67c3c^..ca67c3c`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B6, `specs/planner.md` (recursion)
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

The set of rows that a recursion has seen gets a fast form for numbers. The reviewer traced NULL rows, several workers, the limit of memory and the change to the slower store, and found no way to lose a row or to return one twice.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:recursion-seen` | `Cargo.lock` (+1/-0), `crates/fdb-query/Cargo.toml` (+1/-0), `crates/fdb-query/src/exec/pipeline/keyed_state.rs` (+9/-0), `crates/fdb-query/src/exec/pipeline/mod.rs` (+1/-0), `crates/fdb-query/src/exec/pipeline/recursive.rs` (+40/-46), `crates/fdb-query/src/exec/pipeline/seen.rs` (+537/-0), `docs/EXECUTION.md` (+1/-1), `plans/implementation_order.md` (+1/-1), `plans/planner_plan.md` (+3/-3), `plans/planner_results.md` (+53/-0), `specs/planner.md` (+1/-1), `tests/graph_sql_tests.rs` (+243/-6), `tests/layer_tests.rs` (+1/-1) | R-01, R-02, R-03, R-04, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `NumberSet` for rows of numbers, with the same result as before | `sub:recursion-seen` | Met | `crates/fdb-query/src/exec/pipeline/seen.rs:28-80,127-153` | - |
| R-02 | Rows with NULL are separated, and each row counts exactly once | `sub:recursion-seen` | Met | `seen.rs:308` | - |
| R-03 | Memory is reserved before growing; a full set moves to the spilling store | `sub:recursion-seen` | Met | `seen.rs:223`, `:362` holds the lock during the whole move | - |
| R-04 | Results, `max_recursion_rounds` and other limits stay the same | `sub:recursion-seen` | Met | `seen.rs:380`, `recursive.rs:945` | - |
| R-05 | `unsafe` and atomics | `sub:recursion-seen` | Met | No `unsafe`; relaxed atomics only count | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Rows with and without NULL, 7 workers, and a limit that is reached in the middle of a batch: same rows as without a limit.
- Cancel while rows move to the spilling store: all memory is given back.
- `UNION` of `UBIGINT` values above the largest `BIGINT` with negative `BIGINT` values.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The memory limit of one existing test (`eng10_explain_analyze...`) was raised from 256 to 512 KiB, as the results say. Recursions close to their limit may fail where they passed before. This was not measured.
