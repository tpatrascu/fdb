# Audit report: `eef2238`

**Fix a panic of the planner for recursive tables that use each other**

- **Target:** `eef2238f335e7a4bac05e468527da6d0bbfaffa0` (2026-12-31 22:31:32 +0200), range `eef2238^..eef2238`, without uncommitted changes
- **Plan / spec:** finding F-001 (Critical) of `review/ac497c7/AUDIT_REPORT.md`
- **Method:** read-only audit by one reviewer for two small commits, with separate results. Every finding below was then checked again in the code by the orchestrator. The new tests were also run without the fix, in a copy outside the repository
- **Audited at:** `d20b9b8`. Line numbers are those of the target commit, and the code of the findings is the same at `d20b9b8`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The panic is fixed at its cause. The rows of all anchors are worked out before any join is ordered, and everything that is looked up after that is a node of the original plan. Estimates and plans of other queries stay the same, and planning does less work than before. No defect was found.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:join-order` | `crates/fdb-query/src/sql/opt/join_order.rs` (+41/-17), `tests/sql_optimizer_tests.rs` (+36/-0) | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | After a join was ordered, nothing looks up a new node in statistics from before | `sub:join-order` | Met | `crates/fdb-query/src/sql/opt/join_order.rs:23-29`. Parents are ordered before their inputs (`:34`), so the leaves of a join are original nodes (`:73,77,81,117`) | - |
| R-02 | The innermost recursion around a join counts | `sub:join-order` | Met | `join_order.rs:275-293,338`; `topological_order` lists inputs first (`crates/fdb-query/src/sql/ir/mod.rs:1770`) | - |
| R-03 | Other plans stay the same | `sub:join-order` | Met | The same nodes as `all_recursive_dependent_nodes` (`ir/mod.rs:2741`) and the same formula (`join_order.rs:289,340`) | - |
| R-04 | No query fails that worked before | `sub:join-order` | Met | `split_recursive_group` was already called for every group at the same place, with the same errors | - |
| R-05 | Users cannot cause a panic or much more work here | `sub:join-order` | Met | No index by new nodes is left. Groups are split once, and no longer for each join | - |
| R-06 | The test fails without the fix | `sub:join-order` | Met | Run without the fix: `index out of bounds: the len is 10 but the index is 10`. By trace, two of its eight queries reach the panic | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Three recursive tables that use each other, two of which begin with a join, in every order, compared with `prepare_unoptimized`.
- A recursion within the step of another one, with anchors of very different sizes. `EXPLAIN` has to show that the inner anchors count. No test would notice today if the outer ones did.
- A recursive table with several anchors, some of them joins and some shared with the rest of the query.

## 7. Validation results and unverified areas

Checks at `d20b9b8`, which contains all four commits that were audited together (`eef2238`, `f9ba680`, `138e42e`, `d20b9b8`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,173 passed, 0 failed, 14 ignored |
| The new tests of the four commits, with the four fixes taken out | All of them fail, as they should |

- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- Other phases of the optimizer were only searched for the same kind of lookup (`opt/wcoj.rs`, `opt/rewrite.rs`), not audited.
- The time to plan very many recursive tables that use each other.
