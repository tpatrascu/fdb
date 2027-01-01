# Audit report: `d2683f0`

**End a recursion when its answer is complete (PL-16)**

- **Target:** `d2683f0565bb5e50dd6dea3c5b528216a81f13ea` (2027-01-01 01:19:47 +0200), range `d2683f0^..d2683f0`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 9 (N11, N12), `specs/planner.md` PL-16, `specs/graph_reqs.md` REC-9
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

A recursion now ends once its answer is complete. No case was found where it ends too early: everything that could still change the answer prevents it. One consequence was missed: **a user with limited rights can find out whether a hidden row exists,** if the recursion would otherwise fail.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:recursion-early-end` | `crates/fdb-query/src/exec/pipeline/plan.rs` (+13/-14), `crates/fdb-query/src/exec/pipeline/recursive.rs` (+46/-18), `crates/fdb-query/src/sql/opt/mod.rs` (+1/-1), `crates/fdb-query/src/sql/opt/recursion.rs` (+147/-1), `crates/fdb-query/src/sql/opt/stats.rs` (+4/-1), `crates/fdb-query/src/sql/planner.rs` (+96/-48), `docs/EXECUTION.md` (+1/-1), `docs/SQL.md` (+7/-1), `plans/planner_next_plan.md` (+2/-0), `plans/planner_next_results.md` (+15/-0), `tests/random_sql_tests.rs` (+11/-4), `tests/sql_optimizer_tests.rs` (+136/-0) | R-01 to R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | It only ends if no later round can change the answer | `sub:recursion-early-end` | Met | `crates/fdb-query/src/sql/opt/recursion.rs:42-82`, one reader only `:196-220` | - |
| R-02 | Rows of `USING KEY` are final only if every step excludes known keys over the whole key | `sub:recursion-early-end` | Met | `recursion.rs:141-149,674-763` | - |
| R-03 | Only filters that leave at most one key are used | `sub:recursion-early-end` | Met | `recursion.rs:87-138`. Not for floating-point numbers | - |
| R-04 | What changes for errors is documented | `sub:recursion-early-end` | Partial | `docs/SQL.md:964` only names recursions without an end | F-001, F-002 |
| R-05 | Rows are counted once per round, with the right columns | `sub:recursion-early-end` | Met | `crates/fdb-query/src/exec/pipeline/recursive.rs:172-190,782-786`. Filters and `LIMIT` stay above | - |
| R-06 | Nothing is left behind when it ends early | `sub:recursion-early-end` | Met | It ends between two rounds, when no worker runs: `recursive.rs:811-814` | - |
| R-07 | Depth limits work if `CASE` finds the other end of an edge | `sub:recursion-early-end` | Met | `recursion.rs:765-843`. `CASE` without `ELSE` still counts as `NULL` | - |
| R-08 | The tests notice if it ends one round too early | `sub:recursion-early-end` | Met | `tests/sql_optimizer_tests.rs:5639-5759` | F-003 |

## 4. Canonical findings

### F-001: A user can tell a hidden row from a missing one if the recursion would otherwise fail

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / security
- **Slice / Req ID:** `sub:recursion-early-end` / R-04
- **Location:** `crates/fdb-query/src/sql/opt/recursion.rs:87-119`, `crates/fdb-query/src/sql/planner.rs:1078-1084`
- **Issue and failure scenario:** A view with `USING KEY (node)` holds the distances in a graph, and a user may read it `WHERE owner = 'x'`. Going through everything fails, because of a division by zero in a late round or because of a limit for rows or rounds. Since this commit, such a view is usable anyway. The user asks for one node after another with `WHERE node = ...`:
  - For a **hidden** node that an early round finds, the recursion ends there, and the result is empty.
  - For a **missing** node it goes on and fails.

  The content of the hidden row stays hidden.
- **Evidence:** 
  1. The condition of the user and that of the query are in the same filter above the recursion.
  2. `one_row` takes only the conditions on the key from it, so the recursion ends at the hidden row.
  3. `docs/SQL_INTERNALS.md:249` lists what may depend on hidden rows: the time, the order, and *which* error is reported. Whether there is one at all is not in the list.

  **Reproduced** with a user, node 2 visible, node 3 hidden, node 9 missing:

  | | Node 2 | Node 3 | Node 9 |
  | --- | --- | --- | --- |
  | `718c51b` | 1 row | **0 rows** | **Error** |
  | `d20b9b8`, before the change | Error | Error | Error |
- **Fix and regression test:** for a user with a condition, let only rows count that pass all filters, as `LIMIT` and `EXISTS` already do. Or add the case to the list in the documentation. Test: a hidden and a missing key must behave alike in `permission_tests`.

### F-002: Two documents still describe the old behaviour

- **Severity / Confidence / Category:** Low / Confirmed / missing-req
- **Slice / Req ID:** `sub:recursion-early-end` / R-04
- **Location:** `specs/graph_reqs.md` section 4.10, `docs/SQL.md:964`
- **Issue and failure scenario:** REC-9 still says that only `UNION ALL` ends early and that a `WHERE` prevents it. `docs/SQL.md` does not say that an error of a later round no longer appears if the answer is complete before it.
- **Evidence:** Read both sections.
- **Fix and regression test:** one sentence in each.

### F-003: The random test accepts an error that only the early end has

- **Severity / Confidence / Category:** Low / Confirmed by reading the test / test-gap
- **Slice / Req ID:** `sub:recursion-early-end` / R-08
- **Location:** `tests/random_sql_tests.rs:1962-1972`
- **Issue and failure scenario:** If a later change makes a recursion fail because it ends early, the test does not report it. Its `LIMIT` never has an `OFFSET` either, only one fixed query does.
- **Evidence:** `reads_alike` allows that only one of both plans fails.
- **Fix and regression test:** for `StopRecursion`, only accept an error from the plan that does not end early, and add `OFFSET`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:recursion-early-end`
- F-002 (Low), `sub:recursion-early-end`
- F-003 (Low), `sub:recursion-early-end`

## 6. High-leverage adversarial and differential tests to add

- A recursion with two steps of which only one excludes known keys, with `LIMIT 1`, `EXISTS` and a fixed key. It must run all rounds.
- Round 6 divides by zero. A key of round 3 is found, and a missing key fails.
- `LIMIT $1 OFFSET $2` with `UNION`, with 1 and 7 threads and little memory, and with limits exactly at the end of a round.
- The view of F-001 for a visible, a hidden and a missing key.

## 7. Validation results and unverified areas

Checks at `718c51b`, which contains all eight commits that were audited together (`dab1f4c` to `01d67cf`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 91 test programs, debug build | 2,206 passed, 0 failed, 14 ignored |

- So none of the findings of these reports makes an existing test fail.
- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The measured times.
- The cost of counting in a large recursion whose filter never matches, and its behaviour close to the memory limit.
