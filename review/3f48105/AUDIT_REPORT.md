# Audit report: `3f48105`

**architecture_review_plan.md A6 implementation fix**

- **Target:** `3f48105c6ef1f53f2ebe83d9e93490b8ad385527` (2026-12-18 19:02:43 +0200), range `3f48105^..3f48105`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, step A6, and the limits left open in `architecture_review_plan_A6_results.md`
- **Method:** One auditor read the changes to the stack module, the syntax limits, the binder and the spill writer. 41 shapes of nested statements were run on a stack of 2 MiB in debug and optimized builds. Long statements without nesting were run with seven memory limits. The usual random tests were compared with `833d573`, the code before this commit
- **Line numbers:** those of `3f48105`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit closes the limits that `833d573` left open. Extra stack now counts against the memory limit, a statement reserves much less of it, and the binder no longer copies subqueries. A sort whose index can't move to disk for lack of memory goes on instead of failing. No nested statement crashed, and results agree with SQLite.

One side effect: the estimate of the needed stack treats some long but flat statements as deeply nested. With a memory limit below about 16 MB, such statements are now refused.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:stack` | `src/stack.rs`, `src/sql/binder/budget.rs`, `src/sql/mod.rs`, `src/sql/executor.rs`, `src/exec/pipeline/pool.rs`, `src/db/views.rs`, `src/dbsp/circuit/*` | R-01, R-02 |
| `sub:binder` | `src/sql/binder/*` | R-03 |
| `sub:spill` | `src/exec/spill/run_file/writer.rs` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Extra stack counts against the memory limit, and is returned | `sub:stack` | Met | read; unit tests pass | F-001 |
| R-02 | Deep statements still return rows or an error on a stack of 2 MiB | `sub:stack` | Met | no crash in debug and optimized builds | – |
| R-03 | The binder borrows the syntax tree and returns the same results | `sub:binder` | Met | 1,800 random subqueries agree with SQLite | – |
| R-04 | A refused move of the block index to disk does not fail the query | `sub:spill` | Met | read; the two new tests pass | – |

## 4. Canonical findings

### F-001: Long flat statements are refused when the memory limit is small

- **Severity / Confidence / Category:** Low / Confirmed by running / regression
- **Slice / Req ID:** `sub:stack` / R-01
- **Location:** `src/sql/binder/budget.rs:127`, `is_flat`, and `:232`; `src/stack.rs:193`, `with_syntax_headroom`
- **Issue and failure scenario:** Every `WHEN`, `THEN` and `NOT` counts as one more nesting level of 32 KiB, although the parser reads the branches of a `CASE` in a loop. `NOT` counts even in `a NOT IN (1, 2)`. Beyond 4 MiB, this estimate is charged to the memory limit before parsing starts. So the statement fails with "execution memory limit exceeded", although it needs almost no stack. With the default limit of 512 MiB it still runs.
- **Evidence:** optimized build, a table with 50 rows. Statements refused with a memory limit of 500,000 to 4,000,000 bytes:

  | Statement | `833d573` | `3f48105` and HEAD |
  | --- | --- | --- |
  | `CASE` with 120, 200 and 400 branches | none | all three |
  | 120, 200 and 400 conditions `a NOT IN (…)` | none | all three |
  | 400 conditions `NOT a = …` | runs | refused |
  | 400 conditions `(a = … AND b = …)` with `OR` | runs | refused |

  With 12,000,000 bytes, three of the 42 statements are still refused. With 16,000,000 bytes none are.
- **Fix and regression test:** count `WHEN`, `THEN`, `ELSE` and the `NOT` before `IN`, `LIKE` and `BETWEEN` as flat. Test a `CASE` with 400 branches with a limit of 1 MB.
- **At HEAD:** open.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:stack`: Long flat statements are refused when the memory limit is small. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- Long statements of every kind (`CASE`, `NOT IN`, `OR`, `INSERT`) with a small memory limit, compared with a run without a limit.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `3f48105`, debug build, programs started four at a time | 979 passed, 0 failed, 1 ignored |
| `cargo test --locked --doc` | 2 passed |
| Nested statements with a 2 MiB stack: 484 in the optimized build, 330 in the debug build | no crash. Nine took more than 20 s, as before (F-001 of `review/833d573`, and 30,000 chained CTEs) |
| 1,800 random queries with subqueries in every clause, compared with SQLite | no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 265, 90 and 0, as before |
| Random changes, 30 kinds of views, compared with their queries, four memory settings | 1,821, 1,923, 5,606 and 1,402 comparisons, no wrong rows |
| Change streams under concurrent writes | 5,070 snapshots, no difference |
| CPU instructions of a short `SELECT` by key, optimized build | 3 percent less than before, still 9 percent more than `df94f14`. Other statements within 2 percent |
| `cargo fmt --all -- --check` | clean |

In six of the view tests an asynchronous view did not catch up in time. This also happens in earlier versions (F-002 of `review/ff190ce`).

The lint check reports one error, in code this commit didn't change. It comes from the newer version of the tool on this machine.

**Not verified**

- The refused move of a spill index was only tested with the unit tests of the commit.
- The author's figures for the cost of the stack checks were not measured again with the same method.
