# Audit report: `f02c07b`

**vectorized_optimizer_dbsp_spine phase 3 plan comp 7 impl**

- **Target:** `f02c07b0723868e85a3b86a5bb15bb21c8514d4e` (2026-12-04 23:24:07 +0200), range `f02c07b^..f02c07b`, without uncommitted changes
- **Plan / spec:** `progress/phase3_vectorized_push_pipelines.md` (Component 7, section 7)
- **Method:** One auditor read the tests and ran them against eight deliberate errors in a scratch copy of the code. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `f02c07b`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds three long tests for the new engine and changes no code of the engine. They compare results with one and four workers, check that a stream gives back its snapshot in every case, and cover the limits of numbers, texts and dates.

To see what they notice, eight deliberate errors were put into a copy of the code. Four were noticed: a lost worker, a lost part of the table, a swallowed error and a snapshot that is not released. The other four were not, and the most important of them is that nothing checks for parallel work at all (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:equivalence-tests` | `tests/vectorized_exec_tests.rs` (results with 1 and 4 workers, special values, `EXPLAIN`) | R-01 |
| `sub:stream-tests` | `tests/vectorized_exec_tests.rs` (streams), `progress/phase3_vectorized_push_pipelines.md` | R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The same results with 1 and 4 workers for all operators, over several pages | `sub:equivalence-tests` | Partial | `tests/vectorized_exec_tests.rs:220`. 20 queries cover all operators of the plan | F-001, F-002 |
| R-02 | Streams: several batches, early end, error, open transaction, statistics | `sub:stream-tests` | Met | `tests/vectorized_exec_tests.rs:454`. Two deliberate errors in streams are noticed | F-003 |
| R-03 | All tests pass, also with optimization, and the linter and formatter are clean | `sub:stream-tests` | Partial | 281 tests pass in a debug build, and the new file is formatted | F-004 |

## 4. Canonical findings

### F-001: No test notices if SQL queries stop running in parallel

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / test-gap
- **Slice / Req ID:** `sub:equivalence-tests` / R-01
- **Location:** `tests/vectorized_exec_tests.rs:195`, `:389`
- **Issue and failure scenario:** The test compares a database with one worker to one with four. It checks that the table can be split into at least 4 parts and that a pipeline has run, but not that more than one worker took part. If the queries ran with one worker in both databases, the results would still be equal. Parallel work is the purpose of this phase, so losing it should not go unnoticed.
- **Evidence:** with a deliberate error that always uses one worker, all three tests of the commit pass. Only one older test fails, which calls the scheduler directly.
- **Fix and regression test:** count the workers of each pipeline in `ExecutionStats` and check for more than one. Test: the same deliberate error.
- **At HEAD:** still there. `main` (`c7646b8`) has no such check for SQL queries in this file

### F-002: Errors that affect both databases in the same way are not noticed

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / test-gap
- **Slice / Req ID:** `sub:equivalence-tests` / R-01
- **Location:** `tests/vectorized_exec_tests.rs:220`
- **Issue and failure scenario:** The 20 queries are only compared with each other, not with known results. An error in an operator gives the same wrong rows with one worker and with four.
- **Evidence:** three deliberate errors pass these tests: `LEFT JOIN` without the rows that have no match, the wrong place for NULL in `ORDER BY`, and `LAG` off by one. Tests of earlier commits notice them (13, 6 and 3 failures), so they are not lost.
- **Fix and regression test:** add known results for the queries, for example from SQLite.
- **At HEAD:** no longer a problem. `main` also compares with other engines, and 21,454 random queries agree with SQLite

### F-003: Cancelling is tested only between two calls

- **Severity / Confidence / Category:** Low / Confirmed (read) / test-gap
- **Slice / Req ID:** `sub:stream-tests` / R-02
- **Location:** `tests/vectorized_exec_tests.rs:591`
- **Issue and failure scenario:** The test cancels while nothing runs. Cancelling from another thread during a call, and during a query with `execute`, is not tested. At this commit, a query cancelled that way returns a partial result as if it were complete (F-001 in the report on `f040a6b`).
- **Evidence:** the only call of `cancel` in the file follows a finished `next_batch`.
- **Fix and regression test:** cancel from a second thread while a batch is being built.
- **At HEAD:** fixed. `main` returns an error of its own and tests it in `scheduler/tests.rs`

### F-004: The plan marks tests as done that do not exist

- **Severity / Confidence / Category:** Low / Confirmed (read) / missing-req
- **Slice / Req ID:** `sub:stream-tests` / R-03
- **Location:** `progress/phase3_vectorized_push_pipelines.md:42`
- **Issue and failure scenario:** The commit checks off comparisons of both expression evaluators 'across all operators, types and NULL combinations'. There are 4 such tests with chosen examples. The row evaluator has known differences that they do not show (F-001 to F-006 in the report on `1cbbb70`).
- **Evidence:** the commit changes only this file and the new test file, and adds 3 tests.
- **Fix and regression test:** add a random comparison, or leave the box open.
- **At HEAD:** better. My random comparison finds no wrong value in `main`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-004 (Low), `dom:testing`: The plan marks tests as done that do not exist. At HEAD: better

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:testing`: No test notices if SQL queries stop running in parallel. At HEAD: still there
- F-002 (Low), `dom:testing`: Errors that affect both databases in the same way are not noticed. At HEAD: no longer a problem
- F-003 (Low), `dom:testing`: Cancelling is tested only between two calls. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-002:** keep the eight deliberate errors as a list and repeat them when these tests change.
- **F-003:** cancel from a second thread at random moments.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `f02c07b`, debug build | 281 passed, 0 failed, 0 ignored |
| One worker lost when results are joined | noticed |
| The last part of a table is not read | noticed by 2 tests |
| An error in a worker is ignored | noticed |
| A stream keeps its snapshot after an error or after cancelling | noticed |
| Always one worker | **not noticed**, F-001 |
| `LEFT JOIN` without unmatched rows, wrong place of NULL, `LAG` off by one | **not noticed** by these tests, but by older ones, F-002 |

**Not verified**

- The optimized tests and the linter, which the plan marks as passed, were not repeated.
