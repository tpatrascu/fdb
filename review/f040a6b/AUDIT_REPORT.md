# Audit report: `f040a6b`

**vectorized_optimizer_dbsp_spine phase 3 plan comp 3 impl**

- **Target:** `f040a6ba69dbbf0d32737277d91b101ba8b998fc` (2026-12-04 22:19:38 +0200), range `f040a6b^..f040a6b`, without uncommitted changes
- **Plan / spec:** `progress/phase3_vectorized_push_pipelines.md` (Component 3, design decision 5), `specs/vectorized_optimizer_dbsp_spine_spec.md` §7.1, §7.2, §7.4
- **Method:** One auditor read all changes and tested the scheduler with sources that cancel, fail and panic. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `f040a6b`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds the frame in which queries will run: sources, operators and sinks, and a scheduler that spreads the work over threads. In normal runs it is right, with one and with four threads. Errors reach the caller, and the sink is then not completed.

What does not work is the end of a query in special cases. A cancelled query looks complete but lacks rows (F-001), and the streaming iterator continues after an error or panics (F-002). Queries do not use this code yet, and the current code handles all these cases.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:traits` | `src/exec/pipeline/mod.rs`, `src/exec/mod.rs`, `src/lib.rs` | R-01 |
| `sub:scheduler` | `src/exec/pipeline/scheduler.rs`, `progress/phase3_vectorized_push_pipelines.md` | R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Interfaces for sources, operators and sinks, `ExecContext`, and an immutable `PipelinePlan` | `sub:traits` | Partial | `src/exec/pipeline/mod.rs:102`. The interfaces match the specification. The plan type is missing | F-005 |
| R-02 | One thread without starting others, or several threads with cancellation, errors, `combine` and `finalize` | `sub:scheduler` | Partial | `src/exec/pipeline/scheduler.rs:35`. Results are the same with 1 and 4 threads | F-001, F-004, F-006 |
| R-03 | A lazy iterator for streaming results | `sub:scheduler` | Partial | batches are read only on demand | F-002, F-003 |

## 4. Canonical findings

### F-001: A cancelled query returns a partial result as if it were complete

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:scheduler` / R-02
- **Location:** `src/exec/pipeline/scheduler.rs:89` (`run_worker`), `:112-154`, `:194` (`PipelineBatchIter`)
- **Issue and failure scenario:** When a query is cancelled, the workers stop, but nothing records why. The sink is still completed with the rows so far, and the call returns `Ok`. `execute_pipelines` skips the other pipelines and returns `Ok` as well, and the iterator simply ends. So a caller cannot tell a cancelled query from a finished one, and would show a count or a sum that is too small. Nothing cancels queries yet.
- **Evidence:** 400 batches, cancelled at batch 50: `Ok`, 50 rows in the result with one worker and 47 with four, and the sink is completed.
- **Fix and regression test:** return an error of its own if the query was cancelled, and do not complete the sink. Test: cancel at each batch, with one and four workers.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-002: The streaming iterator goes on after an error, or panics

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:scheduler` / R-03
- **Location:** `src/exec/pipeline/scheduler.rs:199`, `:209`, `:215`
- **Issue and failure scenario:** An error does not end the iterator. The next call reads on behind the batch that failed, so its rows are missing and the result ends normally. If the start of the source or of an operator fails, the iterator counts as started without its state, and the next call panics.
- **Evidence:** 4 batches with an error at the second: the calls return 0, the error, 2, 3 and the end. With an error at the start: the error, then a panic at each call.
- **Fix and regression test:** mark the iterator as finished at every error. Test: both cases, with further calls after the error.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-003: The streaming iterator collects everything that one batch produces

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:scheduler` / R-03
- **Location:** `src/exec/pipeline/scheduler.rs:222-231`
- **Issue and failure scenario:** The iterator sends one batch through all operators and collects their whole output before it returns the first batch. Operators have no way to stop and continue later. For a join that finds many rows for each input row, this can be far more than fits in memory, although the iterator is meant to keep it small. Cancelling does not help: the collected batches are still returned.
- **Evidence:** an operator that returns each batch 2,000 times: 8,192,000 rows are collected before the caller gets the first batch. After cancelling, 1,999 batches still follow.
- **Fix and regression test:** let an operator stop after a batch and continue at the next call, or send smaller inputs. Test: count what is collected.
- **At HEAD:** changed. In `main` (`c7646b8`), operators that multiply rows say so (`can_amplify`), and the iterator then sends them smaller pieces

### F-004: After a panic in one worker, the others read the whole table first

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:scheduler` / R-02
- **Location:** `src/exec/pipeline/scheduler.rs:129-137`
- **Issue and failure scenario:** An error in a worker stops the others, but a panic does not. The caller waits until they have read everything that is left, and only then gets the panic.
- **Evidence:** 400 batches, 4 workers, a panic at batch 50: all 400 are read. With an error instead, 51 are read.
- **Fix and regression test:** set the stop mark also when a worker unwinds. Test: the number of batches read after a panic.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-005: Operators are not told when the input ends, and plans cannot be reused

- **Severity / Confidence / Category:** Low / Confirmed (read) / architecture
- **Slice / Req ID:** `sub:traits` / R-01
- **Location:** `src/exec/pipeline/mod.rs:122`, `src/exec/pipeline/scheduler.rs:12`
- **Issue and failure scenario:** The plan asks for a `PipelinePlan` that is kept in a prepared statement and a new state for each run. The commit has only `Pipeline`, whose sources count what they have handed out. A second run finds them empty and returns no rows, without an error. Also, `VectorizedOp` has no call for the end of the input. An operator can therefore not hold rows back, for example to join small batches after a filter.
- **Evidence:** `VecMorselSource` in the tests and all later sources keep their position in the source itself. The word `PipelinePlan` does not occur in the code.
- **Fix and regression test:** add the plan, or refuse a second run with an error. Add a call for the end of the input. Test: run one pipeline twice.
- **At HEAD:** fixed. `main` has `src/exec/pipeline/plan.rs`, `flush_next` in `VectorizedOp`, and a new state for each run

### F-006: Cancellation, panics and calls after an error are not tested

- **Severity / Confidence / Category:** Low / Confirmed (read) / test-gap
- **Slice / Req ID:** `sub:scheduler` / R-02
- **Location:** `src/exec/pipeline/scheduler.rs:239`
- **Issue and failure scenario:** The 4 tests cover results with one and four workers, an early stop, an error and the iterator. They do not cover what the plan names first for the scheduler, cancellation.
- **Evidence:** no test sets `cancelled`, so F-001, F-002 and F-004 pass unnoticed. The test of the early stop (`:457`) never looks at how far the stopped pipeline read, so it would also pass without an early stop.
- **Fix and regression test:** add the tests named above.
- **At HEAD:** fixed. `main` has tests for these cases in `scheduler/tests.rs`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:scheduler`: A cancelled query returns a partial result as if it were complete. At HEAD: not there any more
- F-002 (Medium), `sub:scheduler`: The streaming iterator goes on after an error, or panics. At HEAD: not there any more
- F-003 (Medium), `sub:scheduler`: The streaming iterator collects everything that one batch produces. At HEAD: changed
- F-004 (Low), `dom:concurrency-perf`: After a panic in one worker, the others read the whole table first. At HEAD: not there any more
- F-005 (Low), `sub:traits`: Operators are not told when the input ends, and plans cannot be reused. At HEAD: fixed
- F-006 (Low), `dom:testing`: Cancellation, panics and calls after an error are not tested. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-004:** stop a pipeline at each batch in turn by cancelling, by an error and by a panic, with 1 and 4 threads. The caller must get an error each time.
- **F-002:** call the iterator five more times after each kind of error.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `f040a6b`, debug build | 267 passed, 0 failed, 0 ignored |
| 400 batches, with 1 and 4 threads: normal, cancelled, with an error and with a panic | normal runs and errors are right. F-001, F-004 |
| The iterator after an error, after a failed start and after cancelling | F-002 |
| An operator that returns each batch 2,000 times | F-003 |

**Not verified**

- An earlier review in `review/f040a6b/REPORT.md` was read after this audit. F-003 and the early-stop test in F-006 come from it and were tested again here. Its points on the number of threads and on rows with weight zero belong to `46612f7` and to later commits.
- With several errors at once, the caller gets the one of the first thread, not of the first row. This was read, not tested.
