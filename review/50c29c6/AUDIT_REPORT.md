# Audit report: `50c29c6`

**fix review/f040a6b/**

- **Target:** `50c29c61664aaae3f76257c63894b9efaf60e1b5` (2026-12-05 19:30:34 +0200), range `50c29c6^..50c29c6`, without uncommitted changes
- **Plan / spec:** `review/f040a6b/REPORT.md` (18 findings on `f040a6b`), `review/f040a6b/REMEDIATION_PROGRESS.md`
- **Method:** One auditor read all changes and ran stages with cancellation, errors and panics at set points. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `50c29c6`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit fixes the findings on the scheduler, and the fixes work. A cancelled query no longer finishes its stages with half of the input, a failed stream can be polled again without a panic, and the two copies of the pull code are one now.

One part of the most important finding is still open: a stream that is cancelled between two batches ends without an error (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:cancel` | `src/exec/pipeline/scheduler.rs` (`execute_pipeline`, `run_worker`, `StopOnDrop`), `src/error.rs`, `src/sql/executor.rs` | R-01, R-02 |
| `sub:pull` | `src/exec/pipeline/scheduler.rs` (`StageStepperState`, `PipelineBatchIter`), `src/exec/batch.rs`, `src/exec/pipeline/{join,spool,agg,sort,window}.rs` | R-03, R-04, R-05 |
| `sub:interfaces` | `src/exec/pipeline/{mod,plan,scan}.rs`, `src/exec/mod.rs`, `src/lib.rs`, tests and progress notes | R-06, R-07, R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A cancelled query returns an error and no partial result | `sub:cancel` | Partial | stages that collect: `Error::Cancelled`, not finalized. Streams: `None` | F-001 |
| R-02 | An error or panic in one worker stops the others | `sub:cancel` | Met | `src/exec/pipeline/scheduler.rs:106` | – |
| R-03 | A failed stream gives its error once and then ends | `sub:pull` | Met | failed start and failed step, each polled three times | – |
| R-04 | Joins don't collect an unlimited result in a stream | `sub:pull` | Partial | slices start at 16 rows, `src/exec/pipeline/scheduler.rs:17` | F-002 |
| R-05 | Rows with weight 0 are removed before operators and sinks | `sub:pull` | Met | `src/exec/batch.rs:277` | – |
| R-06 | A shared CTE keeps its order through filters and projections | `sub:interfaces` | Met | `src/exec/pipeline/plan.rs:214` | – |
| R-07 | At most 256 worker threads, and few threads for small inputs | `sub:interfaces` | Met | `src/exec/mod.rs:62`, `src/exec/pipeline/spool.rs:146` | – |
| R-08 | One cursor for both kinds of scans, and a test context only in tests | `sub:interfaces` | Met | `src/exec/mod.rs:486` | – |

## 4. Canonical findings

### F-001: A cancelled stream ends like a complete one

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cancel` / R-01
- **Location:** `src/sql/executor.rs:175` (`SqlBatchStream::cancel`), `src/exec/pipeline/scheduler.rs:377` (`fail_or_cancel`)
- **Issue and failure scenario:** The plan asks that a cancelled query never looks like a complete one. This is solved for stages that collect their input: they return `Error::Cancelled`. But a stream that is cancelled between two batches returns `None`, the same value as at its end. A caller that only reads batches until `None` takes the rows so far for the whole result. The comment on the function says so, but nothing else tells the caller.
- **Evidence:** Plain scan with 1 and with 4 threads, cancelled after the first batch: the next call returns `None`, no error, and the rest of the rows is missing. This is the part of F-001 in the report on `f040a6b` that is still open.
- **Fix and regression test:** return `Error::Cancelled` once, then `None`. Test: cancel after the first batch and expect the error.
- **At HEAD:** not there any more. `main` (`c7646b8`) returns `Error::Cancelled`

### F-002: The limit on rows per step covers only operators that announce themselves

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:pull` / R-04
- **Location:** `src/exec/pipeline/mod.rs:198` (`can_amplify`), `src/exec/pipeline/scheduler.rs:17`
- **Issue and failure scenario:** A stream now feeds joins with small slices of their input, so that one step cannot collect a huge result. An operator must announce that it can return more rows than it gets, and the default is no. A single row with many matches can't be sliced and is still collected whole. The fix report names both as remaining risks.
- **Evidence:** An operator that returns 2,000 rows for each row and doesn't announce it: 8,192,000 rows are collected before the first batch.
- **Fix and regression test:** let operators return their output in parts (as `flush_next` does) instead of slicing the input.
- **At HEAD:** the operators of the database all announce it. The case of one row with many matches was not tested there

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:cancel`: A cancelled stream ends like a complete one. At HEAD: not there any more
- F-002 (Low), `sub:pull`: The limit on rows per step covers only operators that announce themselves. At HEAD: the operators of the database all announce it

## 6. High-leverage adversarial and differential tests to add

- **F-001:** cancel a stream between two batches and check that the caller can tell it from a complete one.
- **F-002:** join one row with a million matches and measure the memory until the first batch.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `50c29c6`, debug build | 343 passed, 0 failed, 0 ignored |
| Scheduler with 1 and 4 threads: complete, cancelled, failed and panicking runs | nothing is finalized after an error, a panic or a cancellation. Errors and panics reach the caller |
| 21,454 random SQL queries, compared with `b2225e7` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |
| Streamed queries, optimized build, before (`b2225e7`) and after | joins with other conditions got faster (40.6 to 26.9 ms and 46.8 to 31.3 ms), and their first batch comes after less than 1 ms instead of 2 to 3 ms. The others stay the same within the noise of a busy machine |

**Not verified**

- Nothing known.
