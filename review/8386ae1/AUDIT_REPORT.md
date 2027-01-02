# Audit report: `8386ae1`

**fix part 1 review/e2f07bf**

- **Target:** `8386ae12803e85138740cb047e7d86e0ca652550` (2026-12-14 17:42:06 +0200), range `8386ae1^..8386ae1`, without uncommitted changes
- **Plan / spec:** `review/e2f07bf/AUDIT_REPORT.md`, findings F-001 to F-005, F-007 to F-009, F-016, F-023 and F-024, and N-001 from `REMEDIATION_STATE.md`
- **Method:** One auditor read all changes outside tests. Two random tests were written for this commit: one changes two tables and compares stored views with their queries after each step, the other opens change streams of views while several threads write. Both also ran in the code state before this commit (`e2f07bf`)
- **Line numbers:** those of `8386ae1`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The first part of the fixes for the review of stored views. Publishing a change of a view, its progress and its change stream is now one step. Progress functions no longer run ahead of the views. A lost change in the CDC log is reported instead of skipped. Nothing is allocated any more after a commit is durable. Memory of view data stays charged as long as somebody uses it. Sorting no longer counts blocks twice, so the unstable window test from `review/6db9252`, F-001, is stable here.

The random tests found no wrong row and no wrong stream. In the state before, four of five runs of the stream test stopped because a healthy view was reported as expired. There is one weakness that existed before: an asynchronous view that is refused memory once stays broken (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:publication` | `src/db.rs`, `src/dbsp/view.rs`, `src/dbsp/circuit.rs`, `src/dbsp/ops/*`, `src/lib.rs` | R-01, R-04, R-05, R-08, R-09 |
| `sub:cdc` | `src/cdc/log.rs` | R-02, R-03 |
| `sub:spine` | `src/exec/spill/{spine,merge,run_file,mod}.rs`, `src/exec/batch.rs` | R-05 to R-07 |
| `sub:sort` | `src/exec/pipeline/sort.rs` | R-10 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-001: the snapshot of a new change stream and its first change don't overlap | `sub:publication` | Met | 10,006 snapshots, taken while three threads wrote, equal an earlier snapshot plus the changes up to the same position | – |
| R-02 | F-002: waiting for a view never skips a lost change | `sub:cdc` | Met | read, and covered by the commit's tests. The view reports the gap as an error | – |
| R-03 | F-003: the first recorded change doesn't make a healthy view expire | `sub:cdc` | Met | the stream test runs through. Before, a view failed with "which was evicted" in 4 of 5 runs | – |
| R-04 | F-004: progress of synchronous views is reported only after they are published, and dropping a view wakes all waiting callers | `sub:publication` | Met | a separate counter is advanced after the views were changed | – |
| R-05 | F-005: nothing is allocated after the commit is durable | `sub:publication`, `sub:spine` | Met | all storage is sized before. The tests count allocations of the committing thread | – |
| R-06 | F-007, F-008: shared buffers stay charged, and large batches are cut into small owned pieces | `sub:spine` | Met | after dropping all views, no memory and no file is left over in any run | – |
| R-07 | F-009, F-016: the Bloom filter shrinks or is left out if memory is short, and the bound for weights counts weights, not rows | `sub:spine` | Met | readers treat a missing filter as "may contain". The bound is computed again after each change | – |
| R-08 | F-023: no lock of a view is held while the log is written to disk | `sub:publication` | Met | a marker replaces the lock and is removed on all paths, also after a panic | – |
| R-09 | F-024: errors and stopping reach all waiting callers with their type | `sub:publication` | Met | see F-001 for what happens afterwards | F-001 |
| R-10 | N-001: sorting charges each staged block once | `sub:sort` | Met | the window test fails in 0 of 40 runs under load, 3 of 30 in the commit before | – |

The other findings of the plan are marked as open in `REMEDIATION_STATE.md` and belong to later commits.

## 4. Canonical findings

### F-001: An asynchronous view that is refused memory once stays broken

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:publication` / R-09
- **Location:** `src/dbsp/view.rs:1571` and `:1423`, `record_async_error` at `:1006`
- **Issue and failure scenario:** The worker of an asynchronous view stops after the first error of any kind. The memory limit is shared by all queries and views, so a large query at the wrong moment is enough to refuse a step of the view. After that, the view never changes again, although memory is free a moment later. Callers that wait for it get the error. Callers that only read the view get old rows without any hint. The commit gives the error its right type (`MemoryLimitExceeded`), which callers would normally take as a reason to try again, but trying again can't help.
- **Evidence:** the random test with 400,000 bytes: 67 checks of asynchronous views failed because their worker had stopped. Run directly at the same limit, all but one of the same queries got an answer. The state before behaves the same way, only with a general error type.
- **Fix and regression test:** repeat a step that was refused memory, with a growing pause, and keep the position in the log. Only give up if a step is refused while nothing else uses memory. Test a view whose step is refused once while another reservation holds the memory.
- **At HEAD:** mostly fixed. The worker now frees what it can, waits for other memory and tries again. It still stops for good if a single commit does not fit although nothing else uses memory (`src/dbsp/view.rs`, `async_view_worker_loop`). In the same test, I saw no stopped view, but two checks waited longer than 20 seconds

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that this commit had to do.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:publication`: An asynchronous view that is refused memory once stays broken. At HEAD: mostly fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001:** hold almost all memory in a test reservation, write to a table with an asynchronous view, release the memory, write again, and wait for the view.
- Keep the random test of change streams: open streams at random times while several threads write, and compare each snapshot with an earlier snapshot plus the changes. It finds F-001, F-002 and F-003 of the plan without hooks.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `8386ae1`, debug build | 729 passed, 0 failed, 0 ignored |
| Random changes, 30 kinds of views, synchronous and asynchronous, compared with their queries, with much memory | 18,432 comparisons, no difference |
| The same with 400,000 and 120,000 bytes | 7,705 and 7,161 comparisons, no difference. With 120,000 bytes, more changes are refused than before (335 and 296) |
| The same with four writing threads | 1,183 comparisons, no difference |
| Change streams under concurrent writes | 10,006 snapshots and 8,258 events, no difference, no event out of order |
| 400 random queries with two workers, 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 201, 12 and 0 |
| Sorts of 6,000 rows with four workers, 262,144 and 524,288 bytes | no wrong result. Refused: 8 and 1 |
| Times of 15 queries, optimized build, against the state before | the same within 10 percent, and sorting by integers is a third faster (41 and 27 ms) |

**Not verified**

- Lost changes in the log and crashes between the steps of a commit were only checked by reading and by the commit's own tests.
- The `RIGHT` and `FULL` joins in the random test are not supported in SQL at this commit, so they were not compared.
