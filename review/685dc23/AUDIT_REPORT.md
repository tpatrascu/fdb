# Audit report: `685dc23`

**fix review/fb36a69/**

- **Target:** `685dc23e4c055203e9ed241748a057a9ee9bdc93` (2026-12-20 17:17:45 +0200), range `685dc23^..685dc23`, without uncommitted changes
- **Plan / spec:** the eight findings of `review/fb36a69/AUDIT_REPORT.md`, with the author's answers in `REMEDIATION_REPORT.md` of the same folder. The plan behind them is `plans/vectorized_optimizer_dbsp_spine/phase6c_plan.md`
- **Method:** One auditor read the whole change. Small programs without the commit's test hooks repeated the findings that can be reached from outside, here, in the code before (`b50b70b`) and at HEAD. The random tests for views and change streams ran again
- **Line numbers:** those of `685dc23`. "At HEAD" says whether a finding still applies at `33e4c11`

## 1. Executive summary and verdict

**Verdict: `Pass with Notes`**

All eight findings are addressed, and each fix does what the report asked for. The most important one works: an asynchronous view that can't fit into memory now reports this at once. Before, it stopped without an error as soon as any view had a durable slot.

One fix has a side effect. The views now share one limit for waiting output, without a part that is reserved for each of them. If one view can't write, its waiting output can take nearly all of it, and healthy views then have to compute their output again and again. No change was lost or wrong.

The commit doesn't touch F-001 of `review/b50b70b`: the database can still refuse to open.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:output` | `src/cdc/view_log/{mod,writer,reader}.rs`, `src/exec/spill/memory.rs`, `src/dbsp/view.rs` | R-01, R-03, R-05 |
| `sub:replay` | `src/db/{view_recovery,view_replication}.rs` | R-02, R-04, R-06 |
| `sub:tools` | `src/bin/pax-inspect.rs`, `src/cdc/view_log/manifest.rs`, `src/exec/spill/run_file/fd_pool.rs` | R-07, R-08 |
| `sub:tests` | `src/db/tests/view_replication.rs`, `tests/recovery_tests.rs`, `docs/*` | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-01: an async view must not stall without an error | `sub:output` | Met | error at once instead of none after 8 seconds | F-002 |
| R-02 | F-02: a permanent error must not block checkpoints | `sub:replay` | Met | read; the two new tests pass | – |
| R-03 | F-03: one limit for the waiting output of all views | `sub:output` | Met | eight views, 16 MB limit: at most 446 KB waiting per view, every change delivered | F-001 |
| R-04 | F-04: a slot ahead of the recovered commit | `sub:replay` | Met | the author kept the error and corrected the documents, which the finding allowed | – |
| R-05 | F-05: readers wait through an error that may clear | `sub:output` | Met | read; the new test passes | – |
| R-06 | F-06: one loop for both kinds of replay | `sub:replay` | Met | read; views restored after killed processes are right | – |
| R-07 | F-07: `pax-inspect` reads each output log once | `sub:tools` | Met | read; the new test counts the reads | – |
| R-08 | F-08: misplaced comment | `sub:tools` | Met | read | – |

## 4. Canonical findings

### F-001: One view that can't write makes healthy views compute their output again and again

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance, regression
- **Slice / Req ID:** `sub:output` / R-03
- **Location:** `src/exec/spill/memory.rs:524`, `ViewOutputBytes::try_grow`; used in `src/cdc/view_log/writer.rs:320`, `enqueue`
- **Issue and failure scenario:** The waiting output of all views may take one eighth of the memory limit, at most 64 MiB. A view whose folder can't be written keeps its output waiting and fills this limit. After that, a commit for another view often finds no room. Its output counts as missing, and its writer restores the view from the last checkpoint and applies all later commits, only to deliver a few. The work grows with the distance from the checkpoint, and checkpoints fail as long as the first view can't write. Each time, commits wait for a moment too.

  Before this commit every view had its own limit, so a healthy view was not affected.
- **Evidence:** two synchronous views with a durable slot each, limit 64 MiB. The folder of the first is read-only. 480 commits, half of them for each view:

  | The healthy view | `b50b70b` | `685dc23` | HEAD |
  | --- | --- | --- | --- |
  | Output without room | 0 | 32 | 39 |
  | Computed again from the checkpoint | 0 times | 12 times | 13 times |
  | Commits applied for that | 0 | 2,106 | 2,260 |
  | Changes delivered correctly | all | all | all |

- **Fix and regression test:** reserve a small part for every view, for example the size of its latest change or 1/16 of the limit, and share only the rest. Test with one blocked writer and count `repaired_commits` of the other view.
- **At HEAD:** open, now in `crates/fdb-query/src/exec/spill/memory.rs:943`

### F-002: An async view can still stall without an error while another view can't write

- **Severity / Confidence / Category:** Low / Confirmed by running (at HEAD) / error reporting
- **Slice / Req ID:** `sub:output` / R-01
- **Location:** `src/dbsp/view.rs:2059`, `async_view_worker_loop`
- **Issue and failure scenario:** The worker reports its memory error only if no other user of memory could still release some. Waiting output of any view counts as such. If a writer is blocked for good, its output waits for good, so the error is never reported and the async view stays behind. `view_cdc_stats` shows the error of the other view, but nothing connects the two.
- **Evidence:** a view with a durable slot and a read-only folder, and next to it an async view that needs more than the limit of 256 KB. After 8 seconds the async view was still behind and had no error. Without the blocked folder the error came at once. This ran at HEAD; the condition in the code is the same here
- **Fix and regression test:** don't count output of a writer that is stalled (`State::stalled`), or report the error after a time without progress. Test both faults together.
- **At HEAD:** open, `src/dbsp/view.rs:3272`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

None in this commit. See F-001 of `review/b50b70b`, which applies here too.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:output`: One view that can't write makes healthy views compute their output again and again. At HEAD: open
- F-002 (Low), `sub:output`: An async view can still stall without an error while another view can't write. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- Several views with durable slots, one of them with a folder that can't be written. Check the others for errors, delay and repeated work.
- Two faults at a time: a blocked writer and a view that doesn't fit into memory.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| Tests for the changed code, debug build: `recovery_tests`, `view_recovery_tests`, `cdc_tests`, and the library tests for view replication, memory and recovery | 148 passed, 0 failed, 4 ignored. At the user's request, the full suite was not run |
| Async view that can't fit into 256 KB, next to a durable slot | `b50b70b`: no error after 8 seconds. Here: error at once |
| Eight views with durable slots, both modes, 16 MB limit, 672 inserts | every copy equals its view; 44 replays of output |
| Random changes, many kinds of views, two memory settings | 648 comparisons, no difference |
| Change streams of views under concurrent writes | 9,371 comparisons, no difference |
| Views and filtered slots next to writers, 57 processes killed | 332 comparisons, no difference |
| The two cases of F-001 in `review/b50b70b` | the database still can't be opened |

**Not verified**

- Slots that expire because a change is too large to replay or a checkpoint is damaged. The commit's own tests cover both. From outside, a transaction of 20 MB with a 1 MB limit was delivered without a replay.
- A disk that is full for all views at once.
