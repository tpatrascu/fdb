# Audit report: `5cb33ab`

**implement A1.2**

- **Target:** `5cb33abd74470622c81eef364beabecd5458e477` (2026-12-16 05:29:15 +0200), range `5cb33ab^..5cb33ab`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, section "Workstream A1.2", with its "Verification Gate (A1.2)"
- **Method:** One auditor read all changes outside tests. The random view test, the change stream test, the comparison with SQLite and the timing sets of earlier audits ran again, and were compared with `ff190ce`, the code before this commit
- **Line numbers:** those of `5cb33ab`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Before a stage stores rows, it now puts memory aside for writing them to disk. If a request is refused while it writes, it borrows from this protected amount and pays it back later. The index of a large run file moves to disk once it gets too big. This fixes the panic from `review/e9749bf` (F-001), and views with long texts now work with about half the memory.

No check found a wrong row, and times are the same as before. One promise is only partly kept: sorts with several workers still fail when memory is short (F-001). The author's own results call the step "not signed off" and list what is missing (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:admission` | `src/exec/spill/{workspace,memory}.rs`, `src/exec/pipeline/pressure.rs` | R-01 |
| `sub:writers` | `src/exec/pipeline/{spool,scheduler,window}.rs` | R-02 |
| `sub:operators` | `src/exec/pipeline/{sort,agg,join,mod}.rs`, `src/exec/spill/{merge,hash_part}.rs` | R-03, R-04 |
| `sub:index` | `src/exec/spill/{run_index,run_file,manager,spine}.rs` | R-05 |
| `sub:gate` | `tests/*`, `architecture_review_plan_A1.2_results.md`, `a1_2_bench/`, `docs/*` | R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A shared workspace protects memory for writing to disk, and refused requests are recorded | `sub:admission` | Met | read. Borrowed bytes go back to the workspace, also if a charge is split or moved. Nothing is left over after the random tests | – |
| R-02 | Spools, queues and window partitions reserve the workspace before they store a batch | `sub:writers` | Met | read, and covered by unit tests. The only exception is the first batch of a queue, which goes straight to the consumer | – |
| R-03 | Sort, top-k, join, radix and merge carry the reservation, and workers do not wait for each other in a circle | `sub:operators` | Partial | sort and merge use it. Join, radix and top-k candidates are put off, as documented. Sorts still fail at small limits | F-001 |
| R-04 | Aggregates, sets and views reserve memory before they change their state | `sub:operators` | Partial | done for `DISTINCT` in aggregates. 60 aggregate queries with 200,000 bytes and two workers: one refusal in three runs. The rest is put off, as documented | F-002 |
| R-05 | The index of a run file stays within a limit while it is written, finished and read, and searches stay exact | `sub:index` | Met | a view with texts of 10,000 bytes that panicked before runs with 64,000,000 and with 2,000,000 bytes and gives the same counts. Changes under views with 2,000,000 bytes take as long as before | – |
| R-06 | The gate runs all probes, including 60 loaded test runs | `sub:gate` | Partial | the 60 runs passed, according to the results document. Other parts are listed there as missing | F-002 |

## 4. Canonical findings

### F-001: Sorts with several workers still fail when memory is short

- **Severity / Confidence / Category:** Medium / Confirmed (measured) / correctness
- **Slice / Req ID:** `sub:operators` / R-03
- **Location:** `src/exec/pipeline/sort.rs`, `SortLocal::consume` (the direct flush and `DIRECT_FLUSH_RELEASE_WAITS`) and `SpillGate::fund_or_relieve`
- **Issue and failure scenario:** All workers share one workspace, and only one worker at a time may write. The others store rows up to the hard limit. A worker with a batch that does not fit then waits for memory up to 50 times 20 ms and gives up. The plan says that waiting for another worker cannot guarantee progress, and the results document lists this wait as one of two that remain. But it also calls the sort path "done", and does not say how often sorts still fail.
- **Evidence:** 24 queries that sort 6,000 rows, four workers, optimized build, failed queries per run:

  | Limit | `e9749bf` (before A1.1) | `ff190ce` | `5cb33ab` | HEAD |
  | --- | --- | --- | --- | --- |
  | 524,288 | 2, 0, 0, 4 | 8, 4, 6, 8 | 2, 1, 3, 3 | 0, 0, 0, 0 |
  | 262,144 | 8, 8, 8, 8 | 9, 9, 8, 12 | 12, 12, 12, 11 | 8, 11, 10, 8 |

  So 524,288 bytes are much better than in the commit before. At 262,144 bytes, slightly more queries fail.
- **Fix and regression test:** give each worker a fixed share of the memory for stored rows, and start writing when the share is used up. Count the refused queries of a fixed set of sorts at 256 KiB and 512 KiB, and expect none at 512 KiB.
- **At HEAD:** fixed at 524,288 bytes. At 262,144 bytes, about a third of these queries still fail

### F-002: Parts of the plan are put off without an owner

- **Severity / Confidence / Category:** Low / Confirmed (documented by the author) / test-gap
- **Slice / Req ID:** `sub:gate` / R-04, R-06
- **Location:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_A1.2_results.md`, "Deferred items"
- **Issue and failure scenario:** Reserved memory for joins, radix partitions, top-k, `EXCEPT` and the last step of views is missing, and so is the check of asynchronous views under memory pressure. That check would have found that such a view can wait forever (F-002 of `review/ff190ce`, which is unchanged here). The document says itself that each item needs an owner and has none.
- **Evidence:** the document. In the random view test with long texts and 1,000,000 bytes, seed 1001, the asynchronous view hung in 3 of 6 runs.
- **Fix and regression test:** do the async check first, as it covers a fault that no error reports.
- **At HEAD:** the list itself is not relevant any more. The waiting view is still open, see `review/ff190ce`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:operators`: Sorts with several workers still fail when memory is short. At HEAD: fixed at 512 KiB, open at 256 KiB
- F-002 (Low), `sub:gate`: Parts of the plan are put off without an owner. At HEAD: not relevant any more, except for the waiting view

## 6. High-leverage adversarial and differential tests to add

- **F-001:** the count of refused sorts from the table above, as an optional test next to the new `DISTINCT` stress test.
- **F-002:** several small synchronous views that hold memory, one large insert into another table, and an asynchronous view on it that must catch up.
- A view that joins rows with long texts to several tables, so that run files with long keys and high weights appear. It covers the panic that is fixed here; the new tests of the paged index do not use weights above one per row.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `5cb33ab`, debug build | 790 passed, 0 failed, 1 ignored |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,803, 1,921, 5,606 and 1,400 comparisons, no difference |
| Change streams under concurrent writes | 4,281 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 211, 15 and 0 (before: 201, 15 and 0) |
| One insert of 400 rows with texts of 4,000 to 13,000 bytes under seven kinds of views | with 2,000,000 bytes, one kind is refused (before: all seven), with 4,000,000 bytes none (before: two) |
| Times of 15 queries and of changes under four views, optimized build, against `ff190ce` | the same within the noise of this machine, also with 2,000,000 bytes |

In the first run of the test suite, this machine was overloaded and my time limit of 300 seconds stopped `spill_tests`. I ran it again on its own, and the table contains that result.

**Not verified**

- The `DISTINCT` failure that the document describes was not reproduced. Only the normal tests cover the fix here.
- Damaged index files and failed writes were only covered by the commit's own tests.
- The 60 loaded runs were not repeated, and the top-k slowdown of about 4 percent from the document was not measured.
