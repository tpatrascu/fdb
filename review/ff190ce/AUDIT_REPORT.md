# Audit report: `ff190ce`

**review architecture review A1.1 implementation**

- **Target:** `ff190ce625433acc16131999824f3442bdeda62f` (2026-12-15 21:32:43 +0200), range `ff190ce^..ff190ce`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, section "Workstream A1.1", with its "Verification Gate (A1.1)", and `architecture_review_plan_A1.1_leftovers.md`
- **Method:** One auditor read the changes outside tests, the large files (`batch.rs`, `join.rs`, `spine.rs`) only in parts. The random view test, the change stream test, the comparison with SQLite and the timing sets of earlier audits ran again, and were compared with `e9749bf`, which has the same code as the parent `acb563c`
- **Line numbers:** those of `ff190ce`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit changes how batches carry their memory charge. A batch now knows all the allocations it refers to, and storing it in an operator either takes over the exact charge or gives the batch back unchanged. Chunks are limited by bytes everywhere, and queues between stages are charged and can move to disk. The worker of asynchronous views now waits and tries again when memory is short. Before, such a view was broken for good (F-001 from `review/8386ae1`).

No check found a wrong row, and times are the same as before. Two things are wrong when memory is short: sorts with several workers fail far more often than before (F-001), and an asynchronous view can now wait forever without reporting an error, if other views hold the memory (F-002, still open at HEAD). The author's own results also say that the gate of the plan was not fully run (F-003).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:ownership` | `src/exec/batch.rs`, `src/exec/spill/{memory,mod}.rs`, `src/lib.rs` | R-01, R-02 |
| `sub:operators` | `src/exec/pipeline/*`, `src/exec/spill/hash_part.rs`, `src/exec/mod.rs`, `src/page/pax_leaf.rs` | R-02, R-03, R-04 |
| `sub:views` | `src/dbsp/circuit.rs`, `src/dbsp/ops/*`, `src/exec/spill/{spine,merge,run_file}.rs`, `src/index/key.rs` | R-03, R-05 |
| `sub:async` | `src/dbsp/view.rs`, `src/cdc/{reader,codec,segment}.rs`, `src/db.rs` | R-06, R-07 |
| `sub:gate` | `tests/*`, `architecture_review_plan_A1.1_results.md`, `docs/*` | R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A batch keeps the charge of every allocation it refers to, also after a projection, filter or slice | `sub:ownership` | Met | read. Nothing is left over in memory or files after the random tests | – |
| R-02 | Storing a batch either succeeds with its exact charge or returns the batch unchanged | `sub:ownership`, `sub:operators` | Partial | the batch comes back unchanged. But operators may fill the memory up to the hard limit, so that nothing is left for writing to disk | F-001 |
| R-03 | One rule limits chunks by bytes in scans, joins, aggregates, windows and views, and targets below 16 KiB are refused | `sub:operators`, `sub:views` | Met | `OpContext::chunk_budget_bytes` is used in all of them | – |
| R-04 | Queues between stages are charged, limited, and emptied on errors | `sub:operators` | Met | read, and covered by a unit test | – |
| R-05 | View operators ask for memory before they allocate | `sub:views` | Met | read. In practice little changes: for one insert of 400 rows with texts of 4,000 to 13,000 bytes, all seven kinds of views are refused with 2,000,000 bytes (before: six), and two with 4,000,000 bytes (before: two) | – |
| R-06 | Asynchronous views repeat a step that was refused memory, without losing or repeating a commit, and always get on | `sub:async` | Partial | random test with 400,000 bytes: no stopped view and no difference. Before, more than 150 checks failed because the worker had stopped. But the repeats can go on forever | F-002 |
| R-07 | Storage of a stream that was dropped for being too slow is freed together with its charge | `sub:async` | Met | read, and 5,535 snapshots without a difference | – |
| R-08 | The gate runs all listed probes, and findings of Tier 1 are closed | `sub:gate` | Partial | the results document marks many probes as not implemented, and the stress loop as not completed | F-003 |

## 4. Canonical findings

### F-001: Sorts with several workers fail far more often when memory is short

- **Severity / Confidence / Category:** Medium / Confirmed (measured) / correctness
- **Slice / Req ID:** `sub:operators` / R-02
- **Location:** `src/exec/pipeline/sort.rs:1179` (staging up to the hard limit) and `:1246` (room for the direct flush)
- **Issue and failure scenario:** Each worker stores batches until the hard limit is reached, and only then starts to write them to disk. Writing needs some more memory for keys and blocks. If the other workers have used it up, the query fails, although its data could go to disk. Before this commit, some of this memory was not charged, so the query went over the limit by a little and finished. Now it is charged, and the query is refused, usually for less than 700 bytes. Whether that happens depends on timing, so the same query can work and then fail.
- **Evidence:** 24 queries that sort 6,000 rows, four workers, several runs each, failed queries per run:

  | Limit | Build | `e9749bf` | `ff190ce` | HEAD |
  | --- | --- | --- | --- | --- |
  | 524,288 | debug | 1, 0, 2 | 8, 10, 13 | – |
  | 524,288 | optimized | 2, 0, 0, 4 | 8, 4, 6, 8 | 0, 0, 0, 0 |
  | 262,144 | optimized | 8, 8, 8, 8 | 9, 9, 8, 12 | 8, 11, 10, 8 |
  | 1,048,576 | optimized | 0 | 0 | 0 |

  The results document describes the cause in "Staging still admits up to the hard limit in most sinks", but not that sorts fail more often because of it.
- **Fix and regression test:** stop storing at the point where writing to disk should start, as the build side of hash joins already does with `with_admission_ceiling`, or reserve the memory for writing before the first batch is stored. Repeat a sort with four workers and 512 KiB 50 times, and expect no refusal.
- **At HEAD:** fixed at 524,288 bytes. At 262,144 bytes, about as many sorts are refused as before this commit

### F-002: An asynchronous view waits forever for memory that other views hold

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / correctness
- **Slice / Req ID:** `sub:async` / R-06
- **Location:** `src/dbsp/view.rs`, `async_view_worker_loop`, the three places that call `wait_for_release`
- **Issue and failure scenario:** If the worker is refused memory, it gives back its own work memory. If anything else in the database still holds memory, it waits up to 20 ms and tries again, without a limit. The rows that other views keep in memory are never given back, unless their tables change. Those views could write them to disk, but nobody asks them to. So the view stays behind for good. No error is recorded, `wait_for_view_commit_ts` only reports a timeout, and queries on the view return old rows.
- **Evidence:** limit 1,000,000 bytes. Eight small views hold 421,648 bytes. Then an insert of 45 rows with 5,000 bytes each into another table is committed. The asynchronous view on that table had not caught up after 30 seconds. After the eight views were dropped, it caught up at once. `5cb33ab` handles this size, but hangs in the same way with six views and 60 rows. It also hangs in the random view test (1,000,000 bytes, texts up to 6,000 bytes, seed 1001), where a debugger shows the worker in `wait_for_release`.
- **Fix and regression test:** before waiting, ask the other views to write their rows in memory to disk. If no memory has been released for some seconds, record that the view is waiting, so that it can be seen from outside. Test: the case above, and expect the view to catch up.
- **At HEAD:** open. With ten views that hold 573,418 bytes and 60 rows, the view had not caught up after 30 seconds. The random test hung in 5 of 6 runs

### F-003: The gate of the plan was not fully run

- **Severity / Confidence / Category:** Low / Confirmed (documented by the author) / test-gap
- **Slice / Req ID:** `sub:gate` / R-08
- **Location:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_A1.1_results.md`, "6A probe results", "Open issues" and "Stress testing"
- **Issue and failure scenario:** The plan asks for all probes and for closed Tier 1 findings before the next step. The results openly list what is missing: two managers, several readers with different drop orders, asynchronous progress with refused memory, skewed rows, and a completed run of the 60-run stress loop. One failure of that loop stayed unexplained, and views over rows of 4 KiB or more fail with a limit of 2 MiB. The plan says for each open item to name an owner and a milestone, which the document does not do.
- **Evidence:** the document itself. The three tests that failed in the author's loop passed here in 30 of 30 runs each, six at a time.
- **Fix and regression test:** carry the missing probes over to the next milestone by name.
- **At HEAD:** not relevant any more. The plan passes the open items on to A1.2

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:async`: An asynchronous view waits forever for memory that other views hold. At HEAD: open
- F-001 (Medium), `sub:operators`: Sorts with several workers fail far more often when memory is short. At HEAD: fixed at 512 KiB
- F-003 (Low), `sub:gate`: The gate of the plan was not fully run. At HEAD: not relevant any more

## 6. High-leverage adversarial and differential tests to add

- **F-001:** count refused queries instead of only comparing results. A fixed set of sorts, run several times with four workers at 256 KiB, 512 KiB and 1 MiB, shows such a change at once.
- Keep the random test of views at a limit where asynchronous views are refused memory now and then. It covers the "async progress" probe that is missing here, and with long texts it finds F-002.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `ff190ce`, debug build | 765 passed, 0 failed, 0 ignored |
| Random changes, 30 kinds of views, compared with their queries: much memory, 400,000 bytes with two writing threads, and long texts with 1,000,000 bytes | 5,606, 1,921 and 1,400 comparisons, no difference |
| Change streams under concurrent writes | 5,535 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 201, 15 and 0 (before: 196, 16 and 0) |
| 60 aggregate queries with two workers, 200,000 and 1,000,000 bytes, optimized build | no more refusals than before, and about the same time |
| Times of 15 queries and of changes under four views, optimized build, against `e9749bf` | the same within the noise of this machine |
| Three tests that were unstable in the author's stress loop, 30 runs each under load | no failure |

F-001 of `review/e9749bf` (panic with long keys) is still there: the same view with 10,000-byte texts and 64,000,000 bytes panics at `src/exec/spill/run_file.rs:3403`. F-002 of that report (slow deletes of the smallest values) is unchanged here (about 96 ms).

**Not verified**

- The results document reports 8 to 12 percent slower top-k queries and up to 10 percent slower simple aggregates with four workers. I did not repeat this measurement.
- That no allocation happens before its charge was only checked by reading and by the commit's own tests.
- The full stress loop of 60 runs was not repeated.
