# Audit report: `885709c`

**implement A1.3**

- **Target:** `885709cff564a13eee0319e2cc9ebeb5d868bb80` (2026-12-17 12:12:25 +0200), range `885709c^..885709c`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_A1.3.md`, with its verification gates in section 4
- **Method:** One auditor read the changes outside tests, of `join.rs` only the first half. The random view test, the change stream test, the comparison with SQLite, a new test with several sessions and the timing sets ran, and were compared with `5cb33ab`, the code before this commit
- **Line numbers:** those of `885709c`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

If a worker of a query is refused memory, it now asks the other workers of that query to write their stored rows to disk, and waits for their answers instead of for a fixed time. Joins, merges, set operators, top-k and the last step of views reserve memory before they store rows. With several sessions at once, far fewer queries are refused than before, and sorts with four workers hardly fail any more at 512 KiB.

No check found a wrong row, and the CPU work is the same as before. One thing got worse: with little memory and two writing threads, changes to tables under views are refused about twice as often (F-001). And reading rows back from disk did not take part in the new scheme, which the next commit fixes (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:relief` | `src/exec/pipeline/{pressure,scheduler,mod,spool}.rs`, `src/sql/executor.rs` | R-01 |
| `sub:operators` | `src/exec/pipeline/{sort,join,agg,window}.rs`, `src/exec/pipeline/agg/distinct_keys.rs` | R-02, R-03, R-05, R-07 |
| `sub:spill` | `src/exec/spill/{merge,hash_part,run_file,memory,workspace}.rs` | R-03, R-04 |
| `sub:views` | `src/dbsp/circuit.rs`, `src/dbsp/ops/{agg,mod,window}.rs`, `src/dbsp/view.rs` | R-06 |
| `sub:gate` | `tests/*`, `architecture_review_plan_A1.3_results.md`, `docs/*`, `AGENTS.md`, `src/lib.rs` | R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Workers of a query give memory back on request. Nobody waits for a fixed time or in a circle, and canceling wakes everybody | `sub:relief` | Partial | read. Four sessions at once, 64 queries: refused 31, 8 and 1 with 400,000, 1,000,000 and 3,000,000 bytes (before: 45, 24 and 2), no hang. Blocks read back from disk do not ask | F-002 |
| R-02 | Top-k and the direct flush of a sort reserve memory before they store rows | `sub:operators` | Met | 24 sorts with four workers and 524,288 bytes: refused 3, 0, 1 and 0 (before: 2, 1, 3 and 3) | – |
| R-03 | Joins and radix partitions reserve memory before they store rows | `sub:operators`, `sub:spill` | Met | joins with 1,000,000,000 and 4,000,000 bytes give the same rows and the same CPU work as before | – |
| R-04 | A merge reserves its memory before it starts, and takes only as many runs as fit | `sub:spill` | Met | read, and covered by unit tests | – |
| R-05 | `DISTINCT` and `EXCEPT` apply each row exactly once, also after a refusal | `sub:operators` | Met | 400 random queries with three limits agree with SQLite | – |
| R-06 | The last step of views reserves memory first. A refused commit changes neither rows nor the applied time | `sub:views` | Partial | random view tests: no difference after refused commits. But more commits are refused | F-001 |
| R-07 | Top-k is no longer slower | `sub:operators` | Met | documented: about half the time of before. Not measured here | – |
| R-08 | All gates pass on the final code | `sub:gate` | Partial | the results document still says "Status: running" for the last run. That run found F-002 | F-002 |

## 4. Canonical findings

### F-001: Changes under views are refused twice as often with two writers and little memory

- **Severity / Confidence / Category:** Medium / Confirmed (measured), cause only likely / performance
- **Slice / Req ID:** `sub:views` / R-06
- **Location:** `src/dbsp/ops/mod.rs`, `push_wide_weighted_batch`; `src/dbsp/ops/agg.rs`, `prepare_step` (the part named `finalize_group`)
- **Issue and failure scenario:** View operators now reserve an upper bound before they build rows: eight times the widest row plus 192 bytes for each row that is converted, and twice the estimated size of each group. They hold this amount while they also read blocks and merge runs. If two transactions are prepared at the same time, the two bounds do not fit next to the rows that views keep, and the change fails. The views hold no more memory between the changes than before, so the difference comes from the peak during a change.
- **Evidence:** random view test with up to seven views, 400,000 bytes and two writing threads, the same seeds. Refused changes per run: 197, 206, 251, 275 and 361 at `5cb33ab`, and 588, 515, 588, 537 and 552 here. In one run, 132 of 537 refusals happened in the new step `wide_conversion`. With one writer there is no clear difference.
- **Fix and regression test:** if a reservation for a whole chunk is refused, halve the chunk before other requests are made, and give the rest back before blocks are read. Alternatively prepare one transaction at a time again after a refusal. Count the refused changes in a fixed test with two writers.
- **At HEAD:** open, with about 440 refused changes per run

### F-002: Reading rows back from disk does not ask other workers for memory

- **Severity / Confidence / Category:** Low / Confirmed (found by the author) / correctness
- **Slice / Req ID:** `sub:relief` / R-01, R-08
- **Location:** `src/exec/pipeline/spool.rs`, `SpoolSource::next_batch` (`spool_read_block`), and `src/exec/pipeline/scheduler.rs`, `StageOutputQueue::pop`
- **Issue and failure scenario:** `EXCEPT` writes both inputs to disk and reads them back with several workers. If a read is refused memory while the other worker holds rows that it could write to disk, the query fails at once, although the new scheme could help. It depends on timing: the author saw it in about one of 12 runs of a test with 24 random inputs, 256 KiB and two workers. The commit was made while the last test run was still going on, and that run then found this.
- **Evidence:** the results document in `cb99a76`, section "Stress range 6", and the code. I did not reproduce it.
- **Fix and regression test:** request memory for these reads like other required memory. `cb99a76` does this and adds a test.
- **At HEAD:** fixed (`cb99a76`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:views`: Changes under views are refused twice as often with two writers and little memory. At HEAD: open
- F-002 (Low), `sub:relief`: Reading rows back from disk does not ask other workers for memory. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001:** a test with two writers, several views and little memory that counts refusals and reports the number. The existing tests only check that refused changes leave no trace.
- Several sessions with different queries on one database and a small limit. The new scheme works within one query, and no test in the repository covers queries that compete.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `885709c`, debug build | 821 passed, 0 failed, 1 ignored |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,830, 1,912, 5,606 and 1,401 comparisons, no difference |
| Change streams under concurrent writes | 5,980 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 231, 19 and 0 (before: 211, 15 and 0) |
| One insert of 400 rows with long texts under seven kinds of views | the same as before: with 2,000,000 bytes, one kind is refused |
| CPU instructions of 15 queries, five joins, 24 sorts and of changes under four views, optimized build, against `5cb33ab` | between 1 percent fewer and 2 percent more |

An asynchronous view stopped catching up in some of the runs with two writers. This is F-002 of `review/ff190ce`, which this commit does not change. The plan moves it to step A3.

I compared CPU instructions instead of times, because other programs were running on this machine.

**Not verified**

- The second half of the changes in `join.rs` (reading partitions back, and nested loops) was only tested, not read.
- The failures that the commit's own tests inject at each step were not repeated by hand.
- Top-k times were not measured.
