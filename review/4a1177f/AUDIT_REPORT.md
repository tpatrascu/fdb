# Audit report: `4a1177f`

**fix part 6 wip review/31d4676/**

- **Target:** `4a1177f0945b8843612e65b137947b936f8e4f6f` (2026-12-11 22:42:53 +0200), range `4a1177f^..4a1177f`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-007 and F-008. F-014 is marked as in progress
- **Method:** One auditor read all changes, compared window functions in memory, from disk and with SQLite, and repeated the sort and join tests. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `4a1177f`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The sixth part of the fixes for the review of spilling. `LAG`, `LEAD` and window frames with limits on both sides now also work if a partition doesn't fit in memory, and window functions no longer evaluate rows that they don't need. Both findings are fixed.

The commit also starts to count the memory of sorting, joins and window functions completely, which is right in itself. But sorts that worked before now fail with a memory error if several workers run (F-001), and two of the repository's own tests fail because of it. The notes don't mention them.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:window-replay` | `src/exec/pipeline/window.rs` | R-01, R-02 |
| `sub:memory-accounting` | `src/exec/pipeline/{sort,join}.rs`, `src/exec/spill/{hash_part,memory,run_file}.rs` | R-03 |
| `sub:docs-and-notes` | `docs/EXECUTION.md`, `REMEDIATION_STATE.md` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-007: `LAG`, `LEAD` and bounded `ROWS` frames give the same rows from disk as in memory | `sub:window-replay` | Met | `src/exec/pipeline/window.rs:1237`, `:1323`. 248 queries with frames, offsets and peers gave no wrong row with 120,000, 60,000 and 30,000 bytes | – |
| R-02 | F-008: without `ORDER BY` a partition is one peer group, and only the needed rows are evaluated | `sub:window-replay` | Met | `src/exec/pipeline/window.rs:1393`. Results are the same in memory, from disk and in SQLite | – |
| R-03 | F-014 (in progress): all memory is counted, and queries that fit still run | `sub:memory-accounting` | Partial | joins and sorts reserve what they hold, but sorts with several workers are refused | F-001, F-002 |
| R-04 | Documents and notes describe the new state | `sub:docs-and-notes` | Partial | `docs/EXECUTION.md` is right. The notes name only the join test as unreliable, not the two sort tests | F-001 |

## 4. Canonical findings

### F-001: Sorts that spill are now refused if more than one worker takes part

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:memory-accounting` / R-03
- **Location:** `src/exec/pipeline/sort.rs:965` (`SortLocal::consume`), `:747` (`flush_sorted_run`), `:890` (`flush_run_or_split`)
- **Issue and failure scenario:** A worker now keeps the memory for its collected rows reserved while it writes them to disk, and reserves the copy, the keys and the buffers for writing on top. That is the honest sum, but the check before it (`sort_workspace_exceeds_headroom`) only looks at the worker's own rows and the memory that is free at that moment. If another worker fills up in the meantime, nothing is left. The worker then splits its rows down to a single one and gives up. It doesn't wait for the other worker, whose memory would be free soon. So a valid `ORDER BY` fails, and whether it does depends on the timing.
- **Evidence:** `external_sort_and_large_topk_match_in_memory_byte_for_byte` (two workers, 262,144 bytes) fails 5 of 5 times on its own, and `fifty_mib_dataset_under_two_mib_memory_limit_sort_agg_and_join` (54 MiB, two workers, 2 MiB) failed once in two runs of all spill tests. In the commit before, both always passed. In my own test, 12 runs each of two sorts of 6,000 rows with 262,144 bytes: none refused with one or two workers, 2 of 12 each with four. None at `017a236`.
- **Fix and regression test:** reserve the space for writing one run per worker before rows are collected, or let one worker at a time write if the memory is short. Run the two tests many times with two and four workers.
- **At HEAD:** the dependence on timing was not seen any more, and the repository's tests pass (`c7646b8`). Each sort gives the same outcome in all 12 runs. But HEAD needs more memory: it always refuses both sorts of 900-byte rows with 262,144 bytes, also with one worker. With 1 MiB and one worker they run

### F-002: Window functions are refused more often with 120,000 than with 60,000 bytes

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:memory-accounting` / R-03
- **Location:** `src/exec/pipeline/window.rs:1806` (`WindowSink::finalize`), `:170` (`prepare_ram_window`)
- **Issue and failure scenario:** With a limit just above the size of the rows, a window function first tries to work in memory and then changes to the disk. Some queries then fail with a memory error, although the same query runs with half the limit. So raising the limit can break a query. The cause was not traced: the place above is where the operator changes from memory to disk.
- **Evidence:** 1,200 rows, one worker, 248 window queries. Refused with 120,000 bytes: 111 (72 in the commit before). With 60,000 bytes: 77 (194 before). For example, `MIN(s) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)` is refused with 120,000 bytes, which it also was before.
- **Fix and regression test:** find what still holds memory when the operator changes to the disk, and release it before the rows are written. Test the same queries with limits in small steps around the size of the rows.
- **At HEAD:** not there any more. `main` (`c7646b8`) refuses none of these queries with 120,000 bytes

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:memory-accounting`: Sorts that spill are now refused if more than one worker takes part. At HEAD: the dependence on timing was not seen any more, and the repository's tests pass (`c7646b8`)
- F-002 (Low), `sub:memory-accounting`: Window functions are refused more often with 120,000 than with 60,000 bytes. At HEAD: not there any more

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run the sort of `external_sort_and_large_topk_match_in_memory_byte_for_byte` 20 times each with one, two and four workers, and allow no memory error.
- **F-002:** run `MIN(s)` over a frame of four rows with limits from 60,000 to 200,000 bytes in small steps. Once it works, it must work with every larger limit.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `4a1177f`, debug build | 643 passed, 1 failed, 0 ignored (failed: `external_sort_and_large_topk_match_in_memory_byte_for_byte`) |
| 248 window queries with 11 kinds of frames, `LAG` and `LEAD` with fixed and computed offsets, and ranks, compared with SQLite | 246 agree. The other 2 use a `NULL` offset, which gives `NULL` as documented, and the default value in SQLite |
| The same with 120,000, 60,000 and 30,000 bytes, compared with the results in memory | no wrong result. 111, 77 and 247 were refused (72, 194 and 231 in the commit before) |
| The spill tests of the repository, repeated | see F-001. The chained join test, which the notes call unreliable, passed 5 of 5 times |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result. 412, 16, 102 and 0 queries exceeded the limit (340, 16, 95 and 0 in the commit before). Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| Processor time in memory, 200,000 rows, optimized build, best of 5, in the commit before and here | `ORDER BY c` 70 and 60 ms; `ORDER BY a, b, c` 110 and 100 ms; `s ORDER BY s` 100 and 90 ms; `ORDER BY a, b, c LIMIT 100` 30 and 50 ms; `RANK() OVER (PARTITION BY a ORDER BY b, c)` 150 and 140 ms; `SUM(c) OVER (PARTITION BY a ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW)` 140 and 130 ms |

**Not verified**

- The cause of the refused window functions (the second finding) was not traced.
