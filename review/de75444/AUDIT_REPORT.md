# Audit report: `de75444`

**fix part 7 review/31d4676/**

- **Target:** `de754442eaccfca71394a0098c757868aa58f38b` (2026-12-12 00:25:59 +0200), range `de75444^..de75444`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, finding F-014, which the commit before had started
- **Method:** One auditor read all changes, ran the repository's tests, compared random queries with SQLite at four memory limits, and traced refused reservations in a separate copy
- **Line numbers:** those of `de75444`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The seventh part of the fixes for the review of spilling. It finishes F-014: sorts, joins and window functions reserve the memory they hold. A new lock lets only one worker of a sort write to disk at a time. Partitioned joins now size their partitions by the memory that is free. This repairs the two tests that failed in the commit before, and no query returned a wrong row.

Two weaknesses remain. Sorts by long texts with four workers can still fail depending on the timing (F-001), though less often than before. With very small limits, more queries are refused than before (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sort-window` | `src/exec/pipeline/{sort,window}.rs`, `src/exec/spill/merge.rs` | R-01, R-02 |
| `sub:join-radix` | `src/exec/pipeline/join.rs`, `src/exec/spill/{hash_part,run_file}.rs` | R-03 |
| `sub:notes` | `review/31d4676/REMEDIATION_STATE.md` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-014: sorting and window functions hold no memory that isn't reserved, and release it after writing | `sub:sort-window` | Met | `src/exec/pipeline/sort.rs:904`, `:1019`. Nothing was still reserved after any query | – |
| R-02 | Sorts with several workers don't fail because of each other | `sub:sort-window` | Partial | `src/exec/pipeline/sort.rs:1047`. The two tests that failed before passed 12 of 12 times | F-001 |
| R-03 | F-014: joins reserve the table, the block being read and what the next operator needs | `sub:join-radix` | Met | `src/exec/pipeline/join.rs:1177`, `:2824`, `:3076` | F-002 |
| R-04 | The notes describe the new state | `sub:notes` | Met | the counts and causes in the notes agree with the code | – |

## 4. Canonical findings

### F-001: Sorts by long texts with four workers can still fail depending on the timing

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sort-window` / R-02
- **Location:** `src/exec/spill/run_file.rs:941` (`spill_index_entry`), `src/exec/pipeline/sort.rs:1047` (`SortLocal::consume`)
- **Issue and failure scenario:** The new lock stops other workers from collecting rows while one worker writes. But they keep the rows that they already have, and nothing makes them give these up. If they hold almost all memory, the worker that writes can't even reserve the few hundred bytes for the entry of a block in the file's index. It splits its rows down to a single one and then fails. With long sort keys an entry needs more memory, because it contains the first and last key. So a valid `ORDER BY` sometimes fails.
- **Evidence:** 6,000 rows with texts of about 310 bytes, sorted by the text, four workers, 524,288 bytes: 5 of 8 runs refused in the first series and 16 of 48 in the second. In 14 of these 16, `spill_index_entry` was the refused reservation, and `sort_run_keys` in the other 2. All 16 runs with one or two workers succeed. The commit before refused 8 of 8 with four workers, so this is better than it was.
- **Fix and regression test:** reserve the space for writing one row, including its index entry, before a worker collects rows, as `sort_single_row_flush_headroom` already does for a batch that arrives. Run the sort above 20 times with four workers.
- **At HEAD:** not seen any more. All 48 sorts with 524,288 bytes succeed. With 262,144 bytes, HEAD always refuses the sort by text, so the outcome doesn't depend on the timing

### F-002: With a very small limit, more queries are refused than before

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:join-radix` / R-03
- **Location:** `src/exec/spill/hash_part.rs:247` (`gather_partition`)
- **Issue and failure scenario:** Rows for a partition are now gathered in pieces of at most a sixteenth of the limit. Each piece is charged 384 bytes per column and 384 more. With a limit of 24,000 bytes, a piece may have 1,500 bytes, but five columns alone are charged 2,304. So each row becomes its own piece, and the fixed charges fill the memory instead of the rows.
- **Evidence:** 400 random queries each. With 24,000 bytes, 199 and 192 were refused instead of 181 and 171. 44 queries failed only here and 5 only in the commit before. Without this one limit, and everything else unchanged, 176 instead of 198 were refused. Undoing any of the other five changed limits made no difference. With 60,000 and 200,000 bytes, slightly fewer queries are refused than before.
- **Fix and regression test:** don't let the size of a piece fall below a few times its fixed charge. Count the refused queries of a fixed set at several limits in a test, so that changes are noticed.
- **At HEAD:** still there, and stronger: 272 and 252 of the same 400 queries are refused with 24,000 bytes. Whether the cause is still the same wasn't checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:sort-window`: Sorts by long texts with four workers can still fail depending on the timing. At HEAD: not seen any more
- F-002 (Low), `sub:join-radix`: With a very small limit, more queries are refused than before. At HEAD: still there, and stronger

## 6. High-leverage adversarial and differential tests to add

- **F-001:** sort 6,000 rows by a text of 310 bytes, 20 times with one, two and four workers and 524,288 bytes. No run may be refused.
- **F-002:** a fixed set of queries with limits from 24,000 to 200,000 bytes. Compare the number of refused queries with a stored value.
- A sort in which one worker is cancelled while another waits for the new lock. The test must end and leave no files.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `de75444`, debug build | 648 passed, 0 failed, 0 ignored |
| `external_sort_and_large_topk_match_in_memory_byte_for_byte`, `fifty_mib_dataset_under_two_mib_memory_limit_sort_agg_and_join` and `grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory`, repeated | each passed 12 of 12 times |
| 400 random queries, two workers, compared with SQLite, with 24,000, 60,000, 200,000 and 100,000,000 bytes | no wrong result. 199, 73, 13 and 0 were refused (181, 79, 15 and 0 in the commit before) |
| 400 other random queries, one worker, with 24,000, 60,000 and 200,000 bytes | no wrong result. 192, 77 and 17 were refused (171, 82 and 20 in the commit before) |
| 24 sorts of 6,000 rows with one, two and four workers, with 262,144 and 524,288 bytes | no wrong result. Refused with 262,144 bytes: 24, 8 and 8 (24, 12 and 18 before). With 524,288 bytes: 0, 0 and 5 (0, 6 and 9 before) |
| Time with four workers, 60,000 rows, optimized build, best of 3, in the commit before and here, with 4,000,000 bytes | sort 150 and 158 ms, sort by text with `LIMIT` 265 and 256 ms, join 70 and 69 ms, window function 67 and 59 ms. So writing one after the other costs nothing measurable here |
| Deadlock between the new lock and the lock of the shared state | read: `combine` takes the shared state first and then the lock for writing. Nobody who holds the lock for writing waits for the shared state |

**Not verified**

- The checks that the notes name for the release build (`concurrency_tests`) weren't repeated.
- The numbers of refused queries vary by about 2 between runs of the same program.
