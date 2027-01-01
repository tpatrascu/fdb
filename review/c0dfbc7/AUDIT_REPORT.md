# Audit report: `c0dfbc7`

**fix part 3 review/31d4676/**

- **Target:** `c0dfbc72e86beebea808b1236921c714c82cf5ed` (2026-12-10 22:04:02 +0200), range `c0dfbc7^..c0dfbc7`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, finding F-013
- **Method:** One auditor read all changes and compared random queries with SQLite at four memory limits. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `c0dfbc7`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The third part of the fixes for the review of spilling. It repairs the schema errors that `0874f8a` introduced and removes the output for debugging. Results are collected within the memory limit.

Queries with little memory still fail more often than before, and one of the repository's own tests passes only if the tests run one after the other (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:spill-core` | `src/exec/spill/{merge,run_file,hash_part,memory}.rs`, `src/cdc/codec.rs` | R-01, R-02 |
| `sub:operators` | `src/exec/pipeline/{window,sort,spool,plan}.rs`, `tests/spill_tests.rs` | R-01 |
| `sub:results` | `src/sql/executor.rs` | R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-013: reading and writing spill files counts against the limit, and queries still finish | `sub:operators` | Partial | 1 of 11 SQL tests for spilling fails when the tests run at the same time | F-001 |
| R-02 | The schema errors from `0874f8a` are gone | `sub:spill-core` | Met | none in the random queries. `normalize_partition_batch` gives every part the schema of the partition | – |
| R-03 | Rows of a result are collected within the limit | `sub:results` | Met | read | – |

## 4. Canonical findings

### F-001: Queries still exceed a small memory limit that was enough before F-013

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:operators` / R-01
- **Location:** `tests/spill_tests.rs:531`, `review/31d4676/REMEDIATION_STATE.md:30`
- **Issue and failure scenario:** The notes call F-013 verified, with all 11 SQL tests for spilling passing one after the other. That is true here too. But with `cargo test` as usual, where tests run at the same time, one of them failed, because a window query exceeded its memory limit. So the query is right at the limit, and a slightly different order of work decides whether it runs. Random queries show that this is common: far more are refused than before `0874f8a`, where the work on F-013 began.
- **Evidence:** `external_window_and_spilled_multi_consumer_cte_match_in_memory` failed with `MemoryLimitExceeded` in the run of the whole test suite. It passed in three runs alone and in one run of all 11 tests in series. With 24,000 bytes, 342 of 3,094 random queries exceed the limit (12 at `711a1c9`), with 200,000 bytes 16 (2), and with 60,000 bytes 102 of 3,080 (3).
- **Fix and regression test:** make the window operator reserve the space for its output before it reads the next block. The failing test covers it.
- **At HEAD:** the refusals are more frequent still: 1,342, 698 and 964 in the same queries (`c7646b8`), and none with 100,000,000 bytes. I didn't look for the cause there. The notes of `ca6c7cd` report the same failure in a run in series and reopen F-013

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:operators`: Queries still exceed a small memory limit that was enough before F-013. At HEAD: the refusals are more frequent still: 1,342, 698 and 964 in the same queries (`c7646b8`), and none with 100,000,000 bytes

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run the window test alone and together with the others, and with limits from 24,000 to 200,000 bytes.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `c0dfbc7`, debug build | 607 passed, 1 failed, 0 ignored (failed: `external_window_and_spilled_multi_consumer_cte_match_in_memory`) |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result and no schema error, see F-001. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| The failing test alone, three times, and all 11 tests of `tests/spill_tests.rs` in series | all pass |
| Files and memory still held after the queries | none |

**Not verified**

- How often the window test fails was not measured.
