# Audit report: `0874f8a`

**fix part 2 wip review/31d4676/**

- **Target:** `0874f8a8b4f0c8cfed67be85e011cd5e6a151cad` (2026-12-10 17:03:05 +0200), range `0874f8a^..0874f8a`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-009, F-017, F-022 and F-027. F-013 is marked as in progress
- **Method:** One auditor read all changes and compared random queries with SQLite at four memory limits. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `0874f8a`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The second part of the fixes for the review of spilling. `LIMIT` no longer loses rows that an operator still holds, and finished queries release their files earlier. These fixes hold.

The unfinished part breaks queries with little memory: some fail with a schema error (F-001), and many more exceed the limit (F-002). Four of the repository's own tests fail. The commit is marked as work in progress, and no query returned a wrong result.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:scheduler-and-joins` | `src/exec/pipeline/{scheduler,join,plan}.rs` | R-01, R-03 |
| `sub:spill-core` | `src/exec/spill/{merge,run_file,hash_part,memory,mod}.rs`, `src/exec/pipeline/{spool,sort,window}.rs`, `tests/spill_tests.rs` | R-02, R-05 |
| `sub:codec-and-docs` | `src/cdc/codec.rs`, `docs/STORAGE_FORMAT.md` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-009: `LIMIT` lets operators behind it return the rows they hold | `sub:scheduler-and-joins` | Met | read, and no wrong result in the random queries | – |
| R-02 | F-017: a merge continues with rows in memory after a file has ended | `sub:spill-core` | Met | read, and no wrong result in the random queries | – |
| R-03 | F-022: a finished query releases files and memory | `sub:scheduler-and-joins` | Met | nothing was still held after the random queries | – |
| R-04 | F-027: errors and limits of spill files are described | `sub:codec-and-docs` | Met | read | – |
| R-05 | F-013: reading and writing spill files counts against the limit, and queries still finish | `sub:spill-core` | Broken | counted, but 4 tests fail | F-001, F-002, F-003 |

## 4. Canonical findings

### F-001: Queries that spill fail with a schema error

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:spill-core` / R-05
- **Location:** `src/exec/spill/hash_part.rs`, `src/exec/batch.rs:339` (`ExecBatch::concat`)
- **Issue and failure scenario:** The partitions of a join or an aggregation are now collected and joined into larger blocks before they are written. `ExecBatch::concat` demands exactly the same schema for all parts, but a part can have stricter rules for NULL than the partition. So a valid query fails as soon as it has to spill, and works with more memory.
- **Evidence:** Random queries against SQLite: 36 of 3,094 fail this way with a limit of 24,000 bytes, 12 with 200,000, and 10 of 3,080 with 60,000. None do with 100,000,000 bytes, and none did in the commit before. The repository's own test `fifty_mib_dataset_under_two_mib_memory_limit_sort_agg_and_join` fails with the same error.
- **Fix and regression test:** give every part the schema of the partition before collecting it. Test a join whose input forbids NULL where the partition allows it.
- **At HEAD:** not there any more. `c0dfbc7`, the next part, fixes it, and `main` (`c7646b8`) has no such error in the same queries

### F-002: Far more queries exceed a small memory limit than before

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:spill-core` / R-05
- **Location:** `src/exec/spill/memory.rs:276` (`try_grow`), `review/31d4676/REMEDIATION_STATE.md:30`
- **Issue and failure scenario:** Reading and writing spill files now counts against the memory limit, which is the aim of F-013. But the operators don't make room for it, so queries fail that ran with the same limit before. The notes on the fixes say so: "SQL spill 7/11", in progress.
- **Evidence:** With 24,000 bytes, 360 of 3,094 random queries exceed the limit instead of 12, with 200,000 bytes 29 instead of 2, and with 60,000 bytes 119 of 3,080 instead of 3. Three more tests in `tests/spill_tests.rs` fail for this reason.
- **Fix and regression test:** reserve the space for reading and writing before an operator fills its memory. The failing tests cover it.
- **At HEAD:** the refusals are more frequent still: 1,342, 698 and 964 in the same queries (`c7646b8`), and none with 100,000,000 bytes. I didn't look for the cause there

### F-003: An environment variable for debugging was left in the code

- **Severity / Confidence / Category:** Low / Confirmed (read) / architecture
- **Slice / Req ID:** `sub:spill-core` / R-05
- **Location:** `src/exec/spill/memory.rs:278`
- **Issue and failure scenario:** Every refused reservation reads `FDB_SPILL_ADMISSION_TRACE` and, if it is set, prints to the standard error output of the program that uses the library.
- **Evidence:** Read in the code.
- **Fix and regression test:** remove it.
- **At HEAD:** not there any more. `c0dfbc7` removed it

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:spill-core`: Queries that spill fail with a schema error. At HEAD: not there any more

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:spill-core`: Far more queries exceed a small memory limit than before. At HEAD: the refusals are more frequent still: 1,342, 698 and 964 in the same queries (`c7646b8`), and none with 100,000,000 bytes
- F-003 (Low), `sub:spill-core`: An environment variable for debugging was left in the code. At HEAD: not there any more

## 6. High-leverage adversarial and differential tests to add

- **F-001:** join and aggregate inputs with different rules for NULL, with a limit that forces spilling.
- **F-002:** run the statements in `tests/spill_tests.rs` with limits from 24,000 to 200,000 bytes, and check that the number of refused ones doesn't grow.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `0874f8a`, debug build | 600 passed, 4 failed, 0 ignored (failed: `external_sort_and_large_topk_match_in_memory_byte_for_byte`, `external_window_and_spilled_multi_consumer_cte_match_in_memory`, `fifty_mib_dataset_under_two_mib_memory_limit_sort_agg_and_join`, `partitioned_hash_aggregate_distinct_and_except_match_in_memory`) |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result, see F-001 and F-002. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| The same queries in the commit before (`711a1c9`) and the next part (`c0dfbc7`) | 711a1c9: no schema error. c0dfbc7: no schema error, but 342, 16 and 102 refusals |

**Not verified**

- Which operator causes how many of the refusals was not measured.
