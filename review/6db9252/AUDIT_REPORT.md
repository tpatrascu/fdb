# Audit report: `6db9252`

**fix part 10 final review/31d4676/**

- **Target:** `6db9252` (2026-12-13), range `6db9252^..6db9252`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-025 and F-026, and the final report `review/31d4676/REMEDIATION_REPORT.md`
- **Method:** One auditor read all changes, ran all tests, switched off seven checks in a copy of the code to see whether the new tests notice it, and repeated the unstable test many times in the commit before, here, in the next commit with code and at HEAD
- **Line numbers:** those of `6db9252`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The last part of the fixes for the review of spilling. It changes only tests and documents, no code that runs in the product. The new tests are good: they compare results bit by bit, check that queries really spill, and check that memory and files are released. Six of seven deliberately broken checks are noticed. The seventh changes nothing that can be observed.

The final report says that all findings are verified and that spilling is ready for production. One of the tests it relies on fails now and then, because a query with windows is refused depending on timing (F-001). The report also leaves out known costs of the fixes (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:unit-tests` | test modules in `src/exec/pipeline/scheduler.rs` and `src/exec/spill/{hash_part,manager,memory,merge,run_file}.rs` | R-01 |
| `sub:sql-tests` | `tests/spill_tests.rs` | R-02, R-03 |
| `sub:docs-and-notes` | `REMEDIATION_REPORT.md`, `REMEDIATION_STATE.md` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-025: unit tests for competing reservations, each checksum, distribution to partitions, merging and canceling | `sub:unit-tests` | Met | with a switched-off checksum (five kinds), or with the smallest instead of the largest partition written first, exactly the matching test fails | – |
| R-02 | F-026: SQL tests with more than 50 MiB of data and a limit of 2 MiB, compared with a run that doesn't spill | `sub:sql-tests` | Met | the tests check the size of the input, the plan, that the query spilled, and that the reference didn't | F-003 |
| R-03 | F-026: windows, shared subqueries, canceling and cleaning up | `sub:sql-tests` | Partial | covered, but the test of windows is not stable | F-001 |
| R-04 | The final report describes the state correctly | `sub:docs-and-notes` | Partial | the numbers are right: 683 tests pass here too | F-001, F-002 |

## 4. Canonical findings

### F-001: A query with windows is refused depending on timing, so a final test fails now and then

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sql-tests` / R-03
- **Location:** `tests/spill_tests.rs:978` (the test), `src/exec/pipeline/sort.rs:1019` and `:904` (the cause), `src/exec/pipeline/spool.rs:557`
- **Issue and failure scenario:** The test runs windows over 4,000 rows with 256 KiB and two workers. Sorting stages blocks that were read back from a file. Such a block keeps the charge of its reader, and the sort charges the same bytes again. While writing a run, the staged blocks and their joined copy are charged together as well. If the other worker reads its next block at that moment, no memory is left and the query fails. The same query works the next time.
- **Evidence:** with 6 copies of the test at a time, 3 of 30 runs failed, and it also failed once in a normal run of all tests. A recording shows the refused request: `spool_read_block`, 14,340 bytes with 250,890 of 262,144 in use. The commit before has the same problem (3 of 40), so this commit didn't cause it. The final report lists the requirement as "Met" and doesn't mention failures.
- **Fix and regression test:** copy staged blocks and release the charge of the reader, and release the staged blocks as soon as they are joined. The next commit with code, `8386ae1`, does this (N-001): 0 of 40 runs failed there. Run the test several times at once in the final check.
- **At HEAD:** the test fails again: 4 of 66 runs, with the same refused request (`spool_read_block`)

### F-002: The final report leaves out known costs of the fixes

- **Severity / Confidence / Category:** Low / Confirmed (measured) / docs
- **Slice / Req ID:** `sub:docs-and-notes` / R-04
- **Location:** `review/31d4676/REMEDIATION_REPORT.md:3` and `:79`
- **Issue and failure scenario:** The report calls spilling ready for production and lists the remaining risks. Three effects of the fixes are missing. Aggregates with `DISTINCT` are two to eight times slower if everything fits in memory (`review/df43d22`, F-002). Queries with very little memory are refused more often than before (`review/de75444`, F-002). Sorts by long texts with four workers fail depending on timing (`review/de75444`, F-001). Someone who reads only the report doesn't expect slower queries.
- **Evidence:** the measurements in the two reports. This commit doesn't change the code, so they apply here too. The report contains no timing at all.
- **Fix and regression test:** measure a few typical queries before and after such a series, and write the result into the report.
- **At HEAD:** the report is unchanged. `DISTINCT` aggregates are still slow

### F-003: The new SQL tests need more than a minute and a half in a debug build

- **Severity / Confidence / Category:** Low / Confirmed (measured) / test-gap
- **Slice / Req ID:** `sub:sql-tests` / R-02
- **Location:** `tests/spill_tests.rs:841`, `:1240` and `:468`
- **Issue and failure scenario:** The normal test run uses the debug build. The file now takes 102 seconds instead of 27, and three tests take 92, 85 and 57 seconds. All other test files finish much sooner. People who wait for tests tend to leave such files out, and then the good checks don't help.
- **Evidence:** times of the single tests, four at a time, on a machine with 7 cores. In an optimized build the whole file takes 17 seconds according to the report.
- **Fix and regression test:** use 5 to 10 MiB and a smaller limit in the debug build, and the full size only in the optimized one. Or compile the tests with light optimization.
- **At HEAD:** partly fixed: 73, 23 and 11 seconds

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:sql-tests`: A query with windows is refused depending on timing. At HEAD: there again
- F-002 (Low), `sub:docs-and-notes`: The final report leaves out known costs of the fixes
- F-003 (Low), `sub:sql-tests`: The new SQL tests need more than a minute and a half in a debug build. At HEAD: partly fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001:** a test that holds the block of a second worker at the worst moment, instead of waiting for it to happen by chance. Count the charge of a block that is staged: it must be counted once.
- Run `tests/spill_tests.rs` with several copies at once before a series of fixes is called finished.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `6db9252`, debug build | 682 passed, 1 failed (F-001). The failed test passes alone, so all 683 passed at least once |
| Five checksums switched off one by one | each time exactly `run_file_reports_crc_failures_for_each_damaged_region` fails |
| Smallest instead of largest partition written under pressure | exactly `radix_global_pressure_flushes_the_largest_staged_partition_first` fails |
| Check for canceling after a flush step switched off | no test fails. The loop checks again before it returns anything, so nothing changes for the caller |
| Changes outside test modules | none |

**Not verified**

- The times of the optimized build in the report were not repeated.
- The run of the final report with the other machine settings can't be checked afterwards.
