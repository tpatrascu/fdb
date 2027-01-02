# Audit report: `1cd4b60`

**fix part 9 review/31d4676/**

- **Target:** `1cd4b6037eb8ebe580094000d856600cde8600cd` (2026-12-12 23:22:20 +0200), range `1cd4b60^..1cd4b60`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-006 and F-016
- **Method:** One auditor read all changes, compared aggregates and random queries with SQLite at several memory limits, and ran the consolidating merge in a small program of its own, in the commit before, here and at HEAD
- **Line numbers:** those of `1cd4b60`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The ninth part of the fixes for the review of spilling. Aggregates with `DISTINCT` now spill for all shapes of queries, and the test that failed in the commit before passes again. Files of spilled groups keep only 16 bytes per block in memory. Merging rows with weights no longer holds a whole group of equal keys. Both findings are fixed, and no query returned a wrong row.

The new merge of rows with weights has two weaknesses. It is four to six times slower if the keys have few rows (F-001). After a canceled or refused call, the next call says that there are no more rows (F-002). At this commit, only tests use this kind of merge.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:aggregate` | `src/exec/pipeline/agg.rs`, `src/exec/pipeline/agg/distinct_keys.rs` | R-01 |
| `sub:spill-core` | `src/exec/spill/{hash_part,memory,run_file}.rs` | R-01, R-02 |
| `sub:merge` | `src/exec/spill/merge.rs` | R-03, R-04 |
| `sub:docs-and-notes` | `docs/EXECUTION.md`, `REMEDIATION_STATE.md` | R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-006: several and mixed `DISTINCT` aggregates and one large group spill | `sub:aggregate` | Met | with 60,000 bytes 11 of 60 such queries are refused, 50 in the commit before and 12 before the new implementation | – |
| R-02 | Spilled groups with many blocks leave memory for reading them | `sub:spill-core` | Met | 16 bytes per block. The files keep their format and can be opened by the normal reader | – |
| R-03 | F-016: merging rows with weights holds a bounded part of a group, and returns at most the requested number of rows | `sub:merge` | Met | a group that doesn't fit is read again for each window. Reading showed that each row is counted exactly once, and the sums of the weights were right in all runs | F-001 |
| R-04 | F-016: canceling works in the middle of a group | `sub:merge` | Met | it is checked for each row | F-002 |
| R-05 | Documents and notes describe the new state | `sub:docs-and-notes` | Met | the notes name the repeated reading of large groups | – |

## 4. Canonical findings

### F-001: Merging rows with weights is four to six times slower if the keys have few rows

- **Severity / Confidence / Category:** Low / Confirmed (measured) / perf
- **Slice / Req ID:** `sub:merge` / R-03
- **Location:** `src/exec/spill/merge.rs`, `admit_zset_candidate` and `scan_zset_window`
- **Issue and failure scenario:** For each different row, the merge now copies the row into a batch of its own with one array per column, encodes the whole row as a byte string, and creates a hash table for each key. Only then are the rows put together again. Before, the merge remembered positions in the blocks. That was the cause of F-016, but only groups that don't fit need the copies. Usually a key has one or two rows.
- **Evidence:** three sorted inputs in memory, two columns, optimized build, best of 3, in the commit before and here. 100,000 rows each and one row per key and input: 38 and 251 ms. Ten rows per key: 40 and 159 ms. With 2,000 rows per key the new merge is faster: 62 and 31 ms.
- **Fix and regression test:** treat a key with a single row, or whose rows lie in the current blocks, as before, and copy rows only if a block must be released. Measure the three cases in a benchmark.
- **At HEAD:** still there: 306, 189 and 34 ms. But HEAD uses this kind of merge only in tests. Stored views have their own kind, which this program didn't measure

### F-002: After a canceled or refused call, the merge reports the end of the rows

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:merge` / R-04
- **Location:** `src/exec/spill/merge.rs`, `next_batch_consolidate` and `clear_position`
- **Issue and failure scenario:** If a call fails, the merge forgets its position. The next call finds no more input and returns `None`, which means that all rows were read. Someone who frees memory after a refused call and tries again gets only a part of the rows and no error. Merging without weights keeps its position after a refused reservation, so both kinds behave differently behind the same public function.
- **Evidence:** 1,000 rows. The first call returns 100, the second is canceled and gives an error, and the third returns `None`. In the commit before, the third and later calls returned the other 900 rows. All callers in the repository stop after the first error, so no query is affected.
- **Fix and regression test:** remember that the merge has failed, and return an error from all later calls. Test a call after a canceled and after a refused one.
- **At HEAD:** still there, with the same result of the program

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Low), `sub:merge`: After a canceled or refused call, the merge reports the end of the rows. At HEAD: still there
- F-001 (Low), `dom:concurrency-perf`: Merging rows with weights is four to six times slower if the keys have few rows. At HEAD: still there, but only tests use it

## 6. High-leverage adversarial and differential tests to add

- **F-002:** cancel at every possible call of a merge over three inputs. Every later call must return an error.
- A random test of the merge with weights against a simple model: few different keys and rows, weights that cancel each other, blocks of one to five rows, and limits from "one row fits" to "everything fits". The order and the weights must be the same.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `1cd4b60`, debug build | 674 passed, 0 failed, 0 ignored |
| 60 aggregates with `DISTINCT`, mixed with others, with a large group and groups of only `NULL`, compared with SQLite, with 60,000, 150,000 and 400,000 bytes | no wrong result. Refused: 11, 2 and 0 (50, 9 and 0 in the commit before) |
| 400 random queries, two workers, compared with SQLite, with 24,000, 60,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 207, 86, 14 and 0 (209, 91, 15 and 0 before) |
| 400 other random queries, one worker, with 24,000 and 200,000 bytes | no wrong result. Refused: 184 and 16 (187 and 16 before) |
| Merge with weights, 60,000 to 300,000 input rows | the same number of rows and the same sum of the weights as in the commit before and at HEAD |
| Windows over a large group | read: later windows skip rows that were returned already, and add up the weights from the first row of the key. The order stays that of the first row seen |

**Not verified**

- Windows over large groups were read and are covered by the commit's own tests, but not compared with a model on random inputs.
- `DISTINCT` aggregates are still slow in memory, see F-002 in `review/df43d22`. This commit doesn't change that.
