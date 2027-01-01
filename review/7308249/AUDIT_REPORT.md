# Audit report: `7308249`

**fix High review/9e88e40/**

- **Target:** `730824911b8b7f83bf6f97e94ec3963e071c6671` (2026-12-06 16:36:57 +0200), range `7308249^..7308249`, without uncommitted changes
- **Plan / spec:** `review/9e88e40/REMEDIATION_PLAN.md` (the High findings F-001 to F-006 and F-023, 16 others postponed)
- **Method:** One auditor read all changes, compared index streams with a model during writes, and measured them. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `7308249`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit fixes the High findings on scans, and the fixes work. Streams by index no longer collect all rows first and no longer hold the index lock while they read the table. Filters with thousands of conditions no longer overflow the stack, and `LIMIT 0` reads nothing.

With concurrent writes, 260 streams returned exactly the rows of their snapshot. One known speed problem remains and got a little worse (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:index-stream` | `src/index/mod.rs`, `src/db.rs` (`OwnedIndexScan`), `src/exec/pipeline/scan.rs` (`IndexScanSource`) | R-01, R-02 |
| `sub:table-scan` | `src/exec/pipeline/scan.rs` (`PaxMorselSource`, `eval_row_id_range`), `src/sql/expr.rs`, `src/sql/opt/rewrite.rs` | R-03, R-04, R-05 |
| `sub:limit` | `src/exec/pipeline/{scheduler,spool,plan,mod}.rs`, tests and notes | R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A stream by index reads a limited number of entries at a time, without the index lock while it reads the table | `sub:index-stream` | Partial | `src/index/mod.rs:431`. The lock is right, the batch size is not | F-001 |
| R-02 | Each visible row once, and only if its current key is in the range | `sub:index-stream` | Met | `src/db.rs:2757`. 260 streams with writes, 0 wrong | – |
| R-03 | Thousands of conditions on a table scan don't overflow the stack | `sub:table-scan` | Met | `src/sql/expr.rs:1143` | – |
| R-04 | Limits on `_row_id` of the wrong type are refused | `sub:table-scan` | Met | `src/exec/pipeline/scan.rs:48` | – |
| R-05 | Filtered batches don't keep the text of the removed rows | `sub:table-scan` | Met | `compact_sparse_views` after each filter and slice | – |
| R-06 | `LIMIT 0` reads nothing and doesn't fail | `sub:limit` | Met | checked before the first batch is requested | – |
| R-07 | A test for every fix, and a record of the last test run | `sub:limit` | Partial | 14 new tests, all pass. The notes are not complete | F-002 |

## 4. Canonical findings

### F-001: A small `LIMIT` with a filter still reads the index one row at a time

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:index-stream` / R-01
- **Location:** `src/exec/pipeline/scan.rs:551` (`pull_batch`), `src/index/mod.rs:444` (`next_keys`)
- **Issue and failure scenario:** The scan makes its batches as large as the `LIMIT`. With `LIMIT 1` and a filter that is checked later, it searches the index from the root for every entry, builds a batch with one row, and throws it away. The old code had this problem as well (F-002 in the report on `9e88e40`). It matters more now, because a stream releases the index after every batch and must search again. The plan lists it as F-016 and postpones it.
- **Evidence:** 3,000 index entries, one row passes the filter, optimized build: 29.3 ms with `LIMIT 1`, 6.8 ms with `LIMIT 20` and 4.5 ms without `LIMIT`. Before the commit: 10.1 to 18.4 ms with `LIMIT 1`.
- **Fix and regression test:** read at least 64 entries at a time, or double the size after every batch without a result. Test: compare the number of index searches with and without `LIMIT`.
- **At HEAD:** much smaller: 7.3 ms with `LIMIT 1` and 8.8 ms without (`c7646b8`)

### F-002: The fix was declared ready before its last tests ran

- **Severity / Confidence / Category:** Low / Confirmed (read) / test-gap
- **Slice / Req ID:** `sub:limit` / R-07
- **Location:** `review/9e88e40/REMEDIATION_LOG.md`, `review/9e88e40/VERIFICATION_MATRIX.md`
- **Issue and failure scenario:** The notes in the commit list the release concurrency tests as "Running" and "Queued". So the commit itself doesn't show that they passed.
- **Evidence:** Read in the notes. My own run of all tests in a debug build passed.
- **Fix and regression test:** commit the notes after the last test.
- **At HEAD:** only the notes are concerned

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:index-stream`: A small `LIMIT` with a filter still reads the index one row at a time. At HEAD: much smaller: 7
- F-002 (Low), `sub:limit`: The fix was declared ready before its last tests ran. At HEAD: only the notes are concerned

## 6. High-leverage adversarial and differential tests to add

- **F-001:** count the index searches of a query with `LIMIT 1` and a filter that only the last entry passes.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `7308249`, debug build | 357 passed, 0 failed, 0 ignored |
| Streams by index while other transactions insert, update and delete | 260 streams, 0 wrong. The same test at `4f70cf0` (257) and `main` (173) is right as well |
| Index joins against a model | 792 queries, 535 by index join, 0 wrong |
| `DROP INDEX`, `DROP TABLE` and `ADD COLUMN` during a stream | the first two are refused while transactions are open, `ADD COLUMN` is allowed and the stream is complete. On `main` all three are allowed, and the stream ends with an error |
| 21,454 random SQL queries, compared with `50c29c6` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |
| Window functions with random input | the process panics on an overflow in `window.rs`. This is old and fixed by the next commit, `4f70cf0` |

**Not verified**

- The release concurrency tests of the project were not run, only the debug tests.
