# Audit report: `9e88e40`

**vectorized_optimizer_dbsp_spine phase 3 plan comp 4 impl**

- **Target:** `9e88e401a756e2c2564615224c1caede83caf409` (2026-12-04 22:31:03 +0200), range `9e88e40^..9e88e40`, without uncommitted changes
- **Plan / spec:** `progress/phase3_vectorized_push_pipelines.md` (Component 4, design decision 6), `specs/vectorized_optimizer_dbsp_spine_spec.md` §7
- **Method:** One auditor read all changes and tested the sources directly, against a model and beside writers. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `9e88e40`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds the sources that read tables, indexes, views and constants, and simple operators such as filter and `LIMIT`. Their results are right: 1,740 random table scans agree with a model, and 404 parallel scans beside two writers each saw exactly the rows of their snapshot.

The weak points are speed and memory. Index scans and views are collected completely before the first row is returned (F-001), a small `LIMIT` makes index scans slower (F-002), and filtered batches keep the text of all rows (F-003). Queries do not use these sources yet.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:table-source` | `src/exec/pipeline/scan.rs` (`PaxMorselSource`), `src/exec/mod.rs`, `src/db.rs` | R-01 |
| `sub:index-view-source` | `src/exec/pipeline/scan.rs` (`IndexScanSource`, `ViewScanSource`, `ValuesSource`, `ConcatSource`) | R-02 |
| `sub:spool-ops` | `src/exec/pipeline/spool.rs`, `src/exec/pipeline/mod.rs`, `src/sql/executor.rs`, `progress/phase3_vectorized_push_pipelines.md` | R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Parallel table scans in parts, with conditions, row ID ranges and `LIMIT` | `sub:table-source` | Met | `src/exec/pipeline/scan.rs:216`. 1,740 random scans agree with a model | F-003, F-005, F-006, F-007 |
| R-02 | Sources for indexes, views, constants and `UNION ALL`, without collecting results | `sub:index-view-source` | Partial | `src/exec/pipeline/scan.rs:392`. The results are right, but two sources collect everything | F-001, F-002, F-008 |
| R-03 | Spools for shared subqueries, and the operators for filter, projection, negation and `LIMIT` | `sub:spool-ops` | Met | `src/exec/pipeline/spool.rs:101`. 3,000 random combinations of `LIMIT` and `OFFSET` agree with a model | F-004 |

## 4. Canonical findings

### F-001: Index scans and views are read completely before the first row is returned

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:index-view-source` / R-02
- **Location:** `src/exec/pipeline/scan.rs:575` (`IndexScanSource`), `:672` (`ViewScanSource`)
- **Issue and failure scenario:** The plan wants the last pipeline to return batches on demand, without collecting the result. Both sources read everything in the first call and keep it in a queue. This needs memory for the whole result, and a reader that stops early saves nothing. They also do not look at `cancelled` while they read. During an index scan, the index stays locked against page splits all that time, as it already was in the old executor.
- **Evidence:** 30,000 rows by index: the first batch comes after 279 ms, when all rows have been read, and the whole scan takes 279 ms. An insert beside such scans waits up to 344 ms, and without them 10 ms (debug build).
- **Fix and regression test:** read the index in pieces and remember the last key. Test: the number of rows read before the first batch.
- **At HEAD:** fixed for indexes: `main` (`c7646b8`) reads them in pieces (`IndexRangeCursor`, `src/index/mod.rs:862`)

### F-002: `LIMIT 1` by index builds a batch for every single row

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:index-view-source` / R-02
- **Location:** `src/exec/pipeline/scan.rs:567`
- **Issue and failure scenario:** With a small `LIMIT`, the source makes its batches as small as the limit. If a filter rejects most rows, it builds a batch and evaluates all filters for each row that it reads. So `LIMIT 1` makes the query slower instead of faster.
- **Evidence:** 40,000 rows, only the last one matches: 1,417 ms, and 594 ms with the old executor (debug build). In SQL at `35ca13c`, optimized build: 25.0 ms with `LIMIT 1`, and 7.3 ms without it.
- **Fix and regression test:** start with the size of the limit and double it with each batch. Test: both queries.
- **At HEAD:** not there any more. In `main` (`c7646b8`), the same query takes 1.1 ms with `LIMIT 1` and 2.0 ms without

### F-003: A few rows that pass a filter keep the text of all rows in memory

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:table-source` / R-01
- **Location:** `src/exec/pipeline/scan.rs:354`, `:522`, `src/exec/pipeline/spool.rs:178`
- **Issue and failure scenario:** Filtered batches still point to the text buffers of the original batch. Sinks such as `ResultSink` collect these batches, so the text of all scanned rows stays in memory until the query ends.
- **Evidence:** a scan that keeps 1 of 1,000 rows of about 100 bytes: 40 rows hold 3,942 KB for the table and 4,962 KB for the index, so nearly all of the text of the table.
- **Fix and regression test:** copy the text of sparse batches before they are kept. Test: the memory of the result.
- **At HEAD:** fixed. `35ca13c` does this in the sinks, and `main` also in the sources

### F-004: `LIMIT 0` evaluates a batch first and can fail

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:spool-ops` / R-03
- **Location:** `src/exec/pipeline/spool.rs:364`
- **Issue and failure scenario:** `LimitOffsetOp` stops only when the first batch arrives. By then, the operators below have already evaluated it, and an error in them fails the query. The old executor returned no rows.
- **Evidence:** `1 / a` with `a = 0` in the first row, and `LIMIT 0` above it: 'division by zero'. In SQL, later commits avoid this in the planner.
- **Fix and regression test:** let the scheduler ask the operators before it reads. Test: this query.
- **At HEAD:** fixed. In `main` (`c7646b8`), an operator can say that it needs no input (`requires_input`), and the query returns no rows

### F-005: Many conditions on a table scan overflow the stack

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:table-source` / R-01
- **Location:** `src/exec/pipeline/scan.rs:261`
- **Issue and failure scenario:** The source joins its conditions to a chain that is as deep as their number, and evaluates it by recursion. The rest of the code builds balanced trees to avoid this. The process is stopped, not only the query. SQL currently passes long conditions as one balanced tree, so this needs a direct call.
- **Evidence:** 1,000 conditions stop a thread with a stack of 2 MB (debug build), and 300 are fine. In SQL at `35ca13c`, 2,000 conditions are fine.
- **Fix and regression test:** build the same balanced tree (`fold_balanced_col_pred`). Test: 100,000 conditions.
- **At HEAD:** not tested there with a direct call. 1,500 conditions in SQL are fine, and more are refused

### F-006: The batch size of the query is ignored by table scans

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:table-source` / R-01
- **Location:** `src/db.rs:2889`
- **Issue and failure scenario:** `ExecContext` has its own settings, but the cursor takes those of the database. The sources themselves use both: the decision to read single pages for a small `LIMIT` uses the setting of the query.
- **Evidence:** `target_batch_size` 128 in the context: the first batch has 4,096 rows. The test of the commit sets both to the same value and does not notice.
- **Fix and regression test:** pass the settings of the context to the cursor. Test: two different values.
- **At HEAD:** fixed. `main` passes the settings (`src/db/txn.rs:1905`)

### F-007: The table cursor exists twice

- **Severity / Confidence / Category:** Low / Confirmed (read) / architecture
- **Slice / Req ID:** `sub:table-source` / R-01
- **Location:** `src/exec/mod.rs:764`
- **Issue and failure scenario:** `OwnedPaxCursor` repeats about 240 lines of `PaxRangeCursor`, including the rules for page splits and for history that must be kept. A later fix in one of them can be missed in the other.
- **Evidence:** the same fields, the same `refill_chunk` and the same extraction, apart from who owns the table handle.
- **Fix and regression test:** share one core between both. Test: run the tests of the old cursor with both.
- **At HEAD:** better. Both cursors are in `src/exec/cursor.rs`

### F-008: Views and rows that changed during a scan are not tested

- **Severity / Confidence / Category:** Low / Confirmed (read) / test-gap
- **Slice / Req ID:** `sub:index-view-source` / R-02
- **Location:** `src/exec/pipeline/scan.rs:1048`
- **Issue and failure scenario:** One test has 'mvcc_recheck' in its name, but it has only one version of each row and passes no filter to recheck. `ViewScanSource` has no test.
- **Evidence:** the test inserts 6 rows, and changes and deletes none. F-001, F-002, F-003 and F-006 pass unnoticed.
- **Fix and regression test:** add updated and deleted rows, and a view.
- **At HEAD:** better. `main` has tests for both in `src/exec/storage`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:concurrency-perf`: Index scans and views are read completely before the first row is returned. At HEAD: fixed for indexes: `main` (`c7646b8`) reads them in pieces (`IndexRangeCursor`, `src/index/mod
- F-002 (Medium), `dom:concurrency-perf`: `LIMIT 1` by index builds a batch for every single row. At HEAD: not there any more
- F-003 (Medium), `dom:concurrency-perf`: A few rows that pass a filter keep the text of all rows in memory. At HEAD: fixed
- F-004 (Low), `sub:spool-ops`: `LIMIT 0` evaluates a batch first and can fail. At HEAD: fixed
- F-005 (Low), `sub:table-source`: Many conditions on a table scan overflow the stack. At HEAD: not tested there with a direct call
- F-006 (Low), `sub:table-source`: The batch size of the query is ignored by table scans. At HEAD: fixed
- F-007 (Low), `sub:table-source`: The table cursor exists twice. At HEAD: better
- F-008 (Low), `dom:testing`: Views and rows that changed during a scan are not tested. At HEAD: better

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-002:** measure the rows read before the first batch, and the time, with a filter that only the last row passes.
- **F-003:** compare the memory of a result with the size of its rows.
- **F-004:** put an expression that fails below `LIMIT 0`.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `9e88e40`, debug build | 271 passed, 0 failed, 0 ignored |
| Random table scans with row ID ranges, conditions and `LIMIT`, 1 and 4 threads, against a model | 1,740 agree, 607 of them with `LIMIT` |
| Parallel scans beside 2 writers that update and insert, 12 seconds | 404 scans, each with exactly the 5,000 rows of its snapshot |
| Random `LIMIT` and `OFFSET` | 3,000 agree |
| `DROP TABLE` during a scan | refused, and the scan returns all rows |
| Index scans with and without `LIMIT`, and inserts beside them | F-001, F-002 |
| Memory of filtered results, `LIMIT 0`, many conditions, batch size | F-003, F-004, F-005, F-006 |

**Not verified**

- A summary of an earlier review (`review/9e88e40/REPORT.md`) was read before this report was finished, so the two are not independent. F-003, F-005 and F-006 come from it. Each was tested again here.
- `_row_id >= 'abc'` returns all rows instead of an error. The code was copied from the old executor, which does the same, so it is not a finding here.
- Views are read without regard to the snapshot of the transaction. This is known from `281ef10`.
