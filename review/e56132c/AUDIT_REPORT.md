# Audit report: `e56132c`

**Detach visible Arrow scan results from storage pages**

- **Target:** `e56132c4babe5d7506e0d80f1220b8735c117646` (2026-12-02 15:12:07 +0200), range `e56132c^..e56132c`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `e56132c`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass`**

Scan results no longer keep whole pages alive: they hold only the visible rows of the requested range, with their own memory. Range limits, NULLs and projections without columns are right. Several documents still promise zero-copy results.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:arrow-scan` | `src/exec/mod.rs` (+67/-52), `src/db.rs` (+2/-2), `tests/vectorized_scan_tests.rs` (+59/-1), `README.md`, `docs/ARCHITECTURE.md` | R-01 to R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A result contains only visible rows of the range, in the order of their slots | `sub:arrow-scan` | Met | `src/exec/mod.rs` `scan_arrow_batches` trims the selection, then `copy_selected_rows` | - |
| R-02 | A result owns its values, also long strings | `sub:arrow-scan` | Met | `copy_selected_rows` rebuilds every array; the test compares the size of the data buffers with the value | - |
| R-03 | NULLs and all nine column types are kept | `sub:arrow-scan` | Met | `copy_column!` maps NULL slots to `None`; an unknown type is an error | - |
| R-04 | A projection without columns keeps the number of rows | `sub:arrow-scan` | Met | `RecordBatchOptions::with_row_count`, tested | - |
| R-05 | The documentation describes the new results | `sub:arrow-scan` | Partial | `README.md` line 7 and `docs/ARCHITECTURE.md` section 3 are updated, others are not | F-001 |

## 4. Canonical findings

### F-001: Documents still promise zero-copy results

- **Severity / Confidence / Category:** Low / Confirmed / integration
- **Slice / Req ID:** `sub:arrow-scan` / R-05
- **Location:** `README.md:10`, `docs/DBSP_ZSETS.md:62`, `docs/IMPLEMENTATION_PLAN.md:23, 56, 67, 71-72`
- **Issue and failure scenario:** They still say that scans build `RecordBatch`es without copying and that `_weight` is projected zero-copy on every table. Since this commit that holds only for the internal batch of a page. Who plans memory or speed by these documents expects no copy for each scan.
- **Evidence:** The commit changes only two paragraphs; `grep -n zero-copy` finds the others.
- **Fix and regression test:** say that the internal projection is zero-copy and that results are copies. No test is needed.
- **At HEAD:** fixed. The claim is gone from `README.md`, and the documents were rewritten

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:arrow-scan`: Documents still promise zero-copy results. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- A random scan compared with point reads of all rows, over all types, NULLs, ranges and projections, with dead versions in the same pages.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `e56132c`, debug build | 17 passed, 0 failed, 0 ignored |

**Not verified**

- How much slower scans became. All columns of a page, with all its overflow values, are still built before the selected rows are copied. That was so before.
