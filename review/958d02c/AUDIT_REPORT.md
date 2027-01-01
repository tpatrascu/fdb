# Audit report: `958d02c`

**fix review/95cd019/**

- **Target:** `958d02c741b8b12a7897bb590231aaad5201873a` (2026-12-03 18:35:47 +0200), range `958d02c^..958d02c`, without uncommitted changes
- **Plan / spec:** `review/95cd019/REMEDIATION_PROGRESS.md` (findings F1 to F9 of the earlier review of `95cd019`)
- **Method:** read-only audit in two slices by the orchestrator, and probes at this commit, its parent, `9d1cf28` and `main`. F-001 was found only during the audit of `627418e`, when a stress program failed there, and was then reproduced at this commit. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `958d02c`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit repairs the findings about the marks for committed rows. Compaction now works on a copy, so a failure leaves the page as it was. The worker no longer touches pages of long values, and it gets to every page even when there is much traffic.

The new check of each page has a serious side effect. The engine itself writes pages that do not pass it: after `ADD COLUMN`, a nearly full page gets a layout that is larger than the page. Before this commit such tables of numbers kept working. Now `INSERT` fails, and if other sessions insert at the same time, the whole table becomes unreadable, also after a restart (F-001). This must be fixed before the commit is used.

The check also costs 6% of single-row reads in a table with 2 columns, and 10% with 80 columns (debug build).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:compaction-and-pages` | `src/btree/mod.rs`, `src/db.rs`, `src/page/mod.rs`, `src/page/pax_leaf.rs`, `tests/pax_page_tests.rs` | R-01, R-04, R-06 |
| `sub:hint-worker` | `src/mvcc/hint_sweeper.rs`, `src/mvcc/txn.rs`, `src/storage/buffer_pool.rs`, `tests/hint_sweeper_tests.rs`, `review/95cd019/REMEDIATION_PROGRESS.md` | R-02, R-03, R-05, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F1: a compaction that fails leaves the page unchanged | `sub:compaction-and-pages` | Met | `staged` in `insert_row_under_smo_write` and `vacuum_table_with_sweeper`; the live page is replaced only after the log record | - |
| R-02 | F2: the worker does not pin pages of long values | `sub:hint-worker` | Met | `try_fetch_quiet` checks the type before it pins; 14,602 rollbacks of long values without an error | - |
| R-03 | F5: pages in memory are checked also when the queue is never empty | `sub:hint-worker` | Met | the time since the last round decides, not an empty queue | - |
| R-04 | F8: a damaged leaf gives an error and does not block the page | `sub:compaction-and-pages` | Broken | damaged pages are refused and `RestorePageBuffer` works, but pages that the engine writes after `ADD COLUMN` are refused too | F-001 |
| R-05 | F7: limits for the size of a round, and an error if the thread does not start | `sub:hint-worker` | Met | `clamp(1, ..)` with at least 16 pages; `HintSweeper::start` returns `Result` | - |
| R-06 | F9: no second request of the same locks while a view is filled | `sub:compaction-and-pages` | Met | the scan for views passes `None` as worker | - |
| R-07 | F9: the numbers of the worker are right | `sub:hint-worker` | Partial | `explicit_pages_hinted` is separate now; busy pages are counted wrongly | F-002 |

## 4. Canonical findings

### F-001: After ADD COLUMN, tables can no longer be written to, and with other sessions at work they can no longer be read

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:compaction-and-pages` / R-04
- **Location:** `src/page/pax_leaf.rs:230-284` (`PaxLeafRef::new`), `src/page/pax_leaf.rs:821-840, 1752-1765` (`build_compacted`, `build_split_half`), `src/btree/mod.rs:627-660` (`insert_row_under_smo_write`)
- **Issue and failure scenario:** After `ADD COLUMN`, a page that is nearly full has more rows than the new layout has room for. The code then uses a layout for exactly these rows without checking that it ends inside the page: `page_size.saturating_sub(heap_lower) < needed_heap` is never true when the rows need no heap. This mistake is older, and until now it did no harm to tables with numbers: the empty column lay beyond the end, and the next split made valid pages. The new check in `PaxLeafRef::new` refuses such a page. If all rows of the page are committed, the page is opened before it is logged, and the statement fails, every time. If a row is not committed yet, nothing opens the page before it is logged and installed. From then on every read of the table fails, also after a restart.
- **Evidence:** one session, 100 tables with 100 to 400 rows `(BIGINT, BIGINT)` in 8 KB pages, `ADD COLUMN c INT`: the next `INSERT` fails for 10 of them, and with a value for a `BIGINT` column for 16. `UPDATE` and `VACUUM` fail too. Six sessions that insert during `ADD COLUMN`: in 3 of 4 runs the table could not be read any more, live and after a restart. The page had 145 rows and ended at byte 8,544 of 8,192. The parent had no error in any of these runs.
- **Fix and regression test:** compare `heap_lower + needed_heap` with the page size without `saturating_sub`, split when the rows do not fit, and check each new page before it is logged. Test: all fill levels with `ADD COLUMN`, and the same with an open transaction.
- **At HEAD:** fixed by `11333a1` (2026-12-22). `9d1cf28` and `main` have no error in the same runs

### F-002: The number of busy pages also counts pages that are not leaves

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / bug
- **Slice / Req ID:** `sub:hint-worker` / R-07
- **Location:** `src/mvcc/hint_sweeper.rs:178-182` (`try_stamp_page_if_quiet`), `src/storage/buffer_pool.rs` (`sample_resident_pages`, `try_fetch_leaf_write_if_quiet`)
- **Issue and failure scenario:** The worker still takes a sample of all pages in memory. Pages that are not leaves are now refused before they are pinned, and each refusal raises `skipped_busy_pages`. In a database with indexes or long values, the number grows with every round although nothing is busy, so it no longer shows whether the worker gets in the way of other sessions. The commit sets out to correct the numbers of the worker (F9).
- **Evidence:** followed in the code: `None` has the same meaning for a busy page and for a page of another type.
- **Fix and regression test:** leave other pages out of the sample. Test: an idle database with an index, and a counter that does not move.
- **At HEAD:** fixed. The sample holds only leaves

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:compaction-and-pages`: After ADD COLUMN, tables can no longer be written to, and with other sessions at work they can no longer be read. At HEAD: fixed by `11333a1` (2026-12-22)

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Low), `sub:hint-worker`: The number of busy pages also counts pages that are not leaves. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Let compaction fail at each step (new layout, log, overflow pages), and compare the page before and after.
- Damage each field of a leaf with a valid checksum. Reading, writing, `VACUUM` and the worker must return errors.
- `ADD COLUMN` on tables of every fill level, followed by each kind of change, alone and with open transactions. Read the table live and after a restart.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `958d02c`, debug build | 139 passed, 0 failed, 0 ignored |
| Sessions with own snapshots, 13,158 scans compared with a model, 815 simulated crashes | no errors |
| Random changes of indexed tables, 344 simulated crashes | no errors |
| Single-row reads before and after the commit (debug build) | 2 columns: 156,821/s and 146,761/s; 80 columns: 32,033/s and 28,923/s |
| `ADD COLUMN` on full pages | with text columns, writes fail with "page is full", or the process ends. Both are older (F-005 of the report on `8ae3d5c`) and fixed at `main` |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- Times are from debug builds.
