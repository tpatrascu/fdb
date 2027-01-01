# Audit report: `0c0aaa4`

**new architecture phase 1**

- **Target:** `0c0aaa433bd40ca9166f7b0d840ca5cbcae34876` (2026-12-04 12:59:17 +0200), range `0c0aaa4^..0c0aaa4`, without uncommitted changes
- **Plan / spec:** `progress/phase1_storage_scan_upgrades.md`; `specs/vectorized_optimizer_dbsp_spine_spec.md`, sections 3 and 11 (phase 1)
- **Method:** read-only audit in three slices by the orchestrator, and probes at this commit, its parent, `46ee3f2` and `main`. The plan of the next commit, `46ee3f2`, which lists findings of an earlier review, was seen before this report was finished; F-001 and F-003 are not in it. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `0c0aaa4`. "At HEAD" says whether a finding still applies at `f0f6a3f`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit lets sessions read and write pages at the same time, splits scans into short chunks so that they no longer block inserts, and returns rows in larger batches. Scans stay exact while pages are split: no wrong rows in 1,260 scans compared with a model and in 372 simulated crashes.

It also has a serious defect that is still in the current code. If a page cannot be written while a checkpoint runs, the checkpoint does not notice it and replaces the log, and a later crash loses confirmed changes (F-001). The parent commit did not have this problem. In addition, scans of tables with long values can fail when other sessions roll back or run `VACUUM` (F-002), and `LIMIT` became much slower (F-004).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 1 | 3 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:buffer-pool` | `src/storage/buffer_pool.rs` | R-01, R-02 |
| `sub:tree` | `src/btree/mod.rs`, `src/db.rs`, `src/lib.rs` | R-03 |
| `sub:scan` | `src/exec/mod.rs`, `tests/*.rs`, `progress/phase1_storage_scan_upgrades.md` | R-04 to R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Pages are read and written without the lock of the pool, and nobody sees old bytes | `sub:buffer-pool` | Broken | readers wait for pages in transit, and the order of log and page is kept; failed writes and freed pages are not handled | F-001, F-003 |
| R-02 | A scan replaces only a few pages (12.5%) and keeps the often used ones | `sub:buffer-pool` | Met | `acquire_victim_frame_with_hint`; test `bulk_scan_hint_preserves_hot_oltp_working_set` | - |
| R-03 | Split a table into separate ranges without reading its leaves, with an estimate | `sub:tree` | Partial | 8 ranges held all 20,000 rows once; the estimate can be far off | F-007 |
| R-04 | The cursor continues exactly after splits | `sub:scan` | Met | continues at the upper key of the last page; 1,260 scans compared with a model | F-006 |
| R-05 | Batches of 4,096 rows, and an early stop for `LIMIT` | `sub:scan` | Partial | batches are right; the early stop is lost | F-004 |
| R-06 | The structure lock is released before the rows are processed | `sub:scan` | Broken | the lock is released, but the conversion still needs pages that it protected | F-002 |
| R-07 | Differences between two times use the same chunks | `sub:scan` | Partial | right without `VACUUM` | F-005 |
| R-08 | Documents and tests follow the change | `sub:scan` | Partial | 9 more tests; no test for a failing write during a checkpoint | F-008, F-001 |

## 4. Canonical findings

### F-001: A checkpoint reports success although a page was not written, and a crash then loses confirmed changes

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:buffer-pool` / R-01
- **Location:** `src/storage/buffer_pool.rs:758` (`flush_all`, filter in line 764), `src/storage/buffer_pool.rs:238` (`pin_frame`, failed write of a victim)
- **Issue and failure scenario:** `flush_all` collects only pages in the state `Ready`. Pages that another session is just writing out to make room are left out, and the function waits at the end until no such write is running. It does not check whether that write worked. If it fails, the page goes back to `Ready` with its changes only in memory, the other session gets the error, and `flush_all` returns success. `checkpoint` then replaces the log, which held the only saved copy of these changes. Until the next write of the page everything looks right. After a crash, the old page is used.
- **Evidence:** Simulation with one failing page write (I/O error) of a `SELECT` while `CHECKPOINT` runs, then a simulated crash: in 12 of 12 runs the checkpoint returned success and the restarted copy had 8 rows with the old value, although their `UPDATE` was confirmed. The parent commit was right in 12 of 12 runs, because its `flush_all` took all pages and wrote this one itself.
- **Fix and regression test:** after the wait, look again for changed pages that were being written out at the start, and write them or return the error. Test: hold the write of a victim with the existing `test_write_hook`, start a checkpoint, let the write fail, and expect an error or a saved page.
- **At HEAD:** **still there.** `46ee3f2` is wrong in 12 of 12 runs and `main` (`f0f6a3f`) in 8 of 12: 5 with old values, 3 with a table that cannot be read ('invalid page magic byte 0x00')

### F-002: Scans fail when another session rolls back or runs VACUUM on rows with long values

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:scan` / R-06
- **Location:** `src/exec/mod.rs:461` (`next_leaf_batch`) and `:696` (`diff_zset_batches`), `src/page/pax_leaf.rs:775`
- **Issue and failure scenario:** The cursor now releases the structure lock before it converts the pages. The conversion reads the long values of all rows in the page, also of rows that the scan does not see and throws away afterwards. Another session may give these pages back in the meantime with `ROLLBACK`, `VACUUM` or an insert that compacts the page. The scan then reads a page that is free or belongs to another value. In the other direction, the scan holds a page for a moment, and `ROLLBACK` or `VACUUM` is refused.
- **Evidence:** 3 writing sessions with rollbacks, 3 scanning sessions and `VACUUM`, values up to 17,000 characters. With 64 pages of memory, more than 50 errors in 112 scans ('expected Overflow page, got Free', 'overflow chain byte length mismatch'); with 2,000 pages, 7 errors. In the fuzz program with crashes also 'Mismatch between embedded prefix and data'. The parent commit had no error in both programs. No wrong rows were returned, because the affected rows are thrown away.
- **Fix and regression test:** read long values only for the selected rows. Rows that a snapshot can see cannot be given back while it is active. Test: the program above, and a reader that fails when an unselected slot asks for its long value.
- **At HEAD:** fixed by `46ee3f2`, which passes the selection to the conversion. `main` has no error in the same programs

### F-003: ROLLBACK and VACUUM are refused while one of their pages is being written out

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:buffer-pool` / R-01
- **Location:** `src/storage/buffer_pool.rs:914` (`ensure_unpinned`), `src/storage/buffer_pool.rs:206`
- **Issue and failure scenario:** A page in the state `Evicting` or `Loading` has the pin count 1, although nobody uses it. `ensure_unpinned` looks only at the count and returns `PagePinned`. With little memory, `ROLLBACK`, `VACUUM` and inserts that compact a page therefore fail from time to time with 'cannot free pinned page', and the user has to repeat them. In the parent commit, pages were written under the lock of the pool, so this could not happen.
- **Evidence:** At `46ee3f2`, where F-002 is fixed, 19 of 19 refused requests concerned a page that was being written out (shown with a print line in a copy of the source). With 64 pages of memory: 5 of about 4,800 `VACUUM` and `ROLLBACK` statements in two runs. No wrong data after 209 simulated crashes.
- **Fix and regression test:** wait on `io_cv` in `ensure_unpinned` until the page is `Ready` or gone, as `pin_frame` does. Test: hold the write of a victim and free its page.
- **At HEAD:** not seen any more. `main` has no such error in the same programs

### F-004: LIMIT reads thousands of pages before it returns the first row

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:scan` / R-05
- **Location:** `src/exec/mod.rs:485` (`next_batch`), `src/sql/executor.rs:1017`
- **Issue and failure scenario:** The scan hands over rows only when 4,096 of them are collected. A query with a small `LIMIT` cannot stop earlier, so it reads, copies and collects up to 4,096 rows first, with all their long values. The plan does not mention this effect, and `docs/SQL.md` still promises an early stop after each page.
- **Evidence:** `SELECT id, v FROM t LIMIT 1`, 3,000 rows with 9,000 characters: 27.9 ms and 6,033 pages, before the commit 0.45 ms and 178 pages. With 30,000 short rows: 2.9 ms instead of 0.56 ms.
- **Fix and regression test:** give the limit to the scan and hand over single pages when it is smaller than a batch. Test: count the pages that `LIMIT 1` reads.
- **At HEAD:** fixed by `46ee3f2` (0.53 ms and 150 pages)

### F-005: Reads of an older state miss rows more often when VACUUM runs

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:scan` / R-07
- **Location:** `src/exec/mod.rs:629` (`diff_zset_batches`), `src/db.rs:1257` (`snapshot_zset_locked`)
- **Issue and failure scenario:** `snapshot_zset` and `diff_zset` read at a fixed time but do not register it, so `VACUUM` may remove the versions that they need. Before, the structure lock was held for the whole read, and this was possible only before the read started. Now it is possible between any two chunks. The result has too few rows, without an error.
- **Evidence:** 20,000 rows, each commit replaces one, `VACUUM` in a loop: `snapshot_zset` gave a wrong number of rows in 65 of 71 reads (by up to 51 rows), before the commit in 11 of 241. Views are not affected: 147 views created under the same load were all right, because creating a view stops commits.
- **Fix and regression test:** register the time of the read like that of a transaction, under the structure lock. Test: the program above with the time registered before the first chunk.
- **At HEAD:** fixed for running reads by `46ee3f2` (3 of 52 wrong, versions that were removed before the read started). `main` no longer has these two functions

### F-006: A cursor that is used again after an error returns rows twice

- **Severity / Confidence / Category:** Low / Confirmed (code) / bug
- **Slice / Req ID:** `sub:scan` / R-04
- **Location:** `src/exec/mod.rs:366` (`refill_chunk`)
- **Issue and failure scenario:** If reading a page fails in the middle of a chunk, the pages read so far stay in the queue, but the position for the next chunk is not moved. The next call returns the rows in the queue and then starts again at the old position. SQL does not use a cursor after an error, but `PaxRangeCursor` is public.
- **Evidence:** read in the code: `buffered_leaves` is filled inside the loop, and `next_cursor` is set only after it. The later commit `46ee3f2` has a test for this case.
- **Fix and regression test:** make errors final. Test: a pool that is full for the second page of a chunk.
- **At HEAD:** fixed by `46ee3f2` (`ScanCursorFailed`)

### F-007: The row estimate is far off after a restart and after deletes

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:tree` / R-03
- **Location:** `src/btree/mod.rs:119-143`
- **Issue and failure scenario:** The average number of rows per page is a moving average of the last pages, and after a restart it is computed from the configured layout and not from the pages.
- **Evidence:** 1,177 pages with 10,001 rows: estimate 78,859 after a restart and 14,124 after `VACUUM`. Nothing uses the number yet in this commit.
- **Fix and regression test:** count whole scans and `VACUUM` runs, and limit the estimate by the highest row number.
- **At HEAD:** improved by `46ee3f2` (20,001 after a restart, 10,000 after `VACUUM`)

### F-008: The architecture document describes the old locking

- **Severity / Confidence / Category:** Low / Confirmed (code) / integration
- **Slice / Req ID:** `sub:scan` / R-08
- **Location:** `docs/ARCHITECTURE.md:144-146`
- **Issue and failure scenario:** It says that a scan holds the structure lock until all results are copied, and describes neither the chunks nor the second way to choose a page to replace.
- **Evidence:** compared with `refill_chunk` and `acquire_victim_frame_with_hint`.
- **Fix and regression test:** describe the chunks, the position after a split, and the ring for scans.
- **At HEAD:** fixed by `46ee3f2`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:buffer-pool`: A checkpoint reports success although a page was not written, and a crash then loses confirmed changes. At HEAD: still there
- F-002 (High), `dom:concurrency-perf`: Scans fail when another session rolls back or runs VACUUM on rows with long values. At HEAD: fixed by `46ee3f2`, which passes the selection to the conversion

**Tier 2: optional or polish (Medium, Low)**

- F-003 (Medium), `sub:buffer-pool`: ROLLBACK and VACUUM are refused while one of their pages is being written out. At HEAD: not seen any more
- F-004 (Medium), `dom:concurrency-perf`: LIMIT reads thousands of pages before it returns the first row. At HEAD: fixed by `46ee3f2` (0
- F-005 (Medium), `dom:concurrency-perf`: Reads of an older state miss rows more often when VACUUM runs. At HEAD: fixed for running reads by `46ee3f2` (3 of 52 wrong, versions that were removed before the read started)
- F-006 (Low), `sub:scan`: A cursor that is used again after an error returns rows twice. At HEAD: fixed by `46ee3f2` (`ScanCursorFailed`)
- F-007 (Low), `sub:tree`: The row estimate is far off after a restart and after deletes. At HEAD: improved by `46ee3f2` (20,001 after a restart, 10,000 after `VACUUM`)
- F-008 (Low), `dom:architecture`: The architecture document describes the old locking. At HEAD: fixed by `46ee3f2`

## 6. High-leverage adversarial and differential tests to add

- Let each single page write fail while a checkpoint runs, crash, and compare with the confirmed changes.
- Run scans of long values against `ROLLBACK`, `VACUUM` and inserts with 16 to 64 pages of memory, and accept no error.
- Record the number of pages that `LIMIT 1` reads, and fail the test when it grows.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `0c0aaa4`, debug build | 179 passed, 0 failed, 0 ignored |
| Documentation tests | None in this commit |
| One failed page write during a checkpoint, then a crash | 12 of 12 runs lost changes, parent 0 of 12 |
| Scans of long values with rollbacks and `VACUUM` | errors, see F-002; parent none |
| Scans of short values, 16 pages of memory, 4,204 scans | no errors |
| Sessions with own snapshots, 1,260 scans compared with a model, 80 simulated crashes | no errors |
| Random changes of indexed tables, 224 simulated crashes | no errors |
| Long values in three tables, 68 simulated crashes | no wrong data; 'pinned page' and read errors, see F-002 and F-003 |
| Creating 147 views during commits and `VACUUM` | all right |
| Stress program with sessions, failing log writes, crashes and `ALTER TABLE` | 3 of 4 parts passed; the part with `ADD COLUMN` failed because of the older defect `958d02c` F-001, which the parent also has |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The hit rate of often used pages was not measured, only the commit's own test was run.
- `replace_page` can write a page directly when no frame is free. All callers use new pages or hold the lock of the structure, so no stale copy was found by reading; not tested.
