# Audit report: `4eb36e4`

**fix review/95cd019/ N1: recover compaction and overflow retirement together**

- **Target:** `4eb36e40c3bb106aacc2855e4a10fd899c3f6b8c` (2026-12-03 23:51:41 +0200), range `4eb36e4^..4eb36e4`, without uncommitted changes
- **Plan / spec:** `review/95cd019/REMEDIATION_PLAN.md`, finding N1
- **Method:** read-only audit in two slices by the orchestrator, and probes at this commit, its parent, `630723a`, `9d1cf28` and `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `4eb36e4`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit makes sure that the pages of long values are given back when a leaf is compacted. One new log record holds the new page and the list of pages that it no longer needs, so recovery can do both or neither. This part works: 250 simulated crashes with long values in three tables left no wrong rows.

The new order of steps has a serious defect. If the record cannot be saved, the page in memory and the log no longer describe the same page, and work goes on. A crash then leaves wrong data without an error at that time (F-001). The parent commit did not have this problem in the same test. This must be fixed before the commit is used.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:compaction` | `src/btree/mod.rs`, `src/db.rs` (test), `src/storage/buffer_pool.rs` | R-01, R-02, R-04 |
| `sub:log-and-recovery` | `src/wal/record.rs`, `src/wal/recovery.rs`, `review/95cd019/**` | R-03, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The new page and the pages it gives back are in one record | `sub:compaction` | Met | `WalRecord::LeafCompaction` at all three places | - |
| R-02 | A failure of the log leaves the database in a defined state | `sub:compaction` | Broken | the error is returned, but the record stays in the buffer and no longer fits the page | F-001 |
| R-03 | Recovery gives the pages back, also when they were used again | `sub:log-and-recovery` | Met | `retired_pages`; a page with a newer log position is left alone | - |
| R-04 | Pages in use are refused before anything is logged | `sub:compaction` | Met | `collect_overflow_chain` checks the pins; 6,280 rollbacks without an error | - |
| R-05 | The record can be written and read | `sub:log-and-recovery` | Met | the list must be sorted and without duplicates, and the reader checks it | - |

## 4. Canonical findings

### F-001: After a compaction that could not be saved, a crash leaves wrong data

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:compaction` / R-02
- **Location:** `src/btree/mod.rs:473-509` (`publish_compacted_leaf`, used by `insert_row_under_smo_write`, `undo_row` and `vacuum_table_with_sweeper`)
- **Issue and failure scenario:** The function first puts the record with the new page into the buffer of the log, then saves it, and replaces the page in memory only after that. If saving fails, for example because the disk is full, it returns the error and leaves the old page in memory. The record stays in the buffer, and the next commit that works saves it. The rows have other positions in the new page than in the old one, but later changes are logged with the positions of the old page. After a crash, recovery installs the new page and applies these changes to other rows. The comment says that the record 'stays consistent whenever it does reach the log'. That is right only if the page is not changed afterwards.
- **Evidence:** 40 rows, some with 9,000 characters, 8 deleted; `VACUUM` while the disk refuses writes; six more changes that succeed; simulated crash. In all 60 runs the restarted copy was wrong: a row twice (25), other rows than the running database (14), or a long value that cannot be read, 'expected Overflow page, got Free' (21). The parent commit: 0 of 60, because there the page in memory is replaced before the pages are given back.
- **Fix and regression test:** write the full buffer first and add the record only if that worked, or install the new page also when saving fails. Test: let each single write of the log fail during `VACUUM`, `INSERT` and `ROLLBACK`, go on, crash, and compare.
- **At HEAD:** fixed by `630723a` (2026-12-26). `9d1cf28` and `main` have no error in 60 runs

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:compaction`: After a compaction that could not be saved, a crash leaves wrong data. At HEAD: fixed by `630723a` (2026-12-26)

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Let each single write of the log fail during a compaction, continue with random changes, crash, and compare with the running database.
- Give pages back in one table, use them in another, and crash at every step.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `4eb36e4`, debug build | 170 passed, 0 failed, 0 ignored |
| `VACUUM` with a full disk, then a crash | 60 of 60 runs wrong, parent 0 of 60 |
| Long values in three tables that share free pages, with rollbacks, `VACUUM` and checkpoints | 250 simulated crashes, no errors, also after further work on the restarted copy |
| Sessions with own snapshots, 4,312 scans compared with a model, 270 simulated crashes | no errors |
| Random changes of indexed tables, 112 simulated crashes | no errors |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The comment names one remaining leak: pages that could not be given back are lost if a checkpoint follows. Not tested.
