# Audit report: `38bad2e`

**fix review/e82b170/**

- **Target:** `38bad2e321eb63535aebebec4549d82f9d50a8d2` (2026-12-09 04:05:10 +0200), range `38bad2e^..38bad2e`, without uncommitted changes
- **Plan / spec:** `review/e82b170/AUDIT_REPORT.md` (42 findings on the change log), `review/e82b170/REMEDIATION_STATE.md`. Part 1, with 24 findings marked as fixed
- **Method:** One auditor read all changes and tested failed syncs, lost files and damaged files. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `38bad2e`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit makes the change log (CDC) and the write-ahead log much more robust. Sizes that are read from files are limited, oversized transactions fail before they commit, and a damaged change log no longer stops the database from opening.

Two ways to lose changes silently remain. A failed sync followed by a checkpoint loses committed changes for good (F-001), and a reader doesn't notice a missing file (F-002). The tables themselves are not affected.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:wal-format` | `src/wal/{manager,record,recovery}.rs`, `src/page/meta.rs`, `src/error.rs`, `docs/STORAGE_FORMAT.md` | R-01, R-02 |
| `sub:cdc-append` | `src/cdc/{segment,codec,mod}.rs`, `src/db.rs` | R-03, R-04 |
| `sub:cdc-open` | `src/cdc/{log,manifest,reader}.rs`, tests | R-05, R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Databases in the old format are refused with a clear error | `sub:wal-format` | Met | `PAXDB002`, `UnsupportedFileFormat`, described in `docs/STORAGE_FORMAT.md` | – |
| R-02 | Recovery adds only the changes that the change log doesn't have yet | `sub:wal-format` | Met | `src/wal/recovery.rs`, `cdc_projected_through` | – |
| R-03 | A transaction that is too large for the change log fails before it commits | `sub:cdc-append` | Met | `src/db.rs`, `max_txn_frame_bytes` | – |
| R-04 | After a failed write to the change log, the changes can be recovered | `sub:cdc-append` | Partial | right for a failed write, wrong for a failed sync | F-001 |
| R-05 | A damaged index of files or a missing file doesn't stop the database from opening | `sub:cdc-open` | Met | tested with both | – |
| R-06 | A gap in the change log is reported | `sub:cdc-open` | Partial | only until the next restart, and not to readers | F-002 |

## 4. Canonical findings

### F-001: Committed changes are lost from the change log after a failed sync

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cdc-append` / R-04
- **Location:** `src/cdc/log.rs:701` (`flush_and_sync`), `:551` (`note_append_failure_locked`), `src/db.rs:2033`
- **Issue and failure scenario:** If the sync of the change log fails during a checkpoint, the writer is blocked, but the log isn't marked as damaged. The next commit is then refused with the error for a corrupt file instead of an I/O error, so the log counts as damaged for good. For such damage, the next checkpoint clears `wal.log`, which holds the only copy of those changes. The error message tells the user the opposite: that opening the database again repairs the stream.
- **Evidence:** Unit test with one failing sync. Commits 5 and 6 follow, then a second checkpoint that works, then a restart. A reader gets the commits 1, 2, 3, 4 and 7, without an error, and `cdc_degradation()` is empty. Without the second checkpoint, all commits are there after the restart.
- **Fix and regression test:** treat a blocked writer like the I/O error that blocked it, so that checkpoints keep `wal.log`. Mark the log as damaged as soon as the sync fails.
- **At HEAD:** changed: `main` (`c7646b8`) recognizes a failed sync and keeps `wal.log` until it is repaired (`src/cdc/log.rs`, `is_sync_failure` and `requires_wal_repair`). Read in the code, not tested there

### F-002: A lost file of the change log leaves a gap that readers don't notice

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cdc-open` / R-06
- **Location:** `src/cdc/log.rs:216`, `:1143` (`rebuild_manifest_from_segments`)
- **Issue and failure scenario:** If a file is missing, it and all later files are dropped from the index of files, also those that are intact. New commits are then appended behind the gap. If the index itself must be rebuilt, a file that can't be read is skipped. In both cases a reader continues behind the gap without an error. Only `cdc_degradation()` reports it, and only until the next restart, because it isn't stored. Before this commit, the database refused to open.
- **Evidence:** 61 commits in 6 files. With the third file deleted, a reader gets commits 1 to 23 and, after new commits, 62 to 64. With a damaged index and a damaged third file, it gets 2 to 23 and 35 to 61. After one more restart, `cdc_degradation()` is empty in both cases.
- **Fix and regression test:** store the gap in the index of files, and return an error to every reader that would cross it. Keep the intact files behind the gap readable from their own start.
- **At HEAD:** **partly still there.** On `main` (`c7646b8`), a slot returns the error `CdcSlotExpired` if a file was lost. But a reader from `open_cdc_reader` still skips the gap without an error: with the third of 6 files deleted, it gets the commits 2 to 21 and then 62 to 64. `docs/CDC.md` doesn't mention this

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:cdc-append`: Committed changes are lost from the change log after a failed sync. At HEAD: changed: `main` (`c7646b8`) recognizes a failed sync and keeps `wal

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:cdc-open`: A lost file of the change log leaves a gap that readers don't notice. At HEAD: partly still there

## 6. High-leverage adversarial and differential tests to add

- **F-001:** let the sync fail once during a checkpoint, commit twice, run a checkpoint, open the database again, and compare the commits that a slot returns.
- **F-002:** delete the third of six files, and check that a reader gets an error after commit 23, also after two restarts.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `38bad2e`, debug build | 517 passed, 0 failed, 0 ignored |
| A failed sync during a checkpoint, with and without a second checkpoint | see F-001 |
| A failed switch to a new file, then a checkpoint and a restart | right: all commits are still there. The next commit, `ce36b6e`, breaks this |
| First file lost, third file lost, index and third file damaged | see F-002. The database opens in all cases |

**Not verified**

- The random SQL queries were not run on this commit, because it hardly changes how queries run.
- A power failure was not simulated, only failed calls and damaged files.
