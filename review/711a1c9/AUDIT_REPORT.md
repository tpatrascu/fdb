# Audit report: `711a1c9`

**fix part 1 review/31d4676/**

- **Target:** `711a1c931695f4c2ef5ae319affefcf4970fdb88` (2026-12-10 12:34:26 +0200), range `711a1c9^..711a1c9`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-011, F-012, F-018, F-020, F-024 and F-028
- **Method:** One auditor read all changes, tested the spill folder in seven forms, and compared random queries with SQLite. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `711a1c9`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The first part of the fixes for the review of spilling. Each database now has its own locked spill folder, the files are readable only by the owner, and damaged or swapped run files are noticed. All six findings are fixed.

The stricter check of the folder also refuses a symbolic link that worked before (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:spill-files` | `src/exec/spill/{manager,run_file}.rs`, `tests/spill_tests.rs` | R-01, R-02, R-03, R-04 |
| `sub:memory-accounting` | `src/exec/spill/memory.rs`, `src/exec/{mod,pipeline/mod}.rs`, `src/db.rs`, `src/sql/executor.rs` | R-05, R-06 |
| `sub:codec-and-docs` | `src/cdc/codec.rs`, `docs/` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-011: databases that share a spill folder don't delete each other's files | `sub:spill-files` | Met | own folder `fdb-spill-<hash>` per database with a lock file. But see the finding | F-001 |
| R-02 | F-012: other users can't read spill files | `sub:spill-files` | Met | files are created with mode 0600, folders are limited to the owner | – |
| R-03 | F-018: wrong boundaries in a run file are noticed | `sub:spill-files` | Met | read, and the repository's tests pass | – |
| R-04 | F-024: the writer can't produce a file that the reader refuses | `sub:spill-files` | Met | read, and the repository's tests pass | – |
| R-05 | F-020: the memory counters match what is held | `sub:memory-accounting` | Met | after every set of random queries, no memory was still reserved | – |
| R-06 | F-028: one SQL statement uses one query number | `sub:memory-accounting` | Met | read | – |

## 4. Canonical findings

### F-001: A database whose `tmp_spill` folder is a symbolic link no longer opens

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:spill-files` / R-01
- **Location:** `src/exec/spill/manager.rs:275` (`directory_metadata`), `:280`
- **Issue and failure scenario:** The check of the spill folder now uses `symlink_metadata`, which doesn't follow links. Somebody who moved `tmp_spill` to another disk with a symbolic link, the usual way before `spill_dir` was set, can't open the database after the update, although the data is fine. Neither the documents nor the commit mention it.
- **Evidence:** Database with `tmp_spill` as a link to a folder on another path: it opens at `5a3d057`, the commit before. Here it fails with "spill directory '…/tmp_spill' must be a directory". A link in `spill_dir` still works.
- **Fix and regression test:** follow the link once when opening and use the resolved path, as for `spill_dir`, or describe the restriction and name `spill_dir` in the error. Test both with a link.
- **At HEAD:** **still there** (`c7646b8`), with the same error

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:spill-files`: A database whose `tmp_spill` folder is a symbolic link no longer opens. At HEAD: still there (`c7646b8`), with the same error

## 6. High-leverage adversarial and differential tests to add

- **F-001:** open a database whose `tmp_spill` is a symbolic link, and one whose `spill_dir` is a symbolic link.
- Open two databases with the same `spill_dir` at the same time, spill in both, and close one while the other is still reading.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `711a1c9`, debug build | 588 passed, 0 failed, 0 ignored |
| Seven forms of the spill folder: normal, opened again, link, missing, read-only | all as expected except F-001 |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result. 12, 2, 3 and 0 queries exceeded the memory limit, as before the commit. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| Files and memory still held after the queries | none |

**Not verified**

- The behaviour on Windows was only read, not tested.
