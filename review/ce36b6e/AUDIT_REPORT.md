# Audit report: `ce36b6e`

**fix part2 final review/e82b170/**

- **Target:** `ce36b6eb5048f9587202ebbdb5458485be854196` (2026-12-09 19:36:10 +0200), range `ce36b6e^..ce36b6e`, without uncommitted changes
- **Plan / spec:** `review/e82b170/AUDIT_REPORT.md` (42 findings on the change log), `review/e82b170/REMEDIATION_STATE.md`. Part 2, with the remaining 18 findings
- **Method:** One auditor read all changes and tested failed syncs, failed switches, and lost and damaged files. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `ce36b6e`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit finishes the fixes for the change log (CDC). Transactions have a limit for the changes they collect, commits hold the locks for a shorter time, and `pax-inspect verify` now checks the change log too.

One of these changes makes a failure worse: if the switch to a new file fails, committed changes are lost from the change log for good (F-001). Before this commit, they were recovered. The tables themselves are not affected.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:cdc-append` | `src/cdc/{log,manifest,segment,mod}.rs` | R-01, R-02 |
| `sub:commit-and-recovery` | `src/db.rs`, `src/mvcc/txn.rs`, `src/wal/{manager,record,recovery}.rs`, `src/dbsp/{operator,view}.rs` | R-03, R-04, R-05 |
| `sub:checks-and-docs` | `src/bin/pax-inspect.rs`, `src/page/pax_leaf.rs`, `src/sql/`, documents, tests | R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Switching to a new file doesn't hold up commits, and a failure loses nothing | `sub:cdc-append` | Broken | faster, but a failure now loses changes | F-001 |
| R-02 | All 42 findings of the review are fixed | `sub:cdc-append` | Partial | two ways to lose changes remain | F-002 |
| R-03 | A transaction can't collect an unlimited number of changes | `sub:commit-and-recovery` | Met | `src/db.rs`, `max_txn_delta_rows` and `max_txn_delta_bytes` | – |
| R-04 | A new slot and an open transaction can't miss each other | `sub:commit-and-recovery` | Met | `src/error.rs:81` (`CdcConsumerRaced`) | – |
| R-05 | A panic in one thread doesn't block the change log | `sub:commit-and-recovery` | Met | locks that survive a panic | – |
| R-06 | `pax-inspect verify` checks the change log | `sub:checks-and-docs` | Met | `src/bin/pax-inspect.rs`, with tests | – |
| R-07 | The column name `_weight` is reserved | `sub:checks-and-docs` | Met | `src/sql/binder.rs`, described in the documents | – |

## 4. Canonical findings

### F-001: Committed changes are lost from the change log after a failed switch to a new file

- **Severity / Confidence / Category:** High / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cdc-append` / R-01
- **Location:** `src/db.rs:3347`, `src/cdc/log.rs:648` (`prepare_append`), `:604`
- **Issue and failure scenario:** The commit moves the switch to a new file before the commit itself, to hold a lock for a shorter time, and ignores the result. If closing the old file fails, for example because the disk is full, the writer stays blocked. The append that follows is refused with the error for a corrupt file, so the change log counts as damaged for good, and the next checkpoint clears `wal.log` with the only copy of the changes. Before this commit, the same failure was reported as an I/O error and the changes were kept.
- **Evidence:** The same unit test on both commits: closing the file fails once, commits 5 and 6 follow, then a checkpoint and a restart. At `38bad2e` a reader gets the commits 1 to 7. Here it gets 1, 2, 3, 4 and 7, without an error, and `cdc_degradation()` is empty.
- **Fix and regression test:** keep the result of `prepare_append`, and mark the change log as damaged but repairable if it is an I/O error.
- **At HEAD:** changed: `main` (`c7646b8`) keeps `wal.log` until a failed sync is repaired (`requires_wal_repair`). Read in the code, not tested there

### F-002: Two ways to lose changes silently are still there

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:cdc-append` / R-02
- **Location:** `src/cdc/log.rs:806` (`flush_and_sync`), `:1271`, `review/e82b170/REMEDIATION_STATE.md`
- **Issue and failure scenario:** The notes mark all 42 findings as fixed. But the two findings of the report on `38bad2e` still apply: a failed sync followed by a checkpoint loses changes, and a reader skips a missing file without an error. This commit changes neither.
- **Evidence:** Both tests give the same results as at `38bad2e`.
- **Fix and regression test:** see the report on `38bad2e`.
- **At HEAD:** the failed sync is handled there. The missing file is only reported to slots: a reader from `open_cdc_reader` still skips the gap without an error (`c7646b8`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:cdc-append`: Committed changes are lost from the change log after a failed switch to a new file. At HEAD: changed: `main` (`c7646b8`) keeps `wal
- F-002 (Medium), `sub:cdc-append`: Two ways to lose changes silently are still there. At HEAD: the failed sync is handled there

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- **F-001:** let closing a file fail once, commit twice, run a checkpoint, open the database again, and compare the commits that a slot returns.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `ce36b6e`, debug build | 557 passed, 0 failed, 0 ignored |
| A failed switch to a new file, then a checkpoint and a restart | see F-001. `38bad2e` passes the same test |
| A failed sync during a checkpoint | the same loss as at `38bad2e` |
| First file lost, third file lost, index and third file damaged | the same results as at `38bad2e` |

**Not verified**

- The random SQL queries were not run on this commit, because it hardly changes how queries run.
- How much shorter the locks are held was not measured.
