# Audit report: `b21b820`

**review/5035d3c/**

- **Target:** `b21b820aa651355564e7016bc04b4dfc5b0885f2` (2026-12-04 16:52:01 +0200), range `b21b820^..b21b820`, without uncommitted changes
- **Plan / spec:** none. The commit message is `review/5035d3c/`, and the commit holds the review of `5035d3c`
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `b21b820`. "At HEAD" says whether a finding still applies at `f0f6a3f`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds the review of `5035d3c` and two test programs that were written for it. It does not change the code of the database. The review is careful, and its most important findings are right.

One of the two programs crashes on purpose, but it is part of the normal tests, so every test run fails from this commit on (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:probe-tests` | `tests/zz_ir_probe.rs`, `tests/zz_recursion.rs` | R-02 |
| `sub:review-files` | `review/5035d3c/**` | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The review describes the defects of `5035d3c` correctly | `sub:review-files` | Partial | the main findings were reproduced in a separate audit (`review/5035d3c/AUDIT_REPORT.md`). One has a wrong cause | F-003 |
| R-02 | New tests pass and check something | `sub:probe-tests` | Broken | one program crashes, the other checks nothing | F-001, F-002 |

## 4. Canonical findings

### F-001: One of the new test programs ends with a crash, so the test run fails

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / test-gap
- **Slice / Req ID:** `sub:probe-tests` / R-02
- **Location:** `tests/zz_recursion.rs:22-62` (`stage_recursion_one_shot`)
- **Issue and failure scenario:** The program was written for the review and shows the stack overflow of `5035d3c` (F-005 in `review/5035d3c/AUDIT_REPORT.md`). Without settings from outside, it uses a condition with 100 `AND`s and a stack of 1 MiB, which is too small for the current code. It was added to `tests/`, so every `cargo test` now ends with an error, although nothing else is wrong. Real failures are easier to miss.
- **Evidence:** `cargo test --locked -p fdb --test zz_recursion`: 'has overflowed its stack', `SIGABRT`. All other 209 tests pass.
- **Fix and regression test:** keep programs that show an open defect in `review/<commit>/probes`, or mark them with `#[ignore]` until the defect is fixed. Test: a full test run without errors before each commit.
- **At HEAD:** not there any more. `3952179` fixes the overflow, and the test passes from then on

### F-002: The other new test program cannot fail

- **Severity / Confidence / Category:** Low / Confirmed (code) / test-gap
- **Slice / Req ID:** `sub:probe-tests` / R-02
- **Location:** `tests/zz_ir_probe.rs:41-81`
- **Issue and failure scenario:** Both tests print plans and error messages, but check nothing. They pass even if every query is refused, and they count as tests of the optimizer. They also leave their databases in the temporary folder.
- **Evidence:** read in the code: there is no `assert!`, and both branches of `match` only print. After a run, the folders `fdb_zz_ir_raw_*`, `fdb_zz_ir_norel_*` and `fdb_zz_rec_oneshot_*` remain.
- **Fix and regression test:** check the expected plans and remove the folders, or move the file to the probes of the review.
- **At HEAD:** still there: the file has no check, and it still leaves its folders

### F-003: The review names a second cause for wrong results that does not exist

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:review-files` / R-01
- **Location:** `review/5035d3c/REPORT.md`, finding F-03
- **Issue and failure scenario:** The report lists wrong results of subqueries over two levels as a critical defect with an unknown cause, and suggests a change of `correlated_cols`. All its examples use `FROM a1 a2` and refer to `a1`, so they show only its finding F-02: the name of a table is still found although the table has an alias. Someone who follows the suggestion changes correct code.
- **Evidence:** six of the shapes, run at `5035d3c`: wrong with the name `a1`, right when the outer table is called `a1 o`. The fix in `3952179` comes to the same conclusion.
- **Fix and regression test:** correct the finding in the report.
- **At HEAD:** the report is unchanged, but `review/5035d3c/REMEDIATION_REPORT.md` (`3952179`) corrects the cause

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:testing`: One of the new test programs ends with a crash, so the test run fails. At HEAD: not there any more
- F-002 (Low), `dom:testing`: The other new test program cannot fail. At HEAD: still there: the file has no check, and it still leaves its folders
- F-003 (Low), `sub:review-files`: The review names a second cause for wrong results that does not exist. At HEAD: the report is unchanged, but `review/5035d3c/REMEDIATION_REPORT

## 6. High-leverage adversarial and differential tests to add

- **F-001:** a full run of `cargo test` before each commit.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `b21b820`, debug build | 209 passed, 0 failed, 0 ignored |
| The two new test programs alone, in a debug build | `zz_ir_probe`: 2 passed. `zz_recursion`: crash |
| `zz_recursion` in an optimized build with 2 MiB of stack | 250 `OR`s work and 500 crash, already while the statement is bound |

**Not verified**

- The measurements and logs in `review/5035d3c` were not repeated one by one.
