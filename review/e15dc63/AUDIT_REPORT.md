# Audit report: `e15dc63`

**Prevent failed version writes from committing partial changes**

- **Target:** `e15dc6344ebabdef6de3e6276cb9fda35f8a1031` (2026-12-02 15:12:26 +0200), range `e15dc63^..e15dc63`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `e15dc63`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

A statement that fails halfway can no longer be committed: an update marks the old version as deleted before it writes the new one, and an error in between used to leave only the deletion. The list of harmless errors has one gap, which needs a concurrent `ALTER TABLE`.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:failed-writes` | `src/db.rs` (+12/-1), `src/error.rs` (+4), `tests/mvcc_tests.rs` (+54), `docs/ARCHITECTURE.md` (+1/-1) | R-01 to R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | After a write that failed halfway, commit is refused | `sub:failed-writes` | Partial | `src/db.rs:689-704` sets `abort_only`, except for four kinds of errors | F-001 |
| R-02 | Errors that change nothing leave the transaction usable | `sub:failed-writes` | Met | `WriteConflict`, `TypeMismatch` and `NotNullViolation` come before the first change | - |
| R-03 | Abort still works and restores the row | `sub:failed-writes` | Met | `abort_internal` does not look at `abort_only`; tested for `update` and `add_weight` | - |
| R-04 | Dropping the transaction aborts it | `sub:failed-writes` | Met | `commit` returns before it sets `finished`, so `Drop` aborts | - |

## 4. Canonical findings

### F-001: An update that meets an `ALTER TABLE` can delete the row and still be committed

- **Severity / Confidence / Category:** Medium / Confirmed / bug
- **Slice / Req ID:** `sub:failed-writes` / R-01
- **Location:** `src/db.rs:697-702`, `src/btree/mod.rs:634, 716-729, 757`, `src/types.rs:211-220`
- **Issue and failure scenario:** T1 updates a row in a full leaf. `update_row` has read the schema, marked the old version as deleted, and released the leaf. Now another thread adds a column. T1 calls `insert_row`, which reads the schema again and finds one value too few: `InvalidSchema`. This error counts as harmless, so the transaction stays usable. If the program handles the error of this one statement and commits, the row is gone without a new version.
- **Evidence:** `update_row` takes `schema_snapshot()` at line 634, and `insert_row` takes its own at line 271, followed by `validate_row`, which compares the number of values. `alter_table_add_column` holds the checkpoint gate only for reading, so it runs at the same time. `write_row` skips `Error::InvalidSchema(_)`. `add_weight` has the same path.
- **Fix and regression test:** let the write report whether it has changed a page, and do not decide by the kind of error; or pass the schema of `update_row` on to the insert. Test: add a column between the two steps with a hook, then commit, and expect the old row or `TxnNeedsAbort`.
- **At HEAD:** **still present, and reproduced.** A program that updates rows while columns are added, and commits after `InvalidSchema`, lost a row on the first such error. `write_row` (`src/db/txn.rs:444`) still counts `InvalidSchema` as harmless, `update_row` and `insert_row` read the schema separately (`src/btree/mod.rs:1410, 1017`), and nothing keeps `ALTER TABLE` out of a running update

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:failed-writes`: An update that meets an `ALTER TABLE` can delete the row and still be committed. At HEAD: still present, and reproduced

## 6. High-leverage adversarial and differential tests to add

- A failure in each step of `update_row` and `add_weight` (log full, no free page, no free frame), followed by commit and by abort.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `e15dc63`, debug build | 23 passed, 0 failed, 0 ignored |

**Not verified**

- Errors when the log cannot be written are covered by reading only.
