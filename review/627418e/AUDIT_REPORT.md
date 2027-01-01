# Audit report: `627418e`

**fix review/6424f75/**

- **Target:** `627418e070d335c18df5b22ede2d1f1b489818a6` (2026-12-03 22:29:01 +0200), range `627418e^..627418e`, without uncommitted changes
- **Plan / spec:** `review/6424f75/REMEDIATION_PLAN.md` (GC-01 to GC-15, GC-T05 to GC-T10, GC-N01 to GC-N05)
- **Method:** read-only audit in three slices by the orchestrator, and probes at this commit, its parent and `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `627418e`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit repairs the findings about commits that share a sync. A commit that fails is now cancelled in the log before the error is returned, an interrupted write is repaired before the next one, and join and distinct views check very large weights before the commit is logged.

This works under load. 28,239 commits with weights up to the limit of `BIGINT` gave the right views, where the parent ends with a panic and an abort. After 72 periods of failing writes, no confirmed commit was lost and no failed one was visible. One new problem: a transaction whose result is unknown stays open until a restart, even when the disk works again (F-001).

Two older problems are still there. After one refused sync, later commits are confirmed although they are lost in a power failure (report on `6424f75`). And `ADD COLUMN` can make a table unreadable (F-001 of the report on `958d02c`).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:log` | `src/wal/manager.rs` | R-01, R-02, R-03 |
| `sub:commit-stages` | `src/db.rs`, `src/mvcc/txn.rs`, `src/error.rs`, `docs/ARCHITECTURE.md`, `.gitignore`, `.claude/settings.local.json`, `review/**` | R-04, R-05, R-06, R-07 |
| `sub:views` | `src/dbsp/operator.rs`, `src/dbsp/view.rs`, `src/dbsp/zset.rs`, `tests/group_commit_tests.rs` | R-08, R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | GC-02, GC-03, GC-09, GC-10, GC-12: waiting, errors and numbers of shared syncs | `sub:log` | Met | each waiter keeps its own `next_error`; a single commit does not wait | - |
| R-02 | GC-13: a replaced log counts as saved only when its directory entry is saved | `sub:log` | Met | `dir_sync_pending` is set before the rename and checked by `is_durable` | - |
| R-03 | GC-N03: no bytes are lost or doubled after a failed write | `sub:log` | Met | `repair_offset`; 72 periods of failing writes, and the log reads back completely | - |
| R-04 | GC-01, GC-N05: a panic in a view or in the log does not block later commits | `sub:commit-stages` | Met | `catch_unwind` in `execute_commit_stages` and `finish_ok`; the locks are released before the panic goes on | - |
| R-05 | GC-04, GC-15: a failed commit is cancelled, or reported as unknown | `sub:commit-stages` | Partial | the results are right, but an unknown one blocks work until a restart | F-001 |
| R-06 | GC-05, GC-06: commits are published in order, and only through the database | `sub:commit-stages` | Met | `resolve_commit_slot`, `standalone_commit_lock` | - |
| R-07 | GC-N01: the latest commit time is right after a restart | `sub:commit-stages` | Met | taken from the saved results; checkpoints keep all of them (`checkpoint_snapshot`) | - |
| R-08 | GC-N02, GC-N04: very large weights in distinct and join views | `sub:views` | Met | i128 and i256 sums, checked before the commit is logged | - |
| R-09 | GC-14: views can be read while the log is saved | `sub:views` | Met | the state lock is taken only to prepare and to apply | - |

## 4. Canonical findings

### F-001: One short write failure leaves a transaction open until the database is opened again

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:commit-stages` / R-05
- **Location:** `src/db.rs:1700-1733` (`finish_failed_commit`), `src/mvcc/txn.rs:266-278` (`abort_committing`)
- **Issue and failure scenario:** If the record of a commit cannot be written, and the record that cancels it cannot be written either, the commit returns `CommitOutcomeUnknown`. The transaction then stays in the list of active transactions for good. Both records stay in the buffer, and the next commit that works saves them, so the result is then known: cancelled. Nothing acts on that. A disk that is full for a moment makes this happen to every commit in that time. Until a restart, the changed rows stay locked, `CREATE INDEX` and `DROP TABLE` are refused, `VACUUM` keeps everything newer, and checkpoints no longer shorten the log. The document mentions only the row versions.
- **Evidence:** writes refused for one commit, then allowed again. `UPDATE` of the same row: 'MVCC write-write conflict'; `CREATE INDEX` and `DROP TABLE`: 'while transactions are active'; log after `CHECKPOINT` 744,880 bytes, before 571,170. The parent does all of this without an error, and its log shrinks to 40,368 bytes.
- **Fix and regression test:** when a later sync has saved the cancelling record, mark the transaction as aborted and undo its rows. Test: this scenario, without a restart.
- **At HEAD:** partly. `CREATE INDEX` and `DROP TABLE` work, but the row stays locked and the log does not shrink. `docs/TRANSACTIONS.md:694` says that such a transaction stays active until the database is opened again

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:commit-stages`: One short write failure leaves a transaction open until the database is opened again. At HEAD: partly

## 6. High-leverage adversarial and differential tests to add

- Refuse writes for several sessions at once, allow them again, and require that every table can be changed without a restart.
- Let the first sync fail and simulate a loss of the unsaved bytes. No commit confirmed later may be missing.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `627418e`, debug build | 160 passed, 0 failed, 0 ignored |
| Join, reversed join, distinct and count views with weights up to the limits, 6 sessions | 28,239 commits, all views equal to a computation from the tables. At the parent: panic in `src/dbsp/zset.rs:236`, then abort |
| The same with small weights | 102,546 commits, parent 104,720. All views right |
| Failing writes | 72 and 73 periods, 0 confirmed commits lost, 0 failed ones visible, the same after a restart |
| Simulated crashes under load | 61 copies, 53,150 commits, no errors |
| One refused sync | 2,812 of 4,279 confirmed commits are lost in a power failure. The same before this commit |
| Views near the limit with `ALTER TABLE` | ends with "corrupt page", caused by `958d02c` |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- GC-T10 (a real power failure) is marked as blocked in the plan and was only simulated here.
