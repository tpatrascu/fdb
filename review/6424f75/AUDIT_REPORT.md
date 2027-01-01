# Audit report: `6424f75`

**group commit**

- **Target:** `6424f754db9a473d7b8cf299d9e8ba6ec0c23f77` (2026-12-02 23:17:25 +0200), range `6424f75^..6424f75`, without uncommitted changes
- **Plan / spec:** `docs/IMPLEMENTATION_PLAN.md` §5, item 2 (group commit), and the new part of `docs/ARCHITECTURE.md`
- **Method:** read-only audit in three slices by the orchestrator, and probes of the findings at this commit, its parent and `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `6424f75`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Sessions that commit at the same time now share one `fdatasync`. A commit gets its number and its place in the log under a short lock, waits for the disk without a lock, and becomes visible in the order of the numbers. Views whose sums could leave the 64-bit range reserve room before the wait.

The order holds everywhere: numbers, log and visibility agree, a failed commit does not block the ones after it, and the view locks cannot form a circle. With 16 sessions, 3,494 commits/s were possible instead of 472. The condition of this verdict is an older defect that the commit keeps and now demands in a test: after the disk has refused one sync, the database goes on and confirms commits that a power failure would take away (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:log-sync` | `src/wal/manager.rs`, `src/lib.rs`, `src/bin/pax-bench.rs`, `docs/ARCHITECTURE.md`, `docs/IMPLEMENTATION_PLAN.md` | R-01, R-02, R-03 |
| `sub:commit-pipeline` | `src/db.rs`, `src/mvcc/txn.rs`, `tests/group_commit_tests.rs`, `tests/hint_sweeper_tests.rs`, `.claude/settings.local.json` | R-04, R-05, R-07 |
| `sub:view-reservations` | `src/dbsp/view.rs`, `src/dbsp/operator.rs` | R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Sessions that commit at the same time share one sync | `sub:log-sync` | Met | `sync_up_to_impl`: one thread syncs, the others wait for its result | - |
| R-02 | A commit is confirmed only when it is safe on disk | `sub:log-sync` | Partial | right as long as no sync fails; 32 crash copies had every confirmed commit | F-001 |
| R-03 | Records can be appended while a sync is running | `sub:log-sync` | Met | `append_buf` and `io_file` have their own locks; a failed write puts its records back in front of newer ones | - |
| R-04 | Commits become visible in the order of their numbers, without gaps | `sub:commit-pipeline` | Met | `CommitSlotGuard` waits for `next_publish_ts`; failed commits release their number, also after a panic | - |
| R-05 | DDL, view changes and checkpoints wait for running commits | `sub:commit-pipeline` | Met | `commit_ddl_gate` and `checkpoint_gate`, always taken in the same order | - |
| R-06 | Views get changes in commit order, and a sum out of range refuses the commit before it is logged | `sub:view-reservations` | Met | `try_reserve_for_group_commit`, and a serial path near the limit | - |
| R-07 | Group commit can be turned off | `sub:commit-pipeline` | Met | `enabled: false` keeps the lock during the sync | - |

## 4. Canonical findings

### F-001: After one failed sync, later commits are confirmed but can be lost

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:log-sync` / R-02
- **Location:** `src/wal/manager.rs:428-467` (`sync_epoch_io_locked`), `:893` (`sync_error_propagates_to_followers_and_subsequent_epoch_recovers`)
- **Issue and failure scenario:** When `fdatasync` fails, the next commit simply calls it again. Linux reports such an error once and may then treat the unsaved data as saved, so the second call succeeds although a part of the log never reached the disk. Recovery stops at this gap, and every later commit is lost after a power failure. The version before had the same defect. This commit rewrites the function and adds a test that demands the wrong behaviour ("Next sync retries `sync_data` and persists everything already written!").
- **Evidence:** a library around `fdatasync` refused one call, and the bytes of that call were cleared in a copy of the log, as after a power failure. One commit failed, 2,517 commits that began later were confirmed, and 2,518 of 3,900 confirmed commits were missing in the copy. At the parent `95cd019`: 1,354 of 1,770.
- **Fix and regression test:** after a failed sync, refuse all writes until the database is opened again. Test: fail one sync and expect that the next commit fails too.
- **At HEAD:** fixed. Writes are refused after a failed sync, and no confirmed commit was lost

### F-002: A personal settings file is part of the commit

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / integration
- **Slice / Req ID:** `sub:commit-pipeline` / –
- **Location:** `.claude/settings.local.json`
- **Issue and failure scenario:** The file holds one developer's permissions for a tool (`cargo test *` without asking). Files with this name are meant to stay out of the repository, because they apply to everyone who opens it.
- **Evidence:** `git show --stat 6424f75`.
- **Fix and regression test:** remove the file and add it to `.gitignore`.
- **At HEAD:** fixed. `627418e` removed the file

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:log-sync`: After one failed sync, later commits are confirmed but can be lost. At HEAD: fixed
- F-002 (Low), `dom:architecture`: A personal settings file is part of the commit. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Let one `fdatasync` fail while eight sessions commit. No later commit may be confirmed, and all confirmed ones must be there after the gap is cleared.
- Sums close to the limits of `BIGINT` in two views over two tables, with commits that touch both, while views are created and columns are added.
- Let writes of the log fail for a short time, again and again. Compare the running database with a restarted copy.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `6424f75`, debug build | 101 passed, 0 failed, 0 ignored |
| Six sessions, 38,007 transactions, 32 simulated crashes | no confirmed commit lost, no half transaction, view equal to its query |
| Sums near the limit: 65,880 commits, 3,861 refused, 564 rounds of DDL and checkpoints | all four views equal to their tables, no deadlock |
| 73 periods in which the log could not be written, 15,152 commits, 2,673 failed | nothing lost, no failed commit visible, and the same rows after a restart |
| Speed with 1, 4 and 16 sessions (debug build) | 463, 897 and 3,494 commits/s; without group commit 476, 453 and 472 |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The failed sync was simulated. What a real disk keeps after such an error depends on the kernel and the file system.
