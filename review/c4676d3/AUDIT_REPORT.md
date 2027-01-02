# Audit report: `c4676d3`

**architecture_review_plan.md A4 implementation**

- **Target:** `c4676d3bebbe98d5e9e2ac48d4589cc8b78e6509` (2026-12-18 02:31:56 +0200), range `c4676d3^..c4676d3`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, "Workstream A4: Atomic Publication, Off-Gate Seeding, Per-Component Locking, CDC Durability & Cancellation"
- **Method:** One auditor read the changes outside tests. A new program created views while one to eight threads committed changes, on `0903f06` (the code before this commit), on this commit and on HEAD. Hanging runs were stopped in a debugger. The random view test, the change stream test, and the comparison with SQLite ran too
- **Line numbers:** those of `c4676d3`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The aim of the commit is that creating a view no longer stops all writes. With moderate writes this works: the longest commit during a `JOIN` view's creation fell from 597 ms to 42 ms. Locks per view, streaming recovery, cancellation and the change log's reserved space read well, and no test found wrong rows.

But creating a view may now never end. The view first catches up with the changes committed meanwhile, and that loop stops only when it finds no further change. If other threads write as fast as the view can follow, it runs forever, and the change log fills the disk. This happened with default settings and eight writers.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:seed` | `src/db.rs`, `src/sql/planner.rs` | R-01, R-02 |
| `sub:publish` | `src/dbsp/view.rs`, `src/dbsp/retire.rs`, `src/dbsp/circuit.rs` | R-03, R-04 |
| `sub:cdc` | `src/cdc/{log,manifest}.rs` | R-05 |
| `sub:recovery` | `src/wal/{manager,record,recovery}.rs` | R-06 |
| `sub:cancel` | `src/dbsp/ops/*`, `src/exec/spill/spine.rs` | R-07 |
| `sub:gate` | `tests/*`, `architecture_review_plan_A4_results.md` | R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Views are filled while other transactions commit, and the last changes are applied in a short final step | `sub:seed` | Partial | works with slow writers; never ends with fast ones | F-001 |
| R-02 | A view is refused if its tables or views changed while it was created | `sub:seed` | Met | read: stamps are checked again under the gate. The new tests cover it | – |
| R-03 | Writing a view's state to disk and commits exclude each other | `sub:publish` | Met | read, and the new test pauses a commit at the critical point | – |
| R-04 | Publication never allocates; commits on separate views do not wait for each other | `sub:publish` | Met | read: fixed slots, and locks in ascending order of view ID | – |
| R-05 | The start of complete history survives a restart. Commits do not switch log files while they publish | `sub:cdc` | Met | read, and 5,283 stream snapshots without a difference | – |
| R-06 | Recovery reads the log piece by piece | `sub:recovery` | Met | read: a length beyond the end of the file is refused before memory is allocated. Recovery tests pass | – |
| R-07 | Dropping a view stops its work quickly | `sub:cancel` | Met | read: the flag reaches all operators, and the new tests pause each of them | – |
| R-08 | A view over 50,000 rows is created during continuous commits and equals its query | `sub:gate` | Partial | the test has one writer, which cannot outrun the view | F-001 |

## 4. Canonical findings

### F-001: Creating a view never ends if other threads write as fast as it can follow

- **Severity / Confidence / Category:** High / Confirmed by running / reliability
- **Slice / Req ID:** `sub:seed` / R-01, R-08
- **Location:** `src/db.rs:2192` (`replay_view_seed_tail`), called in a loop at `src/db.rs:1975`
- **Issue and failure scenario:** The comment promises "a few bounded rounds", and there are at most 8. But one round has no limit: it ends only when `reader.next_batch()` finds no further change. While a batch of changes is applied, other threads commit new ones, and the same round continues with them. If changes arrive faster than they are applied, `CREATE MATERIALIZED VIEW` never returns. The statement cannot be canceled, uses a full CPU core, and keeps the change log from being cleaned up, so the disk fills.
- **Evidence:** a table with 20,000 rows, optimized build. Each writer changes one row per commit. "Hangs" means no result within the given time.

  | View and writers | Commits per second | `0903f06` | `c4676d3` | HEAD |
  | --- | --- | --- | --- | --- |
  | `SUM(v) OVER (PARTITION BY k …)`, 8 writers, durable commits (default) | 3,108 | not run | hangs (60 s), 141 MB on disk | 0.30 s |
  | `GROUP BY` with `SUM`, 2 writers, no `fsync` | about 35,000 | 0.04 s | hangs (90 s) | 0.10 s |
  | `JOIN`, 2 writers, no `fsync` | about 26,000 | 0.90 s | hangs (90 s) | 0.18 s |
  | `GROUP BY` with `SUM`, 4 writers, no `fsync` | about 20,000 | 0.07 s | hangs (45 s), 1,079 MB on disk | 0.46 s |

  In another test, two threads made about 600 commits per second of up to 120 rows each, on a busy machine with batches of 64 rows. Three of five runs hung there. In the debugger, the creating thread was in `replay_view_seed_tail`. HEAD passed all five.
- **Fix and regression test:** read the latest commit time once at the start of each round and stop there. Give up the rounds if the remaining tail does not shrink, and apply the rest under the gate. Test with a step that is made slower than the writer, and require that creation ends.
- **At HEAD:** fixed (`aa6dcce`, whose plan names this defect). Each round has a fixed end (`through`), and rounds that gain nothing are counted.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:seed`: Creating a view never ends if other threads write as fast as it can follow. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

None.

## 6. High-leverage adversarial and differential tests to add

- Creating each kind of view while 1, 4 and 8 threads write without a pause, with a time limit and a limit for the longest commit.
- Canceling a `CREATE MATERIALIZED VIEW` in each phase, then checking that the log is cleaned up and the name is free.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `c4676d3`, debug build | 875 passed, 3 failed, 1 ignored. Other programs kept the machine busy. Each of the three passed three times alone. Two have fixed time limits, one was refused memory |
| Views created and dropped while two threads write with pauses, 400,000 bytes, optimized build | 483 comparisons, no difference |
| The same with 1,000,000 and 268,435,456 bytes | 221 and 109 comparisons, no difference; 3 and 4 of 5 runs hung: F-001 |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,824, 1,883, 5,606 and 1,402 comparisons, no difference |
| Change streams under concurrent writes | 5,283 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 234, 18 and 0, as before |

Two older problems remain. Views with joins and windows over more than about 16,000 rows are still slow to create (F-002 of `review/0903f06`: 4.1, 10.1 and 2.9 seconds for 20,000 rows). That makes F-001 more likely, because more changes wait when the view starts to catch up. With little memory, two asynchronous views stopped catching up (F-002 of `review/ff190ce`).

**Not verified**

- Crashes at each point of the new recovery passes were not tried beyond the repository tests.
- The results document names four remaining risks, among them that the catch-up reads changes without asking for memory. They were not tested.
