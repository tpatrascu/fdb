# Audit report: `24d26c0`

**Read LIMIT prefixes with the query engine and replenish after publication (P2)**

- **Target:** `24d26c05fddde463700281155150d83206c6eab2` (2026-12-28 15:20:06 +0200), range `24d26c0^..24d26c0`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P2, `specs/frt_improvements_8.md` (LIMIT views)
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The refill in three steps is sound: the guards for a view that is dropped, evicted or overtaken are there, and an incomplete read is never installed. Two conditions remain. One tie at the cut throws away the whole result of the fast read, although the plan says to drop only the tied rows. And the three steps have a single test.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:limit-refill` | `crates/fdb-query/src/dbsp/circuit/mod.rs` (+105/-0), `crates/fdb-query/src/dbsp/ops/topk.rs` (+94/-0), `crates/fdb-query/src/sql/planner.rs` (+34/-0), `plans/frt_improvements_8_results.md` (+12/-0), `src/bin/live-view-bench.rs` (+5/-0), `src/db/mod.rs` (+1/-1), `src/db/tests/view_checkpoint.rs` (+34/-0), `src/db/txn.rs` (+9/-0), `src/db/views.rs` (+64/-11), `src/dbsp/step.rs` (+2/-1), `src/dbsp/view.rs` (+45/-0), `src/exec/storage/mod.rs` (+47/-13), `src/exec/storage/scan.rs` (+36/-16) | R-01, R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Read the first rows with the engine; drop the rows with the last sort value; use the slow path only if too few are left | `sub:limit-refill` | Partial | `crates/fdb-query/src/dbsp/circuit/mod.rs:1596-1618`; any tie drops everything | F-001 |
| R-02 | Refill in three steps: snapshot, read without locks, apply with the changes made meanwhile | `sub:limit-refill` | Met | `dbsp/ops/topk.rs:270-309,357-380,633-646` | F-002 |
| R-03 | Errors, races and limits of the refill | `sub:limit-refill` | Met | `src/db/txn.rs:1288-1309`, `src/dbsp/view.rs:2199-2237`; hardly tested | F-002 |

## 4. Canonical findings

### F-001: Any tie at the cut drops the fast result and reads the table a second time, slowly

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** perf | **Slice:** `sub:limit-refill` | **Req ID:** R-01
- **Location:** `crates/fdb-query/src/dbsp/circuit/mod.rs:1608-1618`
- **Issue and concrete failure scenario:** `ORDER BY votes LIMIT 20` over 1M rows, and `votes` has few different values. The last row that is needed and the next one have the same key. The code throws away all rows of the engine, and reads the whole table again with the reader that has one thread and compares encoded keys. Creating the view and each refill pay for both reads. A refill within a commit also counts towards `limit_step_ms`, so the view can be evicted. The plan says: "Drop all rows with the last sort value ... If too few are left ... use the path of P1." The spare rows would nearly always be enough. The results mention the fallback, but not that it differs from the plan.
- **Evidence:** `:1583` reads `count + 1` rows, `:1608` sets `tied`, `:1614` only returns without a tie, `:1617` starts with an empty collector, and `:1620` scans.
- **Recommended fix and test:** Drop the last rows with the tied key, put the boundary there, and only fall back if fewer rows than needed are left. Test a column with few values, and check that the slow reader was not used.
- **At HEAD:** Present at `crates/fdb-query/src/dbsp/circuit/mod.rs:1598-1618`.

### F-002: The refill in three steps is tested with one insert and one checkpoint only

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:limit-refill` | **Req ID:** R-02, R-03
- **Location:** `src/db/tests/view_checkpoint.rs:755`
- **Issue and concrete failure scenario:** These cases of the plan have no test: a refill within a commit overtakes the read; the view is dropped or evicted, or the index is dropped, between the steps; the read fails or is cancelled; more than 1 MiB of changes come meanwhile. If one of these guards broke, all tests would pass.
- **Evidence:** Only `early_limit_read_catches_up_without_blocking_writers_or_checkpoint` checks `post_commit_refills`. No other test of refills in `src/db/tests` or `tests/`.
- **Recommended fix and test:** The hook `test_view_seed_hook` is there. Run each of these actions between the snapshot and the last step.
- **At HEAD:** Present.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | A tie is treated as a failed read | F-001 | `sub:limit-refill` |
| 2 | The three steps have one test | F-002 | `dom:testing` |

## 6. High-leverage adversarial and differential tests to add

- A model with random commits during a paused read, compared with a complete sort, with `NULL`, `NaN`, `-0.0` and several copies of a row.
- 5,000 deletions with `limit_step_ms = 50`: the view stays.
- More than 1 MiB of changes during a paused read: the result is dropped, and all memory is given back.
- `DROP VIEW` and `DROP INDEX` during a paused read: the commits succeed.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- A refill that fails each time, for example without memory, seems to be tried again by every later commit of the view. The cost was not measured.
