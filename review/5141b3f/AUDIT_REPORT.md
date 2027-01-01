# Audit report: `5141b3f`

**fix WIP review/95cd019/SUPPLEMENTAL_NOTES.md**

- **Target:** `5141b3f2c769f36aaf72836173dbc12aab7b29ef` (2026-12-03 22:48:10 +0200), range `5141b3f^..5141b3f`, without uncommitted changes
- **Plan / spec:** `review/95cd019/SUPPLEMENTAL_NOTES.md` (S1 to S9) and `review/95cd019/REMEDIATION_PLAN.md`
- **Method:** read-only audit in two slices by the orchestrator, and probes at this commit and its parent. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `5141b3f`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit repairs nine small findings about the marks for committed rows. The log position of a page in memory can no longer go down, the worker no longer pins pages, it samples only leaves, and `VACUUM` and reads now agree about rows whose transaction is unknown.

I found no defect in the change. The eviction of a page while the worker marks it was the main risk. The page table lock and the page latch cover it: only marks can get lost, and these are optional. One problem of an earlier commit is still there: `ADD COLUMN` can make a table unreadable (F-001 of the report on `958d02c`).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:buffer-pool` | `src/storage/buffer_pool.rs`, `tests/pax_page_tests.rs` | R-01, R-02, R-03 |
| `sub:hints-and-vacuum` | `src/btree/mod.rs`, `src/mvcc/hint_sweeper.rs`, `src/mvcc/txn.rs`, `tests/hint_sweeper_tests.rs`, `tests/mvcc_tests.rs`, `review/**` | R-04, R-05, R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | S1: the log position of a page in memory never goes down | `sub:buffer-pool` | Met | `set_lsn`, `replace_buf` and `replace_page` use the greater value | - |
| R-02 | S2: a mark that fails does not make the page dirty | `sub:buffer-pool` | Met | `try_apply_xmin_hints` checks before it changes anything | - |
| R-03 | S5, S6: the worker takes no pins and no exclusive latches on other pages | `sub:buffer-pool` | Met | `with_quiet_leaf_for_hint`, `is_resident_leaf` | - |
| R-04 | S3: `VACUUM` treats unknown transactions like reads do | `sub:hints-and-vacuum` | Met | `None` counts as aborted in `is_dead_locked` and `classify_vacuum_slots`; recovery restores the results of all transactions in the log | - |
| R-05 | S4: stopping works after a panic | `sub:hints-and-vacuum` | Met | `unwrap_or_else(into_inner)`; iterators run outside the lock | - |
| R-06 | S7: an exact time is marked as exact | `sub:hints-and-vacuum` | Met | `exact_max_commit_ts` is an `Option`, set only by the exact planner | - |
| R-07 | S9: the sweep covers the last leaf, and limits are documented | `sub:hints-and-vacuum` | Met | `collect_leaf_chain_locked` without an upper limit | - |

## 4. Canonical findings

None.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Evict pages from a pool of 16 pages while the worker marks them, and compare the rows with a model.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `5141b3f`, debug build | 168 passed, 0 failed, 0 ignored |
| Sessions with own snapshots, 4,219 scans compared with a model, 265 simulated crashes | no errors |
| Random changes of indexed tables, 104 simulated crashes | no errors |
| Rollbacks of long values with the worker running | 4,269, no errors |
| Long values in three tables, pools of 48 and 2,000 pages, 32 simulated crashes | no errors |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- S8 was already fixed before this commit, and only its tests were run.
