# Audit report: `9700efd`

**Start writing evicted pages to the disk early, and sync before a checkpoint**

- **Target:** `9700efd69fbdb2fbe55a38832d4d9801e268f31c` (2026-12-28 05:32:14 +0200), range `9700efd^..9700efd`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_7_plan.md` phase P1
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

Dirty pages are written early by a thread of their own, and the checkpoint has less to sync. The final sync under the gate stays, so durability does not depend on the early one.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:early-writeback` | `docs/ARCHITECTURE.md` (+2/-1), `plans/frt_improvements_7_results.md` (+47/-1), `src/db/checkpoint.rs` (+5/-4), `src/db/tests/maintenance.rs` (+8/-3), `src/storage/buffer_pool.rs` (+120/-2), `src/storage/disk.rs` (+4/-0), `tests/failed_sync_tests.rs` (+90/-7) | R-01, R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Start writing in portions of 1 MiB, only with a log, in a thread that ends with the pool | `sub:early-writeback` | Met | `src/storage/buffer_pool.rs:556` | - |
| R-02 | A failed early write is noticed as a failed sync | `sub:early-writeback` | Met | Goes through `Syncs::run`; one very small window, see section 7 | - |
| R-03 | Sync before the gate, and once more under it | `sub:early-writeback` | Met | `src/db/checkpoint.rs:554,471` | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- An early write fails and its thread is paused before it sets the flag, next to a checkpoint: the log must not be cut.
- Close the database while requests are waiting.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- `Syncs::run` sets `failed` after the system call returned. If `sync_file_range` alone can use up the error of a write, a complete `sync()` could begin and succeed before the flag is set, and the checkpoint could cut the log. Whether the supported kernels behave like that was not found out.
