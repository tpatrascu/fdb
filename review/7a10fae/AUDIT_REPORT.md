# Audit report: `7a10fae`

**Sync the log before evictions need it (P4)**

- **Target:** `7a10fae4daa70adae1b20a131d9b2443f1b96688` (2026-12-28 16:06:09 +0200), range `7a10fae^..7a10fae`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P4
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

The thread that writes pages early now also syncs the log early. The rule that the log comes before the data still holds, and the thread is joined when the pool goes.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:early-log-sync` | `docs/ARCHITECTURE.md` (+1/-1), `plans/frt_improvements_8_results.md` (+27/-0), `src/bin/ingest-bench.rs` (+1/-1), `src/db/mod.rs` (+5/-1), `src/storage/buffer_pool.rs` (+117/-9) | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Sync the log early in the existing thread, only with a log, at most each 1 MiB | `sub:early-log-sync` | Met | `src/storage/buffer_pool.rs:558-590,152,114` | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Drive the thread by real evictions. The new unit tests call `start_writeback` themselves.
- An early sync fails while a commit waits for the same sync: the commit gets `RecoveryRequired`.
- Close the database during a slow early sync.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The gain in time was not measured again.
