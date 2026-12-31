# Audit report: `e3da12f`

**Measure LIMIT view costs, index WAL traffic and alternating eviction writeback (P0)**

- **Target:** `e3da12fa8aa829a8faaa4aa65e3c681c8b0ff2c5` (2026-12-28 15:07:35 +0200), range `e3da12f^..e3da12f`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md`, measurements before P1
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

Counters and a switch for benchmarks. Both are hidden, are not stored, and cannot be reached from SQL or the configuration.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:bench-limit` | `plans/frt_improvements_8_results.md` (+12/-0), `src/bin/ingest-bench.rs` (+25/-18), `src/bin/live-view-bench.rs` (+130/-3), `src/db/mod.rs` (+16/-0), `src/storage/buffer_pool.rs` (+6/-1), `src/wal/manager.rs` (+18/-0) | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Measure without changing how the database behaves | `sub:bench-limit` | Met | `src/db/mod.rs:1354,1362`, on by default (`src/storage/buffer_pool.rs:255`) | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- The counts by kind of record equal the records that were appended, also when the log is replaced.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The numbers were not measured again.
