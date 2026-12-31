# Audit report: `029a000`

**Measure evictions, opening views and commits next to them**

- **Target:** `029a00031dcc94308942d1ab81150d519e1f7e0f` (2026-12-28 03:07:34 +0200), range `029a000^..029a000`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_7_plan.md`, benchmarks
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

The benchmark for commits with views gets a case with more data than the buffer pool. The numbers it prints are taken from what it measures.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:bench-views` | `docs/CONTRIBUTING.md` (+2/-2), `plans/frt_improvements_7_results.md` (+39/-0), `src/bin/ingest-bench.rs` (+47/-18), `src/bin/live-view-bench.rs` (+324/-30), `src/storage/buffer_pool.rs` (+6/-0) | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Measure evictions and commits with a small pool | `sub:bench-views` | Met | `src/storage/buffer_pool.rs:487` counts only pages that were written; medians and p99 come from the measured values | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Evict only clean pages: `written_evictions` stays 0 while `evictions` rises.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- The numbers were not measured again.
