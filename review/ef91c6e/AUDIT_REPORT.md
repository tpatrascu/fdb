# Audit report: `ef91c6e`

**Document part 8 and record its checks and benchmarks (P8)**

- **Target:** `ef91c6ec6c031aeb6c87b16074be932beb8c4178` (2026-12-28 22:13:19 +0200), range `ef91c6e^..ef91c6e`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P8
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

Benchmarks look at the kind of the file system before its size, and the old number for page 0 is gone. Both are right.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:bench-fs-guard` | `crates/fdb-query/src/exec/vec_expr/tests/differential.rs` (+1/-1), `docs/ARCHITECTURE.md` (+1/-1), `docs/CONTRIBUTING.md` (+2/-2), `docs/DBSP_ZSETS.md` (+14/-1), `docs/GLOSSARY.md` (+1/-1), `docs/INDEXES.md` (+11/-9), `docs/OPERATIONS.md` (+8/-10), `docs/RUST_API.md` (+2/-1), `docs/SQL.md` (+1/-0), `docs/STORAGE_FORMAT.md` (+11/-9), `docs/TRANSACTIONS.md` (+5/-5), `plans/frt_improvements_8_results.md` (+78/-0), `specs/frt_improvements_8.md` (+13/-1), `src/bin/bench_tmp/mod.rs` (+9/-7), `src/exec/storage/mod.rs` (+46/-46), `src/rights/store.rs` (+5/-5), `tests/bench_tmp_tests.rs` (+7/-1) | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Refuse a directory in memory or on NFS with the right message; one version of the format | `sub:bench-fs-guard` | Met | `src/bin/bench_tmp/mod.rs:39-46`, `src/page/meta.rs:19-23` | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- `tests/bench_tmp_tests.rs:63-72` accepts either of two messages. Add a case in `/dev/shm` with a very large estimate that requires the message about the file system.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Nothing beyond what section 7 lists.
