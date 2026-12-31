# Audit report: `19b8c37`

**Log the entries of a new index per leaf (P6)**

- **Target:** `19b8c37e42fd010d6514794511e26b82d0ef11b7` (2026-12-28 22:13:18 +0200), range `19b8c37^..19b8c37`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P6
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

One log record for many entries of an index, with splits into several leaves. The reviewer followed the record through writing, replay, page LSNs, freed pages and the tools, and tried to find a state where it stops halfway. None was found.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:index-insert-many` | `plans/frt_improvements_8_results.md` (+33/-0), `src/db/index_build.rs` (+18/-15), `src/db/index_entries.rs` (+29/-15), `src/db/tests/index_build.rs` (+271/-1), `src/index/mod.rs` (+398/-76), `src/page/index_page.rs` (+6/-0), `src/wal/record.rs` (+105/-0), `src/wal/recovery.rs` (+24/-10) | R-01, R-02, R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Record and replay | `sub:index-insert-many` | Met | `src/wal/record.rs:762-795`, `src/wal/recovery.rs:427-428,900-925` | - |
| R-02 | A split into several leaves is complete or not there | `sub:index-insert-many` | Met | `src/index/mod.rs:512-660` | - |
| R-03 | The gate is held for a bounded time, and room is reserved before | `sub:index-insert-many` | Met | `src/db/index_build.rs:406-420`, `src/index/mod.rs:697` | - |
| R-04 | Everything that looks at records knows the new one | `sub:index-insert-many` | Met | `src/wal/recovery.rs:857-885`, `pax-inspect`, seeds of the fuzz targets | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- The append of a split into several leaves fails, and so does the check for room after some leaves were prepared: the tree is unchanged, and no page is lost.
- Installing the second page of such a split fails: the index is marked, the log is kept, and opening again repairs it.
- Another writer splits the same leaf between two portions.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- The calculation of the room cannot let `insert_key` fail in the middle of a record.
- `split_need` is an upper limit, and a portion always makes progress.

**Not verified**

- The gain in time was not measured again.
