# Audit report: `7287bdc`

**Ask for statistics once, and take samples only when needed (ST-4, ST-6)**

- **Target:** `7287bdc93a4f6b45b2d7d4ec363228844c06a4a5` (2026-12-30 18:58:15 +0200), range `7287bdc^..7287bdc`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step A1, `specs/statistics.md` ST-4
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass`**

The question about a table is split in two, and samples are only taken for plans that need them. Answers are remembered for the time of one planning, so a plan does not see two states of a table. No defect was found.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:plan-answers` | `crates/fdb-query/src/dbsp/view_plan.rs` (+0/-1), `crates/fdb-query/src/exec/pipeline/recursive.rs` (+8/-9), `crates/fdb-query/src/sql/opt/access_path.rs` (+0/-6), `crates/fdb-query/src/sql/opt/join_order.rs` (+0/-1), `crates/fdb-query/src/sql/opt/rewrite.rs` (+0/-1), `crates/fdb-query/src/sql/opt/stats.rs` (+29/-6), `docs/SQL_INTERNALS.md` (+5/-1), `plans/frt_improvements_9_results.md` (+1/-1), `plans/statistics_results.md` (+23/-0), `specs/statistics.md` (+1/-1), `src/db/txn.rs` (+1/-0), `src/exec/storage/mod.rs` (+7/-1), `src/sql/executor.rs` (+1/-0), `src/sql/mod.rs` (+3/-0), `src/sql/stats.rs` (+186/-23), `src/sql/temp_store.rs` (+10/-0) | R-01, R-02, R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `table_stats` gives sizes and indexes, and the sample is asked for separately | `sub:plan-answers` | Met | `crates/fdb-query/src/sql/opt/stats.rs:233`, `exec/pipeline/recursive.rs:491-506` | - |
| R-02 | The choice of an index and `UPDATE`/`DELETE` never take a sample | `sub:plan-answers` | Met | `table_stats` and `index_matches` do not read table pages | - |
| R-03 | Each question is asked once per planning | `sub:plan-answers` | Met | `src/sql/stats.rs:42-100`; no `RefCell` borrow is held while asking | - |
| R-04 | Plans are the same as before | `sub:plan-answers` | Met | Only join order and grouping read column statistics | - |

## 4. Canonical findings

No defect was confirmed.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Another session inserts between two questions about the same table: the plan is consistent.
- The same index is asked about `1::INT` and `1::BIGINT`: no answer is mixed up.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Errors of the list of indexes are not remembered, unlike missing answers. No harm was found.
