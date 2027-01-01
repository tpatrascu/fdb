# Audit report: `ca6c7cd`

**fix part 4 wip review/31d4676/**

- **Target:** `ca6c7cdf5ebe9d3299be505c31913df5b11de05c` (2026-12-11 03:09:26 +0200), range `ca6c7cd^..ca6c7cd`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-001, F-002, F-010 and F-021, and the reopened F-013
- **Method:** One auditor read all changes, compared joins between different key types with and without spilling, and compared random queries with SQLite. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `ca6c7cd`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The fourth part of the fixes for the review of spilling. A join that spills now works in small steps, and joins between a timestamp and a text keep the meaning they have in memory. I found no new defect.

The fixes of F-001 and F-002 matter most, although the notes still call them in progress. In the commit before, spilled joins between a timestamp and a text returned wrong rows without an error. Here they return the same rows as with enough memory.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:spilled-joins` | `src/exec/pipeline/{join,plan,mod}.rs`, `src/exec/vec_expr.rs` | R-01, R-02, R-03 |
| `sub:memory-and-merge` | `src/exec/spill/{memory,merge,run_file}.rs`, `src/exec/mod.rs`, `docs/` | R-04, R-05 |
| `sub:sort-window-aggregate` | `src/exec/pipeline/{sort,window,agg,spool}.rs` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-001: a spilled join between different key types handles conditions, NULL and single rows like a join in memory | `sub:spilled-joins` | Met | `src/exec/pipeline/join.rs:2101`. `LEFT JOIN`, `EXISTS`, `NOT EXISTS` and scalar subqueries were wrong in the commit before, and are right here | – |
| R-02 | F-002: no row of the smaller side is lost, and errors in comparisons are the same | `sub:spilled-joins` | Met | text that isn't a timestamp gives the same error with and without spilling | – |
| R-03 | F-010: a join returns its rows in limited steps | `sub:spilled-joins` | Met | `src/exec/pipeline/join.rs:2057`. Read, and the repository's tests check the size of the queue | – |
| R-04 | F-021: spilling starts at the configured limit | `sub:memory-and-merge` | Met | read, and the repository's tests check the limit itself and one byte above it | – |
| R-05 | F-013: a merge keeps room for the first row after it reads a block | `sub:memory-and-merge` | Met | all 11 SQL tests for spilling pass, also when they run at the same time | – |

## 4. Canonical findings

None.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Spilled joins between a timestamp and a text for all kinds of joins, compared with the same query in memory. The repository tests this only inside the join operator, not with SQL.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `ca6c7cd`, debug build | 620 passed, 0 failed, 0 ignored |
| 11 joins and subqueries between a timestamp and a text column, 600 rows each, with 30,000, 60,000 and 100,000,000 bytes, with and without a text that isn't a timestamp | the same rows or the same error, except that `NOT IN` exceeds the two small limits, as in the commit before |
| The same queries in the commit before (`d6986c5`) | wrong rows when they spill: `LEFT JOIN` 557 instead of 778 rows, or 17 instead of 600, `EXISTS` 583 instead of 362, `NOT EXISTS` 17 instead of 238, and a scalar subquery returns 1,154 rows instead of an error |
| The same queries at `main` (`c7646b8`) | no wrong rows. More of them exceed 30,000 bytes |
| Random queries with little memory, compared with SQLite: 3,094 with 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result. 17, 97 and 0 queries exceeded the memory limit, in the commit before 16, 104 and 0. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| Processor time of these queries, next to the commit before | the same: 123.3 s and 128.0 s, 12.9 s and 12.7 s, 28.7 s and 29.4 s |

**Not verified**

- The 3,094 random queries with 24,000 bytes ran out of time on a busy machine. The first 1,573 gave no wrong result.
