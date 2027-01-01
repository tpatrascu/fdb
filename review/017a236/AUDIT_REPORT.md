# Audit report: `017a236`

**fix part 5 wip review/31d4676/**

- **Target:** `017a23665df61e9b45b9ac6c37b9be5f2b538d5f` (2026-12-11 14:14:01 +0200), range `017a236^..017a236`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-003, F-004 and F-019. F-007 and F-008 are marked as in progress
- **Method:** One auditor read all changes, compared sorting and window functions with and without spilling, and compared random queries with SQLite. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `017a236`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The fifth part of the fixes for the review of spilling. Sorting, top-k and window functions now use the same keys with and without spilling, and a scalar subquery that spills reports more than one row before it returns any. All three findings are fixed.

The effect is visible in SQL: in the commit before, window functions over expressions that mix number types returned other results as soon as they spilled. The new common rule keeps one older mistake, however: equal numbers of different types are put into different partitions (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sort-and-window-keys` | `src/exec/pipeline/{sort,window}.rs`, `src/exec/vec_expr.rs` | R-01, R-02 |
| `sub:scalar-joins` | `src/exec/pipeline/join.rs` | R-03 |
| `sub:spool` | `src/exec/pipeline/spool.rs` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-004: sorting and top-k keep all rows and their order when they spill, also for mixed number types | `sub:sort-and-window-keys` | Met | `src/exec/pipeline/sort.rs:210`. The same rows in the same order with and without spilling | – |
| R-02 | F-004: window functions give the same results with and without spilling, and the right ones | `sub:sort-and-window-keys` | Partial | the same results with and without spilling. Partitions of mixed number types are wrong in both | F-001 |
| R-03 | F-003: a spilled scalar subquery with more than one row is an error | `sub:scalar-joins` | Met | `src/exec/pipeline/join.rs:1679`. The error appears with and without spilling | – |
| R-04 | F-019: temporary storage keeps batches with different schemas and weights in order | `sub:spool` | Met | `src/exec/pipeline/spool.rs:46`. Read, and the repository's tests pass | – |

## 4. Canonical findings

### F-001: `PARTITION BY` separates equal numbers of different types

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:sort-and-window-keys` / R-02
- **Location:** `src/exec/pipeline/sort.rs:303` (`append_partition_columns`), `:331`
- **Issue and failure scenario:** If an expression can return a `BIGINT` or a `DOUBLE`, `PARTITION BY` puts the type of each value into its key. So 1 and 1.0 end up in two partitions, although they are equal everywhere else, also in `GROUP BY` and `ORDER BY`. Counts, sums and row numbers over such a partition are too small, without an error. The rule is older than this commit. But the commit writes it down as the intended behaviour and now also applies it to data that spills, so nothing shows the mistake any more.
- **Evidence:** 900 rows, `e` is `CASE WHEN id % 2 = 0 THEN b ELSE f END` with `b BIGINT` and `f DOUBLE`. At HEAD, `GROUP BY e` gives 17 groups and `PARTITION BY e` 25 partitions. Here it is also 25, with and without spilling.
- **Fix and regression test:** use the exact key for numbers (`encode_number`) here too, as `ORDER BY` does, so that equal numbers get the same key. Compare the number of partitions with the number of groups in a test.
- **At HEAD:** **still there** (`c7646b8`), and not documented

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:sort-and-window-keys`: `PARTITION BY` separates equal numbers of different types. At HEAD: still there (`c7646b8`), and not documented

## 6. High-leverage adversarial and differential tests to add

- **F-001:** compare `COUNT(DISTINCT e)` with the number of partitions of `PARTITION BY e`, for `CASE` and `COALESCE` over each pair of number types, including integers above 2^53.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `017a236`, debug build | 634 passed, 0 failed, 0 ignored |
| 32 statements with `ORDER BY`, `LIMIT`, `RANK`, `PARTITION BY` and scalar subqueries over `BIGINT`, `DOUBLE` and mixed expressions, 900 rows, with 60,000 and 100,000,000 bytes | 30 give the same rows or the same error with both limits. 2 exceed the small limit. The errors come from an older mistake that is fixed at HEAD: a mix of `INT` and larger numbers in `ORDER BY` or `GROUP BY` is converted to `INT` |
| The same statements in the commit before (`ca6c7cd`) | 5 window queries return other results when they spill, for example 26 instead of 16 partitions for `COALESCE(i, f)` |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result. 340, 16, 95 and 0 queries exceeded the memory limit, as in the commits before. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| The spill tests of the repository, twice in series | passed once. In the other run, `external_window_and_spilled_multi_consumer_cte_match_in_memory` exceeded its limit of 262,144 bytes by 62 bytes, so this test is not reliable |

**Not verified**

- Sorting expressions that can return a number or a text now reads all rows, also with a small `LIMIT`. How much slower this is was not measured.
