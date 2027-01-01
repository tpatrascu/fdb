# Audit report: `4f70cf0`

**fix review/1ae5d85/**

- **Target:** `4f70cf0ac1955b3eb72a7b5af4628a5b8d9bc1f7` (2026-12-06 22:57:55 +0200), range `4f70cf0^..4f70cf0`, without uncommitted changes
- **Plan / spec:** `review/1ae5d85/AUDIT_REPORT.md` (24 findings on `1ae5d85`), `review/1ae5d85/REMEDIATION_STATE.md`
- **Method:** One auditor read all changes and compared windows, index joins and index streams with separate models. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `4f70cf0`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit fixes all 24 findings on joins, aggregates, sorting and windows, and the fixes work. Window functions agree with a separate model in 11,622 queries, and index joins in 792. Sums no longer fail because of the order of the rows, and huge frame limits no longer crash the process.

One announced speed-up has no effect: `EXISTS` by index still reads many matches per row (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:joins` | `src/exec/pipeline/join.rs`, `src/exec/pipeline/plan.rs`, `src/sql/planner.rs` | R-01, R-02, R-03 |
| `sub:aggregates` | `src/exec/pipeline/agg.rs`, `src/index/key.rs` | R-04, R-05, R-06 |
| `sub:sort-window` | `src/exec/pipeline/sort.rs`, `src/exec/pipeline/window.rs` | R-07, R-08, R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Joins with `NOT NULL` columns on the right don't fail, and all batches have one schema | `sub:joins` | Met | scalar subqueries and `LEFT JOIN` in the random queries | – |
| R-02 | Joins return their matches in parts, and the hash can't be predicted | `sub:joins` | Met | `src/exec/pipeline/join.rs:135`, `RandomState` | – |
| R-03 | `EXISTS` and `IN` by index stop at the first match | `sub:joins` | Partial | only without a condition, which SQL queries always have | F-001 |
| R-04 | Integer sums don't depend on the order of the rows | `sub:aggregates` | Met | sums are collected in 128 bits and checked at the end | – |
| R-05 | `SUM(DISTINCT …)` and `AVG(DISTINCT …)` | `sub:aggregates` | Met | `src/exec/pipeline/agg.rs:430`, `:446` | – |
| R-06 | Weights of a batch are not lost | `sub:aggregates` | Partial | an error instead of a wrong result | F-002 |
| R-07 | Sorting with values of different types returns an error instead of a panic | `sub:sort-window` | Met | `src/exec/pipeline/sort.rs:23` | – |
| R-08 | `ORDER BY … LIMIT` stays right if the type changes between batches | `sub:sort-window` | Met | `src/exec/pipeline/sort.rs:366` | – |
| R-09 | Frames with huge limits, and `LAG`/`LEAD` that evaluate only what they return | `sub:sort-window` | Met | `src/exec/pipeline/window.rs:670`. 11,622 queries, 0 wrong | – |

## 4. Canonical findings

### F-001: The shortcut for `EXISTS` by index never applies to SQL queries

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:joins` / R-03
- **Location:** `src/exec/pipeline/join.rs:1619` (`can_short_circuit_first_live_row`), `:1923`, `src/sql/planner.rs:1617`
- **Issue and failure scenario:** The fix report says that `EXISTS`, `NOT EXISTS` and `IN` stop at the first matching row. The shortcut requires a join without any other condition. But the planner always adds the equality itself as a condition, because the row must be checked again after the index. So for every outer row, up to a whole batch of matches is read, although the first one decides. The tests build the join by hand, without that condition.
- **Evidence:** Ten outer rows, optimized build: `EXISTS` takes 0.27 ms with 1 match per key, 15.8 ms with 1,000 and 50.8 ms with 40,000. With a stop at the first match, all three would take the same time.
- **Fix and regression test:** stop a row as soon as its first candidate passes the condition, and test it with a query instead of a hand-made join.
- **At HEAD:** **still there** (`c7646b8`, `src/exec/storage/inlj.rs:193` and `:504`): 0.05 ms with 1 match and 21.2 ms with 1,000. With 40,000 matches the planner chooses another join (1.3 ms). `docs/EXECUTION.md:453` describes the shortcut, but not that SQL queries never use it

### F-002: Joins and aggregates refuse rows with weights

- **Severity / Confidence / Category:** Low / Confirmed (read) / missing-req
- **Slice / Req ID:** `sub:aggregates` / R-06
- **Location:** `src/exec/pipeline/agg.rs:1246`, `src/exec/pipeline/join.rs:496`
- **Issue and failure scenario:** F-013 of the review said that these operators ignore the weights of a batch. Now they return an error for such a batch, and only sorting, `LIMIT`, windows and `DISTINCT` carry the weights. That is safe, but the operators still can't be used for incremental views. The fix report describes it.
- **Evidence:** Read in the code. SQL queries make no such batches, and none of 21,454 random queries got this error.
- **Fix and regression test:** support weights where views need them, or name the limit in the documents of the operators.
- **At HEAD:** the same limit is described there

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-002 (Low), `sub:aggregates`: Joins and aggregates refuse rows with weights. At HEAD: the same limit is described there

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:joins`: The shortcut for `EXISTS` by index never applies to SQL queries. At HEAD: still there (`c7646b8`, `src/exec/storage/inlj

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run `EXISTS` with one key that has 40,000 matches, and count the rows read.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `4f70cf0`, debug build | 411 passed, 0 failed, 0 ignored |
| Window functions against a model, with huge frame limits | 11,622 queries, 0 wrong. 959 return the expected overflow error. `main`: 5,178 queries, 0 wrong |
| Index joins against a model | 792 queries, 535 by index join, 0 wrong |
| Streams by index during writes | 257 streams, 0 wrong |
| 21,454 random SQL queries, compared with `7308249` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |

**Not verified**

- Joins with more than 4 GiB of keys, which the review names, were not built. The wider counters were only read.
